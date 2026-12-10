"""Source Postgres stats probing, schema introspection, and strategy selection."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .classifier import classify_column, normalize_pg_base_type

STRATEGY_INCREMENTAL_UPDATED_AT = "incremental_updated_at"
STRATEGY_INCREMENTAL_APPEND_ID = "incremental_append_id"
STRATEGY_FULL_COPY = "full_copy"
STRATEGY_SKIPPED = "skipped"

_UPDATED_AT_CANDIDATES = ("updated_at", "updatedat", "modified_at", "modifiedat")
_INTEGER_PK_TYPES = frozenset({"smallint", "integer", "bigint"})
_TIMESTAMP_TYPES = frozenset({
    "timestamp without time zone",
    "timestamp with time zone",
})

# Built-in Postgres types that exist identically on every warehouse database.
_BUILTIN_PG_BASE_TYPES = frozenset({
    "boolean",
    "smallint",
    "integer",
    "bigint",
    "real",
    "double precision",
    "numeric",
    "money",
    "text",
    "character varying",
    "character",
    "bytea",
    "date",
    "time without time zone",
    "time with time zone",
    "timestamp without time zone",
    "timestamp with time zone",
    "interval",
    "uuid",
    "json",
    "jsonb",
    "inet",
    "cidr",
    "macaddr",
    "macaddr8",
    "xml",
    "bit",
    "bit varying",
    "int4range",
    "int8range",
    "numrange",
    "tsrange",
    "tstzrange",
    "daterange",
    "tsvector",
})


@dataclass(frozen=True)
class TableStats:
    schema_name: str
    table_name: str
    n_tup_ins: int
    n_tup_upd: int
    n_tup_del: int
    n_live_tup: int


@dataclass(frozen=True)
class ColumnSpec:
    name: str
    pg_type: str
    target_type: str
    needs_text_cast: bool
    nullable: bool
    ordinal: int


@dataclass(frozen=True)
class TableMetadata:
    schema_name: str
    table_name: str
    columns: tuple[ColumnSpec, ...]
    excluded_columns: dict[str, str]
    pk_columns: tuple[str, ...]
    indexed_leading_columns: frozenset[str]
    schema_hash: str

    @property
    def column_map(self) -> dict[str, ColumnSpec]:
        return {col.name: col for col in self.columns}


@dataclass(frozen=True)
class StrategyPlan:
    strategy: str
    watermark_column: str | None
    pk_columns: tuple[str, ...]
    is_large_unindexed: bool
    reason: str


@dataclass(frozen=True)
class SourceProbeResult:
    stats_reset: datetime | None
    tables: dict[tuple[str, str], TableStats]
    in_recovery: bool = False
    wal_lsn: str | None = None


def map_source_type_to_warehouse(
    pg_type: str,
    *,
    typtype: str = "b",
    elem_typtype: str | None = None,
    type_namespace: str = "pg_catalog",
) -> tuple[str, bool]:
    """Map a source Postgres column type to a warehouse-safe type.

    Returns ``(target_type, needs_text_cast)``. Built-in Postgres types (and
    arrays of built-in types) keep their native types. User-defined ENUMs,
    domains, composites, and extension types (e.g. citext, vector, geometry)
    normalize cleanly to ``text`` (or ``text[]`` for arrays) so mirrors never
    fail on custom types absent from the warehouse.
    """
    normalized = pg_type.strip()
    is_array = normalized.endswith("[]")
    if is_array:
        elem_type = normalized[:-2].strip()
        elem_base = normalize_pg_base_type(elem_type)
        if type_namespace == "pg_catalog" and elem_typtype == "b" and elem_base in _BUILTIN_PG_BASE_TYPES:
            return normalized, False
        return "text[]", True

    base = normalize_pg_base_type(normalized)
    if type_namespace == "pg_catalog" and typtype == "b" and base in _BUILTIN_PG_BASE_TYPES:
        return normalized, False
    return "text", True


def compute_schema_hash(
    columns: tuple[ColumnSpec, ...],
    pk_columns: tuple[str, ...],
) -> str:
    payload = {
        "columns": [(c.name, c.target_type) for c in columns],
        "pk": list(pk_columns),
    }
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()[:16]


def probe_source_stats(conn: Any) -> SourceProbeResult:
    """Cheap read-only stats probe using in-memory Postgres statistics views."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                pg_is_in_recovery(),
                CASE
                    WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()::text
                    ELSE pg_current_wal_lsn()::text
                END,
                (SELECT stats_reset FROM pg_stat_database WHERE datname = current_database())
            """
        )
        row = cur.fetchone()
        in_recovery = bool(row[0]) if row else False
        wal_lsn: str | None = row[1] if row else None
        stats_reset: datetime | None = row[2] if row else None

        cur.execute(
            """
            SELECT
                s.schemaname,
                s.relname,
                COALESCE(s.n_tup_ins, 0)::bigint,
                COALESCE(s.n_tup_upd, 0)::bigint,
                COALESCE(s.n_tup_del, 0)::bigint,
                GREATEST(
                    COALESCE(s.n_live_tup, 0),
                    GREATEST(COALESCE(c.reltuples, 0)::bigint, 0)
                )::bigint
            FROM pg_stat_user_tables s
            LEFT JOIN pg_catalog.pg_class c ON c.oid = s.relid
            ORDER BY s.schemaname, s.relname
            """
        )
        tables: dict[tuple[str, str], TableStats] = {}
        for schemaname, relname, ins, upd, dels, live in cur.fetchall():
            tables[(schemaname, relname)] = TableStats(
                schema_name=schemaname,
                table_name=relname,
                n_tup_ins=int(ins),
                n_tup_upd=int(upd),
                n_tup_del=int(dels),
                n_live_tup=int(live),
            )
    return SourceProbeResult(
        stats_reset=stats_reset,
        tables=tables,
        in_recovery=in_recovery,
        wal_lsn=wal_lsn,
    )


def introspect_table(conn: Any, schema_name: str, table_name: str) -> TableMetadata:
    """Inspect columns, primary key, and leading indexed columns of one source table."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                a.attname,
                pg_catalog.format_type(a.atttypid, a.atttypmod) AS pg_type,
                t.typtype::text,
                et.typtype::text AS elem_typtype,
                tn.nspname AS type_namespace,
                NOT a.attnotnull AS nullable,
                a.attnum
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
            JOIN pg_catalog.pg_namespace tn ON tn.oid = t.typnamespace
            LEFT JOIN pg_catalog.pg_type et ON et.oid = NULLIF(t.typelem, 0)
            WHERE n.nspname = %s
              AND c.relname = %s
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attgenerated IN ('', 's')
            ORDER BY a.attnum
            """,
            (schema_name, table_name),
        )
        raw_cols = cur.fetchall()

        cur.execute(
            """
            SELECT a.attname
            FROM pg_catalog.pg_index i
            JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
            JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
            WHERE n.nspname = %s
              AND c.relname = %s
              AND i.indisprimary
            ORDER BY k.ord
            """,
            (schema_name, table_name),
        )
        pk_columns_raw = [r[0] for r in cur.fetchall()]

        cur.execute(
            """
            SELECT DISTINCT a.attname
            FROM pg_catalog.pg_index i
            JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
            JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
            JOIN pg_catalog.pg_am am ON am.oid = ic.relam
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
            WHERE n.nspname = %s
              AND c.relname = %s
              AND i.indisvalid
              AND i.indisready
              AND i.indpred IS NULL
              AND am.amname = 'btree'
            """,
            (schema_name, table_name),
        )
        indexed_leading = frozenset(r[0] for r in cur.fetchall())

    included: list[ColumnSpec] = []
    excluded: dict[str, str] = {}
    for idx, (col_name, pg_type, typtype, elem_typtype, type_ns, nullable, _attnum) in enumerate(raw_cols, start=1):
        decision = classify_column(table_name, col_name, pg_type)
        if not decision.include:
            excluded[col_name] = decision.reason or "excluded"
            continue
        target_type, needs_cast = map_source_type_to_warehouse(
            pg_type,
            typtype=typtype,
            elem_typtype=elem_typtype,
            type_namespace=type_ns,
        )
        included.append(
            ColumnSpec(
                name=col_name,
                pg_type=pg_type,
                target_type=target_type,
                needs_text_cast=needs_cast,
                nullable=bool(nullable),
                ordinal=idx,
            )
        )

    included_names = {c.name for c in included}
    # If any PK column was excluded as a credential, treat table as keyless.
    pk_columns = tuple(pk_columns_raw) if pk_columns_raw and all(c in included_names for c in pk_columns_raw) else ()
    schema_hash = compute_schema_hash(tuple(included), pk_columns)
    return TableMetadata(
        schema_name=schema_name,
        table_name=table_name,
        columns=tuple(included),
        excluded_columns=excluded,
        pk_columns=pk_columns,
        indexed_leading_columns=indexed_leading & included_names,
        schema_hash=schema_hash,
    )


def choose_table_strategy(
    meta: TableMetadata,
    stats: TableStats,
    *,
    small_table_row_threshold: int = 50_000,
    stats_reliable: bool = True,
) -> StrategyPlan:
    """Select the lowest-impact deterministic sync strategy for one table."""
    if not meta.columns:
        return StrategyPlan(
            strategy=STRATEGY_SKIPPED,
            watermark_column=None,
            pk_columns=(),
            is_large_unindexed=False,
            reason="no_safe_columns",
        )

    col_map = meta.column_map
    if meta.pk_columns:
        for col in meta.columns:
            if (
                col.name.lower() in _UPDATED_AT_CANDIDATES
                and not col.nullable
                and col.name in meta.indexed_leading_columns
                and normalize_pg_base_type(col.pg_type) in _TIMESTAMP_TYPES
            ):
                return StrategyPlan(
                    strategy=STRATEGY_INCREMENTAL_UPDATED_AT,
                    watermark_column=col.name,
                    pk_columns=meta.pk_columns,
                    is_large_unindexed=False,
                    reason=f"indexed_{col.name}_with_pk",
                )

        if (
            stats_reliable
            and len(meta.pk_columns) == 1
            and stats.n_tup_upd == 0
            and stats.n_tup_del == 0
            and normalize_pg_base_type(col_map[meta.pk_columns[0]].pg_type) in _INTEGER_PK_TYPES
        ):
            pk = meta.pk_columns[0]
            return StrategyPlan(
                strategy=STRATEGY_INCREMENTAL_APPEND_ID,
                watermark_column=pk,
                pk_columns=meta.pk_columns,
                is_large_unindexed=False,
                reason=f"append_only_integer_pk_{pk}",
            )

    is_large = stats.n_live_tup >= small_table_row_threshold
    return StrategyPlan(
        strategy=STRATEGY_FULL_COPY,
        watermark_column=None,
        pk_columns=meta.pk_columns,
        is_large_unindexed=is_large,
        reason="large_unindexed_throttled" if is_large else "small_table_full_copy",
    )
