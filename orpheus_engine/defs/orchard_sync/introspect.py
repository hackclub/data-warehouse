"""Source Postgres stats probing, schema introspection, and strategy selection."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Iterable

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

_INTERNAL_PG_SCHEMAS = frozenset({
    "pg_catalog",
    "information_schema",
    "pg_toast",
    "_orchard",
    "repack",
    "pgbouncer",
    "pg_partman",
})

_INTERNAL_PG_SCHEMA_PREFIXES = (
    "pg_temp_",
    "pg_toast_",
    "__orchard_stage_",
)

_STAGING_TABLE_PREFIX = "__orchard_stage_"

# The relations the sync can mirror: ordinary and partitioned tables. Discovery
# (``probe_source_stats``) and the column catalog (``introspect_database_columns``)
# must agree on this, or a relation one of them sees is never approved or synced.
BASE_TABLE_RELKINDS = ("r", "p")

_TYPE_MOD_RE = re.compile(r"\([^)]*\)")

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


def is_internal_pg_schema(schema_name: str) -> bool:
    """Return True for technical Postgres/CNPG internal schemas that are never user data."""
    schema_lower = (schema_name or "").lower()
    return schema_lower in _INTERNAL_PG_SCHEMAS or schema_lower.startswith(_INTERNAL_PG_SCHEMA_PREFIXES)


def is_internal_staging_table(table_name: str) -> bool:
    """Return True for orchard_sync temporary staging tables."""
    return (table_name or "").lower().startswith(_STAGING_TABLE_PREFIX)


def normalize_pg_base_type(pg_type: str) -> str:
    """Strip parenthesized modifiers while preserving multi-word Postgres type names."""
    return " ".join(_TYPE_MOD_RE.sub("", pg_type).split()).lower()


def normalize_pg_type_for_fingerprint(pg_type: str) -> str:
    """Canonicalize a Postgres formatted type while keeping modifiers (e.g. numeric(10,2))."""
    return " ".join((pg_type or "").strip().split()).lower()


@dataclass(frozen=True)
class RedactRule:
    pattern: str
    replacement: str
    flags: str = "g"


@dataclass(frozen=True)
class CatalogColumn:
    source_schema: str
    table_name: str
    column_name: str
    pg_type: str
    is_nullable: bool
    ordinal_position: int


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
    redact_rules: tuple[RedactRule, ...] = ()


@dataclass(frozen=True)
class TableMetadata:
    schema_name: str
    table_name: str
    columns: tuple[ColumnSpec, ...]
    excluded_columns: dict[str, str]
    pk_columns: tuple[str, ...]
    indexed_leading_columns: frozenset[str]
    schema_hash: str
    table_schema_fingerprint: str = ""
    redacted_columns: tuple[str, ...] = ()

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
    # Relations ``pg_stat_user_tables`` lists that are not base tables (materialized
    # views). They are left out of ``tables`` so the sync sees the same relations as
    # the column catalog (``introspect_database_columns``); the engine uses this set
    # to clear bookkeeping it recorded for them before, without dropping anything.
    non_base_relations: frozenset[tuple[str, str]] = frozenset()


def compute_table_schema_fingerprint(
    columns: Iterable[tuple[str, str] | CatalogColumn | ColumnSpec],
) -> str:
    """Deterministic SHA-256 hex digest over sorted ``(column_name, normalized_pg_type)`` pairs."""
    pairs: list[tuple[str, str]] = []
    for item in columns:
        if isinstance(item, CatalogColumn):
            pairs.append((item.column_name, normalize_pg_type_for_fingerprint(item.pg_type)))
        elif isinstance(item, ColumnSpec):
            pairs.append((item.name, normalize_pg_type_for_fingerprint(item.pg_type)))
        else:
            col_name, pg_type = item
            pairs.append((str(col_name), normalize_pg_type_for_fingerprint(str(pg_type))))
    pairs.sort()
    payload = json.dumps(pairs, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def compute_database_schema_fingerprint(
    table_fingerprints: Iterable[tuple[str, str, str]],
) -> str:
    """Deterministic SHA-256 hex digest over sorted ``(source_schema, table_name, table_fp)``."""
    items = sorted((str(s), str(t), str(fp)) for s, t, fp in table_fingerprints)
    payload = json.dumps(items, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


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
        "columns": [
            (
                c.name,
                c.target_type,
                [(r.pattern, r.replacement, r.flags) for r in c.redact_rules],
            )
            for c in columns
        ],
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
                )::bigint,
                c.relkind::text
            FROM pg_stat_user_tables s
            LEFT JOIN pg_catalog.pg_class c ON c.oid = s.relid
            WHERE NOT COALESCE(c.relispartition, false)
            ORDER BY s.schemaname, s.relname
            """
        )
        tables: dict[tuple[str, str], TableStats] = {}
        non_base: set[tuple[str, str]] = set()
        for schemaname, relname, ins, upd, dels, live, relkind in cur.fetchall():
            if is_internal_pg_schema(schemaname) or is_internal_staging_table(relname):
                continue
            # pg_stat_user_tables also lists materialized views. The column
            # catalog and the approvals cover base tables only (relkind r/p), so
            # anything else would sit in pending review forever.
            if relkind not in BASE_TABLE_RELKINDS:
                non_base.add((schemaname, relname))
                continue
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
        non_base_relations=frozenset(non_base),
    )


def introspect_database_columns(conn: Any) -> list[CatalogColumn]:
    """Metadata-only introspection of all user table columns via ``pg_catalog`` (never reads row data)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                n.nspname AS source_schema,
                c.relname AS table_name,
                a.attname AS column_name,
                pg_catalog.format_type(a.atttypid, a.atttypmod) AS pg_type,
                NOT a.attnotnull AS is_nullable,
                ROW_NUMBER() OVER (PARTITION BY c.oid ORDER BY a.attnum)::int AS ordinal_position
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
            WHERE c.relkind::text = ANY(%s)
              AND NOT c.relispartition
              AND a.attnum > 0
              AND NOT a.attisdropped
              AND a.attgenerated IN ('', 's')
            ORDER BY n.nspname, c.relname, a.attnum
            """,
            (list(BASE_TABLE_RELKINDS),),
        )
        rows = cur.fetchall()

    out: list[CatalogColumn] = []
    for source_schema, table_name, column_name, pg_type, is_nullable, ordinal_position in rows:
        if is_internal_pg_schema(source_schema) or is_internal_staging_table(table_name):
            continue
        out.append(
            CatalogColumn(
                source_schema=source_schema,
                table_name=table_name,
                column_name=column_name,
                pg_type=pg_type,
                is_nullable=bool(is_nullable),
                ordinal_position=int(ordinal_position),
            )
        )
    return out


def introspect_table(conn: Any, schema_name: str, table_name: str) -> TableMetadata:
    """Inspect all columns, primary key, and leading indexed columns of one source table.

    Performs zero heuristic filtering: column inclusion/exclusion/redaction is
    governed exclusively by explicit versioned approvals.
    """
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

    all_cols: list[ColumnSpec] = []
    for idx, (col_name, pg_type, typtype, elem_typtype, type_ns, nullable, _attnum) in enumerate(raw_cols, start=1):
        target_type, needs_cast = map_source_type_to_warehouse(
            pg_type,
            typtype=typtype,
            elem_typtype=elem_typtype,
            type_namespace=type_ns,
        )
        all_cols.append(
            ColumnSpec(
                name=col_name,
                pg_type=pg_type,
                target_type=target_type,
                needs_text_cast=needs_cast,
                nullable=bool(nullable),
                ordinal=idx,
            )
        )

    col_names = {c.name for c in all_cols}
    pk_columns = tuple(pk_columns_raw) if pk_columns_raw and all(c in col_names for c in pk_columns_raw) else ()
    schema_hash = compute_schema_hash(tuple(all_cols), pk_columns)
    table_fp = compute_table_schema_fingerprint(all_cols)
    return TableMetadata(
        schema_name=schema_name,
        table_name=table_name,
        columns=tuple(all_cols),
        excluded_columns={},
        pk_columns=pk_columns,
        indexed_leading_columns=indexed_leading & col_names,
        schema_hash=schema_hash,
        table_schema_fingerprint=table_fp,
        redacted_columns=(),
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
            reason="no_approved_columns",
        )

    col_map = meta.column_map
    if meta.pk_columns:
        for col in meta.columns:
            if (
                col.name.lower() in _UPDATED_AT_CANDIDATES
                and not col.nullable
                and col.name in meta.indexed_leading_columns
                and not col.redact_rules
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
            and not col_map[meta.pk_columns[0]].redact_rules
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
