"""Near-real-time deterministic Postgres sync engine for Orchard CNPG databases."""

from __future__ import annotations

import hashlib
import logging
import re
import secrets
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

import psycopg2
from psycopg2 import errors as pg_errors, sql

from .approvals import (
    APPROVALS_TABLE,
    STATUS_DRIFT_PAUSED,
    STATUS_ERROR,
    STATUS_EXCLUDED,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_SYNCING,
    TableApproval,
    TableStatusRecord,
    additive_drift_new_columns,
    apply_approval_to_metadata,
    compute_drift_diff,
    delete_table_status,
    drift_detected_since,
    drop_inventory_secret_columns,
    ensure_approvals_schema,
    format_drift_summary,
    format_pending_columns_reason,
    load_current_approvals,
    load_table_statuses,
    upsert_table_status,
)
from .catalog import ensure_catalog_schema, record_drift_events_if_missing
from .config import (
    OrchardSyncTarget,
    SyncSettings,
    resolve_probe_host,
    resolve_read_replica_host,
    target_table_name,
    truncate_pg_identifier,
)
from .introspect import (
    _INTEGER_PK_TYPES,
    _STAGING_TABLE_PREFIX,
    STRATEGY_FULL_COPY,
    STRATEGY_INCREMENTAL_APPEND_ID,
    STRATEGY_INCREMENTAL_UPDATED_AT,
    STRATEGY_SKIPPED,
    ColumnSpec,
    SourceProbeResult,
    StrategyPlan,
    TableMetadata,
    TableStats,
    choose_table_strategy,
    compute_table_schema_fingerprint,
    introspect_database_columns,
    introspect_table,
    normalize_pg_base_type,
    probe_source_stats,
)
from .state import (
    TABLE_STATE_TABLE,
    TARGETS_TABLE,
    ChunkedCopyProgress,
    DbSyncState,
    TableSyncState,
    delete_chunked_copy_progress,
    delete_table_state,
    ensure_orchard_sync_schema,
    load_all_db_states,
    load_db_state,
    load_chunked_copy_progress,
    load_enabled_targets,
    load_table_states,
    release_advisory_lock_database,
    save_db_state,
    save_table_state,
    try_advisory_lock_database,
    write_chunked_copy_progress,
)
from .tunnel import SshRelayTunnel

logger = logging.getLogger(__name__)

_SPOOLED_MAX_BYTES = 16 * 1024 * 1024
_SECRET_URL_RE = re.compile(r"(postgres(?:ql)?://[^:/@\s]+:)[^@\s]+(@)", re.IGNORECASE)
_PASSWORD_KV_RE = re.compile(
    r"""(password\s*=\s*)(?:'[^']*'|"[^"]*"|\S+)""",
    re.IGNORECASE,
)
_NON_COMPARABLE_PG_TYPES = frozenset({"json", "xml"})
# Warehouse-side columns added by warehouse_row_hashes for DuckLake incremental sync;
# ignore them when comparing target vs source columns so Orchard tables are not rebuilt daily.
WAREHOUSE_MANAGED_COLUMNS = frozenset({"_row_hash", "_row_hash_at"})
DRIFT_BANNER_PREFIX = "[DRIFT PAUSED"
PENDING_REVIEW_BANNER_PREFIX = "[PENDING INITIAL REVIEW"


@dataclass(frozen=True)
class TableSyncResult:
    source_schema: str
    table_name: str
    target_table: str
    # "skipped_excluded", "skipped_unchanged", "synced", "dropped", "error", or
    # "copy_in_progress" (a chunked copy used up the run's budget; resumes next run)
    action: str
    strategy: str
    rows_synced: int = 0
    rows_deleted: int = 0
    excluded_columns: dict[str, str] = field(default_factory=dict)
    reason: str | None = None


@dataclass(frozen=True)
class TargetSyncReport:
    database_id: str
    target_schema: str
    status: str  # "ok", "error", "skipped_locked", "skipped_unapproved", "skipped_excluded"
    activity_tier: str
    reconciled: bool
    tables_probed: int
    tables_synced: int
    tables_unchanged: int
    tables_skipped: int
    tables_dropped: int
    rows_synced: int
    rows_deleted: int
    duration_ms: int
    table_results: tuple[TableSyncResult, ...] = ()
    error: str | None = None


@dataclass(frozen=True)
class CycleReport:
    started_at: datetime
    finished_at: datetime
    targets_total: int
    targets_due: int
    reports: tuple[TargetSyncReport, ...]

    @property
    def ok_count(self) -> int:
        return sum(
            1
            for r in self.reports
            if r.status in ("ok", "skipped_locked", "skipped_unapproved", "skipped_excluded")
        )

    @property
    def error_count(self) -> int:
        return sum(1 for r in self.reports if r.status == "error")


def sanitize_error_message(
    exc: BaseException,
    *,
    secrets_to_redact: tuple[str, ...] = (),
) -> str:
    """Strip any embedded credentials from exception strings before logging/storing."""
    msg = f"{type(exc).__name__}: {exc}"
    for secret in secrets_to_redact:
        if secret:
            msg = msg.replace(secret, "[REDACTED]")
    msg = _SECRET_URL_RE.sub(r"\1[REDACTED]\2", msg)
    msg = _PASSWORD_KV_RE.sub(r"\1[REDACTED]", msg)
    return msg[:500]


def compute_activity_tier(
    last_change_at: datetime | None,
    now: datetime,
    settings: SyncSettings,
    *,
    sync_tier: str = "auto",
) -> str:
    """Classify a database into ``hot`` / ``warm`` / ``cold`` from its most recent write."""
    if sync_tier in {"hot", "warm", "cold"}:
        return sync_tier
    if last_change_at is None:
        return "warm"
    age_s = max(0.0, (now - last_change_at).total_seconds())
    if age_s <= settings.hot_window_s:
        return "hot"
    if age_s <= settings.warm_window_s:
        return "warm"
    return "cold"


def interval_for_tier(tier: str, settings: SyncSettings) -> int:
    if tier == "hot":
        return settings.hot_interval_s
    if tier == "cold":
        return settings.cold_interval_s
    return settings.warm_interval_s


def is_target_due(
    state: DbSyncState | None,
    now: datetime,
    settings: SyncSettings,
    *,
    sync_tier: str = "auto",
) -> bool:
    """Return True when a target should be probed on this cycle."""
    if state is None or state.last_probed_at is None:
        return True
    tier = compute_activity_tier(state.last_change_at, now, settings, sync_tier=sync_tier)
    interval_s = interval_for_tier(tier, settings)
    # Apply bounded exponential backoff on repeated connection errors so a
    # down database never starves healthy ones, capped at cold_interval_s.
    if state.consecutive_errors > 0:
        backoff_s = min(settings.cold_interval_s, interval_s * (2 ** min(state.consecutive_errors, 4)))
        interval_s = max(interval_s, backoff_s)
    return (now - state.last_probed_at).total_seconds() >= interval_s


def is_reconcile_due(
    state: DbSyncState | None,
    stats_reset: datetime | None,
    now: datetime,
    settings: SyncSettings,
) -> bool:
    """Return True when a full deterministic reconciliation pass is required."""
    if state is None or state.last_reconciled_at is None:
        return True
    if stats_reset is not None and state.last_stats_reset != stats_reset:
        return True
    return (now - state.last_reconciled_at).total_seconds() >= settings.reconcile_interval_s


def is_table_reconcile_due(
    prev: TableSyncState | None,
    now: datetime,
    settings: SyncSettings,
) -> bool:
    """Return True when this table's own last full pass is older than the reconcile interval.

    Each table keeps its own clock. The database-level ``last_reconciled_at``
    only advances on a run with no table errors, so if the database clock
    decided, one table that kept failing would send every other table of the
    database through a full copy on every run.
    """
    if prev is None or prev.last_reconciled_at is None:
        return True
    return (now - prev.last_reconciled_at).total_seconds() >= settings.reconcile_interval_s


def table_counters_changed(prev: TableSyncState | None, stats: TableStats) -> bool:
    if prev is None:
        return True
    return (
        prev.last_n_tup_ins != stats.n_tup_ins
        or prev.last_n_tup_upd != stats.n_tup_upd
        or prev.last_n_tup_del != stats.n_tup_del
    )


def _connect_warehouse(settings: SyncSettings) -> Any:
    return psycopg2.connect(
        settings.warehouse_url,
        options=settings.warehouse_session_options,
        connect_timeout=15,
    )


def _connect_source(
    target: OrchardSyncTarget,
    settings: SyncSettings,
    *,
    host_override: str | None = None,
    port_override: int | None = None,
) -> Any:
    host = host_override or resolve_probe_host(target)
    port = port_override or target.port
    return psycopg2.connect(
        host=host,
        port=port,
        dbname=target.db_name,
        user=target.reader_user,
        password=target.password,
        sslmode=settings.source_sslmode,
        options=settings.source_session_options,
        connect_timeout=settings.source_connect_timeout_s,
    )


def _try_connect_caught_up_replica(
    target: OrchardSyncTarget,
    settings: SyncSettings,
    primary_wal_lsn: str | None,
) -> Any | None:
    """Connect to the CNPG ``-ro`` replica for bulk COPY if caught up to ``primary_wal_lsn``."""
    ro_host = resolve_read_replica_host(target)
    if not ro_host or not primary_wal_lsn:
        return None
    ro_conn = None
    try:
        ro_conn = _connect_source(target, settings, host_override=ro_host)
        ro_conn.autocommit = True
        with ro_conn.cursor() as cur:
            cur.execute(
                "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= %s::pg_lsn",
                (primary_wal_lsn,),
            )
            row = cur.fetchone()
            if row and bool(row[0]):
                return ro_conn
    except Exception:
        logger.debug("Read replica %s unavailable or lagging for %s; falling back to primary", ro_host, target.target_schema)
    if ro_conn is not None:
        try:
            ro_conn.close()
        except Exception:
            pass
    return None


def _select_expr(col: ColumnSpec) -> sql.Composable:
    ident = sql.Identifier(col.name)
    if col.redact_rules:
        expr: sql.Composable = sql.SQL("{}::text").format(ident)
        for rule in col.redact_rules:
            expr = sql.SQL("regexp_replace({}, {}, {}, {})").format(
                expr,
                sql.Literal(rule.pattern),
                sql.Literal(rule.replacement),
                sql.Literal(rule.flags),
            )
        return expr
    if not col.needs_text_cast:
        return ident
    if col.target_type == "text[]":
        return sql.SQL("{}::text[]").format(ident)
    return sql.SQL("{}::text").format(ident)


def _column_ddl(col: ColumnSpec) -> sql.Composable:
    # Target tables keep columns nullable so schema evolution and partial source
    # defaults never block COPY; PK columns remain NOT NULL via PRIMARY KEY.
    return sql.SQL("{} {}").format(sql.Identifier(col.name), sql.SQL(col.target_type))


def _existing_target_columns(wh_conn: Any, target_schema: str, tgt_table: str) -> dict[str, str] | None:
    """Return ``{col_name: pg_type}`` if the target table exists, else ``None``."""
    with wh_conn.cursor() as cur:
        cur.execute(
            """
            SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s
              AND c.relname = %s
              AND a.attnum > 0
              AND NOT a.attisdropped
            ORDER BY a.attnum
            """,
            (target_schema, tgt_table),
        )
        rows = cur.fetchall()
    if not rows:
        return None
    return {name: pg_type for name, pg_type in rows}


def _existing_target_pk(wh_conn: Any, target_schema: str, tgt_table: str) -> tuple[str, ...]:
    with wh_conn.cursor() as cur:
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
            (target_schema, tgt_table),
        )
        return tuple(r[0] for r in cur.fetchall())


def _canonical_type_match(existing_type: str, target_type: str) -> bool:
    return existing_type.strip().lower() == target_type.strip().lower()


def _create_table_sql(
    schema_name: str | None,
    table_name: str,
    meta: TableMetadata,
    *,
    temp: bool = False,
    include_pk: bool = True,
) -> sql.Composed:
    defs: list[sql.Composable] = [_column_ddl(c) for c in meta.columns]
    if include_pk and meta.pk_columns:
        pk_idents = sql.SQL(", ").join(sql.Identifier(c) for c in meta.pk_columns)
        defs.append(sql.SQL("PRIMARY KEY ({})").format(pk_idents))
    if temp:
        return sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
            sql.Identifier(table_name),
            sql.SQL(", ").join(defs),
        )
    assert schema_name is not None
    return sql.SQL("CREATE TABLE {}.{} ({})").format(
        sql.Identifier(schema_name),
        sql.Identifier(table_name),
        sql.SQL(", ").join(defs),
    )


def _spool_source_copy(
    src_conn: Any,
    select_query: sql.Composable,
    buf: Any,
    *,
    copy_timeout_ms: int | None = None,
) -> None:
    """Copy a source query into ``buf`` without holding a warehouse transaction open."""
    copy_out = sql.SQL("COPY ({}) TO STDOUT WITH (FORMAT csv)").format(select_query)
    with src_conn.cursor() as src_cur:
        if copy_timeout_ms is not None and src_conn.autocommit:
            # Raise statement_timeout at session level in autocommit mode (never
            # inside an explicit BEGIN transaction: once Postgres flushes COPY
            # into TCP buffers, an explicit tx becomes idle-in-transaction while
            # the client drains the stream and would be killed by
            # idle_in_transaction_session_timeout).
            src_cur.execute("SELECT set_config('statement_timeout', %s, false)", (str(copy_timeout_ms),))
            try:
                src_cur.copy_expert(copy_out.as_string(src_conn), buf)
            finally:
                if not src_conn.closed:
                    try:
                        src_cur.execute("RESET statement_timeout")
                    except Exception:
                        pass
        else:
            src_cur.copy_expert(copy_out.as_string(src_conn), buf)
    buf.seek(0)


def _copy_buf_to_warehouse(
    wh_cur: Any,
    dest_table: sql.Composable,
    dest_columns: tuple[str, ...],
    buf: Any,
) -> int:
    col_list = sql.SQL(", ").join(sql.Identifier(c) for c in dest_columns)
    copy_in = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv)").format(dest_table, col_list)
    wh_cur.copy_expert(copy_in.as_string(wh_cur.connection), buf)
    return max(0, wh_cur.rowcount)


def _stream_copy_query(
    src_conn: Any,
    wh_cur: Any,
    select_query: sql.Composable,
    dest_table: sql.Composable,
    dest_columns: tuple[str, ...],
    *,
    copy_timeout_ms: int | None = None,
) -> int:
    """Stream rows via CSV COPY through a bounded SpooledTemporaryFile."""
    with tempfile.SpooledTemporaryFile(max_size=_SPOOLED_MAX_BYTES, mode="w+b") as buf:
        _spool_source_copy(src_conn, select_query, buf, copy_timeout_ms=copy_timeout_ms)
        return _copy_buf_to_warehouse(wh_cur, dest_table, dest_columns, buf)


def _distinct_expr(alias: str, col: ColumnSpec) -> sql.Composable:
    """Render a comparable column expression for ``IS DISTINCT FROM`` (casting ``json``/``xml``)."""
    ident = sql.SQL("{}.{}").format(sql.SQL(alias), sql.Identifier(col.name))
    base = normalize_pg_base_type(col.target_type).rstrip("[]").strip()
    if base in _NON_COMPARABLE_PG_TYPES:
        return sql.SQL("{}::text").format(ident)
    return ident


def _upsert_from_temp(
    wh_cur: Any,
    target_schema: str,
    tgt_table: str,
    temp_table: str,
    meta: TableMetadata,
) -> int:
    col_idents = sql.SQL(", ").join(sql.Identifier(c.name) for c in meta.columns)
    pk_idents = sql.SQL(", ").join(sql.Identifier(c) for c in meta.pk_columns)
    non_pk_cols = [c for c in meta.columns if c.name not in meta.pk_columns]
    tgt_ref = sql.SQL("{}.{}").format(sql.Identifier(target_schema), sql.Identifier(tgt_table))

    if non_pk_cols:
        set_clause = sql.SQL(", ").join(
            sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c.name), sql.Identifier(c.name))
            for c in non_pk_cols
        )
        tgt_tuple = sql.SQL(", ").join(_distinct_expr("t", c) for c in non_pk_cols)
        exc_tuple = sql.SQL(", ").join(_distinct_expr("EXCLUDED", c) for c in non_pk_cols)
        stmt = sql.SQL(
            "INSERT INTO {} AS t ({}) SELECT {} FROM {} "
            "ON CONFLICT ({}) DO UPDATE SET {} "
            "WHERE ({}) IS DISTINCT FROM ({})"
        ).format(
            tgt_ref,
            col_idents,
            col_idents,
            sql.Identifier(temp_table),
            pk_idents,
            set_clause,
            tgt_tuple,
            exc_tuple,
        )
    else:
        stmt = sql.SQL(
            "INSERT INTO {} ({}) SELECT {} FROM {} ON CONFLICT ({}) DO NOTHING"
        ).format(tgt_ref, col_idents, col_idents, sql.Identifier(temp_table), pk_idents)
    wh_cur.execute(stmt)
    return max(0, wh_cur.rowcount)


def _delete_missing_pks(
    src_conn: Any,
    wh_cur: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    *,
    copy_timeout_ms: int | None = None,
) -> int:
    """Deterministically remove rows deleted at source using a PK-only anti-join."""
    if not meta.pk_columns:
        return 0
    col_map = meta.column_map
    pk_specs = tuple(col_map[c] for c in meta.pk_columns)
    pk_temp = f"__orchard_pks_{hashlib.sha256(f'{target_schema}.{tgt_table}'.encode()).hexdigest()[:12]}"
    pk_defs = sql.SQL(", ").join(_column_ddl(c) for c in pk_specs)
    wh_cur.execute(sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(sql.Identifier(pk_temp), pk_defs))

    src_select = sql.SQL("SELECT {} FROM {}.{}").format(
        sql.SQL(", ").join(_select_expr(c) for c in pk_specs),
        sql.Identifier(meta.schema_name),
        sql.Identifier(meta.table_name),
    )
    _stream_copy_query(
        src_conn,
        wh_cur,
        src_select,
        sql.Identifier(pk_temp),
        meta.pk_columns,
        copy_timeout_ms=copy_timeout_ms,
    )

    pk_idx_cols = sql.SQL(", ").join(sql.Identifier(c) for c in meta.pk_columns)
    wh_cur.execute(sql.SQL("CREATE INDEX ON {} ({})").format(sql.Identifier(pk_temp), pk_idx_cols))

    join_cond = sql.SQL(" AND ").join(
        sql.SQL("t.{} = s.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in meta.pk_columns
    )
    wh_cur.execute(
        sql.SQL("DELETE FROM {}.{} AS t WHERE NOT EXISTS (SELECT 1 FROM {} AS s WHERE {})").format(
            sql.Identifier(target_schema),
            sql.Identifier(tgt_table),
            sql.Identifier(pk_temp),
            join_cond,
        )
    )
    return max(0, wh_cur.rowcount)


def _fetch_max_watermark(wh_cur: Any, target_schema: str, tgt_table: str, col_name: str) -> str | None:
    wh_cur.execute(
        sql.SQL("SELECT MAX({})::text FROM {}.{}").format(
            sql.Identifier(col_name),
            sql.Identifier(target_schema),
            sql.Identifier(tgt_table),
        )
    )
    row = wh_cur.fetchone()
    return row[0] if row and row[0] is not None else None


_COMMENT_TOKEN_RE = re.compile(r"[^A-Za-z0-9_.:-]+")


def orchard_schema_comment(
    target: OrchardSyncTarget,
    status_counts: dict[str, int] | None = None,
) -> str:
    """The ``COMMENT ON SCHEMA`` text for a schema orchard_sync owns.

    Names only the Orchard project slug, database ID, and optional status counts:
    never a host, login or password.
    """
    slug = _COMMENT_TOKEN_RE.sub("-", target.project_slug or "").strip("-") or "unknown"
    database_id = _COMMENT_TOKEN_RE.sub("-", target.database_id or "").strip("-") or "unknown"
    base = (
        f"Orchard project {slug}: near-real-time mirror of the program's Orchard Postgres "
        f"database, managed by orchard_sync (Orchard database {database_id})."
    )
    if status_counts is not None:
        ordered_keys = (
            STATUS_SYNCING,
            STATUS_DRIFT_PAUSED,
            STATUS_PENDING_INITIAL_REVIEW,
            STATUS_EXCLUDED,
        )
        parts = [f"{k}={status_counts.get(k, 0)}" for k in ordered_keys]
        if status_counts.get(STATUS_ERROR, 0) > 0:
            parts.append(f"{STATUS_ERROR}={status_counts[STATUS_ERROR]}")
        return f"{base} Status: {', '.join(parts)}."
    return base


def _update_existing_schema_comment(wh_conn: Any, target_schema: str, comment: str) -> None:
    """Update ``COMMENT ON SCHEMA`` if the schema exists and its comment differs."""
    with wh_conn.cursor() as cur:
        cur.execute(
            "SELECT pg_catalog.obj_description(oid, 'pg_namespace') "
            "FROM pg_catalog.pg_namespace WHERE nspname = %s",
            (target_schema,),
        )
        row = cur.fetchone()
        if row is None or row[0] == comment:
            return
    try:
        with wh_conn.cursor() as cur:
            cur.execute(
                sql.SQL("COMMENT ON SCHEMA {} IS %s").format(sql.Identifier(target_schema)),
                (comment,),
            )
        wh_conn.commit()
    except pg_errors.InsufficientPrivilege:
        wh_conn.rollback()
        logger.warning("Cannot set the comment on schema %s: not its owner", target_schema)


def orchard_table_comment(
    target: OrchardSyncTarget,
    source_schema: str,
    table_name: str,
    *,
    excluded_columns: Iterable[str] = (),
    redacted_columns: Iterable[str] = (),
    pending_columns: Iterable[str] = (),
) -> str:
    """Concise provenance ``COMMENT ON TABLE`` for a healthy synced Orchard table.

    Names only the Orchard project slug, database name, source schema/table, and
    any excluded/redacted column names, plus new source columns withheld until a
    review approves them: never a host, login, password, or row data.
    """
    slug = _COMMENT_TOKEN_RE.sub("-", target.project_slug or "").strip("-") or "unknown"
    db_name = _COMMENT_TOKEN_RE.sub("-", target.db_name or "").strip("-") or "unknown"
    src_schema = _COMMENT_TOKEN_RE.sub("-", source_schema or "").strip("-") or "public"
    clean_table = (
        "".join(ch for ch in (table_name or "") if ord(ch) >= 32 and ord(ch) != 0x7F).strip()
        or "unknown"
    )
    parts = [f"Synced from Orchard ({slug}/{db_name}, source table {src_schema}.{clean_table})."]
    pending = sorted({c for c in pending_columns if c})
    excl = sorted({c for c in excluded_columns if c} - set(pending))
    if excl:
        parts.append(f"Excluded secret columns: {', '.join(excl)}.")
    redacted = sorted({c for c in redacted_columns if c})
    if redacted:
        parts.append(f"Redacted columns: {', '.join(redacted)}.")
    if pending:
        parts.append(f"New source columns not synced until reviewed: {', '.join(pending)}.")
    return " ".join(parts)


def _ensure_table_comment(
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    comment: str,
) -> bool:
    """Set ``COMMENT ON TABLE`` only when the table exists and its comment differs.

    Uses ``obj_description(oid, 'pg_class') IS DISTINCT FROM %s`` so steady-state
    no-op passes execute zero ``COMMENT ON TABLE`` DDL. Returns True if DDL ran.
    """
    with wh_conn.cursor() as cur:
        cur.execute(
            """
            SELECT pg_catalog.obj_description(c.oid, 'pg_class') IS DISTINCT FROM %s
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'p')
            """,
            (comment, target_schema, tgt_table),
        )
        row = cur.fetchone()
        if row is None or not row[0]:
            if not getattr(wh_conn, "autocommit", False):
                wh_conn.rollback()
            return False
    try:
        with wh_conn.cursor() as cur:
            cur.execute(
                sql.SQL("COMMENT ON TABLE {}.{} IS %s").format(
                    sql.Identifier(target_schema),
                    sql.Identifier(tgt_table),
                ),
                (comment,),
            )
        wh_conn.commit()
        return True
    except pg_errors.InsufficientPrivilege:
        wh_conn.rollback()
        logger.warning("Cannot set comment on %s.%s: not its owner", target_schema, tgt_table)
        return False


def _set_table_drift_comment(
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    drift_detected_at: datetime,
    drift_summary: str,
) -> None:
    """Set a ``[DRIFT PAUSED ...]`` comment on an existing warehouse table."""
    banner = (
        f"{DRIFT_BANNER_PREFIX} since {drift_detected_at.isoformat()}] "
        f"Schema drift detected ({drift_summary}). Sync paused pending re-approval."
    )
    _ensure_table_comment(wh_conn, target_schema, tgt_table, banner)


def _warehouse_table_exists(wh_conn: Any, target_schema: str, tgt_table: str) -> bool:
    """Return True when ``target_schema.tgt_table`` exists in the warehouse."""
    with wh_conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(format('%%I.%%I', %s, %s)) IS NOT NULL",
            (target_schema, tgt_table),
        )
        row = cur.fetchone()
        return bool(row and row[0])


def _drop_warehouse_table_if_exists(wh_conn: Any, target_schema: str, tgt_table: str) -> bool:
    """Drop ``target_schema.tgt_table`` if present; zero-DDL when already absent.

    Also drops any unfinished ``ops`` staging copy of it, so excluding or
    dropping a table half-way through a chunked rebuild leaves nothing behind.
    """
    _drop_stage_tables(wh_conn, target_schema, tgt_table)
    if not _warehouse_table_exists(wh_conn, target_schema, tgt_table):
        return False
    with wh_conn.cursor() as cur:
        cur.execute(
            sql.SQL("DROP TABLE IF EXISTS {}.{} CASCADE").format(
                sql.Identifier(target_schema),
                sql.Identifier(tgt_table),
            )
        )
    wh_conn.commit()
    return True


def _set_table_pending_review_comment(
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
) -> None:
    """Set a ``[PENDING INITIAL REVIEW]`` banner on a pre-existing unreviewed warehouse table."""
    banner = (
        f"{PENDING_REVIEW_BANNER_PREFIX}] "
        "This warehouse table predates fail-closed Orchard approval and is not being synced "
        "pending initial schema review."
    )
    _ensure_table_comment(wh_conn, target_schema, tgt_table, banner)


def _ensure_target_schema_exists(
    wh_conn: Any,
    target_schema: str,
    comment: str | None = None,
) -> None:
    """Create the target schema if absent and keep its comment current.

    Steady-state probes run zero DDL: nothing is executed when the schema exists and
    already carries ``comment``.
    """
    with wh_conn.cursor() as cur:
        cur.execute(
            "SELECT pg_catalog.obj_description(oid, 'pg_namespace') "
            "FROM pg_catalog.pg_namespace WHERE nspname = %s",
            (target_schema,),
        )
        row = cur.fetchone()
        if row is not None and (comment is None or row[0] == comment):
            return
        if row is None:
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(target_schema)))
    wh_conn.commit()
    if comment is None:
        return
    try:
        with wh_conn.cursor() as cur:
            cur.execute(
                sql.SQL("COMMENT ON SCHEMA {} IS %s").format(sql.Identifier(target_schema)),
                (comment,),
            )
        wh_conn.commit()
    except pg_errors.InsufficientPrivilege:
        # A schema this login does not own: the sync can still write into it.
        wh_conn.rollback()
        logger.warning("Cannot set the comment on schema %s: not its owner", target_schema)


_TABLE_GRANTS_SQL = """
SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(a.grantee) END,
       a.privilege_type,
       a.is_grantable
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) a
WHERE n.nspname = %(schema)s AND c.relname = %(table)s AND a.grantee <> c.relowner
UNION
SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(a.grantee) END,
       a.privilege_type,
       a.is_grantable
FROM pg_catalog.pg_default_acl d
JOIN pg_catalog.pg_namespace n ON n.oid = d.defaclnamespace
CROSS JOIN LATERAL pg_catalog.aclexplode(d.defaclacl) a
WHERE n.nspname = %(schema)s
  AND d.defaclobjtype = 'r'
  AND d.defaclrole = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = current_user)
  AND a.grantee <> d.defaclrole
ORDER BY 1, 2
"""


def _grants_to_keep(cur: Any, target_schema: str, tgt_table: str) -> list[tuple[str, str, bool]]:
    """Privileges a rebuilt ``target_schema.tgt_table`` must carry over.

    A rebuild builds the table in ``ops`` and moves it in, so the target schema's
    default privileges (``ALTER DEFAULT PRIVILEGES IN SCHEMA``) never apply and
    the replaced table's own grants go with it. Returns ``(grantee, privilege,
    grantable)`` for both: the old table's grants to roles other than its owner,
    and this login's default table privileges in the target schema (a Metabase
    read grant, for example).
    """
    cur.execute(_TABLE_GRANTS_SQL, {"schema": target_schema, "table": tgt_table})
    return [(str(r[0]), str(r[1]), bool(r[2])) for r in cur.fetchall()]


_TABLE_PRIVILEGES = frozenset(
    {"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"}
)


def _apply_grants(cur: Any, target_schema: str, tgt_table: str, grants: list[tuple[str, str, bool]]) -> None:
    for grantee, privilege, grantable in grants:
        if privilege not in _TABLE_PRIVILEGES:
            raise ValueError(f"Unexpected table privilege {privilege!r} on {target_schema}.{tgt_table}")
        role = sql.SQL("PUBLIC") if grantee == "PUBLIC" else sql.Identifier(grantee)
        cur.execute(
            sql.SQL("GRANT {} ON TABLE {}.{} TO {}{}").format(
                sql.SQL(privilege),
                sql.Identifier(target_schema),
                sql.Identifier(tgt_table),
                role,
                sql.SQL(" WITH GRANT OPTION") if grantable else sql.SQL(""),
            )
        )


def _stage_prefix(target_schema: str, tgt_table: str) -> str:
    table_digest = hashlib.sha256(f"{target_schema}.{tgt_table}".encode("utf-8")).hexdigest()[:12]
    return f"{_STAGING_TABLE_PREFIX}{table_digest}_"


def _chunked_stage_name(target_schema: str, tgt_table: str, meta: TableMetadata) -> str:
    """Deterministic ``ops`` staging name for a chunked rebuild, so a later run can resume it."""
    schema_digest = hashlib.sha256(meta.schema_hash.encode("utf-8")).hexdigest()[:8]
    return f"{_stage_prefix(target_schema, tgt_table)}c{schema_digest}"


def _drop_stage_tables(wh_conn: Any, target_schema: str, tgt_table: str) -> list[str]:
    """Drop ``ops`` staging tables left over for ``target_schema.tgt_table``."""
    prefix = _stage_prefix(target_schema, tgt_table)
    with wh_conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'ops'
              AND c.relkind = 'r'
              AND left(c.relname, %s) = %s
            ORDER BY c.relname
            """,
            (len(prefix), prefix),
        )
        names = [r[0] for r in cur.fetchall()]
        for name in names:
            cur.execute(sql.SQL("DROP TABLE IF EXISTS ops.{}").format(sql.Identifier(name)))
    if names:
        wh_conn.commit()
        logger.info("Dropped leftover staging tables for %s.%s: %s", target_schema, tgt_table, names)
    return names


def _swap_stage_into_target(
    cur: Any,
    target_schema: str,
    tgt_table: str,
    stage_name: str,
    meta: TableMetadata,
) -> None:
    """Replace ``target_schema.tgt_table`` with ``ops.stage_name`` (caller commits)."""
    cur.execute(
        "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = %s",
        (target_schema,),
    )
    if cur.fetchone() is None:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(target_schema)))
    grants = _grants_to_keep(cur, target_schema, tgt_table)
    # Drop the old table BEFORE moving the staged table into target_schema
    # (inside the same transaction, so atomic to readers) so PK index names
    # never collide across repeated schema-change rebuilds.
    cur.execute(
        sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
            sql.Identifier(target_schema),
            sql.Identifier(tgt_table),
        )
    )
    cur.execute(
        sql.SQL("ALTER TABLE ops.{} SET SCHEMA {}").format(
            sql.Identifier(stage_name),
            sql.Identifier(target_schema),
        )
    )
    cur.execute(
        sql.SQL("ALTER TABLE {}.{} RENAME TO {}").format(
            sql.Identifier(target_schema),
            sql.Identifier(stage_name),
            sql.Identifier(tgt_table),
        )
    )
    if meta.pk_columns:
        desired_pkey = truncate_pg_identifier(tgt_table, suffix="_pkey")
        cur.execute(
            sql.SQL("ALTER TABLE {}.{} RENAME CONSTRAINT {} TO {}").format(
                sql.Identifier(target_schema),
                sql.Identifier(tgt_table),
                sql.Identifier(f"{stage_name}_pkey"),
                sql.Identifier(desired_pkey),
            )
        )
    _apply_grants(cur, target_schema, tgt_table, grants)


def _rebuild_via_ops_staging(
    src_conn: Any,
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    *,
    copy_timeout_ms: int | None = None,
) -> int:
    """Create a fresh table in ``ops``, populate via COPY, and atomically swap into target schema."""
    stage_name = f"{_stage_prefix(target_schema, tgt_table)}{secrets.token_hex(4)}"
    src_select = sql.SQL("SELECT {} FROM {}.{}").format(
        sql.SQL(", ").join(_select_expr(c) for c in meta.columns),
        sql.Identifier(meta.schema_name),
        sql.Identifier(meta.table_name),
    )
    dest_cols = tuple(c.name for c in meta.columns)
    # Release any read transaction and spool from source BEFORE opening the
    # warehouse write transaction so slow source reads cannot trip Postgres
    # idle_in_transaction_session_timeout.
    if not getattr(wh_conn, "autocommit", False):
        wh_conn.rollback()
    _drop_stage_tables(wh_conn, target_schema, tgt_table)
    with tempfile.SpooledTemporaryFile(max_size=_SPOOLED_MAX_BYTES, mode="w+b") as buf:
        _spool_source_copy(src_conn, src_select, buf, copy_timeout_ms=copy_timeout_ms)
        with wh_conn.cursor() as cur:
            cur.execute(_create_table_sql("ops", stage_name, meta, temp=False, include_pk=True))
            copied = _copy_buf_to_warehouse(
                cur,
                sql.SQL("ops.{}").format(sql.Identifier(stage_name)),
                dest_cols,
                buf,
            )
            _swap_stage_into_target(cur, target_schema, tgt_table, stage_name, meta)
    wh_conn.commit()
    return copied


# --- Chunked copies of large tables -------------------------------------------
#
# A single COPY of a table with tens of millions of rows cannot finish inside
# the source and warehouse statement timeouts (5 minutes each), and a run is
# killed after 30 minutes. Tables with a single integer primary key and at
# least ``copy_chunk_rows`` live rows are therefore copied in key order, one
# range of ``copy_chunk_rows`` rows at a time:
#
#   SELECT ... WHERE pk > <last copied pk> ORDER BY pk LIMIT <chunk rows>
#
# Each range is its own source COPY and its own warehouse transaction, which
# also records how far the copy got in ``ops.orchard_chunked_copy_progress``.
# When the database's budget for the run (``chunked_copy_budget_s``) is used up
# the copy stops after the current range and the next run resumes from the
# recorded key. A rebuild fills a staging table in ``ops`` and swaps it in only
# after the last range, so readers keep the old table until then. A reconcile
# upserts each range into the live table and deletes the target rows in that
# key range the source no longer has; the first range has no lower bound and
# the last none above, so together the ranges cover every key.

CHUNK_MODE_REBUILD = "rebuild"
CHUNK_MODE_RECONCILE = "reconcile"


@dataclass(frozen=True)
class ChunkedCopyPlan:
    database_id: str
    source_schema: str
    table_name: str
    pk_column: str
    chunk_rows: int
    deadline: float | None  # time.monotonic() value; None means no budget
    progress: ChunkedCopyProgress | None
    # For incremental_updated_at tables: the column whose source maximum is
    # read before the first range, so changes made during a copy that spans
    # runs are picked up by the next incremental pass.
    watermark_column: str | None = None


@dataclass(frozen=True)
class ChunkedCopyOutcome:
    complete: bool
    rows_copied: int
    rows_deleted: int
    last_pk: int | None
    start_watermark: str | None


def chunk_pk_column(meta: TableMetadata) -> str | None:
    """Return the primary-key column a chunked copy can key on, if the table has one.

    Only a single, unredacted integer primary key qualifies: integer order is
    the same in the source and the warehouse, so key ranges line up exactly.
    """
    if len(meta.pk_columns) != 1:
        return None
    col = meta.column_map.get(meta.pk_columns[0])
    if col is None or col.redact_rules or col.needs_text_cast:
        return None
    if normalize_pg_base_type(col.pg_type) not in _INTEGER_PK_TYPES:
        return None
    return col.name


def plan_chunked_copy(
    meta: TableMetadata,
    stats: TableStats,
    settings: SyncSettings,
    *,
    database_id: str,
    progress: ChunkedCopyProgress | None,
    deadline: float | None,
    watermark_column: str | None = None,
) -> ChunkedCopyPlan | None:
    """Return a chunked-copy plan for a large keyed table (or one with a copy in progress)."""
    pk_col = chunk_pk_column(meta)
    if pk_col is None:
        return None
    if stats.n_live_tup < settings.copy_chunk_rows and progress is None:
        return None
    return ChunkedCopyPlan(
        database_id=database_id,
        source_schema=stats.schema_name,
        table_name=stats.table_name,
        pk_column=pk_col,
        chunk_rows=settings.copy_chunk_rows,
        deadline=deadline,
        progress=progress,
        watermark_column=watermark_column,
    )


def _chunk_select(meta: TableMetadata, pk_col: str, after_pk: int | None, limit: int) -> sql.Composable:
    where = (
        sql.SQL(" WHERE {} > {}").format(sql.Identifier(pk_col), sql.Literal(int(after_pk)))
        if after_pk is not None
        else sql.SQL("")
    )
    return sql.SQL("SELECT {} FROM {}.{}{} ORDER BY {} LIMIT {}").format(
        sql.SQL(", ").join(_select_expr(c) for c in meta.columns),
        sql.Identifier(meta.schema_name),
        sql.Identifier(meta.table_name),
        where,
        sql.Identifier(pk_col),
        sql.Literal(int(limit)),
    )


def _pk_range_condition(alias: str | None, pk_col: str, after_pk: int | None, upto_pk: int | None) -> sql.Composable:
    ident = (
        sql.SQL("{}.{}").format(sql.Identifier(alias), sql.Identifier(pk_col))
        if alias
        else sql.Identifier(pk_col)
    )
    parts: list[sql.Composable] = []
    if after_pk is not None:
        parts.append(sql.SQL("{} > {}").format(ident, sql.Literal(int(after_pk))))
    if upto_pk is not None:
        parts.append(sql.SQL("{} <= {}").format(ident, sql.Literal(int(upto_pk))))
    if not parts:
        return sql.SQL("TRUE")
    return sql.SQL(" AND ").join(parts)


def _count_and_max_pk(cur: Any, table: sql.Composable, pk_col: str, after_pk: int | None) -> tuple[int, int | None]:
    cur.execute(
        sql.SQL("SELECT count(*), max({}) FROM {} WHERE {}").format(
            sql.Identifier(pk_col),
            table,
            _pk_range_condition(None, pk_col, after_pk, None),
        )
    )
    row = cur.fetchone()
    return int(row[0]), (int(row[1]) if row[1] is not None else None)


def _source_max_text(src_conn: Any, meta: TableMetadata, col_name: str) -> str | None:
    with src_conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT MAX({})::text FROM {}.{}").format(
                sql.Identifier(col_name),
                sql.Identifier(meta.schema_name),
                sql.Identifier(meta.table_name),
            )
        )
        row = cur.fetchone()
    return row[0] if row and row[0] is not None else None


def _budget_spent(plan: ChunkedCopyPlan, chunks_done: int) -> bool:
    # Always finish at least one range per run so every run makes progress.
    return chunks_done > 0 and plan.deadline is not None and time.monotonic() >= plan.deadline


def _rebuild_via_ops_staging_chunked(
    src_conn: Any,
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    plan: ChunkedCopyPlan,
    *,
    copy_timeout_ms: int | None = None,
) -> ChunkedCopyOutcome:
    """Rebuild a large table range by range into ``ops``, resuming earlier runs' work."""
    stage_name = _chunked_stage_name(target_schema, tgt_table, meta)
    stage_ref = sql.SQL("ops.{}").format(sql.Identifier(stage_name))
    dest_cols = tuple(c.name for c in meta.columns)
    if not getattr(wh_conn, "autocommit", False):
        wh_conn.rollback()

    progress = plan.progress
    resumable = (
        progress is not None
        and progress.mode == CHUNK_MODE_REBUILD
        and progress.schema_hash == meta.schema_hash
        and progress.stage_table == stage_name
        and _warehouse_table_exists(wh_conn, "ops", stage_name)
    )
    if resumable:
        assert progress is not None
        logger.info(
            "Resuming chunked rebuild of %s.%s after %s=%s (%d rows so far)",
            target_schema,
            tgt_table,
            plan.pk_column,
            progress.last_pk,
            progress.rows_copied,
        )
    else:
        _drop_stage_tables(wh_conn, target_schema, tgt_table)
        start_wm = _source_max_text(src_conn, meta, plan.watermark_column) if plan.watermark_column else None
        progress = ChunkedCopyProgress(
            database_id=plan.database_id,
            source_schema=plan.source_schema,
            table_name=plan.table_name,
            mode=CHUNK_MODE_REBUILD,
            schema_hash=meta.schema_hash,
            stage_table=stage_name,
            last_pk=None,
            rows_copied=0,
            rows_deleted=0,
            start_watermark=start_wm,
        )
        with wh_conn.cursor() as cur:
            cur.execute(_create_table_sql("ops", stage_name, meta, temp=False, include_pk=True))
            delete_chunked_copy_progress(cur, plan.database_id, plan.source_schema, plan.table_name)
            write_chunked_copy_progress(cur, progress)
        wh_conn.commit()
    assert progress is not None

    last_pk = progress.last_pk
    rows = progress.rows_copied
    chunks_done = 0
    while True:
        if _budget_spent(plan, chunks_done):
            logger.info(
                "Chunked rebuild of %s.%s paused at %s=%s (%d rows); resumes next run",
                target_schema,
                tgt_table,
                plan.pk_column,
                last_pk,
                rows,
            )
            return ChunkedCopyOutcome(False, rows, 0, last_pk, progress.start_watermark)
        with tempfile.SpooledTemporaryFile(max_size=_SPOOLED_MAX_BYTES, mode="w+b") as buf:
            _spool_source_copy(
                src_conn,
                _chunk_select(meta, plan.pk_column, last_pk, plan.chunk_rows),
                buf,
                copy_timeout_ms=copy_timeout_ms,
            )
            with wh_conn.cursor() as cur:
                _copy_buf_to_warehouse(cur, stage_ref, dest_cols, buf)
                n, chunk_max = _count_and_max_pk(cur, stage_ref, plan.pk_column, last_pk)
                if chunk_max is not None:
                    last_pk = chunk_max
                rows += n
                progress = replace(progress, last_pk=last_pk, rows_copied=rows)
                write_chunked_copy_progress(cur, progress)
        wh_conn.commit()
        chunks_done += 1
        if n < plan.chunk_rows:
            break

    with wh_conn.cursor() as cur:
        _swap_stage_into_target(cur, target_schema, tgt_table, stage_name, meta)
        delete_chunked_copy_progress(cur, plan.database_id, plan.source_schema, plan.table_name)
    wh_conn.commit()
    return ChunkedCopyOutcome(True, rows, 0, last_pk, progress.start_watermark)


def _sync_full_in_place_chunked(
    src_conn: Any,
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    plan: ChunkedCopyPlan,
    *,
    copy_timeout_ms: int | None = None,
) -> ChunkedCopyOutcome:
    """Reconcile a large keyed table in place, one primary-key range per transaction."""
    temp_name = f"__orchard_full_{hashlib.sha256(f'{target_schema}.{tgt_table}'.encode()).hexdigest()[:12]}"
    temp_ref = sql.Identifier(temp_name)
    dest_cols = tuple(c.name for c in meta.columns)
    pk = sql.Identifier(plan.pk_column)
    if not getattr(wh_conn, "autocommit", False):
        wh_conn.rollback()

    progress = plan.progress
    resumable = (
        progress is not None
        and progress.mode == CHUNK_MODE_RECONCILE
        and progress.schema_hash == meta.schema_hash
    )
    if resumable:
        assert progress is not None
        logger.info(
            "Resuming chunked reconcile of %s.%s after %s=%s",
            target_schema,
            tgt_table,
            plan.pk_column,
            progress.last_pk,
        )
    else:
        _drop_stage_tables(wh_conn, target_schema, tgt_table)
        start_wm = _source_max_text(src_conn, meta, plan.watermark_column) if plan.watermark_column else None
        progress = ChunkedCopyProgress(
            database_id=plan.database_id,
            source_schema=plan.source_schema,
            table_name=plan.table_name,
            mode=CHUNK_MODE_RECONCILE,
            schema_hash=meta.schema_hash,
            stage_table=None,
            last_pk=None,
            rows_copied=0,
            rows_deleted=0,
            start_watermark=start_wm,
        )
        with wh_conn.cursor() as cur:
            delete_chunked_copy_progress(cur, plan.database_id, plan.source_schema, plan.table_name)
            write_chunked_copy_progress(cur, progress)
        wh_conn.commit()
    assert progress is not None

    last_pk = progress.last_pk
    upserted_total = progress.rows_copied
    deleted_total = progress.rows_deleted
    chunks_done = 0
    while True:
        if _budget_spent(plan, chunks_done):
            logger.info(
                "Chunked reconcile of %s.%s paused at %s=%s; resumes next run",
                target_schema,
                tgt_table,
                plan.pk_column,
                last_pk,
            )
            return ChunkedCopyOutcome(False, upserted_total, deleted_total, last_pk, progress.start_watermark)
        with tempfile.SpooledTemporaryFile(max_size=_SPOOLED_MAX_BYTES, mode="w+b") as buf:
            _spool_source_copy(
                src_conn,
                _chunk_select(meta, plan.pk_column, last_pk, plan.chunk_rows),
                buf,
                copy_timeout_ms=copy_timeout_ms,
            )
            with wh_conn.cursor() as cur:
                cur.execute(_create_table_sql(None, temp_name, meta, temp=True, include_pk=False))
                _copy_buf_to_warehouse(cur, temp_ref, dest_cols, buf)
                n, chunk_max = _count_and_max_pk(cur, temp_ref, plan.pk_column, None)
                is_last = n < plan.chunk_rows
                upserted_total += _upsert_from_temp(cur, target_schema, tgt_table, temp_name, meta)
                cur.execute(sql.SQL("CREATE INDEX ON {} ({})").format(temp_ref, pk))
                cur.execute(sql.SQL("ANALYZE {}").format(temp_ref))
                # The range this chunk covers: (last_pk, chunk_max], open-ended
                # above for the last chunk so rows past the source's end go too.
                upto = None if is_last else chunk_max
                cur.execute(
                    sql.SQL(
                        "DELETE FROM {}.{} AS t WHERE {} "
                        "AND NOT EXISTS (SELECT 1 FROM {} AS s WHERE s.{} = t.{})"
                    ).format(
                        sql.Identifier(target_schema),
                        sql.Identifier(tgt_table),
                        _pk_range_condition("t", plan.pk_column, last_pk, upto),
                        temp_ref,
                        pk,
                        pk,
                    )
                )
                deleted_total += max(0, cur.rowcount)
                if chunk_max is not None:
                    last_pk = chunk_max
                if is_last:
                    delete_chunked_copy_progress(cur, plan.database_id, plan.source_schema, plan.table_name)
                else:
                    progress = replace(
                        progress, last_pk=last_pk, rows_copied=upserted_total, rows_deleted=deleted_total
                    )
                    write_chunked_copy_progress(cur, progress)
        wh_conn.commit()
        chunks_done += 1
        if is_last:
            return ChunkedCopyOutcome(True, upserted_total, deleted_total, last_pk, progress.start_watermark)


def _ensure_target_table_compatible(
    src_conn: Any,
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    *,
    copy_timeout_ms: int | None = None,
    chunk_plan: ChunkedCopyPlan | None = None,
) -> tuple[bool, int, ChunkedCopyOutcome | None]:
    """Ensure the target table exists with compatible columns & PK.

    Returns ``(was_rebuilt, rows_copied_if_rebuilt, chunked_outcome)``. Additive
    safe columns are applied in place via ``ALTER TABLE ADD COLUMN IF NOT EXISTS``
    (preserving OID, views, and grants). Missing tables or incompatible
    type/PK/column drops trigger a clean atomic rebuild via ``ops`` staging;
    with ``chunk_plan`` the rebuild is chunked and ``chunked_outcome`` says
    whether it finished in this run (the old table stays until it does).
    """

    def _rebuild() -> tuple[bool, int, ChunkedCopyOutcome | None]:
        if chunk_plan is not None:
            outcome = _rebuild_via_ops_staging_chunked(
                src_conn,
                wh_conn,
                target_schema,
                tgt_table,
                meta,
                chunk_plan,
                copy_timeout_ms=copy_timeout_ms,
            )
            return True, outcome.rows_copied, outcome
        copied = _rebuild_via_ops_staging(
            src_conn,
            wh_conn,
            target_schema,
            tgt_table,
            meta,
            copy_timeout_ms=copy_timeout_ms,
        )
        return True, copied, None

    existing = _existing_target_columns(wh_conn, target_schema, tgt_table)
    if existing is None:
        return _rebuild()

    existing_pk = _existing_target_pk(wh_conn, target_schema, tgt_table)
    desired_map = meta.column_map
    removed_cols = set(existing) - set(desired_map) - WAREHOUSE_MANAGED_COLUMNS
    type_changed = any(
        not _canonical_type_match(existing[name], col.target_type)
        for name, col in desired_map.items()
        if name in existing
    )
    if removed_cols or type_changed or existing_pk != meta.pk_columns:
        return _rebuild()

    added_cols = [col for col in meta.columns if col.name not in existing]
    if added_cols:
        with wh_conn.cursor() as cur:
            for col in added_cols:
                cur.execute(
                    sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS {}").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(tgt_table),
                        _column_ddl(col),
                    )
                )
        wh_conn.commit()
    return False, 0, None


def _sync_full_in_place(
    src_conn: Any,
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    *,
    copy_timeout_ms: int | None = None,
) -> tuple[int, int]:
    """Atomically reconcile an existing table in place, preserving its OID and views."""
    temp_name = f"__orchard_full_{hashlib.sha256(f'{target_schema}.{tgt_table}'.encode()).hexdigest()[:12]}"
    src_select = sql.SQL("SELECT {} FROM {}.{}").format(
        sql.SQL(", ").join(_select_expr(c) for c in meta.columns),
        sql.Identifier(meta.schema_name),
        sql.Identifier(meta.table_name),
    )
    dest_cols = tuple(c.name for c in meta.columns)
    if not getattr(wh_conn, "autocommit", False):
        wh_conn.rollback()
    with tempfile.SpooledTemporaryFile(max_size=_SPOOLED_MAX_BYTES, mode="w+b") as buf:
        _spool_source_copy(src_conn, src_select, buf, copy_timeout_ms=copy_timeout_ms)
        with wh_conn.cursor() as cur:
            cur.execute(_create_table_sql(None, temp_name, meta, temp=True, include_pk=False))
            copied = _copy_buf_to_warehouse(cur, sql.Identifier(temp_name), dest_cols, buf)
            if meta.pk_columns:
                upserted = _upsert_from_temp(cur, target_schema, tgt_table, temp_name, meta)
                pk_idx_cols = sql.SQL(", ").join(sql.Identifier(c) for c in meta.pk_columns)
                cur.execute(sql.SQL("CREATE INDEX ON {} ({})").format(sql.Identifier(temp_name), pk_idx_cols))
                join_cond = sql.SQL(" AND ").join(
                    sql.SQL("t.{} = s.{}").format(sql.Identifier(c), sql.Identifier(c))
                    for c in meta.pk_columns
                )
                cur.execute(
                    sql.SQL("DELETE FROM {}.{} AS t WHERE NOT EXISTS (SELECT 1 FROM {} AS s WHERE {})").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(tgt_table),
                        sql.Identifier(temp_name),
                        join_cond,
                    )
                )
                deleted = max(0, cur.rowcount)
            else:
                cur.execute(
                    sql.SQL("DELETE FROM {}.{}").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(tgt_table),
                    )
                )
                col_idents = sql.SQL(", ").join(sql.Identifier(c.name) for c in meta.columns)
                cur.execute(
                    sql.SQL("INSERT INTO {}.{} ({}) SELECT {} FROM {}").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(tgt_table),
                        col_idents,
                        col_idents,
                        sql.Identifier(temp_name),
                    )
                )
                upserted = copied
                deleted = 0
    wh_conn.commit()
    return upserted, deleted


def _sync_incremental_updated_at(
    src_conn: Any,
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    watermark_col: str,
    last_watermark: str,
    overlap_s: int,
    *,
    check_deletes: bool,
    copy_timeout_ms: int | None = None,
) -> tuple[int, int, str | None]:
    temp_name = f"__orchard_inc_{hashlib.sha256(f'{target_schema}.{tgt_table}'.encode()).hexdigest()[:12]}"
    dest_cols = tuple(c.name for c in meta.columns)
    wm_spec = meta.column_map[watermark_col]
    wm_base = normalize_pg_base_type(wm_spec.pg_type)
    wm_cast = "timestamp" if wm_base == "timestamp without time zone" else "timestamptz"
    src_select = sql.SQL(
        "SELECT {} FROM {}.{} WHERE {} >= ({}::{} - make_interval(secs => {}))"
    ).format(
        sql.SQL(", ").join(_select_expr(c) for c in meta.columns),
        sql.Identifier(meta.schema_name),
        sql.Identifier(meta.table_name),
        sql.Identifier(watermark_col),
        sql.Literal(last_watermark),
        sql.SQL(wm_cast),
        sql.Literal(int(overlap_s)),
    )

    with wh_conn.cursor() as cur:
        cur.execute(_create_table_sql(None, temp_name, meta, temp=True, include_pk=False))
        _stream_copy_query(
            src_conn,
            cur,
            src_select,
            sql.Identifier(temp_name),
            dest_cols,
            copy_timeout_ms=copy_timeout_ms,
        )
        upserted = _upsert_from_temp(cur, target_schema, tgt_table, temp_name, meta)
        deleted = (
            _delete_missing_pks(
                src_conn,
                cur,
                target_schema,
                tgt_table,
                meta,
                copy_timeout_ms=copy_timeout_ms,
            )
            if check_deletes
            else 0
        )
        new_watermark = _fetch_max_watermark(cur, target_schema, tgt_table, watermark_col)
    wh_conn.commit()
    return upserted, deleted, new_watermark


def _sync_incremental_append_id(
    src_conn: Any,
    wh_conn: Any,
    target_schema: str,
    tgt_table: str,
    meta: TableMetadata,
    pk_col: str,
    last_watermark: str,
    *,
    copy_timeout_ms: int | None = None,
    chunk_rows: int | None = None,
    deadline: float | None = None,
) -> tuple[int, str | None, bool]:
    """Append rows with ``pk_col`` above the watermark.

    Returns ``(rows_inserted, new_watermark, caught_up)``.

    With ``chunk_rows`` the new rows are read in key order, ``chunk_rows`` at a
    time, one warehouse transaction each, until a short range shows the source
    is exhausted or ``deadline`` passes (after at least one range). Stopping
    early is safe: the next run continues from the warehouse's new maximum key
    (``caught_up`` is False then).
    """
    temp_name = f"__orchard_app_{hashlib.sha256(f'{target_schema}.{tgt_table}'.encode()).hexdigest()[:12]}"
    dest_cols = tuple(c.name for c in meta.columns)
    col_idents = sql.SQL(", ").join(sql.Identifier(c.name) for c in meta.columns)
    after = int(last_watermark)
    inserted_total = 0
    chunks_done = 0
    caught_up = False
    while True:
        if chunk_rows is not None and chunks_done > 0 and deadline is not None and time.monotonic() >= deadline:
            logger.info(
                "Append-only catch-up of %s.%s paused at %s=%s; resumes next run",
                target_schema,
                tgt_table,
                pk_col,
                after,
            )
            break
        src_select = sql.SQL("SELECT {} FROM {}.{} WHERE {} > {}::bigint").format(
            sql.SQL(", ").join(_select_expr(c) for c in meta.columns),
            sql.Identifier(meta.schema_name),
            sql.Identifier(meta.table_name),
            sql.Identifier(pk_col),
            sql.Literal(after),
        )
        if chunk_rows is not None:
            src_select = sql.SQL("{} ORDER BY {} LIMIT {}").format(
                src_select, sql.Identifier(pk_col), sql.Literal(int(chunk_rows))
            )
        with wh_conn.cursor() as cur:
            cur.execute(_create_table_sql(None, temp_name, meta, temp=True, include_pk=False))
            _stream_copy_query(
                src_conn,
                cur,
                src_select,
                sql.Identifier(temp_name),
                dest_cols,
                copy_timeout_ms=copy_timeout_ms,
            )
            n, chunk_max = _count_and_max_pk(cur, sql.Identifier(temp_name), pk_col, None)
            cur.execute(
                sql.SQL("INSERT INTO {}.{} ({}) SELECT {} FROM {} ON CONFLICT ({}) DO NOTHING").format(
                    sql.Identifier(target_schema),
                    sql.Identifier(tgt_table),
                    col_idents,
                    col_idents,
                    sql.Identifier(temp_name),
                    sql.Identifier(pk_col),
                )
            )
            inserted_total += max(0, cur.rowcount)
        wh_conn.commit()
        chunks_done += 1
        if chunk_max is not None:
            after = max(after, chunk_max)
        if chunk_rows is None or n < chunk_rows:
            caught_up = True
            break

    with wh_conn.cursor() as cur:
        new_watermark = _fetch_max_watermark(cur, target_schema, tgt_table, pk_col)
    wh_conn.commit()
    return inserted_total, new_watermark, caught_up


def _sync_one_table(
    src_conn: Any,
    wh_conn: Any,
    target: OrchardSyncTarget,
    stats: TableStats,
    prev: TableSyncState | None,
    settings: SyncSettings,
    *,
    now: datetime,
    reconcile_due: bool,
    stats_reset_changed: bool,
    stats_reliable: bool = True,
    copy_conn: Any | None = None,
    db_approval: TableApproval | None = None,
    approval: TableApproval | None = None,
    live_columns: dict[str, str] | None = None,
    existing_status: TableStatusRecord | None = None,
    copy_deadline: float | None = None,
    chunk_progress: ChunkedCopyProgress | None = None,
) -> TableSyncResult:
    tgt_table = target_table_name(stats.schema_name, stats.table_name)
    live_fp = (
        compute_table_schema_fingerprint(live_columns.items())
        if live_columns is not None
        else None
    )

    # 1. Database-level exclusion
    if db_approval is not None and db_approval.db_action == "exclude_db":
        reason = db_approval.rationale or "Database excluded by approval"
        _drop_warehouse_table_if_exists(wh_conn, target.target_schema, tgt_table)
        upsert_table_status(
            wh_conn,
            TableStatusRecord(
                database_id=target.database_id,
                target_schema=target.target_schema,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                warehouse_table_name=tgt_table,
                sync_status=STATUS_EXCLUDED,
                status_reason=reason,
                live_schema_fingerprint=live_fp,
                approved_schema_fingerprint=None,
                drift_detected_at=None,
                drift_diff_json=None,
                excluded_columns=(),
                redacted_columns=(),
                last_synced_at=existing_status.last_synced_at if existing_status else (prev.last_synced_at if prev else None),
                approval_id=db_approval.approval_id,
                approval_version=db_approval.version,
                ops_run_ref=db_approval.ops_run_ref,
            ),
        )
        save_table_state(
            wh_conn,
            TableSyncState(
                database_id=target.database_id,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                strategy=STRATEGY_SKIPPED,
                pk_columns=(),
                watermark_column=None,
                last_watermark=None,
                last_n_tup_ins=stats.n_tup_ins,
                last_n_tup_upd=stats.n_tup_upd,
                last_n_tup_del=stats.n_tup_del,
                last_live_tup=stats.n_live_tup,
                schema_hash=None,
                excluded_columns={},
                excluded_reason=reason,
                last_synced_at=prev.last_synced_at if prev else None,
                last_reconciled_at=prev.last_reconciled_at if prev else None,
                rows_synced_last_run=0,
                approval_id=db_approval.approval_id,
                approval_version=db_approval.version,
            ),
        )
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="skipped_excluded",
            strategy=STRATEGY_SKIPPED,
            reason=reason,
        )

    # 2. Fail-closed: no approval -> pending_initial_review (never create or write table)
    if approval is None:
        _set_table_pending_review_comment(wh_conn, target.target_schema, tgt_table)
        upsert_table_status(
            wh_conn,
            TableStatusRecord(
                database_id=target.database_id,
                target_schema=target.target_schema,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                warehouse_table_name=tgt_table,
                sync_status=STATUS_PENDING_INITIAL_REVIEW,
                status_reason="Awaiting initial approval",
                live_schema_fingerprint=live_fp,
                approved_schema_fingerprint=None,
                drift_detected_at=None,
                drift_diff_json=None,
                excluded_columns=(),
                redacted_columns=(),
                last_synced_at=existing_status.last_synced_at if existing_status else (prev.last_synced_at if prev else None),
                approval_id=None,
                approval_version=None,
                ops_run_ref=None,
            ),
        )
        save_table_state(
            wh_conn,
            TableSyncState(
                database_id=target.database_id,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                strategy=STRATEGY_SKIPPED,
                pk_columns=(),
                watermark_column=None,
                last_watermark=None,
                last_n_tup_ins=stats.n_tup_ins,
                last_n_tup_upd=stats.n_tup_upd,
                last_n_tup_del=stats.n_tup_del,
                last_live_tup=stats.n_live_tup,
                schema_hash=None,
                excluded_columns={},
                excluded_reason=STATUS_PENDING_INITIAL_REVIEW,
                last_synced_at=prev.last_synced_at if prev else None,
                last_reconciled_at=prev.last_reconciled_at if prev else None,
                rows_synced_last_run=0,
            ),
        )
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="skipped_pending_review",
            strategy=STRATEGY_SKIPPED,
            reason=STATUS_PENDING_INITIAL_REVIEW,
        )

    # 3. Table-level exclusion
    if approval.table_action == "exclude":
        reason = approval.rationale or "Excluded by approval"
        _drop_warehouse_table_if_exists(wh_conn, target.target_schema, tgt_table)
        upsert_table_status(
            wh_conn,
            TableStatusRecord(
                database_id=target.database_id,
                target_schema=target.target_schema,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                warehouse_table_name=tgt_table,
                sync_status=STATUS_EXCLUDED,
                status_reason=reason,
                live_schema_fingerprint=live_fp,
                approved_schema_fingerprint=approval.table_schema_fingerprint,
                drift_detected_at=None,
                drift_diff_json=None,
                excluded_columns=(),
                redacted_columns=(),
                last_synced_at=existing_status.last_synced_at if existing_status else (prev.last_synced_at if prev else None),
                approval_id=approval.approval_id,
                approval_version=approval.version,
                ops_run_ref=approval.ops_run_ref,
            ),
        )
        save_table_state(
            wh_conn,
            TableSyncState(
                database_id=target.database_id,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                strategy=STRATEGY_SKIPPED,
                pk_columns=(),
                watermark_column=None,
                last_watermark=None,
                last_n_tup_ins=stats.n_tup_ins,
                last_n_tup_upd=stats.n_tup_upd,
                last_n_tup_del=stats.n_tup_del,
                last_live_tup=stats.n_live_tup,
                schema_hash=None,
                excluded_columns={},
                excluded_reason=reason,
                last_synced_at=prev.last_synced_at if prev else None,
                last_reconciled_at=prev.last_reconciled_at if prev else None,
                rows_synced_last_run=0,
                approval_id=approval.approval_id,
                approval_version=approval.version,
            ),
        )
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="skipped_excluded",
            strategy=STRATEGY_SKIPPED,
            reason=reason,
        )

    # 4. Approved (table_action == 'include'): check schema drift BEFORE counter-skip!
    raw_meta: TableMetadata | None = None
    if live_columns is None or live_fp is None:
        raw_meta = introspect_table(src_conn, stats.schema_name, stats.table_name)
        live_columns = {c.name: c.pg_type for c in raw_meta.columns}
        live_fp = raw_meta.table_schema_fingerprint

    # Additive-only drift (the table only gained columns) keeps syncing the
    # approved columns under their approved rules; the new columns are withheld
    # (apply_approval_to_metadata leaves out unlisted columns) and the table stays
    # in the review queue through drift_diff_json until an approval covers them.
    pending_new_columns: tuple[str, ...] = ()
    drift_diff: dict[str, list[dict[str, Any]]] | None = None
    drift_ts: datetime | None = None
    if live_fp != approval.table_schema_fingerprint:
        drift_diff = compute_drift_diff(approval.column_rules, live_columns)
        drift_ts = drift_detected_since(existing_status, now)
        record_drift_events_if_missing(
            wh_conn,
            database_id=target.database_id,
            target_schema=target.target_schema,
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            drift_diff=drift_diff,
            now=now,
        )
        pending_new_columns = (
            additive_drift_new_columns(
                approval.column_rules, approval.table_schema_fingerprint, live_columns
            )
            or ()
        )

    if drift_diff is not None and drift_ts is not None and not pending_new_columns:
        # Incompatible drift (removed, renamed or retyped columns): pause.
        drift_summary = format_drift_summary(drift_diff)
        _set_table_drift_comment(
            wh_conn,
            target.target_schema,
            tgt_table,
            drift_ts,
            drift_summary,
        )
        excluded_col_names = tuple(
            sorted(c for c, r in approval.column_rules.items() if r.get("action") == "exclude")
        )
        redacted_col_names = tuple(
            sorted(c for c, r in approval.column_rules.items() if r.get("action") == "redact_regex")
        )
        upsert_table_status(
            wh_conn,
            TableStatusRecord(
                database_id=target.database_id,
                target_schema=target.target_schema,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                warehouse_table_name=tgt_table,
                sync_status=STATUS_DRIFT_PAUSED,
                status_reason=f"Schema drift detected: {drift_summary}",
                live_schema_fingerprint=live_fp,
                approved_schema_fingerprint=approval.table_schema_fingerprint,
                drift_detected_at=drift_ts,
                drift_diff_json=drift_diff,
                excluded_columns=excluded_col_names,
                redacted_columns=redacted_col_names,
                last_synced_at=existing_status.last_synced_at if existing_status else (prev.last_synced_at if prev else None),
                approval_id=approval.approval_id,
                approval_version=approval.version,
                ops_run_ref=approval.ops_run_ref,
            ),
        )
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="drift_paused",
            strategy=STRATEGY_SKIPPED,
            reason=f"schema_drift: {drift_summary}",
        )

    withheld_columns = frozenset(pending_new_columns)
    pending_status_reason = (
        format_pending_columns_reason(pending_new_columns) if pending_new_columns else None
    )

    def _record_pending_new_columns() -> None:
        """On paths that copy nothing, still put withheld new columns in the review queue.

        Only a ``syncing`` row (or none) is touched: an ``error`` or ``drift_paused``
        row is already in front of a reviewer and is cleared by the next full pass.
        """
        if not pending_new_columns:
            return
        if existing_status is not None and (
            existing_status.sync_status != STATUS_SYNCING
            or (
                existing_status.drift_diff_json == drift_diff
                and existing_status.status_reason == pending_status_reason
                and existing_status.live_schema_fingerprint == live_fp
                and existing_status.approved_schema_fingerprint == approval.table_schema_fingerprint
                and str(existing_status.approval_id) == str(approval.approval_id)
                and existing_status.approval_version == approval.version
            )
        ):
            return
        upsert_table_status(
            wh_conn,
            TableStatusRecord(
                database_id=target.database_id,
                target_schema=target.target_schema,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                warehouse_table_name=tgt_table,
                sync_status=STATUS_SYNCING,
                status_reason=pending_status_reason,
                live_schema_fingerprint=live_fp,
                approved_schema_fingerprint=approval.table_schema_fingerprint,
                drift_detected_at=drift_ts,
                drift_diff_json=drift_diff,
                excluded_columns=tuple(
                    sorted(c for c, r in approval.column_rules.items() if r.get("action") == "exclude")
                ),
                redacted_columns=tuple(
                    sorted(c for c, r in approval.column_rules.items() if r.get("action") == "redact_regex")
                ),
                last_synced_at=(
                    existing_status.last_synced_at
                    if existing_status
                    else (prev.last_synced_at if prev else None)
                ),
                approval_id=approval.approval_id,
                approval_version=approval.version,
                ops_run_ref=approval.ops_run_ref,
            ),
        )

    approval_changed = (
        prev is None
        or prev.strategy == STRATEGY_SKIPPED
        or prev.approval_id != approval.approval_id
        or prev.approval_version != approval.version
        or (existing_status is not None and existing_status.sync_status in (STATUS_DRIFT_PAUSED, STATUS_ERROR))
    )
    counters_dirty = (not stats_reliable) or table_counters_changed(prev, stats)
    if (
        prev is not None
        and not approval_changed
        and not counters_dirty
        and not reconcile_due
        and not stats_reset_changed
    ):
        excluded_col_names = sorted(
            (
                (
                    set(prev.excluded_columns.keys())
                    | {c for c, r in approval.column_rules.items() if r.get("action") == "exclude"}
                )
                & set(live_columns)
            )
            - withheld_columns
        )
        redacted_col_names = sorted(
            c for c, r in approval.column_rules.items() if r.get("action") == "redact_regex"
        )
        _ensure_table_comment(
            wh_conn,
            target.target_schema,
            tgt_table,
            orchard_table_comment(
                target,
                stats.schema_name,
                stats.table_name,
                excluded_columns=excluded_col_names,
                redacted_columns=redacted_col_names,
                pending_columns=pending_new_columns,
            ),
        )
        _record_pending_new_columns()
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="skipped_unchanged",
            strategy=prev.strategy,
            excluded_columns=prev.excluded_columns,
        )

    if raw_meta is None:
        raw_meta = introspect_table(src_conn, stats.schema_name, stats.table_name)
    meta = drop_inventory_secret_columns(
        apply_approval_to_metadata(raw_meta, approval),
        target.target_schema,
        tgt_table,
    )
    plan: StrategyPlan = choose_table_strategy(
        meta,
        stats,
        small_table_row_threshold=settings.small_table_row_threshold,
        stats_reliable=stats_reliable,
    )
    if plan.strategy == STRATEGY_SKIPPED:
        _drop_warehouse_table_if_exists(wh_conn, target.target_schema, tgt_table)
        upsert_table_status(
            wh_conn,
            TableStatusRecord(
                database_id=target.database_id,
                target_schema=target.target_schema,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                warehouse_table_name=tgt_table,
                sync_status=STATUS_EXCLUDED,
                status_reason=plan.reason,
                live_schema_fingerprint=live_fp,
                approved_schema_fingerprint=approval.table_schema_fingerprint,
                # Withheld new columns stay in the review queue even here.
                drift_detected_at=drift_ts if pending_new_columns else None,
                drift_diff_json=drift_diff if pending_new_columns else None,
                excluded_columns=tuple(sorted(set(meta.excluded_columns) - withheld_columns)),
                redacted_columns=meta.redacted_columns,
                last_synced_at=prev.last_synced_at if prev else None,
                approval_id=approval.approval_id,
                approval_version=approval.version,
                ops_run_ref=approval.ops_run_ref,
            ),
        )
        save_table_state(
            wh_conn,
            TableSyncState(
                database_id=target.database_id,
                source_schema=stats.schema_name,
                table_name=stats.table_name,
                strategy=STRATEGY_SKIPPED,
                pk_columns=(),
                watermark_column=None,
                last_watermark=None,
                last_n_tup_ins=stats.n_tup_ins,
                last_n_tup_upd=stats.n_tup_upd,
                last_n_tup_del=stats.n_tup_del,
                last_live_tup=stats.n_live_tup,
                schema_hash=meta.schema_hash,
                excluded_columns=meta.excluded_columns,
                excluded_reason=plan.reason,
                last_synced_at=prev.last_synced_at if prev else None,
                last_reconciled_at=prev.last_reconciled_at if prev else None,
                rows_synced_last_run=0,
                approval_id=approval.approval_id,
                approval_version=approval.version,
            ),
        )
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="skipped_excluded",
            strategy=STRATEGY_SKIPPED,
            excluded_columns=meta.excluded_columns,
            reason=plan.reason,
        )

    # Throttle large unindexed mutable tables unless a reconcile or re-approval is due.
    if (
        plan.is_large_unindexed
        and prev is not None
        and prev.last_synced_at is not None
        and not approval_changed
        and not reconcile_due
        and not stats_reset_changed
        and (now - prev.last_synced_at).total_seconds() < settings.large_unindexed_interval_s
    ):
        _ensure_table_comment(
            wh_conn,
            target.target_schema,
            tgt_table,
            orchard_table_comment(
                target,
                stats.schema_name,
                stats.table_name,
                excluded_columns=meta.excluded_columns.keys(),
                redacted_columns=meta.redacted_columns,
                pending_columns=pending_new_columns,
            ),
        )
        _record_pending_new_columns()
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="skipped_unchanged",
            strategy=plan.strategy,
            excluded_columns=meta.excluded_columns,
            reason="large_unindexed_throttled",
        )

    read_conn = copy_conn or src_conn
    copy_timeout_ms = settings.source_copy_statement_timeout_ms
    chunk_plan = plan_chunked_copy(
        meta,
        stats,
        settings,
        database_id=target.database_id,
        progress=chunk_progress,
        deadline=copy_deadline,
        watermark_column=(
            plan.watermark_column if plan.strategy == STRATEGY_INCREMENTAL_UPDATED_AT else None
        ),
    )
    if chunk_progress is not None and chunk_plan is None:
        # The table no longer qualifies for a chunked copy (its key changed):
        # forget the unfinished one so it stops marking the table as due.
        _drop_stage_tables(wh_conn, target.target_schema, tgt_table)
        with wh_conn.cursor() as cur:
            delete_chunked_copy_progress(cur, target.database_id, stats.schema_name, stats.table_name)
        wh_conn.commit()
        chunk_progress = None
    rebuilt, rebuilt_rows, chunk_outcome = _ensure_target_table_compatible(
        read_conn,
        wh_conn,
        target.target_schema,
        tgt_table,
        meta,
        copy_timeout_ms=copy_timeout_ms,
        chunk_plan=chunk_plan,
    )

    rows_synced = 0
    rows_deleted = 0
    new_watermark = prev.last_watermark if prev else None
    did_full_reconcile = False
    counters = stats  # change counters recorded with this pass
    updated_at_incremental_ok = (
        plan.strategy == STRATEGY_INCREMENTAL_UPDATED_AT
        and prev is not None
        and prev.last_watermark is not None
        and bool(plan.watermark_column)
    )
    append_id_incremental_ok = (
        stats_reliable
        and plan.strategy == STRATEGY_INCREMENTAL_APPEND_ID
        and prev is not None
        and prev.last_watermark is not None
        and bool(plan.watermark_column)
        and stats.n_tup_upd == prev.last_n_tup_upd
        and stats.n_tup_del == prev.last_n_tup_del
    )
    needs_full_copy = (
        reconcile_due
        or stats_reset_changed
        or prev is None
        or prev.schema_hash != meta.schema_hash
        or approval_changed
        or (chunk_progress is not None and chunk_progress.mode == CHUNK_MODE_RECONCILE)
        or not (updated_at_incremental_ok or append_id_incremental_ok)
    )

    if not rebuilt and needs_full_copy and chunk_plan is not None:
        chunk_outcome = _sync_full_in_place_chunked(
            read_conn,
            wh_conn,
            target.target_schema,
            tgt_table,
            meta,
            chunk_plan,
            copy_timeout_ms=copy_timeout_ms,
        )

    if chunk_outcome is not None and not chunk_outcome.complete:
        # The run's budget ran out part-way through a chunked copy. What is done
        # is committed and the next run resumes it. Table state and status stay
        # as they were until it finishes (for a rebuild, readers keep the old
        # table until the swap); withheld new columns still reach the queue.
        _record_pending_new_columns()
        return TableSyncResult(
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            target_table=tgt_table,
            action="copy_in_progress",
            strategy=plan.strategy,
            rows_synced=chunk_outcome.rows_copied,
            rows_deleted=chunk_outcome.rows_deleted,
            excluded_columns=meta.excluded_columns,
            reason=(
                f"chunked_{CHUNK_MODE_REBUILD if rebuilt else CHUNK_MODE_RECONCILE}_in_progress: "
                f"{chunk_outcome.rows_copied} rows through "
                f"{chunk_plan.pk_column if chunk_plan else 'pk'}={chunk_outcome.last_pk}"
            ),
        )

    if rebuilt or chunk_outcome is not None:
        if chunk_outcome is not None:
            rows_synced, rows_deleted = chunk_outcome.rows_copied, chunk_outcome.rows_deleted
        else:
            rows_synced = rebuilt_rows
        did_full_reconcile = True
        if (
            chunk_outcome is not None
            and chunk_outcome.start_watermark is not None
            and plan.strategy == STRATEGY_INCREMENTAL_UPDATED_AT
            and plan.watermark_column
        ):
            # A chunked copy that spans runs is not one snapshot: a row changed
            # after its range was copied keeps its old values here, and its new
            # updated_at can be below the copy's maximum. Re-read everything
            # changed since the source maximum taken before the first range
            # (an indexed range read) before trusting the watermark.
            catch_up_rows, _, new_watermark = _sync_incremental_updated_at(
                read_conn,
                wh_conn,
                target.target_schema,
                tgt_table,
                meta,
                plan.watermark_column,
                chunk_outcome.start_watermark,
                settings.watermark_overlap_s,
                check_deletes=False,
                copy_timeout_ms=copy_timeout_ms,
            )
            rows_synced += catch_up_rows
        elif plan.watermark_column:
            with wh_conn.cursor() as cur:
                new_watermark = _fetch_max_watermark(
                    cur, target.target_schema, tgt_table, plan.watermark_column
                )
    elif needs_full_copy:
        rows_synced, rows_deleted = _sync_full_in_place(
            read_conn,
            wh_conn,
            target.target_schema,
            tgt_table,
            meta,
            copy_timeout_ms=copy_timeout_ms,
        )
        did_full_reconcile = True
        if plan.watermark_column:
            with wh_conn.cursor() as cur:
                new_watermark = _fetch_max_watermark(
                    cur, target.target_schema, tgt_table, plan.watermark_column
                )
    elif updated_at_incremental_ok:
        assert prev is not None and prev.last_watermark is not None and plan.watermark_column
        deletes_changed = (not stats_reliable) or (stats.n_tup_del != prev.last_n_tup_del)
        rows_synced, rows_deleted, new_watermark = _sync_incremental_updated_at(
            read_conn,
            wh_conn,
            target.target_schema,
            tgt_table,
            meta,
            plan.watermark_column,
            prev.last_watermark,
            settings.watermark_overlap_s,
            check_deletes=deletes_changed,
            copy_timeout_ms=copy_timeout_ms,
        )
    else:
        assert prev is not None and prev.last_watermark is not None and plan.watermark_column
        rows_synced, new_watermark, caught_up = _sync_incremental_append_id(
            read_conn,
            wh_conn,
            target.target_schema,
            tgt_table,
            meta,
            plan.watermark_column,
            prev.last_watermark,
            copy_timeout_ms=copy_timeout_ms,
            chunk_rows=settings.copy_chunk_rows,
            deadline=copy_deadline,
        )
        if not caught_up:
            # Keep the counters of the last complete pass, so the next run sees
            # a change and appends the rest even if nothing new arrives.
            counters = TableStats(
                stats.schema_name,
                stats.table_name,
                prev.last_n_tup_ins,
                prev.last_n_tup_upd,
                prev.last_n_tup_del,
                prev.last_live_tup,
            )

    _ensure_table_comment(
        wh_conn,
        target.target_schema,
        tgt_table,
        orchard_table_comment(
            target,
            stats.schema_name,
            stats.table_name,
            excluded_columns=meta.excluded_columns.keys(),
            redacted_columns=meta.redacted_columns,
            pending_columns=pending_new_columns,
        ),
    )
    save_table_state(
        wh_conn,
        TableSyncState(
            database_id=target.database_id,
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            strategy=plan.strategy,
            pk_columns=meta.pk_columns,
            watermark_column=plan.watermark_column,
            last_watermark=new_watermark,
            last_n_tup_ins=counters.n_tup_ins,
            last_n_tup_upd=counters.n_tup_upd,
            last_n_tup_del=counters.n_tup_del,
            last_live_tup=counters.n_live_tup,
            schema_hash=meta.schema_hash,
            excluded_columns=meta.excluded_columns,
            excluded_reason=None,
            last_synced_at=now,
            last_reconciled_at=now if did_full_reconcile else (prev.last_reconciled_at if prev else None),
            rows_synced_last_run=rows_synced,
            approval_id=approval.approval_id,
            approval_version=approval.version,
        ),
    )
    upsert_table_status(
        wh_conn,
        TableStatusRecord(
            database_id=target.database_id,
            target_schema=target.target_schema,
            source_schema=stats.schema_name,
            table_name=stats.table_name,
            warehouse_table_name=tgt_table,
            sync_status=STATUS_SYNCING,
            status_reason=pending_status_reason,
            live_schema_fingerprint=live_fp,
            approved_schema_fingerprint=approval.table_schema_fingerprint,
            # Set only while new columns are withheld: keeps the table in the review queue.
            drift_detected_at=drift_ts if pending_new_columns else None,
            drift_diff_json=drift_diff if pending_new_columns else None,
            excluded_columns=tuple(sorted(set(meta.excluded_columns) - withheld_columns)),
            redacted_columns=meta.redacted_columns,
            last_synced_at=now,
            approval_id=approval.approval_id,
            approval_version=approval.version,
            ops_run_ref=approval.ops_run_ref,
        ),
    )
    return TableSyncResult(
        source_schema=stats.schema_name,
        table_name=stats.table_name,
        target_table=tgt_table,
        action="synced",
        strategy=plan.strategy,
        rows_synced=rows_synced,
        rows_deleted=rows_deleted,
        excluded_columns=meta.excluded_columns,
        reason=plan.reason,
    )


def _needs_data_copy(
    source_tables: dict[tuple[str, str], TableStats],
    prev_tables: dict[tuple[str, str], TableSyncState],
    *,
    db_approval: TableApproval | None,
    table_approvals: dict[tuple[str, str], TableApproval],
    reconcile_due_keys: set[tuple[str, str]],
    stats_reset_changed: bool,
    stats_reliable: bool,
) -> bool:
    if db_approval is not None and db_approval.db_action == "exclude_db":
        return False
    for key, stats in source_tables.items():
        approval = table_approvals.get(key)
        if approval is None or approval.table_action != "include":
            continue
        prev = prev_tables.get(key)
        if (
            prev is None
            or prev.approval_id != approval.approval_id
            or prev.approval_version != approval.version
            or key in reconcile_due_keys
            or stats_reset_changed
            or not stats_reliable
        ):
            return True
        if table_counters_changed(prev, stats):
            return True
    return False


def sync_target(
    target: OrchardSyncTarget,
    settings: SyncSettings,
    *,
    force_reconcile: bool = False,
    now: datetime | None = None,
    source_host_override: str | None = None,
    source_port_override: int | None = None,
) -> TargetSyncReport:
    """Run one complete probe + fail-closed approval-only sync pass for a single Orchard database."""
    started = time.monotonic()
    run_now = now or datetime.now(timezone.utc)
    wh_conn = None
    src_conn = None
    ro_conn = None
    locked = False
    prev_db_state: DbSyncState | None = None
    redact = (target.password,)

    try:
        wh_conn = _connect_warehouse(settings)
        ensure_orchard_sync_schema(wh_conn)
        ensure_catalog_schema(wh_conn)
        ensure_approvals_schema(wh_conn)
        if not try_advisory_lock_database(wh_conn, target.database_id):
            duration_ms = int((time.monotonic() - started) * 1000)
            logger.info("Skipping %s (%s): another sync holds the advisory lock", target.target_schema, target.database_id)
            return TargetSyncReport(
                database_id=target.database_id,
                target_schema=target.target_schema,
                status="skipped_locked",
                activity_tier=target.sync_tier if target.sync_tier != "auto" else "warm",
                reconciled=False,
                tables_probed=0,
                tables_synced=0,
                tables_unchanged=0,
                tables_skipped=0,
                tables_dropped=0,
                rows_synced=0,
                rows_deleted=0,
                duration_ms=duration_ms,
            )
        locked = True

        prev_db_state = load_db_state(wh_conn, target.database_id)
        prev_tables = load_table_states(wh_conn, target.database_id)
        db_approval, table_approvals = load_current_approvals(wh_conn, target.database_id)
        existing_statuses = load_table_statuses(wh_conn, target.database_id)

        is_db_excluded = db_approval is not None and db_approval.db_action == "exclude_db"
        has_included_table_approval = not is_db_excluded and any(
            app.db_action == "include" and app.table_action == "include"
            for app in table_approvals.values()
        )
        all_prev_tables_excluded = bool(prev_tables) and (
            is_db_excluded
            or all(
                (table_approvals.get(k) is not None and table_approvals[k].table_action == "exclude")
                for k in prev_tables
            )
        )
        if not has_included_table_approval and (not prev_tables or all_prev_tables_excluded):
            if not prev_tables:
                duration_ms = int((time.monotonic() - started) * 1000)
                skip_status = "skipped_excluded" if is_db_excluded else "skipped_unapproved"
                tier = (
                    target.sync_tier
                    if target.sync_tier != "auto"
                    else (prev_db_state.activity_tier if prev_db_state else "warm")
                )
                logger.info(
                    "Skipping %s (%s) without connecting to source: %s",
                    target.target_schema,
                    target.database_id,
                    skip_status,
                )
                return TargetSyncReport(
                    database_id=target.database_id,
                    target_schema=target.target_schema,
                    status=skip_status,
                    activity_tier=tier,
                    reconciled=False,
                    tables_probed=0,
                    tables_synced=0,
                    tables_unchanged=0,
                    tables_skipped=0,
                    tables_dropped=0,
                    rows_synced=0,
                    rows_deleted=0,
                    duration_ms=duration_ms,
                )

            # One-time warehouse-only cleanup: drop explicitly excluded tables and clear
            # ops.orchard_table_sync_state without ever needing to reach the source DB.
            cleanup_results: list[TableSyncResult] = []
            cleanup_errors: list[str] = []
            for key, prev_state in sorted(prev_tables.items()):
                src_schema, tbl_name = key
                tgt_table = target_table_name(src_schema, tbl_name)
                existing_st = existing_statuses.get(key)
                table_app = table_approvals.get(key)
                try:
                    if is_db_excluded:
                        assert db_approval is not None
                        reason = db_approval.rationale or "Database excluded by approval"
                        _drop_warehouse_table_if_exists(wh_conn, target.target_schema, tgt_table)
                        upsert_table_status(
                            wh_conn,
                            TableStatusRecord(
                                database_id=target.database_id,
                                target_schema=target.target_schema,
                                source_schema=src_schema,
                                table_name=tbl_name,
                                warehouse_table_name=tgt_table,
                                sync_status=STATUS_EXCLUDED,
                                status_reason=reason,
                                live_schema_fingerprint=(
                                    existing_st.live_schema_fingerprint if existing_st else None
                                ),
                                approved_schema_fingerprint=None,
                                drift_detected_at=None,
                                drift_diff_json=None,
                                excluded_columns=(),
                                redacted_columns=(),
                                last_synced_at=(
                                    existing_st.last_synced_at
                                    if existing_st
                                    else prev_state.last_synced_at
                                ),
                                approval_id=db_approval.approval_id,
                                approval_version=db_approval.version,
                                ops_run_ref=db_approval.ops_run_ref,
                            ),
                        )
                        delete_table_state(wh_conn, target.database_id, src_schema, tbl_name)
                        cleanup_results.append(
                            TableSyncResult(
                                source_schema=src_schema,
                                table_name=tbl_name,
                                target_table=tgt_table,
                                action="dropped",
                                strategy=prev_state.strategy,
                                reason=reason,
                            )
                        )
                    else:
                        assert table_app is not None and table_app.table_action == "exclude"
                        reason = table_app.rationale or "Excluded by approval"
                        _drop_warehouse_table_if_exists(wh_conn, target.target_schema, tgt_table)
                        upsert_table_status(
                            wh_conn,
                            TableStatusRecord(
                                database_id=target.database_id,
                                target_schema=target.target_schema,
                                source_schema=src_schema,
                                table_name=tbl_name,
                                warehouse_table_name=tgt_table,
                                sync_status=STATUS_EXCLUDED,
                                status_reason=reason,
                                live_schema_fingerprint=(
                                    existing_st.live_schema_fingerprint if existing_st else None
                                ),
                                approved_schema_fingerprint=table_app.table_schema_fingerprint,
                                drift_detected_at=None,
                                drift_diff_json=None,
                                excluded_columns=(),
                                redacted_columns=(),
                                last_synced_at=(
                                    existing_st.last_synced_at
                                    if existing_st
                                    else prev_state.last_synced_at
                                ),
                                approval_id=table_app.approval_id,
                                approval_version=table_app.version,
                                ops_run_ref=table_app.ops_run_ref,
                            ),
                        )
                        delete_table_state(wh_conn, target.database_id, src_schema, tbl_name)
                        cleanup_results.append(
                            TableSyncResult(
                                source_schema=src_schema,
                                table_name=tbl_name,
                                target_table=tgt_table,
                                action="dropped",
                                strategy=prev_state.strategy,
                                reason=reason,
                            )
                        )
                except Exception as exc:
                    wh_conn.rollback()
                    err_msg = sanitize_error_message(exc, secrets_to_redact=redact)
                    cleanup_errors.append(f"cleanup {src_schema}.{tbl_name}: {err_msg}")
                    logger.warning(
                        "Failed cleaning up excluded/unapproved table %s.%s in %s: %s",
                        src_schema,
                        tbl_name,
                        target.target_schema,
                        err_msg,
                    )
                    cleanup_results.append(
                        TableSyncResult(
                            source_schema=src_schema,
                            table_name=tbl_name,
                            target_table=tgt_table,
                            action="error",
                            strategy=prev_state.strategy,
                            reason=err_msg,
                        )
                    )

            final_statuses = load_table_statuses(wh_conn, target.database_id)
            status_counts: dict[str, int] = {}
            for st in final_statuses.values():
                status_counts[st.sync_status] = status_counts.get(st.sync_status, 0) + 1
            _update_existing_schema_comment(
                wh_conn,
                target.target_schema,
                orchard_schema_comment(target, status_counts=status_counts),
            )
            duration_ms = int((time.monotonic() - started) * 1000)
            has_errors = bool(cleanup_errors)
            combined_error = "; ".join(cleanup_errors)[:500] if has_errors else None
            prev_errors = prev_db_state.consecutive_errors if prev_db_state else 0
            tier = compute_activity_tier(run_now, run_now, settings, sync_tier=target.sync_tier)
            save_db_state(
                wh_conn,
                DbSyncState(
                    database_id=target.database_id,
                    target_schema=target.target_schema,
                    project_id=target.project_id,
                    activity_tier=tier,
                    last_probed_at=run_now,
                    last_synced_at=(
                        run_now
                        if not has_errors
                        else (prev_db_state.last_synced_at if prev_db_state else None)
                    ),
                    last_change_at=run_now,
                    last_reconciled_at=prev_db_state.last_reconciled_at if prev_db_state else None,
                    last_stats_reset=prev_db_state.last_stats_reset if prev_db_state else None,
                    table_count=0,
                    rows_synced_last_run=0,
                    last_duration_ms=duration_ms,
                    consecutive_errors=(prev_errors + 1) if has_errors else 0,
                    last_error=combined_error,
                ),
            )
            return TargetSyncReport(
                database_id=target.database_id,
                target_schema=target.target_schema,
                status="error" if has_errors else "ok",
                activity_tier=tier,
                reconciled=False,
                tables_probed=0,
                tables_synced=0,
                tables_unchanged=0,
                tables_skipped=sum(1 for r in cleanup_results if r.action == "skipped_pending_review"),
                tables_dropped=sum(1 for r in cleanup_results if r.action == "dropped"),
                rows_synced=0,
                rows_deleted=0,
                duration_ms=duration_ms,
                table_results=tuple(cleanup_results),
                error=combined_error,
            )

        src_conn = _connect_source(
            target,
            settings,
            host_override=source_host_override,
            port_override=source_port_override,
        )
        src_conn.autocommit = True

        probe: SourceProbeResult = probe_source_stats(src_conn)
        stats_reset = probe.stats_reset
        source_tables = probe.tables
        stats_reliable = not probe.in_recovery
        if not stats_reliable:
            logger.warning(
                "Source %s (%s) reported pg_is_in_recovery()=true; disabling stats-only skip and append-id assumptions",
                target.target_schema,
                target.database_id,
            )

        # Single fast metadata-only pg_catalog pass for live schema fingerprints across all tables.
        live_cols_by_table: dict[tuple[str, str], dict[str, str]] = {}
        for col in introspect_database_columns(src_conn):
            live_cols_by_table.setdefault((col.source_schema, col.table_name), {})[col.column_name] = col.pg_type

        stats_reset_changed = (
            prev_db_state is not None
            and stats_reset is not None
            and prev_db_state.last_stats_reset != stats_reset
        )
        reconcile_due = force_reconcile or is_reconcile_due(
            prev_db_state, stats_reset, run_now, settings
        )
        chunk_progress_by_table = load_chunked_copy_progress(wh_conn, target.database_id)
        # Chunked copies of large tables stop for this run once this passes.
        copy_deadline = started + settings.chunked_copy_budget_s
        reconcile_due_keys = {
            key
            for key in source_tables
            if force_reconcile
            or stats_reset_changed
            or key in chunk_progress_by_table
            or is_table_reconcile_due(prev_tables.get(key), run_now, settings)
        }

        # Offload bulk COPY to the -ro replica only when direct-connected and
        # verified caught up to the primary's WAL LSN captured during probe.
        if (
            source_host_override is None
            and stats_reliable
            and _needs_data_copy(
                source_tables,
                prev_tables,
                db_approval=db_approval,
                table_approvals=table_approvals,
                reconcile_due_keys=reconcile_due_keys,
                stats_reset_changed=stats_reset_changed,
                stats_reliable=stats_reliable,
            )
        ):
            ro_conn = _try_connect_caught_up_replica(target, settings, probe.wal_lsn)

        has_any_approved_include = (
            (db_approval is None or db_approval.db_action != "exclude_db")
            and any(
                table_approvals.get(key) is not None and table_approvals[key].table_action == "include"
                for key in source_tables
            )
        )
        if has_any_approved_include:
            _ensure_target_schema_exists(wh_conn, target.target_schema, comment=None)

        results: list[TableSyncResult] = []
        table_errors: list[str] = []

        # Detect target table name collisions among approved include tables before writing.
        seen_target_names: dict[str, tuple[str, str]] = {}
        colliding_keys: set[tuple[str, str]] = set()
        for key in source_tables:
            app = table_approvals.get(key)
            if (
                (db_approval is not None and db_approval.db_action == "exclude_db")
                or app is None
                or app.table_action != "include"
            ):
                continue
            tgt_name = target_table_name(key[0], key[1])
            if tgt_name in seen_target_names:
                colliding_keys.add(key)
            else:
                seen_target_names[tgt_name] = key

        # Drop tables that were previously mirrored but no longer exist at source.
        for key, prev_state in list(prev_tables.items()):
            if key in source_tables:
                continue
            tgt_table = target_table_name(key[0], key[1])
            if key in probe.non_base_relations:
                # Still at source, but not a base table (a materialized view).
                # Older runs left it in pending review; forget that bookkeeping.
                # Never drop the warehouse table of the same name: the native
                # sync never wrote it (it may be an older mirror's copy).
                delete_table_state(wh_conn, target.database_id, key[0], key[1])
                delete_table_status(wh_conn, target.database_id, key[0], key[1])
                logger.info(
                    "Cleared sync state for %s.%s in %s: not a base table at source",
                    key[0],
                    key[1],
                    target.target_schema,
                )
                continue
            try:
                _drop_warehouse_table_if_exists(wh_conn, target.target_schema, tgt_table)
                delete_table_state(wh_conn, target.database_id, key[0], key[1])
                delete_table_status(wh_conn, target.database_id, key[0], key[1])
                results.append(
                    TableSyncResult(
                        source_schema=key[0],
                        table_name=key[1],
                        target_table=tgt_table,
                        action="dropped",
                        strategy=prev_state.strategy,
                        reason="dropped_at_source",
                    )
                )
            except Exception as exc:
                wh_conn.rollback()
                err_msg = sanitize_error_message(exc, secrets_to_redact=redact)
                table_errors.append(f"drop {key[0]}.{key[1]}: {err_msg}")
                logger.warning(
                    "Failed dropping removed table %s.%s in %s: %s",
                    key[0],
                    key[1],
                    target.target_schema,
                    err_msg,
                )
                results.append(
                    TableSyncResult(
                        source_schema=key[0],
                        table_name=key[1],
                        target_table=tgt_table,
                        action="error",
                        strategy=prev_state.strategy,
                        reason=err_msg,
                    )
                )

        any_change = any(r.action == "dropped" for r in results)
        for key, stats in source_tables.items():
            if key in colliding_keys:
                tgt_table = target_table_name(key[0], key[1])
                other = seen_target_names[tgt_table]
                err_msg = f"Target table name collision {tgt_table!r} with {other[0]}.{other[1]}"
                table_errors.append(f"{key[0]}.{key[1]}: {err_msg}")
                results.append(
                    TableSyncResult(
                        source_schema=key[0],
                        table_name=key[1],
                        target_table=tgt_table,
                        action="error",
                        strategy=STRATEGY_SKIPPED,
                        reason=err_msg,
                    )
                )
                continue

            prev_state = prev_tables.get(key)
            if prev_state is None or not stats_reliable or table_counters_changed(prev_state, stats):
                any_change = True
            table_app = table_approvals.get(key)
            live_cols = live_cols_by_table.get(key)
            existing_st = existing_statuses.get(key)
            try:
                res = _sync_one_table(
                    src_conn,
                    wh_conn,
                    target,
                    stats,
                    prev_state,
                    settings,
                    now=run_now,
                    reconcile_due=key in reconcile_due_keys,
                    stats_reset_changed=stats_reset_changed,
                    stats_reliable=stats_reliable,
                    copy_conn=ro_conn,
                    db_approval=db_approval,
                    approval=table_app,
                    live_columns=live_cols,
                    existing_status=existing_st,
                    copy_deadline=copy_deadline,
                    chunk_progress=chunk_progress_by_table.get(key),
                )
                results.append(res)
            except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
                wh_conn.rollback()
                # Recover once if the source or replica connection dropped mid-stream
                # (e.g. rolling restart or transient network hiccup).
                reconnected = False
                if ro_conn is not None and ro_conn.closed:
                    try:
                        ro_conn.close()
                    except Exception:
                        pass
                    ro_conn = None
                    reconnected = True
                if src_conn.closed:
                    try:
                        src_conn.close()
                    except Exception:
                        pass
                    try:
                        src_conn = _connect_source(
                            target,
                            settings,
                            host_override=source_host_override,
                            port_override=source_port_override,
                        )
                        src_conn.autocommit = True
                        reconnected = True
                    except Exception:
                        reconnected = False
                if reconnected:
                    try:
                        res = _sync_one_table(
                            src_conn,
                            wh_conn,
                            target,
                            stats,
                            prev_state,
                            settings,
                            now=run_now,
                            reconcile_due=key in reconcile_due_keys,
                            stats_reset_changed=stats_reset_changed,
                            stats_reliable=stats_reliable,
                            copy_conn=ro_conn,
                            db_approval=db_approval,
                            approval=table_app,
                            live_columns=live_cols,
                            existing_status=existing_st,
                            copy_deadline=copy_deadline,
                            chunk_progress=load_chunked_copy_progress(wh_conn, target.database_id).get(key),
                        )
                        results.append(res)
                        continue
                    except Exception as retry_exc:
                        wh_conn.rollback()
                        exc = retry_exc
                err_msg = sanitize_error_message(exc, secrets_to_redact=redact)
                tgt_table = target_table_name(stats.schema_name, stats.table_name)
                table_errors.append(f"{stats.schema_name}.{stats.table_name}: {err_msg}")
                logger.warning(
                    "Orchard table sync failed for %s.%s -> %s.%s: %s",
                    stats.schema_name,
                    stats.table_name,
                    target.target_schema,
                    tgt_table,
                    err_msg,
                )
                upsert_table_status(
                    wh_conn,
                    TableStatusRecord(
                        database_id=target.database_id,
                        target_schema=target.target_schema,
                        source_schema=stats.schema_name,
                        table_name=stats.table_name,
                        warehouse_table_name=tgt_table,
                        sync_status=STATUS_ERROR,
                        status_reason=err_msg,
                        live_schema_fingerprint=(
                            compute_table_schema_fingerprint(live_cols.items()) if live_cols else None
                        ),
                        approved_schema_fingerprint=table_app.table_schema_fingerprint if table_app else None,
                        last_synced_at=existing_st.last_synced_at if existing_st else (prev_state.last_synced_at if prev_state else None),
                        approval_id=table_app.approval_id if table_app else None,
                        approval_version=table_app.version if table_app else None,
                        ops_run_ref=table_app.ops_run_ref if table_app else None,
                    ),
                )
                results.append(
                    TableSyncResult(
                        source_schema=stats.schema_name,
                        table_name=stats.table_name,
                        target_table=tgt_table,
                        action="error",
                        strategy=prev_state.strategy if prev_state else STRATEGY_FULL_COPY,
                        reason=err_msg,
                    )
                )
            except Exception as exc:
                wh_conn.rollback()
                err_msg = sanitize_error_message(exc, secrets_to_redact=redact)
                tgt_table = target_table_name(stats.schema_name, stats.table_name)
                table_errors.append(f"{stats.schema_name}.{stats.table_name}: {err_msg}")
                logger.warning(
                    "Orchard table sync failed for %s.%s -> %s.%s: %s",
                    stats.schema_name,
                    stats.table_name,
                    target.target_schema,
                    tgt_table,
                    err_msg,
                )
                upsert_table_status(
                    wh_conn,
                    TableStatusRecord(
                        database_id=target.database_id,
                        target_schema=target.target_schema,
                        source_schema=stats.schema_name,
                        table_name=stats.table_name,
                        warehouse_table_name=tgt_table,
                        sync_status=STATUS_ERROR,
                        status_reason=err_msg,
                        live_schema_fingerprint=(
                            compute_table_schema_fingerprint(live_cols.items()) if live_cols else None
                        ),
                        approved_schema_fingerprint=table_app.table_schema_fingerprint if table_app else None,
                        last_synced_at=existing_st.last_synced_at if existing_st else (prev_state.last_synced_at if prev_state else None),
                        approval_id=table_app.approval_id if table_app else None,
                        approval_version=table_app.version if table_app else None,
                        ops_run_ref=table_app.ops_run_ref if table_app else None,
                    ),
                )
                results.append(
                    TableSyncResult(
                        source_schema=stats.schema_name,
                        table_name=stats.table_name,
                        target_table=tgt_table,
                        action="error",
                        strategy=prev_state.strategy if prev_state else STRATEGY_FULL_COPY,
                        reason=err_msg,
                    )
                )

        # Refresh COMMENT ON SCHEMA with live status counts whenever the target schema exists.
        final_statuses = load_table_statuses(wh_conn, target.database_id)
        status_counts: dict[str, int] = {}
        for st in final_statuses.values():
            status_counts[st.sync_status] = status_counts.get(st.sync_status, 0) + 1
        _update_existing_schema_comment(
            wh_conn,
            target.target_schema,
            orchard_schema_comment(target, status_counts=status_counts),
        )

        tables_synced = sum(1 for r in results if r.action == "synced")
        tables_unchanged = sum(1 for r in results if r.action == "skipped_unchanged")
        tables_skipped = sum(
            1 for r in results if r.action in ("skipped_excluded", "skipped_pending_review", "drift_paused")
        )
        tables_dropped = sum(1 for r in results if r.action == "dropped")
        rows_synced = sum(r.rows_synced for r in results)
        rows_deleted = sum(r.rows_deleted for r in results)
        active_table_count = sum(
            1 for r in results if r.action in ("synced", "skipped_unchanged")
        )

        last_change_at = run_now if any_change else (prev_db_state.last_change_at if prev_db_state else run_now)
        tier = compute_activity_tier(last_change_at, run_now, settings, sync_tier=target.sync_tier)
        duration_ms = int((time.monotonic() - started) * 1000)

        has_errors = bool(table_errors)
        combined_error = "; ".join(table_errors)[:500] if has_errors else None
        prev_errors = prev_db_state.consecutive_errors if prev_db_state else 0

        save_db_state(
            wh_conn,
            DbSyncState(
                database_id=target.database_id,
                target_schema=target.target_schema,
                project_id=target.project_id,
                activity_tier=tier,
                last_probed_at=run_now,
                last_synced_at=run_now if not has_errors else (prev_db_state.last_synced_at if prev_db_state else None),
                last_change_at=last_change_at,
                last_reconciled_at=(
                    run_now
                    if (reconcile_due and not has_errors)
                    else (prev_db_state.last_reconciled_at if prev_db_state else (None if has_errors else run_now))
                ),
                # Record the new stats_reset even when a table failed: every table
                # that synced this run already had its full pass, and a failed
                # table keeps an error status, which sends it through a full pass
                # on its next try. Holding the old value back would instead mark
                # stats_reset_changed on every run and copy every table in full
                # each time until the failing table recovered.
                last_stats_reset=stats_reset,
                table_count=active_table_count,
                rows_synced_last_run=rows_synced,
                last_duration_ms=duration_ms,
                consecutive_errors=(prev_errors + 1) if has_errors else 0,
                last_error=combined_error,
            ),
        )
        return TargetSyncReport(
            database_id=target.database_id,
            target_schema=target.target_schema,
            status="error" if has_errors else "ok",
            activity_tier=tier,
            reconciled=reconcile_due and not has_errors,
            tables_probed=len(source_tables),
            tables_synced=tables_synced,
            tables_unchanged=tables_unchanged,
            tables_skipped=tables_skipped,
            tables_dropped=tables_dropped,
            rows_synced=rows_synced,
            rows_deleted=rows_deleted,
            duration_ms=duration_ms,
            table_results=tuple(results),
            error=combined_error,
        )
    except Exception as exc:
        if wh_conn is not None:
            try:
                wh_conn.rollback()
            except Exception:
                pass
        duration_ms = int((time.monotonic() - started) * 1000)
        err_msg = sanitize_error_message(exc, secrets_to_redact=redact)
        logger.warning("Orchard sync failed for %s (%s): %s", target.target_schema, target.database_id, err_msg)
        if wh_conn is not None:
            try:
                prev_errors = prev_db_state.consecutive_errors if prev_db_state else 0
                tier = (
                    target.sync_tier
                    if target.sync_tier != "auto"
                    else (prev_db_state.activity_tier if prev_db_state else "warm")
                )
                save_db_state(
                    wh_conn,
                    DbSyncState(
                        database_id=target.database_id,
                        target_schema=target.target_schema,
                        project_id=target.project_id,
                        activity_tier=tier,
                        last_probed_at=run_now,
                        last_synced_at=prev_db_state.last_synced_at if prev_db_state else None,
                        last_change_at=prev_db_state.last_change_at if prev_db_state else None,
                        last_reconciled_at=prev_db_state.last_reconciled_at if prev_db_state else None,
                        last_stats_reset=prev_db_state.last_stats_reset if prev_db_state else None,
                        table_count=prev_db_state.table_count if prev_db_state else 0,
                        rows_synced_last_run=0,
                        last_duration_ms=duration_ms,
                        consecutive_errors=prev_errors + 1,
                        last_error=err_msg,
                    ),
                )
            except Exception:
                logger.exception("Failed to record error state for %s", target.target_schema)
        return TargetSyncReport(
            database_id=target.database_id,
            target_schema=target.target_schema,
            status="error",
            activity_tier=prev_db_state.activity_tier if prev_db_state else "warm",
            reconciled=False,
            tables_probed=0,
            tables_synced=0,
            tables_unchanged=0,
            tables_skipped=0,
            tables_dropped=0,
            rows_synced=0,
            rows_deleted=0,
            duration_ms=duration_ms,
            error=err_msg,
        )
    finally:
        if ro_conn is not None:
            try:
                ro_conn.close()
            except Exception:
                pass
        if src_conn is not None:
            try:
                src_conn.close()
            except Exception:
                pass
        if wh_conn is not None:
            if locked:
                release_advisory_lock_database(wh_conn, target.database_id)
            try:
                wh_conn.close()
            except Exception:
                pass


def _sync_target_with_optional_tunnel(
    target: OrchardSyncTarget,
    settings: SyncSettings,
    *,
    force_reconcile: bool,
    now: datetime,
    use_ssh_relay: bool,
    relay_command: list[str] | None = None,
) -> TargetSyncReport:
    if not use_ssh_relay:
        return sync_target(target, settings, force_reconcile=force_reconcile, now=now)
    # Always tunnel to the primary host so pg_stat_user_tables counters are real.
    remote_host = resolve_probe_host(target)
    with SshRelayTunnel(remote_host, target.port, relay_command=relay_command) as tunnel:
        return sync_target(
            target,
            settings,
            force_reconcile=force_reconcile,
            now=now,
            source_host_override=tunnel.local_host,
            source_port_override=tunnel.local_port,
        )


def sync_eligible_target_where_sql(target_alias: str = "t") -> str:
    """Shared SQL predicate matching targets eligible for ``run_cycle`` and ``orchard_data_sync_sensor``.

    A target is eligible when it either:
    - has at least one current non-sentinel ``db_action='include' AND table_action='include'``
      approval (and no current ``exclude_db`` sentinel), OR
    - has leftover rows in ``ops.orchard_table_sync_state`` needing one-time drop cleanup
      (any row when ``exclude_db`` is active, or a non-skipped synced row otherwise).
    """
    return f"""(
        (
            EXISTS (
                SELECT 1 FROM {APPROVALS_TABLE} a
                WHERE a.database_id = {target_alias}.database_id
                  AND a.is_current = TRUE
                  AND a.db_action = 'include'
                  AND a.table_action = 'include'
                  AND NOT (a.source_schema = '*' AND a.table_name = '*')
            )
            AND NOT EXISTS (
                SELECT 1 FROM {APPROVALS_TABLE} d
                WHERE d.database_id = {target_alias}.database_id
                  AND d.is_current = TRUE
                  AND d.source_schema = '*'
                  AND d.table_name = '*'
                  AND d.db_action = 'exclude_db'
            )
        )
        OR EXISTS (
            SELECT 1 FROM {TABLE_STATE_TABLE} ts
            WHERE ts.database_id = {target_alias}.database_id
              AND (
                  ts.strategy <> '{STRATEGY_SKIPPED}'
                  OR EXISTS (
                      SELECT 1 FROM {APPROVALS_TABLE} d
                      WHERE d.database_id = {target_alias}.database_id
                        AND d.is_current = TRUE
                        AND d.source_schema = '*'
                        AND d.table_name = '*'
                        AND d.db_action = 'exclude_db'
                  )
              )
        )
    )"""


def _load_sync_eligible_database_ids(wh_conn: Any) -> set[str]:
    """Database IDs that either have an included table approval or leftover table sync state to clean up."""
    with wh_conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT t.database_id
            FROM {TARGETS_TABLE} t
            WHERE t.enabled = TRUE
              AND {sync_eligible_target_where_sql("t")}
            """
        )
        return {str(row[0]) for row in cur.fetchall()}


def run_cycle(
    settings: SyncSettings,
    *,
    database_ids: list[str] | None = None,
    force_all: bool = False,
    force_reconcile: bool = False,
    use_ssh_relay: bool = False,
    relay_command: list[str] | None = None,
    now: datetime | None = None,
    only_approved: bool = True,
) -> CycleReport:
    """Run one adaptive sync cycle across all due (or explicitly selected) targets.

    When ``only_approved=True`` (the default) and ``database_ids`` is not set,
    only enabled targets that have at least one current ``table_action='include'``
    approval (excluding ``('*', '*')`` sentinels) or leftover rows in
    ``ops.orchard_table_sync_state`` needing one-time drop cleanup are loaded.
    """
    started_at = now or datetime.now(timezone.utc)
    wh_conn = _connect_warehouse(settings)
    try:
        ensure_orchard_sync_schema(wh_conn)
        ensure_approvals_schema(wh_conn)
        targets = load_enabled_targets(wh_conn, settings.encryption_key, database_ids=database_ids)
        if only_approved and not database_ids:
            eligible_ids = _load_sync_eligible_database_ids(wh_conn)
            targets = [t for t in targets if t.database_id in eligible_ids]
        states = load_all_db_states(wh_conn)
    finally:
        wh_conn.close()

    if force_all or database_ids or force_reconcile:
        due = list(targets)
    else:
        due = [
            t
            for t in targets
            if is_target_due(states.get(t.database_id), started_at, settings, sync_tier=t.sync_tier)
        ]

    reports: list[TargetSyncReport] = []
    if due:
        workers = max(1, min(settings.max_concurrency, len(due)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(
                    _sync_target_with_optional_tunnel,
                    target,
                    settings,
                    force_reconcile=force_reconcile,
                    now=started_at,
                    use_ssh_relay=use_ssh_relay,
                    relay_command=relay_command,
                ): target
                for target in due
            }
            for fut in as_completed(futures):
                target = futures[fut]
                try:
                    reports.append(fut.result())
                except Exception as exc:
                    err_msg = sanitize_error_message(exc, secrets_to_redact=(target.password,))
                    logger.warning(
                        "Orchard sync worker raised unexpectedly for %s (%s): %s",
                        target.target_schema,
                        target.database_id,
                        err_msg,
                    )
                    reports.append(
                        TargetSyncReport(
                            database_id=target.database_id,
                            target_schema=target.target_schema,
                            status="error",
                            activity_tier=target.sync_tier if target.sync_tier != "auto" else "warm",
                            reconciled=False,
                            tables_probed=0,
                            tables_synced=0,
                            tables_unchanged=0,
                            tables_skipped=0,
                            tables_dropped=0,
                            rows_synced=0,
                            rows_deleted=0,
                            duration_ms=0,
                            error=err_msg,
                        )
                    )

    reports.sort(key=lambda r: r.target_schema)
    return CycleReport(
        started_at=started_at,
        finished_at=datetime.now(timezone.utc),
        targets_total=len(targets),
        targets_due=len(due),
        reports=tuple(reports),
    )
