"""Warehouse state tables (private.orchard_sync_targets and ops.orchard_*_state)."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from orpheus_engine.defs.secret_columns.purge import ensure_row_security

from .config import OrchardSyncTarget, decrypt_password, encrypt_password

TARGETS_TABLE = "private.orchard_sync_targets"
DB_STATE_TABLE = "ops.orchard_sync_state"
TABLE_STATE_TABLE = "ops.orchard_table_sync_state"
# Progress of a chunked copy (a large table copied in primary-key ranges, one
# transaction per range) that may span several sync runs. See engine.py.
CHUNK_PROGRESS_TABLE = "ops.orchard_chunked_copy_progress"
# Latest outcome of orchard_target_discovery (singleton row), read by status.
DISCOVERY_STATE_TABLE = "ops.orchard_discovery_state"

# orchard_metadata_schedule runs every 15 minutes (*/15 * * * *).
DISCOVERY_INTERVAL_SECONDS = 900
DISCOVERY_STALE_AFTER_SECONDS = 2 * DISCOVERY_INTERVAL_SECONDS
DISCOVERY_ERROR_FAILURE_THRESHOLD = 2
DISCOVERY_ERROR_MAX_CHARS = 500

_DISCOVERY_STATE_DDL = f"""
    CREATE TABLE IF NOT EXISTS {DISCOVERY_STATE_TABLE} (
        singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
        last_run_at TIMESTAMPTZ NOT NULL,
        last_success_at TIMESTAMPTZ,
        enrolled_count INTEGER NOT NULL DEFAULT 0,
        skipped_count INTEGER NOT NULL DEFAULT 0,
        error_count INTEGER NOT NULL DEFAULT 0,
        consecutive_failures INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
"""

_CHUNK_PROGRESS_DDL = f"""
    CREATE TABLE IF NOT EXISTS {CHUNK_PROGRESS_TABLE} (
        database_id TEXT NOT NULL,
        source_schema TEXT NOT NULL,
        table_name TEXT NOT NULL,
        mode TEXT NOT NULL,
        schema_hash TEXT NOT NULL,
        stage_table TEXT,
        last_pk BIGINT,
        rows_copied BIGINT NOT NULL DEFAULT 0,
        rows_deleted BIGINT NOT NULL DEFAULT 0,
        start_watermark TEXT,
        started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (database_id, source_schema, table_name)
    )
"""


@dataclass(frozen=True)
class DiscoveryState:
    last_run_at: datetime
    last_success_at: datetime | None
    enrolled_count: int
    skipped_count: int
    error_count: int
    consecutive_failures: int
    last_error: str | None


@dataclass(frozen=True)
class DbSyncState:
    database_id: str
    target_schema: str
    project_id: str
    activity_tier: str
    last_probed_at: datetime | None
    last_synced_at: datetime | None
    last_change_at: datetime | None
    last_reconciled_at: datetime | None
    last_stats_reset: datetime | None
    table_count: int
    rows_synced_last_run: int
    last_duration_ms: int
    consecutive_errors: int
    last_error: str | None


@dataclass(frozen=True)
class TableSyncState:
    database_id: str
    source_schema: str
    table_name: str
    strategy: str
    pk_columns: tuple[str, ...]
    watermark_column: str | None
    last_watermark: str | None
    last_n_tup_ins: int
    last_n_tup_upd: int
    last_n_tup_del: int
    last_live_tup: int
    schema_hash: str | None
    excluded_columns: dict[str, str]
    excluded_reason: str | None
    last_synced_at: datetime | None
    last_reconciled_at: datetime | None
    rows_synced_last_run: int
    approval_id: str | None = None
    approval_version: int | None = None


def ensure_orchard_sync_schema(conn: Any) -> None:
    """Create ``private.orchard_sync_targets`` (RLS enabled, no policy) and ``ops`` state tables.

    Fast-paths with read-only catalog checks once already initialized so
    concurrent sync workers never take ACCESS EXCLUSIVE DDL locks on steady state,
    while still verifying via ``ensure_row_security`` that neither FORCE RLS nor
    a stray policy exists on ``private.orchard_sync_targets``.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                to_regclass(%s) IS NOT NULL,
                to_regclass(%s) IS NOT NULL,
                to_regclass(%s) IS NOT NULL,
                to_regclass(%s) IS NOT NULL,
                to_regclass(%s) IS NOT NULL
            """,
            (
                TARGETS_TABLE,
                DB_STATE_TABLE,
                TABLE_STATE_TABLE,
                CHUNK_PROGRESS_TABLE,
                DISCOVERY_STATE_TABLE,
            ),
        )
        has_targets, has_db_state, has_tbl_state, has_progress, has_discovery = cur.fetchone()
        if has_targets and has_db_state and has_tbl_state:
            if not has_progress:
                cur.execute(_CHUNK_PROGRESS_DDL)
            if not has_discovery:
                cur.execute(_DISCOVERY_STATE_DDL)
            # Read-only check unless RLS is somehow off; raises on FORCE or stray policy.
            ensure_row_security(cur, "private", "orchard_sync_targets")
            cur.execute(
                """
                SELECT count(*)
                FROM pg_catalog.pg_attribute
                WHERE attrelid = to_regclass(%s)
                  AND attname IN ('approval_id', 'approval_version')
                  AND NOT attisdropped
                """,
                (TABLE_STATE_TABLE,),
            )
            if int(cur.fetchone()[0]) < 2:
                cur.execute(
                    f"""
                    ALTER TABLE {TABLE_STATE_TABLE}
                        ADD COLUMN IF NOT EXISTS approval_id UUID,
                        ADD COLUMN IF NOT EXISTS approval_version INTEGER
                    """
                )
            conn.commit()
            return

        cur.execute("CREATE SCHEMA IF NOT EXISTS private")
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TARGETS_TABLE} (
                database_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                project_slug TEXT NOT NULL,
                db_name TEXT NOT NULL,
                target_schema TEXT NOT NULL UNIQUE,
                internal_host TEXT NOT NULL,
                ro_host TEXT,
                replicas INTEGER NOT NULL DEFAULT 1,
                port INTEGER NOT NULL DEFAULT 5432,
                reader_user TEXT NOT NULL,
                encrypted_password TEXT NOT NULL,
                sync_tier TEXT NOT NULL DEFAULT 'auto',
                enabled BOOLEAN NOT NULL DEFAULT TRUE,
                excluded_reason TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        # Owner-only access (matching private.quickbooks_oauth): pg_read_all_data
        # does not bypass row-level security, so hc_warehouse_agent / hc_warehouse_mcp
        # see zero rows while the owning sync role reads and writes normally.
        ensure_row_security(cur, "private", "orchard_sync_targets")

        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {DB_STATE_TABLE} (
                database_id TEXT PRIMARY KEY,
                target_schema TEXT NOT NULL,
                project_id TEXT NOT NULL,
                activity_tier TEXT NOT NULL DEFAULT 'warm',
                last_probed_at TIMESTAMPTZ,
                last_synced_at TIMESTAMPTZ,
                last_change_at TIMESTAMPTZ,
                last_reconciled_at TIMESTAMPTZ,
                last_stats_reset TIMESTAMPTZ,
                table_count INTEGER NOT NULL DEFAULT 0,
                rows_synced_last_run BIGINT NOT NULL DEFAULT 0,
                last_duration_ms INTEGER NOT NULL DEFAULT 0,
                consecutive_errors INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )

        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE_STATE_TABLE} (
                database_id TEXT NOT NULL,
                source_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                strategy TEXT NOT NULL,
                pk_columns TEXT[] NOT NULL DEFAULT '{{}}',
                watermark_column TEXT,
                last_watermark TEXT,
                last_n_tup_ins BIGINT NOT NULL DEFAULT 0,
                last_n_tup_upd BIGINT NOT NULL DEFAULT 0,
                last_n_tup_del BIGINT NOT NULL DEFAULT 0,
                last_live_tup BIGINT NOT NULL DEFAULT 0,
                schema_hash TEXT,
                excluded_columns JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                excluded_reason TEXT,
                last_synced_at TIMESTAMPTZ,
                last_reconciled_at TIMESTAMPTZ,
                rows_synced_last_run BIGINT NOT NULL DEFAULT 0,
                approval_id UUID,
                approval_version INTEGER,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (database_id, source_schema, table_name)
            )
            """
        )
        cur.execute(_CHUNK_PROGRESS_DDL)
        cur.execute(_DISCOVERY_STATE_DDL)
    conn.commit()


_UPSERT_TARGET_SAVEPOINT = "orchard_upsert_sync_target"


def upsert_sync_target(conn: Any, target: OrchardSyncTarget, encryption_key: str) -> None:
    """Insert or update an Orchard sync target with an encrypted password, then commit.

    The write runs inside a savepoint. If it fails (a ``UniqueViolation`` on
    ``target_schema`` when another row already holds the schema, say), only the
    savepoint is rolled back and the error is raised, so the connection stays
    usable: a caller enrolling many databases records the error and carries on
    instead of every later database failing with ``InFailedSqlTransaction``.
    """
    encrypted = encrypt_password(target.password, encryption_key)
    use_savepoint = not getattr(conn, "autocommit", False)
    with conn.cursor() as cur:
        if use_savepoint:
            cur.execute(f"SAVEPOINT {_UPSERT_TARGET_SAVEPOINT}")
        try:
            _execute_target_upsert(cur, target, encrypted)
        except Exception:
            if use_savepoint:
                cur.execute(f"ROLLBACK TO SAVEPOINT {_UPSERT_TARGET_SAVEPOINT}")
                cur.execute(f"RELEASE SAVEPOINT {_UPSERT_TARGET_SAVEPOINT}")
            raise
        if use_savepoint:
            cur.execute(f"RELEASE SAVEPOINT {_UPSERT_TARGET_SAVEPOINT}")
    conn.commit()


def _execute_target_upsert(cur: Any, target: OrchardSyncTarget, encrypted: str) -> None:
    cur.execute(
        f"""
        INSERT INTO {TARGETS_TABLE} (
            database_id, project_id, project_slug, db_name, target_schema,
            internal_host, ro_host, replicas, port, reader_user,
            encrypted_password, sync_tier, enabled, excluded_reason, updated_at
        ) VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, NOW()
        )
        ON CONFLICT (database_id) DO UPDATE SET
            project_id = EXCLUDED.project_id,
            project_slug = EXCLUDED.project_slug,
            db_name = EXCLUDED.db_name,
            target_schema = EXCLUDED.target_schema,
            internal_host = EXCLUDED.internal_host,
            ro_host = EXCLUDED.ro_host,
            replicas = EXCLUDED.replicas,
            port = EXCLUDED.port,
            reader_user = EXCLUDED.reader_user,
            encrypted_password = EXCLUDED.encrypted_password,
            sync_tier = EXCLUDED.sync_tier,
            enabled = EXCLUDED.enabled,
            excluded_reason = EXCLUDED.excluded_reason,
            updated_at = NOW()
        """,
        (
            target.database_id,
            target.project_id,
            target.project_slug,
            target.db_name,
            target.target_schema,
            target.internal_host,
            target.ro_host,
            target.replicas,
            target.port,
            target.reader_user,
            encrypted,
            target.sync_tier,
            target.enabled,
            target.excluded_reason,
        ),
    )


def load_enabled_targets(
    conn: Any,
    encryption_key: str,
    *,
    database_ids: list[str] | None = None,
) -> list[OrchardSyncTarget]:
    """Load enabled Orchard sync targets and decrypt their passwords in memory."""
    with conn.cursor() as cur:
        if database_ids:
            cur.execute(
                f"""
                SELECT
                    database_id, project_id, project_slug, db_name, target_schema,
                    internal_host, ro_host, replicas, port, reader_user,
                    encrypted_password, sync_tier, enabled, excluded_reason
                FROM {TARGETS_TABLE}
                WHERE enabled = TRUE AND database_id = ANY(%s)
                ORDER BY target_schema
                """,
                (database_ids,),
            )
        else:
            cur.execute(
                f"""
                SELECT
                    database_id, project_id, project_slug, db_name, target_schema,
                    internal_host, ro_host, replicas, port, reader_user,
                    encrypted_password, sync_tier, enabled, excluded_reason
                FROM {TARGETS_TABLE}
                WHERE enabled = TRUE
                ORDER BY target_schema
                """
            )
        rows = cur.fetchall()

    targets: list[OrchardSyncTarget] = []
    for row in rows:
        targets.append(
            OrchardSyncTarget(
                database_id=row[0],
                project_id=row[1],
                project_slug=row[2],
                db_name=row[3],
                target_schema=row[4],
                internal_host=row[5],
                ro_host=row[6],
                replicas=int(row[7]),
                port=int(row[8]),
                reader_user=row[9],
                password=decrypt_password(row[10], encryption_key),
                sync_tier=row[11],
                enabled=bool(row[12]),
                excluded_reason=row[13],
            )
        )
    return targets


def disable_removed_targets(
    conn: Any,
    seen_database_ids: set[str],
) -> list[dict[str, str]]:
    """Disable enabled targets whose database no longer exists in Orchard.

    Leaves the row in ``private.orchard_sync_targets`` with ``enabled = FALSE``
    (preserving its ``target_schema`` reservation) and clears its stale rows
    from ``ops.orchard_sync_state``, ``ops.orchard_table_sync_state``, and
    ``ops.orchard_sync_table_status`` so freshness views stop reporting deleted
    Orchard databases as stale.
    """
    if not seen_database_ids or not hasattr(conn, "cursor"):
        return []
    seen_list = sorted(seen_database_ids)
    disabled: list[dict[str, str]] = []
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT database_id, target_schema
            FROM {TARGETS_TABLE}
            WHERE enabled = TRUE
              AND NOT (database_id = ANY(%s))
            ORDER BY target_schema
            """,
            (seen_list,),
        )
        removed = cur.fetchall()
        if not removed:
            conn.commit()
            return []
        cur.execute("SELECT to_regclass('ops.orchard_sync_table_status') IS NOT NULL")
        has_table_status = bool(cur.fetchone()[0])
        for db_id, target_schema in removed:
            cur.execute(
                f"""
                UPDATE {TARGETS_TABLE}
                SET enabled = FALSE,
                    excluded_reason = 'removed_from_orchard',
                    updated_at = NOW()
                WHERE database_id = %s
                """,
                (db_id,),
            )
            cur.execute(f"DELETE FROM {DB_STATE_TABLE} WHERE database_id = %s", (db_id,))
            cur.execute(f"DELETE FROM {TABLE_STATE_TABLE} WHERE database_id = %s", (db_id,))
            if has_table_status:
                cur.execute(
                    "DELETE FROM ops.orchard_sync_table_status WHERE database_id = %s",
                    (db_id,),
                )
            disabled.append({"database_id": str(db_id), "target_schema": str(target_schema)})
    conn.commit()
    return disabled


# Name of the warehouse advisory lock held for a whole orchard_data_sync cycle
# (orpheus_engine/defs/orchard_sync/definitions.py) and by sling-cutover.
DATA_SYNC_LOCK_NAME = "orchard_data_sync"


def cycle_advisory_lock_key(lock_name: str) -> int:
    """A stable signed 64-bit key for a named session-level warehouse advisory lock."""
    digest = hashlib.sha256(f"orchard_sync_cycle:{lock_name}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def _db_advisory_lock_key(database_id: str) -> int:
    """Deterministic signed 64-bit Postgres advisory lock key for one Orchard DB."""
    digest = hashlib.sha256(f"orchard_sync:{database_id}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def try_advisory_lock_database(conn: Any, database_id: str) -> bool:
    """Non-blocking session-level advisory lock preventing concurrent syncs of one DB."""
    key = _db_advisory_lock_key(database_id)
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
        locked = bool(cur.fetchone()[0])
    conn.commit()
    return locked


def release_advisory_lock_database(conn: Any, database_id: str) -> None:
    """Release the session-level advisory lock for one Orchard DB (best-effort)."""
    key = _db_advisory_lock_key(database_id)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (key,))
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass


def _row_to_db_state(row: tuple[Any, ...]) -> DbSyncState:
    return DbSyncState(
        database_id=row[0],
        target_schema=row[1],
        project_id=row[2],
        activity_tier=row[3],
        last_probed_at=row[4],
        last_synced_at=row[5],
        last_change_at=row[6],
        last_reconciled_at=row[7],
        last_stats_reset=row[8],
        table_count=int(row[9]),
        rows_synced_last_run=int(row[10]),
        last_duration_ms=int(row[11]),
        consecutive_errors=int(row[12]),
        last_error=row[13],
    )


def load_db_state(conn: Any, database_id: str) -> DbSyncState | None:
    """Load the sync state row for a single Orchard database."""
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                database_id, target_schema, project_id, activity_tier,
                last_probed_at, last_synced_at, last_change_at, last_reconciled_at,
                last_stats_reset, table_count, rows_synced_last_run, last_duration_ms,
                consecutive_errors, last_error
            FROM {DB_STATE_TABLE}
            WHERE database_id = %s
            """,
            (database_id,),
        )
        row = cur.fetchone()
    return _row_to_db_state(row) if row is not None else None


def load_all_db_states(conn: Any) -> dict[str, DbSyncState]:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                database_id, target_schema, project_id, activity_tier,
                last_probed_at, last_synced_at, last_change_at, last_reconciled_at,
                last_stats_reset, table_count, rows_synced_last_run, last_duration_ms,
                consecutive_errors, last_error
            FROM {DB_STATE_TABLE}
            ORDER BY target_schema
            """
        )
        rows = cur.fetchall()
    return {row[0]: _row_to_db_state(row) for row in rows}


def save_db_state(conn: Any, state: DbSyncState) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO {DB_STATE_TABLE} (
                database_id, target_schema, project_id, activity_tier,
                last_probed_at, last_synced_at, last_change_at, last_reconciled_at,
                last_stats_reset, table_count, rows_synced_last_run, last_duration_ms,
                consecutive_errors, last_error, updated_at
            ) VALUES (
                %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s, NOW()
            )
            ON CONFLICT (database_id) DO UPDATE SET
                target_schema = EXCLUDED.target_schema,
                project_id = EXCLUDED.project_id,
                activity_tier = EXCLUDED.activity_tier,
                last_probed_at = EXCLUDED.last_probed_at,
                last_synced_at = EXCLUDED.last_synced_at,
                last_change_at = EXCLUDED.last_change_at,
                last_reconciled_at = EXCLUDED.last_reconciled_at,
                last_stats_reset = EXCLUDED.last_stats_reset,
                table_count = EXCLUDED.table_count,
                rows_synced_last_run = EXCLUDED.rows_synced_last_run,
                last_duration_ms = EXCLUDED.last_duration_ms,
                consecutive_errors = EXCLUDED.consecutive_errors,
                last_error = EXCLUDED.last_error,
                updated_at = NOW()
            """,
            (
                state.database_id,
                state.target_schema,
                state.project_id,
                state.activity_tier,
                state.last_probed_at,
                state.last_synced_at,
                state.last_change_at,
                state.last_reconciled_at,
                state.last_stats_reset,
                state.table_count,
                state.rows_synced_last_run,
                state.last_duration_ms,
                state.consecutive_errors,
                state.last_error,
            ),
        )
    conn.commit()


def load_table_states(conn: Any, database_id: str) -> dict[tuple[str, str], TableSyncState]:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                database_id, source_schema, table_name, strategy, pk_columns,
                watermark_column, last_watermark, last_n_tup_ins, last_n_tup_upd,
                last_n_tup_del, last_live_tup, schema_hash, excluded_columns,
                excluded_reason, last_synced_at, last_reconciled_at, rows_synced_last_run,
                approval_id, approval_version
            FROM {TABLE_STATE_TABLE}
            WHERE database_id = %s
            """,
            (database_id,),
        )
        rows = cur.fetchall()
    result: dict[tuple[str, str], TableSyncState] = {}
    for row in rows:
        excl = row[12] if isinstance(row[12], dict) else json.loads(row[12] or "{}")
        result[(row[1], row[2])] = TableSyncState(
            database_id=row[0],
            source_schema=row[1],
            table_name=row[2],
            strategy=row[3],
            pk_columns=tuple(row[4] or ()),
            watermark_column=row[5],
            last_watermark=row[6],
            last_n_tup_ins=int(row[7]),
            last_n_tup_upd=int(row[8]),
            last_n_tup_del=int(row[9]),
            last_live_tup=int(row[10]),
            schema_hash=row[11],
            excluded_columns=excl,
            excluded_reason=row[13],
            last_synced_at=row[14],
            last_reconciled_at=row[15],
            rows_synced_last_run=int(row[16]),
            approval_id=str(row[17]) if row[17] is not None else None,
            approval_version=int(row[18]) if row[18] is not None else None,
        )
    return result


def save_table_state(conn: Any, state: TableSyncState) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO {TABLE_STATE_TABLE} (
                database_id, source_schema, table_name, strategy, pk_columns,
                watermark_column, last_watermark, last_n_tup_ins, last_n_tup_upd,
                last_n_tup_del, last_live_tup, schema_hash, excluded_columns,
                excluded_reason, last_synced_at, last_reconciled_at,
                rows_synced_last_run, approval_id, approval_version, updated_at
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s, %s, %s::jsonb,
                %s, %s, %s,
                %s, %s::uuid, %s, NOW()
            )
            ON CONFLICT (database_id, source_schema, table_name) DO UPDATE SET
                strategy = EXCLUDED.strategy,
                pk_columns = EXCLUDED.pk_columns,
                watermark_column = EXCLUDED.watermark_column,
                last_watermark = EXCLUDED.last_watermark,
                last_n_tup_ins = EXCLUDED.last_n_tup_ins,
                last_n_tup_upd = EXCLUDED.last_n_tup_upd,
                last_n_tup_del = EXCLUDED.last_n_tup_del,
                last_live_tup = EXCLUDED.last_live_tup,
                schema_hash = EXCLUDED.schema_hash,
                excluded_columns = EXCLUDED.excluded_columns,
                excluded_reason = EXCLUDED.excluded_reason,
                last_synced_at = EXCLUDED.last_synced_at,
                last_reconciled_at = EXCLUDED.last_reconciled_at,
                rows_synced_last_run = EXCLUDED.rows_synced_last_run,
                approval_id = EXCLUDED.approval_id,
                approval_version = EXCLUDED.approval_version,
                updated_at = NOW()
            """,
            (
                state.database_id,
                state.source_schema,
                state.table_name,
                state.strategy,
                list(state.pk_columns),
                state.watermark_column,
                state.last_watermark,
                state.last_n_tup_ins,
                state.last_n_tup_upd,
                state.last_n_tup_del,
                state.last_live_tup,
                state.schema_hash,
                json.dumps(state.excluded_columns, sort_keys=True),
                state.excluded_reason,
                state.last_synced_at,
                state.last_reconciled_at,
                state.rows_synced_last_run,
                state.approval_id,
                state.approval_version,
            ),
        )
    conn.commit()


def delete_table_state(conn: Any, database_id: str, source_schema: str, table_name: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"DELETE FROM {TABLE_STATE_TABLE} WHERE database_id = %s AND source_schema = %s AND table_name = %s",
            (database_id, source_schema, table_name),
        )
    conn.commit()


@dataclass(frozen=True)
class ChunkedCopyProgress:
    """Where an unfinished chunked copy of one table stopped.

    ``mode`` is ``"rebuild"`` (rows go into ``stage_table`` in ``ops``, swapped
    in at the end) or ``"reconcile"`` (rows are reconciled into the live target
    table range by range). ``last_pk`` is the highest primary key already
    copied; ``None`` means no range has finished yet.
    """

    database_id: str
    source_schema: str
    table_name: str
    mode: str
    schema_hash: str
    stage_table: str | None
    last_pk: int | None
    rows_copied: int
    rows_deleted: int
    start_watermark: str | None
    started_at: datetime | None = None


def load_chunked_copy_progress(conn: Any, database_id: str) -> dict[tuple[str, str], ChunkedCopyProgress]:
    """Unfinished chunked copies for one database, keyed by ``(source_schema, table_name)``."""
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT source_schema, table_name, mode, schema_hash, stage_table, last_pk,
                   rows_copied, rows_deleted, start_watermark, started_at
            FROM {CHUNK_PROGRESS_TABLE}
            WHERE database_id = %s
            """,
            (database_id,),
        )
        rows = cur.fetchall()
    return {
        (row[0], row[1]): ChunkedCopyProgress(
            database_id=database_id,
            source_schema=row[0],
            table_name=row[1],
            mode=row[2],
            schema_hash=row[3],
            stage_table=row[4],
            last_pk=int(row[5]) if row[5] is not None else None,
            rows_copied=int(row[6]),
            rows_deleted=int(row[7]),
            start_watermark=row[8],
            started_at=row[9],
        )
        for row in rows
    }


def write_chunked_copy_progress(cur: Any, progress: ChunkedCopyProgress) -> None:
    """Upsert a progress row on ``cur`` without committing (callers commit it with the chunk).

    ``started_at`` is set when the row is first written and kept on updates; a
    fresh copy deletes the old row first.
    """
    cur.execute(
        f"""
        INSERT INTO {CHUNK_PROGRESS_TABLE} (
            database_id, source_schema, table_name, mode, schema_hash, stage_table,
            last_pk, rows_copied, rows_deleted, start_watermark, started_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, NOW()), NOW())
        ON CONFLICT (database_id, source_schema, table_name) DO UPDATE SET
            mode = EXCLUDED.mode,
            schema_hash = EXCLUDED.schema_hash,
            stage_table = EXCLUDED.stage_table,
            last_pk = EXCLUDED.last_pk,
            rows_copied = EXCLUDED.rows_copied,
            rows_deleted = EXCLUDED.rows_deleted,
            start_watermark = EXCLUDED.start_watermark,
            updated_at = NOW()
        """,
        (
            progress.database_id,
            progress.source_schema,
            progress.table_name,
            progress.mode,
            progress.schema_hash,
            progress.stage_table,
            progress.last_pk,
            progress.rows_copied,
            progress.rows_deleted,
            progress.start_watermark,
            progress.started_at,
        ),
    )


def delete_chunked_copy_progress(cur: Any, database_id: str, source_schema: str, table_name: str) -> None:
    """Delete a progress row on ``cur`` without committing."""
    cur.execute(
        f"DELETE FROM {CHUNK_PROGRESS_TABLE} WHERE database_id = %s AND source_schema = %s AND table_name = %s",
        (database_id, source_schema, table_name),
    )


def _truncate_discovery_error(text: str | None, max_chars: int = DISCOVERY_ERROR_MAX_CHARS) -> str | None:
    if text is None:
        return None
    cleaned = " ".join(str(text).split()).strip()
    if not cleaned:
        return None
    if len(cleaned) <= max_chars:
        return cleaned
    return cleaned[: max(1, max_chars - 3)].rstrip() + "..."


def record_discovery_run(
    conn: Any,
    *,
    enrolled_count: int,
    skipped_count: int,
    error_count: int,
    first_error: str | None = None,
    ran_at: datetime | None = None,
) -> DiscoveryState:
    """Record the outcome of one ``orchard_target_discovery`` run into ``ops.orchard_discovery_state``.

    A run with ``error_count == 0`` and no ``first_error`` updates ``last_success_at``,
    resets ``consecutive_failures`` to 0, and clears ``last_error``. A failing run
    preserves ``last_success_at``, increments ``consecutive_failures``, and stores
    the truncated first error.
    """
    now = ran_at or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    failed = int(error_count) > 0 or bool(first_error)
    effective_errors = max(int(error_count), 1) if failed else 0
    truncated = _truncate_discovery_error(first_error) if failed else None
    if failed and not truncated:
        truncated = f"{effective_errors} discovery error(s)"
    initial_success_at = None if failed else now
    initial_failures = 1 if failed else 0

    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (DISCOVERY_STATE_TABLE,))
        if not cur.fetchone()[0]:
            cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
            cur.execute(_DISCOVERY_STATE_DDL)
        cur.execute(
            f"""
            INSERT INTO {DISCOVERY_STATE_TABLE} (
                singleton, last_run_at, last_success_at,
                enrolled_count, skipped_count, error_count,
                consecutive_failures, last_error, updated_at
            ) VALUES (
                TRUE, %s, %s,
                %s, %s, %s,
                %s, %s, NOW()
            )
            ON CONFLICT (singleton) DO UPDATE SET
                last_run_at = EXCLUDED.last_run_at,
                last_success_at = CASE
                    WHEN EXCLUDED.error_count = 0 THEN EXCLUDED.last_success_at
                    ELSE {DISCOVERY_STATE_TABLE}.last_success_at
                END,
                enrolled_count = EXCLUDED.enrolled_count,
                skipped_count = EXCLUDED.skipped_count,
                error_count = EXCLUDED.error_count,
                consecutive_failures = CASE
                    WHEN EXCLUDED.error_count = 0 THEN 0
                    ELSE {DISCOVERY_STATE_TABLE}.consecutive_failures + 1
                END,
                last_error = EXCLUDED.last_error,
                updated_at = NOW()
            RETURNING
                last_run_at, last_success_at, enrolled_count, skipped_count,
                error_count, consecutive_failures, last_error
            """,
            (
                now,
                initial_success_at,
                int(enrolled_count),
                int(skipped_count),
                effective_errors,
                initial_failures,
                truncated,
            ),
        )
        row = cur.fetchone()
    conn.commit()
    return DiscoveryState(
        last_run_at=row[0],
        last_success_at=row[1],
        enrolled_count=int(row[2]),
        skipped_count=int(row[3]),
        error_count=int(row[4]),
        consecutive_failures=int(row[5]),
        last_error=row[6],
    )


def load_discovery_state(conn: Any) -> DiscoveryState | None:
    """Read the singleton ``ops.orchard_discovery_state`` row, or None if missing/empty.

    Raises ``PermissionError`` when the table exists but the current login lacks
    ``SELECT`` privilege on it, so callers can report an error instead of a
    harmless ``unknown``.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                to_regclass(%s) IS NOT NULL,
                CASE
                    WHEN to_regclass(%s) IS NULL THEN FALSE
                    ELSE has_table_privilege(to_regclass(%s), 'SELECT')
                END
            """,
            (DISCOVERY_STATE_TABLE, DISCOVERY_STATE_TABLE, DISCOVERY_STATE_TABLE),
        )
        exists, can_select = cur.fetchone()
        if not exists:
            return None
        if not can_select:
            raise PermissionError(
                f"cannot read {DISCOVERY_STATE_TABLE} (missing SELECT privilege)"
            )
        cur.execute(
            f"""
            SELECT
                last_run_at, last_success_at, enrolled_count, skipped_count,
                error_count, consecutive_failures, last_error
            FROM {DISCOVERY_STATE_TABLE}
            WHERE singleton = TRUE
            """
        )
        row = cur.fetchone()
    if row is None:
        return None
    return DiscoveryState(
        last_run_at=row[0],
        last_success_at=row[1],
        enrolled_count=int(row[2]),
        skipped_count=int(row[3]),
        error_count=int(row[4]),
        consecutive_failures=int(row[5]),
        last_error=row[6],
    )
