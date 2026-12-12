"""Continuous metadata-only Orchard catalog sync and SCD Type 2 schema history."""

from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

import psycopg2
from psycopg2.extras import execute_values

from orpheus_engine.warehouse_catalog import CATALOG_PATH, load_schemas

from .approvals import (
    APPROVALS_TABLE,
    STATUS_DRIFT_PAUSED,
    STATUS_PENDING_INITIAL_REVIEW,
    TABLE_STATUS_TABLE,
    ensure_approvals_schema,
    refresh_database_table_statuses,
)
from .config import (
    ORCHARD_TARGET_PREFIX,
    READY_DB_STATUSES,
    OrchardSyncTarget,
    application_name,
    resolve_probe_host,
)
from .introspect import (
    CatalogColumn,
    compute_database_schema_fingerprint,
    compute_table_schema_fingerprint,
    introspect_database_columns,
    normalize_pg_type_for_fingerprint,
)
from .tunnel import SshRelayTunnel

logger = logging.getLogger(__name__)

CATALOG_DATABASES_TABLE = "ops.orchard_catalog_databases"
CATALOG_COLUMNS_TABLE = "ops.orchard_catalog_columns"
CATALOG_EVENTS_TABLE = "ops.orchard_catalog_events"
CATALOG_HISTORY_TABLE = "ops.orchard_catalog_history"
CATALOG_SYNC_RUNS_TABLE = "ops.orchard_catalog_sync_runs"


@dataclass(frozen=True)
class CatalogDatabaseInfo:
    database_id: str
    project_id: str
    project_slug: str
    db_name: str
    target_schema: str
    orchard_status: str = "ready"


@dataclass
class CatalogSyncReport:
    sync_run_id: str
    status: str
    databases_scanned: int = 0
    tables_scanned: int = 0
    columns_scanned: int = 0
    events_written: int = 0
    skipped_sling_managed: int = 0
    duration_ms: int = 0
    error: str | None = None
    database_errors: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "sync_run_id": self.sync_run_id,
            "status": self.status,
            "databases_scanned": self.databases_scanned,
            "tables_scanned": self.tables_scanned,
            "columns_scanned": self.columns_scanned,
            "events_written": self.events_written,
            "skipped_sling_managed": self.skipped_sling_managed,
            "duration_ms": self.duration_ms,
            "error": self.error,
            "database_errors": self.database_errors,
        }


def ensure_catalog_schema(conn: Any) -> None:
    """Create the five ``ops.orchard_catalog_*`` tables with a ``to_regclass`` fast path."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL "
            "AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL "
            "AND to_regclass(%s) IS NOT NULL",
            (
                CATALOG_DATABASES_TABLE,
                CATALOG_COLUMNS_TABLE,
                CATALOG_EVENTS_TABLE,
                CATALOG_HISTORY_TABLE,
                CATALOG_SYNC_RUNS_TABLE,
            ),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return

        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {CATALOG_DATABASES_TABLE} (
                database_id TEXT PRIMARY KEY,
                project_id TEXT NOT NULL,
                project_slug TEXT NOT NULL,
                db_name TEXT NOT NULL,
                target_schema TEXT NOT NULL,
                orchard_status TEXT,
                schema_fingerprint TEXT,
                table_count INTEGER NOT NULL DEFAULT 0,
                column_count INTEGER NOT NULL DEFAULT 0,
                first_seen_at TIMESTAMPTZ NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                last_introspected_at TIMESTAMPTZ,
                last_error TEXT
            );
            CREATE INDEX IF NOT EXISTS orchard_catalog_databases_schema_idx
                ON {CATALOG_DATABASES_TABLE} (target_schema);

            CREATE TABLE IF NOT EXISTS {CATALOG_COLUMNS_TABLE} (
                database_id TEXT NOT NULL,
                target_schema TEXT NOT NULL,
                source_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                pg_type TEXT NOT NULL,
                is_nullable BOOLEAN NOT NULL,
                ordinal_position INTEGER NOT NULL,
                table_schema_fingerprint TEXT NOT NULL,
                first_seen_at TIMESTAMPTZ NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (database_id, source_schema, table_name, column_name)
            );
            CREATE INDEX IF NOT EXISTS orchard_catalog_columns_schema_table_idx
                ON {CATALOG_COLUMNS_TABLE} (target_schema, source_schema, table_name);

            CREATE TABLE IF NOT EXISTS {CATALOG_EVENTS_TABLE} (
                event_id BIGSERIAL PRIMARY KEY,
                sync_run_id UUID NOT NULL,
                observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                database_id TEXT NOT NULL,
                target_schema TEXT,
                source_schema TEXT,
                table_name TEXT,
                column_name TEXT,
                event_type TEXT NOT NULL CHECK (
                    event_type IN (
                        'db_added',
                        'db_removed',
                        'table_added',
                        'table_removed',
                        'column_added',
                        'column_removed',
                        'column_type_changed'
                    )
                ),
                before_json JSONB,
                after_json JSONB
            );
            CREATE INDEX IF NOT EXISTS orchard_catalog_events_observed_idx
                ON {CATALOG_EVENTS_TABLE} (observed_at DESC);
            CREATE INDEX IF NOT EXISTS orchard_catalog_events_db_idx
                ON {CATALOG_EVENTS_TABLE} (database_id, observed_at DESC);
            CREATE INDEX IF NOT EXISTS orchard_catalog_events_table_idx
                ON {CATALOG_EVENTS_TABLE} (database_id, source_schema, table_name, observed_at DESC);

            CREATE TABLE IF NOT EXISTS {CATALOG_HISTORY_TABLE} (
                history_id BIGSERIAL PRIMARY KEY,
                database_id TEXT NOT NULL,
                target_schema TEXT NOT NULL,
                source_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                column_name TEXT NOT NULL,
                pg_type TEXT NOT NULL,
                is_nullable BOOLEAN NOT NULL,
                ordinal_position INTEGER NOT NULL,
                table_schema_fingerprint TEXT NOT NULL,
                valid_from TIMESTAMPTZ NOT NULL,
                valid_to TIMESTAMPTZ,
                open_run_id UUID NOT NULL,
                close_run_id UUID,
                CHECK (valid_to IS NULL OR valid_to >= valid_from)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS orchard_catalog_history_open_uidx
                ON {CATALOG_HISTORY_TABLE} (database_id, source_schema, table_name, column_name)
                WHERE valid_to IS NULL;
            CREATE INDEX IF NOT EXISTS orchard_catalog_history_table_idx
                ON {CATALOG_HISTORY_TABLE} (database_id, source_schema, table_name, valid_from, valid_to);

            CREATE TABLE IF NOT EXISTS {CATALOG_SYNC_RUNS_TABLE} (
                sync_run_id UUID PRIMARY KEY,
                started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                finished_at TIMESTAMPTZ,
                status TEXT NOT NULL,
                databases_scanned INTEGER NOT NULL DEFAULT 0,
                tables_scanned INTEGER NOT NULL DEFAULT 0,
                columns_scanned INTEGER NOT NULL DEFAULT 0,
                events_written INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                error TEXT
            );
            """
        )
    conn.commit()


def catalog_lock_key(scope: str) -> int:
    digest = hashlib.sha256(f"orchard_catalog:{scope}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def _group_columns_by_table(
    columns: Iterable[CatalogColumn],
) -> dict[tuple[str, str], list[CatalogColumn]]:
    grouped: dict[tuple[str, str], list[CatalogColumn]] = {}
    for col in columns:
        grouped.setdefault((col.source_schema, col.table_name), []).append(col)
    for col_list in grouped.values():
        col_list.sort(key=lambda c: (c.ordinal_position, c.column_name))
    return grouped


def apply_database_catalog_snapshot(
    wh_conn: Any,
    db_info: CatalogDatabaseInfo,
    columns: Iterable[CatalogColumn],
    *,
    sync_run_id: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Atomically apply one database's metadata-only column snapshot to ``ops.orchard_catalog_*``.

    Updates current snapshots, appends immutable events, maintains SCD Type 2 intervals,
    and refreshes ``ops.orchard_sync_table_status``.
    """
    ensure_catalog_schema(wh_conn)
    ensure_approvals_schema(wh_conn)
    run_id = sync_run_id or str(uuid.uuid4())
    grouped = _group_columns_by_table(columns)

    table_fps: dict[tuple[str, str], str] = {
        key: compute_table_schema_fingerprint(cols)
        for key, cols in grouped.items()
    }
    db_fp = compute_database_schema_fingerprint(
        (s, t, fp) for (s, t), fp in table_fps.items()
    )

    desired_cols: dict[tuple[str, str, str], tuple[CatalogColumn, str]] = {}
    for (src_schema, tbl_name), cols in grouped.items():
        fp = table_fps[(src_schema, tbl_name)]
        for col in cols:
            desired_cols[(src_schema, tbl_name, col.column_name)] = (col, fp)

    events: list[tuple[Any, ...]] = []
    with wh_conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (catalog_lock_key(db_info.database_id),))
        if not cur.fetchone()[0]:
            wh_conn.rollback()
            return {"status": "skipped_locked", "events_written": 0, "tables": 0, "columns": 0}

        if now is not None:
            observed_at = now
        else:
            cur.execute("SELECT NOW()")
            observed_at = cur.fetchone()[0]

        cur.execute(
            f"SELECT database_id, target_schema, schema_fingerprint FROM {CATALOG_DATABASES_TABLE} WHERE database_id = %s FOR UPDATE",
            (db_info.database_id,),
        )
        existing_db = cur.fetchone()
        if existing_db is None:
            events.append((
                run_id,
                observed_at,
                db_info.database_id,
                db_info.target_schema,
                None,
                None,
                None,
                "db_added",
                None,
                json.dumps({
                    "project_id": db_info.project_id,
                    "project_slug": db_info.project_slug,
                    "db_name": db_info.db_name,
                    "target_schema": db_info.target_schema,
                    "orchard_status": db_info.orchard_status,
                }, sort_keys=True),
            ))

        cur.execute(
            f"""
            SELECT source_schema, table_name, column_name, pg_type, is_nullable, ordinal_position, table_schema_fingerprint
            FROM {CATALOG_COLUMNS_TABLE}
            WHERE database_id = %s
            FOR UPDATE
            """,
            (db_info.database_id,),
        )
        existing_cols: dict[tuple[str, str, str], tuple[str, bool, int, str]] = {}
        existing_tables: set[tuple[str, str]] = set()
        for src_schema, tbl_name, col_name, pg_type, is_nullable, ord_pos, tbl_fp in cur.fetchall():
            existing_cols[(src_schema, tbl_name, col_name)] = (pg_type, bool(is_nullable), int(ord_pos), tbl_fp)
            existing_tables.add((src_schema, tbl_name))

        desired_tables = set(grouped.keys())
        added_tables = sorted(desired_tables - existing_tables)
        removed_tables = sorted(existing_tables - desired_tables)

        for src_schema, tbl_name in added_tables:
            events.append((
                run_id,
                observed_at,
                db_info.database_id,
                db_info.target_schema,
                src_schema,
                tbl_name,
                None,
                "table_added",
                None,
                json.dumps({"table_schema_fingerprint": table_fps[(src_schema, tbl_name)]}, sort_keys=True),
            ))

        for src_schema, tbl_name in removed_tables:
            events.append((
                run_id,
                observed_at,
                db_info.database_id,
                db_info.target_schema,
                src_schema,
                tbl_name,
                None,
                "table_removed",
                json.dumps({"source_schema": src_schema, "table_name": tbl_name}, sort_keys=True),
                None,
            ))

        added_cols: list[tuple[CatalogColumn, str]] = []
        removed_col_keys: list[tuple[str, str, str]] = []
        changed_cols: list[tuple[CatalogColumn, str, tuple[str, bool, int, str]]] = []
        history_closing_keys: list[tuple[str, str, str]] = []
        history_opening_rows: list[tuple[Any, ...]] = []

        for key, (col, fp) in desired_cols.items():
            old = existing_cols.get(key)
            if old is None:
                added_cols.append((col, fp))
                after_obj = {
                    "pg_type": col.pg_type,
                    "is_nullable": col.is_nullable,
                    "ordinal_position": col.ordinal_position,
                }
                if not _latest_column_event_matches(
                    cur,
                    database_id=db_info.database_id,
                    source_schema=col.source_schema,
                    table_name=col.table_name,
                    column_name=col.column_name,
                    event_type="column_added",
                    after_obj=after_obj,
                ):
                    events.append((
                        run_id,
                        observed_at,
                        db_info.database_id,
                        db_info.target_schema,
                        col.source_schema,
                        col.table_name,
                        col.column_name,
                        "column_added",
                        None,
                        json.dumps(after_obj, sort_keys=True),
                    ))
                history_opening_rows.append((
                    db_info.database_id,
                    db_info.target_schema,
                    col.source_schema,
                    col.table_name,
                    col.column_name,
                    col.pg_type,
                    col.is_nullable,
                    col.ordinal_position,
                    fp,
                    observed_at,
                    None,
                    run_id,
                ))
            else:
                old_type, old_nullable, old_ord, old_fp = old
                type_changed = (
                    normalize_pg_type_for_fingerprint(old_type)
                    != normalize_pg_type_for_fingerprint(col.pg_type)
                )
                if type_changed:
                    after_obj = {"pg_type": col.pg_type, "is_nullable": col.is_nullable}
                    if not _latest_column_event_matches(
                        cur,
                        database_id=db_info.database_id,
                        source_schema=col.source_schema,
                        table_name=col.table_name,
                        column_name=col.column_name,
                        event_type="column_type_changed",
                        after_obj=after_obj,
                    ):
                        events.append((
                            run_id,
                            observed_at,
                            db_info.database_id,
                            db_info.target_schema,
                            col.source_schema,
                            col.table_name,
                            col.column_name,
                            "column_type_changed",
                            json.dumps({"pg_type": old_type, "is_nullable": old_nullable}, sort_keys=True),
                            json.dumps(after_obj, sort_keys=True),
                        ))
                if (old_type, old_nullable, old_ord, old_fp) != (col.pg_type, col.is_nullable, col.ordinal_position, fp):
                    changed_cols.append((col, fp, old))
                    history_closing_keys.append(key)
                    history_opening_rows.append((
                        db_info.database_id,
                        db_info.target_schema,
                        col.source_schema,
                        col.table_name,
                        col.column_name,
                        col.pg_type,
                        col.is_nullable,
                        col.ordinal_position,
                        fp,
                        observed_at,
                        None,
                        run_id,
                    ))

        for key, (old_type, old_nullable, old_ord, _old_fp) in existing_cols.items():
            if key not in desired_cols:
                removed_col_keys.append(key)
                history_closing_keys.append(key)
                src_schema, tbl_name, col_name = key
                if not _latest_column_event_matches(
                    cur,
                    database_id=db_info.database_id,
                    source_schema=src_schema,
                    table_name=tbl_name,
                    column_name=col_name,
                    event_type="column_removed",
                    after_obj=None,
                ):
                    events.append((
                        run_id,
                        observed_at,
                        db_info.database_id,
                        db_info.target_schema,
                        src_schema,
                        tbl_name,
                        col_name,
                        "column_removed",
                        json.dumps({
                            "pg_type": old_type,
                            "is_nullable": old_nullable,
                            "ordinal_position": old_ord,
                        }, sort_keys=True),
                        None,
                    ))

        if removed_col_keys:
            execute_values(
                cur,
                f"""
                DELETE FROM {CATALOG_COLUMNS_TABLE} AS t
                USING (VALUES %s) AS v(database_id, source_schema, table_name, column_name)
                WHERE t.database_id = v.database_id
                  AND t.source_schema = v.source_schema
                  AND t.table_name = v.table_name
                  AND t.column_name = v.column_name
                """,
                [(db_info.database_id, s, t, c) for s, t, c in removed_col_keys],
            )

        if history_closing_keys:
            execute_values(
                cur,
                f"""
                UPDATE {CATALOG_HISTORY_TABLE} AS h
                SET valid_to = v.valid_to, close_run_id = v.run_id
                FROM (VALUES %s) AS v(database_id, source_schema, table_name, column_name, valid_to, run_id)
                WHERE h.valid_to IS NULL
                  AND h.database_id = v.database_id
                  AND h.source_schema = v.source_schema
                  AND h.table_name = v.table_name
                  AND h.column_name = v.column_name
                """,
                [(db_info.database_id, s, t, c, observed_at, run_id) for s, t, c in history_closing_keys],
                template="(%s, %s, %s, %s, %s::timestamptz, %s::uuid)",
            )

        if changed_cols:
            execute_values(
                cur,
                f"""
                UPDATE {CATALOG_COLUMNS_TABLE} AS t SET
                    target_schema = v.target_schema,
                    pg_type = v.pg_type,
                    is_nullable = v.is_nullable,
                    ordinal_position = v.ordinal_position,
                    table_schema_fingerprint = v.table_schema_fingerprint,
                    last_seen_at = v.last_seen_at
                FROM (VALUES %s) AS v(
                    database_id, target_schema, source_schema, table_name, column_name,
                    pg_type, is_nullable, ordinal_position, table_schema_fingerprint, last_seen_at
                )
                WHERE t.database_id = v.database_id
                  AND t.source_schema = v.source_schema
                  AND t.table_name = v.table_name
                  AND t.column_name = v.column_name
                """,
                [
                    (
                        db_info.database_id,
                        db_info.target_schema,
                        col.source_schema,
                        col.table_name,
                        col.column_name,
                        col.pg_type,
                        col.is_nullable,
                        col.ordinal_position,
                        fp,
                        observed_at,
                    )
                    for col, fp, _old in changed_cols
                ],
                template="(%s, %s, %s, %s, %s, %s, %s::boolean, %s::int, %s, %s::timestamptz)",
            )

        if added_cols:
            execute_values(
                cur,
                f"""
                INSERT INTO {CATALOG_COLUMNS_TABLE} (
                    database_id, target_schema, source_schema, table_name, column_name,
                    pg_type, is_nullable, ordinal_position, table_schema_fingerprint,
                    first_seen_at, last_seen_at
                ) VALUES %s
                """,
                [
                    (
                        db_info.database_id,
                        db_info.target_schema,
                        col.source_schema,
                        col.table_name,
                        col.column_name,
                        col.pg_type,
                        col.is_nullable,
                        col.ordinal_position,
                        fp,
                        observed_at,
                        observed_at,
                    )
                    for col, fp in added_cols
                ],
            )

        if history_opening_rows:
            execute_values(
                cur,
                f"""
                INSERT INTO {CATALOG_HISTORY_TABLE} (
                    database_id, target_schema, source_schema, table_name, column_name,
                    pg_type, is_nullable, ordinal_position, table_schema_fingerprint,
                    valid_from, valid_to, open_run_id
                ) VALUES %s
                """,
                history_opening_rows,
            )

        if events:
            execute_values(
                cur,
                f"""
                INSERT INTO {CATALOG_EVENTS_TABLE} (
                    sync_run_id, observed_at, database_id, target_schema,
                    source_schema, table_name, column_name, event_type,
                    before_json, after_json
                ) VALUES %s
                """,
                events,
                template="(%s::uuid, %s::timestamptz, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)",
            )

        # Bump last_seen_at for all remaining columns of this DB.
        cur.execute(
            f"UPDATE {CATALOG_COLUMNS_TABLE} SET last_seen_at = %s, target_schema = %s WHERE database_id = %s",
            (observed_at, db_info.target_schema, db_info.database_id),
        )

        # Upsert ops.orchard_catalog_databases
        cur.execute(
            f"""
            INSERT INTO {CATALOG_DATABASES_TABLE} (
                database_id, project_id, project_slug, db_name, target_schema,
                orchard_status, schema_fingerprint, table_count, column_count,
                first_seen_at, last_seen_at, last_introspected_at, last_error
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s, %s, NULL
            )
            ON CONFLICT (database_id) DO UPDATE SET
                project_id = EXCLUDED.project_id,
                project_slug = EXCLUDED.project_slug,
                db_name = EXCLUDED.db_name,
                target_schema = EXCLUDED.target_schema,
                orchard_status = EXCLUDED.orchard_status,
                schema_fingerprint = EXCLUDED.schema_fingerprint,
                table_count = EXCLUDED.table_count,
                column_count = EXCLUDED.column_count,
                last_seen_at = EXCLUDED.last_seen_at,
                last_introspected_at = EXCLUDED.last_introspected_at,
                last_error = NULL
            """,
            (
                db_info.database_id,
                db_info.project_id,
                db_info.project_slug,
                db_info.db_name,
                db_info.target_schema,
                db_info.orchard_status,
                db_fp,
                len(grouped),
                len(desired_cols),
                observed_at,
                observed_at,
                observed_at,
            ),
        )

    # Refresh ops.orchard_sync_table_status inside the SAME transaction so
    # catalog snapshot + status refresh are atomic.
    live_cols_by_table = {
        key: {c.column_name: c.pg_type for c in cols}
        for key, cols in grouped.items()
    }
    status_counts = refresh_database_table_statuses(
        wh_conn,
        db_info.database_id,
        db_info.target_schema,
        live_cols_by_table,
        now=observed_at,
        commit=False,
    )
    wh_conn.commit()
    return {
        "status": "ok",
        "database_id": db_info.database_id,
        "target_schema": db_info.target_schema,
        "schema_fingerprint": db_fp,
        "tables": len(grouped),
        "columns": len(desired_cols),
        "events_written": len(events),
        "status_counts": status_counts,
    }


def record_removed_databases(
    wh_conn: Any,
    seen_database_ids: set[str],
    *,
    sync_run_id: str,
    now: datetime | None = None,
) -> int:
    """Emit ``db_removed`` and close open catalog history for databases no longer in Orchard."""
    if not seen_database_ids:
        return 0
    events_written = 0
    with wh_conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (catalog_lock_key("__removed_dbs__"),))
        if not cur.fetchone()[0]:
            wh_conn.rollback()
            return 0
        observed_at = now
        if observed_at is None:
            cur.execute("SELECT NOW()")
            observed_at = cur.fetchone()[0]

        cur.execute(
            f"SELECT database_id, target_schema, project_slug, db_name FROM {CATALOG_DATABASES_TABLE}"
        )
        for db_id, target_schema, project_slug, db_name in cur.fetchall():
            if db_id in seen_database_ids:
                continue
            cur.execute(
                f"""
                UPDATE {CATALOG_HISTORY_TABLE}
                SET valid_to = %s, close_run_id = %s::uuid
                WHERE database_id = %s AND valid_to IS NULL
                """,
                (observed_at, sync_run_id, db_id),
            )
            cur.execute(
                f"DELETE FROM {CATALOG_COLUMNS_TABLE} WHERE database_id = %s",
                (db_id,),
            )
            cur.execute(
                f"DELETE FROM {CATALOG_DATABASES_TABLE} WHERE database_id = %s",
                (db_id,),
            )
            cur.execute(
                f"""
                INSERT INTO {CATALOG_EVENTS_TABLE} (
                    sync_run_id, observed_at, database_id, target_schema,
                    source_schema, table_name, column_name, event_type,
                    before_json, after_json
                ) VALUES (%s::uuid, %s, %s, %s, NULL, NULL, NULL, 'db_removed', %s::jsonb, NULL)
                """,
                (
                    sync_run_id,
                    observed_at,
                    db_id,
                    target_schema,
                    json.dumps({"project_slug": project_slug, "db_name": db_name}, sort_keys=True),
                ),
            )
            events_written += 1
    wh_conn.commit()
    return events_written


def _latest_column_event_matches(
    cur: Any,
    *,
    database_id: str,
    source_schema: str,
    table_name: str,
    column_name: str,
    event_type: str,
    after_obj: Any,
) -> bool:
    """Return True if the latest event for this column already matches ``event_type`` / ``after_obj``."""
    cur.execute(
        f"""
        SELECT event_type, after_json
        FROM {CATALOG_EVENTS_TABLE}
        WHERE database_id = %s AND source_schema = %s AND table_name = %s AND column_name = %s
        ORDER BY event_id DESC
        LIMIT 1
        """,
        (database_id, source_schema, table_name, column_name),
    )
    row = cur.fetchone()
    if not row:
        return False
    prev_event_type, prev_after = row[0], row[1]
    if prev_event_type != event_type:
        return False
    if after_obj is None:
        return True
    if isinstance(prev_after, str):
        prev_after = json.loads(prev_after)
    if (
        event_type in ("column_added", "column_type_changed")
        and isinstance(prev_after, dict)
        and isinstance(after_obj, dict)
    ):
        return (
            normalize_pg_type_for_fingerprint(str(prev_after.get("pg_type") or ""))
            == normalize_pg_type_for_fingerprint(str(after_obj.get("pg_type") or ""))
        )
    return prev_after == after_obj


def record_drift_events_if_missing(
    wh_conn: Any,
    *,
    database_id: str,
    target_schema: str,
    source_schema: str,
    table_name: str,
    drift_diff: dict[str, list[dict[str, Any]]],
    now: datetime | None = None,
) -> int:
    """Log column drift events in ``ops.orchard_catalog_events`` when detected during sync.

    Skips emitting duplicate events if an identical event for the same column/type
    was already recorded as the latest event for that column.
    """
    ensure_catalog_schema(wh_conn)
    run_id = str(uuid.uuid4())
    observed_at = now or datetime.now(timezone.utc)
    rows: list[tuple[Any, ...]] = []

    with wh_conn.cursor() as cur:
        for item in drift_diff.get("added") or []:
            col_name = str(item["column"])
            after_obj = {"pg_type": item.get("pg_type")}
            if not _latest_column_event_matches(
                cur,
                database_id=database_id,
                source_schema=source_schema,
                table_name=table_name,
                column_name=col_name,
                event_type="column_added",
                after_obj=after_obj,
            ):
                rows.append((
                    run_id, observed_at, database_id, target_schema,
                    source_schema, table_name, col_name, "column_added",
                    None, json.dumps(after_obj, sort_keys=True),
                ))

        for item in drift_diff.get("removed") or []:
            col_name = str(item["column"])
            before_obj = {"pg_type": item.get("pg_type")}
            if not _latest_column_event_matches(
                cur,
                database_id=database_id,
                source_schema=source_schema,
                table_name=table_name,
                column_name=col_name,
                event_type="column_removed",
                after_obj=None,
            ):
                rows.append((
                    run_id, observed_at, database_id, target_schema,
                    source_schema, table_name, col_name, "column_removed",
                    json.dumps(before_obj, sort_keys=True), None,
                ))

        for item in drift_diff.get("type_changed") or []:
            col_name = str(item["column"])
            before_obj = {"pg_type": item.get("before")}
            after_obj = {"pg_type": item.get("after")}
            if not _latest_column_event_matches(
                cur,
                database_id=database_id,
                source_schema=source_schema,
                table_name=table_name,
                column_name=col_name,
                event_type="column_type_changed",
                after_obj=after_obj,
            ):
                rows.append((
                    run_id, observed_at, database_id, target_schema,
                    source_schema, table_name, col_name, "column_type_changed",
                    json.dumps(before_obj, sort_keys=True), json.dumps(after_obj, sort_keys=True),
                ))

        if rows:
            execute_values(
                cur,
                f"""
                INSERT INTO {CATALOG_EVENTS_TABLE} (
                    sync_run_id, observed_at, database_id, target_schema,
                    source_schema, table_name, column_name, event_type,
                    before_json, after_json
                ) VALUES %s
                """,
                rows,
                template="(%s::uuid, %s::timestamptz, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)",
            )
    wh_conn.commit()
    return len(rows)


def _load_sling_managed_schemas(catalog_path: Path | None = None) -> frozenset[str]:
    path = Path(catalog_path) if catalog_path is not None else CATALOG_PATH
    schemas = load_schemas(path)
    return frozenset(
        s.name for s in schemas if s.name.startswith(ORCHARD_TARGET_PREFIX) and s.source == "sling"
    )


def _default_connect_source(
    target: OrchardSyncTarget,
    *,
    source_sslmode: str = "require",
    host_override: str | None = None,
    port_override: int | None = None,
) -> Any:
    options = (
        "-c default_transaction_read_only=on "
        "-c statement_timeout=30000 "
        "-c lock_timeout=2000 "
        "-c idle_in_transaction_session_timeout=15000 "
        f"-c application_name={application_name()}"
    )
    return psycopg2.connect(
        host=host_override or resolve_probe_host(target),
        port=port_override or target.port,
        dbname=target.db_name,
        user=target.reader_user,
        password=target.password,
        sslmode=source_sslmode,
        options=options,
        connect_timeout=10,
    )


def sync_orchard_catalog(
    client: Any | None,
    wh_conn: Any,
    *,
    database_ids: list[str] | None = None,
    org_id: str | None = None,
    include_db_label: bool = False,
    include_sling_managed: bool = False,
    catalog_path: Path | None = None,
    source_sslmode: str = "require",
    use_ssh_relay: bool = False,
    relay_command: list[str] | None = None,
    connect_source_fn: Callable[..., Any] | None = None,
    use_enrolled_targets: bool = False,
    encryption_key: str | None = None,
) -> CatalogSyncReport:
    """Metadata-only catalog sync across ready Orchard Postgres databases.

    Introspects ``pg_catalog`` only (never reads row data), updates all five
    ``ops.orchard_catalog_*`` tables, and refreshes ``ops.orchard_sync_table_status``.
    Preserves the Sling-coexistence guard by default unless ``include_sling_managed=True``.

    When ``use_enrolled_targets=True`` and ``encryption_key`` is provided and
    ``private.orchard_sync_targets`` has enabled targets, reuses those enrolled
    targets directly instead of re-fetching every database and connection string
    from the Orchard REST API. Falls back to API discovery when no enrolled
    targets exist or when ``encryption_key`` is not set.
    """
    from .cli import build_target_from_orchard_payload, claim_target_schema, load_claimed_orchard_schemas
    from .engine import sanitize_error_message
    from .state import TARGETS_TABLE, load_enabled_targets

    ensure_catalog_schema(wh_conn)
    ensure_approvals_schema(wh_conn)

    run_id = str(uuid.uuid4())
    started = time.monotonic()
    report = CatalogSyncReport(sync_run_id=run_id, status="ok")

    with wh_conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {CATALOG_SYNC_RUNS_TABLE} (sync_run_id, status) VALUES (%s::uuid, 'running')",
            (run_id,),
        )
    wh_conn.commit()

    sling_managed = (
        frozenset() if include_sling_managed else _load_sling_managed_schemas(catalog_path)
    )
    connect_fn = connect_source_fn or _default_connect_source

    try:
        all_api_db_ids: set[str] = set()
        can_detect_removals = False
        target_entries: list[tuple[OrchardSyncTarget, str]] = []

        enrolled_by_id: dict[str, OrchardSyncTarget] = {}
        if use_enrolled_targets and encryption_key:
            with wh_conn.cursor() as cur:
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TARGETS_TABLE,))
                has_targets_table = bool(cur.fetchone()[0])
            if has_targets_table:
                for t in load_enabled_targets(wh_conn, encryption_key, database_ids=database_ids):
                    enrolled_by_id[t.database_id] = t

        if enrolled_by_id and client is None:
            # Offline/test mode with no API client: reuse enrolled targets directly.
            target_entries = [(t, "ready") for t in enrolled_by_id.values()]
        else:
            if client is None:
                raise ValueError("OrchardApiClient is required when no enrolled targets are available")

            if database_ids:
                target_ids = list(dict.fromkeys(database_ids))
                summary_slug_counts: dict[str, int] = {}
                status_by_id: dict[str, str] = {}
            else:
                can_detect_removals = True
                summaries = client.list_databases(org_id=org_id)
                summary_slug_counts = {}
                target_ids = []
                status_by_id = {}
                for row in summaries:
                    if row.get("id"):
                        all_api_db_ids.add(str(row["id"]))
                    status = str(row.get("status") or "").lower()
                    if status and status not in READY_DB_STATUSES:
                        continue
                    proj = row.get("project") or {}
                    slug = (proj.get("slug") or proj.get("name") or "").lower()
                    summary_slug_counts[slug] = summary_slug_counts.get(slug, 0) + 1
                    if row.get("id"):
                        db_id = str(row["id"])
                        target_ids.append(db_id)
                        status_by_id[db_id] = status or "ready"

            # Reuse already-enrolled targets for ready DBs (0 per-database API calls),
            # and fetch via API only for DBs not yet enrolled.
            missing_ids: list[str] = []
            for db_id in target_ids:
                enrolled_target = enrolled_by_id.get(db_id)
                if enrolled_target is not None:
                    target_entries.append((enrolled_target, status_by_id.get(db_id, "ready")))
                else:
                    missing_ids.append(db_id)

            records: list[tuple[dict[str, Any], dict[str, Any]]] = []
            for db_id in missing_ids:
                try:
                    meta = client.get_database(db_id, fast=True)
                    conn_payload = client.get_database_connection(db_id)
                    records.append((meta, conn_payload))
                except Exception as exc:
                    err_msg = sanitize_error_message(exc)
                    report.database_errors.append({"database_id": db_id, "error": err_msg})

            slug_counts = dict(summary_slug_counts)
            if database_ids:
                for payload, _conn_payload in records:
                    proj = payload.get("project") or {}
                    slug = (proj.get("slug") or proj.get("name") or "").lower()
                    slug_counts[slug] = slug_counts.get(slug, 0) + 1

            # Databases not enrolled yet get the same name discovery will give them:
            # never one the sync's records tie to other databases (a copy a moved
            # database left behind), nor one another database in this batch took.
            claimed = dict(load_claimed_orchard_schemas(wh_conn)) if records else {}
            for payload, conn_payload in records:
                db_id = str(payload.get("id") or "")
                try:
                    proj = payload.get("project") or {}
                    slug = (proj.get("slug") or proj.get("name") or "").lower()
                    target = build_target_from_orchard_payload(
                        payload,
                        connection=conn_payload,
                        include_db_label=include_db_label or slug_counts.get(slug, 0) > 1,
                        claimed=claimed,
                    )
                    claim_target_schema(claimed, target.target_schema, target.database_id)
                    orchard_status = status_by_id.get(
                        target.database_id, str(payload.get("status") or "ready")
                    )
                    target_entries.append((target, orchard_status))
                except Exception as exc:
                    err_msg = sanitize_error_message(exc)
                    logger.warning("Orchard catalog sync failed for database %s: %s", db_id, err_msg)
                    report.database_errors.append({"database_id": db_id, "error": err_msg})

        seen_db_ids: set[str] = set()
        for target, orchard_status in target_entries:
            db_id = target.database_id
            redact: tuple[str, ...] = (target.password,)
            try:
                if target.target_schema in sling_managed:
                    report.skipped_sling_managed += 1
                    continue
                seen_db_ids.add(target.database_id)
                if use_ssh_relay:
                    with SshRelayTunnel(resolve_probe_host(target), target.port, relay_command=relay_command) as tun:
                        src_conn = connect_fn(
                            target,
                            source_sslmode=source_sslmode,
                            host_override=tun.local_host,
                            port_override=tun.local_port,
                        )
                        try:
                            src_conn.autocommit = True
                            cols = introspect_database_columns(src_conn)
                        finally:
                            src_conn.close()
                else:
                    src_conn = connect_fn(target, source_sslmode=source_sslmode)
                    try:
                        src_conn.autocommit = True
                        cols = introspect_database_columns(src_conn)
                    finally:
                        src_conn.close()

                db_info = CatalogDatabaseInfo(
                    database_id=target.database_id,
                    project_id=target.project_id,
                    project_slug=target.project_slug,
                    db_name=target.db_name,
                    target_schema=target.target_schema,
                    orchard_status=orchard_status,
                )
                res = apply_database_catalog_snapshot(wh_conn, db_info, cols, sync_run_id=run_id)
                if res.get("status") != "skipped_locked":
                    report.databases_scanned += 1
                    report.tables_scanned += int(res.get("tables", 0))
                    report.columns_scanned += int(res.get("columns", 0))
                    report.events_written += int(res.get("events_written", 0))
            except Exception as exc:
                wh_conn.rollback()
                err_msg = sanitize_error_message(exc, secrets_to_redact=redact)
                logger.warning("Orchard catalog sync failed for database %s: %s", db_id, err_msg)
                report.database_errors.append({"database_id": db_id, "error": err_msg})
                try:
                    with wh_conn.cursor() as cur:
                        cur.execute(
                            f"UPDATE {CATALOG_DATABASES_TABLE} SET last_error = %s WHERE database_id = %s",
                            (err_msg, db_id),
                        )
                    wh_conn.commit()
                except Exception:
                    wh_conn.rollback()

        seen_all_ids = seen_db_ids | all_api_db_ids
        if can_detect_removals and not database_ids and not org_id and not report.database_errors and seen_all_ids:
            report.events_written += record_removed_databases(
                wh_conn, seen_all_ids, sync_run_id=run_id
            )

        if report.database_errors:
            report.status = "partial_error" if report.databases_scanned > 0 else "error"
            report.error = "; ".join(f"{e['database_id']}: {e['error']}" for e in report.database_errors)[:500]
    except Exception as exc:
        wh_conn.rollback()
        report.status = "error"
        report.error = sanitize_error_message(exc)
    finally:
        report.duration_ms = int((time.monotonic() - started) * 1000)
        try:
            with wh_conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE {CATALOG_SYNC_RUNS_TABLE} SET
                        finished_at = NOW(),
                        status = %s,
                        databases_scanned = %s,
                        tables_scanned = %s,
                        columns_scanned = %s,
                        events_written = %s,
                        duration_ms = %s,
                        error = %s
                    WHERE sync_run_id = %s::uuid
                    """,
                    (
                        report.status,
                        report.databases_scanned,
                        report.tables_scanned,
                        report.columns_scanned,
                        report.events_written,
                        report.duration_ms,
                        report.error,
                        run_id,
                    ),
                )
            wh_conn.commit()
        except Exception:
            wh_conn.rollback()

    return report


def load_pending_reviews(
    wh_conn: Any,
    *,
    database_ids: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Keyless read of tables awaiting review.

    That is tables awaiting initial review, tables paused by incompatible schema
    drift, and tables that only gained columns: those keep syncing their approved
    columns (``sync_status`` stays ``syncing``) and list the withheld new columns
    in ``pending_new_columns`` until an approval covers them.
    """
    with wh_conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
            (TABLE_STATUS_TABLE, CATALOG_COLUMNS_TABLE),
        )
        if not cur.fetchone()[0]:
            return []

        params: list[Any] = [[STATUS_PENDING_INITIAL_REVIEW, STATUS_DRIFT_PAUSED]]
        where = "WHERE (s.sync_status = ANY(%s) OR s.drift_diff_json IS NOT NULL)"
        if database_ids:
            where += " AND s.database_id = ANY(%s)"
            params.append(database_ids)

        cur.execute(
            f"""
            SELECT
                s.database_id,
                s.target_schema,
                s.source_schema,
                s.table_name,
                s.warehouse_table_name,
                s.sync_status,
                s.status_reason,
                s.live_schema_fingerprint,
                s.approved_schema_fingerprint,
                s.drift_detected_at,
                s.drift_diff_json,
                s.approval_id,
                s.approval_version,
                s.ops_run_ref,
                a.column_rules_json,
                a.rationale
            FROM {TABLE_STATUS_TABLE} s
            LEFT JOIN {APPROVALS_TABLE} a
              ON a.approval_id = s.approval_id
            {where}
            ORDER BY s.target_schema, s.source_schema, s.table_name
            """,
            params,
        )
        status_rows = cur.fetchall()

        if not status_rows:
            return []

        db_ids = sorted({r[0] for r in status_rows})
        cur.execute(
            f"""
            SELECT database_id, source_schema, table_name, column_name, pg_type, is_nullable, ordinal_position
            FROM {CATALOG_COLUMNS_TABLE}
            WHERE database_id = ANY(%s)
            ORDER BY database_id, source_schema, table_name, ordinal_position
            """,
            (db_ids,),
        )
        cols_by_key: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
        for db_id, src_schema, tbl_name, col_name, pg_type, is_nullable, ord_pos in cur.fetchall():
            cols_by_key.setdefault((db_id, src_schema, tbl_name), []).append({
                "column_name": col_name,
                "pg_type": pg_type,
                "is_nullable": bool(is_nullable),
                "ordinal_position": int(ord_pos),
            })

    out: list[dict[str, Any]] = []
    for row in status_rows:
        key = (row[0], row[2], row[3])
        drift_diff = row[10] if not isinstance(row[10], str) else json.loads(row[10])
        prior_rules = row[14] if not isinstance(row[14], str) else json.loads(row[14] or "{}")
        out.append({
            "database_id": row[0],
            "target_schema": row[1],
            "source_schema": row[2],
            "table_name": row[3],
            "warehouse_table_name": row[4],
            "sync_status": row[5],
            "status_reason": row[6],
            "live_schema_fingerprint": row[7],
            "approved_schema_fingerprint": row[8],
            "drift_detected_at": row[9].isoformat() if row[9] else None,
            "drift_diff": drift_diff,
            "pending_new_columns": (
                [str(x["column"]) for x in (drift_diff or {}).get("added") or []]
                if row[5] != STATUS_DRIFT_PAUSED
                else []
            ),
            "approval_id": str(row[11]) if row[11] else None,
            "approval_version": int(row[12]) if row[12] is not None else None,
            "ops_run_ref": row[13],
            "prior_column_rules": prior_rules,
            "prior_rationale": row[15],
            "columns": cols_by_key.get(key, []),
        })
    return out
