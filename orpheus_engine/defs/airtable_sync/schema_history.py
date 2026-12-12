"""Airtable metadata catalog with a full SCD Type 2 field history.

Reads ``GET /v0/meta/bases`` and ``GET /v0/meta/bases/{baseId}/tables`` with the
PAT, and (when present) ``base_airtable_audit_logs.events`` to decide which
bases changed since the last run. Metadata only: no record values.

Tables (all in ``ops``, readable by ``pg_read_all_data``; names and types only):

* ``airtable_catalog_bases`` — one row per base seen by the PAT, the audit log or
  the Enterprise API; ``pat_accessible`` is false for Enterprise bases the PAT
  cannot read, and ``inaccessible_reason`` says why: ``pat_access_missing`` (a real
  sync gap: share the base with the sync token) or ``component_library`` (an
  Airtable Enterprise Component Library base, which the REST and Metadata APIs
  never serve, so it is not a gap; see ``component_library_workspaces``). A base
  the PAT can read has ``inaccessible_reason`` NULL. Audit-log bases come from the
  last 30 days, except bases in a Component Library workspace, which come from the
  whole audit log (``audit_component_library_bases``). ``workspace_id`` comes from the
  Enterprise workspace listing (``workspace.baseIds``) for every base it lists,
  readable or not, else from the base's latest audit-log event; a base moved to
  another workspace is updated on the next run and writes a ``base_moved`` event.
  Each run compares it with the ``org_id`` of the base's Airtable grants in
  ``ops.permission_grants`` (``workspace_agreement_with_permissions``);
* ``airtable_catalog_tables`` — current tables, with ``is_synced_table`` and
  ``table_schema_fingerprint`` (field ids, types and semantic options, never names);
* ``airtable_catalog_fields`` — current fields keyed by ``(base_id, table_id, field_id)``;
* ``airtable_catalog_events`` — append-only change log;
* ``airtable_catalog_history`` — SCD Type 2 ``[valid_from, valid_to)`` per field;
  a rename, type change or definition change closes one interval and opens the next;
* ``airtable_catalog_sync_runs`` — one row per run.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Iterable, Mapping

from .approvals import (
    CATALOG_BASES_TABLE,
    CATALOG_FIELDS_TABLE,
    CATALOG_TABLES_TABLE,
    TABLE_STATUS_TABLE,
    airtable_base_lock_key,
    airtable_schema_lock_key,
    ensure_approvals_schema,
    refresh_base_table_statuses,
)
from .client import AirtableApiError
from .config import AUDIT_LOG_EVENTS_TABLE
from .fields import (
    CatalogField,
    compute_base_schema_fingerprint,
    compute_table_schema_fingerprint,
    field_definition,
    is_synced_table,
)
from .redaction import redact_secrets

logger = logging.getLogger(__name__)

CATALOG_EVENTS_TABLE = "ops.airtable_catalog_events"
CATALOG_HISTORY_TABLE = "ops.airtable_catalog_history"
CATALOG_SYNC_RUNS_TABLE = "ops.airtable_catalog_sync_runs"

EVENT_TYPES = (
    "base_added", "base_removed", "table_added", "table_removed", "table_renamed",
    "field_added", "field_removed", "field_renamed", "field_type_changed",
    "field_formula_changed", "pat_access_missing", "base_moved",
)
# The name Postgres gave the inline CHECK on ``event_type``; widened in place when
# ``EVENT_TYPES`` grows.
EVENT_TYPE_CHECK = "airtable_catalog_events_event_type_check"
# Audit-log actions that change a base's schema. The first groups are action
# names observed in ``base_airtable_audit_logs.events``; the rest are documented or
# older spellings kept as a harmless superset.
DDL_AUDIT_ACTIONS = (
    # Fields.
    "configureField", "createField", "deleteField", "renameField", "duplicateField",
    "updatePrimaryField", "restoreField", "updateFieldConfig", "updateFieldName", "updateFieldType",
    # Tables and sync sources.
    "createTable", "trashTable", "deleteTable", "renameTable", "updateTableName", "restoreTable",
    "duplicateTable", "createSyncSource",
    # Whole-base schema replacement.
    "createBase", "applyChangesFromSandbox", "restoreBaseFromSnapshot", "restoreBaseFromTrash",
    "deleteBase", "trashBase", "restoreBase", "duplicateBase", "moveBase",
)
# Audit-log actions that remove or bring back a whole base.
BASE_DELETED_AUDIT_ACTIONS = ("deleteBase", "trashBase", "permanentlyDeleteBase")
BASE_RESTORED_AUDIT_ACTIONS = ("restoreBase", "restoreBaseFromTrash", "createBase", "duplicateBase")
# Audit-log actions on Component Library components. Airtable keeps a Component
# Library in a workspace of its own that is not among the Enterprise account's
# ``workspaceIds``; its bases appear in the audit log but return 403 to the REST and
# Metadata APIs even for an Enterprise admin who collaborates on them.
COMPONENT_AUDIT_ACTIONS = (
    "publishComponent", "createComponent", "deleteComponent", "updateComponent",
    "unpublishComponent", "addComponentCollaborator", "removeComponentCollaborator",
    "addComponentAudienceMember", "removeComponentAudienceMember",
)
COMPONENT_MODEL_TYPE = "component"
INACCESSIBLE_PAT_MISSING = "pat_access_missing"
INACCESSIBLE_COMPONENT_LIBRARY = "component_library"

AUDIT_OVERLAP = timedelta(minutes=30)
AUDIT_LOOKBACK = timedelta(days=30)
MAX_AUDIT_BASES = 50_000


@dataclass(frozen=True)
class BaseInfo:
    base_id: str
    base_name: str | None = None
    permission_level: str | None = None
    workspace_id: str | None = None


@dataclass
class CatalogSyncReport:
    sync_run_id: str
    status: str = "ok"
    bases_listed: int = 0
    bases_introspected: int = 0
    tables_scanned: int = 0
    fields_scanned: int = 0
    events_written: int = 0
    pat_access_missing: int = 0
    component_library_bases: int = 0
    bases_removed: int = 0
    bases_skipped_locked: int = 0
    bases_deferred: int = 0
    workspace_ids_filled: int = 0
    bases_moved: int = 0
    workspace_agreement: dict[str, Any] | None = None
    duration_ms: int = 0
    error: str | None = None
    base_errors: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


def ensure_catalog_schema(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL "
            "AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL "
            "AND EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'ops' "
            "            AND table_name = 'airtable_catalog_bases' AND column_name = 'inaccessible_reason') "
            "AND EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass(%s) AND conname = %s "
            "            AND pg_get_constraintdef(oid) LIKE %s)",
            (CATALOG_BASES_TABLE, CATALOG_TABLES_TABLE, CATALOG_FIELDS_TABLE, CATALOG_EVENTS_TABLE,
             CATALOG_HISTORY_TABLE, CATALOG_SYNC_RUNS_TABLE,
             CATALOG_EVENTS_TABLE, EVENT_TYPE_CHECK, f"%'{EVENT_TYPES[-1]}'%"),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return
        # Serialize first-run DDL (concurrent CREATE ... IF NOT EXISTS can collide on pg_type).
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (airtable_schema_lock_key(),))
        cur.execute("SET LOCAL lock_timeout = '30s'")
        event_types = ", ".join(f"'{e}'" for e in EVENT_TYPES)
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {CATALOG_BASES_TABLE} (
                base_id TEXT PRIMARY KEY,
                base_name TEXT,
                workspace_id TEXT,
                pat_permission_level TEXT,
                pat_accessible BOOLEAN,
                enterprise_seen BOOLEAN NOT NULL DEFAULT FALSE,
                seen_via TEXT[] NOT NULL DEFAULT '{{}}',
                schema_fingerprint TEXT,
                table_count INTEGER NOT NULL DEFAULT 0,
                field_count INTEGER NOT NULL DEFAULT 0,
                first_seen_at TIMESTAMPTZ NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                last_introspected_at TIMESTAMPTZ,
                removed_at TIMESTAMPTZ,
                last_error TEXT
            );
            CREATE INDEX IF NOT EXISTS airtable_catalog_bases_access_idx
                ON {CATALOG_BASES_TABLE} (pat_accessible, enterprise_seen);
            ALTER TABLE {CATALOG_BASES_TABLE} ADD COLUMN IF NOT EXISTS inaccessible_reason TEXT;

            CREATE TABLE IF NOT EXISTS {CATALOG_TABLES_TABLE} (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                table_name TEXT NOT NULL,
                primary_field_id TEXT,
                is_synced_table BOOLEAN NOT NULL DEFAULT FALSE,
                table_schema_fingerprint TEXT NOT NULL,
                field_count INTEGER NOT NULL DEFAULT 0,
                first_seen_at TIMESTAMPTZ NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (base_id, table_id)
            );

            CREATE TABLE IF NOT EXISTS {CATALOG_FIELDS_TABLE} (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                field_id TEXT NOT NULL,
                field_name TEXT NOT NULL,
                field_type TEXT NOT NULL,
                options_json JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                definition_fingerprint TEXT NOT NULL,
                first_seen_at TIMESTAMPTZ NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (base_id, table_id, field_id)
            );

            CREATE TABLE IF NOT EXISTS {CATALOG_EVENTS_TABLE} (
                event_id BIGSERIAL PRIMARY KEY,
                sync_run_id UUID NOT NULL,
                observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                base_id TEXT NOT NULL,
                table_id TEXT,
                field_id TEXT,
                event_type TEXT NOT NULL CHECK (event_type IN ({event_types})),
                before_json JSONB,
                after_json JSONB
            );
            CREATE INDEX IF NOT EXISTS airtable_catalog_events_observed_idx
                ON {CATALOG_EVENTS_TABLE} (observed_at DESC);
            CREATE INDEX IF NOT EXISTS airtable_catalog_events_base_idx
                ON {CATALOG_EVENTS_TABLE} (base_id, table_id, observed_at DESC);

            CREATE TABLE IF NOT EXISTS {CATALOG_HISTORY_TABLE} (
                history_id BIGSERIAL PRIMARY KEY,
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                field_id TEXT NOT NULL,
                field_name TEXT NOT NULL,
                field_type TEXT NOT NULL,
                options_json JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                definition_fingerprint TEXT NOT NULL,
                valid_from TIMESTAMPTZ NOT NULL,
                valid_to TIMESTAMPTZ,
                open_run_id UUID NOT NULL,
                close_run_id UUID,
                CHECK (valid_to IS NULL OR valid_to >= valid_from)
            );
            -- Widen the event_type CHECK on tables created before the newest event type.
            ALTER TABLE {CATALOG_EVENTS_TABLE} DROP CONSTRAINT IF EXISTS {EVENT_TYPE_CHECK};
            ALTER TABLE {CATALOG_EVENTS_TABLE} ADD CONSTRAINT {EVENT_TYPE_CHECK}
                CHECK (event_type IN ({event_types}));
            CREATE UNIQUE INDEX IF NOT EXISTS airtable_catalog_history_open_uidx
                ON {CATALOG_HISTORY_TABLE} (base_id, table_id, field_id) WHERE valid_to IS NULL;
            CREATE INDEX IF NOT EXISTS airtable_catalog_history_field_idx
                ON {CATALOG_HISTORY_TABLE} (base_id, table_id, field_id, valid_from, valid_to);

            CREATE TABLE IF NOT EXISTS {CATALOG_SYNC_RUNS_TABLE} (
                sync_run_id UUID PRIMARY KEY,
                started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                finished_at TIMESTAMPTZ,
                status TEXT NOT NULL,
                mode TEXT,
                bases_listed INTEGER NOT NULL DEFAULT 0,
                bases_introspected INTEGER NOT NULL DEFAULT 0,
                tables_scanned INTEGER NOT NULL DEFAULT 0,
                fields_scanned INTEGER NOT NULL DEFAULT 0,
                events_written INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                base_errors JSONB
            );
            """
        )
    conn.commit()


def _event(run_id: str, at: datetime, base_id: str, table_id: str | None, field_id: str | None,
           event_type: str, before: Any, after: Any) -> tuple[Any, ...]:
    return (
        run_id, at, base_id, table_id, field_id, event_type,
        json.dumps(before, sort_keys=True) if before is not None else None,
        json.dumps(after, sort_keys=True) if after is not None else None,
    )


def _insert_events(cur: Any, events: list[tuple[Any, ...]]) -> None:
    if not events:
        return
    from psycopg2.extras import execute_values

    execute_values(
        cur,
        f"""
        INSERT INTO {CATALOG_EVENTS_TABLE}
            (sync_run_id, observed_at, base_id, table_id, field_id, event_type, before_json, after_json)
        VALUES %s
        """,
        events,
        template="(%s::uuid, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb)",
    )


def _field_state(f: CatalogField) -> dict[str, Any]:
    return {"field_name": f.field_name, "field_type": f.field_type, "definition": field_definition(f.as_raw())}


def apply_base_catalog_snapshot(
    conn: Any,
    base: BaseInfo,
    tables: Iterable[Mapping[str, Any]],
    *,
    sync_run_id: str | None = None,
    seen_via: str = "pat",
) -> dict[str, Any]:
    """Atomically apply one base's ``/tables`` response: current rows, events, SCD2 history, statuses."""
    ensure_catalog_schema(conn)
    ensure_approvals_schema(conn)
    run_id = sync_run_id or str(uuid.uuid4())
    table_list = [t for t in tables if t.get("id")]
    live_tables: dict[str, dict[str, Any]] = {}
    live_fields: dict[tuple[str, str], CatalogField] = {}
    for t in table_list:
        tid = str(t["id"])
        raw_fields = [f for f in (t.get("fields") or []) if f.get("id")]
        live_tables[tid] = {
            "table_name": str(t.get("name") or ""),
            "primary_field_id": t.get("primaryFieldId"),
            "is_synced_table": is_synced_table(raw_fields),
            "fingerprint": compute_table_schema_fingerprint(raw_fields),
            "field_count": len(raw_fields),
        }
        for raw in raw_fields:
            f = CatalogField.from_api(tid, raw)
            live_fields[(tid, f.field_id)] = f
    base_fp = compute_base_schema_fingerprint((t, v["fingerprint"]) for t, v in live_tables.items())

    events: list[tuple[Any, ...]] = []
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (airtable_base_lock_key(base.base_id),))
        if not cur.fetchone()[0]:
            conn.rollback()
            return {"status": "skipped_locked", "events_written": 0}
        cur.execute("SELECT NOW()")
        now = cur.fetchone()[0]

        cur.execute(
            f"SELECT base_name, removed_at, pat_accessible FROM {CATALOG_BASES_TABLE} WHERE base_id = %s FOR UPDATE",
            (base.base_id,),
        )
        existing_base = cur.fetchone()
        if existing_base is None or existing_base[1] is not None:
            events.append(_event(run_id, now, base.base_id, None, None, "base_added", None,
                                 {"base_name": base.base_name, "workspace_id": base.workspace_id}))
        cur.execute(
            f"""
            INSERT INTO {CATALOG_BASES_TABLE} (
                base_id, base_name, workspace_id, pat_permission_level, pat_accessible, seen_via,
                schema_fingerprint, table_count, field_count, first_seen_at, last_seen_at,
                last_introspected_at, removed_at, last_error
            ) VALUES (%s, %s, %s, %s, TRUE, ARRAY[%s], %s, %s, %s, %s, %s, %s, NULL, NULL)
            ON CONFLICT (base_id) DO UPDATE SET
                base_name = COALESCE(EXCLUDED.base_name, {CATALOG_BASES_TABLE}.base_name),
                workspace_id = COALESCE(EXCLUDED.workspace_id, {CATALOG_BASES_TABLE}.workspace_id),
                pat_permission_level = COALESCE(EXCLUDED.pat_permission_level, {CATALOG_BASES_TABLE}.pat_permission_level),
                pat_accessible = TRUE,
                seen_via = (SELECT ARRAY(SELECT DISTINCT unnest({CATALOG_BASES_TABLE}.seen_via || EXCLUDED.seen_via) ORDER BY 1)),
                schema_fingerprint = EXCLUDED.schema_fingerprint,
                table_count = EXCLUDED.table_count,
                field_count = EXCLUDED.field_count,
                last_seen_at = EXCLUDED.last_seen_at,
                last_introspected_at = EXCLUDED.last_introspected_at,
                removed_at = NULL,
                last_error = NULL
            """,
            (base.base_id, base.base_name, base.workspace_id, base.permission_level, seen_via, base_fp,
             len(live_tables), len(live_fields), now, now, now),
        )

        cur.execute(
            f"SELECT table_id, table_name, table_schema_fingerprint FROM {CATALOG_TABLES_TABLE} WHERE base_id = %s FOR UPDATE",
            (base.base_id,),
        )
        existing_tables = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
        cur.execute(
            f"""
            SELECT table_id, field_id, field_name, field_type, options_json, definition_fingerprint
            FROM {CATALOG_FIELDS_TABLE} WHERE base_id = %s FOR UPDATE
            """,
            (base.base_id,),
        )
        existing_fields = {
            (r[0], r[1]): CatalogField(r[0], r[1], r[2], r[3], r[4] if not isinstance(r[4], str) else json.loads(r[4]), r[5])
            for r in cur.fetchall()
        }

        for tid in sorted(set(live_tables) - set(existing_tables)):
            info = live_tables[tid]
            events.append(_event(run_id, now, base.base_id, tid, None, "table_added", None,
                                 {"table_name": info["table_name"], "table_schema_fingerprint": info["fingerprint"],
                                  "is_synced_table": info["is_synced_table"]}))
        for tid in sorted(set(existing_tables) - set(live_tables)):
            events.append(_event(run_id, now, base.base_id, tid, None, "table_removed",
                                 {"table_name": existing_tables[tid][0]}, None))
        for tid in sorted(set(live_tables) & set(existing_tables)):
            if existing_tables[tid][0] != live_tables[tid]["table_name"]:
                events.append(_event(run_id, now, base.base_id, tid, None, "table_renamed",
                                     {"table_name": existing_tables[tid][0]},
                                     {"table_name": live_tables[tid]["table_name"]}))

        closing: list[tuple[str, str]] = []
        opening: list[CatalogField] = []
        options_only: list[CatalogField] = []
        for key, f in sorted(live_fields.items()):
            old = existing_fields.get(key)
            if old is None:
                events.append(_event(run_id, now, base.base_id, key[0], key[1], "field_added", None, _field_state(f)))
                opening.append(f)
                continue
            interval_changed = False
            if old.field_name != f.field_name:
                events.append(_event(run_id, now, base.base_id, key[0], key[1], "field_renamed",
                                     {"field_name": old.field_name}, {"field_name": f.field_name}))
                interval_changed = True
            if old.field_type != f.field_type:
                events.append(_event(run_id, now, base.base_id, key[0], key[1], "field_type_changed",
                                     _field_state(old), _field_state(f)))
                interval_changed = True
            elif old.definition_fingerprint != f.definition_fingerprint:
                events.append(_event(run_id, now, base.base_id, key[0], key[1], "field_formula_changed",
                                     _field_state(old), _field_state(f)))
                interval_changed = True
            if interval_changed:
                closing.append(key)
                opening.append(f)
            elif old.options != f.options:
                options_only.append(f)
        removed_keys = sorted(set(existing_fields) - set(live_fields))
        for key in removed_keys:
            events.append(_event(run_id, now, base.base_id, key[0], key[1], "field_removed",
                                 _field_state(existing_fields[key]), None))
        closing.extend(removed_keys)

        from psycopg2.extras import execute_values

        if closing:
            execute_values(
                cur,
                f"""
                UPDATE {CATALOG_HISTORY_TABLE} AS h SET valid_to = v.valid_to, close_run_id = v.run_id
                FROM (VALUES %s) AS v(base_id, table_id, field_id, valid_to, run_id)
                WHERE h.valid_to IS NULL AND h.base_id = v.base_id
                  AND h.table_id = v.table_id AND h.field_id = v.field_id
                """,
                [(base.base_id, t, fid, now, run_id) for t, fid in closing],
                template="(%s, %s, %s, %s::timestamptz, %s::uuid)",
            )
        if opening:
            execute_values(
                cur,
                f"""
                INSERT INTO {CATALOG_HISTORY_TABLE} (
                    base_id, table_id, field_id, field_name, field_type, options_json,
                    definition_fingerprint, valid_from, valid_to, open_run_id
                ) VALUES %s
                """,
                [(base.base_id, f.table_id, f.field_id, f.field_name, f.field_type,
                  json.dumps(f.options, sort_keys=True), f.definition_fingerprint, now, None, run_id)
                 for f in opening],
                template="(%s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s::timestamptz, %s::uuid)",
            )
        if options_only:
            execute_values(
                cur,
                f"""
                UPDATE {CATALOG_HISTORY_TABLE} AS h SET options_json = v.options_json::jsonb
                FROM (VALUES %s) AS v(base_id, table_id, field_id, options_json)
                WHERE h.valid_to IS NULL AND h.base_id = v.base_id
                  AND h.table_id = v.table_id AND h.field_id = v.field_id
                """,
                [(base.base_id, f.table_id, f.field_id, json.dumps(f.options, sort_keys=True)) for f in options_only],
            )

        if removed_keys:
            execute_values(
                cur,
                f"""
                DELETE FROM {CATALOG_FIELDS_TABLE} AS c USING (VALUES %s) AS v(base_id, table_id, field_id)
                WHERE c.base_id = v.base_id AND c.table_id = v.table_id AND c.field_id = v.field_id
                """,
                [(base.base_id, t, fid) for t, fid in removed_keys],
            )
        removed_tables = sorted(set(existing_tables) - set(live_tables))
        if removed_tables:
            cur.execute(
                f"DELETE FROM {CATALOG_TABLES_TABLE} WHERE base_id = %s AND table_id = ANY(%s)",
                (base.base_id, removed_tables),
            )
        if live_fields:
            execute_values(
                cur,
                f"""
                INSERT INTO {CATALOG_FIELDS_TABLE} (
                    base_id, table_id, field_id, field_name, field_type, options_json,
                    definition_fingerprint, first_seen_at, last_seen_at
                ) VALUES %s
                ON CONFLICT (base_id, table_id, field_id) DO UPDATE SET
                    field_name = EXCLUDED.field_name, field_type = EXCLUDED.field_type,
                    options_json = EXCLUDED.options_json,
                    definition_fingerprint = EXCLUDED.definition_fingerprint,
                    last_seen_at = EXCLUDED.last_seen_at
                """,
                [(base.base_id, f.table_id, f.field_id, f.field_name, f.field_type,
                  json.dumps(f.options, sort_keys=True), f.definition_fingerprint, now, now)
                 for f in live_fields.values()],
                template="(%s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s)",
            )
        if live_tables:
            execute_values(
                cur,
                f"""
                INSERT INTO {CATALOG_TABLES_TABLE} (
                    base_id, table_id, table_name, primary_field_id, is_synced_table,
                    table_schema_fingerprint, field_count, first_seen_at, last_seen_at
                ) VALUES %s
                ON CONFLICT (base_id, table_id) DO UPDATE SET
                    table_name = EXCLUDED.table_name, primary_field_id = EXCLUDED.primary_field_id,
                    is_synced_table = EXCLUDED.is_synced_table,
                    table_schema_fingerprint = EXCLUDED.table_schema_fingerprint,
                    field_count = EXCLUDED.field_count, last_seen_at = EXCLUDED.last_seen_at
                """,
                [(base.base_id, tid, v["table_name"], v["primary_field_id"], v["is_synced_table"],
                  v["fingerprint"], v["field_count"], now, now) for tid, v in live_tables.items()],
            )
        _insert_events(cur, events)
        refresh_base_table_statuses(cur, base.base_id)
    conn.commit()
    return {
        "status": "ok",
        "events_written": len(events),
        "tables": len(live_tables),
        "fields": len(live_fields),
    }


def record_pat_access_missing(
    conn: Any,
    enterprise_bases: Mapping[str, Mapping[str, Any]],
    pat_base_ids: Iterable[str],
    *,
    sync_run_id: str,
) -> int:
    """Flag Enterprise-visible bases the PAT cannot read; one event per transition into that state."""
    accessible = set(pat_base_ids)
    missing = {b: info for b, info in enterprise_bases.items() if b not in accessible}
    events: list[tuple[Any, ...]] = []
    with conn.cursor() as cur:
        cur.execute("SELECT NOW()")
        now = cur.fetchone()[0]
        if enterprise_bases:
            cur.execute(
                f"UPDATE {CATALOG_BASES_TABLE} SET enterprise_seen = TRUE WHERE base_id = ANY(%s) AND NOT enterprise_seen",
                (sorted(enterprise_bases),),
            )
        for base_id, info in sorted(missing.items()):
            cur.execute(
                f"SELECT pat_accessible FROM {CATALOG_BASES_TABLE} WHERE base_id = %s FOR UPDATE",
                (base_id,),
            )
            row = cur.fetchone()
            via = sorted(set(info.get("seen_via") or []))
            if row is None:
                cur.execute(
                    f"""
                    INSERT INTO {CATALOG_BASES_TABLE} (base_id, workspace_id, pat_accessible, enterprise_seen,
                        seen_via, first_seen_at, last_seen_at)
                    VALUES (%s, %s, FALSE, TRUE, %s, %s, %s)
                    """,
                    (base_id, info.get("workspace_id"), via, now, now),
                )
            else:
                cur.execute(
                    f"""
                    UPDATE {CATALOG_BASES_TABLE} SET pat_accessible = FALSE, enterprise_seen = TRUE,
                        workspace_id = COALESCE(workspace_id, %s), last_seen_at = %s,
                        seen_via = (SELECT ARRAY(SELECT DISTINCT unnest(seen_via || %s::text[]) ORDER BY 1))
                    WHERE base_id = %s
                    """,
                    (info.get("workspace_id"), now, via, base_id),
                )
            if row is None or row[0] is not False:
                events.append(_event(sync_run_id, now, base_id, None, None, "pat_access_missing",
                                     {"pat_accessible": row[0] if row else None},
                                     {"pat_accessible": False, "seen_via": via,
                                      "workspace_id": info.get("workspace_id")}))
        _insert_events(cur, events)
    conn.commit()
    return len(events)


def record_removed_bases(
    conn: Any,
    listed_base_ids: Iterable[str],
    *,
    enterprise_base_ids: Iterable[str] = (),
    deleted_base_ids: Iterable[str] = (),
    enterprise_complete: bool = False,
    sync_run_id: str,
) -> dict[str, int]:
    """Bases the PAT listed before but not now: ``pat_access_missing`` if the Enterprise API still
    sees them, otherwise ``base_removed`` with every open field interval closed.

    A base already flagged ``pat_access_missing`` is removed too once it is gone
    for good: the audit log shows it deleted (``deleted_base_ids``), or the
    Enterprise workspace listing is complete (``enterprise_complete``), no longer
    lists it, and it was never seen only through the audit log.
    """
    listed = set(listed_base_ids)
    enterprise = set(enterprise_base_ids)
    deleted = set(deleted_base_ids)
    out = {"base_removed": 0, "pat_access_missing": 0}
    with conn.cursor() as cur:
        cur.execute("SELECT NOW()")
        now = cur.fetchone()[0]
        cur.execute(
            f"SELECT base_id, pat_accessible, seen_via FROM {CATALOG_BASES_TABLE} "
            "WHERE pat_accessible IS NOT NULL AND removed_at IS NULL"
        )
        gone: list[tuple[str, bool]] = []
        for base_id, accessible, seen_via in sorted(cur.fetchall()):
            if base_id in listed:
                continue
            if accessible:
                gone.append((base_id, True))
            elif base_id not in enterprise and (
                base_id in deleted or (enterprise_complete and "audit_log" not in (seen_via or []))
            ):
                gone.append((base_id, False))
        events: list[tuple[Any, ...]] = []
        for base_id, was_accessible in gone:
            if base_id in enterprise:
                cur.execute(f"UPDATE {CATALOG_BASES_TABLE} SET pat_accessible = FALSE WHERE base_id = %s", (base_id,))
                events.append(_event(sync_run_id, now, base_id, None, None, "pat_access_missing",
                                     {"pat_accessible": True}, {"pat_accessible": False}))
                out["pat_access_missing"] += 1
                continue
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (airtable_base_lock_key(base_id),))
            cur.execute(
                f"UPDATE {CATALOG_HISTORY_TABLE} SET valid_to = %s, close_run_id = %s::uuid "
                "WHERE base_id = %s AND valid_to IS NULL",
                (now, sync_run_id, base_id),
            )
            cur.execute(f"DELETE FROM {CATALOG_FIELDS_TABLE} WHERE base_id = %s", (base_id,))
            cur.execute(f"DELETE FROM {CATALOG_TABLES_TABLE} WHERE base_id = %s", (base_id,))
            cur.execute(f"DELETE FROM {TABLE_STATUS_TABLE} WHERE base_id = %s", (base_id,))
            cur.execute(
                f"UPDATE {CATALOG_BASES_TABLE} SET pat_accessible = FALSE, removed_at = %s WHERE base_id = %s",
                (now, base_id),
            )
            events.append(_event(sync_run_id, now, base_id, None, None, "base_removed",
                                 {"pat_accessible": was_accessible}, {"deleted_in_audit_log": base_id in deleted}))
            out["base_removed"] += 1
        _insert_events(cur, events)
    conn.commit()
    return out


# --- Change detection from the audit log -------------------------------------------------

def audit_log_available(conn: Any) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (AUDIT_LOG_EVENTS_TABLE,))
        ok = bool(cur.fetchone()[0])
    conn.commit()
    return ok


def audit_ddl_bases_since(conn: Any, since: datetime) -> dict[str, datetime]:
    """Bases with schema-changing audit events after ``since``; ``{}`` when the audit table does not exist."""
    if not audit_log_available(conn):
        return {}
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT base_id, MAX(timestamp) FROM {AUDIT_LOG_EVENTS_TABLE}
            WHERE timestamp > %s AND action = ANY(%s) AND base_id IS NOT NULL
            GROUP BY base_id LIMIT %s
            """,
            (since, list(DDL_AUDIT_ACTIONS), MAX_AUDIT_BASES),
        )
        out = {r[0]: r[1] for r in cur.fetchall()}
    conn.commit()
    _warn_if_audit_truncated("audit_ddl_bases_since", len(out))
    return out


def _warn_if_audit_truncated(query: str, rows: int) -> None:
    if rows >= MAX_AUDIT_BASES:
        logger.warning(json.dumps({
            "event": "airtable_audit_log_limit_hit",
            "query": query,
            "limit": MAX_AUDIT_BASES,
            "effect": "some bases were left out of this audit-log read; the periodic sweep still covers them",
        }, sort_keys=True))


def audit_deleted_bases(conn: Any, *, lookback: timedelta = AUDIT_LOOKBACK) -> set[str]:
    """Bases whose latest delete/trash audit event is newer than any restore (``set()`` without the audit table)."""
    if not audit_log_available(conn):
        return set()
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT base_id FROM {AUDIT_LOG_EVENTS_TABLE}
            WHERE timestamp > NOW() - %s AND base_id IS NOT NULL AND action = ANY(%s)
            GROUP BY base_id
            HAVING MAX(timestamp) FILTER (WHERE action = ANY(%s))
                 > COALESCE(MAX(timestamp) FILTER (WHERE action = ANY(%s)), '-infinity'::timestamptz)
            LIMIT %s
            """,
            (lookback, list(BASE_DELETED_AUDIT_ACTIONS + BASE_RESTORED_AUDIT_ACTIONS),
             list(BASE_DELETED_AUDIT_ACTIONS), list(BASE_RESTORED_AUDIT_ACTIONS), MAX_AUDIT_BASES),
        )
        out = {r[0] for r in cur.fetchall()}
    conn.commit()
    _warn_if_audit_truncated("audit_deleted_bases", len(out))
    return out


def audit_seen_bases(conn: Any, *, lookback: timedelta = AUDIT_LOOKBACK) -> dict[str, dict[str, Any]]:
    """Bases with any audit event in the lookback window (``{}`` without the audit table).

    ``workspace_id`` is the one on the base's latest event that names a workspace, so
    a base moved inside the window reports where it is now.
    """
    if not audit_log_available(conn):
        return {}
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT base_id,
                   (ARRAY_AGG(workspace_id ORDER BY timestamp DESC) FILTER (WHERE workspace_id IS NOT NULL))[1]
            FROM {AUDIT_LOG_EVENTS_TABLE}
            WHERE timestamp > NOW() - %s AND base_id IS NOT NULL
            GROUP BY base_id LIMIT %s
            """,
            (lookback, MAX_AUDIT_BASES),
        )
        out = {r[0]: {"workspace_id": r[1], "seen_via": ["audit_log"]} for r in cur.fetchall()}
    conn.commit()
    _warn_if_audit_truncated("audit_seen_bases", len(out))
    return out


def enterprise_listing(enterprise_client: Any, account_id: str) -> tuple[dict[str, dict[str, Any]], set[str]]:
    """Every base in the Enterprise account's workspaces, and the account's ``workspaceIds``."""
    account = enterprise_client.get_enterprise_account(account_id)
    out: dict[str, dict[str, Any]] = {}
    workspace_ids = {str(w) for w in account.get("workspaceIds") or []}
    for ws_id in account.get("workspaceIds") or []:
        ws = enterprise_client.get_workspace(ws_id)
        for base_id in ws.get("baseIds") or []:
            out[str(base_id)] = {"workspace_id": ws_id, "seen_via": ["enterprise_workspace"]}
    return out, workspace_ids


def enterprise_seen_bases(enterprise_client: Any, account_id: str) -> dict[str, dict[str, Any]]:
    """Every base in the Enterprise account's workspaces (``workspace.baseIds``)."""
    return enterprise_listing(enterprise_client, account_id)[0]


def component_library_workspaces(conn: Any, enterprise_workspace_ids: Iterable[str] | None) -> set[str]:
    """Workspaces that hold an Airtable Enterprise Component Library.

    A workspace qualifies when the audit log shows component activity in it
    (``model_type = 'component'`` or a ``COMPONENT_AUDIT_ACTIONS`` action, at any
    time: libraries change rarely) and, when the Enterprise workspace listing is
    known, it is not one of the account's ``workspaceIds``. A regular workspace
    that only shares components stays a regular workspace.
    """
    if not audit_log_available(conn):
        return set()
    schema, table = AUDIT_LOG_EVENTS_TABLE.split(".", 1)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s AND column_name = 'model_type')",
            (schema, table),
        )
        has_model_type = bool(cur.fetchone()[0])
        model_filter = "model_type = %s OR " if has_model_type else ""
        params: list[Any] = [COMPONENT_MODEL_TYPE] if has_model_type else []
        cur.execute(
            f"""
            SELECT DISTINCT workspace_id FROM {AUDIT_LOG_EVENTS_TABLE}
            WHERE workspace_id IS NOT NULL
              AND ({model_filter}action = ANY(%s))
            LIMIT %s
            """,
            (*params, list(COMPONENT_AUDIT_ACTIONS), MAX_AUDIT_BASES),
        )
        found = {str(r[0]) for r in cur.fetchall()}
    conn.commit()
    if enterprise_workspace_ids is not None:
        found -= {str(w) for w in enterprise_workspace_ids}
    return found


def audit_component_library_bases(conn: Any, component_workspaces: Iterable[str]) -> dict[str, dict[str, Any]]:
    """Bases in Component Library workspaces with an audit event at any time, minus deleted ones.

    ``audit_seen_bases`` reads only the last 30 days, and a published component can
    go months without activity, so its base would never reach the catalog and its
    grants would point at a base the catalog does not know. Libraries are small and
    change rarely, so these bases are read with no time limit. A base whose latest
    delete or trash event is newer than any restore stays out, and so does a base
    whose latest event names another workspace (it moved out of the library). Bases
    in other workspaces are not read here: an unexplained base ID stays unexplained.
    """
    workspaces = sorted({str(w) for w in component_workspaces})
    if not workspaces or not audit_log_available(conn):
        return {}
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT base_id, latest_workspace_id FROM (
                SELECT base_id,
                       (ARRAY_AGG(workspace_id ORDER BY timestamp DESC)
                            FILTER (WHERE workspace_id IS NOT NULL))[1] AS latest_workspace_id
                FROM {AUDIT_LOG_EVENTS_TABLE}
                WHERE base_id IN (
                    SELECT base_id FROM {AUDIT_LOG_EVENTS_TABLE}
                    WHERE workspace_id = ANY(%s) AND base_id IS NOT NULL
                )
                GROUP BY base_id
                HAVING COALESCE(MAX(timestamp) FILTER (WHERE action = ANY(%s)), '-infinity'::timestamptz)
                     <= COALESCE(MAX(timestamp) FILTER (WHERE action = ANY(%s)), '-infinity'::timestamptz)
            ) latest
            WHERE latest_workspace_id = ANY(%s)
            LIMIT %s
            """,
            (workspaces, list(BASE_DELETED_AUDIT_ACTIONS), list(BASE_RESTORED_AUDIT_ACTIONS), workspaces,
             MAX_AUDIT_BASES),
        )
        out = {r[0]: {"workspace_id": r[1], "seen_via": ["audit_log"]} for r in cur.fetchall()}
    conn.commit()
    _warn_if_audit_truncated("audit_component_library_bases", len(out))
    return out


def classify_inaccessible_bases(conn: Any, component_workspaces: Iterable[str]) -> int:
    """Set ``inaccessible_reason`` on every catalog base; returns the Component Library base count.

    NULL for bases the PAT reads, ``component_library`` for unreadable bases in a
    Component Library workspace, ``pat_access_missing`` for every other unreadable
    base (a real gap).
    """
    workspaces = sorted({str(w) for w in component_workspaces})
    with conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {CATALOG_BASES_TABLE}
            SET inaccessible_reason = CASE
                WHEN pat_accessible IS NOT FALSE THEN NULL
                WHEN workspace_id = ANY(%s) THEN %s
                ELSE %s
            END
            WHERE inaccessible_reason IS DISTINCT FROM CASE
                WHEN pat_accessible IS NOT FALSE THEN NULL
                WHEN workspace_id = ANY(%s) THEN %s
                ELSE %s
            END
            """,
            (workspaces, INACCESSIBLE_COMPONENT_LIBRARY, INACCESSIBLE_PAT_MISSING,
             workspaces, INACCESSIBLE_COMPONENT_LIBRARY, INACCESSIBLE_PAT_MISSING),
        )
        cur.execute(
            f"SELECT COUNT(*) FROM {CATALOG_BASES_TABLE} WHERE removed_at IS NULL AND inaccessible_reason = %s",
            (INACCESSIBLE_COMPONENT_LIBRARY,),
        )
        count = int(cur.fetchone()[0])
    conn.commit()
    return count


def apply_base_workspaces(conn: Any, workspaces: Mapping[str, str | None], *, sync_run_id: str) -> dict[str, int]:
    """Set ``workspace_id`` on catalog bases from ``{base_id: workspace_id}``.

    The caller passes the current Enterprise workspace listing (merged with the audit
    log's latest workspace for bases the listing does not show). A NULL
    ``workspace_id`` is filled in silently; a different one is a move and writes one
    ``base_moved`` event. Bases missing from ``workspaces``, or mapped to ``None``,
    keep the workspace they have. Returns ``{"filled": n, "moved": n}``.
    """
    wanted = {str(b): str(w) for b, w in workspaces.items() if b and w}
    out = {"filled": 0, "moved": 0}
    if not wanted:
        return out
    from psycopg2.extras import execute_values

    with conn.cursor() as cur:
        cur.execute("SELECT NOW()")
        now = cur.fetchone()[0]
        cur.execute(
            f"SELECT base_id, workspace_id FROM {CATALOG_BASES_TABLE} WHERE base_id = ANY(%s) FOR UPDATE",
            (sorted(wanted),),
        )
        changes: list[tuple[str, str]] = []
        events: list[tuple[Any, ...]] = []
        for base_id, current in sorted(cur.fetchall()):
            new = wanted[base_id]
            if current == new:
                continue
            changes.append((base_id, new))
            if current is None:
                out["filled"] += 1
            else:
                out["moved"] += 1
                events.append(_event(sync_run_id, now, base_id, None, None, "base_moved",
                                     {"workspace_id": current}, {"workspace_id": new}))
        if changes:
            execute_values(
                cur,
                f"""
                UPDATE {CATALOG_BASES_TABLE} AS b SET workspace_id = v.workspace_id
                FROM (VALUES %s) AS v(base_id, workspace_id) WHERE b.base_id = v.base_id
                """,
                changes,
            )
        _insert_events(cur, events)
    conn.commit()
    return out


@dataclass
class WorkspaceAgreement:
    """Catalog ``workspace_id`` against the workspaces in the Airtable permission records."""

    compared: int = 0
    agree: int = 0
    disagree: int = 0
    catalog_missing: int = 0
    permissions_ambiguous: int = 0
    disagreeing_base_ids: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


def workspace_agreement_with_permissions(conn: Any, *, sample: int = 20) -> WorkspaceAgreement | None:
    """Compare each live catalog base's ``workspace_id`` with ``ops.permission_grants``.

    The permission sync records every Airtable base grant with ``org_id`` set to the
    base's workspace. For every live catalog base that has base grants with an
    ``org_id``: ``agree`` when that one workspace equals ``workspace_id``,
    ``disagree`` when they differ, ``catalog_missing`` when the catalog has no
    ``workspace_id``, and ``permissions_ambiguous`` when the grants name more than one
    workspace. Right after a move the two syncs can disagree until the permission
    sync runs again. Returns ``None`` when ``ops.permission_grants`` does not exist.
    """
    from orpheus_engine.permission_grants import GRANTS_TABLE

    from .permissions import RESOURCE_BASE, SOURCE_SYSTEM_AIRTABLE

    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (GRANTS_TABLE,))
        if not cur.fetchone()[0]:
            conn.commit()
            return None
        cur.execute(
            f"""
            WITH perm AS (
                SELECT resource_id AS base_id, MIN(org_id) AS org_id, COUNT(DISTINCT org_id) AS n
                FROM {GRANTS_TABLE}
                WHERE source_system = %s AND resource_type = %s AND org_id IS NOT NULL
                GROUP BY resource_id
            )
            SELECT b.base_id, b.workspace_id, p.org_id, p.n
            FROM {CATALOG_BASES_TABLE} b JOIN perm p USING (base_id)
            WHERE b.removed_at IS NULL
            ORDER BY b.base_id
            """,
            (SOURCE_SYSTEM_AIRTABLE, RESOURCE_BASE),
        )
        rows = cur.fetchall()
    conn.commit()
    out = WorkspaceAgreement(compared=len(rows))
    for base_id, workspace_id, org_id, n in rows:
        if n > 1:
            out.permissions_ambiguous += 1
        elif workspace_id is None:
            out.catalog_missing += 1
        elif workspace_id == org_id:
            out.agree += 1
        else:
            out.disagree += 1
            if len(out.disagreeing_base_ids) < sample:
                out.disagreeing_base_ids.append(base_id)
    return out


def _last_ok_run_started(conn: Any) -> datetime | None:
    with conn.cursor() as cur:
        # Targeted (--base-id) runs read a few bases only: they never advance the window.
        cur.execute(
            f"SELECT MAX(started_at) FROM {CATALOG_SYNC_RUNS_TABLE} "
            "WHERE status = 'ok' AND mode IN ('incremental', 'full')"
        )
        row = cur.fetchone()
    conn.commit()
    return row[0] if row else None


def select_bases_to_introspect(
    conn: Any,
    listed: Mapping[str, BaseInfo],
    *,
    full: bool,
    sweep_interval: timedelta,
) -> tuple[list[str], str]:
    """Which listed bases to read ``/tables`` for, and the mode (``full`` | ``incremental``).

    In incremental mode new bases and audit-log schema changes come first, then bases
    due for the periodic sweep, least recently introspected first, so a run that stops
    at its time budget leaves the bases that can best wait.
    """
    if full:
        return sorted(listed), "full"
    since = _last_ok_run_started(conn)
    if since is None:
        return sorted(listed), "full"
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT base_id, last_introspected_at, removed_at FROM {CATALOG_BASES_TABLE}
            WHERE base_id = ANY(%s)
            """,
            (sorted(listed),),
        )
        known = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
        cur.execute("SELECT NOW()")
        now = cur.fetchone()[0]
    conn.commit()
    changed = audit_ddl_bases_since(conn, since - AUDIT_OVERLAP)
    urgent: list[str] = []
    periodic: list[tuple[Any, str]] = []
    for base_id in sorted(listed):
        info = known.get(base_id)
        if info is None or info[0] is None or info[1] is not None:
            urgent.append(base_id)  # new, never introspected, or back after removal
        elif base_id in changed and changed[base_id] >= info[0] - AUDIT_OVERLAP:
            urgent.append(base_id)  # schema change in the audit log
        elif now - info[0] >= sweep_interval:
            periodic.append((info[0], base_id))  # periodic sweep
    periodic.sort()
    return urgent + [base_id for _, base_id in periodic], "incremental"


def _record_base_error(conn: Any, base: BaseInfo, message: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO {CATALOG_BASES_TABLE} (base_id, base_name, pat_accessible, seen_via, first_seen_at,
                last_seen_at, last_error)
            VALUES (%s, %s, TRUE, ARRAY['pat'], NOW(), NOW(), %s)
            ON CONFLICT (base_id) DO UPDATE SET last_error = EXCLUDED.last_error, last_seen_at = NOW()
            """,
            (base.base_id, base.base_name, message[:500]),
        )
    conn.commit()


def sync_airtable_catalog(
    client: Any,
    conn: Any,
    *,
    enterprise_client: Any | None = None,
    enterprise_account_id: str | None = None,
    base_ids: Iterable[str] | None = None,
    full: bool = False,
    sweep_interval: timedelta = timedelta(days=1),
    secrets: Iterable[str] = (),
    introspect_budget_s: float | None = None,
) -> CatalogSyncReport:
    """List PAT bases, flag Enterprise bases the PAT cannot read, and introspect changed bases.

    With ``introspect_budget_s``, no base starts introspection after that many seconds
    from the start of the run. Bases left over stay due, so the next run takes them;
    the Component Library classification after the loop still runs.
    """
    ensure_catalog_schema(conn)
    ensure_approvals_schema(conn)
    secret_list = tuple(s for s in secrets if s)
    run_id = str(uuid.uuid4())
    report = CatalogSyncReport(sync_run_id=run_id)
    started = time.monotonic()
    only = set(base_ids or [])
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {CATALOG_SYNC_RUNS_TABLE} (sync_run_id, status) VALUES (%s, 'running')",
            (run_id,),
        )
    conn.commit()
    mode = "targeted" if only else ("full" if full else "incremental")
    library_workspaces: set[str] | None = None
    workspace_map: dict[str, str | None] = {}
    try:
        listed_raw = client.list_bases()
        listed = {
            str(b["id"]): BaseInfo(str(b["id"]), b.get("name"), b.get("permissionLevel"))
            for b in listed_raw if b.get("id")
        }
        report.bases_listed = len(listed)

        if not only:
            enterprise: dict[str, dict[str, Any]] = {}
            enterprise_complete = enterprise_client is not None and bool(enterprise_account_id)
            enterprise_bases: dict[str, dict[str, Any]] = {}
            enterprise_workspace_ids: set[str] | None = None
            if enterprise_complete:
                enterprise_bases, enterprise_workspace_ids = enterprise_listing(
                    enterprise_client, enterprise_account_id
                )
            library_workspaces = component_library_workspaces(conn, enterprise_workspace_ids)
            library_bases = audit_component_library_bases(conn, library_workspaces)
            # Later sources win the workspace: the whole-log library bases first, then the
            # last 30 days of the audit log, then the live Enterprise listing.
            for source in (library_bases, audit_seen_bases(conn), enterprise_bases):
                for b, info in source.items():
                    merged = enterprise.setdefault(b, {"workspace_id": None, "seen_via": []})
                    merged["workspace_id"] = info.get("workspace_id") or merged["workspace_id"]
                    merged["seen_via"] = sorted(set(merged["seen_via"]) | set(info.get("seen_via") or []))
            # A base deleted or trashed in the audit log is gone, even though its
            # deletion event keeps it in the audit window; the live Enterprise
            # workspace listing still wins if it shows the base.
            deleted = audit_deleted_bases(conn)
            for b in deleted:
                if b in enterprise and "enterprise_workspace" not in enterprise[b]["seen_via"]:
                    del enterprise[b]
            if not listed:
                with conn.cursor() as cur:
                    cur.execute(f"SELECT COUNT(*) FROM {CATALOG_BASES_TABLE} WHERE pat_accessible")
                    known = int(cur.fetchone()[0])
                conn.commit()
                if known:
                    raise RuntimeError("Refusing to mark every base removed: the PAT listed no bases")
            removed = record_removed_bases(conn, listed, enterprise_base_ids=enterprise, deleted_base_ids=deleted,
                                           enterprise_complete=enterprise_complete, sync_run_id=run_id)
            report.bases_removed = removed["base_removed"]
            report.pat_access_missing = removed["pat_access_missing"]
            report.pat_access_missing += record_pat_access_missing(conn, enterprise, listed, sync_run_id=run_id)
            report.events_written += removed["base_removed"] + report.pat_access_missing
            # Workspaces for every known base, readable or not, before introspection so a
            # base added below carries its workspace and the classification sees moves.
            workspace_map = {b: info.get("workspace_id") for b, info in enterprise.items()}
            moved = apply_base_workspaces(conn, workspace_map, sync_run_id=run_id)
            report.workspace_ids_filled = moved["filled"]
            report.bases_moved = moved["moved"]
            report.events_written += moved["moved"]
            targets, mode = select_bases_to_introspect(conn, listed, full=full, sweep_interval=sweep_interval)
        else:
            unknown = sorted(only - set(listed))
            for b in unknown:
                report.base_errors.append({"base_id": b, "error": "not visible to AIRTABLE_PERSONAL_ACCESS_TOKEN"})
            targets = sorted(only & set(listed))

        for position, base_id in enumerate(targets):
            if introspect_budget_s is not None and time.monotonic() - started >= introspect_budget_s:
                report.bases_deferred = len(targets) - position
                logger.info("Catalog introspection budget reached; %d bases deferred to the next run",
                            report.bases_deferred)
                break
            base = listed[base_id]
            if workspace_map.get(base_id):
                base = replace(base, workspace_id=workspace_map[base_id])
            try:
                tables = client.get_base_tables(base_id)
                result = apply_base_catalog_snapshot(conn, base, tables, sync_run_id=run_id)
            except AirtableApiError as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                message = redact_secrets(exc, secret_list, max_chars=500)
                report.base_errors.append({"base_id": base_id, "status_code": exc.status_code, "error": message})
                _record_base_error(conn, base, message)
                continue
            if result.get("status") == "skipped_locked":
                report.bases_skipped_locked += 1
                continue
            report.bases_introspected += 1
            report.tables_scanned += int(result.get("tables", 0))
            report.fields_scanned += int(result.get("fields", 0))
            report.events_written += int(result.get("events_written", 0))
        if library_workspaces is not None:
            # After introspection, so a base the PAT just gained access to is not left flagged.
            report.component_library_bases = classify_inaccessible_bases(conn, library_workspaces)
            _check_workspace_agreement(conn, report)
        if report.base_errors:
            report.status = "partial"
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        report.status = "error"
        report.error = redact_secrets(f"{type(exc).__name__}: {exc}", secret_list, max_chars=500)
        _finish_catalog_run(conn, report, mode, started)
        raise
    _finish_catalog_run(conn, report, mode, started)
    return report


def _check_workspace_agreement(conn: Any, report: CatalogSyncReport) -> None:
    """Record how the catalog's workspaces agree with the permission records; warn on disagreement.

    Informational: the two syncs run on separate schedules, so a base moved between
    them disagrees until the permission sync catches up. Never fails the run.
    """
    try:
        agreement = workspace_agreement_with_permissions(conn)
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.warning("Could not compare catalog workspaces with permission records: %s", type(exc).__name__)
        return
    if agreement is None:
        return
    report.workspace_agreement = agreement.as_dict()
    if agreement.disagree or agreement.catalog_missing or agreement.permissions_ambiguous:
        logger.warning(json.dumps({"event": "airtable_catalog_workspace_disagreement",
                                   **agreement.as_dict()}, sort_keys=True))


def _finish_catalog_run(conn: Any, report: CatalogSyncReport, mode: str, started: float) -> None:
    report.duration_ms = int((time.monotonic() - started) * 1000)
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {CATALOG_SYNC_RUNS_TABLE} SET finished_at = NOW(), status = %s, mode = %s,
                    bases_listed = %s, bases_introspected = %s, tables_scanned = %s, fields_scanned = %s,
                    events_written = %s, duration_ms = %s, error = %s, base_errors = %s::jsonb
                WHERE sync_run_id = %s
                """,
                (report.status, mode, report.bases_listed, report.bases_introspected, report.tables_scanned,
                 report.fields_scanned, report.events_written, report.duration_ms, report.error,
                 json.dumps(report.base_errors) if report.base_errors else None, report.sync_run_id),
            )
        conn.commit()
    except Exception as exc:  # never mask the original failure
        logger.warning("Could not record catalog sync run %s: %s", report.sync_run_id, type(exc).__name__)
