"""Source-neutral warehouse permission tables (``ops.permission_*``) with a full change history.

Every source system (Orchard, Airtable, …) writes the same tables, tagged with
``source_system``; a sync only ever reads, changes or revokes rows of its own
``source_system``. ``ops`` is readable by ``pg_read_all_data``, so these tables
hold access facts only, never credentials:

* ``ops.permission_grants`` — current effective grants (one row per principal and resource);
* ``ops.permission_grant_events`` — append-only log of ``granted``/``revoked``/``role_changed``;
* ``ops.permission_grant_history`` — SCD Type 2 intervals ``[valid_from, valid_to)``;
* ``ops.permission_sync_runs`` — one row per sync run;
* ``ops.permission_group_members`` — SCD Type 2 group memberships, so a group's
  grant is one row (principal ``group:<id>``) and membership edits never churn
  the grant tables;
* ``ops.permission_effective_grants`` — a view: direct grants plus group grants
  expanded through the currently open group memberships.

Standard library plus psycopg2 only: ``bin/warehouse-orchard-sync`` and
``bin/warehouse-airtable-sync`` upload this file on its own.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Iterable, Mapping

from psycopg2.extras import execute_values

GRANTS_TABLE = "ops.permission_grants"
EVENTS_TABLE = "ops.permission_grant_events"
HISTORY_TABLE = "ops.permission_grant_history"
RUNS_TABLE = "ops.permission_sync_runs"
GROUP_MEMBERS_TABLE = "ops.permission_group_members"
EFFECTIVE_GRANTS_VIEW = "ops.permission_effective_grants"

ORCHARD_RESOURCE_TYPES = ("organization", "project", "database")
AIRTABLE_RESOURCE_TYPES = ("enterprise_account", "workspace", "base", "interface", "share_link")
RESOURCE_TYPES: tuple[str, ...] = ORCHARD_RESOURCE_TYPES + AIRTABLE_RESOURCE_TYPES

# The name Postgres gave the inline CHECK on ``resource_type`` when the table was
# first created; the migration replaces it under the same name.
RESOURCE_TYPE_CHECK = "permission_grants_resource_type_check"
GROUP_PRINCIPAL_PREFIX = "group:"

GrantKey = tuple[str, str, str]  # (principal_email, resource_type, resource_id)


def canonical_details(details: Mapping[str, Any] | str | None) -> str | None:
    """Stable JSON text for ``details`` (sorted keys), so equal maps compare equal."""
    if details is None:
        return None
    if isinstance(details, str):
        details = json.loads(details)
    if not details:
        return None
    return json.dumps(details, sort_keys=True, separators=(",", ":"), default=str)


@dataclass(frozen=True)
class PermissionGrant:
    source_system: str
    principal_email: str
    principal_external_id: str | None
    resource_type: str
    resource_id: str
    resource_name: str | None
    target_schema: str | None
    org_id: str | None
    org_slug: str | None
    project_slug: str | None
    role: str
    grant_source: str
    # Canonical JSON (see ``canonical_details``): contributing grant paths and
    # other display facts. Changes update the row in place, never write events.
    details_json: str | None = None

    @property
    def key(self) -> GrantKey:
        return (self.principal_email, self.resource_type, self.resource_id)

    def metadata(self) -> tuple[Any, ...]:
        return (
            self.principal_external_id,
            self.resource_name,
            self.target_schema,
            self.org_id,
            self.org_slug,
            self.project_slug,
            self.details_json,
        )

    @property
    def details(self) -> dict[str, Any]:
        return json.loads(self.details_json) if self.details_json else {}


@dataclass
class PermissionSyncReport:
    sync_run_id: str
    status: str
    active_grants: int = 0
    grants_added: int = 0
    grants_revoked: int = 0
    grants_changed: int = 0
    grants_unchanged: int = 0
    metadata_updated: int = 0
    duration_ms: int = 0
    error: str | None = None
    stats: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "sync_run_id": self.sync_run_id,
            "status": self.status,
            "active_grants": self.active_grants,
            "grants_added": self.grants_added,
            "grants_revoked": self.grants_revoked,
            "grants_changed": self.grants_changed,
            "grants_unchanged": self.grants_unchanged,
            "metadata_updated": self.metadata_updated,
            "duration_ms": self.duration_ms,
            "error": self.error,
            **self.stats,
        }


def normalize_email(value: Any) -> str:
    return str(value or "").strip().lower()


# --- Warehouse schema ------------------------------------------------------------

def _resource_type_check_sql() -> str:
    allowed = ", ".join(f"'{t}'" for t in RESOURCE_TYPES)
    return f"CHECK (resource_type IN ({allowed}))"


def permission_schema_lock_key() -> int:
    digest = hashlib.sha256(b"permission_schema:ddl").digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def _schema_is_current(cur: Any) -> bool:
    """One catalog read, no DDL locks: every table exists and every migration has run."""
    cur.execute(
        """
        SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL
           AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL
           AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL
           AND EXISTS (
                SELECT 1 FROM pg_constraint
                WHERE conrelid = to_regclass(%s) AND conname = %s
                  AND pg_get_constraintdef(oid) LIKE %s
           )
           AND EXISTS (
                SELECT 1 FROM pg_attribute
                WHERE attrelid = to_regclass(%s) AND attname = 'details' AND NOT attisdropped
           )
           AND EXISTS (
                SELECT 1 FROM pg_attribute
                WHERE attrelid = to_regclass(%s) AND attname = 'stats' AND NOT attisdropped
           )
        """,
        (
            GRANTS_TABLE, EVENTS_TABLE, HISTORY_TABLE, RUNS_TABLE, GROUP_MEMBERS_TABLE,
            EFFECTIVE_GRANTS_VIEW,
            GRANTS_TABLE, RESOURCE_TYPE_CHECK, "%'share_link'%",
            HISTORY_TABLE,
            RUNS_TABLE,
        ),
    )
    return bool(cur.fetchone()[0])


def ensure_permission_schema(conn: Any) -> None:
    """Create or migrate the ``ops.permission_*`` tables.

    Fast-paths with one catalog read (no DDL locks) once everything is current.
    Otherwise, under an advisory lock, creates what is missing and migrates older
    tables: widens the ``resource_type`` CHECK for Airtable, adds ``details`` /
    ``stats`` columns, ``ops.permission_group_members`` and the effective-grants view.
    """
    with conn.cursor() as cur:
        if _schema_is_current(cur):
            conn.commit()
            return

        cur.execute("SELECT pg_advisory_xact_lock(%s)", (permission_schema_lock_key(),))
        cur.execute("SET LOCAL lock_timeout = '30s'")
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {GRANTS_TABLE} (
                source_system TEXT NOT NULL,
                principal_email TEXT NOT NULL,
                principal_external_id TEXT,
                resource_type TEXT NOT NULL
                    CONSTRAINT {RESOURCE_TYPE_CHECK} {_resource_type_check_sql()},
                resource_id TEXT NOT NULL,
                resource_name TEXT,
                target_schema TEXT,
                org_id TEXT,
                org_slug TEXT,
                project_slug TEXT,
                role TEXT NOT NULL,
                grant_source TEXT NOT NULL,
                first_seen_at TIMESTAMPTZ NOT NULL,
                last_seen_at TIMESTAMPTZ NOT NULL,
                details JSONB,
                PRIMARY KEY (source_system, principal_email, resource_type, resource_id)
            );
            CREATE INDEX IF NOT EXISTS permission_grants_email_schema_idx
                ON {GRANTS_TABLE} (principal_email, target_schema);
            CREATE INDEX IF NOT EXISTS permission_grants_resource_idx
                ON {GRANTS_TABLE} (resource_type, resource_id);

            CREATE TABLE IF NOT EXISTS {EVENTS_TABLE} (
                event_id BIGSERIAL PRIMARY KEY,
                observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                sync_run_id UUID NOT NULL,
                source_system TEXT NOT NULL,
                event_type TEXT NOT NULL
                    CHECK (event_type IN ('granted', 'revoked', 'role_changed')),
                principal_email TEXT NOT NULL,
                principal_external_id TEXT,
                resource_type TEXT NOT NULL,
                resource_id TEXT NOT NULL,
                resource_name TEXT,
                target_schema TEXT,
                org_id TEXT,
                org_slug TEXT,
                project_slug TEXT,
                previous_role TEXT,
                new_role TEXT,
                previous_grant_source TEXT,
                new_grant_source TEXT,
                details JSONB NOT NULL DEFAULT '{{}}'::jsonb
            );
            CREATE INDEX IF NOT EXISTS permission_grant_events_observed_idx
                ON {EVENTS_TABLE} (observed_at DESC);
            CREATE INDEX IF NOT EXISTS permission_grant_events_email_idx
                ON {EVENTS_TABLE} (principal_email, observed_at DESC);
            CREATE INDEX IF NOT EXISTS permission_grant_events_resource_idx
                ON {EVENTS_TABLE} (resource_type, resource_id, observed_at DESC);
            CREATE INDEX IF NOT EXISTS permission_grant_events_schema_idx
                ON {EVENTS_TABLE} (target_schema, observed_at DESC);

            CREATE TABLE IF NOT EXISTS {HISTORY_TABLE} (
                history_id BIGSERIAL PRIMARY KEY,
                source_system TEXT NOT NULL,
                principal_email TEXT NOT NULL,
                principal_external_id TEXT,
                resource_type TEXT NOT NULL,
                resource_id TEXT NOT NULL,
                resource_name TEXT,
                target_schema TEXT,
                org_id TEXT,
                org_slug TEXT,
                project_slug TEXT,
                role TEXT NOT NULL,
                grant_source TEXT NOT NULL,
                valid_from TIMESTAMPTZ NOT NULL,
                valid_to TIMESTAMPTZ,
                grant_sync_run_id UUID NOT NULL,
                revoke_sync_run_id UUID,
                details JSONB,
                CHECK (valid_to IS NULL OR valid_to >= valid_from)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS permission_grant_history_open_uidx
                ON {HISTORY_TABLE} (source_system, principal_email, resource_type, resource_id)
                WHERE valid_to IS NULL;
            CREATE INDEX IF NOT EXISTS permission_grant_history_email_idx
                ON {HISTORY_TABLE} (principal_email, valid_from, valid_to);
            CREATE INDEX IF NOT EXISTS permission_grant_history_schema_idx
                ON {HISTORY_TABLE} (target_schema, valid_from, valid_to);

            CREATE TABLE IF NOT EXISTS {RUNS_TABLE} (
                sync_run_id UUID PRIMARY KEY,
                source_system TEXT NOT NULL,
                org_scope TEXT,
                started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                finished_at TIMESTAMPTZ,
                status TEXT NOT NULL,
                orgs_scanned INTEGER NOT NULL DEFAULT 0,
                members_scanned INTEGER NOT NULL DEFAULT 0,
                projects_scanned INTEGER NOT NULL DEFAULT 0,
                databases_scanned INTEGER NOT NULL DEFAULT 0,
                active_grants INTEGER NOT NULL DEFAULT 0,
                grants_added INTEGER NOT NULL DEFAULT 0,
                grants_revoked INTEGER NOT NULL DEFAULT 0,
                grants_changed INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                stats JSONB
            );

            -- Migrations for tables created before multi-source support.
            ALTER TABLE {GRANTS_TABLE} ADD COLUMN IF NOT EXISTS details JSONB;
            ALTER TABLE {HISTORY_TABLE} ADD COLUMN IF NOT EXISTS details JSONB;
            ALTER TABLE {RUNS_TABLE} ADD COLUMN IF NOT EXISTS stats JSONB;
            CREATE INDEX IF NOT EXISTS permission_sync_runs_source_started_idx
                ON {RUNS_TABLE} (source_system, started_at DESC);

            CREATE TABLE IF NOT EXISTS {GROUP_MEMBERS_TABLE} (
                membership_id BIGSERIAL PRIMARY KEY,
                source_system TEXT NOT NULL,
                group_id TEXT NOT NULL,
                group_name TEXT,
                member_id TEXT NOT NULL,
                member_email TEXT,
                member_role TEXT,
                valid_from TIMESTAMPTZ NOT NULL,
                valid_to TIMESTAMPTZ,
                open_sync_run_id UUID NOT NULL,
                close_sync_run_id UUID,
                CHECK (valid_to IS NULL OR valid_to >= valid_from)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS permission_group_members_open_uidx
                ON {GROUP_MEMBERS_TABLE} (source_system, group_id, member_id)
                WHERE valid_to IS NULL;
            CREATE INDEX IF NOT EXISTS permission_group_members_email_idx
                ON {GROUP_MEMBERS_TABLE} (member_email, valid_from, valid_to);
            CREATE INDEX IF NOT EXISTS permission_group_members_group_idx
                ON {GROUP_MEMBERS_TABLE} (source_system, group_id, valid_from, valid_to);
            """
        )
        # Replace the resource_type CHECK under its original name. ADD ... NOT VALID and
        # VALIDATE run in this one transaction, so the ACCESS EXCLUSIVE lock from the ADD
        # is held through the validation scan. That is acceptable: the grants table is
        # small (one row per principal and resource), this runs once per migration, and
        # lock_timeout above bounds the wait for the lock.
        cur.execute(
            """
            SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint
            WHERE conrelid = %s::regclass AND contype = 'c'
              AND pg_get_constraintdef(oid) LIKE '%%resource_type%%'
            """,
            (GRANTS_TABLE,),
        )
        checks = cur.fetchall()
        current = [name for name, definition in checks if name == RESOURCE_TYPE_CHECK and "'share_link'" in definition]
        stale = [name for name, definition in checks if name not in current]
        if stale or not current:
            for name in stale:
                cur.execute(f'ALTER TABLE {GRANTS_TABLE} DROP CONSTRAINT IF EXISTS "{name}"')
            cur.execute(
                f"""
                ALTER TABLE {GRANTS_TABLE} DROP CONSTRAINT IF EXISTS {RESOURCE_TYPE_CHECK};
                ALTER TABLE {GRANTS_TABLE}
                    ADD CONSTRAINT {RESOURCE_TYPE_CHECK} {_resource_type_check_sql()} NOT VALID;
                ALTER TABLE {GRANTS_TABLE} VALIDATE CONSTRAINT {RESOURCE_TYPE_CHECK};
                """
            )
        cur.execute(
            f"""
            CREATE OR REPLACE VIEW {EFFECTIVE_GRANTS_VIEW} AS
            SELECT g.source_system, g.principal_email, g.principal_external_id,
                   g.resource_type, g.resource_id, g.resource_name, g.target_schema,
                   g.org_id, g.role, g.grant_source, NULL::text AS via_group_id
            FROM {GRANTS_TABLE} g
            WHERE g.principal_email NOT LIKE '{GROUP_PRINCIPAL_PREFIX}%'
            UNION ALL
            SELECT g.source_system, m.member_email, m.member_id,
                   g.resource_type, g.resource_id, g.resource_name, g.target_schema,
                   g.org_id, g.role, g.grant_source, m.group_id
            FROM {GRANTS_TABLE} g
            JOIN {GROUP_MEMBERS_TABLE} m
              ON m.source_system = g.source_system
             AND m.valid_to IS NULL
             AND g.principal_email = '{GROUP_PRINCIPAL_PREFIX}' || m.group_id
            WHERE m.member_email IS NOT NULL
            """
        )
    conn.commit()


# --- Diff & history write ----------------------------------------------------------

def permission_lock_key(source_system: str) -> int:
    digest = hashlib.sha256(f"permission_sync:{source_system}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


_GRANT_COLUMNS = (
    "source_system, principal_email, principal_external_id, resource_type, resource_id, "
    "resource_name, target_schema, org_id, org_slug, project_slug, role, grant_source, details"
)
_VALUES_TEMPLATE = "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)"


def _grant_values(g: PermissionGrant) -> tuple[Any, ...]:
    return (
        g.source_system, g.principal_email, g.principal_external_id, g.resource_type,
        g.resource_id, g.resource_name, g.target_schema, g.org_id, g.org_slug,
        g.project_slug, g.role, g.grant_source, g.details_json,
    )


def _row_to_grant(row: tuple[Any, ...]) -> PermissionGrant:
    *head, details = row
    return PermissionGrant(*head, details_json=canonical_details(details))


def _load_existing(cur: Any, source_system: str, scope_org_ids: list[str] | None) -> dict[GrantKey, PermissionGrant]:
    query = f"SELECT {_GRANT_COLUMNS} FROM {GRANTS_TABLE} WHERE source_system = %s"
    params: list[Any] = [source_system]
    if scope_org_ids is not None:
        query += " AND org_id = ANY(%s)"
        params.append(scope_org_ids)
    cur.execute(query + " FOR UPDATE", params)
    out: dict[GrantKey, PermissionGrant] = {}
    for row in cur.fetchall():
        g = _row_to_grant(row)
        out[g.key] = g
    return out


def _event_row(
    run_id: str,
    observed_at: datetime,
    event_type: str,
    grant: PermissionGrant,
    previous: PermissionGrant | None,
    new: PermissionGrant | None,
    details: dict[str, Any],
) -> tuple[Any, ...]:
    return (
        observed_at, run_id, grant.source_system, event_type, grant.principal_email,
        grant.principal_external_id, grant.resource_type, grant.resource_id, grant.resource_name,
        grant.target_schema, grant.org_id, grant.org_slug, grant.project_slug,
        previous.role if previous else None, new.role if new else None,
        previous.grant_source if previous else None, new.grant_source if new else None,
        json.dumps(details, sort_keys=True),
    )


def apply_permission_snapshot(
    conn: Any,
    grants: Iterable[PermissionGrant],
    *,
    source_system: str,
    scope_org_ids: list[str] | None = None,
    sync_run_id: str | None = None,
    allow_empty: bool = False,
    preserve_resources: Iterable[tuple[str, str]] = (),
    role_rank: Callable[[str], int] | None = None,
    group_memberships: Iterable["GroupMembership"] | None = None,
    group_ids: Iterable[str] | None = None,
) -> PermissionSyncReport:
    """Diff a full snapshot of ``source_system`` grants against the warehouse in one transaction.

    ``scope_org_ids`` limits the diff (and therefore revocation) to those orgs.
    ``preserve_resources`` lists ``(resource_type, resource_id)`` pairs the snapshot
    could not read in full this run: their existing grants are never revoked, and
    never downgraded by a partial view (say, a workspace role cascaded onto an
    unreadable base). With ``role_rank`` a strictly higher observed role still
    applies; without it the existing row is kept as it is.
    Unchanged grants only bump ``last_seen_at``: no events, no history rows. Only
    rows observed in this snapshot are bumped, never preserved ones.

    With ``group_ids`` the group-membership snapshot (``group_memberships``) is
    applied in the same transaction, under the same ``permission_sync:<source>``
    lock, so grants and memberships never land half-written or interleaved; its
    report is ``stats["group_members"]``.
    """
    run_id = sync_run_id or str(uuid.uuid4())
    membership_scope = sorted(set(group_ids)) if group_ids is not None else None
    desired_members = (
        _validate_memberships(group_memberships or (), source_system=source_system, scope=membership_scope)
        if membership_scope is not None else {}
    )
    desired: dict[GrantKey, PermissionGrant] = {}
    for g in grants:
        if g.source_system != source_system:
            raise ValueError(f"Grant source_system {g.source_system!r} does not match {source_system!r}")
        if g.resource_type not in RESOURCE_TYPES:
            raise ValueError(f"Unknown resource_type {g.resource_type!r}")
        if scope_org_ids is not None and g.org_id not in scope_org_ids:
            raise ValueError("Grant outside the requested org scope")
        desired[g.key] = g
    preserved = set(preserve_resources)

    report = PermissionSyncReport(sync_run_id=run_id, status="ok")
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (permission_lock_key(source_system),))
        if not cur.fetchone()[0]:
            conn.rollback()
            report.status = "skipped_locked"
            return report
        cur.execute("SELECT NOW()")
        observed_at = cur.fetchone()[0]

        existing = _load_existing(cur, source_system, scope_org_ids)
        observed = set(desired)
        if preserved:
            for k, g in existing.items():
                if (g.resource_type, g.resource_id) not in preserved:
                    continue
                seen = desired.get(k)
                if seen is None:
                    desired[k] = g
                elif role_rank is None or role_rank(seen.role) <= role_rank(g.role):
                    # A partial view never downgrades (or re-sources) a preserved grant.
                    desired[k] = g
                    observed.discard(k)
        if not desired and existing and not allow_empty:
            conn.rollback()
            raise RuntimeError(
                f"Refusing to revoke every grant: the {source_system} snapshot is empty "
                "(pass allow_empty=True to override)"
            )

        added = [g for k, g in desired.items() if k not in existing]
        revoked = [g for k, g in existing.items() if k not in desired]
        changed: list[tuple[PermissionGrant, PermissionGrant]] = []
        meta_only: list[PermissionGrant] = []
        # Metadata-only changes split by whether the warehouse schema moved: a new
        # ``target_schema`` starts a new history interval (so point-in-time queries by
        # schema name stay correct on both sides of the rename); display-only fields are
        # corrected in place on the open interval. Neither writes events.
        schema_moved: list[PermissionGrant] = []
        display_only: list[PermissionGrant] = []
        for k, g in desired.items():
            old = existing.get(k)
            if old is None:
                continue
            if (old.role, old.grant_source) != (g.role, g.grant_source):
                changed.append((old, g))
            elif old.metadata() != g.metadata():
                meta_only.append(g)
                if old.target_schema != g.target_schema:
                    schema_moved.append(g)
                else:
                    display_only.append(g)

        events: list[tuple[Any, ...]] = []

        if revoked:
            execute_values(
                cur,
                f"""
                DELETE FROM {GRANTS_TABLE} AS t
                USING (VALUES %s) AS v(source_system, principal_email, resource_type, resource_id)
                WHERE t.source_system = v.source_system AND t.principal_email = v.principal_email
                  AND t.resource_type = v.resource_type AND t.resource_id = v.resource_id
                """,
                [(g.source_system, g.principal_email, g.resource_type, g.resource_id) for g in revoked],
            )
            for g in revoked:
                events.append(_event_row(run_id, observed_at, "revoked", g, g, None, {}))

        closing = revoked + [old for old, _new in changed] + schema_moved
        if closing:
            _close_history(cur, closing, observed_at, run_id)

        if changed:
            execute_values(
                cur,
                f"""
                UPDATE {GRANTS_TABLE} AS t SET
                    principal_external_id = v.principal_external_id,
                    resource_name = v.resource_name,
                    target_schema = v.target_schema,
                    org_id = v.org_id,
                    org_slug = v.org_slug,
                    project_slug = v.project_slug,
                    role = v.role,
                    grant_source = v.grant_source,
                    details = v.details
                FROM (VALUES %s) AS v({_GRANT_COLUMNS})
                WHERE t.source_system = v.source_system AND t.principal_email = v.principal_email
                  AND t.resource_type = v.resource_type AND t.resource_id = v.resource_id
                """,
                [_grant_values(new) for _old, new in changed],
                template=_VALUES_TEMPLATE,
            )
            for old, new in changed:
                events.append(_event_row(run_id, observed_at, "role_changed", new, old, new, {}))

        if meta_only:
            execute_values(
                cur,
                f"""
                UPDATE {GRANTS_TABLE} AS t SET
                    principal_external_id = v.principal_external_id,
                    resource_name = v.resource_name,
                    target_schema = v.target_schema,
                    org_id = v.org_id,
                    org_slug = v.org_slug,
                    project_slug = v.project_slug,
                    details = v.details
                FROM (VALUES %s) AS v({_GRANT_COLUMNS})
                WHERE t.source_system = v.source_system AND t.principal_email = v.principal_email
                  AND t.resource_type = v.resource_type AND t.resource_id = v.resource_id
                """,
                [_grant_values(g) for g in meta_only],
                template=_VALUES_TEMPLATE,
            )

        if display_only:
            execute_values(
                cur,
                f"""
                UPDATE {HISTORY_TABLE} AS h SET
                    principal_external_id = v.principal_external_id,
                    resource_name = v.resource_name,
                    org_id = v.org_id,
                    org_slug = v.org_slug,
                    project_slug = v.project_slug,
                    details = v.details
                FROM (VALUES %s) AS v({_GRANT_COLUMNS})
                WHERE h.valid_to IS NULL AND h.source_system = v.source_system
                  AND h.principal_email = v.principal_email
                  AND h.resource_type = v.resource_type AND h.resource_id = v.resource_id
                """,
                [_grant_values(g) for g in display_only],
                template=_VALUES_TEMPLATE,
            )

        if added:
            execute_values(
                cur,
                f"INSERT INTO {GRANTS_TABLE} ({_GRANT_COLUMNS}, first_seen_at, last_seen_at) VALUES %s",
                [(*_grant_values(g), observed_at, observed_at) for g in added],
                template=_VALUES_TEMPLATE[:-1] + ", %s, %s)",
            )
            for g in added:
                events.append(_event_row(run_id, observed_at, "granted", g, None, g, {}))

        opening = added + [new for _old, new in changed] + schema_moved
        if opening:
            execute_values(
                cur,
                f"""
                INSERT INTO {HISTORY_TABLE} ({_GRANT_COLUMNS}, valid_from, valid_to, grant_sync_run_id)
                VALUES %s
                """,
                [(*_grant_values(g), observed_at, None, run_id) for g in opening],
                template=_VALUES_TEMPLATE[:-1] + ", %s, %s::timestamptz, %s::uuid)",
            )

        if events:
            execute_values(
                cur,
                f"""
                INSERT INTO {EVENTS_TABLE} (
                    observed_at, sync_run_id, source_system, event_type, principal_email,
                    principal_external_id, resource_type, resource_id, resource_name,
                    target_schema, org_id, org_slug, project_slug,
                    previous_role, new_role, previous_grant_source, new_grant_source, details
                ) VALUES %s
                """,
                events,
            )

        # Bump last_seen_at on rows observed in this snapshot only; rows kept for a
        # resource that could not be read keep their last real sighting.
        seen_unchanged = [k for k in observed if k in existing]
        if seen_unchanged:
            execute_values(
                cur,
                f"""
                UPDATE {GRANTS_TABLE} AS t SET last_seen_at = v.seen_at
                FROM (VALUES %s) AS v(source_system, principal_email, resource_type, resource_id, seen_at)
                WHERE t.source_system = v.source_system AND t.principal_email = v.principal_email
                  AND t.resource_type = v.resource_type AND t.resource_id = v.resource_id
                """,
                [(source_system, *k, observed_at) for k in seen_unchanged],
                template="(%s, %s, %s, %s, %s::timestamptz)",
            )

        if membership_scope is not None:
            members_report = _apply_group_memberships(
                cur, desired_members, source_system=source_system, scope=membership_scope,
                sync_run_id=run_id, observed_at=observed_at,
            )
            report.stats["group_members"] = members_report.as_dict()

    conn.commit()
    report.active_grants = len(desired)
    report.grants_added = len(added)
    report.grants_revoked = len(revoked)
    report.grants_changed = len(changed)
    report.grants_unchanged = len(desired) - len(added) - len(changed)
    report.metadata_updated = len(meta_only)
    return report


def _close_history(cur: Any, grants: list[PermissionGrant], observed_at: datetime, run_id: str) -> None:
    execute_values(
        cur,
        f"""
        UPDATE {HISTORY_TABLE} AS h
        SET valid_to = v.valid_to, revoke_sync_run_id = v.run_id
        FROM (VALUES %s) AS v(source_system, principal_email, resource_type, resource_id, valid_to, run_id)
        WHERE h.valid_to IS NULL AND h.source_system = v.source_system
          AND h.principal_email = v.principal_email
          AND h.resource_type = v.resource_type AND h.resource_id = v.resource_id
        """,
        [
            (g.source_system, g.principal_email, g.resource_type, g.resource_id, observed_at, run_id)
            for g in grants
        ],
        template="(%s, %s, %s, %s, %s::timestamptz, %s::uuid)",
    )


# --- Group memberships (SCD Type 2) -----------------------------------------------------

@dataclass(frozen=True)
class GroupMembership:
    source_system: str
    group_id: str
    group_name: str | None
    member_id: str
    member_email: str | None
    member_role: str | None = None

    @property
    def key(self) -> tuple[str, str]:
        return (self.group_id, self.member_id)


@dataclass
class GroupMembershipReport:
    status: str = "ok"
    groups_in_scope: int = 0
    memberships_active: int = 0
    memberships_added: int = 0
    memberships_removed: int = 0
    memberships_changed: int = 0
    memberships_unchanged: int = 0

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


def _validate_memberships(
    memberships: Iterable[GroupMembership], *, source_system: str, scope: list[str],
) -> dict[tuple[str, str], GroupMembership]:
    desired: dict[tuple[str, str], GroupMembership] = {}
    for m in memberships:
        if m.source_system != source_system:
            raise ValueError(f"Membership source_system {m.source_system!r} does not match {source_system!r}")
        if m.group_id not in scope:
            raise ValueError(f"Membership for group {m.group_id!r} outside the requested scope")
        desired[m.key] = m
    return desired


def apply_group_membership_snapshot(
    conn: Any,
    memberships: Iterable[GroupMembership],
    *,
    source_system: str,
    group_ids: Iterable[str],
    sync_run_id: str,
) -> GroupMembershipReport:
    """SCD Type 2 diff of the members of ``group_ids`` (only groups read in full this run).

    Groups outside ``group_ids`` (for example ones the token may not read) keep their
    open intervals untouched. A role change closes the interval and opens a new one;
    a new name or email for the same member is corrected in place. Takes the
    ``permission_sync:<source>`` lock; returns ``status='skipped_locked'`` when another
    sync holds it. To write grants and memberships together, pass ``group_ids`` to
    ``apply_permission_snapshot`` instead.
    """
    scope = sorted(set(group_ids))
    desired = _validate_memberships(memberships, source_system=source_system, scope=scope)
    if not scope:
        return GroupMembershipReport(groups_in_scope=0)
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (permission_lock_key(source_system),))
        if not cur.fetchone()[0]:
            conn.rollback()
            return GroupMembershipReport(status="skipped_locked", groups_in_scope=len(scope))
        cur.execute("SELECT NOW()")
        observed_at = cur.fetchone()[0]
        report = _apply_group_memberships(
            cur, desired, source_system=source_system, scope=scope,
            sync_run_id=sync_run_id, observed_at=observed_at,
        )
    conn.commit()
    return report


def _apply_group_memberships(
    cur: Any,
    desired: dict[tuple[str, str], GroupMembership],
    *,
    source_system: str,
    scope: list[str],
    sync_run_id: str,
    observed_at: datetime,
) -> GroupMembershipReport:
    """The membership diff on an open cursor; the caller holds the lock and commits."""
    report = GroupMembershipReport(groups_in_scope=len(scope))
    if not scope:
        return report
    cur.execute(
        f"""
        SELECT group_id, group_name, member_id, member_email, member_role
        FROM {GROUP_MEMBERS_TABLE}
        WHERE source_system = %s AND valid_to IS NULL AND group_id = ANY(%s)
        FOR UPDATE
        """,
        (source_system, scope),
    )
    existing = {
        (r[0], r[2]): GroupMembership(source_system, r[0], r[1], r[2], r[3], r[4])
        for r in cur.fetchall()
    }
    added = [m for k, m in desired.items() if k not in existing]
    removed = [m for k, m in existing.items() if k not in desired]
    changed = [
        (existing[k], m) for k, m in desired.items()
        if k in existing and existing[k].member_role != m.member_role
    ]
    display = [
        m for k, m in desired.items()
        if k in existing and existing[k].member_role == m.member_role
        and (existing[k].group_name, existing[k].member_email) != (m.group_name, m.member_email)
    ]
    closing = removed + [old for old, _ in changed]
    if closing:
        execute_values(
            cur,
            f"""
            UPDATE {GROUP_MEMBERS_TABLE} AS t
            SET valid_to = v.valid_to, close_sync_run_id = v.run_id
            FROM (VALUES %s) AS v(source_system, group_id, member_id, valid_to, run_id)
            WHERE t.source_system = v.source_system AND t.valid_to IS NULL
              AND t.group_id = v.group_id AND t.member_id = v.member_id
            """,
            [(source_system, m.group_id, m.member_id, observed_at, sync_run_id) for m in closing],
            template="(%s, %s, %s, %s::timestamptz, %s::uuid)",
        )
    opening = added + [new for _, new in changed]
    if opening:
        execute_values(
            cur,
            f"""
            INSERT INTO {GROUP_MEMBERS_TABLE} (
                source_system, group_id, group_name, member_id, member_email, member_role,
                valid_from, valid_to, open_sync_run_id
            ) VALUES %s
            """,
            [
                (m.source_system, m.group_id, m.group_name, m.member_id, m.member_email,
                 m.member_role, observed_at, None, sync_run_id)
                for m in opening
            ],
            template="(%s, %s, %s, %s, %s, %s, %s, %s::timestamptz, %s::uuid)",
        )
    for m in display:
        cur.execute(
            f"""
            UPDATE {GROUP_MEMBERS_TABLE} SET group_name = %s, member_email = %s
            WHERE source_system = %s AND group_id = %s AND member_id = %s AND valid_to IS NULL
            """,
            (m.group_name, m.member_email, source_system, m.group_id, m.member_id),
        )
    report.memberships_active = len(desired)
    report.memberships_added = len(added)
    report.memberships_removed = len(removed)
    report.memberships_changed = len(changed)
    report.memberships_unchanged = len(desired) - len(added) - len(changed)
    return report


# --- Run log --------------------------------------------------------------------------

# A run killed from outside (a deploy cancels every run in flight, a container is
# killed) never reaches ``finish_permission_run``; its row is closed as this status.
ORPHANED_RUN_STATUS = "abandoned"


def try_permission_run_lock(conn: Any, source_system: str) -> bool:
    """Take the ``permission_sync:<source>`` advisory lock for this session; False if another session has it.

    Session-level, so it survives the run's commits and is held for the whole run. It is
    the key ``apply_permission_snapshot`` takes per transaction; advisory locks are
    re-entrant within a session, so the holder's own apply still gets it. Postgres
    drops the lock with the session, so a run killed from outside never leaves it held.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (permission_lock_key(source_system),))
        acquired = bool(cur.fetchone()[0])
    conn.commit()
    return acquired


def release_permission_run_lock(conn: Any, source_system: str) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (permission_lock_key(source_system),))
    conn.commit()


def close_orphaned_permission_runs(conn: Any, source_system: str) -> list[str]:
    """Close ``status='running'`` rows of ``source_system`` left by runs that died; returns their ids.

    Call only while holding ``try_permission_run_lock``: every live run holds that lock
    for its whole life, so with it held no other ``running`` row of this source is alive.
    """
    with conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {RUNS_TABLE} SET
                status = %s,
                finished_at = NOW(),
                error = COALESCE(error, %s)
            WHERE source_system = %s AND status = 'running'
            RETURNING sync_run_id::text
            """,
            (
                ORPHANED_RUN_STATUS,
                "run ended without recording a result (cancelled or killed from outside); "
                "closed by a later run",
                source_system,
            ),
        )
        closed = sorted(r[0] for r in cur.fetchall())
    conn.commit()
    return closed


def start_permission_run(conn: Any, run_id: str, source_system: str, org_scope: str | None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {RUNS_TABLE} (sync_run_id, source_system, org_scope, status) "
            "VALUES (%s, %s, %s, 'running')",
            (run_id, source_system, org_scope),
        )
    conn.commit()


def finish_permission_run(
    conn: Any,
    report: PermissionSyncReport,
    *,
    orgs_scanned: int = 0,
    members_scanned: int = 0,
    projects_scanned: int = 0,
    databases_scanned: int = 0,
    stats: Mapping[str, Any] | None = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {RUNS_TABLE} SET
                finished_at = NOW(), status = %s,
                orgs_scanned = %s, members_scanned = %s, projects_scanned = %s,
                databases_scanned = %s, active_grants = %s, grants_added = %s,
                grants_revoked = %s, grants_changed = %s, duration_ms = %s, error = %s,
                stats = %s::jsonb
            WHERE sync_run_id = %s
            """,
            (
                report.status,
                orgs_scanned,
                members_scanned,
                projects_scanned,
                databases_scanned,
                report.active_grants,
                report.grants_added,
                report.grants_revoked,
                report.grants_changed,
                report.duration_ms,
                report.error,
                json.dumps(dict(stats), sort_keys=True, default=str) if stats else None,
                report.sync_run_id,
            ),
        )
    conn.commit()
