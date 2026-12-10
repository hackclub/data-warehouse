"""Orchard RBAC → warehouse permission grants, with a full change history.

Mirrors Orchard's access model (``ProjectAccessService.buildProjectAccessFilter``):

* every active organization member can see the organization;
* org ``owner``/``admin`` see every project (and every database) in the org;
* org ``member``/``guest`` see only projects they are an explicit member of,
  and the databases inside those projects.

Four ``ops`` tables hold the result. ``ops`` is readable by ``pg_read_all_data``,
so these tables hold access facts only, never credentials:

* ``ops.permission_grants`` — current effective grants (one row per principal and resource);
* ``ops.permission_grant_events`` — append-only log of ``granted``/``revoked``/``role_changed``;
* ``ops.permission_grant_history`` — SCD Type 2 intervals ``[valid_from, valid_to)``;
* ``ops.permission_sync_runs`` — one row per sync run.

Every table carries ``source_system`` so other systems (for example Airtable)
can write their own rows; a sync only ever reads, changes or revokes rows of
its own ``source_system``.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable

from psycopg2.extras import execute_values

from .config import READY_DB_STATUSES, sanitize_target_schema

logger = logging.getLogger(__name__)

SOURCE_SYSTEM_ORCHARD = "orchard"

GRANTS_TABLE = "ops.permission_grants"
EVENTS_TABLE = "ops.permission_grant_events"
HISTORY_TABLE = "ops.permission_grant_history"
RUNS_TABLE = "ops.permission_sync_runs"

RESOURCE_ORGANIZATION = "organization"
RESOURCE_PROJECT = "project"
RESOURCE_DATABASE = "database"

GRANT_SOURCE_ORG_MEMBERSHIP = "org_membership"
GRANT_SOURCE_ORG_ADMIN = "org_admin"
GRANT_SOURCE_PROJECT_MEMBER = "project_member"

ROLE_PRECEDENCE: dict[str, int] = {"owner": 5, "admin": 4, "member": 3, "viewer": 2, "guest": 1}
_GRANT_SOURCE_PRECEDENCE: dict[str, int] = {
    GRANT_SOURCE_ORG_ADMIN: 2,
    GRANT_SOURCE_PROJECT_MEMBER: 1,
    GRANT_SOURCE_ORG_MEMBERSHIP: 0,
}
_ORG_ADMIN_ROLES = frozenset({"owner", "admin"})
_ORG_EXPLICIT_ONLY_ROLES = frozenset({"member", "guest"})
_ACTIVE_MEMBER_STATUSES = frozenset({"active", "accepted"})

GrantKey = tuple[str, str, str]  # (principal_email, resource_type, resource_id)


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
        )


@dataclass
class CollectedPermissions:
    grants: dict[GrantKey, PermissionGrant]
    org_ids: list[str]
    orgs_scanned: int = 0
    members_scanned: int = 0
    projects_scanned: int = 0
    databases_scanned: int = 0
    members_skipped_inactive: int = 0
    members_skipped_missing_email: int = 0
    members_skipped_unknown_role: int = 0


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
    stats: dict[str, int] = field(default_factory=dict)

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


# --- RBAC resolution (pure) ----------------------------------------------------

def normalize_email(value: Any) -> str:
    return str(value or "").strip().lower()


def role_rank(role: str) -> int:
    return ROLE_PRECEDENCE.get((role or "").lower(), 0)


def _grant_wins(candidate: PermissionGrant, current: PermissionGrant) -> bool:
    cand = (role_rank(candidate.role), _GRANT_SOURCE_PRECEDENCE.get(candidate.grant_source, 0))
    cur = (role_rank(current.role), _GRANT_SOURCE_PRECEDENCE.get(current.grant_source, 0))
    return cand > cur


def is_active_member(member: dict[str, Any]) -> bool:
    """Orchard disables members by setting ``status='disabled'`` and ``disabledAt``."""
    if member.get("disabledAt"):
        return False
    status = member.get("status")
    if status is not None and str(status).strip().lower() not in _ACTIVE_MEMBER_STATUSES:
        return False
    return True


def project_slug_key(project: dict[str, Any] | None) -> str:
    proj = project or {}
    return str(proj.get("slug") or proj.get("name") or "").lower()


def database_target_schemas(databases: Iterable[dict[str, Any]]) -> dict[str, str | None]:
    """Derive ``base_orchard_<project>[_<db>]`` per database exactly like ``discover_and_upsert_targets``.

    The DB label is included whenever more than one ready database shares a project slug.
    """
    rows = list(databases)
    slug_counts: dict[str, int] = {}
    for row in rows:
        status = str(row.get("status") or "").lower()
        if status and status not in READY_DB_STATUSES:
            continue
        slug = project_slug_key(row.get("project"))
        slug_counts[slug] = slug_counts.get(slug, 0) + 1

    out: dict[str, str | None] = {}
    for row in rows:
        db_id = str(row.get("id") or "")
        if not db_id:
            continue
        proj = row.get("project") or {}
        project_slug = proj.get("slug") or proj.get("name") or row.get("namespace") or ""
        try:
            out[db_id] = sanitize_target_schema(
                project_slug,
                row.get("name"),
                include_db_label=slug_counts.get(project_slug_key(proj), 0) > 1,
            )
        except ValueError:
            out[db_id] = None
    return out


def _project_org_id(project: dict[str, Any]) -> str:
    org = project.get("organization") or {}
    return str(org.get("id") or project.get("organizationId") or "")


def _database_project_id(database: dict[str, Any]) -> str:
    proj = database.get("project") or {}
    return str(proj.get("id") or database.get("projectId") or "")


def _database_org_id(database: dict[str, Any]) -> str:
    proj = database.get("project") or {}
    return str(proj.get("organizationId") or database.get("organizationId") or "")


def _explicit_projects_from_project_members(
    projects: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Fallback map ``userId -> [{id, slug, name, role}]`` from ``GET /projects`` members."""
    by_user: dict[str, list[dict[str, Any]]] = {}
    for proj in projects:
        for pm in proj.get("members") or []:
            user = pm.get("user") or {}
            uid = str(pm.get("userId") or user.get("id") or "")
            if not uid:
                continue
            role = pm.get("role")
            role_name = role.get("name") if isinstance(role, dict) else role
            by_user.setdefault(uid, []).append({
                "id": proj.get("id"),
                "slug": proj.get("slug"),
                "name": proj.get("name"),
                "role": role_name or "member",
            })
    return by_user


def resolve_orchard_grants(
    organizations: list[dict[str, Any]],
    members_by_org: dict[str, list[dict[str, Any]]],
    projects: list[dict[str, Any]],
    databases: list[dict[str, Any]],
) -> CollectedPermissions:
    """Resolve Orchard org/project memberships into deduplicated effective grants."""
    schemas = database_target_schemas(databases)
    projects_by_id = {str(p.get("id")): p for p in projects if p.get("id")}
    projects_by_org: dict[str, list[dict[str, Any]]] = {}
    for proj in projects:
        projects_by_org.setdefault(_project_org_id(proj), []).append(proj)
    dbs_by_project: dict[str, list[dict[str, Any]]] = {}
    dbs_by_org: dict[str, list[dict[str, Any]]] = {}
    for db in databases:
        if not db.get("id"):
            continue
        dbs_by_project.setdefault(_database_project_id(db), []).append(db)
        dbs_by_org.setdefault(_database_org_id(db), []).append(db)
    fallback_projects = _explicit_projects_from_project_members(projects)

    collected = CollectedPermissions(
        grants={},
        org_ids=[str(o.get("id")) for o in organizations if o.get("id")],
        orgs_scanned=len(organizations),
        projects_scanned=len(projects),
        databases_scanned=len(databases),
    )

    def add(grant: PermissionGrant) -> None:
        current = collected.grants.get(grant.key)
        if current is None or _grant_wins(grant, current):
            collected.grants[grant.key] = grant

    def project_grant(email, ext_id, org_id, org_slug, proj, role, source) -> None:
        pid = str(proj.get("id") or "")
        if not pid:
            return
        full = projects_by_id.get(pid, proj)
        add(PermissionGrant(
            source_system=SOURCE_SYSTEM_ORCHARD,
            principal_email=email,
            principal_external_id=ext_id,
            resource_type=RESOURCE_PROJECT,
            resource_id=pid,
            resource_name=full.get("name"),
            target_schema=None,
            org_id=org_id,
            org_slug=org_slug,
            project_slug=full.get("slug"),
            role=role,
            grant_source=source,
        ))
        for db in dbs_by_project.get(pid, []):
            database_grant(email, ext_id, org_id, org_slug, db, role, source)

    def database_grant(email, ext_id, org_id, org_slug, db, role, source) -> None:
        db_id = str(db["id"])
        proj = db.get("project") or {}
        add(PermissionGrant(
            source_system=SOURCE_SYSTEM_ORCHARD,
            principal_email=email,
            principal_external_id=ext_id,
            resource_type=RESOURCE_DATABASE,
            resource_id=db_id,
            resource_name=db.get("name"),
            target_schema=schemas.get(db_id),
            org_id=org_id,
            org_slug=org_slug,
            project_slug=proj.get("slug"),
            role=role,
            grant_source=source,
        ))

    for org in organizations:
        org_id = str(org.get("id") or "")
        if not org_id:
            continue
        org_slug = org.get("slug")
        for member in members_by_org.get(org_id, []):
            collected.members_scanned += 1
            if not is_active_member(member):
                collected.members_skipped_inactive += 1
                continue
            user = member.get("user") or {}
            email = normalize_email(user.get("email"))
            if not email:
                collected.members_skipped_missing_email += 1
                continue
            ext_id = str(user.get("id") or member.get("userId") or "") or None
            org_role = str(member.get("role") or "").lower()
            if org_role not in _ORG_ADMIN_ROLES | _ORG_EXPLICIT_ONLY_ROLES:
                collected.members_skipped_unknown_role += 1
                continue

            add(PermissionGrant(
                source_system=SOURCE_SYSTEM_ORCHARD,
                principal_email=email,
                principal_external_id=ext_id,
                resource_type=RESOURCE_ORGANIZATION,
                resource_id=org_id,
                resource_name=org.get("name"),
                target_schema=None,
                org_id=org_id,
                org_slug=org_slug,
                project_slug=None,
                role=org_role,
                grant_source=GRANT_SOURCE_ORG_MEMBERSHIP,
            ))

            if org_role in _ORG_ADMIN_ROLES:
                for proj in projects_by_org.get(org_id, []):
                    project_grant(email, ext_id, org_id, org_slug, proj, org_role, GRANT_SOURCE_ORG_ADMIN)
                # Databases whose project is missing from the project list still belong to the org.
                for db in dbs_by_org.get(org_id, []):
                    database_grant(email, ext_id, org_id, org_slug, db, org_role, GRANT_SOURCE_ORG_ADMIN)

            # Explicit project memberships apply to every role (an admin's project
            # role can outrank their org role); for member/guest they are the only access.
            explicit = member.get("projects")
            if explicit is None:
                explicit = fallback_projects.get(str(user.get("id") or member.get("userId") or ""), [])
            for pm in explicit:
                pid = str(pm.get("id") or "")
                proj = projects_by_id.get(pid)
                if proj is not None and _project_org_id(proj) not in ("", org_id):
                    continue
                role = str(pm.get("role") or "member").lower()
                project_grant(email, ext_id, org_id, org_slug, proj or pm, role, GRANT_SOURCE_PROJECT_MEMBER)

    return collected


def collect_orchard_grants(client: Any, *, org_id: str | None = None) -> CollectedPermissions:
    """Fetch orgs, members, projects and databases from the Orchard REST API and resolve grants.

    Any API failure raises, so a partial snapshot can never revoke real grants.
    """
    organizations = client.list_organizations()
    if org_id:
        organizations = [o for o in organizations if str(o.get("id")) == org_id]
        if not organizations:
            raise ValueError(f"Orchard organization {org_id!r} is not visible to this API token")
    members_by_org: dict[str, list[dict[str, Any]]] = {}
    projects: list[dict[str, Any]] = []
    databases: list[dict[str, Any]] = []
    for org in organizations:
        oid = str(org.get("id") or "")
        if not oid:
            continue
        members_by_org[oid] = client.list_organization_members(oid)
        projects.extend(p for p in client.list_projects(org_id=oid) if _project_org_id(p) in ("", oid))
        databases.extend(d for d in client.list_databases(org_id=oid) if _database_org_id(d) in ("", oid))
    return resolve_orchard_grants(organizations, members_by_org, projects, databases)


# --- Warehouse schema ------------------------------------------------------------

def ensure_permission_schema(conn: Any) -> None:
    """Create the ``ops.permission_*`` tables; fast-paths with ``to_regclass`` (no DDL locks) once present."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL "
            "AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
            (GRANTS_TABLE, EVENTS_TABLE, HISTORY_TABLE, RUNS_TABLE),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return

        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {GRANTS_TABLE} (
                source_system TEXT NOT NULL,
                principal_email TEXT NOT NULL,
                principal_external_id TEXT,
                resource_type TEXT NOT NULL
                    CHECK (resource_type IN ('organization', 'project', 'database')),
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
                error TEXT
            );
            """
        )
    conn.commit()


# --- Diff & history write ----------------------------------------------------------

def permission_lock_key(source_system: str) -> int:
    digest = hashlib.sha256(f"permission_sync:{source_system}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


_GRANT_COLUMNS = (
    "source_system, principal_email, principal_external_id, resource_type, resource_id, "
    "resource_name, target_schema, org_id, org_slug, project_slug, role, grant_source"
)


def _grant_values(g: PermissionGrant) -> tuple[Any, ...]:
    return (
        g.source_system, g.principal_email, g.principal_external_id, g.resource_type,
        g.resource_id, g.resource_name, g.target_schema, g.org_id, g.org_slug,
        g.project_slug, g.role, g.grant_source,
    )


def _load_existing(cur: Any, source_system: str, scope_org_ids: list[str] | None) -> dict[GrantKey, PermissionGrant]:
    query = (
        f"SELECT {_GRANT_COLUMNS} FROM {GRANTS_TABLE} WHERE source_system = %s"
    )
    params: list[Any] = [source_system]
    if scope_org_ids is not None:
        query += " AND org_id = ANY(%s)"
        params.append(scope_org_ids)
    cur.execute(query + " FOR UPDATE", params)
    out: dict[GrantKey, PermissionGrant] = {}
    for row in cur.fetchall():
        g = PermissionGrant(*row)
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
    source_system: str = SOURCE_SYSTEM_ORCHARD,
    scope_org_ids: list[str] | None = None,
    sync_run_id: str | None = None,
    allow_empty: bool = False,
) -> PermissionSyncReport:
    """Diff a full snapshot of ``source_system`` grants against the warehouse in one transaction.

    ``scope_org_ids`` limits the diff (and therefore revocation) to those orgs.
    Unchanged grants only bump ``last_seen_at``: no events, no history rows.
    """
    run_id = sync_run_id or str(uuid.uuid4())
    desired: dict[GrantKey, PermissionGrant] = {}
    for g in grants:
        if g.source_system != source_system:
            raise ValueError(f"Grant source_system {g.source_system!r} does not match {source_system!r}")
        if scope_org_ids is not None and g.org_id not in scope_org_ids:
            raise ValueError("Grant outside the requested org scope")
        desired[g.key] = g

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
        if not desired and existing and not allow_empty:
            conn.rollback()
            raise RuntimeError(
                "Refusing to revoke every grant: the Orchard snapshot is empty "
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
                    grant_source = v.grant_source
                FROM (VALUES %s) AS v({_GRANT_COLUMNS})
                WHERE t.source_system = v.source_system AND t.principal_email = v.principal_email
                  AND t.resource_type = v.resource_type AND t.resource_id = v.resource_id
                """,
                [_grant_values(new) for _old, new in changed],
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
                    project_slug = v.project_slug
                FROM (VALUES %s) AS v({_GRANT_COLUMNS})
                WHERE t.source_system = v.source_system AND t.principal_email = v.principal_email
                  AND t.resource_type = v.resource_type AND t.resource_id = v.resource_id
                """,
                [_grant_values(g) for g in meta_only],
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
                    project_slug = v.project_slug
                FROM (VALUES %s) AS v({_GRANT_COLUMNS})
                WHERE h.valid_to IS NULL AND h.source_system = v.source_system
                  AND h.principal_email = v.principal_email
                  AND h.resource_type = v.resource_type AND h.resource_id = v.resource_id
                """,
                [_grant_values(g) for g in display_only],
            )

        if added:
            execute_values(
                cur,
                f"INSERT INTO {GRANTS_TABLE} ({_GRANT_COLUMNS}, first_seen_at, last_seen_at) VALUES %s",
                [(*_grant_values(g), observed_at, observed_at) for g in added],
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

        # Every remaining in-scope row was observed in this snapshot.
        query = f"UPDATE {GRANTS_TABLE} SET last_seen_at = %s WHERE source_system = %s"
        params: list[Any] = [observed_at, source_system]
        if scope_org_ids is not None:
            query += " AND org_id = ANY(%s)"
            params.append(scope_org_ids)
        cur.execute(query, params)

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


# --- Run log & orchestration ---------------------------------------------------------

def _start_run(conn: Any, run_id: str, source_system: str, org_scope: str | None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"INSERT INTO {RUNS_TABLE} (sync_run_id, source_system, org_scope, status) "
            "VALUES (%s, %s, %s, 'running')",
            (run_id, source_system, org_scope),
        )
    conn.commit()


def _finish_run(
    conn: Any,
    report: PermissionSyncReport,
    collected: CollectedPermissions | None,
) -> None:
    c = collected
    with conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {RUNS_TABLE} SET
                finished_at = NOW(), status = %s,
                orgs_scanned = %s, members_scanned = %s, projects_scanned = %s,
                databases_scanned = %s, active_grants = %s, grants_added = %s,
                grants_revoked = %s, grants_changed = %s, duration_ms = %s, error = %s
            WHERE sync_run_id = %s
            """,
            (
                report.status,
                c.orgs_scanned if c else 0,
                c.members_scanned if c else 0,
                c.projects_scanned if c else 0,
                c.databases_scanned if c else 0,
                report.active_grants,
                report.grants_added,
                report.grants_revoked,
                report.grants_changed,
                report.duration_ms,
                report.error,
                report.sync_run_id,
            ),
        )
    conn.commit()


def sync_orchard_permissions(
    client: Any,
    conn: Any,
    *,
    org_id: str | None = None,
    allow_empty: bool = False,
) -> PermissionSyncReport:
    """Collect Orchard grants and apply them atomically; records one ``ops.permission_sync_runs`` row.

    Needs only the Orchard API token and a warehouse connection (no encryption key).
    """
    from .engine import sanitize_error_message

    ensure_permission_schema(conn)
    run_id = str(uuid.uuid4())
    started = time.monotonic()
    _start_run(conn, run_id, SOURCE_SYSTEM_ORCHARD, org_id)
    collected: CollectedPermissions | None = None
    try:
        collected = collect_orchard_grants(client, org_id=org_id)
        report = apply_permission_snapshot(
            conn,
            collected.grants.values(),
            source_system=SOURCE_SYSTEM_ORCHARD,
            scope_org_ids=collected.org_ids if org_id else None,
            sync_run_id=run_id,
            allow_empty=allow_empty,
        )
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        report = PermissionSyncReport(sync_run_id=run_id, status="error", error=sanitize_error_message(exc))
        report.duration_ms = int((time.monotonic() - started) * 1000)
        try:
            _finish_run(conn, report, collected)
        except Exception as finish_exc:  # never mask the original failure
            logger.warning(
                "Could not record failed permission sync run %s: %s",
                run_id,
                sanitize_error_message(finish_exc),
            )
        raise
    report.duration_ms = int((time.monotonic() - started) * 1000)
    report.stats = {
        "orgs_scanned": collected.orgs_scanned,
        "members_scanned": collected.members_scanned,
        "projects_scanned": collected.projects_scanned,
        "databases_scanned": collected.databases_scanned,
        "members_skipped_inactive": collected.members_skipped_inactive,
        "members_skipped_missing_email": collected.members_skipped_missing_email,
        "members_skipped_unknown_role": collected.members_skipped_unknown_role,
    }
    _finish_run(conn, report, collected)
    return report
