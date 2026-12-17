"""Orchard RBAC → warehouse permission grants, with a full change history.

Mirrors Orchard's access model (``ProjectAccessService.buildProjectAccessFilter``):

* every active organization member can see the organization;
* org ``owner``/``admin`` see every project (and every database) in the org;
* org ``member``/``guest`` see only projects they are an explicit member of,
  and the databases inside those projects.

Four ``ops`` tables hold the result. ``ops`` is readable by operational reader
logins (``hc_warehouse_agent`` / ``hc_warehouse_ops_query``), so these tables
hold access facts only, never credentials. The tables are source-neutral and
live in ``orpheus_engine.permission_grants`` (re-exported here):

* ``ops.permission_grants`` — current effective grants (one row per principal and resource);
* ``ops.permission_grant_events`` — append-only log of ``granted``/``revoked``/``role_changed``;
* ``ops.permission_grant_history`` — SCD Type 2 intervals ``[valid_from, valid_to)``;
* ``ops.permission_sync_runs`` — one row per sync run.

Every table carries ``source_system`` so other systems (for example Airtable)
can write their own rows; a sync only ever reads, changes or revokes rows of
its own ``source_system``.
"""

from __future__ import annotations

import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from orpheus_engine.permission_grants import (  # noqa: F401  (re-exported for existing callers)
    EVENTS_TABLE,
    GRANTS_TABLE,
    GROUP_MEMBERS_TABLE,
    HISTORY_TABLE,
    RUNS_TABLE,
    GrantKey,
    PermissionGrant,
    PermissionSyncReport,
    ensure_permission_schema,
    finish_permission_run,
    normalize_email,
    permission_lock_key,
    start_permission_run,
)
from orpheus_engine.permission_grants import apply_permission_snapshot as _apply_permission_snapshot

from .config import READY_DB_STATUSES, sanitize_target_schema

logger = logging.getLogger(__name__)

SOURCE_SYSTEM_ORCHARD = "orchard"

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


# --- RBAC resolution (pure) ----------------------------------------------------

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
    target_schemas: Mapping[str, str] | None = None,
    claimed: Mapping[str, frozenset[str]] | None = None,
) -> CollectedPermissions:
    """Resolve Orchard org/project memberships into deduplicated effective grants.

    ``target_schemas`` (database ID -> schema, ``current_target_schemas``) names the
    schema each database really syncs into. A database not in it gets the name
    discovery would give it: the derived name, unless another database pins or
    syncs into that name, or the sync's records tie it to other databases only
    (``claimed``, ``load_claimed_orchard_schemas``), as with a superseded copy;
    then the derived name plus its own ID's first 8 characters
    (``pinned_target_schema``).
    """
    from .cli import pinned_target_schema

    known = dict(target_schemas or {})
    schemas: dict[str, str | None] = {}
    for db_id, derived in database_target_schemas(databases).items():
        if db_id in known:
            schemas[db_id] = known[db_id]
        elif derived:
            schemas[db_id] = pinned_target_schema(db_id, derived, known, claimed)
        else:
            schemas[db_id] = derived
    schemas.update(known)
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


def current_target_schemas(conn: Any | None = None) -> dict[str, str]:
    """Database ID -> the schema it syncs into: ``ops.orchard_sync_state``, else its pin.

    A database the sync has moved (a pin added later) leaves its old schema behind
    as a superseded copy; grants must name the schema it syncs into now.
    """
    from orpheus_engine.warehouse_catalog import pinned_schemas

    from .config import ORCHARD_TARGET_PREFIX
    from .state import DB_STATE_TABLE

    out = dict(pinned_schemas(ORCHARD_TARGET_PREFIX))
    if conn is None:
        return out
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (DB_STATE_TABLE,))
        if cur.fetchone()[0]:
            cur.execute(f"SELECT database_id, target_schema FROM {DB_STATE_TABLE}")
            out.update({str(db): str(schema) for db, schema in cur.fetchall() if schema})
    conn.commit()
    return out


def collect_orchard_grants(
    client: Any,
    *,
    org_id: str | None = None,
    target_schemas: Mapping[str, str] | None = None,
    claimed: Mapping[str, frozenset[str]] | None = None,
) -> CollectedPermissions:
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
    return resolve_orchard_grants(
        organizations, members_by_org, projects, databases, target_schemas, claimed
    )


# --- Snapshot apply & orchestration ----------------------------------------------------

def apply_permission_snapshot(
    conn: Any,
    grants: Iterable[PermissionGrant],
    *,
    source_system: str = SOURCE_SYSTEM_ORCHARD,
    scope_org_ids: list[str] | None = None,
    sync_run_id: str | None = None,
    allow_empty: bool = False,
) -> PermissionSyncReport:
    """Orchard-defaulted wrapper of ``orpheus_engine.permission_grants.apply_permission_snapshot``."""
    return _apply_permission_snapshot(
        conn,
        grants,
        source_system=source_system,
        scope_org_ids=scope_org_ids,
        sync_run_id=sync_run_id,
        allow_empty=allow_empty,
    )


def _finish_run(conn: Any, report: PermissionSyncReport, collected: CollectedPermissions | None) -> None:
    c = collected
    finish_permission_run(
        conn,
        report,
        orgs_scanned=c.orgs_scanned if c else 0,
        members_scanned=c.members_scanned if c else 0,
        projects_scanned=c.projects_scanned if c else 0,
        databases_scanned=c.databases_scanned if c else 0,
    )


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
    start_permission_run(conn, run_id, SOURCE_SYSTEM_ORCHARD, org_id)
    collected: CollectedPermissions | None = None
    try:
        from .cli import load_claimed_orchard_schemas

        collected = collect_orchard_grants(
            client,
            org_id=org_id,
            target_schemas=current_target_schemas(conn),
            claimed=load_claimed_orchard_schemas(conn),
        )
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
