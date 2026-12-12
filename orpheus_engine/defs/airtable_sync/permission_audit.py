"""Read-only audit: warehouse Airtable permissions (``ops.permission_*``) against live Airtable.

The hourly permissions sync (``permissions.py``) writes what it reads from the
Enterprise API into ``ops.permission_*``. This audit re-reads live access with the
same GET-only Enterprise walk and compares it with what the warehouse holds, at
three levels:

* ``grant`` — ``ops.permission_grants`` rows (people, ``group:<id>``, invite links,
  pending invites and share links) against live grants, keyed by
  ``(principal, resource_type, resource_id)``;
* ``group_membership`` — open ``ops.permission_group_members`` rows against live group
  members, keyed by ``(group_id, member_id)``, for every group read live;
* ``effective`` — ``ops.permission_effective_grants`` (direct grants plus group grants
  expanded through memberships) against the same expansion of live data, keyed by
  ``(principal, resource_type, resource_id)``, with each side's highest role and the
  set of access paths (``direct``, ``inherited:workspace``, ``group:<id>``, …).

Each discrepancy has a ``kind``:

* ``missing_in_warehouse`` — live access the warehouse never recorded;
* ``revoked_in_warehouse_active_live`` — the warehouse closed this grant, live still has it;
* ``revoked_live_active_in_warehouse`` — live no longer has it (removed, or the user was
  deactivated), the warehouse still lists it as active;
* ``role_mismatch`` — both have it at different roles;
* ``member_email_mismatch`` — a group member's email differs (the effective view joins on it);
* ``access_path_mismatch`` — same role, different paths (for example direct live but
  only inherited in the warehouse). Informational: never fails the check.

Strictly read-only towards Airtable and the permission tables: Airtable is read through
``ReadOnlyAirtableClient`` (any non-GET request raises ``ReadOnlyViolation`` before it is
sent) and the warehouse snapshot is read in one ``READ ONLY`` transaction. The only
writes are the audit's own ``ops.airtable_permission_audit_*`` rows, and ``dry_run``
skips even those.

Anything the live walk could not read is left out of the comparison on both sides and
counted under ``not_compared`` (bases whose detail was unreadable, share links of bases
whose ``/shares`` was unreadable, effective access through groups that could not be read).

A discrepancy is ``persistent`` once a successful permissions sync has started after the
audit first saw it and the warehouse still disagrees (the sync had a chance to fix it),
or once it has been seen for ``PERSISTENT_AFTER`` (5 hours) whether or not any sync has
succeeded since, so a sync that keeps failing or being skipped cannot keep the check
green. New ones are usually the normal lag between the hourly sync and the audit, so
only persistent failing discrepancies fail the Dagster asset check.

The walk holds the sync's ``permission_sync:airtable`` advisory lock, so the audit never
runs alongside the sync and both share the permissions slice of the token's rate budget.
Standard library plus psycopg2 only, like the rest of this package.
"""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping

from orpheus_engine.permission_grants import (
    EFFECTIVE_GRANTS_VIEW,
    GRANTS_TABLE,
    GROUP_MEMBERS_TABLE,
    GROUP_PRINCIPAL_PREFIX,
    HISTORY_TABLE,
    RUNS_TABLE,
    GroupMembership,
    PermissionGrant,
    release_permission_run_lock,
    try_permission_run_lock,
)

from .client import AirtableClient
from .permissions import (
    INVITE_LINK_PREFIX,
    PUBLIC_SHARE_PRINCIPAL,
    RESOURCE_BASE,
    RESOURCE_SHARE_LINK,
    RESOURCE_WORKSPACE,
    SOURCE_SYSTEM_AIRTABLE,
    USER_ID_PREFIX,
    CollectedAirtablePermissions,
    collect_airtable_permissions,
    role_rank,
)
from .redaction import redact_secrets

logger = logging.getLogger(__name__)

AUDIT_RUNS_TABLE = "ops.airtable_permission_audit_runs"
AUDIT_FINDINGS_TABLE = "ops.airtable_permission_audit_findings"
AUDIT_LOCK_SOURCE = SOURCE_SYSTEM_AIRTABLE  # the sync's own lock: never overlap the sync

LEVEL_GRANT = "grant"
LEVEL_MEMBERSHIP = "group_membership"
LEVEL_EFFECTIVE = "effective"
LEVELS = (LEVEL_GRANT, LEVEL_MEMBERSHIP, LEVEL_EFFECTIVE)

KIND_MISSING = "missing_in_warehouse"
KIND_REVOKED_IN_WAREHOUSE = "revoked_in_warehouse_active_live"
KIND_REVOKED_LIVE = "revoked_live_active_in_warehouse"
KIND_ROLE = "role_mismatch"
KIND_MEMBER_EMAIL = "member_email_mismatch"
KIND_PATH = "access_path_mismatch"
FAILING_KINDS = frozenset({KIND_MISSING, KIND_REVOKED_IN_WAREHOUSE, KIND_REVOKED_LIVE, KIND_ROLE, KIND_MEMBER_EMAIL})
INFO_KINDS = frozenset({KIND_PATH})

# Principal classes (who holds the access).
CLASS_ENTERPRISE_USER = "enterprise_user"
CLASS_DEACTIVATED_USER = "deactivated_user"
CLASS_EXTERNAL = "external_collaborator"
CLASS_GROUP = "group"
CLASS_INVITE_LINK = "invite_link"
CLASS_PENDING_INVITE = "pending_invite"
CLASS_PUBLIC_SHARE = "public_share"
CLASS_USER_ID_ONLY = "user_id_only"

# Stored findings per run; past this the rest are counted, logged and not stored.
MAX_STORED_FINDINGS = 20_000
RETENTION_DAYS = 90
# Age at which a discrepancy counts as persistent even with no successful sync since it
# was first seen. Longer than the normal lag (hourly sync, about 9 minutes per walk),
# shorter than the 6-hour audit cadence, so the next audit after a finding flags it.
PERSISTENT_AFTER = timedelta(hours=5)


class ReadOnlyViolation(RuntimeError):
    """A non-GET Airtable request was attempted from the read-only audit."""


class ReadOnlyAirtableClient(AirtableClient):
    """An ``AirtableClient`` that refuses every method but GET before anything is sent."""

    def request_with_headers(self, method: str, path: str, **kwargs: Any):  # type: ignore[override]
        if str(method).upper() != "GET":
            raise ReadOnlyViolation(f"permission audit is read-only; refused {method} {path.split('?', 1)[0]}")
        return super().request_with_headers(method, path, **kwargs)


# --- Access paths and principal classes ------------------------------------------------------

_GROUP_SOURCES = frozenset({"group_workspace_collaborator", "group_base_collaborator", "group_interface_collaborator"})


def access_path(resource_type: str, grant_source: str) -> str:
    """How a grant reaches its resource: direct, inherited from the workspace, a group, …"""
    if grant_source in ("enterprise_admin", "enterprise_member"):
        return "enterprise"
    if grant_source in ("invite_link", "pending_invite"):
        return "invite"
    if grant_source == "share_link":
        return "share"
    inherited = resource_type != RESOURCE_WORKSPACE and grant_source.endswith("workspace_collaborator")
    if grant_source in _GROUP_SOURCES:
        return "group+inherited:workspace" if inherited else "group"
    return "inherited:workspace" if inherited else "direct"


def classify_principal(principal: str, enterprise_principals: Mapping[str, str], grant_source: str | None = None) -> str:
    if principal.startswith(GROUP_PRINCIPAL_PREFIX):
        return CLASS_GROUP
    if principal.startswith(INVITE_LINK_PREFIX):
        return CLASS_INVITE_LINK
    if principal == PUBLIC_SHARE_PRINCIPAL:
        return CLASS_PUBLIC_SHARE
    if principal in enterprise_principals:
        return enterprise_principals[principal]
    if grant_source == "pending_invite":
        return CLASS_PENDING_INVITE
    if principal.startswith(USER_ID_PREFIX):
        return CLASS_USER_ID_ONLY
    return CLASS_EXTERNAL


# --- Normalized rows ---------------------------------------------------------------------------

@dataclass(frozen=True)
class GrantRow:
    principal: str
    resource_type: str
    resource_id: str
    role: str
    grant_source: str
    org_id: str | None = None
    resource_name: str | None = None
    base_id: str | None = None  # the base this row belongs to (the base itself, or an interface's / share's base)

    @property
    def key(self) -> tuple[str, str, str]:
        return (self.principal, self.resource_type, self.resource_id)


@dataclass(frozen=True)
class MemberRow:
    group_id: str
    member_id: str
    member_email: str | None
    group_name: str | None = None


@dataclass(frozen=True)
class EffectiveRow:
    """One path of effective access: ``via_group_id`` is None for a direct grant."""
    principal: str
    resource_type: str
    resource_id: str
    role: str
    grant_source: str
    via_group_id: str | None
    org_id: str | None = None
    resource_name: str | None = None
    base_id: str | None = None


def _row_base_id(resource_type: str, resource_id: str, details: Mapping[str, Any] | None) -> str | None:
    if resource_type == RESOURCE_BASE:
        return resource_id
    base_id = (details or {}).get("base_id")
    return str(base_id) if base_id else None


def grant_row_from_permission(g: PermissionGrant) -> GrantRow:
    return GrantRow(
        principal=g.principal_email, resource_type=g.resource_type, resource_id=g.resource_id,
        role=g.role, grant_source=g.grant_source, org_id=g.org_id, resource_name=g.resource_name,
        base_id=_row_base_id(g.resource_type, g.resource_id, g.details),
    )


def expand_effective(grants: Iterable[GrantRow], members: Iterable[MemberRow]) -> list[EffectiveRow]:
    """The same expansion as ``ops.permission_effective_grants``, over in-memory rows."""
    by_group: dict[str, list[MemberRow]] = {}
    for m in members:
        if m.member_email:
            by_group.setdefault(m.group_id, []).append(m)
    out: list[EffectiveRow] = []
    for g in grants:
        common = dict(resource_type=g.resource_type, resource_id=g.resource_id, role=g.role,
                      grant_source=g.grant_source, org_id=g.org_id, resource_name=g.resource_name, base_id=g.base_id)
        if g.principal.startswith(GROUP_PRINCIPAL_PREFIX):
            gid = g.principal[len(GROUP_PRINCIPAL_PREFIX):]
            for m in by_group.get(gid, []):
                out.append(EffectiveRow(principal=m.member_email or "", via_group_id=gid, **common))
        else:
            out.append(EffectiveRow(principal=g.principal, via_group_id=None, **common))
    return out


# --- Snapshots --------------------------------------------------------------------------------

@dataclass
class WarehouseSnapshot:
    grants: list[GrantRow]
    members: list[MemberRow]
    effective: list[EffectiveRow]
    closed_grant_keys: set[tuple[str, str, str]]
    last_ok_sync_started_at: datetime | None = None
    last_ok_sync_finished_at: datetime | None = None
    last_ok_sync_run_id: str | None = None
    read_at: datetime | None = None


@dataclass
class LiveSnapshot:
    grants: list[GrantRow]
    members: list[MemberRow]
    groups_read: set[str]
    enterprise_principals: dict[str, str]
    unreadable_base_ids: set[str] = field(default_factory=set)
    share_unreadable_base_ids: set[str] = field(default_factory=set)
    stats: dict[str, Any] = field(default_factory=dict)
    read_started_at: datetime | None = None
    read_finished_at: datetime | None = None


def live_snapshot_from_collected(collected: CollectedAirtablePermissions) -> LiveSnapshot:
    stats = collected.stats
    return LiveSnapshot(
        grants=[grant_row_from_permission(g) for g in collected.grants.values()],
        members=[_member_row_from_membership(m) for m in collected.memberships],
        groups_read=set(collected.groups_read),
        enterprise_principals=dict(collected.enterprise_principals),
        unreadable_base_ids={u["base_id"] for u in stats.get("unreadable_bases") or []},  # type: ignore[union-attr]
        share_unreadable_base_ids={u["base_id"] for u in stats.get("share_unreadable_bases") or []},  # type: ignore[union-attr]
        stats={k: v for k, v in stats.items() if isinstance(v, (int, float, str))},
    )


def _member_row_from_membership(m: GroupMembership) -> MemberRow:
    return MemberRow(group_id=m.group_id, member_id=m.member_id, member_email=m.member_email, group_name=m.group_name)


def read_live_snapshot(
    client: Any,
    account_id: str,
    *,
    workspace_ids: Iterable[str] | None = None,
    secrets: Iterable[str] = (),
    max_workers: int | None = None,
) -> LiveSnapshot:
    """Read live access with the sync's GET-only Enterprise walk; writes nothing anywhere."""
    started = datetime.now(timezone.utc)
    collected = collect_airtable_permissions(
        client, account_id, workspace_ids=workspace_ids, secrets=secrets, max_workers=max_workers,
    )
    snap = live_snapshot_from_collected(collected)
    snap.read_started_at = started
    snap.read_finished_at = datetime.now(timezone.utc)
    return snap


def read_warehouse_snapshot(conn: Any, *, scope_org_ids: Iterable[str] | None = None) -> WarehouseSnapshot:
    """Everything the comparison needs from ``ops.permission_*``, in one READ ONLY, REPEATABLE READ transaction."""
    scope = sorted(set(scope_org_ids or []))
    scope_sql = " AND org_id = ANY(%s)" if scope else ""
    eff_scope_sql = " AND e.org_id = ANY(%s)" if scope else ""
    scope_params: tuple[Any, ...] = (scope,) if scope else ()
    conn.rollback()  # start a fresh transaction for SET TRANSACTION
    try:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            cur.execute("SELECT NOW()")
            read_at = cur.fetchone()[0]
            cur.execute(
                f"""
                SELECT principal_email, resource_type, resource_id, role, grant_source, org_id, resource_name,
                       COALESCE(details->>'base_id', CASE WHEN resource_type = %s THEN resource_id END)
                FROM {GRANTS_TABLE} WHERE source_system = %s{scope_sql}
                """,
                (RESOURCE_BASE, SOURCE_SYSTEM_AIRTABLE, *scope_params),
            )
            grants = [GrantRow(*row) for row in cur.fetchall()]
            cur.execute(
                f"""
                SELECT group_id, member_id, member_email, group_name FROM {GROUP_MEMBERS_TABLE}
                WHERE source_system = %s AND valid_to IS NULL
                """,
                (SOURCE_SYSTEM_AIRTABLE,),
            )
            members = [MemberRow(*row) for row in cur.fetchall()]
            # The consumers' view itself, so a broken view definition shows up too.
            cur.execute(
                f"""
                SELECT e.principal_email, e.resource_type, e.resource_id, e.role, e.grant_source, e.via_group_id,
                       e.org_id, e.resource_name,
                       COALESCE(g.details->>'base_id', CASE WHEN e.resource_type = %s THEN e.resource_id END)
                FROM {EFFECTIVE_GRANTS_VIEW} e
                LEFT JOIN {GRANTS_TABLE} g
                  ON g.source_system = e.source_system AND g.resource_type = e.resource_type
                 AND g.resource_id = e.resource_id
                 AND g.principal_email = CASE WHEN e.via_group_id IS NULL THEN e.principal_email
                                              ELSE %s || e.via_group_id END
                WHERE e.source_system = %s{eff_scope_sql}
                """,
                (RESOURCE_BASE, GROUP_PRINCIPAL_PREFIX, SOURCE_SYSTEM_AIRTABLE, *scope_params),
            )
            effective = [EffectiveRow(*row) for row in cur.fetchall()]
            cur.execute(
                f"""
                SELECT DISTINCT h.principal_email, h.resource_type, h.resource_id FROM {HISTORY_TABLE} h
                WHERE h.source_system = %s AND h.valid_to IS NOT NULL
                """,
                (SOURCE_SYSTEM_AIRTABLE,),
            )
            closed = {(r[0], r[1], r[2]) for r in cur.fetchall()}
            cur.execute(
                f"""
                SELECT sync_run_id::text, started_at, finished_at FROM {RUNS_TABLE}
                WHERE source_system = %s AND status = 'ok' AND org_scope IS NULL
                ORDER BY started_at DESC LIMIT 1
                """,
                (SOURCE_SYSTEM_AIRTABLE,),
            )
            last = cur.fetchone()
    finally:
        conn.rollback()  # read-only: nothing to commit
    return WarehouseSnapshot(
        grants=grants, members=members, effective=effective, closed_grant_keys=closed,
        last_ok_sync_run_id=last[0] if last else None,
        last_ok_sync_started_at=last[1] if last else None,
        last_ok_sync_finished_at=last[2] if last else None,
        read_at=read_at,
    )


# --- Comparison -------------------------------------------------------------------------------

@dataclass(frozen=True)
class Finding:
    level: str
    kind: str
    principal: str
    principal_class: str
    resource_type: str
    resource_id: str
    resource_name: str | None = None
    org_id: str | None = None
    group_id: str | None = None
    live_role: str | None = None
    warehouse_role: str | None = None
    live_path: str | None = None
    warehouse_path: str | None = None

    @property
    def severity(self) -> str:
        return "error" if self.kind in FAILING_KINDS else "info"

    @property
    def finding_key(self) -> str:
        return "|".join((self.level, self.kind, self.principal, self.resource_type, self.resource_id))

    def redacted(self) -> dict[str, Any]:
        """For logs and Dagster metadata: no email, ids truncated."""
        return {
            "level": self.level, "kind": self.kind, "principal_class": self.principal_class,
            "resource_type": self.resource_type, "resource_id": _truncate_id(self.resource_id),
            "live_role": self.live_role, "warehouse_role": self.warehouse_role,
            "live_path": _redact_path(self.live_path), "warehouse_path": _redact_path(self.warehouse_path),
        }


def _truncate_id(value: str | None) -> str | None:
    if not value:
        return value
    return value[:6] + "…" if len(value) > 6 else value


def _redact_path(path: str | None) -> str | None:
    if not path:
        return path
    return ",".join(
        f"group:{_truncate_id(p[len('group:'):])}" if p.startswith("group:") else p for p in path.split(",")
    )


@dataclass
class AuditComparison:
    findings: list[Finding]
    compared: dict[str, dict[str, int]]
    not_compared: dict[str, int]

    def counts(self) -> dict[str, dict[str, int]]:
        out: dict[str, dict[str, int]] = {level: {} for level in LEVELS}
        for f in self.findings:
            out[f.level][f.kind] = out[f.level].get(f.kind, 0) + 1
        return out

    @property
    def failing(self) -> list[Finding]:
        return [f for f in self.findings if f.kind in FAILING_KINDS]


def _excluded(resource_type: str, base_id: str | None, live: LiveSnapshot) -> bool:
    if base_id and base_id in live.unreadable_base_ids:
        return True
    return resource_type == RESOURCE_SHARE_LINK and bool(base_id) and base_id in live.share_unreadable_base_ids


def _best_role(roles: Iterable[str]) -> str:
    return max(roles, key=lambda r: (role_rank(r), r))


def compare_snapshots(live: LiveSnapshot, warehouse: WarehouseSnapshot) -> AuditComparison:
    """Pure comparison of two snapshots (already limited to the same workspace scope)."""
    findings: list[Finding] = []
    compared: dict[str, dict[str, int]] = {}
    not_compared = {"grant_rows": 0, "group_memberships": 0, "effective_rows": 0}
    ent = live.enterprise_principals

    # Grant level.
    live_grants: dict[tuple[str, str, str], GrantRow] = {}
    for g in live.grants:
        if _excluded(g.resource_type, g.base_id, live):
            not_compared["grant_rows"] += 1
        else:
            live_grants[g.key] = g
    wh_grants: dict[tuple[str, str, str], GrantRow] = {}
    for g in warehouse.grants:
        if _excluded(g.resource_type, g.base_id, live):
            not_compared["grant_rows"] += 1
        else:
            wh_grants[g.key] = g
    matched = 0
    for key in sorted(live_grants.keys() | wh_grants.keys()):
        lg, wg = live_grants.get(key), wh_grants.get(key)
        ref = lg or wg
        assert ref is not None
        base = dict(
            level=LEVEL_GRANT, principal=ref.principal,
            principal_class=classify_principal(ref.principal, ent, ref.grant_source),
            resource_type=ref.resource_type, resource_id=ref.resource_id,
            resource_name=ref.resource_name, org_id=ref.org_id,
            group_id=ref.principal[len(GROUP_PRINCIPAL_PREFIX):] if ref.principal.startswith(GROUP_PRINCIPAL_PREFIX) else None,
            live_role=lg.role if lg else None, warehouse_role=wg.role if wg else None,
            live_path=access_path(lg.resource_type, lg.grant_source) if lg else None,
            warehouse_path=access_path(wg.resource_type, wg.grant_source) if wg else None,
        )
        if lg and wg:
            if lg.role != wg.role:
                findings.append(Finding(kind=KIND_ROLE, **base))
            elif base["live_path"] != base["warehouse_path"]:
                findings.append(Finding(kind=KIND_PATH, **base))
            else:
                matched += 1
        elif lg:
            kind = KIND_REVOKED_IN_WAREHOUSE if key in warehouse.closed_grant_keys else KIND_MISSING
            findings.append(Finding(kind=kind, **base))
        else:
            findings.append(Finding(kind=KIND_REVOKED_LIVE, **base))
    compared[LEVEL_GRANT] = {"live": len(live_grants), "warehouse": len(wh_grants), "matched": matched}

    # Group memberships, for groups read live (the sync leaves the others untouched).
    live_members = {(m.group_id, m.member_id): m for m in live.members if m.group_id in live.groups_read}
    wh_members: dict[tuple[str, str], MemberRow] = {}
    for m in warehouse.members:
        if m.group_id in live.groups_read:
            wh_members[(m.group_id, m.member_id)] = m
        else:
            not_compared["group_memberships"] += 1
    matched = 0
    for key in sorted(live_members.keys() | wh_members.keys()):
        lm, wm = live_members.get(key), wh_members.get(key)
        ref = lm or wm
        assert ref is not None
        principal = ref.member_email or f"{USER_ID_PREFIX}{ref.member_id}"
        base = dict(
            level=LEVEL_MEMBERSHIP, principal=principal,
            principal_class=ent.get(f"{USER_ID_PREFIX}{ref.member_id}") or classify_principal(principal, ent),
            resource_type="group", resource_id=ref.group_id, resource_name=ref.group_name, group_id=ref.group_id,
        )
        if lm and wm:
            if (lm.member_email or None) != (wm.member_email or None):
                findings.append(Finding(kind=KIND_MEMBER_EMAIL, **base))
            else:
                matched += 1
        elif lm:
            findings.append(Finding(kind=KIND_MISSING, **base))
        else:
            findings.append(Finding(kind=KIND_REVOKED_LIVE, **base))
    compared[LEVEL_MEMBERSHIP] = {"live": len(live_members), "warehouse": len(wh_members), "matched": matched}

    # Effective access: highest role and the set of paths per (principal, resource).
    live_eff = expand_effective(live_grants.values(), live_members.values())

    def aggregate(rows: Iterable[EffectiveRow], count_excluded: bool) -> dict[tuple[str, str, str], dict[str, Any]]:
        out: dict[tuple[str, str, str], dict[str, Any]] = {}
        for r in rows:
            if _excluded(r.resource_type, r.base_id, live) or (r.via_group_id and r.via_group_id not in live.groups_read):
                if count_excluded:
                    not_compared["effective_rows"] += 1
                continue
            entry = out.setdefault((r.principal, r.resource_type, r.resource_id), {
                "roles": [], "paths": set(), "org_id": r.org_id, "name": r.resource_name,
            })
            entry["roles"].append(r.role)
            entry["paths"].add(f"group:{r.via_group_id}" if r.via_group_id else access_path(r.resource_type, r.grant_source))
        return out

    live_agg = aggregate(live_eff, count_excluded=False)
    wh_agg = aggregate(warehouse.effective, count_excluded=True)
    matched = 0
    for key in sorted(live_agg.keys() | wh_agg.keys()):
        le, we = live_agg.get(key), wh_agg.get(key)
        ref = le or we
        assert ref is not None
        principal, rtype, rid = key
        lrole = _best_role(le["roles"]) if le else None
        wrole = _best_role(we["roles"]) if we else None
        base = dict(
            level=LEVEL_EFFECTIVE, principal=principal, principal_class=classify_principal(principal, ent),
            resource_type=rtype, resource_id=rid, resource_name=ref["name"], org_id=ref["org_id"],
            live_role=lrole, warehouse_role=wrole,
            live_path=",".join(sorted(le["paths"])) if le else None,
            warehouse_path=",".join(sorted(we["paths"])) if we else None,
        )
        if le and we:
            if lrole != wrole:
                findings.append(Finding(kind=KIND_ROLE, **base))
            elif base["live_path"] != base["warehouse_path"]:
                findings.append(Finding(kind=KIND_PATH, **base))
            else:
                matched += 1
        elif le:
            findings.append(Finding(kind=KIND_MISSING, **base))
        else:
            findings.append(Finding(kind=KIND_REVOKED_LIVE, **base))
    compared[LEVEL_EFFECTIVE] = {"live": len(live_agg), "warehouse": len(wh_agg), "matched": matched}

    return AuditComparison(findings=findings, compared=compared, not_compared=not_compared)


# --- Audit tables (the only writes) ---------------------------------------------------------------

def ensure_audit_schema(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            CREATE SCHEMA IF NOT EXISTS ops;
            CREATE TABLE IF NOT EXISTS {AUDIT_RUNS_TABLE} (
                audit_run_id UUID PRIMARY KEY,
                started_at TIMESTAMPTZ NOT NULL,
                finished_at TIMESTAMPTZ NOT NULL,
                status TEXT NOT NULL,
                org_scope TEXT,
                live_read_started_at TIMESTAMPTZ,
                live_read_finished_at TIMESTAMPTZ,
                warehouse_read_at TIMESTAMPTZ,
                warehouse_last_sync_run_id UUID,
                warehouse_last_sync_started_at TIMESTAMPTZ,
                discrepancies INTEGER NOT NULL DEFAULT 0,
                failing_discrepancies INTEGER NOT NULL DEFAULT 0,
                persistent_discrepancies INTEGER NOT NULL DEFAULT 0,
                findings_stored INTEGER NOT NULL DEFAULT 0,
                stats JSONB,
                error TEXT
            );
            CREATE INDEX IF NOT EXISTS airtable_permission_audit_runs_started_idx
                ON {AUDIT_RUNS_TABLE} (started_at DESC);
            CREATE TABLE IF NOT EXISTS {AUDIT_FINDINGS_TABLE} (
                audit_run_id UUID NOT NULL REFERENCES {AUDIT_RUNS_TABLE} (audit_run_id) ON DELETE CASCADE,
                finding_key TEXT NOT NULL,
                level TEXT NOT NULL,
                kind TEXT NOT NULL,
                severity TEXT NOT NULL,
                principal_email TEXT NOT NULL,
                principal_class TEXT NOT NULL,
                resource_type TEXT NOT NULL,
                resource_id TEXT NOT NULL,
                resource_name TEXT,
                org_id TEXT,
                group_id TEXT,
                live_role TEXT,
                warehouse_role TEXT,
                live_path TEXT,
                warehouse_path TEXT,
                first_seen_at TIMESTAMPTZ NOT NULL,
                persistent BOOLEAN NOT NULL,
                PRIMARY KEY (audit_run_id, finding_key)
            );
            CREATE INDEX IF NOT EXISTS airtable_permission_audit_findings_key_idx
                ON {AUDIT_FINDINGS_TABLE} (finding_key);
            """
        )
    conn.commit()


def _previous_first_seen(cur: Any, org_scope: str | None) -> dict[str, datetime]:
    """``finding_key → first_seen_at`` from the latest finished audit of the same scope."""
    cur.execute(
        f"""
        SELECT audit_run_id FROM {AUDIT_RUNS_TABLE}
        WHERE status = 'ok' AND org_scope IS NOT DISTINCT FROM %s
        ORDER BY started_at DESC LIMIT 1
        """,
        (org_scope,),
    )
    row = cur.fetchone()
    if not row:
        return {}
    cur.execute(f"SELECT finding_key, first_seen_at FROM {AUDIT_FINDINGS_TABLE} WHERE audit_run_id = %s", (row[0],))
    return {k: v for k, v in cur.fetchall()}


def is_persistent(
    first_seen_at: datetime,
    last_ok_sync_started_at: datetime | None,
    observed_at: datetime | None = None,
    *,
    persistent_after: timedelta = PERSISTENT_AFTER,
) -> bool:
    """Still there after a successful sync started since it was first seen, or seen for ``persistent_after``.

    The age rule covers a sync that keeps failing or being skipped: with no successful
    sync, the first rule never fires.
    """
    if last_ok_sync_started_at is not None and last_ok_sync_started_at >= first_seen_at:
        return True
    return observed_at is not None and observed_at - first_seen_at >= persistent_after


# --- Run ---------------------------------------------------------------------------------------------

@dataclass
class AuditReport:
    audit_run_id: str
    status: str
    org_scope: str | None = None
    compared: dict[str, dict[str, int]] = field(default_factory=dict)
    not_compared: dict[str, int] = field(default_factory=dict)
    counts: dict[str, dict[str, int]] = field(default_factory=dict)
    discrepancies: int = 0
    failing_discrepancies: int = 0
    persistent_discrepancies: int = 0
    persistent_by_kind: dict[str, int] = field(default_factory=dict)
    findings_stored: int = 0
    findings_not_stored: int = 0
    by_principal_class: dict[str, int] = field(default_factory=dict)
    examples: list[dict[str, Any]] = field(default_factory=list)
    live_stats: dict[str, Any] = field(default_factory=dict)
    warehouse_last_sync_started_at: str | None = None
    duration_ms: int = 0
    live_read_ms: int = 0
    warehouse_read_ms: int = 0
    dry_run: bool = False
    error: str | None = None
    findings: list[Finding] = field(default_factory=list, repr=False)

    def as_dict(self) -> dict[str, Any]:
        return {k: v for k, v in self.__dict__.items() if k != "findings"}


def run_permission_audit(
    client: Any,
    conn: Any,
    account_id: str,
    *,
    workspace_ids: Iterable[str] | None = None,
    dry_run: bool = False,
    take_lock: bool = True,
    secrets: Iterable[str] = (),
    max_workers: int | None = None,
    max_stored_findings: int = MAX_STORED_FINDINGS,
) -> AuditReport:
    """Compare live Airtable access with ``ops.permission_*``; record the result unless ``dry_run``.

    Never changes Airtable access and never writes ``ops.permission_*``. With
    ``take_lock`` the run holds the ``permission_sync:airtable`` advisory lock and
    returns ``skipped_locked`` (reading nothing) if the sync holds it.
    """
    secret_list = tuple(s for s in secrets if s)
    scope = sorted(set(workspace_ids or []))
    org_scope = ",".join(scope) or None
    run_id = str(uuid.uuid4())
    started_mono = time.monotonic()
    started_at = datetime.now(timezone.utc)
    report = AuditReport(audit_run_id=run_id, status="running", org_scope=org_scope, dry_run=dry_run)

    if take_lock and not try_permission_run_lock(conn, AUDIT_LOCK_SOURCE):
        report.status = "skipped_locked"
        report.duration_ms = int((time.monotonic() - started_mono) * 1000)
        return report
    try:
        t0 = time.monotonic()
        live = read_live_snapshot(client, account_id, workspace_ids=scope, secrets=secret_list, max_workers=max_workers)
        report.live_read_ms = int((time.monotonic() - t0) * 1000)
        t0 = time.monotonic()
        warehouse = read_warehouse_snapshot(conn, scope_org_ids=scope)
        report.warehouse_read_ms = int((time.monotonic() - t0) * 1000)
        comparison = compare_snapshots(live, warehouse)
        _fill_report(report, live, warehouse, comparison)
        if dry_run:
            # No first-seen history without stored runs: nothing is persistent yet.
            report.findings = list(comparison.findings)
        else:
            _record(conn, report, comparison, live, warehouse, started_at, max_stored_findings)
        report.status = "ok"
    except BaseException as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        report.status = "error" if isinstance(exc, Exception) else "cancelled"
        report.error = redact_secrets(f"{type(exc).__name__}: {exc}", secret_list, max_chars=500)
        report.duration_ms = int((time.monotonic() - started_mono) * 1000)
        if not dry_run:
            try:
                _record_failure(conn, report, started_at)
            except Exception as rec_exc:  # never mask the original failure
                logger.warning("Could not record failed permission audit %s: %s", run_id, type(rec_exc).__name__)
        raise
    finally:
        if take_lock:
            try:
                release_permission_run_lock(conn, AUDIT_LOCK_SOURCE)
            except Exception as exc:  # a dead connection drops the lock with the session anyway
                logger.warning("Could not release the permission_sync:airtable lock: %s", type(exc).__name__)
    report.duration_ms = int((time.monotonic() - started_mono) * 1000)
    if report.persistent_discrepancies:
        logger.warning(json.dumps({
            "event": "airtable_permission_audit_discrepancies",
            "audit_run_id": run_id,
            "persistent_discrepancies": report.persistent_discrepancies,
            "persistent_by_kind": report.persistent_by_kind,
            "table": AUDIT_FINDINGS_TABLE,
        }, sort_keys=True))
    return report


def _fill_report(report: AuditReport, live: LiveSnapshot, warehouse: WarehouseSnapshot,
                 comparison: AuditComparison) -> None:
    report.compared = comparison.compared
    report.not_compared = comparison.not_compared
    report.counts = comparison.counts()
    report.discrepancies = len(comparison.findings)
    report.failing_discrepancies = len(comparison.failing)
    by_class: dict[str, int] = {}
    for f in comparison.failing:
        by_class[f.principal_class] = by_class.get(f.principal_class, 0) + 1
    report.by_principal_class = by_class
    report.examples = [f.redacted() for f in comparison.failing[:10]]
    report.live_stats = dict(live.stats)
    report.warehouse_last_sync_started_at = (
        warehouse.last_ok_sync_started_at.isoformat() if warehouse.last_ok_sync_started_at else None
    )


def _record(conn: Any, report: AuditReport, comparison: AuditComparison, live: LiveSnapshot,
            warehouse: WarehouseSnapshot, started_at: datetime, max_stored: int) -> None:
    from psycopg2.extras import execute_values

    ensure_audit_schema(conn)
    observed = live.read_finished_at or datetime.now(timezone.utc)
    with conn.cursor() as cur:
        previous = _previous_first_seen(cur, report.org_scope)
        rows = []
        persistent_by_kind: dict[str, int] = {}
        for f in comparison.findings:
            first_seen = previous.get(f.finding_key, observed)
            persistent = f.kind in FAILING_KINDS and is_persistent(
                first_seen, warehouse.last_ok_sync_started_at, observed,
            )
            if persistent:
                persistent_by_kind[f.kind] = persistent_by_kind.get(f.kind, 0) + 1
            rows.append((
                report.audit_run_id, f.finding_key, f.level, f.kind, f.severity, f.principal, f.principal_class,
                f.resource_type, f.resource_id, f.resource_name, f.org_id, f.group_id, f.live_role,
                f.warehouse_role, f.live_path, f.warehouse_path, first_seen, persistent,
            ))
        # Persistent findings first, so a capped run always stores the ones that matter.
        rows.sort(key=lambda r: (not r[17], r[4] != "error", r[1]))
        stored, dropped = rows[:max_stored], rows[max_stored:]
        report.persistent_by_kind = persistent_by_kind
        report.persistent_discrepancies = sum(persistent_by_kind.values())
        report.findings_stored = len(stored)
        report.findings_not_stored = len(dropped)
        if dropped:
            logger.warning(json.dumps({
                "event": "airtable_permission_audit_findings_capped",
                "stored": len(stored), "not_stored": len(dropped),
            }, sort_keys=True))
        stats = {k: v for k, v in report.as_dict().items() if k in (
            "compared", "not_compared", "counts", "by_principal_class", "live_stats",
            "findings_not_stored", "live_read_ms", "warehouse_read_ms", "persistent_by_kind",
        )}
        cur.execute(
            f"""
            INSERT INTO {AUDIT_RUNS_TABLE} (
                audit_run_id, started_at, finished_at, status, org_scope, live_read_started_at,
                live_read_finished_at, warehouse_read_at, warehouse_last_sync_run_id,
                warehouse_last_sync_started_at, discrepancies, failing_discrepancies,
                persistent_discrepancies, findings_stored, stats
            ) VALUES (%s, %s, NOW(), 'ok', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
            """,
            (
                report.audit_run_id, started_at, report.org_scope, live.read_started_at, live.read_finished_at,
                warehouse.read_at, warehouse.last_ok_sync_run_id, warehouse.last_ok_sync_started_at,
                report.discrepancies, report.failing_discrepancies, report.persistent_discrepancies,
                report.findings_stored, json.dumps(stats, sort_keys=True, default=str),
            ),
        )
        if stored:
            execute_values(
                cur,
                f"""
                INSERT INTO {AUDIT_FINDINGS_TABLE} (
                    audit_run_id, finding_key, level, kind, severity, principal_email, principal_class,
                    resource_type, resource_id, resource_name, org_id, group_id, live_role, warehouse_role,
                    live_path, warehouse_path, first_seen_at, persistent
                ) VALUES %s
                """,
                stored,
                page_size=1000,
            )
        cur.execute(
            f"DELETE FROM {AUDIT_RUNS_TABLE} WHERE started_at < NOW() - make_interval(days => %s)",
            (RETENTION_DAYS,),
        )
    conn.commit()
    report.findings = list(comparison.findings)


def _record_failure(conn: Any, report: AuditReport, started_at: datetime) -> None:
    ensure_audit_schema(conn)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO {AUDIT_RUNS_TABLE} (audit_run_id, started_at, finished_at, status, org_scope, error)
            VALUES (%s, %s, NOW(), %s, %s, %s)
            """,
            (report.audit_run_id, started_at, report.status, report.org_scope, report.error),
        )
    conn.commit()
