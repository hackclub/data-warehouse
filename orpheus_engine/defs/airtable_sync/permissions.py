"""Airtable Enterprise access → ``ops.permission_*`` (``source_system = 'airtable'``).

Sources, all read with ``AIRTABLE_ENTERPRISE_PAT``:

* ``GET /v0/meta/enterpriseAccounts/{id}`` — workspace, user and group ids;
* ``GET …/users?id=…&include=collaborations`` (batched) — each user's workspace,
  base and interface collaborations;
* ``GET /v0/meta/workspaces/{id}`` — workspace collaborators (people and groups),
  invite links and the workspace's base ids;
* ``GET /v0/meta/bases/{id}`` with collaborators, invite links and interfaces —
  catches external guests who are not Enterprise users;
* ``GET /v0/meta/bases/{id}/shares`` — enabled share links, recorded as
  ``resource_type='share_link'`` for ``principal_email='public:share_link'``. A
  share id is a bearer URL, so the row's id is a one-way hash (``share:<16 hex>``);
  the raw ``shr…`` id is never stored;
* ``GET /v0/meta/groups/{id}`` — group members into ``ops.permission_group_members``.
  A ``403`` (the token lacks ``enterprise.groups:read``) logs a structured warning
  and the run completes; that group's memberships are left untouched.

A group's access is one grant for ``group:<groupId>``; members reach it through
``ops.permission_effective_grants``, so membership edits never churn grants.
Workspace access cascades to every base in the workspace; a base-only
collaborator or invite link listed on a workspace (``baseCollaborators``,
``baseInviteLinks``, each with a ``baseId``) grants that one base only. Each
``(principal, resource)`` keeps its highest role (``owner > create > edit >
comment > read``); every contributing path is listed in ``details.sources``.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

from orpheus_engine.permission_grants import (
    GRANTS_TABLE,
    GROUP_PRINCIPAL_PREFIX,
    GroupMembership,
    PermissionGrant,
    PermissionSyncReport,
    apply_permission_snapshot,
    canonical_details,
    ensure_permission_schema,
    finish_permission_run,
    normalize_email,
    start_permission_run,
)

from .client import AirtableApiError
from .redaction import redact_secrets

logger = logging.getLogger(__name__)

SOURCE_SYSTEM_AIRTABLE = "airtable"

RESOURCE_ENTERPRISE = "enterprise_account"
RESOURCE_WORKSPACE = "workspace"
RESOURCE_BASE = "base"
RESOURCE_INTERFACE = "interface"
RESOURCE_SHARE_LINK = "share_link"

PUBLIC_SHARE_PRINCIPAL = "public:share_link"
INVITE_LINK_PREFIX = "invite_link:"
USER_ID_PREFIX = "user:"

ROLE_PRECEDENCE: dict[str, int] = {
    "owner": 5, "create": 4, "edit": 3, "comment": 2, "read": 1,
    # Enterprise-account roles (only ever compared with each other).
    "super_admin": 3, "admin": 2, "member": 1,
}
GRANT_SOURCE_PRECEDENCE: dict[str, int] = {
    "enterprise_admin": 6,
    "base_collaborator": 5,
    "interface_collaborator": 5,
    "workspace_collaborator": 4,
    "group_base_collaborator": 3,
    "group_interface_collaborator": 3,
    "group_workspace_collaborator": 2,
    "share_link": 1,
    "invite_link": 1,
    "pending_invite": 0,
    "enterprise_member": 0,
}
_INACTIVE_USER_STATES = frozenset({"deactivated", "deleted", "inactive", "suspended"})
# Airtable's documented share types; every share link is read access.
_SHARE_ROLES = {"base": "read", "view": "read", "blockInstallation": "read"}


def role_rank(role: str) -> int:
    return ROLE_PRECEDENCE.get((role or "").lower(), 0)


@dataclass
class CollectedAirtablePermissions:
    grants: dict[tuple[str, str, str], PermissionGrant]
    memberships: list[GroupMembership]
    groups_read: list[str]
    preserve_resources: set[tuple[str, str]] = field(default_factory=set)
    stats: dict[str, int] = field(default_factory=dict)


class _Builder:
    def __init__(self, account_id: str):
        self.account_id = account_id
        self.best: dict[tuple[str, str, str], dict[str, Any]] = {}

    def add(
        self,
        *,
        principal: str,
        external_id: str | None,
        resource_type: str,
        resource_id: str,
        resource_name: str | None,
        org_id: str | None,
        role: str | None,
        source: str,
        extra: Mapping[str, Any] | None = None,
    ) -> None:
        role = (role or "").lower()
        if not principal or not resource_id or not role or role == "none":
            return
        key = (principal, resource_type, resource_id)
        rank = (role_rank(role), GRANT_SOURCE_PRECEDENCE.get(source, 0))
        entry = self.best.get(key)
        if entry is None:
            entry = {"rank": (-1, -1), "sources": set(), "extra": {}, "name": None, "org_id": None, "ext": None}
            self.best[key] = entry
        entry["sources"].add(f"{source}:{role}")
        if extra:
            entry["extra"].update({k: v for k, v in extra.items() if v is not None})
        entry["name"] = entry["name"] or resource_name
        entry["org_id"] = entry["org_id"] or org_id
        entry["ext"] = entry["ext"] or external_id
        if rank > entry["rank"]:
            entry["rank"] = rank
            entry["role"] = role
            entry["source"] = source

    def grants(self) -> dict[tuple[str, str, str], PermissionGrant]:
        out = {}
        for (principal, rtype, rid), e in self.best.items():
            details = {"sources": sorted(e["sources"]), **e["extra"]}
            out[(principal, rtype, rid)] = PermissionGrant(
                source_system=SOURCE_SYSTEM_AIRTABLE,
                principal_email=principal,
                principal_external_id=e["ext"],
                resource_type=rtype,
                resource_id=rid,
                resource_name=e["name"],
                target_schema=None,
                org_id=e["org_id"],
                org_slug=None,
                project_slug=None,
                role=e["role"],
                grant_source=e["source"],
                details_json=canonical_details(details),
            )
        return out


def _user_principal(email: Any, user_id: Any) -> str:
    e = normalize_email(email)
    if e:
        return e
    return f"{USER_ID_PREFIX}{user_id}" if user_id else ""


def share_link_resource_id(share_id: str) -> str:
    """One-way, deterministic id for a public share link.

    A ``shr…`` id is a bearer capability (``airtable.com/shr…`` opens the share),
    and ``ops`` is readable by ``pg_read_all_data``, so the raw id is never stored.
    """
    return "share:" + hashlib.sha256(share_id.encode("utf-8")).hexdigest()[:16]


# Where a collaborator or invite link applies, relative to the object it is listed on:
SCOPE_DIRECT = "direct"        # the object itself (a flat list, e.g. on an interface)
SCOPE_WORKSPACE = "workspace"  # the workspace (cascades to its bases)
SCOPE_BASE = "base"            # one base, named by the entry's own ``baseId`` on a workspace

_SCOPED_COLLAB_KEYS = {"workspaceCollaborators": SCOPE_WORKSPACE, "baseCollaborators": SCOPE_BASE}
_SCOPED_INVITE_KEYS = {"workspaceInviteLinks": SCOPE_WORKSPACE, "baseInviteLinks": SCOPE_BASE}


def _scoped_entries(value: Any, scoped_keys: Mapping[str, str]) -> Iterable[tuple[str, dict[str, Any]]]:
    """``(scope, entry)`` from a flat list (direct) or a ``{workspace…, base…}`` mapping."""
    if isinstance(value, list):
        for entry in value:
            if isinstance(entry, Mapping):
                yield SCOPE_DIRECT, dict(entry)
    elif isinstance(value, Mapping):
        for key, scope in scoped_keys.items():
            for entry in value.get(key) or []:
                if isinstance(entry, Mapping):
                    yield scope, dict(entry)


def iter_collaborators(obj: Mapping[str, Any]) -> Iterable[tuple[str, str, dict[str, Any]]]:
    """Yield ``(kind, scope, entry)`` for every collaborator on a workspace, base or interface.

    ``kind`` is ``individual`` or ``group``. Reads the current top-level
    ``individualCollaborators`` / ``groupCollaborators`` (a ``{workspaceCollaborators,
    baseCollaborators}`` mapping on workspaces and bases, a flat list on interfaces).
    Falls back to the deprecated ``collaborators`` key (individuals only) only when
    neither current key is present.
    """
    if not isinstance(obj, Mapping):
        return
    if "individualCollaborators" in obj or "groupCollaborators" in obj:
        for kind, key in (("individual", "individualCollaborators"), ("group", "groupCollaborators")):
            for scope, entry in _scoped_entries(obj.get(key), _SCOPED_COLLAB_KEYS):
                yield kind, scope, entry
        return
    for scope, entry in _scoped_entries(obj.get("collaborators"), _SCOPED_COLLAB_KEYS):
        yield ("group" if entry.get("groupId") else "individual"), scope, entry


def iter_invite_links(obj: Mapping[str, Any]) -> Iterable[tuple[str, dict[str, Any]]]:
    """Yield ``(scope, link)`` from ``inviteLinks`` (a flat list or ``{workspaceInviteLinks, baseInviteLinks}``)."""
    if isinstance(obj, Mapping):
        yield from _scoped_entries(obj.get("inviteLinks"), _SCOPED_INVITE_KEYS)


def _interfaces(base: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    interfaces = base.get("interfaces") or {}
    items = interfaces.values() if isinstance(interfaces, Mapping) else interfaces
    return [i for i in items if isinstance(i, Mapping)]


def resolve_airtable_grants(
    account_id: str,
    account: Mapping[str, Any],
    users: Iterable[Mapping[str, Any]],
    workspaces: Mapping[str, Mapping[str, Any]],
    bases: Mapping[str, Mapping[str, Any]],
    shares: Mapping[str, Iterable[Mapping[str, Any]]],
    groups: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[tuple[str, str, str], PermissionGrant], list[GroupMembership], dict[str, int]]:
    """Pure resolution of fetched Enterprise data into deduplicated grants and group memberships."""
    b = _Builder(account_id)
    stats = {"users_scanned": 0, "users_skipped_inactive": 0, "collaborators_skipped_inactive": 0}
    base_workspace: dict[str, str] = {}
    base_names: dict[str, str | None] = {}
    for ws_id, ws in workspaces.items():
        for base_id in ws.get("baseIds") or []:
            base_workspace[str(base_id)] = ws_id
    for base_id, base in bases.items():
        if base.get("workspaceId"):
            base_workspace.setdefault(base_id, str(base["workspaceId"]))
        base_names[base_id] = base.get("name")
    ws_names = {ws_id: ws.get("name") for ws_id, ws in workspaces.items()}

    def cascade_workspace(principal: str, ext: str | None, ws_id: str, role: str, source: str,
                          extra: Mapping[str, Any] | None = None) -> None:
        b.add(principal=principal, external_id=ext, resource_type=RESOURCE_WORKSPACE, resource_id=ws_id,
              resource_name=ws_names.get(ws_id), org_id=ws_id, role=role, source=source, extra=extra)
        for base_id in workspaces.get(ws_id, {}).get("baseIds") or []:
            b.add(principal=principal, external_id=ext, resource_type=RESOURCE_BASE, resource_id=str(base_id),
                  resource_name=base_names.get(str(base_id)), org_id=ws_id, role=role, source=source, extra=extra)

    # Enterprise users and their own collaborations. Users the Enterprise lists as
    # deactivated are skipped everywhere; external guests (not Enterprise users) are kept.
    inactive_ids: set[str] = set()
    inactive_emails: set[str] = set()
    for user in users:
        stats["users_scanned"] += 1
        state = str(user.get("state") or "").lower()
        if state in _INACTIVE_USER_STATES:
            stats["users_skipped_inactive"] += 1
            if user.get("id"):
                inactive_ids.add(str(user["id"]))
            if normalize_email(user.get("email")):
                inactive_emails.add(normalize_email(user.get("email")))
            continue
        uid = str(user.get("id") or "") or None
        principal = _user_principal(user.get("email"), uid)
        if not principal:
            continue
        if user.get("isSuperAdmin"):
            ent_role, ent_source = "super_admin", "enterprise_admin"
        elif user.get("isAdmin"):
            ent_role, ent_source = "admin", "enterprise_admin"
        else:
            ent_role, ent_source = "member", "enterprise_member"
        b.add(principal=principal, external_id=uid, resource_type=RESOURCE_ENTERPRISE, resource_id=account_id,
              resource_name=None, org_id=account_id, role=ent_role, source=ent_source)
        collabs = user.get("collaborations") or {}
        for wc in collabs.get("workspaceCollaborations") or []:
            ws_id = str(wc.get("workspaceId") or "")
            if ws_id:
                cascade_workspace(principal, uid, ws_id, wc.get("permissionLevel"), "workspace_collaborator")
        for bc in collabs.get("baseCollaborations") or []:
            base_id = str(bc.get("baseId") or "")
            if base_id:
                b.add(principal=principal, external_id=uid, resource_type=RESOURCE_BASE, resource_id=base_id,
                      resource_name=base_names.get(base_id), org_id=base_workspace.get(base_id),
                      role=bc.get("permissionLevel"), source="base_collaborator")
        for ic in collabs.get("interfaceCollaborations") or []:
            iid = str(ic.get("interfaceId") or "")
            base_id = str(ic.get("baseId") or "")
            if iid:
                b.add(principal=principal, external_id=uid, resource_type=RESOURCE_INTERFACE, resource_id=iid,
                      resource_name=None, org_id=base_workspace.get(base_id), role=ic.get("permissionLevel"),
                      source="interface_collaborator", extra={"base_id": base_id or None})

    def add_on_base(principal: str, ext: str | None, base_id: str, role: Any, source: str,
                    extra: Mapping[str, Any] | None = None, fallback_ws: str | None = None) -> None:
        b.add(principal=principal, external_id=ext, resource_type=RESOURCE_BASE, resource_id=base_id,
              resource_name=base_names.get(base_id), org_id=base_workspace.get(base_id) or fallback_ws,
              role=role, source=source, extra=extra)

    def add_collaborators(obj: Mapping[str, Any], rtype: str, rid: str, rname: str | None, ws_id: str | None,
                          extra: Mapping[str, Any] | None = None) -> None:
        for kind, scope, entry in iter_collaborators(obj):
            role = entry.get("permissionLevel")
            if kind == "group":
                gid = str(entry.get("groupId") or "")
                if not gid:
                    continue
                principal, ext = f"{GROUP_PRINCIPAL_PREFIX}{gid}", gid
            else:
                ext = str(entry.get("userId") or "") or None
                if (ext and ext in inactive_ids) or normalize_email(entry.get("email")) in inactive_emails:
                    stats["collaborators_skipped_inactive"] += 1
                    continue
                principal = _user_principal(entry.get("email"), ext)
            via_workspace = scope == SCOPE_WORKSPACE or (rtype == RESOURCE_WORKSPACE and scope == SCOPE_DIRECT)
            if via_workspace:
                source = "group_workspace_collaborator" if kind == "group" else "workspace_collaborator"
            elif rtype == RESOURCE_INTERFACE:
                source = "group_interface_collaborator" if kind == "group" else "interface_collaborator"
            else:
                source = "group_base_collaborator" if kind == "group" else "base_collaborator"

            if rtype == RESOURCE_WORKSPACE:
                if scope == SCOPE_BASE:
                    # A base-only collaborator listed on the workspace: that one base, never the
                    # workspace, never a sibling base. No baseId: nothing safe to grant.
                    base_id = str(entry.get("baseId") or "")
                    if base_id:
                        add_on_base(principal, ext, base_id, role, source, fallback_ws=rid)
                else:
                    cascade_workspace(principal, ext, rid, role, source)
            else:
                b.add(principal=principal, external_id=ext, resource_type=rtype, resource_id=rid,
                      resource_name=rname, org_id=ws_id, role=role, source=source, extra=extra)

    def add_invites(obj: Mapping[str, Any], rtype: str, rid: str, rname: str | None, ws_id: str | None,
                    extra: Mapping[str, Any] | None = None) -> None:
        for scope, link in iter_invite_links(obj):
            invited = normalize_email(link.get("invitedEmail"))
            link_id = str(link.get("id") or "")
            info = {
                **(extra or {}),
                "invite_type": link.get("type"),
                "restricted_to_email_domains": sorted(link.get("restrictedToEmailDomains") or []) or None,
            }
            if invited:
                principal, ext, source = invited, None, "pending_invite"
            elif link_id:
                principal, ext, source = f"{INVITE_LINK_PREFIX}{link_id}", link_id, "invite_link"
            else:
                continue
            role = link.get("permissionLevel")
            if rtype == RESOURCE_WORKSPACE:
                if scope == SCOPE_BASE:
                    base_id = str(link.get("baseId") or "")
                    if base_id:
                        add_on_base(principal, ext, base_id, role, source, extra=info, fallback_ws=rid)
                else:
                    cascade_workspace(principal, ext, rid, role, source, extra=info)
            else:
                b.add(principal=principal, external_id=ext, resource_type=rtype, resource_id=rid, resource_name=rname,
                      org_id=ws_id, role=role, source=source, extra=info)

    for ws_id, ws in workspaces.items():
        add_collaborators(ws, RESOURCE_WORKSPACE, ws_id, ws.get("name"), ws_id)
        add_invites(ws, RESOURCE_WORKSPACE, ws_id, ws.get("name"), ws_id)

    stats["interfaces_scanned"] = 0
    for base_id, base in bases.items():
        ws_id = base_workspace.get(base_id)
        add_collaborators(base, RESOURCE_BASE, base_id, base.get("name"), ws_id)
        add_invites(base, RESOURCE_BASE, base_id, base.get("name"), ws_id)
        for iface in _interfaces(base):
            if not iface.get("id"):
                continue
            stats["interfaces_scanned"] += 1
            iid = str(iface["id"])
            add_collaborators(iface, RESOURCE_INTERFACE, iid, iface.get("name"), ws_id, extra={"base_id": base_id})
            add_invites(iface, RESOURCE_INTERFACE, iid, iface.get("name"), ws_id, extra={"base_id": base_id})

    stats["shares_scanned"] = 0
    stats["shares_enabled"] = 0
    for base_id, base_shares in shares.items():
        ws_id = base_workspace.get(base_id)
        for share in base_shares:
            stats["shares_scanned"] += 1
            share_id = str(share.get("shareId") or share.get("id") or "")
            state = str(share.get("state") or "enabled")
            if not share_id or state.lower() != "enabled":
                continue
            stats["shares_enabled"] += 1
            stype = str(share.get("type") or "view")
            b.add(
                principal=PUBLIC_SHARE_PRINCIPAL, external_id=None, resource_type=RESOURCE_SHARE_LINK,
                resource_id=share_link_resource_id(share_id), resource_name=base_names.get(base_id), org_id=ws_id,
                role=_SHARE_ROLES.get(stype, "read"), source="share_link",
                extra={
                    "base_id": base_id,
                    "share_type": stype,
                    "view_id": share.get("viewId"),
                    "state": state,
                    "is_password_protected": bool(share.get("isPasswordProtected")),
                    "restricted_to_email_domains": sorted(share.get("restrictedToEmailDomains") or []) or None,
                    "restricted_to_enterprise_members": bool(share.get("restrictedToEnterpriseMembers")),
                },
            )

    memberships: list[GroupMembership] = []
    for gid, group in groups.items():
        for m in group.get("members") or []:
            mid = str(m.get("userId") or m.get("id") or "")
            if not mid:
                continue
            memberships.append(GroupMembership(
                source_system=SOURCE_SYSTEM_AIRTABLE,
                group_id=gid,
                group_name=group.get("name"),
                member_id=mid,
                member_email=normalize_email(m.get("email")) or None,
                member_role=(str(m.get("role")).lower() if m.get("role") else None),
            ))
    stats["group_memberships"] = len(memberships)
    return b.grants(), memberships, stats


def _group_ids_seen(account: Mapping[str, Any], workspaces: Mapping[str, Any], bases: Mapping[str, Any]) -> list[str]:
    """``account.groupIds`` plus every group collaborator on a workspace, base or interface."""
    ids = {str(g) for g in account.get("groupIds") or []}
    objects: list[Mapping[str, Any]] = list(workspaces.values()) + list(bases.values())
    for base in bases.values():
        objects.extend(_interfaces(base))
    for obj in objects:
        for kind, _scope, entry in iter_collaborators(obj):
            if kind == "group" and entry.get("groupId"):
                ids.add(str(entry["groupId"]))
    return sorted(ids)


def collect_airtable_permissions(
    client: Any,
    account_id: str,
    *,
    workspace_ids: Iterable[str] | None = None,
    secrets: Iterable[str] = (),
) -> CollectedAirtablePermissions:
    """Fetch everything and resolve it. Any failure that could drop real grants raises.

    A base whose detail cannot be read (other than ``404``, a deleted base) is listed in
    ``preserve_resources`` so its existing grants are kept, not revoked. A base whose
    detail was read but whose ``/shares`` was not keeps its collaborator grants from
    this run and its existing share links (``stats["share_unreadable_bases"]``).
    """
    secret_list = tuple(s for s in secrets if s)
    account = client.get_enterprise_account(account_id)
    scope = set(workspace_ids or [])
    all_ws = [str(w) for w in account.get("workspaceIds") or []]
    if scope:
        missing = sorted(scope - set(all_ws))
        if missing:
            raise ValueError(f"Workspaces not in Enterprise account {account_id}: {missing}")
        all_ws = [w for w in all_ws if w in scope]

    users = client.get_enterprise_users(account_id, [str(u) for u in account.get("userIds") or []])
    workspaces = {ws_id: client.get_workspace(ws_id) for ws_id in all_ws}
    base_ids = sorted({str(b) for ws in workspaces.values() for b in ws.get("baseIds") or []})

    bases: dict[str, dict[str, Any]] = {}
    shares: dict[str, list[dict[str, Any]]] = {}
    unreadable: list[dict[str, Any]] = []
    shares_unreadable: list[dict[str, Any]] = []

    def fatal(exc: AirtableApiError) -> bool:
        return exc.status_code in (401, 429, None) or (exc.status_code or 0) >= 500

    for base_id in base_ids:
        try:
            bases[base_id] = client.get_base_collaborators(base_id)
        except AirtableApiError as exc:
            if exc.status_code == 404:
                continue  # deleted between the workspace read and now
            if fatal(exc):
                raise
            unreadable.append({"base_id": base_id, "status_code": exc.status_code,
                               "error": redact_secrets(exc.message, secret_list, max_chars=200)})
            continue
        try:
            shares[base_id] = client.list_base_shares(base_id)
        except AirtableApiError as exc:
            if fatal(exc):
                raise
            # The base's collaborators were read: keep them; keep its share links as they are.
            shares_unreadable.append({"base_id": base_id, "status_code": exc.status_code,
                                      "error": redact_secrets(exc.message, secret_list, max_chars=200)})

    groups: dict[str, dict[str, Any]] = {}
    forbidden: list[str] = []
    for gid in _group_ids_seen(account, workspaces, bases):
        try:
            groups[gid] = client.get_group(gid)
        except AirtableApiError as exc:
            if exc.status_code == 403:
                forbidden.append(gid)
                continue
            if exc.status_code == 404:
                groups[gid] = {"id": gid, "members": []}  # deleted group: close its memberships
                continue
            raise
    if forbidden:
        logger.warning(json.dumps({
            "event": "airtable_group_read_forbidden",
            "status_code": 403,
            "groups_forbidden": len(forbidden),
            "group_ids": forbidden[:20],
            "effect": "group grants kept as group:<id>; memberships not refreshed",
            "fix": "add the enterprise.groups:read scope to AIRTABLE_ENTERPRISE_PAT",
        }, sort_keys=True))

    grants, memberships, stats = resolve_airtable_grants(account_id, account, users, workspaces, bases, shares, groups)
    if scope:
        grants = {k: g for k, g in grants.items() if g.org_id in scope}
    preserve = {(RESOURCE_BASE, u["base_id"]) for u in unreadable}
    stats.update({
        "workspaces_scanned": len(workspaces),
        "bases_scanned": len(bases),
        "bases_unreadable": len(unreadable),
        "bases_shares_unreadable": len(shares_unreadable),
        "groups_read": len(groups),
        "groups_forbidden": len(forbidden),
    })
    collected = CollectedAirtablePermissions(
        grants=grants, memberships=memberships, groups_read=sorted(groups),
        preserve_resources=preserve, stats=stats,
    )
    collected.stats["unreadable_bases"] = unreadable  # type: ignore[assignment]
    collected.stats["share_unreadable_bases"] = shares_unreadable  # type: ignore[assignment]
    collected.stats["forbidden_group_ids"] = forbidden  # type: ignore[assignment]
    return collected


def _base_child_resources(
    conn: Any, base_ids: list[str], resource_types: Iterable[str] = (RESOURCE_INTERFACE, RESOURCE_SHARE_LINK),
) -> set[tuple[str, str]]:
    """Interfaces and/or share links already granted under bases we could not read this run."""
    if not base_ids:
        return set()
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT DISTINCT resource_type, resource_id FROM {GRANTS_TABLE}
            WHERE source_system = %s AND resource_type = ANY(%s) AND details->>'base_id' = ANY(%s)
            """,
            (SOURCE_SYSTEM_AIRTABLE, list(resource_types), base_ids),
        )
        out = {(r[0], r[1]) for r in cur.fetchall()}
    conn.commit()
    return out


def sync_airtable_permissions(
    client: Any,
    conn: Any,
    account_id: str,
    *,
    workspace_ids: Iterable[str] | None = None,
    allow_empty: bool = False,
    secrets: Iterable[str] = (),
) -> PermissionSyncReport:
    """Collect Airtable grants and apply them atomically; records one ``ops.permission_sync_runs`` row."""
    secret_list = tuple(s for s in secrets if s)
    ensure_permission_schema(conn)
    scope = sorted(set(workspace_ids or []))
    run_id = str(uuid.uuid4())
    started = time.monotonic()
    start_permission_run(conn, run_id, SOURCE_SYSTEM_AIRTABLE, ",".join(scope) or None)
    collected: CollectedAirtablePermissions | None = None
    try:
        collected = collect_airtable_permissions(client, account_id, workspace_ids=scope, secrets=secret_list)
        unreadable_ids = [u["base_id"] for u in collected.stats.get("unreadable_bases", [])]  # type: ignore[union-attr]
        share_ids = [u["base_id"] for u in collected.stats.get("share_unreadable_bases", [])]  # type: ignore[union-attr]
        preserve = (
            collected.preserve_resources
            | _base_child_resources(conn, unreadable_ids)
            | _base_child_resources(conn, share_ids, (RESOURCE_SHARE_LINK,))
        )
        # Grants and group memberships land in one transaction under one lock.
        report = apply_permission_snapshot(
            conn,
            collected.grants.values(),
            source_system=SOURCE_SYSTEM_AIRTABLE,
            scope_org_ids=scope or None,
            sync_run_id=run_id,
            allow_empty=allow_empty,
            preserve_resources=preserve,
            role_rank=role_rank,
            group_memberships=collected.memberships,
            group_ids=collected.groups_read,
        )
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        report = PermissionSyncReport(
            sync_run_id=run_id, status="error",
            error=redact_secrets(f"{type(exc).__name__}: {exc}", secret_list, max_chars=500),
        )
        report.duration_ms = int((time.monotonic() - started) * 1000)
        try:
            finish_permission_run(conn, report)
        except Exception as finish_exc:  # never mask the original failure
            logger.warning("Could not record failed permission sync run %s: %s", run_id, type(finish_exc).__name__)
        raise
    report.duration_ms = int((time.monotonic() - started) * 1000)
    report.stats.update({k: v for k, v in collected.stats.items()})
    s = collected.stats
    finish_permission_run(
        conn,
        report,
        orgs_scanned=int(s.get("workspaces_scanned", 0)),
        members_scanned=int(s.get("users_scanned", 0)),
        projects_scanned=int(s.get("bases_scanned", 0)),
        databases_scanned=int(s.get("interfaces_scanned", 0)),
        stats=report.stats,
    )
    return report
