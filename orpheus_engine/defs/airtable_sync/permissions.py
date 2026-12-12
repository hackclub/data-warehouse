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
  the raw ``shr…`` id is never stored. Needs ``workspacesAndBases.shares:manage``;
  without it ``/shares`` returns ``403``, share links are kept as they are, and the
  run logs a structured ``airtable_share_read_forbidden`` warning naming the scope
  (after ``SHARES_FORBIDDEN_TRIP`` 403s and no success it stops calling ``/shares``);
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

The two per-base reads (about 2,800 requests) run on ``permissions_max_workers``
threads over one thread-safe ``AirtableClient``, whose limiter caps the whole walk at
``permissions_global_rate_per_s``. Each run holds the ``permission_sync:airtable``
advisory lock throughout and closes ``running`` rows left by runs that died.
"""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

from orpheus_engine.permission_grants import (
    GRANTS_TABLE,
    GROUP_PRINCIPAL_PREFIX,
    GroupMembership,
    PermissionGrant,
    PermissionSyncReport,
    ORPHANED_RUN_STATUS,
    apply_permission_snapshot,
    canonical_details,
    close_orphaned_permission_runs,
    ensure_permission_schema,
    finish_permission_run,
    normalize_email,
    release_permission_run_lock,
    start_permission_run,
    try_permission_run_lock,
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
    # ``principal -> 'enterprise_user' | 'deactivated_user'`` for every Enterprise user,
    # by email and by ``user:<id>``; a principal not listed here is an external collaborator.
    enterprise_principals: dict[str, str] = field(default_factory=dict)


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


def enterprise_principal_classes(users: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    """``principal -> 'enterprise_user' | 'deactivated_user'`` (by email and ``user:<id>``)."""
    out: dict[str, str] = {}
    for user in users:
        state = str(user.get("state") or "").lower()
        cls = "deactivated_user" if state in _INACTIVE_USER_STATES else "enterprise_user"
        if user.get("id"):
            out[f"{USER_ID_PREFIX}{user['id']}"] = cls
        email = normalize_email(user.get("email"))
        if email:
            out[email] = cls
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


DEFAULT_MAX_WORKERS = 8
SHARES_SCOPE = "workspacesAndBases.shares:manage"
# This many /shares 403s before any /shares success means the token lacks
# SHARES_SCOPE: stop calling /shares for the rest of the run.
SHARES_FORBIDDEN_TRIP = 25
PROGRESS_EVERY = 250


def _fatal(exc: AirtableApiError) -> bool:
    """Errors that end the run: bad token, rate limits past retries, Airtable outages."""
    return exc.status_code in (401, 429, None) or (exc.status_code or 0) >= 500


class _ShareGate:
    """Thread-safe count of ``/shares`` outcomes; trips after ``SHARES_FORBIDDEN_TRIP`` 403s and no success."""

    def __init__(self, trip_after: int = SHARES_FORBIDDEN_TRIP):
        self.trip_after = trip_after
        self.ok = 0
        self.forbidden = 0
        self.skipped = 0
        self.tripped = False
        self._lock = threading.Lock()

    def should_skip(self) -> bool:
        with self._lock:
            if self.tripped:
                self.skipped += 1
            return self.tripped

    def record_ok(self) -> None:
        with self._lock:
            self.ok += 1

    def record_forbidden(self) -> None:
        with self._lock:
            self.forbidden += 1
            if not self.tripped and self.ok == 0 and self.forbidden >= self.trip_after:
                self.tripped = True


@dataclass
class _BaseRead:
    detail: dict[str, Any] | None = None       # None with no error: the base is gone (404)
    error: dict[str, Any] | None = None        # detail unreadable: preserve the base's grants
    shares: list[dict[str, Any]] | None = None
    shares_error: dict[str, Any] | None = None  # /shares unreadable: keep its share links


def _read_one_base(client: Any, base_id: str, gate: _ShareGate, secrets: tuple[str, ...]) -> _BaseRead:
    def failure(exc: AirtableApiError) -> dict[str, Any]:
        return {"base_id": base_id, "status_code": exc.status_code,
                "error": redact_secrets(exc.message, secrets, max_chars=200)}

    try:
        detail = client.get_base_collaborators(base_id)
    except AirtableApiError as exc:
        if exc.status_code == 404:
            return _BaseRead()
        if _fatal(exc):
            raise
        return _BaseRead(error=failure(exc))
    if gate.should_skip():
        return _BaseRead(detail=detail, shares_error={
            "base_id": base_id, "status_code": 403,
            "error": f"not read: /shares returned 403 for every base so far ({SHARES_SCOPE} missing)",
        })
    try:
        base_shares = client.list_base_shares(base_id)
    except AirtableApiError as exc:
        if _fatal(exc):
            raise
        if exc.status_code == 403:
            gate.record_forbidden()
        return _BaseRead(detail=detail, shares_error=failure(exc))
    gate.record_ok()
    return _BaseRead(detail=detail, shares=base_shares)


def _read_bases(
    client: Any,
    base_ids: list[str],
    *,
    max_workers: int,
    gate: _ShareGate,
    secrets: tuple[str, ...],
) -> dict[str, _BaseRead]:
    """Read each base's detail and ``/shares`` on up to ``max_workers`` threads.

    The client is thread-safe and its limiter (one token-wide bucket plus one bucket per
    base) paces every request, so more workers never means more than the configured
    rate. The first fatal error stops new bases from starting and is raised once the
    reads in flight have returned.
    """
    workers = max(1, min(int(max_workers), len(base_ids) or 1))
    if workers == 1:
        return {base_id: _read_one_base(client, base_id, gate, secrets) for base_id in base_ids}

    stop = threading.Event()

    def task(base_id: str) -> _BaseRead | None:
        if stop.is_set():
            return None
        return _read_one_base(client, base_id, gate, secrets)

    results: dict[str, _BaseRead] = {}
    started = time.monotonic()
    executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="airtable-permissions")
    interrupted = False
    try:
        futures = {executor.submit(task, base_id): base_id for base_id in base_ids}
        first_error: BaseException | None = None
        for future in as_completed(futures):
            try:
                read = future.result()
            except BaseException as exc:  # noqa: BLE001 - re-raised below, after the pool drains
                if first_error is None:
                    first_error = exc
                    stop.set()
                continue
            if read is not None:
                results[futures[future]] = read
                if len(results) % PROGRESS_EVERY == 0:
                    logger.info("Airtable permissions: read %d of %d bases in %.0fs",
                                len(results), len(base_ids), time.monotonic() - started)
        if first_error is not None:
            raise first_error
    except BaseException as exc:
        stop.set()
        # Interrupted (a Dagster cancel, Ctrl-C): don't wait on reads in flight.
        interrupted = not isinstance(exc, Exception)
        raise
    finally:
        executor.shutdown(wait=not interrupted, cancel_futures=True)
    return results


def collect_airtable_permissions(
    client: Any,
    account_id: str,
    *,
    workspace_ids: Iterable[str] | None = None,
    secrets: Iterable[str] = (),
    max_workers: int | None = None,
) -> CollectedAirtablePermissions:
    """Fetch everything and resolve it. Any failure that could drop real grants raises.

    Per-base reads (detail and ``/shares``) run on ``max_workers`` threads (default
    ``client.settings.permissions_max_workers``), paced by the client's rate limiter.
    A base whose detail cannot be read (other than ``404``, a deleted base) is listed in
    ``preserve_resources`` so its existing grants are kept, not revoked. A base whose
    detail was read but whose ``/shares`` was not keeps its collaborator grants from
    this run and its existing share links (``stats["share_unreadable_bases"]``). If
    ``/shares`` returns ``403`` for the first ``SHARES_FORBIDDEN_TRIP`` bases and never
    succeeds, the token lacks ``workspacesAndBases.shares:manage``: the run stops calling
    ``/shares`` and logs one ``airtable_share_read_forbidden`` warning naming the scope.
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

    if max_workers is None:
        max_workers = getattr(getattr(client, "settings", None), "permissions_max_workers", None) or DEFAULT_MAX_WORKERS
    gate = _ShareGate()
    reads = _read_bases(client, base_ids, max_workers=max_workers, gate=gate, secrets=secret_list)

    bases: dict[str, dict[str, Any]] = {}
    shares: dict[str, list[dict[str, Any]]] = {}
    unreadable: list[dict[str, Any]] = []
    shares_unreadable: list[dict[str, Any]] = []
    for base_id in base_ids:  # sorted, so resolution never depends on thread timing
        read = reads[base_id]
        if read.error is not None:
            unreadable.append(read.error)
            continue
        if read.detail is None:
            continue  # 404: deleted between the workspace read and now
        bases[base_id] = read.detail
        if read.shares_error is not None:
            # The base's collaborators were read: keep them; keep its share links as they are.
            shares_unreadable.append(read.shares_error)
        else:
            shares[base_id] = read.shares or []

    if gate.forbidden:
        forbidden_ids = sorted(u["base_id"] for u in shares_unreadable if u.get("status_code") == 403)
        logger.warning(json.dumps({
            "event": "airtable_share_read_forbidden",
            "status_code": 403,
            "bases_forbidden": gate.forbidden,
            "bases_shares_read": gate.ok,
            "bases_skipped": gate.skipped,
            "systematic": gate.tripped,
            "base_ids": forbidden_ids[:20],
            "effect": "share links on these bases kept as they are; their collaborator grants still refreshed"
                      + ("; /shares calls stopped for the rest of this run" if gate.tripped else ""),
            "fix": f"AIRTABLE_SYNC_PAT (or AIRTABLE_ENTERPRISE_PAT) needs the {SHARES_SCOPE} scope",
        }, sort_keys=True))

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
        "bases_shares_forbidden": gate.forbidden,
        "bases_shares_skipped": gate.skipped,
        "permissions_max_workers": max_workers,
        "groups_read": len(groups),
        "groups_forbidden": len(forbidden),
    })
    collected = CollectedAirtablePermissions(
        grants=grants, memberships=memberships, groups_read=sorted(groups),
        preserve_resources=preserve, stats=stats,
        enterprise_principals=enterprise_principal_classes(users),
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
    max_workers: int | None = None,
) -> PermissionSyncReport:
    """Collect Airtable grants and apply them atomically; records one ``ops.permission_sync_runs`` row.

    The whole run holds the ``permission_sync:airtable`` advisory lock. If another run
    holds it, this one records a ``skipped_locked`` row and reads nothing. With the lock
    held, any other ``running`` Airtable row belongs to a run that died without finishing
    (a deploy cancelled it, its container was killed), so it is closed as ``abandoned``
    before this run starts. A run interrupted in this process (a Dagster cancel) records
    ``cancelled`` on its way out.
    """
    secret_list = tuple(s for s in secrets if s)
    ensure_permission_schema(conn)
    scope = sorted(set(workspace_ids or []))
    run_id = str(uuid.uuid4())
    started = time.monotonic()
    org_scope = ",".join(scope) or None
    if not try_permission_run_lock(conn, SOURCE_SYSTEM_AIRTABLE):
        start_permission_run(conn, run_id, SOURCE_SYSTEM_AIRTABLE, org_scope)
        report = PermissionSyncReport(sync_run_id=run_id, status="skipped_locked")
        report.duration_ms = int((time.monotonic() - started) * 1000)
        finish_permission_run(conn, report)
        logger.info("Airtable permissions sync skipped: another run holds the permission_sync:airtable lock")
        return report
    try:
        orphaned = close_orphaned_permission_runs(conn, SOURCE_SYSTEM_AIRTABLE)
        if orphaned:
            logger.warning(json.dumps({
                "event": "airtable_permission_runs_orphaned",
                "status": ORPHANED_RUN_STATUS,
                "sync_run_ids": orphaned,
                "effect": "rows left 'running' by runs that died without finishing are closed",
            }, sort_keys=True))
        start_permission_run(conn, run_id, SOURCE_SYSTEM_AIRTABLE, org_scope)
        report = _run_locked(
            client, conn, account_id, run_id=run_id, started=started, scope=scope,
            allow_empty=allow_empty, secret_list=secret_list, max_workers=max_workers,
            orphaned_runs_closed=len(orphaned),
        )
        return report
    finally:
        try:
            release_permission_run_lock(conn, SOURCE_SYSTEM_AIRTABLE)
        except Exception as exc:  # a dead connection drops the lock with the session anyway
            logger.warning("Could not release the permission_sync:airtable lock: %s", type(exc).__name__)


def _run_locked(
    client: Any,
    conn: Any,
    account_id: str,
    *,
    run_id: str,
    started: float,
    scope: list[str],
    allow_empty: bool,
    secret_list: tuple[str, ...],
    max_workers: int | None,
    orphaned_runs_closed: int = 0,
) -> PermissionSyncReport:
    collected: CollectedAirtablePermissions | None = None
    try:
        collected = collect_airtable_permissions(
            client, account_id, workspace_ids=scope, secrets=secret_list, max_workers=max_workers,
        )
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
    except BaseException as exc:  # noqa: BLE001 - recorded, then re-raised
        try:
            conn.rollback()
        except Exception:
            pass
        report = PermissionSyncReport(
            sync_run_id=run_id, status="error" if isinstance(exc, Exception) else "cancelled",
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
    report.stats["orphaned_runs_closed"] = orphaned_runs_closed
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
