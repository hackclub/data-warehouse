"""Read-only audit of warehouse Airtable permissions against live access.

All data is synthetic (example.test emails, made-up ids): this repository is public.
"""

from __future__ import annotations

import copy
import hashlib
import re
from typing import Any
from urllib.parse import urlparse

import dagster as dg
import psycopg2
import pytest

from orpheus_engine.defs.airtable_sync import definitions as at_defs
from orpheus_engine.defs.airtable_sync import permission_audit as audit
from orpheus_engine.defs.airtable_sync.permission_audit import (
    AUDIT_FINDINGS_TABLE,
    AUDIT_RUNS_TABLE,
    KIND_MEMBER_EMAIL,
    KIND_MISSING,
    KIND_PATH,
    KIND_REVOKED_IN_WAREHOUSE,
    KIND_REVOKED_LIVE,
    KIND_ROLE,
    LEVEL_EFFECTIVE,
    LEVEL_GRANT,
    LEVEL_MEMBERSHIP,
    AuditReport,
    GrantRow,
    LiveSnapshot,
    MemberRow,
    ReadOnlyAirtableClient,
    ReadOnlyViolation,
    WarehouseSnapshot,
    access_path,
    classify_principal,
    compare_snapshots,
    expand_effective,
    read_live_snapshot,
    run_permission_audit,
)
from orpheus_engine.defs.airtable_sync.permissions import enterprise_principal_classes
from orpheus_engine.permission_grants import permission_lock_key
from orpheus_engine.schedules import EXCLUDED_FROM_MAIN_JOB
from orpheus_engine_tests.test_airtable_sync import (
    ACCOUNT_ID,
    BASE,
    BASE2,
    BASE3,
    FAKE_PAT,
    GROUP_FORBIDDEN,
    GROUP_IFACE,
    GROUP_OK,
    WS1,
    WS2,
    FakeEnterpriseClient,
    FakeResponse,
    _airtable_world,
    _at_sync,
    _n,
    _q,
    _settings,
    _wh,
    _ws_collab,
)
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)

GUEST = "guest@external.example.test"
EDITOR = "editor@example.test"
READER = "reader@example.test"
ADMIN = "admin@example.test"
OWNER2 = "owner2@external.example.test"


# --- Pure helpers -----------------------------------------------------------------------------

def test_access_path_distinguishes_direct_inherited_group_and_links():
    assert access_path("base", "base_collaborator") == "direct"
    assert access_path("workspace", "workspace_collaborator") == "direct"
    assert access_path("base", "workspace_collaborator") == "inherited:workspace"
    assert access_path("workspace", "group_workspace_collaborator") == "group"
    assert access_path("base", "group_workspace_collaborator") == "group+inherited:workspace"
    assert access_path("base", "group_base_collaborator") == "group"
    assert access_path("interface", "group_interface_collaborator") == "group"
    assert access_path("enterprise_account", "enterprise_admin") == "enterprise"
    assert access_path("base", "invite_link") == "invite"
    assert access_path("base", "pending_invite") == "invite"
    assert access_path("share_link", "share_link") == "share"


def test_classify_principal_separates_members_external_and_deactivated():
    ent = enterprise_principal_classes(_airtable_world()["users"])
    assert ent[ADMIN] == "enterprise_user" and ent["user:usrA"] == "enterprise_user"
    assert ent["gone@example.test"] == "deactivated_user"
    assert classify_principal(ADMIN, ent) == "enterprise_user"
    assert classify_principal("gone@example.test", ent) == "deactivated_user"
    assert classify_principal(GUEST, ent) == "external_collaborator"
    assert classify_principal("group:ugpX", ent) == "group"
    assert classify_principal("invite_link:invX", ent) == "invite_link"
    assert classify_principal("public:share_link", ent) == "public_share"
    assert classify_principal("user:usrNoEmail", ent) == "user_id_only"
    assert classify_principal("new@example.test", ent, "pending_invite") == "pending_invite"


def _snapshots(grants, members, *, wh_grants=None, wh_members=None, closed=(), groups_read=None, **live_kw):
    wh_grants = grants if wh_grants is None else wh_grants
    wh_members = members if wh_members is None else wh_members
    live = LiveSnapshot(
        grants=list(grants), members=list(members),
        groups_read=set(groups_read if groups_read is not None else {m.group_id for m in members}),
        enterprise_principals={"a@example.test": "enterprise_user"}, **live_kw,
    )
    wh = WarehouseSnapshot(
        grants=list(wh_grants), members=list(wh_members),
        effective=expand_effective(wh_grants, wh_members), closed_grant_keys=set(closed),
    )
    return live, wh


def _by(findings, level):
    return {(f.kind, f.principal, f.resource_type, f.resource_id) for f in findings if f.level == level}


def test_compare_identical_snapshots_has_no_findings():
    grants = [
        GrantRow("a@example.test", "base", "appA", "edit", "base_collaborator", "wspA", base_id="appA"),
        GrantRow("group:ugp1", "workspace", "wspA", "read", "group_workspace_collaborator", "wspA"),
    ]
    members = [MemberRow("ugp1", "usr1", "a@example.test")]
    live, wh = _snapshots(grants, members)
    result = compare_snapshots(live, wh)
    assert result.findings == []
    assert result.compared[LEVEL_GRANT] == {"live": 2, "warehouse": 2, "matched": 2}
    assert result.compared[LEVEL_MEMBERSHIP]["matched"] == 1
    assert result.compared[LEVEL_EFFECTIVE]["matched"] == 2


def test_compare_flags_role_path_and_both_revocation_directions():
    live_grants = [
        GrantRow("a@example.test", "base", "appA", "edit", "base_collaborator", "wspA", base_id="appA"),
        GrantRow("a@example.test", "base", "appB", "read", "base_collaborator", "wspA", base_id="appB"),
        GrantRow("b@ext.example.test", "base", "appA", "read", "base_collaborator", "wspA", base_id="appA"),
        GrantRow("c@ext.example.test", "base", "appA", "read", "base_collaborator", "wspA", base_id="appA"),
    ]
    wh_grants = [
        GrantRow("a@example.test", "base", "appA", "read", "base_collaborator", "wspA", base_id="appA"),  # role
        GrantRow("a@example.test", "base", "appB", "read", "workspace_collaborator", "wspA", base_id="appB"),  # path
        GrantRow("d@ext.example.test", "base", "appA", "edit", "base_collaborator", "wspA", base_id="appA"),  # stale
    ]
    live, wh = _snapshots(live_grants, [], wh_grants=wh_grants, closed={("c@ext.example.test", "base", "appA")})
    grant = _by(compare_snapshots(live, wh).findings, LEVEL_GRANT)
    assert grant == {
        (KIND_ROLE, "a@example.test", "base", "appA"),
        (KIND_PATH, "a@example.test", "base", "appB"),
        (KIND_MISSING, "b@ext.example.test", "base", "appA"),
        (KIND_REVOKED_IN_WAREHOUSE, "c@ext.example.test", "base", "appA"),
        (KIND_REVOKED_LIVE, "d@ext.example.test", "base", "appA"),
    }
    result = compare_snapshots(live, wh)
    path = next(f for f in result.findings if f.kind == KIND_PATH and f.level == LEVEL_GRANT)
    assert (path.live_path, path.warehouse_path) == ("direct", "inherited:workspace")
    assert path.severity == "info" and path not in result.failing
    stale = next(f for f in result.findings if f.kind == KIND_REVOKED_LIVE and f.level == LEVEL_GRANT)
    assert stale.principal_class == "external_collaborator" and stale.severity == "error"


def test_compare_group_membership_and_effective_expansion():
    grants = [GrantRow("group:ugp1", "base", "appA", "comment", "group_base_collaborator", "wspA", base_id="appA")]
    live_members = [MemberRow("ugp1", "usr1", "a@example.test"), MemberRow("ugp1", "usr3", "new@example.test")]
    wh_members = [MemberRow("ugp1", "usr1", "old@example.test"), MemberRow("ugp1", "usr2", "b@example.test")]
    live, wh = _snapshots(grants, live_members, wh_members=wh_members)
    result = compare_snapshots(live, wh)
    assert _by(result.findings, LEVEL_MEMBERSHIP) == {
        (KIND_MEMBER_EMAIL, "a@example.test", "group", "ugp1"),
        (KIND_REVOKED_LIVE, "b@example.test", "group", "ugp1"),
        (KIND_MISSING, "new@example.test", "group", "ugp1"),
    }
    assert _by(result.findings, LEVEL_EFFECTIVE) == {
        (KIND_MISSING, "a@example.test", "base", "appA"),
        (KIND_MISSING, "new@example.test", "base", "appA"),
        (KIND_REVOKED_LIVE, "old@example.test", "base", "appA"),
        (KIND_REVOKED_LIVE, "b@example.test", "base", "appA"),
    }
    eff = next(f for f in result.findings if f.level == LEVEL_EFFECTIVE and f.principal == "a@example.test")
    assert eff.live_path == "group:ugp1" and eff.live_role == "comment"


def test_effective_takes_the_highest_role_across_direct_and_group_paths():
    live_grants = [
        GrantRow("a@example.test", "base", "appA", "read", "base_collaborator", "wspA", base_id="appA"),
        GrantRow("group:ugp1", "base", "appA", "edit", "group_base_collaborator", "wspA", base_id="appA"),
    ]
    wh_grants = [live_grants[0]]  # the group's grant never reached the warehouse
    members = [MemberRow("ugp1", "usr1", "a@example.test")]
    live, wh = _snapshots(live_grants, members, wh_grants=wh_grants)
    eff = [f for f in compare_snapshots(live, wh).findings if f.level == LEVEL_EFFECTIVE]
    assert len(eff) == 1 and eff[0].kind == KIND_ROLE
    assert (eff[0].live_role, eff[0].warehouse_role) == ("edit", "read")
    assert eff[0].live_path == "direct,group:ugp1" and eff[0].warehouse_path == "direct"


def test_unreadable_bases_share_links_and_unread_groups_are_not_compared():
    wh_grants = [
        GrantRow("a@example.test", "base", "appGone", "edit", "base_collaborator", "wspA", base_id="appGone"),
        GrantRow("a@example.test", "interface", "pbdX", "read", "interface_collaborator", "wspA", base_id="appGone"),
        GrantRow("public:share_link", "share_link", "share:1", "read", "share_link", "wspA", base_id="appNoShare"),
        GrantRow("group:ugpLocked", "base", "appA", "edit", "group_base_collaborator", "wspA", base_id="appA"),
    ]
    live_grants = [wh_grants[3]]
    wh_members = [MemberRow("ugpLocked", "usr1", "a@example.test")]
    live, wh = _snapshots(
        live_grants, [], wh_grants=wh_grants, wh_members=wh_members, groups_read=set(),
        unreadable_base_ids={"appGone"}, share_unreadable_base_ids={"appNoShare"},
    )
    result = compare_snapshots(live, wh)
    assert result.findings == []
    assert result.not_compared == {"grant_rows": 3, "group_memberships": 1, "effective_rows": 4}


def test_redacted_findings_hold_no_email_and_truncate_ids():
    live, wh = _snapshots([GrantRow("someone@ext.example.test", "base", "appLongIdentifier", "read",
                                    "base_collaborator", "wspA", base_id="appLongIdentifier")], [], wh_grants=[])
    finding = compare_snapshots(live, wh).findings[0]
    text = repr(finding.redacted())
    assert "@" not in text and "appLongIdentifier" not in text and "appLon…" in text


def test_persistence_needs_a_successful_sync_after_first_seen():
    from datetime import datetime, timedelta, timezone

    seen = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
    assert not audit.is_persistent(seen, None)
    assert not audit.is_persistent(seen, seen - timedelta(minutes=1))
    assert audit.is_persistent(seen, seen + timedelta(minutes=1))


def test_persistence_age_fallback_when_no_sync_succeeds():
    from datetime import datetime, timedelta, timezone

    seen = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
    stale_sync = seen - timedelta(hours=30)  # the sync has failed ever since
    # Normal lag: seen again soon after, no newer sync -> not persistent.
    assert not audit.is_persistent(seen, stale_sync, seen)
    assert not audit.is_persistent(seen, None, seen + timedelta(hours=1))
    assert not audit.is_persistent(seen, stale_sync, seen + audit.PERSISTENT_AFTER - timedelta(seconds=1))
    # Seen again at the next 6-hourly audit with no successful sync -> persistent.
    assert audit.is_persistent(seen, stale_sync, seen + audit.PERSISTENT_AFTER)
    assert audit.is_persistent(seen, None, seen + timedelta(hours=6))
    # The window sits between the hourly sync's lag and the audit cadence.
    assert timedelta(hours=1) < audit.PERSISTENT_AFTER < timedelta(hours=6)


# --- Read-only enforcement towards Airtable --------------------------------------------------------

class WorldSession:
    """Serves the synthetic Enterprise world over the real ``AirtableClient`` HTTP path."""

    def __init__(self, world: dict[str, Any]):
        self.world = world
        self.calls: list[tuple[str, str]] = []

    def request(self, method, url, params=None, json=None, headers=None, timeout=None):
        path = urlparse(url).path
        self.calls.append((method, path))
        w = self.world
        if m := re.fullmatch(r"/v0/meta/enterpriseAccounts/([^/]+)/users", path):
            ids = {v for k, v in params if k == "id"}
            return FakeResponse(200, {"users": [copy.deepcopy(u) for u in w["users"] if u["id"] in ids]})
        if re.fullmatch(r"/v0/meta/enterpriseAccounts/[^/]+", path):
            return FakeResponse(200, copy.deepcopy(w["account"]))
        if m := re.fullmatch(r"/v0/meta/workspaces/([^/]+)", path):
            return FakeResponse(200, copy.deepcopy(w["workspaces"][m.group(1)]))
        if m := re.fullmatch(r"/v0/meta/bases/([^/]+)/shares", path):
            return FakeResponse(200, {"shares": copy.deepcopy(w["shares"].get(m.group(1), []))})
        if m := re.fullmatch(r"/v0/meta/bases/([^/]+)", path):
            return FakeResponse(200, copy.deepcopy(w["bases"][m.group(1)]))
        if m := re.fullmatch(r"/v0/meta/groups/([^/]+)", path):
            gid = m.group(1)
            if gid in w["forbidden_groups"]:
                return FakeResponse(403, {"error": {"type": "NOT_AUTHORIZED", "message": "forbidden"}})
            return FakeResponse(200, copy.deepcopy(w["groups"][gid]))
        return FakeResponse(404, {"error": {"type": "NOT_FOUND"}})


def _read_only_client(session) -> ReadOnlyAirtableClient:
    return ReadOnlyAirtableClient(FAKE_PAT, _settings(), session=session, sleep=lambda _s: None)


@pytest.mark.parametrize("method", ["POST", "PATCH", "PUT", "DELETE", "post"])
def test_read_only_client_refuses_writes_before_sending(method):
    session = WorldSession(_airtable_world())
    client = _read_only_client(session)
    with pytest.raises(ReadOnlyViolation):
        client.request(method, f"/v0/meta/workspaces/{WS1}/collaborators", json_body={"x": 1})
    assert session.calls == []


def test_live_read_through_read_only_client_sends_only_gets():
    session = WorldSession(_airtable_world())
    live = read_live_snapshot(_read_only_client(session), ACCOUNT_ID, max_workers=2)
    assert session.calls and {m for m, _ in session.calls} == {"GET"}
    assert live.groups_read == {GROUP_OK, "ugpSynthGroup0003", GROUP_IFACE}
    assert live.enterprise_principals["gone@example.test"] == "deactivated_user"
    assert any(g.principal == GUEST for g in live.grants)


# --- Real Postgres: sync the synthetic world, mutate live, audit -----------------------------------

PERMISSION_TABLES = (
    "ops.permission_grants", "ops.permission_grant_events", "ops.permission_grant_history",
    "ops.permission_sync_runs", "ops.permission_group_members",
)


def _fingerprint(conn) -> dict[str, str]:
    out = {}
    for table in PERMISSION_TABLES:
        rows = _q(conn, f"SELECT t::text FROM {table} t ORDER BY 1")
        out[table] = hashlib.sha256("\n".join(r[0] for r in rows).encode()).hexdigest()
    return out


@pytest.fixture
def synced(ephemeral_pg, request):  # noqa: F811
    dbname = "at_audit_" + hashlib.sha256(request.node.name.encode()).hexdigest()[:10]
    dsn = _wh(ephemeral_pg, dbname)
    conn = psycopg2.connect(dsn)
    world = _airtable_world()
    assert _at_sync(FakeEnterpriseClient(world), conn).status == "ok"
    yield conn, world, dsn
    conn.close()


def _audit(conn, world, **kw) -> AuditReport:
    return run_permission_audit(FakeEnterpriseClient(world), conn, ACCOUNT_ID, max_workers=1, **kw)


def _kinds(report: AuditReport, level: str) -> set[tuple[str, str, str, str]]:
    return {(f.kind, f.principal, f.resource_type, f.resource_id) for f in report.findings if f.level == level}


def test_audit_right_after_a_sync_matches_and_changes_nothing_but_its_own_rows(synced):
    conn, world, dsn = synced
    before = _fingerprint(conn)
    report = _audit(conn, world)
    assert report.status == "ok", report.error
    assert report.findings == [] and report.discrepancies == 0
    for level in (LEVEL_GRANT, LEVEL_MEMBERSHIP, LEVEL_EFFECTIVE):
        c = report.compared[level]
        assert c["live"] == c["warehouse"] == c["matched"] > 0, level
    assert _fingerprint(conn) == before
    assert _q(conn, f"SELECT status, discrepancies, persistent_discrepancies FROM {AUDIT_RUNS_TABLE}") == [("ok", 0, 0)]
    # The lock was released: the sync can take it again.
    assert _at_sync(FakeEnterpriseClient(world), conn).status == "ok"


def test_audit_finds_direct_inherited_group_external_and_deactivation_changes(synced):
    conn, world, dsn = synced
    live = copy.deepcopy(world)
    base = live["bases"][BASE]["individualCollaborators"]["baseCollaborators"]
    # Direct revocation of an external guest.
    live["bases"][BASE]["individualCollaborators"]["baseCollaborators"] = [c for c in base if c["email"] != GUEST]
    # Inherited: an external collaborator removed from the workspace loses the cascade to BASE3.
    ws = live["workspaces"][WS1]["individualCollaborators"]
    ws["workspaceCollaborators"] = [c for c in ws["workspaceCollaborators"] if c["email"] != OWNER2]
    # Group membership: the reader leaves the group, the admin joins another.
    live["groups"][GROUP_OK]["members"] = [m for m in live["groups"][GROUP_OK]["members"] if m["email"] != READER]
    live["groups"][GROUP_IFACE]["members"].append({"userId": "usrA", "email": "Admin@Example.test", "role": "member"})
    # A new external guest on BASE2.
    live["bases"][BASE2]["individualCollaborators"]["baseCollaborators"].append(
        _ws_collab("usrNew", "new@external.example.test", "comment"))
    # Deactivation in the Enterprise revokes everything the editor had directly.
    for user in live["users"]:
        if user["id"] == "usrB":
            user["state"] = "deactivated"

    before = _fingerprint(conn)
    report = _audit(conn, live)
    assert report.status == "ok", report.error
    assert _fingerprint(conn) == before  # never touches ops.permission_*

    grant = _kinds(report, LEVEL_GRANT)
    assert (KIND_REVOKED_LIVE, GUEST, "base", BASE) in grant
    assert (KIND_REVOKED_LIVE, OWNER2, "workspace", WS1) in grant
    assert (KIND_REVOKED_LIVE, OWNER2, "base", BASE3) in grant  # inherited from WS1
    assert (KIND_MISSING, "new@external.example.test", "base", BASE2) in grant
    assert (KIND_REVOKED_LIVE, EDITOR, "base", BASE) in grant
    # OWNER2 keeps BASE as a direct base owner, so that grant still matches.
    assert not any(f[1] == OWNER2 and f[3] == BASE for f in grant)

    members = _kinds(report, LEVEL_MEMBERSHIP)
    assert (KIND_REVOKED_LIVE, READER, "group", GROUP_OK) in members
    assert (KIND_MISSING, ADMIN, "group", GROUP_IFACE) in members

    eff = _kinds(report, LEVEL_EFFECTIVE)
    assert (KIND_REVOKED_LIVE, READER, "workspace", WS1) in eff        # was only via the group
    assert (KIND_MISSING, ADMIN, "interface", "pbdSynthIface001") in eff  # new via the group
    assert (KIND_REVOKED_LIVE, GUEST, "base", BASE) in eff

    by_principal = {(f.level, f.principal, f.resource_id): f for f in report.findings}
    assert by_principal[(LEVEL_GRANT, GUEST, BASE)].principal_class == "external_collaborator"
    assert by_principal[(LEVEL_GRANT, EDITOR, BASE)].principal_class == "deactivated_user"
    assert by_principal[(LEVEL_GRANT, OWNER2, BASE3)].warehouse_path == "inherited:workspace"
    assert by_principal[(LEVEL_MEMBERSHIP, READER, GROUP_OK)].principal_class == "enterprise_user"
    assert report.by_principal_class["external_collaborator"] >= 3

    stored = _n(conn, f"SELECT COUNT(*) FROM {AUDIT_FINDINGS_TABLE} WHERE audit_run_id = %s", (report.audit_run_id,))
    assert stored == report.findings_stored == report.discrepancies
    # Nothing is persistent yet: no sync has run since the audit first saw these.
    assert report.persistent_discrepancies == 0
    assert all("@" not in repr(e) for e in report.examples)


def test_access_revoked_in_the_warehouse_but_active_live(synced):
    conn, world, dsn = synced
    without_guest = copy.deepcopy(world)
    base = without_guest["bases"][BASE]["individualCollaborators"]["baseCollaborators"]
    without_guest["bases"][BASE]["individualCollaborators"]["baseCollaborators"] = [
        c for c in base if c["email"] != GUEST]
    assert _at_sync(FakeEnterpriseClient(without_guest), conn).grants_revoked >= 1
    report = _audit(conn, world)  # live still has the guest
    assert (KIND_REVOKED_IN_WAREHOUSE, GUEST, "base", BASE) in _kinds(report, LEVEL_GRANT)
    assert (KIND_MISSING, GUEST, "base", BASE) in _kinds(report, LEVEL_EFFECTIVE)


def test_role_change_shows_at_grant_and_effective_level(synced):
    conn, world, dsn = synced
    live = copy.deepcopy(world)
    for c in live["bases"][BASE]["individualCollaborators"]["baseCollaborators"]:
        if c["email"] == EDITOR:
            c["permissionLevel"] = "read"  # create -> read; the user collaboration still says edit
    report = _audit(conn, live)
    role = {(f.level, f.live_role, f.warehouse_role) for f in report.findings
            if f.kind == KIND_ROLE and f.principal == EDITOR and f.resource_id == BASE}
    assert role == {(LEVEL_GRANT, "edit", "create"), (LEVEL_EFFECTIVE, "edit", "create")}


def test_findings_become_persistent_after_a_later_successful_sync(synced):
    conn, world, dsn = synced
    live = copy.deepcopy(world)
    live["bases"][BASE2]["individualCollaborators"]["baseCollaborators"].append(
        _ws_collab("usrNew", "new@external.example.test", "comment"))
    first = _audit(conn, live)
    assert first.failing_discrepancies > 0 and first.persistent_discrepancies == 0
    first_seen = dict(_q(conn, f"SELECT finding_key, first_seen_at FROM {AUDIT_FINDINGS_TABLE}"))

    # A sync that reports ok after the first audit, yet left the warehouse as it was.
    _q(conn, "INSERT INTO ops.permission_sync_runs (sync_run_id, source_system, status, started_at, finished_at) "
             "VALUES (gen_random_uuid(), 'airtable', 'ok', NOW(), NOW()) RETURNING 1")
    second = _audit(conn, live)
    assert second.persistent_discrepancies == second.failing_discrepancies == first.failing_discrepancies
    rows = _q(conn, f"SELECT finding_key, first_seen_at, persistent FROM {AUDIT_FINDINGS_TABLE} "
                    "WHERE audit_run_id = %s", (second.audit_run_id,))
    assert all(persistent for _k, _t, persistent in rows)
    assert {k: t for k, t, _p in rows} == first_seen  # first_seen carried over

    # Once the sync really catches up, the next audit is clean.
    assert _at_sync(FakeEnterpriseClient(live), conn).status == "ok"
    third = _audit(conn, live)
    assert third.discrepancies == 0 and third.persistent_discrepancies == 0


def _failed_sync_run(conn) -> None:
    _q(conn, "INSERT INTO ops.permission_sync_runs (sync_run_id, source_system, status, started_at, finished_at, error) "
             "VALUES (gen_random_uuid(), 'airtable', 'error', NOW(), NOW(), 'synthetic failure') RETURNING 1")


def test_findings_become_persistent_by_age_while_the_sync_keeps_failing(synced, monkeypatch):
    conn, world, dsn = synced
    live = copy.deepcopy(world)
    live["bases"][BASE2]["individualCollaborators"]["baseCollaborators"].append(
        _ws_collab("usrNew", "new@external.example.test", "comment"))
    first = _audit(conn, live)
    assert first.failing_discrepancies > 0 and first.persistent_discrepancies == 0

    # The sync fails from now on. An audit soon after (normal lag) stays non-persistent.
    _failed_sync_run(conn)
    soon = _audit(conn, live)
    assert soon.failing_discrepancies == first.failing_discrepancies and soon.persistent_discrepancies == 0

    # Six hours later (the next scheduled audit), still failing: persistent by age.
    _q(conn, f"UPDATE {AUDIT_FINDINGS_TABLE} SET first_seen_at = first_seen_at - interval '6 hours' RETURNING 1")
    _failed_sync_run(conn)
    last_ok = _q(conn, "SELECT max(started_at) FROM ops.permission_sync_runs WHERE status = 'ok'")[0][0]
    assert last_ok < _q(conn, f"SELECT min(first_seen_at) + interval '6 hours' FROM {AUDIT_FINDINGS_TABLE}")[0][0]

    # Through the real Dagster asset and check, against this warehouse.
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", FAKE_PAT)
    monkeypatch.setenv("AIRTABLE_ENTERPRISE_ACCOUNT_ID", ACCOUNT_ID)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", dsn)

    class FakeReadOnly(FakeEnterpriseClient):
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

    monkeypatch.setattr(at_defs.ReadOnlyAirtableClient, "for_permissions",
                        classmethod(lambda cls, token, settings: FakeReadOnly(live)))
    result = at_defs.airtable_permissions_audit(dg.build_asset_context())
    (check,) = result.check_results
    assert not check.passed and check.severity == dg.AssetCheckSeverity.ERROR
    assert result.metadata["persistent_discrepancies"] == first.failing_discrepancies
    latest = _q(conn, f"SELECT audit_run_id FROM {AUDIT_RUNS_TABLE} ORDER BY started_at DESC LIMIT 1")[0][0]
    rows = _q(conn, f"SELECT persistent FROM {AUDIT_FINDINGS_TABLE} WHERE audit_run_id = %s AND severity = 'error'",
              (latest,))
    assert rows and all(p for (p,) in rows)


def test_unreadable_base_is_left_out_not_reported(synced):
    conn, world, dsn = synced
    live = copy.deepcopy(world)
    live["unreadable_bases"] = {BASE3}
    report = _audit(conn, live)
    assert report.status == "ok" and report.discrepancies == 0
    assert report.not_compared["grant_rows"] > 0


def test_workspace_scoped_audit_compares_only_that_workspace(synced):
    conn, world, dsn = synced
    live = copy.deepcopy(world)
    live["bases"][BASE]["individualCollaborators"]["baseCollaborators"].pop()  # a WS1 change
    report = _audit(conn, live, workspace_ids=[WS2])
    assert report.status == "ok" and report.discrepancies == 0 and report.org_scope == WS2
    assert report.compared[LEVEL_GRANT]["matched"] > 0


def test_audit_skips_while_the_sync_holds_the_lock(synced):
    conn, world, dsn = synced
    holder = psycopg2.connect(dsn)
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (permission_lock_key("airtable"),))
    holder.commit()
    try:
        client = FakeEnterpriseClient(world)
        report = run_permission_audit(client, conn, ACCOUNT_ID)
        assert report.status == "skipped_locked" and client.calls == []
    finally:
        holder.close()


def test_dry_run_writes_nothing_even_through_a_read_only_session(synced):
    conn, world, dsn = synced
    ro = psycopg2.connect(dsn, options="-c default_transaction_read_only=on")
    try:
        live = copy.deepcopy(world)
        live["groups"][GROUP_OK]["members"].pop()
        report = run_permission_audit(FakeEnterpriseClient(live), ro, ACCOUNT_ID, dry_run=True, take_lock=False)
    finally:
        ro.close()
    assert report.status == "ok" and report.dry_run and report.discrepancies > 0
    assert _n(conn, f"SELECT COUNT(*) FROM to_regclass('{AUDIT_RUNS_TABLE}') t WHERE t IS NOT NULL") == 0


def test_failed_live_read_is_recorded_and_raised(synced):
    conn, world, dsn = synced

    class Broken(FakeEnterpriseClient):
        def get_workspace(self, ws_id):
            raise RuntimeError("boom")

    before = _fingerprint(conn)
    with pytest.raises(RuntimeError):
        run_permission_audit(Broken(world), conn, ACCOUNT_ID)
    assert _q(conn, f"SELECT status FROM {AUDIT_RUNS_TABLE}") == [("error",)]
    assert _fingerprint(conn) == before
    assert _at_sync(FakeEnterpriseClient(world), conn).status == "ok"  # lock released


def test_forbidden_group_grant_is_compared_without_its_members(synced):
    conn, world, dsn = synced
    report = _audit(conn, world)
    assert report.discrepancies == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE principal_email = %s",
              (f"group:{GROUP_FORBIDDEN}",)) == 1


# --- Dagster wiring --------------------------------------------------------------------------------

def test_audit_has_its_own_running_schedule_clear_of_the_sync():
    assert at_defs.AIRTABLE_PERMISSIONS_AUDIT_KEY in EXCLUDED_FROM_MAIN_JOB
    job = at_defs.defs.resolve_job_def(at_defs.airtable_permissions_audit_job.name)
    assert set(job.asset_layer.executable_asset_keys) == {at_defs.AIRTABLE_PERMISSIONS_AUDIT_KEY}
    sched = at_defs.airtable_permissions_audit_schedule
    assert sched.default_status == dg.DefaultScheduleStatus.RUNNING
    assert sched.job_name == job.name
    assert job.tags["orpheus/serial-job"] == job.name and job.tags["dagster/max_retries"] == "0"
    # Starts at :05 and is killed before the sync's :35 tick.
    minute = int(sched.cron_schedule.split()[0])
    sync_minute = int(at_defs.airtable_permissions_schedule.cron_schedule.split()[0])
    assert minute * 60 + int(job.tags["dagster/max_runtime"]) < sync_minute * 60


def _report(**kw) -> AuditReport:
    base = dict(audit_run_id="00000000-0000-0000-0000-000000000001", status="ok")
    base.update(kw)
    return AuditReport(**base)


def _run_asset(monkeypatch, report: AuditReport):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", FAKE_PAT)
    monkeypatch.setenv("AIRTABLE_ENTERPRISE_ACCOUNT_ID", ACCOUNT_ID)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgresql://u:p@127.0.0.1:1/x")

    class Conn:
        def close(self):
            pass

    seen: dict[str, Any] = {}

    def fake_run(client, conn, account_id, **kw):
        seen["client"] = client
        return report

    monkeypatch.setattr(at_defs, "_connect_warehouse", lambda _url: Conn())
    monkeypatch.setattr(at_defs, "run_permission_audit", fake_run)
    result = at_defs.airtable_permissions_audit(dg.build_asset_context())
    assert isinstance(seen["client"], ReadOnlyAirtableClient)
    (check,) = result.check_results
    return result, check


def test_asset_check_fails_only_on_persistent_discrepancies(monkeypatch):
    _, ok = _run_asset(monkeypatch, _report(discrepancies=4, failing_discrepancies=3, persistent_discrepancies=0))
    assert ok.passed and ok.check_name == at_defs.AIRTABLE_PERMISSIONS_AUDIT_CHECK

    result, bad = _run_asset(monkeypatch, _report(
        discrepancies=4, failing_discrepancies=3, persistent_discrepancies=2,
        persistent_by_kind={KIND_REVOKED_LIVE: 2},
    ))
    assert not bad.passed and bad.severity == dg.AssetCheckSeverity.ERROR
    assert result.metadata["persistent_discrepancies"] == 2


def test_asset_skips_cleanly_without_config_and_when_locked(monkeypatch):
    for var in ("AIRTABLE_SYNC_PAT", "AIRTABLE_ENTERPRISE_PAT", "AIRTABLE_ENTERPRISE_ACCOUNT_ID",
                "WAREHOUSE_COOLIFY_URL", "AIRTABLE_SYNC_WAREHOUSE_URL"):
        monkeypatch.delenv(var, raising=False)
    result = at_defs.airtable_permissions_audit(dg.build_asset_context())
    assert result.metadata["skipped"] and result.check_results[0].passed

    _, locked = _run_asset(monkeypatch, _report(status="skipped_locked"))
    assert locked.passed and locked.metadata["skipped"].value is True
