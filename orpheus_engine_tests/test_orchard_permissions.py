"""Unit and real-Postgres tests for the Orchard permissions sync (ops.permission_*).

Strictly synthetic fixtures (public repo): example.test emails, made-up ids.
"""

from __future__ import annotations

import copy
import time
from pathlib import Path
from typing import Any

import psycopg2
import pytest

from orpheus_engine.defs.orchard_sync import cli as orchard_cli
from orpheus_engine.defs.orchard_sync.permissions import (
    GRANT_SOURCE_ORG_ADMIN,
    GRANT_SOURCE_ORG_MEMBERSHIP,
    GRANT_SOURCE_PROJECT_MEMBER,
    PermissionGrant,
    apply_permission_snapshot,
    database_target_schemas,
    ensure_permission_schema,
    is_active_member,
    resolve_orchard_grants,
    sync_orchard_permissions,
)
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)

ORG_A = "org-alpha"
ORG_B = "org-beta"


def _member(uid: str, email: str | None, role: str, projects: list[dict[str, Any]] | None = None, **extra: Any) -> dict[str, Any]:
    m: dict[str, Any] = {
        "id": f"m-{uid}",
        "organizationId": extra.pop("org", ORG_A),
        "userId": uid,
        "role": role,
        "status": "active",
        "disabledAt": None,
        "user": {"id": uid, "email": email},
    }
    if projects is not None:
        m["projects"] = projects
    m.update(extra)
    return m


def _world() -> dict[str, Any]:
    orgs = [
        {"id": ORG_A, "name": "Alpha", "slug": "alpha"},
        {"id": ORG_B, "name": "Beta", "slug": "beta"},
    ]
    projects = [
        {"id": "p1", "name": "App One", "slug": "app-one", "organization": {"id": ORG_A, "slug": "alpha"}, "members": []},
        {"id": "p2", "name": "App Two", "slug": "app-two", "organization": {"id": ORG_A, "slug": "alpha"}, "members": []},
        {"id": "p3", "name": "App Three", "slug": "app-three", "organization": {"id": ORG_B, "slug": "beta"}, "members": []},
    ]
    databases = [
        {"id": "db1", "name": "primary", "status": "ready", "project": {"id": "p1", "slug": "app-one", "organizationId": ORG_A}},
        {"id": "db2", "name": "analytics", "status": "ready", "project": {"id": "p1", "slug": "app-one", "organizationId": ORG_A}},
        {"id": "db3", "name": "main", "status": "ready", "project": {"id": "p2", "slug": "app-two", "organizationId": ORG_A}},
        {"id": "db4", "name": "main", "status": "ready", "project": {"id": "p3", "slug": "app-three", "organizationId": ORG_B}},
    ]
    members = {
        ORG_A: [
            _member("u-owner", "Owner@Example.test ", "owner", []),
            _member("u-admin", "admin@example.test", "admin", [{"id": "p1", "slug": "app-one", "name": "App One", "role": "admin"}]),
            _member("u-mem", "member@example.test", "member", [{"id": "p1", "slug": "app-one", "name": "App One", "role": "member"}]),
            _member("u-guest", "guest@example.test", "guest", [{"id": "p2", "slug": "app-two", "name": "App Two", "role": "viewer"}]),
            _member("u-off", "disabled@example.test", "admin", [], status="disabled", disabledAt="2026-01-01T00:00:00Z"),
            _member("u-noemail", "  ", "member", []),
        ],
        ORG_B: [
            _member("u-beta", "beta@example.test", "owner", [], org=ORG_B),
        ],
    }
    return {"orgs": orgs, "projects": projects, "databases": databases, "members": members}


class FakeOrchardClient:
    def __init__(self, world: dict[str, Any]) -> None:
        self.world = world

    def __enter__(self) -> "FakeOrchardClient":
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def list_organizations(self) -> list[dict[str, Any]]:
        return copy.deepcopy(self.world["orgs"])

    def list_organization_members(self, org_id: str) -> list[dict[str, Any]]:
        return copy.deepcopy(self.world["members"].get(org_id, []))

    def list_projects(self, *, org_id: str | None = None) -> list[dict[str, Any]]:
        return [copy.deepcopy(p) for p in self.world["projects"] if org_id in (None, p["organization"]["id"])]

    def list_databases(self, *, org_id: str | None = None) -> list[dict[str, Any]]:
        return [copy.deepcopy(d) for d in self.world["databases"] if org_id in (None, d["project"]["organizationId"])]


def _resolve(world: dict[str, Any]):
    return resolve_orchard_grants(world["orgs"], world["members"], world["projects"], world["databases"])


def _by_email(grants) -> dict[str, dict[tuple[str, str], PermissionGrant]]:
    out: dict[str, dict[tuple[str, str], PermissionGrant]] = {}
    for g in grants.values():
        out.setdefault(g.principal_email, {})[(g.resource_type, g.resource_id)] = g
    return out


# --- Unit tests ------------------------------------------------------------------

def test_rbac_resolution_matches_orchard_model():
    collected = _resolve(_world())
    by = _by_email(collected.grants)

    owner = by["owner@example.test"]  # trimmed + lowercased
    assert owner[("organization", ORG_A)].grant_source == GRANT_SOURCE_ORG_MEMBERSHIP
    assert {k for k in owner if k[0] == "project"} == {("project", "p1"), ("project", "p2")}
    assert {k for k in owner if k[0] == "database"} == {("database", "db1"), ("database", "db2"), ("database", "db3")}
    assert all(g.grant_source == GRANT_SOURCE_ORG_ADMIN and g.role == "owner" for k, g in owner.items() if k[0] != "organization")

    # Org member: only the explicit project and its databases.
    mem = by["member@example.test"]
    assert set(mem) == {("organization", ORG_A), ("project", "p1"), ("database", "db1"), ("database", "db2")}
    assert mem[("project", "p1")].grant_source == GRANT_SOURCE_PROJECT_MEMBER

    # Guest with a project-level viewer role.
    guest = by["guest@example.test"]
    assert set(guest) == {("organization", ORG_A), ("project", "p2"), ("database", "db3")}
    assert guest[("database", "db3")].role == "viewer"
    assert guest[("organization", ORG_A)].role == "guest"

    # Other org's resources never leak across orgs.
    assert ("project", "p3") not in owner and ("database", "db4") in by["beta@example.test"]


def test_disabled_inactive_and_missing_email_members_skipped():
    collected = _resolve(_world())
    emails = {g.principal_email for g in collected.grants.values()}
    assert "disabled@example.test" not in emails
    assert "" not in emails
    assert collected.members_skipped_inactive == 1
    assert collected.members_skipped_missing_email == 1
    assert collected.members_scanned == 7

    assert is_active_member({"status": "active"})
    assert is_active_member({"status": "accepted"})
    assert is_active_member({})
    assert not is_active_member({"status": "pending"})
    assert not is_active_member({"status": "active", "disabledAt": "2026-01-01"})


def test_multi_db_target_schema_matches_discovery():
    schemas = database_target_schemas(_world()["databases"])
    assert schemas == {
        "db1": "base_orchard_app_one_primary",
        "db2": "base_orchard_app_one_analytics",
        "db3": "base_orchard_app_two",
        "db4": "base_orchard_app_three",
    }
    # A stopped sibling does not force the label, same as discovery.
    dbs = _world()["databases"]
    dbs[1]["status"] = "stopped"
    assert database_target_schemas(dbs)["db1"] == "base_orchard_app_one"

    by = _by_email(_resolve(_world()).grants)
    assert by["member@example.test"][("database", "db2")].target_schema == "base_orchard_app_one_analytics"
    assert by["member@example.test"][("project", "p1")].target_schema is None


def test_role_precedence_and_tie_break():
    world = _world()
    by = _by_email(_resolve(world).grants)
    # Admin with project role 'admin' ties with org admin → org_admin wins.
    assert by["admin@example.test"][("project", "p1")].grant_source == GRANT_SOURCE_ORG_ADMIN
    # Admin whose explicit project role outranks the org role → project_member owner wins.
    world["members"][ORG_A][1]["projects"] = [{"id": "p1", "slug": "app-one", "name": "App One", "role": "owner"}]
    by = _by_email(_resolve(world).grants)
    g = by["admin@example.test"][("project", "p1")]
    assert (g.role, g.grant_source) == ("owner", GRANT_SOURCE_PROJECT_MEMBER)
    assert by["admin@example.test"][("project", "p2")].role == "admin"


def test_member_without_projects_key_falls_back_to_project_members():
    world = _world()
    member = world["members"][ORG_A][2]
    del member["projects"]
    world["projects"][1]["members"] = [{"userId": "u-mem", "role": {"name": "member"}, "user": {"id": "u-mem"}}]
    by = _by_email(_resolve(world).grants)
    assert set(by["member@example.test"]) == {("organization", ORG_A), ("project", "p2"), ("database", "db3")}


def test_permissions_sync_uses_only_the_orchard_rest_client():
    """The personal data-warehouse CLI must never be a dependency (see test_orchard_sync)."""
    root = Path(__file__).resolve().parents[1]
    forbidden = "p" + "dw"
    for path in (root / "orpheus_engine/defs/orchard_sync/permissions.py", Path(__file__)):
        assert forbidden not in path.read_text(encoding="utf-8").lower(), path


# --- Real Postgres integration ---------------------------------------------------

def _wh(ephemeral_pg, dbname: str) -> str:  # noqa: F811
    admin = psycopg2.connect(ephemeral_pg["admin_dsn"])
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {dbname}")
        cur.execute(f"CREATE DATABASE {dbname}")
    admin.close()
    return f"postgresql://postgres:{ephemeral_pg['password']}@127.0.0.1:{ephemeral_pg['port']}/{dbname}"


def _count(conn, sql: str, params: tuple = ()) -> int:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return int(cur.fetchone()[0])


def _sync(client, conn, **kw):
    report = sync_orchard_permissions(client, conn, **kw)
    time.sleep(0.01)  # distinct NOW() per run
    return report


def test_full_history_lifecycle_real_postgres(ephemeral_pg):  # noqa: F811
    dsn = _wh(ephemeral_pg, "perm_lifecycle")
    conn = psycopg2.connect(dsn)
    ensure_permission_schema(conn)
    ensure_permission_schema(conn)  # fast path is idempotent

    # A non-orchard row must survive every orchard sync untouched.
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.permission_grants (source_system, principal_email, resource_type, resource_id,
                role, grant_source, first_seen_at, last_seen_at)
            VALUES ('airtable', 'member@example.test', 'database', 'base-x', 'editor', 'base_collaborator',
                    '2026-01-01', '2026-01-01')
            """
        )
    conn.commit()

    world = _world()
    client = FakeOrchardClient(world)

    # Pass 1: initial enrollment.
    r1 = _sync(client, conn)
    expected = len(_resolve(world).grants)
    assert r1.status == "ok" and r1.grants_added == expected and r1.active_grants == expected
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE source_system='orchard'") == expected
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events WHERE event_type='granted'") == expected
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_history WHERE valid_to IS NULL") == expected
    with conn.cursor() as cur:
        cur.execute("SELECT observed_at FROM ops.permission_grant_events WHERE sync_run_id = %s LIMIT 1", (r1.sync_run_id,))
        t1 = cur.fetchone()[0]

    # Pass 2: no-op → zero events, zero history changes, last_seen_at advances.
    events_before = _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events")
    history_before = _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_history")
    r2 = _sync(client, conn)
    assert (r2.grants_added, r2.grants_revoked, r2.grants_changed) == (0, 0, 0)
    assert r2.grants_unchanged == expected
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events") == events_before
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_history") == history_before
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_history WHERE valid_to IS NOT NULL") == 0
    assert _count(
        conn,
        "SELECT COUNT(*) FROM ops.permission_grants WHERE source_system='orchard' AND last_seen_at > first_seen_at",
    ) == expected

    # Pass 3: promote member → admin, remove guest, add a new member.
    members_a = world["members"][ORG_A]
    members_a[2]["role"] = "admin"
    world["members"][ORG_A] = [m for m in members_a if m["userId"] != "u-guest"]
    world["members"][ORG_A].append(
        _member("u-new", "new@example.test", "member", [{"id": "p2", "slug": "app-two", "name": "App Two", "role": "member"}])
    )
    r3 = _sync(client, conn)
    assert r3.grants_revoked == 3  # guest: org, p2, db3
    assert r3.grants_added == 3 + 2  # new member: org, p2, db3; promoted member gains p2, db3
    # Promoted member: org role, p1, db1, db2 change (project_member→org_admin); p2, db3 granted.
    assert r3.grants_changed == 4
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT previous_role, new_role, previous_grant_source, new_grant_source
            FROM ops.permission_grant_events
            WHERE sync_run_id = %s AND event_type = 'role_changed' AND resource_type = 'project'
            """,
            (r3.sync_run_id,),
        )
        assert cur.fetchall() == [("member", "admin", GRANT_SOURCE_PROJECT_MEMBER, GRANT_SOURCE_ORG_ADMIN)]
        cur.execute(
            "SELECT first_seen_at FROM ops.permission_grants WHERE principal_email='member@example.test' "
            "AND resource_type='organization'"
        )
        assert cur.fetchone()[0] == t1  # first_seen_at preserved across role change
        cur.execute("SELECT observed_at FROM ops.permission_grant_events WHERE sync_run_id = %s LIMIT 1", (r3.sync_run_id,))
        t3 = cur.fetchone()[0]

    point_in_time = """
        SELECT principal_email FROM ops.permission_grant_history
        WHERE target_schema = %s AND valid_from <= %s AND (valid_to IS NULL OR valid_to > %s)
        ORDER BY 1
    """
    with conn.cursor() as cur:
        cur.execute(point_in_time, ("base_orchard_app_two", t1, t1))
        before = [r[0] for r in cur.fetchall()]
        cur.execute(point_in_time, ("base_orchard_app_two", t3, t3))
        after = [r[0] for r in cur.fetchall()]
    assert "guest@example.test" in before and "guest@example.test" not in after
    assert "new@example.test" not in before and "new@example.test" in after
    assert "member@example.test" not in before and "member@example.test" in after
    # Role change closed the old interval and opened a new one at the same instant.
    assert _count(
        conn,
        "SELECT COUNT(*) FROM ops.permission_grant_history WHERE principal_email='member@example.test' "
        "AND resource_type='organization'",
    ) == 2

    # Pass 4: re-grant guest → second, non-overlapping interval.
    world["members"][ORG_A].append(
        _member("u-guest", "guest@example.test", "guest", [{"id": "p2", "slug": "app-two", "name": "App Two", "role": "viewer"}])
    )
    r4 = _sync(client, conn)
    assert r4.grants_added == 3 and r4.grants_revoked == 0 and r4.grants_changed == 0
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT valid_from, valid_to FROM ops.permission_grant_history
            WHERE principal_email='guest@example.test' AND resource_type='database' AND resource_id='db3'
            ORDER BY valid_from
            """
        )
        intervals = cur.fetchall()
    assert len(intervals) == 2
    assert intervals[0][1] is not None and intervals[1][1] is None
    assert intervals[0][1] <= intervals[1][0]

    # Airtable row untouched throughout.
    with conn.cursor() as cur:
        cur.execute("SELECT role, last_seen_at::date::text FROM ops.permission_grants WHERE source_system='airtable'")
        assert cur.fetchall() == [("editor", "2026-01-01")]
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_sync_runs WHERE status='ok'") == 4
    conn.close()


def test_single_org_scope_never_revokes_other_orgs(ephemeral_pg):  # noqa: F811
    dsn = _wh(ephemeral_pg, "perm_scope")
    conn = psycopg2.connect(dsn)
    world = _world()
    client = FakeOrchardClient(world)
    _sync(client, conn)
    alpha_before = _count(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE org_id=%s", (ORG_A,))

    # Remove everyone from alpha but sync only beta: alpha must be untouched.
    world["members"][ORG_A] = []
    world["members"][ORG_B].append(_member("u-beta2", "beta2@example.test", "member", [], org=ORG_B))
    r = _sync(client, conn, org_id=ORG_B)
    assert r.grants_revoked == 0 and r.grants_added == 1
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE org_id=%s", (ORG_A,)) == alpha_before
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_history WHERE org_id=%s AND valid_to IS NOT NULL", (ORG_A,)) == 0

    # Empty snapshot is refused rather than revoking everything.
    empty = {"orgs": [], "projects": [], "databases": [], "members": {}}
    with pytest.raises(RuntimeError, match="Refusing to revoke"):
        sync_orchard_permissions(FakeOrchardClient(empty), conn)
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grants") > 0
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_sync_runs WHERE status='error'") == 1

    # Snapshot grants outside the requested scope are rejected.
    stray = next(iter(_resolve(_world()).grants.values()))
    with pytest.raises(ValueError):
        apply_permission_snapshot(conn, [stray], scope_org_ids=["some-other-org"])
    conn.close()


def test_keyless_cli_sync_permissions(ephemeral_pg, monkeypatch, capsys):  # noqa: F811
    dsn = _wh(ephemeral_pg, "perm_cli")
    monkeypatch.delenv("ORCHARD_SYNC_ENCRYPTION_KEY", raising=False)
    monkeypatch.setenv("ORCHARD_SYNC_WAREHOUSE_URL", dsn)
    world = _world()
    monkeypatch.setattr(
        orchard_cli.OrchardApiClient,
        "from_env",
        classmethod(lambda cls, **_kw: FakeOrchardClient(world)),
    )
    assert orchard_cli.main(["sync-permissions"]) == 0
    out = capsys.readouterr().out
    assert '"status": "ok"' in out
    assert orchard_cli.main(["sync-permissions", "--org-id", ORG_B]) == 0
    conn = psycopg2.connect(dsn)
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_sync_runs") == 2
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events WHERE event_type <> 'granted'") == 0
    conn.close()


def test_target_schema_move_starts_new_history_interval(ephemeral_pg):  # noqa: F811
    """A 2nd ready DB renames base_orchard_app_two → base_orchard_app_two_main in grants AND history."""
    dsn = _wh(ephemeral_pg, "perm_schema_move")
    conn = psycopg2.connect(dsn)
    world = _world()
    client = FakeOrchardClient(world)
    r1 = _sync(client, conn)
    db3_grant = """
        SELECT target_schema FROM ops.permission_grants
        WHERE source_system='orchard' AND principal_email='guest@example.test'
          AND resource_type='database' AND resource_id='db3'
    """
    with conn.cursor() as cur:
        cur.execute(db3_grant)
        assert cur.fetchone()[0] == "base_orchard_app_two"
        cur.execute("SELECT observed_at FROM ops.permission_grant_events WHERE sync_run_id = %s LIMIT 1", (r1.sync_run_id,))
        t1 = cur.fetchone()[0]
    db3_holders = _count(
        conn,
        "SELECT COUNT(*) FROM ops.permission_grants WHERE resource_type='database' AND resource_id='db3'",
    )
    assert db3_holders > 0

    world["databases"].append(
        {"id": "db5", "name": "replica", "status": "ready", "project": {"id": "p2", "slug": "app-two", "organizationId": ORG_A}}
    )
    events_before = _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events")
    r2 = _sync(client, conn)
    assert r2.grants_changed == 0 and r2.grants_revoked == 0
    assert r2.grants_added == db3_holders  # same principals gain db5
    assert r2.metadata_updated == db3_holders
    # Schema moves are metadata: only the db5 'granted' events are written.
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events") == events_before + db3_holders
    with conn.cursor() as cur:
        cur.execute(db3_grant)
        assert cur.fetchone()[0] == "base_orchard_app_two_main"
        cur.execute(
            """
            SELECT target_schema, valid_to IS NULL, revoke_sync_run_id::text FROM ops.permission_grant_history
            WHERE principal_email='guest@example.test' AND resource_type='database' AND resource_id='db3'
            ORDER BY valid_from
            """
        )
        rows = cur.fetchall()
        assert rows == [
            ("base_orchard_app_two", False, r2.sync_run_id),
            ("base_orchard_app_two_main", True, None),
        ]
        cur.execute("SELECT observed_at FROM ops.permission_grant_events WHERE sync_run_id = %s LIMIT 1", (r2.sync_run_id,))
        t2 = cur.fetchone()[0]

    # Open history always agrees with the current grants table.
    assert _count(
        conn,
        """
        SELECT COUNT(*) FROM ops.permission_grants g
        JOIN ops.permission_grant_history h ON h.valid_to IS NULL AND h.source_system = g.source_system
          AND h.principal_email = g.principal_email AND h.resource_type = g.resource_type
          AND h.resource_id = g.resource_id
        WHERE g.target_schema IS DISTINCT FROM h.target_schema
        """,
    ) == 0

    point_in_time = """
        SELECT principal_email FROM ops.permission_grant_history
        WHERE target_schema = %s AND valid_from <= %s AND (valid_to IS NULL OR valid_to > %s)
        ORDER BY 1
    """
    with conn.cursor() as cur:
        cur.execute(point_in_time, ("base_orchard_app_two", t1, t1))
        old_before = [r[0] for r in cur.fetchall()]
        cur.execute(point_in_time, ("base_orchard_app_two", t2, t2))
        old_after = [r[0] for r in cur.fetchall()]
        cur.execute(point_in_time, ("base_orchard_app_two_main", t1, t1))
        new_before = [r[0] for r in cur.fetchall()]
        cur.execute(point_in_time, ("base_orchard_app_two_main", t2, t2))
        new_after = [r[0] for r in cur.fetchall()]
    assert "guest@example.test" in old_before and old_after == []
    assert new_before == [] and "guest@example.test" in new_after
    assert sorted(old_before) == sorted(new_after)

    # Display-only rename: open history updated in place, no new interval, no events.
    world["projects"][1]["name"] = "App Two Renamed"
    history_before = _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_history")
    events_before = _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events")
    r3 = _sync(client, conn)
    assert (r3.grants_added, r3.grants_revoked, r3.grants_changed) == (0, 0, 0)
    assert r3.metadata_updated > 0
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_history") == history_before
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events") == events_before
    assert _count(
        conn,
        """
        SELECT COUNT(*) FROM ops.permission_grants g
        JOIN ops.permission_grant_history h ON h.valid_to IS NULL AND h.source_system = g.source_system
          AND h.principal_email = g.principal_email AND h.resource_type = g.resource_type
          AND h.resource_id = g.resource_id
        WHERE (g.resource_name, g.target_schema, g.org_slug, g.project_slug)
              IS DISTINCT FROM (h.resource_name, h.target_schema, h.org_slug, h.project_slug)
        """,
    ) == 0

    # Steady state: nothing written to events or history.
    with conn.cursor() as cur:
        cur.execute("SELECT md5(string_agg(h::text, ',' ORDER BY h::text)) FROM ops.permission_grant_history h")
        history_digest = cur.fetchone()[0]
    r4 = _sync(client, conn)
    assert (r4.grants_added, r4.grants_revoked, r4.grants_changed, r4.metadata_updated) == (0, 0, 0, 0)
    assert _count(conn, "SELECT COUNT(*) FROM ops.permission_grant_events") == events_before
    with conn.cursor() as cur:
        cur.execute("SELECT md5(string_agg(h::text, ',' ORDER BY h::text)) FROM ops.permission_grant_history h")
        assert cur.fetchone()[0] == history_digest
    conn.close()


def test_cli_sync_permissions_accepts_orchard_api_url_after_subcommand(ephemeral_pg, monkeypatch, capsys):  # noqa: F811
    import runpy
    import sys

    dsn = _wh(ephemeral_pg, "perm_cli_url")
    monkeypatch.delenv("ORCHARD_SYNC_ENCRYPTION_KEY", raising=False)
    monkeypatch.setenv("ORCHARD_SYNC_WAREHOUSE_URL", dsn)
    world = _world()
    seen: list[str | None] = []

    def fake_from_env(cls, *, api_url=None, **_kw):
        seen.append(api_url)
        return FakeOrchardClient(world)

    monkeypatch.setattr(orchard_cli.OrchardApiClient, "from_env", classmethod(fake_from_env))

    # Top-level parser keeps its default when the subcommand omits the flag.
    parser = orchard_cli.build_parser()
    assert parser.parse_args(["sync-permissions"]).orchard_api_url is None
    assert parser.parse_args(["--orchard-api-url", "http://a.example.test", "sync-permissions"]).orchard_api_url == "http://a.example.test"

    script = Path(__file__).resolve().parents[1] / "scripts" / "orchard_sync.py"
    for argv in (
        ["sync-permissions", "--orchard-api-url", "http://orchard.example.test"],
        ["--orchard-api-url", "http://orchard.example.test", "sync-permissions"],
    ):
        monkeypatch.setattr(sys, "argv", [str(script), *argv])
        with pytest.raises(SystemExit) as exc:
            runpy.run_path(str(script), run_name="__main__")
        assert exc.value.code == 0
    assert seen == ["http://orchard.example.test", "http://orchard.example.test"]
    assert '"status": "ok"' in capsys.readouterr().out
