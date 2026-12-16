"""Per-person scoped warehouse access (orpheus_engine/defs/warehouse_access).

The real-Postgres tests build the production arrangement on a throwaway
cluster: a non-superuser sync login (``hc_warehouse_dagster``) that owns the
mirrored schemas and runs the reconcile, the roles from
``scripts/provision_warehouse_mcp_scoped_login.py`` applied as the superuser,
and ``hc_warehouse_mcp_scoped`` logging in to read through ``SET LOCAL ROLE``.
Every address below is made up.
"""

from __future__ import annotations

import json
import re
import threading
from datetime import timedelta

import dagster as dg
import psycopg2
import pytest
from psycopg2 import errors, sql

from orpheus_engine import permission_grants
from orpheus_engine.defs.warehouse_access import reconcile as ra
from orpheus_engine.defs.warehouse_access.reconcile import (
    LOGIN_ROLE,
    OWNER_ROLE,
    PERSON_SCHEMAS_TABLE,
    RUNS_TABLE,
    SELECT_ROLE,
    AccessConfig,
    compute_desired,
    role_name_for,
)
from orpheus_engine_tests import local_postgres
from scripts import provision_warehouse_mcp_scoped_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier

ALICE = "alice@example.org"
BOB = "Bob@Example.org "  # normalized to bob@example.org
CARA = "cara@example.org"
DAN = "dan@example.org"

ALPHA = "base_orchard_alpha"
BETA = "base_orchard_beta"
ONE = "base_airtable_one"
YSWS = "base_airtable_unified_ysws_projects_db"
AUDIT = "base_airtable_audit_logs"
SHARED = "marts_timeline"
# Owns the shared schema, as hc_warehouse_ops owns marts_timeline in production.
SHARED_OWNER = "timeline_owner"
CLOSED = ("ops", "private", "base_hcb", "marts_finance")
MANAGED = (ALPHA, BETA, ONE, YSWS, AUDIT)
BASES = {"appOne": ONE, "appYsws": YSWS}


# --- Pure logic -----------------------------------------------------------------------


def test_role_name_is_a_hash_of_the_normalized_email():
    role = role_name_for(BOB)
    assert role == role_name_for("bob@example.org")
    assert re.fullmatch(r"wh_u_[0-9a-f]{16}", role)
    assert "bob" not in role and "example" not in role


@pytest.mark.parametrize(
    "principal",
    ["invite_link:inv123", "public:share_link", "group:ugp1", "user:usr1", "not an email", "", "a@b"],
)
def test_compute_desired_rejects_non_person_principals(principal):
    state = compute_desired([("airtable", principal, ONE)], {ONE})
    assert state.people == {}
    assert state.stats["rows_rejected_principal"] == 1


@pytest.mark.parametrize(
    "source,schema,reason",
    [
        ("orchard", ONE, "rows_rejected_schema_pattern"),  # another source's prefix
        ("airtable", ALPHA, "rows_rejected_schema_pattern"),
        ("orchard", "ops", "rows_rejected_schema_pattern"),
        ("orchard", "base_hcb", "rows_rejected_schema_pattern"),
        ("airtable", "base_airtable_Mixed", "rows_rejected_schema_pattern"),
        ("slack", "base_orchard_alpha", "rows_rejected_schema_pattern"),
        ("orchard", "base_orchard_gone", "rows_rejected_schema_missing"),
    ],
)
def test_compute_desired_rejects_bad_schemas(source, schema, reason):
    state = compute_desired([(source, ALICE, schema)], {ALPHA, ONE, "ops", "base_hcb"})
    assert state.people == {}
    assert state.stats[reason] == 1


def test_compute_desired_groups_by_normalized_email():
    state = compute_desired(
        [("orchard", BOB, ALPHA), ("airtable", "bob@example.org", ONE), ("airtable", ALICE, ONE)],
        {ALPHA, ONE},
    )
    assert state.people == {"bob@example.org": frozenset({ALPHA, ONE}), ALICE: frozenset({ONE})}
    assert state.stats["people"] == 2 and state.stats["schemas"] == 2


def _empty_live(**overrides) -> ra.LiveState:
    fields = dict(
        managed_schemas={ALPHA, ONE}, shared_present=set(), roles={}, select_memberships={},
        login_memberships={}, other_memberships=set(), schema_privileges={}, relation_grants=set(),
        public_schema_privileges={},
    )
    fields.update(overrides)
    return ra.LiveState(**fields)


def test_usage_grants_go_one_statement_per_schema(monkeypatch):
    monkeypatch.setattr(ra, "ROLES_PER_STATEMENT", 2)
    roles = {f"wh_u_{i:016x}": frozenset({ALPHA}) for i in range(5)}
    roles["wh_u_" + "f" * 16] = frozenset({ONE})
    changes = ra.plan_role_changes(roles, _empty_live(), AccessConfig())
    usage = [c for c in changes if c.kind == "grant_usage"]
    assert [(c.schema, c.pairs) for c in usage] == [(ONE, 1), (ALPHA, 2), (ALPHA, 2), (ALPHA, 1)]
    assert ra._count(changes)["grant_usage"] == 6
    # A stale role's revokes come before it is dropped.
    stale = "wh_u_" + "e" * 16
    live = _empty_live(roles={stale: (False, True, False)}, schema_privileges={stale: {ALPHA: {"USAGE"}}})
    kinds = [c.kind for c in ra.plan_role_changes({}, live, AccessConfig())]
    assert kinds == ["revoke_usage", "drop_role"]


# --- The real-Postgres harness ----------------------------------------------------------


class Warehouse:
    def __init__(self, server: local_postgres.LocalPostgres):
        self.server = server

    def connect(self, user: str = "postgres"):
        return psycopg2.connect(self.server.dsn("wh", user=user))

    def run(self, statements: str, user: str = "postgres") -> None:
        conn = self.connect(user)
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(statements)
        finally:
            conn.close()

    def query(self, statement, params=None, user: str = "postgres"):
        conn = self.connect(user)
        try:
            with conn.cursor() as cur:
                cur.execute(statement, params)
                return cur.fetchall()
        finally:
            conn.close()

    def reconcile(self, config: AccessConfig = AccessConfig()) -> ra.ReconcileReport:
        conn = self.connect(OWNER_ROLE)
        try:
            return ra.reconcile(conn, config)
        finally:
            conn.close()

    def grant(self, source, email, resource_type, resource_id, grant_source, *, schema=None, role="member"):
        self.run_params(
            """
            INSERT INTO ops.permission_grants
                (source_system, principal_email, resource_type, resource_id, target_schema,
                 role, grant_source, first_seen_at, last_seen_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, NOW(), NOW())
            """,
            (source, email, resource_type, resource_id, schema, role, grant_source),
        )

    def revoke(self, email, resource_id=None):
        if resource_id is None:
            self.run_params("DELETE FROM ops.permission_grants WHERE principal_email = %s", (email,))
        else:
            self.run_params(
                "DELETE FROM ops.permission_grants WHERE principal_email = %s AND resource_id = %s",
                (email, resource_id),
            )

    def sync_run(self, source: str, *, status: str = "ok", age: str = "0 minutes", org_scope: str | None = None) -> None:
        """One finished ``ops.permission_sync_runs`` row for ``source``, ``age`` ago."""
        self.run_params(
            """
            INSERT INTO ops.permission_sync_runs (sync_run_id, source_system, org_scope, status, started_at, finished_at)
            VALUES (gen_random_uuid(), %s, %s, %s, NOW() - %s::interval - interval '1 minute', NOW() - %s::interval)
            """,
            (source, org_scope, status, age, age),
        )

    def run_params(self, statement, params):
        conn = self.connect(OWNER_ROLE)
        try:
            with conn.cursor() as cur:
                cur.execute(statement, params)
            conn.commit()
        finally:
            conn.close()

    def read_as(self, table: str, role: str | None) -> bool:
        """True if hc_warehouse_mcp_scoped (as role, if given) can read table; False if refused."""
        conn = self.connect(LOGIN_ROLE)
        try:
            with conn.cursor() as cur:
                if role:
                    cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
                schema, name = table.split(".")
                cur.execute(sql.SQL("SELECT count(*) FROM {}.{}").format(sql.Identifier(schema), sql.Identifier(name)))
                cur.fetchone()
            return True
        except errors.InsufficientPrivilege:
            return False
        finally:
            conn.close()

    def person_rows(self) -> dict[str, list[str]]:
        rows = self.query(f"SELECT principal_email, allowed_schemas FROM {PERSON_SCHEMAS_TABLE}")
        return {email: sorted(schemas) for email, schemas in rows}

    def usage(self, role: str) -> set[str]:
        rows = self.query(
            "SELECT n.nspname FROM pg_namespace n, aclexplode(n.nspacl) a "
            "WHERE a.grantee = to_regrole(%s) AND a.privilege_type = 'USAGE'",
            (role,),
        )
        return {r[0] for r in rows}


def _setup(pg: local_postgres.LocalPostgres, *, provisioned: bool = True) -> Warehouse:
    wh = Warehouse(pg)
    admin = psycopg2.connect(pg.dsn())
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute("CREATE DATABASE wh")
        cur.execute(f"CREATE ROLE {OWNER_ROLE} LOGIN")
        cur.execute(f"CREATE ROLE {SHARED_OWNER} LOGIN")
    admin.close()
    wh.run(f"GRANT CREATE ON DATABASE wh TO {OWNER_ROLE}, {SHARED_OWNER}")
    # The sync login owns every mirrored and hidden schema, as in production.
    statements = []
    for schema in (*MANAGED, *CLOSED):
        statements.append(f"CREATE SCHEMA {schema}; CREATE TABLE {schema}.t (id int); INSERT INTO {schema}.t VALUES (1);")
    statements.append("ALTER TABLE private.t ENABLE ROW LEVEL SECURITY;")
    wh.run("\n".join(statements), user=OWNER_ROLE)
    # Another login owns the shared schema; the sync login cannot grant on it.
    wh.run(
        f"CREATE SCHEMA {SHARED}; CREATE TABLE {SHARED}.t (id int); INSERT INTO {SHARED}.t VALUES (1);"
        f"CREATE FUNCTION {SHARED}.events() RETURNS SETOF int LANGUAGE sql AS 'SELECT 1';",
        user=SHARED_OWNER,
    )
    conn = wh.connect(OWNER_ROLE)
    permission_grants.ensure_permission_schema(conn)
    with conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE ops.airtable_sync_state (base_id text, table_id text, target_schema text, "
            "PRIMARY KEY (base_id, table_id))"
        )
        for base_id, schema in BASES.items():
            for table_id in ("tbl1", "tbl2"):
                cur.execute("INSERT INTO ops.airtable_sync_state VALUES (%s, %s, %s)", (base_id, table_id, schema))
    conn.commit()
    conn.close()
    # Both permission syncs just finished: the reconcile refuses to run on stale ones.
    for source in (ra.ORCHARD, ra.AIRTABLE):
        wh.sync_run(source)
    if provisioned:
        wh.run(provision.render_setup_sql(_scram_sha256_verifier("unused-local-password")))
        # What orpheus_engine/timeline/install.py grants the select role, as the schema's owner.
        wh.run(
            f"GRANT USAGE ON SCHEMA {SHARED} TO {SELECT_ROLE};"
            f"GRANT SELECT ON {SHARED}.t TO {SELECT_ROLE};"
            f"GRANT EXECUTE ON FUNCTION {SHARED}.events() TO {SELECT_ROLE};",
            user=SHARED_OWNER,
        )
    return wh


@pytest.fixture
def pg(tmp_path):
    if not local_postgres.available():
        pytest.skip("PostgreSQL server binaries are not installed")
    server = local_postgres.start(tmp_path / "pg")
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture
def wh(pg):
    return _setup(pg)


def _grant_everyone(wh: Warehouse) -> None:
    """Alice: Orchard project member and an Airtable base collaborator. Bob: the YSWS base
    through a group's workspace. Cara and Dan: only grant types that must never count."""
    wh.grant("orchard", ALICE, "database", "db-alpha", "project_member", schema=ALPHA, role="admin")
    wh.grant("orchard", ALICE, "project", "proj-alpha", "project_member")
    wh.grant("airtable", ALICE, "base", "appOne", "base_collaborator", role="read")
    wh.grant("airtable", "group:ugpYsws", "base", "appYsws", "group_workspace_collaborator", role="edit")
    wh.run_params(
        """
        INSERT INTO ops.permission_group_members
            (source_system, group_id, member_id, member_email, valid_from, open_sync_run_id)
        VALUES ('airtable', 'ugpYsws', 'usrBob', %s, NOW(), gen_random_uuid())
        """,
        (BOB.strip().lower(),),
    )
    # Every excluded grant type, each pointing at a real, mapped schema, each for
    # its own address (one grant row per principal and resource).
    excluded = [
        ("airtable", "invite_link:inv1", "base", "appOne", "invite_link", None, "read"),
        ("airtable", "public:share_link", "share_link", "shr1", "share_link", None, "read"),
        ("airtable", "user:usr9", "base", "appOne", "base_collaborator", None, "read"),
        ("airtable", "pending@example.org", "base", "appOne", "pending_invite", None, "read"),
        ("airtable", "interface@example.org", "interface", "appOne", "interface_collaborator", None, "read"),
        ("airtable", "gic@example.org", "interface", "appYsws", "group_interface_collaborator", None, "read"),
        ("airtable", "gic-base@example.org", "base", "appYsws", "group_interface_collaborator", None, "read"),
        ("airtable", "iface-base@example.org", "base", "appYsws", "interface", None, "read"),
        ("airtable", "share@example.org", "base", "appYsws", "share_link", None, "read"),
        ("airtable", "invite@example.org", "base", "appYsws", "invite_link", None, "read"),
        ("airtable", "ent@example.org", "enterprise_account", "ent1", "enterprise_member", None, "member"),
        ("airtable", "entadmin@example.org", "base", "appOne", "enterprise_admin", None, "owner"),
        ("airtable", "workspace@example.org", "workspace", "appOne", "workspace_collaborator", None, "owner"),
        ("orchard", CARA, "organization", "org1", "org_membership", None, "owner"),
        ("orchard", CARA, "database", "db-beta", "org_membership", BETA, "owner"),
        ("orchard", DAN, "database", "db-beta", "project_member", BETA, "guest"),
        ("orchard", "project@example.org", "project", "proj-beta", "project_member", BETA, "admin"),
        ("airtable", "unsynced@example.org", "base", "appNotSynced", "base_collaborator", None, "read"),
        ("orchard", "opsdb@example.org", "database", "db-ops", "org_admin", "ops", "owner"),
    ]
    for source, email, rtype, rid, grant_source, schema, role in excluded:
        wh.grant(source, email, rtype, rid, grant_source, schema=schema, role=role)


# --- Grants -----------------------------------------------------------------------------


def test_reconcile_grants_only_allow_listed_schemas(wh):
    _grant_everyone(wh)
    report = wh.reconcile()
    assert report.status == "success"
    alice, bob = role_name_for(ALICE), role_name_for(BOB)
    assert wh.person_rows() == {ALICE: sorted([ALPHA, ONE]), "bob@example.org": [YSWS]}
    # Each reads the shared schema through the select role's USAGE, not a grant of its own.
    assert wh.usage(alice) == {ALPHA, ONE}
    assert wh.usage(bob) == {YSWS}
    roles = {r[0] for r in wh.query("SELECT rolname FROM pg_roles WHERE rolname LIKE 'wh\\_u\\_%'")}
    assert roles == {alice, bob}  # everyone else holds only excluded grants
    assert wh.usage(SELECT_ROLE) == {SHARED} and wh.usage(LOGIN_ROLE) == set()
    stats = report.stats
    assert stats["people"] == 2
    assert stats["rows_rejected_principal"] == 1  # user:usr9, a base collaborator with no email
    assert stats["rows_rejected_schema_pattern"] == 1  # the Orchard grant mapped to ops


def test_no_email_appears_in_any_role_name(wh):
    _grant_everyone(wh)
    wh.reconcile()
    names = [r[0] for r in wh.query("SELECT rolname FROM pg_roles")]
    assert not [n for n in names if "@" in n or "example" in n or "alice" in n or "bob" in n]


def test_login_and_person_roles_read_only_what_they_may(wh):
    _grant_everyone(wh)
    wh.reconcile()
    alice, bob = role_name_for(ALICE), role_name_for(BOB)
    for schema in (*MANAGED, *CLOSED, SHARED):
        assert not wh.read_as(f"{schema}.t", None), f"the login read {schema} as itself"
    expect = {alice: {ALPHA, ONE, SHARED}, bob: {YSWS, SHARED}}
    for role, allowed in expect.items():
        for schema in (*MANAGED, *CLOSED, SHARED):
            assert wh.read_as(f"{schema}.t", role) == (schema in allowed), (role, schema)
    # The shared schema's function too, through the select role's EXECUTE.
    conn = wh.connect(LOGIN_ROLE)
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(alice)))
        cur.execute(f"SELECT * FROM {SHARED}.events()")
        assert cur.fetchall() == [(1,)]
    conn.close()


@pytest.mark.parametrize("target", [SELECT_ROLE, OWNER_ROLE, "pg_read_all_data", "postgres"])
def test_login_cannot_become_any_other_role(wh, target):
    _grant_everyone(wh)
    wh.reconcile()
    conn = wh.connect(LOGIN_ROLE)
    try:
        with conn.cursor() as cur, pytest.raises(errors.InsufficientPrivilege):
            cur.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(target)))
    finally:
        conn.close()


def test_second_reconcile_is_a_no_op_and_runs_are_recorded(wh):
    _grant_everyone(wh)
    first = wh.reconcile()
    assert first.changes > 0
    updated = wh.query(f"SELECT principal_email, updated_at FROM {PERSON_SCHEMAS_TABLE} ORDER BY 1")
    second = wh.reconcile()
    assert second.status == "success"
    assert second.changes == 0 and second.stats["person_rows_written"] == 0
    assert wh.query(f"SELECT principal_email, updated_at FROM {PERSON_SCHEMAS_TABLE} ORDER BY 1") == updated
    runs = wh.query(f"SELECT run_id::text, status, finished_at IS NOT NULL, stats, error FROM {RUNS_TABLE} ORDER BY started_at")
    assert [(r[0], r[1], r[2], r[4]) for r in runs] == [
        (first.run_id, "success", True, None),
        (second.run_id, "success", True, None),
    ]
    assert runs[1][3]["changes"] == 0 and runs[0][3]["people"] == 2


def test_revoked_grants_close_on_the_next_reconcile_and_drop_the_role(wh):
    _grant_everyone(wh)
    wh.reconcile()
    alice = role_name_for(ALICE)
    wh.revoke(ALICE, "appOne")
    assert wh.reconcile().status == "success"
    assert wh.usage(alice) == {ALPHA}
    assert not wh.read_as(f"{ONE}.t", alice)
    assert wh.person_rows()[ALICE] == [ALPHA]

    wh.revoke(ALICE)
    assert wh.reconcile().status == "success"
    assert wh.query("SELECT count(*) FROM pg_roles WHERE rolname = %s", (alice,)) == [(0,)]
    assert ALICE not in wh.person_rows()
    assert wh.query(
        "SELECT count(*) FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member WHERE r.rolname = %s",
        (LOGIN_ROLE,),
    ) == [(1,)]  # only Bob's role is left


def test_group_membership_end_revokes_the_group_grant(wh):
    _grant_everyone(wh)
    wh.reconcile()
    wh.run_params("UPDATE ops.permission_group_members SET valid_to = NOW()", None)
    wh.reconcile()
    assert "bob@example.org" not in wh.person_rows()
    assert wh.query("SELECT count(*) FROM pg_roles WHERE rolname = %s", (role_name_for(BOB),)) == [(0,)]


def test_drift_is_revoked(wh):
    _grant_everyone(wh)
    wh.reconcile()
    alice = role_name_for(ALICE)
    wh.run(
        f"GRANT USAGE ON SCHEMA {BETA} TO {alice};"
        f"GRANT USAGE ON SCHEMA {AUDIT} TO {SELECT_ROLE};"
        f"GRANT USAGE ON SCHEMA {YSWS} TO PUBLIC;"
        f"GRANT SELECT ON ops.permission_grants TO {alice};"
        f"GRANT CREATE ON SCHEMA {ALPHA} TO {alice};",
        user=OWNER_ROLE,
    )
    report = wh.reconcile()
    # CREATE on an allowed schema: revoke all, then grant USAGE again (two statements).
    assert report.status == "success" and report.changes == 6, report.stats
    assert wh.usage(alice) == {ALPHA, ONE}
    assert wh.usage(SELECT_ROLE) == {SHARED}
    assert not wh.read_as(f"{YSWS}.t", alice) and not wh.read_as(f"{BETA}.t", alice)
    assert wh.reconcile().changes == 0


# --- Upstream permission syncs --------------------------------------------------------------


def test_stale_upstream_sources_is_pure():
    max_age = ra.PERMISSION_SYNC_MAX_AGE
    assert ra.stale_upstream_sources({"orchard": timedelta(minutes=5), "airtable": timedelta(0)}) == []
    assert ra.stale_upstream_sources({"orchard": max_age + timedelta(seconds=1), "airtable": None}) == [
        "orchard", "airtable",
    ]
    assert ra.stale_upstream_sources({"orchard": max_age}) == ["airtable"]  # at the limit is fresh; a missing source is stale


def test_stale_permission_sync_fails_the_reconcile(wh):
    _grant_everyone(wh)
    assert wh.reconcile().status == "success"
    alice = role_name_for(ALICE)
    wh.revoke(ALICE, "appOne")
    # The newest ok Orchard run is three hours old; a later failed run does not count.
    wh.run_params("DELETE FROM ops.permission_sync_runs WHERE source_system = 'orchard'", None)
    wh.sync_run(ra.ORCHARD, age="3 hours")
    wh.sync_run(ra.ORCHARD, status="error")
    # Nor does a fresh run scoped to one org: every other grant is still three hours old.
    wh.sync_run(ra.ORCHARD, org_scope="org_scoped")
    with pytest.raises(ra.UpstreamStaleError, match="upstream_stale:orchard"):
        wh.reconcile()
    latest = wh.query(f"SELECT status, error, stats FROM {RUNS_TABLE} ORDER BY started_at DESC LIMIT 1")[0]
    assert latest[:2] == ("failed", "upstream_stale:orchard")
    assert set(latest[2]["permission_sync_age_seconds"]) == {"orchard", "airtable"}
    assert wh.query(f"SELECT count(*) FROM {RUNS_TABLE} WHERE status = 'success'") == [(1,)]
    # Nothing is dropped or emptied: warehouse-mcp refuses scoped callers once the
    # last success is too old instead.
    assert wh.usage(alice) == {ALPHA, ONE}
    assert wh.person_rows()[ALICE] == sorted([ALPHA, ONE])

    # A fresh Orchard run lets the reconcile apply the revoke.
    wh.sync_run(ra.ORCHARD)
    assert wh.reconcile().status == "success"
    assert wh.usage(alice) == {ALPHA}


def test_a_source_that_never_synced_fails_the_reconcile(wh):
    wh.run_params("DELETE FROM ops.permission_sync_runs WHERE source_system = 'airtable'", None)
    with pytest.raises(ra.UpstreamStaleError) as raised:
        wh.reconcile()
    assert str(raised.value) == "upstream_stale:airtable"
    wh.run_params("DELETE FROM ops.permission_sync_runs", None)
    with pytest.raises(ra.UpstreamStaleError) as raised:
        wh.reconcile()
    assert str(raised.value) == "upstream_stale:orchard,airtable"
    assert [r[0] for r in wh.query(f"SELECT status FROM {RUNS_TABLE}")] == ["failed", "failed"]


def test_a_locked_reconcile_skips_even_with_stale_upstream(wh):
    wh.run_params("DELETE FROM ops.permission_sync_runs", None)
    holder = wh.connect(OWNER_ROLE)
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (ra.lock_key(),))
    try:
        assert wh.reconcile().status == "skipped"
    finally:
        holder.close()


def test_job_fails_on_stale_upstream(wh, monkeypatch):
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    wh.run_params("UPDATE ops.permission_sync_runs SET finished_at = finished_at - interval '3 hours'", None)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", wh.server.dsn("wh", user=OWNER_ROLE))
    monkeypatch.delenv(access_defs.OWNER_ROLE_ENV, raising=False)
    result = access_defs.warehouse_access_reconcile_job.execute_in_process(
        instance=dg.DagsterInstance.ephemeral(), raise_on_error=False
    )
    assert not result.success
    assert wh.query(f"SELECT status, error FROM {RUNS_TABLE} WHERE run_id = %s", (result.run_id,)) == [
        ("failed", "upstream_stale:orchard,airtable")
    ]


# --- Table and schema churn ----------------------------------------------------------------


def test_orchard_swap_keeps_select_for_the_scoped_role(wh):
    from orpheus_engine.defs.orchard_sync.engine import _swap_stage_into_target
    from orpheus_engine.defs.orchard_sync.introspect import TableMetadata

    _grant_everyone(wh)
    wh.reconcile()
    alice = role_name_for(ALICE)
    assert wh.read_as(f"{ALPHA}.t", alice)
    conn = wh.connect(OWNER_ROLE)
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE ops.stage_t (id int); INSERT INTO ops.stage_t VALUES (1), (2)")
        meta = TableMetadata(ALPHA, "t", (), {}, (), frozenset(), "hash")
        _swap_stage_into_target(cur, ALPHA, "t", "stage_t", meta)
    conn.commit()
    conn.close()
    assert wh.read_as(f"{ALPHA}.t", alice)
    assert wh.query(f"SELECT count(*) FROM {ALPHA}.t") == [(2,)]


def test_new_table_inherits_select_through_default_privileges(wh):
    _grant_everyone(wh)
    wh.reconcile()
    wh.run(f"CREATE TABLE {ONE}.new_table (id int)", user=OWNER_ROLE)
    assert wh.read_as(f"{ONE}.new_table", role_name_for(ALICE))
    assert not wh.read_as(f"{ONE}.new_table", role_name_for(BOB))


def test_recreated_schema_is_closed_until_the_next_reconcile(wh):
    _grant_everyone(wh)
    wh.reconcile()
    alice = role_name_for(ALICE)
    wh.run(f"DROP SCHEMA {ONE} CASCADE; CREATE SCHEMA {ONE}; CREATE TABLE {ONE}.t (id int)", user=OWNER_ROLE)
    assert not wh.read_as(f"{ONE}.t", alice)
    assert ONE not in wh.usage(alice)
    report = wh.reconcile()
    assert report.status == "success" and report.changes == 3  # SELECT, default privileges, USAGE
    assert wh.read_as(f"{ONE}.t", alice)


def test_a_missing_schema_is_never_granted_and_opens_once_created(wh):
    wh.run("INSERT INTO ops.airtable_sync_state VALUES ('appNew', 'tbl1', 'base_airtable_new')", user=OWNER_ROLE)
    wh.grant("airtable", ALICE, "base", "appNew", "base_collaborator")
    report = wh.reconcile()
    assert report.stats["rows_rejected_schema_missing"] == 1
    assert wh.person_rows() == {}
    wh.run("CREATE SCHEMA base_airtable_new; CREATE TABLE base_airtable_new.t (id int)", user=OWNER_ROLE)
    wh.reconcile()
    assert wh.read_as("base_airtable_new.t", role_name_for(ALICE))


def test_a_table_locked_by_a_sync_stays_closed_until_the_next_run(wh):
    _grant_everyone(wh)
    wh.reconcile()
    # Created outside the default privileges, as a swap from another schema would be.
    wh.run(f"CREATE TABLE {ONE}.busy (id int); REVOKE ALL ON {ONE}.busy FROM {SELECT_ROLE}", user=OWNER_ROLE)
    holder = wh.connect(OWNER_ROLE)
    with holder.cursor() as cur:
        cur.execute(f"LOCK TABLE {ONE}.busy IN ACCESS EXCLUSIVE MODE")
    conn = psycopg2.connect(wh.server.dsn("wh", user=OWNER_ROLE), options="-c lock_timeout=300")
    try:
        report = ra.reconcile(conn)
    finally:
        conn.close()
        holder.rollback()
        holder.close()
    alice = role_name_for(ALICE)
    assert report.status == "success"
    assert report.stats["select_grants_pending"] == {"table_select": 1}
    assert wh.read_as(f"{ONE}.t", alice) and not wh.read_as(f"{ONE}.busy", alice)
    report = wh.reconcile()
    assert report.stats["select_grants"] == {"table_select": 1} and report.stats["select_grants_pending"] == {}
    assert wh.read_as(f"{ONE}.busy", alice)


# --- Locking and prerequisites -------------------------------------------------------------


def test_a_second_reconcile_skips_while_one_holds_the_lock(wh):
    holder = wh.connect(OWNER_ROLE)
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (ra.lock_key(),))
    try:
        report = wh.reconcile()
    finally:
        holder.close()
    assert report.status == "skipped"
    assert wh.query(f"SELECT status FROM {RUNS_TABLE} WHERE run_id = %s", (report.run_id,)) == [("skipped",)]
    assert wh.reconcile().status == "success"


def test_an_abandoned_run_is_closed_by_the_next(wh):
    conn = wh.connect(OWNER_ROLE)
    ra.ensure_tables(conn)
    conn.close()
    wh.run(f"INSERT INTO {RUNS_TABLE} (run_id, status) VALUES (gen_random_uuid(), 'running')", user=OWNER_ROLE)
    wh.reconcile()
    statuses = sorted(r[0] for r in wh.query(f"SELECT status FROM {RUNS_TABLE}"))
    assert statuses == ["abandoned", "success"]


def test_reconcile_fails_and_records_it_without_the_provisioned_roles(pg):
    wh = _setup(pg, provisioned=False)
    with pytest.raises(ra.PrerequisiteError) as raised:
        wh.reconcile()
    assert "hc_warehouse_scoped_select does not exist" in str(raised.value)
    assert "lacks CREATEROLE" in str(raised.value)
    rows = wh.query(f"SELECT status, error FROM {RUNS_TABLE}")
    assert rows[0][0] == "failed" and "PrerequisiteError" in rows[0][1]


def test_concurrent_reconciles_never_both_apply(wh):
    _grant_everyone(wh)
    results: list[str] = []

    def worker():
        results.append(wh.reconcile().status)

    threads = [threading.Thread(target=worker) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert "success" in results and set(results) <= {"success", "skipped"}
    assert wh.reconcile().changes == 0


def test_plan_is_read_only(wh):
    _grant_everyone(wh)
    conn = wh.connect(OWNER_ROLE)
    conn.set_session(readonly=True)
    desired, live, changes, gaps, ungrantable = ra.plan(conn)
    conn.close()
    assert len(desired.people) == 2 and changes and gaps and ungrantable == 0
    assert wh.query("SELECT count(*) FROM pg_roles WHERE rolname LIKE 'wh\\_u\\_%'") == [(0,)]


# --- Provisioning script -------------------------------------------------------------------


def test_render_sql_never_grants_read_all_and_keeps_password_out_of_grants_sql():
    verifier = _scram_sha256_verifier("x")
    setup = provision.render_setup_sql(verifier)
    assert "NOINHERIT" in setup and "CONNECTION LIMIT 12" in setup
    assert "GRANT pg_read_all_data" not in setup
    assert f'ALTER ROLE "{OWNER_ROLE}" CREATEROLE;' in setup
    assert f'GRANT "{SELECT_ROLE}" TO "{OWNER_ROLE}" WITH ADMIN TRUE, INHERIT FALSE, SET FALSE;' in setup
    assert "log_statement = 'none'" in setup
    grants = provision.render_setup_sql(None)
    assert "PASSWORD" not in grants and "SCRAM" not in grants


def test_provision_script_renders_applies_and_verifies(pg, tmp_path):
    wh = _setup(pg, provisioned=False)
    env_file = tmp_path / "source.env"
    env_file.write_text(f"WAREHOUSE_COOLIFY_URL={pg.dsn('wh', user='someone', password='old')}\n")
    sql_file, staged = tmp_path / "setup.sql", tmp_path / "staged.env"
    assert provision.main(["--env-file", str(env_file), "--render-sql-file", str(sql_file), "--write-env-file", str(staged)]) == 0
    assert oct(staged.stat().st_mode & 0o777) == "0o600" and oct(sql_file.stat().st_mode & 0o777) == "0o600"
    staged_text = staged.read_text()
    assert staged_text.startswith(f"{provision.URL_ENV_VAR}=postgresql://{LOGIN_ROLE}:")
    password = re.search(rf"{LOGIN_ROLE}:([^@]+)@", staged_text).group(1)
    assert password not in sql_file.read_text()
    wh.run(sql_file.read_text())

    # Before a reconcile the login holds no person's role: verify says so and fails.
    assert provision.main(["--env-file", str(staged), "--verify"]) == 1
    _grant_everyone(wh)
    wh.reconcile()
    assert provision.main(["--env-file", str(staged), "--verify"]) == 0

    # The grants-only SQL is idempotent and leaves everything passing.
    grants_file = tmp_path / "grants.sql"
    assert provision.main(["--env-file", str(env_file), "--render-grants-sql-file", str(grants_file)]) == 0
    wh.run(grants_file.read_text())
    assert provision.main(["--env-file", str(staged), "--verify"]) == 0
    assert wh.reconcile().changes == 0


def test_verify_catches_a_login_that_can_read_everything(pg, tmp_path):
    wh = _setup(pg)
    _grant_everyone(wh)
    wh.reconcile()
    wh.run(f"GRANT pg_read_all_data TO {LOGIN_ROLE}")
    staged = tmp_path / "staged.env"
    staged.write_text(f"{provision.URL_ENV_VAR}={pg.dsn('wh', user=LOGIN_ROLE)}\n")
    failures = provision.verify_login(pg.dsn("wh", user=LOGIN_ROLE))
    assert any("pg_read_all_data" in f for f in failures)
    wh.run(f"REVOKE pg_read_all_data FROM {LOGIN_ROLE}; GRANT USAGE ON SCHEMA ops TO {LOGIN_ROLE}", user="postgres")
    failures = provision.verify_login(pg.dsn("wh", user=LOGIN_ROLE))
    assert any("hidden ops" in f for f in failures)


# --- Dagster definitions ---------------------------------------------------------------------


def test_job_schedule_and_sensor_are_registered():
    from orpheus_engine.definitions import defs
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    job = defs.resolve_job_def(access_defs.JOB_NAME)
    assert job.tags["dagster/max_retries"] == "0"
    assert job.tags["orpheus/serial-job"] == access_defs.JOB_NAME
    schedule = defs.resolve_schedule_def("warehouse_access_reconcile_schedule")
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING
    assert schedule.cron_schedule == "7,22,37,52 * * * *"
    sensor = defs.resolve_sensor_def("warehouse_access_after_permission_sync_sensor")
    assert sensor.default_status == dg.DefaultSensorStatus.RUNNING
    all_keys = defs.resolve_asset_graph().get_all_asset_keys()
    assert set(access_defs.PERMISSION_SYNC_KEYS) <= all_keys


def test_sensor_requests_one_run_per_new_permission_sync():
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    sensor = access_defs.warehouse_access_after_permission_sync_sensor
    with dg.instance_for_test() as instance:
        result = sensor(dg.build_sensor_context(instance=instance))
        assert isinstance(result, dg.SkipReason)

        instance.report_runless_asset_event(dg.AssetMaterialization("orchard_permissions_sync"))
        ctx = dg.build_sensor_context(instance=instance)
        request = sensor(ctx)
        assert isinstance(request, dg.RunRequest)
        assert request.tags["orpheus/trigger"] == "orchard_permissions_sync"
        cursor = ctx.cursor

        ctx = dg.build_sensor_context(instance=instance, cursor=cursor)
        assert isinstance(sensor(ctx), dg.SkipReason)

        instance.report_runless_asset_event(dg.AssetMaterialization("airtable_permissions_sync"))
        ctx = dg.build_sensor_context(instance=instance, cursor=cursor)
        request = sensor(ctx)
        assert isinstance(request, dg.RunRequest)
        assert request.tags["orpheus/trigger"] == "airtable_permissions_sync"
        assert json.loads(ctx.cursor).keys() == {"orchard_permissions_sync", "airtable_permissions_sync"}


def test_job_runs_against_the_warehouse(wh, monkeypatch):
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    _grant_everyone(wh)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", wh.server.dsn("wh", user=OWNER_ROLE))
    monkeypatch.delenv(access_defs.OWNER_ROLE_ENV, raising=False)
    result = access_defs.warehouse_access_reconcile_job.execute_in_process(instance=dg.DagsterInstance.ephemeral())
    assert result.success
    assert ALICE in wh.person_rows()
    status = wh.query(f"SELECT status FROM {RUNS_TABLE} WHERE run_id = %s", (result.run_id,))
    assert status == [("success",)]


def test_owner_role_is_configurable(pg, monkeypatch):
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    wh = _setup(pg)
    with pytest.raises(ra.PrerequisiteError, match="role no_such_role does not exist"):
        wh.reconcile(AccessConfig(owner_role="no_such_role"))
    monkeypatch.setenv(access_defs.OWNER_ROLE_ENV, "another_owner")
    assert access_defs.config_from_env().owner_role == "another_owner"
    monkeypatch.delenv(access_defs.OWNER_ROLE_ENV)
    assert access_defs.config_from_env().owner_role == OWNER_ROLE


def test_dry_run_works_before_provisioning_from_another_login(pg, tmp_path, capsys):
    from scripts import warehouse_access_dry_run as dry

    wh = _setup(pg, provisioned=False)
    _grant_everyone(wh)
    wh.run("CREATE ROLE reader LOGIN; GRANT pg_read_all_data TO reader")
    env_file = tmp_path / "agent.env"
    env_file.write_text(f"WAREHOUSE_COOLIFY_URL={pg.dsn('wh', user='reader')}\n")
    assert dry.main(["--env-file", str(env_file), "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["desired"]["people"] == 2
    assert result["relations_other_owner"] == 2  # the shared schema's table and function: its owner grants them
    assert result["planned_select_grants"]["table_select"] == len(MANAGED)
    assert result["planned_select_grants"]["default_tables"] == len(MANAGED) + 1


def test_dry_run_script_prints_counts_and_changes_nothing(wh, tmp_path, capsys):
    from scripts import warehouse_access_dry_run as dry

    _grant_everyone(wh)
    env_file = tmp_path / "agent.env"
    env_file.write_text(f"WAREHOUSE_COOLIFY_URL={wh.server.dsn('wh', user=OWNER_ROLE)}\n")
    assert dry.main(["--env-file", str(env_file), "--json"]) == 0
    out = capsys.readouterr().out
    assert "@" not in out and "wh_u_" not in out
    result = json.loads(out)
    assert result["desired"]["people"] == 2
    assert result["unified_ysws_projects_db"] == {"schema_exists": True, "people": 1}
    assert result["shared_schemas_present"] == [SHARED]
    assert result["planned_role_changes"]["create_role"] == 2
    assert result["upstream_stale"] == [] and set(result["permission_sync_age_seconds"]) == {"orchard", "airtable"}
    included = {(r["source_system"], r["grant_source"]) for r in result["grant_breakdown"] if r["included"]}
    assert ("airtable", "invite_link") not in included and ("orchard", "org_membership") not in included
    assert wh.query("SELECT count(*) FROM pg_roles WHERE rolname LIKE 'wh\\_u\\_%'") == [(0,)]
    assert dry.main(["--env-file", str(env_file)]) == 0
    assert "@" not in capsys.readouterr().out


def test_dry_run_from_another_login_after_a_reconcile_plans_nothing(wh, tmp_path, capsys):
    # The owner's ADMIN on the roles it created is how it manages them, not drift,
    # even when the dry run logs in as someone else.
    from scripts import warehouse_access_dry_run as dry

    _grant_everyone(wh)
    assert wh.reconcile().status == "success"
    wh.run("CREATE ROLE reader LOGIN; GRANT pg_read_all_data TO reader")
    env_file = tmp_path / "agent.env"
    env_file.write_text(f"WAREHOUSE_COOLIFY_URL={wh.server.dsn('wh', user='reader')}\n")
    assert dry.main(["--env-file", str(env_file), "--json"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["planned_role_changes"] == {} and result["planned_select_grants"] == {}


def test_reconcile_fails_when_public_executable_function_exists_outside_pg_catalog(wh):
    _grant_everyone(wh)
    wh.run(
        """
        CREATE FUNCTION public.util_schema_markdown(p_schema text, p_sample int DEFAULT 3, p_max int DEFAULT 200)
        RETURNS text LANGUAGE plpgsql SECURITY INVOKER AS $$ BEGIN RETURN p_schema; END; $$;
        CREATE FUNCTION public.util_introspect_schema(p_schema text, p_sample int DEFAULT 3)
        RETURNS text LANGUAGE plpgsql SECURITY INVOKER AS $$ BEGIN RETURN p_schema; END; $$;
        """
    )
    with pytest.raises(ra.PrerequisiteError, match="util_schema_markdown"):
        wh.reconcile()

    # The provisioning SQL revokes EXECUTE from PUBLIC on both legacy helpers.
    wh.run(provision.render_setup_sql(None))
    assert wh.reconcile().status == "success"
    assert wh.query(
        """
        SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = 'public' AND p.proname LIKE 'util\\_%'
          AND has_function_privilege('public', p.oid, 'EXECUTE')
        """
    ) == [(0,)]

    # Another non-extension PUBLIC-executable function in public also fails the invariant.
    wh.run("CREATE FUNCTION public.custom_helper() RETURNS int LANGUAGE sql AS 'SELECT 1'")
    with pytest.raises(ra.PrerequisiteError, match="custom_helper"):
        wh.reconcile()
    wh.run("REVOKE EXECUTE ON FUNCTION public.custom_helper() FROM PUBLIC")
    assert wh.reconcile().status == "success"

    # A PUBLIC-executable function in another PUBLIC-usable schema also fails.
    wh.run(
        "CREATE SCHEMA other_public; GRANT USAGE ON SCHEMA other_public TO PUBLIC; "
        "CREATE FUNCTION other_public.leak() RETURNS int LANGUAGE sql AS 'SELECT 1'"
    )
    with pytest.raises(ra.PrerequisiteError, match="other_public.leak"):
        wh.reconcile()
    wh.run("REVOKE USAGE ON SCHEMA other_public FROM PUBLIC")
    assert wh.reconcile().status == "success"


def test_allowlisted_extension_functions_in_public_pass_prerequisites(wh):
    _grant_everyone(wh)
    wh.run("CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA public")
    assert wh.reconcile().status == "success"
