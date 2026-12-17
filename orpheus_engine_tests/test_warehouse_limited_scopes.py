"""Limited permission scopes (orpheus_engine/defs/warehouse_access/limited_scopes.py).

The real-Postgres tests reuse the production arrangement from
test_warehouse_access.py (the sync login owns the sources and runs the job, the
scoped login reads through SET LOCAL ROLE), add the source tables with their
production column lists (limited_scope_sources.py), and check what the scope's
role can and cannot reach. Every row and address is made up.
"""

from __future__ import annotations

import re

import dagster as dg
import pytest
from psycopg2 import errors, sql

from orpheus_engine.defs.warehouse_access import limited_scopes as ls
from orpheus_engine.defs.warehouse_access import reconcile as ra
from orpheus_engine.defs.warehouse_access.reconcile import LOGIN_ROLE, OWNER_ROLE, SELECT_ROLE
from orpheus_engine_tests import limited_scope_sources as sources
from orpheus_engine_tests.test_warehouse_access import (  # noqa: F401 (fixtures)
    ALICE,
    ALPHA,
    ONE,
    SHARED,
    SHARED_OWNER,
    _grant_everyone,
    _setup,
    pg,
)

SCOPE = ls.SCOPES_BY_NAME["ai_education_research"]
ROLE = SCOPE.role
SCHEMA = SCOPE.schema
SUBJECT_EMAIL = "researcher.subject@example.org"


# --- The definition ------------------------------------------------------------------------


def test_scope_names_follow_the_rules():
    assert ROLE == "wh_s_ai_education_research"
    assert SCHEMA == "marts_scope_ai_education_research"
    assert ls.ROLE_RE.match(ROLE)
    # Never confused with the per-person roles the reconcile manages (and drops).
    assert not ROLE.startswith(ra.ROLE_PREFIX)
    assert not re.match(ra.MANAGED_SCHEMA_RE, SCHEMA)
    for bad in ("", "AI", "x", "has space", "drop;table", "a" * 50):
        with pytest.raises(ValueError):
            ls.LimitedScope(bad, "d", ())


def _exposed_names(relation: ls.Relation) -> set[str]:
    return {c.name for c in relation.columns}


def test_no_forbidden_column_is_exposed_or_read_except_through_a_reviewed_transform():
    by_source = {r.source: r for r in SCOPE.relations}
    # Reading a forbidden column is allowed only to derive these (never the value itself).
    transforms = {
        ("base_hackatime.heartbeats", "entity"): "entity_extension",
        ("base_hackatime.email_addresses", "email"): "person_key",
        ("derived_unified.hack_clubbers", "email"): "person_key",
        ("base_airtable_unified_ysws_projects_db.approved_projects", "email"): "person_key",
        ("base_airtable_unified_ysws_projects_db.approved_projects", "email_trimmed_lowercased"): "person_key",
        ("base_airtable_unified_ysws_projects_db.approved_projects", "birthday"): "birth_year",
    }
    for source, forbidden in sources.FORBIDDEN_COLUMNS.items():
        relation = by_source[source]
        assert not _exposed_names(relation) & set(forbidden), source
        for column in relation.columns:
            for name in forbidden:
                if re.search(rf"\bsrc\.{name}\b", column.expression):
                    assert transforms.get((source, name)) == column.name, (source, name, column.name)
    # The row's own address, city and postal code are read only to withhold values
    # that contain them (Relation.own), never projected.
    own_reads = {
        (r.source, name)
        for r in SCOPE.relations if r.own
        for expression in (*r.own.addresses, r.own.postal_code, r.own.city)
        for name in sources.FORBIDDEN_COLUMNS.get(r.source, ())
        if re.search(rf"\bsrc\.{name}\b", expression)
    }
    assert own_reads == {
        ("base_airtable_unified_ysws_projects_db.approved_projects", name)
        for name in ("address_line_1", "address_line_2", "city", "zip_postal_code")
    }
    # Feedback free text is not part of the scope.
    projects = by_source["base_airtable_unified_ysws_projects_db.approved_projects"]
    for name in ("how_did_you_hear_about_this", "what_are_we_doing_well", "how_can_we_improve",
                 "referral_reason", "state_province", "geocoded_country"):
        assert name not in _exposed_names(projects)
        assert not any(re.search(rf"\bsrc\.{name}\b", c.expression) for c in projects.columns
                       if c.name not in ("state", "country", "country_code")), name
    # Nothing finer than state or country.
    every = set().union(*(_exposed_names(r) for r in SCOPE.relations))
    for word in ("city", "zip", "postal", "address", "latitude", "longitude", "county", "email", "ip_"):
        assert not [n for n in every if word in n], word


def test_every_view_and_column_is_documented():
    for relation in SCOPE.relations:
        assert relation.comment
        for column in relation.columns:
            assert column.comment, (relation.name, column.name)


def test_definition_hash_changes_with_the_definition():
    other = ls.LimitedScope(SCOPE.name, SCOPE.description + ".", SCOPE.relations)
    assert other.definition_sha256() != SCOPE.definition_sha256()


# --- Real Postgres ---------------------------------------------------------------------------


class Scoped:
    def __init__(self, wh):
        self.wh = wh

    def apply(self, scopes=(SCOPE,)):
        conn = self.wh.connect(OWNER_ROLE)
        try:
            return ls.apply_scopes(conn, scopes)
        finally:
            conn.close()

    def check(self):
        conn = self.wh.connect(OWNER_ROLE)
        try:
            return ls.check_scopes(conn)[SCOPE.name]
        finally:
            conn.close()

    def as_role(self, statement, params=None, role=ROLE):
        """Run ``statement`` as the scoped login after SET LOCAL ROLE (no role: as the login)."""
        conn = self.wh.connect(LOGIN_ROLE)
        try:
            with conn.cursor() as cur:
                if role:
                    cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
                cur.execute(statement, params)
                return cur.fetchall()
        finally:
            conn.close()

    def denied(self, statement, role=ROLE) -> bool:
        try:
            self.as_role(statement, role=role)
        except (errors.InsufficientPrivilege, errors.UndefinedTable, errors.InvalidSchemaName):
            return True
        return False

    def status(self):
        return self.wh.query(f"SELECT status, error FROM {ls.SCOPES_TABLE} WHERE scope_name = %s", (SCOPE.name,))


@pytest.fixture
def wh(pg):  # noqa: F811
    wh = _setup(pg)
    wh.run(sources.create_sources_sql(), user=OWNER_ROLE)
    return wh


@pytest.fixture
def scoped(wh):
    s = Scoped(wh)
    reports = s.apply()
    assert [r.status for r in reports] == ["ready"]
    return s


def test_apply_creates_an_isolated_scope_and_records_it(scoped):
    assert scoped.check() == []
    assert scoped.status() == [("ready", None)]
    rows = scoped.wh.query(f"SELECT role_name, schema_name, relations FROM {ls.SCOPES_TABLE}")
    assert rows == [(ROLE, SCHEMA, [r.name for r in SCOPE.relations])]
    attrs = scoped.wh.query(
        "SELECT rolcanlogin, rolinherit, rolsuper, rolcreaterole, rolbypassrls FROM pg_roles WHERE rolname = %s",
        (ROLE,),
    )
    assert attrs == [(False, False, False, False, False)]
    # Member of nothing; the login holds it SET only.
    assert scoped.wh.query(
        "SELECT count(*) FROM pg_auth_members WHERE member = to_regrole(%s)", (ROLE,)
    ) == [(0,)]
    assert scoped.wh.query(
        "SELECT inherit_option, set_option, admin_option FROM pg_auth_members "
        "WHERE roleid = to_regrole(%s) AND member = to_regrole(%s)", (ROLE, LOGIN_ROLE),
    ) == [(False, True, False)]


def test_the_role_reads_its_views_with_only_the_allowed_columns(scoped):
    for relation in SCOPE.relations:
        cols = scoped.as_role(
            sql.SQL("SELECT * FROM {}.{} LIMIT 0").format(sql.Identifier(SCHEMA), sql.Identifier(relation.name))
        )
        assert cols == []
        conn = scoped.wh.connect(LOGIN_ROLE)
        try:
            with conn.cursor() as cur:
                cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(ROLE)))
                cur.execute(sql.SQL("SELECT * FROM {}.{}").format(sql.Identifier(SCHEMA), sql.Identifier(relation.name)))
                names = [d.name for d in cur.description]
                values = cur.fetchall()
        finally:
            conn.close()
        assert names == [c.name for c in relation.columns]
        assert values, relation.name
        # No email, street, city, postal code, coordinate, IP or user agent comes back.
        text = repr(values).lower()
        for leak in ("example.org", "fake street", "faketown", "00000", "192.0.2.1", "fake-agent",
                     "fake_secret_dir", "fake-laptop", "40.1", "-73.2", "44.0", "2010-06-15", "ufake", "fake-handle"):
            assert leak not in text, (relation.name, leak)

    keys = {
        name: scoped.as_role(f"SELECT DISTINCT person_key FROM {SCHEMA}.{name}")
        for name in ("hack_clubbers", "ysws_approved_projects", "hackatime_user_person_keys")
    }
    # One person, one key everywhere (email normalized before hashing).
    assert len({tuple(v) for v in keys.values()}) == 1 and len(keys["hack_clubbers"]) == 1
    assert re.fullmatch(r"[0-9a-f]{64}", keys["hack_clubbers"][0][0])
    assert scoped.as_role(
        f"SELECT entity_extension, ai_model FROM {SCHEMA}.hackatime_heartbeats ORDER BY id"
    ) == [("py", "model-x"), ("py", None)]
    assert scoped.as_role(
        f"SELECT birth_year, state, country, country_code FROM {SCHEMA}.ysws_approved_projects"
    ) == [(2010, "Vermont", "United States", "US")]
    # A join across the views works.
    joined = scoped.as_role(f"""
        SELECT hc.gender_best_known, count(*)
        FROM {SCHEMA}.hackatime_heartbeats h
        JOIN {SCHEMA}.hackatime_user_person_keys k USING (user_id)
        JOIN {SCHEMA}.hack_clubbers hc USING (person_key)
        GROUP BY 1
    """)
    assert joined == [("female", 2)]


@pytest.mark.parametrize("table", sorted(sources.SOURCE_TABLES))
def test_the_role_cannot_read_the_source_tables(scoped, table):
    assert scoped.denied(f"SELECT 1 FROM {table} LIMIT 1")


@pytest.mark.parametrize(
    "statement",
    [
        f"SELECT * FROM {ALPHA}.t",
        f"SELECT * FROM {ONE}.t",
        "SELECT * FROM base_airtable_unified_ysws_projects_db.t",
        f"SELECT * FROM {SHARED}.t",
        f"SELECT * FROM {SHARED}.events()",
        "SELECT * FROM ops.t",
        "SELECT * FROM private.t",
        "SELECT * FROM base_hcb.t",
        "SELECT * FROM marts_finance.t",
        "SELECT * FROM ops.warehouse_limited_scopes",
        "SELECT * FROM ops.permission_grants",
    ],
)
def test_the_role_cannot_read_anything_else(scoped, statement):
    assert scoped.denied(statement)


def test_forbidden_columns_are_not_reachable_through_the_views(scoped):
    for relation in SCOPE.relations:
        for column in sources.FORBIDDEN_COLUMNS[relation.source]:
            with pytest.raises(errors.UndefinedColumn):
                scoped.as_role(f"SELECT {column} FROM {SCHEMA}.{relation.name}")


def test_the_role_cannot_become_or_inherit_any_other_role(scoped):
    # SET ROLE is checked against the session user (the scoped login), so inside one
    # session Postgres would let it switch back to the login or to a wh_u_ role it
    # holds; warehouse-mcp's guard refuses SET, RESET and set_config in a scoped
    # query for that reason (warehouse-mcp/test_limited_scope.py). Roles the login does
    # not hold are refused by Postgres itself.
    for other in (SELECT_ROLE, OWNER_ROLE, "pg_read_all_data", "postgres"):
        conn = scoped.wh.connect(LOGIN_ROLE)
        try:
            with conn.cursor() as cur:
                cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(ROLE)))
                with pytest.raises((errors.InsufficientPrivilege, errors.InvalidParameterValue)):
                    cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(other)))
        finally:
            conn.close()
    assert scoped.wh.query(
        "SELECT pg_has_role(%s, %s, 'USAGE'), pg_has_role(%s, 'pg_read_all_data', 'USAGE')",
        (ROLE, SELECT_ROLE, ROLE),
    ) == [(False, False)]


def test_the_login_alone_reads_nothing_in_the_scope(scoped):
    assert scoped.denied(f"SELECT * FROM {SCHEMA}.hack_clubbers", role=None)
    assert scoped.denied(f"SELECT * FROM {SCHEMA}.hackatime_heartbeats", role=None)


def test_the_role_cannot_write_or_create(scoped):
    # The scoped login's sessions are read-only, and the role holds no write privilege anyway.
    refused = (errors.InsufficientPrivilege, errors.ReadOnlySqlTransaction,
               errors.ObjectNotInPrerequisiteState, errors.FeatureNotSupported)
    with pytest.raises(refused):
        scoped.as_role(f"CREATE TABLE {SCHEMA}.x (id int)")
    with pytest.raises(refused):
        scoped.as_role(f"DELETE FROM {SCHEMA}.hackatime_heartbeats")
    assert scoped.wh.query(
        "SELECT has_schema_privilege(%s, %s, 'CREATE'), has_table_privilege(%s, %s, 'INSERT,UPDATE,DELETE,TRUNCATE')",
        (ROLE, SCHEMA, ROLE, f"{SCHEMA}.hack_clubbers"),
    ) == [(False, False)]


def test_a_full_reader_can_read_the_views(scoped):
    scoped.wh.run("CREATE ROLE fake_full_reader LOGIN IN ROLE pg_read_all_data")
    conn = scoped.wh.connect("fake_full_reader")
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {SCHEMA}.hack_clubbers")
            assert cur.fetchone() == (1,)
    finally:
        conn.close()


def test_a_second_apply_changes_nothing(scoped):
    [report] = scoped.apply()
    assert (report.status, report.rebuilt, report.revoked) == ("ready", False, 0)


def test_the_reconcile_leaves_the_scope_alone_and_passes_its_public_function_check(scoped):
    _grant_everyone(scoped.wh)
    report = scoped.wh.reconcile()
    assert report.status == "success"
    conn = scoped.wh.connect(OWNER_ROLE)
    try:
        with conn.cursor() as cur:
            assert ra.find_unexpected_public_functions(cur) == []
    finally:
        conn.close()
    assert scoped.check() == []
    # The person's own wh_u_ role is untouched by the scope, and vice versa.
    assert scoped.wh.usage(ROLE) == {SCHEMA}
    assert SCHEMA not in scoped.wh.usage(ra.role_name_for(ALICE))
    [again] = scoped.apply()
    assert (again.rebuilt, again.revoked) == (False, 0)
    assert scoped.wh.reconcile().stats["leftover_changes"] == 0


def test_drift_is_found_and_revoked(scoped):
    wh = scoped.wh
    wh.run("CREATE ROLE fake_other_login LOGIN", user="postgres")
    # Grants the sync login made (or could make), so it can revoke them.
    wh.run(
        f"GRANT {SELECT_ROLE} TO {ROLE};"
        f"GRANT USAGE ON SCHEMA {ALPHA} TO {ROLE};"
        f"GRANT SELECT ON base_hackatime.heartbeats TO {ROLE};"
        f"GRANT SELECT (email) ON derived_unified.hack_clubbers TO {ROLE};"
        f"GRANT USAGE ON SCHEMA {SCHEMA} TO PUBLIC;"
        f"GRANT {ROLE} TO fake_other_login;",
        user=OWNER_ROLE,
    )
    problems = " | ".join(scoped.check())
    for expected in (f"member of {SELECT_ROLE}", "outside its scope", "PUBLIC holds", "other roles can become"):
        assert expected in problems, expected
    [report] = scoped.apply()
    assert report.status == "ready" and report.revoked >= 5
    assert scoped.check() == []
    assert scoped.denied(f"SELECT * FROM {ALPHA}.t")


def test_a_membership_granted_by_a_superuser_fails_the_apply(scoped):
    # The sync login cannot revoke a superuser's grant: the scope is marked failed
    # (warehouse-mcp then refuses its callers) until someone revokes it by hand.
    scoped.wh.run(f"GRANT {SELECT_ROLE} TO {ROLE}", user="postgres")
    assert any(f"member of {SELECT_ROLE}" in p for p in scoped.check())
    with pytest.raises(RuntimeError, match="isolation check failed"):
        scoped.apply()
    assert scoped.status()[0][0] == "failed"
    scoped.wh.run(f"REVOKE {SELECT_ROLE} FROM {ROLE}", user="postgres")
    assert [r.status for r in scoped.apply()] == ["ready"]


def test_drift_it_cannot_revoke_fails_the_apply_and_marks_the_scope_failed(scoped):
    scoped.wh.run(
        f"GRANT USAGE ON SCHEMA {SHARED} TO {ROLE}; GRANT SELECT ON {SHARED}.t TO {ROLE};",
        user=SHARED_OWNER,
    )
    with pytest.raises(RuntimeError):
        scoped.apply()
    status, error = scoped.status()[0]
    assert status == "failed" and error


def test_dbt_rebuild_with_cascade_keeps_the_scope(scoped):
    # dbt's table materialization: rename the old table away, put the new one in, drop the old with CASCADE.
    scoped.wh.run(
        "ALTER TABLE derived_unified.hack_clubbers RENAME TO hack_clubbers__dbt_backup;"
        "CREATE TABLE derived_unified.hack_clubbers (LIKE derived_unified.hack_clubbers__dbt_backup);"
        "INSERT INTO derived_unified.hack_clubbers (first_name, email, gender_best_known)"
        "  VALUES ('New', 'new.subject@example.org', 'male'), ('Other', 'other@example.org', NULL);"
        "DROP TABLE derived_unified.hack_clubbers__dbt_backup CASCADE;",
        user=OWNER_ROLE,
    )
    assert scoped.as_role(f"SELECT count(*) FROM {SCHEMA}.hack_clubbers") == [(2,)]
    assert scoped.check() == []


def test_airtable_type_changes_and_column_drops_are_never_blocked(scoped):
    # The Airtable sync widens a changed field to text and drops excluded fields.
    scoped.wh.run(
        "ALTER TABLE base_airtable_unified_ysws_projects_db.approved_projects ALTER COLUMN hours_spent TYPE TEXT USING hours_spent::text;"
        "ALTER TABLE base_airtable_unified_ysws_projects_db.approved_projects DROP COLUMN referral_reason;",
        user=OWNER_ROLE,
    )
    assert scoped.as_role(f"SELECT hours_spent FROM {SCHEMA}.ysws_approved_projects") == [(12.5,)]
    # Dropping a column the scope exposes is never blocked either; the view then fails closed.
    scoped.wh.run(
        "ALTER TABLE base_airtable_unified_ysws_projects_db.approved_projects DROP COLUMN state_province;",
        user=OWNER_ROLE,
    )
    with pytest.raises(errors.UndefinedColumn):
        scoped.as_role(f"SELECT * FROM {SCHEMA}.ysws_approved_projects")
    # The next apply cannot rebuild a missing column; it fails and says so.
    scoped.wh.run(f"UPDATE {ls.SCOPES_TABLE} SET definition_sha256 = 'stale'", user=OWNER_ROLE)
    with pytest.raises(RuntimeError, match="state_province"):
        scoped.apply()
    assert scoped.status()[0][0] == "failed"


def test_airtable_schema_swap_is_never_blocked(scoped):
    scoped.wh.run(
        "ALTER SCHEMA base_airtable_unified_ysws_projects_db RENAME TO base_airtable_old_copy;"
        "DROP SCHEMA base_airtable_old_copy CASCADE;",
        user=OWNER_ROLE,
    )
    with pytest.raises(errors.UndefinedTable):
        scoped.as_role(f"SELECT * FROM {SCHEMA}.ysws_programs")


def test_heartbeat_secret_column_purge_is_never_blocked(scoped):
    scoped.wh.run(
        "ALTER TABLE base_hackatime.heartbeats DROP COLUMN ip_address;"
        "ALTER TABLE base_hackatime.heartbeats DROP COLUMN user_agent;"
        "ALTER TABLE base_hackatime.heartbeats ADD COLUMN new_upstream_column text;",
        user=OWNER_ROLE,
    )
    assert scoped.as_role(f"SELECT count(*) FROM {SCHEMA}.hackatime_heartbeats") == [(2,)]
    # A new upstream column is not exposed.
    with pytest.raises(errors.UndefinedColumn):
        scoped.as_role(f"SELECT new_upstream_column FROM {SCHEMA}.hackatime_heartbeats")


def test_a_hand_dropped_view_is_rebuilt(scoped):
    scoped.wh.run(f"DROP VIEW {SCHEMA}.hackatime_heartbeats", user=OWNER_ROLE)
    [report] = scoped.apply()
    assert report.rebuilt
    assert scoped.as_role(f"SELECT count(*) FROM {SCHEMA}.hackatime_heartbeats") == [(2,)]


def test_an_unexpected_object_in_the_scope_schema_is_removed(scoped):
    scoped.wh.run(
        f"CREATE VIEW {SCHEMA}.leak AS SELECT email FROM derived_unified.hack_clubbers;"
        f"GRANT SELECT ON {SCHEMA}.leak TO {ROLE};",
        user=OWNER_ROLE,
    )
    assert any("leak" in p for p in scoped.check())
    [report] = scoped.apply()
    assert report.rebuilt and scoped.check() == []
    assert scoped.wh.query("SELECT to_regclass(%s)", (f"{SCHEMA}.leak",)) == [(None,)]


def test_job_applies_the_scopes(wh, monkeypatch):
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", wh.server.dsn("wh", user=OWNER_ROLE))
    monkeypatch.delenv(access_defs.OWNER_ROLE_ENV, raising=False)
    result = access_defs.warehouse_limited_scopes_job.execute_in_process(instance=dg.DagsterInstance.ephemeral())
    assert result.success
    assert Scoped(wh).status() == [("ready", None)]


def test_job_and_schedule_are_registered():
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    jobs = {j.name for j in access_defs.defs.jobs}
    schedules = {s.name: s for s in access_defs.defs.schedules}
    assert "warehouse_limited_scopes_job" in jobs
    assert schedules["warehouse_limited_scopes_schedule"].job_name == "warehouse_limited_scopes_job"


def test_apply_without_the_scoped_login_fails_and_changes_nothing(pg):  # noqa: F811
    wh = _setup(pg, provisioned=False)
    wh.run("ALTER ROLE {} CREATEROLE".format(OWNER_ROLE))
    wh.run(sources.create_sources_sql(), user=OWNER_ROLE)
    conn = wh.connect(OWNER_ROLE)
    try:
        with pytest.raises(RuntimeError):
            ls.apply_scopes(conn)
    finally:
        conn.close()
    assert wh.query("SELECT to_regrole(%s)", (ROLE,)) == [(None,)]
    assert wh.query(f"SELECT status FROM {ls.SCOPES_TABLE}") == [("failed",)]



def test_check_script_compiles_counts_and_checks_isolation(wh):
    from scripts import warehouse_limited_scopes_check as check_script

    conn = wh.connect(OWNER_ROLE)
    try:
        before = check_script.check(conn, count=True)
        [scope] = before["scopes"]
        assert before["ok"] and not scope["applied"]
        assert all(r["compiles"] for r in scope["relations"])
        assert scope["isolation_problems"] == [f"role {ROLE} does not exist"]
        assert ls.apply_scopes(conn)[0].status == "ready"
        after = check_script.check(conn)
        assert after["ok"] and after["scopes"][0]["isolation_problems"] == []
        assert after["scopes"][0]["recorded"]["definition_matches"] is True
        # Applied from other code (an older deploy): not ok until the job runs again.
        wh.run(f"UPDATE {ls.SCOPES_TABLE} SET definition_sha256 = 'older'", user=OWNER_ROLE)
        stale = check_script.check(conn)
        assert not stale["ok"] and stale["scopes"][0]["recorded"]["definition_matches"] is False
        wh.run(f"UPDATE {ls.SCOPES_TABLE} SET definition_sha256 = %s" % ("'" + SCOPE.definition_sha256() + "'"),
               user=OWNER_ROLE)
        # A source column the scope needs goes away: the check says so and fails.
        wh.run("ALTER TABLE derived_unified.hack_clubbers DROP COLUMN gender_best_known", user=OWNER_ROLE)
        broken = check_script.check(conn)
        assert not broken["ok"]
        bad = [r for r in broken["scopes"][0]["relations"] if not r["compiles"]]
        assert [r["name"] for r in bad] == ["hack_clubbers"] and "gender_best_known" in bad[0]["error"]
    finally:
        conn.close()


def test_the_apply_lets_the_full_read_logins_read_the_scope_and_its_status(wh):
    """The full-read logins hold explicit grants, not pg_read_all_data
    (orpheus_engine/warehouse_reader_grants.py). The apply itself lets them read
    ops.warehouse_limited_scopes (warehouse-mcp checks it before serving a limited
    caller) and the scope's views, functions included, before any reader reconcile."""
    from orpheus_engine.warehouse_reader_grants import FULL_READER_ROLES, MCP_OPS_TABLES

    assert "warehouse_limited_scopes" in MCP_OPS_TABLES
    assert ls.SCOPES_TABLE == "ops.warehouse_limited_scopes"
    for reader in FULL_READER_ROLES:
        wh.run(f"CREATE ROLE {reader} LOGIN; GRANT USAGE ON SCHEMA ops TO {reader}")
    s = Scoped(wh)
    assert [r.status for r in s.apply()] == ["ready"]
    assert s.check() == []
    for reader in FULL_READER_ROLES:
        assert wh.query("SELECT pg_has_role(%s, 'pg_read_all_data', 'MEMBER')", (reader,)) == [(False,)]
        assert wh.query(f"SELECT status FROM {ls.SCOPES_TABLE}", user=reader) == [("ready",)]
        for relation in SCOPE.relations:
            assert wh.query(f"SELECT count(*) FROM {SCHEMA}.{relation.name}", user=reader)[0][0] > 0
    # Still no privilege for PUBLIC or the scope's role beyond the definition.
    assert wh.query(
        "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = %s AND has_function_privilege('public', p.oid, 'EXECUTE')", (SCHEMA,)
    ) == [(0,)]
    # A second apply changes nothing.
    [report] = s.apply()
    assert report.status == "ready" and not report.rebuilt and report.revoked == 0
