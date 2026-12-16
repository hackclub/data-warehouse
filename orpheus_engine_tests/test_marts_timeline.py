"""marts_timeline on a throwaway Postgres: permissions, parity with the experiment, drift.

The ops login is made by the real provisioning SQL (which installs the
timeline) and applies mappings as itself, with no read access to any mirror.
Every reader connects as its own login. Only synthetic rows.
"""

from __future__ import annotations

import json
from contextlib import closing
from types import SimpleNamespace

import psycopg2
import pytest

from orpheus_engine.timeline import compiler, install, manage, spec
from orpheus_engine_tests import local_postgres
from orpheus_engine_tests.timeline_fixture import (
    ARI_KINDS,
    MACONDO_ONLY_KINDS,
    MIRRORS_SQL,
    THESEUS_KINDS,
    YSWS_KINDS,
    install_experiment,
    legacy_spec,
)
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops.schema import OPS_ROLE, QUERY_ROLE

PARITY_SQL = (compiler.__file__.rsplit("/", 1)[0] + "/parity_macondo.sql")
RUN_REF = "runs/2026-12-15-timeline-test.md@abc1234"
EVENTS = compiler.VIEW


class Pg:
    def __init__(self, server):
        self.server = server

    def connect(self, user: str = "postgres"):
        conn = psycopg2.connect(self.server.dsn(user=user))
        conn.autocommit = True
        return conn

    def q(self, sql: str, params=None, user: str = "postgres"):
        with closing(self.connect(user)) as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else None

    def query_connect(self):
        return self.connect(QUERY_ROLE)


def _readers_sql() -> str:
    lines = []
    for role in ("role_a", "role_b", "role_none", "role_full"):
        lines += [f"CREATE ROLE {role} LOGIN",
                  f"GRANT USAGE ON SCHEMA marts_timeline TO {role}",
                  f"GRANT SELECT ON {EVENTS} TO {role}"]
    for role, schemas in (("role_a", ["base_orchard_macondo"]),
                          ("role_b", ["base_orchard_macondo", "base_orchard_theseus"])):
        for schema in schemas:
            lines += [f"GRANT USAGE ON SCHEMA {schema} TO {role}",
                      f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role}"]
    lines.append("GRANT pg_read_all_data TO role_full")
    return ";\n".join(lines) + ";"


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("timelinepg"))
    try:
        running = Pg(server)
        running.q(MIRRORS_SQL)
        with closing(running.connect()) as conn, conn.cursor() as cur:
            install_experiment(cur)
        running.q(provision.render_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(provision.render_query_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(_readers_sql())
        yield running
    finally:
        server.stop()


def _macondo() -> dict:
    return spec.from_legacy(legacy_spec())


def _apply(pg: Pg, doc: dict, **kwargs):
    with closing(pg.connect(OPS_ROLE)) as conn:
        return manage.apply(conn, doc, ops_run_ref=RUN_REF, applied_by="test", reason="test",
                            connect_query=pg.query_connect, **kwargs)


@pytest.fixture(scope="module")
def applied(pg):
    result = _apply(pg, _macondo())
    assert result["applied"] and result["version"] == 1
    return result


def _kinds(pg: Pg, user: str) -> dict[str, int]:
    with closing(pg.connect(user)) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT kind, count(*) FROM {EVENTS} GROUP BY kind")
        rows = dict(cur.fetchall())
        assert conn.notices == []
    return rows


# The mapping document


@pytest.mark.parametrize("event", [
    {"at": "now()"}, {"at": "created_at; DROP TABLE users"}, {"at": "created_at", "day": "day"},
    {"day": "day", "when": {"sql": "true"}}, {"at": "created_at", "raw": "select 1"},
    {"at": "created_at", "summary": {"text": "body"}},
    {"at": "created_at", "summary": {"outcome": {"column": "decision", "values": ["it's"]}}},
    {"at": "created_at", "summary": {"quantity": {"column": "x", "unit": "seconds; --"}}},
    {"at": "created_at", "actor_ref": "user_id\"; --"},
])
def test_plan_rejects_sql_and_unknown_fields(event):
    doc = _macondo()
    doc["sources"]["base_orchard_macondo.users"]["events"]["account_created"] = event
    with pytest.raises(spec.SpecError):
        spec.plan(doc)


@pytest.mark.parametrize("name", [
    "pg_catalog.pg_authid", "ops.ops_api_audit", "private.ops_api_keys", "marts_timeline.events",
    "base_orchard_macondo.users;--", "base_orchard_macondo", "public.users",
])
def test_plan_rejects_tables_outside_base_and_derived(name):
    doc = _macondo()
    doc["sources"][name] = doc["sources"].pop("base_orchard_macondo.users")
    with pytest.raises(spec.SpecError):
        spec.plan(doc)


def test_plan_rejects_wrong_adapters_duplicate_kinds_and_duplicate_keys():
    doc = _macondo()
    doc["sources"]["base_orchard_ari.Review"]["adapter"] = "macondo_order_letters"
    with pytest.raises(spec.SpecError, match="reads"):
        spec.plan(doc)
    doc = _macondo()
    doc["program"] = "other"
    with pytest.raises(spec.SpecError, match="is for macondo"):
        spec.plan(doc)
    doc = _macondo()
    doc["sources"]["base_orchard_macondo.users"]["events"]["coding_day"] = {"at": "created_at"}
    with pytest.raises(spec.SpecError, match="twice"):
        spec.plan(doc)
    with pytest.raises(spec.SpecError, match="duplicate"):
        spec.loads('{"a": 1, "a": 2}')
    with pytest.raises(spec.SpecError):
        spec.loads("{not json")


def test_legacy_conversion_keeps_every_rule():
    doc = _macondo()
    assert doc["spec_version"] == 2 and doc["program"] == "macondo"
    reviews = doc["sources"]["base_orchard_ari.Review"]
    assert reviews["adapter"] == "macondo_ari_reviews"
    assert reviews["entities"] == {"user_ref": "user_id", "project_ref": "project_id",
                                   "refs": {"ship_id": "ship_id"}}
    assert reviews["events"]["review_decided"]["summary"] == {
        "outcome": {"column": "decision", "values": ["changes", "approved"]}}
    grants = doc["sources"]["base_orchard_macondo.project_grants"]["events"]
    assert grants["grant_sent"] == {"at": "sent_at", "actor_ref": "sent_by_user_id"}
    approvals = doc["sources"]["base_airtable_unified_ysws_projects_db.approved_projects"]
    assert approvals["key"] == "record_id"
    assert spec.plan(doc).kinds == tuple(sorted(MACONDO_ONLY_KINDS | THESEUS_KINDS | ARI_KINDS | YSWS_KINDS
                                                | {"journal_reviewed"}))


def test_install_sql_is_idempotent_and_grants_only_existing_readers():
    sql = install.render_sql("hc_warehouse_ops")
    assert sql.startswith("BEGIN;") and sql.rstrip().endswith("COMMIT;")
    for role in install.READER_ROLES:
        assert f"rolname = '{role}'" in sql
    assert "pg_read_all_data" not in sql


# Reading the timeline


def test_full_reader_matches_the_experiment(pg, applied):
    with closing(pg.connect("role_full")) as conn, conn.cursor() as cur:
        cur.execute(open(PARITY_SQL).read())
        assert cur.fetchall() == []
        cur.execute(f"SELECT count(*), count(DISTINCT event_id) FROM {EVENTS}")
        assert cur.fetchone() == (18, 18)
        cur.execute("SELECT count(*) FROM marts_one_off_timeline_experiment.events")
        assert cur.fetchone() == (18,)
        cur.execute(f"SELECT user_ref, actor_ref, refs, source_schema, source_table, source_pk "
                    f"FROM {EVENTS} WHERE kind = 'grant_sent'")
        assert cur.fetchone() == ("u", "v", {"ship_id": 9}, "base_orchard_macondo", "project_grants",
                                  {"id": "1"})
        cur.execute(f"SELECT summary FROM {EVENTS} WHERE kind = 'review_decided' ORDER BY occurred_at")
        assert cur.fetchall() == [("review decided changes",), ("review decided approved",)]
        cur.execute(f"SELECT source_table FROM {EVENTS} WHERE kind = 'review_decided' LIMIT 1")
        assert cur.fetchone() == ("Review",)


def test_scoped_roles_see_only_what_they_may_read(pg, applied):
    assert set(_kinds(pg, "role_a")) == MACONDO_ONLY_KINDS
    assert set(_kinds(pg, "role_b")) == MACONDO_ONLY_KINDS | THESEUS_KINDS
    assert _kinds(pg, "role_b")["letter_mailed"] == 2
    assert _kinds(pg, "role_none") == {}
    assert set(_kinds(pg, "role_full")) == MACONDO_ONLY_KINDS | THESEUS_KINDS | ARI_KINDS | YSWS_KINDS
    # The ops login owns the function but reads no mirror: it sees nothing either.
    assert _kinds(pg, OPS_ROLE) == {}


def test_events_for_filters_by_program_user_and_time(pg, applied):
    def count(*args):
        return pg.q(f"SELECT count(*) FROM {compiler.FUNCTION}(%s, %s, %s)", args, user="role_full")[0][0]

    assert count(None, None, None) == 18
    assert count("macondo", None, None) == 18
    assert count("other", None, None) == 0
    assert count(None, "v", None) == 1  # the contributor's separate approval
    assert count(None, None, "2026-01-09T00:00:00Z") == 3  # two letters mailed, one received
    assert count(None, "u", "2026-01-06T00:00:00Z") == 8


def test_no_dependency_on_mirrors_and_orchard_swap_succeeds(pg, applied):
    from orpheus_engine.defs.orchard_sync.engine import _swap_stage_into_target

    rows = pg.q(
        """
        SELECT count(*) FROM pg_depend d
        JOIN pg_class c ON c.oid = d.refobjid AND d.refclassid = 'pg_class'::regclass
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname LIKE 'base\\_%'
          AND (d.classid = 'pg_rewrite'::regclass OR d.classid = 'pg_proc'::regclass)
        """
    )
    assert rows == [(0,)]
    pg.q("CREATE TABLE ops.stage_users (id text, created_at timestamp);"
         "INSERT INTO ops.stage_users VALUES ('u', '2026-01-01'), ('w', '2026-01-02');")
    with closing(pg.connect()) as conn:
        conn.autocommit = False
        with conn.cursor() as cur:
            _swap_stage_into_target(cur, "base_orchard_macondo", "users", "stage_users",
                                    SimpleNamespace(pk_columns=()))
        conn.commit()
    pg.q("GRANT SELECT ON base_orchard_macondo.users TO role_a, role_b")
    assert _kinds(pg, "role_full")["account_created"] == 2
    assert _kinds(pg, "role_a")["account_created"] == 2


def test_missing_or_drifted_sources_are_skipped_silently(pg, applied):
    pg.q("ALTER TABLE base_orchard_macondo.projects RENAME COLUMN created_at TO made_at")
    pg.q("ALTER TABLE base_orchard_macondo.daily_project_activity ALTER COLUMN hackatime_seconds TYPE text")
    pg.q("ALTER TABLE base_orchard_theseus.letters RENAME TO letters_old")
    try:
        kinds = _kinds(pg, "role_full")
        assert "project_created" not in kinds and "coding_day" not in kinds
        assert not (THESEUS_KINDS & set(kinds))
        assert kinds["account_created"] >= 1 and kinds["review_decided"] == 2
        assert "project_created" not in _kinds(pg, "role_b")
    finally:
        pg.q("ALTER TABLE base_orchard_macondo.projects RENAME COLUMN made_at TO created_at")
        pg.q("ALTER TABLE base_orchard_macondo.daily_project_activity "
             "ALTER COLUMN hackatime_seconds TYPE int USING hackatime_seconds::int")
        pg.q("ALTER TABLE base_orchard_theseus.letters_old RENAME TO letters")
    assert {"project_created", "coding_day"} | THESEUS_KINDS <= set(_kinds(pg, "role_full"))


# The review loop


def test_dry_run_changes_nothing_and_reports_counts(pg, applied):
    before = pg.q(f"SELECT version, spec_sha256 FROM {manage.MAPPINGS_TABLE}")
    installed = pg.q("SELECT prosrc FROM pg_proc WHERE oid = to_regprocedure(%s)", (compiler.FUNCTION_SIGNATURE,))
    doc = _macondo()
    del doc["sources"]["base_orchard_theseus.letters"]
    doc["sources"]["base_orchard_macondo.shop_orders"]["events"]["order_seen"] = {"at": "created_at"}
    result = _apply(pg, doc, dry_run=True, expected_sha256=applied["spec_sha256"])
    assert result["dry_run"] and not result["applied"] and result["version"] == 2
    assert result["counts"]["letter_mailed"] == {"before": 2, "after": 0, "change": -2}
    assert result["counts"]["order_seen"] == {"before": 0, "after": 1, "change": 1}
    assert result["counts"]["account_created"]["change"] == 0
    assert pg.q(f"SELECT version, spec_sha256 FROM {manage.MAPPINGS_TABLE}") == before
    assert pg.q("SELECT prosrc FROM pg_proc WHERE oid = to_regprocedure(%s)",
                (compiler.FUNCTION_SIGNATURE,)) == installed


def test_apply_needs_the_current_digest_and_rejects_bad_mappings(pg, applied):
    doc = _macondo()
    doc["sources"]["base_orchard_macondo.users"]["events"]["account_seen"] = {"at": "created_at"}
    with pytest.raises(manage.Conflict):
        _apply(pg, doc)
    with pytest.raises(manage.Conflict):
        _apply(pg, doc, expected_sha256="0" * 64)
    bad = json.loads(json.dumps(doc))
    bad["sources"]["base_orchard_macondo.users"]["events"]["account_seen"] = {"at": "missing_column"}
    with pytest.raises(spec.SpecError, match="no column 'missing_column'"):
        _apply(pg, bad, expected_sha256=applied["spec_sha256"])
    bad["sources"]["base_orchard_macondo.users"]["events"]["account_seen"] = {"at": "id"}
    with pytest.raises(spec.SpecError, match="no one type"):
        _apply(pg, bad, expected_sha256=applied["spec_sha256"])
    del bad["sources"]["base_orchard_macondo.users"]["events"]["account_seen"]
    bad["sources"]["base_orchard_macondo.journals"]["events"]["journal_linked"] = {"at": "linked_ship"}
    with pytest.raises(spec.SpecError, match="linked_ship is integer"):
        _apply(pg, bad, expected_sha256=applied["spec_sha256"])
    # A key that is not unique: one project has two journals' worth of users.
    bad = json.loads(json.dumps(doc))
    bad["sources"]["base_orchard_macondo.ships"]["key"] = "user_id"
    with pytest.raises(spec.SpecError, match="duplicate"):
        _apply(pg, bad, expected_sha256=applied["spec_sha256"])
    assert pg.q(f"SELECT version FROM {manage.MAPPINGS_TABLE}") == [(1,)]


def test_apply_replaces_atomically_and_records_history(pg, applied):
    doc = _macondo()
    doc["sources"]["base_orchard_macondo.users"]["events"]["account_seen"] = {"at": "created_at"}
    result = _apply(pg, doc, expected_sha256=applied["spec_sha256"])
    assert result["applied"] and result["version"] == 2 and result["counts"]["account_seen"]["change"] >= 1
    assert "account_seen" in _kinds(pg, "role_a")
    rows = pg.q(f"SELECT program, version, previous_sha256, compiled_sha256, ops_run_ref "
                f"FROM {manage.HISTORY_TABLE} ORDER BY id")
    assert [r[1] for r in rows] == [1, 2] and rows[1][2] == applied["spec_sha256"]
    assert rows[1][3] == result["compiled_sha256"] and rows[1][4] == RUN_REF
    again = _apply(pg, doc, expected_sha256=result["spec_sha256"])
    assert again["changed"] is False and again["version"] == 2
    # Put the Macondo mapping back for the remaining tests.
    back = _apply(pg, _macondo(), expected_sha256=result["spec_sha256"])
    assert back["version"] == 3 and "account_seen" not in _kinds(pg, "role_full")
    with closing(pg.connect(OPS_ROLE)) as conn:
        state = manage.status(conn)
    assert state["compiled"]["in_sync"] and state["mappings"][0]["health"] == "ok"
    assert state["mappings"][0]["version"] == 3


def test_pausing_removes_events_and_keeps_the_mapping(pg, applied):
    with closing(pg.connect(OPS_ROLE)) as conn:
        current = manage.status(conn)["mappings"][0]["spec_sha256"]
    paused = _apply(pg, _macondo(), status="paused", expected_sha256=current)
    assert paused["status"] == "paused" and _kinds(pg, "role_full") == {}
    resumed = _apply(pg, _macondo(), expected_sha256=current)
    assert resumed["status"] == "active", resumed
    assert set(_kinds(pg, "role_full")) == MACONDO_ONLY_KINDS | THESEUS_KINDS | ARI_KINDS | YSWS_KINDS


def test_pending_finds_unmapped_and_drifted_tables_anywhere(pg, applied):
    pg.q("CREATE SCHEMA IF NOT EXISTS derived_demo; CREATE TABLE derived_demo.things (id int, made_at timestamp)")
    with closing(pg.connect(OPS_ROLE)) as conn:
        clean = manage.pending(conn)
        assert clean["items"] == []  # every table in these schemas is mapped
        assert "base_orchard_macondo" in clean["schemas"]
        pg.q("ALTER TABLE base_orchard_macondo.journals ADD COLUMN mood text")
        pg.q("ALTER TABLE base_orchard_macondo.journals DROP COLUMN archived_at")
        pg.q("ALTER TABLE base_airtable_unified_ysws_projects_db.approved_projects "
             "ALTER COLUMN approved_at TYPE text")
        try:
            items = {(i["schema"], i["table"]): i for i in manage.pending(conn)["items"]}
            journals = items[("base_orchard_macondo", "journals")]
            assert journals["status"] == "drifted" and not journals["breaks_mapping"]
            assert journals["drift_diff"] == {"added": ["mood"], "removed": ["archived_at"], "type_changed": []}
            approvals = items[("base_airtable_unified_ysws_projects_db", "approved_projects")]
            assert approvals["breaks_mapping"] and approvals["drift_diff"]["type_changed"] == [
                {"column": "approved_at", "from": "date", "to": "text"}]
            assert approvals["mappings"][0]["program"] == "macondo"
            assert "ysws_approved" not in _kinds(pg, "role_full")
            derived = manage.pending(conn, schema="derived_demo")["items"]
            assert derived == [{"schema": "derived_demo", "table": "things", "status": "unmapped",
                                "columns": {"id": "integer", "made_at": "timestamp without time zone"},
                                "fingerprint_sha256": derived[0]["fingerprint_sha256"], "mappings": []}]
            one = manage.pending(conn, schema="base_orchard_macondo", table="journals")["items"]
            assert [i["table"] for i in one] == ["journals"]
            assert manage.status(conn)["mappings"][0]["health"] == "broken"
        finally:
            pg.q("ALTER TABLE base_orchard_macondo.journals DROP COLUMN mood")
            pg.q("ALTER TABLE base_orchard_macondo.journals ADD COLUMN archived_at timestamp")
            pg.q("ALTER TABLE base_airtable_unified_ysws_projects_db.approved_projects "
                 "ALTER COLUMN approved_at TYPE date USING approved_at::date")
        with pytest.raises(spec.SpecError):
            manage.pending(conn, schema="private")
        with pytest.raises(spec.SpecError):
            manage.pending(conn, table="users")


def test_the_ops_login_cannot_read_mirrors_or_the_experiment(pg, applied):
    with closing(pg.connect(OPS_ROLE)) as conn, conn.cursor() as cur:
        for sql in ("SELECT * FROM base_orchard_macondo.users",
                    "SELECT * FROM marts_one_off_timeline_experiment.events"):
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                cur.execute(sql)
    assert provision.verify(pg.server.dsn(user=OPS_ROLE)) == []
