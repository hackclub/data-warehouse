"""marts_timeline.events.email through ``participant_via``: indirect links on a throwaway Postgres.

A made-up program ("demo"): transitions reach their submitter through a
submission, order moves reach theirs through an order in another schema (a
text ref against an integer key), and Airtable-like checks reach an address
through a one-element link array. Missing, ambiguous and blank links stay
NULL; a reader who cannot read a parent or the participant table gets every
event with a NULL email. Every reader connects as its own login. Only
synthetic rows and example.com addresses.
"""

from __future__ import annotations

import copy
from contextlib import closing

import psycopg2
import pytest

from orpheus_engine.timeline import compiler, manage, spec
from orpheus_engine_tests import local_postgres
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops.schema import OPS_ROLE, QUERY_ROLE

RUN_REF = "runs/2026-12-16-timeline-via-test.md@abc1234"
EVENTS = compiler.VIEW
U1 = "11111111-1111-4111-8111-111111111111"
U2 = "22222222-2222-4222-8222-222222222222"
U3 = "33333333-3333-4333-8333-333333333333"
U4 = "44444444-4444-4444-8444-444444444444"
U9 = "99999999-9999-4999-8999-999999999999"  # no participant row

MIRRORS_SQL = f"""
CREATE SCHEMA base_orchard_demo;
CREATE TABLE base_orchard_demo.users(id uuid PRIMARY KEY, email text, created_at timestamp);
CREATE TABLE base_orchard_demo.submissions(id int, user_id uuid, created_at timestamp);
CREATE TABLE base_orchard_demo.transitions(id int, submission_id int, actor_id uuid, created_at timestamptz);
CREATE TABLE base_orchard_demo.order_moves(id int, order_ref text, created_at timestamp);
CREATE SCHEMA base_orchard_shop;
CREATE TABLE base_orchard_shop.orders(id int, user_id uuid);
CREATE SCHEMA base_airtable_demo;
CREATE TABLE base_airtable_demo.projects(record_id text, email varchar(200));
CREATE TABLE base_airtable_demo.checks(record_id text, project jsonb, created_at timestamp);

INSERT INTO base_orchard_demo.users VALUES
    ('{U1}', ' Ana@Example.com', '2026-01-01'), ('{U2}', 'bo@example.com', '2026-01-02'),
    ('{U3}', '  ', '2026-01-03'), ('{U4}', 'cy@example.com', '2026-01-04');
INSERT INTO base_orchard_demo.submissions VALUES
    (1, '{U1}', '2026-01-05'), (2, '{U2}', '2026-01-06'),
    (3, '{U1}', '2026-01-07'), (3, '{U2}', '2026-01-07'),  -- an ambiguous key: no email
    (4, '{U9}', '2026-01-08'), (5, NULL, '2026-01-09'), (6, '{U3}', '2026-01-10');
-- The actor is a reviewer (U4): the email is still the submitter's.
INSERT INTO base_orchard_demo.transitions VALUES
    (1, 1, '{U4}', '2026-02-01 10:00+00'), (2, 2, '{U4}', '2026-02-02 10:00+00'),
    (3, 3, '{U4}', '2026-02-03 10:00+00'), (4, 4, '{U4}', '2026-02-04 10:00+00'),
    (5, 5, '{U4}', '2026-02-05 10:00+00'), (6, 6, '{U4}', '2026-02-06 10:00+00'),
    (7, 99, '{U4}', '2026-02-07 10:00+00'), (8, NULL, '{U4}', '2026-02-08 10:00+00'),
    (9, 1, '{U1}', '2026-02-09 10:00+00');
INSERT INTO base_orchard_shop.orders VALUES (10, '{U2}'), (11, '{U4}');
INSERT INTO base_orchard_demo.order_moves VALUES
    (1, '10', '2026-03-01'), (2, '11', '2026-03-02'), (3, 'x', '2026-03-03'), (4, NULL, '2026-03-04');
INSERT INTO base_airtable_demo.projects VALUES
    ('recA', 'DEE@example.com '), ('recB', ''), ('recC', 'eve@example.com'), ('recC', 'fay@example.com');
INSERT INTO base_airtable_demo.checks VALUES
    ('chk1', '["recA"]', '2026-04-01'), ('chk2', '["recA", "recB"]', '2026-04-02'),
    ('chk3', '"recA"', '2026-04-03'), ('chk4', NULL, '2026-04-04'), ('chk5', '["recB"]', '2026-04-05'),
    ('chk6', '["recC"]', '2026-04-06'), ('chk7', '["recZ"]', '2026-04-07'), ('chk8', '[]', '2026-04-08');
"""

DEMO_TABLES = ("base_orchard_demo.users", "base_orchard_demo.submissions", "base_orchard_demo.transitions",
               "base_orchard_demo.order_moves")


def _readers_sql() -> str:
    lines = []
    for role in ("role_all", "role_events", "role_no_users", "role_air_checks", "wh_u_demo"):
        lines += [f"CREATE ROLE {role} LOGIN",
                  f"GRANT USAGE ON SCHEMA marts_timeline TO {role}",
                  f"GRANT SELECT ON {EVENTS} TO {role}"]
    lines += [
        "GRANT pg_read_all_data TO role_all",
        # The event tables only: no parent, no participant table.
        "GRANT USAGE ON SCHEMA base_orchard_demo TO role_events",
        "GRANT SELECT ON base_orchard_demo.transitions, base_orchard_demo.order_moves TO role_events",
        # Event tables and parents, but not the participant table.
        "GRANT USAGE ON SCHEMA base_orchard_demo, base_orchard_shop TO role_no_users",
        "GRANT SELECT ON base_orchard_demo.transitions, base_orchard_demo.order_moves, "
        "base_orchard_demo.submissions, base_orchard_shop.orders TO role_no_users",
        # The checks, but not the table they link to.
        "GRANT USAGE ON SCHEMA base_airtable_demo TO role_air_checks",
        "GRANT SELECT ON base_airtable_demo.checks TO role_air_checks",
        # The scoped pattern (orpheus_engine/defs/warehouse_access): SELECT through a shared
        # role without USAGE; USAGE only on the schemas this person may open (not the shop).
        "CREATE ROLE demo_scoped_select NOLOGIN",
        "GRANT SELECT ON ALL TABLES IN SCHEMA base_orchard_demo, base_orchard_shop, base_airtable_demo "
        "TO demo_scoped_select",
        "GRANT demo_scoped_select TO wh_u_demo",
        "GRANT USAGE ON SCHEMA base_orchard_demo TO wh_u_demo",
    ]
    return ";\n".join(lines) + ";"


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
            rows = cur.fetchall() if cur.description else None
            if user != "postgres":  # readers: a skipped source or link raises no error and no notice
                assert conn.notices == []
            return rows

    def query_connect(self):
        return self.connect(QUERY_ROLE)


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("timelineviapg"))
    try:
        running = Pg(server)
        running.q(MIRRORS_SQL)
        running.q(provision.render_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(provision.render_query_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(_readers_sql())
        yield running
    finally:
        server.stop()


def _demo() -> dict:
    created = {"at": "created_at"}
    return {
        "spec_version": 2,
        "program": "demo",
        "participants": {"relation": "base_orchard_demo.users", "key": "id", "email": "email"},
        "sources": {
            "base_orchard_demo.users": {
                "entities": {"user_ref": "id"},
                "events": {"account_created": {"at": "created_at", "email_ref": "id"}},
            },
            "base_orchard_demo.transitions": {
                "entities": {"refs": {"submission_id": "submission_id"}},
                "participant_via": {"relation": "base_orchard_demo.submissions", "key": "id",
                                    "ref": "submission_id", "user_ref": "user_id"},
                "events": {"submission_state_changed": created},
            },
            "base_orchard_demo.order_moves": {
                "entities": {"refs": {"order_id": "order_ref"}},
                "participant_via": {"relation": "base_orchard_shop.orders", "key": "id",
                                    "ref": "order_ref", "user_ref": "user_id"},
                "events": {"order_moved": created},
            },
            "base_airtable_demo.checks": {
                "key": "record_id",
                "entities": {"refs": {"check_id": "record_id"}},
                "participant_via": {"relation": "base_airtable_demo.projects", "key": "record_id",
                                    "ref": "project", "ref_shape": "single_element_array", "email": "email"},
                "events": {"check_done": created},
            },
        },
    }


FPS = {
    "base_orchard_demo.users": {"id": "uuid", "email": "text", "created_at": "timestamp without time zone"},
    "base_orchard_demo.submissions": {"id": "integer", "user_id": "uuid"},
    "base_orchard_demo.transitions": {"id": "integer", "submission_id": "integer", "actor_id": "uuid",
                                      "created_at": "timestamp with time zone"},
    "base_orchard_demo.order_moves": {"id": "integer", "order_ref": "text",
                                      "created_at": "timestamp without time zone"},
    "base_orchard_shop.orders": {"id": "integer", "user_id": "uuid"},
    "base_airtable_demo.projects": {"record_id": "text", "email": "character varying"},
    "base_airtable_demo.checks": {"record_id": "text", "project": "jsonb",
                                  "created_at": "timestamp without time zone"},
}


def _fps() -> dict:
    return {relation: compiler.fingerprint(cols) for relation, cols in FPS.items()}


def _apply(pg: Pg, doc: dict, **kwargs):
    with closing(pg.connect(OPS_ROLE)) as conn:
        return manage.apply(conn, doc, ops_run_ref=RUN_REF, applied_by="test", reason="test",
                            connect_query=pg.query_connect, **kwargs)


def _emails(pg: Pg, user: str) -> dict[str, str | None]:
    return dict(pg.q(f"SELECT event_id, email FROM {EVENTS} WHERE program = 'demo'", user=user))


INDIRECT = {f"demo:submission_state_changed:{i}" for i in range(1, 10)} | {
    f"demo:order_moved:{i}" for i in range(1, 5)} | {f"demo:check_done:chk{i}" for i in range(1, 9)}


# The mapping document (no database)


def _with_via(**changes) -> dict:
    doc = _demo()
    via = doc["sources"]["base_orchard_demo.transitions"]["participant_via"]
    for name, value in changes.items():
        if value is None:
            via.pop(name, None)
        else:
            via[name] = value
    return doc


@pytest.mark.parametrize("changes, message", [
    ({"relation": "public.submissions"}, "base_\\* or derived_\\*"),
    ({"relation": "base_orchard_demo.transitions"}, "another table"),
    ({"key": "lower(id)"}, "column name"),
    ({"ref": None}, "missing ref"),
    ({"user_ref": None}, "exactly one of user_ref or email"),
    ({"email": "email"}, "exactly one of user_ref or email"),
    ({"ref_shape": "array"}, "ref_shape must be one of"),
    ({"key": "user_id"}, "different columns"),
    ({"sql": "true"}, "unknown field"),
])
def test_plan_rejects_bad_participant_via(changes, message):
    with pytest.raises(spec.SpecError, match=message):
        spec.plan(_with_via(**changes))


def test_plan_rejects_via_beside_a_direct_link_or_an_adapter():
    doc = _demo()
    doc["sources"]["base_airtable_demo.checks"]["entities"]["email"] = "record_id"
    with pytest.raises(spec.SpecError, match="own email cannot name participant_via"):
        spec.plan(doc)
    doc = _demo()
    del doc["participants"]
    del doc["sources"]["base_orchard_demo.users"]["events"]["account_created"]["email_ref"]
    with pytest.raises(spec.SpecError, match="user_ref needs the mapping's participants table"):
        spec.plan(doc)
    from orpheus_engine_tests.timeline_fixture import legacy_spec

    macondo = spec.from_legacy(legacy_spec())
    macondo["sources"]["base_orchard_ari.Review"]["participant_via"] = {
        "relation": "base_orchard_macondo.ships", "key": "id", "ref": "ship_id", "user_ref": "user_id"}
    with pytest.raises(spec.SpecError, match="adapter source cannot name participant_via"):
        spec.plan(macondo)
    macondo = spec.from_legacy(legacy_spec())
    macondo["sources"]["base_orchard_ari.Review"]["events"]["review_decided"]["email_via"] = {
        "relation": "base_orchard_macondo.ships", "key": "id", "ref": "ship_id", "user_ref": "user_id"}
    with pytest.raises(spec.SpecError, match="adapter source cannot name email_via"):
        spec.plan(macondo)


def test_plan_reads_parents_and_counts_via_toward_participants():
    plan = spec.plan(_demo())
    links = {s.name: plan.email_link(s) for s in plan.sources}
    assert links == {"base_airtable_demo.checks": "via", "base_orchard_demo.order_moves": "via",
                     "base_orchard_demo.transitions": "via", "base_orchard_demo.users": "participants"}
    req = plan.requirements()
    assert set(req["base_orchard_demo.submissions"]) == {"id", "user_id"}
    assert set(req["base_orchard_shop.orders"]) == {"id", "user_id"}
    assert req["base_airtable_demo.checks"]["project"] == ("jsonb",)
    assert "character varying" in req["base_airtable_demo.projects"]["email"]
    assert "base_orchard_shop.orders" in plan.relations()
    # The participant table is used only through a via link: still a valid mapping.
    doc = _demo()
    del doc["sources"]["base_orchard_demo.users"]
    assert spec.plan(doc).participants is not None
    # An email-form link needs no participant table.
    doc = _demo()
    del doc["participants"]
    del doc["sources"]["base_orchard_demo.transitions"]
    del doc["sources"]["base_orchard_demo.order_moves"]
    del doc["sources"]["base_orchard_demo.users"]
    assert [spec.plan(doc).email_link(s) for s in spec.plan(doc).sources] == ["via"]
    # A parent that is also a source: its columns must suit both uses.
    doc = _demo()
    doc["sources"]["base_orchard_demo.submissions"] = {
        "entities": {"user_ref": "user_id"}, "events": {"submitted": {"at": "created_at"}}}
    assert set(spec.plan(doc).requirements()["base_orchard_demo.submissions"]) == {"id", "user_id", "created_at"}
    doc["sources"]["base_orchard_demo.submissions"]["events"]["submitted"] = {"at": "user_id"}
    with pytest.raises(spec.SpecError, match="no one type allows"):
        spec.plan(doc).requirements()


def test_compiled_sql_groups_the_parent_and_gates_each_table():
    plan = spec.plan(_demo())
    compiled = {s.name: c for s, c in zip(plan.sources, compiler.compile_plan(plan, _fps()))}
    transitions = compiled["base_orchard_demo.transitions"]
    assert transitions.email_gates == (
        "marts_timeline.relation_ready('base_orchard_demo', 'submissions', "
        "ARRAY['id', 'user_id']::text[], ARRAY['integer', 'uuid']::text[])",
        "marts_timeline.relation_ready('base_orchard_demo', 'users', "
        "ARRAY['email', 'id']::text[], ARRAY['text', 'uuid']::text[])",
    )
    assert "HAVING count(*) = 1" in transitions.query
    assert 'tl_via ON tl_via.key = r."submission_id"\n' in transitions.query  # same type: no cast
    assert 'pp."id" = tl_via.value\n' in transitions.query  # uuid parent value against a uuid key
    assert "submissions" not in transitions.plain and "NULL::text AS email" in transitions.plain
    moves = compiled["base_orchard_demo.order_moves"]
    assert 'tl_via ON tl_via.key::text = r."order_ref"::text' in moves.query
    assert moves.email_gates[0].startswith("marts_timeline.relation_ready('base_orchard_shop', 'orders'")
    checks = compiled["base_airtable_demo.checks"]
    assert checks.email_gates == (
        "marts_timeline.relation_ready('base_airtable_demo', 'projects', "
        "ARRAY['email', 'record_id']::text[], ARRAY['character varying', 'text']::text[])",)
    assert ("WHEN jsonb_typeof(r.\"project\") = 'array' THEN CASE WHEN jsonb_array_length(r.\"project\") = 1 "
            "THEN r.\"project\" ->> 0 END END") in checks.query
    assert "tl_participant" not in checks.query and "tl_via.value AS email" in checks.query
    # The source's own gate includes the ref column; parents are not in it.
    assert "'submission_id'" in transitions.gates[0] and "submissions" not in transitions.gates[0]
    body = compiler.function_body([("demo", list(compiled.values()))])
    assert body.count("RETURN QUERY") == 8


# Reading the timeline


@pytest.fixture(scope="module")
def applied(pg):
    result = _apply(pg, _demo())
    assert result["applied"] and result["version"] == 1
    return result


def test_apply_counts_indirect_emails(pg, applied):
    counts = applied["counts"]
    assert counts["submission_state_changed"] == {"before": 0, "after": 9, "change": 9, "after_with_email": 3}
    assert counts["order_moved"] == {"before": 0, "after": 4, "change": 4, "after_with_email": 2}
    assert counts["check_done"] == {"before": 0, "after": 8, "change": 8, "after_with_email": 1}


def test_full_reader_gets_the_submitters_email_and_nulls_for_uncertain_links(pg, applied):
    rows = pg.q(f"SELECT event_id, user_ref, actor_ref, email FROM {EVENTS} "
                f"WHERE kind = 'submission_state_changed' ORDER BY occurred_at", user="role_all")
    assert rows == [
        ("demo:submission_state_changed:1", None, None, "ana@example.com"),
        ("demo:submission_state_changed:2", None, None, "bo@example.com"),
        ("demo:submission_state_changed:3", None, None, None),  # two submissions share the key
        ("demo:submission_state_changed:4", None, None, None),  # submitter has no participant row
        ("demo:submission_state_changed:5", None, None, None),  # submission without a user
        ("demo:submission_state_changed:6", None, None, None),  # blank address
        ("demo:submission_state_changed:7", None, None, None),  # no such submission
        ("demo:submission_state_changed:8", None, None, None),  # no ref
        ("demo:submission_state_changed:9", None, None, "ana@example.com"),
    ]
    emails = _emails(pg, "role_all")
    assert {k: emails[k] for k in sorted(emails) if k.startswith("demo:order_moved")} == {
        "demo:order_moved:1": "bo@example.com", "demo:order_moved:2": "cy@example.com",
        "demo:order_moved:3": None, "demo:order_moved:4": None}
    assert {k: emails[k] for k in sorted(emails) if k.startswith("demo:check_done")} == {
        "demo:check_done:chk1": "dee@example.com",
        "demo:check_done:chk2": None,  # two linked projects
        "demo:check_done:chk3": None,  # not an array
        "demo:check_done:chk4": None,
        "demo:check_done:chk5": None,  # blank address
        "demo:check_done:chk6": None,  # the linked record_id is duplicated
        "demo:check_done:chk7": None,  # no such project
        "demo:check_done:chk8": None,  # empty array
    }
    # One row per event: a duplicated parent never repeats an event.
    assert pg.q(f"SELECT count(*), count(DISTINCT event_id) FROM {EVENTS} WHERE program = 'demo'",
                user="role_all") == [(25, 25)]
    # The email joins across sources like hack_clubbers.email; user_ref filters are unchanged.
    assert pg.q(f"SELECT count(*) FROM {compiler.FUNCTION}('demo') WHERE email = lower(btrim(%s))",
                (" ANA@example.com",), user="role_all") == [(3,)]
    assert pg.q(f"SELECT count(*) FROM {compiler.FUNCTION}('demo', %s)", (U1,), user="role_all") == [(1,)]


def test_readers_without_a_parent_or_participant_table_get_events_without_emails(pg, applied):
    for role in ("role_events", "role_no_users"):
        emails = _emails(pg, role)
        assert set(emails) == {k for k in INDIRECT if not k.startswith("demo:check_done")}
        assert set(emails.values()) == {None}
    checks = _emails(pg, "role_air_checks")
    assert set(checks) == {k for k in INDIRECT if k.startswith("demo:check_done")}
    assert set(checks.values()) == {None}
    assert _emails(pg, OPS_ROLE) == {}  # the owner reads no mirror


def test_scoped_reader_gets_emails_only_through_schemas_it_may_open(pg, applied):
    emails = _emails(pg, "wh_u_demo")  # USAGE on base_orchard_demo only, SELECT through a role
    assert not any(k.startswith("demo:check_done") for k in emails)
    assert emails["demo:submission_state_changed:1"] == "ana@example.com"
    # The order's parent is in base_orchard_shop, which this person may not open.
    assert {v for k, v in emails.items() if k.startswith("demo:order_moved")} == {None}
    assert len([k for k in emails if k.startswith("demo:order_moved")]) == 4


def test_parent_changes_drop_emails_not_events(pg, applied):
    full = _emails(pg, "role_all")
    pg.q("ALTER TABLE base_orchard_demo.submissions RENAME COLUMN user_id TO user_old")
    try:
        emails = _emails(pg, "role_all")
        assert set(emails) == set(full)
        assert not any(v for k, v in emails.items() if k.startswith("demo:submission_state_changed"))
        assert emails["demo:order_moved:1"] == "bo@example.com"
        with closing(pg.connect(OPS_ROLE)) as conn:
            item = [i for i in manage.pending(conn)["items"] if i["table"] == "submissions"][0]
        assert item["breaks_mapping"] and item["broken_columns"] == ["user_id"]
    finally:
        pg.q("ALTER TABLE base_orchard_demo.submissions RENAME COLUMN user_old TO user_id")
    # A swapped parent (Orchard's drop and rename) keeps working: nothing depends on it.
    pg.q("CREATE TABLE base_orchard_demo.submissions_new (LIKE base_orchard_demo.submissions);"
         "INSERT INTO base_orchard_demo.submissions_new SELECT * FROM base_orchard_demo.submissions;"
         "DROP TABLE base_orchard_demo.submissions;"
         "ALTER TABLE base_orchard_demo.submissions_new RENAME TO submissions;"
         "GRANT SELECT ON base_orchard_demo.submissions TO role_no_users, demo_scoped_select")
    assert _emails(pg, "role_all") == full


def test_apply_refuses_a_parent_whose_columns_do_not_fit(pg, applied):
    doc = copy.deepcopy(_demo())
    doc["sources"]["base_orchard_demo.transitions"]["participant_via"]["user_ref"] = "created_at"
    with closing(pg.connect(OPS_ROLE)) as conn:
        current = manage.status(conn)["mappings"][0]["spec_sha256"]
    with pytest.raises(spec.SpecError, match="submissions.created_at is timestamp"):
        _apply(pg, doc, dry_run=True, expected_sha256=current)
    doc = copy.deepcopy(_demo())
    doc["sources"]["base_airtable_demo.checks"]["participant_via"]["ref"] = "record_id"
    with pytest.raises(spec.SpecError, match="checks.record_id is used in ways no one type allows"):
        _apply(pg, doc, dry_run=True, expected_sha256=current)


# Ordered links: a list of participant_via, the first non-NULL email wins


MULTI_SQL = """
CREATE SCHEMA base_airtable_multi;
CREATE TABLE base_airtable_multi.live(record_id text, email text);
CREATE TABLE base_airtable_multi.eliminated(record_id text, email text);
CREATE TABLE base_airtable_multi.checks(record_id text, project jsonb, project_eliminated jsonb, created_at timestamp);
INSERT INTO base_airtable_multi.live VALUES
    ('recL1', 'Live1@example.com'), ('recL2', ' '), ('recDup', 'ga@example.com'), ('recDup', 'gb@example.com');
INSERT INTO base_airtable_multi.eliminated VALUES
    ('recE1', 'elim1@example.com'), ('recE2', 'ELIM2@example.com '),
    ('recDup2', 'ha@example.com'), ('recDup2', 'hb@example.com');
INSERT INTO base_airtable_multi.checks VALUES
    ('m1', '["recL1"]', '["recE1"]', '2026-05-01'),  -- both resolve: the first link wins
    ('m2', NULL, '["recE1"]', '2026-05-02'),         -- first ref NULL
    ('m3', '["recZ"]', '["recE2"]', '2026-05-03'),   -- first ref matches no row
    ('m4', '["recL2"]', '["recE2"]', '2026-05-04'),  -- first parent's address is blank
    ('m5', '["recDup"]', '["recDup2"]', '2026-05-05'),  -- both ambiguous
    ('m6', '["recDup"]', '["recE1"]', '2026-05-06'), -- first ambiguous, second certain
    ('m7', NULL, NULL, '2026-05-07'),
    ('m8', '["recL1"]', NULL, '2026-05-08');
"""

MULTI_READERS = {  # role -> tables in base_airtable_multi it may read
    "role_m_live": ("checks", "live"),
    "role_m_elim": ("checks", "eliminated"),
    "role_m_checks": ("checks",),
}


def _multi() -> dict:
    link = {"key": "record_id", "ref_shape": "single_element_array", "email": "email"}
    return {
        "spec_version": 2,
        "program": "multi",
        "sources": {
            "base_airtable_multi.checks": {
                "key": "record_id",
                "entities": {},
                "participant_via": [
                    {**link, "relation": "base_airtable_multi.live", "ref": "project"},
                    {**link, "relation": "base_airtable_multi.eliminated", "ref": "project_eliminated"},
                ],
                "events": {"check_done": {"at": "created_at"}},
            },
        },
    }


def test_plan_accepts_an_ordered_list_of_links():
    plan = spec.plan(_multi())
    (source,) = plan.sources
    assert [v.relation for v in source.vias] == ["base_airtable_multi.live", "base_airtable_multi.eliminated"]
    assert plan.email_link(source) == "via"
    req = plan.requirements()
    assert set(req["base_airtable_multi.checks"]) == {"record_id", "project", "project_eliminated", "created_at"}
    assert set(req["base_airtable_multi.eliminated"]) == {"record_id", "email"}
    # One object and a one-item list are the same link.
    single = _demo()
    listed = _demo()
    via = listed["sources"]["base_orchard_demo.transitions"]["participant_via"]
    listed["sources"]["base_orchard_demo.transitions"]["participant_via"] = [via]
    assert spec.plan(single).sources == spec.plan(listed).sources


@pytest.mark.parametrize("links, message", [
    ([], "list of 1-3 objects"),
    ("base_airtable_multi.live", "list of 1-3 objects"),
    ([{"relation": "base_airtable_multi.live", "key": "record_id", "ref": "project", "email": "email"}] * 2,
     "one parent and ref twice"),
    ([{"relation": f"base_airtable_multi.t{i}", "key": "record_id", "ref": "project", "email": "email"}
      for i in range(4)], "list of 1-3 objects"),
    ([{"relation": "base_airtable_multi.live", "key": "record_id", "ref": "project"}], r"\[0\] needs exactly one"),
])
def test_plan_rejects_bad_link_lists(links, message):
    doc = _multi()
    doc["sources"]["base_airtable_multi.checks"]["participant_via"] = links
    with pytest.raises(spec.SpecError, match=message):
        spec.plan(doc)
    # A user_ref link anywhere in the list needs the participant table.
    doc = _multi()
    doc["sources"]["base_airtable_multi.checks"]["participant_via"][1] = {
        "relation": "base_airtable_multi.eliminated", "key": "record_id", "ref": "project_eliminated",
        "ref_shape": "single_element_array", "user_ref": "email"}
    with pytest.raises(spec.SpecError, match="needs the mapping's participants table"):
        spec.plan(doc)


MULTI_FPS = {
    "base_airtable_multi.checks": {"record_id": "text", "project": "jsonb", "project_eliminated": "jsonb",
                                   "created_at": "timestamp without time zone"},
    "base_airtable_multi.live": {"record_id": "text", "email": "text"},
    "base_airtable_multi.eliminated": {"record_id": "text", "email": "text"},
}


def _gate_of(table: str) -> str:
    return (f"marts_timeline.relation_ready('base_airtable_multi', '{table}', "
            "ARRAY['email', 'record_id']::text[], ARRAY['text', 'text']::text[])")


def test_compiled_links_coalesce_in_order_and_fall_back_per_readable_parent():
    plan = spec.plan(_multi())
    fps = {relation: compiler.fingerprint(cols) for relation, cols in MULTI_FPS.items()}
    (checks,) = compiler.compile_plan(plan, fps)
    live, elim = _gate_of("live"), _gate_of("eliminated")
    assert checks.email_gates == (live, elim)
    assert "coalesce(tl_via.value, tl_via_2.value) AS email" in checks.query
    assert '"base_airtable_multi"."live" v' in checks.query and '"base_airtable_multi"."eliminated" v' in checks.query
    # Only the second parent readable, then only the first: each query names only its gated tables.
    assert [g for g, _ in checks.partial] == [(live,), (elim,)]
    only_live, only_elim = (q for _, q in checks.partial)
    assert "eliminated" not in only_live and "tl_via.value AS email" in only_live
    assert '"live"' not in only_elim and "tl_via_2.value AS email" in only_elim
    assert "eliminated" not in checks.plain and '"live"' not in checks.plain
    body = compiler.function_body([("multi", [checks])])
    assert body.count("RETURN QUERY") == 4 and body.count("ELSIF") == 2


def test_three_links_with_a_participant_table_dedupe_its_gate():
    doc = _demo()
    doc["sources"]["base_orchard_demo.transitions"]["participant_via"] = [
        {"relation": "base_orchard_demo.submissions", "key": "id", "ref": "submission_id", "user_ref": "user_id"},
        {"relation": "base_orchard_shop.orders", "key": "id", "ref": "submission_id", "user_ref": "user_id"},
        {"relation": "base_airtable_demo.projects", "key": "record_id", "ref": "submission_id", "email": "email"},
    ]
    plan = spec.plan(doc)
    compiled = {s.name: c for s, c in zip(plan.sources, compiler.compile_plan(plan, _fps()))}
    transitions = compiled["base_orchard_demo.transitions"]
    assert len(transitions.email_gates) == 4  # three parents and the participant table once
    assert len(transitions.partial) == 6  # 2**3 - 1 subsets, the full one first
    # Each pair: two parents and users. The projects-only link has no users gate.
    assert [len(g) for g, _ in transitions.partial] == [3, 3, 3, 2, 2, 1]
    assert "coalesce(tl_participant.email, tl_participant_2.email, tl_via_3.value) AS email" in transitions.query
    assert transitions.query.count("LEFT JOIN LATERAL") == 2


@pytest.fixture(scope="module")
def applied_multi(pg, applied):
    pg.q(MULTI_SQL)
    lines = []
    for role, tables in MULTI_READERS.items():
        lines += [f"CREATE ROLE {role} LOGIN", f"GRANT USAGE ON SCHEMA marts_timeline TO {role}",
                  f"GRANT SELECT ON {EVENTS} TO {role}", f"GRANT USAGE ON SCHEMA base_airtable_multi TO {role}",
                  f"GRANT SELECT ON {', '.join('base_airtable_multi.' + t for t in tables)} TO {role}"]
    pg.q(";\n".join(lines))
    pg.q("GRANT USAGE ON SCHEMA base_airtable_multi TO hc_warehouse_ops_query; "
         "GRANT SELECT ON ALL TABLES IN SCHEMA base_airtable_multi TO hc_warehouse_ops_query;")
    result = _apply(pg, _multi())
    assert result["applied"]
    return result


def _multi_emails(pg: Pg, user: str) -> dict[str, str | None]:
    rows = pg.q(f"SELECT source_pk ->> 'record_id', email FROM {EVENTS} WHERE program = 'multi'", user=user)
    assert len(rows) == len({r[0] for r in rows})  # one row per event, whatever the reader can read
    return dict(rows)


def test_ordered_links_fall_back_and_the_first_wins(pg, applied_multi):
    assert applied_multi["counts"]["check_done"] == {"before": 0, "after": 8, "change": 8, "after_with_email": 6}
    assert _multi_emails(pg, "role_all") == {
        "m1": "live1@example.com", "m2": "elim1@example.com", "m3": "elim2@example.com",
        "m4": "elim2@example.com", "m5": None, "m6": "elim1@example.com", "m7": None, "m8": "live1@example.com"}


def test_each_parent_is_gated_on_its_own(pg, applied_multi):
    assert _multi_emails(pg, "role_m_live") == {
        "m1": "live1@example.com", "m2": None, "m3": None, "m4": None, "m5": None, "m6": None, "m7": None,
        "m8": "live1@example.com"}
    assert _multi_emails(pg, "role_m_elim") == {
        "m1": "elim1@example.com", "m2": "elim1@example.com", "m3": "elim2@example.com",
        "m4": "elim2@example.com", "m5": None, "m6": "elim1@example.com", "m7": None, "m8": None}
    assert _multi_emails(pg, "role_m_checks") == {f"m{i}": None for i in range(1, 9)}
    assert _multi_emails(pg, "wh_u_demo") == {}  # no USAGE on the schema: no events at all
    # The demo program is unchanged by a second mapping.
    assert pg.q(f"SELECT count(*) FROM {EVENTS} WHERE program = 'demo'", user="role_all") == [(25,)]


def test_a_changed_first_parent_falls_through_to_the_second(pg, applied_multi):
    pg.q("ALTER TABLE base_airtable_multi.live RENAME COLUMN email TO email_old")
    try:
        emails = _multi_emails(pg, "role_all")
        assert emails["m1"] == "elim1@example.com" and emails["m8"] is None
    finally:
        pg.q("ALTER TABLE base_airtable_multi.live RENAME COLUMN email_old TO email")
    assert _multi_emails(pg, "role_all")["m1"] == "live1@example.com"


def test_actor_ref_beats_participant_via_and_mixed_event_email_via_splits_gates(pg, applied_multi):
    # A single table with both an actor_ref event (reviewer) and an email_via event (submitter via parent).
    doc = {
        "spec_version": 2,
        "program": "mixed",
        "participants": {"relation": "base_orchard_demo.users", "key": "id", "email": "email"},
        "sources": {
            "base_orchard_demo.transitions": {
                "entities": {"refs": {"submission_id": "submission_id"}},
                "events": {
                    "transition_reviewed": {"at": "created_at", "actor_ref": "actor_id"},
                    "transition_via_parent": {
                        "at": "created_at",
                        "email_via": {
                            "relation": "base_orchard_demo.submissions", "key": "id",
                            "ref": "submission_id", "user_ref": "user_id",
                        },
                    },
                },
            },
        },
    }
    plan = spec.plan(doc)
    assert plan.email_link(plan.sources[0]) == "mixed"
    res = _apply(pg, doc)
    assert res["applied"]
    rows = dict(pg.q(
        f"SELECT event_id, email FROM {EVENTS} WHERE program = 'mixed' AND source_pk ->> 'id' = '1'",
        user="role_all",
    ))
    assert rows == {
        "mixed:transition_reviewed:1": "cy@example.com",  # actor U4
        "mixed:transition_via_parent:1": "ana@example.com",  # parent submission's user U1
    }
    # When actor_ref is present alongside legacy participant_via, actor_ref wins (actor, not subject).
    legacy_doc = copy.deepcopy(_demo())
    legacy_doc["program"] = "legacy_via"
    legacy_doc["sources"]["base_orchard_demo.transitions"]["entities"]["actor_ref"] = "actor_id"
    res2 = _apply(pg, legacy_doc)
    assert res2["applied"]
    rows2 = dict(pg.q(
        f"SELECT event_id, email FROM {EVENTS} WHERE program = 'legacy_via' "
        f"AND kind = 'submission_state_changed' AND source_pk ->> 'id' IN ('1', '9')",
        user="role_all",
    ))
    assert rows2 == {
        "legacy_via:submission_state_changed:1": "cy@example.com",  # actor U4, not submitter U1
        "legacy_via:submission_state_changed:9": "ana@example.com",  # actor U1
    }
