"""marts_timeline.events.email on a throwaway Postgres: actor emails, permissions, the upgrade.

A made-up program ("demo") with a participant table, sources that resolve actor
emails by actor_ref, email_ref, per-event row email, and sources/events with no
reliable actor (which stay NULL and never fall back to user_ref). Every reader
connects as its own login. Only synthetic rows and example.com addresses.
"""

from __future__ import annotations

import copy
from contextlib import closing

import psycopg2
import pytest

from orpheus_engine.timeline import compiler, install, manage, spec
from orpheus_engine_tests import local_postgres
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops.schema import OPS_ROLE, QUERY_ROLE

RUN_REF = "runs/2026-12-16-timeline-email-test.md@abc1234"
EVENTS = compiler.VIEW
U1 = "11111111-1111-4111-8111-111111111111"
U2 = "22222222-2222-4222-8222-222222222222"
U3 = "33333333-3333-4333-8333-333333333333"
U4 = "44444444-4444-4444-8444-444444444444"  # reviewer
U9 = "99999999-9999-4999-8999-999999999999"  # no participant row

MIRRORS_SQL = f"""
CREATE SCHEMA base_orchard_demo;
CREATE TABLE base_orchard_demo.users(id uuid PRIMARY KEY, email varchar(200), created_at timestamp);
CREATE TABLE base_orchard_demo.projects(
    id int, user_id uuid, reviewer_id uuid, created_at timestamp, reviewed_at timestamp, archived_at timestamp
);
CREATE TABLE base_orchard_demo.posts(id int, author text, created_at timestamptz);
CREATE TABLE base_orchard_demo.transitions(id int, project_id int, created_at timestamp);
CREATE SCHEMA base_airtable_demo;
CREATE TABLE base_airtable_demo.submissions(record_id text, email text, created_at timestamp, synced_at timestamp);

INSERT INTO base_orchard_demo.users VALUES
    ('{U1}', '  Ana@Example.COM ', '2026-01-01'), ('{U2}', '   ', '2026-01-02'),
    ('{U3}', NULL, '2026-01-03'), ('{U4}', 'REV@example.com', '2026-01-03');
INSERT INTO base_orchard_demo.projects VALUES
    (1, '{U1}', '{U4}', '2026-01-04', '2026-01-15', '2026-01-20'),
    (2, '{U2}', NULL,   '2026-01-05', '2026-01-16', NULL),
    (3, '{U3}', '{U9}', '2026-01-06', '2026-01-17', NULL),
    (4, '{U9}', NULL,   '2026-01-07', NULL,         NULL),
    (5, NULL,   NULL,   '2026-01-08', NULL,         NULL);
INSERT INTO base_orchard_demo.posts VALUES (1, '{U1}', '2026-01-09 10:00+00'), (2, 'not-a-uuid', '2026-01-10 10:00+00');
INSERT INTO base_orchard_demo.transitions VALUES (1, 1, '2026-01-11');
INSERT INTO base_airtable_demo.submissions VALUES
    ('rec1', 'BEN@example.com ', '2026-01-12', '2026-01-18'),
    ('rec2', '', '2026-01-13', NULL),
    ('rec3', NULL, '2026-01-14', NULL);
"""


def _readers_sql() -> str:
    lines = []
    for role in ("role_all", "role_projects", "role_air", "role_none", "wh_u_demo"):
        lines += [f"CREATE ROLE {role} LOGIN",
                  f"GRANT USAGE ON SCHEMA marts_timeline TO {role}",
                  f"GRANT SELECT ON {EVENTS} TO {role}"]
    lines += [
        "GRANT pg_read_all_data TO role_all",
        # May read the event tables but not the participant table.
        "GRANT USAGE ON SCHEMA base_orchard_demo TO role_projects",
        "GRANT SELECT ON base_orchard_demo.projects, base_orchard_demo.posts, "
        "base_orchard_demo.transitions TO role_projects",
        # A column grant on the participant table is not a table grant: still no email.
        "GRANT SELECT (id) ON base_orchard_demo.users TO role_projects",
        "GRANT USAGE ON SCHEMA base_airtable_demo TO role_air",
        "GRANT SELECT ON ALL TABLES IN SCHEMA base_airtable_demo TO role_air",
        # The scoped pattern (orpheus_engine/defs/warehouse_access): SELECT through a shared
        # role without USAGE; USAGE only on the schemas this person may open.
        "CREATE ROLE demo_scoped_select NOLOGIN",
        "GRANT SELECT ON ALL TABLES IN SCHEMA base_orchard_demo TO demo_scoped_select",
        "GRANT SELECT ON ALL TABLES IN SCHEMA base_airtable_demo TO demo_scoped_select",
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
            if user != "postgres":  # readers: a skipped source raises no error and no notice
                assert conn.notices == []
            return rows

    def query_connect(self):
        return self.connect(QUERY_ROLE)


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("timelineemailpg"))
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
            "base_orchard_demo.projects": {
                "entities": {"user_ref": "user_id", "project_ref": "id"},
                "events": {
                    "project_created": {"at": "created_at", "actor_ref": "user_id"},
                    "project_reviewed": {"at": "reviewed_at", "actor_ref": "reviewer_id"},
                    # No actor column: email stays NULL even though user_ref is mapped.
                    "project_auto_archived": {"at": "archived_at"},
                },
            },
            "base_orchard_demo.posts": {
                "entities": {"user_ref": "author"},
                "events": {"post_published": {"at": "created_at", "actor_ref": "author"}},
            },
            # No actor link: email stays NULL.
            "base_orchard_demo.transitions": {
                "entities": {"project_ref": "project_id"},
                "events": {"project_moved": created},
            },
            "base_airtable_demo.submissions": {
                "key": "record_id",
                "entities": {},
                "events": {
                    "submitted": {"at": "created_at", "email": "email"},
                    "auto_synced": {"at": "synced_at"},
                },
            },
        },
    }


def _apply(pg: Pg, doc: dict, **kwargs):
    with closing(pg.connect(OPS_ROLE)) as conn:
        return manage.apply(conn, doc, ops_run_ref=RUN_REF, applied_by="test", reason="test",
                            connect_query=pg.query_connect, **kwargs)


def _emails(pg: Pg, user: str) -> dict[str, str | None]:
    rows = pg.q(f"SELECT event_id, email FROM {EVENTS} WHERE program = 'demo'", user=user)
    return dict(rows)


# The mapping document (no database)


@pytest.mark.parametrize("participants", [
    {"relation": "base_orchard_demo.users", "key": "id"},
    {"relation": "base_orchard_demo.users", "key": "id", "email": "email", "sql": "true"},
    {"relation": "public.users", "key": "id", "email": "email"},
    {"relation": "ops.ops_api_keys", "key": "id", "email": "email"},
    {"relation": "base_orchard_demo.users", "key": "id", "email": "lower(email)"},
    {"relation": "base_orchard_demo.users", "key": "id", "email": "id"},
    "base_orchard_demo.users",
])
def test_plan_rejects_bad_participants(participants):
    doc = _demo()
    doc["participants"] = participants
    with pytest.raises(spec.SpecError):
        spec.plan(doc)


def test_plan_rejects_bad_row_emails_and_useless_participants():
    doc = _demo()
    doc["sources"]["base_airtable_demo.submissions"]["events"]["submitted"]["email"] = "lower(email)"
    with pytest.raises(spec.SpecError, match="column name"):
        spec.plan(doc)
    # An event cannot name two email fields at once.
    doc = _demo()
    doc["sources"]["base_orchard_demo.projects"]["events"]["project_created"]["email"] = "user_id"
    doc["sources"]["base_orchard_demo.projects"]["events"]["project_created"]["email_ref"] = "user_id"
    with pytest.raises(spec.SpecError, match="at most one of email, email_ref or email_via"):
        spec.plan(doc)
    # email_ref requires participants.
    doc = _demo()
    del doc["participants"]
    with pytest.raises(spec.SpecError, match="email_ref needs the mapping's participants table"):
        spec.plan(doc)
    # participants set, but no event resolves an actor email through it (user_ref alone is not enough).
    doc = _demo()
    for source in doc["sources"].values():
        source["entities"].pop("actor_ref", None)
        for ev in source["events"].values():
            ev.pop("actor_ref", None)
            ev.pop("email_ref", None)
    with pytest.raises(spec.SpecError, match="no event resolves an actor email through it"):
        spec.plan(doc)
    # An adapter source can name only the adapter's own columns.
    from orpheus_engine_tests.timeline_fixture import legacy_spec

    macondo = spec.from_legacy(legacy_spec())
    macondo["sources"]["base_orchard_ari.Review"]["events"]["review_decided"]["email"] = "email"
    with pytest.raises(spec.SpecError, match="has no column 'email'"):
        spec.plan(macondo)


def test_plan_records_the_participant_table_and_email_links():
    plan = spec.plan(_demo())
    assert plan.participants.relation == "base_orchard_demo.users"
    links = {s.name: plan.email_link(s) for s in plan.sources}
    assert links == {
        "base_airtable_demo.submissions": "row",
        "base_orchard_demo.posts": "participants",
        "base_orchard_demo.projects": "participants",
        "base_orchard_demo.transitions": None,
        "base_orchard_demo.users": "participants",
    }
    projects = [s for s in plan.sources if s.name == "base_orchard_demo.projects"][0]
    by_kind = {e.kind: plan.event_email_link(projects, e) for e in projects.events}
    assert by_kind == {
        "project_auto_archived": None,
        "project_created": ("participants", "user_id"),
        "project_reviewed": ("participants", "reviewer_id"),
    }
    users = plan.requirements()["base_orchard_demo.users"]
    assert set(users) == {"id", "email", "created_at"}
    assert "character varying" in users["email"] and "uuid" in users["id"]
    # A mapping without participants or row emails is unchanged: no email links.
    plain = _demo()
    del plain["participants"]
    del plain["sources"]["base_orchard_demo.users"]["events"]["account_created"]["email_ref"]
    del plain["sources"]["base_airtable_demo.submissions"]["events"]["submitted"]["email"]
    plain_plan = spec.plan(plain)
    assert not any(plain_plan.email_link(s) for s in plain_plan.sources)
    assert "email" not in plain_plan.requirements()["base_orchard_demo.users"]


def test_compiled_sql_normalizes_and_gates_the_participant_table():
    plan = spec.plan(_demo())
    fps = {
        "base_orchard_demo.users": compiler.fingerprint(
            {"id": "uuid", "email": "character varying", "created_at": "timestamp without time zone"}),
        "base_orchard_demo.projects": compiler.fingerprint(
            {"id": "integer", "user_id": "uuid", "reviewer_id": "uuid",
             "created_at": "timestamp without time zone", "reviewed_at": "timestamp without time zone",
             "archived_at": "timestamp without time zone"}),
        "base_orchard_demo.posts": compiler.fingerprint(
            {"id": "integer", "author": "text", "created_at": "timestamp with time zone"}),
        "base_orchard_demo.transitions": compiler.fingerprint(
            {"id": "integer", "project_id": "integer", "created_at": "timestamp without time zone"}),
        "base_airtable_demo.submissions": compiler.fingerprint(
            {"record_id": "text", "email": "text", "created_at": "timestamp without time zone",
             "synced_at": "timestamp without time zone"}),
    }
    compiled = {s.name: c for s, c in zip(plan.sources, compiler.compile_plan(plan, fps))}
    projects = compiled["base_orchard_demo.projects"]
    assert projects.email_gates == ("marts_timeline.relation_ready('base_orchard_demo', 'users', "
                                    "ARRAY['email', 'id']::text[], ARRAY['character varying', 'uuid']::text[])",)
    assert 'pp."id" = r."user_id"\n' in projects.query  # same type: no cast, so the key's index applies
    assert 'pp."id" = r."reviewer_id"\n' in projects.query
    assert "NULLIF(lower(btrim(pp.\"email\"::text)), '')" in projects.query
    assert "LATERAL" not in projects.plain and "NULL::text AS email" in projects.plain
    assert 'pp."id"::text = r."author"::text' in compiled["base_orchard_demo.posts"].query
    users = compiled["base_orchard_demo.users"]
    assert "LATERAL" not in users.query and "NULLIF(lower(btrim(r.\"email\"::text)), '')" in users.query
    submissions = compiled["base_airtable_demo.submissions"]
    assert submissions.plain is None and "NULLIF(lower(btrim(r.\"email\"::text)), '')" in submissions.query
    assert "NULL::text AS email" in submissions.query  # auto_synced stays NULL on the same table
    assert compiled["base_orchard_demo.transitions"].plain is None
    assert "NULL::text AS email" in compiled["base_orchard_demo.transitions"].query
    body = compiler.function_body([("demo", list(compiled.values()))])
    assert body.count("RETURN QUERY") == 8  # three gated sources twice, two once
    assert compiler.result_signature().startswith("TABLE(event_id text, program text, kind text, ")
    assert "user_ref text, email text, project_ref text" in compiler.result_signature()


def test_install_sql_comments_the_email_column_only_when_it_exists():
    sql = install.render_sql("hc_warehouse_ops")
    assert "attname = ''email''" in sql or "attname = 'email'" in sql
    assert "hack_clubbers.email" in sql


# Reading the timeline


@pytest.fixture(scope="module")
def applied(pg):
    result = _apply(pg, _demo())
    assert result["applied"] and result["version"] == 1
    return result


def test_apply_reports_email_coverage(pg, applied):
    counts = applied["counts"]
    assert counts["project_created"] == {"before": 0, "after": 5, "change": 5, "after_with_email": 1}
    assert counts["project_reviewed"] == {"before": 0, "after": 3, "change": 3, "after_with_email": 1}
    assert counts["project_auto_archived"] == {"before": 0, "after": 1, "change": 1, "after_with_email": 0}
    assert counts["account_created"]["after_with_email"] == 2
    assert counts["post_published"]["after_with_email"] == 1
    assert counts["project_moved"]["after_with_email"] == 0
    assert counts["submitted"] == {"before": 0, "after": 3, "change": 3, "after_with_email": 1}
    assert counts["auto_synced"] == {"before": 0, "after": 1, "change": 1, "after_with_email": 0}


def test_full_reader_gets_normalized_direct_emails(pg, applied):
    rows = pg.q(f"SELECT event_id, user_ref, actor_ref, email FROM {EVENTS} WHERE program = 'demo' ORDER BY event_id",
                user="role_all")
    assert rows == [
        ("demo:account_created:" + U1, U1, None, "ana@example.com"),
        ("demo:account_created:" + U2, U2, None, None),  # blank address
        ("demo:account_created:" + U3, U3, None, None),
        ("demo:account_created:" + U4, U4, None, "rev@example.com"),
        ("demo:auto_synced:rec1", None, None, None),  # automation on same table: NULL, not submitter
        ("demo:post_published:1", U1, U1, "ana@example.com"),  # text actor_ref against a uuid key
        ("demo:post_published:2", "not-a-uuid", "not-a-uuid", None),
        ("demo:project_auto_archived:1", U1, None, None),  # no actor: NULL, never falls back to user_ref
        ("demo:project_created:1", U1, U1, "ana@example.com"),
        ("demo:project_created:2", U2, U2, None),
        ("demo:project_created:3", U3, U3, None),
        ("demo:project_created:4", U9, U9, None),  # no participant row
        ("demo:project_created:5", None, None, None),
        ("demo:project_moved:1", None, None, None),
        ("demo:project_reviewed:1", U1, U4, "rev@example.com"),  # reviewer, not submitter
        ("demo:project_reviewed:2", U2, None, None),  # NULL reviewer_id: stays NULL, never falls back to user_id
        ("demo:project_reviewed:3", U3, U9, None),  # unknown reviewer_id
        ("demo:submitted:rec1", None, None, "ben@example.com"),  # the row's own actor address
        ("demo:submitted:rec2", None, None, None),
        ("demo:submitted:rec3", None, None, None),
    ]
    # events_for returns the email column too, and email joins like hack_clubbers.email.
    assert pg.q(f"SELECT count(*) FROM {compiler.FUNCTION}('demo', %s) WHERE email = lower(btrim(%s))",
                (U1, " ANA@example.com"), user="role_all") == [(3,)]


def test_reader_without_the_participant_table_gets_rows_without_emails(pg, applied):
    emails = _emails(pg, "role_projects")
    assert set(emails) == {
        "demo:project_created:1", "demo:project_created:2", "demo:project_created:3",
        "demo:project_created:4", "demo:project_created:5",
        "demo:project_reviewed:1", "demo:project_reviewed:2", "demo:project_reviewed:3",
        "demo:project_auto_archived:1",
        "demo:post_published:1", "demo:post_published:2", "demo:project_moved:1",
    }
    assert set(emails.values()) == {None}


def test_each_reader_sees_only_emails_from_tables_it_may_read(pg, applied):
    assert _emails(pg, "role_air") == {
        "demo:auto_synced:rec1": None,
        "demo:submitted:rec1": "ben@example.com", "demo:submitted:rec2": None, "demo:submitted:rec3": None,
    }
    assert _emails(pg, "role_none") == {}
    assert _emails(pg, OPS_ROLE) == {}  # the owner reads no mirror
    scoped = _emails(pg, "wh_u_demo")  # USAGE on the Orchard schema only, SELECT through a role
    assert not any(k.startswith("demo:submitted") for k in scoped)
    assert scoped["demo:project_created:1"] == "ana@example.com"
    assert scoped["demo:project_reviewed:1"] == "rev@example.com"
    assert scoped["demo:project_auto_archived:1"] is None
    assert scoped["demo:account_created:" + U1] == "ana@example.com"


def test_participant_table_changes_drop_emails_not_events(pg, applied):
    full = _emails(pg, "role_all")
    pg.q("ALTER TABLE base_orchard_demo.users RENAME COLUMN email TO email_old")
    try:
        emails = _emails(pg, "role_all")
        assert set(emails) == set(full)  # every event still there, no error
        assert {k for k, v in emails.items() if v} == {"demo:submitted:rec1"}
    finally:
        pg.q("ALTER TABLE base_orchard_demo.users RENAME COLUMN email_old TO email")
    pg.q("ALTER TABLE base_orchard_demo.users ALTER COLUMN email TYPE text")
    try:
        assert {k for k, v in _emails(pg, "role_all").items() if v} == {"demo:submitted:rec1"}
        with closing(pg.connect(OPS_ROLE)) as conn:
            item = [i for i in manage.pending(conn)["items"] if i["table"] == "users"][0]
        assert item["breaks_mapping"] and item["broken_columns"] == ["email"]
    finally:
        pg.q("ALTER TABLE base_orchard_demo.users ALTER COLUMN email TYPE varchar(200)")
    assert _emails(pg, "role_all") == full
    # A duplicate participant key never duplicates another source's events.
    pg.q(f"ALTER TABLE base_orchard_demo.users DROP CONSTRAINT users_pkey;"
         f"INSERT INTO base_orchard_demo.users VALUES ('{U1}', 'aaa@example.com', '2026-02-01')")
    try:
        rows = pg.q(f"SELECT email FROM {EVENTS} WHERE kind = 'project_created' AND user_ref = %s", (U1,),
                    user="role_all")
        assert rows == [("aaa@example.com",)]
    finally:
        pg.q("DELETE FROM base_orchard_demo.users WHERE email = 'aaa@example.com';"
             "ALTER TABLE base_orchard_demo.users ADD PRIMARY KEY (id)")


def test_row_email_must_be_text(pg, applied):
    pg.q("CREATE TABLE base_airtable_demo.bad(record_id text, email int, created_at timestamp)")
    doc = _demo()
    doc["sources"]["base_airtable_demo.bad"] = {"key": "record_id", "entities": {"email": "email"},
                                                "events": {"bad_seen": {"at": "created_at"}}}
    with pytest.raises(spec.SpecError, match="email is integer"):
        _apply(pg, doc, dry_run=True, expected_sha256=applied["spec_sha256"])


# Upgrading a timeline compiled before email existed


def test_apply_rebuilds_a_function_without_email_and_keeps_grants(pg, applied, monkeypatch):
    old_columns = tuple(c for c in compiler.COLUMNS if c[0] != "email")
    with monkeypatch.context() as m:
        m.setattr(compiler, "COLUMNS", old_columns)
        old_sql = compiler.function_sql("\nBEGIN\n    RETURN;\nEND\n")
    with closing(pg.connect(OPS_ROLE)) as conn, conn.cursor() as cur:
        cur.execute(f"DROP VIEW {EVENTS}; DROP FUNCTION {compiler.FUNCTION_SIGNATURE};")
        cur.execute(old_sql)
        cur.execute(f"REVOKE ALL ON FUNCTION {compiler.FUNCTION_SIGNATURE} FROM PUBLIC")
        for role in ("role_all", "role_projects", "wh_u_demo"):
            cur.execute(f"GRANT EXECUTE ON FUNCTION {compiler.FUNCTION_SIGNATURE} TO {role}")
        cur.execute(f"CREATE VIEW {EVENTS} WITH (security_invoker = true) AS SELECT * FROM {compiler.FUNCTION}()")
        cur.execute(f"GRANT SELECT ON {EVENTS} TO role_all, role_projects, role_air, wh_u_demo")
    acl_sql = ("SELECT (SELECT relacl::text FROM pg_class WHERE oid = %s::regclass), "
               "(SELECT proacl::text FROM pg_proc WHERE oid = to_regprocedure(%s))")
    assert pg.q(f"SELECT count(*) FROM {EVENTS}", user="role_all") == [(0,)]
    with pytest.raises(psycopg2.errors.UndefinedColumn):
        pg.q(f"SELECT email FROM {EVENTS}", user="role_all")
    # The administrator's install keeps the old function and skips the missing column's comment.
    pg.q(install.render_sql(OPS_ROLE).replace("BEGIN;", "", 1).replace("COMMIT;", ""))
    assert pg.q(compiler.INSTALLED_RESULT_SQL, (compiler.FUNCTION_SIGNATURE,))[0][0] != compiler.result_signature()
    acls = pg.q(acl_sql, (EVENTS, compiler.FUNCTION_SIGNATURE))
    assert not any(item.startswith("=") for item in acls[0][1].strip("{}").split(","))  # PUBLIC revoked

    # A dry run rolls the rebuild back.
    dry = _apply(pg, _demo(), dry_run=True, expected_sha256=applied["spec_sha256"])
    assert dry["changed"] is False
    assert pg.q(compiler.INSTALLED_RESULT_SQL, (compiler.FUNCTION_SIGNATURE,))[0][0] != compiler.result_signature()

    again = _apply(pg, _demo(), expected_sha256=applied["spec_sha256"])
    assert again["changed"] is False and again["version"] == 1
    assert pg.q(compiler.INSTALLED_RESULT_SQL, (compiler.FUNCTION_SIGNATURE,)) == [(compiler.result_signature(),)]
    assert pg.q(acl_sql, (EVENTS, compiler.FUNCTION_SIGNATURE)) == acls
    owners = pg.q("SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = %s::regclass", (EVENTS,))
    assert owners == [(OPS_ROLE,)]
    comments = dict(pg.q("SELECT a.attname, col_description(a.attrelid, a.attnum) FROM pg_attribute a "
                         "WHERE a.attrelid = %s::regclass AND a.attnum > 0", (EVENTS,)))
    assert comments == compiler.COLUMN_COMMENTS
    assert pg.q("SELECT obj_description(%s::regclass, 'pg_class')", (EVENTS,)) == [(compiler.VIEW_COMMENT,)]
    assert _emails(pg, "role_all")["demo:project_created:1"] == "ana@example.com"
    assert set(_emails(pg, "role_projects").values()) == {None}
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        pg.q(f"SELECT * FROM {EVENTS}", user="role_none")  # never had a grant, still has none
    with closing(pg.connect(OPS_ROLE)) as conn:
        assert manage.status(conn)["compiled"]["in_sync"]


def test_a_mapping_without_email_links_still_compiles(pg, applied):
    doc = copy.deepcopy(_demo())
    del doc["participants"]
    del doc["sources"]["base_orchard_demo.users"]["events"]["account_created"]["email_ref"]
    del doc["sources"]["base_airtable_demo.submissions"]["events"]["submitted"]["email"]
    with closing(pg.connect(OPS_ROLE)) as conn:
        current = manage.status(conn)["mappings"][0]["spec_sha256"]
    result = _apply(pg, doc, dry_run=True, expected_sha256=current)
    assert result["counts"]["project_created"] == {"before": 5, "after": 5, "change": 0}


def test_macondo_ari_reviews_with_reviewer_resolves_reviewer_email(pg, applied):
    pg.q("""
        CREATE SCHEMA base_orchard_macondo;
        CREATE TABLE base_orchard_macondo.users(id text, email text, created_at timestamp);
        CREATE TABLE base_orchard_macondo.ships(
            id int, created_at timestamp, user_id text, project_id int,
            ari_submission_id text, airtable_record_id text
        );
        CREATE SCHEMA base_orchard_ari;
        CREATE TABLE base_orchard_ari."Submission"(id text, "receivedAt" timestamp);
        CREATE TABLE base_orchard_ari."Review"(
            id text, "submissionId" text, "reviewerId" text, decision text, "createdAt" timestamp
        );
        CREATE TABLE base_orchard_ari."User"(id text, email text);
        INSERT INTO base_orchard_macondo.users VALUES ('maker1', 'maker@example.com', '2026-01-01');
        INSERT INTO base_orchard_macondo.ships VALUES (10, '2026-01-02', 'maker1', 100, 'sub1', NULL);
        INSERT INTO base_orchard_ari."Submission" VALUES ('sub1', '2026-01-02 00:01:00');
        INSERT INTO base_orchard_ari."User" VALUES
            ('rev1', '  Reviewer@Example.COM '),
            ('dup', 'a@example.com'), ('dup', 'b@example.com');
        INSERT INTO base_orchard_ari."Review" VALUES
            ('r1', 'sub1', 'rev1', 'approved', '2026-01-03'),
            ('r2', 'sub1', NULL, 'changes', '2026-01-04'),
            ('r3', 'sub1', 'missing', 'rejected', '2026-01-05'),
            ('r4', 'sub1', 'dup', 'approved', '2026-01-06');
        GRANT USAGE ON SCHEMA base_orchard_macondo, base_orchard_ari TO hc_warehouse_ops_query;
        GRANT SELECT ON ALL TABLES IN SCHEMA base_orchard_macondo TO hc_warehouse_ops_query;
        GRANT SELECT ON ALL TABLES IN SCHEMA base_orchard_ari TO hc_warehouse_ops_query;
    """)
    doc = {
        "spec_version": 2,
        "program": "macondo",
        "participants": {"relation": "base_orchard_macondo.users", "key": "id", "email": "email"},
        "sources": {
            "base_orchard_macondo.ships": {
                "entities": {"user_ref": "user_id", "project_ref": "project_id", "refs": {"ship_id": "id"}},
                "events": {"ship_submitted": {"at": "created_at", "actor_ref": "user_id"}},
            },
            "base_orchard_ari.Review": {
                "adapter": "macondo_ari_reviews_with_reviewer",
                "entities": {"user_ref": "user_id", "project_ref": "project_id", "refs": {"ship_id": "ship_id"}},
                "events": {
                    "review_decided": {
                        "at": "createdAt",
                        "email": "reviewer_email",
                        "summary": {"outcome": {"column": "decision", "values": ["approved", "changes", "rejected"]}},
                    }
                },
            },
        },
    }
    res = _apply(pg, doc)
    assert res["applied"]
    rows = pg.q(f"SELECT event_id, user_ref, email FROM {EVENTS} WHERE program = 'macondo' ORDER BY event_id",
                user="role_all")
    assert rows == [
        ("macondo:review_decided:r1", "maker1", "reviewer@example.com"),
        ("macondo:review_decided:r2", "maker1", None),
        ("macondo:review_decided:r3", "maker1", None),
        ("macondo:review_decided:r4", "maker1", None),  # duplicate User.id: NULL, never duplicated
        ("macondo:ship_submitted:10", "maker1", "maker@example.com"),
    ]
