"""Isolated Macondo timeline. Use only synthetic rows and a throwaway server."""

import json
from pathlib import Path

import psycopg2
import pytest

from experiments.one_off_timeline import compile as compiler
from orpheus_engine_tests import local_postgres

SQL = Path(__file__).parents[1] / "experiments" / "one_off_timeline"
EVENTS = "marts_one_off_timeline_experiment.events"


@pytest.fixture
def cursor(tmp_path):
    if not local_postgres.available():
        pytest.skip("needs local PostgreSQL")
    pg = local_postgres.start(tmp_path)
    try:
        conn = psycopg2.connect(pg.dsn())
        conn.autocommit = True
        with conn.cursor() as cur:
            yield cur
        conn.close()
    finally:
        pg.stop()


def spec():
    def source(entities, events, adapter=None):
        result = {"entities": {k: k for k in entities}, "events": events}
        if adapter:
            result["adapter"] = adapter
        return result

    user = ["user_id"]
    project = user + ["project_id"]
    ship = project + ["ship_id"]
    created = {"at": "created_at"}
    sources = {
        "base_orchard_macondo.users": source([], {"account_created": created}),
        "base_orchard_macondo.projects": source(user, {"project_created": created}),
        "base_orchard_macondo.journals": source(project, {
            "journal_created": created, "journal_reviewed": {"at": "reviewed_at"},
        }),
        "base_orchard_macondo.daily_project_activity": source(project, {"coding_day": {
            "day": "day", "seconds": "hackatime_seconds", "when": {"positive": "hackatime_seconds"},
        }}),
        "base_orchard_macondo.ships": source(project, {"ship_submitted": created}),
        "base_orchard_macondo.project_grants": source(ship, {
            "grant_created": created, "grant_sent": {"at": "sent_at", "actor": "sent_by_user_id"},
            "grant_cancelled": {"at": "cancelled_at"},
        }),
        "base_orchard_macondo.shop_orders": source(user, {"order_placed": created}),
        "base_orchard_ari.Submission": source(ship, {
            "ari_submission_received": {"at": "receivedAt"},
        }, "ari_submissions"),
        "base_orchard_ari.Review": source(ship, {"review_decided": {
            "at": "createdAt", "outcome": {"decision": ["changes", "approved"]},
        }}, "ari_reviews"),
        "base_airtable_unified_ysws_projects_db.approved_projects": source(ship, {
            "ysws_approved": {"day": "approved_at"},
        }, "ysws_approvals"),
        "base_orchard_theseus.letters": source(user + ["order_id"], {
            "letter_mailed": {"at": "mailed_at"}, "letter_received": {"at": "received_at"},
        }, "order_letters"),
    }
    return {"version": 1, "program": "macondo", "sources": sources}


@pytest.mark.parametrize("invalid", [
    {"at": "now()"}, {"at": "created_at; DROP TABLE users"},
    {"at": "created_at", "day": "day"}, {"at": "created_at", "actor": "email"},
    {"day": "day", "when": {"sql": "true"}}, {"at": "created_at", "raw": "select 1"},
    {"at": "created_at", "seconds": "body"}, {"at": "x", "outcome": {"decision": ["text"]}},
])
def test_reject_invalid_events(invalid):
    doc = spec()
    doc["sources"]["base_orchard_macondo.users"]["events"]["account_created"] = invalid
    with pytest.raises(ValueError):
        compiler.compile_map(doc)


def test_reject_invalid_sources_and_duplicate_keys():
    with pytest.raises(ValueError):
        json.loads('{"a": 1, "a": 2}', object_pairs_hook=compiler.unique_keys)
    for name in ("pg_catalog.pg_authid", "base_orchard_macondo.users;--", "base_orchard_ari.Review"):
        doc = spec()
        doc["sources"][name] = doc["sources"].pop("base_orchard_macondo.users")
        with pytest.raises(ValueError):
            compiler.compile_map(doc)
    doc = spec()
    doc["sources"]["base_orchard_macondo.users"]["events"]["coding_day"] = {"day": "day"}
    with pytest.raises(ValueError):
        compiler.compile_map(doc)


def test_timeline(cursor):
    c = cursor
    c.execute("""
        CREATE SCHEMA base_orchard_macondo;
        SET search_path = base_orchard_macondo;
        CREATE TABLE users(id text, created_at timestamp);
        CREATE TABLE projects(id int, user_id text, created_at timestamp);
        CREATE TABLE journals(id int, user_id text, project_id int, linked_ship int,
                              created_at timestamp, reviewed_at timestamp, archived_at timestamp);
        CREATE TABLE daily_project_activity(id int, user_id text, project_id int,
                                            day varchar(10), hackatime_seconds int);
        CREATE TABLE ships(id int, user_id text, project_id int, ari_submission_id text,
                           airtable_record_id text, created_at timestamp);
        CREATE TABLE ship_contributors(ship_id int, user_id text, airtable_record_id text);
        CREATE TABLE project_grants(id int, user_id text, project_id int, ship_id int,
                                    created_at timestamp, sent_at timestamp, cancelled_at timestamp,
                                    sent_by_user_id text);
        CREATE TABLE shop_orders(id int, user_id text, created_at timestamp);
        CREATE SCHEMA base_orchard_ari;
        CREATE TABLE base_orchard_ari."Submission"(id text, "receivedAt" timestamp);
        CREATE TABLE base_orchard_ari."Review"(id text, "submissionId" text, decision text,
                                              "createdAt" timestamp);
        CREATE SCHEMA base_airtable_ysws_macondo;
        CREATE TABLE base_airtable_ysws_macondo.ysws_project_submission(
            record_id text, automation_ysws_record_id text);
        CREATE SCHEMA base_airtable_unified_ysws_projects_db;
        CREATE TABLE base_airtable_unified_ysws_projects_db.approved_projects(
            record_id text, approved_at date);
        CREATE SCHEMA base_orchard_theseus;
        CREATE TABLE base_orchard_theseus.letters(id bigint, idempotency_key text,
            printed_at timestamp, mailed_at timestamp, received_at timestamp);

        INSERT INTO users VALUES ('u','2026-01-01');
        INSERT INTO projects VALUES (7,'u','2026-01-02');
        INSERT INTO journals VALUES (8,'u',7,NULL,'2026-01-02',NULL,NULL);
        INSERT INTO daily_project_activity VALUES (1,'u',7,'2026-01-02',60),
            (2,'u',7,'2026-02-31',1), (3,'u',7,'2026-01-03',0);
        INSERT INTO ships VALUES (9,'u',7,'a','b','2026-01-03'),(10,'u',7,NULL,NULL,'2026-01-04');
        INSERT INTO ship_contributors VALUES (9,'u','b'), (9,'v','c');
        INSERT INTO base_orchard_ari."Submission" VALUES ('a','2026-01-03');
        INSERT INTO base_orchard_ari."Review" VALUES ('r','a','changes','2026-01-04'),
            ('s','a','approved','2026-01-05'), ('t','other','approved','2026-01-06');
        INSERT INTO base_airtable_ysws_macondo.ysws_project_submission VALUES ('b','p'),('c','q');
        INSERT INTO base_airtable_unified_ysws_projects_db.approved_projects VALUES
            ('p','2026-01-06'),('q','2026-01-06'),('unrelated','2026-01-06');
        INSERT INTO project_grants VALUES (1,'u',7,9,'2026-01-06','2026-01-07','2026-01-08','v');
        INSERT INTO shop_orders VALUES (1,'u','2026-01-08');
        INSERT INTO base_orchard_theseus.letters VALUES
            (1,'macondo-order-1',NULL,'2026-01-09',NULL),
            (2,'macondo-order-1-v2',NULL,'2026-01-10','2026-01-11'),
            (3,'macondo-order-1-other',NULL,'2026-01-11',NULL);
        CREATE ROLE limited_reader;
        GRANT USAGE ON SCHEMA base_orchard_macondo TO limited_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA base_orchard_macondo TO limited_reader;
    """)
    doc = spec()
    c.execute(compiler.render(doc, "install", apply=True))
    c.execute(f"SELECT user_id, actor_id FROM {EVENTS} WHERE kind='grant_sent'")
    assert c.fetchone() == ("u", "v")
    c.execute(f"SELECT definition FROM {compiler.SCHEMA}.active_mapping")
    assert c.fetchone() == (doc,)
    c.execute(f"SELECT count(*), count(DISTINCT event_id), count(occurred_at) FROM {EVENTS}")
    assert c.fetchone() == (18, 18, 15)
    c.execute(f"SELECT user_id, source_pk FROM {EVENTS} WHERE kind='ysws_approved' ORDER BY 1")
    assert c.fetchall() == [('u', {'record_id': 'p'}), ('v', {'record_id': 'q'})]
    c.execute(f"SELECT summary FROM {EVENTS} WHERE kind='review_decided' ORDER BY occurred_at")
    assert c.fetchall() == [('review decided changes',), ('review decided approved',)]
    c.execute(f"SELECT order_id FROM {EVENTS} WHERE kind='letter_mailed'")
    assert c.fetchall() == [(1,), (1,)]
    c.execute("UPDATE daily_project_activity SET hackatime_seconds=75 WHERE id=1")
    c.execute(f"SELECT event_id, summary FROM {EVENTS} WHERE kind='coding_day'")
    assert c.fetchall() == [('coding_day:1', 'coding day 75 seconds')]
    c.execute("DELETE FROM projects")
    c.execute(f"SELECT count(*) FROM {EVENTS} WHERE kind='project_created'")
    assert c.fetchone() == (0,)
    c.execute("UPDATE ships SET ari_submission_id='a', airtable_record_id='b' WHERE id=10")
    c.execute(f"SELECT event_id FROM {EVENTS} WHERE kind IN ('review_decided','ysws_approved')")
    assert c.fetchall() == [('ysws_approved:q',)]

    c.execute(f"GRANT USAGE ON SCHEMA marts_one_off_timeline_experiment TO limited_reader; "
              f"GRANT SELECT ON {EVENTS} TO limited_reader; SET ROLE limited_reader")
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        c.execute(f"SELECT * FROM {EVENTS}")
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        c.execute(f"DELETE FROM {compiler.SCHEMA}.active_mapping")
    c.execute("RESET ROLE")
    # Mirror DDL must work even while the experiment is installed.
    c.execute("ALTER TABLE projects DROP COLUMN created_at")
    c.execute((SQL / "remove.sql").read_text())
    c.execute("SELECT to_regnamespace('marts_one_off_timeline_experiment'), count(*) FROM ships")
    assert c.fetchone() == (None, 2)


def test_activation_guards_and_parity(cursor):
    c = cursor
    c.execute('''
        CREATE SCHEMA base_orchard_macondo;
        CREATE TABLE base_orchard_macondo.users(id text, created_at timestamp);
        INSERT INTO base_orchard_macondo.users VALUES ('u', '2026-01-01');
    ''')
    doc = spec()
    key = "base_orchard_macondo.users"
    doc["sources"] = {key: doc["sources"][key]}
    events = doc["sources"][key]["events"]
    c.execute(compiler.render(doc, "install"))
    c.execute(f"SELECT to_regnamespace('{compiler.SCHEMA}')")
    assert c.fetchone() == (None,)
    c.execute(compiler.render(doc, "install", apply=True))
    # Simulate the pilot with a snapshot of the twelve original columns.
    c.execute(f'''
        CREATE TABLE pilot AS SELECT * FROM {EVENTS};
        ALTER TABLE pilot DROP COLUMN actor_id;
        DROP VIEW {EVENTS};
        DROP TABLE {compiler.SCHEMA}.active_mapping;
        DROP FUNCTION {compiler.SCHEMA}.compiled_events();
        CREATE FUNCTION {compiler.SCHEMA}.source_events() RETURNS SETOF pilot
            LANGUAGE sql AS 'TABLE public.pilot';
        CREATE VIEW {EVENTS} AS SELECT * FROM {compiler.SCHEMA}.source_events();
    ''')
    events["new_action"] = {"at": "created_at"}
    with pytest.raises(psycopg2.errors.RaiseException, match="differ"):
        c.execute(compiler.render(doc, "upgrade", apply=True))
    c.execute("ROLLBACK")
    del events["new_action"]
    c.execute(compiler.render(doc, "upgrade", apply=True))
    c.execute(f"SELECT sha256 FROM {compiler.SCHEMA}.active_mapping")
    digest, = c.fetchone()

    def rejected(expected, message):
        with pytest.raises(psycopg2.Error, match=message):
            c.execute(compiler.render(doc, "replace", expected, apply=True))
        c.execute("ROLLBACK")
        c.execute(f"SELECT sha256 FROM {compiler.SCHEMA}.active_mapping")
        assert c.fetchone() == (digest,)

    rejected("0" * 64, "changed")
    events["new_action"] = {"at": "missing_column"}
    rejected(digest, "missing_column")
    events["new_action"] = {"at": "id"}
    rejected(digest, "type")
    events["new_action"] = {"at": "created_at"}
    c.execute("INSERT INTO base_orchard_macondo.users VALUES ('u', '2026-01-02')")
    rejected(digest, "duplicate")
    c.execute("DELETE FROM base_orchard_macondo.users WHERE created_at = '2026-01-02'")
    c.execute(compiler.render(doc, "replace", digest, apply=True))
    c.execute(f"SELECT kind FROM {EVENTS} ORDER BY 1")
    assert c.fetchall() == [("account_created",), ("new_action",)]
