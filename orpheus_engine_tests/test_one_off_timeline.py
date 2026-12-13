"""Isolated Macondo timeline. Use only synthetic rows and a throwaway server."""

from pathlib import Path

import psycopg2
import pytest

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
                                    created_at timestamp, sent_at timestamp, cancelled_at timestamp);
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
        INSERT INTO project_grants VALUES (1,'u',7,9,'2026-01-06','2026-01-07','2026-01-08');
        INSERT INTO shop_orders VALUES (1,'u','2026-01-08');
        INSERT INTO base_orchard_theseus.letters VALUES
            (1,'macondo-order-1',NULL,'2026-01-09',NULL),
            (2,'macondo-order-1-v2',NULL,'2026-01-10','2026-01-11'),
            (3,'macondo-order-1-other',NULL,'2026-01-11',NULL);
        CREATE ROLE limited_reader;
        GRANT USAGE ON SCHEMA base_orchard_macondo TO limited_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA base_orchard_macondo TO limited_reader;
    """)
    c.execute((SQL / "install.sql").read_text())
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
    c.execute("RESET ROLE")
    # Mirror DDL must work even while the experiment is installed.
    c.execute("ALTER TABLE projects DROP COLUMN created_at")
    c.execute((SQL / "remove.sql").read_text())
    c.execute("SELECT to_regnamespace('marts_one_off_timeline_experiment'), count(*) FROM ships")
    assert c.fetchone() == (None, 2)
