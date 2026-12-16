"""Synthetic Macondo, Ari, Theseus and Airtable mirrors for the marts_timeline tests.

The rows match orpheus_engine_tests/test_one_off_timeline.py, so the
experiment and marts_timeline can be compared on the same data. Every value is
made up.
"""

from __future__ import annotations

from experiments.one_off_timeline import compile as legacy_compiler

MIRRORS_SQL = """
CREATE SCHEMA base_orchard_macondo;
CREATE TABLE base_orchard_macondo.users(id text, created_at timestamp);
CREATE TABLE base_orchard_macondo.projects(id int, user_id text, created_at timestamp);
CREATE TABLE base_orchard_macondo.journals(id int, user_id text, project_id int, linked_ship int,
                                           created_at timestamp, reviewed_at timestamp, archived_at timestamp);
CREATE TABLE base_orchard_macondo.daily_project_activity(id int, user_id text, project_id int,
                                                         day varchar(10), hackatime_seconds int);
CREATE TABLE base_orchard_macondo.ships(id int, user_id text, project_id int, ari_submission_id text,
                                        airtable_record_id text, created_at timestamp);
CREATE TABLE base_orchard_macondo.ship_contributors(ship_id int, user_id text, airtable_record_id text);
CREATE TABLE base_orchard_macondo.project_grants(id int, user_id text, project_id int, ship_id int,
                                                 created_at timestamp, sent_at timestamp,
                                                 cancelled_at timestamp, sent_by_user_id text);
CREATE TABLE base_orchard_macondo.shop_orders(id int, user_id text, created_at timestamp);
CREATE SCHEMA base_orchard_ari;
CREATE TABLE base_orchard_ari."Submission"(id text, "receivedAt" timestamp);
CREATE TABLE base_orchard_ari."Review"(id text, "submissionId" text, decision text, "createdAt" timestamp);
CREATE SCHEMA base_airtable_ysws_macondo;
CREATE TABLE base_airtable_ysws_macondo.ysws_project_submission(record_id text, automation_ysws_record_id text);
CREATE SCHEMA base_airtable_unified_ysws_projects_db;
CREATE TABLE base_airtable_unified_ysws_projects_db.approved_projects(record_id text, approved_at date);
CREATE SCHEMA base_orchard_theseus;
CREATE TABLE base_orchard_theseus.letters(id bigint, idempotency_key text, printed_at timestamp,
                                          mailed_at timestamp, received_at timestamp);

INSERT INTO base_orchard_macondo.users VALUES ('u','2026-01-01');
INSERT INTO base_orchard_macondo.projects VALUES (7,'u','2026-01-02');
INSERT INTO base_orchard_macondo.journals VALUES (8,'u',7,NULL,'2026-01-02',NULL,NULL);
INSERT INTO base_orchard_macondo.daily_project_activity VALUES (1,'u',7,'2026-01-02',60),
    (2,'u',7,'2026-02-31',1), (3,'u',7,'2026-01-03',0);
INSERT INTO base_orchard_macondo.ships VALUES (9,'u',7,'a','b','2026-01-03'),(10,'u',7,NULL,NULL,'2026-01-04');
INSERT INTO base_orchard_macondo.ship_contributors VALUES (9,'u','b'), (9,'v','c');
INSERT INTO base_orchard_ari."Submission" VALUES ('a','2026-01-03');
INSERT INTO base_orchard_ari."Review" VALUES ('r','a','changes','2026-01-04'),
    ('s','a','approved','2026-01-05'), ('t','other','approved','2026-01-06');
INSERT INTO base_airtable_ysws_macondo.ysws_project_submission VALUES ('b','p'),('c','q');
INSERT INTO base_airtable_unified_ysws_projects_db.approved_projects VALUES
    ('p','2026-01-06'),('q','2026-01-06'),('unrelated','2026-01-06');
INSERT INTO base_orchard_macondo.project_grants VALUES (1,'u',7,9,'2026-01-06','2026-01-07','2026-01-08','v');
INSERT INTO base_orchard_macondo.shop_orders VALUES (1,'u','2026-01-08');
INSERT INTO base_orchard_theseus.letters VALUES
    (1,'macondo-order-1',NULL,'2026-01-09',NULL),
    (2,'macondo-order-1-v2',NULL,'2026-01-10','2026-01-11'),
    (3,'macondo-order-1-other',NULL,'2026-01-11',NULL);
"""

# Kinds that come only from base_orchard_macondo tables, and from each other source.
MACONDO_ONLY_KINDS = {
    "account_created", "project_created", "journal_created", "coding_day", "ship_submitted",
    "grant_created", "grant_sent", "grant_cancelled", "order_placed",
}
THESEUS_KINDS = {"letter_mailed", "letter_received"}
ARI_KINDS = {"ari_submission_received", "review_decided"}
YSWS_KINDS = {"ysws_approved"}


def legacy_spec() -> dict:
    """The experiment's version 1 document, as its own test writes it."""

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


def install_experiment(cur) -> None:
    """Install the experiment (marts_one_off_timeline_experiment) on the same mirrors."""
    cur.execute(legacy_compiler.render(legacy_spec(), "install", apply=True))
