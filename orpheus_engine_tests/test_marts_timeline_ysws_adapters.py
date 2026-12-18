"""YSWS spotcheck and fine actor adapters on a throwaway Postgres.

``ysws_spotchecks`` keeps ``spotcheck_first_review`` anonymous (all first reviews
are bot-generated or auto-created placeholders) and resolves
``spotcheck_second_review`` only via a unique completed Drydock spotchecks
intent whose event-time reviewer name, timestamp and verdict state agree with
the project's latest intent group, its ``AuditResult`` rows and an unambiguous
``Employee`` row. ``ysws_project_fines`` resolves ``project_fine_created`` via
the completed fines intent and its sibling spotchecks intent under the same
overwrite guards. A reader who may read the Airtable tables but not Drydock
still gets every event, with ``email`` NULL. Every reader connects as its own
login. Only synthetic rows and example.com addresses.
"""

from __future__ import annotations

from contextlib import closing

import psycopg2
import pytest

from orpheus_engine.timeline import adapters, compiler, manage, spec
from orpheus_engine_tests import local_postgres
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops.schema import OPS_ROLE, QUERY_ROLE

RUN_REF = "runs/2026-12-18-timeline-ysws-adapters-test.md@abc1234"
EVENTS = compiler.VIEW

MIRRORS_SQL = """
CREATE SCHEMA base_airtable_unified_ysws_projects_db;
CREATE TABLE base_airtable_unified_ysws_projects_db.ysws_spotchecks (
    record_id text,
    first_review_at timestamptz,
    first_review_by text,
    first_review_notes text,
    second_review_at timestamptz,
    second_review_by text
);
CREATE TABLE base_airtable_unified_ysws_projects_db.project_fines (
    record_id text,
    created timestamptz,
    ysws_spotchecks jsonb
);

CREATE SCHEMA base_orchard_drydock;
CREATE TABLE base_orchard_drydock."Employee" (
    id text, email text, name text
);
CREATE TABLE base_orchard_drydock."AuditResult" (
    id text, "projectId" text, "reviewedByEmail" text,
    "thirdReviewStatus" text, eliminated boolean
);
CREATE TABLE base_orchard_drydock."AirtableIntentGroup" (
    id text, "orderingKey" text, "createdAt" timestamp
);
CREATE TABLE base_orchard_drydock."AirtableIntent" (
    id text, "groupId" text, "table" text, status text,
    "recordId" text, "resolvedId" text, fields jsonb
);

INSERT INTO base_orchard_drydock."Employee" VALUES
    ('e1', ' Alice.Auditor@Example.com ', 'Alice Auditor'),
    ('e2', 'bob.auditor@example.com', 'Bob Auditor'),
    ('e3', 'carol.one@example.com', 'Same Name'),
    ('e4', 'carol.two@example.com', 'Same Name'),
    ('e5', 'dave.legal@example.com', 'Dave Middle Legal');

-- Spotchecks:
-- sc_ok: verified pass by Alice (also has Sonar placeholder first review -> must stay NULL)
-- sc_bot: LeafdBot first review only -> must stay NULL
-- sc_dup: duplicate-resolution placeholder first review only -> must stay NULL
-- sc_same_verdict_overwrite: Alice passed, Bob later re-clicked pass -> AuditResult.reviewedByEmail = bob (mismatch!)
-- sc_later_elim: Alice passed, later Alice eliminated with fine -> pass is no longer latest group!
-- sc_name_mismatch: Dave's display name ('Dave Legal') != Employee.name ('Dave Middle Legal') -> NULL
-- sc_ambig_emp: Employee.name 'Same Name' is ambiguous -> NULL
-- sc_partial_ar: two AuditResult rows for same project, one has NULL reviewedByEmail -> NULL
-- sc_bad_ts: malformed timestamp in AirtableIntent -> NULL (no error)
-- sc_pending: intent status is 'pending', not 'completed' -> NULL
-- sc_no_intent: manual Airtable review with no Drydock intent -> NULL
INSERT INTO base_airtable_unified_ysws_projects_db.ysws_spotchecks VALUES
    ('sc_ok', '2026-09-01 10:00:00+00', 'Alice Auditor', 'Auto-created by drydock sonar', '2026-09-01 10:00:00+00', 'Alice Auditor'),
    ('sc_bot', '2026-09-01 11:00:00+00', 'LeafdBot', NULL, NULL, NULL),
    ('sc_dup', '2026-09-01 12:00:00+00', 'Alice Auditor', 'Auto-created for duplicate resolution', NULL, NULL),
    ('sc_same_verdict_overwrite', NULL, NULL, NULL, '2026-09-02 10:00:00+00', 'Alice Auditor'),
    ('sc_later_elim', NULL, NULL, NULL, '2026-09-03 10:00:00+00', 'Alice Auditor'),
    ('sc_name_mismatch', NULL, NULL, NULL, '2026-09-04 10:00:00+00', 'Dave Legal'),
    ('sc_ambig_emp', NULL, NULL, NULL, '2026-09-05 10:00:00+00', 'Same Name'),
    ('sc_partial_ar', NULL, NULL, NULL, '2026-09-06 10:00:00+00', 'Alice Auditor'),
    ('sc_bad_ts', NULL, NULL, NULL, '2026-09-07 10:00:00+00', 'Alice Auditor'),
    ('sc_pending', NULL, NULL, NULL, '2026-09-08 10:00:00+00', 'Alice Auditor'),
    ('sc_no_intent', NULL, NULL, NULL, '2026-09-09 10:00:00+00', 'Alice Auditor');

-- Fines:
-- fine_ok: single elim+fine group by Alice, matches AuditResult -> alice.auditor@example.com
-- fine_after_pass: correction (pass first, then elim+fine later) by Alice -> alice.auditor@example.com
-- fine_overturned: elim+fine by Alice, later overturned to Passed -> NULL
-- fine_reclassified: elim+fine Needs Changes by Alice, later changed to Rejected -> NULL
-- fine_overwritten_actor: elim+fine by Alice, AuditResult.reviewedByEmail overwritten to Bob -> NULL
-- fine_wrong_sc: ysws_spotchecks points to a different spotcheck than sibling intent -> NULL
-- fine_multi_sc: ysws_spotchecks has 2 elements -> NULL
-- fine_scalar_sc: ysws_spotchecks is a scalar string -> NULL (no error)
-- fine_no_intent: manual fine with no Drydock intent -> NULL
INSERT INTO base_airtable_unified_ysws_projects_db.project_fines VALUES
    ('fine_ok', '2026-09-10 10:00:00+00', '["sc_fine_ok"]'::jsonb),
    ('fine_after_pass', '2026-09-03 12:00:00+00', '["sc_later_elim"]'::jsonb),
    ('fine_overturned', '2026-09-11 10:00:00+00', '["sc_fine_overturned"]'::jsonb),
    ('fine_reclassified', '2026-09-12 10:00:00+00', '["sc_fine_reclassified"]'::jsonb),
    ('fine_overwritten_actor', '2026-09-13 10:00:00+00', '["sc_fine_overwritten"]'::jsonb),
    ('fine_wrong_sc', '2026-09-14 10:00:00+00', '["sc_other"]'::jsonb),
    ('fine_multi_sc', '2026-09-15 10:00:00+00', '["sc_fine_multi", "sc_extra"]'::jsonb),
    ('fine_scalar_sc', '2026-09-16 10:00:00+00', '"sc_fine_scalar"'::jsonb),
    ('fine_no_intent', '2026-09-17 10:00:00+00', '["sc_none"]'::jsonb);

INSERT INTO base_orchard_drydock."AuditResult" VALUES
    ('ar_ok', 'proj_ok', ' Alice.Auditor@Example.com ', 'Passed', false),
    ('ar_svo', 'proj_svo', 'bob.auditor@example.com', 'Passed', false),
    ('ar_le', 'proj_le', 'alice.auditor@example.com', 'Needs Changes', true),
    ('ar_nm', 'proj_nm', 'dave.legal@example.com', 'Passed', false),
    ('ar_ae', 'proj_ae', 'carol.one@example.com', 'Passed', false),
    ('ar_pa1', 'proj_pa', 'alice.auditor@example.com', 'Passed', false),
    ('ar_pa2', 'proj_pa', NULL, 'Passed', false),
    ('ar_bt', 'proj_bt', 'alice.auditor@example.com', 'Passed', false),
    ('ar_pd', 'proj_pd', 'alice.auditor@example.com', 'Passed', false),
    ('ar_f_ok', 'proj_f_ok', 'alice.auditor@example.com', 'Rejected', true),
    ('ar_f_ot', 'proj_f_ot', 'alice.auditor@example.com', 'Passed', false),
    ('ar_f_rc', 'proj_f_rc', 'alice.auditor@example.com', 'Rejected', true),
    ('ar_f_oa', 'proj_f_oa', 'bob.auditor@example.com', 'Needs Changes', true),
    ('ar_f_ws', 'proj_f_ws', 'alice.auditor@example.com', 'Needs Changes', true),
    ('ar_f_ms', 'proj_f_ms', 'alice.auditor@example.com', 'Needs Changes', true),
    ('ar_f_ss', 'proj_f_ss', 'alice.auditor@example.com', 'Needs Changes', true);

INSERT INTO base_orchard_drydock."AirtableIntentGroup" VALUES
    ('g_ok', 'proj_ok', '2026-09-01 10:00:00'),
    ('g_svo', 'proj_svo', '2026-09-02 10:00:00'),
    ('g_le_pass', 'proj_le', '2026-09-03 10:00:00'),
    ('g_le_elim', 'proj_le', '2026-09-03 12:00:00'),
    ('g_nm', 'proj_nm', '2026-09-04 10:00:00'),
    ('g_ae', 'proj_ae', '2026-09-05 10:00:00'),
    ('g_pa', 'proj_pa', '2026-09-06 10:00:00'),
    ('g_bt', 'proj_bt', '2026-09-07 10:00:00'),
    ('g_pd', 'proj_pd', '2026-09-08 10:00:00'),
    ('g_f_ok', 'proj_f_ok', '2026-09-10 10:00:00'),
    ('g_f_ot', 'proj_f_ot', '2026-09-11 10:00:00'),
    ('g_f_rc', 'proj_f_rc', '2026-09-12 10:00:00'),
    ('g_f_oa', 'proj_f_oa', '2026-09-13 10:00:00'),
    ('g_f_ws', 'proj_f_ws', '2026-09-14 10:00:00'),
    ('g_f_ms', 'proj_f_ms', '2026-09-15 10:00:00'),
    ('g_f_ss', 'proj_f_ss', '2026-09-16 10:00:00');

INSERT INTO base_orchard_drydock."AirtableIntent" VALUES
    ('i_ok', 'g_ok', 'spotchecks', 'completed', 'sc_ok', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldPbKjZb6iu9fCl4":"2026-09-01T10:00:00Z","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_svo', 'g_svo', 'spotchecks', 'completed', 'sc_same_verdict_overwrite', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldPbKjZb6iu9fCl4":"2026-09-02T10:00:00Z","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_le_pass', 'g_le_pass', 'spotchecks', 'completed', 'sc_later_elim', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldPbKjZb6iu9fCl4":"2026-09-03T10:00:00Z","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_le_elim_sc', 'g_le_elim', 'spotchecks', 'completed', 'sc_later_elim', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Needs Changes"}'::jsonb),
    ('i_le_elim_f', 'g_le_elim', 'fines', 'completed', NULL, 'fine_after_pass', '{}'::jsonb),
    ('i_nm', 'g_nm', 'spotchecks', 'completed', 'sc_name_mismatch', NULL,
     '{"fldc3OkgnpXOgkQjt":"Dave Legal","fldPbKjZb6iu9fCl4":"2026-09-04T10:00:00Z","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_ae', 'g_ae', 'spotchecks', 'completed', 'sc_ambig_emp', NULL,
     '{"fldc3OkgnpXOgkQjt":"Same Name","fldPbKjZb6iu9fCl4":"2026-09-05T10:00:00Z","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_pa', 'g_pa', 'spotchecks', 'completed', 'sc_partial_ar', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldPbKjZb6iu9fCl4":"2026-09-06T10:00:00Z","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_bt', 'g_bt', 'spotchecks', 'completed', 'sc_bad_ts', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldPbKjZb6iu9fCl4":"not-a-timestamp","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_pd', 'g_pd', 'spotchecks', 'pending', 'sc_pending', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldPbKjZb6iu9fCl4":"2026-09-08T10:00:00Z","fldx0XjQx9ayd48ZY":"Passed"}'::jsonb),
    ('i_f_ok_sc', 'g_f_ok', 'spotchecks', 'completed', 'sc_fine_ok', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Rejected"}'::jsonb),
    ('i_f_ok_f', 'g_f_ok', 'fines', 'completed', NULL, 'fine_ok', '{}'::jsonb),
    ('i_f_ot_sc', 'g_f_ot', 'spotchecks', 'completed', 'sc_fine_overturned', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Needs Changes"}'::jsonb),
    ('i_f_ot_f', 'g_f_ot', 'fines', 'completed', NULL, 'fine_overturned', '{}'::jsonb),
    ('i_f_rc_sc', 'g_f_rc', 'spotchecks', 'completed', 'sc_fine_reclassified', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Needs Changes"}'::jsonb),
    ('i_f_rc_f', 'g_f_rc', 'fines', 'completed', NULL, 'fine_reclassified', '{}'::jsonb),
    ('i_f_oa_sc', 'g_f_oa', 'spotchecks', 'completed', 'sc_fine_overwritten', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Needs Changes"}'::jsonb),
    ('i_f_oa_f', 'g_f_oa', 'fines', 'completed', NULL, 'fine_overwritten_actor', '{}'::jsonb),
    ('i_f_ws_sc', 'g_f_ws', 'spotchecks', 'completed', 'sc_fine_wrong', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Needs Changes"}'::jsonb),
    ('i_f_ws_f', 'g_f_ws', 'fines', 'completed', NULL, 'fine_wrong_sc', '{}'::jsonb),
    ('i_f_ms_sc', 'g_f_ms', 'spotchecks', 'completed', 'sc_fine_multi', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Needs Changes"}'::jsonb),
    ('i_f_ms_f', 'g_f_ms', 'fines', 'completed', NULL, 'fine_multi_sc', '{}'::jsonb),
    ('i_f_ss_sc', 'g_f_ss', 'spotchecks', 'completed', 'sc_fine_scalar', NULL,
     '{"fldc3OkgnpXOgkQjt":"Alice Auditor","fldx0XjQx9ayd48ZY":"Needs Changes"}'::jsonb),
    ('i_f_ss_f', 'g_f_ss', 'fines', 'completed', NULL, 'fine_scalar_sc', '{}'::jsonb);
"""

READERS = ("role_all", "role_no_drydock", "role_partial_drydock", "role_none")


def _readers_sql() -> str:
    lines = []
    for role in READERS:
        lines += [
            f"CREATE ROLE {role} LOGIN",
            f"GRANT USAGE ON SCHEMA marts_timeline TO {role}",
            f"GRANT SELECT ON {EVENTS} TO {role}",
        ]
    lines += [
        "GRANT pg_read_all_data TO role_all",
        "GRANT USAGE ON SCHEMA base_airtable_unified_ysws_projects_db TO role_no_drydock, role_partial_drydock",
        "GRANT SELECT ON base_airtable_unified_ysws_projects_db.ysws_spotchecks, "
        "base_airtable_unified_ysws_projects_db.project_fines TO role_no_drydock, role_partial_drydock",
        # Partial Drydock access: missing Employee, so actor lookup gates fail safely.
        "GRANT USAGE ON SCHEMA base_orchard_drydock TO role_partial_drydock",
        'GRANT SELECT ON base_orchard_drydock."AirtableIntent", '
        'base_orchard_drydock."AirtableIntentGroup", '
        'base_orchard_drydock."AuditResult" TO role_partial_drydock',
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
            if user != "postgres":
                assert conn.notices == []
            return rows

    def query_connect(self):
        return self.connect(QUERY_ROLE)


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("timelineyswspg"))
    try:
        running = Pg(server)
        running.q(MIRRORS_SQL)
        running.q(provision.render_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(provision.render_query_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(_readers_sql())
        yield running
    finally:
        server.stop()


def _ysws() -> dict:
    return {
        "spec_version": 2,
        "program": "ysws",
        "sources": {
            "base_airtable_unified_ysws_projects_db.ysws_spotchecks": {
                "adapter": "ysws_spotchecks",
                "key": "record_id",
                "entities": {"refs": {"spotcheck_id": "record_id"}},
                "events": {
                    "spotcheck_first_review": {"at": "first_review_at"},
                    "spotcheck_second_review": {"at": "second_review_at", "email": "second_review_email"},
                },
            },
            "base_airtable_unified_ysws_projects_db.project_fines": {
                "adapter": "ysws_project_fines",
                "key": "record_id",
                "entities": {"refs": {"fine_id": "record_id"}},
                "events": {
                    "project_fine_created": {"at": "created", "email": "created_by_email"},
                },
            },
        },
    }


@pytest.fixture(scope="module")
def applied(pg):
    with closing(pg.connect(OPS_ROLE)) as conn:
        result = manage.apply(
            conn, _ysws(), ops_run_ref=RUN_REF, applied_by="test", reason="test",
            connect_query=pg.query_connect,
        )
    assert result["applied"]
    return result


def _rows(pg: Pg, user: str, kind: str | None = None) -> dict[str, str | None]:
    sql = f"SELECT event_id, email FROM {EVENTS} WHERE program = 'ysws'"
    params: list = []
    if kind:
        sql += " AND kind = %s"
        params.append(kind)
    return {r[0]: r[1] for r in pg.q(sql, params, user=user)}


def _events_for(pg: Pg, user: str, kind: str | None = None) -> dict[str, str | None]:
    rows = pg.q("SELECT event_id, kind, email FROM marts_timeline.events_for('ysws')", user=user)
    return {r[0]: r[2] for r in rows if kind is None or r[1] == kind}


# No database


def test_ysws_adapters_plan_and_plain_variant():
    sources = {s.table: s for s in spec.plan(_ysws()).sources}
    assert (sources["ysws_spotchecks"].schema, sources["ysws_spotchecks"].key) == (
        "base_airtable_unified_ysws_projects_db", "record_id")
    assert (sources["project_fines"].schema, sources["project_fines"].key) == (
        "base_airtable_unified_ysws_projects_db", "record_id")
    for name in ("ysws_spotchecks", "ysws_project_fines"):
        adapter = adapters.ADAPTERS[name]
        assert adapter.plain_sql and f"{name} AS (" in adapter.plain_sql
        assert set(adapter.plain_requires) < set(adapter.requires)


def test_drydock_tables_gate_only_actor_emails(pg, applied):
    (fps,) = pg.q("SELECT schema_fingerprints FROM ops.timeline_mappings WHERE program = 'ysws'")[0]
    compiled = compiler.compile_plan(spec.plan(_ysws()), fps)
    assert len(compiled) == 2
    for cs in compiled:
        assert all("base_orchard_drydock" not in g for g in cs.gates)
        assert any("base_orchard_drydock" in g for g in cs.email_gates)
        assert cs.plain is not None and "base_orchard_drydock" not in cs.plain
        assert "base_orchard_drydock" in cs.query


# Reading the timeline


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_spotcheck_first_review_stays_anonymous(pg, applied, read):
    assert read(pg, "role_all", "spotcheck_first_review") == {
        "ysws:spotcheck_first_review:sc_ok": None,
        "ysws:spotcheck_first_review:sc_bot": None,
        "ysws:spotcheck_first_review:sc_dup": None,
    }


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_spotcheck_second_review_verifies_event_time_identity(pg, applied, read):
    assert applied["counts"]["spotcheck_second_review"]["after_with_email"] == 1
    assert read(pg, "role_all", "spotcheck_second_review") == {
        "ysws:spotcheck_second_review:sc_ok": "alice.auditor@example.com",
        "ysws:spotcheck_second_review:sc_same_verdict_overwrite": None,
        "ysws:spotcheck_second_review:sc_later_elim": None,
        "ysws:spotcheck_second_review:sc_name_mismatch": None,
        "ysws:spotcheck_second_review:sc_ambig_emp": None,
        "ysws:spotcheck_second_review:sc_partial_ar": None,
        "ysws:spotcheck_second_review:sc_bad_ts": None,
        "ysws:spotcheck_second_review:sc_pending": None,
        "ysws:spotcheck_second_review:sc_no_intent": None,
    }


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_project_fine_created_verifies_verdict_and_guards_overwrites(pg, applied, read):
    assert applied["counts"]["project_fine_created"]["after_with_email"] == 2
    assert read(pg, "role_all", "project_fine_created") == {
        "ysws:project_fine_created:fine_ok": "alice.auditor@example.com",
        "ysws:project_fine_created:fine_after_pass": "alice.auditor@example.com",
        "ysws:project_fine_created:fine_overturned": None,
        "ysws:project_fine_created:fine_reclassified": None,
        "ysws:project_fine_created:fine_overwritten_actor": None,
        "ysws:project_fine_created:fine_wrong_sc": None,
        "ysws:project_fine_created:fine_multi_sc": None,
        "ysws:project_fine_created:fine_scalar_sc": None,
        "ysws:project_fine_created:fine_no_intent": None,
    }


@pytest.mark.parametrize("role", ["role_no_drydock", "role_partial_drydock"])
@pytest.mark.parametrize("read", [_rows, _events_for])
def test_reader_without_drydock_keeps_all_events_with_null_email(pg, applied, role, read):
    rows = read(pg, role)
    assert len(rows) == 3 + 9 + 9
    assert all(email is None for email in rows.values())


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_reader_without_airtable_sources_sees_nothing(pg, applied, read):
    assert read(pg, "role_none") == {}


def test_drydock_schema_drift_drops_emails_not_events(pg, applied):
    pg.q('ALTER TABLE base_orchard_drydock."AuditResult" RENAME COLUMN "reviewedByEmail" TO reviewed_by')
    try:
        rows = _rows(pg, "role_all")
        assert len(rows) == 3 + 9 + 9
        assert all(email is None for email in rows.values())
    finally:
        pg.q('ALTER TABLE base_orchard_drydock."AuditResult" RENAME COLUMN reviewed_by TO "reviewedByEmail"')
