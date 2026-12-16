"""The warehouse-ops HTTP API, end to end on a throwaway Postgres.

The sync tables are created by a stand-in for the Dagster login (so they have
the production owner), the real provisioning SQL creates hc_warehouse_ops, and
every endpoint then runs as that restricted login, as in production. Orchard is
faked; its "source database" is another database on the same server.
"""

from __future__ import annotations

import importlib.machinery
import importlib.util
import json
import re
import socket
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import pytest
from starlette.testclient import TestClient

from orpheus_engine.defs.airtable_sync.approvals import ensure_approvals_schema as at_ensure_approvals
from orpheus_engine.defs.airtable_sync.engine import ensure_sync_state_schema
from orpheus_engine.defs.airtable_sync.schema_history import (
    BaseInfo,
    apply_base_catalog_snapshot,
    ensure_catalog_schema as at_ensure_catalog,
)
from orpheus_engine.defs.freshness.definitions import (
    FRESHNESS_DDL_STATEMENTS,
    FRESHNESS_VIEW_DDL_STATEMENTS,
)
from orpheus_engine.defs.integrity import alerts as integrity_alerts
from orpheus_engine.defs.integrity.findings import Finding as IntegrityFinding
from orpheus_engine.defs.orchard_sync.approvals import ensure_approvals_schema as or_ensure_approvals
from orpheus_engine.defs.orchard_sync.catalog import ensure_catalog_schema as or_ensure_catalog
from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema
from orpheus_engine.permission_grants import ensure_permission_schema
from orpheus_engine_tests import local_postgres
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops import admin as ops_admin
from warehouse_ops.app import Settings, create_app
from warehouse_ops.schema import AUDIT_TABLE, KEYS_TABLE, OPS_ROLE
from warehouse_ops.store import DEFAULT_AGENT_SCOPES, SCOPES, Store

REPO_ROOT = Path(__file__).resolve().parents[1]
OPS_PASSWORD = "ops-test-password"
DAGSTER_ROLE = "hc_warehouse_dagster"
ORCHARD_DB = "6f1c3a52-6a3e-4c1e-9b51-1e0f0c2d7a11"
UNKNOWN_DB = "00000000-0000-4000-8000-000000000000"
BASE = "appOpsSynthBase01"
BASE2 = "appOpsSynthBase02"
TBL = "tblOpsSynthTabl01"
RUN_REF = "runs/2026-12-11-ops-api-test.md@abc1234"
# Fake secrets in the source rows: they must never reach the audit log.
FAKE_TOKEN = "sk_live_fakevalue123"


class FakeOrchard:
    def __init__(self, port: int):
        self.port = port

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return None

    def list_databases(self, org_id=None):
        return [{"id": ORCHARD_DB, "status": "ready", "project": {"slug": "opsdemo"}}]

    def get_database(self, db_id, fast=True):
        if db_id != ORCHARD_DB:
            raise RuntimeError("Orchard API: database not found")
        return {
            "id": db_id, "projectId": "proj-ops", "project": {"slug": "opsdemo"}, "name": "main",
            "internalHost": f"127.0.0.1:{self.port}", "dbName": "source_app", "dbUser": "postgres",
            "dbPassword": "unused-trust-auth", "status": "ready",
        }

    def get_database_connection(self, db_id):
        return {"password": "unused-trust-auth"}


class Pg:
    def __init__(self, port: int):
        self.port = port

    def url(self, db: str = "warehouse", user: str = "postgres", password: str | None = None) -> str:
        auth = f"{user}:{password}" if password else user
        return f"postgresql://{auth}@127.0.0.1:{self.port}/{db}"

    @property
    def ops_url(self) -> str:
        return self.url(user=OPS_ROLE, password=OPS_PASSWORD)

    def admin(self, db: str = "warehouse"):
        conn = psycopg2.connect(self.url(db))
        conn.autocommit = True
        return closing(conn)

    def q(self, sql: str, params=None):
        with self.admin() as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else None


def _setup_sync_tables(pg: Pg) -> None:
    conn = psycopg2.connect(pg.url())
    try:
        with conn.cursor() as cur:
            cur.execute(f"SET ROLE {DAGSTER_ROLE}")
        conn.commit()
        ensure_orchard_sync_schema(conn)
        or_ensure_catalog(conn)
        or_ensure_approvals(conn)
        ensure_permission_schema(conn)
        at_ensure_catalog(conn)
        at_ensure_approvals(conn)
        ensure_sync_state_schema(conn)
        integrity_alerts.ensure_table(conn)
        integrity_alerts.apply(
            conn,
            integrity_alerts.plan(
                {},
                [
                    IntegrityFinding("job_failures.repeated", "materialize_frequent_job", "critical", "failed 9 runs",
                                     "open the run", {"failure_streak": 9}),
                    IntegrityFinding("source_coverage.unmapped_schema", "warehouse_catalog.json", "warning",
                                     "2 unmapped", "add to catalog"),
                    IntegrityFinding("stale_models.dbt", "marts_fin", "warning", "1 stale", "check dbt"),
                ],
                now=datetime.now(timezone.utc),
            ),
            now=datetime.now(timezone.utc),
        )
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE ops.warehouse_integrity_alerts SET resolved_at = now() WHERE subject = 'marts_fin'"
            )
        conn.commit()
        with conn.cursor() as cur:
            for stmt in FRESHNESS_DDL_STATEMENTS:
                cur.execute(stmt)
            for stmt in FRESHNESS_VIEW_DDL_STATEMENTS:
                cur.execute(stmt)
            cur.execute(
                """
                INSERT INTO ops.asset_sync_status
                    (schema_name, asset_key, sync_type, schedule_name, expected_cadence_minutes,
                     stale_after_minutes, last_synced_at, recorded_at)
                VALUES ('base_loops', 'loops_audience', 'dlt', 'every_15', 15, 30, now(), now()),
                       ('base_hcb', 'hcb_mirror', 'sling', 'every_15', 15, 30, now() - interval '3 hours', now())
                """
            )
        conn.commit()
        apply_base_catalog_snapshot(conn, BaseInfo(BASE, "Synthetic Ops Base", "create", "wspOpsSynth00001"), [
            {"id": TBL, "name": "People", "primaryFieldId": "fldName", "fields": [
                {"id": "fldName", "name": "Name", "type": "singleLineText"},
                {"id": "fldScore", "name": "Score", "type": "number", "options": {"precision": 0}},
            ]},
        ])
        with conn.cursor() as cur:
            for base in (BASE, BASE2):
                cur.execute(
                    "INSERT INTO ops.airtable_sync_state (base_id, table_id, tier, row_count) VALUES (%s, %s, 'warm', 5)",
                    (base, TBL),
                )
        conn.commit()
    finally:
        conn.close()


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(
        tmp_path_factory.mktemp("opspg"),
        hba_prepend=[f"host all {OPS_ROLE} 127.0.0.1/32 scram-sha-256"],
        options="-c password_encryption=scram-sha-256",
    )
    port = server.port
    try:
        running = Pg(port)
        with running.admin("postgres") as conn, conn.cursor() as cur:
            cur.execute("CREATE DATABASE warehouse")
            cur.execute("CREATE DATABASE source_app")
        with running.admin("source_app") as conn, conn.cursor() as cur:
            cur.execute("CREATE TABLE public.users (id int PRIMARY KEY, email text, note text)")
            cur.execute(
                "INSERT INTO public.users VALUES (1, 'a@example.test', %s), (2, 'b@example.test', 'plain'),"
                " (3, NULL, %s)",
                (f"token {FAKE_TOKEN}", f"{FAKE_TOKEN} and more"),
            )
        with running.admin() as conn, conn.cursor() as cur:
            cur.execute(f"CREATE ROLE {DAGSTER_ROLE}")
            cur.execute(f"GRANT CREATE ON DATABASE warehouse TO {DAGSTER_ROLE}")
            cur.execute(f"GRANT {DAGSTER_ROLE} TO postgres")
            # Mirrored data the ops login must never read.
            cur.execute("CREATE SCHEMA base_loops")
            cur.execute("CREATE TABLE base_loops.audience (id int, email text)")
        _setup_sync_tables(running)
        with running.admin() as conn, conn.cursor() as cur:
            cur.execute(provision.render_setup_sql(_scram_sha256_verifier(OPS_PASSWORD)))
        yield running
    finally:
        server.stop()


def _settings(pg: Pg, **overrides) -> Settings:
    base = dict(database_url=pg.ops_url, orchard_api_token="fake", source_sslmode="disable",
                max_hot_bases=1, commit="abc1234")
    base.update(overrides)
    return Settings(**base)


@pytest.fixture(scope="module")
def keys(pg):
    store = Store(lambda name: psycopg2.connect(pg.ops_url, application_name=name))
    agent, agent_token = store.create_key("review agent test", list(DEFAULT_AGENT_SCOPES), "test")
    admin_key, admin_token = store.create_key("admin test", ["admin"], "test")
    _, fresh_token = store.create_key("freshness only", ["freshness:read"], "test")
    return {"agent": agent_token, "admin": admin_token, "fresh": fresh_token, "agent_id": agent.id,
            "admin_id": admin_key.id}


@pytest.fixture(scope="module")
def client(pg, keys):
    app = create_app(_settings(pg), orchard_client_factory=lambda: FakeOrchard(pg.port))
    with TestClient(app) as c:
        yield c


def h(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def last_audit(pg: Pg, endpoint: str | None = None) -> dict:
    where = "WHERE endpoint = %s" if endpoint else ""
    rows = pg.q(
        f"SELECT endpoint, outcome, http_status, key_id, key_prefix, target, ops_run_ref, reason, detail, "
        f"finished_at IS NOT NULL FROM {AUDIT_TABLE} {where} ORDER BY id DESC LIMIT 1",
        (endpoint,) if endpoint else None,
    )
    cols = ("endpoint", "outcome", "http_status", "key_id", "key_prefix", "target", "ops_run_ref", "reason",
            "detail", "finished")
    return dict(zip(cols, rows[0]))


# Public endpoints


def test_docs_are_public_markdown_with_every_endpoint(client):
    from warehouse_ops.app import ENDPOINTS

    resp = client.get("/api/ops")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/markdown")
    assert "{BASE_URL}" not in resp.text
    for method, path, _ in ENDPOINTS:
        assert path in resp.text, path
    for scope in SCOPES:
        assert f"`{scope}`" in resp.text


def test_healthz_reports_the_database_and_commit(client):
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"ok": True, "database": True, "disabled": False, "commit": "abc1234"}


# Authentication, scopes and audit


def test_missing_and_unknown_keys_are_refused_and_audited(client, pg):
    resp = client.get("/api/ops/orchard/status")
    assert resp.status_code == 401
    row = last_audit(pg, "orchard.status")
    assert row["outcome"] == "denied" and row["http_status"] == 401 and row["key_id"] is None

    fake = "whops_" + "A" * 43
    resp = client.get("/api/ops/orchard/status", headers=h(fake))
    assert resp.status_code == 401
    row = last_audit(pg, "orchard.status")
    assert row["key_prefix"] == fake[:12] and row["key_id"] is None
    # A token never lands in the audit table, only its prefix.
    assert pg.q(f"SELECT count(*) FROM {AUDIT_TABLE} WHERE detail::text LIKE %s", (f"%{fake}%",))[0][0] == 0


def test_a_key_without_the_scope_gets_403_with_its_id_audited(client, pg, keys):
    resp = client.get("/api/ops/orchard/pending-reviews", headers=h(keys["fresh"]))
    assert resp.status_code == 403
    assert "orchard:read" in resp.json()["error"]
    row = last_audit(pg, "orchard.pending-reviews")
    assert row["outcome"] == "denied" and row["key_id"] is not None


def test_key_hashes_are_hidden_from_other_logins_by_row_security(pg):
    rls = pg.q(f"SELECT relrowsecurity FROM pg_class WHERE oid = '{KEYS_TABLE}'::regclass")[0][0]
    owner = pg.q(f"SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = '{KEYS_TABLE}'::regclass")[0][0]
    assert rls is True and owner == OPS_ROLE
    stored = pg.q(f"SELECT token_hash FROM {KEYS_TABLE}")
    assert all(re.fullmatch(r"[0-9a-f]{64}", r[0]) for r in stored)


def test_whoami(client, keys):
    resp = client.get("/api/ops/whoami", headers=h(keys["agent"]))
    assert resp.status_code == 200
    body = resp.json()
    assert body["key"]["scopes"] == list(DEFAULT_AGENT_SCOPES)
    assert body["kill_switch_engaged"] is False and body["commit"] == "abc1234"
    assert "token" not in json.dumps(body).lower().replace("token_", "")


# Orchard, end to end as hc_warehouse_ops


def test_orchard_flow_catalog_review_sample_approve_status(client, pg, keys):
    agent = h(keys["agent"])
    # sync-catalog needs an ops_run_ref.
    resp = client.post("/api/ops/orchard/sync-catalog", headers=agent, json={"wait_seconds": 1})
    assert resp.status_code == 400 and "ops_run_ref" in resp.json()["error"]

    resp = client.post("/api/ops/orchard/sync-catalog", headers=agent,
                       json={"ops_run_ref": RUN_REF, "reason": "test", "wait_seconds": 50})
    assert resp.status_code == 200, resp.text
    job = resp.json()
    assert job["status"] == "ok", job
    assert job["result"]["status"] == "ok" and job["result"]["databases_scanned"] == 1
    assert client.get(job["status_url"], headers=agent).json()["status"] == "ok"
    row = last_audit(pg, "orchard.sync-catalog")
    assert row["outcome"] == "ok" and row["ops_run_ref"] == RUN_REF and row["finished"]

    resp = client.get(f"/api/ops/orchard/pending-reviews?database_id={ORCHARD_DB}", headers=agent)
    assert resp.status_code == 200
    reviews = resp.json()["reviews"]
    users = next(r for r in reviews if r["table_name"] == "users")
    assert users["sync_status"] == "pending_initial_review"
    fingerprint = users["live_schema_fingerprint"]

    spec = {
        "schema_version": 1, "database_id": ORCHARD_DB, "target_schema": users["target_schema"],
        "ops_run_ref": RUN_REF, "approved_by": "agent:ops-review", "db_action": "include",
        "db_rationale": "synthetic",
        "tables": {"public.users": {
            "table_action": "include", "table_schema_fingerprint": fingerprint, "rationale": "synthetic",
            "columns": {
                "id": {"action": "include"},
                "email": {"action": "exclude", "reason": "pii"},
                "note": {"action": "redact_regex", "reason": "tokens",
                         "rules": [{"pattern": "sk_live_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}]},
            },
        }},
    }

    # Dry-run the spec on the source: redacted, excluded, counted.
    resp = client.post("/api/ops/orchard/sample-table", headers=agent, json={
        "database_id": ORCHARD_DB, "schema": "public", "table": "users", "redact_spec": spec, "limit": 5,
    })
    assert resp.status_code == 200, resp.text
    sample = resp.json()
    assert sample["redact_dry_run"]["match_counts"] == {"note": 2}
    assert {r["email"] for r in sample["rows"]} == {"[EXCLUDED]"}
    assert FAKE_TOKEN not in resp.text
    row = last_audit(pg, "orchard.sample-table")
    assert row["outcome"] == "ok" and row["target"] == f"{ORCHARD_DB}:public.users"
    assert row["detail"]["match_counts"] == {"note": 2} and row["detail"]["row_count"] == 3

    # Without a spec the raw values come back to the caller, but never into the audit log.
    resp = client.post("/api/ops/orchard/sample-table", headers=agent,
                       json={"database_id": ORCHARD_DB, "schema": "public", "table": "users"})
    assert resp.status_code == 200 and FAKE_TOKEN in resp.text
    assert pg.q(f"SELECT count(*) FROM {AUDIT_TABLE} WHERE detail::text LIKE %s", (f"%{FAKE_TOKEN}%",))[0][0] == 0
    assert pg.q(f"SELECT count(*) FROM {AUDIT_TABLE} WHERE detail::text LIKE '%example.test%'")[0][0] == 0

    resp = client.post("/api/ops/orchard/sample-table", headers=agent, json={
        "database_id": ORCHARD_DB, "schema": "public", "table": "users", "redact_spec": spec, "include_rows": False,
    })
    assert resp.status_code == 200 and "rows" not in resp.json() and resp.json()["rows_omitted"] is True

    # Invalid inputs are 400s, audited, and change nothing.
    for bad, message in [
        ({**spec, "schema_version": 2}, "schema_version"),
        ({k: v for k, v in spec.items() if k != "ops_run_ref"}, "ops_run_ref"),
        ({**spec, "tables": {"public.users": {**spec["tables"]["public.users"],
                                               "table_schema_fingerprint": "wrong"}}}, "ingerprint"),
    ]:
        resp = client.post("/api/ops/orchard/apply-approval", headers=agent, json={"spec": bad})
        assert resp.status_code == 400 and message in resp.json()["error"], resp.text
    resp = client.post("/api/ops/orchard/apply-approval", headers=agent,
                       json={"spec": spec, "ops_run_ref": "another-run"})
    assert resp.status_code == 400 and "does not match" in resp.json()["error"]
    assert pg.q("SELECT count(*) FROM ops.orchard_sync_approvals")[0][0] == 0

    resp = client.post("/api/ops/orchard/apply-approval", headers=agent, json={"spec": spec, "reason": "review"})
    assert resp.status_code == 200, resp.text
    assert pg.q("SELECT version, ops_run_ref FROM ops.orchard_sync_approvals WHERE table_name = 'users'") == [
        (1, RUN_REF)]
    row = last_audit(pg, "orchard.apply-approval")
    assert row["outcome"] == "ok" and row["ops_run_ref"] == RUN_REF and row["reason"] == "review"
    assert row["detail"]["approvals_count"] == 1 and row["detail"]["unchanged_count"] == 0

    # Re-applying the same spec writes no new version, and the audit row says so.
    resp = client.post("/api/ops/orchard/apply-approval", headers=agent, json={"spec": spec, "reason": "re-apply"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["approvals"] == [] and [u["version"] for u in resp.json()["unchanged"]] == [1]
    assert pg.q("SELECT version FROM ops.orchard_sync_approvals WHERE table_name = 'users'") == [(1,)]
    row = last_audit(pg, "orchard.apply-approval")
    assert row["detail"]["approvals_count"] == 0 and row["detail"]["unchanged_count"] == 1

    resp = client.get(f"/api/ops/orchard/pending-reviews?database_id={ORCHARD_DB}", headers=agent)
    assert all(r["table_name"] != "users" for r in resp.json()["reviews"])

    resp = client.get("/api/ops/orchard/status?include_tables=true", headers=agent)
    assert resp.status_code == 200 and resp.json()["count"] == 0  # nothing enrolled for row sync
    assert resp.json()["discovery"]["status"] == "unknown"
    assert resp.json()["discovery"]["is_error"] is False

    # Recording a failing discovery shows up through the restricted hc_warehouse_ops login.
    from orpheus_engine.defs.orchard_sync.state import record_discovery_run

    with pg.admin() as admin_conn:
        record_discovery_run(
            admin_conn,
            enrolled_count=1,
            skipped_count=0,
            error_count=1,
            first_error="db-synth (base_orchard_synth): UniqueViolation: duplicate key",
        )
    resp = client.get("/api/ops/orchard/status", headers=agent)
    assert resp.status_code == 200
    disc = resp.json()["discovery"]
    assert disc["status"] == "error" and disc["is_error"] is True
    assert disc["consecutive_failures"] == 1
    assert "UniqueViolation" in (disc["last_error"] or "")

    with pg.admin() as admin_conn:
        record_discovery_run(admin_conn, enrolled_count=2, skipped_count=0, error_count=0)
    resp = client.get("/api/ops/orchard/status", headers=agent)
    assert resp.status_code == 200
    disc_ok = resp.json()["discovery"]
    assert disc_ok["status"] == "ok" and disc_ok["is_error"] is False
    assert disc_ok["consecutive_failures"] == 0 and disc_ok["last_error"] is None

    # Table exists, but hc_warehouse_ops lacks SELECT -> must report error, not harmless unknown.
    try:
        pg.q(f"REVOKE SELECT ON ops.orchard_discovery_state FROM {OPS_ROLE}")
        resp = client.get("/api/ops/orchard/status", headers=agent)
        assert resp.status_code == 200
        disc_denied = resp.json()["discovery"]
        assert disc_denied["status"] == "error" and disc_denied["is_error"] is True
        assert "ops.orchard_discovery_state" in (disc_denied["error_reason"] or "")
    finally:
        pg.q(f"GRANT SELECT ON ops.orchard_discovery_state TO {OPS_ROLE}")

    # Unknown database: the error is reported, not a crash.
    resp = client.post("/api/ops/orchard/sample-table", headers=agent,
                       json={"database_id": UNKNOWN_DB, "schema": "public", "table": "users"})
    assert resp.status_code == 500 and "request_id" in resp.json()
    assert client.post("/api/ops/orchard/sample-table", headers=agent,
                       json={"database_id": "not-a-uuid", "schema": "public", "table": "u"}).status_code == 400


def test_a_second_catalog_job_while_one_runs_is_409(pg, keys):
    import threading

    release = threading.Event()

    class SlowOrchard(FakeOrchard):
        def list_databases(self, org_id=None):
            release.wait(20)
            return super().list_databases(org_id)

    app = create_app(_settings(pg), orchard_client_factory=lambda: SlowOrchard(pg.port))
    with TestClient(app) as c:
        body = {"ops_run_ref": RUN_REF}
        first = c.post("/api/ops/orchard/sync-catalog", headers=h(keys["agent"]), json=body)
        assert first.status_code == 202 and first.json()["status"] == "running"
        second = c.post("/api/ops/orchard/sync-catalog", headers=h(keys["agent"]), json=body)
        assert second.status_code == 409
        release.set()
        job_url = first.json()["status_url"]
        for _ in range(100):
            if c.get(job_url, headers=h(keys["agent"])).json()["status"] != "running":
                break
            time.sleep(0.1)
        assert c.get(job_url, headers=h(keys["agent"])).json()["status"] == "ok"


def test_a_catalog_sync_that_reports_error_is_a_failed_job(pg, keys):
    class DownOrchard(FakeOrchard):
        def list_databases(self, org_id=None):
            raise RuntimeError("Orchard API: service unavailable")

    app = create_app(_settings(pg), orchard_client_factory=lambda: DownOrchard(pg.port))
    with TestClient(app) as c:
        resp = c.post("/api/ops/orchard/sync-catalog", headers=h(keys["agent"]),
                      json={"ops_run_ref": RUN_REF, "wait_seconds": 50})
        assert resp.status_code == 200, resp.text
        job = resp.json()
        assert job["status"] == "error", job
        assert job["result"]["status"] == "error" and "service unavailable" in job["error"]
        assert c.get(job["status_url"], headers=h(keys["agent"])).json()["status"] == "error"
    row = last_audit(pg, "orchard.sync-catalog")
    assert (row["outcome"], row["http_status"], row["finished"]) == ("error", 500, True)
    assert "service unavailable" in row["detail"]["error"] and row["detail"]["status"] == "error"


def test_jobs_mark_error_reports_failed_and_partial_errors_ok():
    from warehouse_ops.app import Jobs

    finished = []
    jobs = Jobs()
    cases = {
        "error": ({"status": "error", "error": "boom", "databases_scanned": 0}, "error", "boom"),
        "partial": ({"status": "partial_error", "error": "db-2: down"}, "ok", None),
        "ok": ({"status": "ok"}, "ok", None),
        "not-a-dict": (["status", "error"], "ok", None),
    }
    for kind, (result, _, _) in cases.items():
        job = jobs.start(f"job-{kind}", kind, 1, lambda result=result: result, finished.append)
        assert job.done.wait(10)
    for kind, (result, status, err) in cases.items():
        job = jobs.get(f"job-{kind}")
        assert (job.status, job.error, job.result) == (status, err, result), kind
    assert len(finished) == len(cases)


def _upsert_catalog_target_schema(pg: Pg, target_schema: str | None) -> None:
    if target_schema is None:
        pg.q("DELETE FROM ops.orchard_catalog_databases WHERE database_id = %s", (ORCHARD_DB,))
        return
    pg.q(
        """
        INSERT INTO ops.orchard_catalog_databases
            (database_id, project_id, project_slug, db_name, target_schema, first_seen_at, last_seen_at)
        VALUES (%s, 'proj-ops', 'opsdemo', 'source_app', %s, now(), now())
        ON CONFLICT (database_id) DO UPDATE SET target_schema = EXCLUDED.target_schema
        """,
        (ORCHARD_DB, target_schema),
    )


def test_sample_table_reports_the_cataloged_target_schema(pg, keys):
    from orpheus_engine.defs.orchard_sync.config import sanitize_target_schema
    from warehouse_ops.operations import default_connect_source

    held: list[int] = []

    def connect_source(target, *, sslmode):
        # The catalog lookup's warehouse connection must be closed by now (allowing
        # for the backend to exit after the client hangs up).
        for _ in range(40):
            open_now = pg.q(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE application_name LIKE 'warehouse-ops:orchard-sample-table:%'"
            )[0][0]
            if not open_now:
                break
            time.sleep(0.05)
        held.append(open_now)
        return default_connect_source(target, sslmode=sslmode)

    before = pg.q("SELECT target_schema FROM ops.orchard_catalog_databases WHERE database_id = %s", (ORCHARD_DB,))
    app = create_app(_settings(pg), orchard_client_factory=lambda: FakeOrchard(pg.port),
                     connect_source=connect_source)
    body = {"database_id": ORCHARD_DB, "schema": "public", "table": "users", "include_rows": False}
    try:
        with TestClient(app) as c:
            _upsert_catalog_target_schema(pg, "base_orchard_opsdemo_main")
            resp = c.post("/api/ops/orchard/sample-table", headers=h(keys["agent"]), json=body)
            assert resp.status_code == 200, resp.text
            assert resp.json()["target_schema"] == "base_orchard_opsdemo_main"

            # Uncataloged: the name computed from the Orchard payload.
            _upsert_catalog_target_schema(pg, None)
            resp = c.post("/api/ops/orchard/sample-table", headers=h(keys["agent"]), json=body)
            assert resp.status_code == 200, resp.text
            assert resp.json()["target_schema"] == sanitize_target_schema("opsdemo", "main")
    finally:
        _upsert_catalog_target_schema(pg, before[0][0] if before else None)
    assert held == [0, 0]


def test_sample_table_non_null_column(client, pg, keys):
    agent = h(keys["agent"])
    body = {"database_id": ORCHARD_DB, "schema": "public", "table": "users", "limit": 100}
    resp = client.post("/api/ops/orchard/sample-table", headers=agent, json=body)
    assert resp.status_code == 200 and resp.json()["row_count"] == 3 and "non_null_column" not in resp.json()

    resp = client.post("/api/ops/orchard/sample-table", headers=agent, json=body | {"non_null_column": "email"})
    assert resp.status_code == 200, resp.text
    sample = resp.json()
    assert sample["non_null_column"] == "email" and sample["row_count"] == 2
    assert all(r["email"] is not None for r in sample["rows"])
    row = last_audit(pg, "orchard.sample-table")
    assert row["detail"]["non_null_column"] == "email" and row["detail"]["row_count"] == 2

    for bad, message in [
        ("missing_col", "not a column"),
        ('email" IS NOT NULL OR "id', "not a column"),
        (["email"], "non_null_column"),
        ("", "non_null_column"),
    ]:
        resp = client.post("/api/ops/orchard/sample-table", headers=agent, json=body | {"non_null_column": bad})
        assert resp.status_code == 400 and message in resp.json()["error"], resp.text


class _CancelCounts:
    """A source connection whose full-table match-count queries hit a real statement timeout."""

    def __init__(self, conn):
        object.__setattr__(self, "_conn", conn)
        object.__setattr__(self, "count_queries", 0)

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def __setattr__(self, name, value):
        setattr(self._conn, name, value)

    def cursor(self, *args, **kwargs):
        owner, real = self, self._conn.cursor(*args, **kwargs)

        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                real.close()

            def __getattr__(self, name):
                return getattr(real, name)

            def execute(self, query, params=None):
                text = query.as_string(owner._conn) if hasattr(query, "as_string") else query
                if "COUNT(*) FILTER" in text:
                    object.__setattr__(owner, "count_queries", owner.count_queries + 1)
                    real.execute("SET statement_timeout = '50ms'")
                    real.execute("SELECT pg_sleep(5)")
                return real.execute(query, params)

        return Cursor()


def test_sample_table_match_count_timeout_returns_the_sample(pg, keys):
    from warehouse_ops.operations import default_connect_source

    wrapped: list[_CancelCounts] = []

    def connect_source(target, *, sslmode):
        wrapped.append(_CancelCounts(default_connect_source(target, sslmode=sslmode)))
        return wrapped[-1]

    rules = [{"pattern": "sk_live_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}]
    spec = {"note": {"action": "redact_regex", "rules": rules},
            "email": {"action": "redact_regex", "rules": rules}}
    app = create_app(_settings(pg), orchard_client_factory=lambda: FakeOrchard(pg.port),
                     connect_source=connect_source)
    with TestClient(app) as c:
        resp = c.post("/api/ops/orchard/sample-table", headers=h(keys["agent"]), json={
            "database_id": ORCHARD_DB, "schema": "public", "table": "users", "redact_spec": spec})
    assert resp.status_code == 200, resp.text
    dry = resp.json()["redact_dry_run"]
    assert dry["match_counts"] == {"note": None, "email": None}
    assert dry["match_count_timed_out"] == ["note", "email"]
    assert resp.json()["row_count"] == 3 and FAKE_TOKEN not in resp.text
    assert wrapped[0].count_queries == 1  # the second column skipped the repeat scan
    row = last_audit(pg, "orchard.sample-table")
    assert row["outcome"] == "ok" and row["detail"]["match_count_timed_out"] == ["note", "email"]


def test_sample_source_table_rolls_back_a_timed_out_count_outside_autocommit(pg):
    from orpheus_engine.defs.orchard_sync.cli import sample_source_table

    conn = psycopg2.connect(pg.url("source_app"))
    try:
        assert conn.autocommit is False
        rules = [{"pattern": "x", "replacement": "y", "flags": "g"}]
        sample = sample_source_table(_CancelCounts(conn), "public", "users", redact_rules_by_col={"note": rules},
                                     non_null_column="email")
        assert sample["row_count"] == 2
        assert sample["redact_dry_run"]["match_count_timed_out"] == ["note"]
        with conn.cursor() as cur:  # not left in an aborted transaction
            cur.execute("SELECT 1")
            assert cur.fetchone() == (1,)
    finally:
        conn.close()


# Airtable


def test_airtable_review_status_and_apply(client, pg, keys):
    agent = h(keys["agent"])
    resp = client.get(f"/api/ops/airtable/status?base_id={BASE}", headers=agent)
    assert resp.status_code == 200
    assert resp.json()["tables"], resp.text
    resp = client.get("/api/ops/airtable/pending-reviews", headers=agent)
    assert resp.status_code == 200
    fp = pg.q("SELECT live_schema_fingerprint FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
              (BASE, TBL))[0][0]
    spec = {"schema_version": 1, "base_id": BASE, "ops_run_ref": RUN_REF, "approved_by": "agent:ops-review",
            "tables": {TBL: {"table_action": "include", "table_schema_fingerprint": fp, "rationale": "synthetic",
                             "fields": {"fldName": {"action": "include"}, "fldScore": {"action": "include"}}}}}
    bad = client.post("/api/ops/airtable/apply-approval", headers=agent,
                      json={"spec": {**spec, "base_id": "notabase"}})
    assert bad.status_code == 400
    resp = client.post("/api/ops/airtable/apply-approval", headers=agent, json={"spec": spec, "reason": "synthetic"})
    assert resp.status_code == 200, resp.text
    assert pg.q("SELECT ops_run_ref FROM ops.airtable_sync_approvals WHERE base_id = %s", (BASE,)) == [(RUN_REF,)]
    row = last_audit(pg, "airtable.apply-approval")
    assert row["outcome"] == "ok" and row["target"] == BASE


def test_airtable_hot_tier(client, pg, keys):
    agent = h(keys["agent"])
    body = {"ops_run_ref": RUN_REF, "reason": "launch week"}
    assert client.put(f"/api/ops/airtable/hot-bases/{BASE}", headers=agent, json={}).status_code == 400
    resp = client.put(f"/api/ops/airtable/hot-bases/{BASE}", headers=agent, json=body)
    assert resp.status_code == 200 and resp.json()["tier"] == "hot", resp.text
    assert pg.q("SELECT DISTINCT tier FROM ops.airtable_sync_state WHERE base_id = %s", (BASE,)) == [("hot",)]
    listing = client.get("/api/ops/airtable/hot-bases", headers=agent).json()
    assert [b["base_id"] for b in listing["bases"]] == [BASE]
    assert listing["bases"][0]["base_name"] == "Synthetic Ops Base"
    # Cap is 1 in this test.
    assert client.put(f"/api/ops/airtable/hot-bases/{BASE2}", headers=agent, json=body).status_code == 409
    assert client.put("/api/ops/airtable/hot-bases/appNotTrackedXXXX", headers=agent, json=body).status_code == 404
    assert client.put("/api/ops/airtable/hot-bases/bad", headers=agent, json=body).status_code == 400
    resp = client.request("DELETE", f"/api/ops/airtable/hot-bases/{BASE}", headers=agent, json=body)
    assert resp.status_code == 200 and resp.json()["tier"] == "warm"
    assert pg.q("SELECT DISTINCT tier FROM ops.airtable_sync_state WHERE base_id = %s", (BASE,)) == [("warm",)]
    row = last_audit(pg, "airtable.hot-bases.unset")
    assert row["outcome"] == "ok" and row["target"] == BASE and row["ops_run_ref"] == RUN_REF


# Freshness


def test_freshness(client, keys):
    fresh = h(keys["fresh"])
    resp = client.get("/api/ops/freshness", headers=fresh)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["schemas_total"] == 2 and body["status_counts"] == {"fresh": 1, "stale": 1}
    stale = client.get("/api/ops/freshness?stale_only=true", headers=fresh).json()
    assert [s["schema_name"] for s in stale["schemas"]] == ["base_hcb"]
    assert client.get("/api/ops/freshness?status=nope", headers=fresh).status_code == 400
    assets = client.get("/api/ops/freshness/assets?schema=base_loops", headers=fresh).json()
    assert [a["asset_key"] for a in assets["assets"]] == ["loops_audience"]


def test_integrity_alerts(client, keys):
    fresh = h(keys["fresh"])
    resp = client.get("/api/ops/integrity", headers=fresh)
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["open_counts"] == {"critical": 1, "warning": 1}
    assert [a["subject"] for a in body["alerts"]] == ["materialize_frequent_job", "warehouse_catalog.json"]
    assert body["alerts"][0]["details"] == {"failure_streak": 9} and body["alerts"][0]["remediation"] == "open the run"
    every = client.get("/api/ops/integrity?include_resolved=true", headers=fresh).json()
    assert every["count"] == 3 and every["alerts"][-1]["subject"] == "marts_fin"
    only = client.get("/api/ops/integrity?severity=warning&area=source_coverage", headers=fresh).json()
    assert [a["check_name"] for a in only["alerts"]] == ["source_coverage.unmapped_schema"]
    assert client.get("/api/ops/integrity?severity=info", headers=fresh).status_code == 400
    assert client.get("/api/ops/integrity?area=timeline", headers=fresh).status_code == 400
    assert client.get("/api/ops/integrity", headers=h(keys["admin"])).status_code == 403


# Admin: keys, kill switch, audit


def test_admin_keys_create_list_revoke(client, pg, keys):
    admin = h(keys["admin"])
    assert client.get("/api/ops/admin/keys", headers=h(keys["agent"])).status_code == 403
    resp = client.post("/api/ops/admin/keys", headers=admin,
                       json={"name": "short lived", "scopes": ["freshness:read"], "expires_in_days": 1})
    assert resp.status_code == 201, resp.text
    token, key_id = resp.json()["token"], resp.json()["key"]["id"]
    assert client.get("/api/ops/freshness", headers=h(token)).status_code == 200
    listing = client.get("/api/ops/admin/keys", headers=admin)
    assert token not in listing.text and "token_hash" not in listing.text
    assert client.post("/api/ops/admin/keys", headers=admin,
                       json={"name": "x", "scopes": ["root"]}).status_code == 400
    assert client.post(f"/api/ops/admin/keys/{key_id}/revoke", headers=admin, json={}).status_code == 400
    resp = client.post(f"/api/ops/admin/keys/{key_id}/revoke", headers=admin, json={"reason": "test over"})
    assert resp.status_code == 200 and resp.json()["key"]["revoked_at"]
    assert client.get("/api/ops/freshness", headers=h(token)).status_code == 401
    audit = client.get(f"/api/ops/admin/audit?key_id={key_id}", headers=admin).json()["rows"]
    assert {r["outcome"] for r in audit} == {"ok"}
    # Once revoked, the key no longer resolves: its refused call is audited by prefix.
    refused = client.get("/api/ops/admin/audit?endpoint=freshness&limit=5", headers=admin).json()["rows"]
    assert refused[0]["outcome"] == "denied" and refused[0]["key_prefix"] == token[:12]
    assert refused[0]["key_id"] is None and refused[0]["http_status"] == 401
    assert client.post("/api/ops/admin/keys/999999/revoke", headers=admin, json={"reason": "x"}).status_code == 404


def test_expired_keys_are_refused(client, pg):
    store = Store(lambda name: psycopg2.connect(pg.ops_url, application_name=name))
    key, token = store.create_key("expiring", ["freshness:read"], "test", expires_in_days=1)
    pg.q(f"UPDATE {KEYS_TABLE} SET expires_at = now() - interval '1 minute' WHERE id = %s",
         (key.id,))
    assert client.get("/api/ops/freshness", headers=h(token)).status_code == 401


def test_kill_switch_stops_everything_but_admin_and_whoami(client, pg, keys):
    admin, agent = h(keys["admin"]), h(keys["agent"])
    assert client.put("/api/ops/admin/kill-switch", headers=admin, json={"engaged": True}).status_code == 400
    resp = client.put("/api/ops/admin/kill-switch", headers=admin, json={"engaged": True, "reason": "drill"})
    assert resp.status_code == 200 and resp.json()["engaged"] is True
    try:
        resp = client.get("/api/ops/freshness", headers=agent)
        assert resp.status_code == 503 and "kill switch" in resp.json()["error"]
        assert client.get("/api/ops/whoami", headers=agent).json()["kill_switch_engaged"] is True
        assert client.get("/api/ops/admin/kill-switch", headers=admin).json()["reason"] == "drill"
    finally:
        client.put("/api/ops/admin/kill-switch", headers=admin, json={"engaged": False, "reason": "drill over"})
    assert client.get("/api/ops/freshness", headers=agent).status_code == 200


def test_nothing_runs_when_the_audit_row_cannot_be_written(pg, keys, monkeypatch):
    app = create_app(_settings(pg), orchard_client_factory=lambda: FakeOrchard(pg.port))
    ops_app = app.state.ops

    def broken(record):
        raise psycopg2.OperationalError("audit table gone")

    monkeypatch.setattr(ops_app.store, "audit_start", broken)
    with TestClient(app) as c:
        resp = c.put(f"/api/ops/airtable/hot-bases/{BASE}", headers=h(keys["agent"]),
                     json={"ops_run_ref": RUN_REF})
    assert resp.status_code == 503 and "audit" in resp.json()["error"]
    assert pg.q("SELECT DISTINCT tier FROM ops.airtable_sync_state WHERE base_id = %s", (BASE,)) == [("warm",)]


def test_environment_kill_switch_and_client_allowlist(pg, keys):
    with TestClient(create_app(_settings(pg, disabled=True))) as c:
        assert c.get("/api/ops/freshness", headers=h(keys["fresh"])).status_code == 503
        assert c.get("/api/ops").status_code == 200
    import ipaddress

    allow = (ipaddress.ip_network("203.0.113.0/24"),)
    with TestClient(create_app(_settings(pg, allowed_networks=allow))) as c:
        assert c.get("/api/ops/freshness", headers=h(keys["fresh"])).status_code == 403
        ok = c.get("/api/ops/freshness", headers={**h(keys["fresh"]), "X-Forwarded-For": "198.51.100.1, 203.0.113.9"})
        assert ok.status_code == 200
        spoofed = c.get("/api/ops/freshness", headers={**h(keys["fresh"]), "X-Forwarded-For": "203.0.113.9, 198.51.100.1"})
        assert spoofed.status_code == 403


def test_unauthenticated_audit_rows_are_rate_limited(pg):
    from warehouse_ops.app import _UnauthAuditLimiter

    limiter = _UnauthAuditLimiter(per_minute=3)
    assert [limiter.allow() for _ in range(5)] == [True, True, True, False, False]


# The login and its provisioning


def test_ops_login_has_only_its_grants(pg):
    assert provision.verify(pg.ops_url) == []
    assert ops_admin.check(create_app(_settings(pg)).state.ops) == []
    with closing(psycopg2.connect(pg.ops_url)) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            cur.execute("SELECT * FROM base_loops.audience")
        conn.rollback()
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            cur.execute("SELECT * FROM private.orchard_sync_targets")


def test_check_flags_a_stray_grant(pg):
    pg.q(f"GRANT USAGE ON SCHEMA base_loops TO {OPS_ROLE}; GRANT SELECT ON base_loops.audience TO {OPS_ROLE}")
    try:
        problems = provision.verify(pg.ops_url)
        assert problems == ["read mirrored data (base_loops.audience): was allowed"]
    finally:
        pg.q(f"REVOKE ALL ON base_loops.audience FROM {OPS_ROLE}; REVOKE ALL ON SCHEMA base_loops FROM {OPS_ROLE}")
    assert provision.verify(pg.ops_url) == []


def test_approval_versions_cannot_be_deleted_and_regranting_revokes_a_stray_delete(pg):
    pg.q(f"GRANT DELETE ON ops.orchard_sync_approvals TO {OPS_ROLE}")
    assert provision.verify(pg.ops_url) == [
        "delete approval versions in ops.orchard_sync_approvals: was allowed"]
    pg.q(provision.render_grants_sql())
    assert provision.verify(pg.ops_url) == []


def test_setup_sql_has_only_a_verifier_and_logging_off():
    password = "plaintext-must-not-appear"
    sql = provision.render_setup_sql(_scram_sha256_verifier(password))
    assert password not in sql
    assert sql.startswith("BEGIN;\nSET LOCAL log_statement = 'none';")
    assert "NOBYPASSRLS" in sql and "NOSUPERUSER" in sql
    assert "GRANT pg_read_all_data" not in sql
    assert sql.rstrip().endswith("COMMIT;")


def test_disable_sql_turns_the_login_off_and_setup_turns_it_back_on(pg):
    pg.q(provision.render_disable_sql())
    with pytest.raises(psycopg2.OperationalError):
        psycopg2.connect(pg.ops_url).close()
    pg.q(provision.render_setup_sql(_scram_sha256_verifier(OPS_PASSWORD)))
    psycopg2.connect(pg.ops_url).close()


def test_provision_writes_a_private_env_file(tmp_path):
    sql_file, env_file = tmp_path / "setup.sql", tmp_path / "staged.env"
    assert provision.main(["--render-sql-file", str(sql_file), "--write-env-file", str(env_file)]) == 0
    assert oct(env_file.stat().st_mode & 0o777) == "0o600" and oct(sql_file.stat().st_mode & 0o777) == "0o600"
    url = env_file.read_text().strip().split("=", 1)[1]
    assert url.startswith(f"postgresql://{OPS_ROLE}:") and "@warehouse-postgres-private:5432/postgres?" in url
    assert "sslmode=require" in url and "channel_binding=require" in url
    password = url.split(":", 2)[2].split("@", 1)[0]
    assert password not in sql_file.read_text()


def test_admin_cli_create_key_prints_one_json_object(pg, monkeypatch, capsys):
    monkeypatch.setenv("WAREHOUSE_OPS_DATABASE_URL", pg.ops_url)
    assert ops_admin.main(["create-key", "--name", "cli made", "--created-by", "test", "--agent-scopes"]) == 0
    out = capsys.readouterr().out.strip()
    payload = json.loads(out)
    assert payload["token"].startswith("whops_") and payload["key"]["scopes"] == list(DEFAULT_AGENT_SCOPES)
    assert ops_admin.main(["revoke-key", str(payload["key"]["id"]), "--by", "test", "--reason", "done"]) == 0
    assert ops_admin.main(["check"]) == 0
    assert pg.q(f"SELECT count(*) FROM {AUDIT_TABLE} WHERE method = 'CLI'")[0][0] >= 2


# The client CLI and the image


def _load_client():
    path = REPO_ROOT / "bin" / "warehouse-ops"
    loader = importlib.machinery.SourceFileLoader("warehouse_ops_cli", str(path))
    spec = importlib.util.spec_from_loader("warehouse_ops_cli", loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def test_client_cli_builds_requests_and_never_takes_the_key_on_argv(tmp_path):
    cli = _load_client()
    spec_file = tmp_path / "spec.json"
    spec_file.write_text(json.dumps({"schema_version": 1}))
    p = cli.parser()
    assert cli.build_request(p.parse_args(["orchard", "pending-reviews", "--database-id", ORCHARD_DB])) == (
        "GET", "/api/ops/orchard/pending-reviews", None, {"database_id": [ORCHARD_DB]})
    # dw-ops passes --json; the API always answers JSON.
    assert cli.build_request(p.parse_args(["orchard", "pending-reviews", "--json"]))[1] == \
        "/api/ops/orchard/pending-reviews"
    method, path, body, _ = cli.build_request(p.parse_args(
        ["orchard", "apply-approval", "--file", str(spec_file), "--reason", "r"]))
    assert (method, path, body) == ("POST", "/api/ops/orchard/apply-approval",
                                    {"spec": {"schema_version": 1}, "reason": "r"})
    method, path, body, _ = cli.build_request(p.parse_args(
        ["orchard", "sample-table", "--database-id", ORCHARD_DB, "--schema", "public", "--table", "t",
         "--redact-spec-file", str(spec_file), "--no-rows"]))
    assert body["redact_spec"] == {"schema_version": 1} and body["include_rows"] is False
    assert "non_null_column" not in body
    _, _, body, _ = cli.build_request(p.parse_args(
        ["orchard", "sample-table", "--database-id", ORCHARD_DB, "--schema", "public", "--table", "t",
         "--non-null-column", "new_col"]))
    assert body["non_null_column"] == "new_col"
    method, path, body, _ = cli.build_request(p.parse_args(
        ["airtable", "hot-bases", "set", BASE, "--ops-run-ref", RUN_REF]))
    assert (method, path, body) == ("PUT", f"/api/ops/airtable/hot-bases/{BASE}", {"ops_run_ref": RUN_REF})
    with pytest.raises(SystemExit):
        p.parse_args(["orchard", "sync-catalog"])  # --ops-run-ref is required
    with pytest.raises(cli.Usage):
        cli.api_key({})
    with pytest.raises(cli.Usage):
        cli.base_url({"WAREHOUSE_OPS_URL": "http://example.test"})
    key_file = tmp_path / "key"
    key_file.write_text("whops_x\n")
    assert cli.api_key({"WAREHOUSE_OPS_API_KEY_FILE": str(key_file)}) == "whops_x"


def test_client_cli_names_the_running_job_on_202(monkeypatch, capsys):
    cli = _load_client()
    assert cli.running_job_hint('{"job_id": "abc-123", "status": "running"}').endswith(
        "bin/warehouse-ops job abc-123")
    for text in ("not json", "[1, 2]", '{"status": "running"}', '{"job_id": 7}', ""):
        assert "no job_id" in cli.running_job_hint(text), text

    body = '{"job_id": "abc-123", "status": "running", "status_url": "/api/ops/jobs/abc-123"}'
    monkeypatch.setenv("WAREHOUSE_OPS_API_KEY", "whops_x")
    monkeypatch.setattr(cli, "call", lambda *a: (202, body))
    assert cli.main(["orchard", "sync-catalog", "--ops-run-ref", RUN_REF]) == 0
    out = capsys.readouterr()
    assert out.out == body + "\n"
    assert "bin/warehouse-ops job abc-123" in out.err and "<job_id>" not in out.err


def test_client_cli_against_the_running_app(pg, keys, monkeypatch, capsys):
    import threading

    import uvicorn

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(create_app(_settings(pg)), host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        for _ in range(100):
            if server.started:
                break
            time.sleep(0.05)
        cli = _load_client()
        monkeypatch.setenv("WAREHOUSE_OPS_URL", f"http://127.0.0.1:{port}")
        monkeypatch.setenv("WAREHOUSE_OPS_API_KEY", keys["fresh"])
        assert cli.main(["freshness", "--stale-only"]) == 0
        assert json.loads(capsys.readouterr().out)["count"] == 1
        assert cli.main(["integrity", "--severity", "critical"]) == 0
        assert json.loads(capsys.readouterr().out)["open_counts"]["critical"] == 1
        assert cli.main(["orchard", "status"]) == 1  # no orchard scope
        assert "orchard:read" in capsys.readouterr().out
    finally:
        server.should_exit = True
        thread.join(10)


def test_dockerfile_copies_exist_and_pins_match_uv_lock():
    dockerfile = (REPO_ROOT / "warehouse_ops" / "Dockerfile").read_text()
    for line in dockerfile.splitlines():
        line = line.strip().rstrip("\\").strip()
        if line.startswith("COPY ") and "--from" not in line:
            for src in line.split()[1:-1]:
                assert (REPO_ROOT / src).exists(), src
    lock = (REPO_ROOT / "uv.lock").read_text()
    for line in (REPO_ROOT / "warehouse_ops" / "requirements.txt").read_text().splitlines():
        if line and not line.startswith("#"):
            name, version = line.split("==")
            assert f'name = "{name}"\nversion = "{version}"' in lock, line
