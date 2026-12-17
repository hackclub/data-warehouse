"""The timeline endpoints of the Ops API, end to end on a throwaway Postgres.

The real provisioning SQL makes hc_warehouse_ops (which owns the timeline and
reads no mirror) and hc_warehouse_ops_query (which counts events); both log in
with passwords, as in production. Only synthetic rows.
"""

from __future__ import annotations

import importlib.machinery
import importlib.util
import json
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest
from starlette.testclient import TestClient

from orpheus_engine.timeline import compiler, manage, spec
from orpheus_engine_tests import local_postgres
from orpheus_engine_tests.timeline_fixture import MIRRORS_SQL, install_experiment, legacy_spec
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops.app import Settings, create_app
from warehouse_ops.schema import AUDIT_TABLE, OPS_ROLE, QUERY_ROLE
from warehouse_ops.store import DEFAULT_AGENT_SCOPES, Store

REPO_ROOT = Path(__file__).resolve().parents[1]
OPS_PASSWORD = "ops-timeline-test-password"
QUERY_PASSWORD = "query-timeline-test-password"
RUN_REF = "runs/2026-12-15-timeline-api-test.md@abc1234"
PARITY_SQL = (REPO_ROOT / "orpheus_engine" / "timeline" / "parity_macondo.sql").read_text()


class Pg:
    def __init__(self, port: int):
        self.port = port

    def url(self, user: str = "postgres", password: str | None = None) -> str:
        auth = f"{user}:{password}" if password else user
        return f"postgresql://{auth}@127.0.0.1:{self.port}/warehouse"

    def q(self, sql: str, params=None, user: str = "postgres", password: str | None = None):
        conn = psycopg2.connect(self.url(user, password))
        conn.autocommit = True
        with closing(conn), conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else None


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(
        tmp_path_factory.mktemp("opstimelinepg"),
        hba_prepend=[f"host all {OPS_ROLE} 127.0.0.1/32 scram-sha-256",
                     f"host all {QUERY_ROLE} 127.0.0.1/32 scram-sha-256"],
        options="-c password_encryption=scram-sha-256",
    )
    try:
        running = Pg(server.port)
        conn = psycopg2.connect(server.dsn())
        conn.autocommit = True
        with closing(conn), conn.cursor() as cur:
            cur.execute("CREATE DATABASE warehouse")
        running.q(MIRRORS_SQL)
        conn = psycopg2.connect(running.url())
        conn.autocommit = True
        with closing(conn), conn.cursor() as cur:
            install_experiment(cur)
        running.q(provision.render_setup_sql(_scram_sha256_verifier(OPS_PASSWORD)))
        running.q(provision.render_query_setup_sql(_scram_sha256_verifier(QUERY_PASSWORD)))
        yield running
    finally:
        server.stop()


@pytest.fixture(scope="module")
def keys(pg):
    store = Store(lambda name: psycopg2.connect(pg.url(OPS_ROLE, OPS_PASSWORD), application_name=name))
    _, agent = store.create_key("timeline agent", list(DEFAULT_AGENT_SCOPES), "test")
    _, reader = store.create_key("timeline reader", ["timeline:read"], "test")
    _, other = store.create_key("freshness only", ["freshness:read"], "test")
    return {"agent": agent, "reader": reader, "other": other}


@pytest.fixture(scope="module")
def client(pg, keys):
    settings = Settings(database_url=pg.url(OPS_ROLE, OPS_PASSWORD),
                        query_database_url=pg.url(QUERY_ROLE, QUERY_PASSWORD), commit="abc1234")
    with TestClient(create_app(settings)) as c:
        yield c


def h(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def macondo() -> dict:
    return spec.from_legacy(legacy_spec())


def last_audit(pg: Pg, endpoint: str) -> dict:
    row = pg.q(f"SELECT outcome, http_status, target, ops_run_ref, reason, detail, key_name "
               f"FROM {AUDIT_TABLE} WHERE endpoint = %s ORDER BY id DESC LIMIT 1", (endpoint,))[0]
    return dict(zip(("outcome", "http_status", "target", "ops_run_ref", "reason", "detail", "key_name"), row))


def installed_body(pg: Pg) -> str:
    return pg.q("SELECT prosrc FROM pg_proc WHERE oid = to_regprocedure(%s)", (compiler.FUNCTION_SIGNATURE,))[0][0]


def test_default_agent_scopes_include_timeline():
    assert {"timeline:read", "timeline:write"} <= set(DEFAULT_AGENT_SCOPES)


def test_scopes_are_enforced(client, keys):
    assert client.get("/api/ops/timeline/status", headers=h(keys["other"])).status_code == 403
    resp = client.post("/api/ops/timeline/apply", headers=h(keys["reader"]),
                       json={"mapping": macondo(), "ops_run_ref": RUN_REF, "dry_run": True})
    assert resp.status_code == 403 and "timeline:write" in resp.json()["error"]


def test_apply_rejects_bad_input_with_400(client, keys, pg):
    url, hdr = "/api/ops/timeline/apply", h(keys["agent"])
    resp = client.post(url, headers=hdr | {"Content-Type": "application/json"}, content=b"{not json")
    assert resp.status_code == 400 and "JSON" in resp.json()["error"]
    resp = client.post(url, headers=hdr, json={"mapping": macondo(), "dry_run": True})
    assert resp.status_code == 400 and "ops_run_ref" in resp.json()["error"]
    resp = client.post(url, headers=hdr, json={"ops_run_ref": RUN_REF})
    assert resp.status_code == 400 and "mapping is required" in resp.json()["error"]
    resp = client.post(url, headers=hdr, json={"mapping": '{"spec_version": 2, "spec_version": 2}',
                                               "ops_run_ref": RUN_REF})
    assert resp.status_code == 400 and "duplicate" in resp.json()["error"]
    bad = macondo()
    bad["sources"]["base_orchard_macondo.users"]["events"]["account_created"] = {"at": "now()"}
    resp = client.post(url, headers=hdr, json={"mapping": bad, "ops_run_ref": RUN_REF})
    assert resp.status_code == 400 and "column name" in resp.json()["error"]
    bad = macondo()
    bad["sources"]["base_orchard_macondo.users"]["events"]["account_created"] = {"at": "gone"}
    resp = client.post(url, headers=hdr, json={"mapping": bad, "ops_run_ref": RUN_REF})
    assert resp.status_code == 400 and "no column 'gone'" in resp.json()["error"]
    assert last_audit(pg, "timeline.apply")["outcome"] == "error"
    resp = client.post(url, headers=hdr, json={"mapping": macondo(), "ops_run_ref": RUN_REF, "dry_run": "yes"})
    assert resp.status_code == 400
    assert pg.q(f"SELECT count(*) FROM {manage.MAPPINGS_TABLE}") == [(0,)]


def test_dry_run_counts_and_changes_nothing(client, keys, pg):
    body_before = installed_body(pg)
    resp = client.post("/api/ops/timeline/apply", headers=h(keys["agent"]),
                       json={"mapping": macondo(), "ops_run_ref": RUN_REF, "reason": "first look",
                             "dry_run": True})
    assert resp.status_code == 200, resp.text
    result = resp.json()
    assert result["dry_run"] and not result["applied"] and result["version"] == 1
    assert result["totals"] == {"before": 0, "after": 18}
    assert result["counts"]["review_decided"] == {"before": 0, "after": 2, "change": 2}
    assert pg.q(f"SELECT count(*) FROM {manage.MAPPINGS_TABLE}") == [(0,)]
    assert pg.q(f"SELECT count(*) FROM {manage.HISTORY_TABLE}") == [(0,)]
    assert installed_body(pg) == body_before
    audit = last_audit(pg, "timeline.apply")
    assert audit["outcome"] == "ok" and audit["target"] == "timeline:macondo" and audit["ops_run_ref"] == RUN_REF
    assert audit["detail"]["dry_run"] is True and audit["detail"]["totals"] == {"before": 0, "after": 18}


def test_apply_installs_the_mapping_as_the_ops_login(client, keys, pg):
    resp = client.post("/api/ops/timeline/apply", headers=h(keys["agent"]),
                       json={"mapping": json.dumps(macondo()), "ops_run_ref": RUN_REF, "reason": "promote"})
    assert resp.status_code == 200, resp.text
    result = resp.json()
    assert result["applied"] and result["version"] == 1 and result["totals"]["after"] == 18
    row = pg.q(f"SELECT version, status, spec_sha256, ops_run_ref, applied_by FROM {manage.MAPPINGS_TABLE}")[0]
    assert row[:4] == (1, "active", result["spec_sha256"], RUN_REF) and row[4].startswith("key:")
    assert pg.q(f"SELECT count(*) FROM {manage.HISTORY_TABLE}") == [(1,)]
    assert pg.q("SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid = to_regprocedure(%s)",
                (compiler.FUNCTION_SIGNATURE,)) == [(OPS_ROLE,)]
    # The query login reads every mirror: the same events as the experiment.
    assert pg.q(PARITY_SQL, user=QUERY_ROLE, password=QUERY_PASSWORD) == []
    assert pg.q(f"SELECT count(*) FROM {compiler.VIEW}", user=QUERY_ROLE, password=QUERY_PASSWORD) == [(18,)]
    audit = last_audit(pg, "timeline.apply")
    assert audit["outcome"] == "ok" and audit["detail"]["applied"] is True
    assert audit["detail"]["compiled_sha256"] == result["compiled_sha256"] and audit["reason"] == "promote"

    # Replacing needs the current digest.
    changed = macondo()
    del changed["sources"]["base_orchard_theseus.letters"]
    resp = client.post("/api/ops/timeline/apply", headers=h(keys["agent"]),
                       json={"mapping": changed, "ops_run_ref": RUN_REF, "dry_run": True})
    assert resp.status_code == 409 and "expected_sha256" in resp.json()["error"]
    resp = client.post("/api/ops/timeline/apply", headers=h(keys["agent"]),
                       json={"mapping": changed, "ops_run_ref": RUN_REF, "dry_run": True,
                             "expected_sha256": result["spec_sha256"]})
    assert resp.status_code == 200 and resp.json()["counts"]["letter_mailed"]["change"] == -2

    status = client.get("/api/ops/timeline/status", headers=h(keys["reader"])).json()
    assert status["count"] == 1 and status["compiled"]["in_sync"] is True
    mapping = status["mappings"][0]
    assert mapping["program"] == "macondo" and mapping["health"] == "ok" and mapping["version"] == 1
    assert mapping["spec_sha256"] == result["spec_sha256"] and "review_decided" in mapping["kinds"]


def test_pending_detects_orchard_airtable_and_derived_drift(client, keys, pg):
    url, hdr = "/api/ops/timeline/pending", h(keys["reader"])
    assert client.get(url, headers=hdr).json()["count"] == 0
    # A mapped derived_* table (its own program) next to an unmapped one.
    pg.q("CREATE SCHEMA derived_demo;"
         "CREATE TABLE derived_demo.milestones (milestone_key text, person text, reached_at timestamp,"
         " note text, score int);"
         "INSERT INTO derived_demo.milestones VALUES ('m1', 'ana', '2026-02-01 10:00', 'x', 1),"
         " ('m2', 'ben', '2026-02-02 11:00', NULL, 2);"
         "CREATE TABLE derived_demo.events (id int, at timestamp);"
         "GRANT USAGE ON SCHEMA derived_demo TO hc_warehouse_ops_query;"
         "GRANT SELECT ON ALL TABLES IN SCHEMA derived_demo TO hc_warehouse_ops_query;")
    demo = {"spec_version": 2, "program": "demo", "sources": {"derived_demo.milestones": {
        "key": "milestone_key", "entities": {"user_ref": "person"},
        "events": {"milestone_reached": {"at": "reached_at"}}}}}
    resp = client.post("/api/ops/timeline/apply", headers=h(keys["agent"]),
                       json={"mapping": demo, "ops_run_ref": RUN_REF, "reason": "derived demo"})
    assert resp.status_code == 200, resp.text
    assert resp.json()["counts"] == {"milestone_reached": {"before": 0, "after": 2, "change": 2}}
    assert client.get(url, headers=hdr).json()["count"] == 1  # derived_demo.events, unmapped
    pg.q("ALTER TABLE base_orchard_macondo.ships ADD COLUMN repo_url text;"
         "ALTER TABLE base_orchard_ari.\"Review\" ALTER COLUMN decision TYPE varchar(20);"
         "ALTER TABLE base_airtable_ysws_macondo.ysws_project_submission DROP COLUMN automation_ysws_record_id;"
         "ALTER TABLE derived_demo.milestones ADD COLUMN source text;"
         "ALTER TABLE derived_demo.milestones DROP COLUMN note;"
         "ALTER TABLE derived_demo.milestones ALTER COLUMN score TYPE bigint;")
    try:
        result = client.get(url, headers=hdr).json()
        items = {(i["schema"], i["table"]): i for i in result["items"]}
        ships = items[("base_orchard_macondo", "ships")]
        assert ships["status"] == "drifted" and ships["drift_diff"]["added"] == ["repo_url"]
        assert not ships["breaks_mapping"]
        review = items[("base_orchard_ari", "Review")]
        assert review["drift_diff"]["type_changed"] == [
            {"column": "decision", "from": "text", "to": "character varying"}]
        assert review["breaks_mapping"]
        airtable = items[("base_airtable_ysws_macondo", "ysws_project_submission")]
        assert airtable["drift_diff"]["removed"] == ["automation_ysws_record_id"] and airtable["breaks_mapping"]
        derived = {i["table"]: i for i in
                   client.get(url, headers=hdr, params={"schema": "derived_demo"}).json()["items"]}
        assert derived["events"]["status"] == "unmapped"
        milestones = derived["milestones"]
        assert milestones["status"] == "drifted" and not milestones["breaks_mapping"]
        assert milestones["drift_diff"] == {"added": ["source"], "removed": ["note"], "type_changed": [
            {"column": "score", "from": "integer", "to": "bigint"}]}
        assert milestones["mappings"][0]["program"] == "demo"
        assert items[("derived_demo", "milestones")]["drift_diff"] == milestones["drift_diff"]
        # Retyping a mapped column breaks the source: pending says so and readers skip it silently.
        pg.q("ALTER TABLE derived_demo.milestones ALTER COLUMN reached_at TYPE text")
        broken = client.get(url, headers=hdr, params={"schema": "derived_demo", "table": "milestones"}).json()
        assert broken["items"][0]["breaks_mapping"] and broken["items"][0]["broken_columns"] == ["reached_at"]
        assert {"column": "reached_at", "from": "timestamp without time zone", "to": "text"} in \
            broken["items"][0]["drift_diff"]["type_changed"]
        assert pg.q("SELECT count(*) FROM marts_timeline.events_for('demo')",
                    user=QUERY_ROLE, password=QUERY_PASSWORD) == [(0,)]
        one = client.get(url, headers=hdr, params={"schema": "base_orchard_macondo", "table": "ships"}).json()
        assert [i["table"] for i in one["items"]] == ["ships"]
        assert client.get(url, headers=hdr, params={"schema": "private"}).status_code == 400
        assert client.get(url, headers=hdr, params={"table": "ships"}).status_code == 400
        # The broken sources are skipped for readers, without an error.
        kinds = {r[0] for r in pg.q(f"SELECT DISTINCT kind FROM {compiler.VIEW}",
                                    user=QUERY_ROLE, password=QUERY_PASSWORD)}
        assert "review_decided" not in kinds and "ysws_approved" not in kinds and "ship_submitted" in kinds
        health = {m["program"]: m["health"] for m in
                  client.get("/api/ops/timeline/status", headers=hdr).json()["mappings"]}
        assert health == {"demo": "broken", "macondo": "broken"}
    finally:
        pg.q("ALTER TABLE base_orchard_macondo.ships DROP COLUMN repo_url;"
             "ALTER TABLE base_orchard_ari.\"Review\" ALTER COLUMN decision TYPE text;"
             "ALTER TABLE base_airtable_ysws_macondo.ysws_project_submission "
             "ADD COLUMN automation_ysws_record_id text;")
        # Leave only the macondo mapping, compiled, for the tests that follow.
        with closing(psycopg2.connect(pg.url(OPS_ROLE, OPS_PASSWORD))) as conn:
            with conn.cursor() as cur:
                cur.execute(f"DELETE FROM {manage.MAPPINGS_TABLE} WHERE program = 'demo'")
                manage.recompile(cur, manage.active_entries(cur))
            conn.commit()
        pg.q("DROP SCHEMA derived_demo CASCADE")


def test_ops_login_still_has_only_its_grants(pg):
    assert provision.verify(pg.url(OPS_ROLE, OPS_PASSWORD)) == []


def _load_cli():
    path = REPO_ROOT / "bin" / "warehouse-ops"
    loader = importlib.machinery.SourceFileLoader("warehouse_ops_cli_timeline", str(path))
    module_spec = importlib.util.spec_from_loader("warehouse_ops_cli_timeline", loader)
    module = importlib.util.module_from_spec(module_spec)
    loader.exec_module(module)
    return module


def test_cli_builds_timeline_requests(tmp_path):
    cli = _load_cli()
    p = cli.parser()
    assert cli.build_request(p.parse_args(["timeline", "status"])) == ("GET", "/api/ops/timeline/status", None, {})
    assert cli.build_request(p.parse_args(["timeline", "pending", "--schema", "base_orchard_macondo",
                                           "--table", "ships", "--include-ok"])) == (
        "GET", "/api/ops/timeline/pending", None,
        {"schema": ["base_orchard_macondo"], "table": ["ships"], "include_ok": ["true"]})
    mapping = tmp_path / "m.json"
    mapping.write_text(json.dumps(macondo()))
    method, path, body, _ = cli.build_request(p.parse_args(
        ["timeline", "apply", "--file", str(mapping), "--ops-run-ref", RUN_REF, "--dry-run",
         "--expected-sha256", "a" * 64, "--reason", "r"]))
    assert (method, path) == ("POST", "/api/ops/timeline/apply")
    assert body == {"mapping": mapping.read_text(), "dry_run": True, "expected_sha256": "a" * 64,
                    "ops_run_ref": RUN_REF, "reason": "r"}
    with pytest.raises(SystemExit):
        p.parse_args(["timeline", "apply", "--file", str(mapping)])  # --ops-run-ref is required
    with pytest.raises(cli.Usage):
        cli.build_request(p.parse_args(["timeline", "pending", "--table", "ships"]))


def test_admin_cli_adds_scopes_to_a_live_key_and_audits_it(pg, monkeypatch, capsys):
    from warehouse_ops import admin as ops_admin

    store = Store(lambda name: psycopg2.connect(pg.url(OPS_ROLE, OPS_PASSWORD), application_name=name))
    key, _ = store.create_key("older agent key", ["orchard:read"], "test")
    monkeypatch.setenv("WAREHOUSE_OPS_DATABASE_URL", pg.url(OPS_ROLE, OPS_PASSWORD))
    assert ops_admin.main(["add-scopes", str(key.id), "--scopes", "timeline:read,timeline:write",
                           "--by", "test", "--reason", "timeline endpoints"]) == 0
    assert json.loads(capsys.readouterr().out)["scopes"] == ["orchard:read", "timeline:read", "timeline:write"]
    detail = pg.q(f"SELECT detail FROM {AUDIT_TABLE} WHERE endpoint = 'cli.add-scopes' ORDER BY id DESC LIMIT 1")
    assert detail[0][0]["added"] == ["timeline:read", "timeline:write"]
    assert ops_admin.main(["add-scopes", str(key.id), "--scopes", "nope", "--by", "t", "--reason", "r"]) == 2
