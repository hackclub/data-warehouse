"""POST /api/ops/warehouse/query: read-only SQL through the ops API.

Unit tests for the SQL check (a copy of warehouse-mcp's, compared here), the
inputs and the client, then the endpoint end to end on a throwaway Postgres:
hc_warehouse_ops and hc_warehouse_ops_query are made by the real provisioning
SQL, and each server-side layer is tested with the SQL check switched off.
"""

from __future__ import annotations

import ast
import importlib.machinery
import importlib.util
import json
import threading
from contextlib import closing
from datetime import date
from decimal import Decimal
from pathlib import Path

import psycopg2
import pytest
from starlette.testclient import TestClient

from orpheus_engine_tests import local_postgres
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops import admin as ops_admin
from warehouse_ops import query as wq
from warehouse_ops import sql_guard
from warehouse_ops.app import Settings, create_app
from warehouse_ops.schema import AUDIT_TABLE, OPS_ROLE, QUERY_ROLE
from warehouse_ops.store import DEFAULT_AGENT_SCOPES, SCOPES, Store

REPO_ROOT = Path(__file__).resolve().parents[1]
OPS_PASSWORD = "ops-test-password"
QUERY_PASSWORD = "query-test-password"
RUN_REF = "runs/2026-12-11-ops-query-test.md@abc1234"
# Synthetic row values: they must never reach the audit log.
SECRET_EMAIL = "synthetic-person@example.test"


# The SQL check is warehouse-mcp's


def _top_level(path: Path) -> dict[str, list[str]]:
    """Each top-level name's statements, as AST dumps with docstrings left out."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    out: dict[str, list[str]] = {}
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            name = node.name
            body = node.body
            if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) \
                    and isinstance(body[0].value.value, str):
                node.body = body[1:] or [ast.Pass()]
            for child in ast.walk(node):
                if isinstance(child, (ast.FunctionDef, ast.ClassDef)) and child is not node and child.body:
                    first = child.body[0]
                    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) \
                            and isinstance(first.value.value, str):
                        child.body = child.body[1:] or [ast.Pass()]
        elif isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
        elif isinstance(node, ast.Expr) and isinstance(node.value, ast.Call) \
                and isinstance(node.value.func, ast.Attribute) \
                and isinstance(node.value.func.value, ast.Name):
            name = node.value.func.value.id  # FORBIDDEN_FUNCTION_HINTS.update(...)
        else:
            continue
        out.setdefault(name, []).append(ast.dump(node, include_attributes=False))
    return out


def test_sql_guard_matches_warehouse_mcp_statement_for_statement():
    ours = _top_level(REPO_ROOT / "warehouse_ops" / "sql_guard.py")
    mcp = _top_level(REPO_ROOT / "warehouse-mcp" / "db.py")
    assert "validate_sql" in ours and "FORBIDDEN_FUNCTIONS" in ours
    for name, dumps in ours.items():
        assert name in mcp, f"{name} is not in warehouse-mcp/db.py"
        assert dumps == mcp[name], (
            f"warehouse_ops/sql_guard.py {name} differs from warehouse-mcp/db.py; copy it across"
        )
    # Everything validate_sql depends on in warehouse-mcp is copied.
    needed = {"READ_ONLY_STATEMENTS", "EXPLAINABLE_STATEMENTS", "EXPLAIN_OPTIONS",
              "DATA_MODIFYING_STATEMENTS", "CTE_BODY_OPENERS", "_STATEMENT_TOKEN",
              "_forbidden_statement", "_skip_with_query_options", "_check_statement",
              "SQLValidationError", "_normalize_unicode", "_lex", "_LexResult",
              "_skip_quoted", "_downcase_identifier", "_is_ident_start", "_is_ident_cont",
              "_is_dolq_cont", "_is_digit", "TRANSACTION_CONTROL_STATEMENTS",
              "PROCEDURAL_BLOCK_STATEMENTS", "FORBIDDEN_FUNCTIONS", "FORBIDDEN_FUNCTION_HINTS",
              "_RUNS_A_STRING", "validate_sql"}
    assert needed <= set(ours)


@pytest.mark.parametrize("sql", [
    "SELECT 1",
    "select * from base_loops.audience where id = 1;",
    "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
    "VALUES (1), (2)",
    "SELECT 'insert; drop table x' AS s -- a comment",
])
def test_sql_input_accepts_one_read_only_query(sql):
    assert wq.sql_input(sql) == sql


@pytest.mark.parametrize("sql, needle", [
    ("", "required"),
    ("   ", "required"),
    (None, "required"),
    (42, "required"),
    ("SELECT 1; SELECT 2", "one SQL statement"),
    ("SELECT 1; COMMIT", "one SQL statement"),
    ("COMMIT", "COMMIT"),
    ("DELETE FROM base_loops.audience", "DELETE"),
    ("WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d", "DELETE"),
    ("INSERT INTO t VALUES (1)", "INSERT"),
    ("CREATE TABLE t (a int)", "CREATE"),
    ("SET statement_timeout = 0", "SET"),
    ("DO $$ BEGIN END $$", "DO blocks"),
    ("SELECT pg_sleep(10)", "pg_sleep"),
    ('SELECT "pg_terminate_backend"(1)', "pg_terminate_backend"),
    ("SELECT query_to_xml('select 1', true, true, '')", "query_to_xml"),
    ("SELECT * FROM t WHERE id = $1", "Positional parameters"),
    ("SELECT U&'\\0041'", "Unicode escape"),
    ("SELECT 1 INTO new_table", "INTO"),
    ("COPY t TO STDOUT", "COPY"),
])
def test_sql_input_refuses_what_warehouse_mcp_refuses(sql, needle):
    with pytest.raises(wq.ops.OpsInputError) as raised:
        wq.sql_input(sql)
    assert needle in str(raised.value)


def test_sql_input_caps_length_and_nul():
    with pytest.raises(wq.ops.OpsInputError, match="over"):
        wq.sql_input("SELECT 1 " + " " * wq.MAX_SQL_CHARS)
    with pytest.raises(wq.ops.OpsInputError, match="NUL"):
        wq.sql_input("SELECT '\x00'")


def test_tagged_sql_names_the_request_and_key_only():
    rid = "6f1c3a52-6a3e-4c1e-9b51-1e0f0c2d7a11"
    assert wq.tagged_sql("SELECT 1", rid, 7) == f"/* warehouse-ops {rid} key:7 */ SELECT 1"
    with pytest.raises(ValueError):
        wq.tagged_sql("SELECT 1", "*/ DROP TABLE x; /*", 7)


def test_values_become_exact_json():
    import uuid
    from datetime import datetime, timedelta, timezone

    assert wq._value(Decimal("12345678901234567890.0001")) == "12345678901234567890.0001"
    assert wq._value(memoryview(b"\x00\xff")) == "\\x00ff"
    assert wq._value(datetime(2026, 12, 11, 1, 2, tzinfo=timezone.utc)) == "2026-12-11T01:02:00+00:00"
    assert wq._value(date(2026, 12, 11)) == "2026-12-11"
    assert wq._value(timedelta(days=1)) == "1 day, 0:00:00"
    assert wq._value(uuid.UUID(int=1)) == "00000000-0000-0000-0000-000000000001"
    assert wq._value([Decimal("1.5"), None]) == ["1.5", None]
    assert wq._value({"a": 1}) == {"a": 1}


def test_settings_read_the_query_url_and_refuse_the_ops_url_twice():
    env = {"WAREHOUSE_OPS_DATABASE_URL": "postgresql://ops@h/db"}
    assert Settings.from_env(env).query_database_url == ""
    env["WAREHOUSE_OPS_QUERY_DATABASE_URL"] = "postgresql://query@h/db"
    settings = Settings.from_env(env)
    assert settings.query_database_url == "postgresql://query@h/db"
    assert settings.max_concurrent_queries == 3
    env["WAREHOUSE_OPS_QUERY_DATABASE_URL"] = env["WAREHOUSE_OPS_DATABASE_URL"]
    with pytest.raises(RuntimeError, match="not the same URL"):
        Settings.from_env(env)


def test_the_query_scope_is_given_only_by_name():
    assert "warehouse:query" in SCOPES
    assert "warehouse:query" not in DEFAULT_AGENT_SCOPES
    assert "admin" not in DEFAULT_AGENT_SCOPES


def test_query_login_setup_sql_is_a_limited_reader_with_only_a_verifier():
    password = "plaintext-must-not-appear"
    sql = provision.render_query_setup_sql(_scram_sha256_verifier(password))
    assert password not in sql
    assert sql.startswith("BEGIN;\nSET LOCAL log_statement = 'none';")
    assert f'ALTER ROLE "{QUERY_ROLE}" LOGIN NOSUPERUSER' in sql and "NOBYPASSRLS" in sql
    assert f'GRANT pg_read_all_stats TO "{QUERY_ROLE}";' in sql
    assert f'REVOKE pg_read_all_data FROM "{QUERY_ROLE}";' in sql
    assert f"SET default_transaction_read_only = 'on'" in sql
    assert "REVOKE ALL ON SCHEMA %I" in sql
    # Never the ops login, and never a write role.
    assert OPS_ROLE + '"' not in sql.replace(QUERY_ROLE, "")
    assert "pg_write_all_data" not in sql
    # The ops login's own setup still never grants read access.
    assert "GRANT pg_read_all_data" not in provision.render_setup_sql(_scram_sha256_verifier(password))


def test_provision_query_login_writes_its_own_url_var(tmp_path):
    sql_file, env_file = tmp_path / "setup.sql", tmp_path / "staged.env"
    assert provision.main(["--query-login", "--render-sql-file", str(sql_file),
                           "--write-env-file", str(env_file)]) == 0
    assert oct(env_file.stat().st_mode & 0o777) == "0o600"
    name, url = env_file.read_text().strip().split("=", 1)
    assert name == "WAREHOUSE_OPS_QUERY_DATABASE_URL"
    assert url.startswith(f"postgresql://{QUERY_ROLE}:") and "sslmode=require" in url
    password = url.split(":", 2)[2].split("@", 1)[0]
    assert password not in sql_file.read_text()
    grants_file = tmp_path / "g.sql"
    assert provision.main(["--query-login", "--render-grants-sql-file", str(grants_file)]) == 0
    assert f'REVOKE pg_read_all_data FROM "{QUERY_ROLE}";' in grants_file.read_text()


# The client


def _load_client():
    path = REPO_ROOT / "bin" / "warehouse-ops"
    loader = importlib.machinery.SourceFileLoader("warehouse_ops_cli_query", str(path))
    spec = importlib.util.spec_from_loader("warehouse_ops_cli_query", loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def test_client_cli_builds_query_requests(tmp_path):
    cli = _load_client()
    p = cli.parser()
    assert cli.build_request(p.parse_args(["query", "--sql", "SELECT 1", "--reason", "check"])) == (
        "POST", "/api/ops/warehouse/query",
        {"sql": "SELECT 1", "max_rows": 1000, "timeout_seconds": 30, "reason": "check"}, {},
    )
    sql_file = tmp_path / "q.sql"
    sql_file.write_text("SELECT 2\n")
    _, _, body, _ = cli.build_request(p.parse_args(["query", "--file", str(sql_file), "--max-rows", "5",
                                                    "--timeout", "60", "--ops-run-ref", RUN_REF]))
    assert body == {"sql": "SELECT 2\n", "max_rows": 5, "timeout_seconds": 60, "ops_run_ref": RUN_REF}
    _, _, body, _ = cli.build_request(p.parse_args(["query", "--stdin"]), stdin_text="SELECT 3")
    assert body["sql"] == "SELECT 3"
    with pytest.raises(cli.Usage):
        cli.build_request(p.parse_args(["query", "--sql", "  "]))
    with pytest.raises(SystemExit):
        p.parse_args(["query"])


# End to end on a throwaway Postgres


class Pg:
    def __init__(self, port: int):
        self.port = port

    def url(self, user: str = "postgres", password: str | None = None) -> str:
        auth = f"{user}:{password}" if password else user
        return f"postgresql://{auth}@127.0.0.1:{self.port}/warehouse"

    @property
    def ops_url(self) -> str:
        return self.url(OPS_ROLE, OPS_PASSWORD)

    @property
    def query_url(self) -> str:
        return self.url(QUERY_ROLE, QUERY_PASSWORD)

    def q(self, sql: str, params=None):
        with closing(psycopg2.connect(self.url())) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchall() if cur.description else None


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(
        tmp_path_factory.mktemp("opsquerypg"),
        hba_prepend=[f"host all {OPS_ROLE} 127.0.0.1/32 scram-sha-256",
                     f"host all {QUERY_ROLE} 127.0.0.1/32 scram-sha-256"],
        options="-c password_encryption=scram-sha-256",
    )
    try:
        with closing(psycopg2.connect(server.dsn())) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("CREATE DATABASE warehouse")
        running = Pg(server.port)
        running.q(
            """
            CREATE SCHEMA base_loops;
            CREATE TABLE base_loops.audience (id int PRIMARY KEY, email text, score numeric, raw bytea,
                                              seen date, tags text[], extra jsonb);
            INSERT INTO base_loops.audience
              SELECT g, 'person' || g || '@example.test', g * 1.5, '\\x00ff'::bytea, DATE '2026-12-11',
                     ARRAY['a', 'b'], '{"k": 1}'::jsonb
              FROM generate_series(1, 50) g;
            INSERT INTO base_loops.audience VALUES (1000, %s, NULL, NULL, NULL, NULL, NULL);
            CREATE SCHEMA private;
            CREATE TABLE private.secret_targets (id int, token text);
            ALTER TABLE private.secret_targets ENABLE ROW LEVEL SECURITY;
            INSERT INTO private.secret_targets VALUES (1, 'fake-token-value');
            """,
            (SECRET_EMAIL,),
        )
        running.q(provision.render_setup_sql(_scram_sha256_verifier(OPS_PASSWORD)))
        running.q(provision.render_query_setup_sql(_scram_sha256_verifier(QUERY_PASSWORD)))
        yield running
    finally:
        server.stop()


@pytest.fixture(scope="module")
def keys(pg):
    store = Store(lambda name: psycopg2.connect(pg.ops_url, application_name=name))
    query_key, query_token = store.create_key("query test", ["warehouse:query"], "test")
    _, agent_token = store.create_key("agent test", list(DEFAULT_AGENT_SCOPES), "test")
    return {"query": query_token, "query_id": query_key.id, "agent": agent_token}


def _settings(pg: Pg, **overrides) -> Settings:
    base = dict(database_url=pg.ops_url, query_database_url=pg.query_url, commit="abc1234")
    base.update(overrides)
    return Settings(**base)


@pytest.fixture(scope="module")
def client(pg, keys):
    with TestClient(create_app(_settings(pg))) as c:
        yield c


def h(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def last_audit(pg: Pg) -> dict:
    rows = pg.q(
        f"SELECT outcome, http_status, key_id, ops_run_ref, reason, detail, finished_at IS NOT NULL "
        f"FROM {AUDIT_TABLE} WHERE endpoint = 'warehouse.query' ORDER BY id DESC LIMIT 1"
    )
    return dict(zip(("outcome", "http_status", "key_id", "ops_run_ref", "reason", "detail", "finished"), rows[0]))


def post(client, token: str, **body):
    return client.post("/api/ops/warehouse/query", headers=h(token), json=body)


def test_query_returns_typed_columns_and_exact_values(client, pg, keys):
    resp = post(client, keys["query"], sql=(
        "SELECT id, email, score, raw, seen, tags, extra, id AS id "
        "FROM base_loops.audience WHERE id = 2"
    ), ops_run_ref=RUN_REF, reason="test")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert [c["name"] for c in body["columns"]] == ["id", "email", "score", "raw", "seen", "tags", "extra", "id"]
    assert [c["type"] for c in body["columns"]] == [
        "integer", "text", "numeric", "bytea", "date", "text[]", "jsonb", "integer"]
    assert body["rows"] == [[2, "person2@example.test", "3.0", "\\x00ff", "2026-12-11", ["a", "b"], {"k": 1}, 2]]
    assert body["row_count"] == 1 and body["truncated"] is False and body["truncated_reason"] is None

    row = last_audit(pg)
    assert row["outcome"] == "ok" and row["http_status"] == 200 and row["finished"]
    assert row["key_id"] == keys["query_id"] and row["ops_run_ref"] == RUN_REF and row["reason"] == "test"
    detail = row["detail"]
    assert detail["row_count"] == 1 and detail["column_count"] == 8 and len(detail["sql_sha256"]) == 64
    # Shape only: no SQL text, column name or value.
    text = json.dumps(detail)
    assert "audience" not in text and "email" not in text and "example.test" not in text


def test_empty_result_still_has_columns(client, keys):
    resp = post(client, keys["query"], sql="SELECT id FROM base_loops.audience WHERE false")
    assert resp.status_code == 200
    assert resp.json()["columns"] == [{"name": "id", "type": "integer"}] and resp.json()["rows"] == []


def test_rows_stop_at_max_rows(client, keys):
    resp = post(client, keys["query"], sql="SELECT id FROM base_loops.audience ORDER BY id", max_rows=7)
    body = resp.json()
    assert body["row_count"] == 7 and body["rows"][-1] == [7]
    assert body["truncated"] is True and body["truncated_reason"] == "max_rows"
    resp = post(client, keys["query"], sql="SELECT id FROM base_loops.audience", max_rows=51)
    assert resp.json()["truncated"] is False and resp.json()["row_count"] == 51


def test_rows_stop_at_the_byte_cap(pg):
    def connect():
        return wq.connect(pg.query_url, "test", 30)

    result = wq.run_query(connect, "SELECT repeat('x', 1000) FROM generate_series(1, 100)", max_bytes=5_000)
    assert result["truncated_reason"] == "max_bytes" and 0 < result["row_count"] < 6
    result = wq.run_query(connect, "SELECT id FROM base_loops.audience", max_rows=10_000)
    assert result["row_count"] == 51 and not result["truncated"]


@pytest.mark.parametrize("body, needle", [
    ({"sql": "DELETE FROM base_loops.audience"}, "DELETE"),
    ({"sql": "SELECT 1; SELECT 2"}, "one SQL statement"),
    ({"sql": "SELECT pg_sleep(5)"}, "pg_sleep"),
    ({}, "sql is required"),
    ({"sql": "SELECT 1", "max_rows": 0}, "max_rows"),
    ({"sql": "SELECT 1", "max_rows": 10_001}, "max_rows"),
    ({"sql": "SELECT 1", "timeout_seconds": 111}, "timeout_seconds"),
])
def test_bad_input_is_400_and_audited_as_denied(client, pg, keys, body, needle):
    resp = client.post("/api/ops/warehouse/query", headers=h(keys["query"]), json=body)
    assert resp.status_code == 400 and needle in resp.json()["error"]
    row = last_audit(pg)
    assert row["outcome"] == "denied" and row["http_status"] == 400


def test_a_query_error_is_400_and_the_audit_keeps_no_value(client, pg, keys):
    resp = post(client, keys["query"], sql="SELECT email::int FROM base_loops.audience WHERE id = 1000")
    assert resp.status_code == 400
    assert "22P02" in resp.json()["error"]
    row = last_audit(pg)
    assert row["outcome"] == "error" and row["http_status"] == 400
    assert row["detail"]["sqlstate"] == "22P02" and row["detail"]["error"] == "the query failed"
    assert SECRET_EMAIL not in json.dumps(row["detail"])


def test_a_slow_query_is_cancelled_at_its_timeout(client, pg, keys):
    resp = post(client, keys["query"], sql="SELECT count(*) FROM generate_series(1, 2000000000)",
                timeout_seconds=1)
    assert resp.status_code == 400 and "timeout" in resp.json()["error"]
    assert last_audit(pg)["detail"]["sqlstate"] == "57014"


def test_the_timeout_covers_the_whole_query_not_each_batch(client, pg, keys):
    # Each batch of 500 rows takes well under a second, so only an overall
    # deadline stops it: per-statement timeouts would let all 3000 rows through.
    sql = ("SELECT g, (SELECT count(*) FROM generate_series(1, 20000 + g * 0)) "
           "FROM generate_series(1, 3000) g")
    resp = post(client, keys["query"], sql=sql, max_rows=10_000, timeout_seconds=1)
    assert resp.status_code == 400, resp.text[:300]
    assert "timeout" in resp.json()["error"]
    assert last_audit(pg)["detail"]["sqlstate"] == "57014"


def test_no_statement_runs_once_the_deadline_has_passed(pg):
    started = wq.time.monotonic() - 5
    conn = wq.connect(pg.query_url, "test-deadline", 30)
    try:
        with pytest.raises(wq.QueryError) as raised:
            wq._Deadline(conn, 1, started).arm()
        assert raised.value.sqlstate == "57014"
        wq._Deadline(conn, 30, wq.time.monotonic()).arm()
        with conn.cursor() as cur:
            cur.execute("SHOW statement_timeout")
            shown = cur.fetchone()[0]
        assert shown.endswith("ms") or shown.endswith("s")
    finally:
        conn.rollback()
        conn.close()


def test_missing_tables_and_hidden_rows(client, keys):
    resp = post(client, keys["query"], sql="SELECT * FROM base_loops.nope")
    assert resp.status_code == 400 and "42P01" in resp.json()["error"]
    # private schema is denied at schema level (plus RLS as defense-in-depth).
    resp = post(client, keys["query"], sql="SELECT * FROM private.secret_targets")
    assert resp.status_code == 400 and "42501" in resp.json()["error"]
    # The API keys table too.
    resp = post(client, keys["query"], sql="SELECT token_hash FROM private.ops_api_keys")
    assert resp.status_code == 400 and "42501" in resp.json()["error"]
    # pg_authid and pg_statistic are denied without pg_read_all_data.
    resp = post(client, keys["query"], sql="SELECT count(*) FROM pg_catalog.pg_authid")
    assert resp.status_code == 400 and "42501" in resp.json()["error"]
    resp = post(client, keys["query"], sql="SELECT count(*) FROM pg_catalog.pg_statistic")
    assert resp.status_code == 400 and "42501" in resp.json()["error"]
    # ops is readable for operational queries, as docs.md says.
    resp = post(client, keys["query"], sql=f"SELECT count(*) > 0 FROM {AUDIT_TABLE}")
    assert resp.status_code == 200 and resp.json()["rows"] == [[True]]


def test_needs_the_scope_and_obeys_the_kill_switch(client, pg, keys):
    resp = post(client, keys["agent"], sql="SELECT 1")
    assert resp.status_code == 403 and "warehouse:query" in resp.json()["error"]
    store = Store(lambda name: psycopg2.connect(pg.ops_url, application_name=name))
    store.set_kill_switch(True, "test", "test")
    try:
        assert post(client, keys["query"], sql="SELECT 1").status_code == 503
    finally:
        store.set_kill_switch(False, "test", "test")
    assert post(client, keys["query"], sql="SELECT 1").status_code == 200


def test_503_when_no_query_login_is_set_up(pg, keys):
    with TestClient(create_app(_settings(pg, query_database_url=""))) as c:
        resp = post(c, keys["query"], sql="SELECT 1")
    assert resp.status_code == 503 and "WAREHOUSE_OPS_QUERY_DATABASE_URL" in resp.json()["error"]


@pytest.mark.parametrize("which", ["ops", "superuser"])
def test_refuses_to_run_as_any_login_but_a_limited_reader(pg, keys, which):
    url = pg.ops_url if which == "ops" else pg.url()
    with TestClient(create_app(_settings(pg, query_database_url=url))) as c:
        resp = post(c, keys["query"], sql="SELECT 1")
    assert resp.status_code == 503
    assert QUERY_ROLE in resp.json()["error"]


def test_too_many_at_once_is_429(pg, keys):
    app = create_app(_settings(pg, max_concurrent_queries=1))
    slots = app.state.ops.query_slots
    assert slots.acquire(blocking=False)
    try:
        with TestClient(app) as c:
            resp = post(c, keys["query"], sql="SELECT 1")
        assert resp.status_code == 429
    finally:
        slots.release()


def test_the_query_runs_as_the_query_login_with_the_tag_in_a_read_only_transaction(client, keys):
    resp = post(client, keys["query"], sql=(
        "SELECT current_user, current_setting('transaction_read_only') AS ro, "
        "current_setting('application_name') AS app, "
        "(SELECT statement FROM pg_cursors WHERE name = 'warehouse_ops_query') AS q"
    ))
    assert resp.status_code == 200, resp.text
    user, ro, app_name, sent = resp.json()["rows"][0]
    assert user == QUERY_ROLE and ro == "on"
    assert app_name.startswith("warehouse-ops:warehouse-query:")
    assert sent.startswith('DECLARE "warehouse_ops_query" CURSOR WITHOUT HOLD FOR /* warehouse-ops ')
    assert f"key:{keys['query_id']} */ SELECT current_user" in sent


# Each server-side layer holds with the SQL check switched off.


@pytest.fixture
def unchecked(monkeypatch):
    monkeypatch.setattr(wq, "validate_sql", lambda sql: None)


def _rows(pg: Pg) -> int:
    return pg.q("SELECT count(*) FROM base_loops.audience")[0][0]


@pytest.mark.parametrize("sql", [
    "DELETE FROM base_loops.audience",
    "WITH d AS (DELETE FROM base_loops.audience RETURNING id) SELECT * FROM d",
    "UPDATE base_loops.audience SET score = 0",
    "CREATE TABLE base_loops.made_by_query (a int)",
    "SELECT 1; CREATE TABLE base_loops.made_by_query (a int)",
    "SELECT 1; COMMIT; SET default_transaction_read_only = off; CREATE TEMP TABLE t AS SELECT 1",
    "SELECT 1; COMMIT; SET TRANSACTION READ WRITE; DELETE FROM base_loops.audience",
])
def test_writes_fail_server_side_even_without_the_sql_check(pg, unchecked, sql):
    before = _rows(pg)
    with pytest.raises(Exception):
        wq.run_query(lambda: wq.connect(pg.query_url, "test-unchecked", 30), sql)
    assert _rows(pg) == before
    assert pg.q("SELECT to_regclass('base_loops.made_by_query')")[0][0] is None


# The service's own check of the query login


def test_admin_check_passes_on_the_query_login_and_flags_the_ops_login(pg, monkeypatch, capsys):
    app = create_app(_settings(pg)).state.ops
    assert ops_admin.check_query_login(app) == []
    assert ops_admin.check_query_login(create_app(_settings(pg, query_database_url="")).state.ops) == []
    wrong = create_app(_settings(pg, query_database_url=pg.ops_url)).state.ops
    assert QUERY_ROLE in ops_admin.check_query_login(wrong)[0]
    assert provision.verify_query_login(pg.ops_url)  # the role design check fails first
    monkeypatch.setenv("WAREHOUSE_OPS_DATABASE_URL", pg.ops_url)
    monkeypatch.setenv("WAREHOUSE_OPS_QUERY_DATABASE_URL", pg.query_url)
    assert ops_admin.main(["check"]) == 0
    assert json.loads(capsys.readouterr().out)["ok"] is True


def test_admin_check_flags_a_write_grant_on_the_query_login(pg):
    pg.q(f"GRANT DELETE ON base_loops.audience TO {QUERY_ROLE}; GRANT USAGE ON SCHEMA base_loops TO {QUERY_ROLE}")
    try:
        problems = ops_admin.check_query_login(create_app(_settings(pg)).state.ops)
        assert problems == ["query login: delete from base_loops.audience: was allowed"]
    finally:
        pg.q(f"REVOKE ALL ON base_loops.audience FROM {QUERY_ROLE}; REVOKE ALL ON SCHEMA base_loops FROM {QUERY_ROLE}")


def test_query_disable_sql_turns_only_the_query_login_off(pg):
    pg.q(provision.render_query_disable_sql())
    try:
        with pytest.raises(psycopg2.OperationalError):
            psycopg2.connect(pg.query_url).close()
        psycopg2.connect(pg.ops_url).close()
    finally:
        pg.q(provision.render_query_setup_sql(_scram_sha256_verifier(QUERY_PASSWORD)))
    psycopg2.connect(pg.query_url).close()


def test_concurrent_requests_share_the_slots(pg, keys):
    app = create_app(_settings(pg, max_concurrent_queries=2))
    results = []
    with TestClient(app) as c:
        def one():
            results.append(post(c, keys["query"], sql="SELECT count(*) FROM base_loops.audience").status_code)

        threads = [threading.Thread(target=one) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    assert set(results) <= {200, 429} and 200 in results
