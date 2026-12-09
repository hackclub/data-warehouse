"""Schema-scoped warehouse readers (scripts/provision_warehouse_schema_reader.py).

Everything here is local: a temporary Postgres on loopback with made-up tables and
throwaway passwords, removed afterwards. It mirrors the production layout that
matters: the syncs' login owns the schemas and tables, PUBLIC can use the public
schema and read one view there, and the agents' login reads everything.
"""

from __future__ import annotations

import shutil
import socket
import stat
import subprocess
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest
from psycopg2 import errors

from scripts import provision_warehouse_agent_login as agent_login
from scripts import provision_warehouse_schema_reader as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier

READER = provision.READERS["hcb_growth"]
ROLE = READER.role
PASSWORD = "reader-test-password"
AGENT_PASSWORD = "agent-test-password"
SUPERUSER_PASSWORD = "superuser-test-password"
SYNC_ROLE = "hc_warehouse_dagster"


def _pg_bin(name: str) -> str | None:
    found = shutil.which(name)
    if found:
        return found
    candidates = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"), reverse=True)
    return str(candidates[0]) if candidates else None


class Server:
    def __init__(self, port: int):
        self.port = port

    def url(self, user: str, password: str) -> str:
        return f"postgresql://{user}:{password}@127.0.0.1:{self.port}/warehouse"

    def admin(self):
        conn = psycopg2.connect(self.url("postgres", SUPERUSER_PASSWORD))
        conn.autocommit = True
        return closing(conn)

    def as_sync(self):
        """A superuser session acting as the syncs' login, which owns the tables."""
        conn = psycopg2.connect(self.url("postgres", SUPERUSER_PASSWORD))
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f"SET ROLE {SYNC_ROLE}")
        return closing(conn)

    def agent(self):
        conn = psycopg2.connect(self.url(agent_login.AGENT_ROLE, AGENT_PASSWORD))
        conn.autocommit = True
        return closing(conn)

    def reader(self, password: str = PASSWORD):
        conn = psycopg2.connect(self.url(ROLE, password))
        conn.autocommit = True
        return closing(conn)

    def catalog_failures(self, password: str | None = None) -> list[str]:
        with self.agent() as conn, conn.cursor() as cur:
            return provision.check_catalog(READER, cur, password)

    def apply(self, sql: str) -> None:
        with self.admin() as conn, conn.cursor() as cur:
            cur.execute(sql)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    initdb, pg_ctl = _pg_bin("initdb"), _pg_bin("pg_ctl")
    if not initdb or not pg_ctl:
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    root = tmp_path_factory.mktemp("pg")
    pgdata = root / "pgdata"
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    subprocess.run(
        [initdb, "-D", str(pgdata), "-U", "postgres", "-A", "trust", "--no-instructions"],
        check=True, capture_output=True,
    )
    hba = pgdata / "pg_hba.conf"
    hba.write_text(
        f"host all {ROLE},{agent_login.AGENT_ROLE} 127.0.0.1/32 scram-sha-256\n" + hba.read_text()
    )
    options = f"-F -p {port} -h 127.0.0.1 -k '' -c ssl=off -c password_encryption=scram-sha-256"
    subprocess.run(
        [pg_ctl, "-D", str(pgdata), "-l", str(root / "log"), "-o", options, "-w", "start"],
        check=True, capture_output=True,
    )
    try:
        conn = psycopg2.connect(host="127.0.0.1", port=port, user="postgres", dbname="postgres")
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("CREATE DATABASE warehouse")
            # Prove the setup grants CONNECT itself rather than leaning on PUBLIC.
            cur.execute("REVOKE CONNECT ON DATABASE warehouse FROM PUBLIC")
            # As on prod, where PUBLIC has no TEMP on the warehouse database.
            cur.execute("REVOKE TEMP ON DATABASE warehouse FROM PUBLIC")
            cur.execute(f"CREATE ROLE {SYNC_ROLE} LOGIN")
            cur.execute(f"GRANT CREATE, CONNECT ON DATABASE warehouse TO {SYNC_ROLE}")
        conn.close()
        running = Server(port)
        with running.admin() as conn, conn.cursor() as cur:
            cur.execute(
                agent_login.render_setup_sql(
                    agent_login.LOGINS["agent"], _scram_sha256_verifier(AGENT_PASSWORD)
                )
            )
            cur.execute(f"GRANT CONNECT ON DATABASE warehouse TO {agent_login.AGENT_ROLE}")
            # Like pg_stat_statements on prod: a view every login can read.
            cur.execute("CREATE VIEW public.everyone_reads AS SELECT 1 AS one")
            cur.execute("GRANT SELECT ON public.everyone_reads TO PUBLIC")
        with running.as_sync() as conn, conn.cursor() as cur:
            for schema in ("base_hcb", "marts_hcb", "base_loops"):
                cur.execute(f"CREATE SCHEMA {schema}")
            cur.execute("CREATE TABLE base_hcb.fees (id int, reason text, amount_cents_as_decimal numeric)")
            cur.execute("INSERT INTO base_hcb.fees VALUES (1, 'REVENUE', 100)")
            cur.execute("CREATE VIEW base_hcb.revenue_fees AS SELECT * FROM base_hcb.fees WHERE reason = 'REVENUE'")
            cur.execute("CREATE TABLE marts_hcb.ledger (org_id int, amount_cents bigint)")
            cur.execute("INSERT INTO marts_hcb.ledger VALUES (1, 500)")
            cur.execute("CREATE TABLE base_loops.audience (id int)")
        running.apply(provision.render_setup_sql(READER, _scram_sha256_verifier(PASSWORD)))
        yield running
    finally:
        subprocess.run([pg_ctl, "-D", str(pgdata), "-m", "immediate", "-w", "stop"], capture_output=True)


# Rendered SQL


def test_setup_sql_holds_only_a_verifier_and_no_broad_grant():
    password = "plaintext-must-not-appear"
    sql = provision.render_setup_sql(READER, _scram_sha256_verifier(password))
    assert password not in sql
    assert "SCRAM-SHA-256$" in sql
    assert sql.startswith("BEGIN;\nSET LOCAL log_statement = 'none';") and sql.endswith("COMMIT;\n")
    assert "NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT" in sql
    assert f"CONNECTION LIMIT {READER.connection_limit} " in sql
    for broad in ("pg_read_all_data", "pg_read_all_stats", "pg_signal_backend", "ALL PRIVILEGES"):
        assert broad not in sql
    _assert_grants_both_schemas(sql)
    assert "base_loops" not in sql
    assert "ALTER ROLE \"hcb_growth_reader\" SET default_transaction_read_only = 'on';" in sql
    with pytest.raises(ValueError):
        provision.render_setup_sql(READER, password)


def _assert_grants_both_schemas(sql: str) -> None:
    for schema in ("base_hcb", "marts_hcb"):
        assert f'GRANT USAGE ON SCHEMA "{schema}" TO "hcb_growth_reader";' in sql
        assert f'GRANT SELECT ON ALL TABLES IN SCHEMA "{schema}" TO "hcb_growth_reader";' in sql
        for creator in provision.TABLE_CREATORS:
            assert (
                f'ALTER DEFAULT PRIVILEGES FOR ROLE "{creator}" IN SCHEMA "{schema}" '
                'GRANT SELECT ON TABLES TO "hcb_growth_reader";'
            ) in sql


def test_grants_sql_keeps_the_password_and_drop_sql_undoes_every_grant():
    grants = provision.render_grants_sql(READER)
    assert "PASSWORD" not in grants and "SCRAM" not in grants and "CREATE ROLE" not in grants
    # The only role change is the connection limit: no settings, attributes or password.
    alter_role = [line for line in grants.splitlines() if line.startswith("ALTER ROLE")]
    assert alter_role == [f'ALTER ROLE "hcb_growth_reader" CONNECTION LIMIT {READER.connection_limit};']
    _assert_grants_both_schemas(grants)
    for broad in ("pg_read_all_data", "ALL PRIVILEGES", "base_loops"):
        assert broad not in grants
    assert grants.startswith("BEGIN;\n") and grants.endswith("COMMIT;\n")
    drop = provision.render_drop_sql(READER)
    assert drop.rstrip().endswith('DROP ROLE "hcb_growth_reader";\nCOMMIT;')
    assert drop.count("REVOKE SELECT ON TABLES") == len(provision.TABLE_CREATORS) * len(READER.schemas)
    assert 'REVOKE USAGE ON SCHEMA "marts_hcb"' in drop


def test_hcb_growth_reader_reads_only_the_hcb_schemas():
    assert READER.schemas == ("base_hcb", "marts_hcb")
    # The HCB growth app's 6 warehouse assets, with room for a reconnect.
    assert READER.connection_limit == 8
    assert READER.url_env_var == "HC_WAREHOUSE_URL"
    assert READER.probe_table.startswith("base_hcb.")
    assert "base_loops.audience" in READER.denied_tables
    assert all(t.split(".", 1)[0] not in READER.schemas for t in READER.denied_tables)


def test_verifier_match_uses_the_stored_salt_and_iterations():
    stored = _scram_sha256_verifier("right", iterations=4096)
    assert provision.scram_verifier_matches(stored, "right")
    assert not provision.scram_verifier_matches(stored, "wrong")
    assert not provision.scram_verifier_matches(None, "right")
    assert not provision.scram_verifier_matches("md5abc", "right")


# Live behaviour


def test_reads_hcb_including_tables_created_after_the_role(server):
    with server.as_sync() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE base_hcb.receipts (id int)")
        cur.execute("INSERT INTO base_hcb.receipts VALUES (9)")
    with server.reader() as conn, conn.cursor() as cur:
        cur.execute("SELECT reason FROM base_hcb.fees")
        assert cur.fetchone() == ("REVENUE",)
        cur.execute("SELECT count(*) FROM base_hcb.revenue_fees")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT id FROM base_hcb.receipts")
        assert cur.fetchone() == (9,)


def test_reads_public_hcb_analytics_including_tables_created_after_the_role(server):
    with server.as_sync() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE marts_hcb.orgs (event_id int)")
        cur.execute("INSERT INTO marts_hcb.orgs VALUES (7)")
    with server.reader() as conn, conn.cursor() as cur:
        cur.execute("SELECT amount_cents FROM marts_hcb.ledger")
        assert cur.fetchone() == (500,)
        cur.execute("SELECT event_id FROM marts_hcb.orgs")
        assert cur.fetchone() == (7,)


def test_settings_apply_at_login(server):
    with server.reader() as conn, conn.cursor() as cur:
        for name, value in provision.ROLE_SETTINGS.items():
            cur.execute(f"SHOW {name}")
            shown = cur.fetchone()[0]
            assert shown.replace(" ", "").lower() == value.lower(), name


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM base_loops.audience",
    ],
)
def test_other_schemas_are_refused(server, sql):
    with server.reader() as conn, conn.cursor() as cur:
        with pytest.raises(errors.InsufficientPrivilege):
            cur.execute(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE base_hcb.fees SET id = id",
        "INSERT INTO base_hcb.fees VALUES (2, 'MANUAL', 1)",
        "TRUNCATE base_hcb.fees",
        "CREATE TABLE base_hcb.reader_made (i int)",
        "UPDATE marts_hcb.ledger SET org_id = org_id",
        "DELETE FROM marts_hcb.ledger",
        "TRUNCATE marts_hcb.ledger",
        "CREATE TABLE marts_hcb.reader_made (i int)",
        "CREATE TEMP TABLE reader_temp (i int)",
        "CREATE SCHEMA reader_schema",
    ],
)
def test_writes_are_refused_even_after_turning_off_read_only(server, sql):
    with server.reader() as conn, conn.cursor() as cur:
        cur.execute("SET default_transaction_read_only = off")
        with pytest.raises(errors.InsufficientPrivilege):
            cur.execute(sql)


def test_catalog_check_passes_and_matches_the_password(server):
    assert server.catalog_failures(PASSWORD) == []
    assert server.catalog_failures("not-the-password") == [
        "the staged password does not match the server's verifier"
    ]


def test_verify_login_passes_and_names_each_check(server):
    failures, passes = provision.verify_login(READER, server.url(ROLE, PASSWORD))
    assert failures == []
    joined = "\n".join(passes)
    assert "SELECT on base_hcb.fees succeeded" in joined
    assert "SELECT on base_loops.audience: permission denied" in joined
    assert "UPDATE on base_hcb.fees: permission denied" in joined
    assert "CREATE TEMP TABLE: permission denied" in joined
    assert "refused as read-only" in joined
    assert PASSWORD not in joined


@pytest.mark.parametrize(
    "grant, revoke, expected",
    [
        (
            f"GRANT SELECT ON base_loops.audience TO {ROLE}",
            f"REVOKE SELECT ON base_loops.audience FROM {ROLE}",
            "has table or column grants in schemas ['base_loops']",
        ),
        (
            f"GRANT SELECT (id) ON base_loops.audience TO {ROLE}",
            f"REVOKE SELECT (id) ON base_loops.audience FROM {ROLE}",
            "has table or column grants in schemas ['base_loops']",
        ),
        (
            f"GRANT INSERT ON marts_hcb.ledger TO {ROLE}",
            f"REVOKE INSERT ON marts_hcb.ledger FROM {ROLE}",
            "holds INSERT on marts_hcb.ledger",
        ),
        (
            f"ALTER ROLE {ROLE} CONNECTION LIMIT 5",
            f"ALTER ROLE {ROLE} CONNECTION LIMIT {READER.connection_limit}",
            f"connection limit is 5, not {READER.connection_limit}",
        ),
        (
            f"GRANT USAGE ON SCHEMA base_loops TO {ROLE}",
            f"REVOKE USAGE ON SCHEMA base_loops FROM {ROLE}",
            "has USAGE on schema base_loops, outside its schemas",
        ),
        (
            f"GRANT UPDATE ON base_hcb.fees TO {ROLE}",
            f"REVOKE UPDATE ON base_hcb.fees FROM {ROLE}",
            "holds UPDATE on base_hcb.fees",
        ),
        (
            f"GRANT TEMP ON DATABASE warehouse TO {ROLE}",
            f"REVOKE TEMP ON DATABASE warehouse FROM {ROLE}",
            "can create TEMP tables",
        ),
        (
            f"GRANT pg_read_all_data TO {ROLE}",
            f"REVOKE pg_read_all_data FROM {ROLE}",
            "role memberships are",
        ),
        (
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {SYNC_ROLE} IN SCHEMA base_loops GRANT SELECT ON TABLES TO {ROLE}",
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {SYNC_ROLE} IN SCHEMA base_loops REVOKE SELECT ON TABLES FROM {ROLE}",
            "unexpected default privilege",
        ),
        (
            f"ALTER ROLE {ROLE} SET default_transaction_read_only = off",
            f"ALTER ROLE {ROLE} SET default_transaction_read_only = on",
            "role settings are",
        ),
    ],
)
def test_catalog_check_catches_drift(server, grant, revoke, expected):
    server.apply(grant)
    try:
        failures = server.catalog_failures()
        assert any(expected in f for f in failures), failures
    finally:
        server.apply(revoke)
    assert server.catalog_failures() == []


def test_verify_login_fails_when_another_schema_is_readable(server):
    server.apply(f"GRANT USAGE ON SCHEMA base_loops TO {ROLE}; GRANT SELECT ON base_loops.audience TO {ROLE}")
    try:
        failures, _ = provision.verify_login(READER, server.url(ROLE, PASSWORD))
        assert "SELECT on base_loops.audience: was allowed" in failures
    finally:
        server.apply(f"REVOKE SELECT ON base_loops.audience FROM {ROLE}; REVOKE USAGE ON SCHEMA base_loops FROM {ROLE}")


def test_grants_refresh_covers_a_table_from_another_creator(server):
    server.apply("CREATE ROLE someone_else; GRANT USAGE, CREATE ON SCHEMA base_hcb TO someone_else")
    server.apply("SET ROLE someone_else; CREATE TABLE base_hcb.by_someone_else (i int); RESET ROLE")
    try:
        assert "cannot SELECT base_hcb.by_someone_else" in server.catalog_failures()
        server.apply(provision.render_grants_sql(READER))
        assert server.catalog_failures(PASSWORD) == []
    finally:
        server.apply(
            "DROP TABLE base_hcb.by_someone_else; REVOKE USAGE, CREATE ON SCHEMA base_hcb FROM someone_else; "
            "DROP ROLE someone_else"
        )


def test_grants_sql_brings_the_hcb_only_role_up_to_date_and_keeps_its_password(server):
    """Production before this change: schema base_hcb only, connection limit 5."""
    old = provision.SchemaReader(
        role=ROLE, schemas=("base_hcb",), connection_limit=5, url_env_var=READER.url_env_var,
        probe_table=READER.probe_table, denied_tables=("marts_hcb.ledger", "base_loops.audience"),
    )
    revoke = provision.render_drop_sql(READER).split("DO $$ BEGIN")[0]
    revoke = "\n".join(line for line in revoke.splitlines() if "marts_hcb" in line)
    server.apply(f"BEGIN;\n{revoke}\nALTER ROLE {ROLE} CONNECTION LIMIT 5;\nCOMMIT;")
    try:
        with server.agent() as conn, conn.cursor() as cur:
            assert provision.check_catalog(old, cur, PASSWORD) == []
        failures = server.catalog_failures(PASSWORD)
        assert f"connection limit is 5, not {READER.connection_limit}" in failures
        assert "no USAGE on schema marts_hcb" in failures
        with server.reader() as conn, conn.cursor() as cur:
            with pytest.raises(errors.InsufficientPrivilege):
                cur.execute("SELECT * FROM marts_hcb.ledger")
        server.apply(provision.render_grants_sql(READER))
        assert server.catalog_failures(PASSWORD) == []
        # The same password still logs in, and now reads the dbt schema.
        with server.reader(PASSWORD) as conn, conn.cursor() as cur:
            cur.execute("SELECT amount_cents FROM marts_hcb.ledger")
            assert cur.fetchone() == (500,)
            with pytest.raises(errors.InsufficientPrivilege):
                cur.execute("SELECT * FROM base_loops.audience")
    finally:
        server.apply(provision.render_grants_sql(READER))
    assert server.catalog_failures(PASSWORD) == []


def test_grants_sql_refuses_a_missing_role(server):
    missing = provision.SchemaReader(
        role="no_such_reader", schemas=("base_hcb",), connection_limit=1, url_env_var="X",
        probe_table="base_hcb.fees", denied_tables=(),
    )
    with pytest.raises(psycopg2.errors.RaiseException):
        server.apply(provision.render_grants_sql(missing))


def test_setup_refuses_a_role_with_a_membership(server):
    server.apply(f"GRANT pg_read_all_data TO {ROLE}")
    try:
        with pytest.raises(psycopg2.errors.RaiseException):
            server.apply(provision.render_setup_sql(READER, _scram_sha256_verifier("new-one")))
    finally:
        server.apply(f"REVOKE pg_read_all_data FROM {ROLE}")
    # The failed transaction changed nothing, so the old password still works.
    assert server.catalog_failures(PASSWORD) == []


def test_running_setup_again_rotates_the_password_and_keeps_grants(server):
    server.apply(provision.render_setup_sql(READER, _scram_sha256_verifier("rotated-password")))
    try:
        with pytest.raises(psycopg2.OperationalError):
            server.reader(PASSWORD)
        assert server.catalog_failures("rotated-password") == []
    finally:
        server.apply(provision.render_setup_sql(READER, _scram_sha256_verifier(PASSWORD)))
    assert server.catalog_failures(PASSWORD) == []


def test_drop_sql_removes_the_role_and_setup_brings_it_back(server):
    server.apply(provision.render_drop_sql(READER))
    try:
        assert server.catalog_failures() == [f"role {ROLE} does not exist"]
        with server.agent() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM pg_default_acl d, aclexplode(d.defaclacl) a "
                "WHERE pg_get_userbyid(a.grantee) = %s",
                (ROLE,),
            )
            assert cur.fetchone() == (0,)
    finally:
        server.apply(provision.render_setup_sql(READER, _scram_sha256_verifier(PASSWORD)))
    assert server.catalog_failures(PASSWORD) == []


# Command line


def test_main_renders_private_files_with_no_password_in_the_sql(server, tmp_path, capsys):
    agent_env = tmp_path / "agent.env"
    agent_env.write_text(
        f"WAREHOUSE_COOLIFY_URL={server.url(agent_login.AGENT_ROLE, AGENT_PASSWORD)}?sslmode=disable\n"
    )
    sql_file, staged = tmp_path / "setup.sql", tmp_path / "staged.env"
    staged.write_text("OTHER=kept\n")
    assert provision.main([
        "--reader", "hcb_growth", "--env-file", str(agent_env),
        "--render-sql-file", str(sql_file), "--write-env-file", str(staged),
    ]) == 0
    for path in (sql_file, staged):
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    env = staged.read_text()
    assert "OTHER=kept" in env
    url = provision._env_value(staged, "HC_WAREHOUSE_URL")
    assert url.startswith(f"postgresql://{ROLE}:")
    assert url.endswith(f"@127.0.0.1:{server.port}/warehouse?sslmode=disable")
    password = provision._password_from_url(url)
    assert len(password) >= 40
    assert password not in sql_file.read_text()
    assert password not in capsys.readouterr().out

    server.apply(sql_file.read_text())
    try:
        assert provision.main([
            "--reader", "hcb_growth", "--env-file", str(agent_env),
            "--reader-env-file", str(staged), "--check-catalog", "--verify",
        ]) == 0
        out = capsys.readouterr()
        assert "catalog check passed" in out.out and "the staged password matches" in out.out
        assert "every login check passed" in out.out
        assert password not in out.out + out.err
    finally:
        server.apply(provision.render_setup_sql(READER, _scram_sha256_verifier(PASSWORD)))


def test_main_check_fails_with_exit_1_and_no_secret(server, tmp_path, capsys):
    agent_env = tmp_path / "agent.env"
    agent_env.write_text(f"WAREHOUSE_COOLIFY_URL={server.url(agent_login.AGENT_ROLE, AGENT_PASSWORD)}\n")
    staged = tmp_path / "staged.env"
    staged.write_text(f"HC_WAREHOUSE_URL={server.url(ROLE, 'stale-password')}\n")
    assert provision.main([
        "--reader", "hcb_growth", "--env-file", str(agent_env),
        "--reader-env-file", str(staged), "--check-catalog",
    ]) == 1
    out = capsys.readouterr()
    assert "does not match" in out.err
    assert "stale-password" not in out.out + out.err


def test_with_server_changes_only_host_and_port():
    url = "postgres://hcb_growth_reader:p%40ss@agents.example:6542/postgres?sslmode=require&channel_binding=require"
    assert provision.with_server(url, "relay.example:6543") == (
        "postgres://hcb_growth_reader:p%40ss@relay.example:6543/postgres?sslmode=require&channel_binding=require"
    )
    assert provision.with_server("postgres://h/db", "127.0.0.1:15432") == "postgres://127.0.0.1:15432/db"
    for bad in ("relay.example", "relay.example:", ":6543", "relay:99999", "u@relay:1", "relay:port"):
        with pytest.raises(ValueError):
            provision.with_server(url, bad)


def test_main_server_sets_the_apps_host_and_connect_via_reaches_it_another_way(server, tmp_path, capsys):
    agent_env = tmp_path / "agent.env"
    agent_env.write_text(f"WAREHOUSE_COOLIFY_URL={server.url(agent_login.AGENT_ROLE, AGENT_PASSWORD)}\n")
    sql_file, staged = tmp_path / "setup.sql", tmp_path / "staged.env"
    assert provision.main([
        "--reader", "hcb_growth", "--env-file", str(agent_env), "--server", "app-relay.invalid:6543",
        "--render-sql-file", str(sql_file), "--write-env-file", str(staged),
    ]) == 0
    url = provision._env_value(staged, "HC_WAREHOUSE_URL")
    assert url.startswith(f"postgresql://{ROLE}:")
    assert url.endswith("@app-relay.invalid:6543/warehouse")
    server.apply(sql_file.read_text())
    try:
        capsys.readouterr()
        # The app's host does not resolve here; the same login through another route does.
        assert provision.main([
            "--reader", "hcb_growth", "--reader-env-file", str(staged), "--verify",
            "--connect-via", f"127.0.0.1:{server.port}",
        ]) == 0
        out = capsys.readouterr()
        assert f"PASS: connected via 127.0.0.1:{server.port}, not the URL's own host" in out.out
        assert "every login check passed" in out.out
        assert provision._password_from_url(url) not in out.out + out.err
    finally:
        server.apply(provision.render_setup_sql(READER, _scram_sha256_verifier(PASSWORD)))


def test_verify_reports_a_refused_login_without_a_traceback_or_the_password(server, tmp_path, capsys):
    staged = tmp_path / "staged.env"
    staged.write_text(f"HC_WAREHOUSE_URL={server.url(ROLE, 'wrong-password-value')}\n")
    assert provision.main(["--reader", "hcb_growth", "--reader-env-file", str(staged), "--verify"]) == 1
    out = capsys.readouterr()
    assert "FAIL: could not log in (OperationalError)" in out.err
    assert "PASS" not in out.out
    assert "wrong-password-value" not in out.out + out.err


def test_connect_via_a_refused_port_prints_no_pass_line(server, tmp_path, capsys):
    staged = tmp_path / "staged.env"
    staged.write_text(f"HC_WAREHOUSE_URL={server.url(ROLE, PASSWORD)}\n")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        refused_port = probe.getsockname()[1]
    # Closed again, so nothing listens there.
    assert provision.main([
        "--reader", "hcb_growth", "--reader-env-file", str(staged), "--verify",
        "--connect-via", f"127.0.0.1:{refused_port}",
    ]) == 1
    out = capsys.readouterr()
    assert "PASS" not in out.out
    assert "connected via" not in out.out + out.err
    assert "FAIL: could not log in (OperationalError)" in out.err
    assert PASSWORD not in out.out + out.err


@pytest.mark.parametrize(
    "args",
    [
        ["--reader", "hcb_growth"],
        ["--reader", "hcb_growth", "--render-sql-file", "x.sql"],
        ["--reader", "hcb_growth", "--render-sql-file", "x.sql", "--write-env-file", "x.env"],
        ["--reader", "hcb_growth", "--check-catalog"],
        ["--reader", "hcb_growth", "--verify"],
        ["--reader", "nobody", "--verify"],
        ["--reader", "hcb_growth", "--render-drop-sql-file", "x.sql", "--server", "h:1"],
        ["--reader", "hcb_growth", "--render-drop-sql-file", "x.sql", "--connect-via", "h:1"],
        ["--reader", "hcb_growth", "--reader-env-file", "x.env", "--verify", "--connect-via", "h"],
        ["--reader", "hcb_growth", "--env-file", "a.env", "--render-sql-file", "x.sql",
         "--write-env-file", "x.env", "--server", "h:port"],
    ],
)
def test_main_rejects_incomplete_arguments(args):
    with pytest.raises(SystemExit) as exit_info:
        provision.main(args)
    assert exit_info.value.code == 2
