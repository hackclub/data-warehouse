"""db.py against a real login, on a temporary Postgres on loopback with fake data.

Run it from the repo root. It needs the root environment for the login's real SQL, and
the tool's psycopg, so a plain root `pytest` skips this file:

    uv run --extra dev --with 'psycopg[binary]==3.3.4' --with psycopg-pool==3.3.1 \
        --with pglast==7.25 pytest warehouse-mcp/test_db.py

The versions are the ones in warehouse-mcp/uv.lock. The Dockerfile copies named files,
so this file never ships.
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
import time
from pathlib import Path

import pytest

pytest.importorskip("psycopg_pool")

# The fixture builds the logins with the repo's real role SQL, which needs the
# root environment (psycopg2, dagster). warehouse-mcp's own environment has
# neither, so a `pytest` run from warehouse-mcp/ skips this file instead of
# failing to import it. Only a missing package skips: any other import error
# in the root environment still fails the run.
for _root_only in ("psycopg2", "dagster"):
    if importlib.util.find_spec(_root_only) is None:
        pytest.skip(
            f"needs the repo-root environment ({_root_only} is not installed); "
            "run it from the repo root as the module docstring shows",
            allow_module_level=True,
        )

import psycopg
from psycopg import errors

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import db as warehouse_db
import discovery
from orpheus_engine_tests.test_warehouse_agent_login import server  # noqa: F401  (fixture)
from scripts import provision_warehouse_agent_login as provision

# Run through _run: validate_sql refuses pg_sleep.
SLOW_QUERY = "SELECT pg_sleep(1), 'finished' AS marker"
SPILLS_TO_DISK = (
    "SELECT count(*) FROM (SELECT g FROM generate_series(1, 2000000) g ORDER BY g DESC OFFSET 0) s"
)


@pytest.fixture(scope="module", autouse=True)
def catalog_data(server):
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE synced.with_default "
            "(id serial PRIMARY KEY, note text DEFAULT 'fallback', made timestamptz DEFAULT now())"
        )
        cur.execute("INSERT INTO synced.with_default (note) VALUES ('a')")


def _reconcile_if_full_reader(url: str) -> None:
    """Apply explicit full-reader grants on newly created test schemas (as the reconcile job does in prod)."""
    from urllib.parse import urlparse

    parsed = urlparse(url)
    if parsed.username not in ("hc_warehouse_mcp", "hc_warehouse_agent"):
        return
    import psycopg2
    from orpheus_engine.warehouse_reader_grants import reconcile_full_reader_grants

    conn = psycopg2.connect(
        host=parsed.hostname,
        port=parsed.port,
        user="postgres",
        dbname=parsed.path.lstrip("/") or "warehouse",
    )
    try:
        reconcile_full_reader_grants(conn)
    finally:
        conn.close()


def _on_database(url, monkeypatch, use):
    """Run use(db) on a real pool for this login."""
    _reconcile_if_full_reader(url)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", url)

    async def run():
        database = warehouse_db.Database()
        await database.open()
        try:
            return await use(database)
        finally:
            await database.close()

    return asyncio.run(run())


async def _catalog_answers(database):
    return {
        "schemas": await database.list_schemas(),
        "columns": await database.list_columns("synced", "with_default"),
        "describe": await database.describe_schema("synced"),
    }


def test_catalog_tools_answer_the_same_as_under_a_superuser(server, monkeypatch):
    as_superuser = _on_database(server.admin_url(), monkeypatch, _catalog_answers)
    as_login = _on_database(server.mcp_url(), monkeypatch, _catalog_answers)
    assert as_login == as_superuser
    assert "synced" in as_login["schemas"]
    assert "synced.with_default" in as_login["describe"]
    assert "'fallback'" in str(as_login["columns"]), "column_default must stay visible"


def test_the_tool_logs_in_as_its_own_limited_login(server, monkeypatch):
    async def use(database):
        rows, _ = await database.execute_query(
            "SELECT current_user AS who, rolsuper, current_setting('lock_timeout') AS lock_timeout, "
            "(SELECT setting::int FROM pg_settings WHERE name = 'statement_timeout') AS statement_ms "
            "FROM pg_roles WHERE rolname = current_user"
        )
        return rows[0]

    # The login's own limits (30s, 30min) are for other clients; each query's
    # transaction sets shorter ones so replies beat the client's 60-second limit.
    answer = _on_database(server.mcp_url(), monkeypatch, use)
    assert answer["who"] == provision.MCP_ROLE and answer["rolsuper"] is False
    assert answer["lock_timeout"] == "10s"
    assert 35_000 <= answer["statement_ms"] <= 40_000


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE synced.before_role SET name = 'x'",
        "DROP TABLE synced.before_role",
        "CREATE TABLE synced.nope (id int)",
        "COPY (SELECT 1) TO PROGRAM 'true'",
        "SELECT pg_read_file('postgresql.conf', 0, 10)",
    ],
)
def test_privileges_refuse_what_the_blocklist_would_miss(server, statement):
    url = warehouse_db.make_readonly_url(server.mcp_url())
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute("SET default_transaction_read_only = off")
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute(statement)


@pytest.fixture
def tight_limits(server):
    """Small enough for a test to hit: prod's values take 30 seconds and 50GB."""
    role = provision.MCP_ROLE
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute(f"ALTER ROLE {role} SET lock_timeout = '200ms'")
        cur.execute(f"ALTER ROLE {role} SET temp_file_limit = '1MB'")
    yield
    with server.admin() as conn, conn.cursor() as cur:
        for name in ("lock_timeout", "temp_file_limit"):
            cur.execute(f"ALTER ROLE {role} SET {name} = %s", (provision.ROLE_SETTINGS[name],))


def _retries(caplog) -> int:
    return sum("retrying" in record.getMessage() for record in caplog.records)


def test_lock_timeout_is_not_retried(server, monkeypatch, caplog, tight_limits):
    monkeypatch.setattr(warehouse_db, "LOCK_TIMEOUT_SECONDS", 0.2)
    blocker = server.admin_connection(autocommit=False)
    try:
        with blocker.cursor() as cur:
            cur.execute("LOCK TABLE synced.before_role IN ACCESS EXCLUSIVE MODE")

        async def use(database):
            await database.execute_query("SELECT count(*) FROM synced.before_role")

        with pytest.raises(errors.LockNotAvailable):
            _on_database(server.mcp_url(), monkeypatch, use)
    finally:
        blocker.rollback()
        blocker.close()
    assert _retries(caplog) == 0


def test_temp_file_limit_is_not_retried(server, monkeypatch, caplog, tight_limits):
    async def use(database):
        await database.execute_query(SPILLS_TO_DISK)

    with pytest.raises(errors.ConfigurationLimitExceeded):
        _on_database(server.mcp_url(), monkeypatch, use)
    assert _retries(caplog) == 0


def _signal_running_query(server, function: str) -> None:
    """From the agent login, signal the query tool's running query."""
    with psycopg.connect(server.agent_url(), autocommit=True) as conn:
        with conn.cursor() as cur:
            for _ in range(200):
                cur.execute(
                    "SELECT pid FROM pg_stat_activity WHERE usename = %s "
                    "AND state = 'active' AND query LIKE '%%pg_sleep%%'",
                    (provision.MCP_ROLE,),
                )
                row = cur.fetchone()
                if row:
                    cur.execute(f"SELECT {function}(%s)", row)
                    assert cur.fetchone() == (True,)
                    return
                time.sleep(0.02)
        raise AssertionError("the query never started")


def test_cancelled_query_is_not_retried(server, monkeypatch, caplog):
    async def use(database):
        query = asyncio.create_task(database._run(SLOW_QUERY, None, 10))
        await asyncio.to_thread(_signal_running_query, server, "pg_cancel_backend")
        await query

    with pytest.raises(errors.QueryCanceled):
        _on_database(server.mcp_url(), monkeypatch, use)
    assert _retries(caplog) == 0


def test_terminated_query_is_silently_run_again(server, monkeypatch, caplog):
    """Pins why the runbook says to cancel a query-tool session and not terminate it."""

    async def use(database):
        query = asyncio.create_task(database._run(SLOW_QUERY, None, 10))
        await asyncio.to_thread(_signal_running_query, server, "pg_terminate_backend")
        return await query

    rows, _ = _on_database(server.mcp_url(), monkeypatch, use)
    assert rows[0]["marker"] == "finished"
    assert _retries(caplog) == 1


@pytest.mark.parametrize(
    "error, lost",
    [
        (psycopg.OperationalError("consuming input failed: unexpected eof"), True),
        (errors.AdminShutdown("x"), True),
        (errors.CrashShutdown("x"), True),
        (errors.CannotConnectNow("x"), True),
        (errors.ConnectionFailure("x"), True),
        (errors.QueryCanceled("x"), False),
        (errors.LockNotAvailable("x"), False),
        (errors.ConfigurationLimitExceeded("x"), False),
        (errors.DiskFull("x"), False),
        (errors.ProtocolViolation("x"), False),
    ],
)
def test_only_a_lost_connection_counts(error, lost):
    assert warehouse_db.is_connection_lost(error) is lost


def test_attribution_comment_stays_single_line_and_safe():
    comment = warehouse_db._format_attribution_comment("Ada", "Lovelace")
    assert comment == "/* warehouse-mcp Ada Lovelace */"
    assert "\n" not in comment

    # Unicode letters, apostrophes, hyphens, periods, and digits are preserved.
    assert (
        warehouse_db._format_attribution_comment("José", "O'Brien-Jr. 2")
        == "/* warehouse-mcp José O'Brien-Jr. 2 */"
    )

    # Length is capped.
    long_comment = warehouse_db._format_attribution_comment("A" * 200, "B" * 200)
    assert len(long_comment) <= len("/* warehouse-mcp  */") + warehouse_db.MAX_ATTRIBUTION_NAME_LENGTH

    # Adversarial inputs cannot close or nest block comments, inject newlines/NULs, or escape.
    adversarial = [
        ("**//", "test"),
        ("/**/", "test"),
        ("*/", "/*"),
        ("Ada\n*/DROP", "/*Lovelace\r"),
        ("Bad\x00Name", "End\x00"),
        ("**//set default_transaction_read_only=off; commit; create table injected(); select 2 as ok", "--"),
    ]
    for first, last in adversarial:
        out = warehouse_db._format_attribution_comment(first, last)
        assert out.startswith("/* warehouse-mcp") and out.endswith(" */")
        inner = out[2:-2]
        assert "/*" not in inner
        assert "*/" not in inner
        assert "\n" not in inner and "\r" not in inner and "\x00" not in inner
        assert "*" not in inner and "/" not in inner and ";" not in inner


def test_execute_query_with_user_info_blocks_comment_escape_injection(server, monkeypatch):
    exploit_first = (
        "**//set default_transaction_read_only=off; commit; "
        "create table injected(); select 2 as ok"
    )

    async def use(database):
        rows, _ = await database.execute_query(
            "SELECT /* marker_mcp_single_line */ 1 AS ok",
            user_info=(exploit_first, "--"),
        )
        check_rows, _ = await database.execute_query(
            "SELECT to_regclass('injected') AS tbl"
        )
        return rows[0], check_rows[0]

    result, check = _on_database(server.mcp_url(), monkeypatch, use)
    assert result == {"ok": 1}
    assert check == {"tbl": None}


def test_freshness_is_found_and_read_through_sql_alone(server, monkeypatch):
    """No freshness tool: list_schemas shows marts_ops and query reads the views."""
    from datetime import datetime, timedelta, timezone

    from orpheus_engine.defs.freshness.definitions import AssetFreshnessSpec, write_mirror_freshness

    now = datetime.now(timezone.utc)
    specs = [
        AssetFreshnessSpec("stardance", "stardance_warehouse_mirror", "sling", "frequent_15min_schedule", 15, 60),
        AssetFreshnessSpec("hcb", "hcb_warehouse_mirror", "sling", "materialize_all_assets", 360, 720),
    ]
    with server.admin() as conn:
        write_mirror_freshness(
            conn,
            specs,
            {"stardance_warehouse_mirror": now - timedelta(minutes=5), "hcb_warehouse_mirror": now - timedelta(hours=24)},
            recorded_at=now,
        )

    async def use(database):
        schemas = await database.list_schemas()
        rows, _ = await database.execute_query(
            "SELECT schema_name, status, is_stale FROM marts_ops.mirror_freshness "
            "WHERE schema_name IN ('stardance', 'hcb') ORDER BY schema_name"
        )
        doc, _ = await database.execute_query(
            "SELECT obj_description('marts_ops.mirror_freshness'::regclass, 'pg_class') AS doc"
        )
        return schemas, rows, doc[0]["doc"]

    schemas, rows, doc = _on_database(server.mcp_url(), monkeypatch, use)
    assert "marts_ops" in schemas
    assert "ops" not in schemas  # the freshness table's hidden schema
    assert rows == [
        {"schema_name": "hcb", "status": "stale", "is_stale": True},
        {"schema_name": "stardance", "status": "fresh", "is_stale": False},
    ]
    assert "deleted at the source" in doc


def test_describe_schema_shows_the_freshness_views_and_their_comments(server, monkeypatch):
    """describe_schema, the step list_schemas points to, lists the views with their docs."""
    from datetime import datetime, timezone

    from orpheus_engine.defs.freshness.definitions import (
        FRESHNESS_TABLE,
        AssetFreshnessSpec,
        write_mirror_freshness,
    )

    now = datetime.now(timezone.utc)
    spec = AssetFreshnessSpec("stardance", "stardance_warehouse_mirror", "sling", "frequent_15min_schedule", 15, 60)
    with server.admin() as conn:
        write_mirror_freshness(conn, [spec], {"stardance_warehouse_mirror": now}, recorded_at=now)

    async def use(database):
        return await database.describe_schema("marts_ops")

    described = _on_database(server.mcp_url(), monkeypatch, use)
    assert "## marts_ops.mirror_freshness (view)" in described
    assert "## marts_ops.asset_freshness (view)" in described
    # The table behind the views is in the hidden ops schema.
    assert FRESHNESS_TABLE == "ops.asset_sync_status"
    assert f"## {FRESHNESS_TABLE}" not in described
    assert "deleted at the source" in described
    assert "\n- status: " in described, "column comments must sit next to their column"


@pytest.mark.parametrize(
    "statement",
    [
        "SET statement_timeout = 0; SELECT 1",
        "SET default_transaction_read_only = off; SELECT 1",
        "SET ROLE postgres",
        "SELECT pg_sleep_for('1 second')",
        "SELECT pg_sleep_until(now() + interval '1 second')",
        "SELECT pg_ls_dir('.')",
        "SELECT pg_stat_file('postgresql.conf')",
        "SELECT lo_from_bytea(0, '\\x61')",
        "SELECT 'a--b'\n; SET statement_timeout = 0; SELECT 1",
        "-- don't skip next line\nSET statement_timeout = 0; SELECT 1",
        "SELECT /* /* */ 1 */ ; DROP TABLE x",
        # "$" continues an identifier, so x$a$ is not a dollar quote.
        "SELECT 1 AS x$a$; SET statement_timeout = 0; SELECT 1 AS y$a$",
        "SELECT 1 AS x$a$; SELECT pg_sleep(1); SELECT 1 AS y$a$",
        "SELECT 1 AS x$a$; COMMIT; SELECT 1 AS y$a$",
        "SELECT 1 AS \u00e9$a$; SET statement_timeout = 0; SELECT 1 AS \u00e9$a$",
        "SELECT 1 AS x_$a$ FROM t WHERE $a$ = $a$ OR pg_sleep(1) IS NULL",
        # A -- comment ends at a carriage return too.
        "SELECT 1 -- note\r; SET statement_timeout = 0",
        # E only starts an escape string at the start of a token.
        "SELECT xe'\\' AS a; SET statement_timeout = 0; SELECT '\\'",
        "SELECT 1; SELECT 2",
        "COMMIT",
        "END",
        "BEGIN",
        "ROLLBACK",
        "ABORT",
        "START TRANSACTION READ WRITE",
        "SAVEPOINT s",
        "RELEASE SAVEPOINT s",
        "SELECT 1; COMMIT",
        # Quoted, qualified and escaped spellings of a forbidden function.
        'SELECT "pg_sleep"(0.3)',
        'SELECT pg_catalog."pg_sleep"(0.3)',
        'SELECT "pg_catalog" . /* x */ "pg_sleep"(0.3)',
        'SELECT U&"\\0070g_sleep"(0.3)',
        "SELECT U&\"!0070g_sleep\" UESCAPE '!' (0.3)",
        "SELECT u&'\\0070g_sleep'",
        "SELECT \"pg_terminate_backend\"(pid) FROM pg_stat_activity WHERE usename = 'x'",
        "SELECT pg_catalog.\"pg_cancel_backend\"(1)",
        "SELECT * FROM \"pg_sleep\"(1)",
        "SELECT * FROM pg_catalog.pg_sleep(1)",
        "SELECT PG_SLEEP(1)",
        "SELECT \"set_config\"('statement_timeout', '0', false)",
        "SELECT \"lo_from_bytea\"(0, 'abc'::bytea)",
        # Functions that run a query given as a string.
        "SELECT query_to_xml('select pg_sleep(1)', true, false, '')",
        "SELECT \"query_to_xml\"('select 1', true, false, '')",
        "SELECT * FROM ts_stat('select 1')",
        "SELECT ts_rewrite('a'::tsquery, 'SELECT ''a''::tsquery, ''b''::tsquery FROM (SELECT pg_sleep(1.5)) s')",
        "SELECT pg_catalog.\"ts_rewrite\"('a'::tsquery, $q$SELECT 'a'::tsquery, 'b'::tsquery$q$)",
        "SELECT TS_REWRITE('a'::tsquery, 'select 1')",
        "SELECT table_to_xml('t'::regclass, true, false, '')",
        "SELECT schema_to_xml('public', true, false, '')",
        "SELECT database_to_xml(true, false, '')",
        "SELECT \"table_to_xml_and_xmlschema\"('t'::regclass, true, false, '')",
        # Positional parameters have no values in this tool.
        "SELECT $1",
        "SELECT * FROM t WHERE id = $1",
        # DO runs a procedural block whose body the guard cannot see.
        "DO $$ BEGIN PERFORM pg_sleep(2); END $$",
        "DO $x$ BEGIN PERFORM pg_sleep(2); END $x$",
        "DO 'BEGIN PERFORM pg_sleep(2); END'",
        "DO E'BEGIN PERFORM pg_sleep(2); END'",
        "DO LANGUAGE plpgsql $$ BEGIN PERFORM pg_sleep(2); END $$",
        "do $$ begin perform pg_sleep(2); end $$ language plpgsql",
        "DO $$ BEGIN EXECUTE 'SEL' || 'ECT pg_sleep(2)'; END $$",
        "DO $$ BEGIN PERFORM pg_terminate_backend(1); END $$",
        "  /* leading comment */ -- and another\n DO $$ BEGIN NULL; END $$",
        "(DO $$ BEGIN NULL; END $$)",
        "DO $$ BEGIN NULL; END $$;",
    ],
)
def test_validate_sql_blocks_session_override_and_sleep_variants(statement):
    with pytest.raises(warehouse_db.SQLValidationError):
        warehouse_db.validate_sql(statement)


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT 1 -- don't break on apostrophe in comment\n",
        "SELECT /* outer /* inner DROP TABLE x */ comment */ 1",
        "SELECT E'it\\'s a DROP test'",
        "SELECT $$DROP TABLE x; SET statement_timeout=0$$",
        "SELECT $a$DROP; SET x$a$ AS ok",
        "SELECT $a$; SET$a$ AS v",
        'SELECT "set" FROM t',
        "SELECT x$a$ FROM t;",
        "SELECT CASE WHEN true THEN 1 ELSE 0 END AS flag;\n",
        "SELECT 1; -- trailing comment",
        "SELECT 'a;b' AS semicolon_in_string",
        # Names are case-sensitive when quoted: "PG_SLEEP" is not pg_sleep.
        'SELECT "PG_SLEEP" FROM t',
        "SELECT 'pg_sleep(1)' AS text_only",
        "SELECT 'pg_sleep'::regproc",
        'SELECT "my""col" FROM t',
        "SELECT x$1 FROM t",
        # "do" as a name or inside text is not a DO block.
        "SELECT 1 AS do",
        'SELECT "do" FROM t',
        'SELECT t."DO", todo, done, undo FROM t',
        "SELECT 'DO $$ BEGIN PERFORM pg_sleep(2); END $$' AS text_only",
        "SELECT $q$DO $$ BEGIN NULL; END $$$q$ AS text_only",
    ],
)
def test_validate_sql_allows_safe_comments_strings_and_quoted_identifiers(statement):
    warehouse_db.validate_sql(statement)


def test_lexer_matches_postgres_on_dollar_quotes(server):
    """Ask PostgreSQL how it splits the text: one string literal, or code."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("SELECT $a$; SET$a$ AS v")
        assert cur.fetchone() == ("; SET",)
        cur.execute("SELECT 1 AS x$a$")
        assert [d.name for d in cur.description] == ["x$a$"]


def test_postgres_calls_functions_through_quoted_and_escaped_names(server):
    """Why the guard must resolve quoted and U& names: PostgreSQL runs them."""
    with server.admin() as conn, conn.cursor() as cur:
        for sql in (
            'SELECT "pg_sleep"(0)',
            'SELECT pg_catalog."pg_sleep"(0)',
            'SELECT U&"\\0070g_sleep"(0)',
            "SELECT U&\"!0070g_sleep\" UESCAPE '!' (0)",
        ):
            cur.execute(sql)
            assert cur.fetchone() is not None
            with pytest.raises(warehouse_db.SQLValidationError):
                warehouse_db.validate_sql(sql)


def test_do_blocks_are_refused_before_they_can_signal_another_backend(server, monkeypatch):
    """Why DO is refused: with this login, a DO block can end another user's query."""
    victims = [psycopg.connect(server.mcp_url(), autocommit=True) for _ in range(2)]
    try:
        refused_pid, killed_pid = (v.info.backend_pid for v in victims)

        async def use(database):
            with pytest.raises(warehouse_db.SQLValidationError, match="DO blocks"):
                await database.execute_query(
                    f"DO $$ BEGIN PERFORM pg_terminate_backend({refused_pid}); END $$"
                )
            # The same block sent without validate_sql really does end a backend.
            await database._run(
                f"DO $$ BEGIN PERFORM pg_terminate_backend({killed_pid}); END $$", None, 10
            )

        _on_database(server.mcp_url(), monkeypatch, use)
        assert victims[0].execute("SELECT 1").fetchone() == (1,)
        with pytest.raises(psycopg.OperationalError):
            for _ in range(50):
                victims[1].execute("SELECT 1")
                time.sleep(0.05)
    finally:
        for v in victims:
            v.close()


def test_postgres_runs_sql_inside_ts_rewrite_text(server):
    """Why ts_rewrite is forbidden: PostgreSQL executes its text argument."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SEQUENCE IF NOT EXISTS synced.ts_rewrite_probe")
        cur.execute("SELECT nextval('synced.ts_rewrite_probe')")
        before = cur.fetchone()[0]
        cur.execute(
            "SELECT ts_rewrite('a'::tsquery, "
            "'SELECT ''a''::tsquery, ''b''::tsquery FROM (SELECT nextval(''synced.ts_rewrite_probe'')) s')"
        )
        cur.execute("SELECT last_value FROM synced.ts_rewrite_probe")
        after = cur.fetchone()[0]
        assert after == before + 1
    with pytest.raises(warehouse_db.SQLValidationError):
        warehouse_db.validate_sql("SELECT ts_rewrite('a'::tsquery, 'SELECT 1')")


def test_a_parameter_error_is_not_retried(server, monkeypatch, caplog):
    async def use(database):
        await database._run("SELECT $1", None, 10)

    with pytest.raises(errors.ProtocolViolation):
        _on_database(server.mcp_url(), monkeypatch, use)
    assert _retries(caplog) == 0


def test_session_changes_never_reach_the_next_query(server, monkeypatch):
    """Server side, without validate_sql: one pooled connection, two callers."""

    async def use(database):
        database._pool._max_size = 1
        before = (await database._run("SHOW statement_timeout", None, 10))[0][0]
        await database._run("SELECT set_config('statement_timeout', '0', false)", None, 10)
        await database._run("SET statement_timeout = 0", None, 10)
        with pytest.raises(psycopg.Error):
            await database._run("SET statement_timeout = 0; SELECT 1", None, 10)
        with pytest.raises(psycopg.Error):
            await database._run("COMMIT; SET statement_timeout = 0; SELECT 1", None, 10)
        await database._run("COMMIT", None, 10)
        await database._run("SELECT pg_advisory_lock(42)", None, 10)
        after = (await database._run("SHOW statement_timeout", None, 10))[0][0]
        ro = (await database._run("SHOW transaction_read_only", None, 10))[0][0]
        locks = (await database._run(
            "SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()",
            None, 10,
        ))[0][0]
        return before, after, ro, locks

    before, after, ro, locks = _on_database(server.mcp_url(), monkeypatch, use)
    assert after["statement_timeout"] == before["statement_timeout"] != "0"
    assert ro["transaction_read_only"] == "on"
    assert locks["n"] == 0


def test_query_runs_in_a_read_only_transaction(server, monkeypatch):
    async def use(database):
        with pytest.raises(errors.ReadOnlySqlTransaction):
            await database._run("SELECT lo_from_bytea(0, 'abc'::bytea)", None, 10)
        rows, columns = await database._run(
            "SELECT current_setting('transaction_read_only') AS ro WHERE %s", (True,), 10
        )
        return rows, columns

    assert _on_database(server.mcp_url(), monkeypatch, use) == ([{"ro": "on"}], ["ro"])


def test_temp_tables_cannot_be_written_even_with_read_only_mode_off(server, monkeypatch):
    """Server side, without validate_sql: the temp-table disk-fill path stays shut.

    The login keeps TEMP on the database (through PUBLIC), so only the READ ONLY,
    always-rolled-back transaction stops a caller from filling disk with temp tables.
    """

    async def use(database):
        database._pool._max_size = 1
        # Read-only mode off inside the query's own transaction, then a temp write.
        for sql in (
            "SELECT 1 AS a INTO TEMP TABLE filler",
            "CREATE TEMP TABLE filler AS SELECT g FROM generate_series(1, 10) g",
            "SET default_transaction_read_only = off",
        ):
            try:
                await database._run(sql, None, 10)
            except psycopg.Error:
                pass
        with pytest.raises(errors.ReadOnlySqlTransaction):
            await database._run("CREATE TEMP TABLE filler AS SELECT 1 AS a", None, 10)
        rows, _ = await database._run(
            "SELECT count(*) AS n FROM pg_class WHERE relpersistence = 't'", None, 10
        )
        return rows[0]["n"]

    assert _on_database(server.mcp_url(), monkeypatch, use) == 0


def test_hidden_internal_schemas_are_not_listed_or_described(server, monkeypatch):
    """ops, private and internal (warehouse_catalog.json) stay out of the catalog tools."""
    with server.admin() as conn, conn.cursor() as cur:
        for schema in sorted(warehouse_db.HIDDEN_SCHEMAS):
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            cur.execute(f"CREATE TABLE IF NOT EXISTS {schema}.hidden_probe (id int, note text)")

    async def use(database):
        return {
            "schemas": await database.list_schemas(),
            "describe": {s: await database.describe_schema(s) for s in ("ops", "private", "internal", "OPS")},
            "columns": await database.list_columns("private", "hidden_probe"),
        }

    for url in (server.mcp_url(), server.admin_url()):
        answers = _on_database(url, monkeypatch, use)
        assert not set(answers["schemas"]) & warehouse_db.HIDDEN_SCHEMAS
        assert "synced" in answers["schemas"]
        for schema, text in answers["describe"].items():
            assert "not found" in text and "hidden_probe" not in text, schema
        assert answers["columns"] == ([], 0)


def test_describe_schema_gracefully_handles_missing_orchard_status_table(server, monkeypatch):
    """Older databases without ops.orchard_sync_table_status still describe base_orchard_* cleanly."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS ops.orchard_sync_table_status")
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_orchard_legacy")
        cur.execute("CREATE TABLE IF NOT EXISTS base_orchard_legacy.items (id int, name text)")

    async def use(database):
        return await database.describe_schema("base_orchard_legacy")

    text = _on_database(server.mcp_url(), monkeypatch, use)
    assert "# Schema: base_orchard_legacy" in text
    assert "## base_orchard_legacy.items" in text
    assert "Unmaterialized Orchard Source Tables" not in text


def _seed_orchard_sync_table_status(server) -> None:
    """Create and seed ops.orchard_sync_table_status + demo schemas for Orchard MCP tests."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.orchard_sync_table_status (
                database_id TEXT NOT NULL,
                target_schema TEXT NOT NULL,
                source_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                warehouse_table_name TEXT NOT NULL,
                sync_status TEXT NOT NULL,
                status_reason TEXT,
                live_schema_fingerprint TEXT,
                approved_schema_fingerprint TEXT,
                drift_detected_at TIMESTAMPTZ,
                drift_diff_json JSONB,
                excluded_columns TEXT[] NOT NULL DEFAULT '{}',
                redacted_columns TEXT[] NOT NULL DEFAULT '{}',
                last_synced_at TIMESTAMPTZ,
                approval_id UUID,
                approval_version INTEGER,
                ops_run_ref TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (database_id, source_schema, table_name)
            )
            """
        )
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_orchard_demo")
        cur.execute("CREATE TABLE IF NOT EXISTS base_orchard_demo.users (id int, handle text)")
        cur.execute("CREATE TABLE IF NOT EXISTS base_orchard_demo.orders (id int, amount int)")
        cur.execute("DELETE FROM ops.orchard_sync_table_status WHERE database_id IN ('db-demo', 'db-unmat')")
        cur.execute(
            """
            INSERT INTO ops.orchard_sync_table_status (
                database_id, target_schema, source_schema, table_name, warehouse_table_name,
                sync_status, status_reason, drift_detected_at, excluded_columns, redacted_columns, last_synced_at
            ) VALUES
                (
                    'db-demo', 'base_orchard_demo', 'public', 'users', 'users',
                    'syncing', NULL, NULL, ARRAY['password_digest'], ARRAY['bio'], '2026-12-10T12:00:00Z'
                ),
                (
                    'db-demo', 'base_orchard_demo', 'public', 'orders', 'orders',
                    'drift_paused', 'Schema drift detected: added: coupon_code', '2026-12-10T12:05:00Z',
                    ARRAY[]::text[], ARRAY[]::text[], '2026-12-10T11:00:00Z'
                ),
                (
                    'db-demo', 'base_orchard_demo', 'public', 'new_feature', 'new_feature',
                    'pending_initial_review', 'Awaiting initial approval', NULL,
                    ARRAY[]::text[], ARRAY[]::text[], NULL
                ),
                (
                    'db-demo', 'base_orchard_demo', 'public', 'sessions', 'sessions',
                    'excluded', 'Contains session tokens', NULL,
                    ARRAY[]::text[], ARRAY[]::text[], NULL
                ),
                (
                    'db-unmat', 'base_orchard_unmaterialized', 'public', 'events', 'events',
                    'pending_initial_review', 'Awaiting initial approval', NULL,
                    ARRAY[]::text[], ARRAY[]::text[], NULL
                )
            """
        )


def test_describe_schema_surfaces_orchard_sync_table_status(server, monkeypatch):
    """describe_schema shows syncing, drift_paused, excluded_columns, redacted_columns, and unmaterialized tables."""
    _seed_orchard_sync_table_status(server)

    async def use(database):
        return {
            "demo": await database.describe_schema("base_orchard_demo"),
            "unmat": await database.describe_schema("base_orchard_unmaterialized"),
        }

    out = _on_database(server.mcp_url(), monkeypatch, use)
    demo = out["demo"]
    assert "Orchard sync status: syncing" in demo
    assert "Excluded columns: password_digest" in demo
    assert "Redacted columns: bio" in demo
    assert "Orchard sync status: drift_paused" in demo
    assert "drift_detected_at=" in demo
    assert "Schema drift detected: added: coupon_code" in demo
    assert "## Unmaterialized Orchard Source Tables" in demo
    assert "public.new_feature (status: pending_initial_review) — Awaiting initial approval" in demo
    assert "public.sessions (status: excluded) — Contains session tokens" in demo

    unmat = out["unmat"]
    assert "# Schema: base_orchard_unmaterialized" in unmat
    assert "## Unmaterialized Orchard Source Tables" in unmat
    assert "public.events (status: pending_initial_review) — Awaiting initial approval" in unmat


def test_list_schemas_and_list_columns_surface_orchard_status(server, monkeypatch):
    """list_schemas surfaces unmaterialized base_orchard_* schemas and list_columns surfaces sync status."""
    _seed_orchard_sync_table_status(server)
    try:
        import server as mcp_server
    except ImportError:
        mcp_server = None

    async def use(database):
        schemas = await database.list_schemas()
        users_cols = await database.list_columns("base_orchard_demo", "users")
        orders_cols = await database.list_columns("base_orchard_demo", "orders")
        pending_cols = await database.list_columns("base_orchard_demo", "new_feature")
        excluded_cols = await database.list_columns("base_orchard_demo", "sessions")

        result = {
            "schemas": schemas,
            "users_cols": users_cols,
            "orders_cols": orders_cols,
            "pending_cols": pending_cols,
            "excluded_cols": excluded_cols,
        }
        if mcp_server is not None:
            monkeypatch.setattr(mcp_server, "get_database", lambda: database)
            mcp_users = await mcp_server.call_tool(
                "list_columns", {"schema_name": "base_orchard_demo", "table_name": "users"}
            )
            mcp_orders = await mcp_server.call_tool(
                "list_columns", {"schema_name": "base_orchard_demo", "table_name": "orders"}
            )
            mcp_pending = await mcp_server.call_tool(
                "list_columns", {"schema_name": "base_orchard_demo", "table_name": "new_feature"}
            )
            mcp_excluded = await mcp_server.call_tool(
                "list_columns", {"schema_name": "base_orchard_demo", "table_name": "sessions"}
            )
            result.update(
                {
                    "mcp_users": mcp_users[0].text,
                    "mcp_orders": mcp_orders[0].text,
                    "mcp_pending": mcp_pending[0].text,
                    "mcp_excluded": mcp_excluded[0].text,
                }
            )
        return result

    out = _on_database(server.mcp_url(), monkeypatch, use)

    # list_schemas: materialized base_orchard_demo appears plainly; unmaterialized appears with status counts
    assert "base_orchard_demo" in out["schemas"]
    assert any(
        s.startswith("base_orchard_unmaterialized (unmaterialized;") and "pending_initial_review=1" in s
        for s in out["schemas"]
    )

    # list_columns: syncing table with excluded/redacted columns
    cols, total = out["users_cols"]
    assert total == 2 and len(cols) == 2
    st_users = out["users_cols"].orchard_status
    assert st_users["sync_status"] == "syncing"
    assert st_users["excluded_columns"] == ["password_digest"]
    assert st_users["redacted_columns"] == ["bio"]
    assert st_users["last_synced_at"] is not None
    if "mcp_users" in out:
        assert "Orchard sync status: syncing" in out["mcp_users"]
        assert "Excluded columns: password_digest" in out["mcp_users"]
        assert "Redacted columns: bio" in out["mcp_users"]

    # list_columns: drift_paused table
    _, total_orders = out["orders_cols"]
    assert total_orders == 2
    st_orders = out["orders_cols"].orchard_status
    assert st_orders["sync_status"] == "drift_paused"
    assert st_orders["drift_detected_at"] is not None
    assert "coupon_code" in st_orders["status_reason"]
    if "mcp_orders" in out:
        assert "Orchard sync status: drift_paused" in out["mcp_orders"]
        assert "drift_detected_at=" in out["mcp_orders"]

    # list_columns: unmaterialized pending_initial_review & excluded tables
    assert out["pending_cols"] == ([], 0)
    assert out["pending_cols"].orchard_status["sync_status"] == "pending_initial_review"
    if "mcp_pending" in out:
        assert "Orchard sync status: pending_initial_review" in out["mcp_pending"]
        assert "Awaiting initial approval" in out["mcp_pending"]

    assert out["excluded_cols"] == ([], 0)
    assert out["excluded_cols"].orchard_status["sync_status"] == "excluded"
    if "mcp_excluded" in out:
        assert "Orchard sync status: excluded" in out["mcp_excluded"]
        assert "Contains session tokens" in out["mcp_excluded"]


def test_list_schemas_and_list_columns_fallback_when_status_table_absent(server, monkeypatch):
    """list_schemas and list_columns degrade cleanly when ops.orchard_sync_table_status does not exist."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS ops.orchard_sync_table_status")
        # Own fixture: under pytest-xdist the test that also creates it may run on another worker.
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_orchard_legacy")
        cur.execute("CREATE TABLE IF NOT EXISTS base_orchard_legacy.items (id int, name text)")

    async def use(database):
        schemas = await database.list_schemas()
        cols = await database.list_columns("base_orchard_legacy", "items")
        return schemas, cols

    schemas, cols = _on_database(server.mcp_url(), monkeypatch, use)
    assert "base_orchard_legacy" in schemas
    assert not any("unmaterialized" in s for s in schemas)
    col_list, total = cols
    assert total == 2 and len(col_list) == 2
    assert cols.orchard_status is None


def test_list_columns_supports_spaced_table_names_and_rejects_control_chars(server, monkeypatch):
    """list_columns and describe_schema support Postgres table names with spaces (e.g. Frappe)."""
    _seed_orchard_sync_table_status(server)
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute('CREATE TABLE IF NOT EXISTS base_orchard_demo."tabAPI Request Log" (id int, request_path text)')
        cur.execute(
            """
            INSERT INTO ops.orchard_sync_table_status (
                database_id, target_schema, source_schema, table_name, warehouse_table_name,
                sync_status, status_reason, excluded_columns, redacted_columns, last_synced_at
            ) VALUES (
                'db-demo', 'base_orchard_demo', 'public', 'tabAPI Request Log', 'tabAPI Request Log',
                'syncing', NULL, ARRAY['raw_headers'], ARRAY[]::text[], '2026-12-10T12:30:00Z'
            )
            ON CONFLICT (database_id, source_schema, table_name) DO UPDATE SET
                sync_status = EXCLUDED.sync_status,
                excluded_columns = EXCLUDED.excluded_columns
            """
        )

    async def use(database):
        cols = await database.list_columns("base_orchard_demo", "tabAPI Request Log")
        desc = await database.describe_schema("base_orchard_demo")
        rejected = []
        for bad in ("", "   ", "bad\x00name", "bad\nname", "bad\rname", "bad\tname", "bad\x7fname", "a" * 64):
            try:
                await database.list_columns("base_orchard_demo", bad)
            except ValueError:
                rejected.append(bad)
        return cols, desc, rejected

    cols, desc, rejected = _on_database(server.mcp_url(), monkeypatch, use)
    col_list, total = cols
    assert total == 2
    assert [c["column_name"] for c in col_list] == ["id", "request_path"]
    assert cols.orchard_status is not None
    assert cols.orchard_status["sync_status"] == "syncing"
    assert cols.orchard_status["excluded_columns"] == ["raw_headers"]
    assert "## base_orchard_demo.tabAPI Request Log" in desc
    assert len(rejected) == 8


def test_list_schemas_prefix_search_limit_filtering(server, monkeypatch):
    """list_schemas supports optional prefix, search, and limit filters while staying backwards-compatible."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_airtable_alpha")
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_airtable_beta")
        cur.execute("CREATE SCHEMA IF NOT EXISTS marts_alpha_summary")

    async def use(database):
        all_schemas = await database.list_schemas()
        by_prefix = await database.list_schemas(prefix="base_airtable_")
        by_search = await database.list_schemas(search="ALPHA")
        by_both = await database.list_schemas(prefix="base_airtable_", search="beta")
        by_limit = await database.list_schemas(prefix="base_airtable_", limit=1)
        return all_schemas, by_prefix, by_search, by_both, by_limit

    all_schemas, by_prefix, by_search, by_both, by_limit = _on_database(server.mcp_url(), monkeypatch, use)
    assert "base_airtable_alpha" in all_schemas
    assert "base_airtable_beta" in all_schemas
    assert by_prefix == sorted(s for s in all_schemas if s.startswith("base_airtable_"))
    assert "base_airtable_alpha" in by_search and "marts_alpha_summary" in by_search
    assert "base_airtable_beta" not in by_search
    assert by_both == ["base_airtable_beta"]
    assert len(by_limit) == 1 and by_limit[0] == by_prefix[0]


def test_airtable_status_surfacing_and_graceful_degradation(server, monkeypatch):
    """describe_schema and list_columns surface ops.airtable_sync_table_status and degrade cleanly when absent."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_airtable_alpha")
        cur.execute(
            "CREATE TABLE IF NOT EXISTS base_airtable_alpha.members (record_id TEXT PRIMARY KEY, full_name TEXT)"
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.airtable_sync_table_status (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                base_name TEXT,
                table_name TEXT,
                sync_status TEXT NOT NULL,
                status_reason TEXT,
                drift_detected_at TIMESTAMPTZ,
                excluded_fields TEXT[] NOT NULL DEFAULT '{}',
                redacted_fields TEXT[] NOT NULL DEFAULT '{}',
                last_synced_at TIMESTAMPTZ,
                PRIMARY KEY (base_id, table_id)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.airtable_sync_state (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                target_schema TEXT,
                target_table TEXT,
                last_synced_at TIMESTAMPTZ,
                PRIMARY KEY (base_id, table_id)
            )
            """
        )
        cur.execute(
            """
            INSERT INTO ops.airtable_sync_table_status
                (base_id, table_id, base_name, table_name, sync_status, status_reason, excluded_fields, redacted_fields, last_synced_at)
            VALUES
                ('appAlpha00001', 'tblMembers01', 'Alpha', 'Members', 'syncing', 'Deterministic credential filter', ARRAY['API Key'], ARRAY['Notes'], NOW())
            ON CONFLICT (base_id, table_id) DO UPDATE SET
                sync_status = EXCLUDED.sync_status,
                status_reason = EXCLUDED.status_reason,
                excluded_fields = EXCLUDED.excluded_fields,
                redacted_fields = EXCLUDED.redacted_fields
            """
        )
        cur.execute(
            """
            INSERT INTO ops.airtable_sync_state (base_id, table_id, target_schema, target_table, last_synced_at)
            VALUES ('appAlpha00001', 'tblMembers01', 'base_airtable_alpha', 'members', NOW())
            ON CONFLICT (base_id, table_id) DO UPDATE SET target_schema = EXCLUDED.target_schema
            """
        )

    async def use_present(database):
        desc = await database.describe_schema("base_airtable_alpha")
        cols = await database.list_columns("base_airtable_alpha", "members")
        return desc, cols

    desc, cols = _on_database(server.mcp_url(), monkeypatch, use_present)
    assert "Airtable sync status: syncing" in desc
    assert "Status reason: Deterministic credential filter" in desc
    assert "Excluded fields: API Key" in desc
    assert "Redacted fields: Notes" in desc
    assert cols.airtable_status is not None
    assert cols.airtable_status["sync_status"] == "syncing"
    assert cols.airtable_status["status_reason"] == "Deterministic credential filter"
    assert cols.airtable_status["excluded_fields"] == ["API Key"]

    # Drop tables to verify graceful degradation on UndefinedTable
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS ops.airtable_sync_table_status")
        cur.execute("DROP TABLE IF EXISTS ops.airtable_sync_state")

    desc_fallback, cols_fallback = _on_database(server.mcp_url(), monkeypatch, use_present)
    assert "base_airtable_alpha.members" in desc_fallback
    assert "Airtable sync status:" not in desc_fallback
    assert cols_fallback.airtable_status is None


def test_list_schemas_filters_by_prefix_search_and_limit(server, monkeypatch):
    """list_schemas(prefix, search, limit) filters case-insensitively and never shows hidden schemas."""
    with server.admin() as conn, conn.cursor() as cur:
        for schema in ("base_airtable_gamma", "base_airtable_delta", "base_orchard_gamma", "marts_gamma"):
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")

    async def use(database):
        answers = {
            "all": await database.list_schemas(),
            "empty_filters": await database.list_schemas(prefix="", search=""),
            "prefix": await database.list_schemas(prefix="BASE_AIRTABLE_"),
            "search": await database.list_schemas(search="Gamma"),
            "both": await database.list_schemas(prefix="base_airtable_", search="delta"),
            "limit": await database.list_schemas(prefix="base_airtable_", limit=1),
            "zero": await database.list_schemas(limit=0),
            "hidden": await database.list_schemas(search="ops"),
        }
        for bad in ({"limit": -1}, {"limit": True}, {"prefix": 3}, {"search": ["x"]}):
            with pytest.raises(ValueError):
                await database.list_schemas(**bad)
        return answers

    answers = _on_database(server.mcp_url(), monkeypatch, use)
    assert answers["empty_filters"] == answers["all"]
    assert answers["prefix"] == sorted(s for s in answers["all"] if s.startswith("base_airtable_"))
    assert {"base_airtable_gamma", "base_airtable_delta"} <= set(answers["prefix"])
    assert {"base_airtable_gamma", "base_orchard_gamma", "marts_gamma"} <= set(answers["search"])
    assert "base_airtable_delta" not in answers["search"]
    assert answers["both"] == ["base_airtable_delta"]
    assert answers["limit"] == answers["prefix"][:1]
    assert answers["zero"] == []
    assert "ops" not in answers["hidden"] and "ops" not in answers["all"]


# Discovery: list_schema_entries, list_tables, list_columns(search), search_catalog


def _seed_discovery(server) -> None:
    """Schemas shaped like the warehouse's: a curated base, a synced base, a dated copy,
    a dlt dataset with child and bookkeeping tables, a view, a matview, a partitioned
    table, comments, and a hidden schema with a matching table."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS disco_marts, base_airtable_disco, base_airtable_disco_sync, "
                    "base_airtable_disco_may_7_2025, base_disco_dlt CASCADE")
        cur.execute("CREATE SCHEMA disco_marts")
        cur.execute("CREATE SCHEMA base_airtable_disco")
        cur.execute("COMMENT ON SCHEMA base_airtable_disco IS 'Airtable base disco: selected tables loaded by dlt.'")
        cur.execute("CREATE SCHEMA base_airtable_disco_sync")
        cur.execute(
            "COMMENT ON SCHEMA base_airtable_disco_sync IS "
            "'Airtable base Disco Sync (appTEST0000000000), synced by airtable_sync.'"
        )
        cur.execute("CREATE SCHEMA base_airtable_disco_may_7_2025")
        cur.execute(
            "COMMENT ON SCHEMA base_airtable_disco_may_7_2025 IS "
            "'Airtable base Disco (May 7, 2025) (appTEST0000000001), synced by airtable_sync.'"
        )
        cur.execute("CREATE TABLE base_airtable_disco_sync.signups (record_id text, signup_email text)")
        cur.execute("CREATE TABLE base_airtable_disco_may_7_2025.signups (record_id text, signup_email text)")

        cur.execute("CREATE SCHEMA base_disco_dlt")
        cur.execute("CREATE TABLE base_disco_dlt._dlt_loads (load_id text)")
        cur.execute(
            "CREATE TABLE base_disco_dlt.projects (id int, title text, author_email text, "
            "_dlt_id text, _dlt_load_id text, dropped int)"
        )
        cur.execute("ALTER TABLE base_disco_dlt.projects DROP COLUMN dropped")
        cur.execute("COMMENT ON TABLE base_disco_dlt.projects IS 'Approved projects, one row each.'")
        cur.execute("COMMENT ON COLUMN base_disco_dlt.projects.title IS 'Project title | as shipped'")
        cur.execute("CREATE TABLE base_disco_dlt.projects__screenshot (value text, _dlt_parent_id text)")
        cur.execute("CREATE TABLE base_disco_dlt.projects__screenshot__thumbs (value text)")
        cur.execute("CREATE TABLE base_disco_dlt.first_name_x (id int)")
        cur.execute("CREATE TABLE base_disco_dlt.firstxname (id int)")
        cur.execute("INSERT INTO base_disco_dlt.projects (id, title) SELECT g, 't' || g FROM generate_series(1, 500) g")
        cur.execute("ANALYZE base_disco_dlt.projects")
        cur.execute("CREATE VIEW base_disco_dlt.project_titles AS SELECT id, title FROM base_disco_dlt.projects")
        cur.execute("CREATE MATERIALIZED VIEW base_disco_dlt.project_counts AS SELECT count(*) AS n FROM base_disco_dlt.projects")
        cur.execute("CREATE TABLE base_disco_dlt.events (id int, at date) PARTITION BY RANGE (at)")
        cur.execute("CREATE TABLE base_disco_dlt.events_2025 PARTITION OF base_disco_dlt.events "
                    "FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')")
        cur.execute("INSERT INTO base_disco_dlt.events SELECT g, '2025-06-01' FROM generate_series(1, 300) g")
        cur.execute("ANALYZE base_disco_dlt.events_2025")

        cur.execute("CREATE TABLE disco_marts.people (person_id int, email text, country text)")
        cur.execute("COMMENT ON COLUMN disco_marts.people.country IS 'ISO country code'")

        cur.execute("CREATE SCHEMA IF NOT EXISTS private")
        cur.execute("CREATE TABLE IF NOT EXISTS private.disco_secret_email (secret_email text)")


async def _discovery_answers(database):
    entries = {e.name: e for e in await database.list_schema_entries()}
    return {
        "entries": {name: (e.description, e.unmaterialized) for name, e in entries.items() if "disco" in name},
        "hidden_listed": sorted(set(entries) & warehouse_db.HIDDEN_SCHEMAS),
        "tables": await database.list_tables("base_disco_dlt"),
        "tables_missing": await database.list_tables("base_no_such_schema"),
        "tables_hidden": await database.list_tables("private"),
        "columns": await database.list_columns("base_disco_dlt", "projects", search="EMAIL"),
        "columns_by_comment": await database.list_columns("disco_marts", "people", search="iso"),
        "columns_all": await database.list_columns("base_disco_dlt", "projects"),
        "search": await database.search_catalog("email"),
        "search_dlt": await database.search_catalog("_dlt", include_dlt=True),
        "search_no_dlt": await database.search_catalog("_dlt"),
        "search_underscore": await database.search_catalog("first_name", schema_name="base_disco_dlt"),
        "search_prefix": await database.search_catalog("signup", prefix="base_airtable_disco_s"),
        "search_hidden": await database.search_catalog("secret", schema_name="private"),
        "search_title": await database.search_catalog("title", schema_name="base_disco_dlt"),
        "search_projects": await database.search_catalog("projects", schema_name="base_disco_dlt"),
    }


def test_discovery_reads_the_catalog_the_same_as_a_superuser(server, monkeypatch):
    _seed_discovery(server)
    as_login = _on_database(server.mcp_url(), monkeypatch, _discovery_answers)
    as_superuser = _on_database(server.admin_url(), monkeypatch, _discovery_answers)
    assert as_login == as_superuser

    entries = as_login["entries"]
    assert entries["base_airtable_disco"] == ("Airtable base disco: selected tables loaded by dlt.", None)
    assert entries["disco_marts"] == (None, None)
    assert as_login["hidden_listed"] == []

    tables = {row["table_name"]: row for row in as_login["tables"]}
    # partitions fold into their parent; views and matviews are listed
    assert sorted(tables) == [
        "_dlt_loads", "events", "first_name_x", "firstxname", "project_counts", "project_titles",
        "projects", "projects__screenshot", "projects__screenshot__thumbs",
    ]
    projects = tables["projects"]
    assert projects["kind"] == "r" and projects["approx_rows"] == 500
    assert projects["column_count"] == 5, "dropped columns are not counted"
    assert projects["description"] == "Approved projects, one row each."
    assert tables["events"]["kind"] == "p" and tables["events"]["approx_rows"] == 300
    assert tables["project_titles"]["kind"] == "v" and tables["project_titles"]["approx_rows"] is None
    assert tables["project_counts"]["kind"] == "m"
    assert as_login["tables_missing"] is None
    assert as_login["tables_hidden"] is None

    columns, total = as_login["columns"]
    assert [c["column_name"] for c in columns] == ["author_email"] and total == 1
    assert as_login["columns"].unfiltered_total == 5
    by_comment, _ = as_login["columns_by_comment"]
    assert [(c["column_name"], c["column_comment"]) for c in by_comment] == [("country", "ISO country code")]
    all_columns, all_total = as_login["columns_all"]
    assert all_total == 5 and as_login["columns_all"].unfiltered_total == 5
    assert {c["column_name"]: c["column_comment"] for c in all_columns}["title"] == "Project title | as shipped"

    search = as_login["search"]
    found = [(r["schema_name"], r["table_name"], r["column_name"]) for r in search["columns"]]
    assert ("private", "disco_secret_email", "secret_email") not in found
    disco = [f for f in found if "disco" in f[0]]
    # SQL ranks marts-like and curated schemas before the per-base syncs
    assert disco.index(("base_disco_dlt", "projects", "author_email")) < disco.index(
        ("base_airtable_disco_sync", "signups", "signup_email")
    )
    assert search["column_total"] >= len(found) >= 4
    # Each match carries its own comment, read with the login's grants.
    comments = {(r["schema_name"], r["table_name"], r["column_name"]): r["description"] for r in search["columns"]}
    assert comments[("base_disco_dlt", "projects", "author_email")] is None
    title = as_login["search_title"]
    assert {(r["table_name"], r["column_name"]): r["description"] for r in title["columns"]} == {
        ("projects", "title"): "Project title | as shipped",
        ("project_titles", "title"): None,
    }
    assert {r["table_name"]: r["description"] for r in as_login["search_projects"]["tables"]}["projects"] == (
        "Approved projects, one row each."
    )
    assert all(r["schema_name"] not in warehouse_db.HIDDEN_SCHEMAS for r in search["tables"])

    dlt_tables = {(r["schema_name"], r["table_name"]) for r in as_login["search_dlt"]["tables"]}
    assert ("base_disco_dlt", "_dlt_loads") in dlt_tables
    dlt_columns = {r["column_name"] for r in as_login["search_dlt"]["columns"]}
    assert {"_dlt_id", "_dlt_load_id", "_dlt_parent_id"} <= dlt_columns
    assert as_login["search_no_dlt"]["table_total"] == 0
    assert as_login["search_no_dlt"]["column_total"] == 0

    # "_" is matched literally: first_name finds first_name_x, not firstxname
    assert [r["table_name"] for r in as_login["search_underscore"]["tables"]] == ["first_name_x"]

    assert [r["schema_name"] for r in as_login["search_prefix"]["tables"]] == ["base_airtable_disco_sync"]
    assert as_login["search_hidden"] == {"tables": [], "table_total": 0, "columns": [], "column_total": 0}


def test_discovery_tools_answer_through_the_server(server, monkeypatch):
    """The tool replies, end to end on a real database."""
    _seed_discovery(server)
    try:
        import server as mcp_server
    except ImportError:
        pytest.skip("needs the tool's environment (mcp)")

    async def use(database):
        monkeypatch.setattr(mcp_server, "get_database", lambda: database)
        replies = {}
        for key, tool, arguments in (
            ("schemas", "list_schemas", {"search": "disco"}),
            ("tables", "list_tables", {"schema_name": "base_disco_dlt"}),
            ("columns", "list_columns", {"schema_name": "base_disco_dlt", "table_name": "projects", "search": "title"}),
            ("search", "search_catalog", {"search": "signup_email"}),
        ):
            replies[key] = (await mcp_server.call_tool(tool, arguments))[0].text
        return replies

    replies = _on_database(server.mcp_url(), monkeypatch, use)
    schema_lines = [line for line in replies["schemas"].splitlines() if line.startswith("  - ")]
    assert schema_lines[0].startswith("  - base_airtable_disco [core source]: Airtable base disco")
    assert schema_lines[1].startswith("  - base_disco_dlt [core source]")
    assert schema_lines[2:4] == [
        "  - base_airtable_disco_sync [per-base sync]: Airtable base Disco Sync (appTEST0000000000)",
        "  - disco_marts [other]",
    ]
    assert schema_lines[4].startswith("  - base_airtable_disco_may_7_2025 [secondary: dated copy]")

    tables = replies["tables"]
    assert "  - projects (table, ~500 rows, 5 cols, +2 dlt child tables): Approved projects, one row each." in tables
    assert "  - events (table, ~300 rows, 2 cols)" in tables
    assert "  - project_titles (view, 2 cols)" in tables
    assert "Hidden: 1 _dlt_* bookkeeping table and 2 dlt child tables" in tables

    assert "| title | text | YES |  | Project title \\| as shipped |" in replies["columns"]
    assert "(1-1 of 1 matching; 5 columns in all)" in replies["columns"]

    search_lines = [line for line in replies["search"].splitlines() if line.startswith("  - ")]
    assert search_lines == [
        "  - base_airtable_disco_sync.signups.signup_email text [per-base sync]",
        "  - base_airtable_disco_may_7_2025.signups.signup_email text [secondary: dated copy]",
    ]


def _seed_mart_views(server) -> None:
    """A derived_* schema and its marts_* views, as orpheus_engine_dbt/macros/mart_views.sql
    makes them, plus views that are not a plain view of their derived table."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS marts_vdisco, derived_vdisco CASCADE")
        cur.execute("CREATE SCHEMA derived_vdisco")
        cur.execute("CREATE SCHEMA marts_vdisco")
        cur.execute("CREATE TABLE derived_vdisco.projects (id int, title text)")
        cur.execute("INSERT INTO derived_vdisco.projects SELECT g, 't' || g FROM generate_series(1, 400) g")
        cur.execute("ANALYZE derived_vdisco.projects")
        cur.execute("CREATE TABLE derived_vdisco.fresh (id int)")  # never analyzed: reltuples = -1
        cur.execute("CREATE TABLE derived_vdisco.parts (id int, at date) PARTITION BY RANGE (at)")
        cur.execute("CREATE TABLE derived_vdisco.parts_2025 PARTITION OF derived_vdisco.parts "
                    "FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')")
        cur.execute("INSERT INTO derived_vdisco.parts SELECT g, '2025-06-01' FROM generate_series(1, 250) g")
        cur.execute("ANALYZE derived_vdisco.parts_2025")
        cur.execute("CREATE TABLE derived_vdisco.joined (id int)")
        cur.execute("ANALYZE derived_vdisco.joined")
        for name in ("projects", "fresh", "parts"):
            cur.execute(
                f"CREATE VIEW marts_vdisco.{name} WITH (security_invoker = true) "
                f"AS SELECT * FROM derived_vdisco.{name}"
            )
        # Reads a second relation: its rows are not the derived table's.
        cur.execute(
            "CREATE VIEW marts_vdisco.joined AS SELECT j.id, p.title FROM derived_vdisco.joined j "
            "JOIN derived_vdisco.projects p USING (id)"
        )
        # Reads a derived table of another name, and a view over a view.
        cur.execute("CREATE VIEW marts_vdisco.renamed AS SELECT * FROM derived_vdisco.projects")
        cur.execute("CREATE VIEW marts_vdisco.stacked AS SELECT * FROM marts_vdisco.projects")
        # A view outside marts_*.
        cur.execute("CREATE VIEW derived_vdisco.projects_view AS SELECT * FROM derived_vdisco.projects")
        cur.execute("GRANT USAGE ON SCHEMA marts_vdisco, derived_vdisco TO PUBLIC")
        cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA marts_vdisco, derived_vdisco TO PUBLIC")


def test_marts_views_show_their_derived_tables_row_counts(server, monkeypatch):
    """list_tables and search_catalog estimate a marts_* view's rows from its derived_* table."""
    _seed_mart_views(server)

    async def use(database):
        return {
            "marts": await database.list_tables("marts_vdisco"),
            "derived": await database.list_tables("derived_vdisco"),
            "search": await database.search_catalog("projects", prefix="marts_vdisco"),
        }

    as_login = _on_database(server.mcp_url(), monkeypatch, use)
    as_superuser = _on_database(server.admin_url(), monkeypatch, use)
    assert as_login == as_superuser

    marts = {row["table_name"]: (row["kind"], row["approx_rows"]) for row in as_login["marts"]}
    assert marts == {
        "projects": ("v", 400),
        "fresh": ("v", -1),
        "parts": ("v", 250),
        "joined": ("v", None),
        "renamed": ("v", None),
        "stacked": ("v", None),
    }
    derived = {row["table_name"]: (row["kind"], row["approx_rows"]) for row in as_login["derived"]}
    assert derived["projects"] == ("r", 400)
    assert derived["projects_view"] == ("v", None)
    found = {row["table_name"]: row["approx_rows"] for row in as_login["search"]["tables"]}
    assert found == {"projects": 400}

    try:
        import server as mcp_server
    except ImportError:
        pytest.skip("needs the tool's environment (mcp)")

    async def reply(database):
        monkeypatch.setattr(mcp_server, "get_database", lambda: database)
        return (await mcp_server.call_tool("list_tables", {"schema_name": "marts_vdisco"}))[0].text

    text = _on_database(server.mcp_url(), monkeypatch, reply)
    assert "  - projects (view, ~400 rows, 2 cols)" in text
    assert "  - fresh (view, ? rows, 1 cols)" in text
    assert "  - joined (view, 2 cols)" in text
    assert "a marts_* view shows its derived_* table's" in text


PHRASE_SCHEMAS = (
    "base_airtable_unified_ysws_projects_db", "base_airtable_phrase_sync", "base_airtable_phrase_sync_may_7_2025",
    "base_orchard_phrase", "derived_phrase_hackatime", "marts_phrase_hackatime",
)


def _seed_phrase_search(server) -> None:
    """The canonical approved_projects table among synced copies, a camel-case
    program table, and a documented Hackatime-like mart whose names do not say
    'coding hours' but whose comments do."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {', '.join(PHRASE_SCHEMAS)} CASCADE")
        for schema in PHRASE_SCHEMAS:
            cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(
            "COMMENT ON SCHEMA base_airtable_phrase_sync IS "
            "'Airtable base Phrase (appTEST0000000002), synced by airtable_sync.'"
        )
        cur.execute(
            "COMMENT ON SCHEMA base_airtable_phrase_sync_may_7_2025 IS "
            "'Airtable base Phrase (May 7, 2025) (appTEST0000000003), synced by airtable_sync.'"
        )
        for schema in PHRASE_SCHEMAS[:3]:
            cur.execute(f"CREATE TABLE {schema}.approved_projects (record_id text, email text)")
        cur.execute('CREATE TABLE base_orchard_phrase."ApprovedProject" (id int)')
        # An Airtable id in a comment must not match a word inside it.
        cur.execute(
            "COMMENT ON COLUMN base_airtable_phrase_sync.approved_projects.email IS "
            "'Author email. airtable_field_id=fldlTxyz0000000'"
        )
        cur.execute(
            "COMMENT ON COLUMN base_airtable_phrase_sync.approved_projects.record_id IS "
            "'Airtable record id, loaded by dlt.'"
        )
        cur.execute(
            "CREATE TABLE derived_phrase_hackatime.daily_activity "
            "(hackatime_user_id int, activity_date date, hackatime_hours numeric)"
        )
        cur.execute(
            "CREATE TABLE derived_phrase_hackatime.program_totals (program text, ships int)"
        )
        for name in ("daily_activity", "program_totals"):
            cur.execute(
                f"CREATE VIEW marts_phrase_hackatime.{name} WITH (security_invoker = true) "
                f"AS SELECT * FROM derived_phrase_hackatime.{name}"
            )
        for schema, kind in (("derived_phrase_hackatime", "TABLE"), ("marts_phrase_hackatime", "VIEW")):
            cur.execute(
                f"COMMENT ON {kind} {schema}.daily_activity IS "
                "'Coding hours per user per day, from coding heartbeats.'"
            )
            cur.execute(
                f"COMMENT ON COLUMN {schema}.daily_activity.hackatime_hours IS "
                "'Coding hours that day, rounded to 0.01.'"
            )
            cur.execute(
                f"COMMENT ON {kind} {schema}.program_totals IS 'Approved projects (ships) per program.'"
            )
        cur.execute(f"GRANT USAGE ON SCHEMA {', '.join(PHRASE_SCHEMAS)} TO PUBLIC")
        for schema in PHRASE_SCHEMAS:
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO PUBLIC")


def test_search_catalog_finds_phrases_and_descriptions(server, monkeypatch):
    """'Approved projects' finds approved_projects, 'coding hours' the documented
    activity mart, and exact names still rank first."""
    _seed_phrase_search(server)

    async def use(database):
        return {
            search: await database.search_catalog(search)
            for search in ("Approved projects", "approved_projects", "coding hours", "hours coding")
        } | {
            "dlt": await database.search_catalog("dlt", schema_name="base_airtable_phrase_sync"),
            "_dlt": await database.search_catalog("_dlt", schema_name="base_airtable_phrase_sync"),
        }

    as_login = _on_database(server.mcp_url(), monkeypatch, use)
    as_superuser = _on_database(server.admin_url(), monkeypatch, use)
    assert as_login == as_superuser

    def ours(rows, *keys):
        """Our rows, in the order the reply shows them (SQL's coarse order, refined)."""
        ranked = discovery._rank_catalog_rows(rows)
        return [tuple(r[k] for k in keys) for r in ranked if r["schema_name"] in PHRASE_SCHEMAS]

    phrase = as_login["Approved projects"]
    assert ours(phrase["tables"], "schema_name", "table_name", "quality") == [
        # by schema tier, exact names first; the camel-case name matches word by word
        ("base_airtable_unified_ysws_projects_db", "approved_projects", 0),
        ("base_airtable_phrase_sync", "approved_projects", 0),
        ("base_orchard_phrase", "ApprovedProject", 3),
        ("base_airtable_phrase_sync_may_7_2025", "approved_projects", 0),
        # a mart whose comment says it ranks after every name match
        ("marts_phrase_hackatime", "program_totals", 4),
        ("derived_phrase_hackatime", "program_totals", 4),
    ]
    assert ours(phrase["tables"], "description")[4] == ("Approved projects (ships) per program.",)

    # The identifier search ranks the names as before and has no word-by-word match.
    exact = as_login["approved_projects"]
    assert ours(exact["tables"], "table_name", "quality")[0] == ("approved_projects", 0)
    assert ("ApprovedProject",) not in ours(exact["tables"], "table_name")
    assert exact["tables"][0]["schema_name"] == "base_airtable_unified_ysws_projects_db"
    # SQL fetches name matches before description matches, so a fetch limit keeps the former.
    qualities = [r["quality"] for r in phrase["tables"]]
    assert qualities.index(4) > max(i for i, q in enumerate(qualities) if q < 4)

    coding = as_login["coding hours"]
    assert ours(coding["tables"], "schema_name", "table_name", "quality") == [
        ("marts_phrase_hackatime", "daily_activity", 4),
        ("derived_phrase_hackatime", "daily_activity", 4),
    ]
    assert ours(coding["columns"], "schema_name", "column_name", "description") == [
        ("marts_phrase_hackatime", "hackatime_hours", "Coding hours that day, rounded to 0.01."),
        ("derived_phrase_hackatime", "hackatime_hours", "Coding hours that day, rounded to 0.01."),
    ]
    # A word matches the start of a comment word, never the inside of an Airtable id.
    assert ours(as_login["dlt"]["columns"], "column_name", "quality") == [("record_id", 4)]
    # A search with an underscore is an identifier: names only, no comments.
    assert as_login["_dlt"]["column_total"] == 0 and as_login["_dlt"]["table_total"] == 0
    # Word order does not matter for a description match.
    assert ours(as_login["hours coding"]["tables"], "table_name") == ours(coding["tables"], "table_name")


# Query execution: keyword columns, truncation, time limits, rename hints.


def test_columns_named_like_keywords_run_end_to_end(server, monkeypatch):
    """owner, comment, lock, load, set and delete are ordinary column names."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE IF NOT EXISTS synced.repositories "
            "(id int, owner text, comment text, lock bool, load int, set text, delete bool)"
        )
        cur.execute("TRUNCATE synced.repositories")
        cur.execute("INSERT INTO synced.repositories VALUES (1, 'org', 'note', false, 3, 'a', false)")

    async def use(database):
        return await database.execute_query(
            "WITH r AS (SELECT owner, comment, lock, load, set, delete FROM synced.repositories) "
            "SELECT owner AS owner, comment, lock, load AS update, set, delete FROM r "
            "ORDER BY owner, update",
            user_info=("Test", "Agent"),
        )

    rows, columns = _on_database(server.mcp_url(), monkeypatch, use)
    assert columns == ["owner", "comment", "lock", "update", "set", "delete"]
    assert rows == [{"owner": "org", "comment": "note", "lock": False, "update": 3,
                     "set": "a", "delete": False}]


@pytest.mark.parametrize("returned, truncated", [(9, False), (10, False), (11, True), (500, True)])
def test_truncation_tells_exactly_the_limit_from_more(server, monkeypatch, returned, truncated):
    async def use(database):
        return await database.execute_query(
            f"SELECT g FROM generate_series(1, {returned}) g", max_rows=10
        )

    result = _on_database(server.mcp_url(), monkeypatch, use)
    rows, _ = result
    assert len(rows) == min(returned, 10)
    assert result.truncated is truncated


def test_statement_timeout_cancels_a_slow_query_server_side(server, monkeypatch, caplog):
    monkeypatch.setattr(warehouse_db, "STATEMENT_TIMEOUT_SECONDS", 0.5)

    async def use(database):
        started = time.monotonic()
        with pytest.raises(errors.QueryCanceled) as raised:
            await database._run("SELECT pg_sleep(5)", None, 10)
        return time.monotonic() - started, raised.value

    elapsed, error = _on_database(server.mcp_url(), monkeypatch, use)
    assert elapsed < 3
    assert "statement timeout" in error.diag.message_primary
    assert _retries(caplog) == 0


def test_request_deadline_shortens_the_statement_timeout(server, monkeypatch):
    """Under query_deadline(), PostgreSQL cancels the query before the deadline passes."""

    async def use(database):
        started = time.monotonic()
        with warehouse_db.query_deadline(2.5):
            with pytest.raises(errors.QueryCanceled):
                await database._run("SELECT pg_sleep(10)", None, 10)
            elapsed = time.monotonic() - started
            # A nested deadline never extends the outer one.
            with warehouse_db.query_deadline(10):
                with pytest.raises(warehouse_db.QueryTimeout):
                    await database._run("SELECT 1 AS ok", None, 10)
        # The pooled connection is still usable afterwards.
        rows, _ = await database._run("SELECT 1 AS ok", None, 10)
        return elapsed, rows

    elapsed, rows = _on_database(server.mcp_url(), monkeypatch, use)
    assert elapsed < 4
    assert rows == [{"ok": 1}]


def test_no_time_left_fails_fast_without_querying(server, monkeypatch):
    async def use(database):
        with warehouse_db.query_deadline(0.5):
            with pytest.raises(warehouse_db.QueryTimeout):
                await database._run("SELECT 1", None, 10)

    _on_database(server.mcp_url(), monkeypatch, use)


def test_missing_pre_phase_2_names_get_a_rename_hint(server, monkeypatch):
    """The real PostgreSQL messages for old names are the ones rename_hint reads."""
    import schema_renames

    async def use(database):
        errors_seen = []
        for sql in (
            "SELECT * FROM loops.audience",
            "SELECT * FROM warehouse_metadata.mirror_freshness",
            "SELECT hcb.missing_function()",
        ):
            with pytest.raises(psycopg.Error) as raised:
                await database.execute_query(sql)
            errors_seen.append((raised.value.sqlstate, raised.value.diag.message_primary))
        return errors_seen

    seen = _on_database(server.mcp_url(), monkeypatch, use)
    hints = [schema_renames.rename_hint(state, message) for state, message in seen]
    assert "base_loops.audience" in hints[0]
    assert "marts_ops.mirror_freshness" in hints[1]
    assert seen[2][0] == "3F000" and '"base_hcb"' in hints[2]


def test_query_tool_replies_explain_timeouts_and_renames(server, monkeypatch):
    """End to end through the server: a timeout and an old schema name."""
    try:
        import server as mcp_server
    except ImportError:
        pytest.skip("needs the tool's environment (mcp)")
    monkeypatch.setattr(warehouse_db, "STATEMENT_TIMEOUT_SECONDS", 0.5)

    async def use(database):
        monkeypatch.setattr(mcp_server, "get_database", lambda: database)
        # pg_sleep is refused by validate_sql; a heavy cross join is not.
        slow = await mcp_server.call_tool("query", {
            "sql": "SELECT count(*) FROM generate_series(1, 100000) a, generate_series(1, 100000) b"
        })
        renamed = await mcp_server.call_tool("query", {"sql": "SELECT * FROM loops.audience"})
        return slow[0].text, renamed[0].text

    slow, renamed = _on_database(server.mcp_url(), monkeypatch, use)
    assert slow.startswith("Query timed out")
    assert "base_loops.audience" in renamed and "does not exist" in renamed


def test_list_columns_and_describe_schema_return_the_warehouse_documentation(server, monkeypatch):
    """Table and column comments (orpheus_engine_dbt/macros/warehouse_docs.sql) reach the
    tool through its own login. test_list_columns_docs.py checks how the tool prints them."""
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS synced.documented (id int, amount_cents int, note text)")
        cur.execute("COMMENT ON TABLE synced.documented IS 'One row per order. Join on id.'")
        cur.execute("COMMENT ON COLUMN synced.documented.amount_cents IS 'Signed cents; divide by 100.'")

    async def use(database):
        return (
            await database.list_columns("synced", "documented"),
            await database.list_columns("synced", "documented", offset=1, limit=1),
            await database.list_columns("synced", "with_default"),
            await database.describe_schema("synced"),
        )

    cols, page, plain, described = _on_database(server.mcp_url(), monkeypatch, use)
    col_list, total = cols
    assert total == 3
    assert cols.table_comment == "One row per order. Join on id."
    assert [(c["column_name"], c["column_comment"]) for c in col_list] == [
        ("id", None), ("amount_cents", "Signed cents; divide by 100."), ("note", None),
    ]
    assert [(c["column_name"], c["column_comment"]) for c in page[0]] == [
        ("amount_cents", "Signed cents; divide by 100."),
    ]
    assert plain.table_comment is None
    assert all(c["column_comment"] is None for c in plain[0])
    assert "One row per order. Join on id." in described
    assert "- amount_cents: Signed cents; divide by 100." in described


def _seed_freshness_sources(server) -> None:
    """Tables of every kind a query can read, and freshness rows for them.

    - base_orchard_demo.users syncs (its own time is old, its database's cycle is
      recent); base_orchard_demo.orders is drift_paused (_seed_orchard_sync_table_status).
    - base_airtable_beta.members syncs but last synced two hours ago: stale.
    - derived_demo.model_a is a dbt model, read through the marts_demo.model_a view.
    - reports.paused_orders is a plain view over the paused Orchard table.
    - synced.with_default has no freshness row: unknown.
    """
    from datetime import datetime, timedelta, timezone

    from orpheus_engine.defs.freshness.definitions import AssetFreshnessSpec, write_mirror_freshness

    _seed_orchard_sync_table_status(server)
    now = datetime.now(timezone.utc)
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_airtable_beta")
        cur.execute("CREATE TABLE IF NOT EXISTS base_airtable_beta.members (id int)")
        cur.execute(
            "CREATE TABLE IF NOT EXISTS ops.airtable_sync_table_status ("
            "base_id TEXT NOT NULL, table_id TEXT NOT NULL, base_name TEXT, table_name TEXT, "
            "sync_status TEXT NOT NULL, status_reason TEXT, drift_detected_at TIMESTAMPTZ, "
            "excluded_fields TEXT[] NOT NULL DEFAULT '{}', redacted_fields TEXT[] NOT NULL DEFAULT '{}', "
            "last_synced_at TIMESTAMPTZ, PRIMARY KEY (base_id, table_id))"
        )
        cur.execute(
            "CREATE TABLE IF NOT EXISTS ops.airtable_sync_state ("
            "base_id TEXT NOT NULL, table_id TEXT NOT NULL, target_schema TEXT, target_table TEXT, "
            "last_synced_at TIMESTAMPTZ, PRIMARY KEY (base_id, table_id))"
        )
        cur.execute("DELETE FROM ops.airtable_sync_state WHERE base_id = 'appBeta000001'")
        cur.execute("DELETE FROM ops.airtable_sync_table_status WHERE base_id = 'appBeta000001'")
        cur.execute(
            "INSERT INTO ops.airtable_sync_state (base_id, table_id, target_schema, target_table, last_synced_at) "
            "VALUES ('appBeta000001', 'tblMembers02', 'base_airtable_beta', 'members', %s)",
            (now - timedelta(hours=2),),
        )
        cur.execute(
            "INSERT INTO ops.airtable_sync_table_status (base_id, table_id, sync_status) "
            "VALUES ('appBeta000001', 'tblMembers02', 'syncing')"
        )
        cur.execute("CREATE SCHEMA IF NOT EXISTS derived_demo")
        cur.execute("CREATE SCHEMA IF NOT EXISTS marts_demo")
        cur.execute("CREATE TABLE IF NOT EXISTS derived_demo.model_a (id int)")
        cur.execute(
            "CREATE OR REPLACE VIEW marts_demo.model_a WITH (security_invoker = true) "
            "AS SELECT * FROM derived_demo.model_a"
        )
        cur.execute("CREATE SCHEMA IF NOT EXISTS reports")
        cur.execute(
            "CREATE OR REPLACE VIEW reports.paused_orders WITH (security_invoker = true) "
            "AS SELECT * FROM base_orchard_demo.orders"
        )
    specs = [
        AssetFreshnessSpec(
            "base_orchard_demo", "orchard_sync/base_orchard_demo", "orchard_sync",
            "orchard_data_sync_sensor", 5, 120,
            table_status_counts=(("syncing", 1), ("drift_paused", 1)),
        ),
        AssetFreshnessSpec(
            "base_airtable_beta", "airtable_sync/base_airtable_beta", "airtable_sync",
            "airtable_warm_cold_schedule", 5, 30,
        ),
        AssetFreshnessSpec("derived_demo", "demo_analytics/model_a", "dbt", "dbt_6h_schedule", 360, 720),
        AssetFreshnessSpec("marts_demo", "demo_analytics/model_a", "dbt", "dbt_6h_schedule", 360, 720),
    ]
    with server.admin() as conn:
        write_mirror_freshness(
            conn,
            specs,
            {
                "orchard_sync/base_orchard_demo": now - timedelta(minutes=10),
                "airtable_sync/base_airtable_beta": now - timedelta(hours=2),
                "demo_analytics/model_a": now - timedelta(hours=1),
            },
            recorded_at=now,
        )


FRESHNESS_SOURCES_SQL = """
    -- every kind of source at once
    WITH m AS (SELECT count(*) AS n FROM marts_demo.model_a)
    SELECT m.n, (SELECT count(*) FROM reports.paused_orders) AS orders,
           count(u.id) AS users, count(b.id) AS members, count(w.id) AS defaults
    FROM m
    CROSS JOIN base_orchard_demo.users u
    LEFT JOIN base_airtable_beta.members b ON b.id = u.id
    LEFT JOIN synced.with_default w ON w.id = u.id
    GROUP BY m.n
"""


def test_query_freshness_reads_every_source_through_the_tools_login(server, monkeypatch):
    """The plan names the tables behind views and CTEs; the tool's own login reads
    their freshness from marts_ops and the native syncs' ops status tables."""
    from datetime import timedelta

    import freshness

    _seed_freshness_sources(server)

    async def use(database):
        return await freshness.lookup_freshness(database, FRESHNESS_SOURCES_SQL)

    report = _on_database(server.mcp_url(), monkeypatch, use)
    by_name = {source.name: source for source in report.sources}
    assert set(by_name) == {
        "derived_demo.model_a",
        "base_orchard_demo.orders",
        "base_orchard_demo.users",
        "base_airtable_beta.members",
        "synced.with_default",
    }
    assert (by_name["base_orchard_demo.orders"].status, by_name["base_orchard_demo.orders"].basis) == ("paused", "table")
    assert "drift_paused" in by_name["base_orchard_demo.orders"].note
    # Judged by its database's last clean cycle, not its own old timestamp.
    users = by_name["base_orchard_demo.users"]
    assert (users.status, users.basis) == ("fresh", "table")
    assert report.checked_at - users.last_synced_at < timedelta(hours=1)
    assert by_name["base_airtable_beta.members"].status == "stale"
    assert (by_name["derived_demo.model_a"].status, by_name["derived_demo.model_a"].basis) == ("fresh", "model")
    assert by_name["synced.with_default"].status == "unknown"
    assert report.checked_at is not None

    text = freshness.format_freshness(report)
    assert text.startswith("Data freshness (checked ")
    assert "WARNING: 3 of 5 source tables this query read are not known to be current" in text
    assert "- base_orchard_demo.orders: PAUSED, last synced " in text
    assert "- base_airtable_beta.members: STALE, last synced " in text
    assert "- synced.with_default: UNKNOWN, last sync time unknown." in text
    assert "- derived_demo.model_a: fresh, last built " in text


def test_query_reply_reports_freshness_end_to_end(server, monkeypatch):
    """Through the server: a query that succeeds still warns that a table it read is paused."""
    try:
        import server as mcp_server
    except ImportError:
        pytest.skip("needs the tool's environment (mcp)")
    _seed_freshness_sources(server)

    async def use(database):
        monkeypatch.setattr(mcp_server, "get_database", lambda: database)
        paused = await mcp_server.call_tool(
            "query", {"sql": "SELECT count(*) AS n FROM reports.paused_orders"}
        )
        fresh = await mcp_server.call_tool(
            "query", {"sql": "SELECT count(*) AS n FROM marts_demo.model_a"}
        )
        nothing = await mcp_server.call_tool("query", {"sql": "SELECT 1 AS one"})
        explained = await mcp_server.call_tool(
            "query", {"sql": "EXPLAIN SELECT * FROM base_orchard_demo.orders"}
        )
        return paused[0].text, fresh[0].text, nothing[0].text, explained[0].text

    paused, fresh, nothing, explained = _on_database(server.mcp_url(), monkeypatch, use)
    assert "Total rows: 1" in paused
    assert "WARNING: 1 of 1 source table" in paused
    assert "base_orchard_demo.orders: PAUSED" in paused
    assert paused.index("Data freshness") < paused.index("Preview (")
    assert "derived_demo.model_a: fresh, last built" in fresh and "WARNING" not in fresh
    assert "Data freshness" not in nothing
    assert "Data freshness" not in explained


def test_superseded_orchard_copies_through_the_tools_own_login(server, monkeypatch):
    """The MCP's psycopg 3 copy of the orphan check, on the sync's real ops tables."""
    from orpheus_engine.defs.orchard_sync.catalog import ensure_catalog_schema
    from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema
    from orpheus_engine_tests import test_orchard_superseded as engine_tests

    _seed_orchard_sync_table_status(server)
    with server.admin() as conn:
        ensure_orchard_sync_schema(conn)
        ensure_catalog_schema(conn)
        engine_tests._seed(conn, "db-mcp-moved", "base_orchard_kilo_kilo_db", "base_orchard_kilo")
        engine_tests._seed(
            conn, "db-mcp-review", "base_orchard_lima_lima_db", "base_orchard_lima",
            old_tables={"users": ["id"], "extra": ["id"]}, new_tables={"users": ["id"]},
        )

    async def use(database):
        orphans = await database.orphan_orchard_schemas()
        entries = {e.name: e for e in await database.list_schema_entries()}
        return orphans, entries

    orphans, entries = _on_database(server.mcp_url(), monkeypatch, use)
    moved = orphans["base_orchard_kilo_kilo_db"]
    assert moved.superseded and moved.replacement == "base_orchard_kilo"
    review = orphans["base_orchard_lima_lima_db"]
    assert not review.superseded and "1 table missing from the replacement" in review.reasons
    assert entries["base_orchard_kilo_kilo_db"].superseded
    assert entries["base_orchard_lima_lima_db"].orphan is review
    assert entries["base_orchard_kilo"].orphan is None


# --- The timeline, discovery and error hints on a real plan and catalog ------------------


def _seed_timeline(server):
    """marts_timeline as orpheus_engine/timeline installs it: a security_invoker view
    over the PL/pgSQL events_for, compiled from ops.timeline_mappings."""
    from orpheus_engine.timeline import compiler, manage

    _seed_freshness_sources(server)
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        for ddl in manage.TABLE_DDL:
            cur.execute(ddl)
        cur.execute("DELETE FROM ops.timeline_mappings")
        rows = (
            ("demo", "active", ["base_orchard_demo.users", "base_airtable_beta.members"]),
            ("third", "active", ["base_orchard_demo.orders"]),
            ("paused", "paused", ["synced.with_default"]),
        )
        for program, status, relations in rows:
            cur.execute(
                "INSERT INTO ops.timeline_mappings (program, status, version, spec_json, spec_sha256, "
                "schema_fingerprints, ops_run_ref, applied_by) "
                "VALUES (%s, %s, 1, '{}', repeat('a', 64), %s::jsonb, 'test', 'test')",
                (program, status, "{" + ", ".join(f'"{r}": {{}}' for r in relations) + "}"),
            )
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {compiler.SCHEMA}")
        sql, _ = compiler.compile_function([])
        cur.execute(sql)
        cur.execute(
            f"CREATE OR REPLACE VIEW {compiler.VIEW} WITH (security_invoker = true) "
            f"AS SELECT * FROM {compiler.FUNCTION}()"
        )
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_tl_noise")
        cur.execute("CREATE TABLE IF NOT EXISTS base_tl_noise.project_timeline (id int)")


def test_timeline_queries_report_the_mapped_sources_and_point_at_events_for(server, monkeypatch):
    import freshness

    _seed_timeline(server)

    async def use(database):
        return (
            await freshness.lookup_freshness(database, "SELECT count(*) FROM marts_timeline.events"),
            await freshness.lookup_freshness(
                database, "SELECT * FROM marts_timeline.events WHERE program = 'demo' AND kind = 'x'"),
            await freshness.lookup_freshness(
                database, "SELECT * FROM marts_timeline.events_for('third', NULL, now() - interval '1 day')"),
        )

    every, demo, third = _on_database(server.mcp_url(), monkeypatch, use)
    assert every.timeline and not every.notes
    # Active mappings only; the paused one's table is not a source.
    assert {s.name for s in every.sources} == {
        "base_orchard_demo.users", "base_airtable_beta.members", "base_orchard_demo.orders"}
    assert {s.name for s in demo.sources} == {"base_orchard_demo.users", "base_airtable_beta.members"}
    assert demo.notes and "marts_timeline.events_for('demo', NULL, NULL)" in demo.notes[0]
    assert {s.name for s in third.sources} == {"base_orchard_demo.orders"} and not third.notes
    text = freshness.format_freshness(every)
    assert "- base_orchard_demo.orders: PAUSED" in text
    assert "marts_timeline builds its events from these source tables" in text


def test_search_for_a_schema_name_finds_its_tables_first(server, monkeypatch):
    _seed_timeline(server)

    async def use(database):
        return await database.search_catalog("timeline")

    result = _on_database(server.mcp_url(), monkeypatch, use)
    ranked = [(r["schema_name"], r["table_name"]) for r in
              discovery._rank_catalog_rows(result["tables"], search="timeline", tables=True)]
    # marts_timeline.events has no comment here: only the schema-name match finds it.
    assert ranked[0] == ("marts_timeline", "events")
    assert ("base_tl_noise", "project_timeline") in ranked


def test_query_errors_get_hints_from_the_callers_catalog(server, monkeypatch):
    try:
        import server as mcp_server
    except ImportError:
        pytest.skip("needs the tool's environment (mcp)")
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_airtable_hints")
        cur.execute(
            "CREATE TABLE IF NOT EXISTS base_airtable_hints.projects "
            "(record_id text, authors jsonb, reviewer_emails text, _synced_at timestamptz)"
        )

    async def use(database):
        monkeypatch.setattr(mcp_server, "get_database", lambda: database)
        replies = {}
        for key, sql in {
            "column": "SELECT nte FROM synced.with_default",
            "text_lookup": "SELECT * FROM base_airtable_hints.projects__reviewer_emails",
            "jsonb_link": "SELECT * FROM base_airtable_hints.projects__authors",
            "dlt": "SELECT p._dlt_id FROM base_airtable_hints.projects p",
        }.items():
            replies[key] = (await mcp_server.call_tool("query", {"sql": sql}))[0].text
        return replies

    replies = _on_database(server.mcp_url(), monkeypatch, use)
    assert replies["column"].startswith('Database error: column "nte" does not exist')
    assert "Hint: synced.with_default has no column 'nte'. Its columns (closest first): note, " in replies["column"]
    assert "jsonb_array_elements_text(reviewer_emails::jsonb), first value (reviewer_emails::jsonb)->>0" in (
        replies["text_lookup"])
    assert "jsonb_array_elements_text(authors), first value authors->>0" in replies["jsonb_link"]
    assert "No dlt columns here since 2026-12-11: join on record_id" in replies["dlt"]
