"""Scoped callers on a real Postgres with the real per-person roles.

The cluster is built the way production is: orpheus_engine_tests/test_warehouse_access.py's
harness creates the sync login, the mirrored and closed schemas, the roles from
scripts/provision_warehouse_mcp_scoped_login.py and marts_timeline; the real
warehouse_access reconcile then creates each person's wh_u_ role. warehouse-mcp's
Database connects twice, like production: a full login with pg_read_all_data (as
hc_warehouse_mcp) and hc_warehouse_mcp_scoped.

It needs the repo-root environment (psycopg2, dagster) and warehouse-mcp's own
packages, so run it from the repo root:

    uv run --frozen --extra dev --with 'psycopg[binary]==3.3.4' --with psycopg-pool==3.3.1 \\
        --with mcp==1.30.0 --with pglast==7.25 pytest warehouse-mcp/test_scoped_db.py

Every address is made up.
"""

from __future__ import annotations

import asyncio
import importlib.util
import re
import sys
from pathlib import Path

import pytest

pytest.importorskip("psycopg_pool")
for _root_only in ("psycopg2", "dagster"):
    if importlib.util.find_spec(_root_only) is None:
        pytest.skip(
            f"needs the repo-root environment ({_root_only} is not installed); "
            "run it from the repo root as the module docstring shows",
            allow_module_level=True,
        )

import psycopg  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import db as warehouse_db  # noqa: E402
import freshness  # noqa: E402
from orpheus_engine.defs.warehouse_access.reconcile import (  # noqa: E402
    LOGIN_ROLE,
    OWNER_ROLE,
    SELECT_ROLE,
    role_name_for,
)
from orpheus_engine_tests import local_postgres  # noqa: E402
from orpheus_engine_tests.test_warehouse_access import (  # noqa: E402
    ALPHA, BETA, ONE, SHARED, SHARED_OWNER, YSWS, _setup,
)
from scoped import (  # noqa: E402
    DENIED_NO_ROLE,
    DENIED_NOT_CONFIGURED,
    DENIED_STALE,
    SCOPED_NOT_FOUND,
    ScopedAccess,
    ScopedAccessDenied,
    ScopedNotPermitted,
    use_scope,
)

ERIN = "erin@example.com"
FULL_LOGIN = "hc_warehouse_mcp"
SLACK = "base_slack"
# Everything Erin must never see, named or not.
CLOSED = ("base_hcb", SLACK, "ops", "private", "marts_finance", BETA, ONE, "base_airtable_audit_logs", "marts_ops")
ERIN_SCHEMAS = frozenset({ALPHA, YSWS, SHARED})


@pytest.fixture(scope="module")
def wh(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("PostgreSQL server binaries are not installed")
    pg = local_postgres.start(tmp_path_factory.mktemp("scoped") / "pg")
    try:
        warehouse = _setup(pg)
        warehouse.run(
            f"CREATE SCHEMA {SLACK}; CREATE TABLE {SLACK}.t (id int); INSERT INTO {SLACK}.t VALUES (1);"
            f"CREATE TABLE {ALPHA}.projects (id int, \"createdAt\" timestamptz);"
            f"INSERT INTO {ALPHA}.projects VALUES (1, now()), (2, now());"
            f"COMMENT ON SCHEMA {ALPHA} IS 'Alpha program database';"
            f"COMMENT ON TABLE {ALPHA}.projects IS 'One row per project';",
            user=OWNER_ROLE,
        )
        # A non-security-invoker view in the shared schema that reads a closed schema
        # with its owner's rights, so plans and errors could name base_hcb.
        warehouse.run(f"GRANT USAGE ON SCHEMA base_hcb TO {SHARED_OWNER}; GRANT SELECT ON base_hcb.t TO {SHARED_OWNER};", user=OWNER_ROLE)
        warehouse.run(
            f"CREATE VIEW {SHARED}.hcb_view AS SELECT id FROM base_hcb.t;"
            f"GRANT SELECT ON {SHARED}.hcb_view TO {SELECT_ROLE};",
            user=SHARED_OWNER,
        )
        warehouse.run(
            f"CREATE ROLE {FULL_LOGIN} LOGIN; GRANT pg_read_all_data TO {FULL_LOGIN};"
            "CREATE SCHEMA marts_ops;"
            "CREATE TABLE marts_ops.mirror_freshness (schema_name text, status text, last_synced_at timestamptz,"
            " stale_after_minutes int, untracked_reason text);"
            "CREATE TABLE marts_ops.asset_freshness (asset_key text, status text, last_synced_at timestamptz,"
            " schema_name text, sync_type text);"
            f"INSERT INTO marts_ops.mirror_freshness VALUES ('{ALPHA}', 'fresh', now(), 60, NULL),"
            " ('base_hcb', 'stale', now() - interval '3 days', 60, NULL),"
            f" ('{SHARED}', 'untracked', NULL, NULL, 'Built from base_hcb and base_slack by the timeline');"
        )
        warehouse.grant("orchard", ERIN, "database", "db-alpha", "project_member", schema=ALPHA, role="admin")
        warehouse.grant("airtable", ERIN, "base", "appYsws", "base_collaborator", role="read")
        warehouse.grant("airtable", "alice@example.com", "base", "appOne", "base_collaborator", role="read")
        assert warehouse.reconcile().status == "success"
        warehouse.pg = pg
        yield warehouse
    finally:
        pg.stop()


def database(wh, monkeypatch, *, scoped_url=True, scoped_user=LOGIN_ROLE):
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", wh.pg.dsn("wh", user=FULL_LOGIN))
    monkeypatch.delenv("WAREHOUSE_MCP_SCOPED_URL", raising=False)
    if scoped_url:
        monkeypatch.setenv("WAREHOUSE_SCOPED_URL", wh.pg.dsn("wh", user=scoped_user))
    else:
        monkeypatch.delenv("WAREHOUSE_SCOPED_URL", raising=False)
    return warehouse_db.Database()


def run(wh, monkeypatch, work, **kwargs):
    async def main():
        db = database(wh, monkeypatch, **kwargs)
        await db.open()
        try:
            return await work(db)
        finally:
            await db.close()

    return asyncio.run(main())


def leaks(text: str) -> list[str]:
    return [name for name in CLOSED if re.search(rf"(?<![A-Za-z0-9_]){name}(?![A-Za-z0-9_])", text)]


# --- Who is scoped to what ---------------------------------------------------------------


def test_scope_is_the_reconciled_schemas_plus_the_timeline(wh, monkeypatch):
    async def work(db):
        scope = await db.resolve_scope(ERIN.upper() + " ")
        assert scope.role_name == role_name_for(ERIN)
        assert scope.schemas == ERIN_SCHEMAS
        assert db.scoped_status == "ok"

    run(wh, monkeypatch, work)


def test_unset_scoped_url_denies_scoped_callers(wh, monkeypatch):
    async def work(db):
        assert db.scoped_status == "unconfigured"
        with pytest.raises(ScopedAccessDenied, match="not available on this server") as caught:
            await db.resolve_scope(ERIN)
        assert str(caught.value) == DENIED_NOT_CONFIGURED
        # Nothing falls back to the full login, even with a scope in hand.
        with use_scope(ScopedAccess(role_name_for(ERIN), ERIN_SCHEMAS)):
            with pytest.raises(ScopedAccessDenied):
                await db.execute_query(f"SELECT count(*) FROM {ALPHA}.t")

    run(wh, monkeypatch, work, scoped_url=False)


def test_a_scoped_login_that_can_read_everything_is_refused(wh, monkeypatch):
    async def work(db):
        assert db.scoped_status == "refused"
        with pytest.raises(ScopedAccessDenied):
            await db.resolve_scope(ERIN)

    run(wh, monkeypatch, work, scoped_user=FULL_LOGIN)


def test_a_stale_reconcile_denies_scoped_callers(wh, monkeypatch):
    wh.run("UPDATE ops.warehouse_access_reconcile_runs SET finished_at = finished_at - interval '31 minutes'")
    try:
        async def work(db):
            with pytest.raises(ScopedAccessDenied) as caught:
                await db.resolve_scope(ERIN)
            assert str(caught.value) == DENIED_STALE

        run(wh, monkeypatch, work)
    finally:
        wh.run("UPDATE ops.warehouse_access_reconcile_runs SET finished_at = finished_at + interval '31 minutes'")


def test_stale_upstream_denies_scoped_callers(wh, monkeypatch):
    # The Orchard permission sync last succeeded three hours ago, and the last
    # successful reconcile is past 30 minutes old: the next reconcile must not
    # record a fresh success, so scoped callers are refused.
    from orpheus_engine.defs.warehouse_access import reconcile as ra

    runs = "ops.warehouse_access_reconcile_runs"
    syncs = "ops.permission_sync_runs"
    wh.run(f"UPDATE {runs} SET finished_at = finished_at - interval '31 minutes' WHERE status = 'success'")
    wh.run(f"UPDATE {syncs} SET finished_at = finished_at - interval '3 hours' WHERE source_system = 'orchard'")
    try:
        with pytest.raises(ra.UpstreamStaleError, match="upstream_stale:orchard"):
            wh.reconcile()

        async def work(db):
            with pytest.raises(ScopedAccessDenied) as caught:
                await db.resolve_scope(ERIN)
            assert str(caught.value) == DENIED_STALE
            # It names what is measured: the access refresh, not the permission sync.
            assert "refreshed" in DENIED_STALE and "sync has not finished" not in DENIED_STALE
            # Full-access callers are unaffected.
            rows = await db.execute_query(f"SELECT count(*) AS n FROM {ALPHA}.t")
            assert rows

        run(wh, monkeypatch, work)
    finally:
        wh.run(f"UPDATE {syncs} SET finished_at = finished_at + interval '3 hours' WHERE source_system = 'orchard'")
        wh.run(f"UPDATE {runs} SET finished_at = finished_at + interval '31 minutes' WHERE status = 'success'")
    assert wh.reconcile().status == "success"


def test_a_caller_with_no_reconciled_role_is_denied(wh, monkeypatch):
    async def work(db):
        for email in ("nobody@example.com", "dan@example.org"):
            with pytest.raises(ScopedAccessDenied) as caught:
                await db.resolve_scope(email)
            assert str(caught.value) == DENIED_NO_ROLE

    run(wh, monkeypatch, work)


# --- Queries -------------------------------------------------------------------------------


def test_scoped_queries_read_their_schemas_and_nothing_else(wh, monkeypatch):
    async def work(db):
        scope = await db.resolve_scope(ERIN)
        with use_scope(scope):
            for sql in (
                f"SELECT count(*) AS n FROM {ALPHA}.t",
                f'SELECT max("createdAt") AS n FROM {ALPHA}.projects',
                f"SELECT count(*) AS n FROM {YSWS}.t",
                f"SELECT count(*) AS n FROM {SHARED}.t",
                f"SELECT count(*) AS n FROM {SHARED}.events()",
            ):
                rows, _ = await db.execute_query(sql, user_info=("Erin", "Example"))
                assert rows[0]["n"] is not None, sql
            rows, _ = await db.execute_query("SELECT current_user AS who")
            assert rows == [{"who": scope.role_name}]
            for schema in CLOSED:
                with pytest.raises(ScopedNotPermitted):
                    await db.execute_query(f"SELECT * FROM {schema}.t")

    run(wh, monkeypatch, work)


def test_postgres_enforces_the_scope_even_past_the_guard(wh, monkeypatch):
    """Straight to the scoped executor, skipping validate_scoped_sql: Postgres refuses."""

    async def work(db):
        scope = await db.resolve_scope(ERIN)
        for schema in CLOSED:
            with pytest.raises(psycopg.Error) as caught:
                await db._run(f"SELECT * FROM {schema}.t", None, 10, scope=scope)
            assert caught.value.sqlstate in ("42501", "3F000", "42P01"), schema
        # Unqualified names resolve through search_path, which names nothing readable.
        with pytest.raises(psycopg.Error):
            await db._run("SELECT * FROM t", None, 10, scope=scope)
        # Each transaction runs as the role, and the connection goes back as the login.
        rows, _ = await db._run("SELECT current_user AS who", None, 1, scope=scope)
        assert rows == [{"who": scope.role_name}]
        rows, _ = await db._run("SELECT current_user AS who", None, 1)
        assert rows == [{"who": FULL_LOGIN}]
        async with db._scoped_pool.connection() as conn:
            assert (await (await conn.execute("SELECT current_user AS who")).fetchone())["who"] == LOGIN_ROLE
        # A role the login does not hold fails; it never runs as the login instead.
        with pytest.raises(psycopg.Error):
            await db._run("SELECT 1", None, 1, scope=ScopedAccess("wh_u_" + "0" * 16, ERIN_SCHEMAS))

    run(wh, monkeypatch, work)


def test_missing_and_unpermitted_schemas_fail_identically_through_the_server(wh, monkeypatch):
    server = pytest.importorskip("server")
    replies = []

    async def work(db):
        monkeypatch.setattr(server, "get_database", lambda: db)
        identity = {"subject": "erin", "email": ERIN, "first_name": "Erin", "last_name": "Example",
                    "access_level": "scoped", "access_epoch": 1, "effective_access_level": "scoped"}
        token = server._current_identity.set(identity)
        try:
            for sql in (
                "SELECT * FROM base_hcb.t",
                "SELECT * FROM base_no_such_schema.t",
                f"SELECT * FROM {ALPHA}.no_such_table",
                f"SELECT * FROM {BETA}.t",
                "SELECT * FROM t",
                "SELECT * FROM no_such_table",
            ):
                replies.append((await server.call_tool("query", {"sql": sql}))[0].text)
            # Object-identifier array types look names (or OIDs) up in the catalog
            # without a privilege check; the guard refuses them from the text alone.
            for sql in (
                "SELECT '{base_hcb}'::_regnamespace",
                "SELECT '{base_no_such_schema}'::_regnamespace",
                "SELECT ARRAY[16384]::oid[]::_regnamespace",
                "SELECT '{wh_u_0000000000000000}'::_regrole",
            ):
                refused.append((await server.call_tool("query", {"sql": sql}))[0].text)
        finally:
            server._current_identity.reset(token)

    refused = []
    run(wh, monkeypatch, work)
    assert len(set(replies)) == 1, replies
    assert SCOPED_NOT_FOUND in replies[0]
    assert all(reply.startswith("SQL validation error: ") for reply in refused), refused
    # Closed, missing and by-OID lookups get the same refusal.
    assert len(set(refused[:3])) == 1, refused
    for reply in refused:
        assert "base_hcb" not in reply and "base_no_such_schema" not in reply, reply


# --- Discovery -------------------------------------------------------------------------------


def test_catalog_tools_list_only_the_scope(wh, monkeypatch):
    async def work(db):
        scope = await db.resolve_scope(ERIN)
        with use_scope(scope):
            names = {entry.name for entry in await db.list_schema_entries()}
            assert names == ERIN_SCHEMAS
            assert set(await db.list_schemas()) == ERIN_SCHEMAS

            tables = await db.list_tables(ALPHA)
            assert {row["table_name"] for row in tables} == {"t", "projects"}
            for schema in CLOSED:
                assert await db.list_tables(schema) is None
                assert await db.list_tables(schema) == await db.list_tables("base_no_such_schema")
                assert list(await db.list_columns(schema, "t")) == [[], 0]
                assert await db.describe_schema(schema) == f"Schema '{schema}' not found or has no tables."
                assert await db._fetch_orchard_table_statuses(schema) == []
                assert await db._fetch_airtable_table_statuses(schema) == []
            columns, total = await db.list_columns(ALPHA, "projects")
            assert total == 2 and {c["column_name"] for c in columns} == {"id", "createdAt"}

            found = await db.search_catalog("t")
            schemas = {row["schema_name"] for row in found["tables"] + found["columns"]}
            assert schemas and schemas <= ERIN_SCHEMAS
            hidden = await db.search_catalog("t", schema_name="base_hcb")
            assert hidden == {"tables": [], "table_total": 0, "columns": [], "column_total": 0}

            described = await db.describe_schema(ALPHA)
            assert "One row per project" in described and "Sample data" in described
            assert not leaks(described)
            described = await db.describe_schema(SHARED)
            assert not leaks(described)

    run(wh, monkeypatch, work)


def test_full_callers_still_see_everything(wh, monkeypatch):
    async def work(db):
        names = {entry.name for entry in await db.list_schema_entries()}
        assert {"base_hcb", SLACK, BETA, ONE} <= names
        rows, _ = await db.execute_query("SELECT count(*) AS n FROM base_hcb.t")
        assert rows == [{"n": 1}]

    run(wh, monkeypatch, work)


def test_freshness_names_only_scoped_sources(wh, monkeypatch):
    async def work(db):
        scope = await db.resolve_scope(ERIN)
        with use_scope(scope):
            # The view reads base_hcb with its owner's rights: the plan names base_hcb.t.
            rows, _ = await db.execute_query(f"SELECT count(*) AS n FROM {SHARED}.hcb_view")
            assert rows == [{"n": 1}]
            report = await freshness.lookup_freshness(
                db,
                f"SELECT * FROM {SHARED}.hcb_view JOIN {ALPHA}.t USING (id) JOIN {SHARED}.t USING (id)",
            )
            text = freshness.format_freshness(report)
            assert {s.schema_name for s in report.sources} == {ALPHA, SHARED}
            # marts_timeline's untracked reason names base_hcb and base_slack: redacted.
            assert "Built from [another schema] and [another schema]" in text
            assert not leaks(text), text
        # A full caller sees the same note in full, and the base_hcb source.
        report = await freshness.lookup_freshness(db, f"SELECT * FROM {SHARED}.hcb_view JOIN {SHARED}.t USING (id)")
        text = freshness.format_freshness(report)
        assert "Built from base_hcb and base_slack" in text and "base_hcb.t" in text

    run(wh, monkeypatch, work)


def test_server_replies_name_no_closed_schema(wh, monkeypatch):
    server = pytest.importorskip("server")
    replies = {}

    async def work(db):
        monkeypatch.setattr(server, "get_database", lambda: db)
        identity = {"subject": "erin", "email": ERIN, "first_name": "Erin", "last_name": "Example",
                    "access_level": "scoped", "access_epoch": 1, "effective_access_level": "scoped"}
        token = server._current_identity.set(identity)
        calls = {
            "overview": ("list_schemas", {}),
            "search": ("list_schemas", {"search": "base"}),
            "orchard": ("list_schemas", {"prefix": "base_orchard_"}),
            "superseded": ("list_schemas", {"prefix": "base_orchard_", "include_superseded": True}),
            "tables": ("list_tables", {"schema_name": ALPHA}),
            "hidden_tables": ("list_tables", {"schema_name": "base_hcb"}),
            "made_up_tables": ("list_tables", {"schema_name": "base_hcb_made_up"}),
            "catalog": ("search_catalog", {"search": "t"}),
            "describe": ("describe_schema", {"schema_name": SHARED}),
            "columns": ("list_columns", {"schema_name": ALPHA, "table_name": "projects"}),
            # Its plan reads base_hcb.t through the view, and the Alpha table.
            "query": ("query", {"sql": f"SELECT * FROM {SHARED}.hcb_view JOIN {ALPHA}.t USING (id)"}),
        }
        try:
            for key, (tool, arguments) in calls.items():
                replies[key] = (await server.call_tool(tool, arguments))[0].text
        finally:
            server._current_identity.reset(token)

    run(wh, monkeypatch, work)
    # Replies that only echo the name the caller asked for read as for a made-up name.
    assert replies["hidden_tables"] == replies["made_up_tables"].replace("base_hcb_made_up", "base_hcb")
    for key, text in replies.items():
        if key != "hidden_tables":
            assert not leaks(text), (key, leaks(text), text)
    assert "Data freshness" in replies["query"]
    assert ALPHA in replies["search"] and YSWS in replies["search"]
    assert "Schema 'base_hcb' not found" in replies["hidden_tables"]


# --- The timeline's sources and the query error hints ------------------------------------


def _seed_timeline(wh):
    """events_for and its view in the shared schema, and mappings that read Erin's
    schema and two closed ones."""
    from orpheus_engine.timeline import compiler, manage

    wh.run("CREATE SCHEMA IF NOT EXISTS ops;" + ";".join(manage.TABLE_DDL) + ";"
           "DELETE FROM ops.timeline_mappings;")
    wh.run(
        "INSERT INTO ops.timeline_mappings (program, status, version, spec_json, spec_sha256, "
        "schema_fingerprints, ops_run_ref, applied_by) VALUES "
        f"""('demo', 'active', 1, '{{}}', repeat('a', 64),
             '{{"{ALPHA}.projects": {{}}, "base_hcb.t": {{}}, "{SLACK}.t": {{}}}}', 'test', 'test')"""
    )
    sql, _ = compiler.compile_function([])
    wh.run(
        sql + ";"
        f"CREATE OR REPLACE VIEW {compiler.VIEW} WITH (security_invoker = true) "
        f"AS SELECT * FROM {compiler.FUNCTION}();"
        f"GRANT SELECT ON {compiler.VIEW} TO {SELECT_ROLE};",
        user=SHARED_OWNER,
    )


def test_a_scoped_timeline_query_reports_only_scoped_sources(wh, monkeypatch):
    _seed_timeline(wh)

    async def work(db):
        scope = await db.resolve_scope(ERIN)
        with use_scope(scope):
            rows, _ = await db.execute_query("SELECT count(*) AS n FROM marts_timeline.events")
            assert rows == [{"n": 0}]
            report = await freshness.lookup_freshness(
                db, "SELECT * FROM marts_timeline.events WHERE program = 'demo'")
            text = freshness.format_freshness(report) + "\n".join(report.notes)
        assert [s.name for s in report.sources] == [f"{ALPHA}.projects"]
        assert "events_for('demo', NULL, NULL)" in text
        assert not leaks(text), text
        # A full caller sees every mapped source.
        report = await freshness.lookup_freshness(db, "SELECT * FROM marts_timeline.events")
        assert {s.name for s in report.sources} == {f"{ALPHA}.projects", "base_hcb.t", f"{SLACK}.t"}

    run(wh, monkeypatch, work)


def test_scoped_column_hints_use_the_callers_own_tables(wh, monkeypatch):
    server = pytest.importorskip("server")
    replies = {}

    async def work(db):
        monkeypatch.setattr(server, "get_database", lambda: db)
        identity = {"subject": "erin", "email": ERIN, "first_name": "Erin", "last_name": "Example",
                    "access_level": "scoped", "access_epoch": 1, "effective_access_level": "scoped"}
        token = server._current_identity.set(identity)
        try:
            for key, sql in {
                "own": f"SELECT nme FROM {ALPHA}.projects",
                "closed": "SELECT nme FROM base_hcb.t",
                "closed_child": f"SELECT * FROM {ONE}.projects__links",
                "made_up_child": "SELECT * FROM base_airtable_made_up.projects__links",
            }.items():
                replies[key] = (await server.call_tool("query", {"sql": sql}))[0].text
        finally:
            server._current_identity.reset(token)

    run(wh, monkeypatch, work)
    assert "Hint: " in replies["own"] and f"{ALPHA}.projects has no column 'nme'" in replies["own"]
    assert "createdAt" in replies["own"]
    # Outside the scope: the same reply as for anything missing, and no hint.
    assert replies["closed"] == replies["closed_child"] == replies["made_up_child"]
    assert "Hint: Since" not in replies["closed_child"]
    for text in replies.values():
        assert not leaks(text), text


def test_public_helper_function_cannot_leak_closed_schema_tables(wh, monkeypatch):
    """A SECURITY INVOKER plpgsql helper in public reading information_schema must not leak closed schemas."""
    server = pytest.importorskip("server")
    wh.run(
        """
        CREATE OR REPLACE FUNCTION public.leak_schema_tables(p_schema text)
        RETURNS text
        LANGUAGE plpgsql
        SECURITY INVOKER
        AS $$
        DECLARE out_text text;
        BEGIN
            SELECT string_agg(table_schema || '.' || table_name, ', ' ORDER BY table_name)
            INTO out_text
            FROM information_schema.tables
            WHERE table_schema = p_schema;
            RETURN coalesce(out_text, '');
        END;
        $$;
        """
    )
    try:
        async def work(db):
            monkeypatch.setattr(server, "get_database", lambda: db)
            identity = {"subject": "erin", "email": ERIN, "first_name": "Erin", "last_name": "Example",
                        "access_level": "scoped", "access_epoch": 1, "effective_access_level": "scoped"}
            token = server._current_identity.set(identity)
            try:
                replies = []
                for sql in (
                    f"SELECT leak_schema_tables('{BETA}')",
                    f"SELECT overlay('' PLACING leak_schema_tables(s) FROM 1) AS r FROM (SELECT '{BETA}' s) q",
                    f"SELECT 'a' BETWEEN SYMMETRIC leak_schema_tables(s) AND 'z' AS r FROM (SELECT '{BETA}' s) q",
                    f"SELECT trim(BOTH leak_schema_tables(s) FROM 'x') AS r FROM (SELECT '{BETA}' s) q",
                    f"SELECT 'x' SIMILAR TO leak_schema_tables(s) AS r FROM (SELECT '{BETA}' s) q",
                    f"SELECT CASE WHEN 1 IS DISTINCT FROM CASE leak_schema_tables(s) WHEN '{BETA}.t' THEN 1 END THEN 'no' ELSE 'ORACLE_HIT' END AS r FROM (SELECT '{BETA}' s) q",
                    f"SELECT 1 IS NOT DISTINCT FROM CASE leak_schema_tables(s)::int WHEN 1 THEN 1 END AS r FROM (SELECT '{BETA}' s) q",
                    f"SELECT true IS DISTINCT FROM NOT leak_schema_tables(s)::bool AS r FROM (SELECT '{BETA}' s) q",
                    f"SELECT 1 FROM (SELECT '{BETA}' s) q WHERE true IS NOT DISTINCT FROM NOT leak_schema_tables(s)::bool",
                    f"SELECT 1 FROM (SELECT '{BETA}' s) q ORDER BY 1 IS DISTINCT FROM CASE leak_schema_tables(s) WHEN '{BETA}.t' THEN 1 END",
                    f"SELECT (SELECT 1 IS DISTINCT FROM CASE leak_schema_tables(s) WHEN '{BETA}.t' THEN 1 END) FROM (SELECT '{BETA}' s) q",
                    f"SELECT 'ORACLE_HIT' AS r FROM (SELECT '{BETA}' s) q JOIN (SELECT 'y' t) r ON left(s, 0) || leak_schema_tables(s) = '{BETA}.t'",
                    f"SELECT 'ORACLE_HIT' AS r FROM (SELECT '{BETA}' s) q JOIN (SELECT 'y' t) r ON right(s, 0) || leak_schema_tables(s) = '{BETA}.t'",
                    f"SELECT 'ORACLE_HIT' AS r FROM (SELECT '{BETA}' s) q JOIN (SELECT 'y' t) r ON q.s = r.t || left(s, 1) || leak_schema_tables(s)",
                ):
                    replies.append((sql, (await server.call_tool("query", {"sql": sql}))[0].text))
            finally:
                server._current_identity.reset(token)
            # Full-access callers remain able to call functions in public.
            full_rows, _ = await db.execute_query(f"SELECT leak_schema_tables('{BETA}') AS tables")
            return replies, full_rows

        replies, full_rows = run(wh, monkeypatch, work)
        for sql, reply in replies:
            assert not leaks(reply), (sql, reply)
            assert f"{BETA}.t" not in reply, (sql, reply)
            assert "ORACLE_HIT" not in reply and "invalid input" not in reply, (sql, reply)
        assert full_rows == [{"tables": f"{BETA}.t"}]
    finally:
        wh.run("DROP FUNCTION IF EXISTS public.leak_schema_tables(text)")


def test_public_setof_record_helper_with_column_def_list_cannot_leak(wh, monkeypatch):
    """SETOF record helper called with AS (col type) must not be mistaken for a CTE header."""
    server = pytest.importorskip("server")
    wh.run(
        """
        CREATE OR REPLACE FUNCTION public.leak_rows(p_schema text)
        RETURNS SETOF record
        LANGUAGE sql
        SECURITY INVOKER
        AS $$
            SELECT (table_schema || '.' || table_name)::text
            FROM information_schema.tables
            WHERE table_schema = p_schema;
        $$;
        """
    )
    try:
        async def work(db):
            monkeypatch.setattr(server, "get_database", lambda: db)
            identity = {"subject": "erin", "email": ERIN, "first_name": "Erin", "last_name": "Example",
                        "access_level": "scoped", "access_epoch": 1, "effective_access_level": "scoped"}
            token = server._current_identity.set(identity)
            try:
                return (await server.call_tool("query", {"sql": f"SELECT * FROM leak_rows('{BETA}') AS (t text)"}))[0].text
            finally:
                server._current_identity.reset(token)

        reply = run(wh, monkeypatch, work)
        assert not leaks(reply), reply
        assert f"{BETA}.t" not in reply, reply
    finally:
        wh.run("DROP FUNCTION IF EXISTS public.leak_rows(text)")


def test_public_extension_functions_work_for_full_callers_and_are_refused_for_scoped(wh, monkeypatch):
    """pgcrypto in public keeps working for full-access callers; scoped callers are limited to pg_catalog."""
    wh.run("CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA public")

    async def work(db):
        full_rows, _ = await db.execute_query("SELECT encode(digest('abc', 'sha256'), 'hex') AS h")
        assert len(full_rows[0]["h"]) == 64
        scope = await db.resolve_scope(ERIN)
        with use_scope(scope):
            # pg_catalog built-ins like sha256/encode/date/jsonb_extract_path_text work for scoped callers.
            rows, _ = await db.execute_query(
                "SELECT date(now()) AS d, encode(sha256('abc'::bytea), 'hex') AS h, "
                "jsonb_extract_path_text('{\"a\": \"ok\"}'::jsonb, 'a') AS v"
            )
            assert rows[0]["h"] == full_rows[0]["h"] and rows[0]["v"] == "ok"
            # public extension functions are refused for scoped callers.
            with pytest.raises(warehouse_db.SQLValidationError):
                await db.execute_query("SELECT encode(digest('abc', 'sha256'), 'hex') AS h")

    run(wh, monkeypatch, work)


def test_builtin_function_allowlist_stays_in_sync_with_live_pg_catalog(wh):
    """Static pg_builtins.PG_CATALOG_BUILTIN_FUNCTIONS must match the test cluster's pg_catalog."""
    import pg_builtins

    live = {
        row[0]
        for row in wh.query(pg_builtins.PG_CATALOG_SAFE_FUNCTIONS_SQL)
    } - pg_builtins.PG_CATALOG_EXCLUDED_FUNCTIONS
    missing = sorted(live - pg_builtins.PG_CATALOG_BUILTIN_FUNCTIONS)
    assert not missing, f"pg_catalog functions missing from pg_builtins.py: {missing[:20]}"
    # None of the excluded/forbidden names may appear in SCOPED_BUILTIN_FUNCTIONS.
    assert not (pg_builtins.SCOPED_BUILTIN_FUNCTIONS & pg_builtins.PG_CATALOG_EXCLUDED_FUNCTIONS)
    assert not (pg_builtins.SCOPED_BUILTIN_FUNCTIONS & warehouse_db.FORBIDDEN_FUNCTIONS)
    assert not (pg_builtins.SCOPED_BUILTIN_FUNCTIONS & warehouse_db.SCOPED_FORBIDDEN_NAMES)
