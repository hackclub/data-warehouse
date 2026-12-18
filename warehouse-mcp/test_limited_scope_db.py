"""Limited callers on a real Postgres with the real limited-scope role and views.

Built like test_scoped_db.py (orpheus_engine_tests/test_warehouse_access.py's
harness, the real reconcile), plus the production-shaped source tables
(orpheus_engine_tests/limited_scope_sources.py) and the real
``warehouse_limited_scopes_job`` apply. warehouse-mcp's Database connects twice,
like production: ``hc_warehouse_mcp`` with production's explicit reader grants
(``orpheus_engine/warehouse_reader_grants.py``: the provisioning SQL, then the
reconcile; never ``pg_read_all_data``), and hc_warehouse_mcp_scoped.

It needs the repo-root environment, so run it from the repo root:

    uv run --frozen --extra dev --with 'psycopg[binary]==3.3.4' --with psycopg-pool==3.3.1 \\
        --with mcp==1.30.0 --with pglast==7.25 pytest warehouse-mcp/test_limited_scope_db.py

Every address and row is made up.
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
from orpheus_engine.defs.warehouse_access import limited_scopes as ls  # noqa: E402
from orpheus_engine.defs.warehouse_access.reconcile import (  # noqa: E402
    LOGIN_ROLE,
    OWNER_ROLE,
    SELECT_ROLE,
    role_name_for,
)
from orpheus_engine.warehouse_reader_grants import (  # noqa: E402
    MCP_ROLE,
    check_full_reader_grants,
    reconcile_full_reader_grants,
    render_explicit_grants_sql,
)
from orpheus_engine_tests import limited_scope_sources as sources  # noqa: E402
from orpheus_engine_tests import local_postgres  # noqa: E402
from orpheus_engine_tests.test_warehouse_access import ALPHA, ONE, SHARED, YSWS, _setup  # noqa: E402
from scoped import (  # noqa: E402
    DENIED_LIMITED_UNAVAILABLE,
    SCOPED_NOT_FOUND,
    ScopedAccess,
    ScopedAccessDenied,
    ScopedNotPermitted,
    use_scope,
)
from db import SQLValidationError  # noqa: E402

SCOPE = "ai_education_research"
ROLE = "wh_s_ai_education_research"
SCHEMA = "marts_scope_ai_education_research"
# The researcher is also an Airtable collaborator on the YSWS base, so the reconcile
# gives that email a wh_u_ role: a limited account must never read through it.
RESEARCHER = "researcher@example.com"
FULL_LOGIN = "hc_warehouse_mcp"
# Everything a limited caller must never see, named or not.
CLOSED = (
    "base_hackatime", "derived_unified", "base_airtable_unified_ysws_projects_db", ALPHA, ONE,
    SHARED, "base_hcb", "ops", "private", "marts_finance", "marts_ops",
)
FORBIDDEN_TEXT = (
    "example.org", "Fake Street", "Faketown", "192.0.2.1", "fake-agent", "fake_secret_dir", "fake-laptop",
    "2010-06-15", "fuzzed_latitude", "address_line_1", "zip_postal_code", "ip_address",
)


@pytest.fixture(scope="module")
def wh(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("PostgreSQL server binaries are not installed")
    pg = local_postgres.start(tmp_path_factory.mktemp("limited") / "pg")
    try:
        warehouse = _setup(pg)
        warehouse.run(sources.create_sources_sql(), user=OWNER_ROLE)
        warehouse.run(
            f"CREATE ROLE {FULL_LOGIN} LOGIN;"
            "CREATE SCHEMA marts_ops;"
            "CREATE TABLE marts_ops.mirror_freshness (schema_name text, status text, last_synced_at timestamptz,"
            " stale_after_minutes int, untracked_reason text);"
            "CREATE TABLE marts_ops.asset_freshness (asset_key text, status text, last_synced_at timestamptz,"
            " schema_name text, sync_type text);"
            "INSERT INTO marts_ops.mirror_freshness VALUES ('base_hackatime', 'fresh', now(), 60, NULL);"
        )
        warehouse.grant("airtable", RESEARCHER, "base", "appYsws", "base_collaborator", role="read")
        assert warehouse.reconcile().status == "success"
        conn = warehouse.connect(OWNER_ROLE)
        try:
            assert [r.status for r in ls.apply_scopes(conn)] == ["ready"]
        finally:
            conn.close()
        # The full login's production grants: provisioning (as a superuser), then the
        # reconcile the access job runs (as the sync login).
        warehouse.run("\n".join(render_explicit_grants_sql(FULL_LOGIN, include_all_ops=False)))
        conn = warehouse.connect(OWNER_ROLE)
        try:
            reconcile_full_reader_grants(conn, roles=[FULL_LOGIN])
        finally:
            conn.close()
        warehouse.pg = pg
        yield warehouse
    finally:
        pg.stop()


def database(wh, monkeypatch, *, scoped_url=True):
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", wh.pg.dsn("wh", user=FULL_LOGIN))
    monkeypatch.delenv("WAREHOUSE_MCP_SCOPED_URL", raising=False)
    if scoped_url:
        monkeypatch.setenv("WAREHOUSE_SCOPED_URL", wh.pg.dsn("wh", user=LOGIN_ROLE))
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
    found = [name for name in CLOSED if re.search(rf"(?<![A-Za-z0-9_]){name}(?![A-Za-z0-9_])", text)]
    return found + [t for t in FORBIDDEN_TEXT if t.lower() in text.lower()]


def test_the_names_match_the_warehouse_side():
    assert ls.SCOPES_BY_NAME[SCOPE].role == ROLE and ls.SCOPES_BY_NAME[SCOPE].schema == SCHEMA


def test_limited_scope_is_its_own_role_and_schema(wh, monkeypatch):
    async def work(db):
        scope = await db.resolve_limited_scope(SCOPE)
        assert scope == ScopedAccess(ROLE, frozenset({SCHEMA}), limited_scope=SCOPE)
        # The same email's reconciled wh_u_ role exists, but a limited scope never uses it.
        assert (await db.resolve_scope(RESEARCHER)).role_name == role_name_for(RESEARCHER)
        assert scope.role_name != role_name_for(RESEARCHER)
        assert await db.list_limited_scopes() == [
            {"scope_name": SCOPE, "description": ls.SCOPES_BY_NAME[SCOPE].description, "status": "ready"},
        ]

    run(wh, monkeypatch, work)


@pytest.mark.parametrize("name", [None, "", "no_such_scope", "Bad Name", "x"])
def test_unknown_scopes_are_denied(wh, monkeypatch, name):
    async def work(db):
        with pytest.raises(ScopedAccessDenied) as caught:
            await db.resolve_limited_scope(name)
        assert str(caught.value) == DENIED_LIMITED_UNAVAILABLE

    run(wh, monkeypatch, work)


def test_unset_scoped_url_denies_limited_callers_and_never_uses_the_full_pool(wh, monkeypatch):
    async def work(db):
        with pytest.raises(ScopedAccessDenied):
            await db.resolve_limited_scope(SCOPE)
        with use_scope(ScopedAccess(ROLE, frozenset({SCHEMA}), limited_scope=SCOPE)):
            with pytest.raises(ScopedAccessDenied):
                await db.execute_query(f"SELECT count(*) FROM {SCHEMA}.hack_clubbers")

    run(wh, monkeypatch, work, scoped_url=False)


@pytest.mark.parametrize(
    "drift,undo",
    [
        (f"GRANT {SELECT_ROLE} TO {ROLE}", f"REVOKE {SELECT_ROLE} FROM {ROLE}"),
        (f"GRANT USAGE ON SCHEMA {ALPHA} TO {ROLE}", f"REVOKE USAGE ON SCHEMA {ALPHA} FROM {ROLE}"),
        (f"ALTER ROLE {ROLE} INHERIT", f"ALTER ROLE {ROLE} NOINHERIT"),
        (f"UPDATE {ls.SCOPES_TABLE} SET status = 'failed'", f"UPDATE {ls.SCOPES_TABLE} SET status = 'ready'"),
    ],
)
def test_a_scope_that_is_not_isolated_is_denied(wh, monkeypatch, drift, undo):
    wh.run(drift)
    try:
        async def work(db):
            with pytest.raises(ScopedAccessDenied) as caught:
                await db.resolve_limited_scope(SCOPE)
            assert str(caught.value) == DENIED_LIMITED_UNAVAILABLE

        run(wh, monkeypatch, work)
    finally:
        wh.run(undo)


def test_limited_queries_read_the_views_and_nothing_else(wh, monkeypatch):
    async def work(db):
        scope = await db.resolve_limited_scope(SCOPE)
        with use_scope(scope):
            rows, _ = await db.execute_query(
                f"SELECT count(*) AS n FROM {SCHEMA}.hackatime_heartbeats h"
                f" JOIN {SCHEMA}.hackatime_user_person_keys k USING (user_id)"
                f" JOIN {SCHEMA}.hack_clubbers c USING (person_key)",
                user_info=("Research", "Example"),
            )
            assert rows == [{"n": 2}]
            rows, _ = await db.execute_query(f"SELECT * FROM {SCHEMA}.ysws_approved_projects")
            assert rows and not leaks(repr(rows))
            rows, _ = await db.execute_query("SELECT current_user AS who")
            assert rows == [{"who": ROLE}]
            # Every other schema reads as missing, from the guard.
            for schema in CLOSED:
                with pytest.raises(ScopedNotPermitted):
                    await db.execute_query(f"SELECT * FROM {schema}.t")
            for table in sources.SOURCE_TABLES:
                with pytest.raises(ScopedNotPermitted):
                    await db.execute_query(f"SELECT * FROM {table}")
            with pytest.raises(ScopedNotPermitted):
                await db.execute_query(f"SELECT * FROM {SHARED}.events()")
            # Session and role changes, and the catalog, are refused from the text.
            for sql in (
                f"SET ROLE {role_name_for(RESEARCHER)}",
                f"SELECT set_config('role', '{LOGIN_ROLE}', true)",
                "RESET ROLE",
                "SELECT * FROM pg_catalog.pg_class",
                "SELECT * FROM information_schema.columns",
                f"SELECT has_table_privilege('base_hackatime.heartbeats', 'SELECT')",
            ):
                with pytest.raises((SQLValidationError, ScopedNotPermitted)):
                    await db.execute_query(sql)
            # Forbidden columns do not exist on the views.
            with pytest.raises(psycopg.errors.UndefinedColumn):
                await db.execute_query(f"SELECT email FROM {SCHEMA}.hack_clubbers")
            with pytest.raises(psycopg.errors.UndefinedColumn):
                await db.execute_query(f"SELECT city FROM {SCHEMA}.ysws_approved_projects")

    run(wh, monkeypatch, work)


def test_postgres_enforces_the_limited_scope_even_past_the_guard(wh, monkeypatch):
    """Straight to the scoped executor, skipping validate_scoped_sql: Postgres refuses."""

    async def work(db):
        scope = await db.resolve_limited_scope(SCOPE)
        for table in (*sources.SOURCE_TABLES, f"{ALPHA}.t", f"{YSWS}.t", f"{SHARED}.t", "ops.warehouse_limited_scopes"):
            with pytest.raises(psycopg.Error) as caught:
                await db._run(f"SELECT * FROM {table}", None, 10, scope=scope)
            assert caught.value.sqlstate in ("42501", "3F000", "42P01"), table
        with pytest.raises(psycopg.Error):
            await db._run(f"SELECT * FROM {SHARED}.events()", None, 10, scope=scope)
        rows, _ = await db._run("SELECT current_user AS who", None, 1, scope=scope)
        assert rows == [{"who": ROLE}]

    run(wh, monkeypatch, work)


def test_catalog_tools_show_only_the_scope(wh, monkeypatch):
    async def work(db):
        scope = await db.resolve_limited_scope(SCOPE)
        with use_scope(scope):
            assert {entry.name for entry in await db.list_schema_entries()} == {SCHEMA}
            assert set(await db.list_schemas()) == {SCHEMA}
            tables = await db.list_tables(SCHEMA)
            assert {row["table_name"] for row in tables} == {r.name for r in ls.SCOPES_BY_NAME[SCOPE].relations}
            for schema in CLOSED:
                assert await db.list_tables(schema) is None
                assert list(await db.list_columns(schema, "heartbeats")) == [[], 0]
                assert await db.describe_schema(schema) == f"Schema '{schema}' not found or has no tables."
            columns, total = await db.list_columns(SCHEMA, "hack_clubbers")
            names = {c["column_name"] for c in columns}
            assert "person_key" in names and "gender_best_known" in names
            assert not names & {"email", "fuzzed_latitude", "fuzzed_longitude"}
            for term in ("email", "city", "latitude", "zip", "ip_address", "heartbeats", "address"):
                found = await db.search_catalog(term)
                schemas = {row["schema_name"] for row in found["tables"] + found["columns"]}
                assert schemas <= {SCHEMA}, term
                assert not leaks(repr(found)), term
            described = await db.describe_schema(SCHEMA)
            assert "Pseudonymous person key" in described
            assert not leaks(described), leaks(described)

    run(wh, monkeypatch, work)


def test_server_replies_for_a_limited_caller_name_nothing_outside_the_scope(wh, monkeypatch):
    server = pytest.importorskip("server")
    replies = {}

    async def work(db):
        monkeypatch.setattr(server, "get_database", lambda: db)
        identity = {
            "subject": "researcher", "email": RESEARCHER, "first_name": "Research", "last_name": "Example",
            "access_level": "limited", "access_scope": SCOPE, "access_epoch": 4,
            "effective_access_level": "limited", "effective_access_scope": SCOPE,
        }
        token = server._current_identity.set(identity)
        calls = {
            "overview": ("list_schemas", {}),
            "search": ("list_schemas", {"search": "base"}),
            "tables": ("list_tables", {"schema_name": SCHEMA}),
            "hidden_tables": ("list_tables", {"schema_name": "base_hackatime"}),
            "made_up_tables": ("list_tables", {"schema_name": "base_hackatime_made_up"}),
            "catalog": ("search_catalog", {"search": "email"}),
            "describe": ("describe_schema", {"schema_name": SCHEMA}),
            "columns": ("list_columns", {"schema_name": SCHEMA, "table_name": "ysws_approved_projects"}),
            "query": ("query", {"sql": f"SELECT * FROM {SCHEMA}.hackatime_heartbeats"}),
            "denied_query": ("query", {"sql": "SELECT * FROM base_hackatime.heartbeats"}),
            "missing_query": ("query", {"sql": "SELECT * FROM base_no_such_schema.t"}),
            "timeline": ("query", {"sql": f"SELECT * FROM {SHARED}.t"}),
        }
        try:
            for key, (tool, arguments) in calls.items():
                replies[key] = (await server.call_tool(tool, arguments))[0].text
        finally:
            server._current_identity.reset(token)

    run(wh, monkeypatch, work)
    assert "limited to one research scope" in replies["overview"]
    assert SCHEMA in replies["overview"]
    assert replies["hidden_tables"] == replies["made_up_tables"].replace("base_hackatime_made_up", "base_hackatime")
    assert replies["denied_query"] == replies["missing_query"] == replies["timeline"]
    assert SCOPED_NOT_FOUND in replies["denied_query"]
    for key, text in replies.items():
        if key != "hidden_tables":
            assert not leaks(text), (key, leaks(text), text)
    assert "ai coding" in replies["query"] or "ai_model" in replies["query"]


# --- The full login's production grants (no pg_read_all_data) ---------------------------


def test_the_full_login_has_the_production_grants_and_no_drift(wh):
    assert FULL_LOGIN == MCP_ROLE
    assert wh.query("SELECT pg_has_role(%s, 'pg_read_all_data', 'MEMBER')", (FULL_LOGIN,)) == [(False,)]
    conn = wh.connect("postgres")
    try:
        with conn.cursor() as cur:
            assert check_full_reader_grants(cur, roles=[FULL_LOGIN]) == []
    finally:
        conn.close()
    # warehouse-mcp reads the scope's status row and the scope's views as the full login.
    rows = wh.query(f"SELECT scope_name, status FROM {ls.SCOPES_TABLE}", user=FULL_LOGIN)
    assert rows == [(SCOPE, "ready")]
    for relation in ls.SCOPES_BY_NAME[SCOPE].relations:
        wh.query(f"SELECT count(*) FROM {SCHEMA}.{relation.name}", user=FULL_LOGIN)


def test_a_limited_caller_resolves_with_the_full_login_on_production_grants(wh, monkeypatch):
    async def work(db):
        return await db.resolve_limited_scope(SCOPE)

    access = run(wh, monkeypatch, work)
    assert access.role_name == ROLE and set(access.schemas) == {SCHEMA}
