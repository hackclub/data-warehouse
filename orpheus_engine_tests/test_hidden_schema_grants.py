"""The agents' and query tool's logins hold no grant on ops, private or internal.

pg_read_all_data (which both logins have) implies USAGE and SELECT on every
schema, so revoking cannot stop them reading ops or internal; the guarantees are:
no explicit grant of their own on the hidden schemas, warehouse-mcp does not
list them (warehouse-mcp/test_db.py), and every private table has row-level
security with no policy, so they read no credential rows. These tests run the
real setup SQL on a throwaway local Postgres.
"""

from __future__ import annotations

import pytest

from orpheus_engine.warehouse_catalog import HIDDEN_SCHEMAS
from orpheus_engine.warehouse_reader_grants import DENIED_SCHEMAS
from orpheus_engine_tests.test_warehouse_agent_login import AGENT, MCP, server  # noqa: F401
from scripts import provision_warehouse_agent_login as provision
from scripts import provision_warehouse_schema_reader as schema_reader
from scripts.provision_warehouse_reader import _scram_sha256_verifier


@pytest.mark.parametrize("login", [AGENT, MCP])
def test_setup_sql_revokes_every_hidden_schema(login):
    sql = provision.render_setup_sql(login, _scram_sha256_verifier("x"))
    for schema in DENIED_SCHEMAS:
        assert f"'{schema}'" in sql
    assert f"REVOKE ALL ON SCHEMA %I FROM \"{login.role}\"" in sql
    assert f"REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM \"{login.role}\"" in sql
    assert f'REVOKE pg_read_all_data FROM "{login.role}";' in sql
    # Revokes come after the predefined role grant, inside the one transaction.
    assert sql.index("REVOKE ALL ON SCHEMA") > sql.index("GRANT pg_read_all_stats")
    assert sql.rstrip().endswith("COMMIT;")


def test_setup_sql_runs_before_the_hidden_schemas_exist(server):
    """The DO block skips missing schemas, so provisioning never depends on Phase 1."""
    with server.admin() as conn, conn.cursor() as cur:
        for schema in HIDDEN_SCHEMAS:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cur.execute(provision.render_setup_sql(AGENT, _scram_sha256_verifier("agent-test-password")))


@pytest.fixture
def hidden(server):
    with server.admin() as conn, conn.cursor() as cur:
        for schema in HIDDEN_SCHEMAS:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
            cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute("CREATE TABLE ops.dlt_stg__loops__audience (id int)")
        cur.execute("INSERT INTO ops.dlt_stg__loops__audience VALUES (1)")
        cur.execute(
            "CREATE TABLE private.quickbooks_oauth (client_id text PRIMARY KEY, refresh_token text)"
        )
        cur.execute("INSERT INTO private.quickbooks_oauth VALUES ('client', 'fake-token')")
        cur.execute("ALTER TABLE private.quickbooks_oauth ENABLE ROW LEVEL SECURITY")
        # A stray explicit grant on denied hidden schemas, plus stray ops table on MCP.
        for login in (AGENT, MCP):
            cur.execute(f'GRANT USAGE ON SCHEMA private TO "{login.role}"')
            cur.execute(f'GRANT SELECT ON private.quickbooks_oauth TO "{login.role}"')
        cur.execute(f'GRANT USAGE ON SCHEMA ops TO "{MCP.role}"')
        cur.execute(f'GRANT SELECT ON ops.dlt_stg__loops__audience TO "{MCP.role}"')
    yield server
    with server.admin() as conn, conn.cursor() as cur:
        for schema in HIDDEN_SCHEMAS:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


@pytest.mark.parametrize("login, password", [(AGENT, "agent-test-password"), (MCP, "mcp-test-password")])
def test_setup_sql_removes_stray_grants_and_verify_checks_them(hidden, login, password):
    with hidden.admin() as conn, conn.cursor() as cur:
        before = provision.hidden_schema_failures(cur, login.role)
        assert "has an explicit grant on hidden private" in before
        assert "has an explicit grant on hidden private.quickbooks_oauth" in before
        if login is MCP:
            assert "has an explicit grant on hidden ops.dlt_stg__loops__audience" in before
        cur.execute(provision.render_setup_sql(login, _scram_sha256_verifier(password)))
        assert provision.hidden_schema_failures(cur, login.role) == []


def test_private_rows_stay_hidden_and_a_private_table_without_rls_is_flagged(hidden):
    from psycopg2 import errors

    with hidden.admin() as conn, conn.cursor() as cur:
        cur.execute(provision.render_setup_sql(AGENT, _scram_sha256_verifier("agent-test-password")))
        cur.execute(provision.render_setup_sql(MCP, _scram_sha256_verifier("mcp-test-password")))
    for connect in (hidden.agent, hidden.mcp):
        with connect() as conn, conn.cursor() as cur:
            with pytest.raises(errors.InsufficientPrivilege):
                cur.execute("SELECT count(*) FROM private.quickbooks_oauth")
    # Agent can read ops for triage; MCP cannot read non-allow-listed ops tables.
    with hidden.agent() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ops.dlt_stg__loops__audience")
        assert cur.fetchone() == (1,)
    with hidden.mcp() as conn, conn.cursor() as cur:
        with pytest.raises(errors.InsufficientPrivilege):
            cur.execute("SELECT count(*) FROM ops.dlt_stg__loops__audience")
    with hidden.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE private.leaky (secret text)")
        assert provision.hidden_schema_failures(cur, AGENT.role) == [
            "private.leaky has no row-level security"
        ]


def test_schema_readers_cannot_be_given_a_hidden_schema():
    for schema in HIDDEN_SCHEMAS:
        with pytest.raises(ValueError, match="hidden internal schemas"):
            schema_reader.SchemaReader(
                role="r", schemas=("hcb", schema), connection_limit=1,
                url_env_var="X", probe_table="base_hcb.fees", denied_tables=(),
            )
    for reader in schema_reader.READERS.values():
        assert not set(reader.schemas) & set(HIDDEN_SCHEMAS)
