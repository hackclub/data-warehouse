"""Real-Postgres tests for explicit schema-level grants on hc_warehouse_mcp and hc_warehouse_agent.

Verifies that:
- Neither login holds pg_read_all_data and neither can SELECT pg_catalog.pg_authid
  or pg_catalog.pg_statistic (permission denied).
- Neither login can read private.*, ops_metabase_uploads.*, or internal.*.
- Both logins CAN read base_*, derived_*, and marts_* (including security_invoker
  views over derived_* and marts_ops freshness views over ops.asset_sync_status).
- hc_warehouse_mcp can read ONLY the allow-listed ops tables, while
  hc_warehouse_agent can read ops tables for triage.
- Newly created tables in existing data schemas are immediately readable via
  ALTER DEFAULT PRIVILEGES, and newly created schemas become readable via
  grant_schema_to_full_readers / reconcile_full_reader_grants.
- render_grants_sql strips pg_read_all_data and installs explicit grants without
  rotating the role's password.
- warehouse_reader_grant_drift_job passes when grants are clean (even with 0
  Sling hc_warehouse_reader programs) and catches drift (re-granted
  pg_read_all_data, missing schema grant, unexpected private or ops access,
  missing default privileges).
"""

from __future__ import annotations

from contextlib import closing

import psycopg2
import pytest
from psycopg2 import errors

from orpheus_engine_tests import local_postgres
from orpheus_engine.defs.sling import reader_grant_drift as drift
from orpheus_engine.warehouse_reader_grants import (
    AGENT_ROLE,
    MCP_OPS_TABLES,
    MCP_ROLE,
    OPS_QUERY_ROLE,
    check_full_reader_grants,
    grant_schema_to_full_readers,
    reconcile_full_reader_grants,
)
from scripts import provision_warehouse_agent_login as provision
from scripts import provision_warehouse_ops_login as ops_provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier

DAGSTER_ROLE = "hc_warehouse_dagster"
AGENT_PW = "agent-grants-test-pw"
MCP_PW = "mcp-grants-test-pw"
OPS_QUERY_PW = "ops-query-grants-test-pw"
DAGSTER_PW = "dagster-grants-test-pw"


class WarehouseCluster:
    def __init__(self, port: int):
        self.port = port

    def url(self, user: str, password: str | None = None, dbname: str = "warehouse") -> str:
        auth = f"{user}:{password}" if password else user
        return f"postgresql://{auth}@127.0.0.1:{self.port}/{dbname}?sslmode=disable"

    def connect(self, user: str, password: str | None = None, dbname: str = "warehouse"):
        conn = psycopg2.connect(self.url(user, password, dbname))
        conn.autocommit = True
        return closing(conn)


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    pg = local_postgres.start(
        tmp_path_factory.mktemp("pg_reader_grants"),
        hba_prepend=[f"host all {AGENT_ROLE},{MCP_ROLE},{OPS_QUERY_ROLE} 127.0.0.1/32 scram-sha-256"],
        options="-c password_encryption=scram-sha-256",
    )
    try:
        wh = WarehouseCluster(pg.port)
        with wh.connect("postgres", dbname="postgres") as conn, conn.cursor() as cur:
            cur.execute("CREATE DATABASE warehouse")
        with wh.connect("postgres") as conn, conn.cursor() as cur:
            cur.execute(
                f"CREATE ROLE {DAGSTER_ROLE} LOGIN NOSUPERUSER PASSWORD %s",
                (DAGSTER_PW,),
            )
            cur.execute(f"GRANT pg_read_all_data TO {DAGSTER_ROLE}")
            cur.execute(f"GRANT CREATE ON DATABASE warehouse TO {DAGSTER_ROLE}")

        # Create realistic warehouse schemas owned by hc_warehouse_dagster.
        with wh.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA base_loops")
            cur.execute("CREATE TABLE base_loops.audience (id int, email text)")
            cur.execute("INSERT INTO base_loops.audience VALUES (1, 'a@example.invalid')")

            cur.execute("CREATE SCHEMA derived_unified")
            cur.execute("CREATE TABLE derived_unified.events (id int, kind text)")
            cur.execute("INSERT INTO derived_unified.events VALUES (1, 'signup')")

            cur.execute("CREATE SCHEMA marts_unified")
            cur.execute(
                "CREATE VIEW marts_unified.events WITH (security_invoker = true) AS "
                "SELECT * FROM derived_unified.events"
            )

            cur.execute("CREATE SCHEMA ops")
            for tbl in MCP_OPS_TABLES:
                cur.execute(f"CREATE TABLE ops.{tbl} (id int)")
                cur.execute(f"INSERT INTO ops.{tbl} VALUES (1)")
            cur.execute("CREATE TABLE ops.dlt_stg__loops__audience (id int)")
            cur.execute("INSERT INTO ops.dlt_stg__loops__audience VALUES (1)")
            cur.execute("CREATE TABLE ops.ops_api_audit (id int)")
            cur.execute("INSERT INTO ops.ops_api_audit VALUES (1)")

            cur.execute("CREATE SCHEMA marts_ops")
            cur.execute(
                "CREATE VIEW marts_ops.asset_freshness WITH (security_invoker = true) AS "
                "SELECT * FROM ops.asset_sync_status"
            )
            cur.execute(
                "CREATE VIEW marts_ops.mirror_freshness WITH (security_invoker = true) AS "
                "SELECT * FROM marts_ops.asset_freshness"
            )

            cur.execute("CREATE SCHEMA private")
            cur.execute("CREATE TABLE private.orchard_sync_targets (id int, encrypted_password text)")
            cur.execute("INSERT INTO private.orchard_sync_targets VALUES (1, 'fake-ciphertext')")
            cur.execute("ALTER TABLE private.orchard_sync_targets ENABLE ROW LEVEL SECURITY")
            cur.execute("ANALYZE private.orchard_sync_targets")

        with wh.connect("postgres") as conn, conn.cursor() as cur:
            cur.execute("CREATE SCHEMA ops_metabase_uploads")
            cur.execute("CREATE TABLE ops_metabase_uploads.upload_1 (id int)")
            cur.execute("CREATE SCHEMA internal")
            cur.execute("CREATE TABLE internal.ext_meta (id int)")

            # Provision agent, mcp, and ops_query logins with explicit-grants SQL.
            cur.execute(
                provision.render_setup_sql(
                    provision.LOGINS["agent"], _scram_sha256_verifier(AGENT_PW)
                )
            )
            cur.execute(
                provision.render_setup_sql(
                    provision.LOGINS["mcp"], _scram_sha256_verifier(MCP_PW)
                )
            )
            cur.execute(
                ops_provision.render_query_setup_sql(_scram_sha256_verifier(OPS_QUERY_PW))
            )
        yield wh
    finally:
        pg.stop()


@pytest.mark.parametrize(
    "role, password",
    [(AGENT_ROLE, AGENT_PW), (MCP_ROLE, MCP_PW), (OPS_QUERY_ROLE, OPS_QUERY_PW)],
)
def test_cannot_read_pg_authid_pg_statistic_or_denied_schemas(cluster, role, password):
    with cluster.connect(role, password) as conn, conn.cursor() as cur:
        for query in (
            "SELECT count(*) FROM pg_catalog.pg_authid",
            "SELECT count(*) FROM pg_catalog.pg_statistic",
            "SELECT count(*) FROM private.orchard_sync_targets",
            "SELECT count(*) FROM ops_metabase_uploads.upload_1",
            "SELECT count(*) FROM internal.ext_meta",
        ):
            with pytest.raises(errors.InsufficientPrivilege, match="permission denied"):
                cur.execute(query)


@pytest.mark.parametrize(
    "role, password",
    [(AGENT_ROLE, AGENT_PW), (MCP_ROLE, MCP_PW), (OPS_QUERY_ROLE, OPS_QUERY_PW)],
)
def test_can_read_base_derived_marts_and_marts_ops_views(cluster, role, password):
    with cluster.connect(role, password) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM base_loops.audience")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT count(*) FROM derived_unified.events")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT count(*) FROM marts_unified.events")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT count(*) FROM marts_ops.asset_freshness")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT count(*) FROM marts_ops.mirror_freshness")
        assert cur.fetchone() == (1,)
        # System views (pg_stats, pg_class, information_schema) stay readable.
        cur.execute("SELECT count(*) FROM pg_catalog.pg_stats")
        assert cur.fetchone()[0] >= 0


def test_mcp_ops_allowlist_and_agent_ops_read(cluster):
    with cluster.connect(MCP_ROLE, MCP_PW) as conn, conn.cursor() as cur:
        for tbl in MCP_OPS_TABLES:
            cur.execute(f"SELECT count(*) FROM ops.{tbl}")
            assert cur.fetchone() == (1,)
        for denied in ("ops.dlt_stg__loops__audience", "ops.ops_api_audit"):
            with pytest.raises(errors.InsufficientPrivilege):
                cur.execute(f"SELECT count(*) FROM {denied}")

    with cluster.connect(AGENT_ROLE, AGENT_PW) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ops.dlt_stg__loops__audience")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT count(*) FROM ops.ops_api_audit")
        assert cur.fetchone() == (1,)


def test_new_tables_via_default_privileges_and_new_schemas_via_hooks_and_reconciler(cluster):
    # 1. A new table in an existing schema is immediately readable via ALTER DEFAULT PRIVILEGES.
    with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE base_loops.new_campaigns (id int)")
        cur.execute("INSERT INTO base_loops.new_campaigns VALUES (42)")
    for role, pw in ((AGENT_ROLE, AGENT_PW), (MCP_ROLE, MCP_PW)):
        with cluster.connect(role, pw) as conn, conn.cursor() as cur:
            cur.execute("SELECT id FROM base_loops.new_campaigns")
            assert cur.fetchone() == (42,)

    # 2. A new schema created with grant_schema_to_full_readers is immediately readable.
    with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_new_demo")
        grant_schema_to_full_readers(cur, "base_airtable_new_demo")
        cur.execute("CREATE TABLE base_airtable_new_demo.items (id int)")
        cur.execute("INSERT INTO base_airtable_new_demo.items VALUES (99)")
    for role, pw in ((AGENT_ROLE, AGENT_PW), (MCP_ROLE, MCP_PW)):
        with cluster.connect(role, pw) as conn, conn.cursor() as cur:
            cur.execute("SELECT id FROM base_airtable_new_demo.items")
            assert cur.fetchone() == (99,)

    # 3. A new schema created without the hook is caught by reconcile_full_reader_grants.
    with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA derived_new_demo")
            cur.execute("CREATE TABLE derived_new_demo.summary (id int)")
            cur.execute("INSERT INTO derived_new_demo.summary VALUES (7)")
        stats = reconcile_full_reader_grants(conn)
        assert stats["schemas_granted"] >= 2
        assert stats["tables_granted"] >= 2
        assert stats["defaults_granted"] >= 2
        # Second run is a no-op.
        assert reconcile_full_reader_grants(conn) == {
            "schemas_granted": 0,
            "tables_granted": 0,
            "defaults_granted": 0,
            "ops_tables_granted": 0,
        }
    for role, pw in ((AGENT_ROLE, AGENT_PW), (MCP_ROLE, MCP_PW)):
        with cluster.connect(role, pw) as conn, conn.cursor() as cur:
            cur.execute("SELECT id FROM derived_new_demo.summary")
            assert cur.fetchone() == (7,)


def test_render_grants_sql_revokes_pg_read_all_data_without_changing_password(cluster):
    # Simulate pre-fix state: pg_read_all_data granted to MCP.
    with cluster.connect("postgres") as conn, conn.cursor() as cur:
        cur.execute(f"GRANT pg_read_all_data TO {MCP_ROLE}")
    with cluster.connect(MCP_ROLE, MCP_PW) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM pg_catalog.pg_authid")
        assert cur.fetchone()[0] > 0

    # Apply grants-only SQL (no password change).
    with cluster.connect("postgres") as conn, conn.cursor() as cur:
        cur.execute(provision.render_grants_sql(provision.LOGINS["mcp"]))

    # Original password still logs in, pg_authid is denied, data reads still work.
    with cluster.connect(MCP_ROLE, MCP_PW) as conn, conn.cursor() as cur:
        with pytest.raises(errors.InsufficientPrivilege):
            cur.execute("SELECT count(*) FROM pg_catalog.pg_authid")
        cur.execute("SELECT count(*) FROM base_loops.audience")
        assert cur.fetchone() == (1,)


def test_drift_audit_passes_when_clean_and_catches_drift(cluster, monkeypatch):
    # Clean state: check_full_reader_grants returns no failures, and the Dagster job passes
    # even when 0 Sling programs log in as hc_warehouse_reader.
    # Drift 4: unexpected third-party role added to pg_read_all_data (allow-list check).
    with cluster.connect("postgres") as conn, conn.cursor() as cur:
        cur.execute("CREATE ROLE stray_read_all_user LOGIN")
        cur.execute("GRANT pg_read_all_data TO stray_read_all_user")
    try:
        with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
            findings = check_full_reader_grants(cur)
        assert any("stray_read_all_user" in f and "unexpected member of pg_read_all_data" in f for f in findings)
        result = drift.warehouse_reader_grant_drift_job.execute_in_process(raise_on_error=False)
        assert not result.success
    finally:
        with cluster.connect("postgres") as conn, conn.cursor() as cur:
            cur.execute("REVOKE pg_read_all_data FROM stray_read_all_user")
            cur.execute("DROP ROLE stray_read_all_user")

    with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
        assert check_full_reader_grants(cur) == []


def test_full_reader_grant_failure_does_not_block_scoped_reconcile(monkeypatch):
    """M2: an error in reconcile_full_reader_grants must never stop scoped reconcile()."""
    from types import SimpleNamespace
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    order: list[str] = []

    class FakeConn:
        def rollback(self):
            order.append("rollback")

        def close(self):
            order.append("close")

    def fake_reconcile(conn, config, run_id, log):
        order.append("scoped_reconcile")
        return SimpleNamespace(status="ok", stats={"people": 1, "schemas": 2, "changes": 0, "duration_ms": 5})

    def failing_full_reader(conn, log=None):
        order.append("full_reader_reconcile")
        raise errors.LockNotAvailable("simulated lock timeout")

    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgresql://fake/db")
    monkeypatch.setattr(access_defs.psycopg2, "connect", lambda *a, **k: FakeConn())
    monkeypatch.setattr(access_defs, "reconcile", fake_reconcile)
    monkeypatch.setattr(access_defs, "reconcile_full_reader_grants", failing_full_reader)

    result = access_defs.warehouse_access_reconcile_job.execute_in_process(raise_on_error=False)
    assert result.success
    assert order == ["scoped_reconcile", "full_reader_reconcile", "rollback", "close"]

    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", cluster.url(DAGSTER_ROLE, DAGSTER_PW))
    result = drift.warehouse_reader_grant_drift_job.execute_in_process(raise_on_error=False)
    assert result.success

    # Drift 1: pg_read_all_data re-granted to MCP.
    with cluster.connect("postgres") as conn, conn.cursor() as cur:
        cur.execute(f"GRANT pg_read_all_data TO {MCP_ROLE}")
    try:
        with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
            findings = check_full_reader_grants(cur)
        assert any("pg_read_all_data" in f and MCP_ROLE in f for f in findings)
        assert any("pg_catalog.pg_authid" in f and MCP_ROLE in f for f in findings)
        assert any("pg_catalog.pg_statistic" in f and MCP_ROLE in f for f in findings)
        result = drift.warehouse_reader_grant_drift_job.execute_in_process(raise_on_error=False)
        assert not result.success
    finally:
        with cluster.connect("postgres") as conn, conn.cursor() as cur:
            cur.execute(f"REVOKE pg_read_all_data FROM {MCP_ROLE}")

    # Drift 2: missing schema grant on a newly created data schema.
    with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_ungranted_drift")
        cur.execute("CREATE TABLE base_ungranted_drift.t (id int)")
        findings = check_full_reader_grants(cur)
    try:
        assert any("base_ungranted_drift" in f and "missing USAGE" in f for f in findings)
    finally:
        with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
            cur.execute("DROP SCHEMA base_ungranted_drift CASCADE")

    # Drift 3: unexpected grant on private schema.
    with cluster.connect("postgres") as conn, conn.cursor() as cur:
        cur.execute(f"GRANT USAGE ON SCHEMA private TO {AGENT_ROLE}")
    try:
        with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
            findings = check_full_reader_grants(cur)
        assert any("denied schema private" in f and AGENT_ROLE in f for f in findings)
    finally:
        with cluster.connect("postgres") as conn, conn.cursor() as cur:
            cur.execute(f"REVOKE USAGE ON SCHEMA private FROM {AGENT_ROLE}")

    # Drift 4: unexpected third-party role added to pg_read_all_data (allow-list check).
    with cluster.connect("postgres") as conn, conn.cursor() as cur:
        cur.execute("CREATE ROLE stray_read_all_user LOGIN")
        cur.execute("GRANT pg_read_all_data TO stray_read_all_user")
    try:
        with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
            findings = check_full_reader_grants(cur)
        assert any("stray_read_all_user" in f and "unexpected member of pg_read_all_data" in f for f in findings)
        result = drift.warehouse_reader_grant_drift_job.execute_in_process(raise_on_error=False)
        assert not result.success
    finally:
        with cluster.connect("postgres") as conn, conn.cursor() as cur:
            cur.execute("REVOKE pg_read_all_data FROM stray_read_all_user")
            cur.execute("DROP ROLE stray_read_all_user")

    with cluster.connect(DAGSTER_ROLE, DAGSTER_PW) as conn, conn.cursor() as cur:
        assert check_full_reader_grants(cur) == []


def test_full_reader_grant_failure_does_not_block_scoped_reconcile(monkeypatch):
    """M2: an error in reconcile_full_reader_grants must never stop scoped reconcile()."""
    from types import SimpleNamespace
    from orpheus_engine.defs.warehouse_access import definitions as access_defs

    order: list[str] = []

    class FakeConn:
        def rollback(self):
            order.append("rollback")

        def close(self):
            order.append("close")

    def fake_reconcile(conn, config, run_id, log):
        order.append("scoped_reconcile")
        return SimpleNamespace(status="ok", stats={"people": 1, "schemas": 2, "changes": 0, "duration_ms": 5})

    def failing_full_reader(conn, log=None):
        order.append("full_reader_reconcile")
        raise errors.LockNotAvailable("simulated lock timeout")

    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgresql://fake/db")
    monkeypatch.setattr(access_defs.psycopg2, "connect", lambda *a, **k: FakeConn())
    monkeypatch.setattr(access_defs, "reconcile", fake_reconcile)
    monkeypatch.setattr(access_defs, "reconcile_full_reader_grants", failing_full_reader)

    result = access_defs.warehouse_access_reconcile_job.execute_in_process(raise_on_error=False)
    assert result.success
    assert order == ["scoped_reconcile", "full_reader_reconcile", "rollback", "close"]
