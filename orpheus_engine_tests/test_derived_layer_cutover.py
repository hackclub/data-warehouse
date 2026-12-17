"""scripts/derived_layer_cutover.py on a throwaway Postgres shaped like production.

Production before Phase 3: dbt's tables in marts_<domain>, owned by the sync
login, read by consumers through schema USAGE, table grants and default
privileges. The cutover moves each table to derived_<domain> without copying
it, leaves a security_invoker view under the old name, and every reader keeps
reading; the check finds a reader who would lose access; the rollback restores
the old layout.
"""

from __future__ import annotations

import psycopg2
import pytest

from orpheus_engine import warehouse_catalog as wc
from orpheus_engine_tests.test_warehouse_agent_login import server  # noqa: F401 - pytest fixture
from scripts import derived_layer_cutover as cutover

SYNC = "hc_warehouse_dagster"
DASHBOARD = "dl_dashboard"  # a table grant on marts_hcb.ledger, like Metabase
APP = "dl_app"  # default privileges on marts_hcb, like the HCB CRM mirror's reader
STRANGER = "dl_stranger"
PAIRS = tuple(p for p in wc.derived_marts_pairs() if p[2] in ("marts_hcb", "marts_unified"))


def _exec(server, sql, params=None):
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute(sql, params)


def _fetch(server, sql, params=None, role=None):
    with server.admin() as conn, conn.cursor() as cur:
        if role:
            cur.execute(f'SET ROLE "{role}"')
        cur.execute(sql, params)
        return cur.fetchall()


def _kind(server, name):
    rows = _fetch(
        server,
        "SELECT c.relkind, c.reloptions, pg_get_userbyid(c.relowner), c.relfilenode FROM pg_class c "
        "WHERE c.oid = to_regclass(%s)",
        (name,),
    )
    return rows[0] if rows else None


@pytest.fixture
def before_phase3(server):
    _exec(server, f"""
        DROP SCHEMA IF EXISTS marts_hcb, derived_hcb, marts_unified, derived_unified CASCADE;
        DO $$ BEGIN
          IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{SYNC}') THEN CREATE ROLE {SYNC}; END IF;
          IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{DASHBOARD}') THEN CREATE ROLE {DASHBOARD}; END IF;
          IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{APP}') THEN CREATE ROLE {APP}; END IF;
          IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{STRANGER}') THEN CREATE ROLE {STRANGER}; END IF;
        END $$;
        CREATE SCHEMA marts_hcb AUTHORIZATION {SYNC};
        CREATE SCHEMA marts_unified AUTHORIZATION {SYNC};
        GRANT USAGE ON SCHEMA marts_hcb TO {DASHBOARD}, {APP};
        ALTER DEFAULT PRIVILEGES FOR ROLE {SYNC} IN SCHEMA marts_hcb GRANT SELECT ON TABLES TO {APP};
        SET ROLE {SYNC};
        CREATE TABLE marts_hcb.ledger AS SELECT g AS id, g * 100 AS amount_cents FROM generate_series(1, 500) g;
        CREATE INDEX ledger_id ON marts_hcb.ledger (id);
        CREATE TABLE marts_hcb.orgs AS SELECT 1 AS event_id, 'org' AS slug;
        CREATE TABLE marts_hcb.ledger__dbt_backup AS SELECT 1 AS id;
        CREATE TABLE marts_unified.events AS SELECT 'a@example.org' AS email;
        GRANT SELECT ON marts_hcb.ledger TO {DASHBOARD};
        RESET ROLE;
    """)
    from orpheus_engine.warehouse_reader_grants import reconcile_full_reader_grants

    with server.admin() as conn:
        reconcile_full_reader_grants(conn)
    yield
    _exec(server, "DROP SCHEMA IF EXISTS marts_hcb, derived_hcb, marts_unified, derived_unified CASCADE")


def test_cutover_moves_tables_and_every_reader_keeps_reading(server, before_phase3):
    filenode = _kind(server, "marts_hcb.ledger")[3]
    _exec(server, cutover.render_cutover_sql(PAIRS))

    # The same table (no copy), now in derived_hcb, with its index.
    assert _kind(server, "derived_hcb.ledger")[0] == "r"
    assert _kind(server, "derived_hcb.ledger")[3] == filenode
    assert _fetch(server, "SELECT indexrelid::regclass::text FROM pg_index WHERE indrelid = 'derived_hcb.ledger'::regclass") == [
        ("derived_hcb.ledger_id",)
    ]
    for view in ("marts_hcb.ledger", "marts_hcb.orgs", "marts_unified.events"):
        assert _kind(server, view)[:3] == ("v", ["security_invoker=true"], SYNC), view
    # dbt's scratch table stays where it was.
    assert _kind(server, "marts_hcb.ledger__dbt_backup")[0] == "r"
    assert _kind(server, "derived_hcb.ledger__dbt_backup") is None
    assert _fetch(server, "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'derived_hcb'") == [(SYNC,)]

    # The table grant and the default privilege both still work, through the view.
    for role in (DASHBOARD, APP):
        assert _fetch(server, "SELECT count(*), sum(amount_cents) FROM marts_hcb.ledger", role=role) == [(500, 12525000)]
    assert _fetch(server, "SELECT count(*) FROM marts_hcb.orgs", role=APP) == [(1,)]
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        _fetch(server, "SELECT count(*) FROM marts_hcb.orgs", role=DASHBOARD)
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        _fetch(server, "SELECT count(*) FROM marts_hcb.ledger", role=STRANGER)
    # The agents' login (pg_read_all_data) reads both layers.
    with server.agent() as conn, conn.cursor() as cur:
        cur.execute("SELECT (SELECT count(*) FROM marts_hcb.ledger), (SELECT count(*) FROM derived_hcb.ledger)")
        assert cur.fetchall() == [(500, 500)]
        assert cutover.check(cur, PAIRS) == []

    # A table the sync creates in derived_hcb later is readable by the default-privilege reader.
    _exec(server, f"SET ROLE {SYNC}; CREATE TABLE derived_hcb.later AS SELECT 1 AS id; RESET ROLE")
    assert _fetch(server, "SELECT id FROM derived_hcb.later", role=APP) == [(1,)]
    _exec(server, "DROP TABLE derived_hcb.later")

    # Running it again changes nothing.
    _exec(server, cutover.render_cutover_sql(PAIRS))
    assert _kind(server, "derived_hcb.ledger")[3] == filenode
    with server.agent() as conn, conn.cursor() as cur:
        assert cutover.check(cur, PAIRS) == []


def test_check_finds_a_reader_who_would_lose_access(server, before_phase3):
    with server.agent() as conn, conn.cursor() as cur:
        before = cutover.check(cur, PAIRS)
    assert "marts_hcb.ledger is relkind r, not a view" in before
    assert "schema derived_hcb is missing" in before
    _exec(server, cutover.render_cutover_sql(PAIRS))
    _exec(server, f"""
        REVOKE SELECT ON derived_hcb.ledger FROM {DASHBOARD};
        REVOKE USAGE ON SCHEMA derived_hcb FROM {APP};
        ALTER DEFAULT PRIVILEGES FOR ROLE {SYNC} IN SCHEMA derived_hcb REVOKE SELECT ON TABLES FROM {APP};
        SET ROLE {SYNC}; CREATE TABLE derived_unified.orphan AS SELECT 1 AS id; RESET ROLE;
    """)
    with server.agent() as conn, conn.cursor() as cur:
        failures = cutover.check(cur, PAIRS)
    assert failures == [
        f"{DASHBOARD} may read marts_hcb.ledger but not derived_hcb.ledger",
        f"{APP} has USAGE on marts_hcb but not on derived_hcb",
        f"default privilege SELECT for {APP} on tables {SYNC} creates is on marts_hcb, not derived_hcb",
        "table derived_unified.orphan has no view marts_unified.orphan",
    ]


def test_cutover_refuses_a_table_in_both_schemas_and_changes_nothing(server, before_phase3):
    _exec(server, f"CREATE SCHEMA derived_hcb AUTHORIZATION {SYNC}; CREATE TABLE derived_hcb.orgs (event_id int)")
    with pytest.raises(psycopg2.errors.RaiseException, match="both exist"):
        _exec(server, cutover.render_cutover_sql(PAIRS))
    for table in ("marts_hcb.ledger", "marts_hcb.orgs", "marts_unified.events"):
        assert _kind(server, table)[0] == "r", table
    assert _kind(server, "derived_unified.events") is None


def test_rollback_restores_the_tables_and_their_readers(server, before_phase3):
    filenode = _kind(server, "marts_hcb.ledger")[3]
    _exec(server, cutover.render_cutover_sql(PAIRS))
    _exec(server, cutover.render_rollback_sql(PAIRS))
    assert _kind(server, "marts_hcb.ledger")[0] == "r"
    assert _kind(server, "marts_hcb.ledger")[3] == filenode
    assert _fetch(server, "SELECT count(*) FROM pg_namespace WHERE nspname IN ('derived_hcb', 'derived_unified')") == [(0,)]
    for role in (DASHBOARD, APP):
        assert _fetch(server, "SELECT count(*) FROM marts_hcb.ledger", role=role) == [(500,)]
    assert _fetch(server, "SELECT count(*) FROM marts_unified.events") == [(1,)]


def test_the_cli_renders_without_sending_and_sends_through_the_admin_tool(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(cutover.subprocess, "run", lambda cmd, **kw: calls.append(cmd) or type("R", (), {"returncode": 0})())
    assert cutover.main(["sql"]) == 0
    sql = capsys.readouterr().out
    assert sql.startswith("BEGIN;\nSET LOCAL lock_timeout = '5s';") and sql.rstrip().endswith("COMMIT;")
    for _, derived, marts in wc.derived_marts_pairs():
        assert f"('{derived}', '{marts}')" in sql
        assert f"COMMENT ON SCHEMA \"{derived}\"" in sql
    assert cutover.main(["run", "--reason", "test"]) == 0
    assert calls == [] and "dry run" in capsys.readouterr().out
    assert cutover.main(["run", "--rollback", "--reason", "test reason", "--execute"]) == 0
    (command,) = calls
    assert command[1].endswith("bin/warehouse-admin-psql") and command[2:5] == ["--reason", "test reason", "-c"]
    assert "derived_layer_rollback" in command[5]
