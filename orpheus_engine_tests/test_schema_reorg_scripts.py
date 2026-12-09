"""scripts/phase1_schema_prep.py and scripts/schema_reorg_cutover.py on a throwaway Postgres.

Every SQL step runs twice (idempotent), guards refuse what they should, and the
Phase 2 cutover renames the whole catalog in one transaction and rolls back.
The CLIs never send anything without --execute. Skipped when initdb/pg_ctl are
not installed.
"""

from __future__ import annotations

import json
from contextlib import closing

import psycopg2
import pytest

from orpheus_engine import warehouse_catalog as wc
from orpheus_engine.defs.dlt.lock_safe_postgres import staging_table_identifier
from orpheus_engine_tests.test_warehouse_agent_login import AGENT, MCP, server  # noqa: F401
from scripts import phase1_schema_prep as prep
from scripts import schema_reorg_cutover as cutover

DATASET = "airtable_genesis"
STAGING = "airtable_genesis_staging"


def _exec(server, sql):
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute(sql)


def _fetch(server, sql, params=None):
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


@pytest.fixture
def warehouse(server):
    """A small warehouse shaped like production before Phase 1."""
    _exec(server, """
        DO $$ BEGIN
          IF to_regrole('hc_warehouse_dagster') IS NULL THEN CREATE ROLE hc_warehouse_dagster; END IF;
        END $$;
        GRANT CREATE ON DATABASE warehouse TO hc_warehouse_dagster;
        DROP SCHEMA IF EXISTS ops, private, internal, airtable_genesis, airtable_genesis_staging,
            _fivetran_log, public_loops_analytics, review, outside CASCADE;
        DROP EXTENSION IF EXISTS pg_stat_statements;
        CREATE EXTENSION pg_stat_statements SCHEMA public;
        CREATE SCHEMA airtable_genesis AUTHORIZATION hc_warehouse_dagster;
        CREATE SCHEMA airtable_genesis_staging AUTHORIZATION hc_warehouse_dagster;
        CREATE TABLE airtable_genesis_staging.projects (id int);
        CREATE SCHEMA _fivetran_log;
        CREATE TABLE _fivetran_log.log (id int);
        CREATE SCHEMA public_loops_analytics;
        CREATE TABLE public_loops_analytics.hack_clubbers (email text);
        CREATE SCHEMA review;
        CREATE TABLE review.users (id int);
        CREATE SCHEMA outside;
    """)
    yield server
    _exec(server, """
        DROP SCHEMA IF EXISTS ops, private, internal, airtable_genesis, airtable_genesis_staging,
            _fivetran_log, public_loops_analytics, review, outside CASCADE;
        DROP EXTENSION IF EXISTS pg_stat_statements;
    """)


# --- Phase 1 -------------------------------------------------------------------


def test_pre_deploy_creates_hidden_schemas_and_moves_the_extension(warehouse):
    for _ in range(2):  # idempotent
        _exec(warehouse, prep.render_pre_deploy_sql())
    owners = dict(_fetch(
        warehouse,
        "SELECT nspname, pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = ANY(%s)",
        (list(wc.HIDDEN_SCHEMAS),),
    ))
    assert owners == {"ops": "hc_warehouse_dagster", "private": "hc_warehouse_dagster", "internal": "postgres"}
    assert _fetch(
        warehouse,
        "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace "
        "WHERE e.extname = 'pg_stat_statements'",
    ) == [("internal",)]
    assert _fetch(warehouse, "SELECT obj_description('ops'::regnamespace, 'pg_namespace')")[0][0] == (
        wc.schemas_by_name()["ops"].comment
    )
    with warehouse.agent() as conn, conn.cursor() as cur:
        report = prep.check_pre_deploy(cur)
    assert report.failed == [], report.failed


def test_pre_deploy_fixes_a_schema_a_sync_made_first_and_stray_grants(warehouse):
    _exec(warehouse, f"""
        CREATE SCHEMA private AUTHORIZATION hc_warehouse_dagster;
        GRANT USAGE ON SCHEMA private TO PUBLIC;
        GRANT USAGE ON SCHEMA private TO "{AGENT.role}", "{MCP.role}";
    """)
    _exec(warehouse, prep.render_pre_deploy_sql())
    assert _fetch(
        warehouse,
        "SELECT count(*) FROM pg_namespace n, aclexplode(n.nspacl) a "
        "WHERE n.nspname = 'private' AND a.grantee <> n.nspowner",
    ) == [(0,)]


def test_drop_staging_waits_for_the_new_dlt_tables(warehouse):
    _exec(warehouse, prep.render_pre_deploy_sql())
    sql = prep.render_drop_staging_sql([STAGING])
    with pytest.raises(psycopg2.errors.RaiseException, match="has not loaded this dataset yet"):
        _exec(warehouse, sql)
    assert _fetch(warehouse, "SELECT to_regnamespace(%s) IS NOT NULL", (STAGING,)) == [(True,)]
    physical = staging_table_identifier(DATASET, "projects")
    _exec(warehouse, f'CREATE TABLE ops."{physical}" (id int)')
    for _ in range(2):
        _exec(warehouse, sql)
    assert _fetch(warehouse, "SELECT to_regnamespace(%s)", (STAGING,)) == [(None,)]
    # ops and its tables are untouched.
    assert _fetch(warehouse, "SELECT to_regclass(%s) IS NOT NULL", (f'ops."{physical}"',)) == [(True,)]


def test_drops_refuse_when_something_outside_depends(warehouse):
    _exec(warehouse, "CREATE VIEW outside.uses_review AS SELECT id FROM review.users")
    sql = prep.render_drop_dead_sql()
    with pytest.raises(psycopg2.errors.RaiseException, match="outside.uses_review depend on it"):
        _exec(warehouse, sql)
    # One transaction per schema: _fivetran_log and public_loops_analytics come first and went.
    assert _fetch(warehouse, "SELECT to_regnamespace('_fivetran_log')") == [(None,)]
    assert _fetch(warehouse, "SELECT to_regnamespace('review') IS NOT NULL") == [(True,)]
    with warehouse.agent() as conn, conn.cursor() as cur:
        report = prep.check_before(cur)
    assert any("outside.uses_review" in line for line in report.failed)
    _exec(warehouse, "DROP VIEW outside.uses_review")
    for _ in range(2):
        _exec(warehouse, sql)
    assert _fetch(warehouse, "SELECT count(*) FROM pg_namespace WHERE nspname = ANY(%s)", (list(prep.DEAD_SCHEMAS),)) == [(0,)]


def test_check_deploy_reports_the_moves_and_each_dataset(warehouse, monkeypatch):
    monkeypatch.setattr(prep, "staging_schemas", lambda: {STAGING: DATASET})
    _exec(warehouse, prep.render_pre_deploy_sql())
    with warehouse.agent() as conn, conn.cursor() as cur:
        before = prep.check_deploy(cur, None)
    assert any("QuickBooks token is in private.quickbooks_oauth" in f for f in before.failed)
    assert any(f"{DATASET} staged through ops" in f for f in before.failed)
    version = staging_table_identifier(DATASET, "_dlt_version")
    _exec(warehouse, f"""
        CREATE TABLE private.quickbooks_oauth (client_id text PRIMARY KEY, refresh_token text);
        INSERT INTO private.quickbooks_oauth VALUES ('c', 'fake');
        ALTER TABLE private.quickbooks_oauth ENABLE ROW LEVEL SECURITY;
        CREATE TABLE ops.slack_audit_logs_sync_state (key text PRIMARY KEY, value text);
        CREATE TABLE ops."{version}" (version int);
        CREATE TABLE airtable_genesis._dlt_loads (load_id text, status int, inserted_at timestamptz);
        INSERT INTO airtable_genesis._dlt_loads VALUES ('1', 0, now());
    """)
    from datetime import datetime, timedelta, timezone

    with warehouse.agent() as conn, conn.cursor() as cur:
        after = prep.check_deploy(cur, datetime.now(timezone.utc) - timedelta(hours=1))
        late = prep.check_deploy(cur, datetime.now(timezone.utc) + timedelta(hours=1))
    assert after.failed == [], after.failed
    assert any("completed a load since" in f for f in late.failed)


def test_check_catalog_compares_live_schemas(warehouse, monkeypatch):
    fake = (
        wc.CatalogSchema("airtable_genesis", "base_airtable_genesis", "base", "x", "dlt", "live", True, "agents", "c"),
        wc.CatalogSchema("review", None, "base", "x", "sling", "drop_phase1", False, "agents", "c", source_host="external"),
    )
    monkeypatch.setattr(wc, "load_schemas", lambda path=None: fake)
    with warehouse.agent() as conn, conn.cursor() as cur:
        report = prep.check_catalog(cur, "after")
    assert any("every live schema is in warehouse_catalog.json" in f and "outside" in f for f in report.failed)


def test_cli_never_sends_without_execute(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(prep.subprocess, "run", lambda *a, **k: calls.append(a) or type("R", (), {"returncode": 0})())
    assert prep.main(["run", "pre-deploy", "--reason", "test reason"]) == 0
    out = capsys.readouterr().out
    assert "CREATE SCHEMA IF NOT EXISTS \"ops\"" in out and "dry run" in out
    assert calls == []
    assert prep.main(["run", "drop-dead", "--reason", "test reason", "--execute"]) == 0
    (command,) = calls[0]
    assert command[1].endswith("bin/warehouse-admin-psql")
    assert command[2:4] == ["--reason", "test reason"] and command[4] == "-c"
    assert 'DROP SCHEMA IF EXISTS "_fivetran_log" CASCADE;' in command[5]
    assert prep.main(["sql", "drop-staging"]) == 0
    assert capsys.readouterr().out.count("DROP SCHEMA IF EXISTS") == 20


# --- Phase 2 cutover -------------------------------------------------------------


@pytest.fixture
def full_warehouse(server):
    """Every schema the catalog renames, with one table and a grant each."""
    renames = wc.phase2_renames()
    statements = []
    for old, new in renames:
        statements += [
            f'DROP SCHEMA IF EXISTS "{old}" CASCADE;',
            f'DROP SCHEMA IF EXISTS "{new}" CASCADE;',
            f'CREATE SCHEMA "{old}";',
            f'CREATE TABLE "{old}".t (id int);',
            f'GRANT USAGE ON SCHEMA "{old}" TO "{AGENT.role}";',
        ]
    _exec(server, "\n".join(statements))
    yield server
    _exec(server, "\n".join(
        f'DROP SCHEMA IF EXISTS "{old}" CASCADE; DROP SCHEMA IF EXISTS "{new}" CASCADE;'
        for old, new in renames
    ))


def test_full_cutover_renames_everything_keeps_grants_and_rolls_back(full_warehouse, tmp_path):
    renames = cutover.select_renames()
    assert len(renames) == len(wc.phase2_renames()) > 100
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        before = cutover.snapshot_acls(cur, [o for o, _ in renames])
    _exec(full_warehouse, cutover.render_cutover_sql(renames))
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.verify(cur, renames, before) == []
    # Running it again is refused as a whole: the sources are gone.
    with pytest.raises(psycopg2.errors.RaiseException, match="cutover refused"):
        _exec(full_warehouse, cutover.render_cutover_sql(renames))
    rollback = cutover.select_renames(rollback=True)
    _exec(full_warehouse, cutover.render_cutover_sql(rollback))
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.verify(cur, renames, before) != []
        assert cutover.snapshot_acls(cur, [o for o, _ in renames]) == before


def test_cutover_is_all_or_nothing(full_warehouse):
    renames = cutover.select_renames(["hcb", "stardance"])
    _exec(full_warehouse, 'CREATE SCHEMA "base_stardance"')
    with pytest.raises(psycopg2.errors.RaiseException, match="existing targets \\[base_stardance\\]"):
        _exec(full_warehouse, cutover.render_cutover_sql(renames))
    assert _fetch(full_warehouse, "SELECT to_regnamespace('hcb') IS NOT NULL") == [(True,)]
    _exec(full_warehouse, 'DROP SCHEMA "base_stardance"')


def test_regrant_sql_restores_grants_on_the_new_names(full_warehouse):
    renames = cutover.select_renames(["hcb"])
    before = {"hcb": {"owner": "postgres", "grants": [f'"{AGENT.role}":USAGE', "PUBLIC:USAGE"], "relations": 1}}
    sql = cutover.render_regrant_sql(renames, before)
    assert f'GRANT USAGE ON SCHEMA "base_hcb" TO "{AGENT.role}";' in sql
    assert 'GRANT USAGE ON SCHEMA "base_hcb" TO PUBLIC;' in sql
    _exec(full_warehouse, cutover.render_cutover_sql(renames))
    _exec(full_warehouse, sql)
    _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames(["hcb"], rollback=True)))


def test_cutover_refuses_bad_input():
    with pytest.raises(ValueError):
        cutover.select_renames(["no_such_schema"])
    with pytest.raises(ValueError):
        cutover.render_cutover_sql([("a", "b"), ("c", "b")])
    with pytest.raises(ValueError):
        cutover.render_cutover_sql([("a", "b"), ("b", "c")])
    with pytest.raises(ValueError):
        cutover.render_cutover_sql([])


def test_cutover_cli_dry_run(monkeypatch, capsys, tmp_path):
    calls = []
    monkeypatch.setattr(cutover.subprocess, "run", lambda *a, **k: calls.append(a))
    assert cutover.main(["run", "--reason", "phase 2", "--only", "hcb"]) == 0
    out = capsys.readouterr().out
    assert 'ALTER SCHEMA "hcb" RENAME TO "base_hcb";' in out and "dry run" in out
    assert calls == []
    assert cutover.main(["sql", "--rollback", "--only", "hcb"]) == 0
    assert 'ALTER SCHEMA "base_hcb" RENAME TO "hcb";' in capsys.readouterr().out
    snapshot = tmp_path / "s.json"
    snapshot.write_text(json.dumps({"hcb": {"owner": "x", "grants": ["metabase:USAGE"], "relations": 1}}))
    assert cutover.main(["regrant", "--only", "hcb", "--snapshot", str(snapshot)]) == 0
    assert 'GRANT USAGE ON SCHEMA "base_hcb" TO "metabase";' in capsys.readouterr().out
