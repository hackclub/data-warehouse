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
    from orpheus_engine.warehouse_reader_grants import reconcile_full_reader_grants

    with warehouse.admin() as conn:
        reconcile_full_reader_grants(conn)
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
        wc.CatalogSchema("base_airtable_genesis", "base", "x", "dlt", "live", True, "agents", "c",
                         previous_name="airtable_genesis"),
        wc.CatalogSchema("review", "base", "x", "sling", "drop_phase1", False, "agents", "c", source_host="external"),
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

FIVETRAN = "fivetran"
SYNC = "hc_warehouse_dagster"
EXPLORER = "phase2-test-explorer"
LEGACY_FIVETRAN = "airtable_unified_ysws_projects_db_app3a5kjwyqxmlogh"


def _phase1_schemas():
    """Every schema production has before Phase 2 (Phase 1 names), from the catalog."""
    return sorted(
        s.phase1_name for s in wc.load_schemas()
        if s.status not in ("drop_phase1", "new_phase2", "new_phase3")
    )


@pytest.fixture
def full_warehouse(server):
    """Production before Phase 2: every catalog schema, shaped like the real ones that matter."""
    renames = wc.phase2_renames()
    transfers = {
        old for old, new in renames if new in dict(wc.phase2_owner_transfers())
    }
    managed = [s for s in _phase1_schemas() if s not in ("public", "ops", "private", "internal")]
    statements = [
        "DO $$ BEGIN",
        f"  IF to_regrole('{FIVETRAN}') IS NULL THEN CREATE ROLE {FIVETRAN}; END IF;",
        f"  IF to_regrole('{SYNC}') IS NULL THEN CREATE ROLE {SYNC}; END IF;",
        f"  IF to_regrole('{EXPLORER}') IS NULL THEN CREATE ROLE \"{EXPLORER}\"; END IF;",
        "  IF to_regrole('metabase') IS NULL THEN CREATE ROLE metabase; END IF;",
        "END $$;",
        f"GRANT CREATE ON DATABASE warehouse TO {SYNC};",
        "DROP VIEW IF EXISTS public.fd_cases, public.gdpr_requests, public.infra_tickets;",
        "DROP SCHEMA IF EXISTS marts_ops CASCADE;",
    ]
    for old, new in renames:
        statements.append(f'DROP SCHEMA IF EXISTS "{new}" CASCADE;')
    for name in managed + ["ops", "private", "internal"]:
        statements.append(f'DROP SCHEMA IF EXISTS "{name}" CASCADE;')
    # Schemas other tests in this module left behind.
    statements += [
        "DO $$ DECLARE s text; BEGIN",
        "  FOR s IN SELECT nspname FROM pg_namespace WHERE nspname !~ '^pg_'",
        "           AND nspname NOT IN ('information_schema', 'public') LOOP",
        "    EXECUTE format('DROP SCHEMA %I CASCADE', s);",
        "  END LOOP;",
        "END $$;",
    ]
    for name in ["ops", "private", "internal"] + managed:
        owner = FIVETRAN if name in transfers or name == "finance_2026" else SYNC
        statements += [
            f'CREATE SCHEMA "{name}" AUTHORIZATION {owner};',
            f'GRANT USAGE ON SCHEMA "{name}" TO "{AGENT.role}";',
        ]
        if name != "warehouse_metadata":  # holds only the freshness table and views
            statements += [
                f'CREATE TABLE "{name}".t (id int, email text);',
                f'ALTER TABLE "{name}".t OWNER TO {owner};',
            ]
    statements += [
        # Fivetran's paused Airtable snapshots: a grant and a second table it owns.
        'CREATE TABLE "airtable_arcade__summer_24__app4kcwulfb02bv8q".users (auth_token text);',
        'ALTER TABLE "airtable_arcade__summer_24__app4kcwulfb02bv8q".users OWNER TO fivetran;',
        'GRANT USAGE ON SCHEMA "airtable_arcade__summer_24__app4kcwulfb02bv8q" TO metabase;',
        # Column-level grants travel with the table.
        'GRANT SELECT (id) ON agh_fulfillment_zenventory.t TO metabase;',
        # warehouse_metadata: the freshness table and its two views.
        "CREATE TABLE warehouse_metadata.asset_sync_status (schema_name text, asset_key text);",
        "CREATE VIEW warehouse_metadata.asset_freshness AS SELECT * FROM warehouse_metadata.asset_sync_status;",
        "CREATE VIEW warehouse_metadata.mirror_freshness AS SELECT schema_name FROM warehouse_metadata.asset_freshness;",
        f"ALTER TABLE warehouse_metadata.asset_sync_status OWNER TO {SYNC};",
        f"ALTER VIEW warehouse_metadata.asset_freshness OWNER TO {SYNC};",
        f"ALTER VIEW warehouse_metadata.mirror_freshness OWNER TO {SYNC};",
        # The stale public views.
        "CREATE VIEW public.fd_cases AS SELECT 1 AS record_id;",
        "CREATE VIEW public.gdpr_requests AS SELECT 2 AS record_id;",
        "CREATE VIEW public.infra_tickets AS SELECT 3 AS record_id;",
        # A dashboard role whose search path names a renamed schema.
        f'ALTER ROLE "{EXPLORER}" SET search_path = airtable_unified_ysws_projects_db, public;',
        # A function whose body names its own schema.
        "CREATE TABLE slack.member_analytics_csv (user_id text);",
        "CREATE FUNCTION slack.dedupe_member_analytics_csv() RETURNS bigint LANGUAGE sql "
        "AS $f$ SELECT count(*) FROM slack.member_analytics_csv $f$;",
        # An old dlt staging table (empty after its load) named after the old dataset.
        'CREATE TABLE ops."dlt_stg__airtable_genesis__projects" (id int);',
        'CREATE TABLE ops."dlt_stg__base_airtable_genesis__projects" (id int);',
    ]
    _exec(server, "\n".join(statements))
    yield server
    _exec(server, "\n".join(
        [f'DROP SCHEMA IF EXISTS "{n}" CASCADE;' for n in managed + ["ops", "private", "internal"]]
        + [f'DROP SCHEMA IF EXISTS "{new}" CASCADE;' for _, new in renames]
        + ["DROP SCHEMA IF EXISTS marts_ops CASCADE;",
           "DROP VIEW IF EXISTS public.fd_cases, public.gdpr_requests, public.infra_tickets;",
           f'ALTER ROLE "{EXPLORER}" RESET search_path;']
    ))


def _search_path(server, role):
    rows = _fetch(
        server,
        "SELECT c FROM pg_db_role_setting s, unnest(s.setconfig) c "
        "WHERE s.setrole = to_regrole(%s) AND c LIKE 'search_path=%%'",
        (role,),
    )
    return rows[0][0] if rows else None


def test_check_catalog_before_and_after(full_warehouse):
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.check_catalog(cur, "before") == []
        assert cutover.check_catalog(cur, "after") != []
    _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames()))
    from orpheus_engine.warehouse_reader_grants import reconcile_full_reader_grants

    with full_warehouse.admin() as conn:
        reconcile_full_reader_grants(conn)
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.check_catalog(cur, "after") == []
        assert cutover.check_catalog(cur, "before") != []


def test_check_catalog_accepts_registered_native_sync_schemas(full_warehouse):
    """Native Airtable/Orchard schemas pass when their sync's state table names them."""
    _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames()))
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        # Before the native syncs ever ran, their state tables do not exist.
        assert cutover.dynamic_schema_names(cur) == {"base_airtable_": set(), "base_orchard_": set()}
        assert cutover.check_catalog(cur, "after") == []
    _exec(full_warehouse, """
        CREATE TABLE ops.airtable_sync_state (base_id text, table_id text, target_schema text);
        CREATE TABLE ops.orchard_sync_state (database_id text, target_schema text);
        CREATE TABLE ops.orchard_sync_table_status (database_id text, target_schema text, table_name text);
        INSERT INTO ops.airtable_sync_state VALUES
            ('appExample1', 'tbl1', 'base_airtable_example_one'),
            ('appExample1', 'tbl2', 'base_airtable_example_one'),
            ('appExample2', 'tbl1', 'base_airtable_example_two'),
            ('appExample3', 'tbl1', NULL),
            ('appExample4', 'tbl1', 'not_a_native_prefix');
        INSERT INTO ops.orchard_sync_state VALUES ('db1', 'base_orchard_example_db');
        -- A database the catalog sync has seen before its first data sync.
        INSERT INTO ops.orchard_sync_table_status VALUES ('db2', 'base_orchard_example_new', 't');
        CREATE SCHEMA base_airtable_example_one;
        CREATE SCHEMA base_airtable_example_two;
        CREATE SCHEMA base_orchard_example_db;
        CREATE SCHEMA base_orchard_example_new;
    """)
    from orpheus_engine.warehouse_reader_grants import reconcile_full_reader_grants

    with full_warehouse.admin() as conn:
        reconcile_full_reader_grants(conn)
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.dynamic_schema_names(cur) == {
            "base_airtable_": {"base_airtable_example_one", "base_airtable_example_two"},
            "base_orchard_": {"base_orchard_example_db", "base_orchard_example_new"},
        }
        assert cutover.check_catalog(cur, "after") == []

    # A schema with a native prefix that no sync registered is still undeclared,
    # and so is a registered name without the family's prefix.
    _exec(full_warehouse, "CREATE SCHEMA base_airtable_stray; CREATE SCHEMA not_a_native_prefix;")
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        (failure,) = cutover.check_catalog(cur, "after")
    assert "not in warehouse_catalog.json" in failure
    assert "base_airtable_stray" in failure and "not_a_native_prefix" in failure
    assert "example" not in failure
    _exec(full_warehouse, "DROP SCHEMA base_airtable_stray; DROP SCHEMA not_a_native_prefix;")

    # A pinned schema (base_airtable_arcade) is both listed and registered: fine.
    _exec(full_warehouse, "INSERT INTO ops.airtable_sync_state VALUES ('app4kCWulfB02bV8Q', 'tbl1', 'base_airtable_arcade')")
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.check_catalog(cur, "after") == []

    # A native sync writing a schema the catalog lists as another source's fails.
    _exec(
        full_warehouse,
        "INSERT INTO ops.airtable_sync_state VALUES ('appExample5', 'tbl1', 'base_airtable_program_engagements')",
    )
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        (failure,) = cutover.check_catalog(cur, "after")
    assert "registered by a native sync" in failure and "base_airtable_program_engagements" in failure
    assert "base_airtable_arcade" not in failure


def test_check_catalog_cli_reports_native_schema_counts(monkeypatch, capsys):
    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    class Conn:
        def cursor(self):
            return Cursor()

        def close(self):
            pass

    monkeypatch.setattr(cutover, "_connect_readonly", lambda env_file: Conn())
    monkeypatch.setattr(cutover, "check_catalog", lambda cur, phase: [])
    monkeypatch.setattr(
        cutover,
        "dynamic_schema_names",
        lambda cur: {"base_airtable_": {"base_airtable_a", "base_airtable_b"}, "base_orchard_": {"base_orchard_c"}},
    )
    assert cutover.main(["check-catalog", "--env-file", "unused.env", "--phase", "after"]) == 0
    out = capsys.readouterr().out
    assert "2 base_airtable_*" in out and "1 base_orchard_*" in out
    assert "0 failures" in out


def test_full_cutover_does_every_step_keeps_grants_and_rolls_back(full_warehouse):
    renames = cutover.select_renames()
    assert len(renames) == len(wc.phase2_renames()) == 119
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        before = cutover.take_snapshot(cur)
    assert set(before["_dropped_views"]) == {"public.fd_cases", "public.gdpr_requests", "public.infra_tickets"}

    _exec(full_warehouse, cutover.render_cutover_sql(renames))
    # marts_ops is newly created by cutover; grant agent USAGE/SELECT to verify its views.
    _exec(
        full_warehouse,
        f"GRANT USAGE ON SCHEMA marts_ops TO {AGENT.role}; "
        f"GRANT SELECT ON ALL TABLES IN SCHEMA marts_ops TO {AGENT.role};",
    )
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.verify(cur, renames, before) == []
        assert cutover.verify_extras(cur) == []
    # The paused Fivetran snapshots and every table in them belong to the sync login now.
    assert _fetch(
        full_warehouse,
        "SELECT pg_get_userbyid(nspowner), (SELECT array_agg(DISTINCT pg_get_userbyid(relowner)) "
        "FROM pg_class WHERE relnamespace = n.oid AND relkind = 'r') FROM pg_namespace n "
        "WHERE nspname = 'base_airtable_arcade'",
    ) == [(SYNC, [SYNC])]
    # finance_2026 is untouched.
    assert _fetch(
        full_warehouse,
        "SELECT nspname, pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = %s",
        ("finance_2026",),
    ) == [("finance_2026", FIVETRAN)]
    # Grants and column grants moved with the schemas.
    assert _fetch(
        full_warehouse,
        "SELECT has_column_privilege('metabase', 'base_zenventory.t', 'id', 'SELECT'), "
        "has_schema_privilege('metabase', 'base_airtable_arcade', 'USAGE')",
    ) == [(True, True)]
    # warehouse_metadata split into ops (table) and marts_ops (security_invoker views).
    assert _fetch(full_warehouse, "SELECT to_regnamespace('warehouse_metadata') IS NULL") == [(True,)]
    assert _fetch(
        full_warehouse,
        "SELECT c.oid::regclass::text, c.reloptions FROM pg_class c "
        "WHERE c.oid::regclass::text IN ('ops.asset_sync_status', 'marts_ops.asset_freshness', "
        "'marts_ops.mirror_freshness') ORDER BY 1",
    ) == [
        ("marts_ops.asset_freshness", ["security_invoker=true"]),
        ("marts_ops.mirror_freshness", ["security_invoker=true"]),
        ("ops.asset_sync_status", None),
    ]
    assert _fetch(full_warehouse, "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'marts_ops'") == [(SYNC,)]
    # public holds no tables or views; the hidden Metabase uploads schema exists.
    assert _fetch(
        full_warehouse,
        "SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r','v')",
    ) == [(0,)]
    assert _fetch(full_warehouse, "SELECT to_regnamespace('ops_metabase_uploads') IS NOT NULL") == [(True,)]
    # The dashboard role's search path and the function body follow the renames.
    assert _search_path(full_warehouse, EXPLORER) == (
        "search_path=base_airtable_unified_ysws_projects_db, public"
    )
    assert _fetch(full_warehouse, "SELECT base_slack.dedupe_member_analytics_csv()") == [(0,)]
    # Comments come from the catalog.
    assert _fetch(full_warehouse, "SELECT obj_description('base_hcb'::regnamespace, 'pg_namespace')")[0][0] == (
        wc.schemas_by_name()["base_hcb"].comment
    )

    # Running it again is refused as a whole: the sources are gone.
    with pytest.raises(psycopg2.errors.RaiseException, match="cutover refused"):
        _exec(full_warehouse, cutover.render_cutover_sql(renames))

    _exec(full_warehouse, cutover.render_rollback_sql(before))
    with full_warehouse.agent() as conn, conn.cursor() as cur:
        assert cutover.check_catalog(cur, "before") == []
        after_rollback = cutover.take_snapshot(cur)
    assert after_rollback == before
    assert _search_path(full_warehouse, EXPLORER) == "search_path=airtable_unified_ysws_projects_db, public"
    assert _fetch(full_warehouse, "SELECT slack.dedupe_member_analytics_csv()") == [(0,)]
    assert _fetch(
        full_warehouse,
        "SELECT pg_get_userbyid(relowner) FROM pg_class "
        "WHERE oid = 'airtable_arcade__summer_24__app4kcwulfb02bv8q.users'::regclass",
    ) == [(FIVETRAN,)]


def test_cutover_is_all_or_nothing(full_warehouse):
    _exec(full_warehouse, 'CREATE SCHEMA "base_stardance"')
    with pytest.raises(psycopg2.errors.RaiseException, match="existing targets \\[base_stardance\\]"):
        _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames()))
    assert _fetch(
        full_warehouse,
        "SELECT to_regnamespace('hcb') IS NOT NULL, to_regnamespace('marts_ops') IS NULL, "
        "to_regclass('public.fd_cases') IS NOT NULL",
    ) == [(True, True, True)]


def test_cutover_refuses_when_marts_ops_exists(full_warehouse):
    _exec(full_warehouse, "CREATE SCHEMA marts_ops")
    with pytest.raises(psycopg2.errors.RaiseException, match="marts_ops already exists"):
        _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames()))
    assert _fetch(full_warehouse, "SELECT to_regnamespace('hcb') IS NOT NULL") == [(True,)]


def test_only_renames_just_those_schemas(full_warehouse):
    renames = cutover.select_renames(["hcb", "stardance"])
    sql = cutover.render_cutover_sql(renames)
    assert "warehouse_metadata" not in sql and "OWNER TO" not in sql
    _exec(full_warehouse, sql)
    assert _fetch(
        full_warehouse,
        "SELECT to_regnamespace('base_hcb') IS NOT NULL, to_regnamespace('loops') IS NOT NULL, "
        "to_regnamespace('warehouse_metadata') IS NOT NULL",
    ) == [(True, True, True)]
    _exec(full_warehouse, cutover.render_rollback_sql(only=["hcb", "stardance"]))
    assert _fetch(full_warehouse, "SELECT to_regnamespace('hcb') IS NOT NULL") == [(True,)]


def test_drop_old_dlt_staging_keeps_the_new_tables(full_warehouse):
    _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames()))
    for _ in range(2):  # idempotent
        _exec(full_warehouse, cutover.render_drop_old_dlt_staging_sql())
    assert _fetch(
        full_warehouse,
        "SELECT relname FROM pg_class WHERE relnamespace = 'ops'::regnamespace AND relname LIKE 'dlt_stg%' ORDER BY 1",
    ) == [("dlt_stg__base_airtable_genesis__projects",)]


def _recreate_like_dlt(server, schema, owner=SYNC):
    """What a dlt load that restored its old dataset name left behind."""
    _exec(server, f"""
        CREATE SCHEMA "{schema}" AUTHORIZATION "{owner}";
        CREATE TABLE "{schema}".projects (id text);
        CREATE TABLE "{schema}"._dlt_pipeline_state (state text);
        ALTER TABLE "{schema}".projects OWNER TO "{owner}";
        ALTER TABLE "{schema}"._dlt_pipeline_state OWNER TO "{owner}";
    """)


def _schema_exists(server, schema):
    return _fetch(server, "SELECT to_regnamespace(%s) IS NOT NULL", (f'"{schema}"',)) == [(True,)]


def test_drop_recreated_dlt_schemas_refuses_before_the_rename(full_warehouse):
    # Before the cutover the old schemas are the real data: base_* does not exist yet.
    with pytest.raises(psycopg2.errors.RaiseException, match="does not"):
        _exec(full_warehouse, cutover.render_drop_recreated_dlt_schemas_sql())
    assert _schema_exists(full_warehouse, "airtable_genesis")


def test_drop_recreated_dlt_schemas_drops_only_the_dlt_copies(full_warehouse):
    _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames()))
    _recreate_like_dlt(full_warehouse, "airtable_genesis")
    _recreate_like_dlt(full_warehouse, "loops")
    for _ in range(2):  # idempotent
        _exec(full_warehouse, cutover.render_drop_recreated_dlt_schemas_sql())
    assert not _schema_exists(full_warehouse, "airtable_genesis")
    assert not _schema_exists(full_warehouse, "loops")
    assert _schema_exists(full_warehouse, "base_airtable_genesis")
    assert _schema_exists(full_warehouse, "base_loops")


def test_drop_recreated_dlt_schemas_refuses_dependents_and_other_owners(full_warehouse):
    _exec(full_warehouse, cutover.render_cutover_sql(cutover.select_renames()))
    _recreate_like_dlt(full_warehouse, "airtable_genesis")
    _exec(full_warehouse, "CREATE VIEW public.reads_old AS SELECT id FROM airtable_genesis.projects")
    with pytest.raises(psycopg2.errors.RaiseException, match="depends"):
        _exec(full_warehouse, cutover.render_drop_recreated_dlt_schemas_sql())
    assert _schema_exists(full_warehouse, "airtable_genesis")
    _exec(full_warehouse, "DROP VIEW public.reads_old; DROP SCHEMA airtable_genesis CASCADE")

    _recreate_like_dlt(full_warehouse, "airtable_genesis", owner=FIVETRAN)
    with pytest.raises(psycopg2.errors.RaiseException, match="not owned"):
        _exec(full_warehouse, cutover.render_drop_recreated_dlt_schemas_sql())
    assert _schema_exists(full_warehouse, "airtable_genesis")


def test_drop_legacy_unified_ysws_is_restrict(full_warehouse):
    # Dropped in production on 2026-12-10, so the catalog (and the fixture) no
    # longer has it; recreate it to show the step never drops a schema with tables.
    _exec(
        full_warehouse,
        f'CREATE SCHEMA "{LEGACY_FIVETRAN}" AUTHORIZATION {FIVETRAN}; '
        f'CREATE TABLE "{LEGACY_FIVETRAN}".t (id int);',
    )
    with pytest.raises(psycopg2.errors.DependentObjectsStillExist):
        _exec(full_warehouse, cutover.render_drop_legacy_unified_ysws_sql())
    _exec(full_warehouse, f'DROP TABLE "{LEGACY_FIVETRAN}".t')
    _exec(full_warehouse, cutover.render_drop_legacy_unified_ysws_sql())
    assert _fetch(full_warehouse, f"SELECT to_regnamespace('{LEGACY_FIVETRAN}') IS NULL") == [(True,)]


def test_regrant_sql_restores_grants_on_the_new_names(full_warehouse):
    renames = cutover.select_renames(["hcb"])
    before = {"hcb": {"owner": "postgres", "grants": [f'"{AGENT.role}":USAGE', "PUBLIC:USAGE"], "relations": 1}}
    sql = cutover.render_regrant_sql(renames, before)
    assert f'GRANT USAGE ON SCHEMA "base_hcb" TO "{AGENT.role}";' in sql
    assert 'GRANT USAGE ON SCHEMA "base_hcb" TO PUBLIC;' in sql
    _exec(full_warehouse, cutover.render_cutover_sql(renames))
    _exec(full_warehouse, sql)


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
    monkeypatch.setattr(
        cutover.subprocess, "run",
        lambda *a, **k: calls.append(a) or type("R", (), {"returncode": 0})(),
    )
    assert cutover.main(["run", "--reason", "phase 2", "--only", "hcb"]) == 0
    out = capsys.readouterr().out
    assert 'ALTER SCHEMA "hcb" RENAME TO "base_hcb";' in out and "dry run" in out
    assert calls == []
    assert cutover.main(["sql"]) == 0
    out = capsys.readouterr().out
    assert out.count("RENAME TO") == 119
    assert 'CREATE SCHEMA "marts_ops" AUTHORIZATION "hc_warehouse_dagster";' in out
    assert 'ALTER SCHEMA "base_airtable_arcade" OWNER TO "hc_warehouse_dagster";' in out
    assert 'DROP VIEW IF EXISTS "public"."fd_cases" RESTRICT;' in out
    assert cutover.main(["sql", "--rollback", "--only", "hcb"]) == 0
    assert 'ALTER SCHEMA "base_hcb" RENAME TO "hcb";' in capsys.readouterr().out
    assert cutover.main(["sql", "--step", "drop-old-dlt-staging"]) == 0
    assert "dlt_stg__airtable_genesis__" in capsys.readouterr().out
    assert cutover.main(["sql", "--step", "drop-recreated-dlt-schemas"]) == 0
    out = capsys.readouterr().out
    assert "('airtable_campfire', 'base_airtable_campfire')" in out and "('loops', 'base_loops')" in out
    snapshot = tmp_path / "s.json"
    snapshot.write_text(json.dumps({"hcb": {"owner": "x", "grants": ["metabase:USAGE"], "relations": 1}}))
    assert cutover.main(["regrant", "--only", "hcb", "--snapshot", str(snapshot)]) == 0
    assert 'GRANT USAGE ON SCHEMA "base_hcb" TO "metabase";' in capsys.readouterr().out
    assert cutover.main(["run", "--reason", "phase 2", "--only", "hcb", "--execute"]) == 0
    (command,) = calls
    assert command[0][1].endswith("bin/warehouse-admin-psql") and command[0][2:4] == ["--reason", "phase 2"]
