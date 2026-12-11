"""dbt builds tables in derived_<domain> and a view of each in marts_<domain>.

orpheus_engine_dbt/macros/generate_schema_name.sql routes models to
derived_<domain>; macros/mart_views.sql (publish_mart_view, a post-hook on every
model) keeps marts_<domain>.<model> as a security_invoker view over the table.
These tests run dbt itself against a throwaway local Postgres with the real
macros (skipped when dbt or initdb/pg_ctl are missing):

- tables land in derived_*, views in marts_*, ref() reads the derived table,
  opted-out and target-schema models get no view, and a rebuild keeps the view
  (same OID, so its grants stay);
- the cutover from the old layout: a marts_* TABLE is replaced by the view in
  the model's transaction, its readers keep reading, and a view someone built
  on the old table stops the run without changing anything;
- a model that drops a column gets a new view with the old grants;
- configured grants reach the view and the table;
- a query through the view uses the derived table's index.
"""

from __future__ import annotations

import shutil
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest

from orpheus_engine_tests.test_dbt_security_invoker_views import (
    _dbt,
    _profiles,
    _run_dbt,
)
from orpheus_engine_tests.test_dlt_lock_safe_replace import (  # noqa: F401 - pytest fixture
    SYNC_ROLE,
    _connect,
    _rows,
    pg_url,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MACROS = REPO_ROOT / "orpheus_engine_dbt" / "macros"

PROJECT_YML = """name: 'mart_views_test'
version: '1.0.0'
config-version: 2
profile: 'mart_views_test'
model-paths: ["models"]
macro-paths: ["macros"]
on-run-end:
  - "{{ grant_schema_usage(['marts_shop', 'derived_shop', 'derived_never_built'], ['mv_granted']) }}"
models:
  mart_views_test:
    +materialized: table
    +post-hook:
      - "{{ publish_mart_view() }}"
      - "{{ persist_model_docs() }}"
"""

MODELS = {
    "orders.sql": (
        "{{ config(schema='shop_analytics', indexes=[{'columns': ['id']}]) }}\n"
        "select g as id, g * 10 as amount\n"
        "{% if not var('drop_note', false) %}, 'note ' || g as note{% endif %}\n"
        "from generate_series(1, 2000) g"
    ),
    "order_totals.sql": (
        "{{ config(schema='shop_analytics', grants={'select': ['mv_granted']}) }}\n"
        "select count(*) as orders, sum(amount) as amount from {{ ref('orders') }}"
    ),
    "aliased.sql": "{{ config(schema='shop_analytics', alias='customers') }}\nselect 1 as id",
    "an_incremental.sql": (
        "{{ config(schema='shop_analytics', materialized='incremental') }}\nselect id from {{ ref('orders') }} where id <= 3"
    ),
    "intermediate_step.sql": (
        "{{ config(schema='shop_analytics', meta={'mart_view': false}) }}\nselect 1 as id"
    ),
    "in_target.sql": "select 1 as id",
}


@pytest.fixture
def admin_url(pg_url):
    return pg_url.replace(f"://{SYNC_ROLE}:unused@", "://postgres@")


@pytest.fixture
def mart_project(tmp_path, pg_url, admin_url):
    _dbt()
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "macros").mkdir()
    for name in ("generate_schema_name.sql", "mart_views.sql", "security_invoker_views.sql", "warehouse_docs.sql"):
        shutil.copy(MACROS / name, project / "macros" / name)
    (project / "dbt_project.yml").write_text(PROJECT_YML)
    for name, sql in MODELS.items():
        (project / "models" / name).write_text(sql + "\n")
    with closing(_connect(admin_url)) as conn, conn.cursor() as cur:
        for schema in ("marts_shop", "derived_shop", "dbt_mv", "outside"):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        for role in ("mv_reader", "mv_granted", "mv_other"):
            cur.execute(f"DROP OWNED BY {role}" if _role_exists(cur, role) else "SELECT 1")
            cur.execute(f"DROP ROLE IF EXISTS {role}")
            cur.execute(f"CREATE ROLE {role} LOGIN")
    profiles = _profiles(tmp_path, pg_url, "mart_views_test", schema="dbt_mv")
    return project, profiles


def _role_exists(cur, role: str) -> bool:
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
    return cur.fetchone() is not None


def _kind(cur, schema: str, name: str):
    rows = _rows(
        cur,
        "SELECT c.relkind, c.reloptions, c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE n.nspname = '{schema}' AND c.relname = '{name}'",
    )
    return rows[0] if rows else None


def _as(pg_url: str, role: str):
    conn = psycopg2.connect(pg_url.replace(f"://{SYNC_ROLE}:unused@", f"://{role}@"))
    conn.autocommit = True
    return conn


@pytest.mark.spread_across_workers  # a cold dbt run
def test_tables_build_in_derived_and_marts_views_read_them(mart_project, pg_url, tmp_path):
    project, profiles = mart_project
    _run_dbt(["run"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        first_view_oid = _kind(cur, "marts_shop", "orders")[2]
    _run_dbt(["run"], project, profiles)  # a rebuild replaces the tables
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        for name in ("orders", "order_totals", "customers", "an_incremental"):
            assert _kind(cur, "derived_shop", name)[:2] == ("r", None), name
            assert _kind(cur, "marts_shop", name)[:2] == ("v", ["security_invoker=true"]), name
            assert _rows(cur, f"SELECT * FROM marts_shop.{name} EXCEPT SELECT * FROM derived_shop.{name}") == []
            assert _rows(
                cur, f"SELECT count(*) = (SELECT count(*) FROM derived_shop.{name}) FROM marts_shop.{name}"
            ) == [(True,)]
        # CREATE OR REPLACE VIEW kept the view, so its grants and dependants stay.
        assert _kind(cur, "marts_shop", "orders")[2] == first_view_oid
        assert _rows(cur, "SELECT orders, amount FROM marts_shop.order_totals") == [(2000, 20010000)]
        # The opted-out model and the model without a custom schema get no view.
        assert _kind(cur, "derived_shop", "intermediate_step")[0] == "r"
        assert _kind(cur, "marts_shop", "intermediate_step") is None
        assert _kind(cur, "dbt_mv", "in_target")[0] == "r"
        assert _rows(
            cur, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = 'marts_shop'"
        ) == [(4,)]
        assert "derived_shop.orders" in _rows(cur, "SELECT obj_description('marts_shop.orders'::regclass)")[0][0]
        # Nothing but a view of a derived table depends on derived_shop.orders.
        assert _rows(
            cur,
            "SELECT DISTINCT dc.oid::regclass::text FROM pg_depend d JOIN pg_rewrite r ON r.oid = d.objid "
            "JOIN pg_class dc ON dc.oid = r.ev_class WHERE d.refobjid = 'derived_shop.orders'::regclass "
            "AND dc.oid <> d.refobjid",
        ) == [("marts_shop.orders",)]
    compiled = next((project / "target" / "run").rglob("order_totals.sql")).read_text()
    assert '"derived_shop"."orders"' in compiled and "marts_shop" not in compiled


@pytest.mark.spread_across_workers  # a cold dbt run
def test_cutover_replaces_a_marts_table_and_its_readers_keep_reading(mart_project, pg_url, admin_url):
    project, profiles = mart_project
    # The layout before the derived layer: dbt's table in marts_shop, read by
    # mv_reader through a schema grant and a table grant (or default privileges).
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA marts_shop")
        cur.execute("CREATE TABLE marts_shop.orders AS SELECT 1 AS id, 10 AS amount, 'old' AS note")
        cur.execute("GRANT USAGE ON SCHEMA marts_shop TO mv_reader")
        cur.execute("GRANT SELECT ON marts_shop.orders TO mv_reader")
    with closing(_as(pg_url, "mv_reader")) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT count(*) FROM marts_shop.orders") == [(1,)]

    _run_dbt(["run"], project, profiles)

    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _kind(cur, "marts_shop", "orders")[:2] == ("v", ["security_invoker=true"])
        assert _kind(cur, "derived_shop", "orders")[0] == "r"
    with closing(_as(pg_url, "mv_reader")) as conn, conn.cursor() as cur:
        # Same name, new rows, read through the view and the derived table.
        assert _rows(cur, "SELECT count(*), max(note) FROM marts_shop.orders") == [(2000, "note 999")]
        assert _rows(cur, "SELECT count(*) FROM derived_shop.orders") == [(2000,)]
        # A view mv_reader was never granted stays closed, and so does its table.
        for relation in ("marts_shop.order_totals", "derived_shop.order_totals"):
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                cur.execute(f"SELECT * FROM {relation}")
    with closing(_as(pg_url, "mv_other")) as conn, conn.cursor() as cur:
        with pytest.raises(psycopg2.errors.InsufficientPrivilege):
            cur.execute("SELECT * FROM marts_shop.orders")


@pytest.mark.spread_across_workers  # a cold dbt run
def test_a_view_on_the_old_marts_table_stops_the_cutover(mart_project, pg_url, admin_url):
    project, profiles = mart_project
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA marts_shop")
        cur.execute("CREATE TABLE marts_shop.orders AS SELECT 1 AS id, 10 AS amount, 'old' AS note")
        cur.execute("CREATE SCHEMA outside")
        cur.execute("CREATE VIEW outside.uses_orders AS SELECT id FROM marts_shop.orders")
    result = _run_dbt(["run", "--select", "orders"], project, profiles, check=False)
    assert result.returncode != 0
    assert "depend" in result.stdout
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        # The model's transaction rolled back: the old table and the view on it are intact.
        assert _kind(cur, "marts_shop", "orders")[0] == "r"
        assert _rows(cur, "SELECT id FROM outside.uses_orders") == [(1,)]


@pytest.mark.spread_across_workers  # a cold dbt run
def test_a_dropped_column_gets_a_new_view_with_the_old_grants(mart_project, pg_url):
    project, profiles = mart_project
    _run_dbt(["run", "--select", "orders"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("GRANT USAGE ON SCHEMA marts_shop TO mv_reader")
        cur.execute("GRANT SELECT ON marts_shop.orders TO mv_reader")
        old_oid = _kind(cur, "marts_shop", "orders")[2]
    _run_dbt(["run", "--select", "orders", "--vars", "{drop_note: true}"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        kind, options, oid = _kind(cur, "marts_shop", "orders")
        assert (kind, options) == ("v", ["security_invoker=true"]) and oid != old_oid
        assert _rows(
            cur, "SELECT attname FROM pg_attribute WHERE attrelid = 'marts_shop.orders'::regclass "
            "AND attnum > 0 ORDER BY attnum"
        ) == [("id",), ("amount",)]
    with closing(_as(pg_url, "mv_reader")) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT count(*) FROM marts_shop.orders") == [(2000,)]


@pytest.mark.spread_across_workers  # a cold dbt run
def test_configured_grants_reach_the_view_and_the_table(mart_project, pg_url):
    project, profiles = mart_project
    _run_dbt(["run"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(
            cur,
            "SELECT has_table_privilege('mv_granted', 'marts_shop.order_totals', 'SELECT'), "
            "has_table_privilege('mv_granted', 'derived_shop.order_totals', 'SELECT'), "
            "has_table_privilege('mv_granted', 'marts_shop.orders', 'SELECT'), "
            "has_schema_privilege('mv_granted', 'marts_shop', 'USAGE'), "
            "has_schema_privilege('mv_granted', 'derived_shop', 'USAGE')",
        ) == [(True, True, False, True, True)]
    with closing(_as(pg_url, "mv_granted")) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT orders FROM marts_shop.order_totals") == [(2000,)]


@pytest.mark.spread_across_workers  # a cold dbt run
def test_a_query_through_the_view_uses_the_derived_tables_index(mart_project, pg_url):
    project, profiles = mart_project
    _run_dbt(["run", "--select", "orders"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("ANALYZE derived_shop.orders")
        cur.execute("SET enable_seqscan = off")
        plan = "\n".join(r[0] for r in _rows(cur, "EXPLAIN SELECT amount FROM marts_shop.orders WHERE id = 42"))
        # The view is inlined: the plan is an index scan on the derived table.
        assert "Index Scan" in plan and "Seq Scan" not in plan, plan


def _project_roles() -> set[str]:
    """Every role dbt_project.yml grants to (model grants and on-run-end), unquoted."""
    import re

    import yaml

    text = (REPO_ROOT / "orpheus_engine_dbt" / "dbt_project.yml").read_text()
    roles: set[str] = set()

    def walk(node):
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "+grants":
                    roles.update(r.strip('"') for r in value.get("select", []))
                else:
                    walk(value)

    walk(yaml.safe_load(text)["models"])
    for hook in yaml.safe_load(text)["on-run-end"]:
        if "grant_schema_usage" not in hook:
            continue
        roles.update(re.findall(r"'([^']+)'", hook.split("],", 1)[1]))
    return roles


@pytest.mark.spread_across_workers  # a cold dbt run
def test_real_project_builds_derived_tables_with_marts_views(tmp_path, pg_url, admin_url):
    """The real dbt_project.yml: two models with no sources, their grants and the on-run-end hooks."""
    roles = _project_roles()
    assert {"metabase", "metabase_unified_analytics_reader"} <= roles
    with closing(_connect(admin_url)) as conn, conn.cursor() as cur:
        for schema in ("derived_hcb", "marts_hcb", "derived_unified", "marts_unified"):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        for role in sorted(roles):
            if not _role_exists(cur, role):
                cur.execute(f'CREATE ROLE "{role}"')
    profiles = _profiles(tmp_path, pg_url, "orpheus_engine_dbt")
    project = REPO_ROOT / "orpheus_engine_dbt"
    common = ["--project-dir", str(project), "--target-path", str(tmp_path / "target"),
              "--log-path", str(tmp_path / "logs")]
    env = {"HACK_CLUBBERS_LOCATION_SALT": "test-salt"}
    for _ in range(2):
        _run_dbt(["run", *common, "--select", "hcb_country_codes", "event_priorities"], project, profiles, env)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        for domain, name in (("hcb", "hcb_country_codes"), ("unified", "event_priorities")):
            assert _kind(cur, f"derived_{domain}", name)[0] == "r"
            assert _kind(cur, f"marts_{domain}", name)[:2] == ("v", ["security_invoker=true"])
            assert _rows(cur, f"SELECT count(*) > 0 FROM marts_{domain}.{name}") == [(True,)]
            # The model's YAML description is on the table and the view.
            for schema in (f"derived_{domain}", f"marts_{domain}"):
                assert _rows(cur, f"SELECT obj_description('{schema}.{name}'::regclass, 'pg_class') IS NOT NULL") == [(True,)]
        # unified_analytics' configured readers get the view and the table.
        for role in ("metabase_unified_analytics_reader",):
            assert _rows(
                cur,
                f"SELECT has_table_privilege('{role}', 'marts_unified.event_priorities', 'SELECT'), "
                f"has_table_privilege('{role}', 'derived_unified.event_priorities', 'SELECT')",
            ) == [(True, True)]
