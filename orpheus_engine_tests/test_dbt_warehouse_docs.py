"""YAML descriptions become Postgres comments (macros/warehouse_docs.sql).

These tests run dbt itself against a throwaway local Postgres with the real
macros (skipped when dbt or initdb/pg_ctl are missing):

- a model's description and column descriptions land on its derived_* table
  and on its marts_* view; a view re-created because a column was dropped gets
  them back in the same run;
- a source table that opts in (meta: {warehouse_docs: true}) gets its comments
  from a subset run that never built it; a source that does not opt in, an
  undocumented column, and a comment someone else wrote are left alone;
- a relation the dbt login may not comment on is skipped with a notice, and a
  documented relation or column that does not exist is skipped, not an error;
- a base table another session holds locked is skipped after the hook's
  lock_timeout, the run still succeeds, and the next run writes its comments;
- a second run writes nothing (no COMMENT statement, so no lock);
- scripts/check_warehouse_docs.py reads the same entries back and reports no
  difference, and reports a missing column and a stale comment when there is one.

And, without a database: every model in the real project has a description
and documents each of its columns at most once, and only the core sources opt in.
"""

from __future__ import annotations

import json
import shutil
from contextlib import closing
from pathlib import Path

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
from scripts import check_warehouse_docs

REPO_ROOT = Path(__file__).resolve().parents[1]
MACROS = REPO_ROOT / "orpheus_engine_dbt" / "macros"

PROJECT_YML = """name: 'warehouse_docs_test'
version: '1.0.0'
config-version: 2
profile: 'warehouse_docs_test'
model-paths: ["models"]
macro-paths: ["macros"]
on-run-end:
  - "{{ persist_warehouse_docs() }}"
models:
  warehouse_docs_test:
    +materialized: table
    +post-hook:
      - "{{ publish_mart_view() }}"
      - "{{ persist_model_docs() }}"
"""

MODELS = {
    "orders.sql": (
        "{{ config(schema='shop_analytics') }}\n"
        "select g as id, g * 100 as amount_cents, 'x@example.com' as email\n"
        "{% if not var('drop_note', false) %}, 'note' as note{% endif %}\n"
        "from generate_series(1, 3) g"
    ),
    "aliased.sql": "{{ config(schema='shop_analytics', alias='customers') }}\nselect 1 as id",
    "intermediate_step.sql": (
        "{{ config(schema='shop_analytics', meta={'mart_view': false}) }}\nselect 1 as id"
    ),
    "undocumented.sql": "{{ config(schema='shop_analytics') }}\nselect 1 as id",
}

SCHEMA_YML = """version: 2
models:
  - name: orders
    description: >
      One row per order. Join to customers on customer_id; it's keyed by id.
    columns:
      - name: amount_cents
        description: "Order total in cents (divide by 100 for dollars)."
      - name: email
        description: "Buyer email, already lower(trim())."
      - name: note
        description: "Free text; dropped when var drop_note is set."
      - name: not_a_column
        description: "A typo the checker reports."
  - name: aliased
    description: "Customers (model aliased to customers)."
    columns:
      - name: id
        description: "Customer id."
  - name: intermediate_step
    description: "Not for consumers; no marts view."
"""

SOURCES_YML = """version: 2
sources:
  - name: shop_raw
    schema: base_shop
    meta: {warehouse_docs: true}
    tables:
      - name: payments
        description: "Raw payments mirrored from the shop database."
        columns:
          - name: amount_cents
            description: "Settled amount in cents; negative for refunds."
          - name: deleted_at
            description: "Soft delete: filter deleted_at IS NULL."
      - name: refunds
        description: "Owned by another login: skipped with a notice."
        columns:
          - name: id
            description: "Refund id."
      - name: never_loaded
        description: "Declared but not created yet: skipped."
      - name: opted_out
        description: "This table opts out."
        meta: {warehouse_docs: false}
  - name: other_raw
    schema: base_other
    tables:
      - name: things
        description: "Not opted in: never commented."
"""


@pytest.fixture
def admin_url(pg_url):
    return pg_url.replace(f"://{SYNC_ROLE}:unused@", "://postgres@")


@pytest.fixture
def docs_project(tmp_path, pg_url, admin_url):
    _dbt()
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "macros").mkdir()
    for name in (
        "generate_schema_name.sql",
        "mart_views.sql",
        "security_invoker_views.sql",
        "warehouse_docs.sql",
    ):
        shutil.copy(MACROS / name, project / "macros" / name)
    (project / "dbt_project.yml").write_text(PROJECT_YML)
    for name, sql in MODELS.items():
        (project / "models" / name).write_text(sql + "\n")
    (project / "models" / "schema.yml").write_text(SCHEMA_YML)
    (project / "models" / "sources.yml").write_text(SOURCES_YML)
    with closing(_connect(admin_url)) as conn, conn.cursor() as cur:
        for schema in ("marts_shop", "derived_shop", "dbt_docs", "base_shop", "base_other"):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        # Source tables a sync made: the dbt login owns payments and opted_out
        # (as the prod sync login does), not refunds.
        cur.execute(f"CREATE SCHEMA base_shop AUTHORIZATION {SYNC_ROLE}")
        cur.execute(f"CREATE SCHEMA base_other AUTHORIZATION {SYNC_ROLE}")
        cur.execute("CREATE TABLE base_shop.refunds (id int)")
        cur.execute("GRANT SELECT ON base_shop.refunds TO PUBLIC")
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE base_shop.payments (id int, amount_cents int, deleted_at timestamptz, memo text)")
        cur.execute("COMMENT ON COLUMN base_shop.payments.memo IS 'written by the sync'")
        cur.execute("CREATE TABLE base_shop.opted_out (id int)")
        cur.execute("CREATE TABLE base_other.things (id int)")
    profiles = _profiles(tmp_path, pg_url, "warehouse_docs_test", schema="dbt_docs")
    return project, profiles


def _table_comment(cur, relation: str):
    return _rows(cur, f"SELECT obj_description('{relation}'::regclass, 'pg_class')")[0][0]


def _column_comment(cur, relation: str, column: str):
    return _rows(
        cur,
        f"SELECT col_description('{relation}'::regclass, attnum) FROM pg_attribute "
        f"WHERE attrelid = '{relation}'::regclass AND attname = '{column}'",
    )[0][0]


def _entries(project: Path, profiles: Path) -> list[dict]:
    result = _run_dbt(
        ["compile", "--quiet", "--inline", check_warehouse_docs.ENTRIES_EXPRESSION], project, profiles
    )
    return check_warehouse_docs.parse_entries(result.stdout)


ORDERS = "One row per order. Join to customers on customer_id; it's keyed by id."
VIEW_SUFFIX = (
    "Stable interface over derived_shop.orders (dbt model shop_analytics/orders). "
    "Query this view; the table is rebuilt in place."
)


@pytest.mark.spread_across_workers  # a cold dbt run
def test_model_and_source_docs_become_comments(docs_project, pg_url):
    project, profiles = docs_project
    # base_shop.refunds belongs to another login: the hook skips it (a NOTICE,
    # which dbt does not print) and the run still succeeds.
    _run_dbt(["run", "-s", "orders", "aliased", "intermediate_step", "undocumented"], project, profiles)

    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        # The derived table and the marts view carry the model's docs.
        assert _table_comment(cur, "derived_shop.customers") == "Customers (model aliased to customers)."
        assert _table_comment(cur, "marts_shop.orders") == f"{ORDERS}\n\n{VIEW_SUFFIX}"
        for relation in ("derived_shop.orders", "marts_shop.orders"):
            assert _column_comment(cur, relation, "amount_cents") == "Order total in cents (divide by 100 for dollars)."
            assert _column_comment(cur, relation, "email") == "Buyer email, already lower(trim())."
            assert _column_comment(cur, relation, "id") is None
        assert _table_comment(cur, "marts_shop.customers") == (
            "Customers (model aliased to customers).\n\n"
            "Stable interface over derived_shop.customers (dbt model shop_analytics/aliased). "
            "Query this view; the table is rebuilt in place."
        )
        assert _column_comment(cur, "marts_shop.customers", "id") == "Customer id."
        assert _table_comment(cur, "derived_shop.intermediate_step") == "Not for consumers; no marts view."
        # An undocumented model's view still names its table; the table gets nothing.
        assert _table_comment(cur, "derived_shop.undocumented") is None
        assert _table_comment(cur, "marts_shop.undocumented").startswith("Stable interface over derived_shop.undocumented")

        # Sources: opted-in tables are commented although no model was built from them.
        assert _table_comment(cur, "base_shop.payments") == "Raw payments mirrored from the shop database."
        assert _column_comment(cur, "base_shop.payments", "amount_cents") == "Settled amount in cents; negative for refunds."
        assert _column_comment(cur, "base_shop.payments", "deleted_at") == "Soft delete: filter deleted_at IS NULL."
        assert _column_comment(cur, "base_shop.payments", "memo") == "written by the sync"  # left alone
        assert _table_comment(cur, "base_shop.refunds") is None  # not the dbt login's table
        assert _table_comment(cur, "base_shop.opted_out") is None
        assert _table_comment(cur, "base_other.things") is None

        # A second run of the on-run-end hook writes nothing: no COMMENT, no new
        # catalog row versions.
        cur.execute(
            "SELECT xmin::text FROM pg_description WHERE objoid IN "
            "('derived_shop.orders'::regclass, 'marts_shop.orders'::regclass, 'base_shop.payments'::regclass) "
            "ORDER BY objoid, objsubid"
        )
        before = cur.fetchall()
    _run_dbt(["run", "-s", "undocumented"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT xmin::text FROM pg_description WHERE objoid IN "
            "('derived_shop.orders'::regclass, 'marts_shop.orders'::regclass, 'base_shop.payments'::regclass) "
            "ORDER BY objoid, objsubid"
        )
        assert cur.fetchall() == before

    # The checker reads the same entries back: nothing differs, and the one
    # documented column that does not exist is reported.
    entries = _entries(project, profiles)
    with closing(_connect(pg_url)) as conn:
        report = check_warehouse_docs.check(conn, entries)
    assert report.columns_missing == [
        "derived_shop.orders.not_a_column",
        "marts_shop.orders.not_a_column",
    ]
    assert report.relations_missing == ["base_shop.never_loaded"]
    # refunds could not be commented by this login; nothing else differs.
    assert report.relation_comments_differ == ["base_shop.refunds"]
    assert report.column_comments_differ == ["base_shop.refunds.id"]


@pytest.mark.spread_across_workers  # a cold dbt run
def test_recreated_view_and_reloaded_base_table_get_their_comments_back(docs_project, pg_url):
    project, profiles = docs_project
    _run_dbt(["run"], project, profiles)
    # A full reload drops and re-creates a base table, losing its comments.
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("DROP TABLE base_shop.payments")
        cur.execute("CREATE TABLE base_shop.payments (id int, amount_cents int, deleted_at timestamptz)")
        view_oid = _rows(cur, "SELECT 'marts_shop.orders'::regclass::oid")[0][0]
    # Dropping a column makes publish_mart_view drop and re-create the view.
    _run_dbt(["run", "-s", "orders", "--vars", "{drop_note: true}"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT 'marts_shop.orders'::regclass::oid")[0][0] != view_oid
        assert _table_comment(cur, "marts_shop.orders") == f"{ORDERS}\n\n{VIEW_SUFFIX}"
        assert _column_comment(cur, "marts_shop.orders", "amount_cents") == "Order total in cents (divide by 100 for dollars)."
        assert _table_comment(cur, "base_shop.payments") == "Raw payments mirrored from the shop database."
        assert _column_comment(cur, "base_shop.payments", "deleted_at") == "Soft delete: filter deleted_at IS NULL."


@pytest.mark.spread_across_workers  # a cold dbt run
def test_locked_base_table_is_skipped_not_waited_on(docs_project, pg_url):
    """A sync holding a base table's lock costs the on-run-end hook its
    lock_timeout, not the run: the table is skipped and the rest is written."""
    project, profiles = docs_project
    with closing(_connect(pg_url)) as holder, holder.cursor() as cur:
        cur.execute("BEGIN")
        cur.execute("LOCK TABLE base_shop.payments IN ACCESS EXCLUSIVE MODE")
        result = _run_dbt(["run", "-s", "aliased"], project, profiles)
        cur.execute("ROLLBACK")
    assert "ERROR=0" in result.stdout
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _table_comment(cur, "base_shop.payments") is None
        assert _table_comment(cur, "derived_shop.customers") == "Customers (model aliased to customers)."
    _run_dbt(["run", "-s", "aliased"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _table_comment(cur, "base_shop.payments") == "Raw payments mirrored from the shop database."


@pytest.mark.spread_across_workers  # a cold dbt run
def test_checker_reports_stale_comments_and_strict_fails(docs_project, pg_url, tmp_path, monkeypatch):
    project, profiles = docs_project
    _run_dbt(["run"], project, profiles)
    entries = _entries(project, profiles)
    entries = [e for e in entries if e["relation"] not in ("refunds", "never_loaded")]
    for entry in entries:
        entry["columns"].pop("not_a_column", None)
    entries_file = tmp_path / "entries.json"
    entries_file.write_text(json.dumps(entries))
    monkeypatch.setenv("DOCS_TEST_DSN", pg_url)

    assert check_warehouse_docs.main(["--entries", str(entries_file), "--dsn-env", "DOCS_TEST_DSN", "--strict"]) == 0

    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("COMMENT ON COLUMN marts_shop.orders.email IS 'stale'")
    assert check_warehouse_docs.main(["--entries", str(entries_file), "--dsn-env", "DOCS_TEST_DSN"]) == 0
    assert check_warehouse_docs.main(["--entries", str(entries_file), "--dsn-env", "DOCS_TEST_DSN", "--strict"]) == 1
    with closing(_connect(pg_url)) as conn:
        report = check_warehouse_docs.check(conn, entries)
    assert report.column_comments_differ == ["marts_shop.orders.email"]


def test_parse_entries_skips_log_noise():
    text = 'Running with dbt\n[{"schema": "s", "relation": "r", "comment": "", "columns": {}}]\n'
    assert check_warehouse_docs.parse_entries(text) == [{"schema": "s", "relation": "r", "comment": "", "columns": {}}]
    with pytest.raises(ValueError):
        check_warehouse_docs.parse_entries("no json here")


PROJECT_MODELS = REPO_ROOT / "orpheus_engine_dbt" / "models"


def _yaml_docs():
    import yaml

    models, sources = {}, {}
    for path in sorted(PROJECT_MODELS.rglob("*.yml")):
        doc = yaml.safe_load(path.read_text()) or {}
        for model in doc.get("models") or []:
            models[model["name"]] = (path, model)
        for source in doc.get("sources") or []:
            sources[source["name"]] = (path, source)
    return models, sources


def test_every_model_is_documented():
    """A model without a description would leave its table and marts_* view uncommented."""
    models, _ = _yaml_docs()
    sql_models = {p.stem for p in PROJECT_MODELS.rglob("*.sql")}
    assert sorted(sql_models - set(models)) == [], "add these models to their folder's schema.yml"
    for name, (path, model) in models.items():
        assert name in sql_models, f"{path}: {name} has no model"
        assert (model.get("description") or "").strip(), f"{path}: {name} has no description"
        names = [c["name"] for c in model.get("columns") or []]
        assert len(names) == len(set(names)), f"{path}: {name} lists a column twice"
        for column in model.get("columns") or []:
            assert (column.get("description") or "").strip(), f"{path}: {name}.{column['name']} has no description"


def test_only_core_sources_opt_in_to_comments():
    """base_orchard_* tables keep orchard_sync's provenance comments: no source there opts in."""
    _, sources = _yaml_docs()
    opted = sorted(
        source["schema"] for _, source in sources.values()
        if (source.get("meta") or {}).get("warehouse_docs") is True
    )
    assert opted == [
        "base_airtable_raw_all_bases",
        "base_airtable_unified_ysws_projects_db",
        "base_auth",
        "base_finance_2026",
        "base_hackatime",
        "base_hackatime_legacy",
        "base_hcb",
        "base_loops",
        "base_slack",
    ]
