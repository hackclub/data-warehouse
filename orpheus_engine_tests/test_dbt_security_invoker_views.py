"""dbt views are created WITH (security_invoker = true).

orpheus_engine_dbt/macros/security_invoker_views.sql overrides dbt-postgres's
view DDL. These tests run dbt itself against a throwaway local Postgres
(skipped when dbt or initdb/pg_ctl are missing):

- a scratch project that uses the real macro: views get security_invoker,
  tables, incremental and ephemeral models are unchanged, the opt-out works,
  a rebuilt view keeps the option, and RLS on the base table applies to the
  view's reader;
- the real project parses and compiles with the macro in place.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from contextlib import closing
from pathlib import Path
from urllib.parse import urlparse

import psycopg2
import pytest

from orpheus_engine_tests.test_dlt_lock_safe_replace import (  # noqa: F401 - pytest fixture
    _connect,
    _rows,
    pg_url,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
PROJECT = REPO_ROOT / "orpheus_engine_dbt"
MACRO = PROJECT / "macros" / "security_invoker_views.sql"


def _dbt() -> str:
    found = shutil.which("dbt") or str(Path(os.sys.executable).with_name("dbt"))
    if not Path(found).exists():
        pytest.skip("dbt is not installed")
    return found


def _profiles(directory: Path, url: str, profile: str, schema: str = "public") -> Path:
    parsed = urlparse(url)
    (directory / "profiles.yml").write_text(
        f"""{profile}:
  target: test
  outputs:
    test:
      type: postgres
      host: {parsed.hostname}
      port: {parsed.port}
      user: {parsed.username}
      pass: ""
      dbname: {parsed.path.lstrip('/')}
      schema: {schema}
      threads: 1
"""
    )
    return directory


def _run_dbt(
    args: list[str], cwd: Path, profiles_dir: Path, extra_env: dict | None = None, check: bool = True
):
    env = {
        **os.environ,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DO_NOT_TRACK": "1",
        **(extra_env or {}),
    }
    result = subprocess.run(
        [_dbt(), *args, "--profiles-dir", str(profiles_dir)],
        cwd=cwd, env=env, text=True, capture_output=True, timeout=600,
    )
    if check:
        assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-4000:]
    return result


@pytest.fixture
def scratch_project(tmp_path, pg_url):
    _dbt()
    project = tmp_path / "project"
    (project / "models").mkdir(parents=True)
    (project / "macros").mkdir()
    shutil.copy(MACRO, project / "macros" / MACRO.name)
    (project / "dbt_project.yml").write_text(
        """name: 'security_invoker_test'
version: '1.0.0'
config-version: 2
profile: 'security_invoker_test'
model-paths: ["models"]
macro-paths: ["macros"]
models:
  security_invoker_test:
    +materialized: view
"""
    )
    models = {
        "base_rows.sql": "{{ config(materialized='table') }}\nselect 1 as id, 'alice' as owner_name union all select 2, 'bob'",
        "plain_view.sql": "select id, owner_name from {{ ref('base_rows') }}",
        "opted_out_view.sql": "{{ config(meta={'security_invoker': false}) }}\nselect id from {{ ref('base_rows') }}",
        "an_incremental.sql": "{{ config(materialized='incremental') }}\nselect id from {{ ref('base_rows') }}",
        "an_ephemeral.sql": "{{ config(materialized='ephemeral') }}\nselect id from {{ ref('base_rows') }}",
        "view_on_ephemeral.sql": "select id from {{ ref('an_ephemeral') }}",
    }
    for name, sql in models.items():
        (project / "models" / name).write_text(sql + "\n")
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS dbt_si CASCADE")
    profiles = _profiles(tmp_path, pg_url, "security_invoker_test", schema="dbt_si")
    return project, profiles


def _options(cur, name):
    rows = _rows(
        cur,
        "SELECT c.relkind, c.reloptions FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE n.nspname = 'dbt_si' AND c.relname = '{name}'",
    )
    assert rows, name
    return rows[0]


@pytest.mark.spread_across_workers  # a cold dbt run
def test_views_get_security_invoker_and_nothing_else_changes(scratch_project, pg_url):
    project, profiles = scratch_project
    for _ in range(2):  # the second run replaces the existing views and tables
        _run_dbt(["run"], project, profiles)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _options(cur, "plain_view") == ("v", ["security_invoker=true"])
        assert _options(cur, "view_on_ephemeral") == ("v", ["security_invoker=true"])
        assert _options(cur, "opted_out_view") == ("v", None)
        assert _options(cur, "base_rows") == ("r", None)
        assert _options(cur, "an_incremental") == ("r", None)
        assert _rows(cur, "SELECT count(*) FROM pg_class WHERE relname = 'an_ephemeral'") == [(0,)]
        assert _rows(cur, "SELECT id FROM dbt_si.view_on_ephemeral ORDER BY id") == [(1,), (2,)]


def test_row_level_security_applies_through_the_view(scratch_project, pg_url):
    """The point of security_invoker: a reader sees only the base rows RLS allows them."""
    project, profiles = scratch_project
    _run_dbt(["run"], project, profiles)
    admin_url = pg_url.replace("://sync_test:unused@", "://postgres@")
    with closing(_connect(admin_url)) as conn, conn.cursor() as cur:
        cur.execute("DROP ROLE IF EXISTS si_reader")
        cur.execute("CREATE ROLE si_reader LOGIN")
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("GRANT USAGE ON SCHEMA dbt_si TO si_reader")
        cur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA dbt_si TO si_reader")
        cur.execute("ALTER TABLE dbt_si.base_rows ENABLE ROW LEVEL SECURITY")
        cur.execute("CREATE POLICY own_rows ON dbt_si.base_rows FOR SELECT TO si_reader USING (owner_name = 'alice')")
    reader_url = pg_url.replace("://sync_test:unused@", "://si_reader@")
    try:
        with closing(psycopg2.connect(reader_url)) as conn, conn.cursor() as cur:
            assert _rows(cur, "SELECT id FROM dbt_si.plain_view ORDER BY id") == [(1,)]
            # The opted-out view reads as its owner (the table owner) and skips RLS.
            assert _rows(cur, "SELECT id FROM dbt_si.opted_out_view ORDER BY id") == [(1,), (2,)]
    finally:
        with closing(_connect(admin_url)) as conn, conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS dbt_si CASCADE")
            cur.execute("DROP OWNED BY si_reader")
            cur.execute("DROP ROLE IF EXISTS si_reader")


@pytest.mark.spread_across_workers  # a cold dbt run
def test_real_project_parses_and_compiles_with_the_macro(tmp_path, pg_url):
    profiles = _profiles(tmp_path, pg_url, "orpheus_engine_dbt")
    env = {"HACK_CLUBBERS_LOCATION_SALT": "test-salt"}
    target = tmp_path / "target"
    common = ["--project-dir", str(PROJECT), "--target-path", str(target)]
    _run_dbt(["parse", *common], PROJECT, profiles, env)
    _run_dbt(
        ["compile", *common, "--select", "metadata", "unified_analytics", "finance_2026_analytics", "journey_user_stages"],
        PROJECT, profiles, env,
    )
    compiled = next(target.rglob("finance_2026_analytics/metadata.sql")).read_text()
    assert "_fivetran_log" not in compiled
    assert "MAX(_fivetran_synced)" not in compiled  # the column, not the kept alias last_fivetran_synced_at
    assert compiled.count("MAX(_synced_at)") == 6  # last_synced_at and its Fivetran-era alias
    for table in ("hcb_expense_reporting", "major_gifts", "monthly_finances"):
        assert f'"base_finance_2026"."{table}"' in compiled
    # The macro is picked up by dispatch over dbt-postgres's own.
    manifest = (target / "manifest.json").read_text()
    assert "macro.orpheus_engine_dbt_project.postgres__create_view_as" in manifest
    journey = next(target.rglob("stardance_analytics/journey_user_stages.sql")).read_text()
    assert "public_loops_analytics" not in journey
    # ref() reads the derived table, not the marts view over it (macros/mart_views.sql).
    assert '"derived_unified"."events"' in journey
