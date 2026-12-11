"""Regression tests: production Dagster definitions must load with dbt assets enabled.

In pytest, WAREHOUSE_COOLIFY_URL is normally unset, so orpheus_engine.defs.dbt.definitions
skips loading dbt assets. That hides asset-graph cycles and job-resolution errors between
Python assets and dbt models until production Dagster loads the code location.

Loading the definitions with dbt takes a fresh interpreter about 15 s, so one
subprocess runs every check below and reports each one's outcome separately.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]

_RESULT_MARKER = "__DBT_DEFS_CHECKS__"

_LOAD_SCRIPT = """
import json
import shutil
import traceback
from dagster import AssetKey
import orpheus_engine.defs.dbt.definitions as dbt_defs
from orpheus_engine.definitions import defs
from orpheus_engine.defs.orchard_sync.definitions import ORCHARD_ASSET_KEYS


def definitions_load():
    assert dbt_defs.defs.assets, "Expected dbt assets to be loaded when WAREHOUSE_COOLIFY_URL is set"

    repo_def = defs.get_repository_def()
    repo_def.load_all_definitions()

    asset_graph = defs.resolve_asset_graph()
    all_keys = asset_graph.get_all_asset_keys()
    assert AssetKey(["unified_analytics", "events"]) in all_keys
    assert AssetKey(["unified_analytics", "unified_hack_clubbers"]) in all_keys
    assert AssetKey(["ysws_programs_sign_up_stats"]) in all_keys


def all_assets_job_skips_orchard():
    repo = defs.get_repository_def()
    selected = repo.get_job("materialize_all_assets_job").asset_layer.selected_asset_keys
    assert selected, "all-assets job selected nothing"
    leaked = set(ORCHARD_ASSET_KEYS) & set(selected)
    assert not leaked, leaked
    for name in ("orchard_metadata_sync_job", "orchard_data_sync_job"):
        assert set(repo.get_job(name).asset_layer.selected_asset_keys) <= set(ORCHARD_ASSET_KEYS)


results = {}
try:
    for check in (definitions_load, all_assets_job_skips_orchard):
        try:
            check()
            results[check.__name__] = None
        except BaseException:
            results[check.__name__] = traceback.format_exc()[-4000:]
finally:
    profiles_dir = getattr(dbt_defs, "DBT_PROFILES_DIR_PATH", None)
    if profiles_dir:
        shutil.rmtree(profiles_dir, ignore_errors=True)
print(MARKER + json.dumps(results))
""".replace("MARKER", repr(_RESULT_MARKER))


@pytest.fixture(scope="module")
def dbt_definitions_checks() -> dict[str, str | None]:
    """Run every dbt-enabled definitions check in one fresh interpreter."""
    env = os.environ.copy()
    env["WAREHOUSE_COOLIFY_URL"] = "postgresql://stub:stub@127.0.0.1:5432/stub"
    env.setdefault("HACK_CLUBBERS_LOCATION_SALT", "test-salt-for-dagster-load")

    venv_bin = str(Path(sys.executable).parent)
    existing_path = env.get("PATH", "")
    if venv_bin not in existing_path.split(os.pathsep):
        env["PATH"] = f"{venv_bin}{os.pathsep}{existing_path}" if existing_path else venv_bin

    result = subprocess.run(
        [sys.executable, "-c", _LOAD_SCRIPT],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    lines = [line for line in result.stdout.splitlines() if line.startswith(_RESULT_MARKER)]
    if result.returncode != 0 or not lines:
        tb_idx = result.stderr.find("Traceback (most recent call last):")
        excerpt = result.stderr[tb_idx : tb_idx + 4000] if tb_idx != -1 else result.stderr[-4000:]
        raise AssertionError(
            f"Loading orpheus_engine.definitions with dbt assets failed (exit {result.returncode}).\n"
            f"--- stderr ---\n{excerpt}"
        )
    return json.loads(lines[-1][len(_RESULT_MARKER):])


def _assert_passed(checks: dict[str, str | None], name: str) -> None:
    assert name in checks, f"check {name} did not run: {sorted(checks)}"
    assert checks[name] is None, f"{name} failed with dbt assets loaded:\n{checks[name]}"


def test_dagster_definitions_load_with_dbt_assets(dbt_definitions_checks):
    _assert_passed(dbt_definitions_checks, "definitions_load")


def test_all_assets_job_resolved_with_dbt_does_not_select_orchard_assets(dbt_definitions_checks):
    """The orchard sync assets stay out of the all-assets job once dbt resolves."""
    _assert_passed(dbt_definitions_checks, "all_assets_job_skips_orchard")
