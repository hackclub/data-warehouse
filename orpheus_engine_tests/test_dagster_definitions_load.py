"""Regression test: production Dagster definitions must load with dbt assets enabled.

In pytest, WAREHOUSE_COOLIFY_URL is normally unset, so orpheus_engine.defs.dbt.definitions
skips loading dbt assets. That hides asset-graph cycles and job-resolution errors between
Python assets and dbt models until production Dagster loads the code location.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

_LOAD_SCRIPT = """
import shutil
from dagster import AssetKey
import orpheus_engine.defs.dbt.definitions as dbt_defs
from orpheus_engine.definitions import defs

try:
    assert dbt_defs.defs.assets, "Expected dbt assets to be loaded when WAREHOUSE_COOLIFY_URL is set"

    repo_def = defs.get_repository_def()
    repo_def.load_all_definitions()

    asset_graph = defs.resolve_asset_graph()
    all_keys = asset_graph.get_all_asset_keys()
    assert AssetKey(["unified_analytics", "events"]) in all_keys
    assert AssetKey(["unified_analytics", "unified_hack_clubbers"]) in all_keys
    assert AssetKey(["ysws_programs_sign_up_stats"]) in all_keys
finally:
    profiles_dir = getattr(dbt_defs, "DBT_PROFILES_DIR_PATH", None)
    if profiles_dir:
        shutil.rmtree(profiles_dir, ignore_errors=True)
"""


def test_dagster_definitions_load_with_dbt_assets():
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
        timeout=120,
    )
    if result.returncode != 0:
        tb_idx = result.stderr.find("Traceback (most recent call last):")
        excerpt = result.stderr[tb_idx : tb_idx + 4000] if tb_idx != -1 else result.stderr[-4000:]
        raise AssertionError(
            f"Loading orpheus_engine.definitions with dbt assets failed (exit {result.returncode}).\n"
            f"--- stderr ---\n{excerpt}"
        )
