"""rename_hint: errors for pre-Phase-2 schema names point to the current schema.

The maps are copied from warehouse_catalog.json (the Docker image has only
warehouse-mcp/); the first test fails when the copy drifts.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import schema_renames  # noqa: E402
from schema_renames import RELATION_MOVES, SCHEMA_RENAMES, build_maps, rename_hint  # noqa: E402

CATALOG = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"


def test_maps_match_warehouse_catalog():
    if not CATALOG.exists():
        pytest.skip("warehouse_catalog.json is outside this checkout")
    renames, moves = build_maps(json.loads(CATALOG.read_text(encoding="utf-8")))
    assert SCHEMA_RENAMES == renames, (
        "schema_renames.py is out of date; run python3 warehouse-mcp/schema_renames.py "
        "and paste its output over SCHEMA_RENAMES and RELATION_MOVES"
    )
    assert RELATION_MOVES == moves


def test_maps_cover_sources_marts_and_the_freshness_views():
    assert SCHEMA_RENAMES["loops"] == ("base_loops",)
    assert SCHEMA_RENAMES["hcb"] == ("base_hcb",)
    assert SCHEMA_RENAMES["flavortown"] == ("base_orchard_flavortown",)
    assert SCHEMA_RENAMES["airtable_flavortown"] == ("base_airtable_flavortown",)
    assert SCHEMA_RENAMES["public_hcb_analytics"] == ("marts_hcb",)
    assert SCHEMA_RENAMES["warehouse_metadata"] == ("marts_ops",)
    assert RELATION_MOVES["warehouse_metadata.mirror_freshness"] == "marts_ops.mirror_freshness"
    # Hidden schemas are never suggested.
    assert "metabase_user_uploads" not in SCHEMA_RENAMES
    assert "warehouse_metadata.asset_sync_status" not in RELATION_MOVES
    for current in SCHEMA_RENAMES.values():
        assert not {"ops", "ops_metabase_uploads", "private", "internal"} & set(current)


def test_build_maps_handles_splits_hidden_targets_and_moves():
    catalog = {
        "hidden_schemas": ["ops"],
        "schemas": [
            {"name": "base_a", "previous_name": "a"},
            {"name": "base_a_extra", "previous_name": "a"},
            {"name": "ops", "previous_name": "old_ops", "discoverable": False},
            {"name": "marts_b", "previous_name": "public_b_analytics", "discoverable": True},
            {"name": "marts_ops"},
        ],
        "phase2": {"relation_moves": [
            {"from": "meta.view", "to": "marts_ops"},
            {"from": "meta.table", "to": "ops"},
        ]},
    }
    renames, moves = build_maps(catalog)
    assert renames == {
        "a": ("base_a", "base_a_extra"),
        "meta": ("marts_ops",),
        "public_b_analytics": ("marts_b",),
    }
    assert moves == {"meta.view": "marts_ops.view"}


@pytest.mark.parametrize(
    "sqlstate, message, expected",
    [
        ("42P01", 'relation "loops.audience" does not exist',
         'Schema "loops" was renamed to "base_loops"'),
        ("42P01", 'relation "loops.audience" does not exist', "use base_loops.audience"),
        ("42P01", 'relation "hcb.reimbursement_reports" does not exist',
         "use base_hcb.reimbursement_reports"),
        ("42P01", 'relation "warehouse_metadata.mirror_freshness" does not exist',
         "warehouse_metadata.mirror_freshness moved to marts_ops.mirror_freshness"),
        ("42P01", 'relation "public_unified_analytics.hack_clubbers" does not exist',
         "use marts_unified.hack_clubbers"),
        ("42P01", 'relation "warehouse.loops.audience" does not exist', "use base_loops.audience"),
        ("3F000", 'schema "hcb" does not exist', 'in the Phase 2 schema rename; use base_hcb.'),
    ],
)
def test_hint_names_the_current_schema(sqlstate, message, expected):
    hint = rename_hint(sqlstate, message)
    assert hint is not None and hint.startswith("Hint: ")
    assert expected in hint


@pytest.mark.parametrize(
    "sqlstate, message",
    [
        ("42P01", 'relation "base_loops.audiance" does not exist'),
        ("42P01", 'relation "audience" does not exist'),
        ("42P01", 'missing FROM-clause entry for table "hcb"'),
        ("42703", 'column "loops.audience" does not exist'),
        ("42501", 'permission denied for schema loops'),
        (None, 'relation "loops.audience" does not exist'),
        ("42P01", None),
    ],
)
def test_no_hint_when_no_old_name_is_involved(sqlstate, message):
    assert rename_hint(sqlstate, message) is None


def test_split_schema_lists_every_current_schema(monkeypatch):
    monkeypatch.setitem(schema_renames.SCHEMA_RENAMES, "olds", ("base_x", "base_y"))
    hint = rename_hint("3F000", 'schema "olds" does not exist')
    assert "split" in hint and "base_x, base_y" in hint
