"""dashbored's copy of the native Airtable sync's naming gives the sync's names.

dashbored (its own project) writes dbt sources and DAU SQL for a new Airtable
program before the sync has loaded it, so it must name tables and columns
exactly as orpheus_engine/defs/airtable_sync/engine.py will.
"""

import importlib.util
from pathlib import Path

import pytest

from orpheus_engine.defs.airtable_sync import engine

PATH = Path(__file__).resolve().parents[1] / "dashbored" / "app" / "services" / "airtable_native_names.py"
spec = importlib.util.spec_from_file_location("dashbored_airtable_native_names", PATH)
names = importlib.util.module_from_spec(spec)
spec.loader.exec_module(names)

SAMPLES = [
    "Users", "Time Logs", "YSWS Project Submission", "  Spaces  ", "Ünïcødé Tåble", "123 Numbers First",
    "Email (from Users)", "email", "Email!", "Hours Spent", "hours_spent", "", "   ", "a" * 80,
    "日本語のフィールド", "record_id", "Record ID", "_created_time", "ID", "id", "On a scale from 1 to 10, "
    "how likely are you to recommend the Hack Club Slack to a friend?",
]


@pytest.mark.parametrize("name", SAMPLES)
def test_slugify_matches(name):
    for prefix in ("t_", "c_", "b_"):
        assert names.slugify_identifier(name, fallback="fldX", digit_prefix=prefix) == engine.slugify_identifier(
            name, fallback="fldX", digit_prefix=prefix
        )


def test_table_and_column_resolution_match_including_collisions():
    tables = [(f"tbl{i:014d}", n) for i, n in enumerate(SAMPLES)]
    assert names.table_names(tables) == engine.resolve_table_names(tables)
    fields = [{"id": f"fld{i:014d}", "name": n} for i, n in enumerate(SAMPLES)]
    assert names.column_names([(f["id"], f["name"]) for f in fields]) == engine.resolve_column_names(fields)


def test_system_columns_and_list_types_match_the_engine():
    assert names.SYSTEM_COLUMNS == engine.SYSTEM_COLUMNS
    assert names.MAX_IDENTIFIER_BYTES == engine.MAX_IDENTIFIER_BYTES
    for ftype in names.LIST_FIELD_TYPES - {"rollup"}:
        assert engine.airtable_type_to_pg({"type": ftype}) == "JSONB", ftype
