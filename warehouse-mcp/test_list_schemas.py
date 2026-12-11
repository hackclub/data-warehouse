"""list_schemas stays small: an overview with no arguments, capped matches with filters.

The warehouse has well over a thousand base_airtable_* and base_orchard_* schemas, one per
Airtable base or Orchard program database. Listing them all would fill an agent's
context, so the unfiltered reply counts them and says how to browse them.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

import db as warehouse_db  # noqa: E402
import server as mcp_server  # noqa: E402

CORE = [
    "base_hcb",
    "base_loops",
    "derived_hackatime",
    "derived_unified",
    "marts_hackatime",
    "marts_ops",
    "marts_unified",
    "public",
]
AIRTABLE = [f"base_airtable_base_{i:04d}" for i in range(1400)] + [
    "base_airtable_raw_all_bases",
    "base_airtable_unified_ysws_projects_db",
]
ORCHARD = [f"base_orchard_program_{i:03d}" for i in range(180)]
WAREHOUSE = sorted(CORE + AIRTABLE + ORCHARD)


def _fake_database(schemas):
    """A stand-in Database whose list_schemas filters like the real one."""

    async def list_schemas(prefix=None, search=None, limit=None):
        return warehouse_db.filter_schemas(list(schemas), prefix=prefix, search=search, limit=limit)

    fake = MagicMock()
    fake.list_schemas = AsyncMock(side_effect=list_schemas)
    return fake


def _call(monkeypatch, arguments, schemas=WAREHOUSE):
    fake = _fake_database(schemas)
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    out = asyncio.run(mcp_server.call_tool("list_schemas", arguments))
    return out[0].text, fake


def _listed(text):
    return [line[len("  - "):] for line in text.splitlines() if line.startswith("  - ")]


# Unfiltered overview


@pytest.mark.parametrize(
    "arguments",
    [{}, {"prefix": None, "search": None, "limit": None}, {"prefix": "", "search": "  "}],
)
def test_unfiltered_call_returns_a_compact_overview(monkeypatch, arguments):
    text, fake = _call(monkeypatch, arguments)
    fake.list_schemas.assert_awaited_once_with()

    # core schemas in full (marts first, then derived, base, other), nothing else listed
    assert _listed(text) == [
        "marts_hackatime", "marts_ops", "marts_unified", "derived_hackatime", "derived_unified",
        "base_hcb", "base_loops", "public",
    ]
    assert "base_airtable_base_0001" not in text
    assert "base_orchard_program_001" not in text
    assert f"{len(WAREHOUSE)} total" in text
    assert "Orchard program databases (base_orchard_<program>): 180 schemas." in text
    assert "Airtable bases (base_airtable_<base>): 1402 schemas." in text
    assert len(text.encode()) < 4000, "the overview must stay small"


def test_overview_says_how_to_browse_the_collapsed_namespaces(monkeypatch):
    text, _ = _call(monkeypatch, {})
    assert "list_schemas(prefix='base_orchard_', search='<program>')" in text
    assert "list_schemas(prefix='base_airtable_', search='<base name>')" in text
    assert "base_airtable_raw_all_bases.bases" in text
    assert "Key schemas: base_airtable_raw_all_bases, base_airtable_unified_ysws_projects_db" in text
    assert "describe_schema" in text
    assert "marts_ops.mirror_freshness" in text


def test_overview_groups_core_schemas_and_keeps_unknown_ones(monkeypatch):
    text, _ = _call(monkeypatch, {})
    marts = text.index("Modelled tables (marts_*, prefer these), 3:")
    derived = text.index("Tables behind the marts views (derived_*, same rows and names), 2:")
    base = text.index("Raw source data (base_*), 2:")
    other = text.index("Other schemas, 1:")
    assert marts < text.index("marts_ops") < derived < text.index("derived_unified") < base
    assert base < text.index("base_hcb") < other < text.index("public")


def test_overview_with_empty_namespaces(monkeypatch):
    text, _ = _call(monkeypatch, {}, schemas=["base_hcb", "marts_ops"])
    assert _listed(text) == ["marts_ops", "base_hcb"]
    assert "Orchard program databases (base_orchard_<program>): 0 schemas." in text
    assert "Airtable bases (base_airtable_<base>): 0 schemas." in text
    assert "prefix='base_orchard_'" not in text
    assert "prefix='base_airtable_'" not in text
    assert "Other schemas" not in text


def test_overview_without_raw_all_bases_skips_that_pointer(monkeypatch):
    schemas = ["marts_ops", "base_airtable_one", "base_orchard_one"]
    text, _ = _call(monkeypatch, {}, schemas=schemas)
    assert "Airtable bases (base_airtable_<base>): 1 schemas." in text
    assert "base_airtable_raw_all_bases" not in text
    assert "Key schemas" not in text
    assert "prefix='base_airtable_'" in text


def test_overview_of_an_empty_warehouse(monkeypatch):
    text, _ = _call(monkeypatch, {}, schemas=[])
    assert "Available schemas: 0 total." in text
    assert _listed(text) == []


def test_group_schemas_loses_nothing():
    schemas = WAREHOUSE + ["Base_Airtable_Mixed", "MARTS_upper", "Derived_Upper", "base_", "basement"]
    groups = warehouse_db.group_schemas(schemas)
    assert sorted(sum(groups.values(), [])) == sorted(schemas)
    assert "Base_Airtable_Mixed" in groups["base_airtable_"]
    assert "MARTS_upper" in groups["marts"]
    assert "Derived_Upper" in groups["derived"]
    assert "base_" in groups["base"]
    assert "basement" in groups["other"]


# Filtered calls


def test_prefix_returns_matches_with_a_default_cap(monkeypatch):
    text, fake = _call(monkeypatch, {"prefix": "base_airtable_"})
    fake.list_schemas.assert_awaited_once_with(prefix="base_airtable_", search=None)
    listed = _listed(text)
    assert len(listed) == mcp_server.LIST_SCHEMAS_DEFAULT_LIMIT
    assert listed == sorted(AIRTABLE)[: mcp_server.LIST_SCHEMAS_DEFAULT_LIMIT]
    assert "Schemas matching prefix='base_airtable_' (showing 100 of 1402):" in text
    assert "Showing 100 of 1402." in text
    assert "raise limit (up to 500)" in text


def test_search_that_fits_is_not_marked_truncated(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "YSWS"})
    assert _listed(text) == ["base_airtable_unified_ysws_projects_db"]
    assert "Schemas matching search='YSWS' (1):" in text
    assert "showing" not in text.lower()


def test_prefix_and_search_combine(monkeypatch):
    text, fake = _call(monkeypatch, {"prefix": "base_orchard_", "search": "program_01"})
    fake.list_schemas.assert_awaited_once_with(prefix="base_orchard_", search="program_01")
    assert _listed(text) == [f"base_orchard_program_{i:03d}" for i in range(10, 20)]
    assert "(10):" in text


def test_filters_are_trimmed(monkeypatch):
    text, fake = _call(monkeypatch, {"prefix": " marts_ ", "search": ""})
    fake.list_schemas.assert_awaited_once_with(prefix="marts_", search=None)
    assert _listed(text) == ["marts_hackatime", "marts_ops", "marts_unified"]
    assert "Schemas matching prefix='marts_' (3):" in text


def test_explicit_limit_truncates_with_a_hint(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_orchard_", "limit": 5})
    assert _listed(text) == sorted(ORCHARD)[:5]
    assert "(showing 5 of 180)" in text
    assert "Narrow with search='...' or a longer prefix, or raise limit (up to 500)." in text


def test_limit_larger_than_matches_lists_them_all(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_orchard_", "limit": 400})
    assert _listed(text) == sorted(ORCHARD)
    assert "(180):" in text
    assert "showing" not in text.lower()


def test_huge_limit_is_capped(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_airtable_", "limit": 100_000})
    assert len(_listed(text)) == mcp_server.LIST_SCHEMAS_MAX_LIMIT
    assert "(showing 500 of 1402)" in text
    assert "limit is capped at 500." in text
    assert "raise limit" not in text


def test_limit_alone_lists_the_first_schemas_of_everything(monkeypatch):
    text, fake = _call(monkeypatch, {"limit": 3})
    fake.list_schemas.assert_awaited_once_with(prefix=None, search=None)
    assert _listed(text) == WAREHOUSE[:3]
    assert f"Schemas (showing 3 of {len(WAREHOUSE)}):" in text
    assert "Narrow with search='...' or prefix='...'" in text


def test_limit_zero_reports_only_the_count(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_orchard_", "limit": 0})
    assert _listed(text) == []
    assert "(showing 0 of 180)" in text


def test_no_matches_points_back_to_the_overview(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_airtable_", "search": "no-such-base"})
    assert _listed(text) == []
    assert "No schemas matching prefix='base_airtable_', search='no-such-base'." in text
    assert "list_schemas() with no arguments" in text


@pytest.mark.parametrize("limit", [-1, True, "10", 2.5])
def test_bad_limit_is_an_argument_error(monkeypatch, limit):
    text, fake = _call(monkeypatch, {"prefix": "base_", "limit": limit})
    assert text.startswith("Invalid argument: limit must be a non-negative integer")
    fake.list_schemas.assert_not_awaited()


# Tool definition


def test_tool_schema_accepts_prefix_search_and_limit():
    tools = {tool.name: tool for tool in asyncio.run(mcp_server.list_tools())}
    tool = tools["list_schemas"]
    props = tool.inputSchema["properties"]
    assert props["prefix"]["type"] == "string"
    assert props["search"]["type"] == "string"
    assert props["limit"]["type"] == "integer"
    assert tool.inputSchema["required"] == []
    assert "prefix='base_airtable_'" in tool.description
    assert "showing N of M" in tool.description
