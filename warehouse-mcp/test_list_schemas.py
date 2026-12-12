"""list_schemas stays small and puts the right schema first.

The warehouse has well over a thousand base_airtable_* and base_orchard_* schemas, one per
Airtable base or Orchard program database. Listing them all would fill an agent's
context, so the unfiltered reply counts them and says how to browse them. A filtered
call ranks its matches: marts, then the curated (catalog) schema for a source, then the
per-base syncs, then dated, temp and copy schemas, each with a label and its comment.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

import db as warehouse_db  # noqa: E402
import discovery  # noqa: E402
import server as mcp_server  # noqa: E402
from discovery import SchemaEntry  # noqa: E402


def airtable(name: str, base_name: str, base_id: str = "appTEST0000000000") -> SchemaEntry:
    """A schema as airtable_sync creates it, with the sync's own comment."""
    return SchemaEntry(
        f"base_airtable_{name}", f"Airtable base {base_name} ({base_id}), synced by airtable_sync."
    )


def orchard_sync(slug: str) -> SchemaEntry:
    return SchemaEntry(
        f"base_orchard_{slug.replace('-', '_')}",
        f"Orchard project {slug}: near-real-time mirror of the program's Orchard Postgres "
        "database, managed by orchard_sync (Orchard database db-0000).",
    )


def unsynced(name: str, **counts: int) -> SchemaEntry:
    return SchemaEntry(f"base_orchard_{name}", unmaterialized=counts)


CORE = [
    SchemaEntry("base_hcb", "HCB: organizations, transactions and users (Sling mirror)."),
    SchemaEntry("base_loops", "Loops audience and campaigns (dlt)."),
    SchemaEntry("derived_hackatime", "Tables dbt builds for marts_hackatime."),
    SchemaEntry("derived_unified", "Tables dbt builds for marts_unified."),
    SchemaEntry("marts_hackatime", "Coding activity modelled from the hackatime mirror."),
    SchemaEntry("marts_hcb", "HCB ledger and organizations modelled from the hcb mirror."),
    SchemaEntry("marts_hcb_ysws_true_spend", "YSWS true spend by program from HCB."),
    SchemaEntry("marts_ops", "Sync freshness."),
    SchemaEntry("marts_unified", "User histories and events."),
    SchemaEntry("marts_finance", "Grants and gifts, including HCB transfers."),
    SchemaEntry("public", None),
]
CURATED_PER_BASE = [
    # The native Airtable sync has replaced the catalog's comment with its own, as in prod.
    airtable("unified_ysws_projects_db", "Unified YSWS Projects DB"),
    SchemaEntry("base_airtable_flavortown", "Airtable base flavortown: selected tables loaded by dlt."),
    SchemaEntry("base_airtable_raw_all_bases", "Every Airtable base and table (names and IDs)."),
    SchemaEntry("base_orchard_flavortown", "Flavortown: faithful mirror of the program's Orchard database (Sling)."),
    SchemaEntry("base_orchard_flavortown_ahoy", "Flavortown's Ahoy tables: faithful mirror (Sling)."),
]
NAMED_SYNCS = [
    airtable("alpha_ysws", "Alpha - YSWS"),
    airtable("hcb_alpha", "HCB Alpha"),
    airtable("hcb_beta", "HCB Beta"),
    airtable("hcb_notes_2024_02_19", "HCB Notes - 2024-02-19"),
    airtable("hcb_sample_demo", "HCB Sample Demo"),
    airtable("flavortown_example", "Flavortown - Example"),
    airtable("submit_unified_ysws_projects_db", "[SUBMIT] Unified YSWS Projects DB"),
    airtable("unified_ysws_example_payouts", "Unified YSWS Example Payouts"),
    airtable("unified_ysws_projects_db_march_3_2025", "Unified YSWS Projects DB (March 3, 2025)"),
    airtable("unified_ysws_projects_db_march_3_2025_abcdef", "Unified YSWS Projects DB (March 3, 2025)"),
    airtable("unified_ysws_projects_db_april_9_2026", "Unified YSWS Projects DB (April 9, 2026)"),
    airtable("temp_unified_ysws_projects_db_jan_1_2026", "Temp - Unified YSWS Projects DB (January 1, 2026)"),
    airtable("unified_ysws_projects_db_copy", "Unified YSWS Projects DB (Copy)"),
    airtable("zebra_ysws", "Zebra - YSWS"),
    orchard_sync("relay-ysws"),
    unsynced("flavortown_example_staging", excluded=12),
    unsynced("flavortown_vectors", excluded=3),
    unsynced("flavortown_example_pending", pending_initial_review=4, excluded=1),
]
AIRTABLE = [airtable(f"base_{i:04d}", f"Base {i:04d}") for i in range(1400)]
ORCHARD = [orchard_sync(f"program-{i:03d}") for i in range(180)]
WAREHOUSE = sorted(CORE + CURATED_PER_BASE + NAMED_SYNCS + AIRTABLE + ORCHARD, key=lambda e: e.name)
MATERIALIZED_NAMES = [e.name for e in WAREHOUSE if e.unmaterialized is None]


def _fake_database(entries):
    fake = MagicMock()
    fake.list_schema_entries = AsyncMock(return_value=list(entries))
    return fake


def _call(monkeypatch, arguments, entries=WAREHOUSE):
    fake = _fake_database(entries)
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    out = asyncio.run(mcp_server.call_tool("list_schemas", arguments))
    return out[0].text, fake


def _listed(text):
    """Schema names in a reply, in order (the first word of each '  - ' line)."""
    return [line[len("  - "):].split(" ")[0] for line in text.splitlines() if line.startswith("  - ")]


def _line(text, name):
    return next(line for line in text.splitlines() if line.startswith(f"  - {name} "))


# Unfiltered overview


@pytest.mark.parametrize(
    "arguments",
    [{}, {"prefix": None, "search": None, "limit": None}, {"prefix": "", "search": "  "}],
)
def test_unfiltered_call_returns_a_compact_overview(monkeypatch, arguments):
    text, fake = _call(monkeypatch, arguments)
    fake.list_schema_entries.assert_awaited_once_with()

    # core schemas in full (marts first, then derived, base, other), nothing else listed
    assert _listed(text) == [
        "marts_finance", "marts_hackatime", "marts_hcb", "marts_hcb_ysws_true_spend",
        "marts_ops", "marts_unified", "derived_hackatime", "derived_unified",
        "base_hcb", "base_loops", "public",
    ]
    assert "base_airtable_base_0001" not in text
    assert "base_orchard_program_001" not in text
    visible = len(WAREHOUSE) - 2  # the two unsynced schemas with every table excluded
    assert f"{visible} total" in text
    assert "Orchard program databases (base_orchard_<program>): 184 schemas." in text
    assert "Airtable bases (base_airtable_<base>): 1417 schemas." in text
    assert "Not counted: 2 unsynced Orchard targets whose tables are all excluded" in text
    assert len(text.encode()) < 4000, "the overview must stay small"


def test_overview_says_how_to_browse_and_search(monkeypatch):
    text, _ = _call(monkeypatch, {})
    assert "list_schemas(prefix='base_orchard_', search='<program>')" in text
    assert "list_schemas(prefix='base_airtable_', search='<base name>')" in text
    assert "base_airtable_raw_all_bases.bases" in text
    assert "Key schemas: base_airtable_raw_all_bases, base_airtable_unified_ysws_projects_db" in text
    assert "list_tables(schema_name='...')" in text
    assert "search_catalog(search='...')" in text
    assert "marts_ops.mirror_freshness" in text


def test_overview_groups_core_schemas_and_keeps_unknown_ones(monkeypatch):
    text, _ = _call(monkeypatch, {})
    marts = text.index("Modelled tables (marts_*, prefer these), 6:")
    derived = text.index("Tables behind the marts views (derived_*, same rows and names), 2:")
    base = text.index("Raw source data (base_*), 2:")
    other = text.index("Other schemas, 1:")
    assert marts < text.index("marts_ops") < derived < text.index("derived_unified") < base
    assert base < text.index("base_hcb") < other < text.index("public")


def test_overview_with_empty_namespaces(monkeypatch):
    text, _ = _call(monkeypatch, {}, entries=[SchemaEntry("base_hcb"), SchemaEntry("marts_ops")])
    assert _listed(text) == ["marts_ops", "base_hcb"]
    assert "Orchard program databases (base_orchard_<program>): 0 schemas." in text
    assert "Airtable bases (base_airtable_<base>): 0 schemas." in text
    assert "prefix='base_orchard_'" not in text
    assert "prefix='base_airtable_'" not in text
    assert "Other schemas" not in text
    assert "Not counted" not in text


def test_overview_without_raw_all_bases_skips_that_pointer(monkeypatch):
    entries = [SchemaEntry("marts_ops"), airtable("one", "One"), orchard_sync("one")]
    text, _ = _call(monkeypatch, {}, entries=entries)
    assert "Airtable bases (base_airtable_<base>): 1 schemas." in text
    assert "base_airtable_raw_all_bases" not in text
    assert "Key schemas" not in text
    assert "prefix='base_airtable_'" in text


def test_overview_of_an_empty_warehouse(monkeypatch):
    text, _ = _call(monkeypatch, {}, entries=[])
    assert "Available schemas: 0 total." in text
    assert _listed(text) == []


def test_group_schemas_loses_nothing():
    schemas = MATERIALIZED_NAMES + ["Base_Airtable_Mixed", "MARTS_upper", "Derived_Upper", "base_", "basement"]
    groups = warehouse_db.group_schemas(schemas)
    assert sorted(sum(groups.values(), [])) == sorted(schemas)
    assert "Base_Airtable_Mixed" in groups["base_airtable_"]
    assert "MARTS_upper" in groups["marts"]
    assert "Derived_Upper" in groups["derived"]
    assert "base_" in groups["base"]
    assert "basement" in groups["other"]


# The searches agents run, canonical schemas first


def test_search_hcb_puts_the_hcb_marts_and_mirror_first(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "hcb"})
    listed = _listed(text)
    assert listed[:3] == ["marts_hcb", "marts_hcb_ysws_true_spend", "base_hcb"]
    # then the per-base syncs, then the dated and demo copies, then comment-only matches
    assert listed[3:5] == ["base_airtable_hcb_alpha", "base_airtable_hcb_beta"]
    assert listed[5:7] == ["base_airtable_hcb_notes_2024_02_19", "base_airtable_hcb_sample_demo"]
    assert listed[-1] == "marts_finance", "a match in the comment alone comes last"
    assert "[mart]" in _line(text, "marts_hcb")
    assert "[core source]: HCB: organizations" in _line(text, "base_hcb")
    assert "[secondary: dated copy]" in _line(text, "base_airtable_hcb_notes_2024_02_19")
    assert "[secondary: demo]" in _line(text, "base_airtable_hcb_sample_demo")


def test_search_ysws_puts_the_mart_and_the_unified_base_first(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "ysws", "limit": 5})
    assert _listed(text)[:2] == ["marts_hcb_ysws_true_spend", "base_airtable_unified_ysws_projects_db"]
    assert _line(text, "base_airtable_unified_ysws_projects_db").endswith(
        "[canonical source]: Airtable base Unified YSWS Projects DB (appTEST0000000000)"
    )
    assert "(showing 5 of" in text


def test_search_unified_ysws_labels_the_canonical_base_and_its_copies(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "unified_ysws"})
    listed = _listed(text)
    assert listed[0] == "base_airtable_unified_ysws_projects_db"
    assert listed[1:3] == [
        "base_airtable_submit_unified_ysws_projects_db",
        "base_airtable_unified_ysws_example_payouts",
    ]
    copies = listed[3:]
    assert len(copies) == 5
    for name in copies:
        assert "[secondary: " in _line(text, name), name
    assert "[secondary: copy]" in _line(text, "base_airtable_unified_ysws_projects_db_copy")
    assert "[secondary: dated copy]" in _line(text, "base_airtable_unified_ysws_projects_db_march_3_2025_abcdef")
    # the sync's fixed comment is shortened to the base's name and ID
    assert _line(text, "base_airtable_unified_ysws_projects_db_march_3_2025").endswith(
        "[secondary: dated copy]: Airtable base Unified YSWS Projects DB (March 3, 2025) (appTEST0000000000)"
    )


# As in prod: the native Airtable sync has written its fixed comment on the canonical
# base, and over a hundred per-base syncs named <program>_ysws sort before it.
PROD_SHAPED_YSWS = sorted(
    [
        SchemaEntry("marts_hcb_ysws_true_spend", "YSWS true spend by program from HCB."),
        SchemaEntry("derived_hcb_ysws_true_spend", "Tables behind the marts_hcb_ysws_true_spend views."),
        airtable("unified_ysws_projects_db", "Unified YSWS Projects DB", "app3A5kJwYqxMLOgh"),
        airtable("submit_unified_ysws_projects_db", "[SUBMIT] Unified YSWS Projects DB"),
        airtable("unified_ysws_team_compensation", "Unified YSWS Team Compensation"),
        airtable("unified_ysws_projects_db_july_2_2025", "Unified YSWS Projects DB (July 2, 2025)"),
        SchemaEntry("base_airtable_raw_all_bases", "Every record of every Airtable base as JSONB."),
    ]
    + [airtable(f"a{i:03d}_ysws", f"A{i:03d} - YSWS") for i in range(150)]
    + [airtable(f"base_{i:04d}", f"Base {i:04d}") for i in range(300)],
    key=lambda e: e.name,
)


def test_prod_shaped_search_ysws_puts_the_canonical_base_in_the_top_three(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "ysws"}, entries=PROD_SHAPED_YSWS)
    assert _listed(text)[:3] == [
        "marts_hcb_ysws_true_spend",
        "derived_hcb_ysws_true_spend",
        "base_airtable_unified_ysws_projects_db",
    ]
    assert "[canonical source]: Airtable base Unified YSWS Projects DB (app3A5kJwYqxMLOgh)" in _line(
        text, "base_airtable_unified_ysws_projects_db"
    )


def test_prod_shaped_search_unified_ysws_ranks_the_canonical_base_first(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "unified_ysws"}, entries=PROD_SHAPED_YSWS)
    listed = _listed(text)
    assert listed[0] == "base_airtable_unified_ysws_projects_db"
    assert listed.index("base_airtable_submit_unified_ysws_projects_db") > 0
    assert "[per-base sync]" in _line(text, "base_airtable_submit_unified_ysws_projects_db")
    assert listed[-1] == "base_airtable_unified_ysws_projects_db_july_2_2025"


def test_prod_shaped_search_airtable_marks_raw_all_bases_canonical(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "raw_all_bases"}, entries=PROD_SHAPED_YSWS)
    assert _listed(text) == ["base_airtable_raw_all_bases"]
    assert "[canonical source]" in _line(text, "base_airtable_raw_all_bases")


def test_a_catalog_schema_is_never_demoted_as_a_copy(monkeypatch):
    monkeypatch.setattr(discovery, "CATALOG_SCHEMAS", discovery.CATALOG_SCHEMAS | {"base_orchard_old_school"})
    entry = orchard_sync("old-school")
    assert discovery.classify_schema(entry) == (discovery.TIER_CORE, "canonical source")
    assert discovery.classify_schema(orchard_sync("old-school-copy"))[0] == discovery.TIER_SECONDARY


CATALOG = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"


def test_catalog_schemas_match_warehouse_catalog():
    if not CATALOG.exists():
        pytest.skip("warehouse_catalog.json is outside this checkout")
    expected = discovery.build_catalog_schemas(json.loads(CATALOG.read_text(encoding="utf-8")))
    assert discovery.CATALOG_SCHEMAS == expected, (
        "discovery.CATALOG_SCHEMAS is out of date; run python3 warehouse-mcp/discovery.py "
        "and paste its output over CATALOG_SCHEMAS"
    )
    assert {"base_airtable_unified_ysws_projects_db", "base_airtable_raw_all_bases"} <= expected


def test_build_catalog_schemas_keeps_only_visible_per_base_schemas():
    catalog = {
        "hidden_schemas": ["base_airtable_hidden"],
        "schemas": [
            {"name": "base_airtable_kept", "status": "live", "discoverable": True},
            {"name": "base_orchard_frozen", "status": "frozen"},
            {"name": "base_airtable_hidden", "status": "live"},
            {"name": "base_airtable_undiscoverable", "status": "live", "discoverable": False},
            {"name": "base_airtable_dropped", "status": "drop_phase2"},
            {"name": "base_hcb", "status": "live"},
            {"name": "marts_hcb", "status": "live"},
        ],
    }
    assert discovery.build_catalog_schemas(catalog) == {"base_airtable_kept", "base_orchard_frozen"}


def test_search_words_match_like_underscores(monkeypatch):
    spaced, _ = _call(monkeypatch, {"search": "Unified YSWS"})
    underscored, _ = _call(monkeypatch, {"search": "unified_ysws"})
    assert _listed(spaced) == _listed(underscored)


def test_search_flavortown_hides_unsynced_excluded_schemas(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "flavortown"})
    assert _listed(text) == [
        "base_airtable_flavortown",
        "base_orchard_flavortown",
        "base_orchard_flavortown_ahoy",
        "base_airtable_flavortown_example",
        "base_orchard_flavortown_example_pending",
    ]
    assert "[not synced: pending_initial_review=4, excluded=1]" in _line(text, "base_orchard_flavortown_example_pending")
    assert "2 unsynced Orchard target schemas whose tables are all excluded from sync are hidden" in text
    assert "include_excluded=true" in text


def test_include_excluded_lists_them_last(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "flavortown", "include_excluded": True})
    listed = _listed(text)
    assert listed[:4] == [
        "base_airtable_flavortown",
        "base_orchard_flavortown",
        "base_orchard_flavortown_ahoy",
        "base_airtable_flavortown_example",
    ]
    assert set(listed[4:]) == {
        "base_orchard_flavortown_vectors",
        "base_orchard_flavortown_example_staging",
        "base_orchard_flavortown_example_pending",
    }
    assert "[not synced: excluded=12]" in _line(text, "base_orchard_flavortown_example_staging")
    assert "are hidden" not in text


def test_a_single_hidden_schema_is_named_in_the_singular(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "vectors"})
    assert _listed(text) == []
    assert "No schemas matching search='vectors'." in text
    assert "1 unsynced Orchard target schema whose tables are all excluded from sync is hidden" in text


@pytest.mark.parametrize("value", ["yes", 1])
def test_include_excluded_must_be_a_boolean(monkeypatch, value):
    text, fake = _call(monkeypatch, {"search": "x", "include_excluded": value})
    assert text.startswith("Invalid argument: include_excluded must be true or false")
    fake.list_schema_entries.assert_not_awaited()


# Filters and limits


def test_prefix_returns_matches_with_a_default_cap(monkeypatch):
    text, fake = _call(monkeypatch, {"prefix": "base_airtable_"})
    fake.list_schema_entries.assert_awaited_once_with()
    listed = _listed(text)
    assert len(listed) == mcp_server.LIST_SCHEMAS_DEFAULT_LIMIT == 50
    # the curated bases first, then the syncs alphabetically
    assert listed[:3] == [
        "base_airtable_flavortown",
        "base_airtable_raw_all_bases",
        "base_airtable_unified_ysws_projects_db",
    ]
    assert listed[3:6] == ["base_airtable_alpha_ysws", "base_airtable_base_0000", "base_airtable_base_0001"]
    assert "Schemas matching prefix='base_airtable_' (showing 50 of 1417, best first):" in text
    assert "Showing 50 of 1417." in text
    assert "raise limit (up to 500)" in text


def test_search_that_fits_is_not_marked_truncated(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "EXAMPLE_PAY"})
    assert _listed(text) == ["base_airtable_unified_ysws_example_payouts"]
    assert "Schemas matching search='EXAMPLE_PAY' (1, best first):" in text
    assert "showing" not in text.lower()


def test_prefix_and_search_combine(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_orchard_", "search": "program_01"})
    listed = _listed(text)
    # names first; then program_001 and program_101, whose comments ("program-001")
    # hold both words
    assert listed[:10] == [f"base_orchard_program_{i:03d}" for i in range(10, 20)]
    assert listed[10:] == ["base_orchard_program_001", "base_orchard_program_101"]
    assert "[per-program sync]: Orchard project program-010" in _line(text, "base_orchard_program_010")


def test_filters_are_trimmed(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": " marts_ ", "search": ""})
    assert _listed(text) == [
        "marts_finance", "marts_hackatime", "marts_hcb", "marts_hcb_ysws_true_spend",
        "marts_ops", "marts_unified",
    ]
    assert "Schemas matching prefix='marts_' (6, best first):" in text


def test_explicit_limit_truncates_with_a_hint(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_orchard_", "limit": 5})
    assert _listed(text) == [
        "base_orchard_flavortown", "base_orchard_flavortown_ahoy",
        "base_orchard_program_000", "base_orchard_program_001", "base_orchard_program_002",
    ]
    assert "(showing 5 of 184, best first)" in text
    assert "Narrow with search='...' or a longer prefix, or raise limit (up to 500)." in text


def test_limit_larger_than_matches_lists_them_all(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_orchard_program", "limit": 400})
    assert _listed(text) == sorted(e.name for e in ORCHARD)
    assert "(180, best first):" in text
    assert "showing" not in text.lower()


def test_huge_limit_is_capped(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_airtable_", "limit": 100_000})
    assert len(_listed(text)) == mcp_server.LIST_SCHEMAS_MAX_LIMIT
    assert "(showing 500 of 1417, best first)" in text
    assert "limit is capped at 500." in text
    assert "raise limit" not in text


def test_limit_alone_ranks_everything(monkeypatch):
    text, _ = _call(monkeypatch, {"limit": 3})
    assert _listed(text) == ["marts_finance", "marts_hackatime", "marts_hcb"]
    assert f"Schemas (showing 3 of {len(WAREHOUSE) - 2}, best first):" in text
    assert "Narrow with search='...' or prefix='...'" in text


def test_limit_zero_reports_only_the_count(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_orchard_program", "limit": 0})
    assert _listed(text) == []
    assert "(showing 0 of 180, best first)" in text


def test_no_matches_points_back_to_the_overview(monkeypatch):
    text, _ = _call(monkeypatch, {"prefix": "base_airtable_", "search": "no-such-base"})
    assert _listed(text) == []
    assert "No schemas matching prefix='base_airtable_', search='no-such-base'." in text
    assert "list_schemas() with no arguments" in text
    assert "search_catalog" in text


@pytest.mark.parametrize("limit", [-1, True, "10", 2.5])
def test_bad_limit_is_an_argument_error(monkeypatch, limit):
    text, fake = _call(monkeypatch, {"prefix": "base_", "limit": limit})
    assert text.startswith("Invalid argument: limit must be a non-negative integer")
    fake.list_schema_entries.assert_not_awaited()


@pytest.mark.parametrize("key", ["prefix", "search"])
def test_non_string_filters_are_argument_errors(monkeypatch, key):
    text, _ = _call(monkeypatch, {key: 3})
    assert text.startswith(f"Invalid argument: {key} must be a string")


def test_filtered_reply_stays_small(monkeypatch):
    text, _ = _call(monkeypatch, {"search": "base"})
    assert len(_listed(text)) == 50
    assert len(text.encode()) < 9000


# Classification


@pytest.mark.parametrize(
    "entry, tier, label",
    [
        (SchemaEntry("marts_hcb"), discovery.TIER_MART, "mart"),
        (SchemaEntry("base_hcb"), discovery.TIER_CORE, "core source"),
        (SchemaEntry("derived_hcb"), discovery.TIER_DERIVED, "derived"),
        (SchemaEntry("derived_hackatime_legacy"), discovery.TIER_DERIVED, "derived"),
        (SchemaEntry("derived_hcb_copy"), discovery.TIER_SECONDARY, "secondary: copy"),
        (SchemaEntry("base_hcb", None), discovery.TIER_CORE, "core source"),
        # Declared in the catalog: canonical whatever the comment says.
        (CURATED_PER_BASE[0], discovery.TIER_CORE, "canonical source"),
        (SchemaEntry("base_airtable_raw_all_bases"), discovery.TIER_CORE, "canonical source"),
        (orchard_sync("flavortown"), discovery.TIER_CORE, "canonical source"),
        # Not in the catalog: told apart by the comment.
        (SchemaEntry("base_airtable_curated", "Curated: selected tables loaded by dlt."),
         discovery.TIER_CORE, "core source"),
        (airtable("x", "X"), discovery.TIER_SYNCED, "per-base sync"),
        (orchard_sync("x"), discovery.TIER_SYNCED, "per-program sync"),
        (SchemaEntry("base_airtable_no_comment"), discovery.TIER_SYNCED, "per-base sync"),
        (SchemaEntry("base_orchard_no_comment"), discovery.TIER_SYNCED, "per-program sync"),
        (SchemaEntry("public"), discovery.TIER_SYNCED, "other"),
        (SchemaEntry("finance_2026"), discovery.TIER_SYNCED, "other"),
        (airtable("b_2026_pipeline", "2026 Pipeline"), discovery.TIER_SYNCED, "per-base sync"),
        (airtable("example_intake_may_2026", "Example Intake May 2026"), discovery.TIER_SECONDARY, "secondary: dated copy"),
        (airtable("feedback_20240219", "Feedback"), discovery.TIER_SECONDARY, "secondary: dated copy"),
        (airtable("old_roster", "Old roster"), discovery.TIER_SECONDARY, "secondary: archive"),
        (airtable("roster_legacy", "Roster (legacy)"), discovery.TIER_SECONDARY, "secondary: deprecated"),
        # Live catalog schemas kept for history stay canonical.
        (SchemaEntry("marts_hackatime_legacy", "Hackatime history."), discovery.TIER_MART, "mart"),
        (SchemaEntry("base_hackatime_legacy", "Legacy Hackatime mirror."), discovery.TIER_CORE, "core source"),
        (SchemaEntry("base_old_source"), discovery.TIER_CORE, "core source"),
        (SchemaEntry("marts_archive"), discovery.TIER_MART, "mart"),
        (SchemaEntry("base_airtable_legacy_curated", "Curated base: selected tables loaded by dlt."),
         discovery.TIER_CORE, "core source"),
        # Other secondary words still demote canonical schemas.
        (SchemaEntry("base_hackatime_staging"), discovery.TIER_SECONDARY, "secondary: staging"),
        (SchemaEntry("marts_hcb_copy"), discovery.TIER_SECONDARY, "secondary: copy"),
        (airtable("roster_deprecated", "Roster (deprecated)"), discovery.TIER_SECONDARY, "secondary: deprecated"),
        (airtable("roster_depricated", "Roster (depricated)"), discovery.TIER_SECONDARY, "secondary: deprecated"),
        (SchemaEntry("base_orchard_app_staging_db"), discovery.TIER_SECONDARY, "secondary: staging"),
        (SchemaEntry("base_orchard_app_dev"), discovery.TIER_SECONDARY, "secondary: dev"),
        (SchemaEntry("base_orchard_contest"), discovery.TIER_SYNCED, "per-program sync"),
        (SchemaEntry("base_orchard_x", unmaterialized={"excluded": 2}), discovery.TIER_NOT_SYNCED, "not synced: excluded=2"),
    ],
)
def test_classify_schema(entry, tier, label):
    assert discovery.classify_schema(entry) == (tier, label)


def test_all_excluded_only_for_unsynced_schemas_with_every_table_excluded():
    assert SchemaEntry("a", unmaterialized={"excluded": 3}).all_excluded
    assert not SchemaEntry("a", unmaterialized={"excluded": 3, "error": 1}).all_excluded
    assert not SchemaEntry("a", unmaterialized={}).all_excluded
    assert not SchemaEntry("a").all_excluded


def test_description_is_one_short_line():
    long = "First line\nsecond line " + "x" * 300
    short = discovery.short_description(long)
    assert "\n" not in short and len(short) == discovery.DESCRIPTION_MAX_CHARS and short.endswith("…")
    assert discovery.compact_description(None) == ""


def test_sync_comment_markers_match_the_syncs():
    """The ranking tells curated schemas from synced ones by the syncs' fixed comments."""
    root = Path(__file__).resolve().parents[1]
    airtable_engine = root / "orpheus_engine" / "defs" / "airtable_sync" / "engine.py"
    orchard_engine = root / "orpheus_engine" / "defs" / "orchard_sync" / "engine.py"
    if not airtable_engine.exists():
        pytest.skip("needs the repository checkout")
    assert 'f"Airtable base {base_name} ({base_id}), synced by airtable_sync."' in airtable_engine.read_text()
    orchard = orchard_engine.read_text()
    assert 'f"Orchard project {slug}: near-real-time mirror' in orchard
    assert 'f"database, managed by orchard_sync (Orchard database {database_id})."' in orchard


def test_curated_catalog_schemas_rank_as_core_sources():
    """Every discoverable catalog schema in a per-base namespace gets the core tier from its comment."""
    import json

    catalog_path = Path(__file__).resolve().parents[1] / "warehouse_catalog.json"
    if not catalog_path.exists():
        pytest.skip("needs the repository checkout")
    catalog = json.loads(catalog_path.read_text())
    checked = 0
    for schema in catalog["schemas"]:
        name = schema["name"]
        if not schema.get("discoverable") or not name or not name.startswith(discovery.COLLAPSED_PREFIXES):
            continue
        if schema.get("status", "").startswith("drop_"):
            continue
        checked += 1
        tier, _ = discovery.classify_schema(SchemaEntry(name, schema["comment"]))
        assert tier in (discovery.TIER_CORE, discovery.TIER_SECONDARY), name
    assert checked >= 3


# Tool definition


def test_tool_schema_accepts_prefix_search_limit_and_include_excluded():
    tools = {tool.name: tool for tool in asyncio.run(mcp_server.list_tools())}
    tool = tools["list_schemas"]
    props = tool.inputSchema["properties"]
    assert props["prefix"]["type"] == "string"
    assert props["search"]["type"] == "string"
    assert props["limit"]["type"] == "integer"
    assert props["include_excluded"]["type"] == "boolean"
    assert tool.inputSchema["required"] == []
    assert "prefix='base_airtable_'" in tool.description
    assert "showing N of M" in tool.description
    assert "[core source]" in tool.description
    assert "list_tables" in tool.description


def test_search_hackatime_keeps_the_legacy_catalog_schemas_canonical(monkeypatch):
    entries = [
        SchemaEntry("marts_hackatime", "Coding activity modelled from the hackatime mirror."),
        SchemaEntry("marts_hackatime_legacy", "Hackatime history, kept."),
        SchemaEntry("base_hackatime", "Hackatime mirror."),
        SchemaEntry("base_hackatime_legacy", "Legacy Hackatime mirror, kept."),
        airtable("hackatime_notes_example", "Hackatime Notes Example"),
        airtable("hackatime_old_example", "Hackatime old example"),
    ]
    text, _ = _call(monkeypatch, {"search": "hackatime"}, entries=entries)
    assert _listed(text) == [
        "marts_hackatime", "marts_hackatime_legacy", "base_hackatime", "base_hackatime_legacy",
        "base_airtable_hackatime_notes_example", "base_airtable_hackatime_old_example",
    ]
    assert "[mart]" in _line(text, "marts_hackatime_legacy")
    assert "[core source]" in _line(text, "base_hackatime_legacy")
    assert "[secondary: archive]" in _line(text, "base_airtable_hackatime_old_example")


def test_search_hackatime_puts_the_derived_tables_between_the_mart_and_the_mirror(monkeypatch):
    entries = [
        SchemaEntry("base_hackatime", "Hackatime mirror."),
        SchemaEntry("derived_hackatime", "Tables dbt builds for marts_hackatime."),
        SchemaEntry("marts_hackatime", "Coding activity modelled from the hackatime mirror."),
        airtable("hackatime_notes_example", "Hackatime Notes Example"),
    ]
    text, _ = _call(monkeypatch, {"search": "hackatime"}, entries=entries)
    assert _listed(text) == [
        "marts_hackatime", "derived_hackatime", "base_hackatime", "base_airtable_hackatime_notes_example",
    ]
    assert "[derived]" in _line(text, "derived_hackatime")
