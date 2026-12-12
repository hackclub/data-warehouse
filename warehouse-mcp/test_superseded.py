"""Superseded Orchard copies leave normal discovery; ones that need review stay visible.

When an Orchard database moves to a new schema, the old schema keeps a frozen copy
that no sync updates. list_schemas and search_catalog leave such a copy out unless
include_superseded=true, and say which schema to use; a copy that needs review
stays listed with its reasons; any tool that names an orphan warns. These tests use
a stand-in database; the classification SQL runs on a real Postgres in
orpheus_engine_tests/test_orchard_superseded.py.
"""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

import discovery  # noqa: E402
import server as mcp_server  # noqa: E402
from discovery import SchemaEntry, classify_schema, rank_schemas  # noqa: E402
from superseded import (  # noqa: E402
    VERDICT_NEEDS_REVIEW,
    VERDICT_SUPERSEDED,
    OrphanEvidence,
    OrphanSchema,
    classify,
)

NOW = datetime(2026, 12, 12, 21, 0, tzinfo=timezone.utc)
SYNC_COMMENT = "Orchard project demo: near-real-time mirror, managed by orchard_sync (database x)."

OLD = "base_orchard_demo_app_db"
NEW = "base_orchard_demo"
REVIEW = "base_orchard_other_app_db"

SUPERSEDED = OrphanSchema(
    schema_name=OLD, verdict=VERDICT_SUPERSEDED, replacement=NEW,
    database_ids=("db-1",), relation_count=12,
)
NEEDS_REVIEW = OrphanSchema(
    schema_name=REVIEW, verdict=VERDICT_NEEDS_REVIEW, replacement="base_orchard_other",
    database_ids=("db-2",), relation_count=3,
    reasons=("1 table missing from the replacement",),
)
ORPHANS = {OLD: SUPERSEDED, REVIEW: NEEDS_REVIEW}


def _evidence(**overrides):
    base = dict(
        schema_name=OLD, database_ids=("db-1",), replacement_schemas=(NEW,),
        replacement_exists=True, replacement_last_synced_at=NOW - timedelta(minutes=5),
        relation_count=12, non_table_count=0, tables_missing_in_replacement=0,
        tables_without_data_in_replacement=0, columns_only_in_old=0,
        outside_dependents=0, extra_grants=0,
    )
    base.update(overrides)
    return OrphanEvidence(**base)


# --- classify ----------------------------------------------------------------------


def test_a_complete_current_replacement_supersedes_the_copy():
    verdict = classify(_evidence(), now=NOW)
    assert verdict.verdict == VERDICT_SUPERSEDED and verdict.superseded
    assert verdict.replacement == NEW and verdict.reasons == ()
    assert f"Use {NEW}." in verdict.describe()


def test_an_orphan_with_no_history_is_left_alone():
    assert classify(_evidence(database_ids=(), replacement_schemas=()), now=NOW) is None


@pytest.mark.parametrize(
    "overrides, reason",
    [
        ({"replacement_last_synced_at": NOW - timedelta(hours=30)}, "last synced 30 h ago"),
        ({"replacement_last_synced_at": None}, "has never synced"),
        ({"replacement_exists": False}, "does not exist"),
        ({"replacement_schemas": ()}, "no longer in the Orchard catalog"),
        ({"replacement_schemas": (NEW, "base_orchard_demo_two")}, "now sync into"),
        ({"database_ids": ("db-1", "db-9")}, "names 2 databases"),
        ({"non_table_count": 1}, "view or foreign table"),
        ({"tables_missing_in_replacement": 2}, "2 tables missing from the replacement"),
        ({"tables_without_data_in_replacement": 1}, "1 table not syncing in the replacement"),
        ({"columns_only_in_old": 3}, "3 columns found only in the old copy"),
        ({"outside_dependents": 1}, "elsewhere depends on it"),
        ({"extra_grants": 1}, "1 grant to roles other than its owner"),
    ],
)
def test_any_doubt_keeps_the_copy_for_review(overrides, reason):
    verdict = classify(_evidence(**overrides), now=NOW)
    assert verdict.verdict == VERDICT_NEEDS_REVIEW and not verdict.superseded
    assert any(reason in r for r in verdict.reasons), verdict.reasons
    assert "needs review" in verdict.describe()


def test_a_schema_the_catalog_declares_is_never_superseded():
    verdict = classify(_evidence(), declared={OLD}, now=NOW)
    assert verdict.verdict == VERDICT_NEEDS_REVIEW
    assert "declared in warehouse_catalog.json" in verdict.reasons


# --- ranking -----------------------------------------------------------------------


ENTRIES = [
    SchemaEntry(NEW, SYNC_COMMENT),
    SchemaEntry(OLD, SYNC_COMMENT, orphan=SUPERSEDED),
    SchemaEntry(REVIEW, SYNC_COMMENT, orphan=NEEDS_REVIEW),
    SchemaEntry("base_orchard_other", SYNC_COMMENT),
    SchemaEntry("marts_ops"),
]


def test_superseded_copies_are_hidden_and_review_cases_stay_visible():
    ranked, hidden = rank_schemas(ENTRIES, prefix="base_orchard_")
    names = [e.name for e in ranked]
    assert OLD not in names and [e.name for e in hidden] == [OLD]
    assert REVIEW in names and names.index(REVIEW) > names.index(NEW)
    assert classify_schema(ENTRIES[2]) == (discovery.TIER_SECONDARY, "secondary: orphaned Orchard copy, needs review")


def test_include_superseded_lists_them_last_with_the_schema_to_use():
    ranked, hidden = rank_schemas(ENTRIES, prefix="base_orchard_", include_superseded=True)
    assert hidden == [] and ranked[-1].name == OLD
    assert classify_schema(ranked[-1]) == (discovery.TIER_SUPERSEDED, f"superseded: use {NEW}")
    assert discovery.format_schema_line(ranked[-1]).startswith(f"  - {OLD} [superseded: use {NEW}]")


def test_a_review_case_shows_its_reasons_in_the_list():
    line = discovery.format_schema_line(ENTRIES[2])
    assert "needs review" in line and "1 table missing from the replacement" in line


# --- tools -------------------------------------------------------------------------


def _fake(entries=ENTRIES, orphans=ORPHANS):
    fake = MagicMock()
    fake.list_schema_entries = AsyncMock(return_value=list(entries))
    fake.orphan_orchard_schemas = AsyncMock(return_value=dict(orphans))
    fake.search_catalog = AsyncMock(return_value={"tables": [], "table_total": 0, "columns": [], "column_total": 0})
    fake.list_tables = AsyncMock(return_value=[{
        "table_name": "users", "kind": "r", "approx_rows": 10.0, "column_count": 3, "description": None,
    }])
    fake.describe_schema = AsyncMock(return_value="## users\n")
    return fake


def _call(monkeypatch, tool, arguments, fake):
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    return asyncio.run(mcp_server.call_tool(tool, arguments))[0].text


def test_overview_counts_superseded_copies_apart(monkeypatch):
    text = _call(monkeypatch, "list_schemas", {}, _fake())
    assert "Available schemas: 4 total" in text
    assert "1 superseded copy of Orchard databases" in text
    assert "include_superseded=true" in text


def test_filtered_list_names_the_schema_to_use(monkeypatch):
    text = _call(monkeypatch, "list_schemas", {"search": "demo"}, _fake())
    assert f"  - {NEW} " in text and f"  - {OLD} " not in text
    assert f"1 superseded copy of Orchard databases left out (frozen; use {NEW})" in text


def test_include_superseded_lists_the_copy(monkeypatch):
    text = _call(monkeypatch, "list_schemas", {"search": "demo", "include_superseded": True}, _fake())
    assert f"  - {OLD} [superseded: use {NEW}]" in text


def test_search_catalog_skips_superseded_schemas_unless_asked(monkeypatch):
    fake = _fake()
    text = _call(monkeypatch, "search_catalog", {"search": "users"}, fake)
    assert fake.search_catalog.await_args.kwargs["skip_schemas"] == [OLD]
    assert "Left out: 1 superseded Orchard copy" in text

    fake = _fake()
    _call(monkeypatch, "search_catalog", {"search": "users", "include_superseded": True}, fake)
    assert fake.search_catalog.await_args.kwargs["skip_schemas"] == []

    fake = _fake()
    _call(monkeypatch, "search_catalog", {"search": "users", "prefix": "marts_"}, fake)
    assert fake.search_catalog.await_args.kwargs["skip_schemas"] == []


def test_naming_a_superseded_schema_still_works_but_warns(monkeypatch):
    fake = _fake()
    text = _call(monkeypatch, "search_catalog", {"search": "users", "schema_name": OLD}, fake)
    assert fake.search_catalog.await_args.kwargs["skip_schemas"] == []
    assert text.startswith(f"Warning: {OLD} is a superseded copy")
    for tool in ("list_tables", "describe_schema"):
        text = _call(monkeypatch, tool, {"schema_name": OLD}, _fake())
        assert text.startswith(f"Warning: {OLD} is a superseded copy"), tool
        assert f"Use {NEW}." in text


def test_a_review_case_warns_with_its_reasons(monkeypatch):
    text = _call(monkeypatch, "list_tables", {"schema_name": REVIEW}, _fake())
    assert text.startswith(f"Warning: no sync updates {REVIEW}")
    assert "1 table missing from the replacement" in text


def test_live_schemas_get_no_warning(monkeypatch):
    text = _call(monkeypatch, "list_tables", {"schema_name": NEW}, _fake())
    assert not text.startswith("Warning")


def test_query_naming_an_orphan_warns():
    assert mcp_server.orphans_named("query", {"sql": f"SELECT * FROM {OLD}.users"}, ORPHANS) == [OLD]
    assert mcp_server.orphans_named("query", {"sql": f'select 1 from "{OLD}"."users"'}, ORPHANS) == [OLD]
    assert mcp_server.orphans_named("query", {"sql": f"SELECT * FROM {NEW}.users"}, ORPHANS) == []
    assert mcp_server.orphans_named("list_schemas", {"schema_name": OLD}, ORPHANS) == []
    assert mcp_server.orphans_named("list_columns", {"schema_name": OLD.upper()}, ORPHANS) == [OLD]


def test_tools_still_answer_when_the_check_fails(monkeypatch):
    fake = _fake()
    fake.orphan_orchard_schemas = AsyncMock(side_effect=RuntimeError("boom"))
    text = _call(monkeypatch, "list_tables", {"schema_name": OLD}, fake)
    assert "users" in text and not text.startswith("Warning")
