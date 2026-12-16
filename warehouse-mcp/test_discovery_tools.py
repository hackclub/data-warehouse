"""list_tables, list_columns(search=...) and search_catalog: small catalog answers.

Agents used to query information_schema for these. The tools answer with one line per
table or column, hide dlt bookkeeping, and rank results like list_schemas does. These
tests use a stand-in database; test_db.py runs the SQL on a real Postgres.
"""

from __future__ import annotations

import asyncio
import re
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


def _call(monkeypatch, tool, arguments, fake):
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    return asyncio.run(mcp_server.call_tool(tool, arguments))[0].text


def _table(name, kind="r", rows=100.0, cols=5, description=None):
    return {
        "table_name": name, "kind": kind, "approx_rows": rows,
        "column_count": cols, "description": description,
    }


DLT_SCHEMA = [
    _table("_dlt_loads", rows=10),
    _table("_dlt_pipeline_state", rows=1),
    _table("_dlt_version", rows=3),
    _table("projects", rows=69_000, cols=109, description="Approved projects, one row each."),
    _table("projects__screenshot", rows=80_000, cols=6),
    _table("projects__authors", rows=1_000, cols=6),
    _table("projects__authors__links", rows=10, cols=6),
    _table("programs", rows=447, cols=108),
    _table("programs__owners", rows=500, cols=6),
    _table("orphan__child", rows=5, cols=3),
    _table("summary", kind="v", rows=None, cols=4, description="A view."),
    _table("never_analyzed", rows=-1, cols=2),
]


def _tables_db(rows):
    """Database.list_tables returns rows ordered by name."""
    if rows is not None:
        rows = sorted(rows, key=lambda row: row["table_name"])
    fake = MagicMock()
    fake.list_tables = AsyncMock(return_value=rows)
    fake._fetch_orchard_table_statuses = AsyncMock(return_value=[])
    return fake


# list_tables


def test_list_tables_counts_dlt_children_on_their_parent(monkeypatch):
    fake = _tables_db(DLT_SCHEMA)
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_demo"}, fake)
    fake.list_tables.assert_awaited_once_with("base_demo")
    assert text.splitlines()[:7] == [
        "Tables in base_demo (5):",
        "  - never_analyzed (table, ? rows, 2 cols)",
        # orphan__child has no orphan table, so it is an ordinary table
        "  - orphan__child (table, ~5 rows, 3 cols)",
        "  - programs (table, ~447 rows, 108 cols, +1 dlt child table)",
        "  - projects (table, ~69k rows, 109 cols, +3 dlt child tables): Approved projects, one row each.",
        "  - summary (view, 4 cols): A view.",
        "",
    ]
    assert "_dlt_loads" not in text and "projects__screenshot" not in text
    assert (
        "Hidden: 3 _dlt_* bookkeeping tables and 4 dlt child tables (parent__child, counted on "
        "the parent). Pass include_dlt=true to list them."
    ) in text
    assert "list_columns(schema_name='base_demo'" in text


def test_list_tables_include_dlt_lists_everything(monkeypatch):
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_demo", "include_dlt": True}, _tables_db(DLT_SCHEMA))
    assert "Tables in base_demo (12):" in text
    assert "  - _dlt_loads (table, ~10 rows, 5 cols)" in text
    assert "  - projects (table, ~69k rows, 109 cols): Approved projects, one row each." in text
    assert "Hidden:" not in text


def test_list_tables_search_shows_a_matching_child_alone(monkeypatch):
    fake = _tables_db(DLT_SCHEMA)
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_demo", "search": "SCREENSHOT"}, fake)
    assert text.splitlines()[:2] == [
        "Tables in base_demo matching search='SCREENSHOT' (1):",
        "  - projects__screenshot (table, ~80k rows, 6 cols)",
    ]
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_demo", "search": "projects"}, fake)
    assert "  - projects (table, ~69k rows, 109 cols, +3 dlt child tables)" in text
    assert "3 dlt child tables" in text and "_dlt_" not in text.split("Hidden:")[0]


def test_list_tables_paginates(monkeypatch):
    rows = [_table(f"t{i:03d}") for i in range(250)]
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_wide"}, _tables_db(rows))
    assert "Tables in base_wide (1-200 of 250):" in text
    assert "More tables: use offset=200." in text
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_wide", "offset": 200, "limit": 10}, _tables_db(rows))
    assert "Tables in base_wide (201-210 of 250):" in text
    assert "  - t200 " in text and "  - t210 " not in text
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_wide", "limit": 10**6}, _tables_db(rows))
    assert "Tables in base_wide (250):" in text


def test_list_tables_no_matches(monkeypatch):
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_demo", "search": "zzz"}, _tables_db(DLT_SCHEMA))
    assert text.startswith("No tables matching search='zzz' in base_demo.")


def test_list_tables_shows_row_counts_for_marts_views(monkeypatch):
    rows = [
        _table("projects", kind="v", rows=4300.0, cols=3),
        _table("fresh", kind="v", rows=-1.0, cols=2),
        _table("freshness", kind="v", rows=None, cols=6),
    ]
    text = _call(monkeypatch, "list_tables", {"schema_name": "marts_demo"}, _tables_db(rows))
    assert "  - projects (view, ~4.3k rows, 3 cols)" in text
    assert "  - fresh (view, ? rows, 2 cols)" in text
    assert "  - freshness (view, 6 cols)" in text
    assert "a marts_* view shows its derived_* table's" in text


def test_list_tables_tool_says_marts_views_have_row_counts():
    tools = {t.name: t for t in asyncio.run(mcp_server.list_tools())}
    assert "a marts_* view shows its derived_* table's" in tools["list_tables"].description


def test_approx_rows_sql_reads_statistics_not_rows():
    """A marts_* view's estimate comes from its derived_* table's pg_class row, never a scan."""
    sql = warehouse_db.APPROX_ROWS_SQL
    assert "reltuples" in sql and "count(" not in sql.lower()
    assert "'derived_' || substr(n.nspname, length('marts_') + 1)" in sql
    assert "rw.rulename = '_RETURN'" in sql


def test_list_tables_missing_schema(monkeypatch):
    fake = _tables_db(None)
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_nope"}, fake)
    assert text == "Schema 'base_nope' not found. Find schemas with list_schemas(search='...')."
    fake._fetch_orchard_table_statuses.assert_not_awaited()


def test_list_tables_of_an_unsynced_orchard_schema_shows_its_source_tables(monkeypatch):
    fake = _tables_db(None)
    fake._fetch_orchard_table_statuses = AsyncMock(return_value=[
        {"source_schema": "public", "table_name": f"t{i}", "sync_status": "excluded",
         "status_reason": "Duplicate of another mirror" if i == 0 else None}
        for i in range(55)
    ])
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_orchard_unsynced"}, fake)
    lines = text.splitlines()
    assert lines[0] == "No tables in base_orchard_unsynced in the warehouse yet. Orchard source tables:"
    assert lines[1] == "  - public.t0 (status: excluded): Duplicate of another mirror"
    assert lines[2] == "  - public.t1 (status: excluded)"
    assert lines[-1] == "  ... and 5 more"


def test_list_tables_of_an_empty_schema(monkeypatch):
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_empty"}, _tables_db([]))
    assert text == "No tables in base_empty."


@pytest.mark.parametrize(
    "arguments, message",
    [
        ({"schema_name": "s", "include_dlt": "yes"}, "include_dlt must be true or false"),
        ({"schema_name": "s", "limit": -1}, "limit must be a non-negative integer"),
        ({"schema_name": "s", "offset": "1"}, "offset must be a non-negative integer"),
        ({"schema_name": "s", "search": 5}, "search must be a string"),
    ],
)
def test_list_tables_argument_errors(monkeypatch, arguments, message):
    fake = _tables_db([])
    text = _call(monkeypatch, "list_tables", arguments, fake)
    assert text == f"Invalid argument: {message}"
    fake.list_tables.assert_not_awaited()


@pytest.mark.parametrize(
    "n, text",
    [
        (None, "?"), (-1, "?"), (0, "~0"), (12, "~12"), (999, "~999"), (1000, "~1k"),
        (1234, "~1.2k"), (12_345, "~12k"), (434_231, "~434k"), (1_009_043, "~1M"),
        (8_729_412, "~8.7M"), (2.5e9, "~2.5B"),
    ],
)
def test_format_count(n, text):
    assert discovery.format_count(n) == text


def test_list_tables_reply_stays_small_for_a_big_dlt_schema(monkeypatch):
    rows = []
    for i in range(40):
        rows.append(_table(f"table_{i:02d}", rows=10_000, cols=50, description="d" * 300))
        rows.extend(_table(f"table_{i:02d}__child_{j}", rows=10, cols=6) for j in range(10))
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_big"}, _tables_db(rows))
    assert "Tables in base_big (40):" in text
    assert len(text.encode()) < 8000
    assert "too many tables" not in text


def test_list_tables_says_when_the_fetch_cap_was_hit(monkeypatch):
    rows = [_table(f"t_{i:05d}") for i in range(warehouse_db.SEARCH_FETCH_LIMIT)]
    text = _call(monkeypatch, "list_tables", {"schema_name": "base_huge", "limit": 5}, _tables_db(rows))
    assert "too many tables to read at once" in text
    assert "search_catalog(search='...', schema_name='base_huge')" in text


# list_columns(search=...)


def _columns_db(columns, total, unfiltered_total):
    fake = MagicMock()
    fake.list_columns = AsyncMock(
        return_value=warehouse_db.ColumnListResult(columns, total, unfiltered_total=unfiltered_total)
    )
    return fake


def _column(name, comment=None):
    return {
        "column_name": name, "data_type": "text", "is_nullable": "YES",
        "column_default": None, "character_maximum_length": None, "column_comment": comment,
    }


def test_list_columns_search_is_passed_and_reported(monkeypatch):
    fake = _columns_db([_column("address_country"), _column("geo_country")], 2, 1457)
    text = _call(
        monkeypatch, "list_columns",
        {"schema_name": "base_loops", "table_name": "audience", "search": " country "}, fake,
    )
    fake.list_columns.assert_awaited_once_with("base_loops", "audience", 0, 100, search="country")
    assert text.splitlines()[0] == (
        "Columns for base_loops.audience matching search='country' (1-2 of 2 matching; 1457 columns in all):"
    )
    assert "| address_country | text | YES |  |" in text
    assert "Comment" not in text


def test_list_columns_without_search(monkeypatch):
    fake = _columns_db([_column("id")], 1, 1)
    text = _call(monkeypatch, "list_columns", {"schema_name": "s", "table_name": "t"}, fake)
    fake.list_columns.assert_awaited_once_with("s", "t", 0, 100, search=None)
    assert text.splitlines()[0] == "Columns for s.t (1-1 of 1):"


def test_list_columns_shows_comments_when_there_are_any(monkeypatch):
    fake = _columns_db([_column("id"), _column("status", "fresh | stale\nor unknown")], 2, 2)
    text = _call(monkeypatch, "list_columns", {"schema_name": "s", "table_name": "t"}, fake)
    assert "| Column | Type | Nullable | Default | Comment |" in text
    assert "| status | text | YES |  | fresh \\| stale or unknown |" in text
    assert "| id | text | YES |  |  |" in text


def test_list_columns_search_with_no_match(monkeypatch):
    fake = _columns_db([], 0, 1457)
    text = _call(
        monkeypatch, "list_columns",
        {"schema_name": "base_loops", "table_name": "audience", "search": "zzz"}, fake,
    )
    assert text == "No columns of base_loops.audience match search='zzz' (1457 columns in all)."


def test_list_columns_of_the_timeline_view_leads_with_events_for(monkeypatch):
    fake = _columns_db([_column("program"), _column("user_ref")], 2, 2)
    text = _call(monkeypatch, "list_columns", {"schema_name": "marts_timeline", "table_name": "events"}, fake)
    assert text.splitlines()[0] == (
        "To filter by program, user or date, call "
        "marts_timeline.events_for(p_program, p_user_ref, p_since)."
    )
    other = _call(monkeypatch, "list_columns", {"schema_name": "marts_x", "table_name": "events"}, fake)
    assert "events_for" not in other


def test_describe_schema_of_the_timeline_leads_with_events_for(monkeypatch):
    fake = MagicMock()
    fake.describe_schema = AsyncMock(return_value="Schema: marts_timeline\n...")
    text = _call(monkeypatch, "describe_schema", {"schema_name": "marts_timeline"}, fake)
    assert text.startswith("To filter by program, user or date, call "
                           "marts_timeline.events_for(p_program, p_user_ref, p_since).\n\nSchema:")
    fake.describe_schema = AsyncMock(return_value="Schema: marts_hcb")
    assert _call(monkeypatch, "describe_schema", {"schema_name": "marts_hcb"}, fake) == "Schema: marts_hcb"


# search_catalog


def _search_db(result):
    fake = MagicMock()
    fake.search_catalog = AsyncMock(return_value=result)
    return fake


AIRTABLE_COMMENT = "Airtable base X (appTEST0000000000), synced by airtable_sync."
SEARCH_RESULT = {
    "tables": [
        {"schema_name": "base_airtable_x", "table_name": "emails", "kind": "r", "approx_rows": 50.0,
         "column_count": 4, "schema_description": AIRTABLE_COMMENT, "quality": 0},
        {"schema_name": "base_airtable_x_copy", "table_name": "emails", "kind": "r", "approx_rows": 50.0,
         "column_count": 4, "schema_description": AIRTABLE_COMMENT, "quality": 0},
        {"schema_name": "base_app", "table_name": "users__emails", "kind": "r", "approx_rows": 9.0,
         "column_count": 3, "schema_description": "App mirror.", "quality": 1},
        {"schema_name": "base_app", "table_name": "allowed_emails", "kind": "r", "approx_rows": 3.0,
         "column_count": 2, "schema_description": "App mirror.", "quality": 1},
        {"schema_name": "marts_people", "table_name": "email_summary", "kind": "v", "approx_rows": None,
         "column_count": 7, "schema_description": None, "quality": 1},
    ],
    "table_total": 5,
    "columns": [
        {"schema_name": "base_app", "table_name": "users", "column_name": "work_email",
         "data_type": "text", "schema_description": "App mirror.", "quality": 1},
        {"schema_name": "marts_people", "table_name": "people", "column_name": "email",
         "data_type": "text", "schema_description": None, "quality": 0},
        {"schema_name": "marts_people", "table_name": "people", "column_name": "backup_email",
         "data_type": "text", "schema_description": None, "quality": 1},
    ],
    "column_total": 3000,
}


def test_search_catalog_ranks_marts_and_core_sources_first(monkeypatch):
    fake = _search_db(SEARCH_RESULT)
    text = _call(monkeypatch, "search_catalog", {"search": "email"}, fake)
    fake.search_catalog.assert_awaited_once_with(
        "email", schema_name=None, prefix=None, include_dlt=False, skip_schemas=[]
    )
    lines = text.splitlines()
    assert lines[:6] == [
        "Tables matching 'email' (5):",
        "  - marts_people.email_summary (view, 7 cols) [mart]",
        "  - base_app.allowed_emails (table, ~3 rows, 2 cols) [core source]",
        "  - base_app.users__emails (table, ~9 rows, 3 cols) [core source]",
        "  - base_airtable_x.emails (table, ~50 rows, 4 cols) [per-base sync]",
        "  - base_airtable_x_copy.emails (table, ~50 rows, 4 cols) [secondary: copy]",
    ]
    assert lines[7:11] == [
        "Columns matching 'email' (showing 3 of 3000, best first):",
        "  - marts_people.people.email text [mart]",
        "  - marts_people.people.backup_email text [mart]",
        "  - base_app.users.work_email text [core source]",
    ]
    assert "Narrow with schema_name='...' or prefix='...', or a longer search, or raise limit (max 200)." in text
    assert "pass include_dlt=true" in text


def test_search_catalog_shows_the_start_of_each_comment(monkeypatch):
    """The comments carry the business rules, so a search shows them next to the names."""
    rule = (
        "USE THIS for weighted projects (totals, per program, per person): the project's weight, "
        "one value per approved project, so sum() over rows never double counts."
    )
    result = {
        "tables": [
            {"schema_name": "base_ysws", "table_name": "approved_projects", "kind": "r",
             "approx_rows": 10.0, "column_count": 3, "schema_description": None, "quality": 1,
             "description": "One row per approved project (a ship).\nMore detail."},
        ],
        "table_total": 1,
        "columns": [
            {"schema_name": "base_ysws", "table_name": "approved_projects",
             "column_name": "weighted_contribution", "data_type": "double precision",
             "schema_description": None, "quality": 1, "description": rule},
            {"schema_name": "base_ysws", "table_name": "approved_projects",
             "column_name": "weighted_note", "data_type": "text",
             "schema_description": None, "quality": 1, "description": None},
        ],
        "column_total": 2,
    }
    text = _call(monkeypatch, "search_catalog", {"search": "weighted"}, _search_db(result))
    lines = text.splitlines()
    assert lines[1] == (
        "  - base_ysws.approved_projects (table, ~10 rows, 3 cols) [core source]: "
        "One row per approved project (a ship). More detail."
    )
    column = next(line for line in lines if ".weighted_contribution " in line)
    snippet = column.split("[core source]: ", 1)[1]
    assert snippet.startswith("USE THIS for weighted projects")
    assert len(snippet) == discovery.DESCRIPTION_MAX_CHARS and snippet.endswith("…")
    assert next(line for line in lines if ".weighted_note " in line).endswith("text [core source]")
    assert "list_columns(schema_name, table_name) shows them in full" in text


def test_search_catalog_without_comments_adds_no_note(monkeypatch):
    text = _call(monkeypatch, "search_catalog", {"search": "email"}, _search_db(SEARCH_RESULT))
    assert "shows them in full" not in text


def test_search_catalog_limit_applies_to_each_section(monkeypatch):
    text = _call(monkeypatch, "search_catalog", {"search": "email", "limit": 1}, _search_db(SEARCH_RESULT))
    assert "Tables matching 'email' (showing 1 of 5, best first):" in text
    assert "  - marts_people.email_summary (view, 7 cols) [mart]" in text
    assert "base_app.allowed_emails" not in text
    assert "Columns matching 'email' (showing 1 of 3000, best first):" in text


def test_search_catalog_scoped_and_empty(monkeypatch):
    empty = {"tables": [], "table_total": 0, "columns": [], "column_total": 0}
    fake = _search_db(empty)
    text = _call(
        monkeypatch, "search_catalog",
        {"search": "zzz", "schema_name": "base_app", "include_dlt": True}, fake,
    )
    fake.search_catalog.assert_awaited_once_with(
        "zzz", schema_name="base_app", prefix=None, include_dlt=True, skip_schemas=[]
    )
    assert "No tables in base_app matching 'zzz' by name or description." in text
    assert "No columns in base_app matching 'zzz' by name or description." in text
    assert "include_dlt" not in text
    text = _call(monkeypatch, "search_catalog", {"search": "zzz", "prefix": "marts_"}, _search_db(empty))
    assert "No tables in schemas starting 'marts_' matching 'zzz' by name or description." in text


@pytest.mark.parametrize(
    "arguments, message",
    [
        ({}, "search must be a non-empty string"),
        ({"search": "  "}, "search must be a non-empty string"),
        ({"search": 3}, "search must be a string"),
        ({"search": "x", "include_dlt": 1}, "include_dlt must be true or false"),
        ({"search": "x", "limit": -5}, "limit must be a non-negative integer"),
    ],
)
def test_search_catalog_argument_errors(monkeypatch, arguments, message):
    fake = _search_db(SEARCH_RESULT)
    text = _call(monkeypatch, "search_catalog", arguments, fake)
    assert text == f"Invalid argument: {message}"
    fake.search_catalog.assert_not_awaited()


def test_search_catalog_caps_limit(monkeypatch):
    many = dict(SEARCH_RESULT, columns=SEARCH_RESULT["columns"] * 100, column_total=300)
    text = _call(monkeypatch, "search_catalog", {"search": "email", "limit": 10**6}, _search_db(many))
    assert "(showing 200 of 300, best first)" in text


PHRASE_RESULT = {
    # Shaped like db.search_catalog's answer to 'coding hours': name matches, then
    # description matches (quality 4), in no particular order.
    "tables": [
        {"schema_name": "marts_hackatime", "table_name": "daily_activity", "kind": "v", "approx_rows": 1.8e6,
         "column_count": 6, "schema_description": None, "quality": discovery.MATCH_DESCRIPTION,
         "description": "Coding hours per Hackatime user per day, from category = 'coding' heartbeats."},
        {"schema_name": "base_airtable_x", "table_name": "coding_hours_log", "kind": "r", "approx_rows": 5.0,
         "column_count": 2, "schema_description": AIRTABLE_COMMENT, "quality": discovery.MATCH_WORD_START,
         "description": None},
        {"schema_name": "base_app", "table_name": "HoursCoding", "kind": "r", "approx_rows": 5.0,
         "column_count": 2, "schema_description": "App mirror.", "quality": discovery.MATCH_ALL_WORDS,
         "description": None},
        {"schema_name": "base_app", "table_name": "coding_hours", "kind": "r", "approx_rows": 5.0,
         "column_count": 2, "schema_description": "App mirror.", "quality": discovery.MATCH_EXACT,
         "description": "Hourly coding totals."},
        {"schema_name": "base_airtable_x", "table_name": "sessions", "kind": "r", "approx_rows": 5.0,
         "column_count": 2, "schema_description": AIRTABLE_COMMENT, "quality": discovery.MATCH_DESCRIPTION,
         "description": "Coding sessions and their hours."},
    ],
    "table_total": 5,
    "columns": [
        {"schema_name": "marts_hackatime", "table_name": "daily_activity", "column_name": "hackatime_hours",
         "data_type": "numeric", "schema_description": None, "quality": discovery.MATCH_DESCRIPTION,
         "description": "Coding hours that day, rounded to 0.01."},
        {"schema_name": "base_app", "table_name": "ships", "column_name": "review_coding_hours",
         "data_type": "numeric", "schema_description": "App mirror.", "quality": discovery.MATCH_WORD_START},
    ],
    "column_total": 2,
}


def test_search_catalog_ranks_name_matches_before_description_matches(monkeypatch):
    text = _call(monkeypatch, "search_catalog", {"search": "coding hours"}, _search_db(PHRASE_RESULT))
    lines = text.splitlines()
    assert lines[:6] == [
        "Tables matching 'coding hours' (5):",
        # exact name first, then a word match, then all words in any order; a
        # description match after every name match, even from a better tier
        "  - base_app.coding_hours (table, ~5 rows, 2 cols) [core source]: Hourly coding totals.",
        "  - base_app.HoursCoding (table, ~5 rows, 2 cols) [core source]",
        "  - base_airtable_x.coding_hours_log (table, ~5 rows, 2 cols) [per-base sync]",
        "  - marts_hackatime.daily_activity (view, ~1.8M rows, 6 cols) [mart] (description): "
        "Coding hours per Hackatime user per day, from category = 'coding' heartbeats.",
        "  - base_airtable_x.sessions (table, ~5 rows, 2 cols) [per-base sync] (description): "
        "Coding sessions and their hours.",
    ]
    assert lines[7:10] == [
        "Columns matching 'coding hours' (2):",
        "  - base_app.ships.review_coding_hours numeric [core source]",
        "  - marts_hackatime.daily_activity.hackatime_hours numeric [mart] (description): "
        "Coding hours that day, rounded to 0.01.",
    ]


TIMELINE_RESULT = {
    # Shaped like db.search_catalog's answer to 'timeline' before the schema-name
    # match: per-base *_timeline tables match by name; marts_timeline.events and the
    # experiment's events only by their comments.
    "tables": [
        {"schema_name": "base_airtable_x", "table_name": "project_timeline", "kind": "r",
         "approx_rows": 5.0, "column_count": 2, "schema_description": AIRTABLE_COMMENT,
         "quality": discovery.MATCH_WORD_START, "description": None},
        {"schema_name": "base_orchard_y", "table_name": "timeline", "kind": "r",
         "approx_rows": 5.0, "column_count": 2, "schema_description": None,
         "quality": discovery.MATCH_EXACT, "description": None},
        {"schema_name": "marts_one_off_timeline_experiment", "table_name": "events", "kind": "v",
         "approx_rows": None, "column_count": 9, "schema_description": "One-off Macondo timeline experiment.",
         "quality": discovery.MATCH_DESCRIPTION, "description": "Macondo timeline events."},
        {"schema_name": "marts_timeline", "table_name": "events", "kind": "v",
         "approx_rows": None, "column_count": 13, "schema_description": "Cross-program event timeline.",
         "quality": discovery.MATCH_DESCRIPTION, "description": "Cross-program timeline of source events."},
    ],
    "table_total": 4,
    "columns": [],
    "column_total": 0,
}


def test_search_for_timeline_ranks_the_timeline_mart_first(monkeypatch):
    text = _call(monkeypatch, "search_catalog", {"search": "timeline"}, _search_db(TIMELINE_RESULT))
    lines = text.splitlines()
    assert lines[1].startswith("  - marts_timeline.events (view, 13 cols) [mart]: Cross-program")
    # The experiment is kept, but ranked last as superseded.
    assert lines[4].startswith(
        "  - marts_one_off_timeline_experiment.events (view, 9 cols) [superseded: use marts_timeline]"
    )


def test_schema_name_matches_less_the_layer_prefix():
    assert discovery.schema_name_matches("marts_timeline", "timeline")
    assert discovery.schema_name_matches("marts_timeline", " Timeline ")
    assert not discovery.schema_name_matches("marts_one_off_timeline_experiment", "timeline")
    assert not discovery.schema_name_matches("marts_timeline", "time")
    assert discovery.replaced_by("marts_one_off_timeline_experiment") == "marts_timeline"
    assert discovery.replaced_by("marts_timeline") is None


def test_search_catalog_cuts_long_descriptions():
    row = dict(PHRASE_RESULT["tables"][0], description="word " * 100)
    text, _ = discovery.format_search_reply(
        "word", {"tables": [row], "table_total": 1, "columns": [], "column_total": 0},
        limit=10, scope="", include_dlt=False,
    )
    line = text.splitlines()[1]
    assert line.endswith("…")
    assert len(line.split("(description): ")[1]) == discovery.SEARCH_DESCRIPTION_CHARS


@pytest.mark.parametrize(
    "search, name, words, phrase, describe",
    [
        ("Approved projects", "approved_projects", ("approv", "project"), True, True),
        ("approved_projects", "approved_projects", ("approv", "project"), False, False),
        ("  coding   hours ", "coding_hours", ("coding", "hour"), True, True),
        ("hours per day", "hours_per_day", ("hour", "day"), True, True),
        ("first_name", "first_name", ("first", "name"), False, False),
        ("users__emails", "users__emails", ("user", "email"), False, False),
        ("_dlt", "_dlt", ("dlt",), False, False),  # an identifier prefix: names only
        ("email", "email", ("email",), False, True),
        ("countries", "countries", ("countr",), False, True),
        ("of the", "of_the", ("of", "the"), True, True),  # only stopwords: keep them
        ("ids", "ids", ("ids",), False, True),  # too short to stem
        ("---", "---", (), False, True),
        ("(", "(", ("(",), False, False),  # no letter or digit: names only
        ("coding (", "coding_(", ("coding", "("), True, False),
        ("c++ hours", "c++_hours", ("c++", "hour"), True, True),
    ],
)
def test_search_terms(search, name, words, phrase, describe):
    assert discovery.search_terms(search) == discovery.SearchTerms(name, words, phrase, describe)


@pytest.mark.parametrize(
    "word, text, matches",
    [
        ("hour", "Coding hours that day", True),
        ("hour", "Sum of hackatime_hours", True),
        ("coding", "(coding) heartbeats", True),
        ("dlt", "How the data arrives: sling, dlt, api", True),
        ("dlt", "Name. airtable_field_id=fldTestDlt0000000", False),
        ("dlt", "airtable_table_id=tblTestDLT0000000", False),
        ("our", "Coding hours", False),
        ("a.b", "see a.b here", True),
        ("a.b", "see axb here", False),
    ],
)
def test_word_start_regex(word, text, matches):
    # Python's re reads this subset of PostgreSQL's syntax the same way.
    pattern = discovery.word_start_regex(word).replace("[:alnum:]", "0-9A-Za-z")
    assert bool(re.search(pattern, text, re.IGNORECASE)) is matches


# Search helpers in db.py


@pytest.mark.parametrize(
    "text, contains, pattern",
    [
        ("email", True, "%email%"),
        ("first_name", True, "%first\\_name%"),
        ("100%", False, "100\\%%"),
        ("a\\b", True, "%a\\\\b%"),
    ],
)
def test_like_pattern_matches_literally(text, contains, pattern):
    assert warehouse_db.like_pattern(text, contains=contains) == pattern


@pytest.mark.parametrize("value", [3, ["x"], "x" * 201, "a\nb", "a\x00b"])
def test_validate_search_refuses_bad_values(value):
    with pytest.raises(ValueError):
        warehouse_db._validate_search(value)


def test_validate_search_trims():
    assert warehouse_db._validate_search("  email ") == "email"
    assert warehouse_db._validate_search("   ") is None
    assert warehouse_db._validate_search(None) is None


# Tool definitions and pointers


def test_discovery_tools_are_defined_and_point_away_from_information_schema():
    tools = {tool.name: tool for tool in asyncio.run(mcp_server.list_tools())}
    list_tables = tools["list_tables"]
    assert list_tables.inputSchema["required"] == ["schema_name"]
    assert set(list_tables.inputSchema["properties"]) == {"schema_name", "search", "include_dlt", "offset", "limit"}
    assert "information_schema" in list_tables.description
    search = tools["search_catalog"]
    assert search.inputSchema["required"] == ["search"]
    assert set(search.inputSchema["properties"]) == {
        "search", "schema_name", "prefix", "include_dlt", "include_superseded", "limit"
    }
    assert "information_schema" in search.description
    assert "search" in tools["list_columns"].inputSchema["properties"]
    assert "list_tables" in tools["describe_schema"].description
    assert "search_catalog" in tools["query"].description


def test_server_instructions_name_the_discovery_tools():
    instructions = mcp_server.mcp.create_initialization_options().instructions
    for name in ("list_schemas", "list_tables", "list_columns", "search_catalog", "information_schema"):
        assert name in instructions


def test_query_to_xml_refusal_points_to_list_tables(monkeypatch):
    async def execute_query(sql, user_info=None):
        warehouse_db.validate_sql(sql)
        raise AssertionError("validate_sql should refuse this query")

    fake = MagicMock()
    fake.execute_query = AsyncMock(side_effect=execute_query)
    text = _call(monkeypatch, "query", {"sql": "SELECT query_to_xml('select count(*) from t', false, true, '')"}, fake)
    assert text.startswith("SQL validation error: SQL uses a forbidden function: query_to_xml")
    assert text.endswith(mcp_server.LIST_TABLES_ROW_COUNT_HINT)


def test_other_refusals_do_not_mention_list_tables():
    assert mcp_server.with_list_tables_hint("SQL uses a forbidden function: pg_sleep") == (
        "SQL uses a forbidden function: pg_sleep"
    )


def test_the_docker_image_ships_every_module():
    """The Dockerfile copies named files, so a new module must be added to its COPY line."""
    here = Path(__file__).resolve().parent
    dockerfile = (here / "Dockerfile").read_text()
    copy_line = next(line for line in dockerfile.splitlines() if line.startswith("COPY auth_store.py"))
    modules = {p.name for p in here.glob("*.py") if not p.name.startswith("test_")}
    assert "discovery.py" in modules and "superseded.py" in modules
    assert modules <= set(copy_line.split()), sorted(modules - set(copy_line.split()))
