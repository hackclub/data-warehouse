"""The query tool's "Data freshness" section: which tables a query read, how fresh each is,
and how the reply says so. test_db.py runs the same lookups on a real Postgres."""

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

import cache as cache_module  # noqa: E402
import db as warehouse_db  # noqa: E402
import freshness  # noqa: E402
import server as mcp_server  # noqa: E402
from freshness import SourceFreshness  # noqa: E402
from scoped import ScopedAccess, role_name_for, use_scope  # noqa: E402

NOW = datetime(2026, 12, 12, 20, 30, tzinfo=timezone.utc)


def _scan(schema, table, alias=None, **extra):
    return {"Node Type": "Seq Scan", "Relation Name": table, "Schema": schema,
            "Alias": alias or table, **extra}


# 1. Sources from the plan


def test_plan_relations_cover_joins_subplans_and_ctes_in_order():
    plan = [{"Plan": {
        "Node Type": "Hash Join",
        "Plans": [
            _scan("base_orchard_demo", "users", "u"),
            {"Node Type": "Hash", "Plans": [_scan("derived_hcb", "hcb_country_codes")]},
            {"Node Type": "CTE Scan", "CTE Name": "x", "Plans": [
                {"Node Type": "Index Scan", "Relation Name": "orders", "Schema": "base_shop",
                 "Index Name": "orders_pkey", "Alias": "o"},
            ]},
            # The same table twice (a self-join) is reported once.
            _scan("base_orchard_demo", "users", "u2"),
            # A Bitmap Index Scan names an index, not a relation.
            {"Node Type": "Bitmap Index Scan", "Index Name": "users_pkey"},
        ],
    }}]
    assert freshness.relations_from_plan(plan) == [
        ("base_orchard_demo", "users"),
        ("derived_hcb", "hcb_country_codes"),
        ("base_shop", "orders"),
    ]


def test_plan_relations_skip_hidden_and_system_schemas():
    plan = [{"Plan": {"Node Type": "Append", "Plans": [
        _scan("ops", "asset_sync_status"),
        _scan("OPS", "x"),
        _scan("private", "secrets"),
        _scan("pg_catalog", "pg_class"),
        _scan("information_schema", "tables"),
        _scan("pg_temp_3", "scratch"),
        _scan("marts_ops", "something"),
    ]}}]
    assert freshness.relations_from_plan(plan) == [("marts_ops", "something")]


def test_plan_without_tables_has_no_relations():
    assert freshness.relations_from_plan([{"Plan": {"Node Type": "Result"}}]) == []
    assert freshness.relations_from_plan(None) == []


# 2. Freshness per table


def _schema_row(schema, table, **values):
    row = {
        "schema_name": schema, "table_name": table, "checked_at": NOW,
        "schema_status": None, "schema_last_synced_at": None,
        "schema_stale_after_minutes": None, "untracked_reason": None,
        "model_asset_key": None, "model_status": None, "model_last_synced_at": None,
    }
    row.update(values)
    return row


def _native(schema, table, status="syncing", synced=None, reason=None):
    return {"schema_name": schema, "table_name": table, "sync_status": status,
            "status_reason": reason, "last_synced_at": synced}


ORCHARD = dict(schema_status="partially_paused", schema_stale_after_minutes=120,
               schema_last_synced_at=NOW - timedelta(minutes=10))


def test_a_drift_paused_table_is_paused_even_in_a_partially_paused_schema():
    """A count on users succeeded while users was paused."""
    source = freshness.resolve_source(
        _schema_row("base_orchard_demo", "users", **ORCHARD),
        _native("base_orchard_demo", "users", "drift_paused", NOW - timedelta(hours=3),
                "Schema drift detected: added: first_name"),
    )
    assert source.status == "paused" and source.flagged and source.basis == "table"
    assert source.last_synced_at == NOW - timedelta(hours=3)
    assert "drift_paused" in source.note and "reviewed" in source.note
    assert "added: first_name" in source.note


@pytest.mark.parametrize("native_status, status", [
    ("pending_initial_review", "paused"),
    ("excluded", "paused"),
    ("error", "error"),
])
def test_held_native_tables_are_flagged(native_status, status):
    source = freshness.resolve_source(
        _schema_row("base_orchard_x", "t", **ORCHARD), _native("base_orchard_x", "t", native_status)
    )
    assert source.status == status and native_status in source.note


def test_an_unrecognised_native_status_is_unknown():
    source = freshness.resolve_source(
        _schema_row("base_orchard_x", "t", **ORCHARD), _native("base_orchard_x", "t", "frozen")
    )
    assert source.status == "unknown" and "frozen" in source.note


def test_a_syncing_orchard_table_uses_its_databases_last_cycle():
    """Its own last_synced_at only moves when its rows change."""
    source = freshness.resolve_source(
        _schema_row("base_orchard_demo", "projects", **ORCHARD),
        _native("base_orchard_demo", "projects", synced=NOW - timedelta(days=2)),
    )
    assert source.status == "fresh" and not source.flagged
    assert source.last_synced_at == NOW - timedelta(minutes=10)


def test_a_syncing_orchard_table_is_stale_when_its_database_stopped_cycling():
    row = _schema_row("base_orchard_x", "t", **{**ORCHARD, "schema_last_synced_at": NOW - timedelta(hours=5)})
    source = freshness.resolve_source(row, _native("base_orchard_x", "t"))
    assert source.status == "stale"


def test_a_syncing_airtable_table_uses_its_own_last_sync():
    row = _schema_row("base_airtable_b", "members", schema_status="fresh",
                      schema_stale_after_minutes=30, schema_last_synced_at=NOW)
    fresh = freshness.resolve_source(row, _native("base_airtable_b", "members", synced=NOW - timedelta(minutes=5)))
    stale = freshness.resolve_source(row, _native("base_airtable_b", "members", synced=NOW - timedelta(hours=1)))
    never = freshness.resolve_source(row, _native("base_airtable_b", "members", synced=None))
    assert (fresh.status, stale.status, never.status) == ("fresh", "stale", "never_synced")


def test_a_native_table_without_a_freshness_row_is_unknown():
    source = freshness.resolve_source(
        _schema_row("base_airtable_new", "t"), _native("base_airtable_new", "t", synced=NOW)
    )
    assert source.status == "unknown" and source.last_synced_at == NOW


@pytest.mark.parametrize("model_status, status", [
    ("fresh", "fresh"), ("stale", "stale"), ("never_synced", "never_synced"), ("odd", "unknown"),
])
def test_dbt_models_use_their_own_build(model_status, status):
    # The schema rollup says stale (another model is), but this model is judged alone.
    row = _schema_row("derived_hcb", "codes", schema_status="stale",
                      model_asset_key="hcb_analytics/codes", model_status=model_status,
                      model_last_synced_at=NOW - timedelta(hours=1))
    source = freshness.resolve_source(row, None)
    assert source.status == status and source.basis == "model"


@pytest.mark.parametrize("schema_status", ["fresh", "stale", "never_synced", "paused", "partially_paused"])
def test_other_tables_use_their_schemas_rollup(schema_status):
    row = _schema_row("base_hcb", "donations", schema_status=schema_status,
                      schema_last_synced_at=NOW - timedelta(hours=1), schema_stale_after_minutes=720)
    source = freshness.resolve_source(row, None)
    assert source.status == schema_status and source.basis == "schema"
    assert source.flagged == (schema_status != "fresh")


def test_untracked_and_missing_schemas_are_unknown():
    untracked = freshness.resolve_source(
        _schema_row("base_fallout", "users", schema_status="untracked",
                    untracked_reason="Ended program (mirror disabled)"), None)
    missing = freshness.resolve_source(_schema_row("scratch_space", "t"), None)
    odd = freshness.resolve_source(_schema_row("base_x", "t", schema_status="weird"), None)
    assert untracked.status == missing.status == odd.status == "unknown"
    assert "Ended program" in untracked.note
    assert "marts_ops.mirror_freshness" in missing.note


def test_resolve_sources_keeps_relation_order_and_first_native_row():
    relations = [("base_orchard_a", "users"), ("derived_x", "m")]
    rows = [
        _schema_row("derived_x", "m", model_asset_key="x_analytics/m", model_status="fresh",
                    model_last_synced_at=NOW),
        _schema_row("base_orchard_a", "users", **ORCHARD),
    ]
    native = [_native("base_orchard_a", "users", "drift_paused"), _native("base_orchard_a", "users")]
    sources, checked_at = freshness.resolve_sources(relations, rows, native)
    assert [s.name for s in sources] == ["base_orchard_a.users", "derived_x.m"]
    assert sources[0].status == "paused"
    assert checked_at == NOW


def test_lookup_reads_the_plan_then_only_the_native_tables_it_needs():
    plan = [{"Plan": {"Node Type": "Nested Loop", "Plans": [
        _scan("base_orchard_a", "users"), _scan("derived_x", "m"),
    ]}}]
    fake = MagicMock()
    fake.explain_plan = AsyncMock(return_value=plan)
    calls = []

    async def params_query(sql, params):
        calls.append((sql, params))
        if sql is freshness.SCHEMA_FRESHNESS_SQL:
            return [_schema_row("base_orchard_a", "users", **ORCHARD),
                    _schema_row("derived_x", "m")], []
        if sql is freshness.ORCHARD_TABLES_SQL:
            return [_native("base_orchard_a", "users", "drift_paused")], []
        raise AssertionError("no Airtable table was read")

    fake.execute_query_with_params = params_query
    report = asyncio.run(freshness.lookup_freshness(fake, "SELECT 1", user_info=("Test", "Caller")))
    fake.explain_plan.assert_awaited_once_with("SELECT 1", user_info=("Test", "Caller"))
    assert {sql for sql, _ in calls} == {freshness.SCHEMA_FRESHNESS_SQL, freshness.ORCHARD_TABLES_SQL}
    orchard_params = dict(calls)[freshness.ORCHARD_TABLES_SQL]
    assert orchard_params == (["base_orchard_a"], ["users"])
    assert [s.status for s in report.sources] == ["paused", "unknown"]


def test_lookup_survives_a_missing_native_status_table():
    plan = [{"Plan": _scan("base_airtable_b", "members")}]
    fake = MagicMock()
    fake.explain_plan = AsyncMock(return_value=plan)

    async def params_query(sql, params):
        if sql is freshness.SCHEMA_FRESHNESS_SQL:
            return [_schema_row("base_airtable_b", "members", schema_status="partially_paused",
                                schema_last_synced_at=NOW)], []
        raise warehouse_db.psycopg.errors.UndefinedTable("relation does not exist")

    fake.execute_query_with_params = params_query
    report = asyncio.run(freshness.lookup_freshness(fake, "SELECT 1"))
    assert [(s.status, s.basis) for s in report.sources] == [("partially_paused", "schema")]


def test_lookup_reports_a_native_status_timeout_instead_of_hiding_it():
    """Only a missing or unreadable status table is ignored; a timeout is not."""
    plan = [{"Plan": _scan("base_orchard_a", "users")}]
    fake = MagicMock()
    fake.explain_plan = AsyncMock(return_value=plan)

    async def params_query(sql, params):
        if sql is freshness.SCHEMA_FRESHNESS_SQL:
            return [_schema_row("base_orchard_a", "users", **ORCHARD)], []
        raise warehouse_db.QueryTimeout("the warehouse did not answer")

    fake.execute_query_with_params = params_query
    with pytest.raises(warehouse_db.QueryTimeout):
        asyncio.run(freshness.lookup_freshness(fake, "SELECT 1"))


def test_lookup_returns_none_without_a_plan_or_tables():
    fake = MagicMock()
    fake.explain_plan = AsyncMock(return_value=None)
    assert asyncio.run(freshness.lookup_freshness(fake, "SHOW work_mem")) is None
    fake.explain_plan = AsyncMock(return_value=[{"Plan": {"Node Type": "Result"}}])
    assert asyncio.run(freshness.lookup_freshness(fake, "SELECT 1")) is None


# The timeline: a view over a PL/pgSQL function, so its plan names no table


def _timeline_scan(call="marts_timeline.events_for(NULL::text, NULL::text, NULL::timestamp with time zone)",
                   filter=None):
    node = {"Node Type": "Function Scan", "Function Name": "events_for", "Schema": "marts_timeline",
            "Alias": "events_for", "Function Call": call}
    if filter:
        node["Filter"] = filter
    return node


TIMELINE_MAPPED = [
    {"schema_name": "base_orchard_alpha", "table_name": "projects"},
    {"schema_name": "base_orchard_beta", "table_name": "users"},
    {"schema_name": "derived_hackatime", "table_name": "daily_activity"},
    {"schema_name": "ops", "table_name": "never_reported"},
]


def _timeline_db(plan, mapped=TIMELINE_MAPPED, fail=None):
    fake = MagicMock()
    fake.explain_plan = AsyncMock(return_value=plan)
    calls = []

    async def params_query(sql, params):
        calls.append((sql, params))
        if sql is freshness.TIMELINE_SOURCES_SQL:
            if fail:
                raise fail
            return mapped, []
        if sql is freshness.SCHEMA_FRESHNESS_SQL:
            schemas, tables = params
            return [_schema_row(sc, t, schema_status="fresh", schema_stale_after_minutes=60,
                                schema_last_synced_at=NOW - timedelta(minutes=5))
                    for sc, t in zip(schemas, tables)], []
        return [], []

    fake.execute_query_with_params = params_query
    return fake, calls


def test_a_timeline_function_scan_reports_the_mapped_source_tables():
    """marts_timeline.events plans as one Function Scan of events_for: no Relation Name."""
    fake, calls = _timeline_db([{"Plan": {"Node Type": "Aggregate", "Plans": [_timeline_scan()]}}])
    report = asyncio.run(freshness.lookup_freshness(fake, "SELECT count(*) FROM marts_timeline.events"))
    assert report is not None and report.timeline
    assert [s.name for s in report.sources] == [
        "base_orchard_alpha.projects", "base_orchard_beta.users", "derived_hackatime.daily_activity",
    ]
    # Every program: no program named in the call or the filter.
    assert dict(calls)[freshness.TIMELINE_SOURCES_SQL] == (None, None)
    text = freshness.format_freshness(report)
    assert text.startswith("Data freshness (checked ")
    assert "- base_orchard_alpha.projects: fresh" in text
    assert "marts_timeline builds its events from these source tables" in text
    assert "ops.never_reported" not in text


def test_a_scoped_timeline_query_reports_only_tables_in_scope():
    fake, _ = _timeline_db([{"Plan": _timeline_scan()}])
    scope = ScopedAccess(role_name_for("alice@example.com"),
                         frozenset({"base_orchard_alpha", "marts_timeline"}))
    with use_scope(scope):
        report = asyncio.run(freshness.lookup_freshness(fake, "SELECT * FROM marts_timeline.events"))
        text = freshness.format_freshness(report)
    assert [s.name for s in report.sources] == ["base_orchard_alpha.projects"]
    assert "base_orchard_beta" not in text and "derived_hackatime" not in text


def test_a_scoped_timeline_query_with_nothing_in_scope_says_so_without_names():
    fake, _ = _timeline_db([{"Plan": _timeline_scan()}])
    scope = ScopedAccess(role_name_for("alice@example.com"), frozenset({"marts_timeline"}))
    with use_scope(scope):
        report = asyncio.run(freshness.lookup_freshness(fake, "SELECT * FROM marts_timeline.events"))
        text = freshness.format_freshness(report)
    assert report.sources == []
    assert text.startswith("Data freshness: the timeline read no source table")
    assert "base_" not in text and "derived_" not in text


@pytest.mark.parametrize("call, filter, programs", [
    ("marts_timeline.events_for('macondo'::text, NULL::text, NULL::timestamp with time zone)", None,
     ["macondo"]),
    ("marts_timeline.events_for(NULL::text, NULL::text, NULL::timestamp with time zone)",
     "(events_for.program = 'ysws'::text)", ["ysws"]),
    ("marts_timeline.events_for(NULL::text, NULL::text, NULL::timestamp with time zone)",
     "((events_for.program = 'a'::text) OR (events_for.program = 'b'::text))", None),
])
def test_the_timeline_sources_narrow_to_a_named_program(call, filter, programs):
    fake, calls = _timeline_db([{"Plan": _timeline_scan(call, filter)}])
    asyncio.run(freshness.lookup_freshness(fake, "SELECT 1"))
    assert dict(calls)[freshness.TIMELINE_SOURCES_SQL] == (programs, programs)


def test_a_failed_mapping_lookup_says_not_checked(caplog):
    fake, _ = _timeline_db([{"Plan": _timeline_scan()}],
                           fail=warehouse_db.psycopg.errors.UndefinedTable("no timeline_mappings"))
    report = asyncio.run(freshness.lookup_freshness(fake, "SELECT * FROM marts_timeline.events"))
    assert report.unavailable and report.sources == []
    assert freshness.format_freshness(report).startswith("Data freshness: not checked (")
    assert "Freshness lookup failed" in caplog.text


def test_a_timeline_scan_joined_to_a_table_reports_both():
    plan = [{"Plan": {"Node Type": "Hash Join", "Plans": [
        _scan("base_orchard_gamma", "users"), _timeline_scan()]}}]
    fake, _ = _timeline_db(plan, mapped=TIMELINE_MAPPED[:1])
    report = asyncio.run(freshness.lookup_freshness(fake, "SELECT 1"))
    assert [s.name for s in report.sources] == ["base_orchard_gamma.users", "base_orchard_alpha.projects"]


# The note that points a filtered view read at events_for

VIEW_CALL = "marts_timeline.events_for(NULL::text, NULL::text, NULL::timestamp with time zone)"


def test_a_view_read_filtered_by_program_gets_the_events_for_note():
    scans = freshness.timeline_scans([{"Plan": _timeline_scan(VIEW_CALL, "(events_for.program = 'x'::text)")}])
    note = freshness.timeline_filter_note(scans)
    assert note.startswith("Note: this query filtered marts_timeline.events on program.")
    assert "marts_timeline.events_for('x', NULL, NULL)" in note


def test_the_note_names_every_filtered_parameter():
    filter = ("((events_for.program = 'macondo'::text) AND (events_for.user_ref = 'u''1'::text) AND "
              "(events_for.occurred_on >= '2026-12-01'::date))")
    note = freshness.timeline_filter_note(freshness.timeline_scans([{"Plan": _timeline_scan(VIEW_CALL, filter)}]))
    assert "on program, user_ref, occurred_on" in note
    assert "events_for('macondo', 'u''1', <since timestamptz>)" in note


@pytest.mark.parametrize("call, filter", [
    # An events_for call that already filters.
    ("marts_timeline.events_for('x'::text, NULL::text, (now() - '7 days'::interval))",
     "(events_for.program = 'x'::text)"),
    # An unfiltered count.
    (VIEW_CALL, None),
    # A filter on another column, or one whose literal only mentions a column name.
    (VIEW_CALL, "(events_for.kind = 'program'::text)"),
])
def test_no_note_without_a_filter_events_for_could_apply(call, filter):
    scans = freshness.timeline_scans([{"Plan": _timeline_scan(call, filter)}])
    assert len(scans) == 1
    assert freshness.timeline_filter_note(scans) is None


def test_the_query_reply_carries_the_note_after_the_freshness_section(monkeypatch):
    plan = [{"Plan": _timeline_scan(VIEW_CALL, "(events_for.program = 'x'::text)")}]
    fake, _ = _timeline_db(plan)
    fake.execute_query = AsyncMock(return_value=warehouse_db.QueryRows([{"n": 4}], ["n"]))
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    text = asyncio.run(mcp_server.call_tool(
        "query", {"sql": "SELECT count(*) AS n FROM marts_timeline.events WHERE program = 'x'"}
    ))[0].text
    assert text.index("Data freshness") < text.index("Note: this query filtered") < text.index("Preview (")
    fake.explain_plan = AsyncMock(return_value=[{"Plan": _timeline_scan(VIEW_CALL)}])
    text = asyncio.run(mcp_server.call_tool(
        "query", {"sql": "SELECT count(*) AS n FROM marts_timeline.events"}
    ))[0].text
    assert "Data freshness" in text and "Note: this query filtered" not in text


# The reply text


def _report(*sources, checked_at=NOW):
    return freshness.FreshnessReport(list(sources), checked_at)


def test_all_fresh_is_one_line_per_table():
    text = freshness.format_freshness(_report(
        SourceFreshness("base_hcb", "donations", "fresh", NOW - timedelta(minutes=12)),
    ))
    assert text.splitlines() == [
        "Data freshness (checked 2026-12-12 20:30 UTC): the source table this query read is fresh.",
        "- base_hcb.donations: fresh, last synced 2026-12-12 20:18 UTC (12 min ago)",
    ]


def test_flagged_tables_come_first_with_a_warning():
    text = freshness.format_freshness(_report(
        SourceFreshness("base_hcb", "donations", "fresh", NOW - timedelta(hours=3)),
        SourceFreshness("base_orchard_demo", "users", "paused", NOW - timedelta(hours=2, minutes=45),
                        "Table sync status drift_paused: paused", "table"),
        SourceFreshness("base_fallout", "users", "unknown", None, "Untracked: ended"),
    ))
    lines = text.splitlines()
    assert lines[0].startswith("Data freshness (checked 2026-12-12 20:30 UTC): WARNING: 2 of 3 source "
                               "tables this query read are not known to be current (paused, unknown).")
    assert "may be out of date" in lines[0]
    assert lines[1] == ("- base_orchard_demo.users: PAUSED, last synced 2026-12-12 17:45 UTC "
                        "(2.8 hours ago). Table sync status drift_paused: paused.")
    assert lines[2] == "- base_fallout.users: UNKNOWN, last sync time unknown. Untracked: ended."
    assert lines[3].startswith("- base_hcb.donations: fresh")
    assert "marts_ops.mirror_freshness" in lines[-1]


def test_models_say_built_and_explain_derived_tables():
    text = freshness.format_freshness(_report(
        SourceFreshness("derived_hcb", "codes", "stale", NOW - timedelta(days=3), "Not rebuilt", "model"),
        SourceFreshness("derived_x", "never", "never_synced", None, None, "model"),
    ))
    assert "- derived_hcb.codes: STALE, last built 2026-12-09 20:30 UTC (3.0 days ago). Not rebuilt." in text
    assert "- derived_x.never: NEVER_SYNCED, never synced." in text
    assert "derived_* tables are what the marts_* views read" in text


def test_long_lists_count_the_fresh_tables_they_leave_out():
    fresh = [SourceFreshness("base_s", f"t{i:02}", "fresh", NOW - timedelta(minutes=i)) for i in range(20)]
    stale = [SourceFreshness("base_s", f"z{i:02}", "stale", NOW - timedelta(days=1)) for i in range(15)]
    text = freshness.format_freshness(_report(*fresh, *stale))
    listed = [line for line in text.splitlines() if line.startswith("- base_s.")]
    # Every flagged table is listed, even past the cap; fresh ones are counted.
    assert len(listed) == 15 and all(": STALE" in line for line in listed)
    assert "- and 20 more fresh tables, the oldest last synced 2026-12-12 20:11 UTC (19 min ago)." in text

    text = freshness.format_freshness(_report(*fresh))
    listed = [line for line in text.splitlines() if line.startswith("- base_s.")]
    assert len(listed) == freshness.MAX_LISTED_SOURCES
    assert listed[0].startswith("- base_s.t19")  # oldest first
    assert f"- and {20 - freshness.MAX_LISTED_SOURCES} more fresh tables" in text


def test_unavailable_and_empty_reports():
    text = freshness.format_freshness(freshness.FreshnessReport([], None, unavailable="it timed out"))
    assert text.startswith("Data freshness: not checked (it timed out).")
    assert "marts_ops.mirror_freshness" in text
    assert freshness.format_freshness(_report()) == ""


@pytest.mark.parametrize("age, text", [
    (timedelta(seconds=30), "0 min ago"),
    (timedelta(minutes=89), "89 min ago"),
    (timedelta(hours=2), "2.0 hours ago"),
    (timedelta(hours=47), "47.0 hours ago"),
    (timedelta(days=11), "11.0 days ago"),
    (timedelta(minutes=-3), "0 min ago"),
])
def test_format_age(age, text):
    assert freshness.format_age(age) == text


# db helpers


@pytest.mark.parametrize("sql, word", [
    ("SELECT 1", "SELECT"),
    ("  -- note\n/* c */ ((select 1))", "SELECT"),
    ("with x as (select 1) select * from x", "WITH"),
    ("TABLE base_hcb.donations", "TABLE"),
    ("VALUES (1)", "VALUES"),
    ("explain select 1", "EXPLAIN"),
    ("SHOW work_mem", "SHOW"),
    ("-- only a comment", None),
])
def test_leading_statement_keyword(sql, word):
    assert warehouse_db.leading_statement_keyword(sql) == word


def _database_with_plan(plan_cell):
    database = warehouse_db.Database()
    database._run = AsyncMock(return_value=warehouse_db.QueryRows([{"QUERY PLAN": plan_cell}], ["QUERY PLAN"]))
    return database


def test_explain_plan_runs_explain_without_analyze():
    database = _database_with_plan('[{"Plan": {"Node Type": "Result"}}]')
    plan = asyncio.run(database.explain_plan("SELECT 1 -- trailing", user_info=("Test", "Caller")))
    assert plan == [{"Plan": {"Node Type": "Result"}}]
    sent, params, max_rows = database._run.await_args.args
    assert sent.startswith("/* ") and "EXPLAIN (VERBOSE, FORMAT JSON) SELECT 1 -- trailing" in sent
    assert "ANALYZE" not in sent and params is None and max_rows == 1


def test_explain_plan_accepts_an_already_parsed_plan():
    database = _database_with_plan([{"Plan": {"Node Type": "Result"}}])
    assert asyncio.run(database.explain_plan("SELECT 1")) == [{"Plan": {"Node Type": "Result"}}]


@pytest.mark.parametrize("sql", ["EXPLAIN SELECT 1", "SHOW work_mem"])
def test_explain_plan_skips_explain_and_show(sql):
    database = _database_with_plan("[]")
    assert asyncio.run(database.explain_plan(sql)) is None
    database._run.assert_not_awaited()


def test_explain_plan_validates_like_execute_query():
    database = _database_with_plan("[]")
    with pytest.raises(warehouse_db.SQLValidationError):
        asyncio.run(database.explain_plan("DELETE FROM t"))
    database._run.assert_not_awaited()


# Through the query tool


@pytest.fixture(autouse=True)
def fresh_cache(monkeypatch):
    cache = cache_module.QueryCache()
    monkeypatch.setattr(mcp_server, "get_cache", lambda: cache)
    return cache


def _fake_db():
    fake = MagicMock()
    fake.execute_query = AsyncMock(return_value=warehouse_db.QueryRows([{"n": 4}], ["n"]))
    return fake


def _query(monkeypatch, fake, lookup):
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    monkeypatch.setattr(freshness, "lookup_freshness", lookup)
    return asyncio.run(mcp_server.call_tool(
        "query", {"sql": "SELECT count(*) AS n FROM base_orchard_demo.users"}
    ))[0].text


def test_a_successful_query_reports_a_paused_table_before_the_preview(monkeypatch):
    async def lookup(db, sql, user_info=None):
        assert sql == "SELECT count(*) AS n FROM base_orchard_demo.users"
        return _report(SourceFreshness("base_orchard_demo", "users", "paused",
                                       NOW - timedelta(hours=3), "Table sync status drift_paused", "table"))

    text = _query(monkeypatch, _fake_db(), lookup)
    assert text.startswith("Query ID: ")
    assert "Total rows: 1\n" in text
    assert "WARNING: 1 of 1 source table this query read is not known to be current (paused)" in text
    assert "- base_orchard_demo.users: PAUSED" in text
    assert text.index("Data freshness") < text.index("Preview (1 of 1 rows)")


def test_a_failed_lookup_never_fails_the_query(monkeypatch, caplog):
    async def lookup(db, sql, user_info=None):
        raise warehouse_db.psycopg.errors.UndefinedTable("marts_ops.mirror_freshness does not exist")

    text = _query(monkeypatch, _fake_db(), lookup)
    assert "Preview (1 of 1 rows)" in text
    assert "Data freshness: not checked (the freshness lookup failed)." in text
    assert "Freshness lookup failed" in caplog.text


def test_a_slow_lookup_is_cut_off(monkeypatch):
    monkeypatch.setattr(freshness, "LOOKUP_SECONDS", 0.1)
    monkeypatch.setattr(freshness, "MIN_LOOKUP_SECONDS", 0.05)

    async def lookup(db, sql, user_info=None):
        await asyncio.sleep(5)

    text = _query(monkeypatch, _fake_db(), lookup)
    assert "Data freshness: not checked (the freshness lookup failed)." in text


def test_no_time_left_skips_the_lookup(monkeypatch):
    monkeypatch.setattr(mcp_server, "query_time_left", lambda: 0.5)
    lookup = AsyncMock()
    text = _query(monkeypatch, _fake_db(), lookup)
    lookup.assert_not_awaited()
    assert "Data freshness: not checked (the query used up this call's time)." in text


def test_a_query_that_reads_no_tables_has_no_section(monkeypatch):
    text = _query(monkeypatch, _fake_db(), AsyncMock(return_value=None))
    assert "Data freshness" not in text


def test_query_description_and_instructions_announce_the_section():
    tools = {tool.name: tool for tool in asyncio.run(mcp_server.list_tools())}
    assert "'Data freshness' section" in tools["query"].description
    assert "'Data freshness' section" in mcp_server.mcp.create_initialization_options().instructions
