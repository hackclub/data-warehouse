"""query_hints: hints for dlt-era Airtable shapes and unknown columns, and the query tool's reply.

The catalog lookups use a stand-in database here; test_db.py and test_scoped_db.py
run them on a real Postgres.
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

import cache as cache_module  # noqa: E402
import db as warehouse_db  # noqa: E402
import query_hints  # noqa: E402
import server as mcp_server  # noqa: E402
from scoped import ScopedAccess, role_name_for, use_scope  # noqa: E402

BASE = "base_airtable_demo_base"


def _columns(schema, table, *cols):
    return [{"schema_name": schema, "table_name": table, "column_name": name, "data_type": kind}
            for name, kind in cols]


PROJECTS = _columns(
    BASE, "projects",
    ("record_id", "text"), ("name", "text"), ("authors", "jsonb"),
    ("reviewer_emails", "text"), ("tags", "text[]"), ("_synced_at", "timestamp with time zone"),
)
EVENTS = _columns(
    "marts_unified", "events",
    *[(name, "text") for name in (
        "event_id", "occurred_on", "user_email", "program", "kind", "amount_usd",
    )],
)


def _db(rows):
    fake = MagicMock()
    calls = []

    async def params_query(sql, params):
        calls.append((sql, params))
        schemas, tables = params[0], params[1]
        wanted = set(zip(schemas, tables))
        return [r for r in rows if (r["schema_name"], r["table_name"]) in wanted], []

    fake.execute_query_with_params = params_query
    fake.calls = calls
    return fake


def _hint(fake, sql, state, message):
    return asyncio.run(query_hints.error_hint(fake, sql, state, message))


# (a) dlt child tables


def test_a_jsonb_link_field_gets_jsonb_functions():
    fake = _db(PROJECTS)
    hint = _hint(fake, f"SELECT * FROM {BASE}.projects__authors", "42P01",
                 f'relation "{BASE}.projects__authors" does not exist')
    assert hint == (
        "Hint: Since 2026-12-11 base_airtable_* tables come from the native Airtable sync: link, "
        f"lookup and multi-select fields are JSON lists on {BASE}.projects "
        "(jsonb_array_elements_text(authors), first value authors->>0)."
    )


def test_a_text_lookup_field_holding_json_is_cast_to_jsonb():
    hint = _hint(_db(PROJECTS), "SELECT 1", "42P01",
                 f'relation "{BASE}.projects__reviewer_emails" does not exist')
    assert "(jsonb_array_elements_text(reviewer_emails::jsonb), first value (reviewer_emails::jsonb)->>0)" in hint


def test_an_array_field_uses_unnest():
    hint = _hint(_db(PROJECTS), "SELECT 1", "42P01", f'relation "{BASE}.projects__tags" does not exist')
    assert "(unnest(tags), first value tags[1])" in hint


def test_a_field_that_is_not_a_column_is_not_named():
    hint = _hint(_db(PROJECTS), "SELECT 1", "42P01",
                 f'relation "{BASE}.projects__screenshot" does not exist')
    assert "screenshot" not in hint
    assert f"JSON lists on {BASE}.projects (jsonb_array_elements_text(<column>)" in hint
    assert f"list_columns(schema_name='{BASE}', table_name='projects')" in hint


@pytest.mark.parametrize("message", [
    'relation "base_hcb.projects__authors" does not exist',      # not an Airtable base
    f'relation "{BASE}.projects" does not exist',                 # no __
    'relation "projects__authors" does not exist',                # unqualified
    "something else entirely",
])
def test_other_missing_tables_get_no_airtable_hint(message):
    assert _hint(_db(PROJECTS), "SELECT 1", "42P01", message) is None


def test_a_scoped_caller_gets_no_missing_table_hint():
    """Their missing-or-forbidden reply stays the same for every table."""
    fake = _db(PROJECTS)
    scope = ScopedAccess(role_name_for("alice@example.com"), frozenset({BASE}))
    with use_scope(scope):
        assert _hint(fake, "SELECT 1", "42P01", f'relation "{BASE}.projects__authors" does not exist') is None
    assert fake.calls == []


# (b) dlt bookkeeping columns


@pytest.mark.parametrize("column", ["_dlt_id", "_dlt_load_id", "_dlt_parent_id"])
def test_dlt_columns_on_an_airtable_table(column):
    fake = _db(PROJECTS)
    hint = _hint(fake, f"SELECT p.{column} FROM {BASE}.projects p", "42703",
                 f"column p.{column} does not exist")
    assert hint == "Hint: No dlt columns here since 2026-12-11: join on record_id; freshness is max(_synced_at)"
    assert fake.calls == []


# (c) other unknown columns


def test_an_unknown_column_lists_the_tables_columns_closest_first():
    fake = _db(EVENTS)
    hint = _hint(fake, "SELECT occurred_at FROM marts_unified.events WHERE program = 'x'", "42703",
                 'column "occurred_at" does not exist')
    assert hint.startswith("Hint: marts_unified.events has no column 'occurred_at'. "
                           "Its columns (closest first): occurred_on, ")
    for name in ("event_id", "user_email", "amount_usd"):
        assert name in hint


def test_a_wide_table_lists_twenty_columns_and_counts_the_rest():
    wide = _columns("marts_x", "wide", *[(f"col_{i:02d}", "text") for i in range(30)])
    hint = _hint(_db(wide), "SELECT total_spend FROM marts_x.wide", "42703",
                 'column "total_spend" does not exist')
    assert hint.count("col_") == 20
    assert "and 10 more (list_columns(schema_name='marts_x', table_name='wide', search='...'))." in hint


def test_no_column_list_when_the_query_reads_more_than_one_table():
    rows = EVENTS + _columns("marts_x", "people", ("id", "text"))
    hint = _hint(_db(rows), "SELECT event_at FROM marts_unified.events e JOIN marts_x.people p ON true",
                 "42703", 'column "event_at" does not exist')
    assert hint is None


def test_many_alias_columns_before_the_table_still_find_it():
    columns = ", ".join(f"e.c{i}" for i in range(40))
    hint = _hint(_db(EVENTS), f"SELECT {columns}, e.occurred_at FROM marts_unified.events e", "42703",
                 "column e.occurred_at does not exist")
    assert hint.startswith("Hint: marts_unified.events has no column 'occurred_at'.")


def test_aliases_and_functions_are_not_relations():
    assert query_hints.relations_in_sql(
        'SELECT e.x, s."T".c FROM base_airtable_a."Projects__links" e JOIN marts_x.f(1) z ON true'
    ) == [("e", "x"), ("s", "T"), ("base_airtable_a", "Projects__links")]


def test_a_scoped_caller_on_an_out_of_scope_relation_gets_no_column_list():
    fake = _db(EVENTS)
    scope = ScopedAccess(role_name_for("alice@example.com"), frozenset({BASE}))
    with use_scope(scope):
        hint = _hint(fake, "SELECT occurred_at FROM marts_unified.events", "42703",
                     'column "occurred_at" does not exist')
    assert hint is None
    assert fake.calls == []


def test_a_scoped_caller_on_their_own_table_gets_their_role_checked():
    fake = _db(PROJECTS)
    scope = ScopedAccess(role_name_for("alice@example.com"), frozenset({BASE}))
    with use_scope(scope):
        hint = _hint(fake, f"SELECT nme FROM {BASE}.projects", "42703", 'column "nme" does not exist')
    assert "Its columns (closest first): name, " in hint
    # The catalog lookup checks the caller's role's privileges, not the login's.
    (_, params), = fake.calls
    assert params[2] == params[3] == scope.role_name


def test_the_missing_column_name_is_read_from_both_message_shapes():
    assert query_hints.missing_column('column "occurred_at" does not exist') == "occurred_at"
    assert query_hints.missing_column("column e.event_at does not exist") == "event_at"


# Through the query tool


@pytest.fixture(autouse=True)
def fresh_cache(monkeypatch):
    cache = cache_module.QueryCache()
    monkeypatch.setattr(mcp_server, "get_cache", lambda: cache)
    return cache


def _pg_error(cls, message):
    # Made in Python, a psycopg error has no server diagnostics; the tool then
    # reads the message from str(error), as for the server's own.
    return cls(message)


def _query(monkeypatch, fake, sql):
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    return asyncio.run(mcp_server.call_tool("query", {"sql": sql}))[0].text


def test_the_reply_adds_the_hint_and_keeps_the_error(monkeypatch):
    fake = _db(EVENTS)
    error = _pg_error(warehouse_db.psycopg.errors.UndefinedColumn, 'column "occurred_at" does not exist')
    fake.execute_query = AsyncMock(side_effect=error)
    text = _query(monkeypatch, fake, "SELECT occurred_at FROM marts_unified.events")
    assert text.startswith('Database error: column "occurred_at" does not exist\n')
    assert "Hint: marts_unified.events has no column 'occurred_at'" in text


def test_the_reply_for_a_dlt_child_table_keeps_the_catalog_help(monkeypatch):
    fake = _db(PROJECTS)
    error = _pg_error(warehouse_db.psycopg.errors.UndefinedTable,
                      f'relation "{BASE}.projects__authors" does not exist')
    fake.execute_query = AsyncMock(side_effect=error)
    text = _query(monkeypatch, fake, f"SELECT * FROM {BASE}.projects__authors")
    assert "jsonb_array_elements_text(authors)" in text
    assert text.rstrip().endswith(mcp_server.MISSING_OBJECT_HELP)


def test_a_failed_hint_lookup_leaves_the_error_as_it_was(monkeypatch, caplog):
    fake = MagicMock()
    fake.execute_query_with_params = AsyncMock(side_effect=RuntimeError("catalog down"))
    error = _pg_error(warehouse_db.psycopg.errors.UndefinedColumn, 'column "occurred_at" does not exist')
    fake.execute_query = AsyncMock(side_effect=error)
    text = _query(monkeypatch, fake, "SELECT occurred_at FROM marts_unified.events")
    assert text == 'Database error: column "occurred_at" does not exist'
    assert "Query error hint lookup failed" in caplog.text


def test_other_errors_do_no_lookup(monkeypatch):
    fake = MagicMock()
    fake.execute_query_with_params = AsyncMock()
    error = _pg_error(warehouse_db.psycopg.errors.DivisionByZero, "division by zero")
    fake.execute_query = AsyncMock(side_effect=error)
    text = _query(monkeypatch, fake, "SELECT 1/0 FROM marts_unified.events")
    assert text == "Database error: division by zero"
    fake.execute_query_with_params.assert_not_awaited()
