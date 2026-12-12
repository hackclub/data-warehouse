"""The query, get_rows and grep_rows tools: truncation, long cells, errors, time limits, audit.

These use a stand-in database; test_db.py runs the same paths on a real Postgres.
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

from psycopg import errors  # noqa: E402
from psycopg_pool import PoolTimeout  # noqa: E402

import cache as cache_module  # noqa: E402
import db as warehouse_db  # noqa: E402
import results  # noqa: E402
import server as mcp_server  # noqa: E402


@pytest.fixture(autouse=True)
def fresh_cache(monkeypatch):
    cache = cache_module.QueryCache()
    monkeypatch.setattr(mcp_server, "get_cache", lambda: cache)
    return cache


def _db(result=None, side_effect=None):
    fake = MagicMock()
    fake.execute_query = AsyncMock(return_value=result, side_effect=side_effect)
    # No plan, so no freshness section (test_freshness_report.py covers it).
    fake.explain_plan = AsyncMock(return_value=None)
    return fake


def _call(monkeypatch, tool, arguments, fake=None):
    if fake is not None:
        monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    return asyncio.run(mcp_server.call_tool(tool, arguments))[0].text


def _rows(n, **extra):
    return [{"id": i, **extra} for i in range(n)]


def _query_id(text):
    return text.splitlines()[0].removeprefix("Query ID: ")


# Truncation


def test_a_truncated_result_says_so_and_how_to_get_the_rest(monkeypatch):
    fake = _db(warehouse_db.QueryRows(_rows(10000), ["id"], truncated=True))
    text = _call(monkeypatch, "query", {"sql": "SELECT id FROM t"}, fake)
    assert "Total rows: more than 10000 (TRUNCATED" in text
    assert "WARNING: results truncated" in text
    assert "LIMIT/OFFSET" in text and "keyset" in text and "GROUP BY" in text
    assert "Total rows: 10000\n" not in text


def test_exactly_the_limit_is_not_called_truncated(monkeypatch):
    fake = _db(warehouse_db.QueryRows(_rows(10000), ["id"], truncated=False))
    text = _call(monkeypatch, "query", {"sql": "SELECT id FROM t"}, fake)
    assert "Total rows: 10000\n" in text
    assert "TRUNCATED" not in text and "WARNING" not in text


def test_a_plain_tuple_result_still_works(monkeypatch):
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(([{"n": 1}], ["n"])))
    assert "Total rows: 1\n" in text and "WARNING" not in text


def test_get_rows_warns_at_the_end_of_a_truncated_result(monkeypatch, fresh_cache):
    fake = _db(warehouse_db.QueryRows(_rows(100), ["id"], truncated=True))
    qid = _query_id(_call(monkeypatch, "query", {"sql": "SELECT id FROM t"}, fake))
    middle = _call(monkeypatch, "get_rows", {"query_id": qid, "offset": 0, "limit": 10})
    assert "(truncated result)" in middle and "WARNING" not in middle
    assert "Use offset=10 to continue" in middle
    end = _call(monkeypatch, "get_rows", {"query_id": qid, "offset": 90, "limit": 50})
    assert "Rows 91-100 of 100 (truncated result)" in end
    assert "WARNING: results truncated" in end


def test_grep_rows_says_it_searched_a_truncated_result(monkeypatch):
    fake = _db(warehouse_db.QueryRows(_rows(20), ["id"], truncated=True))
    qid = _query_id(_call(monkeypatch, "query", {"sql": "SELECT id FROM t"}, fake))
    text = _call(monkeypatch, "grep_rows", {"query_id": qid, "pattern": "^1"})
    assert "in the first 20 rows (truncated result)" in text


# Long cells


LONG = "x" * 250 + "END"


def test_preview_cuts_long_cells_and_says_how_to_read_them(monkeypatch):
    fake = _db(([{"id": 1, "body": LONG}], ["id", "body"]))
    text = _call(monkeypatch, "query", {"sql": "SELECT id, body FROM t"}, fake)
    assert "x" * 100 + "... [+153 chars]" in text
    assert "END" not in text
    assert "1 cell was cut to 100 characters" in text
    assert "columns=['<column>']" in text and "max_cell_chars=0" in text
    assert "format='json'" in text


def test_max_cell_chars_zero_shows_full_values(monkeypatch):
    fake = _db(([{"id": 1, "body": LONG}], ["id", "body"]))
    text = _call(monkeypatch, "query", {"sql": "SELECT 1", "max_cell_chars": 0}, fake)
    assert LONG in text and "cut" not in text


def test_max_cell_chars_sets_the_width(monkeypatch):
    fake = _db(([{"body": LONG}], ["body"]))
    text = _call(monkeypatch, "query", {"sql": "SELECT 1", "max_cell_chars": 10}, fake)
    assert "xxxxxxxxxx... [+243 chars]" in text


def test_get_rows_reads_one_full_cell_by_column(monkeypatch):
    rows = [{"id": i, "body": f"{i}:" + LONG, "other": "o"} for i in range(5)]
    fake = _db((rows, ["id", "body", "other"]))
    qid = _query_id(_call(monkeypatch, "query", {"sql": "SELECT 1"}, fake))
    text = _call(monkeypatch, "get_rows", {
        "query_id": qid, "offset": 3, "limit": 1, "columns": ["body"],
    })
    assert "3:" + LONG in text
    assert "other" not in text and "Rows 4-4 of 5" in text


def test_get_rows_refuses_unknown_columns(monkeypatch):
    fake = _db(([{"id": 1}], ["id"]))
    qid = _query_id(_call(monkeypatch, "query", {"sql": "SELECT 1"}, fake))
    text = _call(monkeypatch, "get_rows", {"query_id": qid, "columns": ["nope"]})
    assert text.startswith("Invalid argument: unknown column(s) nope; this result has: id")


def test_json_format_keeps_values_exact(monkeypatch):
    value = 'line one\nline "two" | pipe'
    fake = _db(([{"id": 1, "note": value, "meta": {"a": [1, 2]}, "gone": None}],
                ["id", "note", "meta", "gone"]))
    text = _call(monkeypatch, "query", {"sql": "SELECT 1", "format": "json"}, fake)
    line = next(ln for ln in text.splitlines() if ln.startswith("{"))
    assert json.loads(line) == {"id": 1, "note": value, "meta": {"a": [1, 2]}, "gone": None}


def test_unknown_format_is_refused(monkeypatch):
    text = _call(monkeypatch, "query", {"sql": "SELECT 1", "format": "csv"}, _db(([], [])))
    assert text == "Invalid argument: format must be one of: table, json"


@pytest.mark.parametrize("arguments, message", [
    ({"sql": "SELECT 1", "max_cell_chars": -1}, "max_cell_chars must be a non-negative integer"),
    ({"sql": "SELECT 1", "preview_rows": "10"}, "preview_rows must be a non-negative integer"),
    ({"sql": ""}, "sql must be a non-empty string"),
    ({}, "sql must be a non-empty string"),
])
def test_bad_query_arguments_are_explained(monkeypatch, arguments, message):
    assert _call(monkeypatch, "query", arguments, _db(([], []))) == f"Invalid argument: {message}"


def test_replies_stay_under_the_size_limit(monkeypatch):
    rows = [{"id": i, "body": "y" * 5000} for i in range(100)]
    fake = _db((rows, ["id", "body"]))
    qid = _query_id(_call(monkeypatch, "query", {"sql": "SELECT 1"}, fake))
    text = _call(monkeypatch, "get_rows", {"query_id": qid, "limit": 100})
    assert len(text) < results.MAX_RESPONSE_CHARS + 2000
    assert "Reply size limit" in text
    shown = text.splitlines()[0]
    assert shown.startswith("Rows 1-19 of 100")
    assert "Use offset=19 to continue" in text


def test_one_huge_cell_is_capped_at_the_reply_limit(monkeypatch):
    fake = _db(([{"body": "z" * 300_000}], ["body"]))
    text = _call(monkeypatch, "query", {"sql": "SELECT 1", "max_cell_chars": 0}, fake)
    assert len(text) < results.MAX_RESPONSE_CHARS + 3000
    assert "chars]" in text


def test_table_padding_does_not_grow_with_one_long_value():
    rows = [{"a": "short", "b": 1}, {"a": "w" * 5000, "b": 2}]
    rendered = results.render_rows(rows, ["a", "b"], max_cell_chars=0)
    first_row = rendered.text.splitlines()[2]
    assert len(first_row) <= results.TABLE_PAD_LIMIT + 10


# Errors


def test_old_schema_name_gets_a_rename_hint(monkeypatch):
    error = errors.UndefinedTable('relation "loops.audience" does not exist')
    text = _call(monkeypatch, "query", {"sql": "SELECT * FROM loops.audience"},
                 _db(side_effect=error))
    assert text.startswith('Database error: relation "loops.audience" does not exist')
    assert 'Schema "loops" was renamed to "base_loops"' in text
    assert "use base_loops.audience" in text


def test_other_missing_tables_point_to_the_catalog_tools(monkeypatch):
    error = errors.UndefinedTable('relation "base_loops.audiance" does not exist')
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(side_effect=error))
    assert "search_catalog(search='...')" in text


def test_round_double_precision_gets_the_numeric_cast_hint(monkeypatch):
    error = errors.UndefinedFunction("function round(double precision, integer) does not exist")
    text = _call(monkeypatch, "query", {"sql": "SELECT round(1.5::float8, 2)"},
                 _db(side_effect=error))
    assert "round(x::numeric, 2)" in text


def test_statement_timeout_reply_is_actionable(monkeypatch):
    error = errors.QueryCanceled("canceling statement due to statement timeout")
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(side_effect=error))
    assert text.startswith("Query timed out")
    assert "will time out again" in text and "LIMIT" in text


def test_lock_timeout_reply_says_to_retry(monkeypatch):
    error = errors.LockNotAvailable("canceling statement due to lock timeout")
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(side_effect=error))
    assert "waiting 10 seconds for a table lock" in text
    assert "Retry in a minute or two" in text
    assert "canceling statement due to lock timeout" in text


def test_a_cancel_from_another_session_is_not_called_a_timeout(monkeypatch):
    error = errors.QueryCanceled("canceling statement due to user request")
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(side_effect=error))
    assert "safe to run it again" in text and "timed out" not in text


def test_busy_pool_reply_says_to_retry(monkeypatch):
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"},
                 _db(side_effect=PoolTimeout("couldn't get a connection after 10.00 sec")))
    assert text == mcp_server.POOL_TIMEOUT_HELP


def test_query_timeout_from_the_database_layer(monkeypatch):
    error = warehouse_db.QueryTimeout("the warehouse did not answer within the query's time budget")
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(side_effect=error))
    assert text.startswith("The request ran out of time")
    assert "did not answer" in text


def test_the_tool_backstop_ends_a_hung_call(monkeypatch):
    async def hang(*args, **kwargs):
        await asyncio.sleep(30)

    monkeypatch.setattr(mcp_server, "TOOL_TIMEOUT_SECONDS", 0.2)
    fake = MagicMock()
    fake.execute_query = hang
    text = _call(monkeypatch, "query", {"sql": "SELECT 1"}, fake)
    assert text.startswith("The request ran out of time")


def test_the_query_deadline_is_set_inside_the_tool_budget(monkeypatch):
    seen = {}

    async def record(*args, **kwargs):
        loop = asyncio.get_running_loop()
        seen["left"] = warehouse_db._query_deadline.get() - loop.time()
        return [], []

    fake = MagicMock()
    fake.execute_query = record
    _call(monkeypatch, "query", {"sql": "SELECT 1"}, fake)
    budget = mcp_server.TOOL_TIMEOUT_SECONDS - mcp_server.QUERY_DEADLINE_MARGIN_SECONDS
    assert budget - 1 < seen["left"] <= budget
    # The whole call, final audit included, ends before the client's 60 seconds.
    assert mcp_server.TOOL_TIMEOUT_SECONDS + mcp_server.AUDIT_FINALIZE_SECONDS < 60
    assert warehouse_db.STATEMENT_TIMEOUT_SECONDS < budget


# Audit


class _Store:
    def __init__(self, delay=0.0):
        self.records = []
        self.delay = delay

    async def audit(self, record):
        if self.delay and record["event"] == "mcp_tool_call":
            await asyncio.sleep(self.delay)
        self.records.append(record)

    async def session_user_by_hash(self, *args):
        return {"subject": "s"}


def _with_auth(store):
    auth = MagicMock()
    auth.store = store
    auth.origin = "https://warehouse.example"
    return (
        mcp_server._current_auth.set(auth),
        mcp_server._current_session_hash.set("hash"),
    )


def _reset(tokens):
    auth_token, session_token = tokens
    mcp_server._current_session_hash.reset(session_token)
    mcp_server._current_auth.reset(auth_token)


@pytest.mark.parametrize("side_effect, outcome", [
    (errors.QueryCanceled("canceling statement due to statement timeout"), "timeout"),
    (errors.LockNotAvailable("canceling statement due to lock timeout"), "lock_timeout"),
    (PoolTimeout("couldn't get a connection"), "pool_timeout"),
    (warehouse_db.QueryTimeout("no answer"), "timeout"),
    (errors.UndefinedTable('relation "loops.audience" does not exist'), "db_error"),
])
def test_every_failure_completes_its_audit_record(monkeypatch, side_effect, outcome):
    store = _Store()
    tokens = _with_auth(store)
    try:
        _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(side_effect=side_effect))
    finally:
        _reset(tokens)
    started, finished = store.records
    assert started["event"] == "mcp_tool_started"
    assert finished["event"] == "mcp_tool_call"
    assert finished["request_id"] == started["request_id"]
    assert finished["outcome"] == outcome
    assert finished["error"]


def test_a_cancelled_call_still_writes_its_final_audit_record(monkeypatch):
    """A client or proxy that gives up cancels the call; the audit write is shielded."""
    store = _Store(delay=0.2)
    started_query = asyncio.Event()

    async def hang(*args, **kwargs):
        started_query.set()
        await asyncio.sleep(30)

    fake = MagicMock()
    fake.execute_query = hang
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)

    async def run():
        tokens = _with_auth(store)
        try:
            task = asyncio.create_task(mcp_server.call_tool("query", {"sql": "SELECT 1"}))
            await started_query.wait()
            task.cancel()
            # Cancel again while the audit write is in progress, as anyio does.
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            _reset(tokens)

    asyncio.run(run())
    assert [r["event"] for r in store.records] == ["mcp_tool_started", "mcp_tool_call"]
    assert store.records[1]["outcome"] == "cancelled"


def test_an_anyio_cancelled_call_still_writes_its_final_audit_record(monkeypatch):
    """The MCP server runs handlers in anyio task groups and cancels through scopes."""
    import anyio

    store = _Store(delay=0.2)

    async def hang(*args, **kwargs):
        await asyncio.sleep(30)

    fake = MagicMock()
    fake.execute_query = hang
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)

    async def run():
        tokens = _with_auth(store)
        try:
            with anyio.move_on_after(0.1):
                await mcp_server.call_tool("query", {"sql": "SELECT 1"})
        finally:
            _reset(tokens)

    anyio.run(run)
    assert [r["event"] for r in store.records] == ["mcp_tool_started", "mcp_tool_call"]
    assert store.records[1]["outcome"] == "cancelled"


def test_a_stuck_audit_write_is_bounded(monkeypatch):
    store = _Store(delay=5)
    monkeypatch.setattr(mcp_server, "AUDIT_FINALIZE_SECONDS", 0.2)
    tokens = _with_auth(store)
    try:
        with pytest.raises(RuntimeError, match="audit is temporarily unavailable"):
            _call(monkeypatch, "query", {"sql": "SELECT 1"}, _db(([], [])))
    finally:
        _reset(tokens)


# Instructions


def test_instructions_and_query_description_state_the_dialect():
    options = mcp_server.mcp.create_initialization_options()
    tools = {tool.name: tool for tool in asyncio.run(mcp_server.list_tools())}
    for text in (options.instructions, tools["query"].description):
        assert "PostgreSQL 17" in text
        assert "round(x::numeric, 2)" in text
        assert '"createdAt"' in text
        assert "max_cell_chars" in text
    props = tools["query"].inputSchema["properties"]
    assert props["format"]["enum"] == ["table", "json"]
    assert props["max_cell_chars"]["default"] == results.DEFAULT_PREVIEW_CELL_CHARS
    assert "columns" in tools["get_rows"].inputSchema["properties"]
