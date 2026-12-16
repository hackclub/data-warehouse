"""Scoped callers through server.call_tool, with a stand-in database.

test_scoped_db.py runs the same paths on a real Postgres with the real roles.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

from psycopg import errors  # noqa: E402

import cache as cache_module  # noqa: E402
import server as mcp_server  # noqa: E402
from scoped import (  # noqa: E402
    DENIED_NO_ROLE,
    DENIED_NOT_CONFIGURED,
    DENIED_STALE,
    SCOPED_NOT_FOUND,
    ScopedAccess,
    ScopedAccessDenied,
    ScopedNotPermitted,
    current_scope,
    role_name_for,
)

ALICE = "alice@example.com"
SCOPE = ScopedAccess(
    role_name_for(ALICE),
    frozenset({"base_orchard_alpha", "base_airtable_unified_ysws_projects_db", "marts_timeline"}),
)


def identity(subject="alice", email=ALICE, level="scoped", epoch=1):
    return {
        "subject": subject, "email": email, "first_name": "Alice", "last_name": "Example",
        "access_level": level, "access_epoch": epoch, "effective_access_level": level,
    }


@pytest.fixture(autouse=True)
def fresh_cache(monkeypatch):
    cache = cache_module.QueryCache()
    monkeypatch.setattr(mcp_server, "get_cache", lambda: cache)
    return cache


def fake_db(scope=SCOPE, denied=None):
    fake = MagicMock()
    seen = {}

    async def execute_query(sql, **kwargs):
        seen["scope"] = current_scope()
        return [{"n": 1}], ["n"]

    fake.execute_query = AsyncMock(side_effect=execute_query)
    fake.explain_plan = AsyncMock(return_value=None)
    fake.orphan_orchard_schemas = AsyncMock(return_value={})
    fake.resolve_scope = AsyncMock(side_effect=denied, return_value=scope)
    fake.seen = seen
    return fake


def call(monkeypatch, tool, arguments, who, fake):
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    token = mcp_server._current_identity.set(who)
    try:
        return asyncio.run(mcp_server.call_tool(tool, arguments))[0].text
    finally:
        mcp_server._current_identity.reset(token)


def audit_records(caplog):
    return [
        json.loads(r.getMessage()[len("mcp_audit "):])
        for r in caplog.records if r.getMessage().startswith("mcp_audit ")
    ]


def test_scoped_callers_run_under_their_scope_and_full_callers_under_none(monkeypatch, caplog):
    fake = fake_db()
    with caplog.at_level(logging.INFO, logger=mcp_server.logger.name):
        text = call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(), fake)
    assert "Query ID:" in text
    fake.resolve_scope.assert_awaited_once_with(ALICE)
    assert fake.seen["scope"] == SCOPE
    record = audit_records(caplog)[-1]
    assert record["access_level"] == "scoped"
    assert record["scoped_role"] == SCOPE.role_name
    assert ALICE not in record["scoped_role"]

    full = fake_db()
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=mcp_server.logger.name):
        call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(level="full"), full)
    full.resolve_scope.assert_not_awaited()
    assert full.seen["scope"] is None
    record = audit_records(caplog)[-1]
    assert record["access_level"] == "full"
    assert "scoped_role" not in record


@pytest.mark.parametrize("reason", [DENIED_NOT_CONFIGURED, DENIED_STALE, DENIED_NO_ROLE])
@pytest.mark.parametrize("tool,arguments", [
    ("query", {"sql": "SELECT 1"}),
    ("list_schemas", {}),
    ("list_tables", {"schema_name": "base_orchard_alpha"}),
    ("search_catalog", {"search": "email"}),
    ("describe_schema", {"schema_name": "base_orchard_alpha"}),
    ("list_columns", {"schema_name": "base_orchard_alpha", "table_name": "t"}),
    ("get_rows", {"query_id": "abc"}),
])
def test_a_denied_scoped_caller_reaches_no_tool(monkeypatch, caplog, reason, tool, arguments):
    fake = fake_db(denied=ScopedAccessDenied(reason))
    with caplog.at_level(logging.INFO, logger=mcp_server.logger.name):
        text = call(monkeypatch, tool, arguments, identity(), fake)
    assert reason in text
    fake.execute_query.assert_not_awaited()
    fake.list_schema_entries.assert_not_called()
    fake.list_tables.assert_not_called()
    fake.search_catalog.assert_not_called()
    fake.describe_schema.assert_not_called()
    fake.list_columns.assert_not_called()
    assert audit_records(caplog)[-1]["outcome"] == "scope_denied"


def test_unknown_access_level_is_treated_as_scoped(monkeypatch):
    fake = fake_db(denied=ScopedAccessDenied(DENIED_NOT_CONFIGURED))
    text = call(monkeypatch, "query", {"sql": "SELECT 1"}, identity(level="bogus"), fake)
    assert DENIED_NOT_CONFIGURED in text
    fake.execute_query.assert_not_awaited()


def _pg_error(sqlstate, message):
    cls = {"42P01": errors.UndefinedTable, "3F000": errors.InvalidSchemaName,
           "42501": errors.InsufficientPrivilege}[sqlstate]
    err = cls(message)
    assert err.sqlstate == sqlstate
    return err


def test_missing_and_forbidden_objects_read_the_same_for_scoped_callers(monkeypatch):
    replies = []
    cases = [
        ("3F000", 'schema "base_does_not_exist" does not exist'),
        ("42501", "permission denied for schema base_hcb"),
        ("42P01", 'relation "base_orchard_alpha.nope" does not exist'),
        ("42501", "permission denied for table secrets"),
        # A pre-Phase-2 name: full callers get a rename hint naming the new schema.
        ("3F000", 'schema "hcb" does not exist'),
    ]
    for sqlstate, message in cases:
        fake = fake_db()
        fake.execute_query = AsyncMock(side_effect=_pg_error(sqlstate, message))
        replies.append(call(monkeypatch, "query", {"sql": "SELECT 1"}, identity(), fake))
    fake = fake_db()
    fake.execute_query = AsyncMock(side_effect=ScopedNotPermitted())
    replies.append(call(monkeypatch, "query", {"sql": "SELECT * FROM base_hcb.t"}, identity(), fake))
    assert len(set(replies)) == 1, replies
    assert SCOPED_NOT_FOUND in replies[0]
    for word in ("base_hcb", "base_does_not_exist", "secrets", "nope", "renamed", "hcb"):
        assert word not in replies[0]

    # Full callers keep PostgreSQL's own message and the rename hint.
    full = fake_db()
    full.execute_query = AsyncMock(side_effect=_pg_error("3F000", 'schema "hcb" does not exist'))
    text = call(monkeypatch, "query", {"sql": "SELECT 1"}, identity(level="full"), full)
    assert 'schema "hcb" does not exist' in text


def test_query_ids_are_bound_to_subject_access_level_and_epoch(monkeypatch):
    fake = fake_db()
    text = call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(level="full"), fake)
    query_id = text.splitlines()[0].removeprefix("Query ID: ")
    get = {"query_id": query_id}
    assert "Rows 1-1 of 1" in call(monkeypatch, "get_rows", get, identity(level="full"), fake)
    # Another person.
    other = identity(subject="bob", email="bob@example.com", level="full")
    assert "not found or expired" in call(monkeypatch, "get_rows", get, other, fake)
    assert "not found or expired" in call(
        monkeypatch, "grep_rows", {**get, "pattern": "1"}, other, fake
    )
    # The same person after a downgrade to scoped (and the epoch bump that came with it).
    assert "not found or expired" in call(monkeypatch, "get_rows", get, identity(level="scoped", epoch=2), fake)
    # Same level, later epoch (downgraded and upgraded again).
    assert "not found or expired" in call(monkeypatch, "get_rows", get, identity(level="full", epoch=3), fake)


def test_scoped_query_ids_are_bound_to_the_scope(monkeypatch):
    fake = fake_db()
    text = call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(), fake)
    query_id = text.splitlines()[0].removeprefix("Query ID: ")
    assert "Rows 1-1 of 1" in call(monkeypatch, "get_rows", {"query_id": query_id}, identity(), fake)
    narrower = fake_db(scope=ScopedAccess(SCOPE.role_name, frozenset({"marts_timeline"})))
    assert "not found or expired" in call(
        monkeypatch, "get_rows", {"query_id": query_id}, identity(), narrower
    )


def test_orphan_warnings_only_come_from_the_scoped_database_view(monkeypatch):
    # db.orphan_orchard_schemas filters by the current scope; the server must call it
    # under that scope so the filter applies.
    fake = fake_db()
    seen = []

    async def orphans():
        seen.append(current_scope())
        return {}

    fake.orphan_orchard_schemas = AsyncMock(side_effect=orphans)
    call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(), fake)
    assert seen and all(scope == SCOPE for scope in seen)


def test_list_tables_never_falls_back_to_status_rows_for_hidden_schemas(monkeypatch):
    fake = fake_db()
    fake.list_tables = AsyncMock(return_value=None)
    fake._fetch_orchard_table_statuses = AsyncMock(return_value=[])
    text = call(monkeypatch, "list_tables", {"schema_name": "base_orchard_beta"}, identity(), fake)
    assert text == "Schema 'base_orchard_beta' not found. Find schemas with list_schemas(search='...')."


def test_scoped_error_replies_name_no_schema_outside_the_scope(monkeypatch):
    fake = fake_db()
    fake.execute_query = AsyncMock(side_effect=errors.LockNotAvailable("canceling statement due to lock timeout"))
    scoped = call(monkeypatch, "query", {"sql": "SELECT 1"}, identity(), fake)
    assert "marts_ops" not in scoped and "[another schema]" in scoped
    full = call(monkeypatch, "query", {"sql": "SELECT 1"}, identity(level="full"), fake)
    assert "marts_ops.asset_freshness" in full


@pytest.mark.parametrize("now", [
    {"access_epoch": 2, "effective_access_level": "full"},     # changed and back again
    {"access_epoch": 2, "effective_access_level": "scoped"},   # downgraded mid-call
])
def test_a_level_change_during_a_call_withholds_its_results(monkeypatch, now):
    fake = fake_db()
    auth = MagicMock()
    auth.origin = "http://localhost:3000"
    auth.store.audit = AsyncMock()
    auth.store.session_user_by_hash = AsyncMock(return_value={**identity(level="full"), **now})
    tokens = [mcp_server._current_auth.set(auth), mcp_server._current_session_hash.set("hash")]
    try:
        with pytest.raises(RuntimeError, match="access changed during this call"):
            call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(level="full"), fake)
    finally:
        mcp_server._current_session_hash.reset(tokens[1])
        mcp_server._current_auth.reset(tokens[0])
    final = auth.store.audit.await_args_list[-1].args[0]
    assert final["outcome"] == "access_changed" and final["access_level"] == "full"
    started = auth.store.audit.await_args_list[0].args[0]
    assert started["event"] == "mcp_tool_started" and started["access_level"] == "full"
