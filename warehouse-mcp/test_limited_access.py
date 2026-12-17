"""The limited access level: auth store, migration, /admin and the server's per-call checks.

Moving an existing account (approved full, or paused) into a limited permission
scope must leave nothing of its old access: no code, session or refresh token,
and no cached result it could page through. Runs on a throwaway local
PostgreSQL, like test_oauth.py, and with a stand-in warehouse, like
test_scoped_server.py. Every address is made up.
"""

from __future__ import annotations

import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

import psycopg  # noqa: E402
from starlette.testclient import TestClient  # noqa: E402

import cache as cache_module  # noqa: E402
import oauth  # noqa: E402
import server  # noqa: E402
from auth_store import AuthStore, digest, validate_access  # noqa: E402
from scoped import (  # noqa: E402
    DENIED_LIMITED_UNAVAILABLE,
    ScopedAccess,
    ScopedAccessDenied,
    current_scope,
    role_name_for,
)
from test_access_levels import ADMIN, ORIGIN, Admin, audit, rows  # noqa: E402
from test_oauth import _auth_database_url, auth_database  # noqa: E402,F401 (fixtures)

SCOPE = "ai_education_research"
LIMITED = f"limited:{SCOPE}"
RESEARCHER = "researcher@example.com"
LIMITED_ACCESS = ScopedAccess(
    "wh_s_ai_education_research", frozenset({"marts_scope_ai_education_research"}), limited_scope=SCOPE,
)
READY = [{"scope_name": SCOPE, "description": "Research views.", "status": "ready"},
         {"scope_name": "broken_scope", "description": "Not applied.", "status": "failed"}]


def run(coro):
    return asyncio.run(coro)


# --- Pure pieces ----------------------------------------------------------------------------


def test_validate_access():
    assert validate_access("limited", SCOPE) == ("limited", SCOPE)
    assert validate_access("full") == ("full", None)
    for level, scope in (("limited", None), ("limited", "Bad Name"), ("scoped", SCOPE), ("owner", None)):
        with pytest.raises(ValueError):
            validate_access(level, scope)


def test_a_limited_scope_reads_only_its_own_role_and_schema():
    assert LIMITED_ACCESS.limited_scope == SCOPE
    with pytest.raises(ValueError):
        ScopedAccess(role_name_for(RESEARCHER), frozenset({"marts_scope_ai_education_research"}), limited_scope=SCOPE)
    with pytest.raises(ValueError):
        ScopedAccess("wh_s_ai_education_research",
                     frozenset({"marts_scope_ai_education_research", "marts_timeline"}), limited_scope=SCOPE)
    with pytest.raises(ValueError):  # a wh_s_ role without a scope name
        ScopedAccess("wh_s_ai_education_research", frozenset({"marts_scope_ai_education_research"}))


def test_access_level_param():
    scopes = {SCOPE: "Research views."}
    assert oauth.access_level_param({"access_level": LIMITED}, None, scopes) == ("limited", SCOPE)
    assert oauth.access_level_param({"access_level": "full"}, None, scopes) == ("full", None)
    assert oauth.access_level_param({}, None, scopes) == (None, None)
    for value in ("limited:broken_scope", "limited:", "limited", "limited:Bad", "root"):
        with pytest.raises(oauth.InvalidRequest):
            oauth.access_level_param({"access_level": value}, None, scopes)


# --- Migration ------------------------------------------------------------------------------


def test_migration_constrains_level_and_scope(auth_database):
    async def open_store():
        store = AuthStore(auth_database, ADMIN)
        await store.open()
        await store.pool.close()

    run(open_store())
    with psycopg.connect(auth_database) as conn:
        conn.execute("""
            INSERT INTO mcp_auth.users (subject, email, first_name, last_name, approved, access_level, access_scope)
            VALUES ('ok', 'ok@example.test', '', '', true, 'limited', 'ai_education_research')
        """)
    for level, scope in (("limited", None), ("scoped", SCOPE), ("full", SCOPE), ("limited", "Bad Name")):
        with psycopg.connect(auth_database) as conn, pytest.raises(psycopg.errors.CheckViolation):
            conn.execute(
                "INSERT INTO mcp_auth.users (subject, email, first_name, last_name, access_level, access_scope)"
                " VALUES (%s, 'x@example.test', '', '', %s, %s)", (uuid4().hex, level, scope),
            )
        with psycopg.connect(auth_database) as conn, pytest.raises(psycopg.errors.CheckViolation):
            conn.execute(
                "INSERT INTO mcp_auth.email_invites (email, access_level, access_scope) VALUES (%s, %s, %s)",
                (uuid4().hex + "@example.test", level, scope),
            )


# --- Auth store and /admin ------------------------------------------------------------------


def _credentials(dsn, subject):
    return {
        table: rows(dsn, f"SELECT count(*) FROM mcp_auth.{table} WHERE subject = %s", (subject,))[0][0]
        for table in ("sessions", "refresh_tokens", "codes")
    }


def _user(dsn, subject):
    return rows(dsn, """
        SELECT approved, access_level, access_scope, access_epoch FROM mcp_auth.users WHERE subject = %s
    """, (subject,))[0]


def _give_credentials(dsn, subject):
    """An MCP session, a refresh token and a code, as an earlier login left them."""
    token = uuid4().hex
    with psycopg.connect(dsn) as conn:
        conn.execute("INSERT INTO mcp_auth.clients VALUES (%s, %s) ON CONFLICT DO NOTHING",
                     ("client", ["https://client.example.test/cb"]))
        conn.execute("INSERT INTO mcp_auth.sessions (token_hash, subject, purpose, resource) VALUES (%s, %s, 'mcp', %s)",
                     (digest(token), subject, ORIGIN))
        conn.execute("""
            INSERT INTO mcp_auth.refresh_tokens (token_hash, family_id, subject, client_id, resource)
            VALUES (%s, gen_random_uuid(), %s, 'client', %s)
        """, (digest("refresh-" + token), subject, ORIGIN))
        conn.execute("""
            INSERT INTO mcp_auth.codes (code_hash, subject, client_id, redirect_uri, challenge, resource)
            VALUES (%s, %s, 'client', 'https://client.example.test/cb', %s, %s)
        """, (digest("code-" + token), subject, "c" * 43, ORIGIN))
    return token


class LimitedAdmin(Admin):
    def __init__(self, dsn, monkeypatch, scopes=READY):
        super().__init__(dsn, monkeypatch)
        # Each app run needs its own session manager (it runs once per instance).
        monkeypatch.setattr(server, "session_manager", server.StreamableHTTPSessionManager(
            app=server.mcp, stateless=True, json_response=True,
        ))
        self.warehouse = server.init_database.return_value
        self.warehouse.list_limited_scopes = AsyncMock(return_value=scopes)

    def seed(self):
        super().seed()
        with psycopg.connect(self.dsn) as conn:
            conn.execute("""
                INSERT INTO mcp_auth.users (subject, email, first_name, last_name, approved, access_level, access_epoch)
                VALUES ('fullmember', 'fullmember@example.test', '', '', true, 'full', 1),
                       ('paused', %s, '', '', false, 'scoped', 3)
            """, (RESEARCHER,))


def test_downgrading_an_approved_full_account_to_a_limited_scope_revokes_everything(auth_database, monkeypatch):
    admin = LimitedAdmin(auth_database, monkeypatch)
    with TestClient(server.create_app(), base_url=ORIGIN, follow_redirects=False) as client:
        admin.seed()
        client.cookies.set(oauth.ADMIN_COOKIE, admin.token, path="/admin")
        token = _give_credentials(auth_database, "fullmember")

        page = client.get("/admin").text
        assert f'<option value="{LIMITED}"' in page and "Limited to the ai_education_research scope" in page
        assert "limited:broken_scope" not in page  # not ready: not offered

        response = admin.post(client, action="set_access_level", subject="fullmember", access_level=LIMITED)
        assert response.status_code == 303
        assert _user(auth_database, "fullmember") == (True, "limited", SCOPE, 2)
        # Every code, session and refresh token the account held is gone.
        assert _credentials(auth_database, "fullmember") == {"sessions": 0, "refresh_tokens": 0, "codes": 0}
        change = audit(auth_database, "mcp_access_level_changed")[-1]
        assert (change["access_level_from"], change["access_level"], change["access_scope"]) == ("full", "limited", SCOPE)
        assert change["caller_email"] == ADMIN

        async def old_token_is_dead():
            s = AuthStore(auth_database, ADMIN)
            await s.pool.open()
            try:
                assert await s.session_user(token, "mcp", ORIGIN) is None
                assert not await s.exchange_refresh_token(
                    "refresh-" + token, "client", ORIGIN, uuid4().hex, uuid4().hex)
            finally:
                await s.pool.close()

        run(old_token_is_dead())

        # The same scope again changes nothing; back to scoped bumps the epoch again.
        assert admin.post(client, action="set_access_level", subject="fullmember", access_level=LIMITED).status_code == 303
        assert _user(auth_database, "fullmember") == (True, "limited", SCOPE, 2)
        assert admin.post(client, action="set_access_level", subject="fullmember", access_level="scoped").status_code == 303
        assert _user(auth_database, "fullmember") == (True, "scoped", None, 3)

        # A scope the warehouse does not have ready, or a made-up one, is refused.
        for value in ("limited:broken_scope", "limited:no_such_scope", "limited:"):
            assert admin.post(client, action="set_access_level", subject="fullmember",
                              access_level=value).status_code == 400
        assert _user(auth_database, "fullmember") == (True, "scoped", None, 3)


def test_activating_a_paused_account_directly_into_a_limited_scope(auth_database, monkeypatch):
    admin = LimitedAdmin(auth_database, monkeypatch)
    with TestClient(server.create_app(), base_url=ORIGIN, follow_redirects=False) as client:
        admin.seed()
        client.cookies.set(oauth.ADMIN_COOKIE, admin.token, path="/admin")
        # Left over from before the pause (a pause through SQL may leave them).
        _give_credentials(auth_database, "paused")
        page = client.get("/admin").text
        assert "No access (paused" in page

        assert admin.post(client, action="approve", subject="paused", access_level=LIMITED).status_code == 303
        assert _user(auth_database, "paused") == (True, "limited", SCOPE, 4)
        assert _credentials(auth_database, "paused") == {"sessions": 0, "refresh_tokens": 0, "codes": 0}
        approved = audit(auth_database, "mcp_access_changed")[-1]
        assert approved["approved"] is True and approved["access_scope"] == SCOPE
        assert approved["access_level_from"] == "scoped" and approved["target_email"] == RESEARCHER

        page = client.get("/admin").text
        assert "Approved · Limited to the ai_education_research scope" in page
        assert f'<option value="{LIMITED}" selected>' in page

        # Revoking pauses it again and keeps the scope for a later approval.
        assert admin.post(client, action="revoke", subject="paused").status_code == 303
        assert _user(auth_database, "paused") == (False, "limited", SCOPE, 4)
        # Re-approving without a level keeps the limited scope; credentials are revoked again.
        _give_credentials(auth_database, "paused")
        assert admin.post(client, action="approve", subject="paused").status_code == 303
        assert _user(auth_database, "paused") == (True, "limited", SCOPE, 4)
        assert _credentials(auth_database, "paused") == {"sessions": 0, "refresh_tokens": 0, "codes": 0}


def test_the_admin_page_keeps_showing_a_scope_the_warehouse_no_longer_offers(auth_database, monkeypatch):
    admin = LimitedAdmin(auth_database, monkeypatch, scopes=[])
    with TestClient(server.create_app(), base_url=ORIGIN, follow_redirects=False) as client:
        admin.seed()
        with psycopg.connect(auth_database) as conn:
            conn.execute("UPDATE mcp_auth.users SET approved = true, access_level = 'limited',"
                         " access_scope = %s WHERE subject = 'paused'", (SCOPE,))
        client.cookies.set(oauth.ADMIN_COOKIE, admin.token, path="/admin")
        page = client.get("/admin").text
        assert "not available on the warehouse now" in page
        assert f'<option value="{LIMITED}" selected>' in page
        # It can still be moved off it, but not onto it.
        assert admin.post(client, action="set_access_level", subject="paused", access_level="scoped").status_code == 303
        assert admin.post(client, action="set_access_level", subject="paused", access_level=LIMITED).status_code == 400


def test_a_warehouse_that_cannot_list_scopes_still_serves_the_admin_page(auth_database, monkeypatch):
    admin = LimitedAdmin(auth_database, monkeypatch)
    admin.warehouse.list_limited_scopes = AsyncMock(side_effect=psycopg.OperationalError("down"))
    with TestClient(server.create_app(), base_url=ORIGIN, follow_redirects=False) as client:
        admin.seed()
        client.cookies.set(oauth.ADMIN_COOKIE, admin.token, path="/admin")
        assert client.get("/admin").status_code == 200
        assert admin.post(client, action="set_access_level", subject="member", access_level=LIMITED).status_code == 400


def test_limited_invitations_redeem_with_exactly_their_scope(auth_database, monkeypatch):
    admin = LimitedAdmin(auth_database, monkeypatch)
    with TestClient(server.create_app(), base_url=ORIGIN, follow_redirects=False) as client:
        admin.seed()
        client.cookies.set(oauth.ADMIN_COOKIE, admin.token, path="/admin")
        assert admin.post(client, action="invite_email", email="new.researcher@example.test",
                          access_level=LIMITED).status_code == 303
        assert admin.post(client, action="invite_email", email="x@example.test",
                          access_level="limited:broken_scope").status_code == 400
        assert rows(auth_database, "SELECT email, access_level, access_scope FROM mcp_auth.email_invites") == [
            ("new.researcher@example.test", "limited", SCOPE),
        ]
        invite = audit(auth_database, "mcp_email_invite_changed")[-1]
        assert invite["access_level"] == "limited" and invite["access_scope"] == SCOPE
        assert "Limited to the ai_education_research scope" in client.get("/admin").text
        # Changing the invitation to scoped clears its scope.
        assert admin.post(client, action="invite_email", email="new.researcher@example.test",
                          access_level="scoped").status_code == 303
        assert rows(auth_database, "SELECT access_level, access_scope FROM mcp_auth.email_invites") == [("scoped", None)]
        assert admin.post(client, action="invite_email", email="new.researcher@example.test",
                          access_level=LIMITED).status_code == 303
        assert admin.post(client, action="remove_invite", email="gone@example.test").status_code == 303

    async def redeem():
        store = AuthStore(auth_database, ADMIN)
        await store.open()
        try:
            flow = {"purpose": "mcp", "client_id": "client",
                    "redirect_uri": "https://client.example.test/cb", "challenge": "c" * 43}
            await store.register("client", ["https://client.example.test/cb"])
            identity = {"subject": "newbie", "email": "new.researcher@example.test", "first_name": "", "last_name": ""}
            assert await store.complete_login(identity, flow, uuid4().hex, ORIGIN)
            token = uuid4().hex
            async with store.pool.connection() as conn:
                await conn.execute(
                    "INSERT INTO mcp_auth.sessions (token_hash, subject, purpose, resource) VALUES (%s, 'newbie', 'mcp', %s)",
                    (digest(token), ORIGIN))
            return await store.session_user(token, "mcp", ORIGIN)
        finally:
            await store.pool.close()

    user = run(redeem())
    assert (user["effective_access_level"], user["effective_access_scope"]) == ("limited", SCOPE)
    assert rows(auth_database, "SELECT count(*) FROM mcp_auth.email_invites") == [(0,)]
    redeemed = audit(auth_database, "mcp_email_invite_redeemed")[-1]
    assert redeemed["access_level"] == "limited" and redeemed["access_scope"] == SCOPE


def test_redeeming_an_invite_on_a_paused_account_revokes_its_old_credentials(auth_database):
    async def check():
        store = AuthStore(auth_database, ADMIN)
        await store.open()
        try:
            async with store.pool.connection() as conn:
                await conn.execute("""
                    INSERT INTO mcp_auth.users (subject, email, first_name, last_name, approved, access_level, access_epoch)
                    VALUES ('paused', %s, '', '', false, 'full', 3)
                """, (RESEARCHER,))
                await conn.execute("""
                    INSERT INTO mcp_auth.email_invites (email, access_level, access_scope) VALUES (%s, 'limited', %s)
                """, (RESEARCHER, SCOPE))
        finally:
            await store.pool.close()
        token = _give_credentials(auth_database, "paused")
        store = AuthStore(auth_database, ADMIN)
        await store.open()
        try:
            flow = {"purpose": "mcp", "client_id": "client",
                    "redirect_uri": "https://client.example.test/cb", "challenge": "c" * 43}
            identity = {"subject": "paused", "email": RESEARCHER, "first_name": "", "last_name": ""}
            assert await store.complete_login(identity, flow, "new-code", ORIGIN)
            assert await store.session_user(token, "mcp", ORIGIN) is None
            assert not await store.exchange_refresh_token("refresh-" + token, "client", ORIGIN, uuid4().hex, uuid4().hex)
        finally:
            await store.pool.close()

    run(check())
    assert _user(auth_database, "paused") == (True, "limited", SCOPE, 4)
    # Only the code this login just issued is left.
    assert _credentials(auth_database, "paused") == {"sessions": 0, "refresh_tokens": 0, "codes": 1}


def test_superadmins_are_always_full_with_no_scope(auth_database):
    async def check():
        store = AuthStore(auth_database, ADMIN)
        await store.open()
        try:
            token = uuid4().hex
            async with store.pool.connection() as conn:
                await conn.execute("""
                    INSERT INTO mcp_auth.users (subject, email, first_name, last_name, approved, access_level, access_scope)
                    VALUES ('a', %s, '', '', true, 'limited', %s)
                """, (ADMIN, SCOPE))
                await conn.execute(
                    "INSERT INTO mcp_auth.sessions (token_hash, subject, purpose, resource) VALUES (%s, 'a', 'mcp', %s)",
                    (digest(token), ORIGIN))
            user = await store.session_user(token, "mcp", ORIGIN)
            assert (user["effective_access_level"], user["effective_access_scope"]) == ("full", None)
        finally:
            await store.pool.close()

    run(check())


# --- The server's per-call checks (stand-in warehouse) ----------------------------------------


def identity(level="limited", scope=SCOPE, epoch=4, subject="researcher"):
    return {
        "subject": subject, "email": RESEARCHER, "first_name": "Research", "last_name": "Example",
        "access_level": level, "access_scope": scope, "access_epoch": epoch,
        "effective_access_level": level, "effective_access_scope": scope,
    }


@pytest.fixture
def fresh_cache(monkeypatch):
    cache = cache_module.QueryCache()
    monkeypatch.setattr(server, "get_cache", lambda: cache)
    return cache


def fake_db(limited=LIMITED_ACCESS, denied=None):
    fake = MagicMock()
    seen = {}

    async def execute_query(sql, **kwargs):
        seen["scope"] = current_scope()
        return [{"n": 1}], ["n"]

    fake.execute_query = AsyncMock(side_effect=execute_query)
    fake.explain_plan = AsyncMock(return_value=None)
    fake.orphan_orchard_schemas = AsyncMock(return_value={})
    fake.resolve_limited_scope = AsyncMock(side_effect=denied, return_value=limited)
    fake.resolve_scope = AsyncMock(side_effect=AssertionError("a limited caller never resolves a wh_u_ scope"))
    fake.seen = seen
    return fake


def call(monkeypatch, tool, arguments, who, fake):
    monkeypatch.setattr(server, "get_database", lambda: fake)
    token = server._current_identity.set(who)
    try:
        return asyncio.run(server.call_tool(tool, arguments))[0].text
    finally:
        server._current_identity.reset(token)


def test_limited_callers_run_only_under_their_scope(monkeypatch, fresh_cache, caplog):
    fake = fake_db()
    with caplog.at_level(logging.INFO, logger=server.logger.name):
        text = call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(), fake)
    assert "Query ID:" in text
    fake.resolve_limited_scope.assert_awaited_once_with(SCOPE)
    fake.resolve_scope.assert_not_awaited()
    assert fake.seen["scope"] == LIMITED_ACCESS
    import json
    record = json.loads([r for r in caplog.records if r.getMessage().startswith("mcp_audit ")][-1]
                        .getMessage()[len("mcp_audit "):])
    assert record["access_level"] == "limited" and record["scoped_role"] == "wh_s_ai_education_research"


@pytest.mark.parametrize("tool,arguments", [
    ("query", {"sql": "SELECT 1"}),
    ("list_schemas", {}),
    ("list_tables", {"schema_name": "marts_scope_ai_education_research"}),
    ("search_catalog", {"search": "email"}),
    ("list_columns", {"schema_name": "marts_scope_ai_education_research", "table_name": "hack_clubbers"}),
    ("get_rows", {"query_id": "abc"}),
])
def test_a_denied_limited_caller_reaches_no_tool_and_never_falls_back(monkeypatch, fresh_cache, tool, arguments):
    fake = fake_db(denied=ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE))
    text = call(monkeypatch, tool, arguments, identity(), fake)
    assert DENIED_LIMITED_UNAVAILABLE in text
    fake.execute_query.assert_not_awaited()
    fake.resolve_scope.assert_not_awaited()
    fake.list_schema_entries.assert_not_called()
    fake.list_tables.assert_not_called()
    fake.search_catalog.assert_not_called()


def test_a_limited_identity_without_a_scope_is_denied(monkeypatch, fresh_cache):
    fake = fake_db(denied=ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE))
    text = call(monkeypatch, "query", {"sql": "SELECT 1"}, identity(scope=None), fake)
    assert DENIED_LIMITED_UNAVAILABLE in text
    fake.resolve_limited_scope.assert_awaited_once_with(None)


def test_results_cached_under_full_access_are_not_readable_after_the_move_to_limited(monkeypatch, fresh_cache):
    full = fake_db()
    text = call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(level="full", scope=None, epoch=1), full)
    query_id = text.splitlines()[0].removeprefix("Query ID: ")
    get = {"query_id": query_id}
    assert "Rows 1-1 of 1" in call(monkeypatch, "get_rows", get, identity(level="full", scope=None, epoch=1), full)
    limited = fake_db()
    for tool, arguments in (("get_rows", get), ("grep_rows", {**get, "pattern": "1"})):
        assert "not found or expired" in call(monkeypatch, tool, arguments, identity(epoch=2), limited)
    # Even with the epoch unchanged (a store bug), the level and scope alone keep it out.
    assert "not found or expired" in call(monkeypatch, "get_rows", get, identity(epoch=1), limited)
    # And results read under one limited scope are not readable under another.
    text = call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(), limited)
    limited_id = text.splitlines()[0].removeprefix("Query ID: ")
    other = ScopedAccess("wh_s_other_scope", frozenset({"marts_scope_other_scope"}), limited_scope="other_scope")
    assert "not found or expired" in call(
        monkeypatch, "get_rows", {"query_id": limited_id}, identity(scope="other_scope"), fake_db(limited=other))


@pytest.mark.parametrize("now", [
    {"access_epoch": 5, "effective_access_level": "limited", "effective_access_scope": "other_scope"},
    {"access_epoch": 4, "effective_access_level": "limited", "effective_access_scope": "other_scope"},
    {"access_epoch": 5, "effective_access_level": "full", "effective_access_scope": None},
])
def test_a_scope_change_during_a_call_withholds_its_results(monkeypatch, fresh_cache, now):
    fake = fake_db()
    auth = MagicMock()
    auth.origin = ORIGIN
    auth.store.audit = AsyncMock()
    auth.store.session_user_by_hash = AsyncMock(return_value={**identity(), **now})
    tokens = [server._current_auth.set(auth), server._current_session_hash.set("hash")]
    try:
        with pytest.raises(RuntimeError, match="access changed during this call"):
            call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(), fake)
    finally:
        server._current_session_hash.reset(tokens[1])
        server._current_auth.reset(tokens[0])
    assert auth.store.audit.await_args_list[-1].args[0]["outcome"] == "access_changed"


def test_a_revoked_session_gets_nothing(monkeypatch, fresh_cache):
    fake = fake_db()
    auth = MagicMock()
    auth.origin = ORIGIN
    auth.store.audit = AsyncMock()
    auth.store.session_user_by_hash = AsyncMock(return_value=None)
    tokens = [server._current_auth.set(auth), server._current_session_hash.set("hash")]
    try:
        with pytest.raises(RuntimeError, match="expired or was revoked"):
            call(monkeypatch, "query", {"sql": "SELECT 1 AS n"}, identity(), fake)
    finally:
        server._current_session_hash.reset(tokens[1])
        server._current_auth.reset(tokens[0])
