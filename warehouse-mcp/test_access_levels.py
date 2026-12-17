"""Access levels (scoped or full) in the auth store, its migration and /admin.

Runs on a throwaway local PostgreSQL, like test_oauth.py. Every address is made up.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

import httpx
import psycopg
from starlette.testclient import TestClient

import oauth
import server
from auth_store import AuthStore, digest
from migrate import MIGRATIONS, apply_auth_migrations
from test_oauth import _auth_database_url, auth_database  # noqa: F401 (fixtures)

ADMIN = "admin@example.test"
ORIGIN = "http://localhost:3000"


def run(coro):
    return asyncio.run(coro)


def rows(dsn, sql, params=()):
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def test_migration_keeps_approved_users_full_and_defaults_everyone_else_to_scoped(
    auth_database, tmp_path, monkeypatch,
):
    import migrate

    # The production database: 0001-0004 applied, with users and a pending invitation.
    before = tmp_path / "migrations"
    before.mkdir()
    for path in sorted(MIGRATIONS.glob("000[1-4]_*.sql")):
        (before / path.name).write_bytes(path.read_bytes())

    async def migrate_to(directory):
        monkeypatch.setattr(migrate, "MIGRATIONS", directory)
        async with await psycopg.AsyncConnection.connect(auth_database) as conn:
            return await migrate.apply_auth_migrations(conn)

    assert len(run(migrate_to(before))) == 4
    with psycopg.connect(auth_database) as conn:
        conn.execute("""
            INSERT INTO mcp_auth.users (subject, email, first_name, last_name, approved) VALUES
                ('old-member', 'old@example.test', '', '', true),
                ('pending', 'pending@example.test', '', '', false);
            INSERT INTO mcp_auth.email_invites (email) VALUES ('invited@example.test');
        """)
    # warehouse-mcp starting with this change applies only the new migration.
    assert run(migrate_to(MIGRATIONS)) == ["0005_access_levels.sql", "0006_limited_access.sql"]
    assert run(migrate_to(MIGRATIONS)) == []
    assert rows(auth_database, "SELECT subject, access_level, access_epoch FROM mcp_auth.users ORDER BY subject") == [
        ("old-member", "full", 1), ("pending", "scoped", 1),
    ]
    assert rows(auth_database, "SELECT email, access_level FROM mcp_auth.email_invites") == [
        ("invited@example.test", "scoped"),
    ]
    with psycopg.connect(auth_database) as conn, pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("UPDATE mcp_auth.users SET access_level = 'admin'")
    with psycopg.connect(auth_database) as conn, pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("INSERT INTO mcp_auth.email_invites (email, access_level) VALUES ('x@example.test', 'owner')")


def test_new_users_default_to_scoped(auth_database):
    async def check():
        store = AuthStore(auth_database, ADMIN)
        try:
            await store.open()
            async with store.pool.connection() as conn:
                await conn.execute("""
                    INSERT INTO mcp_auth.users (subject, email, first_name, last_name, approved)
                    VALUES ('new', 'new@example.test', '', '', true)
                """)
        finally:
            await store.pool.close()

    run(check())
    assert rows(auth_database, "SELECT access_level, access_epoch FROM mcp_auth.users") == [("scoped", 1)]


class Admin:
    """An admin session in the store, and helpers to drive /admin through the app."""

    def __init__(self, dsn, monkeypatch):
        monkeypatch.setenv("MCP_PUBLIC_URL", ORIGIN)
        monkeypatch.setenv("HACKCLUB_CLIENT_ID", "test-client")
        monkeypatch.setenv("HACKCLUB_CLIENT_SECRET", "test-secret")
        monkeypatch.setenv("MCP_SUPERADMIN_EMAILS", ADMIN)
        monkeypatch.setenv("MCP_AUTH_DATABASE_URL", dsn)
        warehouse = MagicMock()
        warehouse.check_auth_database_isolation = AsyncMock()
        monkeypatch.setattr(server, "init_database", AsyncMock(return_value=warehouse))
        monkeypatch.setattr(server, "close_database", AsyncMock())
        # No calls to Hack Club Auth here; a mock transport also keeps httpx off proxy settings.
        async_client = httpx.AsyncClient
        monkeypatch.setattr(oauth.httpx, "AsyncClient", lambda **kw: async_client(
            **kw, transport=httpx.MockTransport(lambda request: httpx.Response(500)),
        ))
        self.dsn = dsn
        self.token = uuid4().hex

    def seed(self):
        with psycopg.connect(self.dsn) as conn:
            conn.execute("""
                INSERT INTO mcp_auth.users (subject, email, first_name, last_name, approved, access_level)
                VALUES ('admin', %s, '', '', false, 'scoped'),
                       ('member', 'member@example.test', '', '', true, 'scoped'),
                       ('pending', 'pending@example.test', '', '', false, 'scoped')
            """, (ADMIN,))
            conn.execute("""
                INSERT INTO mcp_auth.sessions (token_hash, subject, purpose, resource)
                VALUES (%s, 'admin', 'admin', %s)
            """, (digest(self.token), ORIGIN))

    def post(self, client, **data):
        return client.post("/admin", data=data, headers={"Origin": ORIGIN})


def users(dsn):
    return {
        subject: (level, epoch)
        for subject, level, epoch in rows(dsn, "SELECT subject, access_level, access_epoch FROM mcp_auth.users")
    }


def audit(dsn, event):
    return [r[0] for r in rows(
        dsn, "SELECT record FROM mcp_auth.audit WHERE record->>'event' = %s ORDER BY id", (event,)
    )]


def test_admin_sets_access_levels_bumps_the_epoch_and_audits(auth_database, monkeypatch):
    admin = Admin(auth_database, monkeypatch)
    with TestClient(server.create_app(), base_url=ORIGIN, follow_redirects=False) as client:
        admin.seed()
        client.cookies.set(oauth.ADMIN_COOKIE, admin.token, path="/admin")

        page = client.get("/admin").text
        assert "member@example.test" in page and "Scoped" in page
        assert 'name="access_level"' in page
        assert '<option value="scoped" selected>' in page

        # Upgrade, then the same level again (no change), then downgrade.
        assert admin.post(client, action="set_access_level", subject="member", access_level="full").status_code == 303
        assert users(auth_database)["member"] == ("full", 2)
        assert admin.post(client, action="set_access_level", subject="member", access_level="full").status_code == 303
        assert users(auth_database)["member"] == ("full", 2)
        assert admin.post(client, action="set_access_level", subject="member", access_level="scoped").status_code == 303
        assert users(auth_database)["member"] == ("scoped", 3)
        changes = audit(auth_database, "mcp_access_level_changed")
        assert [(c["access_level_from"], c["access_level"], c["access_epoch"]) for c in changes] == [
            ("scoped", "full", 2), ("full", "scoped", 3),
        ]
        assert changes[0]["caller_email"] == ADMIN and changes[0]["target_subject"] == "member"

        # Invalid levels and superadmins are refused or left alone.
        assert admin.post(client, action="set_access_level", subject="member", access_level="owner").status_code == 400
        assert admin.post(client, action="set_access_level", subject="admin", access_level="full").status_code == 303
        assert users(auth_database)["admin"] == ("scoped", 1)

        # Approving keeps the default (scoped) unless the admin picks full.
        assert admin.post(client, action="approve", subject="pending").status_code == 303
        assert users(auth_database)["pending"] == ("scoped", 1)
        assert admin.post(client, action="revoke", subject="pending").status_code == 303
        assert admin.post(client, action="approve", subject="pending", access_level="full").status_code == 303
        assert users(auth_database)["pending"] == ("full", 2)
        approved = audit(auth_database, "mcp_access_changed")[-1]
        assert approved["approved"] is True and approved["access_level"] == "full"

        # Invitations carry a level: scoped by default, full when chosen.
        assert admin.post(client, action="invite_email", email="scoped-invite@example.test").status_code == 303
        assert admin.post(
            client, action="invite_email", email="full-invite@example.test", access_level="full",
        ).status_code == 303
        assert admin.post(client, action="invite_email", email="x@example.test", access_level="root").status_code == 400
        assert dict(rows(auth_database, "SELECT email, access_level FROM mcp_auth.email_invites")) == {
            "scoped-invite@example.test": "scoped", "full-invite@example.test": "full",
        }
        invites = audit(auth_database, "mcp_email_invite_changed")
        assert [(i["target_email"], i["access_level"]) for i in invites] == [
            ("scoped-invite@example.test", "scoped"), ("full-invite@example.test", "full"),
        ]
        # Inviting again with another level changes it, and is audited.
        assert admin.post(
            client, action="invite_email", email="scoped-invite@example.test", access_level="full",
        ).status_code == 303
        assert rows(auth_database, "SELECT access_level FROM mcp_auth.email_invites WHERE email = 'scoped-invite@example.test'") == [("full",)]
        page = client.get("/admin").text
        assert "full-invite@example.test" in page and "Full access" in page


def test_invite_redemption_takes_the_invites_level_and_superadmins_are_always_full(auth_database):
    async def check():
        store = AuthStore(auth_database, ADMIN)
        resource = ORIGIN
        try:
            await store.open()
            await store.register("client", ["https://client.example.test/cb"])
            flow = {"purpose": "mcp", "client_id": "client",
                    "redirect_uri": "https://client.example.test/cb", "challenge": "c" * 43}
            async with store.pool.connection() as conn:
                await conn.execute("""
                    INSERT INTO mcp_auth.email_invites (email, access_level) VALUES
                        ('full@example.test', 'full'), ('scoped@example.test', 'scoped')
                """)
            for subject, email in (("f", "full@example.test"), ("s", "scoped@example.test"), ("a", ADMIN)):
                identity = {"subject": subject, "email": email, "first_name": "", "last_name": ""}
                assert await store.complete_login(identity, flow, uuid4().hex, resource)
            async with store.pool.connection() as conn:
                levels = {
                    r["subject"]: (r["access_level"], r["access_epoch"])
                    for r in await (await conn.execute(
                        "SELECT subject, access_level, access_epoch FROM mcp_auth.users")).fetchall()
                }
                redeemed = [
                    r["record"] for r in await (await conn.execute(
                        "SELECT record FROM mcp_auth.audit"
                        " WHERE record->>'event' = 'mcp_email_invite_redeemed' ORDER BY id"
                    )).fetchall()
                ]
            assert levels == {"f": ("full", 2), "s": ("scoped", 1), "a": ("scoped", 1)}
            assert [(r["caller_email"], r["access_level"]) for r in redeemed] == [
                ("full@example.test", "full"), ("scoped@example.test", "scoped"),
            ]

            # Sessions report the effective level: a superadmin is full whatever the row says.
            for subject, expected in (("a", "full"), ("f", "full"), ("s", "scoped")):
                token = uuid4().hex
                async with store.pool.connection() as conn:
                    await conn.execute(
                        "INSERT INTO mcp_auth.sessions (token_hash, subject, purpose, resource) VALUES (%s, %s, 'mcp', %s)",
                        (digest(token), subject, resource),
                    )
                user = await store.session_user(token, "mcp", resource)
                assert user["effective_access_level"] == expected, subject
        finally:
            await store.pool.close()

    run(check())
