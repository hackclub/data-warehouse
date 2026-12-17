"""Postgres storage for MCP access control, OAuth grants, and audit records."""

from collections.abc import Iterable
import hashlib
from uuid import uuid4

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from migrate import apply_auth_migrations
# mcp_auth.users.access_level and email_invites.access_level: one list, in scoped.py.
from scoped import ACCESS_LEVELS, ACCESS_LIMITED, LIMITED_SCOPE_RE, ACCESS_SCOPED as DEFAULT_ACCESS_LEVEL

REFRESH_REUSE_GRACE_SECONDS = 90


def validate_access(level, scope=None):
    """``(level, scope)`` checked: a limited level needs a scope name, every other level none."""
    if level not in ACCESS_LEVELS:
        raise ValueError("access_level must be scoped, limited or full")
    if level == ACCESS_LIMITED:
        if not isinstance(scope, str) or not LIMITED_SCOPE_RE.match(scope):
            raise ValueError("a limited access level needs a valid scope name")
        return level, scope
    if scope is not None:
        raise ValueError("only a limited access level takes a scope")
    return level, None


def digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def normalize_superadmin_emails(values: str | Iterable[str]) -> tuple[str, ...]:
    """Parse and normalize one or more (optionally comma-separated) superadmin emails."""
    raw_items = [values] if isinstance(values, str) else list(values)
    seen: set[str] = set()
    normalized: list[str] = []
    for item in raw_items:
        if not isinstance(item, str):
            raise TypeError("Superadmin email values must be strings")
        for part in item.split(","):
            email = part.strip().lower()
            if email and email not in seen:
                seen.add(email)
                normalized.append(email)
    return tuple(normalized)


class AuthStore:
    def __init__(self, dsn: str, superadmin_emails: str | Iterable[str]):
        self.superadmin_emails = normalize_superadmin_emails(superadmin_emails)
        if not self.superadmin_emails:
            raise ValueError("At least one superadmin email is required")
        self._superadmin_email_list = list(self.superadmin_emails)
        self.pool = AsyncConnectionPool(
            dsn, open=False, min_size=1, max_size=5, timeout=5,
            kwargs={"row_factory": dict_row, "options": "-c statement_timeout=5000"},
        )

    async def open(self):
        await self.pool.open(wait=True, timeout=10)
        async with self.pool.connection() as conn:
            await apply_auth_migrations(conn)

    async def fetch(self, sql, params=()):
        async with self.pool.connection() as conn:
            return await (await conn.execute(sql, params)).fetchone()

    async def register(self, client_id, redirect_uris):
        async with self.pool.connection() as conn:
            await conn.execute(
                "INSERT INTO mcp_auth.clients VALUES (%s, %s)", (client_id, redirect_uris)
            )

    async def save_flow(self, state, browser, details):
        async with self.pool.connection() as conn:
            await conn.execute("""
                DELETE FROM mcp_auth.flows WHERE expires_at <= now();
                DELETE FROM mcp_auth.codes WHERE expires_at <= now();
                DELETE FROM mcp_auth.sessions WHERE expires_at <= now();
                DELETE FROM mcp_auth.refresh_tokens WHERE expires_at <= now()
            """)
            await conn.execute(
                "INSERT INTO mcp_auth.flows (state_hash, browser_hash, details) VALUES (%s, %s, %s)",
                (digest(state), digest(browser), Jsonb(details)),
            )

    async def consume_flow(self, state, browser):
        return await self.fetch("""
            DELETE FROM mcp_auth.flows
            WHERE state_hash = %s AND browser_hash = %s AND expires_at > now()
            RETURNING details
        """, (digest(state), digest(browser)))

    async def complete_login(self, identity, flow, credential, resource):
        async with self.pool.connection() as conn:
            await conn.execute("""
                INSERT INTO mcp_auth.users (subject, email, first_name, last_name)
                VALUES (%(subject)s, %(email)s, %(first_name)s, %(last_name)s)
                ON CONFLICT (subject) DO NOTHING
            """, identity)
            user = await (await conn.execute("""
                SELECT * FROM mcp_auth.users WHERE subject = %s FOR UPDATE
            """, (identity["subject"],))).fetchone()
            if user["email"] != identity["email"]:
                # Credentials issued to a previous identity snapshot cannot gain
                # privileges from a later login or become valid again.
                await self.revoke_credentials(conn, user["subject"])
            await conn.execute("""
                UPDATE mcp_auth.users SET email = %(email)s,
                    first_name = %(first_name)s, last_name = %(last_name)s
                WHERE subject = %(subject)s
            """, identity)
            admin = identity["email"] in self.superadmin_emails
            if flow["purpose"] == "admin":
                if not admin:
                    return False
                await conn.execute("""
                    INSERT INTO mcp_auth.sessions (token_hash, subject, purpose, resource)
                    VALUES (%s, %s, 'admin', %s)
                """, (digest(credential), user["subject"], resource))
            else:
                if not (admin or user["approved"]):
                    invited = await (await conn.execute("""
                        DELETE FROM mcp_auth.email_invites WHERE email = %s
                        RETURNING email, access_level, access_scope
                    """, (identity["email"],))).fetchone()
                    if not invited:
                        return False
                    # Anything issued before (an earlier, paused approval) never comes back.
                    await self.revoke_credentials(conn, user["subject"])
                    await conn.execute("""
                        UPDATE mcp_auth.users SET approved = true, access_level = %(level)s,
                            access_scope = %(scope)s,
                            access_epoch = access_epoch + (
                                (access_level, access_scope) IS DISTINCT FROM (%(level)s::text, %(scope)s::text))::int
                        WHERE subject = %(subject)s
                    """, {"level": invited["access_level"], "scope": invited["access_scope"],
                          "subject": user["subject"]})
                    record = {
                        "event": "mcp_email_invite_redeemed",
                        "caller_subject": user["subject"], "caller_email": identity["email"],
                        "access_level": invited["access_level"],
                    }
                    if invited["access_scope"]:
                        record["access_scope"] = invited["access_scope"]
                    await self.write_audit(conn, record)
                await conn.execute("""
                    INSERT INTO mcp_auth.codes
                        (code_hash, subject, client_id, redirect_uri, challenge, resource)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, (digest(credential), user["subject"], flow["client_id"],
                      flow["redirect_uri"], flow["challenge"], resource))
        return True

    async def exchange_code(self, code, client_id, redirect_uri, challenge, resource, token, refresh_token):
        async with self.pool.connection() as conn:
            # Acquire the user lock first so approval changes and token issuance serialize.
            user = await (await conn.execute("""
                SELECT u.* FROM mcp_auth.users u JOIN mcp_auth.codes c USING (subject)
                WHERE c.code_hash = %s FOR UPDATE OF u
            """, (digest(code),))).fetchone()
            if not user or not (user["approved"] or user["email"] in self.superadmin_emails):
                return False
            consumed = await (await conn.execute("""
                DELETE FROM mcp_auth.codes
                WHERE code_hash = %s AND client_id = %s AND redirect_uri = %s
                    AND challenge = %s AND resource = %s AND expires_at > now()
                RETURNING subject
            """, (digest(code), client_id, redirect_uri, challenge, resource))).fetchone()
            if not consumed:
                return False
            await self.issue_mcp_tokens(
                conn, uuid4(), user["subject"], client_id, resource, token, refresh_token,
            )
        return True

    @staticmethod
    async def issue_mcp_tokens(conn, family_id, subject, client_id, resource, token, refresh_token):
        await conn.execute("""
            INSERT INTO mcp_auth.sessions (token_hash, subject, purpose, resource, family_id)
            VALUES (%s, %s, 'mcp', %s, %s)
        """, (digest(token), subject, resource, family_id))
        await conn.execute("""
            INSERT INTO mcp_auth.refresh_tokens (token_hash, family_id, subject, client_id, resource)
            VALUES (%s, %s, %s, %s, %s)
        """, (digest(refresh_token), family_id, subject, client_id, resource))

    async def exchange_refresh_token(self, refresh_token, client_id, resource, token, new_refresh_token):
        token_hash = digest(refresh_token)
        async with self.pool.connection() as conn:
            # Acquire the user lock first so approval changes and refresh rotation serialize.
            row = await (await conn.execute("""
                SELECT rt.family_id, rt.subject, rt.client_id, rt.resource, rt.consumed_at,
                       (rt.consumed_at > now() - make_interval(secs => %s)) AS within_grace,
                       (rt.expires_at > now()) AS active,
                       u.email, u.approved
                FROM mcp_auth.refresh_tokens rt
                JOIN mcp_auth.users u USING (subject)
                WHERE rt.token_hash = %s
                FOR UPDATE OF u, rt
            """, (REFRESH_REUSE_GRACE_SECONDS, token_hash))).fetchone()
            if not row or row["client_id"] != client_id or row["resource"] != resource:
                return False
            if row["consumed_at"] is not None and not row["within_grace"]:
                # Reuse of a rotated refresh token past the grace window revokes the token family.
                await conn.execute(
                    "DELETE FROM mcp_auth.refresh_tokens WHERE family_id = %s",
                    (row["family_id"],),
                )
                await conn.execute(
                    "DELETE FROM mcp_auth.sessions WHERE family_id = %s",
                    (row["family_id"],),
                )
                await self.write_audit(conn, {
                    "event": "mcp_refresh_token_reuse_detected",
                    "caller_subject": row["subject"],
                    "caller_email": row["email"],
                    "client_id": client_id,
                })
                return False
            if not row["active"] or not (row["approved"] or row["email"] in self.superadmin_emails):
                return False
            if row["consumed_at"] is None:
                await conn.execute(
                    "UPDATE mcp_auth.refresh_tokens SET consumed_at = now() WHERE token_hash = %s",
                    (token_hash,),
                )
            await self.issue_mcp_tokens(
                conn, row["family_id"], row["subject"], client_id, resource, token, new_refresh_token,
            )
            await self.write_audit(conn, {
                "event": "mcp_token_refreshed",
                "caller_subject": row["subject"],
                "caller_email": row["email"],
                "client_id": client_id,
                "token_fingerprint": digest(token)[:12],
            })
        return True

    async def session_user(self, token, purpose, resource):
        return await self.session_user_by_hash(digest(token), purpose, resource)

    async def session_user_by_hash(self, token_hash, purpose, resource):
        """The session's user, with ``effective_access_level``: superadmins are always full."""
        return await self.fetch("""
            SELECT u.*,
                   CASE WHEN u.email = ANY(%(admins)s) THEN 'full' ELSE u.access_level END
                       AS effective_access_level,
                   CASE WHEN u.email = ANY(%(admins)s) THEN NULL ELSE u.access_scope END
                       AS effective_access_scope
            FROM mcp_auth.sessions s JOIN mcp_auth.users u USING (subject)
            WHERE s.token_hash = %(token)s AND s.purpose = %(purpose)s AND s.resource = %(resource)s
                AND s.expires_at > now()
                AND (u.email = ANY(%(admins)s) OR (s.purpose = 'mcp' AND u.approved))
        """, {"token": token_hash, "purpose": purpose, "resource": resource,
              "admins": self._superadmin_email_list})

    async def users(self):
        async with self.pool.connection() as conn:
            return await (await conn.execute("""
                SELECT * FROM mcp_auth.users WHERE email <> ALL(%s) ORDER BY email, subject
            """, (self._superadmin_email_list,))).fetchall()

    async def email_invites(self):
        async with self.pool.connection() as conn:
            return await (await conn.execute("""
                SELECT email, access_level, access_scope FROM mcp_auth.email_invites ORDER BY email
            """)).fetchall()

    @staticmethod
    async def revoke_credentials(conn, subject):
        await conn.execute("DELETE FROM mcp_auth.codes WHERE subject = %s", (subject,))
        await conn.execute("DELETE FROM mcp_auth.sessions WHERE subject = %s", (subject,))
        await conn.execute("DELETE FROM mcp_auth.refresh_tokens WHERE subject = %s", (subject,))

    async def lock_admin(self, conn, token, resource):
        actor = await (await conn.execute("""
            SELECT u.subject, u.email FROM mcp_auth.users u
            JOIN mcp_auth.sessions s USING (subject)
            WHERE s.token_hash = %s AND s.purpose = 'admin' AND s.resource = %s
                AND s.expires_at > now() AND u.email = ANY(%s)
            FOR UPDATE OF u
        """, (digest(token), resource, self._superadmin_email_list))).fetchone()
        if not actor:
            return None
        # Check again while holding the identity lock. A concurrent logout
        # either removes the session first or waits for this change to commit.
        session = await (await conn.execute("""
            SELECT 1 FROM mcp_auth.sessions
            WHERE token_hash = %s AND expires_at > clock_timestamp() FOR UPDATE
        """, (digest(token),))).fetchone()
        return actor if session else None

    async def _lock_user(self, conn, subject):
        """An account other than a superadmin, locked for this transaction; None if absent."""
        return await (await conn.execute("""
            SELECT email, approved, access_level, access_scope, access_epoch FROM mcp_auth.users
            WHERE subject = %s AND email <> ALL(%s) FOR UPDATE
        """, (subject, self._superadmin_email_list))).fetchone()

    async def set_access(self, token, resource, subject, approved, access_level=None, access_scope=None):
        """Approve or revoke an account; approving may also set its access level (and scope).

        Approving without a level keeps the account's own (scoped for a new account).
        Revoking, re-approving a paused account, or changing its level or scope
        revokes every code, session and refresh token it holds, so nothing issued
        under the old access survives; a change of level or scope also bumps
        access_epoch, so results cached under the old access stop matching.
        """
        if access_level is not None:
            access_level, access_scope = validate_access(access_level, access_scope)
        elif access_scope is not None:
            raise ValueError("a scope needs the limited access level")
        async with self.pool.connection() as conn:
            actor = await self.lock_admin(conn, token, resource)
            if not actor:
                return False
            user = await self._lock_user(conn, subject)
            if not user:
                return True
            if approved and access_level:
                level, scope = access_level, access_scope
            else:
                level, scope = user["access_level"], user["access_scope"]
            changed = (level, scope) != (user["access_level"], user["access_scope"])
            reapproved = approved and not user["approved"]
            # Results cached under the old level or scope stop matching (cache.AccessKey).
            epoch = user["access_epoch"] + changed
            await conn.execute("""
                UPDATE mcp_auth.users SET approved = %s, access_level = %s, access_scope = %s,
                    access_epoch = %s
                WHERE subject = %s
            """, (approved, level, scope, epoch, subject))
            if not approved or changed or reapproved:
                await self.revoke_credentials(conn, subject)
            await conn.execute("DELETE FROM mcp_auth.email_invites WHERE email = %s", (user["email"],))
            record = {
                "event": "mcp_access_changed", "caller_subject": actor["subject"],
                "caller_email": actor["email"], "target_subject": subject,
                "target_email": user["email"], "approved": approved,
                "access_level": level, "access_epoch": epoch,
            }
            if scope:
                record["access_scope"] = scope
            if level != user["access_level"]:
                record["access_level_from"] = user["access_level"]
            if scope != user["access_scope"] and user["access_scope"]:
                record["access_scope_from"] = user["access_scope"]
            await self.write_audit(conn, record)
        return True

    async def set_access_level(self, token, resource, subject, access_level, access_scope=None):
        """Change an account's access level (and scope).

        A change bumps access_epoch, revokes every code, session and refresh token
        the account holds (cached results keyed on the old epoch stop matching),
        and is audited.
        """
        access_level, access_scope = validate_access(access_level, access_scope)
        async with self.pool.connection() as conn:
            actor = await self.lock_admin(conn, token, resource)
            if not actor:
                return False
            user = await self._lock_user(conn, subject)
            if not user or (user["access_level"], user["access_scope"]) == (access_level, access_scope):
                return True
            epoch = user["access_epoch"] + 1
            await conn.execute("""
                UPDATE mcp_auth.users SET access_level = %s, access_scope = %s, access_epoch = %s
                WHERE subject = %s
            """, (access_level, access_scope, epoch, subject))
            await self.revoke_credentials(conn, subject)
            record = {
                "event": "mcp_access_level_changed", "caller_subject": actor["subject"],
                "caller_email": actor["email"], "target_subject": subject,
                "target_email": user["email"], "access_level_from": user["access_level"],
                "access_level": access_level, "access_epoch": epoch,
            }
            if access_scope:
                record["access_scope"] = access_scope
            if user["access_scope"]:
                record["access_scope_from"] = user["access_scope"]
            await self.write_audit(conn, record)
        return True

    async def set_email_invite(
        self, token, resource, email, invited, access_level=DEFAULT_ACCESS_LEVEL, access_scope=None,
    ):
        if invited:
            access_level, access_scope = validate_access(access_level, access_scope)
        async with self.pool.connection() as conn:
            actor = await self.lock_admin(conn, token, resource)
            if not actor:
                return False
            if invited:
                # Inviting again with another level or scope changes the invitation.
                changed = await conn.execute("""
                    INSERT INTO mcp_auth.email_invites (email, access_level, access_scope)
                    SELECT %(email)s, %(level)s, %(scope)s::text WHERE %(email)s <> ALL(%(admins)s)
                        AND NOT EXISTS (SELECT 1 FROM mcp_auth.users WHERE email = %(email)s)
                    ON CONFLICT (email) DO UPDATE SET
                        access_level = EXCLUDED.access_level, access_scope = EXCLUDED.access_scope
                        WHERE (mcp_auth.email_invites.access_level, mcp_auth.email_invites.access_scope)
                            IS DISTINCT FROM (EXCLUDED.access_level, EXCLUDED.access_scope)
                """, {"email": email, "level": access_level, "scope": access_scope,
                      "admins": self._superadmin_email_list})
            else:
                changed = await conn.execute("DELETE FROM mcp_auth.email_invites WHERE email = %s", (email,))
            if changed.rowcount:
                record = {
                    "event": "mcp_email_invite_changed", "caller_subject": actor["subject"],
                    "caller_email": actor["email"], "target_email": email, "invited": invited,
                }
                if invited:
                    record["access_level"] = access_level
                    if access_scope:
                        record["access_scope"] = access_scope
                await self.write_audit(conn, record)
        return True

    @staticmethod
    async def write_audit(conn, record):
        await conn.execute("INSERT INTO mcp_auth.audit (record) VALUES (%s)", (Jsonb(record),))

    async def audit(self, record):
        async with self.pool.connection() as conn:
            await self.write_audit(conn, record)
