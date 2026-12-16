"""API keys, the kill switch and the audit log, in the warehouse as hc_warehouse_ops.

A key is ``whops_`` plus 32 random bytes (base64url). Only its SHA-256 is
stored, in ``private.ops_api_keys`` (row-level security, no policy: only this
login reads it). The token is shown once, when the key is made.
"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable

from .schema import AUDIT_TABLE, KEYS_TABLE, SETTINGS_TABLE

TOKEN_PREFIX = "whops_"
PREFIX_LEN = 12  # "whops_" plus 6 characters: enough to tell keys apart, useless to guess

SCOPES = {
    "orchard:read": "Orchard pending reviews and sync status",
    "orchard:sample": "Read-only bounded samples of Orchard source tables (row values)",
    "orchard:write": "Orchard sync-catalog and apply-approval",
    "airtable:read": "Airtable pending reviews, status and hot bases",
    "airtable:write": "Airtable apply-approval and hot-tier changes",
    "freshness:read": "marts_ops mirror and asset freshness",
    "timeline:read": "marts_timeline mappings: pending (unmapped or drifted tables) and status",
    "timeline:write": "Apply (or dry-run) a marts_timeline mapping and recompile marts_timeline.events_for",
    "warehouse:query": "Read-only SQL against the warehouse (row values of every mirror and mart)",
    "admin": "Make, list and revoke keys; the kill switch; read the audit log",
}
# What the review agent's key gets: everything but admin and warehouse:query,
# which reads every mirror and is given to a key only by name.
DEFAULT_AGENT_SCOPES = tuple(s for s in SCOPES if s not in ("admin", "warehouse:query"))

_TOKEN_RE = re.compile(r"^whops_[A-Za-z0-9_-]{43}$")
_NAME_RE = re.compile(r"^[A-Za-z0-9 ._:@()/-]{1,100}$")


class StoreError(ValueError):
    """A request the store refuses (bad name, unknown scope, unknown key)."""


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def new_token() -> str:
    return TOKEN_PREFIX + secrets.token_urlsafe(32)


def looks_like_token(token: str) -> bool:
    return bool(_TOKEN_RE.match(token))


def validate_scopes(scopes: Any) -> list[str]:
    if not isinstance(scopes, (list, tuple)) or not scopes:
        raise StoreError("scopes must be a non-empty list")
    out = []
    for scope in scopes:
        if scope not in SCOPES:
            raise StoreError(f"unknown scope {scope!r}; known: {', '.join(SCOPES)}")
        if scope not in out:
            out.append(scope)
    return out


def validate_name(name: Any, field: str = "name") -> str:
    if not isinstance(name, str) or not _NAME_RE.match(name.strip()):
        raise StoreError(f"{field} must be 1-100 letters, digits, spaces or ._:@()/-")
    return name.strip()


@dataclass(frozen=True)
class ApiKey:
    id: int
    name: str
    prefix: str
    scopes: tuple[str, ...]
    created_by: str
    created_at: datetime | None = None
    expires_at: datetime | None = None
    last_used_at: datetime | None = None
    revoked_at: datetime | None = None
    revoked_by: str | None = None
    revoke_reason: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "prefix": self.prefix,
            "scopes": list(self.scopes),
            "created_by": self.created_by,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
            "last_used_at": self.last_used_at,
            "revoked_at": self.revoked_at,
            "revoked_by": self.revoked_by,
            "revoke_reason": self.revoke_reason,
        }


_KEY_COLS = (
    "id, name, prefix, scopes, created_by, created_at, expires_at, last_used_at, "
    "revoked_at, revoked_by, revoke_reason"
)


def _row_to_key(row: tuple) -> ApiKey:
    return ApiKey(
        id=row[0], name=row[1], prefix=row[2], scopes=tuple(row[3] or ()), created_by=row[4],
        created_at=row[5], expires_at=row[6], last_used_at=row[7], revoked_at=row[8],
        revoked_by=row[9], revoke_reason=row[10],
    )


class Store:
    """Every method opens its own short autocommit connection from ``connect``."""

    def __init__(self, connect: Callable[[str], Any]):
        self._connect = connect

    def _conn(self, purpose: str):
        conn = self._connect(f"warehouse-ops:{purpose}")
        conn.autocommit = True
        return closing(conn)

    # Keys

    def key_for_token(self, token: str) -> ApiKey | None:
        """A live key for this token, noting that it was used; None for anything else."""
        if not looks_like_token(token):
            return None
        with self._conn("auth") as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {KEYS_TABLE} SET last_used_at = now()
                WHERE token_hash = %s AND revoked_at IS NULL
                  AND (expires_at IS NULL OR expires_at > now())
                RETURNING {_KEY_COLS}
                """,
                (hash_token(token),),
            )
            row = cur.fetchone()
        return _row_to_key(row) if row else None

    def create_key(
        self,
        name: str,
        scopes: Any,
        created_by: str,
        *,
        expires_in_days: int | None = None,
    ) -> tuple[ApiKey, str]:
        name = validate_name(name)
        created_by = validate_name(created_by, "created_by")
        scope_list = validate_scopes(scopes)
        if expires_in_days is not None:
            if isinstance(expires_in_days, bool) or not isinstance(expires_in_days, int) or not 1 <= expires_in_days <= 3650:
                raise StoreError("expires_in_days must be an integer from 1 to 3650")
        token = new_token()
        with self._conn("keys") as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {KEYS_TABLE} (name, prefix, token_hash, scopes, created_by, expires_at)
                VALUES (%s, %s, %s, %s, %s,
                        CASE WHEN %s::int IS NULL THEN NULL ELSE now() + make_interval(days => %s::int) END)
                RETURNING {_KEY_COLS}
                """,
                (name, token[:PREFIX_LEN], hash_token(token), scope_list, created_by,
                 expires_in_days, expires_in_days),
            )
            key = _row_to_key(cur.fetchone())
        return key, token

    def list_keys(self) -> list[ApiKey]:
        with self._conn("keys") as conn, conn.cursor() as cur:
            cur.execute(
                f"SELECT {_KEY_COLS} FROM {KEYS_TABLE} "
                "ORDER BY revoked_at IS NOT NULL, created_at DESC"
            )
            return [_row_to_key(r) for r in cur.fetchall()]

    def add_scopes(self, key_id: int, scopes: Any) -> ApiKey:
        """Add scopes to a live key (for example new scopes after a deploy). Keeps its others."""
        scope_list = validate_scopes(scopes)
        with self._conn("keys") as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {KEYS_TABLE}
                SET scopes = ARRAY(SELECT DISTINCT unnest(scopes || %s::text[]) ORDER BY 1)
                WHERE id = %s AND revoked_at IS NULL
                RETURNING {_KEY_COLS}
                """,
                (scope_list, key_id),
            )
            row = cur.fetchone()
        if not row:
            raise StoreError(f"no live key with id {key_id}")
        return _row_to_key(row)

    def revoke_key(self, key_id: int, revoked_by: str, reason: str) -> ApiKey:
        revoked_by = validate_name(revoked_by, "revoked_by")
        with self._conn("keys") as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE {KEYS_TABLE}
                SET revoked_at = coalesce(revoked_at, now()),
                    revoked_by = coalesce(revoked_by, %s),
                    revoke_reason = coalesce(revoke_reason, %s)
                WHERE id = %s
                RETURNING {_KEY_COLS}
                """,
                (revoked_by, (reason or "")[:500], key_id),
            )
            row = cur.fetchone()
        if not row:
            raise StoreError(f"no key with id {key_id}")
        return _row_to_key(row)

    # Kill switch

    def kill_switch(self) -> dict[str, Any]:
        with self._conn("settings") as conn, conn.cursor() as cur:
            cur.execute(
                f"SELECT kill_switch_engaged, changed_at, changed_by, reason FROM {SETTINGS_TABLE} "
                "WHERE singleton"
            )
            row = cur.fetchone()
        if not row:
            # A missing row means provisioning did not finish: fail closed.
            return {"engaged": True, "changed_at": None, "changed_by": None,
                    "reason": "settings row missing; run the provisioning SQL"}
        return {"engaged": row[0], "changed_at": row[1], "changed_by": row[2], "reason": row[3]}

    def set_kill_switch(self, engaged: bool, changed_by: str, reason: str) -> dict[str, Any]:
        changed_by = validate_name(changed_by, "changed_by")
        with self._conn("settings") as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {SETTINGS_TABLE} (singleton, kill_switch_engaged, changed_at, changed_by, reason)
                VALUES (TRUE, %s, now(), %s, %s)
                ON CONFLICT (singleton) DO UPDATE SET
                    kill_switch_engaged = EXCLUDED.kill_switch_engaged,
                    changed_at = EXCLUDED.changed_at,
                    changed_by = EXCLUDED.changed_by,
                    reason = EXCLUDED.reason
                """,
                (bool(engaged), changed_by, (reason or "")[:500]),
            )
        return self.kill_switch()

    # Audit

    def audit_start(self, record: dict[str, Any]) -> None:
        """Insert the request's row before it runs. Raises if it cannot: callers fail closed."""
        with self._conn("audit") as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {AUDIT_TABLE}
                    (request_id, key_id, key_prefix, key_name, method, endpoint, target,
                     ops_run_ref, reason, outcome, http_status, detail, duration_ms, client_ip,
                     finished_at)
                VALUES (%(request_id)s, %(key_id)s, %(key_prefix)s, %(key_name)s, %(method)s,
                        %(endpoint)s, %(target)s, %(ops_run_ref)s, %(reason)s, %(outcome)s,
                        %(http_status)s, %(detail)s::jsonb, %(duration_ms)s, %(client_ip)s,
                        CASE WHEN %(outcome)s = 'started' THEN NULL ELSE now() END)
                """,
                _audit_params(record),
            )

    def audit_finish(self, request_id: str, **fields: Any) -> None:
        allowed = ("target", "ops_run_ref", "reason", "outcome", "http_status", "detail", "duration_ms")
        sets = []
        params: dict[str, Any] = {"request_id": request_id}
        for name in allowed:
            if name in fields:
                value = fields[name]
                if name == "detail":
                    value = _json(value)
                    sets.append(f"{name} = %({name})s::jsonb")
                else:
                    sets.append(f"{name} = %({name})s")
                params[name] = value
        sets.append("finished_at = now()")
        with self._conn("audit") as conn, conn.cursor() as cur:
            cur.execute(
                f"UPDATE {AUDIT_TABLE} SET {', '.join(sets)} WHERE request_id = %(request_id)s",
                params,
            )

    def audit_rows(self, *, limit: int = 100, key_id: int | None = None,
                   endpoint: str | None = None) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        where, params = [], []
        if key_id is not None:
            where.append("key_id = %s")
            params.append(key_id)
        if endpoint:
            where.append("endpoint = %s")
            params.append(endpoint)
        clause = ("WHERE " + " AND ".join(where)) if where else ""
        with self._conn("audit") as conn, conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT id, request_id, recorded_at, finished_at, key_id, key_prefix, key_name,
                       method, endpoint, target, ops_run_ref, reason, outcome, http_status,
                       detail, duration_ms, client_ip
                FROM {AUDIT_TABLE} {clause} ORDER BY id DESC LIMIT %s
                """,
                (*params, limit),
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]


def _json(value: Any) -> str:
    return json.dumps(value if value is not None else {}, default=str, sort_keys=True)


def _audit_params(record: dict[str, Any]) -> dict[str, Any]:
    params = {
        "request_id": record.get("request_id") or str(uuid.uuid4()),
        "key_id": record.get("key_id"),
        "key_prefix": record.get("key_prefix"),
        "key_name": record.get("key_name"),
        "method": record["method"],
        "endpoint": record["endpoint"],
        "target": record.get("target"),
        "ops_run_ref": record.get("ops_run_ref"),
        "reason": record.get("reason"),
        "outcome": record.get("outcome", "started"),
        "http_status": record.get("http_status"),
        "detail": _json(record.get("detail")),
        "duration_ms": record.get("duration_ms"),
        "client_ip": record.get("client_ip"),
    }
    return params
