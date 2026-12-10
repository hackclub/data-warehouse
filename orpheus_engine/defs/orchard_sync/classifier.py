"""Fail-closed table and column classifier for Orchard Postgres mirrors.

Excludes framework/migration/queue noise tables, credential-only tables, and
credential-bearing columns before any row is read from a source database.
Word-splitting and credential-matching rules stay aligned with
``orpheus_engine.defs.airtable_raw_all_bases.definitions`` and
``orpheus_engine.defs.secret_columns.inventory``.
"""

from __future__ import annotations

import functools
import re
from dataclasses import dataclass

_SYSTEM_SCHEMAS = frozenset({
    "pg_catalog",
    "information_schema",
    "pg_toast",
})

_PLATFORM_INTERNAL_SCHEMAS = frozenset({
    "_orchard",
    "repack",
    "pgbouncer",
    "pg_partman",
})

_FRAMEWORK_EXACT_TABLES = frozenset({
    "schema_migrations",
    "ar_internal_metadata",
    "_prisma_migrations",
    "alembic_version",
    "flyway_schema_history",
    "knex_migrations",
    "knex_migrations_lock",
    "drizzle_migrations",
    "__drizzle_migrations",
    "goose_db_version",
    "good_jobs",
    "que_jobs",
    "que_lockers",
    "que_values",
    "oban_jobs",
    "oban_peers",
    "delayed_jobs",
    "pghero_query_stats",
    "pghero_space_stats",
})

_FRAMEWORK_TABLE_PREFIXES = (
    "solid_queue_",
    "solid_cache_",
    "solid_cable_",
    "good_job_",
    "pg_temp_",
    "pg_toast_",
    "__orchard_stage_",
)

# Tables whose purpose is holding sessions, OAuth grants, API keys, or login
# tokens (matching secret_columns/inventory.py).
_CREDENTIAL_EXACT_TABLES = frozenset({
    "session",
    "sessions",
    "user_sessions",
    "lookout_sessions",
    "oauth_access_tokens",
    "oauth_access_grants",
    "oauth_applications",
    "oauth_states",
    "oauth_tokens",
    "api_keys",
    "admin_api_keys",
    "access_tokens",
    "refresh_tokens",
    "verification_tokens",
    "verificationtoken",
    "one_time_passwords",
    "sign_in_tokens",
    "magic_links",
    "magic_link_tokens",
    "password_resets",
    "password_reset_tokens",
    "reset_tokens",
    "remember_tokens",
    "personal_access_tokens",
    "report_review_tokens",
    "mcp_oauth_clients",
    "jwt_denylist",
    "email_verification_requests",
    "verification",
    "verifications",
})

_PASSWORD_WORDS = frozenset({"password", "passcode", "passphrase", "passkey", "passwd"})
_PASS_WORD = "pass"
_NETWORK_WORDS = frozenset({"wifi", "wlan", "network"})

_ABOUT_A_CREDENTIAL_WORDS = frozenset({
    "expires", "expiry", "expiration", "expired", "attempt", "attempts",
    "scope", "scopes", "type", "clicked", "needs", "verified", "sent",
    "requested", "enabled", "modified", "length", "prefix", "hint",
})

_CREDENTIAL_WORDS = frozenset({
    "otp", "totp", "2fa", "mfa", "jwt", "credential", "apikey",
    "accesstoken", "refreshtoken", "authtoken", "sessiontoken",
    "idtoken", "bearer", "cookie", "cookies",
})

_CREDENTIAL_WHOLE_NAMES = frozenset({"secret", "webhook", "salt"})

_AUTH_WORD = "auth"
_AUTH_NOT_CREDENTIAL_WORDS = frozenset({
    "id", "email", "flow", "status", "provider", "method", "started",
    "finished", "completed", "linked", "account", "user", "username",
    "level", "role", "uid", "sub", "subject",
})

_CREDENTIAL_PAIRS = frozenset({
    ("api", "secret"),
    ("client", "secret"),
    ("webhook", "secret"),
    ("webhook", "url"),
    ("secret", "code"),
    ("secret", "key"),
    ("verification", "code"),
    ("verify", "code"),
    ("auth", "code"),
    ("login", "code"),
    ("magic", "code"),
    ("access", "code"),
    ("code", "verifier"),
    ("magic", "link"),
    ("login", "link"),
    ("reset", "link"),
    ("auth", "link"),
    ("oauth", "state"),
    ("private", "key"),
    ("signing", "key"),
    ("encryption", "key"),
    ("recovery", "code"),
    ("backup", "code"),
    ("session", "data"),
    ("session", "secret"),
})

_KEY_QUALIFIERS = frozenset({
    "api", "access", "secret", "private", "auth", "voter", "license",
    "stream", "signing", "encryption", "ssh", "activation", "product",
    "host", "master", "service", "consumer", "webhook", "game", "steam",
    "mc", "minecraft", "airtable", "hackatime", "wakatime", "github",
    "slack", "openai", "anthropic", "stripe", "hcb", "loops", "fillout",
    "twilio", "sendgrid", "shipstation", "zenventory", "r2", "s3", "aws",
})

_TOKEN_WORD = "token"
_TOKEN_COUNTING_WORDS = frozenset({
    "count", "earned", "earn", "balance", "usage", "used", "use",
    "amount", "total", "spent", "spend", "limit", "cost", "price",
    "number", "num", "awarded", "award", "reward", "input", "output",
    "prompt", "completion", "per", "max", "min", "remaining", "left",
    "given", "granted", "bonus", "estimate", "estimated", "budget",
})

_NON_CREDENTIAL_PG_TYPES = frozenset({
    "boolean",
    "smallint",
    "integer",
    "bigint",
    "real",
    "double precision",
    "numeric",
    "date",
    "timestamp without time zone",
    "timestamp with time zone",
    "time without time zone",
    "time with time zone",
    "interval",
})

_CAMEL_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_WORD_SPLIT_RE = re.compile(r"[^a-z0-9]+")
_TYPE_MOD_RE = re.compile(r"\([^)]*\)")
_SINGULAR = {
    "passwords": "password",
    "passcodes": "passcode",
    "passphrases": "passphrase",
    "passkeys": "passkey",
    "passes": "pass",
    "secrets": "secret",
    "credentials": "credential",
    "apikeys": "apikey",
    "keys": "key",
    "codes": "code",
    "links": "link",
    "tokens": "token",
    "sessions": "session",
    "otps": "otp",
    "jwts": "jwt",
    "counts": "count",
    "totals": "total",
    "limits": "limit",
    "costs": "cost",
    "rewards": "reward",
    "awards": "award",
}


@dataclass(frozen=True)
class TableDecision:
    include: bool
    reason: str | None = None


@dataclass(frozen=True)
class ColumnDecision:
    include: bool
    reason: str | None = None


def _name_words(name: str) -> tuple[str, ...]:
    spaced = _CAMEL_RE.sub(" ", str(name))
    words = [w for w in _WORD_SPLIT_RE.split(spaced.lower()) if w]
    joined: list[str] = []
    for w in words:
        if w == "fi" and joined and joined[-1] == "wi":
            joined[-1] = "wifi"
        else:
            joined.append(_SINGULAR.get(w, w))
    return tuple(joined)


def _has_ordered_pair(words: tuple[str, ...], first: str, second: str) -> bool:
    try:
        idx = words.index(first)
    except ValueError:
        return False
    return second in words[idx + 1 :]


def classify_table(schema_name: str, table_name: str) -> TableDecision:
    """Decide whether a source Postgres table should be mirrored."""
    schema_lower = schema_name.lower()
    if schema_lower in _SYSTEM_SCHEMAS or schema_lower.startswith(("pg_temp_", "pg_toast_")):
        return TableDecision(False, "system_schema")
    if schema_lower in _PLATFORM_INTERNAL_SCHEMAS:
        return TableDecision(False, "platform_internal_schema")

    table_lower = table_name.lower()
    if table_lower in _FRAMEWORK_EXACT_TABLES or table_lower.startswith(_FRAMEWORK_TABLE_PREFIXES):
        return TableDecision(False, "framework_or_queue_table")
    if table_lower in _CREDENTIAL_EXACT_TABLES:
        return TableDecision(False, "credential_table")
    return TableDecision(True)


def normalize_pg_base_type(pg_type: str) -> str:
    """Strip parenthesized modifiers while preserving multi-word Postgres type names."""
    return " ".join(_TYPE_MOD_RE.sub("", pg_type).split()).lower()


def _has_word_or_bigram(words: tuple[str, ...], candidates: frozenset[str]) -> bool:
    if any(w in candidates for w in words):
        return True
    if "".join(words) in candidates:
        return True
    return any((words[i] + words[i + 1]) in candidates for i in range(len(words) - 1))


def _is_metadata_about_credential(words: tuple[str, ...]) -> bool:
    """True when the trailing word describes metadata about a credential rather than its value."""
    if len(words) < 2:
        return False
    if words[-1] == "at":
        return True
    if words[-1] in _ABOUT_A_CREDENTIAL_WORDS:
        return True
    # e.g. password_reset_sent_at handled above; handle patterns like key_expires_in / token_scope_list
    if len(words) >= 2 and words[-2] in _ABOUT_A_CREDENTIAL_WORDS and words[-1] in {"in", "by", "on", "id", "list"}:
        return True
    return False


@functools.lru_cache(maxsize=65536)
def classify_column(
    table_name: str,
    column_name: str,
    pg_type: str = "text",
) -> ColumnDecision:
    """Decide whether a column is safe to copy into the warehouse.

    Fail-closed on password, token, secret, OTP, cookie, private-key, and
    credential columns while keeping timestamps, booleans, counts, and
    auth-provider metadata intact.
    """
    base_type = normalize_pg_base_type(pg_type)
    if base_type in _NON_CREDENTIAL_PG_TYPES:
        return ColumnDecision(True)

    words = _name_words(column_name)
    if not words:
        return ColumnDecision(True)

    # Trailing metadata attributes (e.g. token_expires_at, api_key_prefix, key_hint)
    # are safe, whereas leading adjectives (e.g. verified_token, sent_password) are not.
    if _is_metadata_about_credential(words):
        return ColumnDecision(True)

    # Password columns are excluded even when hashed, encrypted, or split (pass_code).
    if _has_word_or_bigram(words, _PASSWORD_WORDS):
        return ColumnDecision(False, "password_column")

    if _PASS_WORD in words and any(w in _NETWORK_WORDS for w in words):
        return ColumnDecision(False, "network_pass_column")

    if _has_word_or_bigram(words, _CREDENTIAL_WORDS):
        return ColumnDecision(False, "credential_word")

    if "secret" in words and not any(w in _TOKEN_COUNTING_WORDS for w in words):
        return ColumnDecision(False, "secret_column")

    if len(words) == 1 and words[0] in _CREDENTIAL_WHOLE_NAMES:
        return ColumnDecision(False, "credential_whole_name")

    if any(_has_ordered_pair(words, a, b) for a, b in _CREDENTIAL_PAIRS):
        return ColumnDecision(False, "credential_pair")

    if "key" in words and any(w in _KEY_QUALIFIERS for w in words):
        return ColumnDecision(False, "qualified_key")

    if _TOKEN_WORD in words and not any(w in _TOKEN_COUNTING_WORDS for w in words):
        return ColumnDecision(False, "token_column")

    if _AUTH_WORD in words and not any(w in _AUTH_NOT_CREDENTIAL_WORDS for w in words):
        return ColumnDecision(False, "auth_credential_column")

    # On session / verification / OTP tables, drop opaque value/code/bearer columns.
    table_words = _name_words(table_name)
    if "session" in table_words and words in (("sid",), ("token",), ("data",), ("sess",)):
        return ColumnDecision(False, "session_payload_column")
    if ("verification" in table_words or "otp" in table_words) and words in (("value",), ("code",), ("token",)):
        return ColumnDecision(False, "verification_payload_column")

    return ColumnDecision(True)
