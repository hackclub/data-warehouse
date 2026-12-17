"""Pure helpers over Airtable field schemas: fingerprints, references, sensitive names.

A field's *definition* is what changes the meaning of its values: its type and,
for computed fields, the formula and the fields it reads. Its name and display
options (colors, choices, precision) are not part of the definition, so a rename
never changes a fingerprint and never pauses a table.
"""

from __future__ import annotations

import functools
import hashlib
import json
import math
import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

# Options that change what a field's values mean.
SEMANTIC_OPTION_KEYS = (
    "formula",
    "fieldIdInLinkedTable",
    "referencedFieldIds",
    "recordLinkFieldId",
    "linkedTableId",
    # A lookup, rollup or formula's result type ({"type": …}); only its type is
    # semantic, its display options are not (see field_definition).
    "result",
)
COMPUTED_FIELD_TYPES = frozenset({
    "formula", "rollup", "multipleLookupValues", "lookup", "count",
})
SYNC_SOURCE_FIELD_TYPE = "externalSyncSource"


def _opts(raw: Mapping[str, Any]) -> Mapping[str, Any]:
    o = raw.get("options")
    return o if isinstance(o, Mapping) else {}


def field_definition(raw: Mapping[str, Any]) -> dict[str, Any]:
    """``{"type": …, <semantic option>: …}`` with list options sorted."""
    out: dict[str, Any] = {"type": raw.get("type")}
    opts = _opts(raw)
    for key in SEMANTIC_OPTION_KEYS:
        if key in opts and opts[key] is not None:
            value = opts[key]
            if key == "result":
                value = {"type": value.get("type")} if isinstance(value, Mapping) else value
                out[key] = value
                continue
            out[key] = sorted(str(v) for v in value) if isinstance(value, list) else value
    return out


def _sha(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def field_definition_fingerprint(raw: Mapping[str, Any]) -> str:
    return _sha({"id": raw.get("id"), **field_definition(raw)})


def compute_table_schema_fingerprint(fields: Iterable[Mapping[str, Any]]) -> str:
    """Fingerprint over every field's id, type and semantic options (never names)."""
    defs = sorted(
        ({"id": str(f.get("id")), **field_definition(f)} for f in fields),
        key=lambda d: d["id"],
    )
    return _sha(defs)


def compute_base_schema_fingerprint(table_fps: Iterable[tuple[str, str]]) -> str:
    return _sha(sorted([t, fp] for t, fp in table_fps))


def display_options(raw: Mapping[str, Any]) -> dict[str, Any]:
    return dict(_opts(raw))


def referenced_field_ids(raw: Mapping[str, Any]) -> list[str]:
    """Same-table fields a formula/rollup reads (``referencedFieldIds``), link field excluded."""
    opts = _opts(raw)
    link = opts.get("recordLinkFieldId")
    return [str(r) for r in (opts.get("referencedFieldIds") or []) if r and r != link]


def linked_lookup(raw: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """``(recordLinkFieldId, fieldIdInLinkedTable)`` for a lookup or rollup."""
    opts = _opts(raw)
    return (
        str(opts["recordLinkFieldId"]) if opts.get("recordLinkFieldId") else None,
        str(opts["fieldIdInLinkedTable"]) if opts.get("fieldIdInLinkedTable") else None,
    )


def is_synced_table(fields: Iterable[Mapping[str, Any]]) -> bool:
    """A table fed by an Airtable Sync carries a field of type ``externalSyncSource``."""
    return any(f.get("type") == SYNC_SOURCE_FIELD_TYPE for f in fields)


@dataclass(frozen=True)
class CatalogField:
    table_id: str
    field_id: str
    field_name: str
    field_type: str
    options: dict[str, Any] = field(default_factory=dict, hash=False, compare=False)
    definition_fingerprint: str = ""

    @classmethod
    def from_api(cls, table_id: str, raw: Mapping[str, Any]) -> "CatalogField":
        return cls(
            table_id=table_id,
            field_id=str(raw["id"]),
            field_name=str(raw.get("name") or ""),
            field_type=str(raw.get("type") or ""),
            options=display_options(raw),
            definition_fingerprint=field_definition_fingerprint(raw),
        )

    def as_raw(self) -> dict[str, Any]:
        return {"id": self.field_id, "name": self.field_name, "type": self.field_type, "options": self.options}


# --- Sensitive names ---------------------------------------------------------------------

_SENSITIVE_WORDS = frozenset({
    "password", "passwd", "passcode", "passphrase", "secret", "credential", "credentials",
    "apikey", "ssn", "otp", "totp", "privatekey", "jwt",
})
_SENSITIVE_WHOLE_NAMES = frozenset({"cookie"})
_SENSITIVE_PAIRS = (
    ("api", "key"), ("access", "key"), ("secret", "key"), ("private", "key"),
    ("auth", "code"), ("recovery", "code"), ("backup", "code"), ("social", "security"),
    ("card", "number"), ("account", "number"), ("routing", "number"), ("tax", "id"),
    ("session", "cookie"), ("set", "cookie"), ("auth", "cookie"),
    ("cookie", "header"), ("authorization", "header"),
)
_TOKEN_COUNTING_WORDS = frozenset({
    "count", "earned", "balance", "usage", "used", "amount", "total", "spent", "limit",
    "cost", "number", "reward", "input", "output", "prompt", "completion", "max", "min",
    "remaining", "budget",
})


_VOCABULARY = (
    _SENSITIVE_WORDS
    | _SENSITIVE_WHOLE_NAMES
    | {w for pair in _SENSITIVE_PAIRS for w in pair}
    | {"token"}
)


def _words(name: str) -> list[str]:
    spaced = []
    prev = ""
    for ch in str(name):
        if ch.isupper() and prev and (prev.islower() or prev.isdigit()):
            spaced.append(" ")
        spaced.append(ch)
        prev = ch
    text = "".join(spaced).lower()
    words: list[str] = []
    cur: list[str] = []
    for ch in text:
        if ch.isalnum():
            cur.append(ch)
        elif cur:
            words.append("".join(cur))
            cur = []
    if cur:
        words.append("".join(cur))
    return [w[:-1] if w.endswith("s") and w[:-1] in _VOCABULARY else w for w in words]


def is_sensitive_field_name(name: str) -> bool:
    """True when a field's name says it holds a credential or similar secret (fail-closed check)."""
    words = _words(name)
    if not words:
        return False
    joined = "".join(words)
    if any(w in _SENSITIVE_WORDS for w in words) or joined in _SENSITIVE_WORDS:
        return True
    if joined in _SENSITIVE_WHOLE_NAMES:
        return True
    for a, b in _SENSITIVE_PAIRS:
        if a in words and b in words[words.index(a) + 1:]:
            return True
    if "token" in words:
        return not any(w in _TOKEN_COUNTING_WORDS for w in words)
    return False


# --- Deterministic credential-field filter & JSONB cleaning ----------------------------
# Deterministic pattern matching + derived-field inheritance (first written for
# the retired 6-hourly raw all-bases sync), supporting both dict-shaped
# Airtable REST API fields and attribute-based field objects (including CatalogField).

_NON_CREDENTIAL_FIELD_TYPES = frozenset({
    "number", "currency", "percent", "duration", "rating", "checkbox",
    "date", "dateTime", "createdTime", "lastModifiedTime", "autoNumber",
    "count", "multipleRecordLinks", "email", "phoneNumber",
    "createdBy", "lastModifiedBy", "singleCollaborator", "multipleCollaborators",
})
# One-time codes and numeric tokens are sometimes stored as numbers, so these
# words make even a number field a credential (Milkyway "otp", Leaders Summit
# "token", found 2026-12). Singular whole-name "token" is matched without
# pluralization so currency/LLM count fields ("Tokens", "Tokens Earned", etc.)
# stay kept.
_NUMERIC_CODE_FIELD_TYPES = frozenset({"number"})
_NUMERIC_CODE_WORDS = frozenset({"otp", "totp", "2fa", "mfa", "passcode"})
_NUMERIC_CODE_WHOLE_NAMES = frozenset({"token"})
_PASSWORD_WORDS = frozenset({"password", "passwd", "passcode", "passphrase", "passkey"})
_PASS_WORD = "pass"
_NETWORK_WORDS = frozenset({"wifi", "wlan", "network"})
_ABOUT_A_CREDENTIAL_WORDS = frozenset({
    "expires", "expiry", "expiration", "expired", "attempt", "attempts",
    "scope", "scopes", "type", "clicked", "needs", "verified", "sent",
    "requested", "enabled", "modified",
})
_HASH_WORDS = frozenset({"hash", "hashed", "sha", "digest", "encrypted", "ciphertext"})
_CREDENTIAL_WORDS = frozenset({
    "otp", "totp", "2fa", "mfa", "jwt", "credential", "apikey", "accesstoken",
    "refreshtoken", "authtoken", "sessiontoken", "bearer",
})
_CREDENTIAL_WHOLE_NAMES = frozenset({"secret", "webhook", "cookie"})
_AUTH_WORD = "auth"
_AUTH_NOT_CREDENTIAL_WORDS = frozenset({
    "id", "email", "flow", "status", "provider", "method", "started",
    "finished", "completed", "linked", "account", "user", "username",
})
_CREDENTIAL_PAIRS = frozenset({
    ("api", "secret"), ("client", "secret"), ("secret", "code"),
    ("verification", "code"), ("verify", "code"), ("auth", "code"), ("login", "code"),
    ("magic", "code"), ("access", "code"), ("code", "verifier"),
    ("magic", "link"), ("login", "link"), ("reset", "link"), ("auth", "link"),
    ("oauth", "state"),
    ("webhook", "url"),
    ("session", "cookie"), ("set", "cookie"), ("auth", "cookie"),
    ("cookie", "header"), ("authorization", "header"),
})
_KEY_QUALIFIERS = frozenset({
    "api", "access", "secret", "private", "auth", "voter", "license", "stream",
    "signing", "encryption", "ssh", "activation", "product", "host",
    "game", "steam", "mc", "minecraft",
    "airtable", "hackatime", "wakatime", "github", "slack", "openai",
    "anthropic", "stripe", "hcb", "loops", "fillout", "twilio", "sendgrid",
    "shipstation", "zenventory",
})
_TOKEN_WORD = "token"
_CREDENTIAL_TOKEN_COUNTING_WORDS = frozenset({
    "count", "earned", "earn", "balance", "usage", "used", "use",
    "amount", "total", "spent", "spend", "limit", "cost",
    "price", "number", "num", "awarded", "award", "reward",
    "input", "output", "prompt", "completion", "per", "max", "min", "remaining",
    "left", "given", "granted", "bonus", "estimate", "estimated", "budget",
})
_CAMEL_RE = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
_WORD_SPLIT_RE = re.compile(r"[^a-z0-9]+")
_SINGULAR = {
    "passwords": "password", "passcodes": "passcode", "passphrases": "passphrase",
    "passkeys": "passkey", "passes": "pass", "secrets": "secret",
    "credentials": "credential", "apikeys": "apikey",
    "keys": "key", "codes": "code", "links": "link", "tokens": "token",
    "cookies": "cookie", "headers": "header",
    "otps": "otp", "jwts": "jwt", "counts": "count", "totals": "total",
    "limits": "limit", "costs": "cost", "rewards": "reward", "awards": "award",
}
_DERIVED_FIELD_TYPES = frozenset({"multipleLookupValues", "lookup", "rollup", "formula", "aiText"})
_LINK_FIELD_TYPE = "multipleRecordLinks"


def _jsonb_safe(value: Any) -> Any:
    """Make every value Postgres text/jsonb can store: drop NULs, replace lone UTF-16 surrogates, and clear non-finite floats."""
    if isinstance(value, str):
        value = value.replace("\x00", "")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError:
            value = value.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Mapping):
        return {_jsonb_safe(k): _jsonb_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonb_safe(v) for v in value]
    return value


def _clean_field_value(value: Any) -> Any:
    """Normalize an Airtable cell value for Postgres JSONB/scalar storage."""
    if isinstance(value, Mapping):
        if "specialValue" in value or "error" in value:
            return None
    return _jsonb_safe(value)


jsonb_safe = _jsonb_safe
clean_field_value = _clean_field_value


def _field_name_words(name: str) -> list[str]:
    spaced = _CAMEL_RE.sub(" ", str(name))
    words = [w for w in _WORD_SPLIT_RE.split(spaced.lower()) if w]
    joined: list[str] = []
    for w in words:
        if w == "fi" and joined and joined[-1] == "wi":
            joined[-1] = "wifi"
        else:
            joined.append(_SINGULAR.get(w, w))
    return joined


def _has_ordered_pair(words: list[str], first: str, second: str) -> bool:
    return first in words and second in words[words.index(first) + 1:]


@functools.lru_cache(maxsize=131072)
def is_credential_field_name(name: str, field_type: str | None = None) -> bool:
    """True when an Airtable field's name says it holds a credential and its type can hold one."""
    if field_type in _NUMERIC_CODE_FIELD_TYPES:
        raw_norm = str(name).strip().lower()
        if raw_norm in _NUMERIC_CODE_WHOLE_NAMES:
            return True
        words = _field_name_words(name)
        return (
            (any(w in _NUMERIC_CODE_WORDS for w in words) or "".join(words) in _NUMERIC_CODE_WORDS)
            and not any(w in _ABOUT_A_CREDENTIAL_WORDS for w in words)
            and not (len(words) > 1 and words[-1] == "at")
        )
    if field_type in _NON_CREDENTIAL_FIELD_TYPES:
        return False
    words = _field_name_words(name)
    if not words:
        return False
    if any(w in _PASSWORD_WORDS for w in words):
        return True
    if _PASS_WORD in words and any(w in _NETWORK_WORDS for w in words):
        return True
    if any(w in _ABOUT_A_CREDENTIAL_WORDS for w in words) or (len(words) > 1 and words[-1] == "at"):
        return False
    if any(w in _HASH_WORDS for w in words):
        return False
    joined = "".join(words)
    if any(w in _CREDENTIAL_WORDS for w in words) or joined in _CREDENTIAL_WORDS:
        return True
    if joined in _CREDENTIAL_WHOLE_NAMES:
        return True
    if any(_has_ordered_pair(words, a, b) for a, b in _CREDENTIAL_PAIRS):
        return True
    if "key" in words and any(q in words[: len(words) - words[::-1].index("key") - 1] for q in _KEY_QUALIFIERS):
        return True
    if _AUTH_WORD in words and not any(w in _AUTH_NOT_CREDENTIAL_WORDS for w in words):
        return True
    if _TOKEN_WORD in words:
        return not any(w in _CREDENTIAL_TOKEN_COUNTING_WORDS for w in words)
    return False


def _field_name_of(field_obj: Any) -> str:
    if isinstance(field_obj, Mapping):
        return str(field_obj.get("name") or "")
    if isinstance(field_obj, CatalogField):
        return field_obj.field_name
    return str(getattr(field_obj, "name", "") or "")


def _field_type_of(field_obj: Any) -> str | None:
    if isinstance(field_obj, Mapping):
        t = field_obj.get("type")
        return str(t) if t is not None else None
    if isinstance(field_obj, CatalogField):
        return field_obj.field_type or None
    t = getattr(field_obj, "type", None)
    return str(t) if t is not None else None


def _field_options_of(field_obj: Any) -> Any:
    if isinstance(field_obj, Mapping):
        return field_obj.get("options")
    return getattr(field_obj, "options", None)


def _field_option(options: Any, snake: str, camel: str) -> Any:
    if options is None:
        return None
    if isinstance(options, Mapping):
        return options.get(camel, options.get(snake))
    return getattr(options, snake, getattr(options, camel, None))


def _effective_field_type(field_obj: Any) -> str | None:
    options = _field_options_of(field_obj)
    result = _field_option(options, "result", "result")
    if isinstance(result, Mapping):
        result_type = result.get("type")
    else:
        result_type = getattr(result, "type", None)
    return str(result_type) if result_type else _field_type_of(field_obj)


def _source_field_ids(field_obj: Any) -> list[str]:
    options = _field_options_of(field_obj)
    link_id = _field_option(options, "record_link_field_id", "recordLinkFieldId")
    ids: list[str] = []
    looked_up = _field_option(options, "field_id_in_linked_table", "fieldIdInLinkedTable")
    if looked_up:
        ids.append(str(looked_up))
    for ref in _field_option(options, "referenced_field_ids", "referencedFieldIds") or []:
        if ref and ref != link_id and str(ref) not in ids:
            ids.append(str(ref))
    return ids


def credential_field_ids(fields_by_id: Mapping[str, Any]) -> frozenset[str]:
    """Ids of a base's fields whose values are left out because they hold or inherit credentials.

    Supports dict-shaped Airtable REST API field objects, ``CatalogField`` instances,
    and attribute-based pyairtable field objects.
    """
    memo: dict[str, bool] = {}
    visiting: set[str] = set()

    def is_credential(field_id: str) -> bool:
        if field_id in memo:
            return memo[field_id]
        field_obj = fields_by_id.get(field_id)
        if field_obj is None or field_id in visiting:
            return False
        visiting.add(field_id)
        name = _field_name_of(field_obj)
        field_type = _field_type_of(field_obj)
        if field_type in _DERIVED_FIELD_TYPES or field_type == _LINK_FIELD_TYPE:
            result = is_credential_field_name(name)
        else:
            result = is_credential_field_name(name, _effective_field_type(field_obj))
        if not result and field_type in _DERIVED_FIELD_TYPES:
            result = any(carries_credential(src) for src in _source_field_ids(field_obj))
        visiting.discard(field_id)
        memo[field_id] = result
        return result

    def carries_credential(field_id: str) -> bool:
        if not is_credential(field_id):
            return False
        field_obj = fields_by_id[field_id]
        if _field_type_of(field_obj) == _LINK_FIELD_TYPE:
            return True
        return _effective_field_type(field_obj) not in _NON_CREDENTIAL_FIELD_TYPES

    return frozenset(fid for fid in fields_by_id if is_credential(fid))


def derived_excluded_field_ids(
    fields_by_id: Mapping[str, Any],
    seed_excluded_ids: Iterable[str],
) -> frozenset[str]:
    """Return ``seed_excluded_ids`` plus every derived field that transitively reads one."""
    seeds = {str(fid) for fid in seed_excluded_ids if fid}
    if not seeds:
        return frozenset()
    memo: dict[str, bool] = {}
    visiting: set[str] = set()

    def is_tainted(field_id: str) -> bool:
        if field_id in memo:
            return memo[field_id]
        if field_id in seeds:
            memo[field_id] = True
            return True
        field_obj = fields_by_id.get(field_id)
        if field_obj is None or field_id in visiting:
            return False
        visiting.add(field_id)
        result = False
        if _field_type_of(field_obj) in _DERIVED_FIELD_TYPES:
            result = any(is_tainted(src) for src in _source_field_ids(field_obj))
        visiting.discard(field_id)
        memo[field_id] = result
        return result

    return frozenset(fid for fid in fields_by_id if is_tainted(fid)) | seeds


def propagate_approval_exclusions(
    fields_by_id: Mapping[str, Any],
    excluded_ids: Iterable[str],
    redacted_ids: Iterable[str] = (),
) -> frozenset[str]:
    """Expand explicit approval exclusions to cover derived fields that read excluded or redacted fields.

    - Any derived field (formula/lookup/rollup) transitively reading an excluded field is excluded.
    - Any derived field transitively reading a ``redact_regex`` field is excluded unless that
      derived field itself carries its own ``redact_regex`` rule (since Airtable computes
      derived fields over raw unredacted values).
    """
    excl = derived_excluded_field_ids(fields_by_id, excluded_ids)
    redacted_set = {str(fid) for fid in redacted_ids if fid} - excl
    if not redacted_set:
        return excl
    tainted_by_redacted = derived_excluded_field_ids(fields_by_id, redacted_set) - redacted_set
    return excl | tainted_by_redacted
