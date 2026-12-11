"""How the native Airtable sync names a base's tables and columns in the warehouse.

A copy of slugify_identifier, resolve_table_names and resolve_column_names in
orpheus_engine/defs/airtable_sync/engine.py, for a base the sync has not seen
yet (no names persisted from earlier syncs). dashbored is its own project and
cannot import orpheus_engine, so
orpheus_engine_tests/test_dashbored_airtable_names.py checks that both give the
same names.
"""

from __future__ import annotations

import hashlib
import re
from typing import Iterable

MAX_IDENTIFIER_BYTES = 63
SYSTEM_COLUMNS = frozenset({"record_id", "_created_time", "_synced_at"})
RECORD_ID_COLUMN = "record_id"
_NON_IDENT_RE = re.compile(r"[^a-z0-9]+")


def _truncate_ident_bytes(name: str, max_bytes: int = MAX_IDENTIFIER_BYTES) -> str:
    encoded = name.encode("utf-8")
    if len(encoded) <= max_bytes:
        return name
    trimmed = encoded[:max_bytes]
    while trimmed:
        try:
            return trimmed.decode("utf-8").rstrip("_")
        except UnicodeDecodeError:
            trimmed = trimmed[:-1]
    return "x"


def _append_suffix_bytes(base: str, suffix: str, max_bytes: int = MAX_IDENTIFIER_BYTES) -> str:
    budget = max(1, max_bytes - len(suffix.encode("utf-8")))
    return f"{_truncate_ident_bytes(base, budget).rstrip('_')}{suffix}"


def slugify_identifier(name: str, *, fallback: str = "item", digit_prefix: str = "t_") -> str:
    slug = _NON_IDENT_RE.sub("_", (name or "").strip().lower()).strip("_")
    if not slug:
        slug = _NON_IDENT_RE.sub("_", fallback.lower()).strip("_") or "item"
    if slug[0].isdigit():
        slug = f"{digit_prefix}{slug}"
    return slug


def _short_id(airtable_id: str) -> str:
    cleaned = _NON_IDENT_RE.sub("", (airtable_id or "").lower())
    return cleaned[-6:] if len(cleaned) > 6 else (cleaned or "id")


def _resolve(entries: Iterable[tuple[str, str]], digit_prefix: str, reserved: frozenset[str]) -> dict[str, str]:
    entries = sorted(((str(i), str(n or "")) for i, n in entries if i), key=lambda x: x[0])
    used: set[str] = set(reserved)
    raw: dict[str, str] = {}
    counts: dict[str, int] = {}
    for item_id, name in entries:
        candidate = _truncate_ident_bytes(slugify_identifier(name, fallback=item_id.lower(), digit_prefix=digit_prefix))
        raw[item_id] = candidate
        counts[candidate] = counts.get(candidate, 0) + 1
    out: dict[str, str] = {}
    for item_id, _ in entries:
        candidate = raw[item_id]
        if counts[candidate] > 1 or candidate in used:
            candidate = _append_suffix_bytes(candidate, f"_{_short_id(item_id)}")
            if candidate in used:
                candidate = _append_suffix_bytes(candidate, f"_{hashlib.sha256(item_id.encode()).hexdigest()[:6]}")
        used.add(candidate)
        out[item_id] = candidate
    return out


def table_names(tables: Iterable[tuple[str, str]]) -> dict[str, str]:
    """table_id -> warehouse table name, for every (table_id, table name) of the base."""
    return _resolve(tables, "t_", frozenset())


def column_names(fields: Iterable[tuple[str, str]]) -> dict[str, str]:
    """field_id -> warehouse column name, for every (field_id, field name) of one table."""
    return _resolve(fields, "c_", SYSTEM_COLUMNS)


# Field types the sync stores as a JSONB list, or as text that can hold a JSON
# list (rollups and formulas over lists). Their first value is what a join or a
# user/email column needs; the dbt macro airtable_first takes it from either.
LIST_FIELD_TYPES = frozenset({
    "multipleRecordLinks", "multipleLookupValues", "lookup", "rollup", "multipleSelects",
    "multipleCollaborators", "multipleAttachments",
})
