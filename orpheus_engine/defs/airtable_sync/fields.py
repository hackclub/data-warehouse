"""Pure helpers over Airtable field schemas: fingerprints, references, sensitive names.

A field's *definition* is what changes the meaning of its values: its type and,
for computed fields, the formula and the fields it reads. Its name and display
options (colors, choices, precision) are not part of the definition, so a rename
never changes a fingerprint and never pauses a table.
"""

from __future__ import annotations

import hashlib
import json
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
_SENSITIVE_PAIRS = (
    ("api", "key"), ("access", "key"), ("secret", "key"), ("private", "key"),
    ("auth", "code"), ("recovery", "code"), ("backup", "code"), ("social", "security"),
    ("card", "number"), ("account", "number"), ("routing", "number"), ("tax", "id"),
)
_TOKEN_COUNTING_WORDS = frozenset({
    "count", "earned", "balance", "usage", "used", "amount", "total", "spent", "limit",
    "cost", "number", "reward", "input", "output", "prompt", "completion", "max", "min",
    "remaining", "budget",
})


_VOCABULARY = _SENSITIVE_WORDS | {w for pair in _SENSITIVE_PAIRS for w in pair} | {"token"}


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
    for a, b in _SENSITIVE_PAIRS:
        if a in words and b in words[words.index(a) + 1:]:
            return True
    if "token" in words:
        return not any(w in _TOKEN_COUNTING_WORDS for w in words)
    return False
