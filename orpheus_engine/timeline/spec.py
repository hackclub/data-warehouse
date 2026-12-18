"""The timeline mapping document: a versioned JSON spec with no SQL in it.

One document per program. Each source is a warehouse table (``schema.table``)
or, for a reviewed cross-source join, the table an adapter in
:mod:`orpheus_engine.timeline.adapters` reads its facts from::

    {
      "spec_version": 2,
      "program": "macondo",
      "sources": {
        "base_orchard_macondo.projects": {
          "key": "id",
          "entities": {"user_ref": "user_id", "project_ref": "id"},
          "events": {"project_created": {"at": "created_at", "actor_ref": "user_id"}}
        },
        "base_orchard_ari.Review": {
          "adapter": "macondo_ari_reviews",
          "entities": {"user_ref": "user_id", "project_ref": "project_id",
                       "refs": {"ship_id": "ship_id"}},
          "events": {"review_decided": {
            "at": "createdAt",
            "summary": {"outcome": {"column": "decision", "values": ["changes", "approved"]}}
          }}
        }
      },
      "participants": {"relation": "base_orchard_macondo.users", "key": "id", "email": "email"}
    }

``email`` on ``marts_timeline.events`` is the **actor's** email — the person
who performed the action that caused the event to be emitted (e.g. the reviewer
for a review or spot check, the submitter for a submission) — written as
``lower(btrim(email))``, empty as NULL, the form
``marts_unified.hack_clubbers.email`` uses. If the actor cannot be reliably
identified, ``email`` is NULL: it never falls back to ``user_ref`` (whoever the
event happened to).

``participants`` (optional) names the program's user table: ``key`` is the
program user ID and ``email`` their address. For each event, ``email`` is
resolved in this order (stopping at the first rule that applies):

1. Event-level ``email`` (``"email": "col"``): an email column on the source or
   adapter row holding the actor's address directly.
2. Event-level ``email_ref`` (``"email_ref": "col"``): an actor ID column on
   the source or adapter row, looked up in ``participants`` (useful when the
   actor ID is not mapped to ``actor_ref``).
3. Event-level ``email_via``: one link object or a list of up to three links
   through a parent row (same format as ``participant_via`` below), when the
   actor is reached only through a parent row (e.g. a shipment's submitter
   through its project). At most one of ``email``, ``email_ref`` and
   ``email_via`` may be set on an event.
4. The event's ``actor_ref`` (event-level ``actor_ref`` or source-level
   ``entities.actor_ref``), looked up in ``participants`` when set.
5. Source-level ``entities.email``: an email column on the source row when
   every event on that source is performed by that address.
6. Source-level ``participant_via``: indirect parent link(s) when every
   remaining event on that source is performed by the linked person.
7. Otherwise NULL.

For an indirect link (``email_via`` or ``participant_via``)::

    "email_via": {"relation": "base_orchard_fabricate.projects", "key": "id",
                  "ref": "project_id", "user_ref": "user_id"}

The source's ``ref`` column is matched to the parent's ``key``; the parent's
``user_ref`` column is then looked up in ``participants``, or the parent's
``email`` column is used as it is (exactly one of the two). With
``"ref_shape": "single_element_array"`` the ref is a ``jsonb`` array (an
Airtable link field) and only a one-element array links. A ref that matches no
parent row or more than one gives a NULL email: an uncertain match is never
guessed. A list of up to three links is tried in order (the first non-NULL
email wins); each parent is gated on its own, so a parent the reader cannot
read is skipped and the next link still applies. The link only sets ``email``;
``user_ref`` and ``actor_ref`` stay as mapped. An adapter source cannot name
``email_via`` or ``participant_via``.

Everything named here is a column name, a kind or a short label, checked by
pattern; :func:`plan` turns a document into the column requirements the live
check (``catalog.resolve``) and the compiler use. ``from_legacy`` converts the
experiment's version 1 document (``experiments/one_off_timeline``).
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from typing import Any

from .adapters import (
    ADAPTERS,
    BOOLEAN,
    DATE,
    FAMILIES,
    JSONB,
    KEYLIKE,
    LEGACY_ADAPTER_NAMES,
    NUMBER,
    TEXT,
    TIMESTAMP,
    TIMESTAMPTZ,
    Adapter,
)

SPEC_VERSION = 2
MAX_SOURCES = 100
MAX_EVENTS = 400

PROGRAM_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
KIND_RE = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
REF_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,30}$")
COLUMN_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
SCHEMA_RE = re.compile(r"^(base|derived)_[a-z0-9_]{1,58}$")
TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")
LABEL_RE = re.compile(r"^[A-Za-z0-9_.-]{1,40}$")
UNIT_RE = re.compile(r"^[a-z][a-z_]{0,19}$")
# Schemas a mapping may never read, checked here rather than left to the client
# or the reviewer. Each family is the schema itself and every schema named
# <family>_...: HCB, Slack and finance data (and what dbt derives from them) are
# not program events. It covers the base_/derived_ schemas in
# orpheus_engine.defs.warehouse_access.reconcile.DENIED_SCHEMAS (that module is
# not in the warehouse_ops image; test_marts_timeline.py checks the two agree).
TIMELINE_DENIED_SCHEMA_FAMILIES: tuple[str, ...] = (
    "base_hcb",
    "derived_hcb",
    "base_slack",
    "base_finance",
    "derived_finance",
    "base_quickbooks",
)

ENTITY_FIELDS = ("user_ref", "project_ref", "actor_ref")
EMAIL_FAMILIES = (TEXT,)
# How a participant_via ref holds the parent key: the value itself, or a jsonb
# array that links when it has exactly one element (an Airtable link field).
REF_SHAPES = {"value": KEYLIKE, "single_element_array": (JSONB,)}
# A source tries at most this many participant_via links; the compiler emits a
# query per readable subset of them (2**MAX_VIAS at most).
MAX_VIAS = 3


class SpecError(ValueError):
    """The mapping document is invalid. The message names the field."""


def require(condition: Any, message: str) -> None:
    if not condition:
        raise SpecError(message)


def _keys(obj: Any, where: str, required: set[str], optional: set[str] = frozenset()) -> dict:
    require(isinstance(obj, dict), f"{where} must be an object")
    missing = required - obj.keys()
    extra = obj.keys() - required - optional
    require(not missing, f"{where} is missing {', '.join(sorted(missing))}")
    require(not extra, f"{where} has unknown field(s) {', '.join(sorted(extra))}")
    return obj


def _column(value: Any, where: str) -> str:
    require(isinstance(value, str) and COLUMN_RE.match(value), f"{where} must be a column name")
    return value


def unique_keys(pairs: list[tuple[str, Any]]) -> dict:
    """``json.loads(..., object_pairs_hook=unique_keys)`` refuses duplicate keys."""
    result = dict(pairs)
    require(len(pairs) == len(result), "duplicate JSON key")
    return result


def loads(text: str) -> dict:
    try:
        doc = json.loads(text, object_pairs_hook=unique_keys)
    except ValueError as exc:
        raise SpecError(f"not valid JSON: {exc}") from None
    require(isinstance(doc, dict), "the mapping must be a JSON object")
    return doc


def canonical(doc: dict) -> str:
    return json.dumps(doc, sort_keys=True, separators=(",", ":"))


def sha256(doc: dict) -> str:
    return hashlib.sha256(canonical(doc).encode()).hexdigest()


def types_of(families: tuple[str, ...]) -> set[str]:
    """The PostgreSQL base type names in these families."""
    return set().union(*(FAMILIES[f] for f in families)) if families else set()


def timeline_denied(schema: str) -> bool:
    """Whether a mapping is refused for reading ``schema``."""
    schema = schema.lower()
    return any(schema == f or schema.startswith(f + "_") for f in TIMELINE_DENIED_SCHEMA_FAMILIES)


def split_relation(name: Any, where: str = "source") -> tuple[str, str]:
    require(isinstance(name, str), f"{where} must be schema.table")
    schema, dot, table = name.partition(".")
    require(dot and SCHEMA_RE.match(schema) and TABLE_RE.match(table),
            f"{where} {name!r} must be schema.table in a base_* or derived_* schema")
    require(not timeline_denied(schema), f"{where} {name!r}: the timeline never reads {schema}")
    return schema, table


@dataclass(frozen=True)
class Event:
    kind: str
    at: str | None
    day: str | None
    actor_ref: str | None
    when: tuple[str, str] | None  # (test, column)
    quantity: tuple[str, str] | None  # (column, unit)
    outcome: tuple[str, tuple[str, ...]] | None  # (column, values)
    email: str | None = None  # direct actor email column on this event's row
    email_ref: str | None = None  # actor ID column looked up in participants
    email_via: tuple[Via, ...] = ()  # indirect actor link(s) through a parent row
    email_fallback: str | None = None  # fallback actor email column when participants lookup is NULL

    def columns(self) -> list[tuple[str, tuple[str, ...]]]:
        """Each column this event reads and the type families it may have (empty: any)."""
        cols: list[tuple[str, tuple[str, ...]]] = []
        if self.at:
            cols.append((self.at, (TIMESTAMP, TIMESTAMPTZ)))
        if self.day:
            cols.append((self.day, (DATE, TEXT)))
        if self.actor_ref:
            cols.append((self.actor_ref, KEYLIKE))
        if self.email:
            cols.append((self.email, EMAIL_FAMILIES))
        if self.email_ref:
            cols.append((self.email_ref, KEYLIKE))
        for via in self.email_via:
            cols.append((via.ref, REF_SHAPES[via.shape]))
        if self.email_fallback:
            cols.append((self.email_fallback, EMAIL_FAMILIES))
        if self.when:
            test, col = self.when
            cols.append((col, {"positive": (NUMBER,), "is_true": (BOOLEAN,), "not_null": ()}[test]))
        if self.quantity:
            cols.append((self.quantity[0], (NUMBER,)))
        if self.outcome:
            cols.append((self.outcome[0], (TEXT,)))
        return cols


@dataclass(frozen=True)
class Via:
    """An indirect participant link: the source's ``ref`` column names one row of ``relation``."""

    relation: str  # schema.table
    schema: str
    table: str
    key: str  # the parent's column the ref matches
    ref: str  # the source's column
    shape: str  # a REF_SHAPES name
    user_ref: str | None  # the parent's participant ID column (looked up in participants)
    email: str | None  # or the parent's own email column

    def columns(self) -> dict[str, tuple[str, ...]]:
        """The parent columns read and their allowed types."""
        cols = {self.key: tuple(sorted(types_of(KEYLIKE)))}
        if self.user_ref:
            cols[self.user_ref] = tuple(sorted(types_of(KEYLIKE)))
        if self.email:
            cols[self.email] = tuple(sorted(types_of(EMAIL_FAMILIES)))
        return cols


@dataclass(frozen=True)
class Source:
    name: str  # schema.table, as keyed in the document
    schema: str
    table: str
    adapter: Adapter | None
    key: str
    entities: dict[str, str]  # user_ref/project_ref/actor_ref -> column
    refs: dict[str, str]  # extra ref name -> column
    events: tuple[Event, ...]
    email: str | None = None  # a column on the source's own rows with the actor's email (every event)
    vias: tuple[Via, ...] = ()  # indirect actor links through a parent row, tried in order

    def columns(self) -> dict[str, tuple[str, ...]]:
        cols: dict[str, set[str] | None] = {}

        def need(col: str, families: tuple[str, ...]) -> None:
            if not families:
                cols.setdefault(col, None)
                return
            current = cols.get(col)
            fams = types_of(families)
            cols[col] = fams if current is None else (current & fams)
            require(cols[col], f"{self.name}.{col} is used in ways no one type allows")

        need(self.key, KEYLIKE)
        for col in self.entities.values():
            need(col, KEYLIKE)
        for col in self.refs.values():
            need(col, KEYLIKE)
        if self.email:
            need(self.email, EMAIL_FAMILIES)
        for via in self.vias:
            need(via.ref, REF_SHAPES[via.shape])
        for event in self.events:
            for col, fams in event.columns():
                need(col, fams)
        return {c: tuple(sorted(f)) if f else () for c, f in cols.items()}


@dataclass(frozen=True)
class Participants:
    """The program's participant table: ``key`` is what ``user_ref`` holds, ``email`` their address."""

    relation: str  # schema.table
    schema: str
    table: str
    key: str
    email: str

    def columns(self) -> dict[str, tuple[str, ...]]:
        return {self.key: tuple(sorted(types_of(KEYLIKE))),
                self.email: tuple(sorted(types_of(EMAIL_FAMILIES)))}


@dataclass(frozen=True)
class Plan:
    program: str
    sources: tuple[Source, ...]
    kinds: tuple[str, ...] = field(default=())
    participants: Participants | None = None

    def event_email_link(self, source: Source, event: Event) -> tuple[str, Any] | None:
        """How ``event`` gets its actor email: ``('row', col)``, ``('participants', col)``,
        ``('via', vias)`` or None (no reliable actor link; email is NULL).

        Never falls back to ``user_ref``.
        """
        if event.email:
            return ("row", event.email)
        if event.email_ref:
            return ("participants", event.email_ref)
        if event.email_via:
            return ("via", event.email_via)
        actor = event.actor_ref or source.entities.get("actor_ref")
        if actor and self.participants is not None:
            return ("participants", actor)
        if source.email:
            return ("row", source.email)
        if source.vias:
            return ("via", source.vias)
        return None

    def email_link(self, source: Source) -> str | None:
        """Summary of how ``source``'s events get an actor email: ``row``, ``participants``,
        ``via``, ``mixed`` or None (no event on this source has an actor email link).
        """
        kinds = {link[0] for e in source.events if (link := self.event_email_link(source, e)) is not None}
        if not kinds:
            return None
        return next(iter(kinds)) if len(kinds) == 1 else "mixed"

    def requirements(self) -> dict[str, dict[str, tuple[str, ...]]]:
        """``schema.table`` -> column -> allowed PostgreSQL types (empty: any), for every relation read."""
        out: dict[str, dict[str, tuple[str, ...]]] = {}

        def merge(relation: str, columns: dict[str, tuple[str, ...]]) -> None:
            # A table may be read for several uses: a column must suit all of them.
            cols = out.setdefault(relation, {})
            for col, types in columns.items():
                both = sorted(set(types) & set(cols[col])) if cols.get(col) else list(types)
                require(both, f"{relation}.{col} is used in ways no one type allows")
                cols[col] = tuple(both)

        for source in self.sources:
            if source.adapter is None:
                out.setdefault(source.name, {}).update(source.columns())
                continue
            for relation, cols in source.adapter.requires.items():
                out.setdefault(relation, {}).update(
                    {c: tuple(sorted(types_of(f))) for c, f in cols.items()})
        for source in self.sources:
            for via in source.vias:
                merge(via.relation, via.columns())
            for event in source.events:
                for via in event.email_via:
                    merge(via.relation, via.columns())
        if self.participants is not None:
            merge(self.participants.relation, self.participants.columns())
        return out

    def relations(self) -> tuple[str, ...]:
        return tuple(sorted(self.requirements()))


def _event(kind: str, raw: Any, where: str, source: str = "") -> Event:
    raw = _keys(raw, where, set(), {"at", "day", "actor_ref", "email", "email_ref", "email_via",
                                    "email_fallback", "when", "summary"})
    require(("at" in raw) != ("day" in raw), f"{where} needs exactly one of at or day")
    at = _column(raw["at"], f"{where}.at") if "at" in raw else None
    day = _column(raw["day"], f"{where}.day") if "day" in raw else None
    actor = _column(raw["actor_ref"], f"{where}.actor_ref") if "actor_ref" in raw else None
    email_fields = [k for k in ("email", "email_ref", "email_via") if k in raw]
    require(len(email_fields) <= 1, f"{where} may set at most one of email, email_ref or email_via")
    email = _column(raw["email"], f"{where}.email") if "email" in raw else None
    email_ref = _column(raw["email_ref"], f"{where}.email_ref") if "email_ref" in raw else None
    email_via = _vias(raw["email_via"], where, source, field_name="email_via") if "email_via" in raw else ()
    email_fallback = _column(raw["email_fallback"], f"{where}.email_fallback") if "email_fallback" in raw else None
    if email_fallback:
        require(email is None and not email_via,
                f"{where}.email_fallback cannot be combined with email or email_via")
    when = None
    if "when" in raw:
        cond = raw["when"]
        require(isinstance(cond, dict) and len(cond) == 1, f"{where}.when must have one test")
        test, col = next(iter(cond.items()))
        require(test in ("positive", "not_null", "is_true"),
                f"{where}.when must be positive, not_null or is_true")
        when = (test, _column(col, f"{where}.when.{test}"))
    quantity = outcome = None
    if "summary" in raw:
        summary = raw["summary"]
        require(isinstance(summary, dict) and len(summary) == 1,
                f"{where}.summary must be one of quantity or outcome")
        name, body = next(iter(summary.items()))
        if name == "quantity":
            body = _keys(body, f"{where}.summary.quantity", {"column", "unit"})
            require(isinstance(body["unit"], str) and UNIT_RE.match(body["unit"]),
                    f"{where}.summary.quantity.unit must be a short lowercase word")
            quantity = (_column(body["column"], f"{where}.summary.quantity.column"), body["unit"])
        elif name == "outcome":
            body = _keys(body, f"{where}.summary.outcome", {"column", "values"})
            values = body["values"]
            require(isinstance(values, list) and values and len(values) <= 20
                    and all(isinstance(v, str) and LABEL_RE.match(v) for v in values)
                    and len(set(values)) == len(values),
                    f"{where}.summary.outcome.values must be 1-20 distinct short labels")
            outcome = (_column(body["column"], f"{where}.summary.outcome.column"), tuple(values))
        else:
            raise SpecError(f"{where}.summary must be quantity or outcome")
    return Event(kind, at, day, actor, when, quantity, outcome, email, email_ref, email_via, email_fallback)


def _participants(raw: Any) -> Participants:
    where = "participants"
    raw = _keys(raw, where, {"relation", "key", "email"})
    schema, table = split_relation(raw["relation"], f"{where}.relation")
    key = _column(raw["key"], f"{where}.key")
    email = _column(raw["email"], f"{where}.email")
    require(key != email, f"{where}.key and {where}.email must be different columns")
    return Participants(raw["relation"], schema, table, key, email)


def _vias(raw: Any, where: str, source: str, *, field_name: str = "participant_via") -> tuple[Via, ...]:
    """One link (an object) or up to MAX_VIAS of them (a list), tried in order."""
    where = f"{where}.{field_name}"
    if isinstance(raw, dict):
        return (_via(raw, where, source),)
    require(isinstance(raw, list) and 0 < len(raw) <= MAX_VIAS,
            f"{where} must be an object or a list of 1-{MAX_VIAS} objects")
    vias = tuple(_via(item, f"{where}[{i}]", source) for i, item in enumerate(raw))
    seen = [(v.relation, v.ref) for v in vias]
    require(len(set(seen)) == len(seen), f"{where} names one parent and ref twice")
    return vias


def _via(raw: Any, where: str, source: str) -> Via:
    raw = _keys(raw, where, {"relation", "key", "ref"}, {"ref_shape", "user_ref", "email"})
    schema, table = split_relation(raw["relation"], f"{where}.relation")
    require(raw["relation"] != source, f"{where}.relation must be another table than the source")
    key = _column(raw["key"], f"{where}.key")
    ref = _column(raw["ref"], f"{where}.ref")
    shape = raw.get("ref_shape", "value")
    require(isinstance(shape, str) and shape in REF_SHAPES,
            f"{where}.ref_shape must be one of {', '.join(sorted(REF_SHAPES))}")
    require(("user_ref" in raw) != ("email" in raw), f"{where} needs exactly one of user_ref or email")
    user_ref = _column(raw["user_ref"], f"{where}.user_ref") if "user_ref" in raw else None
    email = _column(raw["email"], f"{where}.email") if "email" in raw else None
    require(key != (user_ref or email), f"{where}.key and the participant column must be different columns")
    return Via(raw["relation"], schema, table, key, ref, shape, user_ref, email)


def plan(doc: Any) -> Plan:
    """Check a document's structure (no database) and return what it reads."""
    doc = _keys(doc, "mapping", {"spec_version", "program", "sources"}, {"participants"})
    require(type(doc["spec_version"]) is int and doc["spec_version"] == SPEC_VERSION,
            f"spec_version must be {SPEC_VERSION}")
    program = doc["program"]
    require(isinstance(program, str) and PROGRAM_RE.match(program),
            "program must be lowercase letters, digits and _")
    raw_sources = doc["sources"]
    require(isinstance(raw_sources, dict) and 0 < len(raw_sources) <= MAX_SOURCES,
            f"sources must be an object with 1-{MAX_SOURCES} entries")
    kinds: list[str] = []
    sources = []
    for name, raw in sorted(raw_sources.items()):
        where = f"sources[{name!r}]"
        schema, table = split_relation(name, where)
        raw = _keys(raw, where, {"entities", "events"}, {"adapter", "key", "participant_via"})
        adapter = None
        if "adapter" in raw:
            adapter = ADAPTERS.get(raw["adapter"]) if isinstance(raw["adapter"], str) else None
            require(adapter is not None, f"{where}.adapter must be one of {', '.join(sorted(ADAPTERS))}")
            require(adapter.source == name, f"{where}: adapter {adapter.name} reads {adapter.source}")
            require(adapter.program == program, f"{where}: adapter {adapter.name} is for {adapter.program}")
        key = _column(raw.get("key", "id"), f"{where}.key")
        ents = _keys(raw["entities"], f"{where}.entities", set(), {*ENTITY_FIELDS, "refs", "email"})
        entities = {f: _column(ents[f], f"{where}.entities.{f}") for f in ENTITY_FIELDS if f in ents}
        email = _column(ents["email"], f"{where}.entities.email") if "email" in ents else None
        refs: dict[str, str] = {}
        if "refs" in ents:
            require(isinstance(ents["refs"], dict) and len(ents["refs"]) <= 10,
                    f"{where}.entities.refs must be an object of at most 10 names")
            for ref, col in sorted(ents["refs"].items()):
                require(REF_NAME_RE.match(ref) and ref not in ENTITY_FIELDS,
                        f"{where}.entities.refs name {ref!r} must be lowercase letters, digits and _")
                refs[ref] = _column(col, f"{where}.entities.refs.{ref}")
        raw_events = raw["events"]
        require(isinstance(raw_events, dict) and raw_events, f"{where}.events must be a non-empty object")
        events = []
        for kind, event in sorted(raw_events.items()):
            require(isinstance(kind, str) and KIND_RE.match(kind),
                    f"{where}: kind {kind!r} must be lowercase letters, digits and _")
            require(kind not in kinds, f"kind {kind!r} is used twice; kinds are unique in a program")
            kinds.append(kind)
            ev = _event(kind, event, f"{where}.events.{kind}", name)
            if ev.email_via:
                require(adapter is None, f"{where}.events.{kind}: an adapter source cannot name email_via")
            events.append(ev)
        require(len(kinds) <= MAX_EVENTS, f"at most {MAX_EVENTS} kinds")
        vias: tuple[Via, ...] = ()
        if "participant_via" in raw:
            require(adapter is None, f"{where}: an adapter source cannot name participant_via")
            require(email is None, f"{where}: a source with its own email cannot name participant_via")
            vias = _vias(raw["participant_via"], where, name)
        source = Source(name, schema, table, adapter, key, entities, refs, tuple(events), email, vias)
        if adapter is not None:
            for col in source.columns():
                require(col in adapter.outputs, f"{where}: adapter {adapter.name} has no column {col!r}")
        sources.append(source)
    participants = _participants(doc["participants"]) if "participants" in doc else None
    result = Plan(program, tuple(sources), tuple(sorted(kinds)), participants)
    for source in sources:
        if source.vias:
            where = f"sources[{source.name!r}].participant_via"
            require(all(v.email for v in source.vias) or participants is not None,
                    f"{where}.user_ref needs the mapping's participants table")
        for ev in source.events:
            ewhere = f"sources[{source.name!r}].events.{ev.kind}"
            if ev.email_ref:
                require(participants is not None,
                        f"{ewhere}.email_ref needs the mapping's participants table")
            if ev.email_via:
                require(all(v.email for v in ev.email_via) or participants is not None,
                        f"{ewhere}.email_via.user_ref needs the mapping's participants table")
            if ev.email_fallback:
                link = result.event_email_link(source, ev)
                require(link is not None and link[0] == "participants",
                        f"{ewhere}.email_fallback needs a participants actor lookup (actor_ref or email_ref)")
    if participants is not None:
        uses_participants = False
        for source in sources:
            for ev in source.events:
                link = result.event_email_link(source, ev)
                if link is None:
                    continue
                if link[0] == "participants":
                    uses_participants = True
                elif link[0] == "via" and any(v.user_ref for v in link[1]):
                    uses_participants = True
        require(uses_participants,
                "participants is set but no event resolves an actor email through it")
    return result


# The experiment's version 1 document


_LEGACY_ENTITIES = {"user_id": "user_ref", "project_id": "project_ref"}
_LEGACY_REFS = ("ship_id", "order_id")
_LEGACY_ADAPTER_SOURCES = {
    "base_orchard_ari.Submission": "ari_submissions",
    "base_orchard_ari.Review": "ari_reviews",
    "base_airtable_unified_ysws_projects_db.approved_projects": "ysws_approvals",
    "base_orchard_theseus.letters": "order_letters",
}


def from_legacy(doc: Any) -> dict:
    """The experiment's ``{"version": 1, "program": "macondo", ...}`` as a version 2 document.

    ``user_id`` becomes ``user_ref``, ``project_id`` ``project_ref``, ``ship_id``
    and ``order_id`` go into ``refs``, ``actor`` becomes ``actor_ref``,
    ``seconds`` a quantity in seconds and ``outcome.decision`` an outcome on the
    ``decision`` column. Adapters take their new names; the approval adapter
    keeps ``record_id`` as its key.
    """
    doc = _keys(doc, "legacy mapping", {"version", "program", "sources"})
    require(doc["version"] == 1 and doc["program"] == "macondo", "expected the Macondo version 1 document")
    sources: dict[str, Any] = {}
    require(isinstance(doc["sources"], dict), "legacy sources must be an object")
    for name, raw in doc["sources"].items():
        raw = _keys(raw, name, {"entities", "events"}, {"adapter"})
        out: dict[str, Any] = {}
        if "adapter" in raw or name in _LEGACY_ADAPTER_SOURCES:
            legacy = raw.get("adapter")
            require(legacy == _LEGACY_ADAPTER_SOURCES.get(name), f"{name}: unexpected adapter {legacy!r}")
            out["adapter"] = LEGACY_ADAPTER_NAMES[legacy]
            if legacy == "ysws_approvals":
                out["key"] = "record_id"
        entities: dict[str, Any] = {}
        refs: dict[str, str] = {}
        for ent, col in raw["entities"].items():
            if ent in _LEGACY_ENTITIES:
                entities[_LEGACY_ENTITIES[ent]] = col
            elif ent in _LEGACY_REFS:
                refs[ent] = col
            else:
                raise SpecError(f"{name}: unknown legacy entity {ent!r}")
        if refs:
            entities["refs"] = refs
        out["entities"] = entities
        events: dict[str, Any] = {}
        for kind, ev in raw["events"].items():
            ev = _keys(ev, f"{name}.{kind}", set(), {"at", "day", "when", "actor", "seconds", "outcome"})
            new: dict[str, Any] = {k: ev[k] for k in ("at", "day", "when") if k in ev}
            if "actor" in ev:
                new["actor_ref"] = ev["actor"]
            if "seconds" in ev:
                new["summary"] = {"quantity": {"column": ev["seconds"], "unit": "seconds"}}
            if "outcome" in ev:
                outcome = _keys(ev["outcome"], f"{name}.{kind}.outcome", {"decision"})
                new["summary"] = {"outcome": {"column": "decision", "values": list(outcome["decision"])}}
            events[kind] = new
        out["events"] = events
        sources[name] = out
    converted = {"spec_version": SPEC_VERSION, "program": "macondo", "sources": sources}
    plan(converted)
    return converted
