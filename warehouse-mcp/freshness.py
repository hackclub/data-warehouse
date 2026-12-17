"""Freshness of the tables a query read, for the query tool's reply.

A query can succeed while the table it read has stopped updating: an Orchard
table paused for a schema review still answers a count. So after each query the
tool works out which tables the query read and reports when they last synced,
flagging any that are stale, paused or of unknown freshness.

1. Sources. PostgreSQL's plan for the query (EXPLAIN (VERBOSE, FORMAT JSON),
   which plans but does not run it) names every table scanned, schema
   qualified, with views, CTEs, subqueries and joins already expanded. A
   marts_* view shows up as the derived_* table behind it. Hidden schemas
   (ops and the like) and the system catalogs are left out.
2. Freshness, most specific first:
   - Native Airtable and Orchard tables: the table's own sync status in
     ops.airtable_sync_table_status / ops.orchard_sync_table_status. A table
     that is drift_paused, pending_initial_review, excluded or in error is
     flagged, whatever its schema's rollup says. A syncing Airtable table is
     judged by its own last sync; a syncing Orchard table by its database's
     last clean sync cycle (a table's own time only moves when it changes).
   - dbt models (derived_* tables): the model's row in
     marts_ops.asset_freshness.
   - Anything else: its schema's row in marts_ops.mirror_freshness.
   - No row, or an untracked one: unknown.

The views and allow-listed status tables are readable by the tool's login
(explicit grants on marts_ops and the allow-listed ops tables). Every lookup is
read-only and best-effort: if one fails, the reply says freshness could not be
checked rather than failing the query.

For a scoped caller (scoped.py) the plan is made as their role, and only
tables in their scope are reported: a view that reads another schema with its
owner's rights never names that schema. Notes that name a schema outside the
scope lose the name.

The timeline (marts_timeline.events, a view over the PL/pgSQL function
marts_timeline.events_for) plans as one Function Scan that names no table. Its
sources are the tables the active rows of ops.timeline_mappings read (the keys
of each row's schema_fingerprints), narrowed to one program when the call or
its filter names one. They are reported like any other table, with the same
scope rule. A query that filters the view on program, user_ref or a date gets a
note with the equivalent events_for call, which filters before building events.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Optional

import psycopg

from db import is_hidden_schema, is_visible_schema, redact_for_caller
from scoped import current_scope

# How long the freshness lookup may take, at most, after the query itself.
LOOKUP_SECONDS = 5.0
# Below this much time left in the tool call, the lookup is skipped.
MIN_LOOKUP_SECONDS = 1.5
# Sources listed one per line; the rest of the fresh ones are counted.
MAX_LISTED_SOURCES = 12
# Length a sync status reason is cut to.
MAX_REASON_CHARS = 160

SYSTEM_SCHEMAS = frozenset({"pg_catalog", "information_schema", "pg_toast"})

AIRTABLE_PREFIX = "base_airtable_"
ORCHARD_PREFIX = "base_orchard_"

logger = logging.getLogger(__name__)

TIMELINE_SCHEMA = "marts_timeline"
TIMELINE_FUNCTION = "events_for"
# events_for's parameters in order, and the view columns each one filters.
TIMELINE_PARAMETERS = (
    ("p_program", ("program",)),
    ("p_user_ref", ("user_ref",)),
    ("p_since", ("occurred_on", "occurred_at")),
)

# Every relation the active timeline mappings read (adapters' joins included),
# as schema.table keys of schema_fingerprints. %s: programs, or NULL for all.
TIMELINE_SOURCES_SQL = """
SELECT DISTINCT split_part(k.key, '.', 1) AS schema_name,
       substr(k.key, strpos(k.key, '.') + 1) AS table_name
FROM ops.timeline_mappings m
CROSS JOIN LATERAL jsonb_object_keys(m.schema_fingerprints) AS k(key)
WHERE m.status = 'active'
  AND strpos(k.key, '.') > 0
  AND (%s::text[] IS NULL OR m.program = ANY(%s::text[]))
ORDER BY 1, 2
"""

# Statuses this module reports. Everything except FRESH is flagged.
FRESH = "fresh"
STALE = "stale"
NEVER_SYNCED = "never_synced"
PAUSED = "paused"
PARTIALLY_PAUSED = "partially_paused"
ERROR = "error"
UNKNOWN = "unknown"

# Native table sync statuses (the *_sync_table_status CHECK constraints) and
# what each means for a reader of the table.
NATIVE_SYNCING = "syncing"
NATIVE_TABLE_STATUS = {
    "drift_paused": (PAUSED, "the source's schema changed, so syncing is paused until the change is reviewed"),
    "pending_initial_review": (PAUSED, "a new table waiting for its first review; not syncing yet"),
    "excluded": (PAUSED, "excluded from the sync; not updated"),
    "error": (ERROR, "the table's sync is failing"),
}

# Schema-level statuses from marts_ops.mirror_freshness.
SCHEMA_STATUS_NOTE = {
    STALE: "Not synced within its expected window",
    NEVER_SYNCED: "Never synced",
    PAUSED: "Its schema's sync is paused (every table waits for a review or errors)",
    PARTIALLY_PAUSED: "Some of its schema's tables are paused or failing, so it may not be current",
}

SCHEMA_FRESHNESS_SQL = """
SELECT r.schema_name,
       r.table_name,
       now() AS checked_at,
       m.status AS schema_status,
       m.last_synced_at AS schema_last_synced_at,
       m.stale_after_minutes AS schema_stale_after_minutes,
       m.untracked_reason,
       a.asset_key AS model_asset_key,
       a.status AS model_status,
       a.last_synced_at AS model_last_synced_at
FROM unnest(%s::text[], %s::text[]) AS r(schema_name, table_name)
LEFT JOIN marts_ops.mirror_freshness m ON m.schema_name = r.schema_name
LEFT JOIN LATERAL (
    SELECT af.asset_key, af.status, af.last_synced_at
    FROM marts_ops.asset_freshness af
    WHERE af.schema_name = r.schema_name
      AND af.sync_type = 'dbt'
      AND regexp_replace(af.asset_key, '^.*/', '') = r.table_name
    ORDER BY af.asset_key
    LIMIT 1
) a ON TRUE
"""

AIRTABLE_TABLES_SQL = """
SELECT st.target_schema AS schema_name,
       st.target_table AS table_name,
       COALESCE(ts.sync_status, 'syncing') AS sync_status,
       ts.status_reason,
       st.last_synced_at
FROM ops.airtable_sync_state st
LEFT JOIN ops.airtable_sync_table_status ts
  ON ts.base_id = st.base_id AND ts.table_id = st.table_id
WHERE (st.target_schema, st.target_table) IN (
    SELECT * FROM unnest(%s::text[], %s::text[])
)
ORDER BY st.target_schema, st.target_table, st.base_id, st.table_id
"""

ORCHARD_TABLES_SQL = """
SELECT target_schema AS schema_name,
       warehouse_table_name AS table_name,
       sync_status,
       status_reason,
       last_synced_at
FROM ops.orchard_sync_table_status
WHERE (target_schema, warehouse_table_name) IN (
    SELECT * FROM unnest(%s::text[], %s::text[])
)
ORDER BY target_schema, warehouse_table_name, source_schema, table_name
"""


# --- 1. Sources ------------------------------------------------------------


def relations_from_plan(plan: Any) -> list[tuple[str, str]]:
    """Every (schema, table) an EXPLAIN (VERBOSE, FORMAT JSON) plan scans, in plan order.

    Hidden and system schemas are left out; each table appears once.
    """
    found: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            schema = node.get("Schema")
            table = node.get("Relation Name")
            if isinstance(schema, str) and isinstance(table, str):
                key = (schema, table)
                if key not in seen and not _skipped_schema(schema):
                    seen.add(key)
                    found.append(key)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(plan)
    return found


@dataclass(frozen=True)
class TimelineScan:
    """One Function Scan of marts_timeline.events_for in a plan."""

    # The plan's text for the call and the scan's Filter ("" when none).
    call: str
    filter: str

    @property
    def arguments(self) -> list[str]:
        """The call's arguments as the plan prints them, e.g. ["'x'::text", "NULL::text", ...]."""
        match = re.search(r"\((.*)\)\s*$", self.call, re.S)
        return _split_top_level(match.group(1)) if match else []

    def argument_is_null(self, index: int) -> bool:
        args = self.arguments
        if index >= len(args):
            return True
        return re.fullmatch(r"NULL(::[\w .]+)?", args[index].strip()) is not None

    @property
    def program(self) -> Optional[str]:
        """The one program this scan can return, if the call or its filter names one."""
        args = self.arguments
        if args:
            named = _text_literal(args[0])
            if named is not None:
                return named
        if self.filter and not _has_or(self.filter):
            literal = _filter_equals(self.filter, "program")
            if literal is not None:
                return literal
        return None

    def filtered_columns(self) -> list[str]:
        """View columns the Filter tests that a NULL events_for argument could have filtered."""
        if not self.filter:
            return []
        names = set(re.findall(r"(?:\b\w+\.)?\b(\w+)\b", _without_literals(self.filter)))
        found = []
        for index, (_, columns) in enumerate(TIMELINE_PARAMETERS):
            if not self.argument_is_null(index):
                continue
            found += [c for c in columns if c in names]
        return found


def _split_top_level(text: str) -> list[str]:
    """``text`` split at commas outside brackets and quotes."""
    parts, depth, quote, current = [], 0, None, []
    for ch in text:
        if quote:
            current.append(ch)
            if ch == quote:
                quote = None
            continue
        if ch in "'\"":
            quote = ch
        elif ch in "([":
            depth += 1
        elif ch in ")]":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append("".join(current).strip())
            current = []
            continue
        current.append(ch)
    if current or parts:
        parts.append("".join(current).strip())
    return parts


_LITERAL = r"'((?:[^']|'')*)'"


def _text_literal(text: str) -> Optional[str]:
    match = re.fullmatch(_LITERAL + r"(::text)?", text.strip())
    return match.group(1).replace("''", "'") if match else None


def _without_literals(text: str) -> str:
    return re.sub(_LITERAL, "''", text)


def _has_or(text: str) -> bool:
    return re.search(r"\bOR\b", _without_literals(text)) is not None


def _filter_equals(text: str, column: str) -> Optional[str]:
    """The literal in ``column = '...'`` in a plan Filter, if there is exactly one."""
    found = re.findall(
        r"(?:\b\w+\.)?\b" + column + r"\s*=\s*" + _LITERAL + r"(?:::text)?", text
    )
    return found[0].replace("''", "'") if len(found) == 1 else None


def timeline_scans(plan: Any) -> list[TimelineScan]:
    """Every Function Scan of marts_timeline.events_for in ``plan``."""
    found: list[TimelineScan] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            if (
                node.get("Node Type") == "Function Scan"
                and node.get("Schema") == TIMELINE_SCHEMA
                and node.get("Function Name") == TIMELINE_FUNCTION
            ):
                found.append(TimelineScan(
                    str(node.get("Function Call") or ""), str(node.get("Filter") or "")
                ))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(plan)
    return found


def timeline_programs(scans: list[TimelineScan]) -> Optional[list[str]]:
    """The programs the scans can return, or None for every program."""
    programs = [scan.program for scan in scans]
    if not programs or any(p is None for p in programs):
        return None
    return sorted(set(programs))


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def timeline_filter_note(scans: list[TimelineScan]) -> Optional[str]:
    """A note for a query that filters the view where events_for could filter first."""
    for scan in scans:
        columns = scan.filtered_columns()
        if not columns:
            continue
        exact = not _has_or(scan.filter)
        args = []
        for index, (name, cols) in enumerate(TIMELINE_PARAMETERS):
            if not any(c in columns for c in cols):
                args.append("NULL")
            elif name == "p_since":
                args.append("<since timestamptz>")
            else:
                literal = _filter_equals(scan.filter, cols[0]) if exact else None
                args.append(_sql_literal(literal) if literal is not None else f"<{cols[0]}>")
        return (
            f"Note: this query filtered marts_timeline.events on {', '.join(columns)}. The view "
            "builds every event before filtering; marts_timeline.events_for(p_program, p_user_ref, "
            "p_since) filters first and is much faster. Equivalent call: SELECT * FROM "
            f"marts_timeline.events_for({', '.join(args)}) plus the rest of your WHERE "
            "(p_since keeps events at or after that time, by occurred_at, else occurred_on)."
        )
    return None


def _skipped_schema(schema: str) -> bool:
    lowered = schema.lower()
    return (
        lowered in SYSTEM_SCHEMAS
        or lowered.startswith(("pg_temp_", "pg_toast_temp_"))
        or is_hidden_schema(schema)
        or not is_visible_schema(schema)
    )


# --- 2. Freshness ----------------------------------------------------------


@dataclass(frozen=True)
class SourceFreshness:
    """What the reply says about one table the query read."""

    schema_name: str
    table_name: str
    status: str
    last_synced_at: Optional[datetime] = None
    # Why it is flagged (or, for unknown sources, why there is no sync time).
    note: Optional[str] = None
    # Where the answer came from: "table", "model" or "schema".
    basis: str = "schema"

    @property
    def name(self) -> str:
        return f"{self.schema_name}.{self.table_name}"

    @property
    def flagged(self) -> bool:
        return self.status != FRESH


def _age_status(
    last_synced_at: Optional[datetime],
    stale_after_minutes: Optional[int],
    checked_at: datetime,
) -> str:
    if last_synced_at is None:
        return NEVER_SYNCED
    if stale_after_minutes is None:
        return UNKNOWN
    if checked_at - last_synced_at > timedelta(minutes=stale_after_minutes):
        return STALE
    return FRESH


def _cut(text: Optional[str], limit: int = MAX_REASON_CHARS) -> Optional[str]:
    if not text:
        return None
    text = " ".join(str(text).split())
    return text if len(text) <= limit else text[: limit - 3].rstrip() + "..."


def resolve_source(
    schema_row: dict[str, Any],
    native_row: Optional[dict[str, Any]],
) -> SourceFreshness:
    """One table's freshness from its SCHEMA_FRESHNESS_SQL row and its native status row, if any."""
    schema = schema_row["schema_name"]
    table = schema_row["table_name"]
    checked_at = schema_row["checked_at"]
    schema_status = schema_row.get("schema_status")
    schema_synced = schema_row.get("schema_last_synced_at")
    stale_after = schema_row.get("schema_stale_after_minutes")

    # Native Airtable / Orchard table: its own status first.
    if native_row is not None:
        sync_status = native_row.get("sync_status") or NATIVE_SYNCING
        reason = _cut(native_row.get("status_reason"))
        table_synced = native_row.get("last_synced_at")
        if sync_status in NATIVE_TABLE_STATUS:
            status, meaning = NATIVE_TABLE_STATUS[sync_status]
            note = f"Table sync status {sync_status}: {meaning}" + (f" ({reason})" if reason else "")
            return SourceFreshness(schema, table, status, table_synced, note, "table")
        if sync_status != NATIVE_SYNCING:
            note = f"Unrecognised table sync status {sync_status!r}"
            return SourceFreshness(schema, table, UNKNOWN, table_synced, note, "table")
        if schema.startswith(ORCHARD_PREFIX):
            # A clean database cycle brings every syncing table up to date; a
            # table's own last_synced_at only moves when its rows change.
            synced = schema_synced or table_synced
        else:
            synced = table_synced
        if schema_status is None or stale_after is None:
            return SourceFreshness(
                schema, table, UNKNOWN, synced,
                "The table syncs, but marts_ops.mirror_freshness has no row for its schema yet",
                "table",
            )
        status = _age_status(synced, stale_after, checked_at)
        note = SCHEMA_STATUS_NOTE.get(status)
        return SourceFreshness(schema, table, status, synced, note, "table")

    # dbt model: the model's own last build.
    if schema_row.get("model_asset_key"):
        status = schema_row.get("model_status") or UNKNOWN
        synced = schema_row.get("model_last_synced_at")
        if status not in (FRESH, STALE, NEVER_SYNCED):
            status = UNKNOWN
        note = {
            STALE: "The dbt model has not been rebuilt within its expected window",
            NEVER_SYNCED: "The dbt model has never been built",
            UNKNOWN: "Unrecognised dbt model status",
        }.get(status)
        return SourceFreshness(schema, table, status, synced, note, "model")

    # The schema's rollup.
    if schema_status is None:
        return SourceFreshness(
            schema, table, UNKNOWN, None,
            "No sync tracks this schema (no row in marts_ops.mirror_freshness)",
        )
    if schema_status == "untracked":
        reason = _cut(schema_row.get("untracked_reason")) or "not tracked by a scheduled sync"
        return SourceFreshness(schema, table, UNKNOWN, None, f"Untracked: {reason}")
    if schema_status in (FRESH, STALE, NEVER_SYNCED, PAUSED, PARTIALLY_PAUSED):
        return SourceFreshness(
            schema, table, schema_status, schema_synced, SCHEMA_STATUS_NOTE.get(schema_status)
        )
    return SourceFreshness(
        schema, table, UNKNOWN, schema_synced, f"Unrecognised schema status {schema_status!r}"
    )


def resolve_sources(
    relations: list[tuple[str, str]],
    schema_rows: Iterable[dict[str, Any]],
    native_rows: Iterable[dict[str, Any]],
) -> tuple[list[SourceFreshness], Optional[datetime]]:
    """Freshness for each relation, in relation order, and the time it was checked."""
    by_relation = {(r["schema_name"], r["table_name"]): r for r in schema_rows}
    native: dict[tuple[str, str], dict[str, Any]] = {}
    for row in native_rows:
        # The first row per table (the queries order them) decides.
        native.setdefault((row["schema_name"], row["table_name"]), row)
    checked_at = None
    sources = []
    for key in relations:
        row = by_relation.get(key)
        if row is None:
            continue
        checked_at = checked_at or row["checked_at"]
        sources.append(resolve_source(row, native.get(key)))
    return sources, checked_at


# --- Lookup ----------------------------------------------------------------


@dataclass(frozen=True)
class FreshnessReport:
    sources: list[SourceFreshness]
    checked_at: Optional[datetime]
    # Set when freshness could not be checked; says why.
    unavailable: Optional[str] = None
    # The query read marts_timeline.events_for, so the sources are its mapped tables.
    timeline: bool = False
    # Notes for the reply after the freshness section (e.g. use events_for).
    notes: tuple[str, ...] = ()


def _pairs(relations: list[tuple[str, str]]) -> tuple[list[str], list[str]]:
    return [s for s, _ in relations], [t for _, t in relations]


async def _native_rows(db: Any, sql: str, relations: list[tuple[str, str]]) -> list[dict[str, Any]]:
    """A native status lookup, or nothing if its tables are missing or unreadable.

    Like Database's own native status lookups, only a missing or unreadable
    status table is ignored; anything else (a timeout, a full pool) reaches the
    caller, which says freshness could not be checked.
    """
    if not relations:
        return []
    try:
        rows, _ = await db.execute_query_with_params(sql, _pairs(relations))
        return rows
    except (
        psycopg.errors.UndefinedTable,
        psycopg.errors.InvalidSchemaName,
        psycopg.errors.InsufficientPrivilege,
    ):
        return []


async def lookup_freshness(
    db: Any,
    sql: str,
    user_info: Optional[tuple[str, str]] = None,
) -> Optional[FreshnessReport]:
    """The freshness of every table ``sql`` reads; None if it reads none.

    Raises whatever the plan or the schema lookup raises; the caller turns that
    into a note.
    """
    plan = await db.explain_plan(sql, user_info=user_info)
    if plan is None:
        return None
    relations = relations_from_plan(plan)
    scans = timeline_scans(plan)
    notes = tuple(n for n in (timeline_filter_note(scans),) if n)
    if scans:
        try:
            programs = timeline_programs(scans)
            rows, _ = await db.execute_query_with_params(TIMELINE_SOURCES_SQL, (programs, programs))
        except (psycopg.Error, KeyError, TypeError) as e:
            # Never fails the query: the reply says freshness was not checked.
            logger.warning("Freshness lookup failed: timeline mappings: %s: %s", type(e).__name__, e)
            return FreshnessReport(
                [], None, unavailable="the timeline's source tables could not be looked up",
                timeline=True, notes=notes,
            )
        seen = set(relations)
        for row in rows:
            key = (row["schema_name"], row["table_name"])
            # Out of scope (or hidden): left out silently, as the timeline skips it.
            if key not in seen and not _skipped_schema(key[0]):
                seen.add(key)
                relations.append(key)
    if not relations:
        if scans:
            return FreshnessReport([], None, timeline=True, notes=notes)
        return None
    airtable = [r for r in relations if r[0].startswith(AIRTABLE_PREFIX)]
    orchard = [r for r in relations if r[0].startswith(ORCHARD_PREFIX)]
    # One after another, not gathered: the pool has five connections, shared
    # with every other caller's queries.
    schema_rows, _ = await db.execute_query_with_params(SCHEMA_FRESHNESS_SQL, _pairs(relations))
    airtable_rows = await _native_rows(db, AIRTABLE_TABLES_SQL, airtable)
    orchard_rows = await _native_rows(db, ORCHARD_TABLES_SQL, orchard)
    sources, checked_at = resolve_sources(relations, schema_rows, [*airtable_rows, *orchard_rows])
    sources = [replace(source, note=redact_for_caller(source.note)) for source in sources]
    return FreshnessReport(sources, checked_at, timeline=bool(scans), notes=notes)


# --- Reply text ------------------------------------------------------------


def _utc(ts: datetime) -> str:
    if ts.tzinfo is not None:
        ts = ts.astimezone(timezone.utc)
    return ts.strftime("%Y-%m-%d %H:%M UTC")


def format_age(age: timedelta) -> str:
    minutes = max(age.total_seconds(), 0) / 60
    if minutes < 90:
        return f"{minutes:.0f} min ago"
    hours = minutes / 60
    if hours < 48:
        return f"{hours:.1f} hours ago"
    return f"{hours / 24:.1f} days ago"


def _synced_text(
    synced: Optional[datetime],
    checked_at: Optional[datetime],
    verb: str = "synced",
) -> str:
    text = f"last {verb} {_utc(synced)}"
    if checked_at is not None:
        text += f" ({format_age(checked_at - synced)})"
    return text


def _source_line(source: SourceFreshness, checked_at: Optional[datetime]) -> str:
    if source.last_synced_at is not None:
        verb = "built" if source.basis == "model" else "synced"
        synced = _synced_text(source.last_synced_at, checked_at, verb)
    elif source.status == NEVER_SYNCED:
        synced = "never synced"
    else:
        synced = "last sync time unknown"
    if not source.flagged:
        return f"- {source.name}: fresh, {synced}"
    line = f"- {source.name}: {source.status.upper()}, {synced}"
    if source.note:
        line += f". {source.note}"
    return line + "."


# Flagged sources first, worst first; then fresh ones, oldest sync first.
_STATUS_ORDER = {PAUSED: 0, ERROR: 0, STALE: 1, NEVER_SYNCED: 1, PARTIALLY_PAUSED: 2, UNKNOWN: 3, FRESH: 4}


def _sort_key(source: SourceFreshness):
    synced = source.last_synced_at
    stamp = synced.timestamp() if synced is not None else float("-inf")
    return (_STATUS_ORDER.get(source.status, 3), stamp, source.name)


def format_freshness(report: FreshnessReport) -> str:
    """The "Data freshness" section of a query reply."""
    # Scoped callers cannot read marts_ops, so their reply does not point there.
    scoped = current_scope() is not None
    if report.unavailable:
        return f"Data freshness: not checked ({report.unavailable})." + (
            "" if scoped else " marts_ops.mirror_freshness shows when each schema last synced."
        )
    sources = sorted(report.sources, key=_sort_key)
    if not sources:
        if report.timeline:
            return (
                "Data freshness: the timeline read no source table whose freshness is "
                "tracked for you, so it was not checked."
            )
        return ""
    flagged = [s for s in sources if s.flagged]
    fresh = [s for s in sources if not s.flagged]
    checked = f" (checked {_utc(report.checked_at)})" if report.checked_at else ""
    total = len(sources)
    if flagged:
        kinds = sorted({s.status for s in flagged}, key=lambda s: _STATUS_ORDER.get(s, 3))
        lines = [
            f"Data freshness{checked}: WARNING: {len(flagged)} of {total} source "
            f"table{'s' if total != 1 else ''} this query read "
            f"{'is' if len(flagged) == 1 else 'are'} not known to be current "
            f"({', '.join(kinds)}). The query succeeded, but its results may be out of "
            "date or incomplete; say so when you report them."
        ]
    else:
        lines = [
            f"Data freshness{checked}: "
            + ("the source table" if total == 1 else f"all {total} source tables")
            + " this query read "
            + ("is" if total == 1 else "are")
            + " fresh."
        ]
    room = max(MAX_LISTED_SOURCES, len(flagged))
    listed = flagged + fresh[: max(room - len(flagged), 0)]
    lines.extend(_source_line(s, report.checked_at) for s in listed)
    hidden = fresh[len(listed) - len(flagged):]
    if hidden:
        oldest = min((s.last_synced_at for s in hidden if s.last_synced_at), default=None)
        lines.append(
            f"- and {len(hidden)} more fresh table{'s' if len(hidden) != 1 else ''}"
            + (f", the oldest {_synced_text(oldest, report.checked_at)}" if oldest else "")
            + "."
        )
    if report.timeline:
        lines.append(
            "marts_timeline builds its events from these source tables when queried, so "
            "it is as current as they are."
        )
    if any(s.schema_name.startswith("derived_") for s in sources):
        lines.append(
            "derived_* tables are what the marts_* views read; their time is the dbt "
            "model's last build, not when its own sources synced."
        )
    if flagged and not scoped:
        lines.append(
            "Details: marts_ops.mirror_freshness (per schema) and marts_ops.asset_freshness "
            "(per asset)."
        )
    return "\n".join(lines)
