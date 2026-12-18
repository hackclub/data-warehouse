"""Turn validated mappings into ``marts_timeline.events_for`` (PL/pgSQL) and preview queries.

The generated function is ``SECURITY INVOKER`` and its body is a string, so
PostgreSQL records no dependency on any source table: an Orchard or Airtable
mirror can be dropped and swapped while the timeline is installed. Before each
source's query the function asks ``marts_timeline.relation_ready`` whether the
caller has ``USAGE`` on the schema and ``SELECT`` on every table the source
reads, and whether each column it uses still has the type recorded when the
mapping was applied. If not, that source adds no rows: no error, no notice.

``email`` is the actor's address (who performed the action that caused the
event to be emitted): from an email column on the source row, from the
program's participant table (:class:`spec.Participants`) by the event's actor
ID (``email_ref`` or ``actor_ref``), or through an indirect parent link
(``email_via`` / ``participant_via``). An event with ``email_fallback`` reads
that column only when its actor ID is NULL. It never falls back to ``user_ref``. The
participant table has its own gate: a caller who may read a source but not the
participant table gets that source's rows with a NULL email, so the timeline
never shows an address its reader could not select. An indirect link gates its
parent table the same way, and the participant table too when the parent names
a ``user_ref``.

Every name in the SQL comes from a mapping that passed :func:`spec.plan` (names
checked by pattern) and :func:`resolve` (checked against ``pg_catalog``), and
is quoted again here; adapter SQL comes from :mod:`.adapters`.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any, Iterable

from .adapters import FAMILIES
from .spec import Event, Plan, Source, SpecError, Via

SCHEMA = "marts_timeline"
FUNCTION = f"{SCHEMA}.events_for"
FUNCTION_SIGNATURE = f"{FUNCTION}(text, text, timestamp with time zone)"
READY_FUNCTION = f"{SCHEMA}.relation_ready"
READY_SIGNATURE = f"{READY_FUNCTION}(text, text, text[], text[])"
VIEW = f"{SCHEMA}.events"

# The schema's comment, which lists the programs of the active mappings. The
# installer and every recompile write it.
SCHEMA_COMMENT_PREFIX = (
    "Cross-program event timeline compiled from reviewed mappings (ops.timeline_mappings). "
    "Read events, or events_for(p_program, p_user_ref, p_since) to filter by program, user or date; "
    "rows appear only for source tables the reader may read. user_ref is program-specific. Programs: "
)
NO_PROGRAMS = "none yet"


def schema_comment(programs: Iterable[str]) -> str:
    """The marts_timeline schema comment for the active mappings' programs."""
    names = sorted(set(programs))
    return SCHEMA_COMMENT_PREFIX + (", ".join(names) if names else NO_PROGRAMS) + "."

COLUMNS = (
    ("event_id", "text"),
    ("program", "text"),
    ("kind", "text"),
    ("occurred_on", "date"),
    ("occurred_at", "timestamp without time zone"),
    ("user_ref", "text"),
    ("email", "text"),
    ("project_ref", "text"),
    ("actor_ref", "text"),
    ("summary", "text"),
    ("source_schema", "text"),
    ("source_table", "text"),
    ("source_pk", "jsonb"),
    ("refs", "jsonb"),
)

VIEW_COMMENT = (
    "Cross-program timeline of source events: one row per action recorded in a base_* or derived_* "
    "table, for a person's or project's history across programs. The programs are the active rows of "
    "ops.timeline_mappings (the marts_timeline schema comment lists them). To filter by program, user or "
    "date, call marts_timeline.events_for(p_program, p_user_ref, p_since): the view builds every event "
    "before a WHERE applies. Sort by occurred_on, occurred_at, event_id. user_ref is program-specific "
    "(an email only for the ysws program). email is the actor's email (who performed the action that "
    "caused the event to be emitted, e.g. reviewer for a review or spot check, submitter for a "
    "submission; NULL when the actor cannot be reliably identified, never falling back to user_ref) "
    "and joins to marts_unified.hack_clubbers.email. One Unified YSWS approval can appear as both "
    "macondo/ysws_approved and ysws/ysws_project_approved, so cross-program counts must pick one. You "
    "see only events from tables you may read; others are left out silently, so missing rows can mean "
    "missing access. Mappings are reviewed through the Ops API."
)
COLUMN_COMMENTS = {
    "event_id": "Stable ID: program, kind and the source row key. Each kind has one source table.",
    "program": "Program the refs belong to (the mapping's program name).",
    "kind": "Action recorded by the source, e.g. project_created. A review decision is distinct from a "
            "Unified YSWS approval.",
    "occurred_on": "Source calendar day, including daily totals and date-only approvals.",
    "occurred_at": "Source wall clock, without timezone (timestamptz sources in UTC). NULL for day-only facts; "
                   "do not infer order within those days. Cross-source offsets are unverified.",
    "user_ref": "The program's participant ID (text), not necessarily the actor. For reviews, the submitter. "
                "Program-specific: an email only for the ysws program.",
    "email": "The actor's email (who did something that caused the event to be emitted) as lower(btrim(email)), "
             "the form of marts_unified.hack_clubbers.email: e.g. the reviewer for a review or spot check, the "
             "submitter for a project submission. Resolved from the event's actor email column, its actor ID in "
             "the program's participant table, or an indirect actor link. NULL when the actor cannot be reliably "
             "identified (never falls back to user_ref), the address is blank, or you may not read a table it "
             "comes from.",
    "project_ref": "The program's project ID (text) when linked directly.",
    "actor_ref": "The program's user ID of who performed the action, when mapped. A grant sender can differ "
                 "from its recipient.",
    "summary": "Searchable action, with an allowlisted outcome or a quantity (e.g. coding seconds) where mapped.",
    "source_schema": "Schema of the source table. Use with source_table and source_pk to check the record.",
    "source_table": "Source table name (unquoted).",
    "source_pk": "Source row key as a one-field object; values are text, including numeric IDs.",
    "refs": "Other program IDs for the event as an object, e.g. ship_id (a submission attempt) or order_id.",
}

# Relation kinds a source may be: tables, partitioned tables, materialized views, foreign tables.
SOURCE_RELKINDS = ("r", "p", "m", "f")


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def qualified(relation: str) -> str:
    schema, _, table = relation.partition(".")
    return f"{ident(schema)}.{ident(table)}"


def fingerprint(columns: dict[str, str]) -> dict[str, Any]:
    ordered = dict(sorted(columns.items()))
    digest = hashlib.sha256(json.dumps(ordered, separators=(",", ":")).encode()).hexdigest()
    return {"columns": ordered, "sha256": digest}


def drift_diff(recorded: dict[str, str], live: dict[str, str]) -> dict[str, list]:
    return {
        "added": sorted(set(live) - set(recorded)),
        "removed": sorted(set(recorded) - set(live)),
        "type_changed": [
            {"column": c, "from": recorded[c], "to": live[c]}
            for c in sorted(set(recorded) & set(live)) if recorded[c] != live[c]
        ],
    }


def has_drift(diff: dict[str, list]) -> bool:
    return any(diff.values())


# Live catalog


LIVE_COLUMNS_SQL = f"""
SELECT n.nspname, c.relname, a.attname, format_type(a.atttypid, NULL)
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE c.relkind IN ({", ".join(literal(k) for k in SOURCE_RELKINDS)})
  AND (n.nspname, c.relname) IN (SELECT * FROM unnest(%s::text[], %s::text[]))
ORDER BY 1, 2, a.attnum
"""


def live_columns(cur: Any, relations: Iterable[str]) -> dict[str, dict[str, str]]:
    """``schema.table`` -> column -> type for the relations that exist (from pg_catalog only)."""
    pairs = [r.partition(".") for r in sorted(set(relations))]
    if not pairs:
        return {}
    cur.execute(LIVE_COLUMNS_SQL, ([p[0] for p in pairs], [p[2] for p in pairs]))
    out: dict[str, dict[str, str]] = {}
    for schema, table, column, typ in cur.fetchall():
        out.setdefault(f"{schema}.{table}", {})[column] = typ
    return out


def resolve(plan: Plan, live: dict[str, dict[str, str]]) -> dict[str, dict[str, Any]]:
    """Check every column the plan reads against the live catalog; return the fingerprints.

    Raises :class:`SpecError` listing every missing relation, missing column and
    column whose type the mapping cannot use.
    """
    problems = []
    for relation, cols in sorted(plan.requirements().items()):
        if relation not in live:
            problems.append(f"{relation} does not exist (or is not a table)")
            continue
        for col, types in sorted(cols.items()):
            actual = live[relation].get(col)
            if actual is None:
                problems.append(f"{relation} has no column {col!r}")
            elif types and actual not in types:
                problems.append(f"{relation}.{col} is {actual}; this use needs one of {', '.join(types)}")
    if problems:
        raise SpecError("the mapping does not match the warehouse: " + "; ".join(problems))
    return {relation: fingerprint(live[relation]) for relation in plan.relations()}


# SQL generation


def _column_type(source: Source, column: str, fingerprints: dict[str, dict[str, Any]]) -> str:
    if source.adapter is None:
        relation, col = source.name, column
    else:
        origin = source.adapter.outputs[column]
        relation, _, col = origin.rpartition(".")
    try:
        return fingerprints[relation]["columns"][col]
    except KeyError:
        raise SpecError(f"no recorded type for {relation}.{col}; apply the mapping again") from None


def _in(typ: str, family: str) -> bool:
    return typ in FAMILIES[family]


PARTICIPANT_ALIAS = "tl_participant"
VIA_ALIAS = "tl_via"


def normalized_email(expr: str) -> str:
    """``lower(btrim(email))`` with blanks as NULL, as ``marts_unified.hack_clubbers.email``."""
    return f"NULLIF(lower(btrim({expr}::text)), '')"


def _participant_join(plan: Plan, user: str, user_type: str, fps: dict[str, dict[str, Any]],
                      alias: str = PARTICIPANT_ALIAS) -> str:
    """LEFT JOIN the participant row whose key equals ``user`` (an expression of ``user_type``)."""
    part = plan.participants
    key = f"pp.{ident(part.key)}"
    if user_type != fps[part.relation]["columns"][part.key]:
        user, key = f"{user}::text", f"{key}::text"
    return (f"LEFT JOIN LATERAL (\n"
            f"    SELECT {normalized_email(f'pp.{ident(part.email)}')} AS email\n"
            f"    FROM {qualified(part.relation)} pp WHERE {key} = {user}\n"
            f"    ORDER BY 1 NULLS LAST LIMIT 1\n"
            f") {alias} ON true\n")


def _via_sql(plan: Plan, source: Source, vias: tuple[Via, ...], index: int,
             fps: dict[str, dict[str, Any]]) -> tuple[str, str]:
    """(email expression, join clauses) for indirect link ``index`` in ``vias``.

    The parent table is grouped by its key and only keys with exactly one row
    are kept, so a ref matching no row or several rows gives a NULL email and
    never repeats an event. The grouped subquery is joined (not LATERAL), so
    the planner can hash it without an index on the parent key.
    """
    via = vias[index]
    suffix = f"_{index + 1}" if index else ""  # the first link keeps the plain aliases
    via_alias, part_alias = VIA_ALIAS + suffix, PARTICIPANT_ALIAS + suffix
    parent = fps[via.relation]["columns"]
    if via.user_ref:
        value, value_type = f"v.{ident(via.user_ref)}", parent[via.user_ref]
    else:
        value, value_type = normalized_email(f"v.{ident(via.email)}"), "text"
    key = f"{via_alias}.key"
    ref = f"r.{ident(via.ref)}"
    if via.shape == "single_element_array":
        # Nested, not AND: only CASE fixes the order, and jsonb_array_length raises on a scalar.
        ref = (f"CASE WHEN jsonb_typeof({ref}) = 'array' THEN "
               f"CASE WHEN jsonb_array_length({ref}) = 1 THEN {ref} ->> 0 END END")
        key = f"{key}::text"
    elif _column_type(source, via.ref, fps) != parent[via.key]:
        ref, key = f"{ref}::text", f"{key}::text"
    join = (f"LEFT JOIN (\n"
            f"    SELECT v.{ident(via.key)} AS key, (array_agg({value}))[1] AS value\n"
            f"    FROM {qualified(via.relation)} v WHERE v.{ident(via.key)} IS NOT NULL\n"
            f"    GROUP BY v.{ident(via.key)} HAVING count(*) = 1\n"
            f") {via_alias} ON {key} = {ref}\n")
    if via.email:
        return f"{via_alias}.value", join
    return f"{part_alias}.email", join + _participant_join(plan, f"{via_alias}.value", value_type, fps, part_alias)


def _via_gates(plan: Plan, vias: tuple[Via, ...], index: int, fps: dict[str, dict[str, Any]]) -> tuple[str, ...]:
    """The gates link ``index`` needs: its parent, and the participant table for a ``user_ref``."""
    via = vias[index]
    gates = (_gate(via.relation, via.columns(), fps),)
    if via.user_ref:
        part = plan.participants
        gates += (_gate(part.relation, (part.key, part.email), fps),)
    return gates


def _via_variants(plan: Plan, source: Source, vias: tuple[Via, ...], fps: dict[str, dict[str, Any]]
                  ) -> list[tuple[tuple[str, ...], tuple[str, str]]]:
    """(gates, (email expression, joins)) for every non-empty subset of ``vias``.

    Largest subsets first, so the first variant whose gates all pass uses every
    link the reader may read. A query never names a table outside its gates:
    PostgreSQL checks privileges on every table a query names, read or not.
    The email is the first link's that is not NULL, in mapping order.
    """
    n = len(vias)
    subsets = sorted((tuple(i for i in range(n) if mask >> i & 1) for mask in range(1, 2 ** n)),
                     key=lambda subset: (-len(subset), subset))
    out = []
    for subset in subsets:
        gates: list[str] = []
        for i in subset:
            gates += [g for g in _via_gates(plan, vias, i, fps) if g not in gates]
        parts = [_via_sql(plan, source, vias, i, fps) for i in subset]
        expr = parts[0][0] if len(parts) == 1 else f"coalesce({', '.join(p[0] for p in parts)})"
        out.append((tuple(gates), (expr, "".join(p[1] for p in parts))))
    return out


def _direct_event_email_sql(plan: Plan, source: Source, event: Event, fps: dict[str, dict[str, Any]],
                            *, allow_participants: bool) -> tuple[str, str] | None:
    """(email expression, join clause) for a non-``via`` event, else None."""
    link = plan.event_email_link(source, event)
    if link is None:
        return None
    kind, target = link
    if kind == "row":
        return normalized_email(f"r.{ident(target)}"), ""
    if kind != "participants":
        return None
    # The fallback applies only when the event has no actor ID: an actor whose
    # participant row is missing or erased keeps a NULL email.
    fallback = (f"CASE WHEN r.{ident(target)} IS NULL THEN "
                f"{normalized_email(f'r.{ident(event.email_fallback)}')} END"
                if event.email_fallback else None)
    if not allow_participants:
        return (fallback, "") if fallback else None
    part = plan.participants
    if source.adapter is None and source.name == part.relation and target == part.key:
        email_expr = normalized_email(f"r.{ident(part.email)}")  # the participant table itself
        join = ""
    else:
        email_expr = f"{PARTICIPANT_ALIAS}.email"
        join = _participant_join(plan, f"r.{ident(target)}", _column_type(source, target, fps), fps)
    if fallback:
        email_expr = f"coalesce({email_expr}, {fallback})"
    return email_expr, join


def _event_sql(program: str, source: Source, event: Event, fps: dict[str, dict[str, Any]],
               email: tuple[str, str] | None = None) -> str:
    def col(name: str) -> str:
        return f"r.{ident(name)}"

    def typ(name: str) -> str:
        return _column_type(source, name, fps)

    pk = f"{col(source.key)}::text"
    if event.at:
        at = col(event.at)
        if _in(typ(event.at), "timestamptz"):
            at = f"({at} AT TIME ZONE 'UTC')"
        clock, occurred_at, occurred_on = at, at, f"({at})::date"
    else:
        day = col(event.day)
        if not _in(typ(event.day), "date"):
            day = (f"CASE WHEN {day} ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$' "
                   f"AND pg_input_is_valid({day}, 'date') THEN {day}::date END")
        clock, occurred_at, occurred_on = day, "NULL::timestamp", day

    def ref(field: str) -> str:
        column = source.entities.get(field)
        return f"{col(column)}::text" if column else "NULL::text"

    actor = f"{col(event.actor_ref)}::text" if event.actor_ref else ref("actor_ref")
    detail = "NULL::text"
    if event.quantity:
        detail = f"{col(event.quantity[0])}::text || {literal(' ' + event.quantity[1])}"
    elif event.outcome:
        column, values = event.outcome
        allowed = ", ".join(literal(v) for v in values)
        detail = f"CASE WHEN {col(column)}::text IN ({allowed}) THEN {col(column)}::text END"
    if source.refs:
        pairs = ", ".join(f"{literal(name)}, {col(c)}" for name, c in source.refs.items())
        refs = f"jsonb_strip_nulls(jsonb_build_object({pairs}))"
    else:
        refs = "'{}'::jsonb"
    where = [f"{clock} IS NOT NULL"]
    if event.when:
        test, column = event.when
        where.append({"positive": f"{col(column)} > 0", "not_null": f"{col(column)} IS NOT NULL",
                      "is_true": f"{col(column)} IS TRUE"}[test])
    relation = ident(source.adapter.name) if source.adapter else qualified(source.name)
    label = event.kind.replace("_", " ")
    email_expr, join = email if email else ("NULL::text", "")
    return (
        f"SELECT {literal(f'{program}:{event.kind}:')} || {pk} AS event_id, {literal(program)}::text AS program,\n"
        f"       {literal(event.kind)}::text AS kind, {occurred_on} AS occurred_on,\n"
        f"       {occurred_at}::timestamp AS occurred_at, {ref('user_ref')} AS user_ref,\n"
        f"       {email_expr} AS email,\n"
        f"       {ref('project_ref')} AS project_ref, {actor} AS actor_ref,\n"
        f"       concat_ws(' ', {literal(label)}, {detail}) AS summary,\n"
        f"       {literal(source.schema)}::text AS source_schema, {literal(source.table)}::text AS source_table,\n"
        f"       jsonb_build_object({literal(source.key)}, {pk}) AS source_pk, {refs} AS refs\n"
        f"FROM {relation} r\n{join}WHERE {' AND '.join(where)}"
    )


def _gate(relation: str, columns: Iterable[str], fps: dict[str, dict[str, Any]]) -> str:
    schema, _, table = relation.partition(".")
    recorded = fps[relation]["columns"]
    cols = sorted(set(columns))
    names = ", ".join(literal(c) for c in cols)
    types = ", ".join(literal(recorded[c]) for c in cols)
    return (f"{READY_FUNCTION}({literal(schema)}, {literal(table)}, "
            f"ARRAY[{names}]::text[], ARRAY[{types}]::text[])")


@dataclass(frozen=True)
class CompiledSource:
    """The SQL for one source's events (a source whose events use different
    indirect links compiles to one of these per link group). ``query`` yields
    the function's columns.

    With a participant-table or indirect (``email_via`` / ``participant_via``)
    email, ``query`` joins those tables and runs only when ``email_gates``
    pass; otherwise the first of ``partial`` (gates, query) whose gates pass
    runs (fewer indirect links), else ``plain`` (the same rows, email NULL).
    An adapter with a plain variant works the same way: ``gates`` are its
    plain tables, ``email_gates`` add the tables only its actor lookup reads,
    and a reader who may not read those gets the rows with actor and email
    NULL, unless one of the adapter's ``variants`` (fewer lookup tables) is in
    ``partial`` and its gates pass. Without either, ``email_gates`` is empty
    and ``plain`` is None.
    """

    gates: tuple[str, ...]
    query: str
    email_gates: tuple[str, ...] = ()
    plain: str | None = None
    partial: tuple[tuple[tuple[str, ...], str], ...] = ()


def compile_plan(plan: Plan, fingerprints: dict[str, dict[str, Any]]) -> list[CompiledSource]:
    """The SQL and gates for each source (split by indirect link group when a source mixes them)."""
    out = []
    for source in plan.sources:
        # actor_gates: what the adapter's actor lookup reads beyond plain_prefix's tables.
        actor_gates: tuple[str, ...] = ()
        plain_prefix = ""
        adapter_variants: list[tuple[tuple[str, ...], str]] = []
        if source.adapter is None:
            gates = (_gate(source.name, source.columns(), fingerprints),)
            prefix = ""
        else:
            gates = tuple(_gate(rel, cols, fingerprints)
                          for rel, cols in sorted(source.adapter.requires.items()))
            prefix = source.adapter.sql + "\n"
            if source.adapter.plain_sql is not None:
                plain_gates = tuple(_gate(rel, cols, fingerprints)
                                    for rel, cols in sorted(source.adapter.plain_requires.items()))
                actor_gates = tuple(g for g in gates if g not in plain_gates)
                if actor_gates:
                    gates, plain_prefix = plain_gates, source.adapter.plain_sql + "\n"
                    for variant in source.adapter.variants:
                        v_all = tuple(_gate(rel, cols, fingerprints)
                                      for rel, cols in sorted(variant.requires.items()))
                        v_gates = tuple(g for g in v_all if g not in plain_gates)
                        if v_gates and v_gates != actor_gates:
                            adapter_variants.append((v_gates, variant.sql + "\n"))

        direct_events: list[Event] = []
        via_groups: dict[tuple[Via, ...], list[Event]] = {}
        for event in source.events:
            link = plan.event_email_link(source, event)
            if link is not None and link[0] == "via":
                via_groups.setdefault(link[1], []).append(event)
            else:
                direct_events.append(event)

        if direct_events:
            needs_part = any(
                (link := plan.event_email_link(source, e)) is not None and link[0] == "participants"
                for e in direct_events
            )

            def direct_query(allow_part: bool, head: str = prefix) -> str:
                events = "\nUNION ALL\n".join(
                    _event_sql(
                        plan.program, source, e, fingerprints,
                        _direct_event_email_sql(plan, source, e, fingerprints, allow_participants=allow_part),
                    )
                    for e in direct_events
                )
                return f"{head}SELECT e.* FROM (\n{events}\n) e"

            if actor_gates:
                if needs_part:
                    part = plan.participants
                    part_gate = _gate(part.relation, (part.key, part.email), fingerprints)
                    full_gates = (*actor_gates, part_gate) if part_gate not in actor_gates else actor_gates
                    partial: list[tuple[tuple[str, ...], str]] = []
                    seen: set[frozenset[str]] = {frozenset(full_gates)}

                    def _add_partial(g: tuple[str, ...], q: str) -> None:
                        key = frozenset(g)
                        if g and key not in seen:
                            seen.add(key)
                            partial.append((g, q))

                    for v_gates, v_prefix in adapter_variants:
                        vg = (*v_gates, part_gate) if part_gate not in v_gates else v_gates
                        _add_partial(vg, direct_query(True, v_prefix))
                    _add_partial((part_gate,), direct_query(True, plain_prefix))
                    _add_partial(actor_gates, direct_query(False))
                    for v_gates, v_prefix in adapter_variants:
                        _add_partial(v_gates, direct_query(False, v_prefix))
                    out.append(CompiledSource(
                        gates, direct_query(True), full_gates,
                        direct_query(False, plain_prefix), tuple(partial),
                    ))
                else:
                    partial_no_part: list[tuple[tuple[str, ...], str]] = []
                    seen_np: set[frozenset[str]] = {frozenset(actor_gates)}
                    for v_gates, v_prefix in adapter_variants:
                        key = frozenset(v_gates)
                        if v_gates and key not in seen_np:
                            seen_np.add(key)
                            partial_no_part.append((v_gates, direct_query(False, v_prefix)))
                    out.append(CompiledSource(
                        gates, direct_query(False), actor_gates,
                        direct_query(False, plain_prefix), tuple(partial_no_part),
                    ))
            elif needs_part:
                part = plan.participants
                email_gates = (_gate(part.relation, (part.key, part.email), fingerprints),)
                out.append(CompiledSource(gates, direct_query(True), email_gates, direct_query(False)))
            else:
                out.append(CompiledSource(gates, direct_query(False)))

        for vias, via_events in via_groups.items():
            def via_query(email: tuple[str, str] | None, *, _events: list[Event] = via_events) -> str:
                events = "\nUNION ALL\n".join(
                    _event_sql(plan.program, source, e, fingerprints, email)
                    for e in _events
                )
                return f"{prefix}SELECT e.* FROM (\n{events}\n) e"

            variants = _via_variants(plan, source, vias, fingerprints)
            (full_gates, full), rest = variants[0], variants[1:]
            out.append(CompiledSource(gates, via_query(full), full_gates, via_query(None),
                                      tuple((g, via_query(e)) for g, e in rest)))
    return out


def _indent(text: str, spaces: int) -> str:
    pad = " " * spaces
    return "\n".join(pad + line if line else line for line in text.splitlines())


_FILTER = ("WHERE (p_user_ref IS NULL OR e.user_ref = p_user_ref)",
           "  AND (v_since IS NULL OR coalesce(e.occurred_at, e.occurred_on::timestamp) >= v_since);")


def _return_query(query: str, spaces: int) -> list[str]:
    pad = " " * spaces
    return [pad + "RETURN QUERY", _indent(query, spaces), *(pad + line for line in _FILTER)]


def function_body(compiled: list[tuple[str, list[CompiledSource]]]) -> str:
    """The PL/pgSQL body for (program, compiled sources) pairs, in a stable order."""
    lines = [
        "",
        "#variable_conflict use_column",
        "DECLARE",
        "    v_since timestamp := p_since AT TIME ZONE 'UTC';",
        "BEGIN",
    ]
    for program, sources in sorted(compiled, key=lambda item: item[0]):
        for source in sources:
            cond = " AND\n       ".join((f"(p_program IS NULL OR p_program = {literal(program)})",
                                         *source.gates))
            lines.append(f"    IF {cond} THEN")
            if source.plain is None:
                lines += _return_query(source.query, 8)
            else:
                lines.append(f"        IF {' AND '.join(source.email_gates)} THEN")
                lines += _return_query(source.query, 12)
                for gates, query in source.partial:
                    lines.append(f"        ELSIF {' AND '.join(gates)} THEN")
                    lines += _return_query(query, 12)
                lines.append("        ELSE")
                lines += _return_query(source.plain, 12)
                lines.append("        END IF;")
            lines.append("    END IF;")
    lines += ["    RETURN;", "END", ""]
    return "\n".join(lines)


def body_sha256(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


def result_signature() -> str:
    """The function's result as ``pg_get_function_result`` prints it."""
    return "TABLE(" + ", ".join(f"{name} {typ}" for name, typ in COLUMNS) + ")"


INSTALLED_RESULT_SQL = "SELECT pg_get_function_result(to_regprocedure(%s))"


def view_sql() -> list[str]:
    """Create the view over the function and document it (as the view's owner)."""
    return [f"CREATE OR REPLACE VIEW {VIEW} WITH (security_invoker = true) AS SELECT * FROM {FUNCTION}()",
            f"COMMENT ON VIEW {VIEW} IS {literal(VIEW_COMMENT)}",
            *(f"COMMENT ON COLUMN {VIEW}.{name} IS {literal(text)}" for name, text in COLUMN_COMMENTS.items())]


def function_sql(body: str) -> str:
    require_tag = "$timeline$"
    if require_tag in body:
        raise SpecError("the compiled body contains its own quote tag")
    returns = ",\n    ".join(f"{name} {typ}" for name, typ in COLUMNS)
    return (
        f"CREATE OR REPLACE FUNCTION {FUNCTION}(\n"
        "    p_program text DEFAULT NULL,\n"
        "    p_user_ref text DEFAULT NULL,\n"
        "    p_since timestamptz DEFAULT NULL\n"
        f") RETURNS TABLE (\n    {returns}\n)\n"
        "LANGUAGE plpgsql STABLE SECURITY INVOKER PARALLEL RESTRICTED\n"
        "SET search_path = pg_catalog, pg_temp\n"
        f"AS {require_tag}{body}{require_tag}"
    )


def compile_function(entries: Iterable[tuple[Plan, dict[str, dict[str, Any]]]]) -> tuple[str, str]:
    """(CREATE OR REPLACE FUNCTION sql, body sha256) for the active mappings."""
    compiled = [(plan.program, compile_plan(plan, fps)) for plan, fps in entries]
    programs = [p for p, _ in compiled]
    if len(programs) != len(set(programs)):
        raise SpecError("two active mappings for one program")
    body = function_body(compiled)
    return function_sql(body), body_sha256(body)


READY_SQL = f"""CREATE OR REPLACE FUNCTION {READY_FUNCTION}(
    p_schema text, p_table text, p_columns text[], p_types text[]
) RETURNS boolean
LANGUAGE sql STABLE SECURITY INVOKER PARALLEL SAFE
SET search_path = pg_catalog, pg_temp
AS $ready$
SELECT coalesce((
    SELECT has_schema_privilege(c.relnamespace, 'USAGE')
       AND has_table_privilege(c.oid, 'SELECT')
       AND NOT EXISTS (
           SELECT FROM unnest(p_columns, p_types) AS want(col, typ)
           WHERE NOT EXISTS (
               SELECT FROM pg_attribute a
               WHERE a.attrelid = c.oid AND a.attname = want.col AND a.attnum > 0
                 AND NOT a.attisdropped AND format_type(a.atttypid, NULL) = want.typ
           )
       )
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = p_schema AND c.relname = p_table
      AND c.relkind IN ({", ".join(literal(k) for k in SOURCE_RELKINDS)})
), false)
$ready$"""


def preview_sql(plan: Plan, fingerprints: dict[str, dict[str, Any]]) -> str:
    """One read-only SELECT counting the plan's events per kind, for the query login.

    Columns: kind, events, distinct_ids, null_ids, attributed, with_email.
    """
    parts = [f"({source.query})" for source in compile_plan(plan, fingerprints)]
    union = "\nUNION ALL\n".join(parts)
    return (
        "SELECT e.kind, count(*) AS events, count(DISTINCT e.event_id) AS distinct_ids,\n"
        "       count(*) - count(e.event_id) AS null_ids, count(e.actor_ref) AS attributed,\n"
        "       count(e.email) AS with_email\n"
        f"FROM (\n{union}\n) e\nGROUP BY e.kind ORDER BY e.kind"
    )


BEFORE_COUNTS_SQL = (
    f"SELECT kind, count(*) AS events, count(DISTINCT event_id) AS distinct_ids, "
    f"count(*) - count(event_id) AS null_ids, count(actor_ref) AS attributed "
    f"FROM {FUNCTION}(%s) GROUP BY kind ORDER BY kind"
)
