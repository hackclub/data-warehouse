"""Turn validated mappings into ``marts_timeline.events_for`` (PL/pgSQL) and preview queries.

The generated function is ``SECURITY INVOKER`` and its body is a string, so
PostgreSQL records no dependency on any source table: an Orchard or Airtable
mirror can be dropped and swapped while the timeline is installed. Before each
source's query the function asks ``marts_timeline.relation_ready`` whether the
caller has ``USAGE`` on the schema and ``SELECT`` on every table the source
reads, and whether each column it uses still has the type recorded when the
mapping was applied. If not, that source adds no rows: no error, no notice.

Every name in the SQL comes from a mapping that passed :func:`spec.plan` (names
checked by pattern) and :func:`resolve` (checked against ``pg_catalog``), and
is quoted again here; adapter SQL comes from :mod:`.adapters`.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable

from .adapters import FAMILIES
from .spec import Event, Plan, Source, SpecError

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
    ("project_ref", "text"),
    ("actor_ref", "text"),
    ("summary", "text"),
    ("source_schema", "text"),
    ("source_table", "text"),
    ("source_pk", "jsonb"),
    ("refs", "jsonb"),
)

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


def _event_sql(program: str, source: Source, event: Event, fps: dict[str, dict[str, Any]]) -> str:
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
    return (
        f"SELECT {literal(f'{program}:{event.kind}:')} || {pk} AS event_id, {literal(program)}::text AS program,\n"
        f"       {literal(event.kind)}::text AS kind, {occurred_on} AS occurred_on,\n"
        f"       {occurred_at}::timestamp AS occurred_at, {ref('user_ref')} AS user_ref,\n"
        f"       {ref('project_ref')} AS project_ref, {actor} AS actor_ref,\n"
        f"       concat_ws(' ', {literal(label)}, {detail}) AS summary,\n"
        f"       {literal(source.schema)}::text AS source_schema, {literal(source.table)}::text AS source_table,\n"
        f"       jsonb_build_object({literal(source.key)}, {pk}) AS source_pk, {refs} AS refs\n"
        f"FROM {relation} r\nWHERE {' AND '.join(where)}"
    )


def _gate(relation: str, columns: Iterable[str], fps: dict[str, dict[str, Any]]) -> str:
    schema, _, table = relation.partition(".")
    recorded = fps[relation]["columns"]
    cols = sorted(set(columns))
    names = ", ".join(literal(c) for c in cols)
    types = ", ".join(literal(recorded[c]) for c in cols)
    return (f"{READY_FUNCTION}({literal(schema)}, {literal(table)}, "
            f"ARRAY[{names}]::text[], ARRAY[{types}]::text[])")


def compile_plan(plan: Plan, fingerprints: dict[str, dict[str, Any]]) -> list[tuple[tuple[str, ...], str]]:
    """(gates, query) for each source: the query yields the function's columns."""
    out = []
    for source in plan.sources:
        if source.adapter is None:
            gates = (_gate(source.name, source.columns(), fingerprints),)
            prefix = ""
        else:
            gates = tuple(_gate(rel, cols, fingerprints)
                          for rel, cols in sorted(source.adapter.requires.items()))
            prefix = source.adapter.sql + "\n"
        events = "\nUNION ALL\n".join(_event_sql(plan.program, source, e, fingerprints)
                                      for e in source.events)
        out.append((gates, f"{prefix}SELECT e.* FROM (\n{events}\n) e"))
    return out


def _indent(text: str, spaces: int) -> str:
    pad = " " * spaces
    return "\n".join(pad + line if line else line for line in text.splitlines())


def function_body(compiled: list[tuple[str, list[tuple[tuple[str, ...], str]]]]) -> str:
    """The PL/pgSQL body for (program, compiled sources) pairs, in a stable order."""
    lines = [
        "",
        "#variable_conflict use_column",
        "DECLARE",
        "    v_since timestamp := p_since AT TIME ZONE 'UTC';",
        "BEGIN",
    ]
    for program, sources in sorted(compiled, key=lambda item: item[0]):
        for gates, query in sources:
            cond = " AND\n       ".join((f"(p_program IS NULL OR p_program = {literal(program)})", *gates))
            lines.append(f"    IF {cond} THEN")
            lines.append("        RETURN QUERY")
            lines.append(_indent(query, 8))
            lines.append("        WHERE (p_user_ref IS NULL OR e.user_ref = p_user_ref)")
            lines.append("          AND (v_since IS NULL OR coalesce(e.occurred_at, e.occurred_on::timestamp) "
                         ">= v_since);")
            lines.append("    END IF;")
    lines += ["    RETURN;", "END", ""]
    return "\n".join(lines)


def body_sha256(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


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

    Columns: kind, events, distinct_ids, null_ids, attributed.
    """
    parts = [f"({query})" for _, query in compile_plan(plan, fingerprints)]
    union = "\nUNION ALL\n".join(parts)
    return (
        "SELECT e.kind, count(*) AS events, count(DISTINCT e.event_id) AS distinct_ids,\n"
        "       count(*) - count(e.event_id) AS null_ids, count(e.actor_ref) AS attributed\n"
        f"FROM (\n{union}\n) e\nGROUP BY e.kind ORDER BY e.kind"
    )


BEFORE_COUNTS_SQL = (
    f"SELECT kind, count(*) AS events, count(DISTINCT event_id) AS distinct_ids, "
    f"count(*) - count(event_id) AS null_ids, count(actor_ref) AS attributed "
    f"FROM {FUNCTION}(%s) GROUP BY kind ORDER BY kind"
)
