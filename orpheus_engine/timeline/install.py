"""SQL that installs the timeline as an administrator, owned by the ops login.

Idempotent. The owner (``hc_warehouse_ops``) owns ``ops.timeline_mappings``,
its history, the ``marts_timeline`` schema and everything in it, so the Ops API
can replace ``events_for`` without any broader privilege. Ownership gives it
nothing to read: the function runs with the caller's privileges.

An existing ``events_for`` is left as it is (the Ops API compiles it); a
missing one is created empty, so ``marts_timeline.events`` always answers.
"""

from __future__ import annotations

from . import compiler
from .manage import HISTORY_TABLE, MAPPINGS_TABLE, TABLE_DDL

# Logins that read the timeline. A missing one is skipped.
READER_ROLES = (
    "hc_warehouse_mcp",
    "hc_warehouse_agent",
    "hc_warehouse_ops_query",
    "hc_warehouse_scoped_select",
)

VIEW_COMMENT = (
    "Cross-program timeline of source events: one row per action recorded in a base_* or derived_* "
    "table, for a person's or project's history across programs. The programs are the active rows of "
    "ops.timeline_mappings (the marts_timeline schema comment lists them). To filter by program, user or "
    "date, call marts_timeline.events_for(p_program, p_user_ref, p_since): the view builds every event "
    "before a WHERE applies. Sort by occurred_on, occurred_at, event_id. user_ref is program-specific "
    "(an email only for the ysws program), so joining people across programs needs a mapping between "
    "their IDs. One Unified YSWS approval can appear as both macondo/ysws_approved and "
    "ysws/ysws_project_approved, so cross-program counts must pick one. You see only events from tables "
    "you may read; others are left out silently, so missing rows can mean missing access. Mappings are "
    "reviewed through the Ops API."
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
    "project_ref": "The program's project ID (text) when linked directly.",
    "actor_ref": "The program's user ID of who performed the action, when mapped. A grant sender can differ "
                 "from its recipient.",
    "summary": "Searchable action, with an allowlisted outcome or a quantity (e.g. coding seconds) where mapped.",
    "source_schema": "Schema of the source table. Use with source_table and source_pk to check the record.",
    "source_table": "Source table name (unquoted).",
    "source_pk": "Source row key as a one-field object; values are text, including numeric IDs.",
    "refs": "Other program IDs for the event as an object, e.g. ship_id (a submission attempt) or order_id.",
}


def _literal(value: str) -> str:
    return compiler.literal(value)


def _if_role(role: str, statement: str) -> str:
    return (
        f"DO $$ BEGIN IF EXISTS (SELECT FROM pg_roles WHERE rolname = {_literal(role)}) THEN "
        f"EXECUTE {_literal(statement)}; END IF; END $$;"
    )


def render_statements(owner: str, readers: tuple[str, ...] = READER_ROLES) -> list[str]:
    o = compiler.ident(owner)
    empty_sql, _ = compiler.compile_function([])
    lines = ["CREATE SCHEMA IF NOT EXISTS ops;"]
    lines += [stmt.strip() + ";" for stmt in TABLE_DDL]
    lines += [f"ALTER TABLE {MAPPINGS_TABLE} OWNER TO {o};", f"ALTER TABLE {HISTORY_TABLE} OWNER TO {o};"]
    lines += [
        f"CREATE SCHEMA IF NOT EXISTS {compiler.SCHEMA};",
        f"ALTER SCHEMA {compiler.SCHEMA} OWNER TO {o};",
        # The programs of the active mappings, as manage.recompile writes them.
        "DO $comment$ BEGIN EXECUTE 'COMMENT ON SCHEMA " + compiler.SCHEMA + " IS ' || quote_literal("
        + _literal(compiler.SCHEMA_COMMENT_PREFIX)
        + f" || coalesce((SELECT string_agg(DISTINCT program, ', ' ORDER BY program) FROM {MAPPINGS_TABLE} "
        + "WHERE status = 'active'), " + _literal(compiler.NO_PROGRAMS) + ") || '.'); END $comment$;",
        compiler.READY_SQL + ";",
        f"ALTER FUNCTION {compiler.READY_SIGNATURE} OWNER TO {o};",
        "DO $install$ BEGIN IF to_regprocedure(" + _literal(compiler.FUNCTION_SIGNATURE)
        + ") IS NULL THEN EXECUTE " + _literal(empty_sql) + "; END IF; END $install$;",
        f"ALTER FUNCTION {compiler.FUNCTION_SIGNATURE} OWNER TO {o};",
        f"CREATE OR REPLACE VIEW {compiler.VIEW} WITH (security_invoker = true) AS "
        f"SELECT * FROM {compiler.FUNCTION}();",
        f"ALTER VIEW {compiler.VIEW} OWNER TO {o};",
        f"COMMENT ON VIEW {compiler.VIEW} IS {_literal(VIEW_COMMENT)};",
    ]
    lines += [f"COMMENT ON COLUMN {compiler.VIEW}.{name} IS {_literal(text)};"
              for name, text in COLUMN_COMMENTS.items()]
    for role in readers:
        r = compiler.ident(role)
        for statement in (
            f"GRANT USAGE ON SCHEMA {compiler.SCHEMA} TO {r}",
            f"GRANT SELECT ON {compiler.VIEW} TO {r}",
            f"GRANT EXECUTE ON FUNCTION {compiler.FUNCTION_SIGNATURE} TO {r}",
            f"GRANT EXECUTE ON FUNCTION {compiler.READY_SIGNATURE} TO {r}",
        ):
            lines.append(_if_role(role, statement))
    return lines


def render_sql(owner: str, readers: tuple[str, ...] = READER_ROLES) -> str:
    return "\n".join(["BEGIN;", "SET LOCAL lock_timeout = '10s';", *render_statements(owner, readers),
                      "COMMIT;"]) + "\n"
