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

# Kept here for callers that read them from the install module.
VIEW_COMMENT = compiler.VIEW_COMMENT
COLUMN_COMMENTS = compiler.COLUMN_COMMENTS


def _literal(value: str) -> str:
    return compiler.literal(value)


def _if_role(role: str, statement: str) -> str:
    return (
        f"DO $$ BEGIN IF EXISTS (SELECT FROM pg_roles WHERE rolname = {_literal(role)}) THEN "
        f"EXECUTE {_literal(statement)}; END IF; END $$;"
    )


def _if_column(column: str, statement: str) -> str:
    return (
        f"DO $$ BEGIN IF EXISTS (SELECT FROM pg_attribute WHERE attrelid = {_literal(compiler.VIEW)}::regclass "
        f"AND attname = {_literal(column)} AND NOT attisdropped) THEN "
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
    # A function compiled before a column was added keeps its columns until the
    # Ops API's next apply rebuilds it (manage.recompile), so comment only those.
    lines += [_if_column(name, f"COMMENT ON COLUMN {compiler.VIEW}.{name} IS {_literal(text)}")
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
