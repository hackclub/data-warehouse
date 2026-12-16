"""Hints for the query tool's common "no such table" and "no such column" errors.

Agents keep guessing shapes that are gone or never existed:

- dlt's Airtable child tables (``base_airtable_<base>.<parent>__<field>``) and
  bookkeeping columns (``_dlt_id``, ``_dlt_load_id``, ``_dlt_parent_id``). The
  native Airtable sync replaced dlt on 2026-12-11: a link, lookup or
  multi-select field is a JSON list on the parent table, and rows join on
  ``record_id``.
- Mart columns that do not exist (``occurred_at`` on a table that has
  ``occurred_on``). For a query that reads one table, the hint lists that
  table's columns, closest to the missing name first.

Every lookup reads the catalog with the caller's privileges: a scoped caller
(scoped.py) only hears about tables in their scope that their role may read,
and never about anything else. A missing table gets no hint for a scoped
caller at all, so their "missing or not yours" reply stays the same.

Best-effort: the caller wraps ``error_hint`` so a failed lookup only means no
hint.
"""

from __future__ import annotations

import difflib
import re
from typing import Any, Optional

from db import _lex, _privilege_role, is_visible_schema
from scoped import current_scope

UNDEFINED_TABLE = "42P01"
UNDEFINED_COLUMN = "42703"
HINTED_SQLSTATES = frozenset({UNDEFINED_TABLE, UNDEFINED_COLUMN})

AIRTABLE_PREFIX = "base_airtable_"
NATIVE_AIRTABLE_SINCE = "2026-12-11"
REMOVED_DLT_COLUMNS = frozenset({"_dlt_id", "_dlt_load_id", "_dlt_parent_id"})
MAX_LISTED_COLUMNS = 20
# Name pairs a hint looks up at most. alias.column pairs count too (the catalog
# lookup drops them), so this is well above the tables any one query reads.
MAX_RELATIONS = 200

DLT_COLUMN_HINT = (
    f"Hint: No dlt columns here since {NATIVE_AIRTABLE_SINCE}: join on record_id; "
    "freshness is max(_synced_at)"
)

# Columns of the named relations the role may read (schema USAGE and table SELECT).
COLUMNS_SQL = """
SELECT n.nspname AS schema_name,
       c.relname AS table_name,
       a.attname AS column_name,
       pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type
FROM unnest(%s::text[], %s::text[]) AS r(schema_name, table_name)
JOIN pg_catalog.pg_namespace n ON n.nspname = r.schema_name
JOIN pg_catalog.pg_class c
  ON c.relnamespace = n.oid AND c.relname = r.table_name
 AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
JOIN pg_catalog.pg_attribute a
  ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE pg_catalog.has_schema_privilege(COALESCE(%s::name, current_user), n.oid, 'USAGE')
  AND pg_catalog.has_table_privilege(COALESCE(%s::name, current_user), c.oid, 'SELECT')
ORDER BY n.nspname, c.relname, a.attnum
LIMIT 5000
"""

_MISSING_RELATION = re.compile(r'relation "([^"]+)" does not exist')
_MISSING_COLUMN = re.compile(r'column (?:"?[^".\s]+"?\.)?"?([^"\s]+)"? does not exist')


def relations_in_sql(sql: str) -> list[tuple[str, str]]:
    """Every ``schema.table`` the SQL names, as PostgreSQL would resolve the names.

    Function calls (``schema.f(...)``) and the ``table.column`` of a
    ``schema.table.column`` are left out. ``alias.column`` pairs are kept: the
    catalog lookup drops them, as no such table exists.
    """
    tokens = _lex(sql).tokens
    found: list[tuple[str, str]] = []
    for i in range(len(tokens) - 2):
        first, dot, second = tokens[i], tokens[i + 1], tokens[i + 2]
        if first[0] not in ("word", "quoted") or dot != ("punct", ".") or second[0] not in ("word", "quoted"):
            continue
        if i > 0 and tokens[i - 1] == ("punct", "."):
            continue
        if i + 3 < len(tokens) and tokens[i + 3] == ("punct", "("):
            continue
        key = (first[1], second[1])
        if key not in found:
            found.append(key)
    return found[:MAX_RELATIONS]


def missing_relation(message: str) -> Optional[tuple[Optional[str], str]]:
    """(schema or None, table) from 'relation "s.t" does not exist'."""
    match = _MISSING_RELATION.search(message or "")
    if not match:
        return None
    name = match.group(1)
    if "." in name:
        schema, table = name.split(".", 1)
        return schema, table
    return None, name


def missing_column(message: str) -> Optional[str]:
    """The column name from 'column "x" does not exist' or 'column t.x does not exist'."""
    match = _MISSING_COLUMN.search(message or "")
    return match.group(1) if match else None


def _ident(name: str) -> str:
    if re.fullmatch(r"[a-z_][a-z0-9_$]*", name):
        return name
    return '"' + name.replace('"', '""') + '"'


def dlt_child_hint(schema: str, parent: str, field: Optional[str], data_type: Optional[str]) -> str:
    """The hint for a dlt child table ``schema.parent__field``.

    ``field`` is named only when it is a column of the parent (``data_type`` is
    its type); a text column holding a JSON list is cast to jsonb first.
    """
    where = f"{_ident(schema)}.{_ident(parent)}"
    if field is None:
        column = "<column>"
        elements = f"jsonb_array_elements_text({column})"
        first = f"{column}->>0"
    else:
        column = _ident(field)
        kind = (data_type or "").lower()
        if kind == "jsonb":
            elements, first = f"jsonb_array_elements_text({column})", f"{column}->>0"
        elif kind == "json":
            elements, first = f"json_array_elements_text({column})", f"{column}->>0"
        elif kind.endswith("[]"):
            elements, first = f"unnest({column})", f"{column}[1]"
        else:
            elements = f"jsonb_array_elements_text({column}::jsonb)"
            first = f"({column}::jsonb)->>0"
    text = (
        f"Hint: Since {NATIVE_AIRTABLE_SINCE} base_airtable_* tables come from the native "
        "Airtable sync: link, lookup and multi-select fields are JSON lists on "
        f"{where} ({elements}, first value {first})"
    )
    if field is None:
        text += f"; list_columns(schema_name='{schema}', table_name='{parent}') shows its columns"
    return text + "."


def column_list_hint(schema: str, table: str, missing: str, columns: list[str]) -> str:
    """Up to MAX_LISTED_COLUMNS of ``columns``, the closest to ``missing`` first."""
    close = difflib.get_close_matches(missing, columns, n=5, cutoff=0.5)
    ordered = close + [c for c in columns if c not in close]
    shown = ordered[:MAX_LISTED_COLUMNS]
    more = len(columns) - len(shown)
    text = (
        f"Hint: {schema}.{table} has no column {missing!r}. Its columns"
        + (" (closest first)" if close else "")
        + f": {', '.join(shown)}"
    )
    if more > 0:
        text += f", and {more} more (list_columns(schema_name='{schema}', table_name='{table}', search='...'))"
    return text + "."


async def _readable_columns(db: Any, relations: list[tuple[str, str]]) -> dict[tuple[str, str], list[tuple[str, str]]]:
    """(schema, table) -> [(column, type)] for the relations the caller may see and read."""
    relations = [r for r in relations if is_visible_schema(r[0])]
    if not relations:
        return {}
    role = _privilege_role()
    rows, _ = await db.execute_query_with_params(
        COLUMNS_SQL,
        ([s for s, _ in relations], [t for _, t in relations], role, role),
    )
    out: dict[tuple[str, str], list[tuple[str, str]]] = {}
    for row in rows:
        key = (row["schema_name"], row["table_name"])
        if not is_visible_schema(key[0]):
            continue
        out.setdefault(key, []).append((row["column_name"], row["data_type"]))
    return out


async def error_hint(db: Any, sql: str, sqlstate: Optional[str], message: str) -> Optional[str]:
    """A hint for a failed query's undefined table or column, or None."""
    scoped = current_scope() is not None
    if sqlstate == UNDEFINED_TABLE:
        if scoped:
            # Their reply for a missing or forbidden table stays the same.
            return None
        missing = missing_relation(message)
        if not missing or not missing[0]:
            return None
        schema, table = missing
        if not schema.startswith(AIRTABLE_PREFIX) or "__" not in table:
            return None
        parent, field = table.split("__", 1)
        if not parent or not field:
            return None
        columns = (await _readable_columns(db, [(schema, parent)])).get((schema, parent), [])
        types = dict(columns)
        if field in types:
            return dlt_child_hint(schema, parent, field, types[field])
        return dlt_child_hint(schema, parent, None, None)

    if sqlstate == UNDEFINED_COLUMN:
        column = missing_column(message)
        if not column:
            return None
        named = [r for r in relations_in_sql(sql) if is_visible_schema(r[0])]
        if column in REMOVED_DLT_COLUMNS and any(s.startswith(AIRTABLE_PREFIX) for s, _ in named):
            return DLT_COLUMN_HINT
        readable = await _readable_columns(db, named)
        if len(readable) != 1:
            return None
        (schema, table), columns = next(iter(readable.items()))
        names = [name for name, _ in columns]
        if column in names:
            return None
        return column_list_hint(schema, table, column, names)
    return None
