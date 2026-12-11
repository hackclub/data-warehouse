"""
HTTP MCP server for read-only data warehouse queries.

Provides tools for:
- query: Execute SQL and cache results
- get_rows: Paginate cached results
- grep_rows: Search within cached results
- list_schemas: List database schemas, ranked, with their descriptions
- list_tables: List a schema's tables with approximate row and column counts
- list_columns: List (and filter) a table's columns
- search_catalog: Find tables and columns by name across schemas
- describe_schema: Get schema documentation with sample data
"""

import asyncio
import contextlib
import contextvars
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

from dotenv import load_dotenv
from mcp.server import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.types import Tool, TextContent
from psycopg_pool import PoolTimeout
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse

from auth_store import digest
from oauth import OAuth

import psycopg
from db import (
    SEARCH_FETCH_LIMIT,
    SQLValidationError,
    close_database,
    get_database,
    group_schemas,
    init_database,
)
from discovery import (
    SEARCH_DEFAULT_LIMIT,
    SEARCH_MAX_LIMIT,
    SchemaEntry,
    format_schema_line,
    format_search_reply,
    format_tables_reply,
    rank_schemas,
)
from cache import get_cache

# Load environment variables
load_dotenv(Path(__file__).with_name(".env"))
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# Current user context (firstname, lastname) for SQL query attribution
_current_user: contextvars.ContextVar[tuple[str, str] | None] = contextvars.ContextVar('current_user', default=None)
# Short SHA-256 prefix of the authenticated bearer token (never the token itself)
_current_token_fp: contextvars.ContextVar[str | None] = contextvars.ContextVar('current_token_fp', default=None)

_current_identity: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "current_identity", default=None
)
_current_auth: contextvars.ContextVar[OAuth | None] = contextvars.ContextVar(
    "current_auth", default=None
)
_current_session_hash: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "current_session_hash", default=None
)

AUDIT_SQL_MAX_CHARS = 4000
# Discovery arguments recorded in the audit log, so schema and table searches show
# up in audit analytics. Strings are cut to 500 characters.
AUDITED_FILTER_ARGUMENTS = ("prefix", "search")
AUDITED_FLAG_ARGUMENTS = ("include_excluded", "include_dlt")


def _token_fingerprint(token: str) -> str:
    return digest(token)[:12]


def _format_caller(user_info: tuple[str, str] | None) -> str:
    if not user_info:
        return "unknown"
    parts = [p.strip() for p in user_info if p and p.strip()]
    return " ".join(parts) if parts else "unknown"


async def _emit_audit_log(
    *,
    tool: str,
    arguments: dict[str, Any],
    user_info: tuple[str, str] | None,
    token_fp: str | None,
    outcome: str,
    duration_ms: int,
    row_count: int | None = None,
    query_id: str | None = None,
    error: str | None = None,
    event: str = "mcp_tool_call",
    request_id: str | None = None,
) -> None:
    record: dict[str, Any] = {
        "event": event,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "tool": tool,
        "caller": _format_caller(user_info),
        "token_fingerprint": token_fp or "none",
        "outcome": outcome,
        "duration_ms": duration_ms,
    }
    identity = _current_identity.get()
    if request_id:
        record["request_id"] = request_id
    if identity:
        record["caller_subject"] = identity["subject"]
        record["caller_email"] = identity["email"]
    if tool == "query" and isinstance(arguments.get("sql"), str):
        sql = arguments["sql"]
        record["sql"] = sql[:AUDIT_SQL_MAX_CHARS]
        if len(sql) > AUDIT_SQL_MAX_CHARS:
            record["sql_truncated"] = True
    for key in ("offset", "limit", "preview_rows"):
        if isinstance(arguments.get(key), int):
            record[key] = arguments[key]
    if tool == "grep_rows" and isinstance(arguments.get("pattern"), str):
        record["pattern"] = arguments["pattern"][:AUDIT_SQL_MAX_CHARS]
    for argument, field in (("schema_name", "schema"), ("table_name", "table")):
        if isinstance(arguments.get(argument), str):
            record[field] = arguments[argument][:500]
    # Catalog filters (list_schemas, list_tables, list_columns, search_catalog).
    for key in AUDITED_FILTER_ARGUMENTS:
        if isinstance(arguments.get(key), str):
            record[key] = arguments[key][:500]
    for key in AUDITED_FLAG_ARGUMENTS:
        if isinstance(arguments.get(key), bool):
            record[key] = arguments[key]
    if query_id is not None:
        record["query_id"] = query_id
    elif isinstance(arguments.get("query_id"), str):
        record["query_id"] = arguments["query_id"][:500]
    if row_count is not None:
        record["row_count"] = row_count
    if error is not None:
        record["error"] = error[:500]
    # PostgreSQL JSONB cannot store NUL or unpaired surrogate code points.
    record = {
        key: value.replace("\x00", "\ufffd").encode("utf-8", "replace").decode()
        if isinstance(value, str) else value
        for key, value in record.items()
    }
    if event == "mcp_tool_call":
        logger.info("mcp_audit %s", json.dumps(record, separators=(",", ":")))

    auth = _current_auth.get()
    if auth:
        try:
            await auth.store.audit(record)
        except (psycopg.Error, PoolTimeout):
            logger.error("Could not write the MCP audit record to Postgres")
            raise RuntimeError("Request audit is temporarily unavailable") from None


# There is no freshness tool: agents read the freshness views with SQL. This
# text goes in the server instructions, the query tool description and the
# list_schemas reply, because some clients drop server instructions.
FRESHNESS_HINT = (
    "Before trusting recent data, query marts_ops.mirror_freshness "
    "(one row per schema: status, last_synced_at, age_hours, is_stale) or "
    "marts_ops.asset_freshness (one row per asset). It shows sync "
    "time only: incremental mirrors may keep rows deleted at the source."
)

# Agents used to read information_schema with the query tool to find tables and
# columns. These tools answer that from the catalog directly, so the text goes in
# the server instructions and the query tool's description.
DISCOVERY_HINT = (
    "To find data, use the catalog tools rather than querying information_schema: "
    "list_schemas(search='...') ranks schemas (marts and core sources first), "
    "list_tables(schema_name='...') lists tables with approximate row counts, "
    "list_columns(..., search='...') filters a wide table's columns, and "
    "search_catalog(search='...') finds tables and columns by name everywhere."
)

# list_schemas: a filtered call returns at most LIST_SCHEMAS_DEFAULT_LIMIT schemas
# unless the caller sets limit, and never more than LIST_SCHEMAS_MAX_LIMIT.
LIST_SCHEMAS_DEFAULT_LIMIT = 50
LIST_SCHEMAS_MAX_LIMIT = 500

# list_tables: tables per reply.
LIST_TABLES_DEFAULT_LIMIT = 200
LIST_TABLES_MAX_LIMIT = 1000

# Airtable schemas named in the unfiltered overview, when they exist.
FEATURED_AIRTABLE_SCHEMAS = (
    "base_airtable_raw_all_bases",
    "base_airtable_unified_ysws_projects_db",
)


def _normalize_filter(value: Any) -> Any:
    """Treat a missing, empty or whitespace-only string filter as no filter."""
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return value


def _describe_filters(prefix: str | None, search: str | None) -> str:
    parts = []
    if prefix is not None:
        parts.append(f"prefix={prefix!r}")
    if search is not None:
        parts.append(f"search={search!r}")
    return ", ".join(parts)


# validate_sql's refusal of query_to_xml and similar suggests other ways to count
# rows. Its text is shared with warehouse_ops/sql_guard.py, which has no
# list_tables tool, so this tool adds that pointer here.
LIST_TABLES_ROW_COUNT_HINT = (
    "; the list_tables tool gives approximate row counts for every table in a schema"
)


def with_list_tables_hint(message: str) -> str:
    if "For row counts" in message:
        return message + LIST_TABLES_ROW_COUNT_HINT
    return message


def format_schema_overview(schemas: list[str], hidden_excluded: int = 0) -> str:
    """Unfiltered list_schemas reply: core schemas in full, per-base namespaces counted."""
    groups = group_schemas(schemas)
    orchard = groups["base_orchard_"]
    airtable = groups["base_airtable_"]
    lines = [
        f"Available schemas: {len(schemas)} total. "
        f"The {len(orchard)} base_orchard_* and {len(airtable)} base_airtable_* "
        "schemas are counted, not listed.",
    ]
    sections = (
        ("marts", "Modelled tables (marts_*, prefer these)"),
        ("derived", "Tables behind the marts views (derived_*, same rows and names)"),
        ("base", "Raw source data (base_*)"),
        ("other", "Other schemas"),
    )
    for key, title in sections:
        names = groups[key]
        if not names:
            continue
        lines.append("")
        lines.append(f"{title}, {len(names)}:")
        lines.extend(f"  - {name}" for name in names)

    lines.append("")
    lines.append(
        f"Orchard program databases (base_orchard_<program>): {len(orchard)} schemas."
    )
    if orchard:
        lines.append(
            "  Browse with list_schemas(prefix='base_orchard_', search='<program>')."
        )

    lines.append("")
    lines.append(f"Airtable bases (base_airtable_<base>): {len(airtable)} schemas.")
    if airtable:
        present = set(airtable)
        featured = [name for name in FEATURED_AIRTABLE_SCHEMAS if name in present]
        if featured:
            lines.append(f"  Key schemas: {', '.join(featured)}")
        lines.append(
            "  Browse with list_schemas(prefix='base_airtable_', search='<base name>')."
        )
        if "base_airtable_raw_all_bases" in present:
            lines.append(
                "  To find a base by its Airtable name or ID, query "
                "base_airtable_raw_all_bases.bases (base_id, base_name)."
            )

    if hidden_excluded:
        lines.append(
            f"  Not counted: {hidden_excluded} unsynced Orchard targets whose tables are all "
            "excluded (list_schemas(search='...', include_excluded=true) shows them)."
        )

    lines.append("")
    lines.append(
        "Search with list_schemas(search='...') (ranked, with descriptions). "
        "Then list_tables(schema_name='...') for tables and row counts, or "
        "search_catalog(search='...') to find a table or column by name."
    )
    lines.append(FRESHNESS_HINT)
    return "\n".join(lines)


def format_schema_matches(
    matches: list[SchemaEntry],
    prefix: str | None,
    search: str | None,
    limit: int,
    limit_capped: bool,
    hidden_excluded: int = 0,
) -> str:
    """Filtered list_schemas reply: ranked matches with labels and descriptions."""
    total = len(matches)
    shown = matches[:limit]
    filters = _describe_filters(prefix, search)
    where = f" matching {filters}" if filters else ""
    hidden_note = (
        f"{hidden_excluded} unsynced Orchard target schema"
        f"{'s' if hidden_excluded != 1 else ''} whose tables are all excluded from sync "
        f"{'are' if hidden_excluded != 1 else 'is'} hidden; pass include_excluded=true to list "
        f"{'them' if hidden_excluded != 1 else 'it'}."
    ) if hidden_excluded else ""

    if total == 0:
        lines = [f"No schemas{where}."]
        if hidden_note:
            lines.append(hidden_note)
        lines.append("")
        lines.append(
            "Call list_schemas() with no arguments for an overview of every namespace, "
            "or search_catalog(search='...') to find a table or column by name."
        )
        return "\n".join(lines)

    truncated = len(shown) < total
    if truncated:
        header = f"Schemas{where} (showing {len(shown)} of {total}, best first):"
    else:
        header = f"Schemas{where} ({total}, best first):"
    lines = [header]
    lines.extend(format_schema_line(entry) for entry in shown)

    lines.append("")
    lines.append(
        "Ranked: [mart] (modelled, prefer these), then [derived] (the tables behind "
        "the marts views) and [core source] (curated base_* schemas), then per-base and per-program syncs, then [secondary] dated, temp "
        "and copy schemas."
    )
    if truncated:
        advice = [f"Showing {len(shown)} of {total}."]
        advice.append(
            "Narrow with search='...' or "
            + ("a longer prefix" if prefix else "prefix='...'")
            + (
                f", or raise limit (up to {LIST_SCHEMAS_MAX_LIMIT})."
                if len(shown) < LIST_SCHEMAS_MAX_LIMIT
                else "."
            )
        )
        if limit_capped:
            advice.append(f"limit is capped at {LIST_SCHEMAS_MAX_LIMIT}.")
        lines.append(" ".join(advice))
    if hidden_note:
        lines.append(hidden_note)

    lines.append("")
    lines.append(
        "Next: list_tables(schema_name='...') lists a schema's tables with row counts; "
        "describe_schema(schema_name='...') adds columns and sample rows."
    )
    return "\n".join(lines)


def _optional_int(arguments: dict[str, Any], key: str, default: int, maximum: int | None = None) -> int:
    """A non-negative integer argument, or ``default``; capped at ``maximum``."""
    value = arguments.get(key)
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{key} must be a non-negative integer")
    return min(value, maximum) if maximum is not None else value


def _optional_bool(arguments: dict[str, Any], key: str) -> bool:
    value = arguments.get(key)
    if value is None:
        return False
    if not isinstance(value, bool):
        raise ValueError(f"{key} must be true or false")
    return value


def _optional_str(arguments: dict[str, Any], key: str) -> str | None:
    value = _normalize_filter(arguments.get(key))
    if value is not None and not isinstance(value, str):
        raise ValueError(f"{key} must be a string")
    return value


# Create MCP server
mcp = Server("warehouse-mcp", instructions=DISCOVERY_HINT + "\n\n" + FRESHNESS_HINT)

# HTTP transport - messages path (root for Streamable HTTP compatibility)
session_manager = StreamableHTTPSessionManager(app=mcp, stateless=True)


def format_rows_for_display(rows: list[dict[str, Any]], columns: list[str], truncate_values: bool = False) -> str:
    """Format rows as a readable table string.

    Args:
        rows: List of row dictionaries
        columns: Column names in display order
        truncate_values: If True, truncate cell values to 100 characters (for previews)
    """
    if not rows:
        return "(no rows)"

    max_value_len = 100 if truncate_values else None

    # Convert all values to strings, handling None and optional truncation
    str_rows = []
    for row in rows:
        str_row = {}
        for k, v in row.items():
            if v is None:
                str_row[k] = "NULL"
            else:
                s = str(v)
                if max_value_len and len(s) > max_value_len:
                    s = s[:max_value_len] + "..."
                str_row[k] = s
        str_rows.append(str_row)

    # Calculate column widths based on actual content
    widths = {col: len(col) for col in columns}
    for row in str_rows:
        for col in columns:
            widths[col] = max(widths[col], len(row.get(col, "")))

    # Build table
    lines = []

    # Header
    header = " | ".join(col.ljust(widths[col]) for col in columns)
    lines.append(header)
    lines.append("-" * len(header))

    # Rows
    for row in str_rows:
        line = " | ".join(
            str(row.get(col, "")).ljust(widths[col])
            for col in columns
        )
        lines.append(line)

    return "\n".join(lines)


@mcp.list_tools()
async def list_tools() -> list[Tool]:
    """List available tools."""
    return [
        Tool(
            name="query",
            description=(
                "Execute a read-only SQL query against the data warehouse. "
                "Returns a query_id for fetching more rows, plus a preview of results. "
                "Use LIMIT in your SQL for large tables. Max 10,000 rows cached per query.\n\n"
                + DISCOVERY_HINT + "\n\n"
                + FRESHNESS_HINT
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "SQL SELECT query to execute"
                    },
                    "preview_rows": {
                        "type": "integer",
                        "description": "Number of preview rows to return (default: 50)",
                        "default": 50
                    }
                },
                "required": ["sql"]
            }
        ),
        Tool(
            name="get_rows",
            description=(
                "Get rows from a cached query result using pagination. "
                "Use the query_id returned from the query tool."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "query_id": {
                        "type": "string",
                        "description": "Query ID from a previous query"
                    },
                    "offset": {
                        "type": "integer",
                        "description": "Starting row index (default: 0)",
                        "default": 0
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum rows to return (default: 50)",
                        "default": 50
                    }
                },
                "required": ["query_id"]
            }
        ),
        Tool(
            name="grep_rows",
            description=(
                "Search for rows matching a regex pattern in a cached query result. "
                "Searches across all columns. Case-insensitive."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "query_id": {
                        "type": "string",
                        "description": "Query ID from a previous query"
                    },
                    "pattern": {
                        "type": "string",
                        "description": "Regex pattern to search for"
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum matching rows to return (default: 100)",
                        "default": 100
                    }
                },
                "required": ["query_id", "pattern"]
            }
        ),
        Tool(
            name="list_schemas",
            description=(
                "List and search the schemas in the data warehouse.\n\n"
                "Schemas are named by layer: base_<source> (raw source data), "
                "base_orchard_<program> (Orchard program databases), base_airtable_<base> "
                "(Airtable), derived_<subject> (the modelled tables dbt builds) and "
                "marts_<subject> (a view of each derived table under its stable name; "
                "prefer these).\n\n"
                "With no arguments it returns an overview: every marts_*, derived_* and other "
                "schema in full, and only counts for the many base_orchard_* "
                "and base_airtable_* schemas. To find a schema, pass search (matched "
                "against names and descriptions) and/or prefix, e.g. "
                "list_schemas(search='ysws') or list_schemas(prefix='base_airtable_', search='hcb'). "
                "Matches come best first, each with a label and its description: "
                "[mart], then [derived] (the tables behind the marts views) and "
                "[core source] (the curated schema for a source), then "
                "per-base and per-program syncs, then [secondary] dated, temp and copy "
                "schemas. Orchard targets with every table excluded from sync are "
                "hidden unless include_excluded=true. "
                f"Filtered calls return up to {LIST_SCHEMAS_DEFAULT_LIMIT} schemas "
                f"(limit raises this, up to {LIST_SCHEMAS_MAX_LIMIT}) and say "
                "'showing N of M' when there are more.\n\n"
                "Next: list_tables(schema_name) for a schema's tables.\n\n"
                "Key schemas:\n"
                "- marts_ops: Sync freshness (mirror_freshness per schema, asset_freshness per asset)\n"
                "- base_airtable_unified_ysws_projects_db: Shipped projects and NPS on programs\n"
                "- marts_unified: User histories and events on users\n"
                "- base_loops.audience: User profile fields (geocoded country, etc.)\n"
                "- marts_hackatime: Coding activity (preferred over base_hackatime)"
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "prefix": {
                        "type": "string",
                        "description": "Optional name prefix filter (e.g. 'base_airtable_', 'marts_')"
                    },
                    "search": {
                        "type": "string",
                        "description": (
                            "Optional case-insensitive search of schema names and descriptions "
                            "(e.g. 'hcb', 'unified ysws')"
                        )
                    },
                    "limit": {
                        "type": "integer",
                        "description": (
                            "Optional maximum number of schemas to return "
                            f"(default {LIST_SCHEMAS_DEFAULT_LIMIT}, max {LIST_SCHEMAS_MAX_LIMIT})"
                        )
                    },
                    "include_excluded": {
                        "type": "boolean",
                        "description": (
                            "Also list Orchard target schemas that have no tables because every "
                            "source table is excluded from sync (default false)"
                        )
                    }
                },
                "required": []
            }
        ),
        Tool(
            name="list_tables",
            description=(
                "List the tables and views in one schema, fast and compact: kind, "
                "approximate row count (from table statistics, no scan), column count "
                "and description. No sample rows: use describe_schema for those. "
                "dlt child tables (parent__child) are counted on their parent and dlt "
                "bookkeeping tables (_dlt_*) hidden, unless include_dlt=true. Use this "
                "instead of querying information_schema.tables or pg_class."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "schema_name": {
                        "type": "string",
                        "description": "Name of the schema"
                    },
                    "search": {
                        "type": "string",
                        "description": "Optional case-insensitive substring of the table name"
                    },
                    "include_dlt": {
                        "type": "boolean",
                        "description": "List dlt child and _dlt_* tables too (default false)"
                    },
                    "offset": {
                        "type": "integer",
                        "description": "Starting table index (default: 0)",
                        "default": 0
                    },
                    "limit": {
                        "type": "integer",
                        "description": (
                            f"Maximum tables to return (default {LIST_TABLES_DEFAULT_LIMIT}, "
                            f"max {LIST_TABLES_MAX_LIMIT})"
                        ),
                        "default": LIST_TABLES_DEFAULT_LIMIT
                    }
                },
                "required": ["schema_name"]
            }
        ),
        Tool(
            name="search_catalog",
            description=(
                "Find tables and columns by name across every schema (or one schema, or "
                "a schema prefix). Case-insensitive substring match, e.g. "
                "search_catalog(search='email') or search_catalog(search='country', "
                "schema_name='base_loops'). Returns matching tables (row and column "
                "counts) and columns (type), best first: marts and core sources before "
                "per-base syncs and copies, exact names first. Use this instead of "
                "querying information_schema.columns."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "search": {
                        "type": "string",
                        "description": "Text to find in table and column names"
                    },
                    "schema_name": {
                        "type": "string",
                        "description": "Optional: search only this schema"
                    },
                    "prefix": {
                        "type": "string",
                        "description": "Optional: search only schemas starting with this (e.g. 'marts_')"
                    },
                    "include_dlt": {
                        "type": "boolean",
                        "description": "Include _dlt_* tables and dlt bookkeeping columns (default false)"
                    },
                    "limit": {
                        "type": "integer",
                        "description": (
                            f"Maximum tables and maximum columns to return (default "
                            f"{SEARCH_DEFAULT_LIMIT} each, max {SEARCH_MAX_LIMIT})"
                        ),
                        "default": SEARCH_DEFAULT_LIMIT
                    }
                },
                "required": ["search"]
            }
        ),
        Tool(
            name="describe_schema",
            description=(
                "Get detailed documentation for a schema including tables, views, "
                "their comments, columns, and 3 sample rows per table. It can be long: "
                "for a quick list of tables use list_tables, and for one wide table use "
                "list_columns. Limited to 1000 columns per table."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "schema_name": {
                        "type": "string",
                        "description": "Name of the schema to describe"
                    }
                },
                "required": ["schema_name"]
            }
        ),
        Tool(
            name="list_columns",
            description=(
                "List the columns of one table (name, type, nullable, default, comment) "
                "with pagination. Pass search to keep only columns whose name or comment "
                "contains it, e.g. list_columns(schema_name='base_loops', "
                "table_name='audience', search='country'). Use this for wide tables "
                "instead of querying information_schema.columns."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "schema_name": {
                        "type": "string",
                        "description": "Name of the schema"
                    },
                    "table_name": {
                        "type": "string",
                        "description": "Name of the table"
                    },
                    "search": {
                        "type": "string",
                        "description": "Optional case-insensitive substring of the column name or comment"
                    },
                    "offset": {
                        "type": "integer",
                        "description": "Starting column index (default: 0)",
                        "default": 0
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Maximum columns to return (default: 100)",
                        "default": 100
                    }
                },
                "required": ["schema_name", "table_name"]
            }
        )
    ]


@mcp.call_tool()
async def call_tool(name: str, arguments: dict[str, Any]) -> list[TextContent]:
    """Handle tool calls."""
    db = get_database()
    cache = get_cache()
    user_info = _current_user.get()
    token_fp = _current_token_fp.get()
    identity = _current_identity.get()
    subject = identity["subject"] if identity else None
    started = time.monotonic()
    outcome = "ok"
    row_count: int | None = None
    query_id_out: str | None = None
    error_out: str | None = None
    request_id = uuid4().hex
    auth = _current_auth.get()
    session_hash = _current_session_hash.get()

    if auth:
        await _emit_audit_log(
            tool=name, arguments=arguments, user_info=user_info, token_fp=token_fp,
            outcome="started", duration_ms=0, event="mcp_tool_started", request_id=request_id,
        )

    try:
        if name == "query":
            sql = arguments["sql"]
            preview_rows = arguments.get("preview_rows", 50)

            # Execute query with user attribution
            rows, columns = await db.execute_query(sql, user_info=user_info)
            
            # Cache results
            entry = cache.store(sql, rows, columns, subject=subject)
            row_count = entry.row_count
            query_id_out = entry.query_id
            
            # Format response
            preview = rows[:preview_rows]
            table = format_rows_for_display(preview, columns, truncate_values=True)
            
            result = (
                f"Query ID: {entry.query_id}\n"
                f"Total rows: {entry.row_count}\n"
                f"Columns: {', '.join(columns)}\n\n"
                f"Preview ({len(preview)} of {entry.row_count} rows):\n{table}"
            )
            
            if entry.row_count > preview_rows:
                result += f"\n\nUse get_rows(query_id='{entry.query_id}', offset={preview_rows}) for more rows."
            
            return [TextContent(type="text", text=result)]
        
        elif name == "get_rows":
            query_id = arguments["query_id"]
            offset = arguments.get("offset", 0)
            limit = arguments.get("limit", 50)
            
            result = cache.get_rows(query_id, offset, limit, subject=subject)
            if result is None:
                outcome = "not_found"
                return [TextContent(
                    type="text",
                    text=f"Query ID '{query_id}' not found or expired. Run a new query."
                )]
            
            rows, total = result
            row_count = len(rows)
            entry = cache.get(query_id, subject=subject)
            columns = entry.columns if entry else []
            
            table = format_rows_for_display(rows, columns)
            
            response = (
                f"Rows {offset + 1}-{offset + len(rows)} of {total}:\n{table}"
            )
            
            if offset + len(rows) < total:
                response += f"\n\nMore rows available. Use offset={offset + limit} to continue."
            
            return [TextContent(type="text", text=response)]
        
        elif name == "grep_rows":
            query_id = arguments["query_id"]
            pattern = arguments["pattern"]
            limit = arguments.get("limit", 100)
            
            result = cache.grep_rows(query_id, pattern, limit, subject=subject)
            if result is None:
                outcome = "not_found"
                return [TextContent(
                    type="text",
                    text=f"Query ID '{query_id}' not found or expired. Run a new query."
                )]
            
            rows, total_matches = result
            row_count = len(rows)
            entry = cache.get(query_id, subject=subject)
            columns = entry.columns if entry else []
            
            table = format_rows_for_display(rows, columns)
            
            response = (
                f"Found {total_matches} rows matching '{pattern}'.\n"
                f"Showing {len(rows)} matches:\n{table}"
            )
            
            return [TextContent(type="text", text=response)]
        
        elif name == "list_schemas":
            prefix = _optional_str(arguments, "prefix")
            search = _optional_str(arguments, "search")
            limit = arguments.get("limit")
            if limit is not None and (
                isinstance(limit, bool) or not isinstance(limit, int) or limit < 0
            ):
                raise ValueError("limit must be a non-negative integer")
            include_excluded = _optional_bool(arguments, "include_excluded")

            entries = await db.list_schema_entries()
            if prefix is None and search is None and limit is None:
                visible = [entry.name for entry in entries if not entry.all_excluded]
                row_count = len(visible)
                hidden = len(entries) - len(visible)
                return [TextContent(type="text", text=format_schema_overview(visible, hidden))]

            # Rank every match so the reply can say how many were cut.
            matches, hidden = rank_schemas(
                entries, prefix=prefix, search=search, include_excluded=include_excluded
            )
            if limit is None:
                effective_limit, limit_capped = LIST_SCHEMAS_DEFAULT_LIMIT, False
            else:
                effective_limit = min(limit, LIST_SCHEMAS_MAX_LIMIT)
                limit_capped = limit > LIST_SCHEMAS_MAX_LIMIT
            row_count = min(len(matches), effective_limit)
            response = format_schema_matches(
                matches, prefix, search, effective_limit, limit_capped, len(hidden)
            )
            return [TextContent(type="text", text=response)]

        elif name == "list_tables":
            schema_name = arguments["schema_name"]
            search = _optional_str(arguments, "search")
            include_dlt = _optional_bool(arguments, "include_dlt")
            offset = _optional_int(arguments, "offset", 0)
            limit = _optional_int(arguments, "limit", LIST_TABLES_DEFAULT_LIMIT, LIST_TABLES_MAX_LIMIT)

            rows = await db.list_tables(schema_name)
            if not rows:
                row_count = 0
                statuses = []
                if schema_name.lower().startswith("base_orchard_"):
                    statuses = await db._fetch_orchard_table_statuses(schema_name)
                if statuses:
                    lines = [f"No tables in {schema_name} in the warehouse yet. Orchard source tables:"]
                    lines.extend(
                        f"  - {row['source_schema']}.{row['table_name']} (status: {row['sync_status']})"
                        + (f": {row['status_reason']}" if row.get("status_reason") else "")
                        for row in statuses[:50]
                    )
                    if len(statuses) > 50:
                        lines.append(f"  ... and {len(statuses) - 50} more")
                    return [TextContent(type="text", text="\n".join(lines))]
                if rows is None:
                    outcome = "not_found"
                    return [TextContent(
                        type="text",
                        text=(
                            f"Schema '{schema_name}' not found. "
                            "Find schemas with list_schemas(search='...')."
                        ),
                    )]
                return [TextContent(type="text", text=f"No tables in {schema_name}.")]

            text, row_count = format_tables_reply(
                schema_name, rows, search=search, include_dlt=include_dlt,
                offset=offset, limit=limit,
                fetch_capped=len(rows) >= SEARCH_FETCH_LIMIT,
            )
            return [TextContent(type="text", text=text)]

        elif name == "search_catalog":
            search = _optional_str(arguments, "search")
            if search is None:
                raise ValueError("search must be a non-empty string")
            schema_name = _optional_str(arguments, "schema_name")
            prefix = _optional_str(arguments, "prefix")
            include_dlt = _optional_bool(arguments, "include_dlt")
            limit = _optional_int(arguments, "limit", SEARCH_DEFAULT_LIMIT, SEARCH_MAX_LIMIT)

            result = await db.search_catalog(
                search, schema_name=schema_name, prefix=prefix, include_dlt=include_dlt
            )
            if schema_name:
                scope = schema_name
            elif prefix:
                scope = f"schemas starting {prefix!r}"
            else:
                scope = ""
            text, row_count = format_search_reply(
                search, result, limit=limit, scope=scope, include_dlt=include_dlt
            )
            return [TextContent(type="text", text=text)]

        elif name == "describe_schema":
            schema_name = arguments["schema_name"]
            description = await db.describe_schema(schema_name)
            return [TextContent(type="text", text=description)]

        elif name == "list_columns":
            schema_name = arguments["schema_name"]
            table_name = arguments["table_name"]
            search = _optional_str(arguments, "search")
            offset = arguments.get("offset", 0)
            limit = arguments.get("limit", 100)

            result = await db.list_columns(schema_name, table_name, offset, limit, search=search)
            columns, total = result
            orchard_status = getattr(result, "orchard_status", None)
            airtable_status = getattr(result, "airtable_status", None)
            unfiltered_total = getattr(result, "unfiltered_total", total)
            if not isinstance(unfiltered_total, int):
                unfiltered_total = total
            row_count = len(columns)

            if not columns:
                status_blocks = []
                if orchard_status:
                    status_blocks.append(db._format_orchard_status_lines(orchard_status).rstrip())
                if airtable_status:
                    status_blocks.append(db._format_airtable_status_lines(airtable_status).rstrip())
                if search is not None and unfiltered_total:
                    return [TextContent(
                        type="text",
                        text=(
                            f"No columns of {schema_name}.{table_name} match search={search!r} "
                            f"({unfiltered_total} columns in all)."
                        )
                    )]
                if status_blocks:
                    return [TextContent(
                        type="text",
                        text=f"No materialized columns for {schema_name}.{table_name}.\n" + "\n".join(status_blocks)
                    )]
                return [TextContent(
                    type="text",
                    text=f"No columns found for {schema_name}.{table_name}"
                )]

            # Format as a table
            if search is None:
                header = f"Columns for {schema_name}.{table_name} ({offset + 1}-{offset + len(columns)} of {total}):"
            else:
                header = (
                    f"Columns for {schema_name}.{table_name} matching search={search!r} "
                    f"({offset + 1}-{offset + len(columns)} of {total} matching; "
                    f"{unfiltered_total} columns in all):"
                )
            lines = [header]
            if orchard_status:
                lines.append(db._format_orchard_status_lines(orchard_status).rstrip())
            if airtable_status:
                lines.append(db._format_airtable_status_lines(airtable_status).rstrip())
            with_comments = any(col.get('column_comment') for col in columns)
            lines.append("")
            if with_comments:
                lines.append("| Column | Type | Nullable | Default | Comment |")
                lines.append("|--------|------|----------|---------|---------|")
            else:
                lines.append("| Column | Type | Nullable | Default |")
                lines.append("|--------|------|----------|---------|")

            for col in columns:
                col_name = col['column_name']
                dtype = col['data_type']
                if col.get('character_maximum_length'):
                    dtype += f"({col['character_maximum_length']})"
                nullable = "YES" if col['is_nullable'] == 'YES' else "NO"
                default = str(col['column_default'])[:30] if col.get('column_default') else ""
                line = f"| {col_name} | {dtype} | {nullable} | {default} |"
                if with_comments:
                    comment = " ".join(str(col.get('column_comment') or "").split())[:120]
                    comment = comment.replace("|", "\\|")
                    line += f" {comment} |"
                lines.append(line)

            if offset + len(columns) < total:
                lines.append("")
                lines.append(f"More columns available. Use offset={offset + limit} to continue.")

            return [TextContent(type="text", text="\n".join(lines))]

        else:
            outcome = "unknown_tool"
            return [TextContent(type="text", text=f"Unknown tool: {name}")]
    
    except asyncio.CancelledError:
        outcome = "cancelled"
        raise
    except SQLValidationError as e:
        outcome = "validation_error"
        error_out = with_list_tables_hint(str(e))
        # Safe to expose - these are intentional validation messages
        return [TextContent(type="text", text=f"SQL validation error: {error_out}")]
    except ValueError as e:
        outcome = "value_error"
        error_out = str(e)
        # Safe to expose - argument validation errors
        return [TextContent(type="text", text=f"Invalid argument: {e}")]
    except psycopg.Error as e:
        outcome = "db_error"
        # Safe to expose - PostgreSQL errors help users fix their queries
        error_msg = e.diag.message_primary if e.diag and e.diag.message_primary else str(e)
        error_out = error_msg
        return [TextContent(type="text", text=f"Database error: {error_msg}")]
    except Exception as e:
        outcome = "internal_error"
        error_out = type(e).__name__
        # Log full exception for debugging, but don't expose details to client
        logger.exception("Tool execution error")
        # Return generic message to avoid leaking internal information
        return [TextContent(type="text", text="An internal error occurred. Please try again or contact support if the issue persists.")]
    finally:
        session_error = None
        if auth and session_hash and outcome != "cancelled":
            try:
                if not await auth.store.session_user_by_hash(session_hash, "mcp", auth.origin):
                    outcome = "access_expired_or_revoked"
                    session_error = "Warehouse authorization expired or was revoked"
            except (psycopg.Error, PoolTimeout):
                outcome = "authorization_unavailable"
                session_error = "Warehouse authorization is temporarily unavailable"
        await _emit_audit_log(
            tool=name,
            arguments=arguments,
            user_info=user_info,
            token_fp=token_fp,
            outcome=outcome,
            duration_ms=int((time.monotonic() - started) * 1000),
            row_count=row_count,
            query_id=query_id_out,
            error=error_out,
            request_id=request_id,
        )
        if session_error:
            raise RuntimeError(session_error)



async def app(scope, receive, send):
    if scope["type"] != "http":
        return
    request = Request(scope, receive, send)
    path, method = scope["path"], scope["method"]
    if path == "/health" and method == "GET":
        await JSONResponse({"status": "ok", "service": "warehouse-mcp"})(scope, receive, send)
        return

    auth = request.state.auth
    if request.headers.get("host") != auth.host:
        await JSONResponse({"error": "Invalid host"}, 421)(scope, receive, send)
        return
    try:
        response = await auth.route(request)
        if response is not None:
            await response(scope, receive, send)
            return
        if path != "/" or method not in {"GET", "POST", "DELETE"}:
            await JSONResponse({"error": "Not found"}, 404)(scope, receive, send)
            return
        if request.headers.get("origin", auth.origin) != auth.origin:
            await JSONResponse({"error": "Invalid origin"}, 403)(scope, receive, send)
            return
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        identity = None
        if scheme.lower() == "bearer" and len(token) == 43:
            identity = await auth.store.session_user(token, "mcp", auth.origin)
    except (psycopg.Error, PoolTimeout):
        logger.error("MCP authentication database unavailable")
        await JSONResponse({"error": "Service unavailable"}, 503)(scope, receive, send)
        return

    if not identity:
        response = JSONResponse({"error": "Unauthorized"}, 401, headers={
            "WWW-Authenticate": f'Bearer resource_metadata="{auth.origin}/.well-known/oauth-protected-resource"',
        })
        await response(scope, receive, send)
        return

    user_ctx = _current_user.set((identity["first_name"], identity["last_name"]))
    fp_ctx = _current_token_fp.set(_token_fingerprint(token))
    identity_ctx = _current_identity.set(identity)
    auth_ctx = _current_auth.set(auth)
    session_ctx = _current_session_hash.set(digest(token))
    try:
        await session_manager.handle_request(scope, receive, send)
    finally:
        _current_session_hash.reset(session_ctx)
        _current_auth.reset(auth_ctx)
        _current_identity.reset(identity_ctx)
        _current_token_fp.reset(fp_ctx)
        _current_user.reset(user_ctx)


@contextlib.asynccontextmanager
async def lifespan(app):
    auth = OAuth()
    async with auth.http, contextlib.AsyncExitStack() as stack:
        stack.push_async_callback(auth.store.pool.close)
        await auth.store.open()
        stack.push_async_callback(close_database)
        warehouse = await init_database()
        await warehouse.check_auth_database_isolation()
        await stack.enter_async_context(session_manager.run())
        yield {"auth": auth}


def create_app():
    starlette_app = Starlette(lifespan=lifespan)
    # The proxy in front ends TLS and talks plain HTTP to uvicorn, so the
    # request scheme is always "http" here. Send HSTS when the public origin is
    # HTTPS instead.
    public_https = urlsplit(os.environ.get("MCP_PUBLIC_URL", "")).scheme == "https"

    async def send_with_security_headers(scope, send, message):
        if message["type"] == "http.response.start":
            headers = list(message.get("headers", []))
            existing = {k.lower() for k, _ in headers}
            if b"x-content-type-options" not in existing:
                headers.append((b"x-content-type-options", b"nosniff"))
            if b"x-frame-options" not in existing:
                headers.append((b"x-frame-options", b"DENY"))
            if public_https and b"strict-transport-security" not in existing:
                headers.append((b"strict-transport-security", b"max-age=31536000; includeSubDomains"))
            message = {**message, "headers": headers}
        await send(message)

    async def wrapped_app(scope, receive, send):
        if scope["type"] == "lifespan":
            await starlette_app(scope, receive, send)
        else:
            await app(
                scope,
                receive,
                lambda message: send_with_security_headers(scope, send, message),
            )

    return wrapped_app


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", 3000))
    host = os.environ.get("HOST", "0.0.0.0")

    logger.info("Starting warehouse-mcp server on %s:%s", host, port)
    # Request URLs can contain OAuth callback codes and state.
    uvicorn.run(create_app(), host=host, port=port, access_log=False)
