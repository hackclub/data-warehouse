"""
HTTP MCP server for read-only data warehouse queries.

Provides tools for:
- query: Execute SQL, cache results, and report the freshness of the tables it read
- get_rows: Paginate cached results
- grep_rows: Search within cached results
- list_schemas: List database schemas, ranked, with their descriptions
- list_tables: List a schema's tables with approximate row and column counts
- list_columns: List (and filter) a table's columns
- search_catalog: Find tables and columns by name, phrase or description across schemas
- describe_schema: Get schema documentation with sample data
"""

import asyncio
import contextlib
import contextvars
from datetime import datetime, timezone
import json
import logging
import os
import re
from pathlib import Path
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import anyio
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
    LOCK_TIMEOUT_SECONDS,
    MAX_RESULT_ROWS,
    SEARCH_FETCH_LIMIT,
    STATEMENT_TIMEOUT_SECONDS,
    SQLValidationError,
    close_database,
    get_database,
    group_schemas,
    init_database,
    is_hidden_schema,
    is_visible_schema,
    query_deadline,
    query_time_left,
)
from scoped import (
    ACCESS_FULL,
    ACCESS_LIMITED,
    ACCESS_SCOPED,
    NOT_PERMITTED_SQLSTATES,
    SCOPED_NOT_FOUND,
    ScopedAccessDenied,
    ScopedNotPermitted,
    current_scope,
    redact_schema_names,
    use_scope,
)
from discovery import (
    SEARCH_DEFAULT_LIMIT,
    SEARCH_MAX_LIMIT,
    SchemaEntry,
    format_schema_line,
    orphan_warning,
    format_search_reply,
    format_tables_reply,
    rank_schemas,
)
from cache import get_cache
import freshness
import query_hints
from results import (
    DEFAULT_PREVIEW_CELL_CHARS,
    FORMATS,
    MAX_RESPONSE_CHARS,
    render_rows,
)
from schema_renames import MISSING_OBJECT_SQLSTATES, rename_hint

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
AUDITED_FLAG_ARGUMENTS = ("include_excluded", "include_dlt", "include_superseded")


def _token_fingerprint(token: str) -> str:
    return digest(token)[:12]


def _access_level(identity: dict[str, Any] | None) -> str:
    """The caller's effective access level: full, limited or scoped.

    No identity means no authentication at all (local runs and tests), which has
    always been full access. An identity without a recognised level is scoped.
    """
    if identity is None:
        return ACCESS_FULL
    level = identity.get("effective_access_level")
    return level if level in (ACCESS_FULL, ACCESS_LIMITED) else ACCESS_SCOPED


def _access_scope(identity: dict[str, Any] | None) -> str | None:
    """A limited caller's scope name; None for every other caller."""
    if _access_level(identity) != ACCESS_LIMITED:
        return None
    return identity.get("effective_access_scope")


def _cache_access_key(identity: dict[str, Any] | None) -> tuple | None:
    """What a cached result is bound to besides the subject (cache.AccessKey)."""
    if identity is None:
        return None
    scope = current_scope()
    return (
        _access_level(identity),
        _access_scope(identity),
        identity.get("access_epoch"),
        scope.fingerprint if scope is not None else None,
    )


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
    access_level: str | None = None,
    scoped_role: str | None = None,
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
    if access_level is not None:
        record["access_level"] = access_level
    if scoped_role is not None:
        # wh_u_ and a hash of the email: never the email itself.
        record["scoped_role"] = scoped_role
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


# There is no freshness tool: each query reply reports the freshness of the
# tables it read (freshness.py), and agents can read the freshness views with
# SQL. This text goes in the server instructions, the query tool description
# and the list_schemas reply, because some clients drop server instructions.
FRESHNESS_HINT = (
    "Every query reply has a 'Data freshness' section: when each table the query "
    "read last synced, flagging stale, paused or unknown ones even when the query "
    "succeeds. Pass that on when you report results. For more, query "
    "marts_ops.mirror_freshness (one row per schema: status, last_synced_at, "
    "age_hours, is_stale) or marts_ops.asset_freshness (one row per asset). It shows "
    "sync time only: incremental mirrors may keep rows deleted at the source."
)
# For scoped callers, who cannot read the marts_ops freshness views.
SCOPED_FRESHNESS_HINT = (
    "Every query reply has a 'Data freshness' section: when each table the query "
    "read last synced, flagging stale, paused or unknown ones even when the query "
    "succeeds. Pass that on when you report results."
)
SCOPED_ACCESS_NOTE = (
    "Your access is scoped: you see only the Orchard databases and Airtable bases you "
    "can open there, plus marts_timeline. Ask a warehouse admin if something is missing."
)
LIMITED_ACCESS_NOTE = (
    "Your access is limited to one research scope: the views listed below, with only "
    "their columns. No other schema, table or column is readable. Ask a warehouse admin "
    "if something is missing."
)

# Agents used to read information_schema with the query tool to find tables and
# columns. These tools answer that from the catalog directly, so the text goes in
# the server instructions and the query tool's description.
DISCOVERY_HINT = (
    "To find data, use the catalog tools rather than querying information_schema: "
    "list_schemas(search='...') ranks schemas (marts and canonical and core sources first), "
    "list_tables(schema_name='...') lists tables with approximate row counts, "
    "list_columns(..., search='...') filters a wide table's columns, and "
    "search_catalog(search='...') finds tables and columns by name or description everywhere."
)

# The warehouse runs PostgreSQL 17. Agents trip over the same few dialect points,
# so the server instructions and the query tool's description list them.
DIALECT_HINT = (
    "SQL dialect: PostgreSQL 17, one read-only statement per query (SELECT, WITH, "
    "VALUES, TABLE, EXPLAIN or SHOW). Common traps: "
    "round() with decimal places needs numeric, so write round(x::numeric, 2) "
    "(round(double precision, integer) does not exist); "
    "integer division truncates (1/2 = 0), so cast one side: a::numeric / b; "
    "unquoted names fold to lower case, so Orchard and Airtable columns in camelCase "
    "must be double-quoted (\"createdAt\", \"userId\"); "
    "strings take single quotes, identifiers double quotes; "
    "ILIKE matches case-insensitively; dates: date_trunc('month', ts), ts::date, "
    "now() - interval '7 days'; count(*) FILTER (WHERE ...) counts conditionally."
)

# What the query tool's reply says about time limits, size limits and long cells.
LIMITS_HINT = (
    f"Each query may run for about {STATEMENT_TIMEOUT_SECONDS:g} seconds and wait "
    f"{LOCK_TIMEOUT_SECONDS:g} seconds for a lock. Results keep the first "
    f"{MAX_RESULT_ROWS} rows; the reply says when there were more. The preview cuts "
    f"cells at {DEFAULT_PREVIEW_CELL_CHARS} characters: pass max_cell_chars (0 = no "
    "per-cell limit) to query or get_rows to read longer values, and format='json' "
    "for exact values with newlines and quotes intact. Replies stay under "
    f"{MAX_RESPONSE_CHARS} characters; page the rest with get_rows."
)

# Clients reach this server through a proxy that drops a request after 60 seconds.
# A tool call (its audit record, the warehouse work, and the final audit record)
# must end well before that, with a reply that says what happened.
TOOL_TIMEOUT_SECONDS = 48.0
# Margin between the database deadline and the tool's own backstop, so PostgreSQL
# cancels a slow query (a clear error) before the backstop has to.
QUERY_DEADLINE_MARGIN_SECONDS = 2.0
# The final audit record is written even if the client has gone away, within this.
AUDIT_FINALIZE_SECONDS = 6.0

STATEMENT_TIMEOUT_HELP = (
    "Query timed out: it ran past this tool's limit of about "
    f"{STATEMENT_TIMEOUT_SECONDS:g} seconds per query (replies must arrive within the "
    "client's 60-second limit), and PostgreSQL cancelled it. Running it again will "
    "time out again. Make it cheaper: filter early (WHERE on a date or id range), "
    "aggregate in SQL instead of returning raw rows, add LIMIT, prefer marts_* models "
    "over large base_* tables, or split it (for example one month at a time). For "
    "table sizes, list_tables gives approximate row counts without a scan."
)
LOCK_TIMEOUT_HELP = (
    f"Query gave up after waiting {LOCK_TIMEOUT_SECONDS:g} seconds for a table lock. "
    "A sync is most likely reloading or swapping in one of the tables it reads; "
    "the query itself is fine. Retry in a minute or two. If it keeps failing, "
    "marts_ops.asset_freshness shows when each table last synced."
)
POOL_TIMEOUT_HELP = (
    "All warehouse connections are busy with other queries. Retry in a few seconds."
)
TOOL_TIMEOUT_HELP = (
    "The request ran out of time (this tool answers within about "
    f"{TOOL_TIMEOUT_SECONDS:g} seconds so replies arrive before the client's "
    "60-second limit). "
)
MISSING_OBJECT_HELP = (
    "Hint: find schemas with list_schemas(search='...'), tables with "
    "list_tables(schema_name='...'), or any table or column with search_catalog(search='...')."
)
# First line of list_columns and describe_schema for the timeline view: the view
# builds every event before a WHERE applies, events_for filters first.
TIMELINE_FILTER_HINT = (
    "To filter by program, user or date, call "
    "marts_timeline.events_for(p_program, p_user_ref, p_since)"
)
TIMELINE_VIEW = ("marts_timeline", "events")
ROUND_DOUBLE_HELP = (
    "Hint: PostgreSQL has round(numeric, integer) but not round(double precision, "
    "integer): write round(x::numeric, 2)."
)


# A scoped caller's reply for a schema or table that is missing or not theirs.
# Exactly the same text for both, so it answers no question about the catalog.
SCOPED_NOT_FOUND_REPLY = f"Database error: {SCOPED_NOT_FOUND}.\n{MISSING_OBJECT_HELP}"


def describe_db_error(error: psycopg.Error, scoped: bool = False) -> tuple[str, str]:
    """(audit outcome, reply text) for a PostgreSQL error, with a hint when one helps.

    For a scoped caller, a missing or forbidden schema or table (and any other
    privilege error) reads as SCOPED_NOT_FOUND_REPLY, with no rename hint.
    """
    diag = error.diag
    message = diag.message_primary if diag and diag.message_primary else str(error)
    state = error.sqlstate
    if scoped and state in NOT_PERMITTED_SQLSTATES:
        return "not_permitted", SCOPED_NOT_FOUND_REPLY
    if state == "57014":  # query_canceled
        if "statement timeout" in message:
            return "timeout", STATEMENT_TIMEOUT_HELP
        return "db_error", (
            f"Database error: {message}. Another session cancelled this query "
            "(an administrator or a monitoring job); it is safe to run it again."
        )
    if state == "55P03":  # lock_not_available
        return "lock_timeout", f"{LOCK_TIMEOUT_HELP}\n(PostgreSQL said: {message})"
    lines = [f"Database error: {message}"]
    detail = diag.message_detail if diag else None
    if detail:
        lines.append(f"Detail: {detail}")
    pg_hint = diag.message_hint if diag else None
    if pg_hint:
        lines.append(f"PostgreSQL hint: {pg_hint}")
    hint = getattr(error, QUERY_HINT_ATTR, None)
    if hint and state in query_hints.HINTED_SQLSTATES:
        lines.append(hint)
    if state in MISSING_OBJECT_SQLSTATES:
        lines.append(rename_hint(state, message) or MISSING_OBJECT_HELP)
    elif state == "42883" and "round(double precision" in message:
        lines.append(ROUND_DOUBLE_HELP)
    return "db_error", "\n".join(lines)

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


def format_schema_overview(
    schemas: list[str], hidden_excluded: int = 0, hidden_superseded: int = 0,
    scoped: bool = False,
) -> str:
    """Unfiltered list_schemas reply: core schemas in full, per-base namespaces counted.

    A scoped caller's few schemas are all listed, after a note on what scoped means.
    """
    groups = group_schemas(schemas)
    orchard = groups["base_orchard_"]
    airtable = groups["base_airtable_"]
    if scoped:
        scope = current_scope()
        note = LIMITED_ACCESS_NOTE if scope is not None and scope.limited_scope else SCOPED_ACCESS_NOTE
        lines = [note, "", f"Available schemas: {len(schemas)}."]
        lines.extend(f"  - {name}" for name in schemas)
        lines.append("")
        lines.append(
            "Next: list_tables(schema_name='...') for a schema's tables and row counts, or "
            "search_catalog(search='...') to find a table or column by name."
        )
        lines.append(SCOPED_FRESHNESS_HINT)
        return "\n".join(lines)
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
    if hidden_superseded:
        lines.append(
            f"  Not counted: {hidden_superseded} superseded "
            f"cop{'ies' if hidden_superseded != 1 else 'y'} of Orchard databases that "
            "now sync into another schema (frozen; list_schemas(prefix='base_orchard_', "
            "include_superseded=true) lists them with the schema to use)."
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
    hidden_superseded: list[SchemaEntry] | None = None,
) -> str:
    """Filtered list_schemas reply: ranked matches with labels and descriptions.

    ``hidden_superseded`` are the superseded Orchard copies the filter matched but
    the reply leaves out; it names the schema each one's database syncs into now.
    """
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
    superseded = hidden_superseded or []
    if superseded:
        replacements = sorted({e.orphan.replacement for e in superseded if e.orphan.replacement})
        shown_repl = ", ".join(replacements[:5]) + (", ..." if len(replacements) > 5 else "")
        superseded_note = (
            f"{len(superseded)} superseded cop{'ies' if len(superseded) != 1 else 'y'} of "
            f"Orchard databases left out (frozen; use {shown_repl}). Pass "
            "include_superseded=true to list them."
        )
        hidden_note = f"{hidden_note} {superseded_note}".strip()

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
        "the marts views), [canonical source] (the catalog's pinned base_airtable_* and "
        "base_orchard_* schema for a base or program) and [core source] (curated base_* "
        "schemas), then per-base and per-program syncs, then [secondary] dated, temp "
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
mcp = Server(
    "warehouse-mcp",
    instructions="\n\n".join((DIALECT_HINT, DISCOVERY_HINT, FRESHNESS_HINT, LIMITS_HINT)),
)

# HTTP transport - messages path (root for Streamable HTTP compatibility)
session_manager = StreamableHTTPSessionManager(app=mcp, stateless=True)


def _cell_args(arguments: dict[str, Any], default_cell_chars: int) -> tuple[int, str]:
    """(max_cell_chars, format) from a tool call's arguments."""
    max_cell_chars = _optional_int(arguments, "max_cell_chars", default_cell_chars)
    fmt = arguments.get("format")
    if fmt is None:
        fmt = "table"
    if fmt not in FORMATS:
        raise ValueError(f"format must be one of: {', '.join(FORMATS)}")
    return max_cell_chars, fmt


def _select_columns(arguments: dict[str, Any], columns: list[str]) -> list[str]:
    """The ``columns`` argument checked against a result's columns, or all of them."""
    wanted = arguments.get("columns")
    if wanted is None:
        return columns
    if isinstance(wanted, str):
        wanted = [wanted]
    if not isinstance(wanted, list) or not wanted or not all(isinstance(c, str) for c in wanted):
        raise ValueError("columns must be a non-empty list of column names")
    unknown = [c for c in wanted if c not in columns]
    if unknown:
        raise ValueError(
            f"unknown column(s) {', '.join(unknown)}; this result has: {', '.join(columns)}"
        )
    return wanted


def _cells_cut_notice(cells_cut: int, max_cell_chars: int, how: str) -> str:
    """Explain cut cells and how to read them in full."""
    limit = max_cell_chars if max_cell_chars else MAX_RESPONSE_CHARS
    return (
        f"{cells_cut} cell{'s were' if cells_cut != 1 else ' was'} cut to {limit} characters "
        f"(marked '... [+N chars]'). To read full values, {how}; max_cell_chars=0 removes "
        f"the per-cell limit (a reply still stops at {MAX_RESPONSE_CHARS} characters), "
        "and format='json' keeps newlines and quotes exact. No need for left()/substr()."
    )


async def _freshness_section(db: Any, sql: str, user_info: tuple[str, str] | None) -> str:
    """The query reply's "Data freshness" section, within what is left of the call's time.

    Best-effort: the query already succeeded, so a failed or slow lookup only
    says freshness was not checked.
    """
    left = query_time_left()
    seconds = freshness.LOOKUP_SECONDS if left is None else min(freshness.LOOKUP_SECONDS, left)
    if seconds < freshness.MIN_LOOKUP_SECONDS:
        report = freshness.FreshnessReport(
            [], None, unavailable="the query used up this call's time"
        )
        return freshness.format_freshness(report)
    try:
        # PostgreSQL cancels the lookup at the deadline; the timeout is a backstop.
        async with asyncio.timeout(seconds + 1.0):
            with query_deadline(seconds):
                report = await freshness.lookup_freshness(db, sql, user_info=user_info)
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001 - never fail a query that worked
        logger.warning("Freshness lookup failed: %s: %s", type(e).__name__, e)
        report = freshness.FreshnessReport(
            [], None, unavailable="the freshness lookup failed"
        )
    if report is None:
        return ""
    parts = [freshness.format_freshness(report), *report.notes]
    return "\n\n".join(part for part in parts if part)


# The attribute a query's psycopg error carries its query_hints hint on.
QUERY_HINT_ATTR = "_warehouse_query_hint"
# At most this long for a failed query's hint lookup.
QUERY_HINT_SECONDS = 3.0


async def _query_error_hint(db: Any, sql: str, error: psycopg.Error) -> str | None:
    """query_hints.error_hint for a failed query, or None. Never raises (bar cancellation)."""
    if error.sqlstate not in query_hints.HINTED_SQLSTATES:
        return None
    left = query_time_left()
    seconds = QUERY_HINT_SECONDS if left is None else min(QUERY_HINT_SECONDS, left - 1.0)
    if seconds < 0.5:
        return None
    diag = error.diag
    message = diag.message_primary if diag and diag.message_primary else str(error)
    try:
        async with asyncio.timeout(seconds + 0.5):
            with query_deadline(seconds):
                return await query_hints.error_hint(db, sql, error.sqlstate, message)
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001 - a hint never changes the error itself
        logger.warning("Query error hint lookup failed: %s: %s", type(e).__name__, e)
        return None


def _truncation_warning(row_limit: int) -> str:
    return (
        f"WARNING: results truncated. The query returned more than {row_limit} rows; only "
        f"the first {row_limit} were kept, so totals or lists built from them are incomplete. "
        "Aggregate or filter in SQL (GROUP BY, count(*), WHERE), or page through the full "
        "result with ORDER BY and LIMIT/OFFSET, or keyset pagination "
        "(WHERE id > <last id> ORDER BY id LIMIT 5000)."
    )


@mcp.list_tools()
async def list_tools() -> list[Tool]:
    """List available tools."""
    return [
        Tool(
            name="query",
            description=(
                "Execute a read-only SQL query against the data warehouse (PostgreSQL 17). "
                "Returns a query_id for fetching more rows, plus a preview of results. "
                f"Use LIMIT in your SQL for large tables. At most {MAX_RESULT_ROWS} rows are "
                "kept per query; the reply warns when the query returned more.\n\n"
                + DIALECT_HINT + "\n\n"
                + LIMITS_HINT + "\n\n"
                + DISCOVERY_HINT + "\n\n"
                + FRESHNESS_HINT
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "sql": {
                        "type": "string",
                        "description": "One read-only PostgreSQL 17 query (SELECT, WITH, VALUES, TABLE, EXPLAIN or SHOW)"
                    },
                    "preview_rows": {
                        "type": "integer",
                        "description": "Number of preview rows to return (default: 50)",
                        "default": 50
                    },
                    "max_cell_chars": {
                        "type": "integer",
                        "description": (
                            f"Cut preview cells to this many characters (default "
                            f"{DEFAULT_PREVIEW_CELL_CHARS}; 0 = no per-cell limit). The whole "
                            f"reply stays under {MAX_RESPONSE_CHARS} characters."
                        ),
                        "default": DEFAULT_PREVIEW_CELL_CHARS
                    },
                    "format": {
                        "type": "string",
                        "enum": list(FORMATS),
                        "description": (
                            "'table' (default) or 'json': one JSON object per row, with "
                            "newlines and quotes in values kept exact"
                        ),
                        "default": "table"
                    }
                },
                "required": ["sql"]
            }
        ),
        Tool(
            name="get_rows",
            description=(
                "Get rows from a cached query result using pagination. "
                "Use the query_id returned from the query tool. Cells are shown in full "
                "unless max_cell_chars is set; to read one long value, pass its row's "
                "offset, limit=1 and columns=['<column>']."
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
                    },
                    "columns": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Optional: only these columns, in this order"
                    },
                    "max_cell_chars": {
                        "type": "integer",
                        "description": (
                            "Cut cells to this many characters (default 0 = no per-cell "
                            f"limit). The whole reply stays under {MAX_RESPONSE_CHARS} characters."
                        ),
                        "default": 0
                    },
                    "format": {
                        "type": "string",
                        "enum": list(FORMATS),
                        "description": "'table' (default) or 'json' (one JSON object per row)",
                        "default": "table"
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
                    },
                    "max_cell_chars": {
                        "type": "integer",
                        "description": "Cut cells to this many characters (default 0 = no per-cell limit)",
                        "default": 0
                    },
                    "format": {
                        "type": "string",
                        "enum": list(FORMATS),
                        "description": "'table' (default) or 'json' (one JSON object per row)",
                        "default": "table"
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
                "[canonical source] (the catalog's pinned base_airtable_* or base_orchard_* "
                "schema for a base or program, e.g. base_airtable_unified_ysws_projects_db) and "
                "[core source] (the curated schema for a source), then "
                "per-base and per-program syncs, then [secondary] dated, temp and copy "
                "schemas. Orchard targets with every table excluded from sync are "
                "hidden unless include_excluded=true, and superseded copies of Orchard "
                "databases (frozen; the database now syncs into another schema) unless "
                "include_superseded=true. "
                f"Filtered calls return up to {LIST_SCHEMAS_DEFAULT_LIMIT} schemas "
                f"(limit raises this, up to {LIST_SCHEMAS_MAX_LIMIT}) and say "
                "'showing N of M' when there are more.\n\n"
                "Next: list_tables(schema_name) for a schema's tables.\n\n"
                "Key schemas:\n"
                "- marts_ops: Sync freshness (mirror_freshness per schema, asset_freshness per asset)\n"
                "- base_airtable_unified_ysws_projects_db: Shipped projects and NPS on programs\n"
                "- marts_unified: User histories and events on users\n"
                "- marts_timeline: One timeline of program events (events, events_for) by user_ref or email\n"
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
                    },
                    "include_superseded": {
                        "type": "boolean",
                        "description": (
                            "Also list superseded copies of Orchard databases: frozen schemas "
                            "left behind when a database moved to another schema (default false)"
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
                "approximate row count (from table statistics, no scan; a marts_* view "
                "shows its derived_* table's), column count "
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
                "Find tables and columns by name or description across every schema (or "
                "one schema, or a schema prefix). Case-insensitive; takes a name or an "
                "ordinary phrase, e.g. search_catalog(search='email'), "
                "search_catalog(search='approved projects') (spaces match underscores) "
                "or search_catalog(search='coding hours') (also matches the words in "
                "table and column descriptions). Returns matching tables (row and column "
                "counts) and columns (type), each with the start of its comment (the "
                "warehouse's docs: grain, which column to sum, traps), best first: name "
                "matches (exact names first) before description matches; marts and core "
                "sources before per-base syncs and copies. Superseded copies of Orchard "
                "databases are left out unless include_superseded=true. Use this instead "
                "of querying information_schema.columns."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "search": {
                        "type": "string",
                        "description": "A name or words to find in table and column names and descriptions"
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
                    "include_superseded": {
                        "type": "boolean",
                        "description": (
                            "Also search superseded copies of Orchard databases (frozen; "
                            "default false)"
                        )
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
                "with pagination, under the table's own comment. Comments are the warehouse's "
                "documentation: join keys, units and traps. Pass search to keep only columns "
                "whose name or comment contains it, e.g. list_columns(schema_name='base_loops', "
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


@dataclass
class _CallState:
    """What a tool call reports to the audit log."""

    outcome: str = "ok"
    row_count: int | None = None
    query_id: str | None = None
    error: str | None = None
    access_level: str = ACCESS_FULL
    scoped_role: str | None = None
    # The schemas a scoped caller may see, once resolved (for error replies).
    scoped_schemas: frozenset[str] | None = None

    def redact(self, text: str) -> str:
        """``text`` for this caller: a scoped caller's loses names outside their scope."""
        if self.access_level == ACCESS_FULL:
            return text
        allowed = self.scoped_schemas or frozenset()
        return redact_schema_names(text, lambda name: name in allowed and not is_hidden_schema(name))


@mcp.call_tool()
async def call_tool(name: str, arguments: dict[str, Any]) -> list[TextContent]:
    """Handle tool calls: audit, run within the time budget, explain failures."""
    user_info = _current_user.get()
    token_fp = _current_token_fp.get()
    started = time.monotonic()
    identity = _current_identity.get()
    state = _CallState(access_level=_access_level(identity))
    request_id = uuid4().hex
    auth = _current_auth.get()
    session_hash = _current_session_hash.get()

    if auth:
        await _emit_audit_log(
            tool=name, arguments=arguments, user_info=user_info, token_fp=token_fp,
            outcome="started", duration_ms=0, event="mcp_tool_started", request_id=request_id,
            access_level=state.access_level,
        )

    try:
        # The budget counts from the start of the call, the audit write included.
        budget = TOOL_TIMEOUT_SECONDS - (time.monotonic() - started)
        async with asyncio.timeout(budget):
            with query_deadline(budget - QUERY_DEADLINE_MARGIN_SECONDS):
                scope = None
                if state.access_level == ACCESS_LIMITED:
                    # Fails closed: only the named scope's role, never a wh_u_ role or the full pool.
                    scope = await get_database().resolve_limited_scope(_access_scope(identity))
                    state.scoped_role = scope.role_name
                    state.scoped_schemas = scope.schemas
                elif state.access_level != ACCESS_FULL:
                    # Fails closed: no scope, no tool.
                    scope = await get_database().resolve_scope(identity["email"])
                    state.scoped_role = scope.role_name
                    state.scoped_schemas = scope.schemas
                with use_scope(scope):
                    return await _dispatch(name, arguments, state)
    except ScopedAccessDenied as e:
        state.outcome = "scope_denied"
        state.error = str(e)
        return [TextContent(type="text", text=str(e))]
    except ScopedNotPermitted:
        state.outcome = "not_permitted"
        state.error = SCOPED_NOT_FOUND
        return [TextContent(type="text", text=SCOPED_NOT_FOUND_REPLY)]
    except asyncio.CancelledError:
        state.outcome = "cancelled"
        raise
    except TimeoutError as e:
        # db.QueryTimeout (no time left to start, or no answer from the
        # warehouse), or this call's own backstop.
        state.outcome = "timeout"
        state.error = str(e) or "tool time budget exceeded"
        return [TextContent(type="text", text=TOOL_TIMEOUT_HELP + (
            f"The warehouse query did not finish: {e}. " if str(e) else ""
        ) + "Make the query cheaper (filter, aggregate, LIMIT) or retry shortly.")]
    except SQLValidationError as e:
        state.outcome = "validation_error"
        state.error = with_list_tables_hint(str(e))
        # Safe to expose - these are intentional validation messages
        return [TextContent(type="text", text=f"SQL validation error: {state.error}")]
    except ValueError as e:
        state.outcome = "value_error"
        state.error = str(e)
        # Safe to expose - argument validation errors
        return [TextContent(type="text", text=f"Invalid argument: {e}")]
    except PoolTimeout as e:
        state.outcome = "pool_timeout"
        state.error = str(e)
        return [TextContent(type="text", text=POOL_TIMEOUT_HELP)]
    except psycopg.Error as e:
        # Safe to expose - PostgreSQL errors help users fix their queries
        state.outcome, text = describe_db_error(e, scoped=state.access_level != ACCESS_FULL)
        diag = e.diag
        state.error = diag.message_primary if diag and diag.message_primary else str(e)
        return [TextContent(type="text", text=state.redact(text))]
    except Exception as e:
        state.outcome = "internal_error"
        state.error = type(e).__name__
        # Log full exception for debugging, but don't expose details to client
        logger.exception("Tool execution error")
        # Return generic message to avoid leaking internal information
        return [TextContent(type="text", text="An internal error occurred. Please try again or contact support if the issue persists.")]
    finally:
        await _finish_call(
            name, arguments, state,
            user_info=user_info, token_fp=token_fp, auth=auth, session_hash=session_hash,
            started=started, request_id=request_id, identity=identity,
        )


async def _finish_call(
    name: str,
    arguments: dict[str, Any],
    state: _CallState,
    *,
    user_info: tuple[str, str] | None,
    token_fp: str | None,
    auth: OAuth | None,
    session_hash: str | None,
    started: float,
    request_id: str,
    identity: dict[str, Any] | None = None,
) -> None:
    """Write the call's final audit record, even when the call was cancelled.

    A client that gives up (or a proxy that drops the request) cancels the call;
    unprotected, the cancellation would also stop this write and leave the
    mcp_tool_started record without an outcome. The write runs as its own task,
    which this call waits for through any number of cancellations (asyncio's,
    and anyio's, which the shielded scope holds off), for at most
    AUDIT_FINALIZE_SECONDS so a slow audit database cannot hold the reply.
    A cancellation received meanwhile is raised again once the record is written.
    """

    async def write() -> str | None:
        session_error = None
        if auth and session_hash and state.outcome != "cancelled":
            try:
                current = await auth.store.session_user_by_hash(session_hash, "mcp", auth.origin)
                if not current:
                    state.outcome = "access_expired_or_revoked"
                    session_error = "Warehouse authorization expired or was revoked"
                elif identity is not None and (
                    current.get("access_epoch") != identity.get("access_epoch")
                    or _access_level(current) != _access_level(identity)
                    or _access_scope(current) != _access_scope(identity)
                ):
                    # Results read under the old level are not returned.
                    state.outcome = "access_changed"
                    session_error = "Your warehouse access changed during this call; run it again"
            except (psycopg.Error, PoolTimeout):
                state.outcome = "authorization_unavailable"
                session_error = "Warehouse authorization is temporarily unavailable"
        await _emit_audit_log(
            tool=name,
            arguments=arguments,
            user_info=user_info,
            token_fp=token_fp,
            outcome=state.outcome,
            duration_ms=int((time.monotonic() - started) * 1000),
            row_count=state.row_count,
            query_id=state.query_id,
            error=state.error,
            request_id=request_id,
            access_level=state.access_level if identity is not None else None,
            scoped_role=state.scoped_role,
        )
        return session_error

    loop = asyncio.get_running_loop()
    deadline = loop.time() + AUDIT_FINALIZE_SECONDS
    task = asyncio.create_task(write())
    cancelled = False
    with anyio.CancelScope(shield=True):
        while not task.done():
            left = deadline - loop.time()
            if left <= 0:
                break
            try:
                await asyncio.wait({task}, timeout=left)
            except asyncio.CancelledError:
                cancelled = True
    if not task.done():
        task.cancel()
        logger.error("Timed out writing the MCP audit record for request %s", request_id)
        raise RuntimeError("Request audit is temporarily unavailable")
    session_error = task.result()  # re-raises a failed audit write
    if cancelled:
        raise asyncio.CancelledError()
    if session_error:
        raise RuntimeError(session_error)


# Tools whose reply gets a warning when they name an orphaned Orchard copy.
ORPHAN_WARNING_TOOLS = ("list_tables", "describe_schema", "list_columns", "search_catalog", "query")


def orphans_named(name: str, arguments: dict[str, Any], orphans: dict) -> list[str]:
    """The orphaned Orchard copies a tool call names, in order.

    The schema_name argument, or for query any orphan's name as a word in the SQL
    (the names are long and specific, so a plain word match is enough).
    """
    if not orphans or name not in ORPHAN_WARNING_TOOLS:
        return []
    if name == "query":
        sql = arguments.get("sql")
        if not isinstance(sql, str):
            return []
        words = set(re.findall(r"[a-z0-9_]+", sql.lower()))
        return sorted(schema for schema in orphans if schema in words)
    schema_name = arguments.get("schema_name")
    if isinstance(schema_name, str) and schema_name.lower() in orphans:
        return [schema_name.lower()]
    return []


async def _orphan_schemas(db: Any) -> dict:
    """The orphaned Orchard copies (db.orphan_orchard_schemas), or {} if they cannot be read."""
    try:
        orphans = await db.orphan_orchard_schemas()
    except Exception:  # noqa: BLE001 - replies stand without the labels
        return {}
    return orphans if isinstance(orphans, dict) else {}


async def _dispatch(name: str, arguments: dict[str, Any], state: _CallState) -> list[TextContent]:
    """Run one tool; warn when it reads an orphaned Orchard copy (superseded.py)."""
    result = await _dispatch_tool(name, arguments, state)
    if name not in ORPHAN_WARNING_TOOLS or not result or state.outcome != "ok":
        return result
    orphans = await _orphan_schemas(get_database())
    named = orphans_named(name, arguments, orphans)
    if not named:
        return result
    warning = "\n".join(orphan_warning(schema, orphans[schema]) for schema in named)
    first = result[0]
    return [TextContent(type="text", text=f"{warning}\n\n{first.text}"), *result[1:]]


async def _dispatch_tool(name: str, arguments: dict[str, Any], state: _CallState) -> list[TextContent]:
    """Run one tool."""
    db = get_database()
    cache = get_cache()
    user_info = _current_user.get()
    identity = _current_identity.get()
    subject = identity["subject"] if identity else None
    access_key = _cache_access_key(identity)
    scoped = current_scope() is not None

    if name == "query":
        sql = arguments.get("sql")
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("sql must be a non-empty string")
        preview_rows = _optional_int(arguments, "preview_rows", 50, MAX_RESULT_ROWS)
        max_cell_chars, fmt = _cell_args(arguments, DEFAULT_PREVIEW_CELL_CHARS)

        # Execute query with user attribution
        try:
            result = await db.execute_query(sql, user_info=user_info)
        except psycopg.Error as e:
            # Inside the caller's scope, so the hint uses their privileges.
            hint = await _query_error_hint(db, sql, e)
            if hint:
                setattr(e, QUERY_HINT_ATTR, hint)
            raise
        rows, columns = result
        truncated = bool(getattr(result, "truncated", False))

        entry = cache.store(
            sql, rows, columns, subject=subject, access_key=access_key, truncated=truncated,
        )
        state.row_count = entry.row_count
        state.query_id = entry.query_id

        rendered = render_rows(
            rows[:preview_rows], columns, max_cell_chars=max_cell_chars, fmt=fmt
        )
        if truncated:
            total = (
                f"Total rows: more than {entry.row_count} (TRUNCATED: only the first "
                f"{entry.row_count} were kept)"
            )
        else:
            total = f"Total rows: {entry.row_count}"
        parts = [f"Query ID: {entry.query_id}\n{total}\nColumns: {', '.join(columns)}"]
        # Before the preview, so a long preview cannot push it out of view.
        freshness_text = await _freshness_section(db, sql, user_info)
        if freshness_text:
            parts.append(freshness_text)
        parts.append(
            f"Preview ({rendered.rows_shown} of {entry.row_count} rows):\n{rendered.text}"
        )
        if rendered.size_limited:
            parts.append(
                f"Reply size limit ({MAX_RESPONSE_CHARS} characters) reached after "
                f"{rendered.rows_shown} rows."
            )
        if entry.row_count > rendered.rows_shown:
            parts.append(
                f"Use get_rows(query_id='{entry.query_id}', offset={rendered.rows_shown}) "
                "for more rows."
            )
        if rendered.cells_cut:
            parts.append(_cells_cut_notice(
                rendered.cells_cut, max_cell_chars,
                f"call get_rows(query_id='{entry.query_id}', offset=<row>, limit=1, "
                "columns=['<column>']) (it shows cells in full), or run the query again "
                "with a larger max_cell_chars",
            ))
        if truncated:
            parts.append(_truncation_warning(entry.row_count))
        return [TextContent(type="text", text="\n\n".join(parts))]

    if name in ("get_rows", "grep_rows"):
        query_id = arguments.get("query_id")
        if not isinstance(query_id, str):
            raise ValueError("query_id must be a string")
        entry = cache.get(query_id, subject=subject, access_key=access_key)
        if entry is None:
            state.outcome = "not_found"
            return [TextContent(
                type="text",
                text=f"Query ID '{query_id}' not found or expired. Run a new query."
            )]
        max_cell_chars, fmt = _cell_args(arguments, 0)

        if name == "get_rows":
            offset = _optional_int(arguments, "offset", 0)
            limit = _optional_int(arguments, "limit", 50, MAX_RESULT_ROWS)
            columns = _select_columns(arguments, entry.columns)
            rows, total = cache.get_rows(
                query_id, offset, limit, subject=subject, access_key=access_key,
            )
            rendered = render_rows(rows, columns, max_cell_chars=max_cell_chars, fmt=fmt)
            state.row_count = rendered.rows_shown
            parts = [
                f"Rows {offset + 1}-{offset + rendered.rows_shown} of {total}"
                + (" (truncated result)" if entry.truncated else "")
                + f":\n{rendered.text}"
            ]
            next_offset = offset + rendered.rows_shown
            if rendered.size_limited:
                parts.append(
                    f"Reply size limit ({MAX_RESPONSE_CHARS} characters) reached. "
                    f"Use offset={next_offset} to continue, or fewer columns."
                )
            elif next_offset < total:
                parts.append(f"More rows available. Use offset={next_offset} to continue.")
            if rendered.cells_cut:
                parts.append(_cells_cut_notice(
                    rendered.cells_cut, max_cell_chars,
                    "call get_rows again with offset=<row>, limit=1, columns=['<column>'] "
                    "and a larger max_cell_chars",
                ))
            if entry.truncated and next_offset >= total:
                parts.append(_truncation_warning(total))
            return [TextContent(type="text", text="\n\n".join(parts))]

        pattern = arguments.get("pattern")
        if not isinstance(pattern, str):
            raise ValueError("pattern must be a string")
        limit = _optional_int(arguments, "limit", 100, MAX_RESULT_ROWS)
        rows, total_matches = cache.grep_rows(
            query_id, pattern, limit, subject=subject, access_key=access_key,
        )
        rendered = render_rows(rows, entry.columns, max_cell_chars=max_cell_chars, fmt=fmt)
        state.row_count = rendered.rows_shown
        parts = [
            f"Found {total_matches} rows matching '{pattern}'"
            + (f" in the first {entry.row_count} rows (truncated result)" if entry.truncated else "")
            + f".\nShowing {rendered.rows_shown} matches:\n{rendered.text}"
        ]
        if rendered.size_limited:
            parts.append(
                f"Reply size limit ({MAX_RESPONSE_CHARS} characters) reached; narrow the "
                "pattern or read rows with get_rows."
            )
        if rendered.cells_cut:
            parts.append(_cells_cut_notice(
                rendered.cells_cut, max_cell_chars, "call grep_rows with a larger max_cell_chars",
            ))
        return [TextContent(type="text", text="\n\n".join(parts))]

    if name == "list_schemas":
        prefix = _optional_str(arguments, "prefix")
        search = _optional_str(arguments, "search")
        limit = arguments.get("limit")
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or limit < 0
        ):
            raise ValueError("limit must be a non-negative integer")
        include_excluded = _optional_bool(arguments, "include_excluded")
        include_superseded = _optional_bool(arguments, "include_superseded")

        entries = await db.list_schema_entries()
        if prefix is None and search is None and limit is None and not include_superseded:
            visible = [entry.name for entry in entries if not (entry.all_excluded or entry.superseded)]
            state.row_count = len(visible)
            hidden_excluded = sum(1 for entry in entries if entry.all_excluded)
            hidden_superseded = sum(1 for entry in entries if entry.superseded)
            return [TextContent(
                type="text",
                text=format_schema_overview(visible, hidden_excluded, hidden_superseded, scoped=scoped),
            )]

        # Rank every match so the reply can say how many were cut.
        matches, hidden = rank_schemas(
            entries, prefix=prefix, search=search, include_excluded=include_excluded,
            include_superseded=include_superseded,
        )
        if limit is None:
            effective_limit, limit_capped = LIST_SCHEMAS_DEFAULT_LIMIT, False
        else:
            effective_limit = min(limit, LIST_SCHEMAS_MAX_LIMIT)
            limit_capped = limit > LIST_SCHEMAS_MAX_LIMIT
        state.row_count = min(len(matches), effective_limit)
        response = format_schema_matches(
            matches, prefix, search, effective_limit, limit_capped,
            sum(1 for entry in hidden if entry.all_excluded),
            [entry for entry in hidden if entry.superseded and not entry.all_excluded],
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
            state.row_count = 0
            statuses = []
            if schema_name.lower().startswith("base_orchard_") and is_visible_schema(schema_name):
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
                state.outcome = "not_found"
                return [TextContent(
                    type="text",
                    text=(
                        f"Schema '{schema_name}' not found. "
                        "Find schemas with list_schemas(search='...')."
                    ),
                )]
            return [TextContent(type="text", text=f"No tables in {schema_name}.")]

        text, state.row_count = format_tables_reply(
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
        include_superseded = _optional_bool(arguments, "include_superseded")
        limit = _optional_int(arguments, "limit", SEARCH_DEFAULT_LIMIT, SEARCH_MAX_LIMIT)

        orphans = await _orphan_schemas(db)
        # A schema named outright is searched even if superseded (with a warning).
        skip = [] if include_superseded or schema_name else sorted(
            schema for schema, orphan in orphans.items()
            if orphan.superseded and (not prefix or schema.startswith(prefix.lower()))
        )
        result = await db.search_catalog(
            search, schema_name=schema_name, prefix=prefix, include_dlt=include_dlt,
            skip_schemas=skip,
        )
        if schema_name:
            scope = schema_name
        elif prefix:
            scope = f"schemas starting {prefix!r}"
        else:
            scope = ""
        text, state.row_count = format_search_reply(
            search, result, limit=limit, scope=scope, include_dlt=include_dlt,
            orphans=orphans, superseded_left_out=len(skip),
        )
        return [TextContent(type="text", text=text)]

    elif name == "describe_schema":
        schema_name = arguments["schema_name"]
        description = await db.describe_schema(schema_name)
        if isinstance(schema_name, str) and schema_name.lower() == TIMELINE_VIEW[0]:
            description = f"{TIMELINE_FILTER_HINT}.\n\n{description}"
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
        state.row_count = len(columns)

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
        if (str(schema_name).lower(), str(table_name).lower()) == TIMELINE_VIEW:
            lines.insert(0, f"{TIMELINE_FILTER_HINT}.")
        table_comment = getattr(result, "table_comment", None)
        if table_comment:
            lines.append(table_comment)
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
                # In full: the documented traps are often at the end.
                comment = " ".join(str(col.get('column_comment') or "").split())
                comment = comment.replace("|", "\\|")
                line += f" {comment} |"
            lines.append(line)

        if offset + len(columns) < total:
            lines.append("")
            lines.append(f"More columns available. Use offset={offset + limit} to continue.")

        return [TextContent(type="text", text="\n".join(lines))]

    else:
        state.outcome = "unknown_tool"
        return [TextContent(type="text", text=f"Unknown tool: {name}")]


def _scoped_access_status() -> str:
    """The scoped pool's state for /health: ok, unconfigured, checking, refused or error."""
    try:
        status = get_database().scoped_status
    except RuntimeError:
        return "unavailable"
    return status if isinstance(status, str) else "unknown"


async def app(scope, receive, send):
    if scope["type"] != "http":
        return
    request = Request(scope, receive, send)
    path, method = scope["path"], scope["method"]
    if path == "/health" and method == "GET":
        await JSONResponse({
            "status": "ok", "service": "warehouse-mcp", "scoped_access": _scoped_access_status(),
        })(scope, receive, send)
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
        auth.limited_scopes_source = getattr(warehouse, "list_limited_scopes", None)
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
