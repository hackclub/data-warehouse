"""
PostgreSQL connection handling with read-only enforcement and SQL validation.
"""

import asyncio
import contextlib
import contextvars
import json
import logging
import os
import re
import time
import unicodedata
from typing import List, Dict, Any, Optional
import psycopg
from psycopg import sql as pgsql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from discovery import (
    CATALOG_SCHEMAS, DLT_COLUMNS, LAYER_PREFIXES, MATCH_DESCRIPTION, SchemaEntry, search_terms,
    word_start_regex,
)
from superseded import (
    REPLACEMENT_HOLDS_DATA_STATUSES,
    SUPERSEDED_SCHEMAS_SQL,
    VERDICT_NEEDS_REVIEW,
    OrphanEvidence,
    OrphanSchema,
    classify as classify_orphan,
)
from pg_builtins import SCOPED_BUILTIN_FUNCTIONS
from scoped import (
    DENIED_LIMITED_UNAVAILABLE,
    DENIED_NO_ROLE,
    DENIED_NOT_CONFIGURED,
    DENIED_NOT_SET_UP,
    DENIED_STALE,
    PERSON_SCHEMA_RE,
    PERSON_SCHEMAS_TABLE,
    RECONCILE_MAX_AGE_SECONDS,
    ROLE_RE,
    RUNS_TABLE,
    SCOPE_CACHE_SECONDS,
    LIMITED_SCOPE_RE,
    LIMITED_SCOPES_TABLE,
    SHARED_SCHEMAS,
    ScopedAccess,
    ScopedAccessDenied,
    ScopedNotPermitted,
    current_scope,
    limited_role_name,
    limited_schema_name,
    normalize_email,
    redact_schema_names,
    role_name_for,
)

# How long the orphaned-Orchard-copy verdicts are reused before the check runs
# again (it takes about a second on the production catalog).
ORPHAN_CACHE_SECONDS = 300

logger = logging.getLogger(__name__)

# Client-side TCP keepalives. The warehouse pool can leave a connection sitting
# idle between MCP requests; the network path to the Coolify-hosted Postgres
# silently severs idle sockets, and the next query then fails with
# "consuming input failed: SSL error: unexpected eof while reading". Keepalives
# keep idle connections warm and let the OS detect a dead peer quickly.
KEEPALIVE_KWARGS = {
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,
}

# Queries handled by this server are strictly read-only (enforced by
# validate_sql + a read-only connection), so re-running one is always safe and
# idempotent. If a pooled connection turns out to be dead we transparently
# retry on a fresh connection instead of surfacing a confusing SSL/EOF error
# that an agent could misread as "no data".
MAX_QUERY_ATTEMPTS = 3
RETRY_BACKOFF_SECONDS = 0.25

# How long to wait for a free connection from the pool before giving up. Kept
# short so that if the warehouse is ever connection-saturated the MCP fails
# fast with a clear error instead of hanging an interactive request.
POOL_ACQUIRE_TIMEOUT_SECONDS = 10.0

# Time limits. MCP clients reach this server through a proxy that drops a
# request after 60 seconds, so a query must finish, or fail with a clear error,
# well before that. The login's own limits (statement_timeout 30min,
# lock_timeout 30s) are far longer, so each query's transaction sets its own:
# - QUERY_DEADLINE_SECONDS bounds one _run call: waiting for a connection, the
#   query, and any retry on a fresh connection. The server can shorten it per
#   request with query_deadline() so the whole tool call fits.
# - STATEMENT_TIMEOUT_SECONDS caps the statement; it is cut further to what is
#   left of the deadline, so PostgreSQL cancels the query itself.
# - LOCK_TIMEOUT_SECONDS caps waiting for a lock, typically behind a sync that
#   is swapping in a reloaded table.
# - CLIENT_TIMEOUT_GRACE_SECONDS: if the server never answers (a cut network),
#   the client gives up this long after the statement timeout.
QUERY_DEADLINE_SECONDS = 45.0
STATEMENT_TIMEOUT_SECONDS = 40.0
LOCK_TIMEOUT_SECONDS = 10.0
CLIENT_TIMEOUT_GRACE_SECONDS = 3.0
# A retry needs at least this much of the deadline left to be worth starting.
MIN_ATTEMPT_SECONDS = 2.0

# Most rows one query returns. One more is fetched to tell "exactly this many"
# from "more than this many".
MAX_RESULT_ROWS = 10000

# The event-loop time by which the current request's queries must finish.
_query_deadline: contextvars.ContextVar[Optional[float]] = contextvars.ContextVar(
    "query_deadline", default=None
)


@contextlib.contextmanager
def query_deadline(seconds: float):
    """Queries run inside this block finish within ``seconds`` from now (or fail)."""
    deadline = asyncio.get_running_loop().time() + seconds
    current = _query_deadline.get()
    token = _query_deadline.set(deadline if current is None else min(current, deadline))
    try:
        yield
    finally:
        _query_deadline.reset(token)


def query_time_left() -> Optional[float]:
    """Seconds left before the current query_deadline(), or None outside one."""
    deadline = _query_deadline.get()
    if deadline is None:
        return None
    return deadline - asyncio.get_running_loop().time()


class QueryTimeout(TimeoutError):
    """A query ran out of its time budget (the server-side timeout or the client backstop)."""


class QueryRows(tuple):
    """``(rows, columns)`` with ``truncated``: True when the query had more than the rows returned."""

    truncated: bool

    def __new__(cls, rows: List[Dict[str, Any]], columns: List[str], truncated: bool = False):
        obj = super().__new__(cls, (rows, columns))
        obj.truncated = truncated
        return obj

# Hidden schemas (warehouse_catalog.json, "discoverable": false): dlt staging
# copies and sync bookkeeping (ops), Metabase users' uploaded files
# (ops_metabase_uploads), credentials (private) and Postgres extensions
# (internal). They are not data to query, so the catalog tools neither list nor
# describe them. The database is the real guard: hc_warehouse_mcp has no
# pg_read_all_data, no USAGE/SELECT on private/ops_metabase_uploads/internal,
# SELECT on only allow-listed ops tables, and private's tables keep row-level
# security with no policy as defense-in-depth.
HIDDEN_SCHEMAS = frozenset({"ops", "ops_metabase_uploads", "private", "internal"})


def is_hidden_schema(schema_name: str) -> bool:
    """True for a hidden internal schema (compared case-insensitively)."""
    return (schema_name or "").lower() in HIDDEN_SCHEMAS


def is_visible_schema(schema_name: str) -> bool:
    """True if the current caller may see ``schema_name`` at all.

    Hidden schemas never; for a scoped caller (scoped.current_scope()), only the
    schemas in their scope, matched exactly as Postgres matches names.
    """
    if is_hidden_schema(schema_name):
        return False
    scope = current_scope()
    return scope is None or schema_name in scope.schemas


def redact_for_caller(text: Optional[str]) -> Optional[str]:
    """Server-written ``text`` with names of schemas the caller may not see replaced."""
    if current_scope() is None:
        return text
    return redact_schema_names(text, is_visible_schema)


def filter_schemas(
    schemas: List[str],
    prefix: Optional[str] = None,
    search: Optional[str] = None,
    limit: Optional[int] = None,
) -> List[str]:
    """Filter schema names by case-insensitive prefix and substring, then cap at ``limit``."""
    if prefix:
        low_prefix = prefix.lower()
        schemas = [s for s in schemas if s.lower().startswith(low_prefix)]
    if search:
        low_search = search.lower()
        schemas = [s for s in schemas if low_search in s.lower()]
    if limit is not None:
        schemas = schemas[:limit]
    return schemas


# Namespaces with one schema per Orchard program database or Airtable base. There
# are more than a thousand of them, so the unfiltered list_schemas reply counts them instead
# of listing them.
COLLAPSED_SCHEMA_PREFIXES = ("base_orchard_", "base_airtable_")


def group_schemas(schemas: List[str]) -> Dict[str, List[str]]:
    """Split schema names into the list_schemas overview groups, losing none.

    Groups follow the warehouse layers (warehouse_catalog.json): ``marts``
    (marts_*, the stable views), ``derived`` (derived_*, the dbt models' tables
    behind them), ``base`` (other base_*), ``base_orchard_`` and ``base_airtable_``
    (the collapsed namespaces) and ``other`` (everything else).
    """
    groups: Dict[str, List[str]] = {
        "marts": [],
        "derived": [],
        "base": [],
        "base_orchard_": [],
        "base_airtable_": [],
        "other": [],
    }
    for schema in schemas:
        low = schema.lower()
        collapsed = next((p for p in COLLAPSED_SCHEMA_PREFIXES if low.startswith(p)), None)
        if collapsed:
            groups[collapsed].append(schema)
        elif low.startswith("marts_"):
            groups["marts"].append(schema)
        elif low.startswith("derived_"):
            groups["derived"].append(schema)
        elif low.startswith("base_"):
            groups["base"].append(schema)
        else:
            groups["other"].append(schema)
    return groups


# AdminShutdown, CrashShutdown and CannotConnectNow. A running query dies with these
# when its backend ends, whatever the login's limits are.
CONNECTION_LOST_SQLSTATES = {"57P01", "57P02", "57P03"}
# 08P01 is in class 08 but means the request was malformed, not that the
# connection dropped.
PROTOCOL_VIOLATION_SQLSTATE = "08P01"


# The statements a query may be. Everything else (SET, LOCK, LOAD, COMMENT ON,
# ALTER ... OWNER TO, CREATE, GRANT, COPY, CALL, ...) is refused where it starts.
# Keywords are checked by position, not anywhere in the text, so columns and
# aliases that happen to be keywords (owner, comment, lock, load, set, delete,
# update) are fine: PostgreSQL only runs those commands as whole statements.
READ_ONLY_STATEMENTS = frozenset({'SELECT', 'WITH', 'VALUES', 'TABLE', 'EXPLAIN', 'SHOW'})
# What EXPLAIN may wrap: EXPLAIN ANALYZE runs its statement.
EXPLAINABLE_STATEMENTS = frozenset({'SELECT', 'WITH', 'VALUES', 'TABLE'})
EXPLAIN_OPTIONS = frozenset({'ANALYZE', 'ANALYSE', 'VERBOSE'})
# Data-modifying statements. Besides starting a statement, PostgreSQL accepts
# them in exactly two places inside one: as a WITH query's body
# (WITH x AS (DELETE ...)) and as the main statement after a WITH list
# (WITH x AS (...) UPDATE ...). validate_sql refuses them in both.
DATA_MODIFYING_STATEMENTS = frozenset({'INSERT', 'UPDATE', 'DELETE', 'MERGE'})
# Words before the "(" that opens a WITH query's body: AS, or [NOT] MATERIALIZED.
CTE_BODY_OPENERS = frozenset({'AS', 'MATERIALIZED'})
_STATEMENT_TOKEN = re.compile(r"[A-Z_][A-Z0-9_$]*|[0-9][A-Z0-9_.$]*|''|\S")


class SQLValidationError(Exception):
    """Raised when SQL contains forbidden statements."""
    pass


def _normalize_unicode(text: str) -> str:
    """
    Normalize Unicode text to ASCII to prevent homoglyph attacks.

    Converts full-width characters, look-alike Unicode chars, etc. to their
    ASCII equivalents.
    """
    # NFKC normalization converts full-width chars to ASCII equivalents
    # e.g., ＤＲＯＰ -> DROP
    normalized = unicodedata.normalize('NFKC', text)

    # Comprehensive homoglyph mappings for attack prevention
    # Covers Cyrillic, Greek, mathematical symbols, and other lookalikes
    homoglyphs = {
        # Cyrillic uppercase
        'А': 'A', 'В': 'B', 'С': 'C', 'Е': 'E', 'Н': 'H', 'І': 'I',
        'Ј': 'J', 'К': 'K', 'М': 'M', 'О': 'O', 'Р': 'P', 'Ѕ': 'S',
        'Т': 'T', 'Х': 'X', 'У': 'Y', 'Ғ': 'F',
        # Cyrillic lowercase
        'а': 'a', 'с': 'c', 'е': 'e', 'һ': 'h', 'і': 'i', 'ј': 'j',
        'о': 'o', 'р': 'p', 'ѕ': 's', 'х': 'x', 'у': 'y',
        # Greek uppercase
        'Α': 'A', 'Β': 'B', 'Ε': 'E', 'Ζ': 'Z', 'Η': 'H', 'Ι': 'I',
        'Κ': 'K', 'Μ': 'M', 'Ν': 'N', 'Ο': 'O', 'Ρ': 'P', 'Τ': 'T',
        'Υ': 'Y', 'Χ': 'X',
        # Greek lowercase
        'α': 'a', 'β': 'B', 'ε': 'e', 'ι': 'i', 'κ': 'k', 'ν': 'v',
        'ο': 'o', 'ρ': 'p', 'τ': 't', 'υ': 'u', 'χ': 'x',
        # Various i/l/1 lookalikes
        'ı': 'i', 'ɩ': 'i', 'ǀ': 'l', 'ⅰ': 'i', 'ℓ': 'l', 'ⅼ': 'l',
        'Ɩ': 'I', 'Ⅰ': 'I', 'Ι': 'I', '١': '1', '۱': '1', 'ⅠⅠ': 'II',
        # Various o/0 lookalikes
        'ο': 'o', 'о': 'o', ' օ': 'o', '٥': '0', '۰': '0',
        # Mathematical bold/italic
        '𝐀': 'A', '𝐁': 'B', '𝐂': 'C', '𝐃': 'D', '𝐄': 'E', '𝐅': 'F',
        '𝐆': 'G', '𝐇': 'H', '𝐈': 'I', '𝐉': 'J', '𝐊': 'K', '𝐋': 'L',
        '𝐌': 'M', '𝐍': 'N', '𝐎': 'O', '𝐏': 'P', '𝐐': 'Q', '𝐑': 'R',
        '𝐒': 'S', '𝐓': 'T', '𝐔': 'U', '𝐕': 'V', '𝐖': 'W', '𝐗': 'X',
        '𝐘': 'Y', '𝐙': 'Z',
        # Subscript/superscript
        'ᵃ': 'a', 'ᵇ': 'b', 'ᶜ': 'c', 'ᵈ': 'd', 'ᵉ': 'e', 'ᶠ': 'f',
        'ᵍ': 'g', 'ʰ': 'h', 'ⁱ': 'i', 'ʲ': 'j', 'ᵏ': 'k', 'ˡ': 'l',
        'ᵐ': 'm', 'ⁿ': 'n', 'ᵒ': 'o', 'ᵖ': 'p', 'ʳ': 'r', 'ˢ': 's',
        'ᵗ': 't', 'ᵘ': 'u', 'ᵛ': 'v', 'ʷ': 'w', 'ˣ': 'x', 'ʸ': 'y',
        'ᶻ': 'z',
        # Other common lookalikes
        'ƒ': 'f', 'ɡ': 'g', 'ɦ': 'h', 'ɱ': 'm', 'ɳ': 'n', 'ɾ': 'r',
        'ʋ': 'v', 'ʏ': 'Y', 'ʐ': 'z', 'ꜱ': 's', 'ꜰ': 'F',
        # Armenian
        'Տ': 'S', 'Ո': 'U', 'Ρ': 'P',
    }

    for homoglyph, ascii_char in homoglyphs.items():
        normalized = normalized.replace(homoglyph, ascii_char)

    # As a final safeguard, strip any remaining non-ASCII characters
    # that could be homoglyphs we missed, keeping only safe chars
    # But we keep common punctuation and operators needed for SQL
    safe_result = []
    for char in normalized:
        if ord(char) < 128 or char in '()[]{}.,;:!?@#$%^&*+-=<>/\\|`~"\'':
            safe_result.append(char)
        else:
            # Replace unknown non-ASCII with space to break up potential attacks
            safe_result.append(' ')

    return ''.join(safe_result)


def _is_ident_start(ch: str) -> bool:
    # PostgreSQL scan.l: ident_start [A-Za-z\200-\377_]. Any non-ASCII code
    # point is made of bytes >= 0x80 in UTF-8, so it counts as a letter.
    return ('A' <= ch <= 'Z') or ('a' <= ch <= 'z') or ch == '_' or ord(ch) >= 0x80


def _is_digit(ch: str) -> bool:
    return '0' <= ch <= '9'


def _is_ident_cont(ch: str) -> bool:
    # ident_cont [A-Za-z\200-\377_0-9\$]: "$" continues an identifier.
    return _is_ident_start(ch) or _is_digit(ch) or ch == '$'


def _is_dolq_cont(ch: str) -> bool:
    # dolq_cont [A-Za-z\200-\377_0-9]: no "$" inside a dollar-quote tag.
    return _is_ident_start(ch) or _is_digit(ch)


def _skip_quoted(sql: str, i: int, quote: str, backslash_escapes: bool) -> int:
    """Return the index just past the quoted token that starts at sql[i] == quote."""
    n = len(sql)
    j = i + 1
    while j < n:
        c = sql[j]
        if backslash_escapes and c == '\\':
            j += 2
            continue
        if c == quote:
            if j + 1 < n and sql[j + 1] == quote:
                j += 2
                continue
            return j + 1
        j += 1
    return n  # unterminated: PostgreSQL rejects the whole query


class _LexResult:
    """What PostgreSQL's lexer would see in a query."""

    def __init__(self):
        self.code = []          # SQL with comments, strings and quoted identifiers blanked
        self.names = []         # every identifier, resolved the way PostgreSQL resolves it
        self.unicode_escape = False  # U&'...' or U&"..." (escapes can spell any name)
        self.parameter = False  # $1, $2, ...
        # Every token in order, as (kind, text): "word" (an unquoted identifier or
        # keyword, folded to lower case), "quoted" (a quoted identifier, exact),
        # "string", "number", "parameter" or "punct" (one character).
        self.tokens = []


def _downcase_identifier(word: str) -> str:
    # PostgreSQL folds unquoted identifiers with downcase_identifier(): ASCII
    # A-Z only in a UTF-8 database.
    return ''.join(chr(ord(c) + 32) if 'A' <= c <= 'Z' else c for c in word)


def _lex(sql: str) -> _LexResult:
    """
    Tokenize SQL the way PostgreSQL's lexer (src/backend/parser/scan.l) does.

    The checks in validate_sql must see exactly the code PostgreSQL will run,
    so every rule below follows scan.l:

    - Identifiers ({ident_start}{ident_cont}*) and numbers are consumed whole.
      "$" continues an identifier, so in ``x$a$`` there is no dollar quote.
    - A dollar quote ``$tag$`` starts only where a new token starts. The tag is
      ``{dolq_start}{dolq_cont}*`` and never contains "$". ``$1`` is a parameter.
    - ``--`` comments end at "\\n" or "\\r"; ``/* */`` comments nest.
    - ``'...'`` uses '' only (standard_conforming_strings is on); ``E'...'``
      also honours backslash escapes, but only when E starts a token.
    - ``"..."`` is a quoted identifier with "" escapes. Its exact content is
      the name (case-sensitive), so ``"pg_sleep"`` names pg_sleep.
    - ``U&"..."`` and ``U&'...'`` can spell any name or text with escapes
      (``\\0070``, or another escape character via UESCAPE); they are flagged.

    This runs on the original text. Unicode normalization happens afterwards,
    on the output, because normalizing first changes where PostgreSQL's tokens
    begin and end (for example a non-ASCII letter before "$a$").
    """
    lex = _LexResult()
    result = lex.code
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ''

        # Line comment: -- up to the end of the line (\n or \r).
        if ch == '-' and nxt == '-':
            j = i + 2
            while j < n and sql[j] not in '\n\r':
                j += 1
            result.append(' ')
            i = j
            continue

        # Block comment: /* ... */, nested.
        if ch == '/' and nxt == '*':
            depth = 1
            j = i + 2
            while j < n and depth > 0:
                if sql[j] == '/' and j + 1 < n and sql[j + 1] == '*':
                    depth += 1
                    j += 2
                elif sql[j] == '*' and j + 1 < n and sql[j + 1] == '/':
                    depth -= 1
                    j += 2
                else:
                    j += 1
            result.append(' ')
            i = j
            continue

        # Standard string literal: '...'
        if ch == "'":
            i = _skip_quoted(sql, i, "'", backslash_escapes=False)
            result.append(" '' ")
            lex.tokens.append(("string", ""))
            continue

        # Quoted identifier: "..." (the name is the exact content, "" -> ")
        if ch == '"':
            j = _skip_quoted(sql, i, '"', backslash_escapes=False)
            lex.names.append(sql[i + 1:j - 1].replace('""', '"'))
            lex.tokens.append(("quoted", lex.names[-1]))
            result.append(' _ident_ ')
            i = j
            continue

        # A "$" here starts a new token: a dollar quote, a parameter, or junk.
        if ch == '$':
            j = i + 1
            if j < n and _is_ident_start(sql[j]):
                j += 1
                while j < n and _is_dolq_cont(sql[j]):
                    j += 1
            if j < n and sql[j] == '$':
                tag = sql[i:j + 1]
                end_pos = sql.find(tag, j + 1)
                result.append(" '' ")
                lex.tokens.append(("string", ""))
                # Unterminated: PostgreSQL rejects the whole query.
                i = n if end_pos == -1 else end_pos + len(tag)
                continue
            if j == i + 1 and j < n and _is_digit(sql[j]):
                # Positional parameter $1, $2, ...
                while j < n and _is_digit(sql[j]):
                    j += 1
                lex.parameter = True
                result.append(sql[i:j])
                lex.tokens.append(("parameter", sql[i:j]))
                i = j
                continue
            result.append(ch)
            lex.tokens.append(("punct", ch))
            i += 1
            continue

        if _is_ident_start(ch):
            # Escape string E'...': a prefix only at the start of a token.
            if ch in 'Ee' and nxt == "'":
                i = _skip_quoted(sql, i + 1, "'", backslash_escapes=True)
                result.append(" '' ")
                lex.tokens.append(("string", ""))
                continue
            # Unicode escapes U&'...' / U&"...": a prefix only at token start.
            if ch in 'Uu' and nxt == '&' and i + 2 < n and sql[i + 2] in '\'"':
                lex.unicode_escape = True
            # Identifier or keyword, consumed whole (B'..', X'..', N'..' and
            # U&'..' then lex as a standard string, as in PostgreSQL).
            j = i + 1
            while j < n and _is_ident_cont(sql[j]):
                j += 1
            word = sql[i:j]
            lex.names.append(_downcase_identifier(word))
            lex.tokens.append(("word", lex.names[-1]))
            result.append(word)
            i = j
            continue

        if _is_digit(ch):
            # Numeric literal. Valid numbers use only ASCII letters, digits,
            # "_" and "."; anything that runs into an identifier is "trailing
            # junk", which PostgreSQL rejects for the whole query.
            j = i + 1
            while j < n and (
                _is_digit(sql[j]) or sql[j] in '_.'
                or ('A' <= sql[j] <= 'Z') or ('a' <= sql[j] <= 'z')
            ):
                j += 1
            result.append(sql[i:j])
            lex.tokens.append(("number", sql[i:j]))
            i = j
            continue

        result.append(ch)
        if not ch.isspace():
            lex.tokens.append(("punct", ch))
        i += 1

    return lex


# Transaction control would end the read-only, always-rolled-back transaction
# each query runs in. These words are blocked where a statement starts ("END"
# is fine inside CASE ... END).
TRANSACTION_CONTROL_STATEMENTS = {
    'ABORT', 'BEGIN', 'COMMIT', 'END', 'PREPARE', 'RELEASE', 'ROLLBACK',
    'SAVEPOINT', 'START',
}

# DO runs a procedural block. Its body is a string, which the lexer blanks, so
# no check here can see what it calls (pg_sleep, pg_terminate_backend, EXECUTE
# of a built-up string, ...). Refused where a statement starts.
PROCEDURAL_BLOCK_STATEMENTS = {'DO'}

# Functions no query may name, however the name is written: unquoted in any
# case, quoted ("pg_sleep"), or schema-qualified (pg_catalog."pg_sleep").
# Matched against each identifier as PostgreSQL resolves it, so this holds for
# calls in SELECT lists, FROM (SELECT * FROM pg_sleep(1)) and anywhere else.
# PostgreSQL itself still enforces privileges; this list stops the calls the
# query login is allowed to make but the tool should not.
FORBIDDEN_FUNCTIONS = frozenset({
    # Sleeping holds a pooled connection for up to statement_timeout.
    'pg_sleep', 'pg_sleep_for', 'pg_sleep_until',
    # Signalling: every MCP user shares one login, and a login may signal its
    # own backends, so these would cancel or end other users' queries.
    'pg_cancel_backend', 'pg_terminate_backend', 'pg_log_backend_memory_contexts',
    # Functions that run SQL given as text, which none of these checks can see.
    # Found by scanning PostgreSQL 18's source for every SPI query call
    # (SPI_execute*, SPI_prepare*, SPI_cursor_open_with_args/parse_open) and
    # confirmed by calling every pg_catalog function that takes text with a
    # marker query: ts_rewrite(tsquery, text), ts_stat and query_to_xml* run
    # the text; cursor_to_xml* run a named cursor's query.
    'query_to_xml', 'query_to_xmlschema', 'query_to_xml_and_xmlschema',
    'cursor_to_xml', 'cursor_to_xmlschema', 'ts_stat', 'ts_rewrite',
    # These run a fixed SELECT * over whole tables, schemas or the database.
    'table_to_xml', 'table_to_xmlschema', 'table_to_xml_and_xmlschema',
    'schema_to_xml', 'schema_to_xmlschema', 'schema_to_xml_and_xmlschema',
    'database_to_xml', 'database_to_xmlschema', 'database_to_xml_and_xmlschema',
    # Session state and locks that outlive the query.
    'set_config', 'pg_advisory_lock', 'pg_advisory_lock_shared',
    'pg_advisory_xact_lock', 'pg_advisory_xact_lock_shared',
    'pg_try_advisory_lock', 'pg_try_advisory_lock_shared',
    'pg_try_advisory_xact_lock', 'pg_try_advisory_xact_lock_shared',
    'pg_notify',
    # Large objects and files.
    'lo_import', 'lo_export', 'lo_from_bytea', 'lo_put', 'lo_create', 'lo_creat',
    'lo_unlink', 'lo_truncate', 'lo_truncate64', 'lowrite', 'lo_open',
    'pg_read_file', 'pg_read_binary_file', 'pg_write_file', 'pg_ls_dir',
    'pg_stat_file', 'pg_ls_logdir', 'pg_ls_waldir', 'pg_ls_tmpdir',
    'pg_ls_archive_statusdir', 'pg_ls_logicalsnapdir', 'pg_ls_logicalmapdir',
    'pg_ls_replslotdir',
    # Server administration.
    'pg_reload_conf', 'pg_rotate_logfile', 'pg_switch_wal',
    'pg_create_restore_point', 'pg_promote',
    # Remote databases.
    'dblink', 'dblink_exec', 'dblink_connect', 'dblink_connect_u',
    'dblink_send_query',
})


_RUNS_A_STRING = (
    " (it runs a query given as text, which this tool cannot check). For row counts"
    " use pg_stat_user_tables.n_live_tup or pg_class.reltuples, or count(*) per table"
)
FORBIDDEN_FUNCTION_HINTS = {
    name: _RUNS_A_STRING
    for name in ('query_to_xml', 'query_to_xmlschema', 'query_to_xml_and_xmlschema',
                 'cursor_to_xml', 'cursor_to_xmlschema', 'ts_stat', 'ts_rewrite')
}
FORBIDDEN_FUNCTION_HINTS.update({
    name: " (it reads whole tables at once); query the tables directly with a LIMIT instead"
    for name in ('table_to_xml', 'table_to_xmlschema', 'table_to_xml_and_xmlschema',
                 'schema_to_xml', 'schema_to_xmlschema', 'schema_to_xml_and_xmlschema',
                 'database_to_xml', 'database_to_xmlschema', 'database_to_xml_and_xmlschema')
})


def validate_sql(sql: str) -> None:
    """
    Validate that SQL doesn't contain dangerous statements.
    Raises SQLValidationError if forbidden patterns are found.

    This is one of three layers. The others are server side and do not depend on
    this lexer: Database._run sends each query with the extended query protocol
    (PostgreSQL itself refuses more than one statement) inside a READ ONLY
    transaction that is always rolled back, and the pool resets each connection
    before reuse. Function calls are NOT stopped server side. The function list
    here is a defence-in-depth deny list matched against every identifier,
    quoted or not; it cannot see SQL hidden inside a string, which is why the
    functions that execute text are on it. The real control for signalling other
    sessions is revoking EXECUTE on those functions in the warehouse database.
    """
    # Tokenize first, on the text PostgreSQL will see.
    lex = _lex(sql)

    if lex.unicode_escape:
        raise SQLValidationError(
            "Unicode escape strings and identifiers (U&'...', U&\"...\") are not allowed"
        )
    if lex.parameter:
        raise SQLValidationError(
            "Positional parameters ($1) are not supported; put the values in the query"
        )
    for name in lex.names:
        if name in FORBIDDEN_FUNCTIONS:
            raise SQLValidationError(
                f"SQL uses a forbidden function: {name}{FORBIDDEN_FUNCTION_HINTS.get(name, '')}"
            )

    # Normalize Unicode to prevent homoglyph attacks (e.g., ＤＲＯＰ -> DROP)
    cleaned = _normalize_unicode(''.join(lex.code))

    # Convert to uppercase for case-insensitive matching
    cleaned = cleaned.upper()

    statements = [part for part in cleaned.split(';') if part.strip()]
    if len(statements) > 1:
        raise SQLValidationError("Only one SQL statement is allowed per query")
    for statement in statements:
        _check_statement(_STATEMENT_TOKEN.findall(statement))


def leading_statement_keyword(sql: str) -> Optional[str]:
    """The upper-case word a query starts with (SELECT, WITH, ...), after any "(".

    Comments and strings are skipped the way PostgreSQL's lexer skips them.
    None for an empty query.
    """
    cleaned = _normalize_unicode(''.join(_lex(sql).code)).upper()
    for token in _STATEMENT_TOKEN.findall(cleaned):
        if token != '(':
            return token
    return None


# --- The stricter guard for scoped callers ------------------------------------------------
#
# A scoped caller's query runs as their wh_u_ role, so Postgres decides what it
# reads. These checks add what privileges cannot: no session or role change, no
# SQL run from text, no catalog reads (the catalog is readable by every role and
# names every schema), and a reference to a schema outside the scope reads the
# same as one that does not exist. Every check depends only on the query text,
# never on what exists, so the guard itself answers no question about the catalog.

SCOPED_STATEMENTS = frozenset({'select', 'with', 'values', 'table'})
# Unquoted, these are commands, wherever they appear. Quote a column of that name.
SCOPED_FORBIDDEN_WORDS = frozenset({
    'set', 'reset', 'show', 'do', 'copy', 'explain', 'listen', 'notify', 'load',
    'discard', 'call', 'prepare', 'execute', 'deallocate', 'declare',
})
# Object-identifier types: a cast turns a name into an OID or back without a
# privilege check, and so does a cast to the type's array (_regclass, ...).
_OBJECT_IDENTIFIER_TYPES = (
    'regclass', 'regnamespace', 'regrole', 'regproc', 'regprocedure', 'regoper',
    'regoperator', 'regtype', 'regconfig', 'regdictionary', 'regcollation',
)
# Names a scoped query may not use, quoted or not, besides FORBIDDEN_FUNCTIONS and
# every pg_* name (catalog tables, views and functions) or to_reg* function.
SCOPED_FORBIDDEN_NAMES = frozenset({
    'information_schema',
    *_OBJECT_IDENTIFIER_TYPES,
    *(f'_{name}' for name in _OBJECT_IDENTIFIER_TYPES),
    # Functions that look objects up by name or OID without the privileges a read needs.
    'obj_description', 'col_description', 'shobj_description', 'format_type',
    'row_security_active', 'nextval', 'currval', 'setval', 'lastval',
})
_PRIVILEGE_FUNCTION = re.compile(r"^has_[a-z_]*privilege$")
# A qualifier with one of these shapes names a schema; outside the scope it is refused.
SCOPED_SCHEMA_SHAPED = re.compile(r"^(base|marts|derived|ops|pg)_|^(ops|private|internal|public)$")
# Every schema warehouse_catalog.json declares without a base_/marts_/derived_
# prefix (the finance_2026 compatibility views, dlt staging, ...) also names a
# schema. The Docker image is built from warehouse-mcp/ alone and has no
# warehouse_catalog.json, so the names are copied here; test_scoped_guard.py
# fails when they drift.
SCOPED_CATALOG_UNPREFIXED_SCHEMAS: frozenset[str] = frozenset({
    "_fivetran_log",
    "airtable_athena_award_staging",
    "airtable_campfire_flagship_staging",
    "airtable_campfire_staging",
    "airtable_daydream_ops_staging",
    "airtable_daydream_staging",
    "airtable_flavortown_staging",
    "airtable_genesis_staging",
    "airtable_hack_club_videos_db_staging",
    "airtable_highway_staging",
    "airtable_milkyway_staging",
    "airtable_mipmap_staging",
    "airtable_neighborhood_staging",
    "airtable_shipwrecked_staging",
    "airtable_shredder_staging",
    "airtable_slack_nps_staging",
    "airtable_sleepover_staging",
    "airtable_snowglobe_staging",
    "airtable_unified_ysws_projects_db_staging",
    "airtable_wrangler_staging",
    "finance_2026",
    "internal",
    "loops_staging",
    "ops",
    "ops_metabase_uploads",
    "private",
    "public",
    "public_loops_analytics",
    "review",
    "warehouse_metadata",
})


def _scoped_schema_shaped(name: str) -> bool:
    name = name.lower()
    return bool(SCOPED_SCHEMA_SHAPED.search(name)) or name in SCOPED_CATALOG_UNPREFIXED_SCHEMAS


# Unquoted SQL keywords that can precede "(" without being a function call.
SCOPED_NON_CALL_KEYWORDS = frozenset({
    'all', 'and', 'any', 'array', 'as', 'at', 'between', 'by', 'case', 'check',
    'collate', 'constraint', 'cube', 'default', 'distinct', 'else', 'escape',
    'except', 'exclude', 'exists', 'false', 'fetch', 'filter', 'for', 'foreign',
    'from', 'group', 'groups', 'having', 'ilike', 'in', 'index', 'intersect',
    'into', 'is', 'join', 'lateral', 'like', 'limit', 'not', 'null', 'nulls',
    'of', 'offset', 'on', 'only', 'or', 'order', 'ordinality', 'over',
    'partition', 'primary', 'range', 'recursive', 'references', 'returning',
    'returns', 'rollup', 'row', 'rows', 'select', 'set', 'sets', 'similar',
    'some', 'table', 'then', 'true', 'union', 'unique', 'using', 'values',
    'variadic', 'when', 'where', 'window', 'with', 'within', 'zone',
})
# Standard SQL data types that accept a parenthesized type modifier (e.g. ::varchar(255)).
SCOPED_TYPE_MODIFIER_NAMES = frozenset({
    'bit', 'bpchar', 'char', 'character', 'decimal', 'float', 'interval',
    'numeric', 'time', 'timestamp', 'timestamptz', 'timetz', 'varbit', 'varchar',
})
# Built-in TABLESAMPLE sampling methods (not user functions).
SCOPED_TABLESAMPLE_METHODS = frozenset({'system', 'bernoulli'})
_FROM_END_KEYWORDS = frozenset({
    'where', 'group', 'having', 'window', 'union', 'intersect', 'except',
    'order', 'limit', 'offset', 'fetch', 'for',
})
# Words after a FROM item that are never a bare alias (JOIN sequences are matched by _consume_join_start).
_FROM_NON_ALIAS_KEYWORDS = _FROM_END_KEYWORDS | frozenset({
    'join', 'inner', 'left', 'right', 'full', 'cross', 'natural', 'lateral', 'only',
    'on', 'using', 'as', 'tablesample', 'with', 'ordinality',
})
# Unquoted SQL reserved/expression keywords that cannot be a table name in a FROM item.
_FROM_RESERVED_TABLE_KEYWORDS = _FROM_NON_ALIAS_KEYWORDS | frozenset({
    'all', 'and', 'any', 'array', 'between', 'both', 'case', 'cast', 'default',
    'distinct', 'else', 'end', 'exists', 'false', 'from', 'ilike', 'in', 'into',
    'is', 'leading', 'like', 'not', 'null', 'or', 'placing', 'row', 'rows',
    'select', 'similar', 'some', 'symmetric', 'then', 'to', 'trailing', 'true',
    'values', 'when',
})


def _is_distinct_from(tokens: list, from_idx: int) -> bool:
    """True when ``FROM`` at ``from_idx`` is part of ``IS [NOT] DISTINCT FROM``."""
    if from_idx >= 2 and tokens[from_idx - 2:from_idx] == [('word', 'is'), ('word', 'distinct')]:
        return True
    if from_idx >= 3 and tokens[from_idx - 3:from_idx] == [('word', 'is'), ('word', 'not'), ('word', 'distinct')]:
        return True
    return False


def _consume_join_start(tokens: list, i: int) -> Optional[int]:
    """If ``tokens[i:]`` begins an actual JOIN keyword sequence, return the index after ``JOIN``.

    Matches ``JOIN``, ``(INNER|CROSS) JOIN``, ``(LEFT|RIGHT|FULL) [OUTER] JOIN``,
    and ``NATURAL [INNER|LEFT|RIGHT|FULL] [OUTER] JOIN``. Never matches bare
    ``left(...)`` / ``right(...)`` function calls inside a JOIN ``ON`` expression.
    """
    n = len(tokens)
    j = i
    if j < n and tokens[j] == ('word', 'natural'):
        j += 1
    if j < n and tokens[j][0] == 'word' and tokens[j][1] in ('inner', 'cross'):
        j += 1
    elif j < n and tokens[j][0] == 'word' and tokens[j][1] in ('left', 'right', 'full'):
        j += 1
        if j < n and tokens[j] == ('word', 'outer'):
            j += 1
    if j < n and tokens[j] == ('word', 'join'):
        return j + 1
    return None


def _matching_paren(tokens: list, open_idx: int) -> Optional[int]:
    """Index of the ')' matching '(' at ``open_idx``, or None if unbalanced."""
    depth = 0
    for j in range(open_idx, len(tokens)):
        kind, text = tokens[j]
        if kind == 'punct' and text == '(':
            depth += 1
        elif kind == 'punct' and text == ')':
            depth -= 1
            if depth == 0:
                return j
    return None


def _is_ident_list_parens(tokens: list, open_idx: int) -> Optional[int]:
    """If ``tokens[open_idx]`` is ``(ident, ident, ...)``, return the closing ')' index, else None."""
    if open_idx >= len(tokens) or tokens[open_idx] != ('punct', '('):
        return None
    j = open_idx + 1
    expect_ident = True
    count = 0
    while j < len(tokens):
        kind, text = tokens[j]
        if kind == 'punct' and text == ')':
            return j if (count > 0 and not expect_ident) else None
        if expect_ident:
            if kind not in ('word', 'quoted'):
                return None
            count += 1
            expect_ident = False
        else:
            if (kind, text) != ('punct', ','):
                return None
            expect_ident = True
        j += 1
    return None


def _cte_header_indices(tokens: list, offset: int = 0) -> set[int]:
    """Exact token indices of CTE names that have a column list: ``WITH [RECURSIVE] name(a, b) AS (...)``.

    Matches only real CTE headers after ``WITH``/``RECURSIVE`` or a comma between CTEs,
    never a function call with a column definition list like ``FROM f('x') AS (t text)``.
    """
    headers: set[int] = set()
    n = len(tokens)
    i = 0
    while i < n:
        if tokens[i] != ('word', 'with'):
            i += 1
            continue
        if i > 0 and tokens[i - 1][0] == 'word' and tokens[i - 1][1] in ('time', 'timestamp', 'without'):
            i += 1
            continue
        j = i + 1
        if j < n and tokens[j] == ('word', 'recursive'):
            j += 1
        if j >= n or tokens[j][0] not in ('word', 'quoted'):
            i += 1
            continue
        while j < n:
            if tokens[j][0] not in ('word', 'quoted'):
                break
            name_idx = j
            j += 1
            has_cols = False
            if j < n and tokens[j] == ('punct', '('):
                close_cols = _matching_paren(tokens, j)
                if close_cols is None:
                    break
                has_cols = True
                j = close_cols + 1
            if j >= n or tokens[j] != ('word', 'as'):
                break
            j += 1
            if j < n and tokens[j] == ('word', 'not'):
                j += 1
            if j < n and tokens[j] == ('word', 'materialized'):
                j += 1
            if j >= n or tokens[j] != ('punct', '('):
                break
            close_body = _matching_paren(tokens, j)
            if close_body is None:
                break
            if has_cols:
                headers.add(offset + name_idx)
            headers.update(_cte_header_indices(tokens[j + 1:close_body], offset + j + 1))
            j = close_body + 1
            while j < n and tokens[j][0] == 'word' and tokens[j][1] in ('search', 'cycle'):
                end_word = 'set' if tokens[j][1] == 'search' else 'using'
                while j < n and tokens[j] != ('word', end_word):
                    j += 1
                j += 2
            if j < n and tokens[j] == ('punct', ','):
                j += 1
                continue
            break
        i = j if j > i else i + 1
    return headers


def _from_non_call_indices(tokens: list, offset: int = 0) -> set[int]:
    """Exact token indices of ``alias(col, ...)`` and ``TABLESAMPLE SYSTEM/BERNOULLI (...)``
    in actual ``FROM``/``JOIN`` item positions.

    Never matches function calls in ``SELECT``, ``WHERE``, ``ON``, ``HAVING``, ``FETCH``,
    ``OVERLAY(... PLACING ...)``, ``BETWEEN SYMMETRIC``, ``SIMILAR TO``, ``TRIM(BOTH ...)``,
    or arbitrary ``(1) f(1)`` expressions.
    """
    exempt: set[int] = set()
    n = len(tokens)
    can_start_from = False
    mode = 'other'  # 'other' | 'from_expect' | 'from_after_ref' | 'from_after_alias' | 'on_expr'
    i = 0
    while i < n:
        kind, text = tokens[i]
        if kind == 'punct' and text == '(':
            close = _matching_paren(tokens, i)
            if close is None:
                break
            exempt.update(_from_non_call_indices(tokens[i + 1:close], offset + i + 1))
            if mode == 'from_expect':
                mode = 'from_after_ref'
            i = close + 1
            continue

        if kind == 'word' and text == 'select':
            can_start_from = True
            mode = 'other'
            i += 1
            continue

        if mode == 'other':
            if kind == 'word' and text == 'from' and can_start_from and not _is_distinct_from(tokens, i):
                can_start_from = False
                mode = 'from_expect'
            i += 1
            continue

        # Inside a FROM / JOIN clause (from_expect, from_after_ref, from_after_alias, on_expr).
        if kind == 'word' and text in _FROM_END_KEYWORDS:
            mode = 'other'
            i += 1
            continue
        join_end = _consume_join_start(tokens, i)
        if join_end is not None:
            mode = 'from_expect'
            i = join_end
            continue
        if (kind, text) == ('punct', ','):
            mode = 'from_expect'
            i += 1
            continue

        if mode == 'on_expr':
            i += 1
            continue

        if mode == 'from_expect':
            if kind == 'word' and text in ('lateral', 'only'):
                i += 1
                continue
            if kind in ('word', 'quoted'):
                # Never treat an unquoted reserved/expression keyword as a table name.
                if kind == 'word' and text in _FROM_RESERVED_TABLE_KEYWORDS:
                    i += 1
                    continue
                # Consume [catalog.][schema.]name.
                j = i
                while j + 2 < n and tokens[j + 1] == ('punct', '.') and tokens[j + 2][0] in ('word', 'quoted'):
                    j += 2
                # If followed by "(", this is a table function call: recurse into its args,
                # do NOT exempt the function name itself, and move to from_after_ref.
                if j + 1 < n and tokens[j + 1] == ('punct', '('):
                    close = _matching_paren(tokens, j + 1)
                    if close is None:
                        break
                    exempt.update(_from_non_call_indices(tokens[j + 2:close], offset + j + 2))
                    mode = 'from_after_ref'
                    i = close + 1
                    continue
                mode = 'from_after_ref'
                i = j + 1
                continue
            i += 1
            continue

        if mode == 'from_after_ref':
            if kind == 'word' and text == 'on':
                mode = 'on_expr'
                i += 1
                continue
            if kind == 'word' and text == 'using':
                if i + 1 < n and tokens[i + 1] == ('punct', '('):
                    close = _matching_paren(tokens, i + 1)
                    if close is None:
                        break
                    mode = 'from_after_alias'
                    i = close + 1
                    continue
                mode = 'on_expr'
                i += 1
                continue
            if kind == 'word' and text == 'tablesample':
                if (
                    i + 2 < n
                    and tokens[i + 1][0] == 'word'
                    and tokens[i + 1][1] in SCOPED_TABLESAMPLE_METHODS
                    and tokens[i + 2] == ('punct', '(')
                ):
                    close = _matching_paren(tokens, i + 2)
                    if close is None:
                        break
                    exempt.add(offset + i + 1)
                    exempt.update(_from_non_call_indices(tokens[i + 3:close], offset + i + 3))
                    i = close + 1
                    continue
                i += 1
                continue
            if kind == 'word' and text == 'with' and i + 1 < n and tokens[i + 1] == ('word', 'ordinality'):
                i += 2
                continue
            if kind == 'word' and text == 'as':
                if i + 1 < n and tokens[i + 1][0] in ('word', 'quoted'):
                    if i + 2 < n and tokens[i + 2] == ('punct', '('):
                        close = _matching_paren(tokens, i + 2)
                        if close is None:
                            break
                        exempt.add(offset + i + 1)
                        mode = 'from_after_alias'
                        i = close + 1
                        continue
                    mode = 'from_after_alias'
                    i += 2
                    continue
                # AS (col type, ...) column definition list after a table function.
                if i + 1 < n and tokens[i + 1] == ('punct', '('):
                    close = _matching_paren(tokens, i + 1)
                    if close is None:
                        break
                    mode = 'from_after_alias'
                    i = close + 1
                    continue
                i += 1
                continue
            # Bare alias (no AS): ``FROM tbl alias(col1, col2)`` or ``FROM (SELECT 1) s(n)``.
            if kind == 'quoted' or (kind == 'word' and text not in _FROM_NON_ALIAS_KEYWORDS):
                if i + 1 < n and tokens[i + 1] == ('punct', '('):
                    close = _is_ident_list_parens(tokens, i + 1)
                    if close is not None:
                        exempt.add(offset + i)
                        mode = 'from_after_alias'
                        i = close + 1
                        continue
                mode = 'from_after_alias'
                i += 1
                continue
            # Any other token (e.g. an operator such as || or =) ends alias position.
            mode = 'from_after_alias'
            i += 1
            continue

        # mode == 'from_after_alias'
        if kind == 'word' and text == 'on':
            mode = 'on_expr'
        elif kind == 'word' and text == 'using' and i + 1 < n and tokens[i + 1] == ('punct', '('):
            close = _matching_paren(tokens, i + 1)
            if close is None:
                break
            i = close + 1
            continue
        i += 1
    return exempt


def _scoped_forbidden_name(name: str) -> bool:
    low = name.lower()
    return (
        low in FORBIDDEN_FUNCTIONS
        or low in SCOPED_FORBIDDEN_NAMES
        or low.startswith(('pg_', 'to_reg'))
        or bool(_PRIVILEGE_FUNCTION.match(low))
    )


def validate_scoped_sql(sql: str, allowed_schemas: frozenset) -> None:
    """Refuse what a scoped caller's query may not do (on top of validate_sql).

    Raises SQLValidationError for a forbidden statement, word or name, and
    ScopedNotPermitted for a schema outside ``allowed_schemas``.
    """
    validate_sql(sql)
    tokens = _lex(sql).tokens
    first = next((text for kind, text in tokens if not (kind == 'punct' and text == '(')), None)
    if first not in SCOPED_STATEMENTS:
        raise SQLValidationError(
            "Scoped access runs only SELECT, WITH, VALUES or TABLE queries"
        )
    semicolons = [i for i, (kind, text) in enumerate(tokens) if kind == 'punct' and text == ';']
    if semicolons and (len(semicolons) > 1 or semicolons[0] != len(tokens) - 1):
        raise SQLValidationError("Only one SQL statement is allowed per query")
    for kind, text in tokens:
        if kind == 'word' and text in SCOPED_FORBIDDEN_WORDS:
            raise SQLValidationError(
                f"Scoped access does not allow {text.upper()} (to use a column with that"
                f' name, double-quote it: "{text}")'
            )
        if kind in ('word', 'quoted') and _scoped_forbidden_name(text):
            raise SQLValidationError(
                f"Scoped access cannot read the system catalog or look objects up by name: "
                f"{text}. Use list_schemas, list_tables, list_columns and search_catalog."
            )
    # Every name before a "." (schema.table, schema.function(), alias.column): one
    # shaped like a schema must be in the scope.
    for i, (kind, text) in enumerate(tokens[:-1]):
        if kind not in ('word', 'quoted') or tokens[i + 1] != ('punct', '.'):
            continue
        if text in allowed_schemas:
            continue
        if _scoped_schema_shaped(text):
            raise ScopedNotPermitted()
    # Every function call must resolve to a pg_catalog built-in (unqualified) or a
    # schema in allowed_schemas (qualified). Checked from the query text alone so the
    # guard never answers whether a function exists in public or another schema.
    non_call_positions = _cte_header_indices(tokens) | _from_non_call_indices(tokens)
    for i, (kind, text) in enumerate(tokens[:-1]):
        if kind not in ('word', 'quoted') or tokens[i + 1] != ('punct', '('):
            continue
        if i > 0 and tokens[i - 1] == ('punct', '.'):
            schema_tok = tokens[i - 2] if i >= 2 else None
            if schema_tok and schema_tok[0] in ('word', 'quoted') and schema_tok[1] in allowed_schemas:
                continue
            raise ScopedNotPermitted()
        if i in non_call_positions:
            continue
        if kind == 'word' and text in SCOPED_NON_CALL_KEYWORDS:
            continue
        if (
            kind == 'word'
            and text in SCOPED_TYPE_MODIFIER_NAMES
            and (
                (i >= 2 and tokens[i - 2] == ('punct', ':') and tokens[i - 1] == ('punct', ':'))
                or (i >= 1 and tokens[i - 1] == ('word', 'as'))
            )
        ):
            continue
        if (
            kind == 'word'
            and text == 'varying'
            and i > 0
            and tokens[i - 1][0] == 'word'
            and tokens[i - 1][1] in ('character', 'bit')
        ):
            continue
        if text not in SCOPED_BUILTIN_FUNCTIONS:
            raise SQLValidationError(
                "Scoped access allows only built-in SQL functions or schema-qualified "
                f"functions in your allowed schemas: {text}"
            )


def _forbidden_statement(word: str) -> SQLValidationError:
    if word in PROCEDURAL_BLOCK_STATEMENTS:
        return SQLValidationError(
            "DO blocks are not allowed (they run procedural code this tool cannot"
            " check); write the query as a single SELECT"
        )
    if word in DATA_MODIFYING_STATEMENTS:
        return SQLValidationError(
            f"SQL contains a forbidden statement: {word} (the warehouse is read-only;"
            " queries may only read data)"
        )
    if word != '_IDENT_' and (word[:1].isalpha() or word[:1] == '_'):
        return SQLValidationError(
            f"SQL contains a forbidden statement: {word} (only read-only queries are"
            " allowed: SELECT, WITH, VALUES, TABLE, EXPLAIN or SHOW)"
        )
    return SQLValidationError(
        "A query must start with SELECT, WITH, VALUES, TABLE, EXPLAIN or SHOW"
    )


def _skip_with_query_options(tokens: list, i: int) -> int:
    """Skip SEARCH ... SET col and CYCLE ... USING col after a WITH query's body."""
    while i < len(tokens) and tokens[i] in ('SEARCH', 'CYCLE'):
        end = 'SET' if tokens[i] == 'SEARCH' else 'USING'
        while i < len(tokens) and tokens[i] != end:
            i += 1
        i += 2  # the end word and the column it names
    return i


def _check_statement(tokens: list) -> None:
    """Refuse anything in one statement's tokens that is not a plain read.

    ``tokens`` are uppercase words, numbers and single punctuation marks of the
    code the lexer kept (strings are ``''``, quoted identifiers ``_IDENT_``).
    """
    i = 0
    while i < len(tokens) and tokens[i] == '(':
        i += 1
    if i == len(tokens):
        return
    first = tokens[i]
    if first in TRANSACTION_CONTROL_STATEMENTS:
        raise SQLValidationError(f"SQL contains a forbidden statement: {first}")
    if first not in READ_ONLY_STATEMENTS:
        raise _forbidden_statement(first)
    # Where a statement starts inside this one: after leading "(", and after
    # EXPLAIN and its options. A WITH list may start at either.
    starts = {i}
    if first == 'EXPLAIN':
        i += 1
        if i < len(tokens) and tokens[i] == '(':
            depth = 0
            while i < len(tokens):
                depth += {'(': 1, ')': -1}.get(tokens[i], 0)
                i += 1
                if depth == 0:
                    break
        else:
            while i < len(tokens) and tokens[i] in EXPLAIN_OPTIONS:
                i += 1
        while i < len(tokens) and tokens[i] == '(':
            i += 1
        target = tokens[i] if i < len(tokens) else ''
        if target not in EXPLAINABLE_STATEMENTS:
            raise _forbidden_statement(target or 'EXPLAIN')
        starts.add(i)

    with_lists = set()  # paren depths with a WITH list still open
    opened = []         # per open "(": True when it opens a WITH query's body
    for k, tok in enumerate(tokens):
        prev = tokens[k - 1] if k else None
        nxt = tokens[k + 1] if k + 1 < len(tokens) else None
        if tok == '(':
            body = prev in CTE_BODY_OPENERS and len(opened) in with_lists
            opened.append(body)
            if body and nxt in DATA_MODIFYING_STATEMENTS:
                raise _forbidden_statement(nxt)
        elif tok == ')':
            if opened and opened.pop():
                after = _skip_with_query_options(tokens, k + 1)
                following = tokens[after] if after < len(tokens) else None
                if following != ',':
                    # The WITH list is over: what follows is its main statement.
                    with_lists.discard(len(opened))
                    if following in DATA_MODIFYING_STATEMENTS:
                        raise _forbidden_statement(following)
        elif tok == 'WITH' and (k in starts or prev == '('):
            with_lists.add(len(opened))
        elif tok == 'INTO':
            # INTO is a reserved word: unquoted, it only appears in SELECT INTO
            # (which creates a table) and in INSERT/MERGE INTO.
            raise SQLValidationError(
                "SQL contains a forbidden clause: INTO (SELECT ... INTO creates a table;"
                " the warehouse is read-only)"
            )
        elif tok == 'FOR' and (
            nxt in ('UPDATE', 'SHARE')
            or tokens[k + 1:k + 4] == ['NO', 'KEY', 'UPDATE']
            or tokens[k + 1:k + 3] == ['KEY', 'SHARE']
        ):
            raise SQLValidationError(
                "Row-locking clauses (FOR UPDATE, FOR SHARE) are not allowed: queries"
                " are read-only and must not lock rows other users are loading"
            )


def is_connection_lost(error: psycopg.OperationalError) -> bool:
    """
    True if the connection is gone, so the same query can succeed on a new one.

    Other OperationalErrors are the server refusing this query: a statement or lock
    timeout, temp_file_limit, a full disk. Running it again repeats the same damage,
    such as queuing behind a TRUNCATE or spilling to disk again.
    """
    # A socket cut without a word from the server has no SQLSTATE.
    state = error.sqlstate
    if state == PROTOCOL_VIOLATION_SQLSTATE:
        # The server answered: this query broke the protocol (for example a $1
        # with no value). The connection is fine and a retry fails the same way.
        return False
    return state is None or state.startswith("08") or state in CONNECTION_LOST_SQLSTATES


def get_connection_url() -> str:
    """Get the warehouse connection URL from environment."""
    url = os.environ.get('WAREHOUSE_COOLIFY_URL')
    if not url:
        raise RuntimeError("WAREHOUSE_COOLIFY_URL environment variable is not set")
    return url


# Where hc_warehouse_mcp_scoped logs in. scripts/provision_warehouse_mcp_scoped_login.py
# writes the second name; either works. Never the full login's URL.
SCOPED_URL_ENV_VARS = ("WAREHOUSE_SCOPED_URL", "WAREHOUSE_MCP_SCOPED_URL")


def get_scoped_connection_url() -> Optional[str]:
    """The scoped login's URL, or None when it is not configured (scoped callers are refused)."""
    for name in SCOPED_URL_ENV_VARS:
        url = (os.environ.get(name) or "").strip()
        if url:
            return url
    return None


def make_readonly_url(url: str) -> str:
    """Enable read-only by default while preserving existing connection settings."""
    settings = conninfo_to_dict(url)
    options = settings.get("options", "")
    settings["options"] = f"{options} -c default_transaction_read_only=on".lstrip()
    return make_conninfo(**settings)


MAX_ATTRIBUTION_NAME_LENGTH = 100
_SAFE_ATTRIBUTION_EXTRA = frozenset(" .'-")


def _format_attribution_comment(firstname: str, lastname: str) -> str:
    """Build a single-line SQL block comment for caller attribution.

    Uses ``/* ... */`` without a newline so PostgreSQL logs the caller comment
    and the SQL statement on the same prefixed log line instead of splitting
    the statement onto an unprefixed ``\\t`` continuation line.

    Applies a strict character allow-list (Unicode letters, ASCII digits,
    space, ``.``, ``'``, ``-``) and caps length so no caller name can contain
    ``/*``, ``*/``, newlines, NUL bytes, or break out of the block comment.
    """
    raw = f"{firstname} {lastname}"
    allowed = "".join(
        ch
        for ch in raw
        if (
            unicodedata.category(ch).startswith("L")
            or ("0" <= ch <= "9")
            or ch in _SAFE_ATTRIBUTION_EXTRA
        )
    )
    cleaned = " ".join(allowed.split())
    while "--" in cleaned:
        cleaned = cleaned.replace("--", "-")
    cleaned = cleaned[:MAX_ATTRIBUTION_NAME_LENGTH].strip()
    # Defense-in-depth: guarantee the comment body can never open/close a block comment
    # or start a SQL line comment.
    assert "/*" not in cleaned and "*/" not in cleaned and "--" not in cleaned
    assert "\n" not in cleaned and "\r" not in cleaned and "\x00" not in cleaned
    return f"/* warehouse-mcp {cleaned} */" if cleaned else "/* warehouse-mcp */"


async def reset_session(conn: psycopg.AsyncConnection) -> None:
    """Pool reset: drop session settings and session advisory locks.

    RESET ALL returns every setting to its connection-start value, which keeps
    default_transaction_read_only=on from the connection options and role.
    """
    await conn.execute("RESET ALL")
    await conn.execute("SELECT pg_catalog.pg_advisory_unlock_all()")


async def reset_scoped_session(conn: psycopg.AsyncConnection) -> None:
    """The scoped pool's reset: as reset_session, and back to the login's own role.

    Queries only ever SET LOCAL ROLE inside a rolled-back transaction, so this is
    a second line: no connection goes back to the pool as a person's role.
    """
    await conn.execute("RESET ROLE")
    await reset_session(conn)


MAX_PG_IDENT_BYTES = 63  # PostgreSQL NAMEDATALEN - 1


def _validate_table_name(table_name: str) -> None:
    """Validate a PostgreSQL table name (allowing spaces such as Frappe's ``tabAPI Request Log``).

    Table names are always passed via SQL parameters (never interpolated), so spaces
    and punctuation are safe. We still reject empty/whitespace-only names, NUL bytes,
    ASCII control characters (including newlines, CR, tabs, DEL), and names exceeding
    PostgreSQL's 63-byte identifier limit.
    """
    if not isinstance(table_name, str) or not table_name.strip():
        raise ValueError(f"Invalid table name: {table_name!r}")
    if len(table_name.encode("utf-8")) > MAX_PG_IDENT_BYTES:
        raise ValueError(f"Invalid table name: {table_name!r}")
    for ch in table_name:
        code = ord(ch)
        if code < 32 or code == 0x7F:
            raise ValueError(f"Invalid table name: {table_name!r}")


# Most rows a catalog search or table listing fetches. The replies show far fewer.
SEARCH_FETCH_LIMIT = 2000
# discovery.strip_layer_prefix as a PostgreSQL regular expression.
STRIP_LAYER_REGEX = "^(" + "|".join(LAYER_PREFIXES) + ")"


# Approximate rows of pg_class row ``c`` in pg_namespace row ``n``, from statistics
# alone (never a scan): pg_class.reltuples, summed over the partitions of a
# partitioned table. A marts_* view (orpheus_engine_dbt/macros/mart_views.sql) is
# SELECT * FROM derived_<domain>.<same name>, so it gets that table's count when its
# _RETURN rule reads that relation and nothing else. Any other view, and a foreign
# table, has no estimate (NULL). -1 means never analyzed. Written with %% for
# psycopg's parameter syntax.
def _reltuples_sql(rel: str) -> str:
    return f"""
        CASE WHEN {rel}.relkind = 'p' THEN (
            SELECT COALESCE(SUM(GREATEST(k.reltuples, 0)), 0)::float8
            FROM pg_catalog.pg_inherits i
            JOIN pg_catalog.pg_class k ON k.oid = i.inhrelid
            WHERE i.inhparent = {rel}.oid
        ) ELSE {rel}.reltuples::float8 END
    """


APPROX_ROWS_SQL = f"""
    CASE
        WHEN c.relkind = 'f' THEN NULL
        WHEN c.relkind = 'v' THEN (
            SELECT {_reltuples_sql('src')}
            FROM pg_catalog.pg_rewrite rw
            JOIN pg_catalog.pg_depend dep
              ON dep.classid = 'pg_catalog.pg_rewrite'::regclass
             AND dep.objid = rw.oid
             AND dep.refclassid = 'pg_catalog.pg_class'::regclass
            JOIN pg_catalog.pg_class src ON src.oid = dep.refobjid
            JOIN pg_catalog.pg_namespace sn ON sn.oid = src.relnamespace
            WHERE rw.ev_class = c.oid
              AND rw.rulename = '_RETURN'
              AND n.nspname LIKE 'marts\\_%%'
              AND sn.nspname = 'derived_' || substr(n.nspname, length('marts_') + 1)
              AND src.relname = c.relname
              AND src.relkind IN ('r', 'p', 'm')
              AND NOT EXISTS (
                  SELECT 1 FROM pg_catalog.pg_depend other
                  WHERE other.classid = 'pg_catalog.pg_rewrite'::regclass
                    AND other.objid = rw.oid
                    AND other.refclassid = 'pg_catalog.pg_class'::regclass
                    AND other.refobjid NOT IN (c.oid, src.oid)
              )
            LIMIT 1
        )
        ELSE {_reltuples_sql('c')}
    END
"""
MAX_SEARCH_CHARS = 200


def _validate_search(search: Any) -> Optional[str]:
    """A trimmed search string, or None for no search. Raises ValueError if not a string."""
    if search is None:
        return None
    if not isinstance(search, str):
        raise ValueError("search must be a string")
    search = search.strip()
    if len(search) > MAX_SEARCH_CHARS:
        raise ValueError(f"search must be at most {MAX_SEARCH_CHARS} characters")
    if any(ord(ch) < 32 or ord(ch) == 0x7F for ch in search):
        raise ValueError("search must not contain control characters")
    return search or None


def like_pattern(text: str, contains: bool = True) -> str:
    """A LIKE pattern matching ``text`` literally: inside a value, or at its start."""
    escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return f"%{escaped}%" if contains else f"{escaped}%"


def _privilege_role() -> Optional[str]:
    """The role whose privileges catalog queries check: the scoped caller's, or None (the login's)."""
    scope = current_scope()
    return scope.role_name if scope is not None else None


def _scoped_orphan(orphan: OrphanSchema) -> OrphanSchema:
    """``orphan`` for a scoped caller: a verdict that names a schema they may not see loses the name."""
    names = [orphan.replacement or "", *orphan.reasons]
    if all(redact_for_caller(text) == text for text in names):
        return orphan
    return OrphanSchema(
        schema_name=orphan.schema_name,
        verdict=VERDICT_NEEDS_REVIEW,
        replacement=None,
        database_ids=orphan.database_ids,
        relation_count=orphan.relation_count,
        reasons=("no sync updates it any more",),
    )


class ColumnListResult(tuple):
    """2-tuple ``(columns, total)`` carrying the table's comment and optional
    Orchard/Airtable table status metadata."""

    orchard_status: Optional[Dict[str, Any]]
    airtable_status: Optional[Dict[str, Any]]
    unfiltered_total: int
    table_comment: Optional[str]

    def __new__(
        cls,
        columns: list[dict],
        total: int,
        *,
        orchard_status: Optional[Dict[str, Any]] = None,
        airtable_status: Optional[Dict[str, Any]] = None,
        unfiltered_total: Optional[int] = None,
        table_comment: Optional[str] = None,
    ) -> "ColumnListResult":
        obj = super().__new__(cls, (columns, total))
        obj.orchard_status = orchard_status
        obj.airtable_status = airtable_status
        obj.unfiltered_total = total if unfiltered_total is None else unfiltered_total
        obj.table_comment = table_comment
        return obj


class Database:
    """PostgreSQL database connection pool with read-only enforcement."""

    def __init__(self):
        self._pool: Optional[AsyncConnectionPool] = None
        self._orphans: Optional[Dict[str, OrphanSchema]] = None
        self._orphans_loaded_at = 0.0
        # hc_warehouse_mcp_scoped: runs scoped callers' SQL as their wh_u_ role.
        self._scoped_pool: Optional[AsyncConnectionPool] = None
        # unconfigured (no URL), checking, ok, refused (the login can read too much) or error.
        self._scoped_status = "unconfigured"
        self._scoped_lock = asyncio.Lock()
        # email -> (monotonic time read, ScopedAccess); and (time read, seconds the
        # newest successful reconcile has left before it is stale).
        self._scopes: Dict[str, tuple[float, ScopedAccess]] = {}
        self._reconcile: Optional[tuple[float, float]] = None

    @property
    def scoped_status(self) -> str:
        """The scoped pool's state, for /health and the startup log (no secrets)."""
        return self._scoped_status

    async def open(self) -> None:
        """Open the connection pool."""
        url = get_connection_url()
        readonly_url = make_readonly_url(url)
        self._pool = AsyncConnectionPool(
            conninfo=readonly_url,
            min_size=1,
            max_size=5,
            open=False,
            # Probe every connection before handing it to a caller. This
            # transparently discards and replaces connections that were
            # silently dropped while idle in the pool -- the root cause of the
            # intermittent "SSL error: unexpected eof while reading" failures.
            check=AsyncConnectionPool.check_connection,
            # Proactively recycle connections so we never lean on a long-lived
            # socket that the network path may sever out from under us.
            max_idle=300.0,
            max_lifetime=1800.0,
            # Undo any session state before the connection serves another
            # caller, whatever the query did.
            reset=reset_session,
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
                "connect_timeout": 10,
                **KEEPALIVE_KWARGS,
            },
        )
        await self._pool.open()
        await self._open_scoped_pool()

    async def _open_scoped_pool(self) -> None:
        """Open the scoped login's pool if it is configured, and check the login.

        Without a URL, scoped callers are refused: their SQL never falls back to
        the full login. A failed check (unreachable now) is retried on the next
        scoped call; a login that can read too much is refused for good.
        """
        url = get_scoped_connection_url()
        if not url:
            self._scoped_status = "unconfigured"
            logger.warning(
                "Scoped warehouse access is not configured (%s is unset); scoped callers "
                "will be refused", SCOPED_URL_ENV_VARS[0],
            )
            return
        self._scoped_pool = AsyncConnectionPool(
            conninfo=make_readonly_url(url),
            min_size=1,
            max_size=5,
            open=False,
            check=AsyncConnectionPool.check_connection,
            max_idle=300.0,
            max_lifetime=1800.0,
            reset=reset_scoped_session,
            kwargs={
                "autocommit": True,
                "row_factory": dict_row,
                "connect_timeout": 10,
                **KEEPALIVE_KWARGS,
            },
        )
        await self._scoped_pool.open()
        self._scoped_status = "checking"
        try:
            await self._check_scoped_login()
        except Exception as e:  # noqa: BLE001 - startup goes on; scoped callers wait
            logger.warning("Scoped warehouse login check failed (%s); will retry", type(e).__name__)

    async def _check_scoped_login(self) -> None:
        """Make sure the scoped login reads nothing as itself; sets scoped_status."""
        async with self._scoped_lock:
            if self._scoped_status in ("ok", "refused") or self._scoped_pool is None:
                return
            try:
                async with self._scoped_pool.connection(timeout=POOL_ACQUIRE_TIMEOUT_SECONDS) as conn:
                    row = await (await conn.execute("""
                        SELECT r.rolname, r.rolinherit, r.rolsuper, r.rolbypassrls,
                               pg_catalog.pg_has_role(r.oid, 'pg_read_all_data', 'MEMBER') AS reads_all
                        FROM pg_catalog.pg_roles r WHERE r.rolname = current_user
                    """)).fetchone()
            except Exception:
                self._scoped_status = "error"
                raise
            problems = [
                problem for problem, bad in (
                    ("it inherits its roles' privileges (it must be NOINHERIT)", row["rolinherit"]),
                    ("it is a superuser", row["rolsuper"]),
                    ("it bypasses row-level security", row["rolbypassrls"]),
                    ("it can read all data", row["reads_all"]),
                ) if bad
            ]
            if problems:
                self._scoped_status = "refused"
                logger.error(
                    "Scoped warehouse login %s refused: %s. Scoped callers will be refused.",
                    row["rolname"], "; ".join(problems),
                )
                return
            self._scoped_status = "ok"
            logger.info("Scoped warehouse pool ready (login %s)", row["rolname"])

    async def close(self) -> None:
        """Close the connection pools."""
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
        if self._scoped_pool is not None:
            await self._scoped_pool.close()
            self._scoped_pool = None

    async def _require_scoped_pool(self) -> AsyncConnectionPool:
        """The checked scoped pool, or ScopedAccessDenied. Never the full login's pool."""
        if self._scoped_pool is None or self._scoped_status == "unconfigured":
            raise ScopedAccessDenied(DENIED_NOT_CONFIGURED)
        if self._scoped_status != "ok":
            try:
                await self._check_scoped_login()
            except Exception:  # noqa: BLE001 - logged by the caller's outcome
                logger.warning("Scoped warehouse login is unreachable", exc_info=True)
        if self._scoped_status != "ok":
            raise ScopedAccessDenied(DENIED_NOT_CONFIGURED)
        return self._scoped_pool

    async def resolve_scope(self, email: str) -> ScopedAccess:
        """The role and schemas a scoped caller with ``email`` reads, or ScopedAccessDenied.

        Refused when the scoped login is not configured, when the newest successful
        warehouse_access reconcile is older than RECONCILE_MAX_AGE_SECONDS, and when
        the person has no row in ops.warehouse_access_person_schemas or no role.
        The schemas are the row's base_orchard_* and base_airtable_* schemas plus
        the shared ones (marts_timeline), each only if it exists and the role has
        USAGE on it. Read with the full login; reused for SCOPE_CACHE_SECONDS.
        """
        await self._require_scoped_pool()
        await self._require_fresh_reconcile()
        key = normalize_email(email)
        now = time.monotonic()
        cached = self._scopes.get(key)
        if cached is not None and now - cached[0] < SCOPE_CACHE_SECONDS:
            return cached[1]
        expected_role = role_name_for(key)
        try:
            rows, _ = await self._run(
                f"""
                SELECT p.role_name, p.allowed_schemas,
                       pg_catalog.to_regrole(p.role_name) IS NOT NULL AS role_exists
                FROM {PERSON_SCHEMAS_TABLE} p
                WHERE p.principal_email = %s
                """,
                (key,), 2,
            )
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            raise ScopedAccessDenied(DENIED_NOT_SET_UP) from None
        if len(rows) != 1 or not rows[0]["role_exists"]:
            raise ScopedAccessDenied(DENIED_NO_ROLE)
        role = rows[0]["role_name"]
        if role != expected_role or not ROLE_RE.match(role):
            logger.error("ops.warehouse_access_person_schemas has an unexpected role for a person")
            raise ScopedAccessDenied(DENIED_NO_ROLE)
        candidates = sorted(
            {s for s in rows[0]["allowed_schemas"] or () if PERSON_SCHEMA_RE.match(s or "")}
            | set(SHARED_SCHEMAS)
        )
        usable, _ = await self._run(
            """
            SELECT n.nspname
            FROM pg_catalog.pg_namespace n
            WHERE n.nspname = ANY(%s::text[])
              AND pg_catalog.has_schema_privilege(%s::name, n.oid, 'USAGE')
            ORDER BY n.nspname
            """,
            (candidates, role), len(candidates) + 1,
        )
        scope = ScopedAccess(role, frozenset(
            row["nspname"] for row in usable if not is_hidden_schema(row["nspname"])
        ))
        self._scopes[key] = (now, scope)
        return scope

    async def resolve_limited_scope(self, scope_name: Optional[str]) -> ScopedAccess:
        """The role and schema a limited caller reads, or ScopedAccessDenied.

        Served only while ``ops.warehouse_limited_scopes`` says the scope is ready
        and the live catalog agrees: the wh_s_ role exists, is a member of no role
        (so never of hc_warehouse_scoped_select or a wh_u_ role), has no power
        attribute, and can use no schema but its own (besides the system ones every
        role uses). Independent of the Orchard and Airtable reconcile. Read with the
        full login; reused for SCOPE_CACHE_SECONDS.
        """
        await self._require_scoped_pool()
        if not scope_name or not LIMITED_SCOPE_RE.match(scope_name):
            raise ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE)
        key = "limited:" + scope_name
        now = time.monotonic()
        cached = self._scopes.get(key)
        if cached is not None and now - cached[0] < SCOPE_CACHE_SECONDS:
            return cached[1]
        role, schema = limited_role_name(scope_name), limited_schema_name(scope_name)
        try:
            rows, _ = await self._run(
                f"""
                SELECT s.role_name, s.schema_name, s.status,
                       r.oid IS NOT NULL AS role_exists,
                       coalesce(r.rolinherit OR r.rolcanlogin OR r.rolsuper OR r.rolcreaterole
                                OR r.rolcreatedb OR r.rolreplication OR r.rolbypassrls, true) AS bad_attrs,
                       EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid)
                           AS member_of_a_role
                FROM {LIMITED_SCOPES_TABLE} s
                LEFT JOIN pg_catalog.pg_roles r ON r.rolname = s.role_name
                WHERE s.scope_name = %s
                """,
                (scope_name,), 2,
            )
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            raise ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE) from None
        if len(rows) != 1 or rows[0]["status"] != "ready" or not rows[0]["role_exists"]:
            raise ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE)
        row = rows[0]
        if row["role_name"] != role or row["schema_name"] != schema:
            logger.error("ops.warehouse_limited_scopes names an unexpected role or schema for a scope")
            raise ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE)
        if row["bad_attrs"] or row["member_of_a_role"]:
            logger.error("A limited scope's role is not isolated (attributes or memberships); refused")
            raise ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE)
        usable, _ = await self._run(
            """
            SELECT n.nspname FROM pg_catalog.pg_namespace n
            WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'public')
              AND n.nspname NOT LIKE 'pg\\_%%'
              AND pg_catalog.has_schema_privilege(%s::name, n.oid, 'USAGE')
            ORDER BY n.nspname
            """,
            (role,), 50,
        )
        if [r["nspname"] for r in usable] != [schema]:
            logger.error("A limited scope's role can use schemas outside its scope; refused")
            raise ScopedAccessDenied(DENIED_LIMITED_UNAVAILABLE)
        scope = ScopedAccess(role, frozenset({schema}), limited_scope=scope_name)
        self._scopes[key] = (now, scope)
        return scope

    async def list_limited_scopes(self) -> list[dict[str, Any]]:
        """Every limited permission scope the warehouse has applied: name, description, status."""
        try:
            rows, _ = await self._run(
                f"SELECT scope_name, description, status FROM {LIMITED_SCOPES_TABLE} ORDER BY scope_name",
                None, 200,
            )
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            return []
        return [dict(r) for r in rows if LIMITED_SCOPE_RE.match(r["scope_name"] or "")]

    async def _require_fresh_reconcile(self) -> None:
        """ScopedAccessDenied unless a reconcile succeeded in the last RECONCILE_MAX_AGE_SECONDS."""
        now = time.monotonic()
        if self._reconcile is None or now - self._reconcile[0] >= SCOPE_CACHE_SECONDS:
            try:
                rows, _ = await self._run(
                    f"""
                    SELECT EXTRACT(EPOCH FROM (now() - max(finished_at)))::float8 AS age_seconds
                    FROM {RUNS_TABLE}
                    WHERE status = 'success' AND finished_at IS NOT NULL
                    """,
                    None, 1,
                )
            except (
                psycopg.errors.UndefinedTable,
                psycopg.errors.InvalidSchemaName,
                psycopg.errors.InsufficientPrivilege,
            ):
                raise ScopedAccessDenied(DENIED_NOT_SET_UP) from None
            age = rows[0]["age_seconds"] if rows else None
            left = -1.0 if age is None else RECONCILE_MAX_AGE_SECONDS - float(age)
            self._reconcile = (now, left)
        read_at, left = self._reconcile
        if left - (now - read_at) <= 0:
            raise ScopedAccessDenied(DENIED_STALE)

    async def check_auth_database_isolation(self) -> None:
        """Require the warehouse connection to use a different database."""
        if self._pool is None:
            raise RuntimeError("Warehouse connection pool is unavailable")
        async with self._pool.connection(timeout=10) as conn:
            row = await (await conn.execute("""
                SELECT pg_catalog.to_regnamespace('mcp_auth') IS NOT NULL AS has_auth_schema
            """)).fetchone()
        if row["has_auth_schema"]:
            raise RuntimeError("Warehouse queries and MCP auth require separate Postgres databases")

    async def execute_query(
        self,
        sql: str,
        max_rows: int = MAX_RESULT_ROWS,
        user_info: tuple[str, str] | None = None
    ) -> QueryRows:
        """
        Execute a read-only SQL query and return results.

        Args:
            sql: The SQL query to execute
            max_rows: Maximum number of rows to return (default MAX_RESULT_ROWS)
            user_info: Optional (firstname, lastname) tuple for SQL attribution

        Returns:
            QueryRows: (rows as list of dicts, column names), with ``truncated``
            set when the query had more than ``max_rows`` rows.

        Under a scope (scoped.use_scope), the query also passes validate_scoped_sql
        and runs on the scoped login as the caller's wh_u_ role.

        Raises:
            SQLValidationError: If SQL contains forbidden statements
            ScopedNotPermitted: A scoped query names a schema outside the scope
            ScopedAccessDenied: A scoped query with no scoped login to run on
        """
        scope = current_scope()
        # Validate user SQL before execution
        validate_sql(sql)
        if scope is not None:
            validate_scoped_sql(sql, scope.schemas)

        # Prefix SQL with single-line user attribution comment so Postgres
        # logs user=, client=, the caller comment, and the SQL on one line.
        if user_info:
            firstname, lastname = user_info
            sql = f"{_format_attribution_comment(firstname, lastname)} {sql}"
            # Re-validate the final SQL text sent to PostgreSQL (defense in depth).
            validate_sql(sql)
            if scope is not None:
                validate_scoped_sql(sql, scope.schemas)

        return await self._run(sql, None, max_rows, scope=scope)

    async def execute_query_with_params(
        self,
        sql: str,
        params: tuple,
        max_rows: int = MAX_RESULT_ROWS
    ) -> QueryRows:
        """
        Execute a parameterized read-only SQL query and return results.

        For the server's own catalog and status queries: always the full login,
        whatever the caller's scope. Filter what it returns for the caller.

        Args:
            sql: The SQL query with %s placeholders
            params: Tuple of parameters to substitute
            max_rows: Maximum number of rows to return (default MAX_RESULT_ROWS)

        Returns:
            QueryRows: (rows as list of dicts, column names), with ``truncated``
        """
        return await self._run(sql, params, max_rows)

    async def explain_plan(
        self,
        sql: str,
        user_info: Optional[tuple[str, str]] = None,
    ) -> Any:
        """PostgreSQL's plan for ``sql`` (EXPLAIN (VERBOSE, FORMAT JSON)), parsed.

        EXPLAIN without ANALYZE plans the query but never runs it. The plan names
        every table the query reads, with views and CTEs expanded, which is how
        the query tool finds the sources to report freshness for. ``sql`` is
        validated as execute_query validates it; queries that are themselves
        EXPLAIN or SHOW have no plan to read, so they return None.
        """
        scope = current_scope()
        validate_sql(sql)
        if scope is not None:
            # Planned as the caller's role. The plan can still name tables a view
            # reads with its owner's rights: freshness.py drops those.
            validate_scoped_sql(sql, scope.schemas)
        if leading_statement_keyword(sql) not in ('SELECT', 'WITH', 'VALUES', 'TABLE'):
            return None
        explain = f"EXPLAIN (VERBOSE, FORMAT JSON) {sql}"
        if user_info:
            firstname, lastname = user_info
            explain = f"{_format_attribution_comment(firstname, lastname)} {explain}"
        validate_sql(explain)
        rows, columns = await self._run(explain, None, 1, scope=scope)
        if not rows or not columns:
            return None
        plan = rows[0][columns[0]]
        return json.loads(plan) if isinstance(plan, str) else plan

    async def _run(
        self,
        sql: str,
        params: Optional[tuple],
        max_rows: int,
        *,
        scope: Optional[ScopedAccess] = None,
    ) -> QueryRows:
        """
        Acquire a pooled connection and run a read-only query, retrying on a
        fresh connection if the one we got turns out to be dead.

        The pool's ``check`` callback already replaces connections that were
        dropped while idle, but a connection can also be severed *mid-query*
        (typically on heavier queries). Since every query here is read-only and
        idempotent, retrying on a new connection is safe and keeps a dropped
        connection from surfacing as a confusing error -- or, worse, being
        misread by an agent as an empty result.

        Everything, retries included, ends by the deadline (QUERY_DEADLINE_SECONDS,
        or sooner under query_deadline()). The statement and lock timeouts are set
        for this transaction only, so PostgreSQL cancels a slow query itself
        (QueryCanceled, LockNotAvailable); QueryTimeout is raised if there is no
        time left to start, or the server never answers.

        With ``scope``, the query runs on the scoped login's pool as
        ``scope.role_name`` (ScopedAccessDenied if that pool is not usable), never
        on the full login's.
        """
        pool = self._pool if scope is None else await self._require_scoped_pool()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + QUERY_DEADLINE_SECONDS
        outer = _query_deadline.get()
        if outer is not None:
            deadline = min(deadline, outer)
        for attempt in range(1, MAX_QUERY_ATTEMPTS + 1):
            remaining = deadline - loop.time()
            if remaining < MIN_ATTEMPT_SECONDS:
                raise QueryTimeout(
                    f"the query's {QUERY_DEADLINE_SECONDS:g}-second time budget ran out"
                    " before it could run"
                )
            try:
                async with asyncio.timeout(remaining + CLIENT_TIMEOUT_GRACE_SECONDS):
                    return await self._run_once(
                        sql, params, max_rows, deadline=deadline, loop=loop,
                        pool=pool, scope=scope,
                    )
            except TimeoutError as e:
                if isinstance(e, QueryTimeout):
                    raise
                raise QueryTimeout(
                    "the warehouse did not answer within the query's time budget"
                ) from None
            except PoolTimeout:
                # The pool itself couldn't hand us a connection (warehouse is
                # connection-saturated). Retrying just stacks more timeouts, so
                # surface it immediately rather than hanging the request.
                raise
            except psycopg.OperationalError as e:
                if not is_connection_lost(e) or attempt >= MAX_QUERY_ATTEMPTS:
                    raise
                logger.warning(
                    "Connection error on query attempt %d/%d, retrying: %s",
                    attempt, MAX_QUERY_ATTEMPTS, e,
                )
                await asyncio.sleep(RETRY_BACKOFF_SECONDS)

        # Unreachable: the loop either returns or raises.
        raise RuntimeError("query retry loop exited without a result")

    async def _run_once(
        self,
        sql: str,
        params: Optional[tuple],
        max_rows: int,
        *,
        deadline: float,
        loop: asyncio.AbstractEventLoop,
        pool: Optional[AsyncConnectionPool] = None,
        scope: Optional[ScopedAccess] = None,
    ) -> QueryRows:
        """One attempt of _run on one pooled connection."""
        pool = pool or self._pool
        acquire = min(POOL_ACQUIRE_TIMEOUT_SECONDS, max(deadline - loop.time(), 0.1))
        async with pool.connection(timeout=acquire) as conn:
            # READ ONLY, and always rolled back: anything the query
            # changes in the session (SET, set_config) is undone.
            async with conn.transaction(force_rollback=True):
                await conn.execute("SET TRANSACTION READ ONLY")
                if scope is not None:
                    # The caller's own role for this transaction only; the
                    # scoped login reads nothing as itself (NOINHERIT).
                    await conn.execute(
                        pgsql.SQL("SET LOCAL ROLE {}").format(pgsql.Identifier(scope.role_name))
                    )
                    who = await (await conn.execute("SELECT current_user AS who")).fetchone()
                    if who is None or who["who"] != scope.role_name:
                        raise RuntimeError("a scoped query did not run as the caller's role")
                # This transaction's limits: what is left of the deadline,
                # capped, so PostgreSQL cancels the query before the deadline.
                remaining = deadline - loop.time()
                if remaining < MIN_ATTEMPT_SECONDS / 2:
                    raise QueryTimeout(
                        "the query's time budget ran out while waiting for a connection"
                    )
                statement_ms = max(int(min(STATEMENT_TIMEOUT_SECONDS, remaining) * 1000), 1)
                lock_ms = min(int(LOCK_TIMEOUT_SECONDS * 1000), statement_ms)
                await conn.execute(
                    "SELECT pg_catalog.set_config('statement_timeout', %s, true),"
                    " pg_catalog.set_config('lock_timeout', %s, true)",
                    (f"{statement_ms}ms", f"{lock_ms}ms"),
                )
                async with conn.cursor() as cur:
                    # Pipeline mode sends the query with the extended
                    # protocol, where PostgreSQL itself refuses more
                    # than one statement, so nothing can follow a
                    # COMMIT that slips past validate_sql.
                    async with conn.pipeline() as pipeline:
                        await cur.execute(sql, params)
                        await pipeline.sync()

                    if cur.description is None:
                        return QueryRows([], [])

                    columns = [desc[0] for desc in cur.description]
                    # One extra row tells "exactly max_rows" from "more".
                    rows = await cur.fetchmany(max_rows + 1)
                    truncated = len(rows) > max_rows
                    return QueryRows(
                        [dict(row) for row in rows[:max_rows]], columns, truncated
                    )

    async def _fetch_unmaterialized_orchard_schemas(
        self,
        materialized_schemas: set[str],
    ) -> List[SchemaEntry]:
        """``base_orchard_*`` targets in ``ops.orchard_sync_table_status`` with no schema yet.

        Each entry carries its table count per sync_status. An empty list if the
        status table is missing or unreadable.
        """
        status_sql = """
            SELECT target_schema, sync_status, COUNT(*) AS cnt
            FROM ops.orchard_sync_table_status
            WHERE target_schema LIKE 'base_orchard_%'
            GROUP BY target_schema, sync_status
            ORDER BY target_schema, sync_status
        """
        try:
            rows, _ = await self._run(status_sql, None, MAX_RESULT_ROWS)
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            return []

        counts_by_schema: dict[str, dict[str, int]] = {}
        for row in rows:
            schema = row["target_schema"]
            if schema in materialized_schemas or not is_visible_schema(schema):
                continue
            counts_by_schema.setdefault(schema, {})[row["sync_status"]] = int(row["cnt"])
        return [
            SchemaEntry(name=schema, unmaterialized=counts_by_schema[schema])
            for schema in sorted(counts_by_schema)
        ]

    @staticmethod
    def _unmaterialized_label(entry: SchemaEntry) -> str:
        """The name list_schemas() gives an unmaterialized schema: its status counts in brackets."""
        ordered_statuses = (
            "syncing",
            "drift_paused",
            "pending_initial_review",
            "excluded",
            "error",
        )
        counts = entry.unmaterialized or {}
        parts = [f"{st}={counts[st]}" for st in ordered_statuses if st in counts]
        for st in sorted(counts):
            if st not in ordered_statuses:
                parts.append(f"{st}={counts[st]}")
        return f"{entry.name} (unmaterialized; {', '.join(parts)})"

    async def orphan_orchard_schemas(self) -> Dict[str, OrphanSchema]:
        """Orphaned Orchard copies by schema name, superseded or needing review (superseded.py).

        Cached for ORPHAN_CACHE_SECONDS. Empty if the Orchard sync's tables are
        missing or unreadable, or the check fails: then every schema is listed as before.
        A scoped caller gets only the copies they may see, and a verdict that names
        a schema they may not see comes back without that name.
        """
        orphans = await self._all_orphan_orchard_schemas()
        if current_scope() is None:
            return orphans
        return {
            name: _scoped_orphan(orphan)
            for name, orphan in orphans.items() if is_visible_schema(name)
        }

    async def _all_orphan_orchard_schemas(self) -> Dict[str, OrphanSchema]:
        now = time.monotonic()
        if self._orphans is not None and now - self._orphans_loaded_at < ORPHAN_CACHE_SECONDS:
            return self._orphans
        orphans: Dict[str, OrphanSchema] = {}
        try:
            rows, _ = await self.execute_query_with_params(
                SUPERSEDED_SCHEMAS_SQL,
                {"holds_data": list(REPLACEMENT_HOLDS_DATA_STATUSES)},
            )
            declared = {name for name in CATALOG_SCHEMAS if name.startswith("base_orchard_")}
            for row in rows:
                evidence = OrphanEvidence.from_row([
                    row["schema_name"], row["database_ids"], row["replacement_schemas"],
                    row["replacement_exists"], row["replacement_last_synced_at"],
                    row["relation_count"], row["non_table_count"],
                    row["tables_missing_in_replacement"], row["tables_without_data_in_replacement"],
                    row["columns_only_in_old"], row["outside_dependents"], row["extra_grants"],
                ])
                verdict = classify_orphan(evidence, declared=declared)
                if verdict is not None:
                    orphans[verdict.schema_name] = verdict
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            orphans = {}
        except Exception:  # noqa: BLE001 - discovery must keep working without the labels
            logger.warning("Could not classify orphaned Orchard schemas", exc_info=True)
            return self._orphans or {}
        self._orphans, self._orphans_loaded_at = orphans, now
        return orphans

    async def list_schema_entries(self) -> List[SchemaEntry]:
        """Every visible schema with its comment, plus unmaterialized Orchard targets.

        Hidden internal schemas are left out. The comment comes from pg_description
        (COMMENT ON SCHEMA), which warehouse_catalog.json and the syncs write.
        Orphaned Orchard copies carry their verdict (``SchemaEntry.orphan``).
        """
        sql = """
            SELECT s.schema_name,
                   pg_catalog.obj_description(n.oid, 'pg_namespace') AS description
            FROM information_schema.schemata s
            JOIN pg_catalog.pg_namespace n ON n.nspname = s.schema_name
            WHERE s.schema_name NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
              AND s.schema_name NOT LIKE 'pg_temp_%'
              AND s.schema_name NOT LIKE 'pg_toast_temp_%'
            ORDER BY s.schema_name
        """
        rows, _ = await self._run(sql, None, MAX_RESULT_ROWS)
        orphans = await self.orphan_orchard_schemas()
        materialized = [
            SchemaEntry(
                name=row["schema_name"],
                description=row["description"],
                orphan=orphans.get(row["schema_name"]),
            )
            for row in rows
            if is_visible_schema(row["schema_name"])
        ]
        unmaterialized = await self._fetch_unmaterialized_orchard_schemas(
            {entry.name for entry in materialized}
        )
        if not unmaterialized:
            return materialized
        return sorted(materialized + unmaterialized, key=lambda entry: entry.name)

    async def list_schemas(
        self,
        prefix: Optional[str] = None,
        search: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[str]:
        """List non-system schemas (plus unmaterialized Orchard targets), except hidden internal ones, with optional filtering.

        Names only, sorted, unmaterialized ones labelled with their status counts.
        ``prefix`` keeps names starting with it and ``search`` keeps names containing
        it (both case-insensitive; empty strings do not filter). ``limit`` caps the
        result after filtering. The list_schemas tool uses list_schema_entries,
        which also has the comments it ranks by.
        """
        if prefix is not None and not isinstance(prefix, str):
            raise ValueError("prefix must be a string")
        if search is not None and not isinstance(search, str):
            raise ValueError("search must be a string")
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise ValueError("limit must be a non-negative integer")
        entries = await self.list_schema_entries()
        schemas = [
            self._unmaterialized_label(entry) if entry.unmaterialized is not None else entry.name
            for entry in entries
        ]
        return filter_schemas(sorted(schemas), prefix=prefix, search=search, limit=limit)

    async def _fetch_orchard_table_status(
        self,
        schema_name: str,
        table_name: str,
    ) -> Optional[Dict[str, Any]]:
        """Query ``ops.orchard_sync_table_status`` for one table, degrading cleanly if absent."""
        if not is_visible_schema(schema_name):
            return None
        status_sql = """
            SELECT source_schema,
                   table_name,
                   warehouse_table_name,
                   sync_status,
                   status_reason,
                   drift_detected_at,
                   last_synced_at,
                   excluded_columns,
                   redacted_columns
            FROM ops.orchard_sync_table_status
            WHERE target_schema = %s
              AND warehouse_table_name = %s
            ORDER BY source_schema, table_name
            LIMIT 1
        """
        try:
            rows, _ = await self.execute_query_with_params(
                status_sql,
                (schema_name, table_name),
            )
            return rows[0] if rows else None
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            return None

    async def _fetch_orchard_table_statuses(self, schema_name: str) -> list[dict[str, Any]]:
        """Query ``ops.orchard_sync_table_status`` for ``schema_name``, degrading cleanly if absent."""
        if not is_visible_schema(schema_name):
            return []
        status_sql = """
            SELECT source_schema,
                   table_name,
                   warehouse_table_name,
                   sync_status,
                   status_reason,
                   drift_detected_at,
                   last_synced_at,
                   excluded_columns,
                   redacted_columns
            FROM ops.orchard_sync_table_status
            WHERE target_schema = %s
            ORDER BY source_schema, table_name
        """
        try:
            rows, _ = await self.execute_query_with_params(status_sql, (schema_name,))
            return rows
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            return []

    @staticmethod
    def _format_orchard_status_lines(status_row: dict[str, Any]) -> str:
        """Render Orchard sync status metadata for a materialized table."""
        parts = [f"Orchard sync status: {status_row['sync_status']}"]
        if status_row.get("last_synced_at") is not None:
            parts.append(f"last_synced_at={status_row['last_synced_at']}")
        if status_row.get("drift_detected_at") is not None:
            parts.append(f"drift_detected_at={status_row['drift_detected_at']}")
        lines = ["; ".join(parts)]
        if status_row.get("status_reason"):
            lines.append(f"Status reason: {status_row['status_reason']}")
        excluded = status_row.get("excluded_columns") or []
        if excluded:
            lines.append(f"Excluded columns: {', '.join(excluded)}")
        redacted = status_row.get("redacted_columns") or []
        if redacted:
            lines.append(f"Redacted columns: {', '.join(redacted)}")
        return "\n".join(lines) + "\n"

    async def _fetch_airtable_table_status(
        self,
        schema_name: str,
        table_name: str,
    ) -> Optional[Dict[str, Any]]:
        """Query ``ops.airtable_sync_table_status`` joined with ``ops.airtable_sync_state``, degrading cleanly."""
        if not is_visible_schema(schema_name):
            return None
        status_sql = """
            SELECT s.base_id,
                   s.table_id,
                   s.base_name,
                   s.table_name,
                   st.target_table,
                   s.sync_status,
                   s.status_reason,
                   s.drift_detected_at,
                   COALESCE(st.last_synced_at, s.last_synced_at) AS last_synced_at,
                   s.excluded_fields,
                   s.redacted_fields
            FROM ops.airtable_sync_table_status s
            JOIN ops.airtable_sync_state st
              ON st.base_id = s.base_id AND st.table_id = s.table_id
            WHERE st.target_schema = %s
              AND st.target_table = %s
            ORDER BY s.base_id, s.table_id
            LIMIT 1
        """
        try:
            rows, _ = await self.execute_query_with_params(status_sql, (schema_name, table_name))
            return rows[0] if rows else None
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            return None

    async def _fetch_airtable_table_statuses(self, schema_name: str) -> list[dict[str, Any]]:
        """Query ``ops.airtable_sync_table_status`` for ``schema_name``, degrading cleanly if absent."""
        if not is_visible_schema(schema_name):
            return []
        status_sql = """
            SELECT s.base_id,
                   s.table_id,
                   s.base_name,
                   s.table_name,
                   st.target_table,
                   s.sync_status,
                   s.status_reason,
                   s.drift_detected_at,
                   COALESCE(st.last_synced_at, s.last_synced_at) AS last_synced_at,
                   s.excluded_fields,
                   s.redacted_fields
            FROM ops.airtable_sync_table_status s
            JOIN ops.airtable_sync_state st
              ON st.base_id = s.base_id AND st.table_id = s.table_id
            WHERE st.target_schema = %s
            ORDER BY st.target_table, s.table_id
        """
        try:
            rows, _ = await self.execute_query_with_params(status_sql, (schema_name,))
            return rows
        except (
            psycopg.errors.UndefinedTable,
            psycopg.errors.InvalidSchemaName,
            psycopg.errors.InsufficientPrivilege,
        ):
            return []

    @staticmethod
    def _format_airtable_status_lines(status_row: dict[str, Any]) -> str:
        """Render Airtable sync status metadata for a materialized table."""
        parts = [f"Airtable sync status: {status_row['sync_status']}"]
        if status_row.get("last_synced_at") is not None:
            parts.append(f"last_synced_at={status_row['last_synced_at']}")
        if status_row.get("drift_detected_at") is not None:
            parts.append(f"drift_detected_at={status_row['drift_detected_at']}")
        lines = ["; ".join(parts)]
        if status_row.get("status_reason"):
            lines.append(f"Status reason: {status_row['status_reason']}")
        excluded = status_row.get("excluded_fields") or []
        if excluded:
            lines.append(f"Excluded fields: {', '.join(excluded)}")
        redacted = status_row.get("redacted_fields") or []
        if redacted:
            lines.append(f"Redacted fields: {', '.join(redacted)}")
        return "\n".join(lines) + "\n"

    async def describe_schema(
        self,
        schema_name: str,
        max_columns: int = 1000,
        max_value_length: int = 80,
        max_output_bytes: int = 50000,
        sample_rows: int = 3
    ) -> str:
        """
        Get schema description with tables, columns, and sample data.

        Generates output directly in Python with truncation at SQL level
        to avoid transferring large amounts of data from the database.

        Args:
            schema_name: Name of the schema to describe
            max_columns: Maximum columns to show per table (default 30)
            max_value_length: Maximum length for sample values (default 80)
            max_output_bytes: Stop adding tables when output exceeds this (default 50KB)
            sample_rows: Number of sample rows per table (default 3)

        Returns:
            Markdown description of the schema with tables, columns, and sample data
        """
        # Validate schema name format
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', schema_name):
            raise ValueError(f"Invalid schema name: {schema_name}")
        if not is_visible_schema(schema_name):
            return f"Schema '{schema_name}' not found or has no tables."

        # Get all tables and views in schema, with their comments. Views are
        # listed too: some (marts_ops.mirror_freshness) are the main
        # way to read a schema, and their comments say how to read them.
        tables_sql = """
            SELECT t.table_name,
                   t.table_type,
                   c.oid AS table_oid,
                   pg_catalog.obj_description(c.oid, 'pg_class') AS table_comment
            FROM information_schema.tables t
            JOIN pg_catalog.pg_namespace n ON n.nspname = t.table_schema
            JOIN pg_catalog.pg_class c
              ON c.relnamespace = n.oid AND c.relname = t.table_name
            WHERE t.table_schema = %s AND t.table_type IN ('BASE TABLE', 'VIEW')
              AND pg_catalog.has_table_privilege(COALESCE(%s::name, current_user), c.oid, 'SELECT')
            ORDER BY t.table_name
        """
        tables, _ = await self.execute_query_with_params(
            tables_sql, (schema_name, _privilege_role())
        )
        orchard_statuses = await self._fetch_orchard_table_statuses(schema_name)
        status_by_wh_table = {
            row["warehouse_table_name"]: row for row in orchard_statuses
        }
        airtable_statuses = await self._fetch_airtable_table_statuses(schema_name)
        airtable_by_wh_table = {
            row["target_table"]: row for row in airtable_statuses if row.get("target_table")
        }

        if not tables and not orchard_statuses and not airtable_statuses:
            return f"Schema '{schema_name}' not found or has no tables."

        output_parts = [f"# Schema: {schema_name}\n"]
        current_size = len(output_parts[0])
        budget_exceeded = False
        materialized_names = {t["table_name"] for t in tables}

        for table_row in tables:
            table_name = table_row['table_name']
            is_internal = table_name.startswith('_dlt_')

            # Get columns for this table
            # ordinal_position is the column's attnum, so it finds its comment.
            columns_sql = """
                SELECT column_name,
                       data_type,
                       pg_catalog.col_description(%s::oid, ordinal_position::int) AS column_comment
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
            """
            all_columns, _ = await self.execute_query_with_params(
                columns_sql, (table_row['table_oid'], schema_name, table_name)
            )

            total_columns = len(all_columns)
            columns = all_columns[:max_columns]

            # Build table header
            table_block = f"\n## {schema_name}.{table_name}"
            if table_row['table_type'] == 'VIEW':
                table_block += " (view)"
            table_block += "\n"
            if table_row['table_comment']:
                table_block += f"{table_row['table_comment']}\n"
            if table_name in status_by_wh_table:
                table_block += self._format_orchard_status_lines(status_by_wh_table[table_name])
            if table_name in airtable_by_wh_table:
                table_block += self._format_airtable_status_lines(airtable_by_wh_table[table_name])
            table_block += f"Columns ({total_columns} total)"
            if total_columns > max_columns:
                table_block += f" - showing first {max_columns}"
            table_block += ":\n"

            # Column list: comma-separated, or one per line with its comment
            # when any column has one.
            if any(c['column_comment'] for c in columns):
                table_block += "".join(
                    f"- {c['column_name']}: {c['column_comment']}\n"
                    if c['column_comment'] else f"- {c['column_name']}\n"
                    for c in columns
                )
                if total_columns > max_columns:
                    table_block += f"... (+{total_columns - max_columns} more)\n"
            else:
                col_names = [c['column_name'] for c in columns]
                table_block += ", ".join(col_names)
                if total_columns > max_columns:
                    table_block += f", ... (+{total_columns - max_columns} more)"
                table_block += "\n"

            # Sample data (skip for internal _dlt_* tables or if budget exceeded)
            if budget_exceeded:
                table_block += "(output budget exceeded, samples omitted)\n"
            elif is_internal:
                table_block += "(internal table, samples omitted)\n"
            elif columns:
                # Build SELECT with LEFT() truncation for each column
                select_parts = []
                for col in columns:
                    col_name = col['column_name']
                    # Use format() for the identifier, parameterized queries don't work for identifiers
                    select_parts.append(
                        f"LEFT({self._quote_ident(col_name)}::text, {max_value_length}) AS {self._quote_ident(col_name)}"
                    )

                select_clause = ", ".join(select_parts)
                # Table name needs quoting too
                sample_sql = f"SELECT {select_clause} FROM {self._quote_ident(schema_name)}.{self._quote_ident(table_name)} LIMIT {sample_rows}"

                try:
                    sample_rows_data, _ = await self.execute_query(sample_sql)
                    if sample_rows_data:
                        table_block += f"\nSample data ({len(sample_rows_data)} rows):\n"
                        for row in sample_rows_data:
                            # Format as comma-separated values (empty string for NULL)
                            values = []
                            for c in columns:
                                val = row.get(c['column_name'])
                                values.append('' if val is None else str(val))
                            table_block += ", ".join(values) + "\n"
                    else:
                        table_block += "(no rows)\n"
                except Exception as e:
                    table_block += f"(error reading samples: {redact_for_caller(str(e)[:50])})\n"

            # Check if adding this table would exceed budget
            block_size = len(table_block.encode('utf-8'))
            if current_size + block_size > max_output_bytes:
                remaining_tables = len(tables) - len(output_parts) + 1
                output_parts.append(f"\n... and {remaining_tables} more tables/views (output limit reached)\n")
                budget_exceeded = True
                break

            output_parts.append(table_block)
            current_size += block_size

        unmaterialized = [
            row for row in orchard_statuses if row["warehouse_table_name"] not in materialized_names
        ]
        if unmaterialized and not budget_exceeded:
            lines = ["\n## Unmaterialized Orchard Source Tables\n"]
            for row in unmaterialized:
                src_label = f"{row['source_schema']}.{row['table_name']}"
                line = f"- {src_label} (status: {row['sync_status']})"
                if row.get("status_reason"):
                    line += f" — {row['status_reason']}"
                if row.get("drift_detected_at") is not None:
                    line += f" [drift_detected_at={row['drift_detected_at']}]"
                lines.append(line + "\n")
            block = "".join(lines)
            if current_size + len(block.encode("utf-8")) <= max_output_bytes:
                output_parts.append(block)

        return "".join(output_parts)

    def _quote_ident(self, identifier: str) -> str:
        """Quote a PostgreSQL identifier (table/column name)."""
        # Double any existing double quotes and wrap in double quotes
        return '"' + identifier.replace('"', '""') + '"'

    async def list_columns(
        self,
        schema_name: str,
        table_name: str,
        offset: int = 0,
        limit: int = 100,
        search: Optional[str] = None,
    ) -> tuple[list[dict], int]:
        """
        List columns for a specific table with pagination, optionally filtered.

        Args:
            schema_name: Name of the schema
            table_name: Name of the table
            offset: Starting column index (among the matching columns)
            limit: Maximum columns to return
            search: Optional case-insensitive substring of the column name or comment

        Returns:
            ColumnListResult ``(columns, total)``: total counts the matching columns;
            ``unfiltered_total`` counts every column of the table.
        """
        # Validate names to prevent SQL injection (values are also always passed as SQL params)
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', schema_name):
            raise ValueError(f"Invalid schema name: {schema_name}")
        _validate_table_name(table_name)
        search = _validate_search(search)
        if not is_visible_schema(schema_name):
            return ColumnListResult([], 0)
        if current_scope() is not None:
            readable, _ = await self.execute_query_with_params(
                """
                SELECT 1 AS readable FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = %s AND c.relname = %s
                  AND pg_catalog.has_table_privilege(%s::name, c.oid, 'SELECT')
                """,
                (schema_name, table_name, _privilege_role()),
            )
            if not readable:
                return ColumnListResult([], 0)
        pattern = like_pattern(search) if search else None

        # The comment is found by the table's oid and the column's attnum (ordinal_position).
        matches = """
            (%(pattern)s::text IS NULL
             OR column_name ILIKE %(pattern)s
             OR pg_catalog.col_description(
                    pg_catalog.to_regclass(
                        pg_catalog.quote_ident(%(schema)s) || '.' || pg_catalog.quote_ident(%(table)s)
                    ),
                    ordinal_position::int
                ) ILIKE %(pattern)s)
        """
        params = {
            "schema": schema_name, "table": table_name, "pattern": pattern,
            "limit": limit, "offset": offset,
        }
        count_sql = f"""
            SELECT COUNT(*) AS unfiltered_total,
                   COUNT(*) FILTER (WHERE {matches}) AS total
            FROM information_schema.columns
            WHERE table_schema = %(schema)s AND table_name = %(table)s
        """
        count_rows, _ = await self.execute_query_with_params(count_sql, params)
        total = count_rows[0]['total'] if count_rows else 0
        unfiltered_total = count_rows[0]['unfiltered_total'] if count_rows else 0

        # Get columns with pagination
        columns_sql = f"""
            SELECT
                column_name,
                data_type,
                is_nullable,
                column_default,
                character_maximum_length,
                pg_catalog.col_description(
                    pg_catalog.to_regclass(
                        pg_catalog.quote_ident(%(schema)s) || '.' || pg_catalog.quote_ident(%(table)s)
                    ),
                    ordinal_position::int
                ) AS column_comment
            FROM information_schema.columns
            WHERE table_schema = %(schema)s AND table_name = %(table)s
              AND {matches}
            ORDER BY ordinal_position
            LIMIT %(limit)s OFFSET %(offset)s
        """
        columns, _ = await self.execute_query_with_params(columns_sql, params)

        table_comment = None
        if unfiltered_total:
            comment_rows, _ = await self.execute_query_with_params(
                """
                SELECT pg_catalog.obj_description(c.oid, 'pg_class') AS table_comment
                FROM pg_catalog.pg_class c
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = %s AND c.relname = %s
                """,
                (schema_name, table_name),
            )
            table_comment = comment_rows[0]["table_comment"] if comment_rows else None

        orchard_status = await self._fetch_orchard_table_status(schema_name, table_name)
        airtable_status = await self._fetch_airtable_table_status(schema_name, table_name)
        return ColumnListResult(
            columns,
            total,
            orchard_status=orchard_status,
            airtable_status=airtable_status,
            unfiltered_total=unfiltered_total,
            table_comment=table_comment,
        )

    async def list_tables(self, schema_name: str) -> Optional[List[Dict[str, Any]]]:
        """Tables, views and materialized views in one schema, from pg_catalog alone.

        One row each: table_name, kind (pg_class.relkind), approx_rows
        (pg_class.reltuples, summed over partitions; a marts_* view gets its derived_*
        table's; -1 if never analyzed, None for any other view or a foreign table;
        APPROX_ROWS_SQL), column_count and description (the table comment). Partitions are
        folded into their parent. Only relations the login may SELECT are listed.
        None if the schema does not exist or is hidden.
        """
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', schema_name):
            raise ValueError(f"Invalid schema name: {schema_name}")
        if not is_visible_schema(schema_name):
            return None
        role = _privilege_role()
        sql = f"""
            SELECT c.relname AS table_name,
                   c.relkind::text AS kind,
                   {APPROX_ROWS_SQL} AS approx_rows,
                   (SELECT COUNT(*) FROM pg_catalog.pg_attribute a
                    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped) AS column_count,
                   pg_catalog.obj_description(c.oid, 'pg_class') AS description
            FROM pg_catalog.pg_namespace n
            JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid
            WHERE n.nspname = %s
              AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
              AND NOT c.relispartition
              AND pg_catalog.has_table_privilege(COALESCE(%s::name, current_user), c.oid, 'SELECT')
            ORDER BY c.relname
        """
        exists_sql = """
            SELECT 1 AS present FROM pg_catalog.pg_namespace
            WHERE nspname = %s
              AND pg_catalog.has_schema_privilege(COALESCE(%s::name, current_user), oid, 'USAGE')
        """
        present, _ = await self.execute_query_with_params(exists_sql, (schema_name, role))
        if not present:
            return None
        rows, _ = await self.execute_query_with_params(sql, (schema_name, role), max_rows=SEARCH_FETCH_LIMIT)
        return rows

    async def search_catalog(
        self,
        search: str,
        schema_name: Optional[str] = None,
        prefix: Optional[str] = None,
        include_dlt: bool = False,
        fetch_limit: int = SEARCH_FETCH_LIMIT,
        skip_schemas: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Find tables and columns by name or comment across every visible schema.

        Case-insensitive. A row matches (its ``quality``, discovery.MATCH_*) when its
        name is the search, has a word starting with it or contains it, spaces read
        as underscores ('approved projects' finds approved_projects); for a search
        with spaces, when its name contains each word in any order or case
        (ApprovedProject); or, for a search with no underscore, when a word of its
        comment (the table's for a table, the column's for a column) starts with
        each word ('coding hours'). Words are stemmed and stopwords dropped
        (discovery.search_terms). Returns
        ``{"tables": rows, "table_total": n, "columns": rows, "column_total": n}``;
        each row carries its ``description`` (the comment). Rows come roughly best
        first (name matches before description matches, then marts, then curated
        base schemas, then the per-base syncs, exact names first); at most
        ``fetch_limit`` of each are fetched, the totals count every match. Hidden
        schemas are never searched; dlt bookkeeping tables (_dlt_*) and columns
        (_dlt_id, ...) only with ``include_dlt``; ``skip_schemas`` (superseded Orchard copies) are left out.
        """
        search = _validate_search(search)
        if not search:
            raise ValueError("search must be a non-empty string")
        if schema_name is not None:
            if not isinstance(schema_name, str) or not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', schema_name):
                raise ValueError(f"Invalid schema name: {schema_name}")
        if prefix is not None and not isinstance(prefix, str):
            raise ValueError("prefix must be a string")
        if not isinstance(include_dlt, bool):
            raise ValueError("include_dlt must be true or false")
        if schema_name is not None and not is_visible_schema(schema_name):
            return {"tables": [], "table_total": 0, "columns": [], "column_total": 0}
        scope = current_scope()

        terms = search_terms(search)
        params = {
            "excluded": sorted(
                HIDDEN_SCHEMAS | {"pg_catalog", "information_schema", "pg_toast"} | set(skip_schemas or ())
            ),
            "schema": schema_name,
            "prefix": like_pattern(prefix, contains=False) if prefix else None,
            "pattern": like_pattern(terms.name),
            "exact": terms.name,
            "word": like_pattern(terms.name, contains=False),
            "word_inside": "%\\_" + like_pattern(terms.name, contains=False),
            # Each word as a LIKE pattern (names) and a word-start regex (comments); an
            # empty array (a search of only '-', or an identifier for comments) turns
            # that matching off, since ILIKE ALL or ~* ALL of nothing is true.
            "words": [like_pattern(word) for word in terms.words],
            "description_words": (
                [word_start_regex(word) for word in terms.words] if terms.describe else []
            ),
            "phrase": terms.phrase,
            "description_quality": MATCH_DESCRIPTION,
            "include_dlt": include_dlt,
            "dlt_columns": sorted(DLT_COLUMNS),
            "catalog_schemas": sorted(CATALOG_SCHEMAS),
            "fetch_limit": fetch_limit,
            # A scoped caller searches only their schemas, with their role's privileges.
            "allowed": sorted(scope.schemas) if scope is not None else None,
            "role": _privilege_role(),
        }
        scope = """
            c.relkind IN ('r', 'p', 'v', 'm', 'f')
            AND NOT c.relispartition
            AND n.nspname <> ALL(%(excluded)s)
            AND n.nspname NOT LIKE 'pg\\_temp\\_%%'
            AND n.nspname NOT LIKE 'pg\\_toast\\_temp\\_%%'
            AND (%(schema)s::text IS NULL OR n.nspname = %(schema)s)
            AND (%(prefix)s::text IS NULL OR n.nspname ILIKE %(prefix)s)
            AND (%(include_dlt)s OR c.relname NOT LIKE '\\_dlt\\_%%')
            AND (%(allowed)s::text[] IS NULL OR n.nspname = ANY(%(allowed)s::text[]))
            AND pg_catalog.has_schema_privilege(COALESCE(%(role)s::name, current_user), n.oid, 'USAGE')
            AND pg_catalog.has_table_privilege(COALESCE(%(role)s::name, current_user), c.oid, 'SELECT')
        """
        # Coarse rank in SQL so the fetched rows are the best ones; server.py refines it.
        schema_tier = """
            CASE
                WHEN n.nspname LIKE 'marts\\_%%' THEN 0
                WHEN n.nspname LIKE 'derived\\_%%' THEN 1
                WHEN n.nspname LIKE 'base\\_airtable\\_%%' OR n.nspname LIKE 'base\\_orchard\\_%%' THEN
                    CASE
                        WHEN n.nspname = ANY(%(catalog_schemas)s) THEN 2
                        WHEN d.description IS NULL
                          OR d.description LIKE '%%), synced by airtable\\_sync.%%'
                          OR d.description LIKE '%%, managed by orchard\\_sync (%%'
                        THEN 3 ELSE 2
                    END
                WHEN n.nspname LIKE 'base\\_%%' THEN 2
                ELSE 3
            END
        """
        schema_description = """
            LEFT JOIN LATERAL (
                SELECT pg_catalog.obj_description(n.oid, 'pg_namespace') AS description
            ) d ON true
        """

        has_words = "cardinality(%(words)s::text[]) > 0"
        has_description_words = "cardinality(%(description_words)s::text[]) > 0"

        def quality(column: str, description: str, schema_match: bool = False) -> str:
            """The discovery.MATCH_* a row matched by; NULL if it does not match.

            With ``schema_match`` (tables), a search that is the schema's name less
            its layer prefix (discovery.schema_name_matches) is a word match.
            """
            schema_line = (
                f"WHEN regexp_replace(lower(n.nspname), '{STRIP_LAYER_REGEX}', '') = %(exact)s THEN 1"
                if schema_match else ""
            )
            return f"""
                CASE
                    WHEN lower({column}) = %(exact)s THEN 0
                    WHEN {column} ILIKE %(word)s OR {column} ILIKE %(word_inside)s THEN 1
                    {schema_line}
                    WHEN {column} ILIKE %(pattern)s THEN 2
                    WHEN %(phrase)s AND {has_words} AND {column} ILIKE ALL(%(words)s::text[]) THEN 3
                    WHEN {has_description_words} AND {description} ~* ALL(%(description_words)s::text[])
                    THEN %(description_quality)s
                END
            """

        tables_sql = f"""
            SELECT n.nspname AS schema_name,
                   c.relname AS table_name,
                   c.relkind::text AS kind,
                   {APPROX_ROWS_SQL} AS approx_rows,
                   (SELECT COUNT(*) FROM pg_catalog.pg_attribute a
                    WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped) AS column_count,
                   d.description AS schema_description,
                   td.description AS description,
                   m.quality,
                   COUNT(*) OVER () AS total
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            {schema_description}
            LEFT JOIN pg_catalog.pg_description td
              ON td.objoid = c.oid AND td.classoid = 'pg_catalog.pg_class'::regclass AND td.objsubid = 0
            CROSS JOIN LATERAL (SELECT {quality('c.relname', 'td.description', schema_match=True)} AS quality) m
            WHERE {scope}
              AND m.quality IS NOT NULL
            ORDER BY m.quality >= %(description_quality)s, {schema_tier}, m.quality, n.nspname, c.relname
            LIMIT %(fetch_limit)s
        """
        columns_sql = f"""
            SELECT n.nspname AS schema_name,
                   c.relname AS table_name,
                   a.attname AS column_name,
                   pg_catalog.format_type(a.atttypid, a.atttypmod) AS data_type,
                   d.description AS schema_description,
                   cd.description AS description,
                   m.quality,
                   COUNT(*) OVER () AS total
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            {schema_description}
            LEFT JOIN pg_catalog.pg_description cd
              ON cd.objoid = c.oid AND cd.classoid = 'pg_catalog.pg_class'::regclass AND cd.objsubid = a.attnum
            CROSS JOIN LATERAL (SELECT {quality('a.attname', 'cd.description')} AS quality) m
            WHERE {scope}
              AND a.attnum > 0 AND NOT a.attisdropped
              AND m.quality IS NOT NULL
              AND (%(include_dlt)s OR a.attname <> ALL(%(dlt_columns)s))
            ORDER BY m.quality >= %(description_quality)s, {schema_tier}, m.quality,
                     n.nspname, c.relname, a.attnum
            LIMIT %(fetch_limit)s
        """
        tables, _ = await self.execute_query_with_params(tables_sql, params, max_rows=fetch_limit)
        columns, _ = await self.execute_query_with_params(columns_sql, params, max_rows=fetch_limit)
        return {
            "tables": tables,
            "table_total": int(tables[0]["total"]) if tables else 0,
            "columns": columns,
            "column_total": int(columns[0]["total"]) if columns else 0,
        }


# Global database instance
_db: Optional[Database] = None


async def init_database() -> Database:
    """Initialize the global database instance and open the pool."""
    global _db
    _db = Database()
    await _db.open()
    return _db


async def close_database() -> None:
    """Close the global database instance."""
    global _db
    if _db is not None:
        await _db.close()
        _db = None


def get_database() -> Database:
    """Get the global database instance. Must call init_database() first."""
    if _db is None:
        raise RuntimeError("Database not initialized - call init_database() first")
    return _db
