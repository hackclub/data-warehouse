"""The SQL check for ``POST /api/ops/warehouse/query``: a copy of warehouse-mcp's.

warehouse-mcp builds from its own folder and warehouse-ops from the repository
root (``.dockerignore`` keeps ``warehouse-mcp/`` out), so neither image can
import the other's code. Everything below is copied from ``warehouse-mcp/db.py``.
``orpheus_engine_tests/test_warehouse_ops_query.py`` compares the two, statement
by statement (docstrings and comments aside), and fails when they drift: change
the check in ``warehouse-mcp/db.py`` first, then copy it here.

This check is one layer of several. The others are server side and do not
depend on it: the query runs as its own read-only login (never the ops login,
which has no ``pg_read_all_data``), inside a ``READ ONLY`` transaction that is
always rolled back, through ``DECLARE CURSOR``, which PostgreSQL allows only
for a plain query (no data-modifying ``WITH``), on a connection that is closed
after the request. psycopg2 sends text with the simple query protocol, which
runs several statements; ``validate_sql`` refusing a second statement is what
stops one, so keep it.
"""

from __future__ import annotations

import re
import unicodedata


# SQL statements that are never allowed, even with read-only connection
DANGEROUS_PATTERNS = [
    r'\bINSERT\b',
    r'\bUPDATE\b',
    r'\bDELETE\b',
    r'\bDROP\b',
    r'\bTRUNCATE\b',
    r'\bALTER\b',
    r'\bCREATE\b',
    r'\bGRANT\b',
    r'\bREVOKE\b',
    r'\bVACUUM\b',
    r'\bREINDEX\b',
    r'\bCLUSTER\b',
    r'\bCOMMENT\b',
    r'\bLOCK\b',
    r'\bUNLOCK\b',
    r'\bSET\b',
    r'\bRESET\b',
    r'\bDISCARD\b',
    r'\bLISTEN\b',
    r'\bNOTIFY\b',
    r'\bLOAD\b',
    r'\bCOPY\b',
    # DO blocks are refused where a statement starts; see validate_sql.
    # Additional dangerous patterns
    r'\bEXECUTE\b',
    r'\bPREPARE\b',
    r'\bCALL\b',
    r'\bIMPORT\b',
    r'\bMERGE\b',
    r'\bREFRESH\b',
    r'\bSECURITY\b',
    r'\bOWNER\b',
    # SELECT INTO creates tables
    r'\bSELECT\b[^;]*\bINTO\b\s+(?!STRICT\b|TEMP\b|TEMPORARY\b)',
    r'\bINTO\s+(?:TEMP|TEMPORARY\s+)?TABLE\b',
    # RAISE for DoS attacks
    r'\bRAISE\b',
    # Functions are checked by name against FORBIDDEN_FUNCTIONS in validate_sql,
    # which also catches quoted and schema-qualified spellings.
]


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
            continue

        # Quoted identifier: "..." (the name is the exact content, "" -> ")
        if ch == '"':
            j = _skip_quoted(sql, i, '"', backslash_escapes=False)
            lex.names.append(sql[i + 1:j - 1].replace('""', '"'))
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
                # Unterminated: PostgreSQL rejects the whole query.
                i = n if end_pos == -1 else end_pos + len(tag)
                continue
            if j == i + 1 and j < n and _is_digit(sql[j]):
                # Positional parameter $1, $2, ...
                while j < n and _is_digit(sql[j]):
                    j += 1
                lex.parameter = True
                result.append(sql[i:j])
                i = j
                continue
            result.append(ch)
            i += 1
            continue

        if _is_ident_start(ch):
            # Escape string E'...': a prefix only at the start of a token.
            if ch in 'Ee' and nxt == "'":
                i = _skip_quoted(sql, i + 1, "'", backslash_escapes=True)
                result.append(" '' ")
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
            i = j
            continue

        result.append(ch)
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
        first = re.match(r'\s*\(*\s*([A-Z_]+)', statement)
        if first and first.group(1) in PROCEDURAL_BLOCK_STATEMENTS:
            raise SQLValidationError(
                "DO blocks are not allowed (they run procedural code this tool cannot"
                " check); write the query as a single SELECT"
            )
        if first and first.group(1) in TRANSACTION_CONTROL_STATEMENTS:
            raise SQLValidationError(
                f"SQL contains forbidden statement pattern: {first.group(1)}"
            )

    for pattern in DANGEROUS_PATTERNS:
        if re.search(pattern, cleaned, re.IGNORECASE):
            raise SQLValidationError(
                f"SQL contains forbidden statement pattern: {pattern.replace(chr(92), '')}"
            )
