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
