"""Per-person scoped read-only mode.

A ``scoped`` caller (``mcp_auth.users.access_level``) reads only the
``base_orchard_*`` and ``base_airtable_*`` schemas they can open in Orchard or
Airtable, plus ``marts_timeline``. ``warehouse_access_reconcile_job``
(``orpheus_engine/defs/warehouse_access/``) keeps one ``wh_u_<hash>`` Postgres
role per person and writes the role and its schemas to
``ops.warehouse_access_person_schemas``. warehouse-mcp runs a scoped caller's
SQL on a second pool, logged in as ``hc_warehouse_mcp_scoped`` (NOINHERIT, no
``pg_read_all_data``), inside one transaction that runs
``SET LOCAL ROLE wh_u_<hash>`` first: Postgres itself limits what the query reads.

On top of that, every catalog tool, warning and hint filters its output to the
caller's schemas, and errors that would tell a missing schema from a forbidden
one read the same (``SCOPED_NOT_FOUND``).

This module holds the pieces with no database code: the scope a call runs
under (a context variable), the errors, and the naming rules. db.py runs the SQL.
"""

from __future__ import annotations

import contextlib
import contextvars
import hashlib
import re
from dataclasses import dataclass
from typing import Callable, Iterator, Optional

ACCESS_FULL = "full"
ACCESS_SCOPED = "scoped"
ACCESS_LEVELS = (ACCESS_SCOPED, ACCESS_FULL)

# Must match orpheus_engine/defs/warehouse_access/reconcile.py.
ROLE_PREFIX = "wh_u_"
ROLE_RE = re.compile(r"^wh_u_[0-9a-f]{16}$")
PERSON_SCHEMAS_TABLE = "ops.warehouse_access_person_schemas"
RUNS_TABLE = "ops.warehouse_access_reconcile_runs"
# Schemas a person's row may name; anything else in the row is ignored.
PERSON_SCHEMA_RE = re.compile(r"^base_(orchard|airtable)_[a-z0-9_]+$")
# Read by every scoped caller whose role has USAGE on it (through the select role).
SHARED_SCHEMAS = ("marts_timeline",)

# The newest successful reconcile must be at most this old, or scoped callers are refused.
RECONCILE_MAX_AGE_SECONDS = 30 * 60
# How long a person's scope and the reconcile's age are reused before they are read again.
SCOPE_CACHE_SECONDS = 60.0

# One reply for a schema or table that does not exist and one the caller may not
# read, so a scoped caller cannot tell them apart.
SCOPED_NOT_FOUND = "schema or table not found or not permitted"
# undefined_table, invalid_schema_name, insufficient_privilege.
NOT_PERMITTED_SQLSTATES = frozenset({"42P01", "3F000", "42501"})


def normalize_email(value: str) -> str:
    return (value or "").strip().lower()


def role_name_for(email: str) -> str:
    """``wh_u_`` and the first 16 hex digits of sha256(lower(trim(email))), as the reconcile names it."""
    return ROLE_PREFIX + hashlib.sha256(normalize_email(email).encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class ScopedAccess:
    """The Postgres role a scoped caller's SQL runs as, and the schemas it may see."""

    role_name: str
    schemas: frozenset[str]

    def __post_init__(self) -> None:
        if not ROLE_RE.match(self.role_name):
            raise ValueError("scoped role name must be wh_u_ and 16 hex digits")

    @property
    def fingerprint(self) -> str:
        """Changes when the role or its schemas change (cached results key on it)."""
        text = self.role_name + "\n" + "\n".join(sorted(self.schemas))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


class ScopedAccessDenied(Exception):
    """A scoped caller cannot run anything right now. The message is safe to show them."""


class ScopedNotPermitted(Exception):
    """The query names a schema outside the caller's scope (or one that does not exist)."""

    def __init__(self) -> None:
        super().__init__(SCOPED_NOT_FOUND)


DENIED_NOT_CONFIGURED = (
    "Your warehouse access is scoped to the Orchard databases and Airtable bases you can "
    "open, but scoped access is not available on this server right now. Ask a warehouse "
    "admin."
)
DENIED_NOT_SET_UP = (
    "Your warehouse access is scoped to the Orchard databases and Airtable bases you can "
    "open, but the warehouse has not set up scoped access yet. Ask a warehouse admin."
)
DENIED_STALE = (
    "Scoped warehouse access is paused: the permission sync has not finished in the last "
    f"{RECONCILE_MAX_AGE_SECONDS // 60} minutes, so your access could be out of date. "
    "Try again later, or ask a warehouse admin."
)
DENIED_NO_ROLE = (
    "No warehouse data is shared with your account yet: the warehouse found no Orchard "
    "database or Airtable base it mirrors that you can open. If you just got access, "
    "try again in 15 minutes."
)


_current_scope: contextvars.ContextVar[Optional[ScopedAccess]] = contextvars.ContextVar(
    "warehouse_scoped_access", default=None
)


def current_scope() -> Optional[ScopedAccess]:
    """The scope the current tool call runs under; None for full access."""
    return _current_scope.get()


@contextlib.contextmanager
def use_scope(scope: Optional[ScopedAccess]) -> Iterator[None]:
    token = _current_scope.set(scope)
    try:
        yield
    finally:
        _current_scope.reset(token)


# Words in server-written text (warnings, freshness notes) that name a schema.
_SCHEMA_WORD = re.compile(
    r"\b(?:base|marts|derived|ops)_[A-Za-z0-9_]+|\b(?:ops|private|internal|public)(?=\.)"
)
REDACTED_SCHEMA = "[another schema]"


def redact_schema_names(text: Optional[str], visible: Callable[[str], bool]) -> Optional[str]:
    """``text`` with every schema-like name the caller may not see replaced."""
    if not text:
        return text
    return _SCHEMA_WORD.sub(
        lambda m: m.group(0) if visible(m.group(0)) else REDACTED_SCHEMA, text
    )


# Built-in PostgreSQL (pg_catalog) query functions and SQL grammar pseudo-functions
# that a scoped query may call unqualified. Anything outside this set must be
# schema-qualified in an allowed schema (e.g. marts_timeline.events_for), so
# unqualified calls can never resolve into public (such as legacy util_* helpers).
SCOPED_BUILTIN_FUNCTIONS: frozenset[str] = frozenset({
    # SQL grammar pseudo-functions (parsed directly in gram.y, not rows in pg_proc)
    "cast", "coalesce", "collation", "current_date", "current_time",
    "current_timestamp", "current_user", "extract", "greatest", "grouping",
    "json_array", "json_exists", "json_object", "json_query", "json_scalar",
    "json_serialize", "json_table", "json_value", "least", "localtime",
    "localtimestamp", "merge_action", "normalize", "nullif", "overlay",
    "position", "session_user", "substring", "treat", "trim", "user",
    "xmlconcat", "xmlelement", "xmlexists", "xmlforest", "xmlparse", "xmlpi",
    "xmlroot", "xmlserialize", "xmltable",
    # Aggregates and window functions
    "any_value", "array_agg", "avg", "bit_and", "bit_or", "bit_xor",
    "bool_and", "bool_or", "corr", "count", "covar_pop", "covar_samp",
    "cume_dist", "dense_rank", "every", "first_value", "json_agg",
    "json_agg_strict", "json_object_agg", "json_object_agg_strict",
    "json_object_agg_unique", "json_object_agg_unique_strict", "jsonb_agg",
    "jsonb_agg_strict", "jsonb_object_agg", "jsonb_object_agg_strict",
    "jsonb_object_agg_unique", "jsonb_object_agg_unique_strict", "lag",
    "last_value", "lead", "max", "min", "mode", "nth_value", "ntile",
    "percent_rank", "percentile_cont", "percentile_disc", "range_agg",
    "range_intersect_agg", "rank", "regr_avgx", "regr_avgy", "regr_count",
    "regr_intercept", "regr_r2", "regr_slope", "regr_sxx", "regr_sxy",
    "regr_syy", "row_number", "stddev", "stddev_pop", "stddev_samp",
    "string_agg", "sum", "var_pop", "var_samp", "variance", "xmlagg",
    # Math and numeric
    "abs", "acos", "acosd", "acosh", "asin", "asind", "asinh", "atan",
    "atan2", "atan2d", "atand", "atanh", "cbrt", "ceil", "ceiling", "cos",
    "cosd", "cosh", "cot", "cotd", "degrees", "dexp", "div", "dlog1",
    "dlog10", "dround", "dtrunc", "erf", "erfc", "exp", "factorial", "floor",
    "gcd", "lcm", "ln", "log", "log10", "min_scale", "mod", "pi", "pow",
    "power", "radians", "random", "random_normal", "round", "scale", "sign",
    "sin", "sind", "sinh", "sqrt", "tan", "tand", "tanh", "trim_scale",
    "trunc", "width_bucket",
    # String, binary, and regex
    "ascii", "bit_count", "bit_length", "btrim", "cash_words", "char_length",
    "character_length", "chr", "concat", "concat_ws", "convert",
    "convert_from", "convert_to", "decode", "encode", "format", "get_bit",
    "get_byte", "initcap", "is_normalized", "left", "length", "like_escape",
    "lower", "lpad", "ltrim", "md5", "octet_length", "parse_ident",
    "quote_ident", "quote_literal", "quote_nullable", "regexp_count",
    "regexp_instr", "regexp_like", "regexp_match", "regexp_matches",
    "regexp_replace", "regexp_split_to_array", "regexp_split_to_table",
    "regexp_substr", "repeat", "replace", "reverse", "right", "rpad",
    "rtrim", "set_bit", "set_byte", "sha224", "sha256", "sha384", "sha512",
    "similar_escape", "similar_to_escape", "split_part", "starts_with",
    "string_to_array", "string_to_table", "strpos", "substr", "text",
    "to_ascii", "to_bin", "to_char", "to_hex", "to_number", "to_oct",
    "translate", "unicode_assigned", "unistr", "upper",
    # Date and time
    "age", "clock_timestamp", "date_add", "date_bin", "date_part",
    "date_subtract", "date_trunc", "isfinite", "justify_days",
    "justify_hours", "justify_interval", "make_date", "make_interval",
    "make_time", "make_timestamp", "make_timestamptz", "now", "overlaps",
    "statement_timestamp", "timeofday", "timestamp", "timestamptz",
    "timezone", "to_date", "to_timestamp", "transaction_timestamp",
    # Arrays and set-returning
    "array_append", "array_cat", "array_dims", "array_fill", "array_length",
    "array_lower", "array_ndims", "array_position", "array_positions",
    "array_prepend", "array_remove", "array_replace", "array_sample",
    "array_shuffle", "array_to_json", "array_to_string", "array_to_tsvector",
    "array_upper", "cardinality", "generate_series", "generate_subscripts",
    "trim_array", "unnest",
    # JSON and JSONB
    "json_array_elements", "json_array_elements_text", "json_array_length",
    "json_build_array", "json_build_object", "json_each", "json_each_text",
    "json_object_keys", "json_populate_record", "json_populate_recordset",
    "json_strip_nulls", "json_to_record", "json_to_recordset",
    "json_to_tsvector", "json_typeof", "jsonb_array_elements",
    "jsonb_array_elements_text", "jsonb_array_length", "jsonb_build_array",
    "jsonb_build_object", "jsonb_each", "jsonb_each_text", "jsonb_insert",
    "jsonb_object", "jsonb_object_keys", "jsonb_path_exists",
    "jsonb_path_exists_tz", "jsonb_path_match", "jsonb_path_match_tz",
    "jsonb_path_query", "jsonb_path_query_array", "jsonb_path_query_array_tz",
    "jsonb_path_query_first", "jsonb_path_query_first_tz",
    "jsonb_path_query_tz", "jsonb_populate_record",
    "jsonb_populate_record_valid", "jsonb_populate_recordset",
    "jsonb_pretty", "jsonb_set", "jsonb_set_lax", "jsonb_strip_nulls",
    "jsonb_to_record", "jsonb_to_recordset", "jsonb_to_tsvector",
    "jsonb_typeof", "row_to_json", "to_json", "to_jsonb",
    # Ranges and multiranges
    "datemultirange", "daterange", "int4multirange", "int4range",
    "int8multirange", "int8range", "isempty", "lower_inc", "lower_inf",
    "multirange", "nummultirange", "numrange", "range_merge",
    "tsmultirange", "tsrange", "tstzmultirange", "tstzrange", "upper_inc",
    "upper_inf",
    # Full-text search (ts_stat and ts_rewrite remain forbidden)
    "numnode", "phraseto_tsquery", "plainto_tsquery", "querytree",
    "setweight", "strip", "to_tsquery", "to_tsvector", "ts_delete",
    "ts_filter", "ts_headline", "ts_rank", "ts_rank_cd", "tsquery_phrase",
    "tsvector_to_array", "websearch_to_tsquery",
    # UUID, network, geometry, XML, and misc safe built-ins
    "abbrev", "area", "box", "broadcast", "center", "circle", "diagonal",
    "diameter", "family", "gen_random_uuid", "height", "host", "hostmask",
    "isclosed", "ishorizontal", "isopen", "isparallel", "isperp",
    "isvertical", "line", "lseg", "macaddr8_set7bit", "masklen", "netmask",
    "network", "npoints", "num_nonnulls", "num_nulls", "pclose", "point",
    "polygon", "popen", "radius", "set_masklen", "slope",
    "uuid_extract_timestamp", "uuid_extract_version", "width",
    "xml_is_well_formed", "xml_is_well_formed_content",
    "xml_is_well_formed_document", "xmlcomment", "xmltext", "xmlvalidate",
    "xpath", "xpath_exists",
})
