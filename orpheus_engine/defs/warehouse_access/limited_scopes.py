"""Limited permission scopes: named, reviewed read-only views for one purpose.

A limited scope gives the people an admin assigns to it (warehouse-mcp's
``limited`` access level) a fixed set of columns from a few tables and nothing
else. It never depends on Orchard or Airtable permissions and never shares the
``scoped`` machinery's privileges.

For a scope named ``<name>``:

* ``marts_scope_<name>`` (owned by the sync login) holds one view per relation
  the scope exposes, with only the columns listed below. People's emails are
  never exposed: ``person_key`` is a hash of the normalized email, the same in
  every view of one scope, so the views still join.
* ``wh_s_<name>`` (NOLOGIN, NOINHERIT, member of no role) has ``USAGE`` on that
  schema and ``SELECT`` on its views, and ``EXECUTE`` on the functions behind
  them. Nothing else: not ``hc_warehouse_scoped_select``, not a ``wh_u_`` role,
  not ``marts_timeline``, no ``base_*`` or ``derived_*`` schema.
* ``hc_warehouse_mcp_scoped`` holds ``wh_s_<name>`` ``WITH INHERIT FALSE, SET
  TRUE``, as it holds the ``wh_u_`` roles: warehouse-mcp runs ``SET LOCAL ROLE
  wh_s_<name>`` for a limited caller, so Postgres enforces the scope.

How each relation reads its source, so no sync is ever blocked or broken:

* ``function`` relations (small tables in Airtable mirrors and dbt models)
  are a view over a ``SECURITY DEFINER`` SQL function whose body is a string.
  Postgres records no dependency on the source table, so an Airtable column
  type change or drop, a schema swap, or dbt's ``DROP ... CASCADE`` of the
  previous table never touches the scope. The function reads the source by
  name on each call; if a column it needs is gone the call fails (closed),
  and the next apply fails loudly.
* ``view`` relations (``base_hackatime.heartbeats``, 500 million rows, too
  large to scan through a function on every query) are a plain view, so the
  planner pushes filters down to the table's indexes. The view depends only on
  the columns it names. The Hackatime Sling stream is incremental (it merges
  into the table, never drops it), and the secret-column purge drops only
  columns this view never names. A full refresh of that stream would have to
  drop the view first (Sling's DROP has no CASCADE, so it fails loudly instead
  of silently opening anything).

``apply_scopes`` (``warehouse_limited_scopes_job``, hourly) creates or repairs
all of it, revokes anything the role holds beyond the definition, checks the
isolation with ``check_isolation`` and records the result in
``ops.warehouse_limited_scopes``. warehouse-mcp serves a limited caller only
while that row says ``ready``.

``warehouse_access_reconcile_job`` manages only ``wh_u_`` roles: it never
touches a ``wh_s_`` role or its grants, and the functions here are not
executable by ``PUBLIC`` in a schema ``PUBLIC`` can use, so its ``PUBLIC``
function check stays clean.

Standard library plus psycopg2 only.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

from psycopg2 import sql

from orpheus_engine.defs.warehouse_access import geo_allowlists as geo
from orpheus_engine.defs.warehouse_access.reconcile import (
    ALLOWED_PUBLIC_FUNCTION_EXTENSIONS,
    LOGIN_ROLE,
)
from orpheus_engine.warehouse_reader_grants import FULL_READER_ROLES

SCOPE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{2,40}$")
ROLE_PREFIX = "wh_s_"
SCOPE_NAMESPACE_STEM = "marts_scope_"  # + scope name (declared per scope in warehouse_catalog.json)
ROLE_RE = re.compile(r"^wh_s_[a-z][a-z0-9_]{2,40}$")
SCOPES_TABLE = "ops.warehouse_limited_scopes"
# The predefined role the sync login holds; it may run the scope's functions, which
# read nothing it cannot already read.
FULL_READERS_ROLE = "pg_read_all_data"
# The full-read logins (hc_warehouse_mcp, hc_warehouse_agent, hc_warehouse_ops_query)
# hold explicit grants instead (orpheus_engine/warehouse_reader_grants.py): USAGE and
# SELECT on every marts_* schema, so on a scope's schema and views too. A scope's
# views read through its functions, so they also get EXECUTE on those, and SELECT on
# ops.warehouse_limited_scopes (MCP_OPS_TABLES), which warehouse-mcp reads before
# serving a limited caller. Granted here, on every apply, so the scope is readable
# and the reader-grant check is clean without waiting for the access reconcile.
# Schemas any role may use through PUBLIC; the role reads nothing in them (checked).
PUBLIC_SCHEMAS = frozenset({"public", "pg_catalog", "information_schema"})
SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast")
SESSION_OPTIONS = "-c lock_timeout=10000 -c statement_timeout=300000"
FUNCTION_PREFIX = "_rows_"


def role_name(scope: str) -> str:
    return ROLE_PREFIX + scope


def schema_name(scope: str) -> str:
    return SCOPE_NAMESPACE_STEM + scope


def lock_key() -> int:
    digest = hashlib.sha256(b"warehouse_access:limited_scopes").digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


# --- Value guards ----------------------------------------------------------------------
#
# Columns people type into (names, descriptions, links) can hold contact details
# that belong to no column we expose: an email in a project description, a street
# address in a link. A guarded column is NULL when its value matches one of these
# (Postgres advanced regular expressions; no "%", so the SQL is safe to run
# with or without psycopg2 parameters).

# An email-shaped string anywhere in the value.
EMAIL_PATTERN = r"[[:alnum:]._+-]+@[[:alnum:]-]+(\.[[:alnum:]-]+)*\.[[:alpha:]]{2,}"
# A contact handle: "@" and a dotted name with no local part before it, as people
# write a Bluesky or Mastodon account ("@name.bsky.social", "reach me @sam.dev").
# Every email holds one too. Only "prose" columns are checked: a package name in a
# heartbeat ("@types/node") has a slash, but "@scope.name/pkg" is a real package.
CONTACT_HANDLE_PATTERN = r"@[[:alnum:]-]+[.][[:alpha:]]{2,}"
# A street address: a house number, up to three words, a street type; a PO box; or a
# German-style "<street>straße 12". Matched case-insensitively (~*).
STREET_PATTERN = (
    r"\m[0-9]{1,6}[a-z]?\s+([[:alpha:]][[:alnum:].-]*\s+){0,3}"
    r"(street|st|avenue|ave|road|rd|boulevard|blvd|lane|ln|drive|dr|highway|hwy|parkway|pkwy"
    r"|terrace|crescent|cres|apt|apartment|suite)\M"
    r"|\mp\.?\s*o\.?\s*box\s*[0-9]"
    r"|(straße|strasse|str\.)\s*[0-9]"
)
# A link: http(s), no spaces, no "@" (no user info, no email).
URL_PATTERN = r"^https?://[^[:space:]@]+$"
# A GitHub username: letters, digits and hyphens, at most 39 characters.
HANDLE_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9-]{0,38}$"
# City values that name no place, so the city check would only redact noise.
TRIVIAL_CITY_KEYS = ("city", "home", "n a", "na", "none", "null", "test", "unknown")

# Column.guard: what a value must not look like.
#   "text"     no email, no street address
#   "prose"    "text", and no contact handle (CONTACT_HANDLE_PATTERN): free-form descriptions
#   "name"     no digit, no "@" (no email, no house number, no postal code)
#   "handle"   a GitHub username (HANDLE_PATTERN)
#   "url"      a link (URL_PATTERN): no spaces, no "@"
#   "location" no digit and no "@": allowlisted names (geo_allowlists) only
GUARDS = ("", "text", "prose", "name", "handle", "url", "location")
OWN_PREFIX = "_own_"


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def location_key_sql(expression: str) -> str:
    """Lower case, every run of non-alphanumerics one space, trimmed (geo_allowlists keys)."""
    return f"btrim(regexp_replace(lower({expression}), '[^[:alnum:]]+', ' ', 'g'))"


def tokens_sql(expression: str) -> str:
    """The value as space-separated words with a space at each end, for whole-word containment."""
    return f"(' ' || {location_key_sql(expression)} || ' ')"


def _jsonb(mapping: dict[str, str]) -> str:
    return _sql_str(json.dumps(mapping, sort_keys=True, ensure_ascii=False)) + "::jsonb"


GEO_LOOKUP_SQL = (
    f"(SELECT {_jsonb(geo.COUNTRIES)} AS countries, {_jsonb(geo.COUNTRY_NAMES)} AS country_names, "
    f"{_jsonb(geo.SUBDIVISIONS)} AS subdivisions)"
)


def country_code_sql(codes: Iterable[str] = (), names: Iterable[str] = ()) -> str:
    """The first of ``codes`` that is an ISO 3166-1 alpha-2 code, else the first of
    ``names`` found in the allowlist; NULL otherwise. Needs ``Relation.lookups``."""
    parts = [
        f"CASE WHEN geo.countries ->> upper(btrim({c})) IS NOT NULL THEN upper(btrim({c})) END"
        for c in codes
    ]
    parts += [f"(geo.country_names ->> {location_key_sql(n)})" for n in names]
    return "coalesce(" + ", ".join(parts) + ")"


def country_name_sql(code_sql: str) -> str:
    return f"(geo.countries ->> ({code_sql}))"


def subdivision_sql(code_sql: str, values: Iterable[str]) -> str:
    """The allowlisted state or province name for the first of ``values`` that is one."""
    parts = [
        f"(geo.subdivisions ->> (({code_sql}) || ':' || {location_key_sql(v)}))" for v in values
    ]
    return "coalesce(" + ", ".join(parts) + ")"


@dataclass(frozen=True)
class OwnValues:
    """The source row's own private location, which no guarded column may contain.

    ``addresses``, ``postal_code`` and ``city`` are source expressions. A value
    counts when it holds one of them as whole words (case and punctuation aside):
    an address of five or more characters, a postal code of four or more with a
    digit, a city of four or more that is not a placeholder and not the same as
    one of ``not_city`` (the state or country the person entered, which the scope
    may show anyway).
    """

    addresses: tuple[str, ...]
    postal_code: str
    city: str
    not_city: tuple[str, ...]

    def inner_columns(self) -> list[tuple[str, str]]:
        """(name, expression): ``*_raw`` values are matched as lower-case substrings,
        the others as whole words (``tokens_sql``)."""
        out = []
        for i, expression in enumerate(self.addresses, start=1):
            key = location_key_sql(expression)
            out.append((f"address_{i}", f"CASE WHEN length({key}) >= 5 THEN {tokens_sql(expression)} END"))
            # A long address with a house number, as typed: caught even when glued to other text.
            out.append((
                f"address_{i}_raw",
                f"CASE WHEN length(btrim({expression})) > 8 AND {expression} ~ '[0-9]' "
                f"THEN lower(btrim({expression})) END",
            ))
        zkey = location_key_sql(self.postal_code)
        out.append((
            "postal_code",
            f"CASE WHEN length({zkey}) >= 4 AND {zkey} ~ '[0-9]' THEN {tokens_sql(self.postal_code)} END",
        ))
        ckey = location_key_sql(self.city)
        others = ", ".join(f"coalesce({location_key_sql(e)}, '')" for e in self.not_city)
        trivial = ", ".join(_sql_str(k) for k in TRIVIAL_CITY_KEYS)
        out.append((
            "city",
            f"CASE WHEN length({ckey}) >= 4 AND {ckey} NOT IN ({trivial}) "
            f"AND NOT ({ckey} = ANY (ARRAY[{others}])) THEN {tokens_sql(self.city)} END",
        ))
        return [(OWN_PREFIX + name, expression) for name, expression in out]


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    expression: str
    comment: str
    guard: str = ""
    # Also withhold the value when it holds the row's own address, postal code or city
    # (Relation.own). Off only for values the person never typed (a program name
    # looked up from another table, an ISO code); leak_scan_sql still checks them.
    own_check: bool = True

    def __post_init__(self) -> None:
        if self.guard not in GUARDS:
            raise ValueError(f"unknown guard {self.guard!r}")
        if self.guard and self.type != "text":
            raise ValueError(f"guarded column {self.name} must be text")


def email_sql(value: str) -> str:
    """``value`` holds an email. The ``strpos`` test first skips the regular expression
    for the many values without an "@" (AND stops at the first false)."""
    return f"(strpos({value}, '@') > 0 AND {value} ~ {_sql_str(EMAIL_PATTERN)})"


def contact_handle_sql(value: str) -> str:
    """``value`` holds a contact handle (CONTACT_HANDLE_PATTERN); ``strpos`` first, as in ``email_sql``."""
    return f"(strpos({value}, '@') > 0 AND {value} ~ {_sql_str(CONTACT_HANDLE_PATTERN)})"


def street_sql(value: str) -> str:
    """``value`` holds a street address. Every STREET_PATTERN branch needs a digit,
    so the cheap digit test first skips the costly expression for most values."""
    return f"({value} ~ '[0-9]' AND {value} ~* {_sql_str(STREET_PATTERN)})"


def guard_conditions(value: str, guard: str) -> list[str]:
    """SQL conditions under which a guarded value is withheld (each NULL for a NULL value)."""
    if guard == "text":
        return [email_sql(value), street_sql(value)]
    if guard == "prose":
        return [email_sql(value), contact_handle_sql(value), street_sql(value)]
    if guard in ("name", "location"):
        return [f"{value} ~ '[0-9@]'"]
    if guard == "handle":
        return [f"{value} !~ {_sql_str(HANDLE_PATTERN)}"]
    if guard == "url":
        # A link has no spaces, so STREET_PATTERN can never match one; the row's own
        # address in a link ("1-fake-street") is caught as words (own_conditions).
        return [f"{value} !~* {_sql_str(URL_PATTERN)}"]
    return []


def own_conditions(own: OwnValues | None, value: str, alias: str, words: str | None = None) -> list[str]:
    """Conditions that ``value`` contains one of the row's own values (``<alias>._own_*``).

    ``words`` is ``tokens_sql(value)`` when the caller has computed it already.
    """
    if own is None:
        return []
    out = []
    for name, _ in own.inner_columns():
        haystack = f"lower({value})" if name.endswith("_raw") else (words or tokens_sql(value))
        out.append(f"strpos({haystack}, {alias}.{name}) > 0")
    return out


@dataclass(frozen=True)
class Relation:
    """One view in a scope's schema: ``SELECT <expressions> FROM <source>``.

    ``lookups`` cross-joins the location allowlists as ``geo``. A relation with a
    guarded column or ``own`` values is a two-level select: the inner one computes
    each column (and the row's own values), the outer one withholds (NULL) every
    guarded value that fails its guard or contains the row's own values. Each
    guarded value's words are computed once, in a LATERAL subquery. Both
    subqueries end in ``OFFSET 0``, which keeps the planner from copying their
    expressions into every condition that uses them (each would then run once
    per use instead of once per row).
    """

    name: str
    kind: str  # "function" or "view"
    source: str  # schema.table, quoted as needed by the caller
    columns: tuple[Column, ...]
    comment: str
    where: str = ""
    lookups: bool = False
    own: OwnValues | None = None

    def __post_init__(self) -> None:
        if self.kind not in ("function", "view"):
            raise ValueError("relation kind must be function or view")
        if not re.fullmatch(r"[a-z][a-z0-9_]*", self.name):
            raise ValueError(f"bad relation name {self.name!r}")
        names = [c.name for c in self.columns]
        if len(set(names)) != len(names):
            raise ValueError(f"duplicate column in {self.name}")
        if any(n.startswith(OWN_PREFIX) for n in names):
            raise ValueError(f"column names may not start with {OWN_PREFIX}")
        if self.kind == "view" and (self.own is not None or self.lookups):
            # A plain view stays one flat SELECT so filters reach the table's indexes.
            raise ValueError("a view relation cannot have own values or lookups")

    @property
    def function_name(self) -> str:
        return FUNCTION_PREFIX + self.name

    @property
    def guarded(self) -> bool:
        return self.own is not None or any(c.guard for c in self.columns)

    def _from_sql(self) -> str:
        lookups = f"\nCROSS JOIN {GEO_LOOKUP_SQL} AS geo" if self.lookups else ""
        where = f"\nWHERE {self.where}" if self.where else ""
        return f"FROM {self.source} AS src{lookups}{where}"

    def select_sql(self, *, with_own: bool = False) -> str:
        """The relation's query. ``with_own`` also returns the row's own values
        (for ``leak_scan_sql`` only; never in a view)."""
        inner = [f"({c.expression})::{c.type} AS {c.name}" for c in self.columns]
        if not self.guarded:
            return "SELECT\n    " + ",\n    ".join(inner) + "\n" + self._from_sql()
        if self.kind == "view":
            # One flat SELECT: each guard is a CASE on its own column, so the
            # planner still pushes filters on other columns (time, user_id) down
            # to the source table's indexes, and a withheld label leaves the rest
            # of the row as it is.
            flat = []
            for c in self.columns:
                value = f"({c.expression})::{c.type}"
                conditions = guard_conditions(value, c.guard)
                flat.append(
                    f"CASE WHEN {' OR '.join(conditions)} THEN NULL ELSE {value} END AS {c.name}"
                    if conditions else f"{value} AS {c.name}"
                )
            return "SELECT\n    " + ",\n    ".join(flat) + "\n" + self._from_sql()
        own = self.own.inner_columns() if self.own else []
        inner += [f"{expression} AS {name}" for name, expression in own]
        worded = [c for c in self.columns if c.guard and c.own_check] if self.own else []
        outer = []
        for c in self.columns:
            value = f"p.{c.name}"
            conditions = guard_conditions(value, c.guard)
            if c.guard and c.own_check:
                conditions += own_conditions(self.own, value, "p", f"w.{c.name}")
            if conditions:
                outer.append(f"CASE WHEN {' OR '.join(conditions)} THEN NULL ELSE {value} END AS {c.name}")
            else:
                outer.append(f"{value} AS {c.name}")
        if with_own:
            outer += [f"p.{name} AS {name}" for name, _ in own]
        words = ""
        if worded:
            words = (
                "\nCROSS JOIN LATERAL (SELECT "
                + ", ".join(f"{tokens_sql('p.' + c.name)} AS {c.name}" for c in worded)
                + " OFFSET 0) AS w"
            )
        return (
            "SELECT\n    " + ",\n    ".join(outer) + "\nFROM (\n  SELECT\n      "
            + ",\n      ".join(inner) + "\n  " + self._from_sql().replace("\n", "\n  ")
            + "\n  OFFSET 0\n) AS p"
            + words
        )


@dataclass(frozen=True)
class LimitedScope:
    name: str
    description: str
    relations: tuple[Relation, ...]

    def __post_init__(self) -> None:
        if not SCOPE_NAME_RE.match(self.name):
            raise ValueError(f"bad scope name {self.name!r}")
        names = [r.name for r in self.relations]
        if len(set(names)) != len(names):
            raise ValueError(f"duplicate relation in scope {self.name}")

    @property
    def role(self) -> str:
        return role_name(self.name)

    @property
    def schema(self) -> str:
        return schema_name(self.name)

    def definition_sha256(self) -> str:
        payload = json.dumps(
            {
                "name": self.name,
                "description": self.description,
                "relations": [
                    {
                        "name": r.name, "kind": r.kind, "comment": r.comment,
                        "sql": r.select_sql(),
                        "columns": [[c.name, c.type, c.comment] for c in r.columns],
                    }
                    for r in self.relations
                ],
            },
            sort_keys=True,
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def person_key_sql(scope: str, email_expression: str) -> str:
    """A stable pseudonymous key for a normalized email, distinct per scope.

    Not anonymous: anyone who knows an email can compute its key. It keeps
    emails (contact details) out of the scope while the views still join.
    """
    return (
        "encode(pg_catalog.sha256(pg_catalog.convert_to("
        f"'{scope}:' || lower(btrim({email_expression})), 'UTF8')), 'hex')"
    )


# --- The scopes ----------------------------------------------------------------------

def _c(name: str, type_: str, comment: str, expression: str | None = None, guard: str = "") -> Column:
    return Column(name, type_, expression or f"src.{name}", comment, guard)


def _t(name: str, comment: str, guard: str = "text", expression: str | None = None,
       own_check: bool = True) -> Column:
    """A guarded text column."""
    return Column(name, "text", expression or f"src.{name}", comment, guard, own_check)


# A GitHub username as people enter it ("name", "@name", "github.com/name/"), reduced to the name.
GITHUB_HANDLE_SQL = (
    r"regexp_replace(regexp_replace(btrim(src.github_username), "
    r"'^(https?://)?(www\.)?github\.com/|^@', '', 'i'), '/+$', '')"
)
WITHHELD_NOTE = " NULL when it looked like contact details (an email, a street address) or the person's own address."
PROSE_WITHHELD_NOTE = (
    " NULL when it looked like contact details (an email, an \"@name.domain\" handle, a street "
    "address) or the person's own address."
)
HEARTBEAT_WITHHELD_NOTE = (
    " NULL when it held an email or a street address (the rest of the heartbeat is kept)."
)
NAME_COMMENT = "{}; NULL when it holds a digit or an \"@\" (not a name)."
COUNTRY_CODE_COMMENT = "ISO 3166-1 alpha-2 country code; NULL when the entry is not a known country."
COUNTRY_COMMENT = "Country (ISO 3166-1 English short name); NULL when the entry is not a known country."


def _ai_education_research() -> LimitedScope:
    scope = "ai_education_research"
    key = lambda expr: person_key_sql(scope, expr)  # noqa: E731
    person_key_comment = (
        "Pseudonymous person key: a hash of the person's normalized email, the same in every "
        "view of this scope (join on it). Emails are not exposed."
    )
    hc_country = country_code_sql(["src.country_code"], ["src.country"])
    project_country = country_code_sql(
        ["src.geocoded_country_code"], ["src.country", "src.geocoded_country"]
    )
    heartbeats = Relation(
        name="hackatime_heartbeats",
        kind="view",
        source="base_hackatime.heartbeats",
        comment=(
            "Hackatime coding heartbeats (one row per editor event), with the AI-assistance fields. "
            "Join user_id to hackatime_users and hackatime_user_person_keys. File paths, machine "
            "names, branches, IP addresses, user agents, TLS fingerprints and raw payloads are "
            "not exposed; a project, dependency list or AI session label holding an email or a "
            "street address is NULL. time is Unix epoch seconds: filter on time and user_id."
        ),
        columns=(
            _c("id", "bigint", "Heartbeat ID."),
            _c("user_id", "bigint", "Hackatime user ID (hackatime_users.user_id)."),
            _c("time", "double precision", "When the event happened, Unix epoch seconds."),
            _c("created_at", "timestamp without time zone", "When Hackatime stored the heartbeat (UTC)."),
            _c("category", "text", "Activity category reported by the editor plugin (e.g. coding, ai coding)."),
            _c("type", "text", "What the heartbeat is about (file, app, domain)."),
            _t("project", "Project name the plugin reported." + HEARTBEAT_WITHHELD_NOTE),
            _c("language", "text", "Programming language."),
            _c("editor", "text", "Editor or IDE."),
            _c("operating_system", "text", "Operating system."),
            _t("dependencies", "Libraries the plugin detected in the file." + HEARTBEAT_WITHHELD_NOTE),
            _c(
                "entity_extension", "text",
                "Lower-case extension of the file the event was in (the path itself is not exposed).",
                r"lower(substring(src.entity from '\.([A-Za-z0-9]{1,12})$'))",
            ),
            _c("is_write", "boolean", "True when the event was a file save."),
            _c("lines", "integer", "Lines in the file."),
            _c("line_additions", "integer", "Lines added since the previous heartbeat."),
            _c("line_deletions", "integer", "Lines deleted since the previous heartbeat."),
            _c("source_type", "integer", "How the heartbeat arrived (Hackatime enum)."),
            _c("ysws_program", "integer", "YSWS program the heartbeat was attributed to (Hackatime enum)."),
            _c("deleted_at", "timestamp without time zone", "Set when Hackatime deleted the heartbeat; NULL otherwise."),
            _c("ai_model", "text", "AI model the plugin reported."),
            _t("ai_session", "AI session identifier the plugin reported." + HEARTBEAT_WITHHELD_NOTE),
            _c("ai_subscription_plan", "text", "AI subscription plan the plugin reported."),
            _c("ai_input_tokens", "bigint", "AI input tokens."),
            _c("ai_output_tokens", "bigint", "AI output tokens."),
            _c("ai_prompt_length", "integer", "Length of the AI prompt."),
            _c("ai_line_changes", "integer", "Lines changed by the AI assistant."),
            _c("human_line_changes", "integer", "Lines changed by the person."),
        ),
    )
    hackatime_users = Relation(
        name="hackatime_users",
        kind="function",
        source="base_hackatime.users",
        lookups=True,
        comment=(
            "Hackatime accounts: one row per user. Names, handles, avatars, profile links and "
            "tokens are not exposed; join to people with hackatime_user_person_keys."
        ),
        columns=(
            _c("user_id", "bigint", "Hackatime user ID.", "src.id"),
            _c("created_at", "timestamp without time zone", "When the account was created (UTC)."),
            _t("timezone", "Time zone the person set." + WITHHELD_NOTE),
            _t("country_code", "ISO 3166-1 alpha-2 country code on the account; NULL when it is not one.",
               "location", country_code_sql(["src.country_code"])),
            _c("trust_level", "integer", "Hackatime trust level (filters suspected cheating)."),
        ),
    )
    hackatime_keys = Relation(
        name="hackatime_user_person_keys",
        kind="function",
        source="base_hackatime.email_addresses",
        where="src.email IS NOT NULL AND btrim(src.email) <> ''",
        comment="One row per Hackatime account email: joins hackatime_users.user_id to person_key.",
        columns=(
            _c("user_id", "bigint", "Hackatime user ID."),
            _c("person_key", "text", person_key_comment, key("src.email")),
        ),
    )
    hack_clubbers = Relation(
        name="hack_clubbers",
        kind="function",
        source="derived_unified.hack_clubbers",
        where="src.email IS NOT NULL AND btrim(src.email) <> ''",
        lookups=True,
        comment=(
            "Basic information on every known Hack Clubber, one row per person. Location is "
            "country only (ISO names); emails, coordinates and street addresses are not exposed."
        ),
        columns=(
            _c("person_key", "text", person_key_comment, key("src.email")),
            _t("first_name", NAME_COMMENT.format("First name"), "name"),
            _t("last_name", NAME_COMMENT.format("Last name"), "name"),
            _t("gender_best_known", "Best-known gender (male, female, nonbinary or NULL)."),
            _t("first_meaningful_event", "The person's first meaningful Hack Club event."),
            _c("first_meaningful_event_at", "timestamp with time zone", "When that event happened."),
            _t("country", COUNTRY_COMMENT, "location", country_name_sql(hc_country)),
            _t("country_code", COUNTRY_CODE_COMMENT, "location", hc_country),
            _c("weighted_projects_count", "double precision", "Weighted approved YSWS projects."),
        ),
    )
    projects = Relation(
        name="ysws_approved_projects",
        kind="function",
        source="base_airtable_unified_ysws_projects_db.approved_projects",
        lookups=True,
        own=OwnValues(
            addresses=("src.address_line_1", "src.address_line_2"),
            postal_code="src.zip_postal_code",
            city="src.city",
            # A city named like the state or country the row shows (New York, NY;
            # Singapore) reveals nothing the scope does not show anyway.
            not_city=(
                "src.state_province", "src.state", "src.country",
                subdivision_sql(project_country, ["src.state_province", "src.state"]),
                country_name_sql(project_country),
            ),
        ),
        comment=(
            "Approved You Ship We Ship projects from the Unified YSWS Projects DB, one row per "
            "project. Location is state/province and country only, from ISO lists: street "
            "address, city, postal code, county, coordinates, email and birthday are not "
            "exposed (birth_year instead), and a text value holding an email, a street address "
            "or the submitter's own address, city or postal code is NULL. Submitter feedback "
            "is not exposed."
        ),
        columns=(
            _c("record_id", "text", "Airtable record ID of the project."),
            _c("person_key", "text", person_key_comment,
               key("coalesce(src.email_trimmed_lowercased, src.email)")),
            _t("first_name", NAME_COMMENT.format("Submitter's first name"), "name"),
            _t("last_name", NAME_COMMENT.format("Submitter's last name"), "name"),
            _t("ysws_name", "YSWS program name.", own_check=False),
            _c("ysws_program_record_ids", "jsonb",
               "Airtable record IDs of the program (ysws_programs.record_id).", "src.ysws"),
            _c("approved_at", "date", "When the project was approved."),
            _c("created", "timestamp with time zone", "When the project record was created."),
            _c("hours_spent", "double precision", "Hours spent (verified)."),
            _c("override_hours_spent", "double precision", "Hours set by a reviewer, overriding hours_spent."),
            _c("ysws_weighted_project_contribution", "double precision", "Weighted project count."),
            _c("ysws_weighted_project_contribution_per_author", "double precision",
               "Weighted project count per author."),
            _c("ysws_weighted_project_author_attribution_count", "bigint", "Number of authors."),
            _t("age_when_approved", "Age when the project was approved.", own_check=False),
            _c("birth_year", "integer", "Year of birth (the full birthday is not exposed).",
               "extract(year from src.birthday)"),
            _t("state", (
                "State or province (ISO 3166-2 English name), for the United States, Canada, "
                "Australia and India, or the nation for the United Kingdom; NULL elsewhere and "
                "whenever the submitter's entry is not a known state."
            ), "location", subdivision_sql(project_country, ["src.state_province", "src.state"])),
            _t("country", COUNTRY_COMMENT, "location", country_name_sql(project_country)),
            _t("country_code", COUNTRY_CODE_COMMENT, "location", project_country, own_check=False),
            _t("description", "Project description." + PROSE_WITHHELD_NOTE, "prose"),
            _t("playable_url", "Demo URL." + WITHHELD_NOTE, "url"),
            _t("code_url", "Code repository URL." + WITHHELD_NOTE, "url"),
            _t("github_username", (
                "Submitter's GitHub username; NULL when the entry is not a valid username or "
                "contains the person's own address."
            ), "handle", GITHUB_HANDLE_SQL),
            _t("repo_language", "Main repository language.", own_check=False),
            _c("repo_star_count", "double precision", "Repository stars."),
        ),
    )
    programs = Relation(
        name="ysws_programs",
        kind="function",
        source="base_airtable_unified_ysws_projects_db.ysws_programs",
        comment="YSWS programs from the Unified YSWS Projects DB: names, dates and project counts (no finances).",
        columns=(
            _c("record_id", "text", "Airtable record ID (ysws_approved_projects.ysws_program_record_ids)."),
            _t("name", "Program name."),
            _c("start_date", "date", "Start date."),
            _c("end_date", "date", "End date."),
            _c("unlisted", "boolean", "True for unlisted programs."),
            _t("website_url", "Program website.", "url"),
            _c("average_hours_per_grant", "double precision", "Average hours per grant."),
            _c("weighted_total", "double precision", "Weighted approved projects, all time."),
            _c("unweighted_total", "double precision", "Approved projects, all time."),
            _c("unique_shippers", "double precision", "People who shipped a project."),
            _c("nps_score", "double precision", "Net promoter score."),
            _c("nps_response_count", "double precision", "NPS responses."),
            _c("total_sign_ups", "double precision", "Sign-ups."),
            _c("total_sign_ups_new_to_hack_club", "double precision", "Sign-ups new to Hack Club."),
        ),
    )
    return LimitedScope(
        name=scope,
        description=(
            "AI-in-education research: raw Hackatime heartbeats (with AI fields), approved YSWS "
            "projects and programs (location: state and country only), and basic Hack Clubber "
            "information (name, gender, first event, country). No emails, addresses, cities, "
            "postal codes or coordinates."
        ),
        relations=(heartbeats, hackatime_users, hackatime_keys, hack_clubbers, projects, programs),
    )


SCOPES: tuple[LimitedScope, ...] = (_ai_education_research(),)
SCOPES_BY_NAME = {s.name: s for s in SCOPES}


# --- Leak scan -------------------------------------------------------------------------

# Location columns by name, scanned for digits even when unguarded (a postal code or a
# house number in a state or country field).
LOCATION_NAME_RE = re.compile(r"state|province|country")


def must_be_clean(relation: Relation, label: str) -> bool:
    """Whether a ``leak_scan_sql`` count must be 0: every count of a function
    relation, and the counts of the guarded columns of a view (the heartbeat
    view's other columns are editor names and enums, reported only)."""
    if relation.kind == "function":
        return True
    column = label.split(":", 1)[0]
    return any(c.name == column and c.guard for c in relation.columns)


def leak_scan_sql(relation: Relation, *, extra_where: str = "") -> tuple[str, list[str]]:
    """One query counting, over the relation's *projected* values, rows that show
    what a scope must not: per text column, email-shaped values, street addresses,
    contact handles in a "prose" column,
    digits in a location column, and the row's own address, postal code or city.

    Returns the SQL (``SELECT count(*) AS rows, count(*) FILTER (...) ...``) and the
    labels of its columns after ``rows``, ``<column>:<check>``. Counts only: no value
    leaves the database. For every ``function`` relation each count must be 0
    (``scripts/warehouse_limited_scopes_check.py --leaks``).
    """
    if extra_where:
        relation = dataclasses.replace(
            relation, where=" AND ".join(w for w in (relation.where, extra_where) if w)
        )
    checks: list[tuple[str, str]] = []
    for c in relation.columns:
        if c.type != "text":
            continue
        value = f"v.{c.name}"
        checks.append((f"{c.name}:email", email_sql(value)))
        checks.append((f"{c.name}:street", street_sql(value)))
        if c.guard == "prose":
            checks.append((f"{c.name}:contact_handle", contact_handle_sql(value)))
        if c.guard == "location" or LOCATION_NAME_RE.search(c.name):
            checks.append((f"{c.name}:digit", f"{value} ~ '[0-9@]'"))
        if relation.own is not None:
            for (name, _), condition in zip(relation.own.inner_columns(), own_conditions(relation.own, value, "v")):
                checks.append((f"{c.name}:{name[len(OWN_PREFIX):]}", condition))
    filters = "".join(f",\n    count(*) FILTER (WHERE {cond}) AS c{i}" for i, (_, cond) in enumerate(checks))
    query = f"SELECT count(*) AS rows{filters}\nFROM ({relation.select_sql(with_own=True)}) AS v"
    return query, [label for label, _ in checks]


# --- Bookkeeping -----------------------------------------------------------------------

def ensure_table(conn: Any) -> None:
    """Create ``ops.warehouse_limited_scopes`` if needed, and let the full-read logins
    read it (warehouse-mcp checks it before serving a limited caller)."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SCOPES_TABLE,))
        if not cur.fetchone()[0]:
            _create_table(cur)
        # Only the table's owner (the job's login) grants; the reconcile covers the rest.
        cur.execute("SELECT pg_has_role(current_user, relowner, 'USAGE') FROM pg_class WHERE oid = %s::regclass",
                    (SCOPES_TABLE,))
        if cur.fetchone()[0]:
            for reader in present_full_readers(cur):
                cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", (reader, SCOPES_TABLE))
                if not cur.fetchone()[0]:
                    cur.execute(sql.SQL("GRANT SELECT ON TABLE ops.warehouse_limited_scopes TO {}").format(_id(reader)))
    conn.commit()


def _create_table(cur: Any) -> None:
    cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {SCOPES_TABLE} (
            scope_name TEXT PRIMARY KEY,
            role_name TEXT NOT NULL UNIQUE,
            schema_name TEXT NOT NULL UNIQUE,
            description TEXT NOT NULL,
            relations TEXT[] NOT NULL,
            definition_sha256 TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('ready', 'failed')),
            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            error TEXT
        );
        COMMENT ON TABLE {SCOPES_TABLE} IS
            'One row per limited permission scope: its wh_s_ role, its marts_scope_ schema and whether the last apply left it ready. Written by warehouse_limited_scopes_job; warehouse-mcp serves a limited caller only while status is ready.';
        """
    )


# --- Live state ------------------------------------------------------------------------

def _id(name: str) -> sql.Identifier:
    return sql.Identifier(name)


def _q(cur: Any, statement: str, params: Any = None) -> list[tuple]:
    cur.execute(statement, params)
    return cur.fetchall()


def _role_attrs(cur: Any, role: str) -> tuple | None:
    rows = _q(cur, """
        SELECT rolcanlogin, rolinherit,
               rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
        FROM pg_roles WHERE rolname = %s
    """, (role,))
    return rows[0] if rows else None


def _schema_relations(cur: Any, schema: str) -> dict[str, str]:
    return dict(_q(cur, """
        SELECT c.relname, c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relkind IN ('r', 'v', 'm', 'p', 'f', 'S')
    """, (schema,)))


def _schema_functions(cur: Any, schema: str) -> dict[str, str]:
    """Function name -> regprocedure text, for every routine in ``schema``."""
    return dict(_q(cur, """
        SELECT p.proname, p.oid::regprocedure::text FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = %s
    """, (schema,)))


def _stored_hash(cur: Any, scope: str) -> str | None:
    rows = _q(cur, f"SELECT definition_sha256, status FROM {SCOPES_TABLE} WHERE scope_name = %s", (scope,))
    return rows[0][0] if rows and rows[0][1] == "ready" else None


def _view_columns(cur: Any, schema: str, relation: str) -> list[str]:
    return [r[0] for r in _q(cur, """
        SELECT a.attname FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
    """, (schema, relation))]


def needs_rebuild(cur: Any, scope: LimitedScope) -> bool:
    """True when the scope's objects are missing, differ from the definition, or were never applied."""
    if _stored_hash(cur, scope.name) != scope.definition_sha256():
        return True
    relations = _schema_relations(cur, scope.schema)
    functions = _schema_functions(cur, scope.schema)
    want_functions = {r.function_name for r in scope.relations if r.kind == "function"}
    if set(relations) != {r.name for r in scope.relations} or set(functions) != want_functions:
        return True
    for r in scope.relations:
        if relations.get(r.name) != "v" or _view_columns(cur, scope.schema, r.name) != [c.name for c in r.columns]:
            return True
    return False


# --- Statements ------------------------------------------------------------------------

def _function_sql(scope: LimitedScope, r: Relation) -> sql.Composable:
    returns = sql.SQL(", ").join(
        sql.SQL("{} {}").format(_id(c.name), sql.SQL(c.type)) for c in r.columns
    )
    # The body is a string, so Postgres records no dependency on the source table.
    return sql.SQL(
        "CREATE FUNCTION {}.{}() RETURNS TABLE ({}) LANGUAGE sql STABLE SECURITY DEFINER "
        "SET search_path = pg_catalog, pg_temp AS {}"
    ).format(_id(scope.schema), _id(r.function_name), returns, sql.Literal(r.select_sql()))


def _view_sql(scope: LimitedScope, r: Relation) -> sql.Composable:
    if r.kind == "function":
        body = sql.SQL("SELECT * FROM {}.{}()").format(_id(scope.schema), _id(r.function_name))
    else:
        body = sql.SQL(r.select_sql())
    return sql.SQL("CREATE VIEW {}.{} AS {}").format(_id(scope.schema), _id(r.name), body)


def rebuild_statements(cur: Any, scope: LimitedScope) -> list[sql.Composable]:
    """Drop every object in the scope's schema and create the definition's, in one transaction."""
    out: list[sql.Composable] = []
    schema = _id(scope.schema)
    for rel, kind in sorted(_schema_relations(cur, scope.schema).items()):
        word = {"v": "VIEW", "m": "MATERIALIZED VIEW", "f": "FOREIGN TABLE", "S": "SEQUENCE"}.get(kind, "TABLE")
        # No CASCADE: something else built on the scope stops the apply instead of vanishing.
        out.append(sql.SQL("DROP {} IF EXISTS {}.{}").format(sql.SQL(word), schema, _id(rel)))
    for _name, signature in sorted(_schema_functions(cur, scope.schema).items()):
        out.append(sql.SQL("DROP ROUTINE IF EXISTS {}").format(sql.SQL(signature)))
    for r in scope.relations:
        if r.kind == "function":
            out.append(_function_sql(scope, r))
            fn = sql.SQL("{}.{}()").format(schema, _id(r.function_name))
            out.append(sql.SQL("REVOKE ALL ON FUNCTION {} FROM PUBLIC").format(fn))
        out.append(_view_sql(scope, r))
        out.append(sql.SQL("COMMENT ON VIEW {}.{} IS {}").format(schema, _id(r.name), sql.Literal(r.comment)))
        for c in r.columns:
            out.append(sql.SQL("COMMENT ON COLUMN {}.{}.{} IS {}").format(
                schema, _id(r.name), _id(c.name), sql.Literal(c.comment)))
    return out


def present_full_readers(cur: Any) -> list[str]:
    """The full-read logins (FULL_READER_ROLES) that exist on this server."""
    return [r for (r,) in _q(
        cur, "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s) ORDER BY 1", (list(FULL_READER_ROLES),)
    )]


def grant_statements(scope: LimitedScope, readers: Iterable[str] = ()) -> list[sql.Composable]:
    """Idempotent grants: USAGE, SELECT on the views, EXECUTE on the functions, to the
    scope's role and to the full-read logins ``readers`` (which read everything anyway)."""
    role, schema = _id(scope.role), _id(scope.schema)
    readers = list(readers)
    everyone = sql.SQL(", ").join(_id(r) for r in [scope.role, *readers])
    out = [sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema, everyone)]
    for r in scope.relations:
        out.append(sql.SQL("GRANT SELECT ON {}.{} TO {}").format(schema, _id(r.name), everyone))
        if r.kind == "function":
            fn = sql.SQL("{}.{}()").format(schema, _id(r.function_name))
            out.append(sql.SQL("GRANT EXECUTE ON FUNCTION {} TO {}").format(
                fn, sql.SQL(", ").join(_id(x) for x in [scope.role, FULL_READERS_ROLE, *readers])))
    return out


def drift_statements(cur: Any, scope: LimitedScope, login: str) -> list[sql.Composable]:
    """Revokes for every privilege or membership the role holds beyond the definition."""
    role = scope.role
    out: list[sql.Composable] = []
    # Memberships of the role in any other role (hc_warehouse_scoped_select, a wh_u_ role, ...).
    for (granted,) in _q(cur, """
        SELECT g.rolname FROM pg_auth_members m
        JOIN pg_roles g ON g.oid = m.roleid JOIN pg_roles u ON u.oid = m.member
        WHERE u.rolname = %s
    """, (role,)):
        out.append(sql.SQL("REVOKE {} FROM {}").format(_id(granted), _id(role)))
    # Members of the role other than the login and the role's creator (which holds ADMIN).
    for (member,) in _q(cur, """
        SELECT u.rolname FROM pg_auth_members m
        JOIN pg_roles g ON g.oid = m.roleid JOIN pg_roles u ON u.oid = m.member
        WHERE g.rolname = %s AND u.rolname <> %s AND u.rolname <> current_user
    """, (role, login)):
        out.append(sql.SQL("REVOKE {} FROM {}").format(_id(role), _id(member)))
    # Schema privileges outside the scope's schema, and anything but USAGE on it.
    for schema, privilege in _q(cur, """
        SELECT n.nspname, a.privilege_type FROM pg_namespace n, aclexplode(n.nspacl) a
        WHERE a.grantee = to_regrole(%s)
    """, (role,)):
        if schema != scope.schema or privilege != "USAGE":
            out.append(sql.SQL("REVOKE {} ON SCHEMA {} FROM {}").format(
                sql.SQL(privilege), _id(schema), _id(role)))
    # PUBLIC on the scope's schema.
    for (privilege,) in _q(cur, """
        SELECT a.privilege_type FROM pg_namespace n, aclexplode(n.nspacl) a
        WHERE n.nspname = %s AND a.grantee = 0
    """, (scope.schema,)):
        out.append(sql.SQL("REVOKE {} ON SCHEMA {} FROM PUBLIC").format(sql.SQL(privilege), _id(scope.schema)))
    # Relation privileges outside the scope's views, and anything but SELECT on them.
    wanted = {r.name for r in scope.relations}
    for schema, relation, privilege in _q(cur, """
        SELECT n.nspname, c.relname, a.privilege_type
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(c.relacl) a
        WHERE c.relacl IS NOT NULL AND a.grantee = to_regrole(%s)
    """, (role,)):
        if schema != scope.schema or relation not in wanted or privilege != "SELECT":
            out.append(sql.SQL("REVOKE {} ON TABLE {}.{} FROM {}").format(
                sql.SQL(privilege), _id(schema), _id(relation), _id(role)))
    # Column privileges anywhere.
    for schema, relation, column in _q(cur, """
        SELECT DISTINCT n.nspname, c.relname, att.attname
        FROM pg_attribute att JOIN pg_class c ON c.oid = att.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(att.attacl) a
        WHERE att.attacl IS NOT NULL AND a.grantee = to_regrole(%s)
    """, (role,)):
        out.append(sql.SQL("REVOKE ALL ({}) ON TABLE {}.{} FROM {}").format(
            _id(column), _id(schema), _id(relation), _id(role)))
    # Routine privileges outside the scope's schema.
    for schema, signature in _q(cur, """
        SELECT n.nspname, p.oid::regprocedure::text
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace, aclexplode(p.proacl) a
        WHERE p.proacl IS NOT NULL AND a.grantee = to_regrole(%s)
    """, (role,)):
        if schema != scope.schema:
            out.append(sql.SQL("REVOKE ALL ON ROUTINE {} FROM {}").format(sql.SQL(signature), _id(role)))
    return out


# --- Isolation check -------------------------------------------------------------------

def check_isolation(cur: Any, scope: LimitedScope, login: str = LOGIN_ROLE) -> list[str]:
    """Problems with what the scope's role can reach; empty when it reads only its views.

    Read-only. Checks the live catalog, so it also catches a grant made by hand.
    """
    role = scope.role
    problems: list[str] = []
    attrs = _role_attrs(cur, role)
    if attrs is None:
        return [f"role {role} does not exist"]
    canlogin, inherit, powers = attrs
    if canlogin:
        problems.append(f"{role} can log in")
    if inherit:
        problems.append(f"{role} has INHERIT; it must be NOINHERIT")
    if powers:
        problems.append(f"{role} has a power attribute such as SUPERUSER")
    member_of = [r[0] for r in _q(cur, """
        SELECT g.rolname FROM pg_auth_members m JOIN pg_roles g ON g.oid = m.roleid
        WHERE m.member = to_regrole(%s)
    """, (role,))]
    if member_of:
        problems.append(f"{role} is a member of {', '.join(sorted(member_of))}")
    login_rows = _q(cur, """
        SELECT m.inherit_option, m.set_option, m.admin_option FROM pg_auth_members m
        WHERE m.roleid = to_regrole(%s) AND m.member = to_regrole(%s)
    """, (role, login))
    if login_rows != [(False, True, False)]:
        problems.append(f"{login} must hold {role} WITH INHERIT FALSE, SET TRUE, ADMIN FALSE")
    others = [r[0] for r in _q(cur, """
        SELECT u.rolname FROM pg_auth_members m JOIN pg_roles u ON u.oid = m.member
        WHERE m.roleid = to_regrole(%s) AND u.rolname <> %s AND NOT m.admin_option
    """, (role, login))]
    if others:
        problems.append(f"other roles can become {role}: {', '.join(sorted(others))}")
    # Schemas: only the scope's, plus the ones every role uses through PUBLIC.
    usable = {r[0] for r in _q(cur, """
        SELECT n.nspname FROM pg_namespace n
        WHERE has_schema_privilege(%s, n.oid, 'USAGE')
    """, (role,))}
    extra = sorted(usable - {scope.schema} - PUBLIC_SCHEMAS)
    if extra:
        problems.append(f"{role} can use schemas outside its scope: {', '.join(extra)}")
    if scope.schema not in usable:
        problems.append(f"{role} cannot use {scope.schema}")
    if _q(cur, """
        SELECT 1 FROM pg_namespace n, aclexplode(n.nspacl) a WHERE n.nspname = %s AND a.grantee = 0
    """, (scope.schema,)):
        problems.append(f"PUBLIC holds a privilege on {scope.schema}")
    # Relations it can read outside the scope's schema (any column, any schema but the catalog).
    outside = [f"{r[0]}.{r[1]}" for r in _q(cur, """
        SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname <> ALL(%s) AND n.nspname <> %s AND c.relkind IN ('r', 'v', 'm', 'p', 'f')
          AND has_schema_privilege(%s, n.oid, 'USAGE')
          AND has_any_column_privilege(%s, c.oid, 'SELECT')
        ORDER BY 1, 2 LIMIT 20
    """, (list(SYSTEM_SCHEMAS), scope.schema, role, role))]
    if outside:
        problems.append(f"{role} can read relations outside its scope: {', '.join(outside)}")
    # Its own schema: exactly the defined views, nothing writable.
    readable = {r[0] for r in _q(cur, """
        SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relkind IN ('r', 'v', 'm', 'p', 'f')
          AND has_any_column_privilege(%s, c.oid, 'SELECT')
    """, (scope.schema, role))}
    want = {r.name for r in scope.relations}
    if readable != want:
        problems.append(
            f"{role} reads {sorted(readable)} in {scope.schema}, expected {sorted(want)}"
        )
    writable = [r[0] for r in _q(cur, """
        SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND (has_table_privilege(%s, c.oid, 'INSERT')
           OR has_table_privilege(%s, c.oid, 'UPDATE') OR has_table_privilege(%s, c.oid, 'DELETE')
           OR has_table_privilege(%s, c.oid, 'TRUNCATE'))
    """, (scope.schema, role, role, role, role))]
    if writable:
        problems.append(f"{role} can write {', '.join(sorted(writable))}")
    if _q(cur, "SELECT has_schema_privilege(%s, %s, 'CREATE')", (role, scope.schema))[0][0]:
        problems.append(f"{role} can create objects in {scope.schema}")
    # Routines it can run in schemas it can use, other than its own and allow-listed extensions.
    routines = []
    for schema, signature, extname in _q(cur, """
        SELECT n.nspname, p.oid::regprocedure::text, e.extname
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        LEFT JOIN pg_depend d ON d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e'
        LEFT JOIN pg_extension e ON e.oid = d.refobjid
        WHERE n.nspname <> ALL(%s) AND has_schema_privilege(%s, n.oid, 'USAGE')
          AND has_function_privilege(%s, p.oid, 'EXECUTE')
    """, (list(SYSTEM_SCHEMAS), role, role)):
        if schema == scope.schema:
            continue
        if schema == "public" and extname in ALLOWED_PUBLIC_FUNCTION_EXTENSIONS:
            continue
        routines.append(signature)
    if routines:
        problems.append(f"{role} can run routines outside its scope: {', '.join(sorted(routines)[:10])}")
    # Its own functions: never PUBLIC, always SECURITY DEFINER with a pinned search_path.
    for name, public_exec, secdef, config in _q(cur, """
        SELECT p.proname, has_function_privilege('public', p.oid, 'EXECUTE'), p.prosecdef, p.proconfig
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = %s
    """, (scope.schema,)):
        if public_exec:
            problems.append(f"PUBLIC can run {scope.schema}.{name}")
        if not secdef or not config or not any(str(c).startswith("search_path=") for c in config):
            problems.append(f"{scope.schema}.{name} must be SECURITY DEFINER with a fixed search_path")
    return problems


# --- Apply -----------------------------------------------------------------------------

@dataclass
class ScopeReport:
    scope: str
    status: str
    rebuilt: bool = False
    revoked: int = 0
    problems: list[str] = field(default_factory=list)
    error: str | None = None


def _ensure_role_statements(cur: Any, scope: LimitedScope, login: str) -> list[sql.Composable]:
    role = _id(scope.role)
    attrs = "NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"
    out: list[sql.Composable] = []
    current = _role_attrs(cur, scope.role)
    if current is None:
        out.append(sql.SQL("CREATE ROLE {} " + attrs).format(role))
    elif current != (False, False, False):
        out.append(sql.SQL("ALTER ROLE {} " + attrs).format(role))
    rows = _q(cur, """
        SELECT m.inherit_option, m.set_option, m.admin_option FROM pg_auth_members m
        WHERE m.roleid = to_regrole(%s) AND m.member = to_regrole(%s)
    """, (scope.role, login))
    if rows and rows[0][2]:
        out.append(sql.SQL("REVOKE ADMIN OPTION FOR {} FROM {}").format(role, _id(login)))
    if rows != [(False, True, False)]:
        out.append(sql.SQL("GRANT {} TO {} WITH ADMIN FALSE, INHERIT FALSE, SET TRUE").format(role, _id(login)))
    return out


def _record(cur: Any, scope: LimitedScope, status: str, error: str | None) -> None:
    cur.execute(
        f"""
        INSERT INTO {SCOPES_TABLE}
            (scope_name, role_name, schema_name, description, relations, definition_sha256, status, applied_at, error)
        VALUES (%s, %s, %s, %s, %s, %s, %s, NOW(), %s)
        ON CONFLICT (scope_name) DO UPDATE SET
            role_name = EXCLUDED.role_name, schema_name = EXCLUDED.schema_name,
            description = EXCLUDED.description, relations = EXCLUDED.relations,
            definition_sha256 = EXCLUDED.definition_sha256, status = EXCLUDED.status,
            applied_at = EXCLUDED.applied_at, error = EXCLUDED.error
        """,
        (scope.name, scope.role, scope.schema, scope.description,
         [r.name for r in scope.relations],
         scope.definition_sha256() if status == "ready" else "", status, error),
    )


def apply_scope(conn: Any, scope: LimitedScope, *, login: str = LOGIN_ROLE) -> ScopeReport:
    """Create or repair one scope in one transaction, check it, and record the result."""
    report = ScopeReport(scope.name, "failed")
    try:
        with conn.cursor() as cur:
            for stmt in _ensure_role_statements(cur, scope, login):
                cur.execute(stmt)
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(_id(scope.schema)))
            if needs_rebuild(cur, scope):
                for stmt in rebuild_statements(cur, scope):
                    cur.execute(stmt)
                report.rebuilt = True
            drift = drift_statements(cur, scope, login)
            for stmt in drift:
                cur.execute(stmt)
            report.revoked = len(drift)
            for stmt in grant_statements(scope, present_full_readers(cur)):
                cur.execute(stmt)
            report.problems = check_isolation(cur, scope, login)
            if report.problems:
                raise RuntimeError("isolation check failed: " + "; ".join(report.problems))
            _record(cur, scope, "ready", None)
        conn.commit()
        report.status = "ready"
    except Exception as exc:  # noqa: BLE001 - recorded, then re-raised by apply_scopes
        conn.rollback()
        report.error = f"{type(exc).__name__}: {exc}"[:2000]
        with conn.cursor() as cur:
            _record(cur, scope, "failed", report.error)
        conn.commit()
    return report


def apply_scopes(
    conn: Any,
    scopes: Iterable[LimitedScope] = SCOPES,
    *,
    login: str = LOGIN_ROLE,
    log: Callable[[str], None] | None = None,
) -> list[ScopeReport]:
    """Apply every scope under an advisory lock. Raises if any scope is not ready."""
    log = log or (lambda _msg: None)
    conn.rollback()
    ensure_table(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (lock_key(),))
    conn.commit()
    reports: list[ScopeReport] = []
    try:
        for scope in scopes:
            started = time.monotonic()
            report = apply_scope(conn, scope, login=login)
            log(
                f"Limited scope {scope.name}: {report.status}"
                f" (rebuilt={report.rebuilt}, revoked={report.revoked},"
                f" {int((time.monotonic() - started) * 1000)} ms)"
                + (f": {report.error}" if report.error else "")
            )
            reports.append(report)
    finally:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key(),))
        conn.commit()
    failed = [r for r in reports if r.status != "ready"]
    if failed:
        raise RuntimeError("; ".join(f"{r.scope}: {r.error}" for r in failed))
    return reports


def check_scopes(conn: Any, scopes: Iterable[LimitedScope] = SCOPES, *, login: str = LOGIN_ROLE) -> dict[str, list[str]]:
    """Read-only: each scope's isolation problems (empty list: isolated)."""
    out: dict[str, list[str]] = {}
    with conn.cursor() as cur:
        for scope in scopes:
            out[scope.name] = check_isolation(cur, scope, login)
    conn.rollback()
    return out
