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

import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

from psycopg2 import sql

from orpheus_engine.defs.warehouse_access.reconcile import (
    ALLOWED_PUBLIC_FUNCTION_EXTENSIONS,
    LOGIN_ROLE,
    OWNER_ROLE,
)

SCOPE_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{2,40}$")
ROLE_PREFIX = "wh_s_"
SCOPE_NAMESPACE_STEM = "marts_scope_"  # + scope name (declared per scope in warehouse_catalog.json)
ROLE_RE = re.compile(r"^wh_s_[a-z][a-z0-9_]{2,40}$")
SCOPES_TABLE = "ops.warehouse_limited_scopes"
# The predefined role every full reader holds; they may run the scope's functions,
# which read nothing they cannot already read.
FULL_READERS_ROLE = "pg_read_all_data"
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


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    expression: str
    comment: str


@dataclass(frozen=True)
class Relation:
    """One view in a scope's schema: ``SELECT <expressions> FROM <source>``."""

    name: str
    kind: str  # "function" or "view"
    source: str  # schema.table, quoted as needed by the caller
    columns: tuple[Column, ...]
    comment: str
    where: str = ""

    def __post_init__(self) -> None:
        if self.kind not in ("function", "view"):
            raise ValueError("relation kind must be function or view")
        if not re.fullmatch(r"[a-z][a-z0-9_]*", self.name):
            raise ValueError(f"bad relation name {self.name!r}")
        names = [c.name for c in self.columns]
        if len(set(names)) != len(names):
            raise ValueError(f"duplicate column in {self.name}")

    @property
    def function_name(self) -> str:
        return FUNCTION_PREFIX + self.name

    def select_sql(self) -> str:
        cols = ",\n    ".join(
            f"({c.expression})::{c.type} AS {c.name}" for c in self.columns
        )
        where = f"\nWHERE {self.where}" if self.where else ""
        return f"SELECT\n    {cols}\nFROM {self.source} AS src{where}"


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

def _c(name: str, type_: str, comment: str, expression: str | None = None) -> Column:
    return Column(name, type_, expression or f"src.{name}", comment)


def _ai_education_research() -> LimitedScope:
    scope = "ai_education_research"
    key = lambda expr: person_key_sql(scope, expr)  # noqa: E731
    person_key_comment = (
        "Pseudonymous person key: a hash of the person's normalized email, the same in every "
        "view of this scope (join on it). Emails are not exposed."
    )
    heartbeats = Relation(
        name="hackatime_heartbeats",
        kind="view",
        source="base_hackatime.heartbeats",
        comment=(
            "Hackatime coding heartbeats (one row per editor event), with the AI-assistance fields. "
            "Join user_id to hackatime_users and hackatime_user_person_keys. File paths, machine "
            "names, branches, IP addresses, user agents, TLS fingerprints and raw payloads are "
            "not exposed. time is Unix epoch seconds."
        ),
        columns=(
            _c("id", "bigint", "Heartbeat ID."),
            _c("user_id", "bigint", "Hackatime user ID (hackatime_users.user_id)."),
            _c("time", "double precision", "When the event happened, Unix epoch seconds."),
            _c("created_at", "timestamp without time zone", "When Hackatime stored the heartbeat (UTC)."),
            _c("category", "text", "Activity category reported by the editor plugin (e.g. coding, ai coding)."),
            _c("type", "text", "What the heartbeat is about (file, app, domain)."),
            _c("project", "text", "Project name the plugin reported."),
            _c("language", "text", "Programming language."),
            _c("editor", "text", "Editor or IDE."),
            _c("operating_system", "text", "Operating system."),
            _c("dependencies", "text", "Libraries the plugin detected in the file."),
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
            _c("ai_session", "text", "AI session identifier the plugin reported."),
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
        comment=(
            "Hackatime accounts: one row per user. Names, handles, avatars, profile links and "
            "tokens are not exposed; join to people with hackatime_user_person_keys."
        ),
        columns=(
            _c("user_id", "bigint", "Hackatime user ID.", "src.id"),
            _c("created_at", "timestamp without time zone", "When the account was created (UTC)."),
            _c("timezone", "text", "Time zone the person set."),
            _c("country_code", "text", "Country code on the account."),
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
        comment=(
            "Basic information on every known Hack Clubber, one row per person. Location is "
            "country only; emails, coordinates and street addresses are not exposed."
        ),
        columns=(
            _c("person_key", "text", person_key_comment, key("src.email")),
            _c("first_name", "text", "First name."),
            _c("last_name", "text", "Last name."),
            _c("gender_best_known", "text", "Best-known gender (male, female, nonbinary or NULL)."),
            _c("first_meaningful_event", "text", "The person's first meaningful Hack Club event."),
            _c("first_meaningful_event_at", "timestamp with time zone", "When that event happened."),
            _c("country", "text", "Country."),
            _c("country_code", "text", "Country code."),
            _c("weighted_projects_count", "double precision", "Weighted approved YSWS projects."),
        ),
    )
    projects = Relation(
        name="ysws_approved_projects",
        kind="function",
        source="base_airtable_unified_ysws_projects_db.approved_projects",
        comment=(
            "Approved You Ship We Ship projects from the Unified YSWS Projects DB, one row per "
            "project. Location is state/province and country only: street address, city, "
            "postal code, county, coordinates, email and birthday are not exposed "
            "(birth_year instead)."
        ),
        columns=(
            _c("record_id", "text", "Airtable record ID of the project."),
            _c("person_key", "text", person_key_comment,
               key("coalesce(src.email_trimmed_lowercased, src.email)")),
            _c("first_name", "text", "Submitter's first name."),
            _c("last_name", "text", "Submitter's last name."),
            _c("ysws_name", "text", "YSWS program name."),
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
            _c("age_when_approved", "text", "Age when the project was approved."),
            _c("birth_year", "integer", "Year of birth (the full birthday is not exposed).",
               "extract(year from src.birthday)"),
            _c("state_province", "text", "State or province the submitter entered."),
            _c("state", "text", "State, as normalized in the base."),
            _c("country", "text", "Country the submitter entered."),
            _c("geocoded_country", "text", "Country from geocoding."),
            _c("geocoded_country_code", "text", "Country code from geocoding."),
            _c("description", "text", "Project description."),
            _c("playable_url", "text", "Demo URL."),
            _c("code_url", "text", "Code repository URL."),
            _c("github_username", "text", "Submitter's GitHub username."),
            _c("repo_language", "text", "Main repository language."),
            _c("repo_star_count", "double precision", "Repository stars."),
            _c("how_did_you_hear_about_this", "text", "How the submitter heard about the program."),
            _c("what_are_we_doing_well", "text", "Submitter feedback: what we do well."),
            _c("how_can_we_improve", "text", "Submitter feedback: how to improve."),
        ),
    )
    programs = Relation(
        name="ysws_programs",
        kind="function",
        source="base_airtable_unified_ysws_projects_db.ysws_programs",
        comment="YSWS programs from the Unified YSWS Projects DB: names, dates and project counts (no finances).",
        columns=(
            _c("record_id", "text", "Airtable record ID (ysws_approved_projects.ysws_program_record_ids)."),
            _c("name", "text", "Program name."),
            _c("start_date", "date", "Start date."),
            _c("end_date", "date", "End date."),
            _c("unlisted", "boolean", "True for unlisted programs."),
            _c("website_url", "text", "Program website."),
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


# --- Bookkeeping -----------------------------------------------------------------------

def ensure_table(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SCOPES_TABLE,))
        if cur.fetchone()[0]:
            conn.commit()
            return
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
    conn.commit()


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


def rebuild_statements(cur: Any, scope: LimitedScope, owner: str) -> list[sql.Composable]:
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


def grant_statements(scope: LimitedScope) -> list[sql.Composable]:
    """Idempotent grants: USAGE, SELECT on the views, EXECUTE on the functions."""
    role, schema = _id(scope.role), _id(scope.schema)
    out = [sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema, role)]
    for r in scope.relations:
        out.append(sql.SQL("GRANT SELECT ON {}.{} TO {}").format(schema, _id(r.name), role))
        if r.kind == "function":
            fn = sql.SQL("{}.{}()").format(schema, _id(r.function_name))
            out.append(sql.SQL("GRANT EXECUTE ON FUNCTION {} TO {}, {}").format(fn, role, _id(FULL_READERS_ROLE)))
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


def apply_scope(conn: Any, scope: LimitedScope, *, owner: str = OWNER_ROLE, login: str = LOGIN_ROLE) -> ScopeReport:
    """Create or repair one scope in one transaction, check it, and record the result."""
    report = ScopeReport(scope.name, "failed")
    try:
        with conn.cursor() as cur:
            for stmt in _ensure_role_statements(cur, scope, login):
                cur.execute(stmt)
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(_id(scope.schema)))
            if needs_rebuild(cur, scope):
                for stmt in rebuild_statements(cur, scope, owner):
                    cur.execute(stmt)
                report.rebuilt = True
            drift = drift_statements(cur, scope, login)
            for stmt in drift:
                cur.execute(stmt)
            report.revoked = len(drift)
            for stmt in grant_statements(scope):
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
    owner: str = OWNER_ROLE,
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
            report = apply_scope(conn, scope, owner=owner, login=login)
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
