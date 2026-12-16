"""Reconcile per-person Postgres roles with Orchard and Airtable access.

The model, which survives Orchard's table swaps and Airtable's new tables
because it never relies on row-level security on the mirrored tables:

* ``hc_warehouse_scoped_select`` (NOLOGIN) has ``SELECT`` on every table in
  every ``base_orchard_*`` and ``base_airtable_*`` schema, and default
  privileges so the owner's new tables there get it too. It has no ``USAGE``
  on any of those schemas, so on its own it reads none of them. It may hold
  ``USAGE`` on a shared schema (``marts_timeline``), which that schema's owner
  grants (``orpheus_engine/timeline/install.py``): every person reads it.
* ``wh_u_<sha256(lower(trim(email)))[:16]>`` (NOLOGIN, INHERIT), one per
  person, is a member of ``hc_warehouse_scoped_select`` and has ``USAGE`` on
  only that person's schemas (and, through the select role, the shared ones). The name never holds an email: ``pg_roles`` is
  readable by every login.
* ``hc_warehouse_mcp_scoped`` (LOGIN, NOINHERIT) holds every ``wh_u_*`` role
  ``WITH INHERIT FALSE, SET TRUE``: it reads nothing as itself, and
  warehouse-mcp runs ``SET LOCAL ROLE wh_u_<hash>`` in each transaction.

A schema that is dropped and recreated loses its ``USAGE`` grants, so it is
closed to everyone until the next reconcile grants it again.

Who may read what comes only from ``ops.permission_effective_grants``:

* Orchard ``database`` grants from ``project_member`` or ``org_admin`` (never
  ``org_membership``, never the ``guest`` role), through their
  ``target_schema``;
* Airtable ``base`` grants from ``base_collaborator``,
  ``workspace_collaborator`` or ``group_workspace_collaborator``, through
  ``ops.airtable_sync_state`` (``base_id`` to ``target_schema``). Interface,
  invite link, share link, pending invite and enterprise grants never count;
* only real email principals, and only schemas that exist and match the
  source's own prefix.

A run fails without applying anything (``upstream_stale:<source>``) unless both
the Orchard and the Airtable permission sync finished a full ``ok`` run
(``org_scope`` NULL) within ``PERMISSION_SYNC_MAX_AGE``:
``ops.permission_effective_grants`` would still hold grants revoked since. It
never drops roles for that; warehouse-mcp refuses scoped callers once the last
successful reconcile is too old.

Each run, under an advisory lock, computes the desired roles and grants,
diffs them against the live catalog, applies the difference, checks that a
second plan is empty, and records the result in
``ops.warehouse_access_person_schemas`` and
``ops.warehouse_access_reconcile_runs`` for warehouse-mcp to read.

Standard library plus psycopg2 only.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Callable, Iterable, Mapping

from psycopg2 import errors, sql

from orpheus_engine.warehouse_catalog import HIDDEN_SCHEMAS

OWNER_ROLE = "hc_warehouse_dagster"
SELECT_ROLE = "hc_warehouse_scoped_select"
LOGIN_ROLE = "hc_warehouse_mcp_scoped"
# Read by every person's role through the select role's USAGE, which the schema's
# owner (hc_warehouse_ops, not this job) grants. The job never grants it per person.
SHARED_SCHEMAS: tuple[str, ...] = ("marts_timeline",)

PERSON_SCHEMAS_TABLE = "ops.warehouse_access_person_schemas"
RUNS_TABLE = "ops.warehouse_access_reconcile_runs"

ROLE_PREFIX = "wh_u_"
ROLE_RE = re.compile(r"^wh_u_[0-9a-f]{16}$")
# A role name pattern for SQL: every wh_u_ role, even a malformed one, is ours to manage.
ROLE_SQL_LIKE = r"wh\_u\_%"

ORCHARD = "orchard"
AIRTABLE = "airtable"
ORCHARD_GRANT_SOURCES = ("project_member", "org_admin")
ORCHARD_EXCLUDED_ROLES = ("guest",)
AIRTABLE_GRANT_SOURCES = ("base_collaborator", "workspace_collaborator", "group_workspace_collaborator")
SCHEMA_PREFIX = {ORCHARD: "base_orchard_", AIRTABLE: "base_airtable_"}
# The permission syncs that fill ops.permission_effective_grants. A reconcile fails
# unless each finished ``ok`` within PERMISSION_SYNC_MAX_AGE.
UPSTREAM_SOURCES: tuple[str, ...] = (ORCHARD, AIRTABLE)
PERMISSION_SYNC_RUNS_TABLE = "ops.permission_sync_runs"
PERMISSION_SYNC_MAX_AGE = timedelta(hours=2)
UPSTREAM_STALE_PREFIX = "upstream_stale:"
MANAGED_SCHEMA_RE = re.compile(r"^base_(orchard|airtable)_[a-z0-9_]+$")
MANAGED_SCHEMA_SQL_RE = "^base_(orchard|airtable)_[a-z0-9_]+$"
# Defence in depth: never grant these, whatever a row says.
DENIED_SCHEMAS = frozenset(HIDDEN_SCHEMAS) | {"base_hcb", "base_slack", "public"}
# Extensions whose functions in public may stay executable by PUBLIC. Any other
# PUBLIC-executable function outside pg_catalog in a PUBLIC-usable schema fails
# check_prerequisites: a SECURITY INVOKER helper reading information_schema would
# expose table and column names from every mirrored schema through hc_warehouse_scoped_select.
ALLOWED_PUBLIC_FUNCTION_EXTENSIONS: frozenset[str] = frozenset({
    "pgcrypto",
    "rowhash",
    "xxhash",
})

# A plain address: no colon (invite_link:…, group:…, user:…, public:share_link) and no spaces.
EMAIL_RE = re.compile(
    r"^[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)+$"
)

TABLE_RELKINDS = ("r", "p", "v", "m", "f")
GRANT_BATCH = 500
SESSION_OPTIONS = "-c lock_timeout=10000 -c statement_timeout=300000"


@dataclass(frozen=True)
class AccessConfig:
    owner_role: str = OWNER_ROLE
    select_role: str = SELECT_ROLE
    login_role: str = LOGIN_ROLE
    shared_schemas: tuple[str, ...] = SHARED_SCHEMAS


def normalize_email(value: Any) -> str:
    return str(value or "").strip().lower()


def role_name_for(email: str) -> str:
    """``wh_u_`` and the first 16 hex digits of sha256(lower(trim(email)))."""
    return ROLE_PREFIX + hashlib.sha256(normalize_email(email).encode("utf-8")).hexdigest()[:16]


def is_person_email(value: str) -> bool:
    return bool(EMAIL_RE.match(value))


def lock_key() -> int:
    digest = hashlib.sha256(b"warehouse_access:reconcile").digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def _ddl_lock_key() -> int:
    digest = hashlib.sha256(b"warehouse_access:ddl").digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


# --- Desired state ------------------------------------------------------------------

# One row per (source, principal, schema) that passes the grant-type allow-list. The
# principal and schema are checked again in Python (``compute_desired``).
DESIRED_ROWS_SQL = """
SELECT 'orchard' AS source, lower(trim(g.principal_email)) AS email, g.target_schema
FROM ops.permission_effective_grants g
WHERE g.source_system = 'orchard'
  AND g.resource_type = 'database'
  AND g.grant_source = ANY(%(orchard_sources)s)
  AND lower(coalesce(g.role, '')) <> ALL(%(orchard_excluded_roles)s)
  AND g.target_schema IS NOT NULL
UNION
SELECT 'airtable', lower(trim(g.principal_email)), s.target_schema
FROM ops.permission_effective_grants g
JOIN (
    SELECT DISTINCT base_id, target_schema
    FROM ops.airtable_sync_state
    WHERE target_schema IS NOT NULL
) s ON s.base_id = g.resource_id
WHERE g.source_system = 'airtable'
  AND g.resource_type = 'base'
  AND g.grant_source = ANY(%(airtable_sources)s)
"""

DESIRED_PARAMS = {
    "orchard_sources": list(ORCHARD_GRANT_SOURCES),
    "orchard_excluded_roles": list(ORCHARD_EXCLUDED_ROLES),
    "airtable_sources": list(AIRTABLE_GRANT_SOURCES),
}


@dataclass
class DesiredState:
    # email -> schemas
    people: dict[str, frozenset[str]]
    stats: dict[str, int] = field(default_factory=dict)

    def roles(self) -> dict[str, frozenset[str]]:
        """role name -> schemas."""
        return {role_name_for(email): schemas for email, schemas in self.people.items()}


def compute_desired(rows: Iterable[tuple[str, str, str]], live_schemas: Iterable[str]) -> DesiredState:
    """Every person's schemas from allow-listed grant rows ``(source, email, schema)``.

    Drops principals that are not plain emails, schemas outside the source's own
    prefix or on the deny list, and schemas missing from Postgres.
    """
    live = set(live_schemas)
    stats = {
        "rows_matched": 0,
        "rows_rejected_principal": 0,
        "rows_rejected_schema_pattern": 0,
        "rows_rejected_schema_missing": 0,
    }
    people: dict[str, set[str]] = {}
    for source, raw_email, schema in rows:
        email = normalize_email(raw_email)
        schema = str(schema or "")
        if not is_person_email(email):
            stats["rows_rejected_principal"] += 1
            continue
        prefix = SCHEMA_PREFIX.get(source)
        if (
            prefix is None
            or not schema.startswith(prefix)
            or not MANAGED_SCHEMA_RE.match(schema)
            or schema in DENIED_SCHEMAS
        ):
            stats["rows_rejected_schema_pattern"] += 1
            continue
        if schema not in live:
            stats["rows_rejected_schema_missing"] += 1
            continue
        stats["rows_matched"] += 1
        people.setdefault(email, set()).add(schema)
    by_role: dict[str, str] = {}
    for email in people:
        role = role_name_for(email)
        if role in by_role:
            raise RuntimeError(f"two principals hash to the role {role}; widen the hash")
        by_role[role] = email
    state = DesiredState({email: frozenset(schemas) for email, schemas in people.items()}, stats)
    stats["people"] = len(state.people)
    stats["schemas"] = len(set().union(*state.people.values())) if state.people else 0
    return state


def load_desired(conn: Any, live_schemas: Iterable[str]) -> DesiredState:
    with conn.cursor() as cur:
        cur.execute(DESIRED_ROWS_SQL, DESIRED_PARAMS)
        rows = cur.fetchall()
    state = compute_desired(rows, live_schemas)
    state.stats["rows_scanned"] = len(rows)
    return state


# --- Live state ---------------------------------------------------------------------

@dataclass
class LiveState:
    managed_schemas: set[str]
    shared_present: set[str]
    # role -> (canlogin, inherit, has another power such as SUPERUSER)
    roles: dict[str, tuple[bool, bool, bool]]
    # wh_u role -> (admin, inherit, set) of its membership in the select role
    select_memberships: dict[str, tuple[bool, bool, bool]]
    # wh_u role -> (admin, inherit, set) of the login's membership in it
    login_memberships: dict[str, tuple[bool, bool, bool]]
    # (granted role, member) pairs touching a wh_u role that are neither of the above
    other_memberships: set[tuple[str, str]]
    # role (wh_u, select or login) -> {schema: {privileges}}
    schema_privileges: dict[str, dict[str, set[str]]]
    # (role, schema, relation) relation grants held directly by a wh_u or the login role
    relation_grants: set[tuple[str, str, str]]
    # managed schemas where PUBLIC holds a schema privilege
    public_schema_privileges: dict[str, set[str]]


def load_live_schemas(cur: Any, config: AccessConfig) -> tuple[set[str], set[str]]:
    cur.execute(
        "SELECT nspname FROM pg_namespace WHERE nspname ~ %s OR nspname = ANY(%s)",
        (MANAGED_SCHEMA_SQL_RE, list(config.shared_schemas)),
    )
    names = {r[0] for r in cur.fetchall()}
    shared = {n for n in names if n in config.shared_schemas}
    managed = {n for n in names - shared if n not in DENIED_SCHEMAS}
    return managed, shared


def load_live(conn: Any, config: AccessConfig) -> LiveState:
    with conn.cursor() as cur:
        managed, shared = load_live_schemas(cur, config)
        cur.execute(
            """
            SELECT rolname, rolcanlogin, rolinherit,
                   rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
            FROM pg_roles WHERE rolname LIKE %s
            """,
            (ROLE_SQL_LIKE,),
        )
        roles = {r[0]: (r[1], r[2], r[3]) for r in cur.fetchall()}
        cur.execute(
            """
            SELECT g.rolname, u.rolname, m.admin_option, m.inherit_option, m.set_option
            FROM pg_auth_members m
            JOIN pg_roles g ON g.oid = m.roleid
            JOIN pg_roles u ON u.oid = m.member
            WHERE (g.rolname LIKE %(like)s OR u.rolname LIKE %(like)s)
              -- A CREATEROLE login holds ADMIN on each role it creates: how it manages them.
              -- The owner too, so a dry run from another login sees the same plan.
              AND u.rolname <> current_user AND u.rolname <> %(owner)s
            """,
            {"like": ROLE_SQL_LIKE, "owner": config.owner_role},
        )
        select_m: dict[str, tuple[bool, bool, bool]] = {}
        login_m: dict[str, tuple[bool, bool, bool]] = {}
        other: set[tuple[str, str]] = set()
        for granted, member, admin, inherit, set_ in cur.fetchall():
            if granted == config.select_role and member.startswith(ROLE_PREFIX):
                select_m[member] = (admin, inherit, set_)
            elif member == config.login_role and granted.startswith(ROLE_PREFIX):
                login_m[granted] = (admin, inherit, set_)
            else:
                other.add((granted, member))
        cur.execute(
            """
            SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(a.grantee) END,
                   n.nspname, a.privilege_type
            FROM pg_namespace n, aclexplode(n.nspacl) a
            WHERE a.grantee = 0
               OR pg_get_userbyid(a.grantee) LIKE %(like)s
               OR pg_get_userbyid(a.grantee) IN (%(select)s, %(login)s)
            """,
            {"like": ROLE_SQL_LIKE, "select": config.select_role, "login": config.login_role},
        )
        schema_privs: dict[str, dict[str, set[str]]] = {}
        public_privs: dict[str, set[str]] = {}
        for grantee, schema, privilege in cur.fetchall():
            if grantee == "PUBLIC":
                if schema in managed or schema in shared:
                    public_privs.setdefault(schema, set()).add(privilege)
                continue
            schema_privs.setdefault(grantee, {}).setdefault(schema, set()).add(privilege)
        cur.execute(
            """
            SELECT DISTINCT pg_get_userbyid(a.grantee), n.nspname, c.relname
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(c.relacl) a
            WHERE c.relacl IS NOT NULL
              AND (pg_get_userbyid(a.grantee) LIKE %(like)s OR pg_get_userbyid(a.grantee) = %(login)s)
            """,
            {"like": ROLE_SQL_LIKE, "login": config.login_role},
        )
        relation_grants = {(r[0], r[1], r[2]) for r in cur.fetchall()}
    conn.rollback()
    return LiveState(
        managed_schemas=managed,
        shared_present=shared,
        roles=roles,
        select_memberships=select_m,
        login_memberships=login_m,
        other_memberships=other,
        schema_privileges=schema_privs,
        relation_grants=relation_grants,
        public_schema_privileges=public_privs,
    )


# --- Plan ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Change:
    kind: str
    role: str
    statement: sql.Composable
    schema: str | None = None
    # (role, schema) pairs one statement covers: USAGE grants and revokes go one
    # statement per schema, so a first run is about 1,600 statements, not 120,000.
    pairs: int = 1


# Roles per GRANT or REVOKE statement.
ROLES_PER_STATEMENT = 500


def _id(name: str) -> sql.Identifier:
    return sql.Identifier(name)


def _grouped(kind: str, template: str, pairs: Mapping[str, set[str]]) -> list[Change]:
    out = []
    for schema in sorted(pairs):
        roles = sorted(pairs[schema])
        for i in range(0, len(roles), ROLES_PER_STATEMENT):
            chunk = roles[i:i + ROLES_PER_STATEMENT]
            out.append(Change(
                kind, chunk[0],
                sql.SQL(template).format(_id(schema), sql.SQL(", ").join(_id(r) for r in chunk)),
                schema, len(chunk),
            ))
    return out


def plan_role_changes(desired_roles: Mapping[str, frozenset[str]], live: LiveState, config: AccessConfig) -> list[Change]:
    """Statements that bring roles, memberships and schema USAGE to the desired state.

    Order matters only for stale roles: strip every grant, then drop the role.
    """
    changes: list[Change] = []
    select_role, login_role = _id(config.select_role), _id(config.login_role)
    revoke_pairs: dict[str, set[str]] = {}
    grant_pairs: dict[str, set[str]] = {}

    # The select and login roles must never hold a schema privilege of their own:
    # every person's role inherits the select role. The one exception is USAGE on a
    # shared schema for the select role, which its owner grants so everyone reads it.
    for holder in (config.select_role, config.login_role):
        for schema, privileges in sorted(live.schema_privileges.get(holder, {}).items()):
            if holder == config.select_role and schema in live.shared_present and privileges == {"USAGE"}:
                continue
            changes.append(Change(
                "revoke_holder_schema", holder,
                sql.SQL("REVOKE ALL ON SCHEMA {} FROM {}").format(_id(schema), _id(holder)), schema,
            ))
    for schema in sorted(live.public_schema_privileges):
        changes.append(Change(
            "revoke_public_schema", "PUBLIC",
            sql.SQL("REVOKE ALL ON SCHEMA {} FROM PUBLIC").format(_id(schema)), schema,
        ))

    for role in sorted(desired_roles):
        # Shared schemas come through the select role; a person's own grant there is not ours.
        want = set(desired_roles[role]) - live.shared_present
        r = _id(role)
        attrs = live.roles.get(role)
        if attrs is None:
            changes.append(Change(
                "create_role", role,
                sql.SQL(
                    "CREATE ROLE {} NOLOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE "
                    "NOREPLICATION NOBYPASSRLS"
                ).format(r),
            ))
        elif attrs != (False, True, False):
            changes.append(Change(
                "fix_role_attributes", role,
                sql.SQL(
                    "ALTER ROLE {} NOLOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE "
                    "NOREPLICATION NOBYPASSRLS"
                ).format(r),
            ))
        if (live.select_memberships.get(role) or (False,))[0]:
            changes.append(Change(
                "revoke_select_admin", role,
                sql.SQL("REVOKE ADMIN OPTION FOR {} FROM {}").format(select_role, r),
            ))
        if (live.login_memberships.get(role) or (False,))[0]:
            changes.append(Change(
                "revoke_login_admin", role,
                sql.SQL("REVOKE ADMIN OPTION FOR {} FROM {}").format(r, login_role),
            ))
        if live.select_memberships.get(role) != (False, True, False):
            changes.append(Change(
                "grant_select_membership", role,
                sql.SQL("GRANT {} TO {} WITH ADMIN FALSE, INHERIT TRUE, SET FALSE").format(select_role, r),
            ))
        if live.login_memberships.get(role) != (False, False, True):
            changes.append(Change(
                "grant_login_membership", role,
                sql.SQL("GRANT {} TO {} WITH ADMIN FALSE, INHERIT FALSE, SET TRUE").format(r, login_role),
            ))
        have = {s: p for s, p in live.schema_privileges.get(role, {}).items() if s not in live.shared_present}
        for schema in set(have) - want:
            revoke_pairs.setdefault(schema, set()).add(role)
        for schema in want & set(have):
            if have[schema] != {"USAGE"}:  # CREATE too: revoke all, then grant USAGE again
                revoke_pairs.setdefault(schema, set()).add(role)
                grant_pairs.setdefault(schema, set()).add(role)
        for schema in want - set(have):
            grant_pairs.setdefault(schema, set()).add(role)

    stale = sorted(set(live.roles) - set(desired_roles))
    for role in stale:
        for schema in live.schema_privileges.get(role, {}):
            revoke_pairs.setdefault(schema, set()).add(role)
    changes += _grouped("revoke_usage", "REVOKE ALL ON SCHEMA {} FROM {}", revoke_pairs)
    changes += _grouped("grant_usage", "GRANT USAGE ON SCHEMA {} TO {}", grant_pairs)

    # Relation grants held directly by a person's role or the login are never ours.
    for holder, schema, relation in sorted(live.relation_grants):
        changes.append(Change(
            "revoke_relation", holder,
            sql.SQL("REVOKE ALL ON TABLE {}.{} FROM {}").format(_id(schema), _id(relation), _id(holder)),
            schema,
        ))
    for granted, member in sorted(live.other_memberships):
        changes.append(Change(
            "revoke_other_membership", member,
            sql.SQL("REVOKE {} FROM {}").format(_id(granted), _id(member)),
        ))

    for role in stale:
        r = _id(role)
        if role in live.select_memberships:
            changes.append(Change("revoke_select_membership", role, sql.SQL("REVOKE {} FROM {}").format(select_role, r)))
        if role in live.login_memberships:
            changes.append(Change("revoke_login_membership", role, sql.SQL("REVOKE {} FROM {}").format(r, login_role)))
        changes.append(Change("drop_role", role, sql.SQL("DROP ROLE {}").format(r)))
    return changes


@dataclass(frozen=True)
class GrantGap:
    kind: str  # table_select, function_execute, default_tables, default_functions
    schema: str
    name: str | None
    statement: sql.Composable
    pairs: int = 1


def load_select_gaps(
    conn: Any, live: LiveState, config: AccessConfig, *, actor: str | None = None
) -> tuple[list[GrantGap], int]:
    """What the select role lacks in managed and shared schemas, and how many
    relations it lacks but ``actor`` (default: this login) cannot grant (another owner)."""
    schemas = sorted(live.managed_schemas | live.shared_present)
    gaps: list[GrantGap] = []
    if not schemas:
        return gaps, 0
    select_role, owner = _id(config.select_role), _id(config.owner_role)
    with conn.cursor() as cur:
        # Before provisioning (a dry run) the select role does not exist: it lacks everything.
        cur.execute("SELECT to_regrole(%s) IS NOT NULL", (config.select_role,))
        role_exists = cur.fetchone()[0]
        if actor is None:
            cur.execute("SELECT current_user")
            actor_name = cur.fetchone()[0]
        else:
            actor_name = actor
        table_lacks = "NOT has_table_privilege(%(role)s, c.oid, 'SELECT')" if role_exists else "true"
        function_lacks = "NOT has_function_privilege(%(role)s, p.oid, 'EXECUTE')" if role_exists else "true"
        cur.execute(
            f"""
            SELECT n.nspname, c.relname, pg_has_role(%(actor)s::regrole, c.relowner, 'USAGE')
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ANY(%(schemas)s) AND c.relkind = ANY(%(kinds)s)
              AND {table_lacks}
            ORDER BY 1, 2
            """,
            {"schemas": schemas, "kinds": list(TABLE_RELKINDS), "role": config.select_role, "actor": actor_name},
        )
        ungrantable = 0
        missing: dict[str, list[str]] = {}
        for schema, relation, can_grant in cur.fetchall():
            if not can_grant:
                ungrantable += 1
                continue
            missing.setdefault(schema, []).append(relation)
        # One statement per schema (in chunks), as with USAGE.
        for schema, relations in sorted(missing.items()):
            for i in range(0, len(relations), ROLES_PER_STATEMENT):
                chunk = relations[i:i + ROLES_PER_STATEMENT]
                gaps.append(GrantGap(
                    "table_select", schema, chunk[0],
                    sql.SQL("GRANT SELECT ON TABLE {} TO {}").format(
                        sql.SQL(", ").join(sql.SQL("{}.{}").format(_id(schema), _id(r)) for r in chunk),
                        select_role,
                    ),
                    len(chunk),
                ))
        shared = sorted(live.shared_present)
        if shared:
            cur.execute(
                f"""
                SELECT n.nspname, p.oid::regprocedure::text, pg_has_role(%(actor)s::regrole, p.proowner, 'USAGE')
                FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = ANY(%(schemas)s) AND p.prokind IN ('f', 'p')
                  AND {function_lacks}
                ORDER BY 1, 2
                """,
                {"schemas": shared, "role": config.select_role, "actor": actor_name},
            )
            for schema, signature, can_grant in cur.fetchall():
                if not can_grant:
                    ungrantable += 1
                    continue
                # regprocedure text is already a quoted, schema-qualified signature.
                gaps.append(GrantGap(
                    "function_execute", schema, signature,
                    sql.SQL("GRANT EXECUTE ON ROUTINE {} TO {}").format(sql.SQL(signature), select_role),
                ))
        cur.execute(
            """
            SELECT n.nspname, d.defaclobjtype
            FROM pg_default_acl d
            JOIN pg_namespace n ON n.oid = d.defaclnamespace, aclexplode(d.defaclacl) a
            WHERE d.defaclrole = to_regrole(%(owner)s) AND n.nspname = ANY(%(schemas)s)
              AND a.grantee = to_regrole(%(role)s)
              AND a.privilege_type IN ('SELECT', 'EXECUTE')
            """,
            {"owner": config.owner_role, "schemas": schemas, "role": config.select_role},
        )
        have = {(r[0], r[1]) for r in cur.fetchall()}
    conn.rollback()
    for schema in schemas:
        if (schema, "r") not in have:
            gaps.append(GrantGap(
                "default_tables", schema, None,
                sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA {} GRANT SELECT ON TABLES TO {}").format(
                    owner, _id(schema), select_role
                ),
            ))
        if schema in live.shared_present and (schema, "f") not in have:
            gaps.append(GrantGap(
                "default_functions", schema, None,
                sql.SQL("ALTER DEFAULT PRIVILEGES FOR ROLE {} IN SCHEMA {} GRANT EXECUTE ON ROUTINES TO {}").format(
                    owner, _id(schema), select_role
                ),
            ))
    return gaps, ungrantable


# --- Bookkeeping tables ---------------------------------------------------------------

def ensure_tables(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
            (PERSON_SCHEMAS_TABLE, RUNS_TABLE),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (_ddl_lock_key(),))
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {PERSON_SCHEMAS_TABLE} (
                principal_email TEXT PRIMARY KEY,
                role_name TEXT NOT NULL UNIQUE,
                allowed_schemas TEXT[] NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            COMMENT ON TABLE {PERSON_SCHEMAS_TABLE} IS
                'One row per person with scoped warehouse access: their wh_u_ role and the schemas it may read. Written by warehouse_access_reconcile_job.';
            CREATE TABLE IF NOT EXISTS {RUNS_TABLE} (
                run_id UUID PRIMARY KEY,
                started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                finished_at TIMESTAMPTZ,
                status TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed', 'skipped', 'abandoned')),
                stats JSONB,
                error TEXT
            );
            CREATE INDEX IF NOT EXISTS warehouse_access_reconcile_runs_started_idx
                ON {RUNS_TABLE} (started_at DESC);
            COMMENT ON TABLE {RUNS_TABLE} IS
                'One row per warehouse_access_reconcile_job run. The latest success says how fresh the scoped roles are.';
            """
        )
    conn.commit()


def _sync_person_schemas(cur: Any, desired: DesiredState) -> int:
    """Make the table match ``desired``; returns rows inserted, changed or deleted."""
    cur.execute(f"SELECT principal_email, role_name, allowed_schemas FROM {PERSON_SCHEMAS_TABLE}")
    have = {r[0]: (r[1], sorted(r[2])) for r in cur.fetchall()}
    want = {email: (role_name_for(email), sorted(schemas)) for email, schemas in desired.people.items()}
    changed = 0
    for email in sorted(set(have) - set(want)):
        cur.execute(f"DELETE FROM {PERSON_SCHEMAS_TABLE} WHERE principal_email = %s", (email,))
        changed += 1
    for email, (role, schemas) in sorted(want.items()):
        if have.get(email) == (role, schemas):
            continue
        cur.execute(
            f"""
            INSERT INTO {PERSON_SCHEMAS_TABLE} (principal_email, role_name, allowed_schemas, updated_at)
            VALUES (%s, %s, %s, NOW())
            ON CONFLICT (principal_email) DO UPDATE SET
                role_name = EXCLUDED.role_name,
                allowed_schemas = EXCLUDED.allowed_schemas,
                updated_at = NOW()
            """,
            (email, role, schemas),
        )
        changed += 1
    return changed


# --- Run ----------------------------------------------------------------------------

@dataclass
class ReconcileReport:
    run_id: str
    status: str
    stats: dict[str, Any] = field(default_factory=dict)
    error: str | None = None

    @property
    def changes(self) -> int:
        return int(self.stats.get("changes", 0))


class PrerequisiteError(RuntimeError):
    """A role the reconcile needs is missing, or this login cannot act for it."""


class UpstreamStaleError(RuntimeError):
    """A permission sync has not finished ``ok`` recently; its message is the recorded error."""

    def __init__(self, sources: Iterable[str]):
        self.sources = list(sources)
        super().__init__(UPSTREAM_STALE_PREFIX + ",".join(self.sources))


# Ages from the database clock, the same clock the syncs stamp finished_at with.
# Only full runs count: a run scoped to some orgs or workspaces (org_scope set)
# leaves every other grant as old as before.
PERMISSION_SYNC_AGES_SQL = f"""
SELECT source_system, now() - max(finished_at)
FROM {PERMISSION_SYNC_RUNS_TABLE}
WHERE status = 'ok' AND finished_at IS NOT NULL AND org_scope IS NULL AND source_system = ANY(%s)
GROUP BY source_system
"""


def stale_upstream_sources(
    ages: Mapping[str, timedelta | None], max_age: timedelta = PERMISSION_SYNC_MAX_AGE
) -> list[str]:
    """Sources in ``UPSTREAM_SOURCES`` order whose newest ``ok`` run is missing or older than ``max_age``."""
    return [s for s in UPSTREAM_SOURCES if ages.get(s) is None or ages[s] > max_age]


def load_permission_sync_ages(conn: Any) -> dict[str, timedelta | None]:
    """How long ago each upstream permission sync last finished ``ok`` (None: never, or no table)."""
    ages: dict[str, timedelta | None] = {s: None for s in UPSTREAM_SOURCES}
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (PERMISSION_SYNC_RUNS_TABLE,))
        if cur.fetchone()[0]:
            cur.execute(PERMISSION_SYNC_AGES_SQL, (list(UPSTREAM_SOURCES),))
            for source, age in cur.fetchall():
                ages[source] = age
    conn.rollback()
    return ages


UNEXPECTED_PUBLIC_FUNCTIONS_SQL = """
SELECT n.nspname, p.oid::regprocedure::text, e.extname
FROM pg_proc p
JOIN pg_namespace n ON n.oid = p.pronamespace
LEFT JOIN pg_depend d
  ON d.classid = 'pg_proc'::regclass
 AND d.objid = p.oid
 AND d.deptype = 'e'
LEFT JOIN pg_extension e ON e.oid = d.refobjid
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND has_schema_privilege('public', n.oid, 'USAGE')
  AND has_function_privilege('public', p.oid, 'EXECUTE')
ORDER BY n.nspname, p.oid::regprocedure::text
"""


def find_unexpected_public_functions(
    cur: Any,
    allowed_extensions: frozenset[str] = ALLOWED_PUBLIC_FUNCTION_EXTENSIONS,
) -> list[tuple[str, str, str | None]]:
    """PUBLIC-executable routines outside pg_catalog in PUBLIC-usable schemas,
    excluding allow-listed extensions installed in ``public``."""
    cur.execute(UNEXPECTED_PUBLIC_FUNCTIONS_SQL)
    unexpected: list[tuple[str, str, str | None]] = []
    for schema, signature, extname in cur.fetchall():
        if schema == "public" and extname in allowed_extensions:
            continue
        unexpected.append((schema, signature, extname))
    return unexpected


def check_prerequisites(conn: Any, config: AccessConfig) -> list[str]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT r.rolname, r.rolcanlogin, r.rolinherit,
                   pg_has_role(current_user, r.oid, 'MEMBER')
            FROM pg_roles r WHERE r.rolname = ANY(%s)
            """,
            ([config.owner_role, config.select_role, config.login_role],),
        )
        found = {r[0]: r[1:] for r in cur.fetchall()}
        cur.execute(
            "SELECT rolsuper, rolcreaterole FROM pg_roles WHERE rolname = current_user"
        )
        is_super, can_create = cur.fetchone()
        cur.execute(
            """
            SELECT EXISTS (
                SELECT FROM pg_auth_members m
                WHERE m.roleid = to_regrole(%s) AND m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)
                  AND m.admin_option
            )
            """,
            (config.select_role,),
        )
        admin_on_select = cur.fetchone()[0]
        unexpected_public_fns = find_unexpected_public_functions(cur)
    conn.rollback()
    problems = []
    for role in (config.owner_role, config.select_role, config.login_role):
        if role not in found:
            problems.append(f"role {role} does not exist")
    if config.owner_role in found and not found[config.owner_role][2]:
        problems.append(f"this login cannot act for {config.owner_role} (default privileges)")
    if config.login_role in found and found[config.login_role][1]:
        problems.append(f"{config.login_role} has INHERIT; it must be NOINHERIT")
    if config.select_role in found and found[config.select_role][0]:
        problems.append(f"{config.select_role} can log in; it must be NOLOGIN")
    if not is_super:
        if not can_create:
            problems.append("this login lacks CREATEROLE")
        if config.select_role in found and not admin_on_select:
            problems.append(f"this login lacks ADMIN OPTION on {config.select_role}")
    if unexpected_public_fns:
        sample = ", ".join(sig for _, sig, _ in unexpected_public_fns[:5])
        suffix = f" (+{len(unexpected_public_fns) - 5} more)" if len(unexpected_public_fns) > 5 else ""
        problems.append(
            f"PUBLIC can execute {len(unexpected_public_fns)} non-allowlisted function(s) "
            f"outside pg_catalog in a PUBLIC-usable schema: {sample}{suffix}"
        )
    return problems


def plan(
    conn: Any, config: AccessConfig = AccessConfig(), *, actor: str | None = None
) -> tuple[DesiredState, LiveState, list[Change], list[GrantGap], int]:
    """Read-only: the desired state, the live state, and every change a reconcile would make.

    ``actor`` is the role the reconcile will run as (default: this login), for a
    dry run from another login."""
    live = load_live(conn, config)
    desired = load_desired(conn, live.managed_schemas)
    conn.rollback()
    changes = plan_role_changes(desired.roles(), live, config)
    gaps, ungrantable = load_select_gaps(conn, live, config, actor=actor)
    return desired, live, changes, gaps, ungrantable


def _count(items: Iterable[Any]) -> dict[str, int]:
    """Changes by kind, counting each (role, schema) pair of a grouped statement."""
    out: dict[str, int] = {}
    for item in items:
        out[item.kind] = out.get(item.kind, 0) + getattr(item, "pairs", 1)
    return out


def _record_run_start(conn: Any, run_id: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            UPDATE {RUNS_TABLE} SET status = 'abandoned', finished_at = NOW(),
                   error = COALESCE(error, 'run ended without recording a result; closed by a later run')
            WHERE status = 'running'
            """
        )
        cur.execute(f"INSERT INTO {RUNS_TABLE} (run_id, status) VALUES (%s, 'running')", (run_id,))
    conn.commit()


def _record_run_end(conn: Any, report: ReconcileReport) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"UPDATE {RUNS_TABLE} SET finished_at = NOW(), status = %s, stats = %s::jsonb, error = %s WHERE run_id = %s",
            (report.status, json.dumps(report.stats, sort_keys=True), report.error, report.run_id),
        )
    conn.commit()


def reconcile(
    conn: Any,
    config: AccessConfig = AccessConfig(),
    *,
    run_id: str | None = None,
    log: Callable[[str], None] | None = None,
) -> ReconcileReport:
    """Bring roles and grants to the desired state. Skips if another reconcile holds the lock."""
    log = log or (lambda _msg: None)
    run_id = run_id or str(uuid.uuid4())
    started = time.monotonic()
    conn.rollback()
    ensure_tables(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key(),))
        acquired = bool(cur.fetchone()[0])
    conn.commit()
    if not acquired:
        report = ReconcileReport(run_id, "skipped", {"reason": "another reconcile holds the lock"})
        with conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO {RUNS_TABLE} (run_id, status, finished_at, stats) VALUES (%s, 'skipped', NOW(), %s::jsonb)",
                (run_id, json.dumps(report.stats)),
            )
        conn.commit()
        log("Another warehouse access reconcile holds the lock; skipped.")
        return report
    report = ReconcileReport(run_id, "running")
    try:
        _record_run_start(conn, run_id)
        problems = check_prerequisites(conn, config)
        if problems:
            raise PrerequisiteError("; ".join(problems))
        # 0. Grants revoked upstream while a permission sync is down would stay open:
        #    apply nothing. Existing roles stay; warehouse-mcp refuses scoped callers
        #    once the last success is too old.
        ages = load_permission_sync_ages(conn)
        report.stats["permission_sync_age_seconds"] = {
            s: None if age is None else int(age.total_seconds()) for s, age in ages.items()
        }
        stale = stale_upstream_sources(ages)
        if stale:
            raise UpstreamStaleError(stale)

        # 1. SELECT for the select role first: harmless without USAGE, and the person
        #    grants below then open complete schemas.
        live = load_live(conn, config)
        gaps, ungrantable = load_select_gaps(conn, live, config)
        deferred: list[GrantGap] = []
        with conn.cursor() as cur:
            for i, gap in enumerate(gaps, 1):
                # A table GRANT waits for a sync's ACCESS EXCLUSIVE lock (a swap or
                # TRUNCATE). Past lock_timeout, leave that table for the next run: it
                # stays closed meanwhile, which is safe.
                cur.execute("SAVEPOINT grant_gap")
                try:
                    cur.execute(gap.statement)
                    cur.execute("RELEASE SAVEPOINT grant_gap")
                except (errors.LockNotAvailable, errors.QueryCanceled):
                    cur.execute("ROLLBACK TO SAVEPOINT grant_gap")
                    deferred.append(gap)
                if i % GRANT_BATCH == 0:
                    conn.commit()
        conn.commit()
        deferred_ids = {id(g) for g in deferred}
        applied = [g for g in gaps if id(g) not in deferred_ids]
        log(
            f"Select-role grants: {_count(applied)}; deferred behind a lock: {_count(deferred)}; "
            f"relations owned by another role: {ungrantable}"
        )

        # 2. Roles, memberships, USAGE and the person table, in one transaction.
        live = load_live(conn, config)
        desired = load_desired(conn, live.managed_schemas)
        changes = plan_role_changes(desired.roles(), live, config)
        with conn.cursor() as cur:
            for change in changes:
                cur.execute(change.statement)
            person_rows = _sync_person_schemas(cur, desired)
        conn.commit()
        log(f"Role changes: {_count(changes)}; person rows written: {person_rows}")

        # 3. A second role plan must be empty, or some grant did not take (another
        #    grantor). A select-role gap left over (deferred behind a lock, or a
        #    table created meanwhile) only keeps that table closed until the next run.
        live_after = load_live(conn, config)
        leftover = plan_role_changes(desired.roles(), live_after, config)
        leftover_gaps, _ = load_select_gaps(conn, live_after, config)
        report.stats = {
            **report.stats,
            **desired.stats,
            "managed_schemas": len(live.managed_schemas),
            "shared_schemas_present": sorted(live.shared_present),
            "select_grants": _count(applied),
            "select_grants_pending": _count(leftover_gaps),
            "relations_other_owner": ungrantable,
            "role_changes": _count(changes),
            "person_rows_written": person_rows,
            "changes": sum(_count(applied).values()) + sum(_count(changes).values()),
            "statements": len(applied) + len(changes),
            "leftover_changes": len(leftover),
        }
        if leftover:
            raise RuntimeError(f"role grants did not take after apply: {_count(leftover)}")
        if leftover_gaps:
            log(f"Select-role grants still missing, retried next run: {_count(leftover_gaps)}")
        report.status = "success"
    except Exception as exc:  # noqa: BLE001 - recorded, then re-raised
        conn.rollback()
        report.status = "failed"
        if isinstance(exc, UpstreamStaleError):
            report.error = str(exc)  # upstream_stale:<source>[,<source>]
        else:
            report.error = f"{type(exc).__name__}: {exc}"[:2000]
        raise
    finally:
        report.stats["duration_ms"] = int((time.monotonic() - started) * 1000)
        try:
            _record_run_end(conn, report)
        finally:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key(),))
            conn.commit()
    return report
