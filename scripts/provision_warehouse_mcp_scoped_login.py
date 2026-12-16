#!/usr/bin/env python3
"""Provision and verify hc_warehouse_mcp_scoped, warehouse-mcp's per-person login.

The login reads nothing as itself (NOINHERIT, no pg_read_all_data). It holds
every person's wh_u_<hash> role WITH INHERIT FALSE, SET TRUE, so warehouse-mcp
runs SET LOCAL ROLE wh_u_<hash> per transaction and Postgres limits the
query to that person's schemas. warehouse_access_reconcile_job
(orpheus_engine/defs/warehouse_access/) creates those roles and grants; this
script makes the fixed roles it relies on:

- hc_warehouse_scoped_select (NOLOGIN): SELECT on the mirrored tables, no
  USAGE on their schemas. Each wh_u_ role inherits it. Its only USAGE is on a
  shared schema (marts_timeline), granted by that schema's owner.
- hc_warehouse_mcp_scoped (LOGIN, NOINHERIT), with the same settings and
  connection limit as hc_warehouse_mcp.
- CREATEROLE for the sync login (--owner-role, hc_warehouse_dagster), and
  ADMIN OPTION on hc_warehouse_scoped_select, so the reconcile job can create,
  grant and drop the wh_u_ roles.

Create the roles, or give the login a new password (running this again does that):

    PYTHONPATH=. .venv/bin/python scripts/provision_warehouse_mcp_scoped_login.py \\
        --env-file <file with the current URL> \\
        --render-sql-file <scratch.sql> --write-env-file <staged.env>
    bin/warehouse-admin-psql --reason "create hc_warehouse_mcp_scoped" -f <scratch.sql>

The plaintext password goes only to --write-env-file, with mode 0600, as
WAREHOUSE_MCP_SCOPED_URL. The SQL holds only a SCRAM verifier and turns
statement logging off for its own transaction. Delete the SQL file after
applying it.

The roles and grants only, keeping the password (to repair drift):

    ... --render-grants-sql-file <scratch.sql>

Log in as the login and check it:

    ... --env-file <staged.env> --verify

See the private ops runbook.
"""

from __future__ import annotations

import argparse
import secrets
import sys
from pathlib import Path
from typing import Sequence

import psycopg2
from psycopg2 import errors, sql

from orpheus_engine.defs.warehouse_access.reconcile import (
    LOGIN_ROLE,
    MANAGED_SCHEMA_SQL_RE,
    OWNER_ROLE,
    ROLE_RE,
    SELECT_ROLE,
    SHARED_SCHEMAS,
    find_unexpected_public_functions,
)
from orpheus_engine.warehouse_catalog import HIDDEN_SCHEMAS
from scripts.provision_warehouse_agent_login import (
    LOGINS,
    ROLE_SETTINGS,
    Login,
    _write_private,
    build_login_url,
    hidden_schema_failures,
    render_hidden_schema_revokes,
)
from scripts.provision_warehouse_reader import (
    _parse_env_text,
    _quote_ident,
    _quote_literal,
    _SCRAM_RE,
    _scram_sha256_verifier,
    _update_env_file_content,
)

SOURCE_URL_ENV_VAR = "WAREHOUSE_COOLIFY_URL"
URL_ENV_VAR = "WAREHOUSE_MCP_SCOPED_URL"
# The same pool as hc_warehouse_mcp: warehouse-mcp opens both.
LOGIN = Login(LOGIN_ROLE, connection_limit=LOGINS["mcp"].connection_limit)
NEVER_GRANTED = ("pg_read_all_data", "pg_write_all_data", "pg_read_all_stats")
# Legacy SECURITY INVOKER helpers in public that read information_schema (replaced by describe_schema).
# Scoped roles inherit hc_warehouse_scoped_select's SELECT grants, so EXECUTE for PUBLIC lets them
# list tables and columns in schemas they have no USAGE on.
PUBLIC_HELPER_FUNCTIONS = ("util_schema_markdown", "util_introspect_schema")
MANAGED_LABEL = "a base_orchard_ or base_airtable_ schema"
NO_POWERS = "NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"


def render_public_helper_revokes() -> list[str]:
    """Revoke EXECUTE from PUBLIC on legacy public.* introspection helpers (all overloads, idempotent)."""
    names = ", ".join(_quote_literal(name) for name in PUBLIC_HELPER_FUNCTIONS)
    return [
        "DO $$ DECLARE sig regprocedure; BEGIN",
        "  FOR sig IN",
        "    SELECT p.oid::regprocedure",
        "    FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace",
        f"    WHERE n.nspname = 'public' AND p.proname IN ({names})",
        "      AND has_function_privilege('public', p.oid, 'EXECUTE')",
        "  LOOP",
        "    EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', sig);",
        "  END LOOP;",
        "END $$;",
    ]


def _create_if_missing(role: str) -> list[str]:
    return [
        "DO $$ BEGIN",
        f"  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = {_quote_literal(role)}) THEN",
        f"    CREATE ROLE {_quote_ident(role)};",
        "  END IF;",
        "END $$;",
    ]


def _revoke_predefined(role: str) -> list[str]:
    """Revoke the read-everything roles only where held, so the SQL never warns."""
    return [
        "DO $$ DECLARE r text; BEGIN",
        f"  FOREACH r IN ARRAY ARRAY[{', '.join(_quote_literal(n) for n in NEVER_GRANTED)}] LOOP",
        f"    IF pg_has_role({_quote_literal(role)}, r, 'MEMBER') THEN",
        f"      EXECUTE format('REVOKE %I FROM {_quote_ident(role)}', r);",
        "    END IF;",
        "  END LOOP;",
        "END $$;",
    ]


def render_setup_sql(scram_verifier: str | None, owner_role: str = OWNER_ROLE) -> str:
    """One transaction that creates the roles, or brings existing ones to this state.

    With no verifier, the login keeps its password (and must already exist).
    """
    if scram_verifier is not None and not _SCRAM_RE.match(scram_verifier):
        raise ValueError("scram_verifier must be a SCRAM-SHA-256 verifier string")
    select, login, owner = _quote_ident(SELECT_ROLE), _quote_ident(LOGIN.role), _quote_ident(owner_role)
    lines = ["BEGIN;"]
    if scram_verifier is not None:
        lines += [
            "SET LOCAL log_statement = 'none';",
            "SET LOCAL log_min_duration_statement = -1;",
            "SET LOCAL log_min_error_statement = 'panic';",
        ]
    lines += _create_if_missing(SELECT_ROLE)
    lines.append(f"ALTER ROLE {select} NOLOGIN NOINHERIT {NO_POWERS};")
    lines += _revoke_predefined(SELECT_ROLE)
    if scram_verifier is not None:
        lines += _create_if_missing(LOGIN.role)
    password = f" PASSWORD {_quote_literal(scram_verifier)}" if scram_verifier is not None else ""
    lines.append(
        f"ALTER ROLE {login} LOGIN NOINHERIT {NO_POWERS} CONNECTION LIMIT {LOGIN.connection_limit}{password};"
    )
    lines += _revoke_predefined(LOGIN.role)
    lines += [
        f"ALTER ROLE {login} SET {name} = {_quote_literal(value)};"
        for name, value in LOGIN.role_settings.items()
    ]
    # The reconcile job creates and drops the wh_u_ roles and grants them the select role.
    lines += [
        f"ALTER ROLE {owner} CREATEROLE;",
        f"GRANT {select} TO {owner} WITH ADMIN TRUE, INHERIT FALSE, SET FALSE;",
    ]
    lines += render_hidden_schema_revokes(SELECT_ROLE)
    lines += render_hidden_schema_revokes(LOGIN.role)
    lines += render_public_helper_revokes()
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


# --- Verify ----------------------------------------------------------------------------

def _attribute_failures(cur) -> list[str]:
    cur.execute("SELECT current_user")
    if cur.fetchone()[0] != LOGIN.role:
        return [f"logged in as another role, not {LOGIN.role}"]
    failures = []
    cur.execute(
        """
        SELECT rolinherit, rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls,
               rolconnlimit
        FROM pg_roles WHERE rolname = current_user
        """
    )
    inherit, powers, limit = cur.fetchone()
    if inherit:
        failures.append("the login has INHERIT; it must be NOINHERIT")
    if powers:
        failures.append("the login has a power attribute such as SUPERUSER")
    if limit != LOGIN.connection_limit:
        failures.append(f"connection limit is {limit}, not {LOGIN.connection_limit}")
    cur.execute("SELECT unnest(rolconfig) FROM pg_roles WHERE rolname = current_user")
    configured = dict(row[0].split("=", 1) for row in cur.fetchall())
    if configured != dict(ROLE_SETTINGS):
        failures.append(f"role settings are {configured}, not {dict(ROLE_SETTINGS)}")
    cur.execute(
        """
        SELECT r.rolname, m.admin_option, m.inherit_option, m.set_option
        FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid
        WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)
        """
    )
    for granted, admin, inherit_opt, set_opt in cur.fetchall():
        if not ROLE_RE.match(granted):
            failures.append(f"holds the role {granted}; only wh_u_ roles are allowed")
        elif (admin, inherit_opt, set_opt) != (False, False, True):
            failures.append(f"holds {granted} with ADMIN {admin}, INHERIT {inherit_opt}, SET {set_opt}")
    cur.execute(
        """
        SELECT count(*) FROM pg_auth_members
        WHERE roleid = (SELECT oid FROM pg_roles WHERE rolname = current_user)
        """
    )
    if cur.fetchone()[0]:
        failures.append("another role holds the login's own role")
    cur.execute(
        """
        SELECT r.rolcanlogin, r.rolsuper OR r.rolcreaterole OR r.rolbypassrls,
               (SELECT count(*) FROM pg_namespace n, aclexplode(n.nspacl) a
                WHERE a.grantee = r.oid
                  -- USAGE on a shared schema is how every person reads it.
                  AND NOT (n.nspname = ANY(%s) AND a.privilege_type = 'USAGE')),
               (SELECT count(*) FROM pg_auth_members m WHERE m.member = r.oid)
        FROM pg_roles r WHERE r.rolname = %s
        """,
        (list(SHARED_SCHEMAS), SELECT_ROLE),
    )
    row = cur.fetchone()
    if row is None:
        failures.append(f"{SELECT_ROLE} does not exist")
    else:
        canlogin, powers, schema_grants, memberships = row
        if canlogin or powers:
            failures.append(f"{SELECT_ROLE} can log in or has a power attribute")
        if schema_grants:
            failures.append(
                f"{SELECT_ROLE} holds {schema_grants} schema privilege(s); it may hold only USAGE on a shared schema"
            )
        if memberships:
            failures.append(f"{SELECT_ROLE} is a member of another role")
    return failures


def _probe(conn, label: str, statement, *, expect_refused: bool, role: str | None = None) -> str | None:
    """Run statement in a rolled-back transaction, as role if given."""
    try:
        with conn.cursor() as cur:
            # The login defaults to read-only; a write must fail on privileges, not on that.
            cur.execute("SET TRANSACTION READ WRITE")
            cur.execute("SET LOCAL lock_timeout = '5s'")
            if role:
                cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            cur.execute(statement)
        return f"{label}: was allowed" if expect_refused else None
    except errors.InsufficientPrivilege:
        return None if expect_refused else f"{label}: was refused"
    except psycopg2.Error as error:
        return f"{label}: inconclusive ({type(error).__name__})"
    finally:
        conn.rollback()


def _one_table(cur, where: str, params=None) -> tuple[str, str] | None:
    cur.execute(
        "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE c.relkind IN ('r', 'p', 'v', 'm') AND ({where}) ORDER BY c.reltuples, 1, 2 LIMIT 1",
        params,
    )
    row = cur.fetchone()
    return (row[0], row[1]) if row else None


def _select(table: tuple[str, str]):
    return sql.SQL("SELECT 1 FROM {}.{} LIMIT 0").format(sql.Identifier(table[0]), sql.Identifier(table[1]))


def verify_login(url: str) -> list[str]:
    """Failures for hc_warehouse_mcp_scoped at url, as text with no row data. Empty means it passed."""
    conn = psycopg2.connect(url, application_name="verify-warehouse-mcp-scoped")
    try:
        with conn.cursor() as cur:
            failures = _attribute_failures(cur)
            if failures:
                return failures
            failures += hidden_schema_failures(cur, LOGIN.role)
            failures += hidden_schema_failures(cur, SELECT_ROLE)
            unexpected_fns = find_unexpected_public_functions(cur)
            if unexpected_fns:
                sample = ", ".join(sig for _, sig, _ in unexpected_fns[:5])
                failures.append(
                    f"PUBLIC can execute {len(unexpected_fns)} non-allowlisted function(s) "
                    f"outside pg_catalog: {sample}"
                )
            closed = {
                "ops": _one_table(cur, "n.nspname = 'ops'"),
                "private": _one_table(cur, "n.nspname = 'private'"),
                "base_hcb": _one_table(cur, "n.nspname = 'base_hcb'"),
                "a marts_ schema": _one_table(
                    cur, "n.nspname LIKE 'marts\\_%%' AND n.nspname <> ALL(%s)", (list(SHARED_SCHEMAS),)
                ),
                MANAGED_LABEL: _one_table(cur, "n.nspname ~ %s", (MANAGED_SCHEMA_SQL_RE,)),
            }
            cur.execute(
                """
                SELECT r.rolname FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid
                WHERE m.member = (SELECT oid FROM pg_roles WHERE rolname = current_user)
                ORDER BY r.rolname LIMIT 1
                """
            )
            row = cur.fetchone()
            person_role = row[0] if row else None
            allowed = denied = None
            if person_role:
                allowed = _one_table(
                    cur, "n.nspname ~ %s AND has_schema_privilege(%s, n.oid, 'USAGE')",
                    (MANAGED_SCHEMA_SQL_RE, person_role),
                )
                denied = _one_table(
                    cur, "n.nspname ~ %s AND NOT has_schema_privilege(%s, n.oid, 'USAGE')",
                    (MANAGED_SCHEMA_SQL_RE, person_role),
                )
        conn.rollback()

        probe_schema = f"login_probe_{secrets.token_hex(4)}"
        create = _probe(conn, "CREATE SCHEMA", sql.SQL(f"CREATE SCHEMA {probe_schema}"), expect_refused=True)
        if create:
            failures.append(create)
        for label, table in closed.items():
            if table is None:
                continue
            failure = _probe(conn, f"read {label} as the login", _select(table), expect_refused=True)
            if failure:
                failures.append(failure)
        if person_role is None:
            failures.append("holds no wh_u_ role yet: run warehouse_access_reconcile_job, then verify again")
            return failures
        for label, table in closed.items():
            # The mirrored schemas are tested below, against the role's own grants.
            if table is None or label == MANAGED_LABEL:
                continue
            failure = _probe(
                conn, f"read {label} as a person's role", _select(table), expect_refused=True, role=person_role
            )
            if failure:
                failures.append(failure)
        if allowed:
            failure = _probe(
                conn, "read an allowed schema as a person's role", _select(allowed),
                expect_refused=False, role=person_role,
            )
            if failure:
                failures.append(failure)
        else:
            failures.append("a person's role has no readable table to test")
        if denied:
            failure = _probe(
                conn, "read another person's schema as a person's role", _select(denied),
                expect_refused=True, role=person_role,
            )
            if failure:
                failures.append(failure)
        return failures
    finally:
        conn.close()


def _url_from(env_file: Path, var: str) -> str | None:
    return _parse_env_text(env_file.read_text()).get(var)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=f"Provision or verify {LOGIN.role}.")
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--render-sql-file", type=Path)
    parser.add_argument("--write-env-file", type=Path)
    parser.add_argument("--render-grants-sql-file", type=Path)
    parser.add_argument("--owner-role", default=OWNER_ROLE, help="the sync login that owns the mirrored tables")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args(argv)

    if bool(args.render_sql_file) != bool(args.write_env_file):
        parser.error("--render-sql-file and --write-env-file go together, so a new password is never lost")
    if not (args.verify or args.render_sql_file or args.render_grants_sql_file):
        parser.error("nothing to do: use --render-sql-file, --render-grants-sql-file or --verify")

    if args.render_sql_file:
        url = _url_from(args.env_file, SOURCE_URL_ENV_VAR)
        if not url:
            print(f"{SOURCE_URL_ENV_VAR} is not in {args.env_file}", file=sys.stderr)
            return 2
        password = secrets.token_urlsafe(32)
        existing = args.write_env_file.read_text() if args.write_env_file.exists() else ""
        _write_private(
            args.write_env_file,
            _update_env_file_content(existing, {URL_ENV_VAR: build_login_url(url, LOGIN, password)}),
        )
        _write_private(args.render_sql_file, render_setup_sql(_scram_sha256_verifier(password), args.owner_role))
        print(f"Wrote {args.render_sql_file} and {URL_ENV_VAR} in {args.write_env_file}")
    if args.render_grants_sql_file:
        _write_private(args.render_grants_sql_file, render_setup_sql(None, args.owner_role))
        print(f"Wrote {args.render_grants_sql_file}")
    if args.verify:
        url = _url_from(args.env_file, URL_ENV_VAR)
        if not url:
            print(f"{URL_ENV_VAR} is not in {args.env_file}", file=sys.stderr)
            return 2
        failures = verify_login(url)
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        if failures:
            return 1
        print(f"{LOGIN.role}: attributes, memberships and every read and refusal check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
