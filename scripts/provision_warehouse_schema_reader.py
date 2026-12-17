#!/usr/bin/env python3
"""Provision and verify warehouse logins that can read only named schemas.

Unlike the agents' login (scripts/provision_warehouse_agent_login.py), these logins
get no predefined role such as pg_read_all_data. Each one reads every table and view
in its own schemas, including ones the syncs create later, and nothing else.

Readers are listed in READERS. Today there is one:

    hcb_growth  hcb_growth_reader, schemas base_hcb, derived_hcb and marts_hcb,
                for the HCB growth app's HC_WAREHOUSE_URL

Create it, or give it a new password (running this again does that). --env-file is
any file with the agents' WAREHOUSE_COOLIFY_URL; the new URL keeps its options and
changes the login. It keeps the agents' server too, unless --server names the one the
app connects to (an app on another network reaches the warehouse through its own
relay, so its URL needs that relay's host and port):

    PYTHONPATH=. .venv/bin/python scripts/provision_warehouse_schema_reader.py \\
        --reader hcb_growth --env-file <agent.env> [--server <host:port>] \\
        --render-sql-file <scratch.sql> --write-env-file <staged.env>
    bin/warehouse-admin-psql --reason "create hcb_growth_reader" -f <scratch.sql>

The plaintext password goes only to --write-env-file, with mode 0600. The SQL holds
only a SCRAM verifier and turns statement logging off for its own transaction, so
the server log never gets the password or the verifier. Delete the SQL
file after applying it.

Grants only, keeping the password (for a new schema in READERS, a changed connection
limit, or a table a login outside TABLE_CREATORS made):

    ... --reader hcb_growth --render-grants-sql-file <scratch.sql>

Check the role from the catalog, as the agents' login. Read-only, and needs no
pg_hba line for the new login. With --reader-env-file it also checks that the staged
password matches the server's verifier, without sending the password anywhere:

    ... --reader hcb_growth --env-file <agent.env> --check-catalog \\
        [--reader-env-file <staged.env>]

Log in as the reader and probe it. Needs a pg_hba line for the login from where you
run it. --connect-via connects to another host and port with the same login, for a
URL whose host only the app can reach: a local bridge into the app's route, or a
relay this machine may use:

    ... --reader hcb_growth --reader-env-file <staged.env> --verify \\
        [--connect-via <host:port>]

Remove it:

    ... --reader hcb_growth --render-drop-sql-file <scratch.sql>

See the private ops runbook, "Logins that read only some schemas".
"""

from __future__ import annotations

import argparse
import base64
import hmac
import secrets
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence
from urllib.parse import unquote, urlparse, urlunparse

import psycopg2
from psycopg2 import errors

from orpheus_engine.warehouse_catalog import HIDDEN_SCHEMAS
from scripts.provision_warehouse_agent_login import (
    URL_ENV_VAR as AGENT_URL_ENV_VAR,
    Login,
    _write_private,
    build_login_url,
)
from scripts.provision_warehouse_reader import (
    _parse_env_text,
    _quote_ident,
    _quote_literal,
    _SCRAM_RE,
    _scram_sha256_verifier,
    _update_env_file_content,
)

# Logins whose new tables in a reader's schemas must stay readable. The syncs and
# dbt create as hc_warehouse_dagster; postgres made tables before 2026-11-22 and
# still does for hand fixes through bin/warehouse-admin-psql.
TABLE_CREATORS = ("hc_warehouse_dagster", "postgres")

ROLE_SETTINGS = {
    # A backstop only: the login can turn it off. The missing privileges are the block.
    "default_transaction_read_only": "on",
    "lock_timeout": "30s",
    "statement_timeout": "10min",
    "idle_in_transaction_session_timeout": "5min",
    # No TEMP, so this caps only sort and hash spill files.
    "temp_file_limit": "5GB",
}

# Privileges a reader must not hold on any table, its own included.
WRITE_PRIVILEGES = ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")


@dataclass(frozen=True)
class SchemaReader:
    role: str
    schemas: tuple[str, ...]
    connection_limit: int
    # The consumer's name for the URL, written to --write-env-file.
    url_env_var: str
    # A table the reader must be able to SELECT, and ones it must be refused.
    probe_table: str
    denied_tables: tuple[str, ...]

    def __post_init__(self) -> None:
        hidden = set(self.schemas) & set(HIDDEN_SCHEMAS)
        if hidden:
            raise ValueError(
                f"{self.role} may not read the hidden internal schemas {sorted(hidden)} "
                "(warehouse_catalog.json)"
            )

    @property
    def login(self) -> Login:
        return Login(self.role, self.connection_limit)


READERS = {
    "hcb_growth": SchemaReader(
        role="hcb_growth_reader",
        # base_hcb: the raw mirror. marts_hcb: the dbt models (ledger, orgs, ...), which
        # are security_invoker views over derived_hcb's tables, so it reads both.
        schemas=("base_hcb", "derived_hcb", "marts_hcb"),
        # The HCB growth app runs 6 warehouse assets, each with one connection, and
        # its analytics asset reconnects after a dropped one; 8 leaves room for overlap.
        connection_limit=8,
        url_env_var="HC_WAREHOUSE_URL",
        probe_table="base_hcb.fees",
        denied_tables=("base_loops.audience",),
    ),
}


def _qualified(name: str) -> str:
    schema, table = name.split(".", 1)
    return f"{_quote_ident(schema)}.{_quote_ident(table)}"


def _grant_lines(reader: SchemaReader) -> list[str]:
    role = _quote_ident(reader.role)
    lines = [
        "DO $$ BEGIN",
        f"  EXECUTE format('GRANT CONNECT ON DATABASE %I TO {role}', current_database());",
        "END $$;",
    ]
    for schema in reader.schemas:
        s = _quote_ident(schema)
        lines += [
            f"GRANT USAGE ON SCHEMA {s} TO {role};",
            f"GRANT SELECT ON ALL TABLES IN SCHEMA {s} TO {role};",
        ]
        lines += [
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_quote_ident(creator)} IN SCHEMA {s} "
            f"GRANT SELECT ON TABLES TO {role};"
            for creator in TABLE_CREATORS
        ]
    return lines


def _wrap(lines: list[str]) -> str:
    return "\n".join(["BEGIN;", *lines, "COMMIT;"]) + "\n"


def render_setup_sql(reader: SchemaReader, scram_verifier: str) -> str:
    """One transaction that creates the role, or brings an existing one to this state."""
    if not _SCRAM_RE.match(scram_verifier):
        raise ValueError("scram_verifier must be a SCRAM-SHA-256 verifier string")
    role = _quote_ident(reader.role)
    literal = _quote_literal(reader.role)
    lines = [
        "SET LOCAL log_statement = 'none';",
        "SET LOCAL log_min_duration_statement = -1;",
        "SET LOCAL log_min_error_statement = 'panic';",
        "DO $$ BEGIN",
        f"  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = {literal}) THEN",
        f"    CREATE ROLE {role};",
        "  END IF;",
        # A membership would bring in privileges these checks do not look at.
        "  IF EXISTS (SELECT FROM pg_auth_members m JOIN pg_roles r ON r.oid IN (m.member, m.roleid)",
        f"             WHERE r.rolname = {literal}) THEN",
        f"    RAISE EXCEPTION '{reader.role} is a member of a role, or has members: remove them first';",
        "  END IF;",
        "END $$;",
        f"ALTER ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
        f"NOBYPASSRLS NOINHERIT CONNECTION LIMIT {reader.connection_limit} "
        f"PASSWORD {_quote_literal(scram_verifier)};",
        f"ALTER ROLE {role} RESET ALL;",
        *(
            f"ALTER ROLE {role} SET {name} = {_quote_literal(value)};"
            for name, value in ROLE_SETTINGS.items()
        ),
        *_grant_lines(reader),
    ]
    return _wrap(lines)


def render_grants_sql(reader: SchemaReader) -> str:
    """The grants and connection limit, for an existing role; the password stays as it is."""
    literal = _quote_literal(reader.role)
    return _wrap(
        [
            "DO $$ BEGIN",
            f"  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = {literal}) THEN",
            f"    RAISE EXCEPTION '{reader.role} does not exist: render the setup SQL instead';",
            "  END IF;",
            "END $$;",
            # Only the limit: no PASSWORD, so the app's URL keeps working.
            f"ALTER ROLE {_quote_ident(reader.role)} CONNECTION LIMIT {reader.connection_limit};",
            *_grant_lines(reader),
        ]
    )


def render_drop_sql(reader: SchemaReader) -> str:
    """Revoke everything the setup granted, then drop the role.

    DROP ROLE fails if any privilege is left, so a grant made by hand elsewhere stops
    the rollback instead of being silently kept.
    """
    role = _quote_ident(reader.role)
    lines = []
    for schema in reader.schemas:
        s = _quote_ident(schema)
        lines += [
            f"ALTER DEFAULT PRIVILEGES FOR ROLE {_quote_ident(creator)} IN SCHEMA {s} "
            f"REVOKE SELECT ON TABLES FROM {role};"
            for creator in TABLE_CREATORS
        ]
        lines += [
            f"REVOKE SELECT ON ALL TABLES IN SCHEMA {s} FROM {role};",
            f"REVOKE USAGE ON SCHEMA {s} FROM {role};",
        ]
    lines += [
        "DO $$ BEGIN",
        f"  EXECUTE format('REVOKE CONNECT ON DATABASE %I FROM {role}', current_database());",
        "END $$;",
        f"DROP ROLE {role};",
    ]
    return _wrap(lines)


# Catalog check, as the agents' login


def scram_verifier_matches(stored: str | None, password: str) -> bool:
    """Whether password produces stored, using stored's own salt and iterations."""
    if not stored or not _SCRAM_RE.match(stored):
        return False
    head, keys = stored.split("$", 1)[1].split("$", 1)
    iterations, salt = head.split(":", 1)
    expected = _scram_sha256_verifier(password, base64.b64decode(salt), int(iterations))
    return hmac.compare_digest(expected.encode(), stored.encode())


def check_catalog(reader: SchemaReader, cur, password: str | None = None) -> list[str]:
    """Failures found from the catalog, as text with no secrets. Empty means it passed.

    has_*_privilege works for any role, so this runs as the agents' login and does
    not need the reader to be able to log in.
    """
    role = reader.role
    cur.execute(
        """
        SELECT rolcanlogin, rolsuper, rolcreaterole, rolcreatedb, rolreplication,
               rolbypassrls, rolinherit, rolconnlimit, rolconfig, rolvaliduntil
        FROM pg_roles WHERE rolname = %s
        """,
        (role,),
    )
    row = cur.fetchone()
    if row is None:
        return [f"role {role} does not exist"]
    can_login, *powers, inherit, limit, config, valid_until = row
    failures = []
    if not can_login:
        failures.append("the role cannot log in")
    if any(powers):
        failures.append("the role has a power attribute such as SUPERUSER")
    if inherit:
        failures.append("the role is INHERIT, not NOINHERIT")
    if limit != reader.connection_limit:
        failures.append(f"connection limit is {limit}, not {reader.connection_limit}")
    configured = dict(item.split("=", 1) for item in config or [])
    if configured != ROLE_SETTINGS:
        failures.append(f"role settings are {configured}, not {ROLE_SETTINGS}")
    if valid_until is not None:
        failures.append("the password has an expiry date")

    cur.execute(
        """
        SELECT r.rolname, u.rolname FROM pg_auth_members m
        JOIN pg_roles r ON r.oid = m.roleid JOIN pg_roles u ON u.oid = m.member
        WHERE %s IN (r.rolname, u.rolname)
        """,
        (role,),
    )
    memberships = sorted(cur.fetchall())
    if memberships:
        failures.append(f"role memberships are {memberships}, not none")

    cur.execute(
        """
        SELECT has_database_privilege(%(r)s, current_database(), 'CONNECT'),
               has_database_privilege(%(r)s, current_database(), 'CREATE'),
               has_database_privilege(%(r)s, current_database(), 'TEMP')
        """,
        {"r": role},
    )
    connect, create, temp = cur.fetchone()
    if not connect:
        failures.append("cannot CONNECT to the database")
    if create:
        failures.append("can CREATE schemas in the database")
    if temp:
        failures.append("can create TEMP tables")

    # Schemas: USAGE on its own; elsewhere only what every login gets through PUBLIC.
    cur.execute(
        """
        SELECT n.nspname,
               has_schema_privilege(%(r)s, n.oid, 'USAGE'),
               has_schema_privilege(%(r)s, n.oid, 'CREATE'),
               has_schema_privilege('public', n.oid, 'USAGE')
        FROM pg_namespace n
        WHERE n.nspname NOT LIKE 'pg\\_%%' AND n.nspname <> 'information_schema'
        ORDER BY 1
        """,
        {"r": role},
    )
    schema_rows = cur.fetchall()
    present = {name for name, *_ in schema_rows}
    for schema in reader.schemas:
        if schema not in present:
            failures.append(f"schema {schema} does not exist")
    usable = []
    for name, usage, create_in, public_usage in schema_rows:
        if create_in:
            failures.append(f"can CREATE in schema {name}")
        if name in reader.schemas:
            if not usage:
                failures.append(f"no USAGE on schema {name}")
        elif usage and not public_usage:
            failures.append(f"has USAGE on schema {name}, outside its schemas")
        if usage:
            usable.append(name)

    # Tables in schemas it can use: SELECT on all of its own, never a write privilege,
    # and outside its schemas only what PUBLIC has.
    cur.execute(
        f"""
        SELECT n.nspname, c.relname,
               has_table_privilege(%(r)s, c.oid, 'SELECT'),
               has_table_privilege('public', c.oid, 'SELECT'),
               {", ".join(f"has_table_privilege(%(r)s, c.oid, '{p}')" for p in WRITE_PRIVILEGES)}
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND n.nspname = ANY(%(schemas)s)
        ORDER BY 1, 2
        """,
        {"r": role, "schemas": usable},
    )
    own_tables = 0
    for schema, table, select, public_select, *writes in cur.fetchall():
        name = f"{schema}.{table}"
        if any(writes):
            held = [p for p, held in zip(WRITE_PRIVILEGES, writes) if held]
            failures.append(f"holds {', '.join(held)} on {name}")
        if schema in reader.schemas:
            own_tables += 1
            if not select:
                failures.append(f"cannot SELECT {name}")
        elif select and not public_select:
            failures.append(f"can SELECT {name}, outside its schemas")
    if not own_tables and not failures:
        failures.append("found no table in its schemas")

    # Grants naming the role anywhere else: a table or column grant in a schema it
    # cannot use yet would open the moment someone grants USAGE.
    cur.execute(
        """
        SELECT DISTINCT n.nspname FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        CROSS JOIN LATERAL aclexplode(c.relacl) a
        WHERE a.grantee = (SELECT oid FROM pg_roles WHERE rolname = %(r)s)
          AND NOT n.nspname = ANY(%(schemas)s)
        UNION
        SELECT DISTINCT n.nspname FROM pg_attribute t
        JOIN pg_class c ON c.oid = t.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        CROSS JOIN LATERAL aclexplode(t.attacl) a
        WHERE t.attacl IS NOT NULL
          AND a.grantee = (SELECT oid FROM pg_roles WHERE rolname = %(r)s)
          AND NOT n.nspname = ANY(%(schemas)s)
        ORDER BY 1
        """,
        {"r": role, "schemas": list(reader.schemas)},
    )
    stray = [r[0] for r in cur.fetchall()]
    if stray:
        failures.append(f"has table or column grants in schemas {stray}")

    # Future tables stay readable: a default privilege per creator per schema, and
    # none naming the role anywhere else.
    cur.execute(
        """
        SELECT pg_get_userbyid(d.defaclrole), n.nspname, d.defaclobjtype, a.privilege_type
        FROM pg_default_acl d
        LEFT JOIN pg_namespace n ON n.oid = d.defaclnamespace
        CROSS JOIN LATERAL aclexplode(d.defaclacl) a
        WHERE a.grantee = (SELECT oid FROM pg_roles WHERE rolname = %(r)s)
        """,
        {"r": role},
    )
    defaults = set(cur.fetchall())
    expected = {(c, s, "r", "SELECT") for c in TABLE_CREATORS for s in reader.schemas}
    for creator, schema, _, _ in sorted(expected - defaults):
        failures.append(f"no default SELECT on new tables {creator} makes in {schema}")
    for entry in sorted(defaults - expected, key=str):
        failures.append(f"unexpected default privilege {entry}")

    if password is not None:
        cur.execute("SELECT has_table_privilege(current_user, 'pg_catalog.pg_authid', 'SELECT')")
        if not cur.fetchone()[0]:
            failures.append(
                "cannot verify staged password: current user cannot read pg_authid (use --verify instead)"
            )
        else:
            cur.execute("SELECT rolpassword FROM pg_authid WHERE rolname = %s", (role,))
            stored = cur.fetchone()[0]
            if not scram_verifier_matches(stored, password):
                failures.append("the staged password does not match the server's verifier")
    return failures


# Live login, as the reader


def _probe(conn, sql: str, read_write: bool) -> type[Exception] | None:
    """Run sql in a rolled-back transaction. The error class, or None if it ran."""
    try:
        with conn.cursor() as cur:
            if read_write:
                cur.execute("SET TRANSACTION READ WRITE")
            cur.execute("SET LOCAL lock_timeout = '5s'")
            cur.execute(sql)
        return None
    except psycopg2.Error as error:
        return type(error)
    finally:
        conn.rollback()


def verify_login(
    reader: SchemaReader, url: str, via: str | None = None
) -> tuple[list[str], list[str]]:
    """(failures, passes) for the reader at url, as text with no row data or secrets.

    via names the host:port url was redirected to (--connect-via); it is reported only
    once a connection there has succeeded.
    """
    failures: list[str] = []
    passes: list[str] = []
    try:
        conn = psycopg2.connect(url, application_name="verify-schema-reader", connect_timeout=15)
    except psycopg2.OperationalError as error:
        # libpq's message names the host and the reason, never the password.
        reason = " ".join(str(error).split())[:300]
        return [f"could not log in ({type(error).__name__}): {reason}"], passes
    if via:
        passes.append(f"connected via {via}, not the URL's own host")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT current_user, current_setting('default_transaction_read_only'), "
                "(SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid())"
            )
            user, read_only, ssl = cur.fetchone()
        conn.rollback()
        if user != reader.role:
            return [f"logged in as another role, not {reader.role}"], passes
        passes.append(f"logged in as {user}" + (" over TLS" if ssl else " without TLS"))
        if read_only != "on":
            failures.append("default_transaction_read_only is not on at login")

        probe = _qualified(reader.probe_table)
        error = _probe(conn, f"SELECT 1 FROM {probe} LIMIT 1", read_write=False)
        if error:
            failures.append(f"SELECT on {reader.probe_table} failed ({error.__name__})")
        else:
            passes.append(f"SELECT on {reader.probe_table} succeeded")

        checks = [
            (f"SELECT on {t}", f"SELECT 1 FROM {_qualified(t)} LIMIT 1", False)
            for t in reader.denied_tables
        ]
        name = f"schema_reader_probe_{secrets.token_hex(4)}"
        own = _quote_ident(reader.schemas[0])
        column = _first_column(conn, reader)
        checks += [
            # WHERE false, so no row could change even if it were allowed.
            (f"UPDATE on {reader.probe_table}", f"UPDATE {probe} SET {column} = {column} WHERE false", True),
            (f"DELETE on {reader.probe_table}", f"DELETE FROM {probe} WHERE false", True),
            (f"CREATE TABLE in {reader.schemas[0]}", f"CREATE TABLE {own}.{name} (i int)", True),
            ("CREATE SCHEMA", f"CREATE SCHEMA {name}", True),
            ("CREATE TEMP TABLE", f"CREATE TEMP TABLE {name} (i int)", True),
            ("COPY TO PROGRAM", "COPY (SELECT 1) TO PROGRAM 'true'", True),
            ("read a server file", "SELECT pg_read_file('postgresql.conf', 0, 1)", True),
        ]
        for label, sql, read_write in checks:
            error = _probe(conn, sql, read_write)
            if error is errors.InsufficientPrivilege:
                passes.append(f"{label}: permission denied")
            elif error is errors.UndefinedTable and label.startswith("SELECT on "):
                failures.append(f"{label}: the table does not exist, so this proves nothing")
            elif error is None:
                failures.append(f"{label}: was allowed")
            else:
                failures.append(f"{label}: inconclusive ({error.__name__})")

        # The read-only default refuses a write before privileges are even checked.
        error = _probe(conn, f"DELETE FROM {probe} WHERE false", read_write=False)
        if error is errors.ReadOnlySqlTransaction:
            passes.append("a write in a default transaction: refused as read-only")
        else:
            failures.append(
                "a write in a default transaction was not refused as read-only"
                f" ({error.__name__ if error else 'allowed'})"
            )
        return failures, passes
    finally:
        conn.close()


def _first_column(conn, reader: SchemaReader) -> str:
    schema, table = reader.probe_table.split(".", 1)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass "
            "AND attnum > 0 AND NOT attisdropped ORDER BY attnum LIMIT 1",
            (_qualified(reader.probe_table),),
        )
        row = cur.fetchone()
    conn.rollback()
    if row is None:
        raise RuntimeError(f"{schema}.{table} has no columns")
    return _quote_ident(row[0])


def _env_value(path: Path, name: str) -> str | None:
    return _parse_env_text(path.read_text()).get(name)


def with_server(url: str, server: str) -> str:
    """url with its host and port replaced by server ("host:port"); login and options kept."""
    host, sep, port = server.rpartition(":")
    if not sep or not host or not port.isdigit() or not 0 < int(port) < 65536 or "@" in host or "/" in host:
        raise ValueError("server must be host:port")
    parsed = urlparse(url)
    if not parsed.hostname:
        raise ValueError("url must include a host")
    userinfo = parsed.netloc.rpartition("@")[0]
    netloc = f"{userinfo}@{host}:{port}" if userinfo else f"{host}:{port}"
    return urlunparse(parsed._replace(netloc=netloc))


def _password_from_url(url: str) -> str | None:
    password = urlparse(url).password
    return unquote(password) if password else None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Provision and verify a schema-scoped warehouse reader.")
    parser.add_argument("--reader", choices=sorted(READERS), required=True)
    parser.add_argument("--env-file", type=Path, help=f"a file with the agents' {AGENT_URL_ENV_VAR}")
    parser.add_argument("--reader-env-file", type=Path, help="the staged file with the reader's URL")
    parser.add_argument("--render-sql-file", type=Path)
    parser.add_argument("--write-env-file", type=Path)
    parser.add_argument("--render-grants-sql-file", type=Path)
    parser.add_argument("--render-drop-sql-file", type=Path)
    parser.add_argument("--check-catalog", action="store_true")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument(
        "--server", metavar="HOST:PORT",
        help="with --render-sql-file: the host and port the app connects to "
        "(default: the agents' URL's), e.g. a relay only that app can reach",
    )
    parser.add_argument(
        "--connect-via", metavar="HOST:PORT",
        help="with --verify: connect here instead of the URL's host and port, "
        "e.g. a local bridge into the app's route, or a relay this machine may use",
    )
    args = parser.parse_args(argv)

    reader = READERS[args.reader]
    if bool(args.render_sql_file) != bool(args.write_env_file):
        parser.error("--render-sql-file and --write-env-file go together, so a new password is never lost")
    if not any(
        [args.render_sql_file, args.render_grants_sql_file, args.render_drop_sql_file,
         args.check_catalog, args.verify]
    ):
        parser.error("nothing to do")
    if (args.render_sql_file or args.check_catalog) and not args.env_file:
        parser.error("--render-sql-file and --check-catalog need --env-file")
    if args.verify and not args.reader_env_file:
        parser.error("--verify needs --reader-env-file")
    if args.server and not args.render_sql_file:
        parser.error("--server goes with --render-sql-file")
    if args.connect_via and not args.verify:
        parser.error("--connect-via goes with --verify")
    for flag, value in (("--server", args.server), ("--connect-via", args.connect_via)):
        if value:
            try:
                with_server("postgres://h/db", value)
            except ValueError:
                parser.error(f"{flag} must be HOST:PORT")

    agent_url = None
    if args.env_file:
        agent_url = _env_value(args.env_file, AGENT_URL_ENV_VAR)
        if not agent_url:
            print(f"{AGENT_URL_ENV_VAR} is not in {args.env_file}", file=sys.stderr)
            return 2
    reader_url = None
    if args.reader_env_file:
        reader_url = _env_value(args.reader_env_file, reader.url_env_var)
        if not reader_url:
            print(f"{reader.url_env_var} is not in {args.reader_env_file}", file=sys.stderr)
            return 2

    if args.render_sql_file:
        password = secrets.token_urlsafe(32)
        new_url = build_login_url(agent_url, reader.login, password)
        if args.server:
            new_url = with_server(new_url, args.server)
        existing = args.write_env_file.read_text() if args.write_env_file.exists() else ""
        _write_private(
            args.write_env_file, _update_env_file_content(existing, {reader.url_env_var: new_url})
        )
        _write_private(args.render_sql_file, render_setup_sql(reader, _scram_sha256_verifier(password)))
        print(f"Wrote {args.render_sql_file} and {reader.url_env_var} in {args.write_env_file}")
    if args.render_grants_sql_file:
        _write_private(args.render_grants_sql_file, render_grants_sql(reader))
        print(f"Wrote {args.render_grants_sql_file}")
    if args.render_drop_sql_file:
        _write_private(args.render_drop_sql_file, render_drop_sql(reader))
        print(f"Wrote {args.render_drop_sql_file}")

    failed = False
    if args.check_catalog:
        password = _password_from_url(reader_url) if reader_url else None
        conn = psycopg2.connect(agent_url, application_name="check-schema-reader", connect_timeout=15)
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("SET statement_timeout = '60s'")
                failures = check_catalog(reader, cur, password)
        finally:
            conn.close()
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        if failures:
            failed = True
        else:
            checked = " and the staged password matches" if password else ""
            print(f"{reader.role}: catalog check passed (attributes, settings, grants, defaults){checked}")
    if args.verify:
        url = with_server(reader_url, args.connect_via) if args.connect_via else reader_url
        failures, passes = verify_login(reader, url, via=args.connect_via)
        for line in passes:
            print(f"PASS: {line}")
        for failure in failures:
            print(f"FAIL: {failure}", file=sys.stderr)
        if failures:
            failed = True
        else:
            print(f"{reader.role}: every login check passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
