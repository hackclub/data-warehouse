#!/usr/bin/env python3
"""Provision and verify hc_warehouse_ops, the warehouse-ops service's own login.

The login has no predefined role (no pg_read_all_data): it reads and writes only
the sync bookkeeping tables in warehouse_ops/schema.py, and owns the service's
three tables (API keys, audit log, kill switch). It cannot read mirrored data or
private.orchard_sync_targets.

Create it, or give it a new password (running this again does that):

    PYTHONPATH=. .venv/bin/python scripts/provision_warehouse_ops_login.py \\
        --render-sql-file <scratch.sql> --write-env-file <staged.env> \\
        [--host H --port P --dbname D]
    bin/warehouse-admin-psql --reason "create hc_warehouse_ops" -f <scratch.sql>

The plaintext password goes only to --write-env-file (mode 0600), as
WAREHOUSE_OPS_DATABASE_URL. The SQL holds only a SCRAM verifier and turns
statement logging off for its own transaction. Delete the SQL file after
applying it. The login also needs a pg_hba line for the app network.

Grants only, keeping the password (after a new sync table, or to repair drift):

    ... --render-grants-sql-file <scratch.sql>

Turn the login off (the last-resort kill switch; the service then fails closed):

    ... --render-disable-sql-file <scratch.sql>

Log in as the login and probe it (from somewhere its pg_hba line admits):

    ... --env-file <staged.env> --verify

See the private ops runbook.
"""

from __future__ import annotations

import argparse
import secrets
import sys
from pathlib import Path
from typing import Sequence
from urllib.parse import quote, urlencode

from scripts.provision_warehouse_agent_login import _write_private
from scripts.provision_warehouse_reader import (
    _parse_env_text,
    _quote_ident,
    _quote_literal,
    _SCRAM_RE,
    _scram_sha256_verifier,
)
from warehouse_ops.schema import (
    OPS_ROLE,
    render_grant_statements,
    render_own_table_statements,
)

URL_ENV_VAR = "WAREHOUSE_OPS_DATABASE_URL"
CONNECTION_LIMIT = 8  # pool-less service: a few requests, a catalog job, a deploy overlap
ROLE_SETTINGS = {
    "lock_timeout": "10s",
    "statement_timeout": "15min",
    "idle_in_transaction_session_timeout": "5min",
    "temp_file_limit": "1GB",
}
DEFAULT_HOST = "warehouse-postgres-private"
DEFAULT_PORT = 5432
DEFAULT_DBNAME = "postgres"
URL_QUERY = {"sslmode": "require", "channel_binding": "require"}


def _role() -> str:
    return _quote_ident(OPS_ROLE)


def render_grants_sql() -> str:
    lines = ["BEGIN;", *render_grant_statements(OPS_ROLE), "COMMIT;"]
    return "\n".join(lines) + "\n"


def render_setup_sql(scram_verifier: str) -> str:
    """One transaction: the role, its settings, its own tables and its grants."""
    if not _SCRAM_RE.match(scram_verifier):
        raise ValueError("scram_verifier must be a SCRAM-SHA-256 verifier string")
    role = _role()
    lines = [
        "BEGIN;",
        "SET LOCAL log_statement = 'none';",
        "SET LOCAL log_min_duration_statement = -1;",
        "SET LOCAL log_min_error_statement = 'panic';",
        "DO $$ BEGIN",
        f"  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = {_quote_literal(OPS_ROLE)}) THEN",
        f"    CREATE ROLE {role};",
        "  END IF;",
        "END $$;",
        f"ALTER ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
        f"NOBYPASSRLS NOINHERIT CONNECTION LIMIT {CONNECTION_LIMIT} "
        f"PASSWORD {_quote_literal(scram_verifier)};",
        # Never the read-everything roles, even if someone granted them by hand.
        f"REVOKE pg_read_all_data, pg_write_all_data FROM {role};",
    ]
    lines += [
        f"ALTER ROLE {role} SET {name} = {_quote_literal(value)};"
        for name, value in ROLE_SETTINGS.items()
    ]
    lines += ["CREATE SCHEMA IF NOT EXISTS ops;", "CREATE SCHEMA IF NOT EXISTS private;"]
    lines += render_own_table_statements(OPS_ROLE)
    lines += render_grant_statements(OPS_ROLE)
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def render_disable_sql() -> str:
    role = _role()
    return "\n".join([
        "BEGIN;",
        f"ALTER ROLE {role} NOLOGIN;",
        f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = {_quote_literal(OPS_ROLE)};",
        "COMMIT;",
    ]) + "\n"


def build_url(password: str, host: str, port: int, dbname: str) -> str:
    return (
        f"postgresql://{quote(OPS_ROLE, safe='')}:{quote(password, safe='')}@{host}:{port}/"
        f"{quote(dbname, safe='')}?{urlencode(URL_QUERY)}"
    )


def verify(url: str) -> list[str]:
    """Log in as the ops login: it must work as designed and be refused everything else.

    The same check runs inside the deployed container as
    ``python -m warehouse_ops.admin check``.
    """
    from warehouse_ops.admin import check
    from warehouse_ops.app import OpsApp, Settings

    return check(OpsApp(Settings(database_url=url)))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Provision or verify hc_warehouse_ops.")
    parser.add_argument("--render-sql-file", type=Path)
    parser.add_argument("--write-env-file", type=Path)
    parser.add_argument("--render-grants-sql-file", type=Path)
    parser.add_argument("--render-disable-sql-file", type=Path)
    parser.add_argument("--env-file", type=Path, help=f"file with {URL_ENV_VAR}, for --verify")
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--dbname", default=DEFAULT_DBNAME)
    args = parser.parse_args(argv)

    if args.render_sql_file or args.write_env_file:
        if not (args.render_sql_file and args.write_env_file):
            parser.error("--render-sql-file and --write-env-file go together")
        password = secrets.token_urlsafe(32)
        _write_private(args.render_sql_file, render_setup_sql(_scram_sha256_verifier(password)))
        _write_private(args.write_env_file,
                       f"{URL_ENV_VAR}={build_url(password, args.host, args.port, args.dbname)}\n")
        print(f"wrote {args.render_sql_file} (verifier only) and {args.write_env_file} (0600)")
        return 0
    if args.render_grants_sql_file:
        _write_private(args.render_grants_sql_file, render_grants_sql())
        print(f"wrote {args.render_grants_sql_file}")
        return 0
    if args.render_disable_sql_file:
        _write_private(args.render_disable_sql_file, render_disable_sql())
        print(f"wrote {args.render_disable_sql_file}")
        return 0
    if args.verify:
        if not args.env_file:
            parser.error("--verify needs --env-file")
        url = _parse_env_text(args.env_file.read_text()).get(URL_ENV_VAR)
        if not url:
            parser.error(f"{args.env_file} has no {URL_ENV_VAR}")
        failures = verify(url)
        for failure in failures:
            print(f"FAIL {failure}")
        print("ok" if not failures else f"{len(failures)} problem(s)")
        return 0 if not failures else 1
    parser.error("nothing to do")
    return 2


if __name__ == "__main__":
    sys.exit(main())
