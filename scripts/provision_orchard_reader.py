"""Create a read-only login for a warehouse program mirror through Orchard.

For each VAR=<databaseId> it creates the login, waits until it can connect,
sets default_transaction_read_only on it, checks that it cannot write, and
writes VAR=<public URL> into the staged env file (mode 600). A database
without a public endpoint is refused unless --enable-public is given, which
turns the endpoint on first. It prints no secrets. Afterwards run
scripts/provision_warehouse_reader.py --check against the staged file.

    PYTHONPATH=. .venv/bin/python scripts/provision_orchard_reader.py \\
        --env-file <staged.env> [--enable-public] <NAME>_K8S_URL=<databaseId> ...
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

import psycopg2

READER = "hc_warehouse_orchard_reader"
SYSTEM_CA = "/etc/ssl/certs/ca-certificates.crt"
LOGIN_ATTEMPTS = 12
LOGIN_RETRY_SECONDS = 10
PUBLIC_ENDPOINT_ATTEMPTS = 12
PUBLIC_ENDPOINT_RETRY_SECONDS = 5


def _orchard(tool: str, data: dict) -> object:
    out = subprocess.run(
        ["pdw", "call", f"hack_club_orchard_k8s__{tool}", "--output", "json", "--data", json.dumps(data)],
        capture_output=True,
        text=True,
    )
    try:
        return json.loads(json.loads(out.stdout)["content"][0]["text"])
    except (ValueError, KeyError, IndexError):
        # Orchard error text never carries the password; still keep it short.
        raise RuntimeError(f"Orchard {tool} failed: {out.stdout[:200]}") from None


def reader_url(owner_public_url: str, password: str) -> str:
    """The reader's URL on the database's public endpoint, in the shape the
    other *_K8S_URL values use (_sling_connection_url strips sslrootcert)."""
    owner = urlsplit(owner_public_url)
    return (
        f"postgresql://{READER}:{quote(password, safe='')}@{owner.hostname}:{owner.port}{owner.path}"
        "?sslmode=verify-full&sslrootcert=system"
    )


def set_env_line(lines: list[str], name: str, value: str) -> list[str]:
    return [line for line in lines if not line.startswith(f"{name}=")] + [f"{name}={value}"]


def _connect_when_ready(url: str) -> "psycopg2.extensions.connection":
    ca = os.environ.get("SSL_CERT_FILE", SYSTEM_CA)
    for attempt in range(LOGIN_ATTEMPTS):
        try:
            return psycopg2.connect(url.replace("sslrootcert=system", f"sslrootcert={ca}"), connect_timeout=15)
        except psycopg2.OperationalError as exc:
            if "password authentication failed" not in str(exc) or attempt == LOGIN_ATTEMPTS - 1:
                raise RuntimeError(f"reader login failed ({type(exc).__name__})") from None
            time.sleep(LOGIN_RETRY_SECONDS)
    raise AssertionError("unreachable")


def _assert_read_only(url: str) -> None:
    conn = _connect_when_ready(url)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SHOW default_transaction_read_only")
            if cur.fetchone()[0] != "on":
                cur.execute("ALTER ROLE CURRENT_USER SET default_transaction_read_only = on")
    finally:
        conn.close()

    # Always verify on a fresh connection so persisted role-level settings are active.
    conn = _connect_when_ready(url)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SHOW default_transaction_read_only")
            default_ro = cur.fetchone()[0]
            cur.execute(
                "SELECT current_user,"
                " (SELECT rolsuper FROM pg_roles WHERE rolname = current_user),"
                " pg_has_role(current_user, 'pg_write_all_data', 'member'),"
                " (SELECT count(*) FROM pg_class k JOIN pg_namespace n ON n.oid = k.relnamespace"
                "  WHERE k.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema')"
                "  AND has_table_privilege(k.oid, 'INSERT'))"
            )
            who, is_super, writer, writable = cur.fetchone()
    finally:
        conn.close()
    if who != READER or is_super or default_ro != "on" or writer or writable:
        raise RuntimeError(
            f"{who} is not a locked-down read-only role "
            f"(rolsuper={is_super}, default_transaction_read_only={default_ro}, "
            f"pg_write_all_data={writer}, writable tables={writable})"
        )


def _ensure_public_connection(database_id: str, *, enable_public: bool = False) -> str:
    owner = _orchard("get_database_connection", {"databaseId": database_id})
    public_conn = owner.get("publicConnectionString") if isinstance(owner, dict) else None
    if public_conn:
        return public_conn
    if not enable_public:
        raise RuntimeError(
            f"database {database_id} has no public endpoint; re-run with --enable-public to enable it"
        )
    enabled = _orchard("enable_database_public", {"databaseId": database_id})
    if isinstance(enabled, dict) and enabled.get("publicConnectionString"):
        return enabled["publicConnectionString"]
    for attempt in range(PUBLIC_ENDPOINT_ATTEMPTS):
        owner = _orchard("get_database_connection", {"databaseId": database_id})
        public_conn = owner.get("publicConnectionString") if isinstance(owner, dict) else None
        if public_conn:
            return public_conn
        if attempt < PUBLIC_ENDPOINT_ATTEMPTS - 1:
            time.sleep(PUBLIC_ENDPOINT_RETRY_SECONDS)
    raise RuntimeError(f"database {database_id} public endpoint did not become ready")


def provision(var: str, database_id: str, *, enable_public: bool = False) -> str:
    public_conn = _ensure_public_connection(database_id, enable_public=enable_public)
    users = _orchard("list_database_users", {"databaseId": database_id})
    items = users if isinstance(users, list) else users.get("items", [])
    if any(user.get("name") == READER for user in items):
        # Orchard shows a password only at creation, so a lost one means a new login.
        _orchard("delete_database_user", {"databaseId": database_id, "name": READER})
    created = _orchard("create_database_user", {"databaseId": database_id, "name": READER, "access": "read"})
    url = reader_url(public_conn, created["password"])
    _assert_read_only(url)
    return url


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", type=Path, required=True, help="staged env file to update (mode 600)")
    parser.add_argument(
        "--enable-public",
        action="store_true",
        help="enable Orchard public TLS endpoint on databases that do not have one yet",
    )
    parser.add_argument("targets", nargs="+", metavar="VAR=DATABASE_ID")
    args = parser.parse_args(argv)

    os.umask(0o077)
    lines = args.env_file.read_text().splitlines() if args.env_file.exists() else []
    for target in args.targets:
        var, _, database_id = target.partition("=")
        if not var or not database_id:
            parser.error(f"expected VAR=DATABASE_ID, got {target!r}")
        url = provision(var, database_id, enable_public=args.enable_public)
        lines = set_env_line(lines, var, url)
        args.env_file.write_text("\n".join(lines) + "\n")  # after each, so no password is lost
        endpoint = urlsplit(url)
        print(
            f"{var}: {READER} reads (default_transaction_read_only=on, non-superuser), "
            f"cannot write, on {endpoint.hostname.split('.')[0]}:{endpoint.port}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
