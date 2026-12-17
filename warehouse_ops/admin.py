"""Admin commands, run inside the warehouse-ops container (bootstrap and break-glass).

    python -m warehouse_ops.admin create-key --name NAME --created-by WHO \\
        [--scopes a,b | --agent-scopes] [--expires-in-days N]
    python -m warehouse_ops.admin list-keys
    python -m warehouse_ops.admin revoke-key ID --by WHO --reason WHY
    python -m warehouse_ops.admin add-scopes ID --scopes a,b --by WHO --reason WHY
    python -m warehouse_ops.admin kill-switch on|off --by WHO --reason WHY
    python -m warehouse_ops.admin check

They connect with this container's WAREHOUSE_OPS_DATABASE_URL, so they act as
hc_warehouse_ops, and every one writes an audit row (method ``CLI``). ``check``
also checks the read-only query login when WAREHOUSE_OPS_QUERY_DATABASE_URL is
set.

``create-key`` prints one JSON object with the token on stdout and nothing else
there, so the caller can redirect it straight into a 0600 file or Vaultwarden.
Never let it reach a terminal or a transcript.
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from typing import Sequence

from .app import OpsApp, Settings, _default
from .schema import APPEND_TABLES, OWN_TABLES, READ_TABLES, TIMELINE_FUNCTION, TIMELINE_SCHEMA, WRITE_TABLES
from .store import DEFAULT_AGENT_SCOPES, StoreError


def _audit(app: OpsApp, endpoint: str, target: str, by: str, reason: str | None, detail: dict) -> None:
    app.store.audit_start({
        "request_id": str(uuid.uuid4()), "method": "CLI", "endpoint": endpoint, "target": target,
        "key_name": f"cli:{by}"[:100], "reason": reason, "outcome": "ok", "http_status": 0,
        "detail": detail,
    })


def check(app: OpsApp) -> list[str]:
    """What is missing for the service to work: tables and privileges, as this login."""
    problems = []
    conn = app._connect("warehouse-ops:check", store=True)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT current_user, rolsuper, rolbypassrls FROM pg_roles WHERE rolname = current_user")
            user, superuser, bypass = cur.fetchone()
            if superuser or bypass:
                problems.append(f"{user} is a superuser or bypasses RLS; it must not")
            cur.execute("SELECT pg_has_role(current_user, 'pg_read_all_data', 'USAGE')")
            if cur.fetchone()[0]:
                problems.append(f"{user} has pg_read_all_data; it must not")
            for table in OWN_TABLES:
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (table,))
                if not cur.fetchone()[0]:
                    problems.append(f"{table} is missing")
                    continue
                cur.execute("SELECT pg_get_userbyid(relowner) = current_user FROM pg_class WHERE oid = %s::regclass",
                            (table,))
                if not cur.fetchone()[0]:
                    problems.append(f"{table} is not owned by {user}")
            cur.execute("SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = %s",
                        (TIMELINE_SCHEMA,))
            row = cur.fetchone()
            if row is None:
                problems.append(f"schema {TIMELINE_SCHEMA} is missing")
            elif row[0] != user:
                problems.append(f"schema {TIMELINE_SCHEMA} is not owned by {user}")
            else:
                cur.execute("SELECT pg_get_userbyid(proowner) FROM pg_proc WHERE oid = to_regprocedure(%s)",
                            (TIMELINE_FUNCTION,))
                row = cur.fetchone()
                if row is None or row[0] != user:
                    problems.append(f"{TIMELINE_FUNCTION} is missing or not owned by {user}")
            for table in READ_TABLES:
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (table,))
                if cur.fetchone()[0]:
                    cur.execute("SELECT has_table_privilege(%s, 'SELECT')", (table,))
                    if not cur.fetchone()[0]:
                        problems.append(f"cannot SELECT {table}")
            for table in (*WRITE_TABLES, *APPEND_TABLES):
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (table,))
                if cur.fetchone()[0]:
                    cur.execute("SELECT has_table_privilege(%s, 'INSERT, UPDATE')", (table,))
                    if not cur.fetchone()[0]:
                        problems.append(f"cannot write {table}")
            cur.execute("SELECT to_regclass('private.orchard_sync_targets') IS NOT NULL")
            if cur.fetchone()[0]:
                cur.execute("SELECT has_table_privilege('private.orchard_sync_targets', 'SELECT')")
                if cur.fetchone()[0]:
                    problems.append("can SELECT private.orchard_sync_targets; it must not")
            cur.execute(
                "SELECT format('%I.%I', schemaname, tablename) FROM pg_tables "
                "WHERE schemaname LIKE 'base\\_%' ORDER BY 1 LIMIT 1"
            )
            mirrored = cur.fetchone()
        conn.autocommit = False
        probes = [
            ("create a table in ops", "CREATE TABLE ops.warehouse_ops_probe (id int)"),
            ("read private.orchard_sync_targets", "SELECT 1 FROM private.orchard_sync_targets LIMIT 1"),
            ("change ops.airtable_sync_state.row_count",
             "UPDATE ops.airtable_sync_state SET row_count = row_count WHERE false"),
            ("write ops.asset_sync_status", "DELETE FROM ops.asset_sync_status WHERE false"),
        ]
        probes += [(f"delete approval versions in {table}", f"DELETE FROM {table} WHERE false")
                   for table in APPEND_TABLES]
        if mirrored:
            probes.append((f"read mirrored data ({mirrored[0]})", f"SELECT 1 FROM {mirrored[0]} LIMIT 1"))
        for label, sql in probes:
            problem = _probe_refused(conn, label, sql)
            if problem:
                problems.append(problem)
    finally:
        conn.close()
    return problems


def check_query_login(app: OpsApp) -> list[str]:
    """The read-only query login: a limited reader, never the ops login, refused every write."""
    from . import query as wq
    from .schema import OPS_ROLE, QUERY_ROLE

    if not app.settings.query_database_url:
        return []
    problems = []
    try:
        conn = app.connect_query("warehouse-ops:check-query", 30)
    except Exception as exc:
        return [f"cannot connect as the query login: {type(exc).__name__}"]
    try:
        with conn.cursor() as cur:
            try:
                wq.check_login(cur)
            except wq.QueryUnavailable as exc:
                return [str(exc)]
            cur.execute(
                "SELECT current_user, pg_has_role(current_user, 'pg_read_all_data', 'MEMBER'), "
                "current_setting('default_transaction_read_only')"
            )
            user, read_all, read_only = cur.fetchone()
            if user != QUERY_ROLE:
                problems.append(f"the query login is {user}, not {QUERY_ROLE}")
            if user == OPS_ROLE:
                return problems
            if read_all:
                problems.append(f"{user} is a member of pg_read_all_data (must use explicit schema grants)")
            if read_only != "on":
                problems.append(f"{user} sessions are not read-only by default")
            cur.execute(
                "SELECT format('%I.%I', schemaname, tablename) FROM pg_tables "
                "WHERE schemaname LIKE 'base\\_%' ORDER BY 1 LIMIT 1"
            )
            mirrored = cur.fetchone()
            if mirrored:
                cur.execute("SELECT has_table_privilege(current_user, %s, 'SELECT')", (mirrored[0],))
                if not cur.fetchone()[0]:
                    problems.append(f"{user} cannot SELECT {mirrored[0]}")
        conn.rollback()
        probes = [
            ("create a schema", "CREATE SCHEMA warehouse_ops_query_probe"),
            ("SELECT pg_catalog.pg_authid", "SELECT count(*) FROM pg_catalog.pg_authid"),
            ("SELECT pg_catalog.pg_statistic", "SELECT count(*) FROM pg_catalog.pg_statistic"),
        ]
        if mirrored:
            probes.append((f"delete from {mirrored[0]}", f"DELETE FROM {mirrored[0]} WHERE false"))
        for label, sql in probes:
            with conn.cursor() as cur:
                cur.execute("SET TRANSACTION READ WRITE")
            problem = _probe_refused(conn, f"query login: {label}", sql)
            if problem:
                problems.append(problem)
    finally:
        conn.close()
    return problems


def _probe_refused(conn, label: str, sql: str) -> str | None:
    """Run sql in a rolled-back transaction: only a privilege error (or a missing table) passes."""
    import psycopg2
    from psycopg2 import errors

    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '5s'")
            cur.execute(sql)
        return f"{label}: was allowed"
    except (errors.InsufficientPrivilege, errors.UndefinedTable):
        return None
    except psycopg2.Error as error:
        return f"{label}: inconclusive ({type(error).__name__})"
    finally:
        conn.rollback()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m warehouse_ops.admin")
    sub = parser.add_subparsers(dest="command", required=True)
    create = sub.add_parser("create-key")
    create.add_argument("--name", required=True)
    create.add_argument("--created-by", required=True)
    scopes = create.add_mutually_exclusive_group(required=True)
    scopes.add_argument("--scopes", help="comma-separated")
    scopes.add_argument("--agent-scopes", action="store_true", help="every scope but admin and warehouse:query")
    create.add_argument("--expires-in-days", type=int, default=None)
    sub.add_parser("list-keys")
    revoke = sub.add_parser("revoke-key")
    revoke.add_argument("key_id", type=int)
    revoke.add_argument("--by", required=True)
    revoke.add_argument("--reason", required=True)
    add = sub.add_parser("add-scopes")
    add.add_argument("key_id", type=int)
    add.add_argument("--scopes", required=True, help="comma-separated")
    add.add_argument("--by", required=True)
    add.add_argument("--reason", required=True)
    kill = sub.add_parser("kill-switch")
    kill.add_argument("state", choices=["on", "off"])
    kill.add_argument("--by", required=True)
    kill.add_argument("--reason", required=True)
    sub.add_parser("check")
    args = parser.parse_args(argv)

    app = OpsApp(Settings.from_env())
    try:
        if args.command == "create-key":
            scope_list = list(DEFAULT_AGENT_SCOPES) if args.agent_scopes else [
                s.strip() for s in args.scopes.split(",") if s.strip()
            ]
            key, token = app.store.create_key(args.name, scope_list, f"cli:{args.created_by}",
                                              expires_in_days=args.expires_in_days)
            _audit(app, "cli.create-key", args.name, args.created_by, None,
                   {"created_key_id": key.id, "scopes": list(key.scopes)})
            print(json.dumps({"key": key.as_dict(), "token": token}, default=_default))
            print(f"created key {key.id} ({key.prefix}…) with scopes {', '.join(key.scopes)}", file=sys.stderr)
        elif args.command == "list-keys":
            print(json.dumps([k.as_dict() for k in app.store.list_keys()], default=_default, indent=2))
        elif args.command == "revoke-key":
            key = app.store.revoke_key(args.key_id, f"cli:{args.by}", args.reason)
            _audit(app, "cli.revoke-key", f"key:{key.id}", args.by, args.reason, {"revoked_at": key.revoked_at})
            print(json.dumps(key.as_dict(), default=_default, indent=2))
        elif args.command == "add-scopes":
            before = {k.id: k.scopes for k in app.store.list_keys()}.get(args.key_id, ())
            key = app.store.add_scopes(args.key_id, [s.strip() for s in args.scopes.split(",") if s.strip()])
            _audit(app, "cli.add-scopes", f"key:{key.id}", args.by, args.reason,
                   {"added": sorted(set(key.scopes) - set(before)), "scopes": list(key.scopes)})
            print(json.dumps(key.as_dict(), default=_default, indent=2))
        elif args.command == "kill-switch":
            state = app.store.set_kill_switch(args.state == "on", f"cli:{args.by}", args.reason)
            _audit(app, "cli.kill-switch", "kill-switch", args.by, args.reason, {"engaged": state["engaged"]})
            print(json.dumps(state, default=_default, indent=2))
        elif args.command == "check":
            problems = check(app) + check_query_login(app)
            print(json.dumps({"ok": not problems, "problems": problems}, indent=2))
            return 0 if not problems else 1
    except StoreError as exc:
        print(f"warehouse_ops.admin: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
