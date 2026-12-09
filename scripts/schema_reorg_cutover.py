#!/usr/bin/env python3
"""Phase 2 of the warehouse schema reorganization: rename schemas in place.

Renames every schema to its ``phase2_name`` in warehouse_catalog.json with
``ALTER SCHEMA ... RENAME TO``. A rename moves no data and keeps every table,
view, grant and default privilege (they belong to the schema's OID, not its
name), and queries already running keep their resolved tables. It breaks every
query, dbt model, Sling target, dashboard and app that names the old schema, so
Phase 2 ships with the code changes that use the new names and a Metabase
update. This script only handles the database side.

All renames run in one transaction under a short lock timeout: they all happen
or none do. Without --execute nothing is sent.

    # 1. Before: save each schema's grants (read-only, as the agents' login)
    PYTHONPATH=. .venv/bin/python scripts/schema_reorg_cutover.py snapshot \\
        --env-file <.env> --out <scratch>/acl-before.json
    # 2. The SQL (dry run), then send it through bin/warehouse-admin-psql
    ... sql [--only hcb stardance ...]
    ... run --reason "phase 2 schema cutover" [--only ...] [--execute]
    # 3. After: check names and grants (read-only)
    ... verify --env-file <.env> --snapshot <scratch>/acl-before.json [--only ...]
    # Rollback: the reverse renames
    ... sql --rollback [--only ...]

``regrant`` renders GRANT USAGE statements from a snapshot onto the new names. A
rename keeps grants, so this is only for repairing drift that verify reports.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from orpheus_engine import warehouse_catalog as wc  # noqa: E402

LOCK_TIMEOUT = "5s"
ADMIN_PSQL = REPO_ROOT / "bin" / "warehouse-admin-psql"


def _ident(name: str) -> str:
    if not name or "\x00" in name:
        raise ValueError(f"bad identifier {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def select_renames(only: Sequence[str] | None = None, rollback: bool = False) -> list[tuple[str, str]]:
    """(from, to) pairs; --only takes current (Phase 1) schema names."""
    renames = list(wc.phase2_renames())
    if only:
        known = {old for old, _ in renames}
        unknown = sorted(set(only) - known)
        if unknown:
            raise ValueError(f"no Phase 2 rename for: {unknown}")
        renames = [(old, new) for old, new in renames if old in only]
    if rollback:
        renames = [(new, old) for old, new in renames]
    return renames


def render_cutover_sql(renames: Sequence[tuple[str, str]]) -> str:
    """One transaction: check every source exists and no target does, then rename."""
    if not renames:
        raise ValueError("nothing to rename")
    sources = [old for old, _ in renames]
    targets = [new for _, new in renames]
    if len(set(targets)) != len(targets) or set(sources) & set(targets):
        raise ValueError("renames must have distinct targets that are not also sources")
    pairs = ", ".join(f"({_literal(o)}, {_literal(n)})" for o, n in renames)
    lines = [
        "BEGIN;",
        f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};",
        "DO $$ DECLARE missing text; taken text; BEGIN",
        "  SELECT string_agg(o, ', ') FILTER (WHERE to_regnamespace(o) IS NULL),",
        "         string_agg(n, ', ') FILTER (WHERE to_regnamespace(n) IS NOT NULL)",
        f"    INTO missing, taken FROM (VALUES {pairs}) v(o, n);",
        "  IF missing IS NOT NULL OR taken IS NOT NULL THEN",
        "    RAISE EXCEPTION 'cutover refused: missing sources [%], existing targets [%]',",
        "      coalesce(missing, ''), coalesce(taken, '');",
        "  END IF;",
        "END $$;",
    ]
    lines += [f"ALTER SCHEMA {_ident(old)} RENAME TO {_ident(new)};" for old, new in renames]
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def snapshot_acls(cur, schemas: Sequence[str]) -> dict[str, dict]:
    """Owner and grants per schema, plus how many tables it holds, keyed by schema name."""
    cur.execute(
        """
        SELECT n.nspname, pg_get_userbyid(n.nspowner),
               coalesce((SELECT array_agg(DISTINCT format('%%s:%%s',
                              CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END,
                              a.privilege_type))
                         FROM aclexplode(n.nspacl) a WHERE a.grantee <> n.nspowner), '{}'),
               (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid AND c.relkind IN ('r','p','v','m','f'))
        FROM pg_namespace n WHERE n.nspname = ANY(%s)
        """,
        (list(schemas),),
    )
    return {
        name: {"owner": owner, "grants": sorted(grants), "relations": int(count)}
        for name, owner, grants, count in cur.fetchall()
    }


def verify(cur, renames: Sequence[tuple[str, str]], before: dict[str, dict] | None) -> list[str]:
    """Failures after a cutover: names, owners, grants and relation counts carried over."""
    failures = []
    after = snapshot_acls(cur, [n for _, n in renames] + [o for o, _ in renames])
    for old, new in renames:
        if old in after:
            failures.append(f"{old} still exists")
        if new not in after:
            failures.append(f"{new} does not exist")
            continue
        if before is not None:
            if old not in before:
                failures.append(f"{old} is not in the snapshot")
                continue
            for key in ("owner", "grants", "relations"):
                if before[old][key] != after[new][key]:
                    failures.append(f"{new} {key} changed: {before[old][key]} -> {after[new][key]}")
    return failures


def render_regrant_sql(renames: Sequence[tuple[str, str]], before: dict[str, dict]) -> str:
    lines = ["BEGIN;"]
    for old, new in renames:
        for grant in before.get(old, {}).get("grants", []):
            grantee, privilege = grant.rsplit(":", 1)
            target = "PUBLIC" if grantee == "PUBLIC" else _ident(grantee.strip('"'))
            lines.append(f"GRANT {privilege} ON SCHEMA {_ident(new)} TO {target};")
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def _connect_readonly(env_file: Path):
    import psycopg2

    from scripts.provision_warehouse_reader import _parse_env_text

    url = _parse_env_text(env_file.read_text(encoding="utf-8")).get("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise SystemExit(f"WAREHOUSE_COOLIFY_URL is not in {env_file}")
    conn = psycopg2.connect(url, application_name="schema-reorg-cutover-check", connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET default_transaction_read_only = on")
    return conn


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("sql", "run", "verify", "snapshot", "regrant"):
        p = sub.add_parser(name)
        p.add_argument("--only", nargs="+", help="current (Phase 1) schema names")
        if name in ("sql", "run"):
            p.add_argument("--rollback", action="store_true", help="the reverse renames")
        if name == "run":
            p.add_argument("--reason", required=True)
            p.add_argument("--execute", action="store_true", help="really send it (default: dry run)")
        if name in ("verify", "snapshot"):
            p.add_argument("--env-file", type=Path, required=True)
        if name == "snapshot":
            p.add_argument("--out", type=Path, required=True)
        if name in ("verify", "regrant"):
            p.add_argument("--snapshot", type=Path, required=(name == "regrant"))
    args = parser.parse_args(argv)

    rollback = getattr(args, "rollback", False)
    renames = select_renames(args.only, rollback=rollback)
    if args.command == "sql":
        sys.stdout.write(render_cutover_sql(renames))
        return 0
    if args.command == "run":
        sql = render_cutover_sql(renames)
        if not args.execute:
            sys.stdout.write(sql)
            print(f"-- dry run: would send {len(renames)} renames with {ADMIN_PSQL.name} --reason {args.reason!r}")
            return 0
        return subprocess.run([sys.executable, str(ADMIN_PSQL), "--reason", args.reason, "-c", sql]).returncode
    if args.command == "regrant":
        sys.stdout.write(render_regrant_sql(renames, json.loads(args.snapshot.read_text())))
        return 0
    conn = _connect_readonly(args.env_file)
    try:
        with conn.cursor() as cur:
            if args.command == "snapshot":
                data = snapshot_acls(cur, [old for old, _ in renames])
                args.out.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
                print(f"saved {len(data)} schemas to {args.out}")
                return 0
            before = json.loads(args.snapshot.read_text()) if args.snapshot else None
            failures = verify(cur, renames, before)
    finally:
        conn.close()
    for failure in failures:
        print(f"FAIL  {failure}")
    print(f"{len(renames)} renames checked, {len(failures)} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
