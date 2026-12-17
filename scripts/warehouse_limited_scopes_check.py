#!/usr/bin/env python3
"""Check the limited permission scopes against a warehouse, without changing anything.

For each scope in orpheus_engine/defs/warehouse_access/limited_scopes.py it
prints, in a read-only session:

* whether each view's SQL compiles against the live source tables (``EXPLAIN``
  only; no row is read), so a missing or renamed source column shows before an
  apply;
* with ``--count``, how many rows each relation would return (counts only, never
  a value) and how long that took (the heartbeat view is counted over its last
  day only);
* with ``--leaks``, per relation, how many rows' *projected* values look like an
  email, a street address, a postal code or digits in a location column, or
  contain the row's own address, postal code or city (``leak_scan_sql``; counts
  only). Every relation must have none, except the heartbeat view's unguarded
  columns (editor names and enums), which are reported only; the heartbeat
  view is scanned over the last ``--days``;
* the isolation problems ``check_isolation`` finds for the scope's role (before
  the first apply: "role ... does not exist"), whether ``ops.warehouse_limited_scopes``
  says it is ready, and whether the definition applied is the one in this code
  (``definition_matches``; false until the job has run after a deploy).

    PYTHONPATH=. .venv/bin/python scripts/warehouse_limited_scopes_check.py --env-file <file with WAREHOUSE_COOLIFY_URL> [--count] [--leaks [--days N]] [--json]

The agents' login can run it. Exit status 1 when a relation does not compile,
an applied scope is not isolated or not this code's definition, or (with
--leaks) a count that must be 0 is not.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
import time
from pathlib import Path
from typing import Any, Sequence

import psycopg2

from orpheus_engine.defs.warehouse_access import limited_scopes as ls
from scripts.provision_warehouse_reader import _parse_env_text

URL_ENV_VAR = "WAREHOUSE_COOLIFY_URL"
SESSION_OPTIONS = "-c default_transaction_read_only=on -c statement_timeout=300000 -c lock_timeout=5000"
# The heartbeat view is counted over one day of heartbeats (an index range scan),
# never in full (hundreds of millions of rows).
RECENT_WINDOW = "src.time >= extract(epoch FROM now() - interval '1 day')"


def _relation_sql(relation: ls.Relation, recent_only: bool) -> str:
    if recent_only:
        relation = dataclasses.replace(
            relation, where=" AND ".join(w for w in (relation.where, RECENT_WINDOW) if w),
        )
    return relation.select_sql()


def leak_counts(conn: Any, relation: ls.Relation, *, days: int = 1) -> dict[str, Any]:
    """Run ``ls.leak_scan_sql`` for one relation: counts only, never a value.

    The heartbeat view is scanned over its last ``days`` days. Every count in
    ``failing`` must be 0 (``ls.must_be_clean``: every check of a function
    relation, and the guarded columns of the heartbeat view); the heartbeat
    view's other columns are reported only.
    """
    window = (
        f"src.time >= extract(epoch FROM now() - interval '{int(days)} days')"
        if relation.kind == "view" else ""
    )
    query, labels = ls.leak_scan_sql(relation, extra_where=window)
    started = time.monotonic()
    with conn.cursor() as cur:
        cur.execute(query)
        row = cur.fetchone()
    conn.rollback()
    counts = dict(zip(labels, row[1:]))
    return {
        "rows": row[0],
        "window_days": int(days) if window else None,
        "checks": len(labels),
        "offending": {k: v for k, v in counts.items() if v},
        "failing": {k: v for k, v in counts.items() if v and ls.must_be_clean(relation, k)},
        "strict": relation.kind == "function",
        "seconds": round(time.monotonic() - started, 2),
    }


def check(conn: Any, *, count: bool = False, leaks: bool = False, days: int = 1) -> dict[str, Any]:
    out: dict[str, Any] = {"scopes": []}
    for scope in ls.SCOPES:
        entry: dict[str, Any] = {
            "scope": scope.name, "role": scope.role, "schema": scope.schema,
            "definition_sha256": scope.definition_sha256(), "relations": [],
        }
        for relation in scope.relations:
            item: dict[str, Any] = {
                "name": relation.name, "kind": relation.kind, "source": relation.source,
                "columns": [c.name for c in relation.columns],
            }
            with conn.cursor() as cur:
                try:
                    cur.execute("EXPLAIN " + relation.select_sql())
                    cur.fetchall()
                    item["compiles"] = True
                except psycopg2.Error as exc:
                    item["compiles"] = False
                    item["error"] = (exc.pgerror or str(exc)).strip().splitlines()[0]
            conn.rollback()
            if count and item["compiles"]:
                recent = relation.kind == "view"
                started = time.monotonic()
                with conn.cursor() as cur:
                    cur.execute(f"SELECT count(*) FROM ({_relation_sql(relation, recent)}) AS r")
                    item["rows_last_day" if recent else "rows"] = cur.fetchone()[0]
                item["count_seconds"] = round(time.monotonic() - started, 2)
                conn.rollback()
            if leaks and item["compiles"]:
                item["leaks"] = leak_counts(conn, relation, days=days)
            entry["relations"].append(item)
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (ls.SCOPES_TABLE,))
            if cur.fetchone()[0]:
                cur.execute(
                    f"SELECT status, applied_at::text, definition_sha256 FROM {ls.SCOPES_TABLE} WHERE scope_name = %s",
                    (scope.name,),
                )
                row = cur.fetchone()
                entry["recorded"] = (
                    {"status": row[0], "applied_at": row[1],
                     # The views in prod are the ones this code defines (and --leaks scanned).
                     "definition_matches": row[2] == entry["definition_sha256"]}
                    if row else None
                )
            else:
                entry["recorded"] = None
            entry["isolation_problems"] = ls.check_isolation(cur, scope)
        conn.rollback()
        entry["applied"] = entry["recorded"] is not None
        out["scopes"].append(entry)
    out["ok"] = all(
        all(r["compiles"] for r in s["relations"])
        and (not s["applied"] or (not s["isolation_problems"] and s["recorded"]["definition_matches"]))
        and not any(r.get("leaks", {}).get("failing") for r in s["relations"])
        for s in out["scopes"]
    )
    return out


def _print(result: dict[str, Any]) -> None:
    for s in result["scopes"]:
        print(f"Scope {s['scope']} (role {s['role']}, schema {s['schema']})")
        print(f"  recorded: {s['recorded']}")
        for r in s["relations"]:
            status = "compiles" if r["compiles"] else f"DOES NOT COMPILE: {r.get('error')}"
            counted = ""
            if "rows" in r:
                counted = f", {r['rows']} rows ({r['count_seconds']} s)"
            elif "rows_last_day" in r:
                counted = f", {r['rows_last_day']} rows in the last day ({r['count_seconds']} s)"
            print(f"  {r['name']} ({r['kind']} over {r['source']}, {len(r['columns'])} columns): {status}{counted}")
            if "leaks" in r:
                lk = r["leaks"]
                scope_of = f"last {lk['window_days']} day(s), " if lk["window_days"] else ""
                found = ", ".join(f"{k}={v}" for k, v in sorted(lk["offending"].items())) or "none"
                kind = "must be none" if lk["strict"] else "guarded columns must be none, others reported"
                if lk["failing"]:
                    kind += "; FAILING: " + ", ".join(f"{k}={v}" for k, v in sorted(lk["failing"].items()))
                print(f"    leak scan ({scope_of}{lk['rows']} rows, {lk['checks']} checks, {lk['seconds']} s; {kind}): {found}")
        problems = s["isolation_problems"]
        print("  isolation: " + ("ok" if not problems else "; ".join(problems)))
    print("OK" if result["ok"] else "PROBLEMS FOUND")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", type=Path, help=f"file with {URL_ENV_VAR}")
    parser.add_argument("--count", action="store_true", help="count rows per relation (read-only)")
    parser.add_argument("--leaks", action="store_true",
                        help="count projected values that look like emails, street addresses or the row's own location (read-only; counts only)")
    parser.add_argument("--days", type=int, default=1, help="heartbeat window for --leaks, in days (default 1)")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    env = _parse_env_text(args.env_file.read_text()) if args.env_file else {}
    url = env.get(URL_ENV_VAR) or __import__("os").environ.get(URL_ENV_VAR)
    if not url:
        print(f"{URL_ENV_VAR} is required (--env-file or the environment)", file=sys.stderr)
        return 2
    conn = psycopg2.connect(url, options=SESSION_OPTIONS, connect_timeout=15,
                            application_name="warehouse_limited_scopes_check")
    try:
        result = check(conn, count=args.count, leaks=args.leaks, days=args.days)
    finally:
        conn.close()
    if args.json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        _print(result)
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
