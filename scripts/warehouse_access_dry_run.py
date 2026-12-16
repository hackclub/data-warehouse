#!/usr/bin/env python3
"""Show what warehouse_access_reconcile_job would change, without changing anything.

Runs the reconcile's own plan (orpheus_engine/defs/warehouse_access/reconcile.py)
in a read-only session and prints counts only: never an email address, a role
name or a schema of a person.

    PYTHONPATH=. .venv/bin/python scripts/warehouse_access_dry_run.py --env-file <file with WAREHOUSE_COOLIFY_URL>

The agents' login can run it: the plan reads ops.permission_effective_grants,
ops.airtable_sync_state and the system catalogs. Pass --json for one JSON object.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any, Sequence

import psycopg2

from orpheus_engine.defs.warehouse_access import reconcile as ra
from scripts.provision_warehouse_reader import _parse_env_text

URL_ENV_VAR = "WAREHOUSE_COOLIFY_URL"
SESSION_OPTIONS = "-c default_transaction_read_only=on -c statement_timeout=300000 -c lock_timeout=5000"

BREAKDOWN_SQL = """
SELECT source_system, resource_type, grant_source, count(*) AS grant_rows,
       count(DISTINCT lower(trim(principal_email))) AS principals
FROM ops.permission_effective_grants
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
"""


def _included(source: str, resource_type: str, grant_source: str) -> bool:
    if source == ra.ORCHARD:
        return resource_type == "database" and grant_source in ra.ORCHARD_GRANT_SOURCES
    if source == ra.AIRTABLE:
        return resource_type == "base" and grant_source in ra.AIRTABLE_GRANT_SOURCES
    return False


def dry_run(conn: Any, config: ra.AccessConfig = ra.AccessConfig()) -> dict[str, Any]:
    started = time.monotonic()
    # Judge grantability as the reconcile's own login, the tables' owner.
    desired, live, changes, gaps, ungrantable = ra.plan(conn, config, actor=config.owner_role)
    plan_seconds = round(time.monotonic() - started, 2)
    with conn.cursor() as cur:
        cur.execute(BREAKDOWN_SQL)
        breakdown = [
            {
                "source_system": r[0], "resource_type": r[1], "grant_source": r[2],
                "grant_rows": r[3], "principals": r[4], "included": _included(r[0], r[1], r[2]),
            }
            for r in cur.fetchall()
        ]
        cur.execute("SELECT count(*) FROM ops.airtable_sync_state")
        sync_state_rows = cur.fetchone()[0]
    conn.rollback()
    ages = ra.load_permission_sync_ages(conn)
    per_person = sorted(len(s) for s in desired.people.values())
    ysws = "base_airtable_unified_ysws_projects_db"
    return {
        "plan_seconds": plan_seconds,
        "desired": desired.stats,
        "grant_breakdown": breakdown,
        "airtable_sync_state_rows": sync_state_rows,
        "managed_schemas_live": len(live.managed_schemas),
        "shared_schemas_present": sorted(live.shared_present),
        "unified_ysws_projects_db": {
            "schema_exists": ysws in live.managed_schemas,
            "people": sum(1 for s in desired.people.values() if ysws in s),
        },
        "schemas_per_person": {
            "min": per_person[0] if per_person else 0,
            "median": per_person[len(per_person) // 2] if per_person else 0,
            "max": per_person[-1] if per_person else 0,
        },
        "existing_person_roles": len(live.roles),
        "planned_role_changes": ra._count(changes),
        "planned_statements": len(changes) + len(gaps),
        "planned_select_grants": ra._count(gaps),
        "relations_other_owner": ungrantable,
        # A reconcile would fail with upstream_stale:<source> for each listed source.
        "permission_sync_age_seconds": {
            s: None if age is None else int(age.total_seconds()) for s, age in ages.items()
        },
        "upstream_stale": ra.stale_upstream_sources(ages),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Dry-run the warehouse access reconcile (read-only, counts only).")
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    url = _parse_env_text(args.env_file.read_text()).get(URL_ENV_VAR)
    if not url:
        print(f"{URL_ENV_VAR} is not in {args.env_file}", file=sys.stderr)
        return 2
    conn = psycopg2.connect(url, connect_timeout=15, options=SESSION_OPTIONS, application_name="warehouse-access-dry-run")
    conn.set_session(readonly=True)
    try:
        result = dry_run(conn)
    finally:
        conn.close()
    if args.json:
        print(json.dumps(result, sort_keys=True, default=str))
        return 0
    for key, value in result.items():
        if key == "grant_breakdown":
            print("grant_breakdown:")
            for row in value:
                flag = "include" if row["included"] else "exclude"
                print(
                    f"  {flag} {row['source_system']}/{row['resource_type']}/{row['grant_source']}: "
                    f"{row['grant_rows']} rows, {row['principals']} principals"
                )
        else:
            print(f"{key}: {json.dumps(value, sort_keys=True, default=str)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
