#!/usr/bin/env python3
"""Run the warehouse integrity checks once, read-only, and print the findings.

The same checks ``warehouse_integrity_monitor_job`` runs every 30 minutes
(``orpheus_engine/defs/integrity``), without recording or announcing anything:
use it to dry-run a change to the checks against production, or to see the
current findings from a workstation.

    PYTHONPATH=. .venv/bin/python scripts/warehouse_integrity_check.py \\
        --env-file <.env> [--json] [--area job_failures ...]

It reads ``PROD_DAGSTER_DB_URL`` (the Dagster instance database; a read-only
login) and ``WAREHOUSE_COOLIFY_URL`` (the warehouse; a read-only login is
enough) from the environment or ``--env-file``. Dagster is read through
Dagster's own Postgres storage with table creation off, and the warehouse in a
read-only session. Credentials are never printed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

DAGSTER_URL_ENV = "PROD_DAGSTER_DB_URL"
WAREHOUSE_URL_ENV = "WAREHOUSE_COOLIFY_URL"
_INSTANCE_URL_ENV = "ORPHEUS_INTEGRITY_DAGSTER_URL"

INSTANCE_YAML = f"""
storage:
  postgres:
    postgres_url:
      env: {_INSTANCE_URL_ENV}
    should_autocreate_tables: false
"""


def read_env_file(path: Path) -> dict[str, str]:
    """KEY=VALUE lines; values may be quoted. Never ``source`` it: URLs contain ``&``."""
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip().removeprefix("export ").strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values[key] = value
    return values


def open_instance(dagster_url: str, home: Path):
    import dagster as dg

    (home / "dagster.yaml").write_text(INSTANCE_YAML, encoding="utf-8")
    # SQLAlchemy only knows the postgresql:// spelling.
    if dagster_url.startswith("postgres://"):
        dagster_url = "postgresql://" + dagster_url[len("postgres://"):]
    os.environ[_INSTANCE_URL_ENV] = dagster_url
    return dg.DagsterInstance.from_config(str(home))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--json", action="store_true", help="print findings as JSON")
    parser.add_argument("--area", action="append", help="only print findings of this area")
    args = parser.parse_args(argv)

    env = dict(os.environ)
    if args.env_file:
        env = {**read_env_file(args.env_file), **{k: v for k, v in os.environ.items() if k in (DAGSTER_URL_ENV, WAREHOUSE_URL_ENV)}}
    missing = [name for name in (DAGSTER_URL_ENV, WAREHOUSE_URL_ENV) if not env.get(name)]
    if missing:
        print(f"missing: {', '.join(missing)}", file=sys.stderr)
        return 2

    import psycopg2

    from orpheus_engine.defs.integrity.monitor import WAREHOUSE_SESSION_OPTIONS, evaluate

    started = time.monotonic()
    now = datetime.now(timezone.utc)
    with tempfile.TemporaryDirectory(prefix="integrity-instance-") as home:
        instance = open_instance(env[DAGSTER_URL_ENV], Path(home))
        conn = psycopg2.connect(env[WAREHOUSE_URL_ENV], connect_timeout=15, options=WAREHOUSE_SESSION_OPTIONS)
        conn.autocommit = True
        try:
            result = evaluate(instance, conn, now=now)
        finally:
            conn.close()
            instance.dispose()
    elapsed = round(time.monotonic() - started, 2)

    findings = [f for f in result.findings if not args.area or f.area in args.area]
    if args.json:
        print(
            json.dumps(
                {
                    "evaluated_at": now.isoformat(),
                    "seconds_total": elapsed,
                    "seconds_by_area": result.seconds,
                    "scanned": result.scanned,
                    "findings": [
                        {
                            "fingerprint": f.fingerprint,
                            "check": f.check,
                            "subject": f.subject,
                            "severity": f.severity,
                            "summary": f.summary,
                            "remediation": f.remediation,
                            "details": json.loads(f.details_json()),
                        }
                        for f in findings
                    ],
                },
                indent=2,
            )
        )
    else:
        print(f"Scanned {result.scanned} in {elapsed}s ({result.seconds})")
        for f in sorted(findings, key=lambda f: (f.severity != "critical", f.check, f.subject)):
            print(f"{f.severity:8} {f.check} [{f.subject}] {f.summary}")
        print(f"{len(findings)} finding(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
