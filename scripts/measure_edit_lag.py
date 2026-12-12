#!/usr/bin/env python3
"""Measure the time from a source edit to its appearance in the warehouse.

Read-only on both sides. Polls a source table and its warehouse copy and
follows every edit made after the start until the warehouse holds it (see
orpheus_engine/defs/freshness/edit_lag.py for the method):

    PYTHONPATH=. .venv/bin/python scripts/measure_edit_lag.py --env-file <file> \\
        --source-url-env <SOURCE_URL_VAR> \\
        --table 'public.posts=base_orchard_example.posts:id:updated_at' \\
        --table 'public.events=base_orchard_example.events:id:created_at' \\
        --interval 60 --duration 3600 --json-out <scratch>/lag.json

Each --table is ``[src_schema.]table=wh_schema.wh_table:key[,key]:edit_column``.
Use ``updated_at`` to follow updates and inserts, ``created_at`` for inserts only.

Without --source-url-env the warehouse copy is its own source (no source login
needed): an edit is seen when it first appears. Pass --settle (seconds) so the
summary keeps only edits made that long before the end, old enough to have
appeared; set it above the longest lag you expect (for example 2400 when a table
can wait 30 minutes for a copy).
The source read is ``WHERE <edit_column> > <start>``: without an index on that
column it scans the table each poll, so follow tables of modest size or raise
--interval.

For ``base_orchard_*`` tables it also prints, each poll, when the Orchard sync
last checked the database (``ops.orchard_sync_state.last_synced_at``) and last
copied the table (``ops.orchard_table_sync_state.last_synced_at``), so the
measured lag can be set against the time freshness reports.

Output is counts and seconds only, never row values or keys.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

import psycopg2

from orpheus_engine.defs.freshness.edit_lag import (
    DEFAULT_MAX_EDITS_PER_POLL,
    EDIT_COL,
    EditLagTracker,
    LagTableSpec,
    current_lag_seconds,
    read_source_edits,
    read_warehouse_versions,
    warehouse_key_types,
)
from scripts.provision_warehouse_reader import _parse_env_text

APPLICATION_NAME = "measure-edit-lag"
SESSION_OPTIONS = (
    "-c default_transaction_read_only=on -c statement_timeout=60000 "
    "-c lock_timeout=5000 -c idle_in_transaction_session_timeout=60000 -c TimeZone=UTC"
)
# Edits up to this long before the start are read too, so a source clock a
# little behind ours does not hide edits made right after the start.
CLOCK_MARGIN = timedelta(minutes=2)

_ORCHARD_CHECKED_SQL = """
SELECT s.last_synced_at, t.last_synced_at, t.strategy
FROM ops.orchard_sync_table_status st
JOIN ops.orchard_sync_state s ON s.database_id = st.database_id
LEFT JOIN ops.orchard_table_sync_state t
  ON t.database_id = st.database_id AND t.source_schema = st.source_schema AND t.table_name = st.table_name
WHERE st.target_schema = %s AND st.warehouse_table_name = %s
LIMIT 1
"""


def connect(url: str) -> Any:
    conn = psycopg2.connect(url, connect_timeout=15, application_name=APPLICATION_NAME, options=SESSION_OPTIONS)
    conn.autocommit = True  # no idle transaction holding locks between polls
    return conn


def db_now(conn: Any) -> datetime:
    with conn.cursor() as cur:
        cur.execute("SELECT clock_timestamp()")
        return cur.fetchone()[0]


def orchard_checked(conn: Any, spec: LagTableSpec) -> dict[str, Any] | None:
    """When the Orchard sync last checked this table's database and copied the table."""
    if not spec.warehouse_schema.startswith("base_orchard_"):
        return None
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('ops.orchard_sync_table_status') IS NOT NULL")
        if not cur.fetchone()[0]:
            return None
        cur.execute(_ORCHARD_CHECKED_SQL, (spec.warehouse_schema, spec.warehouse_table))
        row = cur.fetchone()
    if row is None:
        return None
    return {"database_checked_at": row[0], "table_copied_at": row[1], "strategy": row[2]}


def _age(now: datetime, then: datetime | None) -> str:
    return "-" if then is None else f"{(now - then).total_seconds():.0f}s"


def run(
    source_url: str | None,
    warehouse_url: str,
    specs: Sequence[LagTableSpec],
    *,
    interval_s: float,
    duration_s: float,
    max_rows: int,
    settle_s: float = 0.0,
    out=sys.stdout,
    sleep=time.sleep,
) -> dict[str, Any]:
    wh = connect(warehouse_url)
    src = connect(source_url) if source_url else wh
    try:
        key_types = {s.label: warehouse_key_types(wh, s) for s in specs}
        started_at = db_now(wh)
        skew_s = (db_now(src) - db_now(wh)).total_seconds()
        print(f"start {started_at.isoformat()} source clock minus warehouse clock {skew_s:+.1f}s", file=out)
        trackers = {s.label: EditLagTracker(started_at) for s in specs}
        last_checked: dict[str, Any] = {}
        deadline = started_at + timedelta(seconds=duration_s)
        while True:
            for spec in specs:
                tracker = trackers[spec.label]
                read_spec = spec if source_url else spec.warehouse_only()
                source = read_source_edits(src, read_spec, started_at - CLOCK_MARGIN, max_rows=max_rows)
                if source.height >= max_rows:
                    print(f"{spec.label}: {max_rows} edits in one poll; lag is a lower bound", file=out)
                if source_url:
                    keys = tracker.keys_to_check(source)
                    warehouse = read_warehouse_versions(wh, spec, keys, key_types[spec.label])
                else:
                    warehouse = source  # the copy is its own source: what it holds has appeared
                polled_at = db_now(wh)
                tracker.observe(polled_at, source, warehouse)
                checked = orchard_checked(wh, spec)
                if checked:
                    last_checked[spec.label] = checked
                s = tracker.summary(polled_at)
                line = f"{polled_at:%H:%M:%S} {spec.label}: edits {s['edits']} appeared {s['appeared']}"
                if source_url:
                    recent = source.filter(source[EDIT_COL] > started_at)
                    line += (
                        f" missing {s['still_missing']} current lag "
                        f"{current_lag_seconds(recent, warehouse, polled_at):.0f}s"
                    )
                elif s["lag_max_s"] is not None:
                    line += f" max lag {s['lag_max_s']:.0f}s"
                if checked:
                    line += (
                        f" | db checked {_age(polled_at, checked['database_checked_at'])} ago,"
                        f" table copied {_age(polled_at, checked['table_copied_at'])} ago ({checked['strategy']})"
                    )
                print(line, file=out, flush=True)
            if db_now(wh) + timedelta(seconds=interval_s) > deadline:
                break
            sleep(interval_s)
        ended_at = db_now(wh)
        tables = {}
        for spec in specs:
            entry = trackers[spec.label].summary(ended_at, edited_before=ended_at - timedelta(seconds=settle_s))
            entry["edit_column"] = spec.edit_column
            if spec.label in last_checked:
                entry["strategy"] = last_checked[spec.label]["strategy"]
            tables[spec.label] = entry
        return {
            "started_at": started_at.isoformat(),
            "ended_at": ended_at.isoformat(),
            "interval_s": interval_s,
            "mode": "source" if source_url else "warehouse_only",
            "settle_s": settle_s,
            "clock_skew_s": round(skew_s, 1),
            "tables": tables,
        }
    finally:
        if src is not wh:
            src.close()
        wh.close()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--env-file", type=Path, help="dotenv file with the URL variables")
    parser.add_argument("--source-url-env", help="variable holding the source Postgres URL (omit: warehouse only)")
    parser.add_argument("--warehouse-url-env", default="WAREHOUSE_COOLIFY_URL")
    parser.add_argument("--table", action="append", required=True, type=LagTableSpec.parse, dest="tables")
    parser.add_argument("--interval", type=float, default=60.0, help="seconds between polls (default 60)")
    parser.add_argument("--duration", type=float, default=3600.0, help="seconds to measure (default 3600)")
    parser.add_argument("--max-rows", type=int, default=DEFAULT_MAX_EDITS_PER_POLL)
    parser.add_argument("--settle", type=float, default=0.0, help="summarize only edits made this many seconds before the end")
    parser.add_argument("--json-out", type=Path, help="write the summary here as JSON")
    args = parser.parse_args(argv)
    if args.interval <= 0 or args.duration < 0 or args.settle < 0:
        parser.error("--interval must be positive, --duration and --settle non-negative")

    env = _parse_env_text(args.env_file.read_text(encoding="utf-8")) if args.env_file else {}
    urls = {}
    for var in filter(None, (args.source_url_env, args.warehouse_url_env)):
        urls[var] = env.get(var) or os.environ.get(var) or ""
        if not urls[var]:
            parser.error(f"{var} is not set")

    result = run(
        urls.get(args.source_url_env) if args.source_url_env else None,
        urls[args.warehouse_url_env],
        args.tables,
        interval_s=args.interval,
        duration_s=args.duration,
        max_rows=args.max_rows,
        settle_s=args.settle,
    )
    text = json.dumps(result, indent=2, default=str)
    if args.json_out:
        args.json_out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
