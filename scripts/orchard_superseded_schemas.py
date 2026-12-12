#!/usr/bin/env python3
"""List superseded copies of Orchard databases, and render a reviewed drop. Read-only.

A ``base_orchard_*`` schema that no sync registry names, but that the Orchard
catalog history ties to a database now syncing elsewhere, is an orphan. Each is
classified ``superseded`` (every table is in its replacement, which is current,
and nothing depends on it) or ``needs_review`` (with reasons). See
``orpheus_engine/defs/orchard_sync/superseded.py``.

    PYTHONPATH=. uv run python scripts/orchard_superseded_schemas.py check --env-file <.env> [--json]
    PYTHONPATH=. uv run python scripts/orchard_superseded_schemas.py render-drop-sql --env-file <.env> \\
        --schema <name> [--schema <name> ...]

``check`` prints one line per orphan and exits 0. ``render-drop-sql`` prints
guarded SQL for schemas that are superseded now and refuses any other; it never
runs it. Dropping needs approval, then ``bin/warehouse-admin-psql --reason ...``.
Both connect with ``WAREHOUSE_COOLIFY_URL`` from the env file in a read-only
session (the agents' login in the parent ``.env``).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Sequence

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from orpheus_engine.defs.orchard_sync.superseded import (  # noqa: E402
    VERDICT_SUPERSEDED,
    find_orphan_schemas,
    render_drop_sql,
)


def _connect_readonly(env_file: Path):
    import psycopg2

    from scripts.provision_warehouse_reader import _parse_env_text

    url = _parse_env_text(env_file.read_text(encoding="utf-8")).get("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise SystemExit(f"WAREHOUSE_COOLIFY_URL is not in {env_file}")
    conn = psycopg2.connect(url, application_name="orchard-superseded-schemas-check", connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET default_transaction_read_only = on")
        cur.execute("SET statement_timeout = '120s'")
    return conn


def _orphans(env_file: Path):
    conn = _connect_readonly(env_file)
    try:
        with conn.cursor() as cur:
            return find_orphan_schemas(cur)
    finally:
        conn.close()


def cmd_check(args: argparse.Namespace) -> int:
    started = time.monotonic()
    orphans = _orphans(args.env_file)
    elapsed = time.monotonic() - started
    superseded = [o for o in orphans if o.verdict == VERDICT_SUPERSEDED]
    review = [o for o in orphans if o.verdict != VERDICT_SUPERSEDED]
    if args.json:
        print(json.dumps({
            "superseded": [o.as_dict() for o in superseded],
            "needs_review": [o.as_dict() for o in review],
            "seconds": round(elapsed, 2),
        }, indent=2))
        return 0
    for orphan in orphans:
        target = orphan.replacement or "-"
        print(f"{orphan.verdict:<13} {orphan.schema_name} -> {target} ({orphan.relation_count} relations)")
        for reason in orphan.reasons:
            print(f"    - {reason}")
    print(
        f"{len(orphans)} orphan base_orchard_* schemas with sync history: "
        f"{len(superseded)} superseded, {len(review)} need review "
        f"({sum(o.relation_count for o in superseded)} relations superseded; {elapsed:.1f} s)."
    )
    return 0


def cmd_render_drop_sql(args: argparse.Namespace) -> int:
    orphans = _orphans(args.env_file)
    try:
        sys.stdout.write(render_drop_sql(orphans, args.schema))
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    check = sub.add_parser("check", help="list orphan base_orchard_* schemas and their verdicts")
    check.add_argument("--env-file", type=Path, required=True)
    check.add_argument("--json", action="store_true")
    check.set_defaults(func=cmd_check)
    drop = sub.add_parser("render-drop-sql", help="print guarded DROP SQL for superseded schemas")
    drop.add_argument("--env-file", type=Path, required=True)
    drop.add_argument("--schema", action="append", required=True)
    drop.set_defaults(func=cmd_render_drop_sql)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
