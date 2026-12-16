"""Offline helpers for timeline mappings. No database connection.

    python -m orpheus_engine.timeline validate mapping.json
    python -m orpheus_engine.timeline convert-legacy legacy.json > mapping.json
    python -m orpheus_engine.timeline render-install [--owner hc_warehouse_ops] > install.sql

``validate`` checks a version 2 document's structure (the Ops API also checks
it against the live catalog). ``convert-legacy`` turns the experiment's version
1 document (``marts_one_off_timeline_experiment.active_mapping.definition``)
into version 2. ``render-install`` prints the administrator's install SQL; run
it with ``bin/warehouse-admin-psql``.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from . import install, spec


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m orpheus_engine.timeline", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    v = sub.add_parser("validate")
    v.add_argument("mapping", type=Path)
    c = sub.add_parser("convert-legacy")
    c.add_argument("legacy", type=Path)
    r = sub.add_parser("render-install")
    r.add_argument("--owner", default="hc_warehouse_ops")
    args = parser.parse_args(argv)
    try:
        if args.command == "validate":
            plan = spec.plan(spec.loads(args.mapping.read_text()))
            print(json.dumps({"program": plan.program, "kinds": list(plan.kinds),
                              "relations": list(plan.relations()),
                              "spec_sha256": spec.sha256(spec.loads(args.mapping.read_text()))}, indent=2))
        elif args.command == "convert-legacy":
            print(json.dumps(spec.from_legacy(spec.loads(args.legacy.read_text())), indent=2, sort_keys=True))
        else:
            sys.stdout.write(install.render_sql(args.owner))
    except (OSError, spec.SpecError) as exc:
        print(f"timeline: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
