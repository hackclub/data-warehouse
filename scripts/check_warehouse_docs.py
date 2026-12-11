#!/usr/bin/env python3
"""Compare the documented tables and columns with the live warehouse. Read-only.

The dbt YAML descriptions are persisted as Postgres comments by
orpheus_engine_dbt/macros/warehouse_docs.sql: each model's derived_* table and
marts_* view, and every source table with meta: {warehouse_docs: true}. This
script asks dbt for that same list (warehouse_docs_entries(), through
`bin/warehouse-dbt compile`, the everyday read-only login) and checks it
against the database:

    scripts/check_warehouse_docs.py              # live warehouse, read-only login
    scripts/check_warehouse_docs.py --strict     # also fail when a comment differs
    scripts/check_warehouse_docs.py --entries docs.json --dsn-env TEST_DSN

It reports, per relation, what is missing (a documented relation or column
that does not exist: a typo in the YAML, or a column a model dropped) and
what differs (a comment not yet written: before the first dbt run after a
deploy, or after a reload dropped a base table). Missing names always fail;
differences fail only with --strict.

Exit status: 0 if everything checked out, 1 if anything is missing (or, with
--strict, differs), 2 on usage errors.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
ENTRIES_EXPRESSION = "{{ tojson(warehouse_docs_entries()) }}"


@dataclass
class DocsReport:
    relations: int = 0
    relations_missing: list[str] = field(default_factory=list)
    relation_comments: int = 0
    relation_comments_differ: list[str] = field(default_factory=list)
    columns: int = 0
    columns_missing: list[str] = field(default_factory=list)
    column_comments_differ: list[str] = field(default_factory=list)

    @property
    def missing(self) -> bool:
        return bool(self.relations_missing or self.columns_missing)

    @property
    def differs(self) -> bool:
        return bool(self.relation_comments_differ or self.column_comments_differ)

    def as_dict(self) -> dict:
        return {
            "relations": self.relations,
            "relations_missing": self.relations_missing,
            "relation_comments": self.relation_comments,
            "relation_comments_differ": self.relation_comments_differ,
            "columns": self.columns,
            "columns_missing": self.columns_missing,
            "column_comments_differ": self.column_comments_differ,
        }


def parse_entries(text: str) -> list[dict]:
    """The JSON list in dbt's compile output (anything before it is log noise)."""
    start = text.find("[{")
    if start < 0:
        start = text.find("[]")
    if start < 0:
        raise ValueError("no documentation entries in the dbt output")
    entries, _ = json.JSONDecoder().raw_decode(text[start:])
    for entry in entries:
        if not {"schema", "relation", "comment", "columns"} <= entry.keys():
            raise ValueError(f"malformed entry: {entry!r}")
    return entries


def entries_from_dbt(command: list[str] | None = None) -> list[dict]:
    """warehouse_docs_entries() as dbt renders it from this checkout's project."""
    argv = command or [str(REPO_ROOT / "bin" / "warehouse-dbt"), "compile"]
    result = subprocess.run(
        [*argv, "--quiet", "--inline", ENTRIES_EXPRESSION],
        text=True,
        capture_output=True,
        timeout=900,
    )
    if result.returncode != 0:
        raise RuntimeError(f"dbt compile failed:\n{result.stdout[-3000:]}{result.stderr[-3000:]}")
    return parse_entries(result.stdout)


LIVE_DOCS_SQL = """
SELECT n.nspname, c.relname, obj_description(c.oid, 'pg_class'),
       coalesce(jsonb_object_agg(a.attname, col_description(c.oid, a.attnum))
                FILTER (WHERE a.attname IS NOT NULL), '{}'::jsonb)
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE (n.nspname, c.relname) IN (SELECT * FROM unnest(%s::text[], %s::text[]))
GROUP BY n.nspname, c.relname, c.oid
"""


def check(conn, entries: list[dict]) -> DocsReport:
    """Compare entries with the live catalog. Reads pg_catalog only."""
    schemas = [e["schema"] for e in entries]
    relations = [e["relation"] for e in entries]
    with conn.cursor() as cur:
        cur.execute(LIVE_DOCS_SQL, (schemas, relations))
        live = {(schema, name): (comment, columns) for schema, name, comment, columns in cur.fetchall()}

    report = DocsReport()
    for entry in entries:
        key = (entry["schema"], entry["relation"])
        label = f"{key[0]}.{key[1]}"
        report.relations += 1
        if key not in live:
            report.relations_missing.append(label)
            continue
        comment, columns = live[key]
        if entry["comment"]:
            report.relation_comments += 1
            if comment != entry["comment"]:
                report.relation_comments_differ.append(label)
        for column, text in sorted(entry["columns"].items()):
            report.columns += 1
            if column not in columns:
                report.columns_missing.append(f"{label}.{column}")
            elif columns[column] != text:
                report.column_comments_differ.append(f"{label}.{column}")
    return report


def _print_report(report: DocsReport) -> None:
    print(
        f"{report.relations} documented relations ({len(report.relations_missing)} missing); "
        f"{report.relation_comments} relation comments ({len(report.relation_comments_differ)} differ); "
        f"{report.columns} column comments ({len(report.columns_missing)} columns missing, "
        f"{len(report.column_comments_differ)} differ)"
    )
    for title, items in (
        ("Missing relations", report.relations_missing),
        ("Missing columns", report.columns_missing),
        ("Relation comments that differ", report.relation_comments_differ),
        ("Column comments that differ", report.column_comments_differ),
    ):
        if items:
            print(f"\n{title} ({len(items)}):")
            for item in items:
                print(f"  {item}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("--entries", type=Path, help="JSON from warehouse_docs_entries(), instead of running dbt")
    parser.add_argument(
        "--dsn-env",
        default="WAREHOUSE_COOLIFY_URL",
        help="environment (or parent .env) variable with the database URL; the read-only login by default",
    )
    parser.add_argument("--strict", action="store_true", help="also fail when a live comment differs")
    parser.add_argument("--json", action="store_true", help="print the report as JSON")
    args = parser.parse_args(argv)

    import psycopg2

    sys.path.insert(0, str(REPO_ROOT / "bin"))
    from _warehouse_relay import setting  # noqa: E402 - the same .env lookup as bin/*

    dsn = setting(args.dsn_env)
    if not dsn:
        print(f"{args.dsn_env} is not set in the environment or the parent repo's .env", file=sys.stderr)
        return 2
    entries = parse_entries(args.entries.read_text()) if args.entries else entries_from_dbt()

    conn = psycopg2.connect(dsn, options="-c default_transaction_read_only=on")
    try:
        report = check(conn, entries)
    finally:
        conn.close()

    if args.json:
        print(json.dumps(report.as_dict(), indent=2))
    else:
        _print_report(report)
    return 1 if report.missing or (args.strict and report.differs) else 0


if __name__ == "__main__":
    sys.exit(main())
