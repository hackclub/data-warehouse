#!/usr/bin/env python3
"""Retire the Fivetran finance sheets connector: ``finance_2026`` -> ``base_finance_2026``.

Until 2026-12 a Fivetran Google Sheets connector wrote the finance team's three
sheets to ``finance_2026``. The Dagster asset ``finance_2026_sheets_sync`` now
writes them to ``base_finance_2026`` (same table and column names, ``_row``,
and ``_synced_at`` for ``_fivetran_synced``). Readers that still query
``finance_2026`` (the 2026 leadership dashboard) must keep working until they
switch, so the cutover replaces the Fivetran tables with views of the same names
over ``base_finance_2026`` instead of dropping the schema.

Steps, in order:

    # 1. Read-only: the new tables against Fivetran's, cell by cell (exit 1 on a difference)
    PYTHONPATH=. .venv/bin/python scripts/finance_2026_cutover.py parity --env-file <.env>
    # 2. The cutover SQL (dry run), then send it through bin/warehouse-admin-psql
    ... sql
    ... run --reason "retire Fivetran finance_2026" [--execute]
    # 3. Read-only: views, owners, the dashboard's access, Fivetran's login
    ... check --env-file <.env>
    # Rollback (Fivetran's tables back, as of the cutover; its login back):
    ... sql --rollback / run --rollback --reason "..." [--execute]
    # Later, once nothing reads finance_2026 (then remove it from warehouse_catalog.json):
    ... sql --drop / run --drop --reason "..." [--execute]

The cutover, in one transaction (it waits at most 5 s for a lock):

- refuses unless ``base_finance_2026`` holds all three tables with rows;
- ``ALTER ROLE fivetran NOLOGIN`` and ends its sessions, so the connector can no
  longer write (its frozen snapshot schemas keep their data and owner);
- moves Fivetran's three tables to ``ops.finance_2026_fivetran_<table>``
  (hidden; owner ``hc_warehouse_dagster``; no reader grants), a copy of the last
  Fivetran load for the rollback;
- gives the schema to ``hc_warehouse_dagster`` and creates the views
  ``finance_2026.<table>`` (``security_invoker``): Fivetran's columns in
  Fivetran's order, ``_fivetran_synced`` = ``_synced_at``, the legacy columns
  no sheet has any more as NULL;
- grants SELECT on the views to the logins that could read the tables
  (``zrl_2026-leadership-dashboard_crobat``: major_gifts, monthly_finances).
  Being ``security_invoker``, the views need the same login's SELECT on
  ``base_finance_2026``, which the sync grants on every run.

Without --execute nothing is sent. Running the cutover again fails at the
first step that is already done (the tables are gone) and changes nothing.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path
from typing import Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from orpheus_engine.defs.finance_sheets.parity import (  # noqa: E402
    FINANCE_TABLES,
    NEW_SCHEMA,
    OLD_SCHEMA,
    compare_schemas,
)
from orpheus_engine.defs.finance_sheets.warehouse import READER_GRANTS  # noqa: E402
from scripts.schema_reorg_cutover import (  # noqa: E402
    ADMIN_PSQL,
    LOCK_TIMEOUT,
    SYNC_ROLE,
    _connect_readonly,
    _ident,
    _literal,
)

FIVETRAN_ROLE = "fivetran"
BACKUP_SCHEMA = "ops"
BACKUP_PREFIX = "finance_2026_fivetran_"

# Each Fivetran table's columns, in Fivetran's order (checked 2026-12-14), as
# view expressions over base_finance_2026. The DuckLake hasher's _row_hash and
# _row_hash_at are left out: they were never sheet data.
VIEW_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "major_gifts": (
        ("_row", "_row"),
        ("_fivetran_synced", "_synced_at"),
        ("legal_name", "legal_name"),
        ("amount", "amount"),
        ("internal_name", "internal_name"),
        ("donor_origin", "donor_origin"),
        # Headers renamed before 2026-12: Fivetran kept the columns, all NULL.
        ("leadership_flagged_donation_at", "NULL::text"),
        ("received_at", "received_at"),
        ("hcb_owner", "hcb_owner"),
        ("donation_committed_at", "NULL::text"),
        ("donation_expected_at", "donation_expected_at"),
        ("notes", "notes"),
    ),
    "monthly_finances": (
        ("_row", "_row"),
        ("_fivetran_synced", "_synced_at"),
        ("month", "month"),
        ("cash_hack_club", "cash_hack_club"),
        ("expenses", "expenses"),
        ("cash_fiscally_sponsored_groups", "cash_fiscally_sponsored_groups"),
        ("hack_club_runway_months_", "hack_club_runway_months_"),
        ("hack_club_projected_2026_spend_at_current_rate", "hack_club_projected_2026_spend_at_current_rate"),
        ("revenue_other", "revenue_other"),
        ("cash_total", "cash_total"),
        ("revenue_hq_interest", "revenue_hq_interest"),
    ),
    "hcb_expense_reporting": (
        ("_row", "_row"),
        ("_fivetran_synced", "_synced_at"),
        ("month", "month"),
        ("hcb_expenses", "hcb_expenses"),
        ("hcb_revenue_from_bank_interest", "hcb_revenue_from_bank_interest"),
        ("hcb_revenue_from_grants", "hcb_revenue_from_grants"),
    ),
}


def view_readers(table: str) -> list[str]:
    return sorted(role for role, tables in READER_GRANTS.items() if table in tables)


def _backup(table: str) -> str:
    return f"{_ident(BACKUP_SCHEMA)}.{_ident(BACKUP_PREFIX + table)}"


def render_view_sql(table: str) -> str:
    columns = ",\n  ".join(
        expr if expr == name else f"{expr} AS {_ident(name)}" for name, expr in VIEW_COLUMNS[table]
    )
    return (
        f"CREATE VIEW {_ident(OLD_SCHEMA)}.{_ident(table)} WITH (security_invoker = true) AS\n"
        f"SELECT\n  {columns}\nFROM {_ident(NEW_SCHEMA)}.{_ident(table)};"
    )


def render_cutover_sql() -> str:
    lines = [
        "-- Retire the Fivetran finance sheets connector (scripts/finance_2026_cutover.py).",
        "BEGIN;",
        f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};",
        "DO $finance_cutover$",
        "BEGIN",
    ]
    for table in FINANCE_TABLES:
        new = f"{NEW_SCHEMA}.{table}"
        lines += [
            f"  IF to_regclass({_literal(new)}) IS NULL THEN",
            f"    RAISE EXCEPTION '{new} does not exist: run finance_2026_sheets_sync first';",
            "  END IF;",
            f"  IF NOT EXISTS (SELECT 1 FROM {_ident(NEW_SCHEMA)}.{_ident(table)}) THEN",
            f"    RAISE EXCEPTION '{new} is empty: check finance_2026_sheets_sync';",
            "  END IF;",
            f"  IF (SELECT relkind FROM pg_class WHERE oid = to_regclass({_literal(f'{OLD_SCHEMA}.{table}')})) IS DISTINCT FROM 'r' THEN",
            f"    RAISE EXCEPTION '{OLD_SCHEMA}.{table} is not a table: the cutover already ran?';",
            "  END IF;",
        ]
    lines += ["END", "$finance_cutover$;", ""]
    lines += [
        "-- 1. Fivetran can no longer log in; end its sessions.",
        f"ALTER ROLE {_ident(FIVETRAN_ROLE)} NOLOGIN;",
        f"SELECT count(pg_terminate_backend(pid)) AS fivetran_sessions_ended FROM pg_stat_activity WHERE usename = {_literal(FIVETRAN_ROLE)};",
        "",
        f"-- 2. Keep Fivetran's last load, hidden, in {BACKUP_SCHEMA}.",
    ]
    for table in FINANCE_TABLES:
        old = f"{_ident(OLD_SCHEMA)}.{_ident(table)}"
        lines += [
            # Fivetran's primary key index moves with the table: give it a name of the same kind.
            f"ALTER INDEX IF EXISTS {_ident(OLD_SCHEMA)}.{_ident(table + '_pkey')} RENAME TO {_ident(BACKUP_PREFIX + table + '_pkey')};",
            f"ALTER TABLE {old} RENAME TO {_ident(BACKUP_PREFIX + table)};",
            f"ALTER TABLE {_ident(OLD_SCHEMA)}.{_ident(BACKUP_PREFIX + table)} SET SCHEMA {_ident(BACKUP_SCHEMA)};",
            f"ALTER TABLE {_backup(table)} OWNER TO {_ident(SYNC_ROLE)};",
        ]
        for role in view_readers(table):
            lines.append(f"REVOKE ALL ON {_backup(table)} FROM {_ident(role)};")
    lines += [
        "",
        "-- 3. The schema belongs to the sync login now; the views keep the old names.",
        f"ALTER SCHEMA {_ident(OLD_SCHEMA)} OWNER TO {_ident(SYNC_ROLE)};",
        f"REVOKE ALL ON SCHEMA {_ident(OLD_SCHEMA)} FROM {_ident(FIVETRAN_ROLE)};",
    ]
    for table in FINANCE_TABLES:
        lines.append(render_view_sql(table))
        lines.append(f"ALTER VIEW {_ident(OLD_SCHEMA)}.{_ident(table)} OWNER TO {_ident(SYNC_ROLE)};")
        lines.append(
            f"COMMENT ON VIEW {_ident(OLD_SCHEMA)}.{_ident(table)} IS "
            + _literal(
                f"Compatibility view over {NEW_SCHEMA}.{table} with Fivetran's columns "
                f"(_fivetran_synced is _synced_at). Query {NEW_SCHEMA}.{table} instead."
            )
            + ";"
        )
        for role in view_readers(table):
            lines.append(f"GRANT SELECT ON {_ident(OLD_SCHEMA)}.{_ident(table)} TO {_ident(role)};")
    for role in sorted(READER_GRANTS):
        lines.append(f"GRANT USAGE ON SCHEMA {_ident(OLD_SCHEMA)} TO {_ident(role)};")
        lines.append(f"GRANT USAGE ON SCHEMA {_ident(NEW_SCHEMA)} TO {_ident(role)};")
        for table in READER_GRANTS[role]:
            lines.append(f"GRANT SELECT ON {_ident(NEW_SCHEMA)}.{_ident(table)} TO {_ident(role)};")
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def render_rollback_sql() -> str:
    lines = [
        "-- Roll back scripts/finance_2026_cutover.py: Fivetran's tables (as of the cutover) and login.",
        "BEGIN;",
        f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};",
    ]
    for table in FINANCE_TABLES:
        lines.append(f"DROP VIEW IF EXISTS {_ident(OLD_SCHEMA)}.{_ident(table)};")
    lines.append(f"ALTER SCHEMA {_ident(OLD_SCHEMA)} OWNER TO {_ident(FIVETRAN_ROLE)};")
    for table in FINANCE_TABLES:
        lines += [
            f"ALTER TABLE {_backup(table)} SET SCHEMA {_ident(OLD_SCHEMA)};",
            f"ALTER TABLE {_ident(OLD_SCHEMA)}.{_ident(BACKUP_PREFIX + table)} RENAME TO {_ident(table)};",
            f"ALTER INDEX IF EXISTS {_ident(OLD_SCHEMA)}.{_ident(BACKUP_PREFIX + table + '_pkey')} RENAME TO {_ident(table + '_pkey')};",
            f"ALTER TABLE {_ident(OLD_SCHEMA)}.{_ident(table)} OWNER TO {_ident(FIVETRAN_ROLE)};",
        ]
        for role in view_readers(table):
            lines.append(f"GRANT SELECT ON {_ident(OLD_SCHEMA)}.{_ident(table)} TO {_ident(role)};")
    lines += [f"ALTER ROLE {_ident(FIVETRAN_ROLE)} LOGIN;", "COMMIT;"]
    return "\n".join(lines) + "\n"


def render_drop_sql() -> str:
    """Once nothing reads finance_2026: the views, the schema and Fivetran's last load."""
    lines = [
        "-- Drop the finance_2026 compatibility views and Fivetran's last load (scripts/finance_2026_cutover.py).",
        "BEGIN;",
        f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};",
    ]
    for table in FINANCE_TABLES:
        lines.append(f"DROP VIEW {_ident(OLD_SCHEMA)}.{_ident(table)};")
    lines.append(f"DROP SCHEMA {_ident(OLD_SCHEMA)};")  # RESTRICT: fails if anything else is in it
    for table in FINANCE_TABLES:
        lines.append(f"DROP TABLE {_backup(table)};")
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def _fetch(cur, sql: str, params: Sequence | None = None) -> list[tuple]:
    cur.execute(sql, params)
    return cur.fetchall()


def parity(cur) -> tuple[list[str], bool]:
    """The parity report's lines and whether all three tables match."""
    lines: list[str] = []
    kinds = dict(
        _fetch(
            cur,
            "SELECT c.relname, c.relkind::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relname = ANY(%s)",
            (OLD_SCHEMA, list(FINANCE_TABLES)),
        )
    )
    if any(kind == "v" for kind in kinds.values()):
        lines.append(f"NOTE  {OLD_SCHEMA} already holds views (the cutover ran): the comparison is trivially equal")
    missing = [
        t for t in FINANCE_TABLES if _fetch(cur, "SELECT to_regclass(%s) IS NULL", (f"{NEW_SCHEMA}.{t}",))[0][0]
    ]
    if missing:
        return [f"FAIL  {NEW_SCHEMA} has no {missing}: run finance_2026_sheets_sync first"], False
    for table in FINANCE_TABLES:
        (synced,) = _fetch(cur, f"SELECT max(_synced_at) FROM {_ident(NEW_SCHEMA)}.{_ident(table)}")[0]
        lines.append(f"{NEW_SCHEMA}.{table}: last read {synced}")
        if kinds.get(table) == "r":
            (fivetran,) = _fetch(cur, f"SELECT max(_fivetran_synced) FROM {_ident(OLD_SCHEMA)}.{_ident(table)}")[0]
            lines.append(f"{OLD_SCHEMA}.{table}: newest _fivetran_synced {fivetran}")
    reports = compare_schemas(cur)
    for report in reports:
        lines += report.lines()
    return lines, all(r.ok for r in reports)


def check(cur) -> list[str]:
    """Failures after the cutover (empty when it is complete)."""
    failures: list[str] = []
    login = _fetch(cur, "SELECT rolcanlogin FROM pg_roles WHERE rolname = %s", (FIVETRAN_ROLE,))
    if login and login[0][0]:
        failures.append(f"{FIVETRAN_ROLE} can still log in")
    owner = _fetch(cur, "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = %s", (OLD_SCHEMA,))
    if not owner:
        failures.append(f"schema {OLD_SCHEMA} does not exist")
        return failures
    if owner[0][0] != SYNC_ROLE:
        failures.append(f"schema {OLD_SCHEMA} is owned by {owner[0][0]}, not {SYNC_ROLE}")
    for table in FINANCE_TABLES:
        rows = _fetch(
            cur,
            """
            SELECT c.relkind::text, pg_get_userbyid(c.relowner), coalesce(c.reloptions, '{}')::text[]
            FROM pg_class c WHERE c.oid = to_regclass(%s)
            """,
            (f"{OLD_SCHEMA}.{table}",),
        )
        if not rows or rows[0][0] != "v":
            failures.append(f"{OLD_SCHEMA}.{table} is not a view")
            continue
        kind, view_owner, options = rows[0]
        if view_owner != SYNC_ROLE:
            failures.append(f"{OLD_SCHEMA}.{table} is owned by {view_owner}, not {SYNC_ROLE}")
        if "security_invoker=true" not in options:
            failures.append(f"{OLD_SCHEMA}.{table} is not security_invoker")
        columns = [
            r[0]
            for r in _fetch(
                cur,
                "SELECT attname FROM pg_attribute WHERE attrelid = to_regclass(%s) AND attnum > 0 "
                "AND NOT attisdropped ORDER BY attnum",
                (f"{OLD_SCHEMA}.{table}",),
            )
        ]
        expected = [name for name, _ in VIEW_COLUMNS[table]]
        if columns != expected:
            failures.append(f"{OLD_SCHEMA}.{table} columns {columns} != {expected}")
        depends = _fetch(
            cur,
            """
            SELECT DISTINCT n.nspname || '.' || c.relname
            FROM pg_rewrite r JOIN pg_depend d ON d.objid = r.oid
            JOIN pg_class c ON c.oid = d.refobjid JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE r.ev_class = to_regclass(%s) AND c.oid <> r.ev_class
            """,
            (f"{OLD_SCHEMA}.{table}",),
        )
        if [d[0] for d in depends] != [f"{NEW_SCHEMA}.{table}"]:
            failures.append(f"{OLD_SCHEMA}.{table} reads {[d[0] for d in depends]}, not {NEW_SCHEMA}.{table}")
        for role in view_readers(table):
            for relation in (f"{OLD_SCHEMA}.{table}", f"{NEW_SCHEMA}.{table}"):
                (ok,) = _fetch(cur, "SELECT has_table_privilege(%s, %s, 'SELECT')", (role, relation))[0]
                if not ok:
                    failures.append(f"{role} cannot SELECT {relation}")
    for role in sorted(READER_GRANTS):
        for schema in (OLD_SCHEMA, NEW_SCHEMA):
            (ok,) = _fetch(cur, "SELECT has_schema_privilege(%s, %s, 'USAGE')", (role, schema))[0]
            if not ok:
                failures.append(f"{role} has no USAGE on {schema}")
    return failures


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("sql", "run", "parity", "check"):
        p = sub.add_parser(name)
        if name in ("sql", "run"):
            mode = p.add_mutually_exclusive_group()
            mode.add_argument("--rollback", action="store_true", help="put Fivetran's tables and login back")
            mode.add_argument("--drop", action="store_true", help="drop the views and Fivetran's last load")
        if name == "run":
            p.add_argument("--reason", required=True)
            p.add_argument("--execute", action="store_true", help="really send it (default: dry run)")
        if name in ("parity", "check"):
            p.add_argument("--env-file", type=Path, required=True)
    args = parser.parse_args(argv)

    if args.command in ("sql", "run"):
        sql = render_rollback_sql() if args.rollback else render_drop_sql() if args.drop else render_cutover_sql()
        if args.command == "sql" or not args.execute:
            sys.stdout.write(sql)
            if args.command == "run":
                print(f"-- dry run: would send it with {ADMIN_PSQL.name} --reason {args.reason!r}")
            return 0
        return subprocess.run([sys.executable, str(ADMIN_PSQL), "--reason", args.reason, "-c", sql]).returncode

    conn = _connect_readonly(args.env_file)
    try:
        with conn.cursor() as cur:
            if args.command == "parity":
                lines, ok = parity(cur)
                for line in lines:
                    print(line)
                print("parity: OK" if ok else "parity: DIFFERENT")
                return 0 if ok else 1
            failures = check(cur)
    finally:
        conn.close()
    for failure in failures:
        print(f"FAIL  {failure}")
    print(f"{len(FINANCE_TABLES)} views checked, {len(failures)} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
