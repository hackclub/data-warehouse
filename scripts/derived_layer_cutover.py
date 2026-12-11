#!/usr/bin/env python3
"""Phase 3 of the warehouse schema reorganization: the derived layer.

The warehouse gets the same three layers as the personal data warehouse and
HCB CRM: ``base_*`` (source data), ``derived_<domain>`` (the dbt models'
tables) and ``marts_<domain>`` (stable views consumers read). From this change
on, dbt builds every model in ``derived_<domain>`` and keeps
``marts_<domain>.<model>`` as a ``security_invoker`` view over it
(``orpheus_engine_dbt/macros/mart_views.sql``). Consumers keep the names they use.

dbt does the switch itself on each model's next run: it builds the table in
``derived_*``, then replaces the ``marts_*`` table with the view in the same
transaction. This script does it for every dbt table at once, in seconds, and
before the first run, so no consumer reads a stale table meanwhile and the big
tables are not rebuilt twice. In one transaction, for each dbt domain in
warehouse_catalog.json whose ``marts_*`` schema exists:

- creates ``derived_<domain>`` with the owner of ``marts_<domain>``, and
  copies to it the schema's USAGE grants and its default privileges on tables
  (who can read tables the syncs create there later);
- moves each table in ``marts_<domain>`` to ``derived_<domain>`` with
  ``ALTER TABLE ... SET SCHEMA``: no data is copied, and indexes, grants and
  statistics move with it;
- creates the view ``marts_<domain>.<table>`` (``security_invoker``, same
  owner) and gives it the table's SELECT grants, so every reader keeps reading
  under the same name.

It refuses (and changes nothing) when a table exists in both schemas. Running it
again does nothing new. Without --execute nothing is sent. Run it between dbt
runs: the moves wait at most 5 s for a lock.

    # 1. The SQL (dry run), then send it through bin/warehouse-admin-psql
    PYTHONPATH=. .venv/bin/python scripts/derived_layer_cutover.py sql
    ... run --reason "phase 3 derived layer cutover" [--execute]
    # 2. After: check the layout and every reader's access (read-only)
    ... check --env-file <.env>
    # Rollback (deploy the code from before first, or dbt redoes the split):
    ... sql --rollback
    ... run --rollback --reason "..." [--execute]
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

from orpheus_engine import warehouse_catalog as wc  # noqa: E402
from scripts.schema_reorg_cutover import (  # noqa: E402
    ADMIN_PSQL,
    LOCK_TIMEOUT,
    _connect_readonly,
    _ident,
    _literal,
)

# dbt's own scratch names (a run killed mid-swap leaves them); never moved.
DBT_SCRATCH_SUFFIXES = ("__dbt_tmp", "__dbt_backup")

_GRANTEE = "CASE WHEN {g} = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid({g})) END"


def _pairs_values(pairs: Sequence[tuple[str, str, str]]) -> str:
    rows = ", ".join(f"({_literal(derived)}, {_literal(marts)})" for _, derived, marts in pairs)
    return f"(VALUES {rows}) AS v(derived, marts)"


def _comment_lines(pairs: Sequence[tuple[str, str, str]]) -> list[str]:
    by_name = wc.schemas_by_name()
    lines = []
    for _, derived, _marts in pairs:
        lines += [
            f"DO $$ BEGIN IF to_regnamespace({_literal(derived)}) IS NOT NULL THEN",
            f"  COMMENT ON SCHEMA {_ident(derived)} IS {_literal(by_name[derived].comment)};",
            "END IF; END $$;",
        ]
    return lines


def render_cutover_sql(pairs: Sequence[tuple[str, str, str]] | None = None) -> str:
    pairs = tuple(pairs if pairs is not None else wc.derived_marts_pairs())
    scratch = " AND ".join(f"c.relname NOT LIKE {_literal('%' + s.replace('_', chr(92) + '_'))}" for s in DBT_SCRATCH_SUFFIXES)
    body = f"""DO $derived_layer$
DECLARE
  p record;
  r record;
  g record;
  owner_name text;
BEGIN
  FOR p IN SELECT * FROM {_pairs_values(pairs)} LOOP
    IF to_regnamespace(quote_ident(p.marts)) IS NULL THEN
      CONTINUE;  -- dbt has not built this domain yet; its first run makes both schemas
    END IF;
    SELECT pg_get_userbyid(n.nspowner) INTO owner_name FROM pg_namespace n WHERE n.nspname = p.marts;
    IF to_regnamespace(quote_ident(p.derived)) IS NULL THEN
      EXECUTE format('CREATE SCHEMA %I AUTHORIZATION %I', p.derived, owner_name);
    END IF;

    -- Who may use the marts schema may use the derived one (the views are security_invoker).
    FOR g IN
      SELECT DISTINCT a.grantee FROM pg_namespace n, aclexplode(n.nspacl) a
      WHERE n.nspname = p.marts AND a.privilege_type = 'USAGE' AND a.grantee <> n.nspowner
    LOOP
      EXECUTE format('GRANT USAGE ON SCHEMA %I TO %s', p.derived, {_GRANTEE.format(g='g.grantee')});
    END LOOP;

    -- Default privileges: tables the syncs create in derived_* later are readable alike.
    FOR g IN
      SELECT pg_get_userbyid(d.defaclrole) AS creator, a.grantee, a.privilege_type
      FROM pg_default_acl d, aclexplode(d.defaclacl) a
      WHERE d.defaclnamespace = to_regnamespace(quote_ident(p.marts)) AND d.defaclobjtype = 'r'
    LOOP
      EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT %s ON TABLES TO %s',
        g.creator, p.derived, g.privilege_type, {_GRANTEE.format(g='g.grantee')});
    END LOOP;

    FOR r IN
      SELECT c.relname, c.relkind, c.relacl, pg_get_userbyid(c.relowner) AS owner_name, c.relowner
      FROM pg_class c
      WHERE c.relnamespace = to_regnamespace(quote_ident(p.marts)) AND c.relkind IN ('r', 'p', 'm', 'f')
        AND {scratch}
      ORDER BY c.relname
    LOOP
      IF r.relkind <> 'r' THEN
        RAISE EXCEPTION '%.% is relkind %, not a plain table: move it by hand first', p.marts, r.relname, r.relkind;
      END IF;
      IF to_regclass(format('%I.%I', p.derived, r.relname)) IS NOT NULL THEN
        RAISE EXCEPTION '%.% and %.% both exist: drop the stale one first', p.marts, r.relname, p.derived, r.relname;
      END IF;
      EXECUTE format('ALTER TABLE %I.%I SET SCHEMA %I', p.marts, r.relname, p.derived);
      EXECUTE format('CREATE VIEW %I.%I WITH (security_invoker = true) AS SELECT * FROM %I.%I',
        p.marts, r.relname, p.derived, r.relname);
      EXECUTE format('ALTER VIEW %I.%I OWNER TO %I', p.marts, r.relname, r.owner_name);
      FOR g IN
        SELECT DISTINCT a.grantee FROM aclexplode(r.relacl) a
        WHERE a.privilege_type = 'SELECT' AND a.grantee <> r.relowner
      LOOP
        EXECUTE format('GRANT SELECT ON %I.%I TO %s', p.marts, r.relname, {_GRANTEE.format(g='g.grantee')});
      END LOOP;
      EXECUTE format('COMMENT ON VIEW %I.%I IS %L', p.marts, r.relname,
        format('Stable interface over %s.%s. Query this view; the table is rebuilt in place.', p.derived, r.relname));
    END LOOP;
  END LOOP;
END
$derived_layer$;"""
    lines = ["BEGIN;", f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};", body]
    lines += _comment_lines(pairs)
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def render_rollback_sql(pairs: Sequence[tuple[str, str, str]] | None = None) -> str:
    """Move each derived table back under its marts view's name, keeping the view's readers.

    A derived schema left empty is dropped. Deploy the code from before the
    derived layer first: dbt would otherwise split them again on its next run.
    """
    pairs = tuple(pairs if pairs is not None else wc.derived_marts_pairs())
    body = f"""DO $derived_layer_rollback$
DECLARE
  p record;
  r record;
  g record;
  mart record;
BEGIN
  FOR p IN SELECT * FROM {_pairs_values(pairs)} LOOP
    IF to_regnamespace(quote_ident(p.derived)) IS NULL THEN
      CONTINUE;
    END IF;
    FOR r IN
      SELECT c.relname, c.relacl, c.relowner FROM pg_class c
      WHERE c.relnamespace = to_regnamespace(quote_ident(p.derived)) AND c.relkind = 'r'
      ORDER BY c.relname
    LOOP
      SELECT v.relacl, v.relowner, v.relkind INTO mart FROM pg_class v
      WHERE v.relnamespace = to_regnamespace(quote_ident(p.marts)) AND v.relname = r.relname;
      IF FOUND THEN
        IF mart.relkind <> 'v' THEN
          RAISE EXCEPTION '%.% is not a view: cannot move %.% back', p.marts, r.relname, p.derived, r.relname;
        END IF;
        EXECUTE format('DROP VIEW %I.%I', p.marts, r.relname);
        -- The view's readers read the table again.
        FOR g IN
          SELECT DISTINCT a.grantee FROM aclexplode(mart.relacl) a
          WHERE a.privilege_type = 'SELECT' AND a.grantee <> mart.relowner
        LOOP
          EXECUTE format('GRANT SELECT ON %I.%I TO %s', p.derived, r.relname, {_GRANTEE.format(g='g.grantee')});
        END LOOP;
      END IF;
      EXECUTE format('ALTER TABLE %I.%I SET SCHEMA %I', p.derived, r.relname, p.marts);
    END LOOP;
    IF NOT EXISTS (SELECT FROM pg_class c WHERE c.relnamespace = to_regnamespace(quote_ident(p.derived))) THEN
      EXECUTE format('DROP SCHEMA %I RESTRICT', p.derived);
    END IF;
  END LOOP;
END
$derived_layer_rollback$;"""
    return "\n".join(["BEGIN;", f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};", body, "COMMIT;"]) + "\n"


# --- Read-only check -------------------------------------------------------------


def _fetch(cur, sql: str, params: Sequence | None = None) -> list[tuple]:
    cur.execute(sql, params)
    return cur.fetchall()


def check(cur, pairs: Sequence[tuple[str, str, str]] | None = None) -> list[str]:
    """The layout after Phase 3, as any login that can read the catalogs sees it.

    For each dbt domain: both schemas exist; marts_* holds only security_invoker
    views, each over the derived_* table of its name; every derived table has
    its view; every role that may read a view may read its table, and every
    role with USAGE on marts_* has it on derived_*; derived_*'s default
    privileges include marts_*'s.
    """
    pairs = tuple(pairs if pairs is not None else wc.derived_marts_pairs())
    failures: list[str] = []
    for _, derived, marts in pairs:
        exists = dict(_fetch(cur, "SELECT nspname, true FROM pg_namespace WHERE nspname IN (%s, %s)", (derived, marts)))
        if not exists:
            failures.append(f"{marts} and {derived} do not exist (dbt has not built the domain)")
            continue
        for schema in (derived, marts):
            if schema not in exists:
                failures.append(f"schema {schema} is missing")
        if marts not in exists:
            continue
        relations = _fetch(
            cur,
            "SELECT n.nspname, c.relname, c.relkind, coalesce(c.reloptions, '{}') FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname IN (%s, %s) AND c.relkind IN ('r', 'p', 'v', 'm', 'f') "
            "AND c.relname NOT LIKE %s AND c.relname NOT LIKE %s",
            (derived, marts, r"%\_\_dbt\_tmp", r"%\_\_dbt\_backup"),
        )
        derived_tables = {name for schema, name, kind, _ in relations if schema == derived and kind == "r"}
        views = {}
        for schema, name, kind, options in relations:
            if schema != marts:
                continue
            if kind != "v":
                failures.append(f"{marts}.{name} is relkind {kind}, not a view")
                continue
            views[name] = options
            if "security_invoker=true" not in options:
                failures.append(f"{marts}.{name} is not security_invoker")
        if derived not in exists:
            continue
        for name in sorted(set(views) - derived_tables):
            failures.append(f"view {marts}.{name} has no table {derived}.{name}")
        for name in sorted(derived_tables - set(views)):
            failures.append(f"table {derived}.{name} has no view {marts}.{name}")
        for name in sorted(set(views) & derived_tables):
            refs = _fetch(
                cur,
                "SELECT DISTINCT d.refobjid::regclass::text FROM pg_rewrite rw JOIN pg_depend d ON d.objid = rw.oid "
                "WHERE rw.ev_class = format('%%I.%%I', %s::text, %s::text)::regclass "
                "AND d.refobjid <> rw.ev_class AND d.classid = 'pg_rewrite'::regclass "
                "AND d.refclassid = 'pg_class'::regclass",
                (marts, name),
            )
            if [r[0] for r in refs] != [f"{derived}.{name}"]:
                failures.append(f"{marts}.{name} reads {sorted(r[0] for r in refs)}, not {derived}.{name}")
            missing = _fetch(
                cur,
                "SELECT DISTINCT pg_get_userbyid(a.grantee) FROM pg_class c, aclexplode(c.relacl) a "
                "WHERE c.oid = format('%%I.%%I', %s::text, %s::text)::regclass AND a.privilege_type = 'SELECT' "
                "AND a.grantee <> c.relowner AND a.grantee <> 0 "
                "AND NOT has_table_privilege(a.grantee, format('%%I.%%I', %s::text, %s::text), 'SELECT') ORDER BY 1",
                (marts, name, derived, name),
            )
            for (role,) in missing:
                failures.append(f"{role} may read {marts}.{name} but not {derived}.{name}")
        missing_usage = _fetch(
            cur,
            "SELECT DISTINCT pg_get_userbyid(a.grantee) FROM pg_namespace n, aclexplode(n.nspacl) a "
            "WHERE n.nspname = %s AND a.privilege_type = 'USAGE' AND a.grantee <> n.nspowner AND a.grantee <> 0 "
            "AND NOT has_schema_privilege(a.grantee, %s, 'USAGE') ORDER BY 1",
            (marts, derived),
        )
        for (role,) in missing_usage:
            failures.append(f"{role} has USAGE on {marts} but not on {derived}")
        default_acl = (
            "SELECT pg_get_userbyid(d.defaclrole), pg_get_userbyid(a.grantee), a.privilege_type "
            "FROM pg_default_acl d, aclexplode(d.defaclacl) a "
            "WHERE d.defaclnamespace = to_regnamespace(quote_ident(%s)) AND d.defaclobjtype = 'r' AND a.grantee <> 0"
        )
        lacking = set(_fetch(cur, default_acl, (marts,))) - set(_fetch(cur, default_acl, (derived,)))
        for creator, grantee, privilege in sorted(lacking):
            failures.append(
                f"default privilege {privilege} for {grantee} on tables {creator} creates is on {marts}, not {derived}"
            )
    return failures


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("sql", "run", "check"):
        p = sub.add_parser(name)
        if name in ("sql", "run"):
            p.add_argument("--rollback", action="store_true", help="move the derived tables back")
        if name == "run":
            p.add_argument("--reason", required=True)
            p.add_argument("--execute", action="store_true", help="really send it (default: dry run)")
        if name == "check":
            p.add_argument("--env-file", type=Path, required=True)
    args = parser.parse_args(argv)

    if args.command in ("sql", "run"):
        sql = render_rollback_sql() if args.rollback else render_cutover_sql()
        if args.command == "sql" or not args.execute:
            sys.stdout.write(sql)
            if args.command == "run":
                print(f"-- dry run: would send it with {ADMIN_PSQL.name} --reason {args.reason!r}")
            return 0
        return subprocess.run([sys.executable, str(ADMIN_PSQL), "--reason", args.reason, "-c", sql]).returncode

    conn = _connect_readonly(args.env_file)
    try:
        with conn.cursor() as cur:
            failures = check(cur)
    finally:
        conn.close()
    for failure in failures:
        print(f"FAIL  {failure}")
    print(f"{len(wc.derived_marts_pairs())} dbt domains checked, {len(failures)} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
