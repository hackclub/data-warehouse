#!/usr/bin/env python3
"""Hand the pinned Airtable schemas from their old loaders to the native Airtable sync.

Until 2026-12 nineteen Airtable bases were loaded table by table by per-base dlt
loads into ``base_airtable_<name>``, and five more sat in paused Fivetran
snapshots. The native Airtable sync (orpheus_engine/defs/airtable_sync) loads
every base. ``warehouse_catalog.json`` pins those 24 bases to their old schema
names (``dynamic_schemas`` > ``pinned_schemas``) so readers keep their schema.

While a pinned name still holds the old loader's tables (a ``_dlt_loads`` table
or ``_fivetran_synced`` columns), the native sync writes the base to a schema of
its own: the one it already used, or ``<pinned>_<short base id>``. This script
swaps that schema in. For each pinned base, in one transaction:

1. refuses while an Airtable sync session is connected, and unless the base has
   exactly one native schema that holds every table the sync lists for it;
2. takes the sync's per-table advisory locks, so no table of the base is
   mid-sync;
3. if the pinned schema exists: refuses unless it holds old-loader tables and no
   view outside it depends on it; copies its grants onto the native schema
   (schema USAGE; SELECT on each table, and on each column, that has the same
   name natively; and, for a role that could read every old table, SELECT on
   the native sync's future tables); then drops it;
4. renames the native schema to the pinned name and points
   ``ops.airtable_sync_state`` at it (so the sync keeps its cursors and does not
   reload the base);
5. drops the old dlt load's empty staging tables in ``ops``.

A base already swapped is skipped, so the script can run again. The dropped
schemas are not kept: a dlt load is a full copy of the base, which the native
schema already holds, and ``plan`` reports row counts first.

Usage (from the repo root):

    # Read-only: what each base needs, and whether it is ready
    PYTHONPATH=. .venv/bin/python scripts/airtable_native_cutover.py plan --env-file <.env>
    # The SQL (dry run), then send it through bin/warehouse-admin-psql
    ... sql [--only base_airtable_x ...]
    ... run --reason "airtable native cutover" [--only ...] [--execute]

Stop the Airtable hot sensor and warm/cold and reconcile schedules first, and
wait for their runs to end: the SQL refuses while an ``airtable-sync`` session
is connected.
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
from orpheus_engine.defs.airtable_sync.config import DEFAULT_APPLICATION_NAME  # noqa: E402
from orpheus_engine.defs.airtable_sync.engine import (  # noqa: E402
    AIRTABLE_TARGET_PREFIX,
    LEGACY_LOADER_COLUMNS,
    LEGACY_LOADER_TABLES,
    SYNC_STATE_TABLE,
)
from orpheus_engine.defs.dlt.lock_safe_postgres import staging_table_prefix  # noqa: E402

LOCK_TIMEOUT = "10s"
ADMIN_PSQL = REPO_ROOT / "bin" / "warehouse-admin-psql"


def _literal(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def pins(only: Sequence[str] | None = None) -> list[wc.PinnedSchema]:
    family = next(f for f in wc.dynamic_schema_families() if f.prefix == AIRTABLE_TARGET_PREFIX)
    selected = list(family.pinned_schemas)
    if only:
        known = {p.schema for p in selected}
        unknown = sorted(set(only) - known)
        if unknown:
            raise SystemExit(f"not pinned in warehouse_catalog.json: {unknown}")
        selected = [p for p in selected if p.schema in set(only)]
    return sorted(selected, key=lambda p: p.schema)


def _array(values: Sequence[str]) -> str:
    return "ARRAY[" + ", ".join(_literal(v) for v in values) + "]::text[]"


def render_cutover_sql(selected: Sequence[wc.PinnedSchema]) -> str:
    """One transaction that swaps each pinned base's native schema in."""
    if not selected:
        raise ValueError("no pinned schemas selected")
    rows = ",\n      ".join(
        f"({_literal(p.source_id)}, {_literal(p.schema)}, {_literal(staging_table_prefix(p.schema) if p.replaced == 'dlt' else '')})"
        for p in selected
    )
    return f"""BEGIN;
SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};
DO $cutover$
DECLARE
  pin record;
  targets text[];
  native text;
  ns oid;
  owner_role oid;
  g record;
  missing text;
BEGIN
  IF EXISTS (
    SELECT 1 FROM pg_stat_activity
    WHERE pid <> pg_backend_pid() AND starts_with(application_name, {_literal(DEFAULT_APPLICATION_NAME)})
  ) THEN
    RAISE EXCEPTION 'an Airtable sync session is connected: stop the Airtable sensor and schedules first';
  END IF;

  FOR pin IN SELECT * FROM (VALUES
      {rows}
    ) AS v(base_id, pinned, dlt_staging_prefix)
  LOOP
    SELECT array_agg(DISTINCT target_schema ORDER BY target_schema) INTO targets
    FROM {SYNC_STATE_TABLE}
    WHERE base_id = pin.base_id AND coalesce(target_schema, '') <> '';
    IF targets = ARRAY[pin.pinned] AND to_regnamespace(quote_ident(pin.pinned)) IS NOT NULL THEN
      RAISE NOTICE '% already holds base %', pin.pinned, pin.base_id;
      CONTINUE;
    END IF;
    IF targets IS NULL OR cardinality(targets) <> 1 THEN
      RAISE EXCEPTION 'base % must have exactly one native schema, found %', pin.base_id, targets;
    END IF;
    native := targets[1];
    IF native = pin.pinned THEN
      RAISE EXCEPTION 'base % is registered under % but that schema is missing', pin.base_id, pin.pinned;
    END IF;
    IF to_regnamespace(quote_ident(native)) IS NULL THEN
      RAISE EXCEPTION 'native schema % of base % does not exist', native, pin.base_id;
    END IF;
    SELECT string_agg(s.target_table, ', ') INTO missing
    FROM {SYNC_STATE_TABLE} s
    WHERE s.base_id = pin.base_id AND coalesce(s.target_table, '') <> ''
      AND to_regclass(format('%I.%I', native, s.target_table)) IS NULL;
    IF missing IS NOT NULL THEN
      RAISE EXCEPTION 'native schema % lacks tables of base %: %', native, pin.base_id, missing;
    END IF;

    -- Wait for any table of the base that is mid-sync (the sync's per-table locks).
    PERFORM pg_advisory_xact_lock(
      ('x' || left(encode(sha256(convert_to('airtable_sync_table:' || s.base_id || ':' || s.table_id, 'UTF8')), 'hex'), 16))::bit(64)::bigint
    )
    FROM {SYNC_STATE_TABLE} s WHERE s.base_id = pin.base_id ORDER BY s.table_id;

    ns := to_regnamespace(quote_ident(pin.pinned));
    IF ns IS NOT NULL THEN
      IF NOT EXISTS (
        SELECT 1 FROM pg_class c
        WHERE c.relnamespace = ns AND c.relkind IN ('r', 'p', 'v')
          AND (c.relname = ANY({_array(LEGACY_LOADER_TABLES)})
               OR EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0
                          AND NOT a.attisdropped AND a.attname = ANY({_array(LEGACY_LOADER_COLUMNS)})))
      ) THEN
        RAISE EXCEPTION 'schema % holds no dlt or Fivetran tables: not an old loader''s schema', pin.pinned;
      END IF;
      IF EXISTS (
        SELECT 1 FROM pg_depend d
        JOIN pg_class s ON s.oid = d.refobjid AND d.refclassid = 'pg_class'::regclass
        JOIN pg_rewrite rw ON rw.oid = d.objid AND d.classid = 'pg_rewrite'::regclass
        JOIN pg_class v ON v.oid = rw.ev_class
        WHERE s.relnamespace = ns AND v.relnamespace <> ns
      ) THEN
        RAISE EXCEPTION 'a view outside % depends on it', pin.pinned;
      END IF;

      owner_role := (SELECT nspowner FROM pg_namespace WHERE oid = ns);
      -- Schema USAGE.
      FOR g IN
        SELECT DISTINCT a.grantee FROM pg_namespace n, aclexplode(n.nspacl) a
        WHERE n.oid = ns AND a.privilege_type = 'USAGE' AND a.grantee <> n.nspowner AND a.grantee <> 0
      LOOP
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', native, g.grantee::regrole::text);
      END LOOP;
      -- Table SELECT, onto the native table of the same name.
      FOR g IN
        SELECT DISTINCT c.relname, a.grantee FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.relnamespace = ns AND c.relkind IN ('r', 'p') AND a.privilege_type = 'SELECT'
          AND a.grantee <> c.relowner AND a.grantee <> 0
          AND to_regclass(format('%I.%I', native, c.relname)) IS NOT NULL
      LOOP
        EXECUTE format('GRANT SELECT ON %I.%I TO %I', native, g.relname, g.grantee::regrole::text);
      END LOOP;
      -- Column SELECT, onto the native column of the same name.
      FOR g IN
        SELECT c.relname, att.attname, a.grantee FROM pg_class c
        JOIN pg_attribute att ON att.attrelid = c.oid AND att.attnum > 0 AND NOT att.attisdropped
        CROSS JOIN LATERAL aclexplode(att.attacl) a
        WHERE c.relnamespace = ns AND a.privilege_type = 'SELECT' AND a.grantee <> c.relowner AND a.grantee <> 0
          AND EXISTS (SELECT 1 FROM pg_attribute n2
                      WHERE n2.attrelid = to_regclass(format('%I.%I', native, c.relname))
                        AND n2.attname = att.attname AND n2.attnum > 0 AND NOT n2.attisdropped)
      LOOP
        EXECUTE format('GRANT SELECT (%I) ON %I.%I TO %I', g.attname, native, g.relname, g.grantee::regrole::text);
      END LOOP;
      -- A role that could read every old table reads the sync's future tables too.
      FOR g IN
        SELECT a.grantee FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.relnamespace = ns AND c.relkind IN ('r', 'p') AND a.privilege_type = 'SELECT'
          AND a.grantee <> c.relowner AND a.grantee <> 0
        GROUP BY a.grantee
        HAVING count(DISTINCT c.oid) = (SELECT count(*) FROM pg_class c2 WHERE c2.relnamespace = ns AND c2.relkind IN ('r', 'p'))
      LOOP
        EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO %I', native, g.grantee::regrole::text);
        EXECUTE format(
          'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO %I',
          (SELECT nspowner FROM pg_namespace WHERE nspname = native)::regrole::text, native, g.grantee::regrole::text
        );
      END LOOP;

      EXECUTE format('DROP SCHEMA %I CASCADE', pin.pinned);
      RAISE NOTICE 'dropped the old loader''s schema %', pin.pinned;
    END IF;

    EXECUTE format('ALTER SCHEMA %I RENAME TO %I', native, pin.pinned);
    UPDATE {SYNC_STATE_TABLE} SET target_schema = pin.pinned, updated_at = now() WHERE base_id = pin.base_id;
    RAISE NOTICE 'base %: % is now %', pin.base_id, native, pin.pinned;

    IF pin.dlt_staging_prefix <> '' THEN
      FOR g IN
        SELECT c.relname FROM pg_class c
        WHERE c.relnamespace = 'ops'::regnamespace AND c.relkind IN ('r', 'p')
          AND starts_with(c.relname, pin.dlt_staging_prefix)
      LOOP
        EXECUTE format('DROP TABLE ops.%I', g.relname);
      END LOOP;
    END IF;
  END LOOP;
END
$cutover$;
COMMIT;
"""


PLAN_SQL = f"""
SELECT p.base_id, p.pinned,
       (SELECT array_agg(DISTINCT target_schema ORDER BY target_schema) FROM {SYNC_STATE_TABLE} s
         WHERE s.base_id = p.base_id AND coalesce(s.target_schema, '') <> '') AS targets,
       (SELECT count(*) FROM {SYNC_STATE_TABLE} s WHERE s.base_id = p.base_id) AS state_tables,
       (SELECT coalesce(sum(row_count), 0) FROM {SYNC_STATE_TABLE} s WHERE s.base_id = p.base_id) AS native_rows,
       to_regnamespace(quote_ident(p.pinned)) IS NOT NULL AS pinned_exists,
       (SELECT count(*) FROM pg_class c WHERE c.relnamespace = to_regnamespace(quote_ident(p.pinned))
         AND c.relkind IN ('r', 'p')) AS pinned_tables,
       EXISTS (SELECT 1 FROM pg_class c WHERE c.relnamespace = to_regnamespace(quote_ident(p.pinned))
         AND (c.relname = ANY(%s) OR EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid
              AND a.attnum > 0 AND NOT a.attisdropped AND a.attname = ANY(%s)))) AS pinned_is_old_loader
FROM unnest(%s::text[], %s::text[]) AS p(base_id, pinned)
ORDER BY p.pinned
"""


def plan(cur, selected: Sequence[wc.PinnedSchema]) -> list[dict]:
    """Read-only: one row per pinned base with what the cutover would do."""
    cur.execute(
        PLAN_SQL,
        (
            list(LEGACY_LOADER_TABLES),
            list(LEGACY_LOADER_COLUMNS),
            [p.source_id for p in selected],
            [p.schema for p in selected],
        ),
    )
    out = []
    for base_id, pinned, targets, state_tables, native_rows, exists, tables, old in cur.fetchall():
        targets = list(targets or [])
        if targets == [pinned] and exists and not old:
            action, ready = "done", True
        elif len(targets) != 1 or targets == [pinned]:
            action, ready = f"not ready: native schemas {targets}", False
        elif exists and not old:
            action, ready = f"refuse: {pinned} exists and is not an old loader's schema", False
        else:
            native = targets[0]
            action = f"drop {pinned} ({tables} tables), rename {native} -> {pinned}" if exists else f"rename {native} -> {pinned}"
            ready = True
        out.append({
            "base_id": base_id, "pinned": pinned, "native_schemas": targets,
            "native_tables": state_tables, "native_rows": int(native_rows), "action": action, "ready": ready,
        })
    return out


def _connect_readonly(env_file: Path):
    import psycopg2

    from scripts.provision_warehouse_reader import _parse_env_text

    url = _parse_env_text(env_file.read_text(encoding="utf-8")).get("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise SystemExit(f"WAREHOUSE_COOLIFY_URL is not in {env_file}")
    conn = psycopg2.connect(url, application_name="airtable-native-cutover-plan", connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET default_transaction_read_only = on")
    return conn


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "sql", "run"):
        p = sub.add_parser(name)
        p.add_argument("--only", nargs="+", help="pinned schema names (default: all 24)")
        if name == "plan":
            p.add_argument("--env-file", type=Path, required=True)
        if name == "run":
            p.add_argument("--reason", required=True)
            p.add_argument("--execute", action="store_true", help="really send it (default: dry run)")
    args = parser.parse_args(argv)
    selected = pins(args.only)

    if args.command == "plan":
        conn = _connect_readonly(args.env_file)
        try:
            with conn.cursor() as cur:
                rows = plan(cur, selected)
        finally:
            conn.close()
        for r in rows:
            print(
                f"{r['pinned']:45s} {r['base_id']}  {r['native_tables']:3d} tables {r['native_rows']:8d} rows  "
                f"{'READY ' if r['ready'] else 'BLOCKED'} {r['action']}"
            )
        return 0 if all(r["ready"] for r in rows) else 1

    sql = render_cutover_sql(selected)
    if args.command == "sql" or not args.execute:
        sys.stdout.write(sql)
        if args.command == "run":
            print(f"-- dry run: would send the cutover with {ADMIN_PSQL.name} --reason {args.reason!r}")
        return 0
    return subprocess.run([sys.executable, str(ADMIN_PSQL), "--reason", args.reason, "-c", sql]).returncode


if __name__ == "__main__":
    raise SystemExit(main())
