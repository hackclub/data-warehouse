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
schemas are kept outside Postgres, in a verified ``pg_dump`` (``backup``,
``verify-backup``): the Fivetran snapshots hold records deleted from Airtable
since they were paused, and nothing else could recreate them.

Usage (from the repo root):

    # Read-only: what each base needs, and whether it is ready
    PYTHONPATH=. .venv/bin/python scripts/airtable_native_cutover.py plan --env-file <.env>
    # Back up the old schemas the cutover drops (pg_dump in the warehouse
    # container, streamed here), then prove the dump restores with every count
    ... backup --env-file <.env> --reason "back up legacy Airtable schemas" --out-dir <private dir>
    ... verify-backup --manifest <dir>/<dump>.manifest.json --restore-dsn <empty throwaway db>
    # The SQL (dry run), then send it through bin/warehouse-admin-psql
    ... sql --backup-manifest <manifest> [--only base_airtable_x ...]
    ... run --reason "airtable native cutover" --backup-manifest <manifest> [--only ...] [--execute]

The cutover drops an old schema only when the verified manifest holds it and
each of its tables still has the dumped row count; --execute refuses without a
manifest. Restore later into a separate database, never over the pinned names:
``createdb airtable_legacy_restore`` then
``pg_restore --no-owner --dbname airtable_legacy_restore <dump>``.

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
    # Only pins that took a name over from an old loader; a base pinned from the
    # start (dashbored) has its schema renamed by the sync itself.
    selected = [p for p in family.pinned_schemas if p.replaced]
    if only:
        known = {p.schema for p in selected}
        unknown = sorted(set(only) - known)
        if unknown:
            raise SystemExit(f"not pinned in warehouse_catalog.json: {unknown}")
        selected = [p for p in selected if p.schema in set(only)]
    return sorted(selected, key=lambda p: p.schema)


def _array(values: Sequence[str]) -> str:
    return "ARRAY[" + ", ".join(_literal(v) for v in values) + "]::text[]"


def render_cutover_sql(selected: Sequence[wc.PinnedSchema], backup: dict | None = None) -> str:
    """One transaction that swaps each pinned base's native schema in.

    ``backup`` is a verified backup manifest (``verify-backup``). The SQL drops an
    old schema only if the manifest holds it and every one of its tables still has
    the row count the dump has; otherwise it refuses and nothing changes. Without
    a manifest it refuses to drop anything.
    """
    if not selected:
        raise ValueError("no pinned schemas selected")
    if backup is not None and not (backup.get("verified_restore") or {}).get("ok"):
        raise ValueError("the backup manifest has not passed verify-backup")
    counts = [
        (schema, table, int(n))
        for schema, tables in sorted(((backup or {}).get("schemas") or {}).items())
        for table, n in sorted(tables.items())
    ]
    backup_rows = ",\n      ".join(f"({_literal(s)}, {_literal(t)}, {n})" for s, t, n in counts) or "(NULL, NULL, NULL)"
    backup_label = _literal((backup or {}).get("dump") or "")
    rows = ",\n      ".join(
        f"({_literal(p.source_id)}, {_literal(p.schema)}, {_literal(staging_table_prefix(p.schema) if p.replaced == 'dlt' else '')})"
        for p in selected
    )
    return f"""BEGIN;
SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};
CREATE TEMP TABLE backup_counts ON COMMIT DROP AS
SELECT v.schema_name::text AS schema_name, v.table_name::text AS table_name, v.row_count::bigint AS row_count
FROM (VALUES
      {backup_rows}
    ) AS v(schema_name, table_name, row_count)
WHERE v.schema_name IS NOT NULL;
DO $cutover$
DECLARE
  pin record;
  targets text[];
  native text;
  ns oid;
  owner_role oid;
  g record;
  missing text;
  live bigint;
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
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', native, (SELECT rolname FROM pg_roles WHERE oid = g.grantee));
      END LOOP;
      -- Table SELECT, onto the native table of the same name.
      FOR g IN
        SELECT DISTINCT c.relname, a.grantee FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.relnamespace = ns AND c.relkind IN ('r', 'p') AND a.privilege_type = 'SELECT'
          AND a.grantee <> c.relowner AND a.grantee <> 0
          AND to_regclass(format('%I.%I', native, c.relname)) IS NOT NULL
      LOOP
        EXECUTE format('GRANT SELECT ON %I.%I TO %I', native, g.relname, (SELECT rolname FROM pg_roles WHERE oid = g.grantee));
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
        EXECUTE format('GRANT SELECT (%I) ON %I.%I TO %I', g.attname, native, g.relname, (SELECT rolname FROM pg_roles WHERE oid = g.grantee));
      END LOOP;
      -- A role that could read every old table reads the sync's future tables too.
      FOR g IN
        SELECT a.grantee FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.relnamespace = ns AND c.relkind IN ('r', 'p') AND a.privilege_type = 'SELECT'
          AND a.grantee <> c.relowner AND a.grantee <> 0
        GROUP BY a.grantee
        HAVING count(DISTINCT c.oid) = (SELECT count(*) FROM pg_class c2 WHERE c2.relnamespace = ns AND c2.relkind IN ('r', 'p'))
      LOOP
        EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO %I', native, (SELECT rolname FROM pg_roles WHERE oid = g.grantee));
        EXECUTE format(
          'ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO %I',
          (SELECT r.rolname FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner WHERE n.nspname = native), native, (SELECT rolname FROM pg_roles WHERE oid = g.grantee)
        );
      END LOOP;

      -- Only drop what a verified dump holds, unchanged since it was taken.
      IF NOT EXISTS (SELECT 1 FROM backup_counts b WHERE b.schema_name = pin.pinned) THEN
        RAISE EXCEPTION 'schema % is not in a verified backup: run backup and verify-backup first', pin.pinned;
      END IF;
      SELECT string_agg(c.relname, ', ') INTO missing
      FROM pg_class c
      WHERE c.relnamespace = ns AND c.relkind IN ('r', 'p')
        AND NOT EXISTS (SELECT 1 FROM backup_counts b WHERE b.schema_name = pin.pinned AND b.table_name = c.relname);
      IF missing IS NOT NULL THEN
        RAISE EXCEPTION 'tables of % are not in the backup: %', pin.pinned, missing;
      END IF;
      FOR g IN SELECT b.table_name, b.row_count FROM backup_counts b WHERE b.schema_name = pin.pinned LOOP
        IF to_regclass(format('%I.%I', pin.pinned, g.table_name)) IS NULL THEN
          RAISE EXCEPTION 'table %.% from the backup is gone', pin.pinned, g.table_name;
        END IF;
        EXECUTE format('SELECT count(*) FROM %I.%I', pin.pinned, g.table_name) INTO live;
        IF live <> g.row_count THEN
          RAISE EXCEPTION '%.% has % rows, the backup has %: take a new backup', pin.pinned, g.table_name, live, g.row_count;
        END IF;
      END LOOP;
      EXECUTE format('DROP SCHEMA %I CASCADE', pin.pinned);
      RAISE NOTICE 'dropped % (backed up in %)', pin.pinned, {backup_label};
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
            "pinned_is_old_loader": bool(exists and old),
        })
    return out


def _connect(env_file: Path | None = None, dsn: str | None = None, *, read_only: bool = True):
    import psycopg2

    if dsn is None:
        from scripts.provision_warehouse_reader import _parse_env_text

        dsn = _parse_env_text(env_file.read_text(encoding="utf-8")).get("WAREHOUSE_COOLIFY_URL")
        if not dsn:
            raise SystemExit(f"WAREHOUSE_COOLIFY_URL is not in {env_file}")
    conn = psycopg2.connect(dsn, application_name="airtable-native-cutover", connect_timeout=15)
    conn.autocommit = True
    if read_only:
        with conn.cursor() as cur:
            cur.execute("SET default_transaction_read_only = on")
    return conn


# --- Backup of the old loaders' schemas before the drop ------------------------------
#
# The cutover drops each pinned name's old dlt or Fivetran schema. The dlt
# schemas are copies of live bases; the Fivetran snapshots still hold records
# deleted from Airtable since they were paused. So the old schemas are dumped
# first, outside Postgres: one pg_dump --format=custom file of exactly the
# schemas the cutover would drop, and a manifest of each table's row count and
# the file's SHA-256. verify-backup restores the file into an empty database and
# compares every table's count. The cutover SQL drops a schema only if the
# verified manifest holds it and its live row counts still match.
#
# Restore (any time later): into a separate database, never over the pinned
# names (the native sync owns them):
#     createdb -U postgres airtable_legacy_restore
#     pg_restore -U postgres --no-owner --dbname airtable_legacy_restore <dump>


def legacy_schemas(cur, selected: Sequence[wc.PinnedSchema]) -> list[str]:
    """Pinned names that now hold an old loader's schema (what the cutover would drop)."""
    return [r["pinned"] for r in plan(cur, selected) if r.get("pinned_is_old_loader")]


def table_counts(cur, schemas: Sequence[str]) -> dict[str, dict[str, int]]:
    """Exact row count of every table in the schemas."""
    from psycopg2 import sql as pgsql

    cur.execute(
        """
        SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'p') ORDER BY 1, 2
        """,
        (list(schemas),),
    )
    out: dict[str, dict[str, int]] = {s: {} for s in schemas}
    for schema, table in cur.fetchall():
        cur.execute(pgsql.SQL("SELECT count(*) FROM {}.{}").format(pgsql.Identifier(schema), pgsql.Identifier(table)))
        out[schema][table] = int(cur.fetchone()[0])
    return out


def dump_argv(schemas: Sequence[str], *, dsn: str | None = None, reason: str | None = None) -> list[str]:
    """pg_dump of exactly these schemas to stdout: locally with --dsn, else in the warehouse container."""
    if not schemas:
        raise ValueError("no schemas to dump")
    options = ["--format=custom", *(f"--schema={s}" for s in schemas)]
    if dsn is not None:
        return ["pg_dump", *options, "--dbname", dsn]
    sys.path.insert(0, str(REPO_ROOT / "bin"))
    from _warehouse_relay import POSTGRES_CONTAINER_VAR, clean_reason, container_exec_argv

    return container_exec_argv(
        POSTGRES_CONTAINER_VAR,
        ["pg_dump", "-U", "postgres", *options, "postgres"],
        exec_options=["-e", f"PGAPPNAME=elevated:{clean_reason(reason)}"],
    )


def _sha256(path: Path) -> str:
    import hashlib

    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def take_backup(
    selected: Sequence[wc.PinnedSchema],
    out_dir: Path,
    *,
    env_file: Path | None = None,
    dsn: str | None = None,
    reason: str | None = None,
    stamp: str,
) -> Path:
    """Dump the old schemas the cutover would drop; return the manifest path."""
    import json

    conn = _connect(env_file, dsn)
    try:
        with conn.cursor() as cur:
            schemas = legacy_schemas(cur, selected)
            if not schemas:
                raise SystemExit("no old loader schema left to back up")
            counts = table_counts(cur, schemas)
    finally:
        conn.close()
    out_dir.mkdir(parents=True, exist_ok=True)
    dump = out_dir / f"airtable-legacy-schemas-{stamp}.pgdump"
    with dump.open("wb") as f:
        result = subprocess.run(dump_argv(schemas, dsn=dsn, reason=reason), stdout=f)
    if result.returncode != 0:
        raise SystemExit(f"pg_dump failed with exit code {result.returncode}")
    manifest = {
        "dump": dump.name,
        "bytes": dump.stat().st_size,
        "sha256": _sha256(dump),
        "taken_at": stamp,
        "schemas": counts,
        "verified_restore": None,
    }
    path = out_dir / f"{dump.name}.manifest.json"
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return path


def load_manifest(path: Path, *, check_file: bool = True) -> dict:
    import json

    manifest = json.loads(path.read_text())
    if check_file:
        dump = path.parent / manifest["dump"]
        if not dump.exists() or _sha256(dump) != manifest["sha256"]:
            raise SystemExit(f"{dump} is missing or does not match the manifest's SHA-256")
    return manifest


def verify_backup(manifest_path: Path, restore_dsn: str, *, stamp: str) -> dict:
    """Restore the dump into an empty database and compare every table's row count."""
    import json

    manifest = load_manifest(manifest_path)
    dump = manifest_path.parent / manifest["dump"]
    conn = _connect(dsn=restore_dsn, read_only=False)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT nspname FROM pg_namespace WHERE nspname = ANY(%s)", (list(manifest["schemas"]),))
            clash = [r[0] for r in cur.fetchall()]
        if clash:
            raise SystemExit(f"the restore database must not hold these schemas yet: {clash}")
        listing = subprocess.run(["pg_restore", "--list", str(dump)], capture_output=True, text=True)
        if listing.returncode != 0:
            raise SystemExit(f"pg_restore --list failed: {listing.stderr.strip()[:300]}")
        restored = subprocess.run(
            ["pg_restore", "--no-owner", "--no-privileges", "--exit-on-error", "--dbname", restore_dsn, str(dump)],
            capture_output=True,
            text=True,
        )
        if restored.returncode != 0:
            raise SystemExit(f"pg_restore failed: {restored.stderr.strip()[:300]}")
        with conn.cursor() as cur:
            got = table_counts(cur, list(manifest["schemas"]))
    finally:
        conn.close()
    if got != manifest["schemas"]:
        diff = sorted(
            f"{s}.{t}: dump {manifest['schemas'].get(s, {}).get(t)} restored {got.get(s, {}).get(t)}"
            for s in set(got) | set(manifest["schemas"])
            for t in set(got.get(s, {})) | set(manifest["schemas"].get(s, {}))
            if got.get(s, {}).get(t) != manifest["schemas"].get(s, {}).get(t)
        )
        raise SystemExit(f"restored row counts differ: {diff[:10]}")
    tables = sum(len(t) for t in got.values())
    manifest["verified_restore"] = {"ok": True, "at": stamp, "schemas": len(got), "tables": tables,
                                    "rows": sum(sum(t.values()) for t in got.values())}
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return manifest


def main(argv: Sequence[str] | None = None) -> int:
    from datetime import datetime, timezone

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "backup", "verify-backup", "sql", "run"):
        p = sub.add_parser(name)
        p.add_argument("--only", nargs="+", help="pinned schema names (default: all 24)")
        if name in ("plan", "backup"):
            src = p.add_mutually_exclusive_group(required=True)
            src.add_argument("--env-file", type=Path, help=".env with the read-only WAREHOUSE_COOLIFY_URL")
            src.add_argument("--dsn", help="a database to read and dump directly (tests, local copies)")
        if name == "backup":
            p.add_argument("--out-dir", type=Path, required=True, help="private directory outside the repo")
            p.add_argument("--reason", help="required to dump from the warehouse container")
        if name == "verify-backup":
            p.add_argument("--manifest", type=Path, required=True)
            p.add_argument("--restore-dsn", required=True, help="an empty, throwaway database")
        if name in ("sql", "run"):
            p.add_argument("--backup-manifest", type=Path, help="verified manifest; without it nothing is dropped")
        if name == "run":
            p.add_argument("--reason", required=True)
            p.add_argument("--execute", action="store_true", help="really send it (default: dry run)")
    args = parser.parse_args(argv)
    selected = pins(args.only)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    if args.command == "plan":
        conn = _connect(args.env_file, args.dsn)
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

    if args.command == "backup":
        if args.dsn is None and not args.reason:
            raise SystemExit("--reason is required to dump from the warehouse container")
        path = take_backup(selected, args.out_dir, env_file=args.env_file, dsn=args.dsn, reason=args.reason, stamp=stamp)
        m = load_manifest(path)
        print(f"wrote {m['dump']} ({m['bytes']} bytes, sha256 {m['sha256']}) and {path.name}: "
              f"{len(m['schemas'])} schemas, {sum(len(t) for t in m['schemas'].values())} tables")
        return 0

    if args.command == "verify-backup":
        m = verify_backup(args.manifest, args.restore_dsn, stamp=stamp)
        v = m["verified_restore"]
        print(f"verified: {v['schemas']} schemas, {v['tables']} tables, {v['rows']} rows restored with matching counts")
        return 0

    backup = load_manifest(args.backup_manifest) if args.backup_manifest else None
    sql = render_cutover_sql(selected, backup)
    if args.command == "sql" or not args.execute:
        sys.stdout.write(sql)
        if args.command == "run":
            print(f"-- dry run: would send the cutover with {ADMIN_PSQL.name} --reason {args.reason!r}")
        return 0
    if backup is None:
        raise SystemExit("--execute needs --backup-manifest from a verified backup (backup, then verify-backup)")
    return subprocess.run([sys.executable, str(ADMIN_PSQL), "--reason", args.reason, "-c", sql]).returncode


if __name__ == "__main__":
    raise SystemExit(main())
