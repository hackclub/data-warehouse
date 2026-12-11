#!/usr/bin/env python3
"""Phase 2 of the warehouse schema reorganization: rename schemas in place.

Renames every schema from its ``previous_name`` to its ``name`` in
warehouse_catalog.json with ``ALTER SCHEMA ... RENAME TO``. A rename moves no
data and keeps every table, view, grant, column grant and default privilege
(they belong to the schema's OID, not its name), and queries already running
keep their resolved tables. It breaks every query, dbt model, Sling target,
dashboard and app that names the old schema, so Phase 2 ships with the code
changes that use the new names. There are no compatibility views.

The full cutover (no --only) also does, in the same transaction, the catalog's
``phase2`` steps:

- gives the paused Fivetran schemas with a ``phase2_owner`` (and every relation
  in them that ``fivetran`` owns) to ``hc_warehouse_dagster``;
- creates ``marts_ops``, moves ``warehouse_metadata.asset_sync_status`` to
  ``ops`` and the two freshness views to ``marts_ops`` (``security_invoker``),
  then drops the empty ``warehouse_metadata``;
- drops the stale views ``public.fd_cases``, ``public.gdpr_requests`` and
  ``public.infra_tickets``;
- rewrites every role ``search_path`` setting that names a renamed schema;
- rewrites SQL and PL/pgSQL function bodies that name a renamed schema
  (``slack.dedupe_member_analytics_csv``, now ``base_slack``);
- comments every schema from the catalog.

Everything runs in one transaction under a short lock timeout: it all happens
or none of it does. Without --execute nothing is sent. Stop Dagster first: a
sync still running against an old name would recreate it.

    # 1. Before: check the catalog and save each schema's grants (read-only)
    PYTHONPATH=. .venv/bin/python scripts/schema_reorg_cutover.py check-catalog \\
        --env-file <.env> --phase before
    ... snapshot --env-file <.env> --out <scratch>/acl-before.json
    # 2. The SQL (dry run), then send it through bin/warehouse-admin-psql
    ... sql
    ... run --reason "phase 2 schema cutover" [--execute]
    # 3. After: check names, owners, grants and the extra steps (read-only)
    ... verify --env-file <.env> --snapshot <scratch>/acl-before.json
    ... check-catalog --env-file <.env> --phase after
    # 4. After the first dlt loads under the new names: drop the old, empty
    #    ops staging tables (named after the old dataset names)
    ... run --step drop-old-dlt-staging --reason "..." [--execute]
    # 5. Only if dlt made old dataset schemas again (loads before the dataset
    #    name pin, 2026-12-09 to its deploy): drop them once loads go to base_*
    ... run --step drop-recreated-dlt-schemas --reason "..." [--execute]
    # Rollback: the reverse (takes the snapshot to recreate the dropped views)
    ... sql --rollback [--snapshot <scratch>/acl-before.json]

``check-catalog`` also accepts the schemas the Dagster-native Airtable and
Orchard syncs create at run time (``dynamic_schemas`` in the catalog: a
``base_airtable_*`` or ``base_orchard_*`` schema their state tables name).

``--only`` renames just the given schemas (previous names) and skips the extra
steps. ``regrant`` renders GRANT USAGE statements from a snapshot onto the new
names: a rename keeps grants, so this only repairs drift that verify reports.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from orpheus_engine import warehouse_catalog as wc  # noqa: E402
from orpheus_engine.defs.dlt.lock_safe_postgres import staging_table_prefix  # noqa: E402

LOCK_TIMEOUT = "5s"
ADMIN_PSQL = REPO_ROOT / "bin" / "warehouse-admin-psql"
SYNC_ROLE = "hc_warehouse_dagster"
OLD_METADATA_SCHEMA = "warehouse_metadata"
MARTS_OPS = "marts_ops"
LEGACY_UNIFIED_YSWS = "airtable_unified_ysws_projects_db_app3a5kjwyqxmlogh"
STEPS = ("cutover", "drop-old-dlt-staging", "drop-recreated-dlt-schemas", "drop-legacy-unified-ysws")


def _ident(name: str) -> str:
    if not name or "\x00" in name:
        raise ValueError(f"bad identifier {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _literal(value: str) -> str:
    if "\x00" in value:
        raise ValueError("bad literal")
    return "'" + value.replace("'", "''") + "'"


def _qualified(dotted: str) -> str:
    schema, name = dotted.split(".", 1)
    return f"{_ident(schema)}.{_ident(name)}"


def select_renames(only: Sequence[str] | None = None) -> list[tuple[str, str]]:
    """(from, to) pairs; --only takes previous (Phase 1) schema names."""
    renames = list(wc.phase2_renames())
    if only:
        known = {old for old, _ in renames}
        unknown = sorted(set(only) - known)
        if unknown:
            raise ValueError(f"no Phase 2 rename for: {unknown}")
        renames = [(old, new) for old, new in renames if old in only]
    return renames


def _check_renames(renames: Sequence[tuple[str, str]]) -> None:
    if not renames:
        raise ValueError("nothing to rename")
    sources = [old for old, _ in renames]
    targets = [new for _, new in renames]
    if len(set(targets)) != len(targets) or set(sources) & set(targets):
        raise ValueError("renames must have distinct targets that are not also sources")


def _pairs(renames: Sequence[tuple[str, str]]) -> str:
    return ", ".join(f"({_literal(o)}, {_literal(n)})" for o, n in renames)


def _rename_lines(renames: Sequence[tuple[str, str]]) -> list[str]:
    """Refuse unless every source exists and no target does, then rename."""
    _check_renames(renames)
    lines = [
        "DO $$ DECLARE missing text; taken text; BEGIN",
        "  SELECT string_agg(o, ', ') FILTER (WHERE to_regnamespace(o) IS NULL),",
        "         string_agg(n, ', ') FILTER (WHERE to_regnamespace(n) IS NOT NULL)",
        f"    INTO missing, taken FROM (VALUES {_pairs(renames)}) v(o, n);",
        "  IF missing IS NOT NULL OR taken IS NOT NULL THEN",
        "    RAISE EXCEPTION 'cutover refused: missing sources [%], existing targets [%]',",
        "      coalesce(missing, ''), coalesce(taken, '');",
        "  END IF;",
        "END $$;",
    ]
    lines += [f"ALTER SCHEMA {_ident(old)} RENAME TO {_ident(new)};" for old, new in renames]
    return lines


def _owner_lines(transfers: Sequence[tuple[str, str]], from_owner: str) -> list[str]:
    """Give each schema, and every relation in it that from_owner owns, to its new owner."""
    lines = []
    for schema, owner in transfers:
        lines += [
            f"ALTER SCHEMA {_ident(schema)} OWNER TO {_ident(owner)};",
            "DO $$ DECLARE r record; BEGIN",
            "  FOR r IN SELECT c.relname, c.relkind FROM pg_class c",
            f"           WHERE c.relnamespace = {_literal(schema)}::regnamespace",
            f"             AND c.relowner = {_literal(from_owner)}::regrole",
            "             AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')",
            "  LOOP",
            "    EXECUTE format('ALTER %s %I.%I OWNER TO %I',",
            "      CASE r.relkind WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'MATERIALIZED VIEW'",
            "        WHEN 'f' THEN 'FOREIGN TABLE' WHEN 'S' THEN 'SEQUENCE' ELSE 'TABLE' END,",
            f"      {_literal(schema)}, r.relname, {_literal(owner)});",
            "  END LOOP;",
            "END $$;",
        ]
    return lines


def _search_path_lines(renames: Sequence[tuple[str, str]]) -> list[str]:
    """Rewrite every ALTER ROLE ... SET search_path that names a renamed schema."""
    return [
        "DO $$ DECLARE r record; part text; parts text[]; mapped text; changed boolean; BEGIN",
        "  FOR r IN",
        "    SELECT s.setrole, s.setdatabase, substr(c, length('search_path=') + 1) AS value",
        "    FROM pg_db_role_setting s, unnest(s.setconfig) c",
        "    WHERE c LIKE 'search_path=%'",
        "  LOOP",
        "    parts := '{}'; changed := false;",
        "    FOREACH part IN ARRAY string_to_array(r.value, ',') LOOP",
        "      part := btrim(part);",
        f"      SELECT n INTO mapped FROM (VALUES {_pairs(renames)}) v(o, n) WHERE o = btrim(part, '\"');",
        "      IF mapped IS NOT NULL THEN",
        "        parts := parts || quote_ident(mapped); changed := true;",
        "      ELSE",
        "        parts := parts || part;",
        "      END IF;",
        "    END LOOP;",
        "    IF changed THEN",
        "      EXECUTE format('ALTER ROLE %s %s SET search_path = %s',",
        "        CASE WHEN r.setrole = 0 THEN 'ALL' ELSE r.setrole::regrole::text END,",
        "        CASE WHEN r.setdatabase = 0 THEN '' ELSE",
        "          'IN DATABASE ' || quote_ident((SELECT datname FROM pg_database WHERE oid = r.setdatabase)) END,",
        "        array_to_string(parts, ', '));",
        "    END IF;",
        "  END LOOP;",
        "END $$;",
    ]


def _function_lines(renames: Sequence[tuple[str, str]]) -> list[str]:
    """Re-create user functions whose body names a renamed schema (schema-qualified)."""
    return [
        "DO $$ DECLARE f record; def text; pair record; BEGIN",
        "  FOR f IN",
        "    SELECT p.oid FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace",
        "    WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'",
        "      AND p.prokind IN ('f', 'p')",
        "      AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass",
        "                      AND d.objid = p.oid AND d.deptype = 'e')",
        "  LOOP",
        "    def := pg_get_functiondef(f.oid);",
        f"    FOR pair IN SELECT o, n FROM (VALUES {_pairs(renames)}) v(o, n) LOOP",
        "      def := regexp_replace(def, '(^|[^A-Za-z0-9_\".])' || pair.o || '\\.', '\\1' || pair.n || '.', 'g');",
        "    END LOOP;",
        "    IF def <> pg_get_functiondef(f.oid) THEN",
        "      EXECUTE def;",
        "    END IF;",
        "  END LOOP;",
        "END $$;",
    ]


def _split_metadata_lines(steps: dict) -> list[str]:
    lines = [
        "DO $$ BEGIN",
        f"  IF to_regnamespace({_literal(MARTS_OPS)}) IS NOT NULL THEN",
        f"    RAISE EXCEPTION 'cutover refused: {MARTS_OPS} already exists';",
        "  END IF;",
        "END $$;",
        f"CREATE SCHEMA {_ident(MARTS_OPS)} AUTHORIZATION {_ident(SYNC_ROLE)};",
    ]
    for move in steps["relation_moves"]:
        source = move["from"]
        kind = "VIEW" if source.split(".", 1)[1] in {
            v.split(".", 1)[1] for v in steps["security_invoker_views"]
        } else "TABLE"
        lines.append(f"ALTER {kind} {_qualified(source)} SET SCHEMA {_ident(move['to'])};")
    for view in steps["security_invoker_views"]:
        lines.append(f"ALTER VIEW {_qualified(view)} SET (security_invoker = true);")
    lines.append(f"DROP SCHEMA {_ident(OLD_METADATA_SCHEMA)} RESTRICT;")
    return lines


def _comment_lines() -> list[str]:
    """Comment every catalog schema that exists (a frozen one may be gone in a test database)."""
    lines = []
    for s in wc.load_schemas():
        if not s.exists_after_phase2:
            continue
        lines += [
            f"DO $$ BEGIN IF to_regnamespace({_literal(s.name)}) IS NOT NULL THEN",
            f"  COMMENT ON SCHEMA {_ident(s.name)} IS {_literal(s.comment)};",
            "END IF; END $$;",
        ]
    return lines


def render_cutover_sql(renames: Sequence[tuple[str, str]], extras: bool | None = None) -> str:
    """One transaction: renames, then (for the full catalog) the phase2 steps."""
    _check_renames(renames)
    if extras is None:
        extras = sorted(renames) == sorted(wc.phase2_renames())
    lines = ["BEGIN;", f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};"]
    lines += _rename_lines(renames)
    if extras:
        steps = wc.phase2_steps()
        lines += _owner_lines(wc.phase2_owner_transfers(), steps["previous_owner"])
        lines += _split_metadata_lines(steps)
        lines += [f"DROP VIEW IF EXISTS {_qualified(v)} RESTRICT;" for v in steps["drop_views"]]
        lines += _search_path_lines(renames)
        lines += _function_lines(renames)
        lines += _comment_lines()
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def render_rollback_sql(snapshot: dict | None = None, only: Sequence[str] | None = None) -> str:
    """The reverse of render_cutover_sql. The dropped public views come back only from a snapshot."""
    renames = select_renames(only)
    back = [(new, old) for old, new in renames]
    lines = ["BEGIN;", f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};"]
    if not only:
        steps = wc.phase2_steps()
        lines.append(f"CREATE SCHEMA {_ident(OLD_METADATA_SCHEMA)} AUTHORIZATION {_ident(SYNC_ROLE)};")
        for view in steps["security_invoker_views"]:
            lines.append(f"ALTER VIEW {_qualified(view)} RESET (security_invoker);")
        for move in reversed(steps["relation_moves"]):
            name = move["from"].split(".", 1)[1]
            kind = "VIEW" if f"{move['to']}.{name}" in steps["security_invoker_views"] else "TABLE"
            lines.append(
                f"ALTER {kind} {_ident(move['to'])}.{_ident(name)} SET SCHEMA {_ident(OLD_METADATA_SCHEMA)};"
            )
        lines.append(f"DROP SCHEMA {_ident(MARTS_OPS)} RESTRICT;")
        previous_owner = steps["previous_owner"]
        for schema, owner in wc.phase2_owner_transfers():
            lines += _owner_lines([(schema, previous_owner)], owner)
    lines += _rename_lines(back)
    if not only:
        lines += _search_path_lines(back)
        lines += _function_lines(back)
        for view, definition in sorted((snapshot or {}).get("_dropped_views", {}).items()):
            lines.append(f"CREATE VIEW {_qualified(view)} AS {definition.rstrip().rstrip(';')};")
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def render_drop_old_dlt_staging_sql() -> str:
    """Drop ops staging tables named after an old dlt dataset name (empty after each load)."""
    prefixes = sorted(
        staging_table_prefix(s.previous_name)
        for s in wc.load_schemas()
        if wc.loaded_by_in_phase2(s) == "dlt" and s.renamed_in_phase2
    )
    array = ", ".join(_literal(p) for p in prefixes)
    return "\n".join([
        "BEGIN;",
        f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};",
        "DO $$ DECLARE r record; BEGIN",
        "  FOR r IN SELECT c.relname FROM pg_class c",
        "           WHERE c.relnamespace = 'ops'::regnamespace AND c.relkind IN ('r', 'p')",
        f"             AND EXISTS (SELECT 1 FROM unnest(ARRAY[{array}]) p WHERE starts_with(c.relname, p))",
        "  LOOP",
        "    EXECUTE format('DROP TABLE ops.%I', r.relname);",
        "  END LOOP;",
        "END $$;",
        "COMMIT;",
    ]) + "\n"


def render_drop_recreated_dlt_schemas_sql() -> str:
    """Drop old dlt dataset schemas that dlt made again after the rename.

    Until open_warehouse_pipeline (orpheus_engine/defs/dlt/assets.py), every dlt
    load restored its old dataset name from ``_dlt_pipeline_state`` and loaded
    into a new schema under the old name (2026-12-09 to the fix's deploy). Those
    copies hold only full-refresh rows that the next load writes to the
    ``base_*`` schema again. Run this after that deploy, once the loads go to
    ``base_*``. Each drop refuses unless the new schema exists, the sync login
    owns the old one, and nothing outside it depends on it.
    """
    renames = sorted(
        (s.previous_name, s.name)
        for s in wc.load_schemas()
        if wc.loaded_by_in_phase2(s) == "dlt" and s.renamed_in_phase2
    )
    if not renames:
        raise ValueError("no renamed dlt datasets in warehouse_catalog.json")
    pairs = _pairs(renames)
    return "\n".join([
        "BEGIN;",
        f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};",
        "DO $$ DECLARE pair record; ns oid; BEGIN",
        f"  FOR pair IN SELECT * FROM (VALUES {pairs}) AS v(o, n) ORDER BY o LOOP",
        "    ns := to_regnamespace(quote_ident(pair.o));",
        "    CONTINUE WHEN ns IS NULL;",
        "    IF to_regnamespace(quote_ident(pair.n)) IS NULL THEN",
        "      RAISE EXCEPTION 'schema % exists but % does not: not a dlt copy made after the rename', pair.o, pair.n;",
        "    END IF;",
        f"    IF (SELECT nspowner FROM pg_namespace WHERE oid = ns) <> to_regrole({_literal(SYNC_ROLE)}) THEN",
        f"      RAISE EXCEPTION 'schema % is not owned by {SYNC_ROLE}', pair.o;",
        "    END IF;",
        "    IF EXISTS (",
        "      SELECT 1 FROM pg_depend d",
        "      JOIN pg_class s ON s.oid = d.refobjid AND d.refclassid = 'pg_class'::regclass",
        "      JOIN pg_rewrite rw ON rw.oid = d.objid AND d.classid = 'pg_rewrite'::regclass",
        "      JOIN pg_class v ON v.oid = rw.ev_class",
        "      WHERE s.relnamespace = ns AND v.relnamespace <> ns",
        "    ) THEN",
        "      RAISE EXCEPTION 'a view outside % depends on it', pair.o;",
        "    END IF;",
        "    EXECUTE format('DROP SCHEMA %I CASCADE', pair.o);",
        "    RAISE NOTICE 'dropped %', pair.o;",
        "  END LOOP;",
        "END $$;",
        "COMMIT;",
    ]) + "\n"


def render_drop_legacy_unified_ysws_sql() -> str:
    """For the Metabase follow-up, once no card reads the old Fivetran copy.

    Done in production on 2026-12-10, and the schema left warehouse_catalog.json.
    Kept for other copies of the warehouse; it drops nothing that still has tables.
    """
    return "\n".join([
        "BEGIN;",
        f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};",
        f"DROP SCHEMA IF EXISTS {_ident(LEGACY_UNIFIED_YSWS)} RESTRICT;",
        "COMMIT;",
    ]) + "\n"


# --- Read-only checks ----------------------------------------------------------------


def snapshot_acls(cur, schemas: Sequence[str]) -> dict[str, dict]:
    """Owner, grants, column grants and relation count per schema, keyed by schema name."""
    cur.execute(
        """
        SELECT n.nspname, pg_get_userbyid(n.nspowner),
               coalesce((SELECT array_agg(DISTINCT format('%%s:%%s',
                              CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END,
                              a.privilege_type))
                         FROM aclexplode(n.nspacl) a WHERE a.grantee <> n.nspowner), '{}'),
               (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid AND c.relkind IN ('r','p','v','m','f')),
               (SELECT count(*) FROM pg_attribute att JOIN pg_class c ON c.oid = att.attrelid
                 WHERE c.relnamespace = n.oid AND att.attacl IS NOT NULL)
        FROM pg_namespace n WHERE n.nspname = ANY(%s)
        """,
        (list(schemas),),
    )
    return {
        name: {"owner": owner, "grants": sorted(grants), "relations": int(count), "column_grants": int(cols)}
        for name, owner, grants, count, cols in cur.fetchall()
    }


def snapshot_dropped_views(cur) -> dict[str, str]:
    views = wc.phase2_steps()["drop_views"]
    cur.execute(
        "SELECT v, pg_get_viewdef(to_regclass(v)) FROM unnest(%s::text[]) v WHERE to_regclass(v) IS NOT NULL",
        (list(views),),
    )
    return dict(cur.fetchall())


def take_snapshot(cur) -> dict:
    renames = select_renames()
    data = snapshot_acls(cur, [old for old, _ in renames])
    data["_dropped_views"] = snapshot_dropped_views(cur)
    return data


def verify(cur, renames: Sequence[tuple[str, str]], before: dict[str, dict] | None) -> list[str]:
    """Failures after a cutover: names, owners, grants and relation counts carried over."""
    failures = []
    transfers = dict(wc.phase2_owner_transfers())
    after = snapshot_acls(cur, [n for _, n in renames] + [o for o, _ in renames])
    for old, new in renames:
        if old in after:
            failures.append(f"{old} still exists")
        if new not in after:
            failures.append(f"{new} does not exist")
            continue
        if before is not None:
            if old not in before:
                failures.append(f"{old} is not in the snapshot")
                continue
            for key in ("owner", "grants", "relations", "column_grants"):
                if key not in before[old]:
                    continue
                expected = before[old][key]
                if key == "owner" and new in transfers:
                    expected = transfers[new]
                if expected != after[new][key]:
                    failures.append(f"{new} {key} changed: {expected} -> {after[new][key]}")
    return failures


def verify_extras(cur) -> list[str]:
    """Failures in the full cutover's extra steps."""
    failures = []
    steps = wc.phase2_steps()
    previous_owner = steps["previous_owner"]
    for schema, owner in wc.phase2_owner_transfers():
        cur.execute(
            "SELECT pg_get_userbyid(n.nspowner), (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid"
            " AND c.relowner = to_regrole(%s)) FROM pg_namespace n WHERE n.nspname = %s",
            (previous_owner, schema),
        )
        row = cur.fetchone()
        if row is None:
            failures.append(f"{schema} does not exist")
        elif row[0] != owner or row[1]:
            failures.append(f"{schema} owner {row[0]}, {row[1]} relations still owned by {previous_owner}")
    if _exists(cur, OLD_METADATA_SCHEMA):
        failures.append(f"{OLD_METADATA_SCHEMA} still exists")
    for move in steps["relation_moves"]:
        name = move["from"].split(".", 1)[1]
        if not _relation(cur, f"{move['to']}.{name}"):
            failures.append(f"{move['to']}.{name} does not exist")
    for view in steps["security_invoker_views"]:
        cur.execute("SELECT reloptions FROM pg_class WHERE oid = to_regclass(%s)", (view,))
        row = cur.fetchone()
        if not row or "security_invoker=true" not in (row[0] or []):
            failures.append(f"{view} is not security_invoker")
    for view in steps["drop_views"]:
        if _relation(cur, view):
            failures.append(f"{view} still exists")
    cur.execute(
        "SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND relkind IN ('r','p','v','m','f')"
    )
    if cur.fetchone()[0]:
        failures.append("public still holds tables or views")
    old_names = sorted(o for o, _ in wc.phase2_renames())
    cur.execute(
        "SELECT s.setrole::regrole::text, c FROM pg_db_role_setting s, unnest(s.setconfig) c"
        " WHERE c LIKE 'search_path=%%'"
    )
    for role, setting in cur.fetchall():
        parts = [p.strip().strip('"') for p in setting.split("=", 1)[1].split(",")]
        stale = sorted(set(parts) & set(old_names))
        if stale:
            failures.append(f"role {role} search_path still names {stale}")
    return failures


def dynamic_schema_names(cur) -> dict[str, set[str]]:
    """Schemas each native sync family's registry tables name, by family prefix.

    Only names with the family's prefix count. A registry table that does not
    exist yet (the sync never ran) names nothing.
    """
    found: dict[str, set[str]] = {}
    for family in wc.dynamic_schema_families():
        names = found.setdefault(family.prefix, set())
        for registry in family.registries:
            if not _relation(cur, registry.table):
                continue
            cur.execute(
                f"SELECT DISTINCT {_ident(registry.column)} FROM {_qualified(registry.table)} "
                f"WHERE {_ident(registry.column)} IS NOT NULL"
            )
            names.update(r[0] for r in cur.fetchall() if family.owns(r[0]))
    return found


def check_catalog(cur, phase: str = "after") -> list[str]:
    """Live schemas against warehouse_catalog.json, before or after the cutover.

    A live schema the catalog does not list one by one passes when a native
    sync family (``dynamic_schemas``) registers it. A schema both listed and
    registered fails (two syncs would write it) unless the family pins it.
    """
    cur.execute("SELECT nspname FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'")
    live = {r[0] for r in cur.fetchall()}
    schemas = wc.load_schemas()
    if phase == "before":
        expected = {
            s.phase1_name for s in schemas if s.status not in ("drop_phase1", "new_phase2", "new_phase3")
        }
    else:
        expected = {s.name for s in schemas if s.exists_after_phase2 and not s.new_in_phase3}
    # Phase 3 (scripts/derived_layer_cutover.py) adds the derived_* schemas; they
    # may exist or not here, and that script's check-catalog requires them.
    phase3 = {s.name for s in schemas if s.new_in_phase3}
    dynamic = set().union(*dynamic_schema_names(cur).values())
    failures = []
    undeclared = sorted(live - expected - dynamic - phase3)
    missing = sorted(expected - live)
    # A pinned schema (warehouse_catalog.json dynamic_schemas pinned_schemas) is
    # listed for its history and registered by the native sync that owns it.
    pinned = {p.schema for family in wc.dynamic_schema_families() for p in family.pinned_schemas}
    collisions = sorted((dynamic & {s.name for s in schemas}) - pinned)
    if undeclared:
        failures.append(f"live schemas not in warehouse_catalog.json ({phase} Phase 2): {undeclared}")
    if missing:
        failures.append(f"catalog schemas missing ({phase} Phase 2): {missing}")
    if collisions:
        failures.append(
            f"schemas both declared in warehouse_catalog.json and registered by a native sync: {collisions}"
        )
    return failures


def _exists(cur, schema: str) -> bool:
    cur.execute("SELECT to_regnamespace(%s) IS NOT NULL", (schema,))
    return bool(cur.fetchone()[0])


def _relation(cur, name: str) -> bool:
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (name,))
    return bool(cur.fetchone()[0])


def render_regrant_sql(renames: Sequence[tuple[str, str]], before: dict[str, dict]) -> str:
    lines = ["BEGIN;"]
    for old, new in renames:
        for grant in before.get(old, {}).get("grants", []):
            grantee, privilege = grant.rsplit(":", 1)
            target = "PUBLIC" if grantee == "PUBLIC" else _ident(grantee.strip('"'))
            lines.append(f"GRANT {privilege} ON SCHEMA {_ident(new)} TO {target};")
    lines.append("COMMIT;")
    return "\n".join(lines) + "\n"


def _connect_readonly(env_file: Path):
    import psycopg2

    from scripts.provision_warehouse_reader import _parse_env_text

    url = _parse_env_text(env_file.read_text(encoding="utf-8")).get("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise SystemExit(f"WAREHOUSE_COOLIFY_URL is not in {env_file}")
    conn = psycopg2.connect(url, application_name="schema-reorg-cutover-check", connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET default_transaction_read_only = on")
    return conn


def _render_step(step: str, only, rollback: bool, snapshot: dict | None) -> str:
    if step == "drop-old-dlt-staging":
        return render_drop_old_dlt_staging_sql()
    if step == "drop-recreated-dlt-schemas":
        return render_drop_recreated_dlt_schemas_sql()
    if step == "drop-legacy-unified-ysws":
        return render_drop_legacy_unified_ysws_sql()
    if rollback:
        return render_rollback_sql(snapshot, only)
    return render_cutover_sql(select_renames(only))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("sql", "run", "verify", "snapshot", "regrant", "check-catalog"):
        p = sub.add_parser(name)
        if name != "check-catalog":
            p.add_argument("--only", nargs="+", help="previous (Phase 1) schema names; skips the extra steps")
        if name in ("sql", "run"):
            p.add_argument("--step", choices=STEPS, default="cutover")
            p.add_argument("--rollback", action="store_true", help="the reverse of the cutover")
            p.add_argument("--snapshot", type=Path, help="rollback: recreate the dropped views from it")
        if name == "run":
            p.add_argument("--reason", required=True)
            p.add_argument("--execute", action="store_true", help="really send it (default: dry run)")
        if name in ("verify", "snapshot", "check-catalog"):
            p.add_argument("--env-file", type=Path, required=True)
        if name == "snapshot":
            p.add_argument("--out", type=Path, required=True)
        if name == "verify":
            p.add_argument("--snapshot", type=Path)
        if name == "regrant":
            p.add_argument("--snapshot", type=Path, required=True)
        if name == "check-catalog":
            p.add_argument("--phase", choices=("before", "after"), default="after")
    args = parser.parse_args(argv)

    only = getattr(args, "only", None)
    snapshot_path = getattr(args, "snapshot", None)
    if args.command in ("sql", "run"):
        snapshot = json.loads(snapshot_path.read_text()) if snapshot_path else None
        sql = _render_step(args.step, only, args.rollback, snapshot)
        if args.command == "sql":
            sys.stdout.write(sql)
            return 0
        if not args.execute:
            sys.stdout.write(sql)
            print(f"-- dry run: would send {args.step} with {ADMIN_PSQL.name} --reason {args.reason!r}")
            return 0
        return subprocess.run([sys.executable, str(ADMIN_PSQL), "--reason", args.reason, "-c", sql]).returncode
    if args.command == "regrant":
        sys.stdout.write(render_regrant_sql(select_renames(only), json.loads(args.snapshot.read_text())))
        return 0
    conn = _connect_readonly(args.env_file)
    try:
        with conn.cursor() as cur:
            if args.command == "snapshot":
                data = take_snapshot(cur) if not only else snapshot_acls(cur, only)
                args.out.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
                print(f"saved {len([k for k in data if not k.startswith('_')])} schemas to {args.out}")
                return 0
            if args.command == "check-catalog":
                failures = check_catalog(cur, args.phase)
                dynamic = dynamic_schema_names(cur)
                counts = ", ".join(f"{len(names)} {prefix}*" for prefix, names in sorted(dynamic.items()))
                checked = f"catalog (plus native sync schemas registered: {counts})"
            else:
                renames = select_renames(only)
                before = json.loads(snapshot_path.read_text()) if snapshot_path else None
                failures = verify(cur, renames, before)
                if not only:
                    failures += verify_extras(cur)
                checked = f"{len(renames)} renames"
    finally:
        conn.close()
    for failure in failures:
        print(f"FAIL  {failure}")
    print(f"{checked} checked, {len(failures)} failures")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
