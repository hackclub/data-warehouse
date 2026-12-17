#!/usr/bin/env python3
"""Phase 1 of the warehouse schema reorganization: prepare, rename nothing.

Phase 1 keeps every raw and public_*_analytics schema name, so Metabase and the
apps that read the warehouse see no change. It:

1. ``pre-deploy``: creates the hidden schemas ops (sync machinery) and private
   (credentials), owned by the sync login, and internal (extensions), owned by
   postgres; revokes them from PUBLIC and from the agents' and query tool's
   logins; comments them from warehouse_catalog.json; and moves the
   pg_stat_statements extension into internal.
2. The deploy (not this script). The new code moves quickbooks._qbo_oauth to
   private.quickbooks_oauth and slack._audit_logs_sync_state to
   ops.slack_audit_logs_sync_state the first time each sync runs, and dlt stages
   into ops.dlt_stg__<dataset>__<table>.
3. ``drop-staging``: drops the 20 old <dataset>_staging schemas, each only once
   ops holds that dataset's staging tables (the new dlt code has loaded it) and
   nothing outside the schema depends on it.
4. ``drop-dead``: drops _fivetran_log, public_loops_analytics and review, each
   only if nothing outside it depends on it.
5. ``comment-schemas`` (optional): COMMENT ON SCHEMA for every catalog schema.

Every SQL step is idempotent: it checks before it changes, and running it again
changes nothing. Every write goes through bin/warehouse-admin-psql (postgres on
the host, with a written reason). Without --execute nothing is sent.

    PYTHONPATH=. .venv/bin/python scripts/phase1_schema_prep.py sql pre-deploy
    PYTHONPATH=. .venv/bin/python scripts/phase1_schema_prep.py run pre-deploy \\
        --reason "phase 1 schema prep: hidden schemas" [--execute]

Read-only checks, as the agents' login from --env-file (any file with
WAREHOUSE_COOLIFY_URL; on a worktree, the parent repo's .env):

    ... check before|pre-deploy|deploy|drops --env-file <.env> [--since <ISO time>]
    ... check-catalog --env-file <.env> [--phase before|after]

``check deploy --since <deploy time>`` passes once every dlt dataset has loaded
through ops since the deploy and both sync-state tables have moved; only then
run drop-staging.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterable, Sequence

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from orpheus_engine import warehouse_catalog as wc  # noqa: E402
from orpheus_engine.defs.dlt.lock_safe_postgres import (  # noqa: E402
    OPS_SCHEMA,
    staging_table_identifier,
    staging_table_prefix,
)

SYNC_ROLE = "hc_warehouse_dagster"
SUPERUSER = "postgres"
AGENT_ROLES = ("hc_warehouse_agent", "hc_warehouse_mcp")
HIDDEN_OWNERS = {"ops": SYNC_ROLE, "private": SYNC_ROLE, "internal": SUPERUSER}
# The hidden schemas Phase 1 created (Phase 2 adds ops_metabase_uploads by renaming).
PHASE1_HIDDEN_SCHEMAS = ("internal", "ops", "private")
EXTENSION_TO_INTERNAL = "pg_stat_statements"
LOCK_TIMEOUT = "5s"
ADMIN_PSQL = REPO_ROOT / "bin" / "warehouse-admin-psql"

# What the deploy moves, and where to.
QBO_TOKEN = ("private", "quickbooks_oauth")
QBO_TOKEN_LEGACY = ("quickbooks", "_qbo_oauth")
SLACK_STATE = ("ops", "slack_audit_logs_sync_state")
SLACK_STATE_LEGACY = ("slack", "_audit_logs_sync_state")

DEAD_SCHEMAS = ("_fivetran_log", "public_loops_analytics", "review")


def staging_schemas() -> dict[str, str]:
    """Old staging schema -> its live dlt dataset, from the catalog."""
    return {
        s.name: s.name[: -len("_staging")]
        for s in wc.load_schemas()
        if s.dropped_in_phase1 and s.name.endswith("_staging")
    }


def _ident(name: str) -> str:
    if not name or "\x00" in name:
        raise ValueError(f"bad identifier {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _literal(value: str) -> str:
    if "\x00" in value:
        raise ValueError("bad literal")
    return "'" + value.replace("'", "''") + "'"


def _wrap(lines: Iterable[str]) -> str:
    return "\n".join(["BEGIN;", f"SET LOCAL lock_timeout = {_literal(LOCK_TIMEOUT)};", *lines, "COMMIT;"]) + "\n"


# --- SQL ------------------------------------------------------------------------


def render_pre_deploy_sql() -> str:
    by_name = wc.schemas_by_name()
    lines = [
        "DO $$ BEGIN",
        f"  IF to_regrole({_literal(SYNC_ROLE)}) IS NULL THEN",
        f"    RAISE EXCEPTION 'role {SYNC_ROLE} does not exist';",
        "  END IF;",
        "END $$;",
    ]
    for schema in PHASE1_HIDDEN_SCHEMAS:
        owner = _ident(HIDDEN_OWNERS[schema])
        lines += [
            f"CREATE SCHEMA IF NOT EXISTS {_ident(schema)} AUTHORIZATION {owner};",
            # Also when the schema already existed (a sync may create it first).
            f"ALTER SCHEMA {_ident(schema)} OWNER TO {owner};",
            f"REVOKE ALL ON SCHEMA {_ident(schema)} FROM PUBLIC;",
            f"COMMENT ON SCHEMA {_ident(schema)} IS {_literal(by_name[schema].comment)};",
        ]
    roles = ", ".join(_literal(r) for r in AGENT_ROLES)
    schemas = ", ".join(_literal(s) for s in PHASE1_HIDDEN_SCHEMAS)
    lines += [
        "DO $$ DECLARE r text; s text; BEGIN",
        f"  FOREACH r IN ARRAY ARRAY[{roles}] LOOP",
        "    CONTINUE WHEN to_regrole(r) IS NULL;",
        f"    FOREACH s IN ARRAY ARRAY[{schemas}] LOOP",
        "      EXECUTE format('REVOKE ALL ON SCHEMA %I FROM %I', s, r);",
        "      EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM %I', s, r);",
        "    END LOOP;",
        "  END LOOP;",
        "END $$;",
        "DO $$ BEGIN",
        "  IF EXISTS (",
        "    SELECT FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace",
        f"    WHERE e.extname = {_literal(EXTENSION_TO_INTERNAL)} AND n.nspname <> 'internal'",
        "  ) THEN",
        f"    ALTER EXTENSION {_ident(EXTENSION_TO_INTERNAL)} SET SCHEMA internal;",
        "  END IF;",
        "END $$;",
    ]
    return _wrap(lines)


def _outside_dependents_sql(schema: str) -> str:
    """A query returning one row per object outside `schema` that depends on something in it."""
    s = _literal(schema)
    return (
        "SELECT dn.nspname || '.' || dc.relname FROM pg_depend d "
        "JOIN pg_class c ON d.refclassid = 'pg_class'::regclass AND d.refobjid = c.oid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_rewrite r ON d.classid = 'pg_rewrite'::regclass AND r.oid = d.objid "
        "JOIN pg_class dc ON dc.oid = r.ev_class "
        "JOIN pg_namespace dn ON dn.oid = dc.relnamespace "
        f"WHERE n.nspname = {s} AND dn.nspname <> {s} "
        "UNION "
        "SELECT cn.nspname || '.' || cc.relname FROM pg_constraint k "
        "JOIN pg_class cc ON cc.oid = k.conrelid JOIN pg_namespace cn ON cn.oid = cc.relnamespace "
        "JOIN pg_class fc ON fc.oid = k.confrelid JOIN pg_namespace fn ON fn.oid = fc.relnamespace "
        f"WHERE k.contype = 'f' AND fn.nspname = {s} AND cn.nspname <> {s}"
    )


def _guarded_drop(schema: str, extra_guards: Sequence[str] = ()) -> list[str]:
    lines = [
        "DO $$ DECLARE dependent text; BEGIN",
        f"  IF to_regnamespace({_literal(schema)}) IS NULL THEN",
        f"    RAISE NOTICE '{schema} is already gone';",
        "    RETURN;",
        "  END IF;",
        *extra_guards,
        f"  SELECT string_agg(x, ', ') INTO dependent FROM ({_outside_dependents_sql(schema)}) t(x);",
        "  IF dependent IS NOT NULL THEN",
        f"    RAISE EXCEPTION 'not dropping {schema}: % depend on it', dependent;",
        "  END IF;",
        "END $$;",
        f"DROP SCHEMA IF EXISTS {_ident(schema)} CASCADE;",
    ]
    return lines


def render_drop_staging_sql(only: Sequence[str] | None = None) -> str:
    """One transaction per old staging schema, so one failure leaves the others done."""
    targets = staging_schemas()
    if only:
        unknown = set(only) - set(targets)
        if unknown:
            raise ValueError(f"not Phase 1 staging schemas: {sorted(unknown)}")
        targets = {k: v for k, v in targets.items() if k in only}
    parts = []
    for schema, dataset in sorted(targets.items()):
        prefix = staging_table_prefix(dataset)
        guard = [
            "  IF NOT EXISTS (",
            "    SELECT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace",
            f"    WHERE n.nspname = {_literal(OPS_SCHEMA)} AND starts_with(c.relname, {_literal(prefix)})",
            "  ) THEN",
            f"    RAISE EXCEPTION 'not dropping {schema}: {OPS_SCHEMA} has no {prefix}* tables, "
            "so the new dlt code has not loaded this dataset yet';",
            "  END IF;",
        ]
        parts.append(_wrap(_guarded_drop(schema, guard)))
    return "".join(parts)


def render_drop_dead_sql() -> str:
    return "".join(_wrap(_guarded_drop(schema)) for schema in DEAD_SCHEMAS)


def render_comment_schemas_sql() -> str:
    lines = []
    for schema in wc.load_schemas():
        if schema.dropped_in_phase1 or schema.phase1_name is None:
            continue
        lines += [
            "DO $$ BEGIN",
            f"  IF to_regnamespace({_literal(schema.phase1_name)}) IS NOT NULL THEN",
            f"    COMMENT ON SCHEMA {_ident(schema.phase1_name)} IS {_literal(schema.comment)};",
            "  END IF;",
            "END $$;",
        ]
    return _wrap(lines)


STEPS: dict[str, Callable[[], str]] = {
    "pre-deploy": render_pre_deploy_sql,
    "drop-staging": render_drop_staging_sql,
    "drop-dead": render_drop_dead_sql,
    "comment-schemas": render_comment_schemas_sql,
}


# --- Read-only checks -------------------------------------------------------------


@dataclass
class Report:
    passed: list[str]
    failed: list[str]

    def ok(self, condition: bool, message: str) -> None:
        (self.passed if condition else self.failed).append(message)


def _one(cur, sql: str, params=None):
    cur.execute(sql, params)
    return cur.fetchone()


def _rows(cur, sql: str, params=None):
    cur.execute(sql, params)
    return cur.fetchall()


def _schema_owner(cur, schema: str) -> str | None:
    row = _one(cur, "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = %s", (schema,))
    return row[0] if row else None


def _table_exists(cur, schema: str, table: str) -> bool:
    return _one(
        cur,
        "SELECT EXISTS ("
        "  SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "  WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'p', 'v', 'm', 'f')"
        ")",
        (schema, table),
    )[0]


def _extension_schema(cur, name: str) -> str | None:
    row = _one(
        cur,
        "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace "
        "WHERE e.extname = %s",
        (name,),
    )
    return row[0] if row else None


def _existing(cur, names: Iterable[str]) -> list[str]:
    return [r[0] for r in _rows(cur, "SELECT nspname FROM pg_namespace WHERE nspname = ANY(%s) ORDER BY 1", (list(names),))]


def _outside_dependents(cur, schema: str) -> list[str]:
    return [r[0] for r in _rows(cur, _outside_dependents_sql(schema))]


def check_before(cur) -> Report:
    """Preconditions: what Phase 1 expects to find before it starts."""
    report = Report([], [])
    report.ok(_one(cur, "SELECT to_regrole(%s) IS NOT NULL", (SYNC_ROLE,))[0], f"role {SYNC_ROLE} exists")
    for schema in PHASE1_HIDDEN_SCHEMAS:
        owner = _schema_owner(cur, schema)
        report.ok(owner in (None, HIDDEN_OWNERS[schema]), f"{schema} is absent or owned by {HIDDEN_OWNERS[schema]} (found {owner})")
    ext = _extension_schema(cur, EXTENSION_TO_INTERNAL)
    report.ok(ext in ("public", "internal", None), f"{EXTENSION_TO_INTERNAL} is in {ext}")
    present = _existing(cur, list(staging_schemas()) + list(DEAD_SCHEMAS))
    report.passed.append(f"{len(present)} schemas to drop exist: {', '.join(present)}")
    for schema in present:
        dependents = _outside_dependents(cur, schema)
        report.ok(not dependents, f"nothing outside {schema} depends on it {dependents or ''}".strip())
    return report


def check_pre_deploy(cur) -> Report:
    """After the pre-deploy step."""
    report = Report([], [])
    for schema in PHASE1_HIDDEN_SCHEMAS:
        owner = _schema_owner(cur, schema)
        report.ok(owner == HIDDEN_OWNERS[schema], f"{schema} exists, owned by {HIDDEN_OWNERS[schema]} (found {owner})")
        grants = _rows(
            cur,
            "SELECT a.grantee::regrole::text FROM pg_namespace n, aclexplode(n.nspacl) a "
            "WHERE n.nspname = %s AND a.grantee <> n.nspowner",
            (schema,),
        )
        report.ok(not grants, f"{schema} grants nothing to other logins {[g[0] for g in grants] or ''}".strip())
    ext = _extension_schema(cur, EXTENSION_TO_INTERNAL)
    report.ok(ext == "internal", f"{EXTENSION_TO_INTERNAL} is in internal (found {ext})")
    return report


def check_deploy(cur, since: datetime | None) -> Report:
    """After the deploy: the syncs moved their tables and every dlt dataset loaded through ops."""
    report = Report([], [])
    for (schema, table), (old_schema, old_table), what in (
        (QBO_TOKEN, QBO_TOKEN_LEGACY, "QuickBooks token"),
        (SLACK_STATE, SLACK_STATE_LEGACY, "Slack audit-log sync state"),
    ):
        report.ok(_table_exists(cur, schema, table), f"{what} is in {schema}.{table}")
        report.ok(not _table_exists(cur, old_schema, old_table), f"{what} left {old_schema}.{old_table}")
    if _table_exists(cur, *QBO_TOKEN):
        rls = _one(
            cur,
            "SELECT c.relrowsecurity FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relname = %s",
            QBO_TOKEN,
        )[0]
        report.ok(rls, "private.quickbooks_oauth has row-level security")
        try:
            rows = _one(cur, f"SELECT count(*) FROM {QBO_TOKEN[0]}.{QBO_TOKEN[1]}")[0]
            report.ok(rows == 0, f"the checking login reads {rows} rows of private.quickbooks_oauth (expect 0)")
        except Exception as exc:
            if getattr(exc, "pgcode", None) != "42501":
                raise
            cur.connection.rollback()
            report.ok(True, "the checking login is denied SELECT on private.quickbooks_oauth")
    unprotected = _rows(
        cur,
        "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'private' AND c.relkind IN ('r', 'p') AND NOT c.relrowsecurity",
    )
    report.ok(not unprotected, f"every private table has row-level security {[r[0] for r in unprotected] or ''}".strip())
    for old_schema, dataset in sorted(staging_schemas().items()):
        version_table = staging_table_identifier(dataset, "_dlt_version")
        report.ok(_table_exists(cur, OPS_SCHEMA, version_table), f"{dataset} staged through ops ({OPS_SCHEMA}.{version_table})")
        if since is not None and _table_exists(cur, dataset, "_dlt_loads"):
            last = _one(cur, f"SELECT max(inserted_at) FROM {_ident(dataset)}._dlt_loads WHERE status = 0")[0]
            report.ok(last is not None and last >= since, f"{dataset} completed a load since {since.isoformat()} (last {last})")
    return report


def check_drops(cur) -> Report:
    report = Report([], [])
    left = _existing(cur, list(staging_schemas()) + list(DEAD_SCHEMAS))
    report.ok(not left, f"every Phase 1 drop is done {left or ''}".strip())
    return report


def check_catalog(cur, phase: str = "after") -> Report:
    """Live schemas against warehouse_catalog.json."""
    report = Report([], [])
    live = {
        r[0]
        for r in _rows(
            cur,
            "SELECT nspname FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'",
        )
    }
    # Phase 1 names (the catalog is keyed by Phase 2 names since the Phase 2
    # cutover; scripts/schema_reorg_cutover.py check-catalog checks after it).
    schemas = [s for s in wc.load_schemas() if s.phase1_name is not None]
    if phase == "before":
        expected = {s.phase1_name for s in schemas if s.status != "new_phase1"}
    else:
        expected = {s.phase1_name for s in schemas if s.status != "drop_phase1"}
    undeclared = sorted(live - {s.phase1_name for s in schemas})
    missing = sorted(expected - live)
    report.ok(not undeclared, f"every live schema is in warehouse_catalog.json {undeclared or ''}".strip())
    report.ok(not missing, f"every catalog schema exists ({phase} Phase 1) {missing or ''}".strip())
    return report


CHECKS = {
    "before": lambda cur, since: check_before(cur),
    "pre-deploy": lambda cur, since: check_pre_deploy(cur),
    "deploy": check_deploy,
    "drops": lambda cur, since: check_drops(cur),
}


def _connect_readonly(env_file: Path):
    import psycopg2

    from scripts.provision_warehouse_reader import _parse_env_text

    url = _parse_env_text(env_file.read_text(encoding="utf-8")).get("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise SystemExit(f"WAREHOUSE_COOLIFY_URL is not in {env_file}")
    conn = psycopg2.connect(url, application_name="phase1-schema-prep-check", connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET default_transaction_read_only = on")
        cur.execute("SET statement_timeout = '120s'")
    return conn


def _print_report(report: Report) -> int:
    for line in report.passed:
        print(f"PASS  {line}")
    for line in report.failed:
        print(f"FAIL  {line}")
    print(f"{len(report.passed)} passed, {len(report.failed)} failed")
    return 1 if report.failed else 0


def admin_psql_command(reason: str, sql: str) -> list[str]:
    return [sys.executable, str(ADMIN_PSQL), "--reason", reason, "-c", sql]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p_sql = sub.add_parser("sql", help="print a step's SQL (dry run)")
    p_sql.add_argument("step", choices=sorted(STEPS))
    p_run = sub.add_parser("run", help="send a step's SQL through bin/warehouse-admin-psql")
    p_run.add_argument("step", choices=sorted(STEPS))
    p_run.add_argument("--reason", required=True)
    p_run.add_argument("--execute", action="store_true", help="really send it (default: dry run)")
    p_run.add_argument("--only", nargs="+", help="drop-staging: only these schemas")
    p_check = sub.add_parser("check", help="read-only checks as the agents' login")
    p_check.add_argument("stage", choices=sorted(CHECKS))
    p_check.add_argument("--env-file", type=Path, required=True)
    p_check.add_argument("--since", type=datetime.fromisoformat, help="deploy time (ISO 8601 with offset)")
    p_cat = sub.add_parser("check-catalog", help="live schemas against warehouse_catalog.json")
    p_cat.add_argument("--env-file", type=Path, required=True)
    p_cat.add_argument("--phase", choices=("before", "after"), default="after")
    args = parser.parse_args(argv)

    if args.command == "sql":
        sys.stdout.write(STEPS[args.step]())
        return 0
    if args.command == "run":
        sql = render_drop_staging_sql(args.only) if args.step == "drop-staging" else STEPS[args.step]()
        command = admin_psql_command(args.reason, sql)
        if not args.execute:
            sys.stdout.write(sql)
            print(f"-- dry run: would send the SQL above with {ADMIN_PSQL.name} --reason {args.reason!r}")
            return 0
        return subprocess.run(command).returncode
    conn = _connect_readonly(args.env_file)
    try:
        with conn.cursor() as cur:
            if args.command == "check":
                return _print_report(CHECKS[args.stage](cur, args.since))
            return _print_report(check_catalog(cur, args.phase))
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
