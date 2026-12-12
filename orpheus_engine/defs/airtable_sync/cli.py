"""Command line for the Airtable sync: catalog, approvals, permissions and status.

    python scripts/airtable_sync.py init-schema
    python scripts/airtable_sync.py sync-catalog [--base-id app…] [--full] [--no-enterprise]
    python scripts/airtable_sync.py sync-permissions [--workspace-id wsp…] [--allow-empty]
    python scripts/airtable_sync.py audit-permissions [--workspace-id wsp…] [--dry-run] [--rate R] [--max-workers N]
    python scripts/airtable_sync.py run-hot [--base-id app…] [--max-workers N] [--include-dlt-managed] [--no-dual-write-raw-all-bases]
    python scripts/airtable_sync.py run-warm-cold [--base-id app…] [--max-workers N] [--include-dlt-managed] [--no-dual-write-raw-all-bases]
    python scripts/airtable_sync.py reconcile [--base-id app…] [--max-workers N] [--include-dlt-managed] [--no-dual-write-raw-all-bases]
    python scripts/airtable_sync.py run-once --base-id app… [--full | --reconcile] [--max-workers N] [--include-dlt-managed] [--no-dual-write-raw-all-bases]
    python scripts/airtable_sync.py pending-reviews [--base-id app…] [--json]
    python scripts/airtable_sync.py apply-approval (--file spec.json | --stdin)
    python scripts/airtable_sync.py status [--base-id app…]

Tokens come from the environment only (``AIRTABLE_SYNC_PAT`` or
``AIRTABLE_PERSONAL_ACCESS_TOKEN`` / ``AIRTABLE_ENTERPRISE_PAT``, plus
``AIRTABLE_ENTERPRISE_ACCOUNT_ID``); the warehouse DSN from
``AIRTABLE_SYNC_WAREHOUSE_URL`` or ``WAREHOUSE_COOLIFY_URL``.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

from .approvals import (
    AirtableApprovalError,
    apply_airtable_approval_spec,
    ensure_approvals_schema,
    list_pending_airtable_reviews,
    load_table_statuses,
)
from .client import AirtableApiError, AirtableClient
from .config import AirtableSyncSettings, resolve_warehouse_url, warehouse_session_options
from .engine import (
    ensure_sync_state_schema,
    run_hot_sync,
    run_reconcile,
    run_sync_cycle,
    run_warm_cold_sync,
)
from .redaction import redact_secrets
from .schema_history import CATALOG_SYNC_RUNS_TABLE, ensure_catalog_schema, sync_airtable_catalog

SCHEMA_TABLES = (
    "ops.permission_grants",
    "ops.permission_grant_events",
    "ops.permission_grant_history",
    "ops.permission_sync_runs",
    "ops.permission_group_members",
    "ops.permission_effective_grants",
    "ops.airtable_catalog_bases",
    "ops.airtable_catalog_tables",
    "ops.airtable_catalog_fields",
    "ops.airtable_catalog_events",
    "ops.airtable_catalog_history",
    "ops.airtable_catalog_sync_runs",
    "ops.airtable_sync_approvals",
    "ops.airtable_sync_table_status",
    "ops.airtable_sync_state",
    "ops.airtable_sync_record_presence",
)


def _connect(args: argparse.Namespace) -> Any:
    import psycopg2

    return psycopg2.connect(resolve_warehouse_url(args.warehouse_url), options=warehouse_session_options())


def _print(obj: Any) -> None:
    print(json.dumps(obj, indent=2, default=str, sort_keys=True))


def _cmd_init_schema(args: argparse.Namespace) -> int:
    from orpheus_engine.permission_grants import ensure_permission_schema

    conn = _connect(args)
    try:
        ensure_permission_schema(conn)
        ensure_catalog_schema(conn)
        ensure_approvals_schema(conn)
        ensure_sync_state_schema(conn)
    finally:
        conn.close()
    _print({"status": "ok", "tables": list(SCHEMA_TABLES)})
    return 0


def _cmd_sync_catalog(args: argparse.Namespace) -> int:
    settings = AirtableSyncSettings.from_env()
    conn = _connect(args)
    enterprise_client = None
    try:
        # Same per-job slice of the token's rate budget as the Dagster job.
        catalog_settings = settings.for_role("catalog")
        with AirtableClient(settings.require_pat(), catalog_settings) as client:
            if not args.no_enterprise and settings.enterprise_pat and settings.enterprise_account_id:
                enterprise_client = AirtableClient(settings.enterprise_pat, catalog_settings)
            report = sync_airtable_catalog(
                client,
                conn,
                enterprise_client=enterprise_client,
                enterprise_account_id=settings.enterprise_account_id or None,
                base_ids=args.base_id or None,
                full=args.full,
                sweep_interval=timedelta(seconds=settings.catalog_full_sweep_interval_s),
                secrets=settings.secrets,
            )
    finally:
        if enterprise_client is not None:
            enterprise_client.close()
        conn.close()
    _print(report.as_dict())
    return 0 if report.status == "ok" else 1


def _cmd_sync_permissions(args: argparse.Namespace) -> int:
    from .permissions import sync_airtable_permissions

    settings = AirtableSyncSettings.from_env()
    token, account_id = settings.require_enterprise()
    conn = _connect(args)
    try:
        with AirtableClient.for_permissions(token, settings) as client:
            report = sync_airtable_permissions(
                client,
                conn,
                account_id,
                workspace_ids=args.workspace_id or None,
                allow_empty=args.allow_empty,
                secrets=settings.secrets,
                max_workers=settings.permissions_max_workers,
            )
    finally:
        conn.close()
    _print(report.as_dict())
    return 0 if report.status in {"ok", "skipped_locked"} else 1


def _cmd_audit_permissions(args: argparse.Namespace) -> int:
    """Read-only comparison of ops.permission_* with live Airtable access.

    ``--dry-run`` writes nothing at all (no audit rows) and opens the warehouse session
    read-only. The printed report holds counts and redacted examples only, no emails.
    """
    from .permission_audit import ReadOnlyAirtableClient, run_permission_audit

    settings = AirtableSyncSettings.from_env()
    if args.rate:
        settings = settings.with_overrides(permissions_global_rate_per_s=float(args.rate))
    token, account_id = settings.require_enterprise()
    import psycopg2

    options = warehouse_session_options()
    if args.dry_run:
        options = f"{options} -c default_transaction_read_only=on".strip()
    conn = psycopg2.connect(resolve_warehouse_url(args.warehouse_url), options=options)
    try:
        with ReadOnlyAirtableClient.for_permissions(token, settings) as client:
            report = run_permission_audit(
                client,
                conn,
                account_id,
                workspace_ids=args.workspace_id or None,
                dry_run=args.dry_run,
                take_lock=not args.dry_run,
                secrets=settings.secrets,
                max_workers=args.max_workers or settings.permissions_max_workers,
            )
            report.live_stats["airtable_requests"] = client.stats.get("requests", 0)
    finally:
        conn.close()
    _print(report.as_dict())
    return 0 if report.status in {"ok", "skipped_locked"} else 1


def _cmd_run_hot(args: argparse.Namespace) -> int:
    settings = AirtableSyncSettings.from_env(max_workers=args.max_workers)
    conn = _connect(args)
    try:
        with AirtableClient(settings.require_pat(), settings.for_role("hot")) as client:
            report = run_hot_sync(
                client,
                conn,
                base_ids=args.base_id or None,
                include_dlt_managed=args.include_dlt_managed,
                dual_write_raw_all_bases=not args.no_dual_write_raw_all_bases,
                secrets=settings.secrets,
                max_workers=settings.max_workers,
                conn_factory=lambda: _connect(args),
                lock_wait_s=settings.table_lock_wait_s,
            )
    finally:
        conn.close()
    _print(report.as_dict())
    return 0 if report.status == "ok" else 1


def _cmd_run_warm_cold(args: argparse.Namespace) -> int:
    settings = AirtableSyncSettings.from_env(max_workers=args.max_workers)
    conn = _connect(args)
    try:
        with AirtableClient(settings.require_pat(), settings.for_role("warm_cold")) as client:
            report = run_warm_cold_sync(
                client,
                conn,
                base_ids=args.base_id or None,
                include_dlt_managed=args.include_dlt_managed,
                dual_write_raw_all_bases=not args.no_dual_write_raw_all_bases,
                secrets=settings.secrets,
                max_workers=settings.max_workers,
                conn_factory=lambda: _connect(args),
                lock_wait_s=settings.table_lock_wait_s,
                hot_stale_after_s=settings.hot_stale_after_s,
            )
    finally:
        conn.close()
    _print(report.as_dict())
    return 0 if report.status == "ok" else 1


def _cmd_reconcile(args: argparse.Namespace) -> int:
    settings = AirtableSyncSettings.from_env(reconcile_max_workers=args.max_workers)
    conn = _connect(args)
    try:
        with AirtableClient.for_reconcile(settings.require_pat(), settings.for_role("reconcile")) as client:
            report = run_reconcile(
                client,
                conn,
                base_ids=args.base_id or None,
                include_dlt_managed=args.include_dlt_managed,
                dual_write_raw_all_bases=not args.no_dual_write_raw_all_bases,
                confirm_deletes_via_api=not args.no_confirm_deletes,
                secrets=settings.secrets,
                max_workers=settings.reconcile_max_workers,
                reconcile_interval_s=settings.reconcile_interval_s,
                conn_factory=lambda: _connect(args),
                lock_wait_s=settings.table_lock_wait_s,
                reconcile_chunk_pages=settings.reconcile_chunk_pages,
            )
    finally:
        conn.close()
    _print(report.as_dict())
    return 0 if report.status == "ok" else 1


def _cmd_run_once(args: argparse.Namespace) -> int:
    settings = AirtableSyncSettings.from_env(max_workers=args.max_workers)
    mode = "reconcile" if args.reconcile else ("full" if args.full else "incremental")
    conn = _connect(args)
    try:
        client_factory = AirtableClient.for_reconcile if mode == "reconcile" else AirtableClient
        role = "reconcile" if mode == "reconcile" else "warm_cold"
        with client_factory(settings.require_pat(), settings.for_role(role)) as client:
            report = run_sync_cycle(
                client,
                conn,
                mode=mode,
                base_ids=args.base_id or None,
                include_dlt_managed=args.include_dlt_managed,
                dual_write_raw_all_bases=not args.no_dual_write_raw_all_bases,
                secrets=settings.secrets,
                max_workers=settings.max_workers,
                conn_factory=lambda: _connect(args),
            )
    finally:
        conn.close()
    _print(report.as_dict())
    return 0 if report.status == "ok" else 1


def _cmd_pending_reviews(args: argparse.Namespace) -> int:
    conn = _connect(args)
    try:
        reviews = list_pending_airtable_reviews(conn, base_ids=args.base_id or None)
    finally:
        conn.close()
    if args.json:
        _print(reviews)
        return 0
    if not reviews:
        print("No Airtable tables pending review, drift-paused, or with new fields.")
        return 0
    for item in reviews:
        print(
            f"{item['base_id']}/{item['table_id']} ({item.get('base_name')} / {item.get('table_name')}): "
            f"{item['sync_status']} new_fields={item['pending_new_fields_count']} "
            f"fp={item['live_schema_fingerprint']}"
        )
        if item.get("status_reason"):
            print(f"  reason: {item['status_reason']}")
        print("  fields: " + ", ".join(f"{f['field_id']}:{f['field_type']}" for f in item["fields"]))
    return 0


def _cmd_apply_approval(args: argparse.Namespace) -> int:
    try:
        raw = sys.stdin.read() if args.stdin else Path(args.file).read_text(encoding="utf-8")
        spec = json.loads(raw)
    except Exception as exc:
        print(json.dumps({"error": f"Failed reading approval spec JSON: {type(exc).__name__}"}), file=sys.stderr)
        return 1
    conn = _connect(args)
    try:
        result = apply_airtable_approval_spec(conn, spec)
    except AirtableApprovalError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1
    finally:
        conn.close()
    _print(result)
    return 0


def airtable_status_payload(conn: Any, base_ids: list[str] | None = None) -> dict[str, Any]:
    """Per-table sync status counts, the tables, and the last catalog and permission runs."""
    tables = load_table_statuses(conn, base_ids=base_ids or None)
    counts: dict[str, int] = {}
    for t in tables:
        counts[t["sync_status"]] = counts.get(t["sync_status"], 0) + 1
    runs: dict[str, Any] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (CATALOG_SYNC_RUNS_TABLE,))
        if cur.fetchone()[0]:
            cur.execute(
                f"SELECT sync_run_id, status, mode, started_at, finished_at, bases_introspected, events_written "
                f"FROM {CATALOG_SYNC_RUNS_TABLE} ORDER BY started_at DESC LIMIT 1"
            )
            row = cur.fetchone()
            if row:
                runs["last_catalog_run"] = dict(zip(
                    ("sync_run_id", "status", "mode", "started_at", "finished_at", "bases_introspected",
                     "events_written"), row))
        cur.execute("SELECT to_regclass('ops.permission_sync_runs') IS NOT NULL")
        if cur.fetchone()[0]:
            cur.execute(
                "SELECT sync_run_id, status, started_at, finished_at, active_grants, grants_added, "
                "grants_revoked, grants_changed FROM ops.permission_sync_runs "
                "WHERE source_system = 'airtable' ORDER BY started_at DESC LIMIT 1"
            )
            row = cur.fetchone()
            if row:
                runs["last_permission_run"] = dict(zip(
                    ("sync_run_id", "status", "started_at", "finished_at", "active_grants", "grants_added",
                     "grants_revoked", "grants_changed"), row))
    conn.commit()
    return {"status_counts": counts, **runs, "tables": tables}


def _cmd_status(args: argparse.Namespace) -> int:
    conn = _connect(args)
    try:
        payload = airtable_status_payload(conn, args.base_id or None)
    finally:
        conn.close()
    _print(payload)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="airtable_sync", description="Polling-based near-realtime Airtable sync")
    parser.add_argument("--warehouse-url", default=None, help="Warehouse DSN (default: env)")
    parser.add_argument("--verbose", action="store_true", help="Enable INFO logging")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-schema", help="Create or migrate the ops.airtable_* and ops.permission_* tables")

    cat = sub.add_parser("sync-catalog", help="Metadata-only catalog sync with SCD2 field history")
    cat.add_argument("--base-id", action="append", help="Limit to specific base id(s)")
    cat.add_argument("--full", action="store_true", help="Introspect every base, not only changed ones")
    cat.add_argument("--no-enterprise", action="store_true", help="Skip Enterprise workspace base discovery")

    perms = sub.add_parser("sync-permissions", help="Sync Airtable Enterprise access into ops.permission_*")
    perms.add_argument("--workspace-id", action="append", help="Limit the sync (and revocations) to workspace id(s)")
    perms.add_argument("--allow-empty", action="store_true", help="Allow an empty snapshot to revoke every grant")

    audit = sub.add_parser(
        "audit-permissions",
        help="Read-only: compare ops.permission_* with live Airtable access (never changes access)",
    )
    audit.add_argument("--workspace-id", action="append", help="Limit the comparison to workspace id(s)")
    audit.add_argument("--dry-run", action="store_true",
                       help="Write nothing (no audit rows); read-only warehouse session; no lock")
    audit.add_argument("--rate", type=float, default=None,
                       help="Airtable requests per second (default: the permissions slice)")
    audit.add_argument("--max-workers", type=int, default=None, help="Bases read concurrently")

    def _add_sync_flags(p: argparse.ArgumentParser, *, require_base_id: bool = False) -> None:
        p.add_argument(
            "--base-id",
            action="append",
            required=require_base_id,
            help="Limit to specific base id(s)",
        )
        p.add_argument(
            "--include-dlt-managed",
            action="store_true",
            help="Also write per-base typed schemas that collide with dlt-managed warehouse_catalog.json entries",
        )
        p.add_argument(
            "--no-dual-write-raw-all-bases",
            action="store_true",
            help="Skip writing records to base_airtable_raw_all_bases.{bases, records}",
        )
        p.add_argument(
            "--max-workers",
            type=int,
            default=None,
            help=(
                "Max bases to sync concurrently (1-32; default: AIRTABLE_SYNC_MAX_WORKERS or 8, "
                "reconcile: AIRTABLE_SYNC_RECONCILE_MAX_WORKERS or 16)"
            ),
        )

    hot = sub.add_parser("run-hot", help="Run incremental sync over hot Airtable bases (automatic tiers plus any pinned)")
    _add_sync_flags(hot)

    warm_cold = sub.add_parser("run-warm-cold", help="Run incremental sync over non-hot Airtable bases")
    _add_sync_flags(warm_cold)

    rec = sub.add_parser("reconcile", help="Run full reconciliation sweep with safe hard-delete detection")
    _add_sync_flags(rec)
    rec.add_argument("--no-confirm-deletes", action="store_true", help="Do not call single-record GET for 404 confirmation")

    once = sub.add_parser("run-once", help="Run one sync cycle for specific base id(s)")
    _add_sync_flags(once, require_base_id=True)
    once_mode = once.add_mutually_exclusive_group()
    once_mode.add_argument("--full", action="store_true", help="Ignore stored cursor and do a full fetch")
    once_mode.add_argument("--reconcile", action="store_true", help="Full fetch with hard-delete reconciliation")

    pending = sub.add_parser("pending-reviews", help="Tables awaiting review, drift-paused or with new fields")
    pending.add_argument("--base-id", action="append", help="Limit to specific base id(s)")
    pending.add_argument("--json", action="store_true", help="Output structured JSON")

    apply_app = sub.add_parser("apply-approval", help="Apply an immutable versioned approval spec")
    src = apply_app.add_mutually_exclusive_group(required=True)
    src.add_argument("--file", default=None, help="Path to approval JSON spec file")
    src.add_argument("--stdin", action="store_true", help="Read approval JSON spec from stdin")

    status = sub.add_parser("status", help="Per-table sync status and the last runs")
    status.add_argument("--base-id", action="append", help="Limit to specific base id(s)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    dispatch = {
        "init-schema": _cmd_init_schema,
        "sync-catalog": _cmd_sync_catalog,
        "sync-permissions": _cmd_sync_permissions,
        "audit-permissions": _cmd_audit_permissions,
        "run-hot": _cmd_run_hot,
        "run-warm-cold": _cmd_run_warm_cold,
        "reconcile": _cmd_reconcile,
        "run-once": _cmd_run_once,
        "pending-reviews": _cmd_pending_reviews,
        "apply-approval": _cmd_apply_approval,
        "status": _cmd_status,
    }
    try:
        return dispatch[args.command](args)
    except (AirtableApiError, ValueError, RuntimeError) as exc:
        settings_secrets: tuple[str, ...] = ()
        try:
            settings_secrets = AirtableSyncSettings.from_env().secrets
        except Exception:
            pass
        print(json.dumps({"error": redact_secrets(f"{type(exc).__name__}: {exc}", settings_secrets, max_chars=500)}),
              file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
