"""Dagster definitions for the polling-based near-realtime Airtable sync.

Six assets, six jobs, five schedules and one sensor. Everything runs natively
inside the Dagster app — no standalone daemon container.

Metadata (every 15 minutes, ``airtable_metadata_sync_job``):

- ``airtable_catalog_sync``: metadata-only catalog snapshot and SCD2 field history
  into ``ops.airtable_catalog_*`` + ``ops.airtable_sync_table_status``.

Permissions (hourly at :35, ``airtable_permissions_sync_job``):

- ``airtable_permissions_sync``: Airtable Enterprise workspace/base/group/interface
  access into ``ops.permission_*``. It walks every workspace and base through the
  Enterprise API (two reads per base, ``permissions_max_workers`` bases at a time,
  capped at ``permissions_global_rate_per_s``; about 8 minutes). It used to share
  the 15-minute metadata job, which made that job overrun its cadence and skip
  ticks; it now has its own job, a longer runtime limit and an hourly schedule.

Permission audit (every 6 hours at :05, ``airtable_permissions_audit_job``):

- ``airtable_permissions_audit``: read-only comparison of ``ops.permission_*`` with
  live Airtable access (grants, group memberships and effective access; direct,
  inherited, group, external and revoked) into ``ops.airtable_permission_audit_*``
  (``permission_audit.py``). Its asset check fails on discrepancies that a
  successful sync has since had a chance to fix, or that have lasted 5 hours even
  with no successful sync (so a failing sync cannot keep it green). It holds the sync's
  ``permission_sync:airtable`` lock, so it never overlaps the sync or exceeds the
  permissions slice of the token's rate budget, and never changes anyone's access.

Data (Option C single-fetch dual-writer into ``base_airtable_<slug>.*`` and
``base_airtable_raw_all_bases.{bases, records}``):

- ``airtable_hot_sync``: incremental poll of hot bases (``ops.airtable_sync_state.tier =
  'hot'``, plus any pinned in the optional ``AIRTABLE_SYNC_HOT_BASE_IDS``), started by
  ``airtable_hot_sync_sensor`` every 2-3 minutes.
- ``airtable_warm_cold_sync``: every 5 minutes (skip-if-running), first sets every
  base's tier from its observed record changes (``tiering.py``: active bases become
  hot, idle ones go back to warm, then cold), then polls every non-hot base, warm
  before cold, stalest first, so each base is synced about every 10 minutes.
- ``airtable_daily_reconcile``: full sweep of every table about once a day, with
  safe 2-sweep / 404 hard-delete detection and a >5% (and >10 rows) circuit
  breaker. It runs every 2 hours (skip-if-running) and sweeps only tables not
  reconciled in the last 18 hours, 13 bases at a time, most overdue then largest
  first. It stops starting bases after 3 h (in-flight tables roll back at 3.5 h)
  so it always ends inside the job's 4 h max_runtime; the next run takes up what
  it deferred. A run fails when any table has had no completed reconcile (deletion
  check) for 28 hours, so incomplete coverage is never reported as success.

Missing configuration: when ``AIRTABLE_SYNC_PAT`` (or legacy PAT) / warehouse URL
is unset, assets log a warning and return a materialization with ``skipped=True``
instead of failing.

Every job that calls Airtable is a separate process with its own rate limiter, so
each takes a fixed slice of the token's 50 req/s (``AirtableSyncSettings.for_role``):
hot 5, warm/cold 16, reconcile 13, catalog 6, permissions 6 = 46 req/s when all
overlap.

The hot sensor and all schedules except ``airtable_permissions_schedule`` and
``airtable_permissions_audit_schedule`` (read-only) deploy STOPPED. The permissions schedule deploys RUNNING because it takes over work the
metadata schedule used to do; deploying it STOPPED would silently stop permission
syncs wherever the metadata schedule was on. The hot sensor needs no configuration
once on: tiering is automatic, and it does nothing until a base is hot. All six assets are listed in
``EXCLUDED_FROM_MAIN_JOB`` so the 6-hourly all-assets job never overlaps them.
"""

import hashlib
import os
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

import dagster as dg
import psycopg2

from orpheus_engine.schedules import (
    IN_FLIGHT_STATUSES,
    NO_AUTO_RETRY_TAGS,
    _make_skip_if_running_schedule,
)

from .approvals import (
    STATUS_DRIFT_PAUSED,
    STATUS_ERROR,
    STATUS_EXCLUDED,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_SYNCING,
    TABLE_STATUS_TABLE,
)
from .client import AirtableClient
from .config import (
    ENTERPRISE_ACCOUNT_VAR,
    ENTERPRISE_PAT_VAR,
    PAT_VAR,
    SYNC_PAT_VAR,
    AirtableSyncSettings,
    parse_hot_base_ids,
    resolve_warehouse_url,
    warehouse_session_options,
)
from .engine import (
    SYNC_STATE_TABLE,
    SweepBudget,
    run_hot_sync,
    run_reconcile,
    run_warm_cold_sync,
)
from .permission_audit import AUDIT_FINDINGS_TABLE, ReadOnlyAirtableClient, run_permission_audit
from .permissions import sync_airtable_permissions
from .redaction import redact_secrets
from .schema_history import sync_airtable_catalog
from .tiering import TieringPolicy, apply_auto_tiering

GROUP_NAME = "airtable_sync"

AIRTABLE_CATALOG_SYNC_KEY = dg.AssetKey("airtable_catalog_sync")
AIRTABLE_PERMISSIONS_SYNC_KEY = dg.AssetKey("airtable_permissions_sync")
AIRTABLE_HOT_SYNC_KEY = dg.AssetKey("airtable_hot_sync")
AIRTABLE_WARM_COLD_SYNC_KEY = dg.AssetKey("airtable_warm_cold_sync")
AIRTABLE_DAILY_RECONCILE_KEY = dg.AssetKey("airtable_daily_reconcile")
AIRTABLE_PERMISSIONS_AUDIT_KEY = dg.AssetKey("airtable_permissions_audit")
AIRTABLE_PERMISSIONS_AUDIT_CHECK = "no_persistent_permission_discrepancies"

# The permissions sync is deliberately NOT a metadata asset: it is much slower than
# the catalog snapshot and runs on its own hourly job (airtable_permissions_sync_job).
AIRTABLE_METADATA_ASSET_KEYS: tuple[dg.AssetKey, ...] = (AIRTABLE_CATALOG_SYNC_KEY,)
AIRTABLE_ASSET_KEYS: tuple[dg.AssetKey, ...] = (
    *AIRTABLE_METADATA_ASSET_KEYS,
    AIRTABLE_PERMISSIONS_SYNC_KEY,
    AIRTABLE_HOT_SYNC_KEY,
    AIRTABLE_WARM_COLD_SYNC_KEY,
    AIRTABLE_DAILY_RECONCILE_KEY,
    AIRTABLE_PERMISSIONS_AUDIT_KEY,
)

HOT_SYNC_LOCK_NAME = "airtable_hot_sync"
WARM_COLD_SYNC_LOCK_NAME = "airtable_warm_cold_sync"
DAILY_RECONCILE_LOCK_NAME = "airtable_daily_reconcile"

# Backoff after a failed hot sync run so persistent errors do not trigger
# failing runs on every 2-minute sensor tick.
FAILURE_BACKOFF_SECONDS = 600

_TABLE_STATUSES = (
    STATUS_SYNCING,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_DRIFT_PAUSED,
    STATUS_EXCLUDED,
    STATUS_ERROR,
)


# ---------------------------------------------------------------------------
# Environment, locks & helpers
# ---------------------------------------------------------------------------


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def _warehouse_url_or_none() -> str | None:
    try:
        return resolve_warehouse_url()
    except ValueError:
        return None


def _missing_config(*, pat: bool = False, enterprise: bool = False) -> str | None:
    """Return why an Airtable sync asset cannot run, or None when configured."""
    missing: list[str] = []
    if _warehouse_url_or_none() is None:
        missing.append("WAREHOUSE_COOLIFY_URL (or AIRTABLE_SYNC_WAREHOUSE_URL)")
    sync_pat = _env(SYNC_PAT_VAR)
    if pat and not (sync_pat or _env(PAT_VAR)):
        missing.append(f"{SYNC_PAT_VAR} (or {PAT_VAR})")
    if enterprise:
        if not (sync_pat or _env(ENTERPRISE_PAT_VAR)):
            missing.append(f"{SYNC_PAT_VAR} (or {ENTERPRISE_PAT_VAR})")
        if not _env(ENTERPRISE_ACCOUNT_VAR):
            missing.append(ENTERPRISE_ACCOUNT_VAR)
    if not missing:
        return None
    return f"{' and '.join(missing)} {'is' if len(missing) == 1 else 'are'} not set"


def _skipped(context: dg.AssetExecutionContext, reason: str) -> dg.MaterializeResult:
    context.log.warning(f"Skipping {context.asset_key.to_user_string()}: {reason}")
    return dg.MaterializeResult(metadata={"skipped": True, "reason": reason})


def _connect_warehouse(url: str) -> Any:
    return psycopg2.connect(
        url,
        connect_timeout=10,
        options=warehouse_session_options(),
    )


def _advisory_lock_key(lock_name: str) -> int:
    digest = hashlib.sha256(f"airtable_sync_cycle:{lock_name}".encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


@contextmanager
def _try_warehouse_lock(url: str, lock_name: str) -> Iterator[bool]:
    """Hold a session-level warehouse advisory lock; yield False if another session has it."""
    conn = psycopg2.connect(
        url,
        connect_timeout=10,
        application_name=f"orpheus sync lock {lock_name}"[:63],
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=3,
    )
    key = _advisory_lock_key(lock_name)
    acquired = False
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
            acquired = bool(cur.fetchone()[0])
        yield acquired
    finally:
        if acquired:
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_advisory_unlock(%s)", (key,))
            except psycopg2.Error:
                pass
        conn.close()


def _table_status_counts(conn: Any) -> dict[str, int]:
    counts = {status: 0 for status in _TABLE_STATUSES}
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
        if not cur.fetchone()[0]:
            return counts
        cur.execute(f"SELECT sync_status, COUNT(*) FROM {TABLE_STATUS_TABLE} GROUP BY sync_status")
        for status, count in cur.fetchall():
            counts[str(status)] = int(count)
    return counts


PROGRESS_LOG_EVERY_BASES = 100


def _progress_logger(context: dg.AssetExecutionContext, label: str) -> Any:
    """``progress_fn`` for a sync cycle: one Dagster log line per 100 bases and at the end."""
    started = time.monotonic()

    def _log(_result: Any, done: int, total: int) -> None:
        if done % PROGRESS_LOG_EVERY_BASES and done != total:
            return
        elapsed_min = (time.monotonic() - started) / 60
        context.log.info(f"{label}: {done}/{total} bases done after {elapsed_min:.1f} min")

    return _log


def _cycle_metadata(report: Any) -> dict[str, Any]:
    return {
        "mode": report.mode,
        "status": report.status,
        "bases_scanned": report.bases_scanned,
        "bases_synced": report.bases_synced,
        "bases_skipped_dlt_managed": report.bases_skipped_dlt_managed,
        "tables_synced": report.tables_synced,
        "tables_excluded": report.tables_excluded,
        "tables_errored": report.tables_errored,
        "tables_skipped_locked": report.tables_skipped_locked,
        "bases_deferred": report.bases_deferred,
        "tables_deferred": report.tables_deferred,
        "bases_not_due": report.bases_not_due,
        "tables_fresh": report.tables_fresh,
        "rows_fetched": report.rows_fetched,
        "rows_written_typed": report.rows_written_typed,
        "rows_written_raw": report.rows_written_raw,
        "rows_deleted": report.rows_deleted,
        "circuit_breakers_tripped": report.circuit_breakers_tripped,
        "duration_ms": report.duration_ms,
    }


# ---------------------------------------------------------------------------
# Assets
# ---------------------------------------------------------------------------


@dg.asset(
    key=AIRTABLE_CATALOG_SYNC_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Metadata-only Airtable catalog sync and SCD2 field history into "
        "ops.airtable_catalog_*; refreshes ops.airtable_sync_table_status."
    ),
)
def airtable_catalog_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(pat=True)
    if reason:
        return _skipped(context, reason)
    settings = AirtableSyncSettings.from_env()
    conn = _connect_warehouse(settings.require_warehouse_url())
    enterprise_client = None
    try:
        catalog_settings = settings.for_role("catalog")
        with AirtableClient(settings.require_pat(), catalog_settings) as client:
            if settings.enterprise_pat and settings.enterprise_account_id:
                enterprise_client = AirtableClient(settings.enterprise_pat, catalog_settings)
            report = sync_airtable_catalog(
                client,
                conn,
                enterprise_client=enterprise_client,
                enterprise_account_id=settings.enterprise_account_id or None,
                sweep_interval=timedelta(seconds=settings.catalog_full_sweep_interval_s),
                secrets=settings.secrets,
                introspect_budget_s=AIRTABLE_CATALOG_INTROSPECT_BUDGET_S,
            )
        try:
            statuses = _table_status_counts(conn)
        except Exception:
            if report.status == "ok":
                raise
            statuses = {status: 0 for status in _TABLE_STATUSES}
    finally:
        if enterprise_client is not None:
            enterprise_client.close()
        conn.close()

    metadata: dict[str, Any] = {
        "sync_run_id": report.sync_run_id,
        "status": report.status,
        "bases_listed": report.bases_listed,
        "bases_introspected": report.bases_introspected,
        "tables_scanned": report.tables_scanned,
        "fields_scanned": report.fields_scanned,
        "events_written": report.events_written,
        "pat_access_missing": report.pat_access_missing,
        "component_library_bases": report.component_library_bases,
        "bases_removed": report.bases_removed,
        "bases_skipped_locked": report.bases_skipped_locked,
        "bases_deferred": report.bases_deferred,
        "workspace_ids_filled": report.workspace_ids_filled,
        "bases_moved": report.bases_moved,
        "base_errors": len(report.base_errors),
        "duration_ms": report.duration_ms,
        "tables_syncing": statuses[STATUS_SYNCING],
        "pending_reviews": statuses[STATUS_PENDING_INITIAL_REVIEW],
        "drift_paused": statuses[STATUS_DRIFT_PAUSED],
        "tables_excluded": statuses[STATUS_EXCLUDED],
        "tables_error": statuses[STATUS_ERROR],
    }
    agreement = report.workspace_agreement or {}
    for key in ("compared", "agree", "disagree", "catalog_missing", "permissions_ambiguous"):
        if key in agreement:
            metadata[f"workspace_permissions_{key}"] = agreement[key]
    context.log.info(f"Airtable catalog sync: {metadata}")
    if agreement.get("disagree") or agreement.get("catalog_missing") or agreement.get("permissions_ambiguous"):
        metadata["workspace_permissions_disagreeing_base_ids"] = dg.MetadataValue.json(
            agreement.get("disagreeing_base_ids") or []
        )
        context.log.warning(
            "Airtable catalog workspaces disagree with the permission records "
            f"(disagree={agreement.get('disagree')}, catalog_missing={agreement.get('catalog_missing')}, "
            f"permissions_ambiguous={agreement.get('permissions_ambiguous')}); "
            "a base moved since the last airtable_permissions_sync clears on its next run"
        )
    if report.status != "ok":
        if report.base_errors:
            metadata["base_error_details"] = dg.MetadataValue.json(report.base_errors)
        raise dg.Failure(
            description=f"Airtable catalog sync finished with status {report.status}: {report.error or ''}".strip(),
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    key=AIRTABLE_PERMISSIONS_SYNC_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Airtable Enterprise workspace, base, group, interface, and share access "
        "into ops.permission_* (full history)."
    ),
)
def airtable_permissions_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(enterprise=True)
    if reason:
        return _skipped(context, reason)
    settings = AirtableSyncSettings.from_env()
    token, account_id = settings.require_enterprise()
    conn = _connect_warehouse(settings.require_warehouse_url())
    try:
        with AirtableClient.for_permissions(token, settings) as client:
            report = sync_airtable_permissions(
                client,
                conn,
                account_id,
                secrets=settings.secrets,
                max_workers=settings.permissions_max_workers,
            )
    finally:
        conn.close()

    metadata: dict[str, Any] = {
        "sync_run_id": report.sync_run_id,
        "status": report.status,
        "active_grants": report.active_grants,
        "grants_added": report.grants_added,
        "grants_revoked": report.grants_revoked,
        "grants_changed": report.grants_changed,
        "grants_unchanged": report.grants_unchanged,
        "metadata_updated": report.metadata_updated,
        "duration_ms": report.duration_ms,
        "bases_scanned": int(report.stats.get("bases_scanned", 0)),
        "bases_shares_forbidden": int(report.stats.get("bases_shares_forbidden", 0)),
        "bases_shares_skipped": int(report.stats.get("bases_shares_skipped", 0)),
        "orphaned_runs_closed": int(report.stats.get("orphaned_runs_closed", 0)),
    }
    context.log.info(f"Airtable permissions sync: {metadata}")
    if report.status not in {"ok", "skipped_locked"}:
        raise dg.Failure(
            description=f"Airtable permissions sync finished with status {report.status}: {report.error or ''}".strip(),
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


def _audit_check_result(passed: bool, description: str, metadata: dict[str, Any]) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(
        check_name=AIRTABLE_PERMISSIONS_AUDIT_CHECK,
        passed=passed,
        severity=dg.AssetCheckSeverity.ERROR,
        description=description,
        metadata=metadata,
    )


@dg.asset(
    key=AIRTABLE_PERMISSIONS_AUDIT_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Read-only comparison of the warehouse's Airtable permissions (ops.permission_grants, "
        "group members and ops.permission_effective_grants) with live Airtable access, into "
        f"{AUDIT_FINDINGS_TABLE}. Never changes anyone's access."
    ),
    check_specs=[
        dg.AssetCheckSpec(
            name=AIRTABLE_PERMISSIONS_AUDIT_CHECK,
            asset=AIRTABLE_PERMISSIONS_AUDIT_KEY,
            description=(
                "Fails when the warehouse still disagrees with live Airtable access after a "
                "successful permissions sync has had a chance to catch up, or for 5 hours or "
                "more even if no sync has succeeded since (missing, revoked, role or "
                f"membership discrepancies). Rows: {AUDIT_FINDINGS_TABLE} WHERE persistent."
            ),
        )
    ],
)
def airtable_permissions_audit(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(enterprise=True)
    if reason:
        context.log.warning(f"Skipping airtable_permissions_audit: {reason}")
        return dg.MaterializeResult(
            metadata={"skipped": True, "reason": reason},
            check_results=[_audit_check_result(True, f"Not run: {reason}", {"skipped": True})],
        )
    settings = AirtableSyncSettings.from_env()
    token, account_id = settings.require_enterprise()
    conn = _connect_warehouse(settings.require_warehouse_url())
    try:
        # GET-only client on the permissions slice of the rate budget.
        with ReadOnlyAirtableClient.for_permissions(token, settings) as client:
            report = run_permission_audit(
                client,
                conn,
                account_id,
                secrets=settings.secrets,
                max_workers=settings.permissions_max_workers,
            )
    finally:
        conn.close()

    metadata: dict[str, Any] = {
        "audit_run_id": report.audit_run_id,
        "status": report.status,
        "discrepancies": report.discrepancies,
        "failing_discrepancies": report.failing_discrepancies,
        "persistent_discrepancies": report.persistent_discrepancies,
        "findings_stored": report.findings_stored,
        "findings_not_stored": report.findings_not_stored,
        "duration_ms": report.duration_ms,
        "live_read_ms": report.live_read_ms,
        "compared": dg.MetadataValue.json(report.compared),
        "not_compared": dg.MetadataValue.json(report.not_compared),
        "counts": dg.MetadataValue.json(report.counts),
        "by_principal_class": dg.MetadataValue.json(report.by_principal_class),
        "warehouse_last_sync_started_at": report.warehouse_last_sync_started_at or "",
    }
    context.log.info(f"Airtable permissions audit: {metadata}")
    if report.status == "skipped_locked":
        return dg.MaterializeResult(
            metadata=metadata,
            check_results=[_audit_check_result(
                True, "Not run: the permissions sync holds the permission_sync:airtable lock", {"skipped": True},
            )],
        )
    check_metadata: dict[str, Any] = {
        "persistent_discrepancies": report.persistent_discrepancies,
        "persistent_by_kind": dg.MetadataValue.json(report.persistent_by_kind),
        "failing_discrepancies": report.failing_discrepancies,
        # Redacted (no emails, truncated ids); full rows are in the findings table.
        "examples": dg.MetadataValue.json(report.examples),
        "findings_table": AUDIT_FINDINGS_TABLE,
    }
    passed = report.persistent_discrepancies == 0
    description = (
        "Warehouse Airtable permissions match live access"
        if passed
        else f"{report.persistent_discrepancies} persistent discrepancies between warehouse and live Airtable access"
    )
    return dg.MaterializeResult(
        metadata=metadata,
        check_results=[_audit_check_result(passed, description, check_metadata)],
    )


@dg.asset(
    key=AIRTABLE_HOT_SYNC_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Incremental Option C dual-write poll over hot Airtable bases "
        "(ops.airtable_sync_state.tier = 'hot', set automatically from record changes, "
        "plus any pinned in AIRTABLE_SYNC_HOT_BASE_IDS). "
        "Holds a warehouse advisory lock so two runs never overlap."
    ),
)
def airtable_hot_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(pat=True)
    if reason:
        return _skipped(context, reason)
    settings = AirtableSyncSettings.from_env()
    wh_url = settings.require_warehouse_url()

    with _try_warehouse_lock(wh_url, HOT_SYNC_LOCK_NAME) as acquired:
        if not acquired:
            return _skipped(context, "another airtable_hot_sync cycle holds the warehouse advisory lock")
        conn = _connect_warehouse(wh_url)
        try:
            with AirtableClient(settings.require_pat(), settings.for_role("hot")) as client:
                report = run_hot_sync(
                    client,
                    conn,
                    max_workers=settings.max_workers,
                    conn_factory=lambda: _connect_warehouse(wh_url),
                    secrets=settings.secrets,
                    lock_wait_s=settings.table_lock_wait_s,
                )
        finally:
            conn.close()

    metadata = _cycle_metadata(report)
    context.log.info(f"Airtable hot sync: {metadata}")
    if report.errors:
        metadata["error_details"] = dg.MetadataValue.json(report.errors)
        raise dg.Failure(
            description=f"Airtable hot sync encountered {len(report.errors)} error(s).",
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


def _run_auto_tiering(context: Any, conn: Any, settings: AirtableSyncSettings) -> dict[str, Any]:
    """One automatic tiering pass; a failure is logged and never blocks the sweep."""
    if not settings.auto_tier:
        return {"auto_tier": False}
    try:
        report, _decisions = apply_auto_tiering(
            conn, TieringPolicy.from_settings(settings), pinned=parse_hot_base_ids()
        )
    except Exception as exc:  # the sweep still runs with the tiers already stored
        try:
            conn.rollback()
        except Exception:
            pass
        msg = redact_secrets(exc, settings.secrets, max_chars=300)
        context.log.warning(f"Airtable automatic tiering failed; keeping current tiers: {msg}")
        return {"auto_tier": True, "auto_tier_error": msg}
    if report.promoted or report.demoted:
        context.log.info(
            f"Airtable tiering: promoted {len(report.promoted)} base(s) to hot, "
            f"returned {len(report.demoted)} to warm"
        )
    return {"auto_tier": True, **report.as_metadata()}


@dg.asset(
    key=AIRTABLE_WARM_COLD_SYNC_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Sets every Airtable base's hot/warm/cold tier from its observed record changes, "
        "then runs an incremental Option C dual-write poll over all non-hot bases, "
        "stalest first, every 5 minutes. Holds a warehouse advisory lock so two runs "
        "never overlap."
    ),
)
def airtable_warm_cold_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(pat=True)
    if reason:
        return _skipped(context, reason)
    settings = AirtableSyncSettings.from_env()
    wh_url = settings.require_warehouse_url()

    with _try_warehouse_lock(wh_url, WARM_COLD_SYNC_LOCK_NAME) as acquired:
        if not acquired:
            return _skipped(context, "another airtable_warm_cold_sync cycle holds the warehouse advisory lock")
        conn = _connect_warehouse(wh_url)
        try:
            tier_metadata = _run_auto_tiering(context, conn, settings)
            budget = SweepBudget(
                soft_deadline_s=settings.warm_cold_soft_deadline_s,
                hard_deadline_s=settings.warm_cold_hard_deadline_s,
            )
            with AirtableClient(settings.require_pat(), settings.for_role("warm_cold")) as client:
                report = run_warm_cold_sync(
                    client,
                    conn,
                    max_workers=settings.warm_cold_max_workers,
                    conn_factory=lambda: _connect_warehouse(wh_url),
                    secrets=settings.secrets,
                    budget=budget,
                    lock_wait_s=settings.table_lock_wait_s,
                    hot_stale_after_s=settings.hot_stale_after_s,
                )
        finally:
            conn.close()

    metadata = {**_cycle_metadata(report), **tier_metadata}
    context.log.info(f"Airtable warm/cold sync: {metadata}")
    if report.errors:
        metadata["error_details"] = dg.MetadataValue.json(report.errors)
        raise dg.Failure(
            description=f"Airtable warm/cold sync encountered {len(report.errors)} error(s).",
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    key=AIRTABLE_DAILY_RECONCILE_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Daily full reconciliation of every Airtable base with 2-sweep / 404 "
        "hard-delete detection, 10-minute grace period, and >5% delete circuit breaker. "
        "Runs every 2 hours and sweeps only tables not reconciled in the last 18 hours, "
        "most overdue then largest first, so each run takes up what the last one "
        "deferred. Fails when any table has had no completed deletion check for 28 hours."
    ),
)
def airtable_daily_reconcile(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(pat=True)
    if reason:
        return _skipped(context, reason)
    settings = AirtableSyncSettings.from_env()
    wh_url = settings.require_warehouse_url()

    with _try_warehouse_lock(wh_url, DAILY_RECONCILE_LOCK_NAME) as acquired:
        if not acquired:
            return _skipped(context, "another airtable_daily_reconcile cycle holds the warehouse advisory lock")
        budget = SweepBudget(
            soft_deadline_s=settings.reconcile_soft_deadline_s,
            hard_deadline_s=settings.reconcile_hard_deadline_s,
        )
        conn = _connect_warehouse(wh_url)
        try:
            with AirtableClient.for_reconcile(settings.require_pat(), settings.for_role("reconcile")) as client:
                report = run_reconcile(
                    client,
                    conn,
                    max_workers=settings.reconcile_max_workers,
                    conn_factory=lambda: _connect_warehouse(wh_url),
                    secrets=settings.secrets,
                    budget=budget,
                    reconcile_interval_s=settings.reconcile_interval_s,
                    progress_fn=_progress_logger(context, "Airtable daily reconcile"),
                    lock_wait_s=settings.table_lock_wait_s,
                    reconcile_chunk_pages=settings.reconcile_chunk_pages,
                    due_after_s=settings.reconcile_due_after_s,
                    max_age_s=settings.reconcile_max_age_s,
                )
        finally:
            conn.close()

    metadata = {**_cycle_metadata(report), **_reconcile_coverage_metadata(report, settings)}
    context.log.info(f"Airtable daily reconcile: {metadata}")
    if report.bases_deferred or report.tables_deferred:
        context.log.warning(
            f"Airtable daily reconcile reached its time budget: {report.bases_deferred} base(s) and "
            f"{report.tables_deferred} table(s) were left for the next run (within "
            f"{AIRTABLE_RECONCILE_INTERVAL_H} h), which takes them first."
        )
    failures: list[str] = []
    if report.errors:
        metadata["error_details"] = dg.MetadataValue.json(report.errors)
        failures.append(f"encountered {len(report.errors)} error(s)")
    if report.coverage_checked and report.tables_overdue:
        failures.append(
            f"left {report.tables_overdue} table(s) in {report.bases_overdue} base(s) without a "
            f"completed deletion check for more than {metadata['coverage_max_age_h']} h"
        )
    if failures:
        raise dg.Failure(
            description=f"Airtable daily reconcile {' and '.join(failures)}.",
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


def _reconcile_coverage_metadata(report: Any, settings: AirtableSyncSettings) -> dict[str, Any]:
    """Whether every table has had a completed reconcile (deletion check) within the max age."""
    oldest = report.oldest_reconciled_at
    oldest_age_h = (
        round((datetime.now(timezone.utc) - oldest).total_seconds() / 3600, 1) if oldest is not None else None
    )
    return {
        "coverage_complete": bool(report.coverage_checked and report.tables_overdue == 0),
        "coverage_max_age_h": round(settings.reconcile_max_age_s / 3600, 1),
        "tables_overdue": report.tables_overdue,
        "bases_overdue": report.bases_overdue,
        "oldest_reconcile_age_h": oldest_age_h,
    }


# ---------------------------------------------------------------------------
# Jobs & schedules (default STOPPED, except airtable_permissions_schedule)
# ---------------------------------------------------------------------------

# Catalog only. A healthy run takes seconds; the limit stays under the 15-minute
# cadence so a stuck run is killed before the next tick instead of skipping it.
AIRTABLE_METADATA_MAX_RUNTIME_S = 14 * 60
# The daily sweep re-reads every base's schema (about 1,400 bases). Measured serially
# that took about 13.7 minutes, at about 1.7 req/s, under the catalog's 6 req/s slice
# but just inside the 14-minute limit. No base starts introspection after 9 minutes;
# the rest stay due and go first next run (15 minutes later), and the Component
# Library classification after the loop always runs.
AIRTABLE_CATALOG_INTROSPECT_BUDGET_S = 9 * 60
AIRTABLE_METADATA_CRON = "*/15 * * * *"

airtable_metadata_sync_job = dg.define_asset_job(
    name="airtable_metadata_sync_job",
    selection=dg.AssetSelection.assets(*AIRTABLE_METADATA_ASSET_KEYS),
    tags={
        "dagster/max_runtime": str(AIRTABLE_METADATA_MAX_RUNTIME_S),  # 14 min
        "orpheus/serial-job": "airtable_metadata_sync_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

# The Enterprise permissions walk reads about 1,400 bases in parallel (about 8
# minutes at its 6 req/s slice; it took about 20 serially, and deploys kept
# cancelling it). Hourly at :35 keeps it off the :00/:15/:30/:45 metadata ticks. The
# limit stays under the hourly cadence so a stuck run ends before the next tick; the
# skip-if-running schedule and the permission_sync:airtable advisory lock (held for
# the whole run) still prevent overlap if a run is slow to cancel.
AIRTABLE_PERMISSIONS_MAX_RUNTIME_S = 50 * 60
AIRTABLE_PERMISSIONS_CRON = "35 * * * *"

airtable_permissions_sync_job = dg.define_asset_job(
    name="airtable_permissions_sync_job",
    selection=dg.AssetSelection.assets(AIRTABLE_PERMISSIONS_SYNC_KEY),
    tags={
        "dagster/max_runtime": str(AIRTABLE_PERMISSIONS_MAX_RUNTIME_S),  # 50 min
        "orpheus/serial-job": "airtable_permissions_sync_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

# The audit re-reads live access with the same walk as the sync (about 8.5 minutes)
# while holding the sync's lock, so the two never overlap and together stay inside
# the permissions slice of the token's rate budget. Every 6 hours at :05 keeps it
# clear of the sync at :35; the limit ends a stuck audit before :35 so the sync
# never has to skip a tick for it.
AIRTABLE_PERMISSIONS_AUDIT_MAX_RUNTIME_S = 25 * 60
AIRTABLE_PERMISSIONS_AUDIT_CRON = "5 */6 * * *"

airtable_permissions_audit_job = dg.define_asset_job(
    name="airtable_permissions_audit_job",
    selection=dg.AssetSelection.assets(AIRTABLE_PERMISSIONS_AUDIT_KEY),
    tags={
        "dagster/max_runtime": str(AIRTABLE_PERMISSIONS_AUDIT_MAX_RUNTIME_S),  # 25 min
        "orpheus/serial-job": "airtable_permissions_audit_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

airtable_hot_sync_job = dg.define_asset_job(
    name="airtable_hot_sync_job",
    selection=dg.AssetSelection.assets(AIRTABLE_HOT_SYNC_KEY),
    tags={
        "dagster/max_runtime": "1800",  # 30 min
        "orpheus/serial-job": "airtable_hot_sync_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

# Every 5 minutes, skip-if-running: a sweep takes ~7-8 minutes, so a new one starts
# within 5 minutes of the last and each base is synced about every 10-13 minutes.
# The sweep's own budget (warm_cold_soft/hard_deadline_s, 20/25 min) ends it before
# this limit; deferred bases are the stalest and go first next run.
AIRTABLE_WARM_COLD_CRON = "*/5 * * * *"
AIRTABLE_WARM_COLD_MAX_RUNTIME_S = 30 * 60

airtable_warm_cold_sync_job = dg.define_asset_job(
    name="airtable_warm_cold_sync_job",
    selection=dg.AssetSelection.assets(AIRTABLE_WARM_COLD_SYNC_KEY),
    tags={
        "dagster/max_runtime": str(AIRTABLE_WARM_COLD_MAX_RUNTIME_S),  # 30 min
        "orpheus/serial-job": "airtable_warm_cold_sync_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

# Daily coverage needs more than one run's 3 h budget (a run that spent it on the
# largest bases left most of the others for the next run). Once a day,
# deferred bases waited a whole day and each base was reconciled about every other
# day. Every 2 hours (skip-if-running), each run sweeps only what is due
# (reconcile_due_after_s) and takes up what the last one deferred; a run with
# nothing due ends in seconds. The name keeps "daily": every table is still swept
# about once a day, and the schedule keeps its stored on/off state.
AIRTABLE_RECONCILE_INTERVAL_H = 2
AIRTABLE_RECONCILE_CRON = f"0 */{AIRTABLE_RECONCILE_INTERVAL_H} * * *"

airtable_daily_reconcile_job = dg.define_asset_job(
    name="airtable_daily_reconcile_job",
    selection=dg.AssetSelection.assets(AIRTABLE_DAILY_RECONCILE_KEY),
    tags={
        "dagster/max_runtime": "14400",  # 4 h
        "orpheus/serial-job": "airtable_daily_reconcile_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

airtable_metadata_schedule = _make_skip_if_running_schedule(
    name="airtable_metadata_schedule",
    job=airtable_metadata_sync_job,
    cron_schedule=AIRTABLE_METADATA_CRON,
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

airtable_permissions_schedule = _make_skip_if_running_schedule(
    name="airtable_permissions_schedule",
    job=airtable_permissions_sync_job,
    cron_schedule=AIRTABLE_PERMISSIONS_CRON,
    # Takes over the permissions sync that airtable_metadata_schedule used to run, so
    # it starts on deploy; a new schedule has no stored state, so this default applies.
    # Turning it off in the Dagster UI stores STOPPED, which this default never overrides.
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

airtable_permissions_audit_schedule = _make_skip_if_running_schedule(
    name="airtable_permissions_audit_schedule",
    job=airtable_permissions_audit_job,
    cron_schedule=AIRTABLE_PERMISSIONS_AUDIT_CRON,
    # Read-only towards Airtable and ops.permission_*, so it is safe to start on deploy.
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

airtable_warm_cold_schedule = _make_skip_if_running_schedule(
    name="airtable_warm_cold_schedule",
    job=airtable_warm_cold_sync_job,
    cron_schedule=AIRTABLE_WARM_COLD_CRON,
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

airtable_daily_reconcile_schedule = _make_skip_if_running_schedule(
    name="airtable_daily_reconcile_schedule",
    job=airtable_daily_reconcile_job,
    cron_schedule=AIRTABLE_RECONCILE_CRON,
    default_status=dg.DefaultScheduleStatus.STOPPED,
)


# ---------------------------------------------------------------------------
# Hot sync sensor (default STOPPED)
# ---------------------------------------------------------------------------


def _query_hot_base_sync_times(url: str) -> dict[str, datetime | None] | None:
    """Return ``{base_id: min(last_synced_at)}`` for hot bases in ``ops.airtable_sync_state``.

    Returns ``None`` if ``ops.airtable_sync_state`` does not exist yet.
    """
    conn = psycopg2.connect(
        url,
        connect_timeout=10,
        options="-c statement_timeout=30000 -c default_transaction_read_only=on",
        application_name="orpheus airtable_hot_sync_sensor",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SYNC_STATE_TABLE,))
            if not cur.fetchone()[0]:
                return None
            cur.execute(
                f"""
                SELECT base_id, MIN(last_synced_at)
                FROM {SYNC_STATE_TABLE}
                WHERE tier = 'hot'
                GROUP BY base_id
                ORDER BY base_id
                """
            )
            return {str(row[0]): row[1] for row in cur.fetchall()}
    finally:
        conn.close()


def _query_last_synced_for_bases(url: str, base_ids: tuple[str, ...]) -> dict[str, datetime | None]:
    if not base_ids:
        return {}
    conn = psycopg2.connect(
        url,
        connect_timeout=10,
        options="-c statement_timeout=30000 -c default_transaction_read_only=on",
        application_name="orpheus airtable_hot_sync_sensor",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SYNC_STATE_TABLE,))
            if not cur.fetchone()[0]:
                return {}
            cur.execute(
                f"""
                SELECT base_id, MIN(last_synced_at)
                FROM {SYNC_STATE_TABLE}
                WHERE base_id = ANY(%s)
                GROUP BY base_id
                """,
                (list(base_ids),),
            )
            return {str(row[0]): row[1] for row in cur.fetchall()}
    finally:
        conn.close()


def _query_catalog_base_status(url: str, base_ids: tuple[str, ...]) -> dict[str, tuple[bool, bool]] | None:
    """When ``ops.airtable_catalog_bases`` is populated, return ``{base_id: (accessible, has_tables)}``.

    Returns ``None`` when the catalog table does not exist or has no rows yet, so
    first-run syncs before catalog discovery are never suppressed.
    """
    if not base_ids:
        return None
    conn = psycopg2.connect(
        url,
        connect_timeout=10,
        options="-c statement_timeout=30000 -c default_transaction_read_only=on",
        application_name="orpheus airtable_hot_sync_sensor",
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('ops.airtable_catalog_bases') IS NOT NULL")
            if not cur.fetchone()[0]:
                return None
            cur.execute("SELECT EXISTS (SELECT 1 FROM ops.airtable_catalog_bases LIMIT 1)")
            if not cur.fetchone()[0]:
                return None
            cur.execute(
                """
                SELECT b.base_id,
                       (b.pat_accessible AND b.removed_at IS NULL) AS accessible,
                       EXISTS (
                           SELECT 1
                           FROM ops.airtable_catalog_tables t
                           WHERE t.base_id = b.base_id
                       ) AS has_tables
                FROM ops.airtable_catalog_bases b
                WHERE b.base_id = ANY(%s)
                """,
                (list(base_ids),),
            )
            return {str(row[0]): (bool(row[1]), bool(row[2])) for row in cur.fetchall()}
    finally:
        conn.close()


def compute_hot_sync_run_key(due: list[tuple[str, datetime | None]], last_run_id: str | None) -> str:
    parts = [
        f"{bid}@{synced.isoformat() if synced is not None else 'never'}"
        for bid, synced in sorted(due, key=lambda x: x[0])
    ]
    parts.append(f"after:{last_run_id or 'none'}")
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:32]
    return f"airtable_hot_sync:{digest}"


@dg.sensor(
    name="airtable_hot_sync_sensor",
    job=airtable_hot_sync_job,
    minimum_interval_seconds=120,
    # STOPPED by default like the warm/cold schedule: any running airtable_sync
    # instigator makes the legacy raw_all_bases job yield (schedules.py). Once turned
    # on it needs no setup: tiering is automatic and with no hot base it skips.
    default_status=dg.DefaultSensorStatus.STOPPED,
    description=(
        "Starts airtable_hot_sync_job when any hot Airtable base (set automatically from "
        "record changes, or pinned in AIRTABLE_SYNC_HOT_BASE_IDS) is due. Skips while a run "
        "is in flight, during 600s post-failure backoff, or when no base is hot."
    ),
)
def airtable_hot_sync_sensor(context: dg.SensorEvaluationContext):
    job_name = airtable_hot_sync_job.name
    in_flight = context.instance.get_runs(
        filters=dg.RunsFilter(job_name=job_name, statuses=IN_FLIGHT_STATUSES),
        limit=1,
    )
    if in_flight:
        run = in_flight[0]
        return dg.SkipReason(f"Run {run.run_id} of {job_name} is still {run.status.value}.")

    reason = _missing_config(pat=True)
    if reason:
        return dg.SkipReason(f"Airtable hot sync is not configured: {reason}.")

    try:
        settings = AirtableSyncSettings.from_env()
    except ValueError as exc:
        return dg.SkipReason(f"Airtable sync settings are invalid: {redact_secrets(exc)}")

    now = datetime.now(timezone.utc)
    latest_records = context.instance.get_run_records(
        filters=dg.RunsFilter(job_name=job_name),
        limit=1,
    )
    last_run_id: str | None = None
    if latest_records:
        latest_record = latest_records[0]
        last_run_id = latest_record.dagster_run.run_id
        if latest_record.dagster_run.status == dg.DagsterRunStatus.FAILURE:
            failed_ts = (
                latest_record.end_time
                or latest_record.update_timestamp
                or latest_record.create_timestamp
            )
            if failed_ts is not None:
                failed_at = (
                    failed_ts
                    if isinstance(failed_ts, datetime)
                    else datetime.fromtimestamp(float(failed_ts), tz=timezone.utc)
                )
                if failed_at.tzinfo is None:
                    failed_at = failed_at.replace(tzinfo=timezone.utc)
                elapsed_s = (now - failed_at).total_seconds()
                if elapsed_s < FAILURE_BACKOFF_SECONDS:
                    remaining_s = max(1, int(FAILURE_BACKOFF_SECONDS - elapsed_s))
                    return dg.SkipReason(
                        f"Backing off after failed run {last_run_id} "
                        f"({remaining_s}s remaining in {FAILURE_BACKOFF_SECONDS}s cooldown)."
                    )

    try:
        db_hot = _query_hot_base_sync_times(settings.warehouse_url)
        hot_map: dict[str, datetime | None] = dict(db_hot) if db_hot else {}
        pinned = tuple(bid for bid in parse_hot_base_ids() if bid not in hot_map)
        if pinned:
            pin_times = _query_last_synced_for_bases(settings.warehouse_url, pinned)
            hot_map.update({bid: pin_times.get(bid) for bid in pinned})

        all_hot_ids = tuple(sorted(hot_map.keys()))
        catalog_status = (
            _query_catalog_base_status(settings.warehouse_url, all_hot_ids) if all_hot_ids else None
        )
    except Exception as exc:
        msg = redact_secrets(exc, settings.secrets, max_chars=300)
        context.log.warning(f"airtable_hot_sync_sensor could not read sync state: {msg}")
        return dg.SkipReason(f"Could not read Airtable sync state: {msg}")

    if not hot_map:
        return dg.SkipReason("No hot Airtable bases right now (none active enough, none pinned).")

    cutoff = now - timedelta(seconds=settings.hot_interval_s)
    due: list[tuple[str, datetime | None]] = []
    skipped_inaccessible: list[str] = []
    for bid, last_synced in sorted(hot_map.items()):
        if catalog_status is not None:
            info = catalog_status.get(bid)
            if info is None or not info[0] or not info[1]:
                skipped_inaccessible.append(bid)
                continue
        if last_synced is None:
            due.append((bid, None))
        else:
            ts = last_synced if last_synced.tzinfo else last_synced.replace(tzinfo=timezone.utc)
            if ts <= cutoff:
                due.append((bid, ts))

    if skipped_inaccessible:
        context.log.warning(
            f"airtable_hot_sync_sensor skipping inaccessible or empty hot base(s): {', '.join(skipped_inaccessible)}"
        )

    if not due:
        if skipped_inaccessible and len(skipped_inaccessible) == len(hot_map):
            return dg.SkipReason(
                f"Configured hot Airtable base(s) are inaccessible or have no catalog tables: {', '.join(skipped_inaccessible)}."
            )
        return dg.SkipReason(f"No hot Airtable base is due ({len(hot_map)} configured).")

    return dg.RunRequest(
        run_key=compute_hot_sync_run_key(due, last_run_id),
        tags={"airtable/due_hot_bases": str(len(due))},
    )


defs = dg.Definitions(
    assets=[
        airtable_catalog_sync,
        airtable_permissions_sync,
        airtable_hot_sync,
        airtable_warm_cold_sync,
        airtable_daily_reconcile,
        airtable_permissions_audit,
    ],
    jobs=[
        airtable_metadata_sync_job,
        airtable_permissions_sync_job,
        airtable_hot_sync_job,
        airtable_warm_cold_sync_job,
        airtable_daily_reconcile_job,
        airtable_permissions_audit_job,
    ],
    schedules=[
        airtable_metadata_schedule,
        airtable_permissions_schedule,
        airtable_warm_cold_schedule,
        airtable_daily_reconcile_schedule,
        airtable_permissions_audit_schedule,
    ],
    sensors=[airtable_hot_sync_sensor],
)
