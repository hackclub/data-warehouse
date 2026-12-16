"""Dagster definitions for the Orchard Postgres sync.

Four assets, two jobs, one schedule and one sensor. They replace the standalone
``orchard_sync daemon`` container: the same functions now run inside the Dagster
app, with Dagster's run history, logs and alerting.

Metadata (every 15 minutes, ``orchard_metadata_sync_job``):

- ``orchard_target_discovery``: enrolls ready Orchard Postgres databases into
  ``private.orchard_sync_targets`` (needs the Orchard API token and the
  encryption key). Enrolling never copies data: a table syncs only after a
  human approval.
- ``orchard_catalog_sync``: metadata-only ``pg_catalog`` snapshot and schema
  history into ``ops.orchard_catalog_*``, table status and drift detection.
- ``orchard_permissions_sync``: Orchard org/project/database access into
  ``ops.permission_*``.

Data (``orchard_data_sync_job``, started by ``orchard_data_sync_sensor`` only
when a target with an approved table is due):

- ``orchard_data_sync``: one fail-closed, approval-only sync cycle over every
  due target (``run_cycle``). It holds a warehouse advisory lock for the whole
  cycle, on top of the per-database lock each target takes.

Missing configuration: when ``ORCHARD_API_TOKEN``, ``ORCHARD_SYNC_ENCRYPTION_KEY``
or the warehouse URL is unset (local development, tests, or prod before the
secrets are added), an asset logs a warning and records a materialization with
``skipped=True`` and the reason, instead of failing. Any real error once
configured (Orchard API, source database, warehouse) fails the run.

The schedule and sensor deploy STOPPED. Turn them on in the Dagster UI after
``ORCHARD_API_TOKEN`` and ``ORCHARD_SYNC_ENCRYPTION_KEY`` are set on the Dagster app.
All four assets are in ``EXCLUDED_FROM_MAIN_JOB`` so the 6-hourly all-assets
job never runs them.
"""

import hashlib
import os
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

import dagster as dg
import psycopg2

from orpheus_engine.schedules import (
    IN_FLIGHT_STATUSES,
    NO_AUTO_RETRY_TAGS,
    _make_skip_if_running_schedule,
)

from .approvals import (
    APPROVALS_TABLE,
    STATUS_DRIFT_PAUSED,
    STATUS_ERROR,
    STATUS_EXCLUDED,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_SYNCING,
    TABLE_STATUS_TABLE,
)
from .catalog import sync_orchard_catalog
from .cli import discover_and_upsert_targets
from .config import (
    SyncSettings,
    default_warehouse_session_options,
    resolve_warehouse_url,
    validate_encryption_key,
)
from .engine import is_target_due, run_cycle, sanitize_error_message, sync_eligible_target_where_sql
from .orchard_api import OrchardApiClient
from .permissions import sync_orchard_permissions
from .state import (
    DATA_SYNC_LOCK_NAME,
    DB_STATE_TABLE,
    TABLE_STATE_TABLE,
    TARGETS_TABLE,
    DbSyncState,
    cycle_advisory_lock_key,
    ensure_orchard_sync_schema,
    record_discovery_run,
)

GROUP_NAME = "orchard_sync"

ORCHARD_TARGET_DISCOVERY_KEY = dg.AssetKey("orchard_target_discovery")
ORCHARD_CATALOG_SYNC_KEY = dg.AssetKey("orchard_catalog_sync")
ORCHARD_PERMISSIONS_SYNC_KEY = dg.AssetKey("orchard_permissions_sync")
ORCHARD_DATA_SYNC_KEY = dg.AssetKey("orchard_data_sync")

ORCHARD_METADATA_ASSET_KEYS: tuple[dg.AssetKey, ...] = (
    ORCHARD_TARGET_DISCOVERY_KEY,
    ORCHARD_CATALOG_SYNC_KEY,
    ORCHARD_PERMISSIONS_SYNC_KEY,
)
ORCHARD_ASSET_KEYS: tuple[dg.AssetKey, ...] = (*ORCHARD_METADATA_ASSET_KEYS, ORCHARD_DATA_SYNC_KEY)


# Backoff after a failed orchard_data_sync_job run so a persistent pre-probe
# error (for example a bad decryption key on one target) does not launch a new
# failing run on every 2-minute sensor tick.
FAILURE_BACKOFF_SECONDS = 600

_TABLE_STATUSES = (
    STATUS_SYNCING,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_DRIFT_PAUSED,
    STATUS_EXCLUDED,
    STATUS_ERROR,
)


# ---------------------------------------------------------------------------
# Environment and connections
# ---------------------------------------------------------------------------


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def _warehouse_url_or_none() -> str | None:
    try:
        return resolve_warehouse_url()
    except ValueError:
        return None


def _missing_config(*, api_token: bool = False, encryption_key: bool = False) -> str | None:
    """Return why an Orchard asset cannot run, or None when it is fully configured."""
    missing: list[str] = []
    if _warehouse_url_or_none() is None:
        missing.append("WAREHOUSE_COOLIFY_URL (or ORCHARD_SYNC_WAREHOUSE_URL)")
    if api_token and not _env("ORCHARD_API_TOKEN"):
        missing.append("ORCHARD_API_TOKEN")
    if encryption_key and not _env("ORCHARD_SYNC_ENCRYPTION_KEY"):
        missing.append("ORCHARD_SYNC_ENCRYPTION_KEY")
    if not missing:
        return None
    return f"{' and '.join(missing)} {'is' if len(missing) == 1 else 'are'} not set"


def _skipped(context: dg.AssetExecutionContext, reason: str) -> dg.MaterializeResult:
    context.log.warning(f"Skipping {context.asset_key.to_user_string()}: {reason}")
    return dg.MaterializeResult(metadata={"skipped": True, "reason": reason})


def _org_id() -> str | None:
    return _env("ORCHARD_SYNC_ORG_ID") or None


def _source_sslmode() -> str:
    return _env("ORCHARD_SYNC_SOURCE_SSLMODE") or "require"


def _connect_warehouse(url: str) -> Any:
    return psycopg2.connect(
        url,
        connect_timeout=10,
        options=default_warehouse_session_options(),
    )


@contextmanager
def _try_warehouse_lock(url: str, lock_name: str) -> Iterator[bool]:
    """Hold a session-level warehouse advisory lock; yield False if another session has it.

    The sensor skips while a run is in flight and the job is serialized by the
    orpheus/serial-job tag, but a manual run from the UI or a run that starts
    while a killed run's step process is still writing bypasses both. Postgres
    releases the lock when the holding session ends, including when its process dies.
    """
    conn = psycopg2.connect(
        url,
        connect_timeout=10,
        application_name=f"orpheus sync lock {lock_name}"[:63],
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=3,
    )
    key = cycle_advisory_lock_key(lock_name)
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
    """Count ``ops.orchard_sync_table_status`` rows by status (zeros if the table is missing)."""
    counts = {status: 0 for status in _TABLE_STATUSES}
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
        if not cur.fetchone()[0]:
            return counts
        cur.execute(f"SELECT sync_status, COUNT(*) FROM {TABLE_STATUS_TABLE} GROUP BY sync_status")
        for status, count in cur.fetchall():
            counts[str(status)] = int(count)
    return counts


# ---------------------------------------------------------------------------
# Assets
# ---------------------------------------------------------------------------


@dg.asset(
    key=ORCHARD_TARGET_DISCOVERY_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Enrolls ready Orchard Postgres databases into private.orchard_sync_targets "
        "(skips schemas that warehouse_catalog.json declares as Sling mirrors). "
        "Enrolling copies no data: tables sync only after a human approval."
    ),
)
def orchard_target_discovery(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(api_token=True, encryption_key=True)
    if reason:
        return _skipped(context, reason)
    encryption_key = _env("ORCHARD_SYNC_ENCRYPTION_KEY")
    validate_encryption_key(encryption_key)

    conn = _connect_warehouse(resolve_warehouse_url())
    try:
        discovery_started = False
        try:
            org_id = _org_id()
            with OrchardApiClient.from_env() as client:
                discovery_started = True
                summary = discover_and_upsert_targets(client, conn, encryption_key, org_id=org_id)
        except Exception as exc:
            if not discovery_started:
                try:
                    ensure_orchard_sync_schema(conn)
                    record_discovery_run(
                        conn,
                        enrolled_count=0,
                        skipped_count=0,
                        error_count=1,
                        first_error=f"{type(exc).__name__}: {sanitize_error_message(exc)}",
                    )
                except Exception:
                    context.log.warning("Failed recording Orchard discovery startup failure")
            raise
    finally:
        conn.close()

    metadata = {
        "enrolled": len(summary["enrolled"]),
        "targets_skipped": len(summary["skipped"]),
        "skipped_sling_managed": int(summary.get("skipped_sling_managed", 0)),
        "errors": len(summary["errors"]),
    }
    context.log.info(f"Orchard target discovery: {metadata}")
    if summary["errors"]:
        raise dg.Failure(
            description=f"Orchard target discovery failed for {len(summary['errors'])} database(s).",
            metadata={
                **metadata,
                "error_details": dg.MetadataValue.json(summary["errors"]),
            },
        )
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    key=ORCHARD_CATALOG_SYNC_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Metadata-only pg_catalog sync and SCD Type 2 schema history of every ready "
        "Orchard Postgres database into ops.orchard_catalog_*; refreshes "
        "ops.orchard_sync_table_status and pauses tables whose schema drifted. "
        "Never reads row data. Skips Sling-managed schemas. Reuses targets enrolled "
        "in private.orchard_sync_targets when ORCHARD_SYNC_ENCRYPTION_KEY is set."
    ),
)
def orchard_catalog_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(api_token=True)
    if reason:
        return _skipped(context, reason)
    encryption_key = _env("ORCHARD_SYNC_ENCRYPTION_KEY") or None
    if encryption_key:
        validate_encryption_key(encryption_key)

    conn = _connect_warehouse(resolve_warehouse_url())
    try:
        with OrchardApiClient.from_env() as client:
            report = sync_orchard_catalog(
                client,
                conn,
                org_id=_org_id(),
                source_sslmode=_source_sslmode(),
                use_enrolled_targets=bool(encryption_key),
                encryption_key=encryption_key,
            )
        try:
            statuses = _table_status_counts(conn)
        except Exception:
            if report.status == "ok":
                raise
            statuses = {status: 0 for status in _TABLE_STATUSES}
    finally:
        conn.close()

    metadata: dict[str, Any] = {
        "sync_run_id": report.sync_run_id,
        "status": report.status,
        "databases_scanned": report.databases_scanned,
        "tables_scanned": report.tables_scanned,
        "columns_scanned": report.columns_scanned,
        "events_written": report.events_written,
        "skipped_sling_managed": report.skipped_sling_managed,
        "database_errors": len(report.database_errors),
        "duration_ms": report.duration_ms,
        "tables_syncing": statuses[STATUS_SYNCING],
        "pending_reviews": statuses[STATUS_PENDING_INITIAL_REVIEW],
        "drift_paused": statuses[STATUS_DRIFT_PAUSED],
        "tables_excluded": statuses[STATUS_EXCLUDED],
        "tables_error": statuses[STATUS_ERROR],
    }
    context.log.info(f"Orchard catalog sync: {metadata}")
    if report.status != "ok":
        if report.database_errors:
            metadata["database_error_details"] = dg.MetadataValue.json(report.database_errors)
        raise dg.Failure(
            description=f"Orchard catalog sync finished with status {report.status}: {report.error or ''}".strip(),
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    key=ORCHARD_PERMISSIONS_SYNC_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "Orchard organization, project and database access into ops.permission_* "
        "(full history). Needs ORCHARD_API_TOKEN only, never the encryption key."
    ),
)
def orchard_permissions_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(api_token=True)
    if reason:
        return _skipped(context, reason)

    conn = _connect_warehouse(resolve_warehouse_url())
    try:
        with OrchardApiClient.from_env() as client:
            report = sync_orchard_permissions(client, conn, org_id=_org_id())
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
    }
    context.log.info(f"Orchard permissions sync: {metadata}")
    if report.status not in {"ok", "skipped_locked"}:
        raise dg.Failure(
            description=f"Orchard permissions sync finished with status {report.status}: {report.error or ''}".strip(),
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


@dg.asset(
    key=ORCHARD_DATA_SYNC_KEY,
    group_name=GROUP_NAME,
    compute_kind="postgres",
    description=(
        "One fail-closed sync cycle over every due Orchard target: copies only "
        "approved tables and columns into base_orchard_* and pauses drifted tables. "
        "Holds a warehouse advisory lock so two cycles never overlap."
    ),
)
def orchard_data_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    reason = _missing_config(encryption_key=True)
    if reason:
        return _skipped(context, reason)
    settings = SyncSettings.from_env()

    with _try_warehouse_lock(settings.warehouse_url, DATA_SYNC_LOCK_NAME) as acquired:
        if not acquired:
            return _skipped(
                context,
                "another orchard_data_sync cycle holds the warehouse advisory lock",
            )
        cycle = run_cycle(settings)

    reports = cycle.reports
    table_results = [t for r in reports for t in r.table_results]
    errors = [r for r in reports if r.status == "error"]
    metadata: dict[str, Any] = {
        "targets_total": cycle.targets_total,
        "targets_checked": cycle.targets_due,
        "targets_synced": sum(1 for r in reports if r.status == "ok" and r.tables_synced > 0),
        "targets_locked": sum(1 for r in reports if r.status == "skipped_locked"),
        "tables_synced": sum(r.tables_synced for r in reports),
        "tables_unchanged": sum(r.tables_unchanged for r in reports),
        "tables_copy_in_progress": sum(1 for t in table_results if t.action == "copy_in_progress"),
        "rows_synced": sum(r.rows_synced for r in reports),
        "rows_deleted": sum(r.rows_deleted for r in reports),
        "drift_paused": sum(1 for t in table_results if t.action == "drift_paused"),
        "pending_initial_review": sum(1 for t in table_results if t.action == "skipped_pending_review"),
        "errors": len(errors),
        "duration_ms": int((cycle.finished_at - cycle.started_at).total_seconds() * 1000),
    }
    context.log.info(f"Orchard data sync: {metadata}")
    if errors:
        metadata["error_details"] = dg.MetadataValue.json(
            [
                {"database_id": r.database_id, "target_schema": r.target_schema, "error": r.error}
                for r in errors
            ]
        )
        raise dg.Failure(
            description=f"Orchard data sync failed for {len(errors)} of {cycle.targets_due} due target(s).",
            metadata=metadata,
        )
    return dg.MaterializeResult(metadata=metadata)


# ---------------------------------------------------------------------------
# Jobs and schedule
# ---------------------------------------------------------------------------

orchard_metadata_sync_job = dg.define_asset_job(
    name="orchard_metadata_sync_job",
    selection=dg.AssetSelection.assets(*ORCHARD_METADATA_ASSET_KEYS),
    tags={
        "dagster/max_runtime": "1800",  # 30 min
        "orpheus/serial-job": "orchard_metadata_sync_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

orchard_data_sync_job = dg.define_asset_job(
    name="orchard_data_sync_job",
    selection=dg.AssetSelection.assets(ORCHARD_DATA_SYNC_KEY),
    tags={
        "dagster/max_runtime": "1800",  # 30 min
        "orpheus/serial-job": "orchard_data_sync_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

# Deploys STOPPED: turn on after ORCHARD_API_TOKEN and ORCHARD_SYNC_ENCRYPTION_KEY
# are set on the Dagster app.
orchard_metadata_schedule = _make_skip_if_running_schedule(
    name="orchard_metadata_schedule",
    job=orchard_metadata_sync_job,
    cron_schedule="*/15 * * * *",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)


# ---------------------------------------------------------------------------
# Sensor
# ---------------------------------------------------------------------------

# Enabled targets with at least one current approval that includes a table,
# or leftover ops.orchard_table_sync_state rows needing one-time drop cleanup,
# with their sync state. Never reads encrypted_password.
_DUE_CANDIDATES_SQL = f"""
SELECT
    t.database_id, t.target_schema, t.project_id, t.sync_tier,
    s.activity_tier, s.last_probed_at, s.last_synced_at, s.last_change_at,
    s.last_reconciled_at, s.last_stats_reset, s.table_count,
    s.rows_synced_last_run, s.last_duration_ms, s.consecutive_errors, s.last_error
FROM {TARGETS_TABLE} t
LEFT JOIN {DB_STATE_TABLE} s ON s.database_id = t.database_id
WHERE t.enabled = TRUE
  AND {sync_eligible_target_where_sql("t")}
ORDER BY t.database_id
"""


def _query_due_candidates(url: str) -> list[tuple[Any, ...]] | None:
    """Rows for ``_DUE_CANDIDATES_SQL``, or None when the sync tables do not exist yet."""
    conn = psycopg2.connect(
        url,
        connect_timeout=10,
        options="-c statement_timeout=30000 -c default_transaction_read_only=on",
        application_name="orpheus orchard_data_sync_sensor",
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL "
                "AND to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
                (TARGETS_TABLE, DB_STATE_TABLE, APPROVALS_TABLE, TABLE_STATE_TABLE),
            )
            if not cur.fetchone()[0]:
                return None
            cur.execute(_DUE_CANDIDATES_SQL)
            return list(cur.fetchall())
    finally:
        conn.close()


def _row_state(row: tuple[Any, ...]) -> DbSyncState | None:
    if row[5] is None and row[4] is None:
        return None  # no ops.orchard_sync_state row yet: never probed
    return DbSyncState(
        database_id=row[0],
        target_schema=row[1],
        project_id=row[2] or "",
        activity_tier=row[4] or "warm",
        last_probed_at=row[5],
        last_synced_at=row[6],
        last_change_at=row[7],
        last_reconciled_at=row[8],
        last_stats_reset=row[9],
        table_count=int(row[10] or 0),
        rows_synced_last_run=int(row[11] or 0),
        last_duration_ms=int(row[12] or 0),
        consecutive_errors=int(row[13] or 0),
        last_error=row[14],
    )


def compute_data_sync_run_key(
    due: list[tuple[str, Any]],
    last_run_id: str | None,
) -> str:
    """Stable run key for one set of due targets.

    Built from each due target's ``last_probed_at`` and the id of the latest
    finished ``orchard_data_sync_job`` run. Ticks that see the same due targets
    before any new run finishes get the same key, so Dagster starts one run. A
    run that probes a target moves its ``last_probed_at``; a run that fails before
    probing still changes ``last_run_id``. Either way the next tick gets a new
    key, so a failed run never blocks the next one.
    """
    parts = [
        f"{db_id}@{probed.isoformat() if probed is not None else 'never'}"
        for db_id, probed in sorted(due, key=lambda d: d[0])
    ]
    parts.append(f"after:{last_run_id or 'none'}")
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:32]
    return f"orchard_data_sync:{digest}"


@dg.sensor(
    name="orchard_data_sync_sensor",
    job=orchard_data_sync_job,
    minimum_interval_seconds=120,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description=(
        "Starts orchard_data_sync_job only when an enabled Orchard target with an "
        "approved table is due under its hot/warm/cold cadence. Skips while a run is in flight."
    ),
)
def orchard_data_sync_sensor(context: dg.SensorEvaluationContext):
    job_name = orchard_data_sync_job.name
    in_flight = context.instance.get_runs(
        filters=dg.RunsFilter(job_name=job_name, statuses=IN_FLIGHT_STATUSES),
        limit=1,
    )
    if in_flight:
        run = in_flight[0]
        return dg.SkipReason(f"Run {run.run_id} of {job_name} is still {run.status.value}.")

    reason = _missing_config(encryption_key=True)
    if reason:
        return dg.SkipReason(f"Orchard data sync is not configured: {reason}.")

    try:
        settings = SyncSettings.from_env()
    except ValueError as exc:
        return dg.SkipReason(f"Orchard sync settings are invalid: {sanitize_error_message(exc)}")

    try:
        rows = _query_due_candidates(settings.warehouse_url)
    except Exception as exc:  # a transient warehouse error must not crash the sensor
        message = sanitize_error_message(exc, secrets_to_redact=(settings.warehouse_url,))
        context.log.warning(f"orchard_data_sync_sensor could not read sync state: {message}")
        return dg.SkipReason(f"Could not read Orchard sync state: {message}")
    if rows is None:
        return dg.SkipReason("Orchard sync tables do not exist yet (run init-schema).")

    now = datetime.now(timezone.utc)
    due: list[tuple[str, Any]] = []
    for row in rows:
        state = _row_state(row)
        if is_target_due(state, now, settings, sync_tier=row[3] or "auto"):
            due.append((row[0], state.last_probed_at if state else None))
    if not due:
        return dg.SkipReason(f"No approved Orchard target is due ({len(rows)} eligible).")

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

    return dg.RunRequest(
        run_key=compute_data_sync_run_key(due, last_run_id),
        tags={"orchard/due_targets": str(len(due))},
    )


defs = dg.Definitions(
    assets=[
        orchard_target_discovery,
        orchard_catalog_sync,
        orchard_permissions_sync,
        orchard_data_sync,
    ],
    jobs=[orchard_metadata_sync_job, orchard_data_sync_job],
    schedules=[orchard_metadata_schedule],
    sensors=[orchard_data_sync_sensor],
)
