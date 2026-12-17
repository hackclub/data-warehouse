"""``warehouse_access_reconcile_job``: per-person Postgres roles from Orchard and Airtable access.

It runs ``reconcile.reconcile`` through the sync login (``WAREHOUSE_COOLIFY_URL``),
which owns the mirrored tables and has CREATEROLE
(``scripts/provision_warehouse_mcp_scoped_login.py``):

- ``warehouse_access_after_permission_sync_sensor`` starts it after each new
  ``orchard_permissions_sync`` or ``airtable_permissions_sync`` materialization,
  so a revoked grant closes within minutes;
- ``warehouse_access_reconcile_schedule`` runs it every 15 minutes as well, so
  a new or recreated schema opens to its people even when no permission sync
  ran.

A run that finds another holding the advisory lock records ``skipped`` and passes.
A run fails, applying nothing, while the Orchard or Airtable permission sync is
stale (``upstream_stale:<source>``; ``reconcile.PERMISSION_SYNC_MAX_AGE``).
"""

import json
import os

import dagster as dg
import psycopg2

from orpheus_engine.defs.warehouse_access import limited_scopes
from orpheus_engine.defs.warehouse_access.reconcile import (
    SESSION_OPTIONS,
    AccessConfig,
    reconcile,
)
from orpheus_engine.schedules import IN_FLIGHT_STATUSES, NO_AUTO_RETRY_TAGS, _make_skip_if_running_schedule
from orpheus_engine.warehouse_reader_grants import reconcile_full_reader_grants

JOB_NAME = "warehouse_access_reconcile_job"
OWNER_ROLE_ENV = "WAREHOUSE_ACCESS_OWNER_ROLE"
PERMISSION_SYNC_KEYS = (
    dg.AssetKey("orchard_permissions_sync"),
    dg.AssetKey("airtable_permissions_sync"),
)


def config_from_env() -> AccessConfig:
    owner = os.getenv(OWNER_ROLE_ENV)
    return AccessConfig(owner_role=owner) if owner else AccessConfig()


@dg.op
def reconcile_warehouse_access(context: dg.OpExecutionContext) -> None:
    url = os.getenv("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise dg.Failure(description="WAREHOUSE_COOLIFY_URL is required for the warehouse access reconcile.")
    conn = psycopg2.connect(
        url, connect_timeout=15, options=SESSION_OPTIONS, application_name=f"orpheus {JOB_NAME}"
    )
    full_reader_stats: dict[str, int] | None = None
    full_reader_error: str | None = None
    try:
        report = reconcile(conn, config_from_env(), run_id=context.run_id, log=context.log.info)
        # Run full-reader grant maintenance AFTER the per-person scoped reconcile
        # and isolate failures so a lock timeout or concurrent DDL here can never
        # block scoped access reconciliation or prevent its success row from being recorded.
        try:
            full_reader_stats = reconcile_full_reader_grants(conn, log=context.log.info)
        except Exception as exc:  # noqa: BLE001 - best-effort; drift job catches lingering gaps
            conn.rollback()
            full_reader_error = f"{type(exc).__name__}: {exc}"
            context.log.warning(
                f"Full-reader grant reconcile failed after scoped reconcile succeeded "
                f"(will retry next run): {full_reader_error}"
            )
    finally:
        conn.close()
    stats = report.stats
    context.log.info(
        f"Warehouse access reconcile {report.status}: {json.dumps(stats, sort_keys=True)} "
        f"(full_reader_grants={json.dumps(full_reader_stats, sort_keys=True) if full_reader_stats is not None else 'error'})"
    )
    metadata = {
        "status": report.status,
        "people": stats.get("people", 0),
        "schemas": stats.get("schemas", 0),
        "changes": stats.get("changes", 0),
        "duration_ms": stats.get("duration_ms", 0),
    }
    if full_reader_error is not None:
        metadata["full_reader_error"] = full_reader_error
    context.add_output_metadata(metadata)


@dg.job(
    name=JOB_NAME,
    tags={
        "dagster/max_runtime": "1800",  # 30 min; a full first run grants about 10,000 tables
        "orpheus/serial-job": JOB_NAME,
        **NO_AUTO_RETRY_TAGS,
    },
)
def warehouse_access_reconcile_job():
    reconcile_warehouse_access()


# Every 15 minutes, off the :00/:15/:30/:45 sync ticks and the integrity monitor's :25/:55.
warehouse_access_reconcile_schedule = _make_skip_if_running_schedule(
    name="warehouse_access_reconcile_schedule",
    job=warehouse_access_reconcile_job,
    cron_schedule="7,22,37,52 * * * *",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)


def _latest_storage_ids(instance: dg.DagsterInstance) -> dict[str, int]:
    out: dict[str, int] = {}
    for key in PERMISSION_SYNC_KEYS:
        records = instance.fetch_materializations(key, limit=1).records
        if records:
            out[key.to_user_string()] = records[0].storage_id
    return out


@dg.sensor(
    name="warehouse_access_after_permission_sync_sensor",
    job=warehouse_access_reconcile_job,
    minimum_interval_seconds=60,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description=(
        "Starts warehouse_access_reconcile_job after a new Orchard or Airtable "
        "permission sync materialization."
    ),
)
def warehouse_access_after_permission_sync_sensor(context: dg.SensorEvaluationContext):
    latest = _latest_storage_ids(context.instance)
    seen = json.loads(context.cursor) if context.cursor else {}
    new = sorted(k for k, sid in latest.items() if sid > int(seen.get(k, 0)))
    if not new:
        return dg.SkipReason("No new permission sync since the last reconcile request.")
    in_flight = context.instance.get_runs(
        filters=dg.RunsFilter(job_name=JOB_NAME, statuses=IN_FLIGHT_STATUSES), limit=1
    )
    if in_flight:
        # Keep the cursor: the next tick after this run ends starts one more.
        return dg.SkipReason(f"{JOB_NAME} run {in_flight[0].run_id} is in flight; will start after it.")
    context.update_cursor(json.dumps(latest, sort_keys=True))
    run_key = "+".join(f"{k}:{latest[k]}" for k in new)
    return dg.RunRequest(run_key=run_key, tags={"orpheus/trigger": ",".join(new)})


LIMITED_SCOPES_JOB_NAME = "warehouse_limited_scopes_job"


@dg.op
def apply_limited_scopes(context: dg.OpExecutionContext) -> None:
    """Create or repair every limited permission scope (limited_scopes.py) and check its isolation."""
    url = os.getenv("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise dg.Failure(description="WAREHOUSE_COOLIFY_URL is required for the limited scopes.")
    conn = psycopg2.connect(
        url, connect_timeout=15, options=limited_scopes.SESSION_OPTIONS,
        application_name=f"orpheus {LIMITED_SCOPES_JOB_NAME}",
    )
    try:
        reports = limited_scopes.apply_scopes(
            conn, owner=config_from_env().owner_role, log=context.log.info,
        )
    finally:
        conn.close()
    context.add_output_metadata({
        "scopes": len(reports),
        "rebuilt": sum(1 for r in reports if r.rebuilt),
        "revoked": sum(r.revoked for r in reports),
    })


@dg.job(
    name=LIMITED_SCOPES_JOB_NAME,
    tags={
        "dagster/max_runtime": "900",
        "orpheus/serial-job": LIMITED_SCOPES_JOB_NAME,
        **NO_AUTO_RETRY_TAGS,
    },
)
def warehouse_limited_scopes_job():
    apply_limited_scopes()


# Hourly: repairs a scope someone changed by hand and revokes drift. The scopes
# never depend on a sync, so nothing else needs to trigger it.
warehouse_limited_scopes_schedule = _make_skip_if_running_schedule(
    name="warehouse_limited_scopes_schedule",
    job=warehouse_limited_scopes_job,
    cron_schedule="41 * * * *",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)


defs = dg.Definitions(
    jobs=[warehouse_access_reconcile_job, warehouse_limited_scopes_job],
    schedules=[warehouse_access_reconcile_schedule, warehouse_limited_scopes_schedule],
    sensors=[warehouse_access_after_permission_sync_sensor],
)
