import os
from typing import Any

import dagster as dg

# Assets excluded from the main materialize_all_assets_job
# These are either run manually or have special scheduling
EXCLUDED_FROM_MAIN_JOB: set[dg.AssetKey] = {
    dg.AssetKey("slack_member_analytics"),  # Run manually
    dg.AssetKey("slack_member_metadata_enrichment"),  # Takes too long
    dg.AssetKey("highway_github_commits"),  # One-time backfill; Highway ended Oct 2025
    # DuckLake assets run on their own schedule (materialize_ducklake_job) so the
    # lakehouse sync isn't gated on every other asset succeeding. warehouse_row_hashes
    # depends on ALL assets, so a single failure here would otherwise skip it every run
    # (it last ran 2026-01-29 for exactly this reason). See definitions.py.
    dg.AssetKey("warehouse_row_hashes"),
    dg.AssetKey("ducklake_sync"),
    dg.AssetKey("warehouse_mirror_freshness"),
    # Orchard Postgres sync (orpheus_engine/defs/orchard_sync/definitions.py) runs on
    # its own jobs: orchard_metadata_sync_job every 15 minutes (orchard_metadata_schedule)
    # and orchard_data_sync_job whenever orchard_data_sync_sensor finds an approved
    # target due (as often as every 2 minutes). Running them again inside the 6-hourly
    # all-assets job would only overlap those runs.
    dg.AssetKey("orchard_target_discovery"),
    dg.AssetKey("orchard_catalog_sync"),
    dg.AssetKey("orchard_permissions_sync"),
    dg.AssetKey("orchard_data_sync"),
    # Polling near-realtime Airtable sync (orpheus_engine/defs/airtable_sync/definitions.py)
    # runs on its own metadata/permissions/hot/warm-cold/reconcile schedules and sensor.
    dg.AssetKey("airtable_catalog_sync"),
    dg.AssetKey("airtable_permissions_sync"),
    dg.AssetKey("airtable_hot_sync"),
    dg.AssetKey("airtable_warm_cold_sync"),
    dg.AssetKey("airtable_daily_reconcile"),
}

# Run statuses that count as "still in flight" for the skip-if-running schedules.
IN_FLIGHT_STATUSES = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.CANCELING,
]


def _make_skip_if_running_schedule(
    name: str,
    job: dg.JobDefinition,
    cron_schedule: str,
    execution_timezone: str = "America/New_York",
    default_status: dg.DefaultScheduleStatus = dg.DefaultScheduleStatus.STOPPED,
) -> dg.ScheduleDefinition:
    """
    Build a schedule that skips its tick while a previous run of the same job is
    still queued or executing.

    Why: these jobs fire on fast cadences (15 min / hourly). When the warehouse
    is slow or wedged (e.g. a long-held Postgres lock), runs used to pile up:
    overnight 2026-07-30→31 a single blocking pg_dump left 6 concurrent runs of
    the same jobs stuck plus 18 more queued. Overlapping runs of the SAME assets
    also corrupt shared local state:
      - dlt pipelines raced on .dlt_pipelines/<name> (FileNotFoundError storms,
        ~800 step failures 2026-07-17..30)
      - Sling mirrors raced on the same _tmp tables ("duplicate key value
        violates unique constraint pg_type_typname_nsp_index", and a temp table
        with exactly 2x the stream row count from two concurrent inserts).
    Skipping a tick is always safe here: these jobs are full-refresh syncs,
    so the next tick does the same work, or incremental syncs (the HCB
    mirror) whose next run reads from the warehouse's own watermark.
    """

    def _evaluation_fn(context: dg.ScheduleEvaluationContext):
        in_flight = context.instance.get_runs(
            filters=dg.RunsFilter(job_name=job.name, statuses=IN_FLIGHT_STATUSES),
            limit=1,
        )
        if in_flight:
            run = in_flight[0]
            return dg.SkipReason(
                f"Skipping {job.name} tick: run {run.run_id} is still "
                f"{run.status.value}. Overlapping runs of the same sync assets "
                "corrupt shared dlt/sling state; the next tick will pick up."
            )
        return dg.RunRequest()

    return dg.ScheduleDefinition(
        name=name,
        job=job,
        cron_schedule=cron_schedule,
        execution_timezone=execution_timezone,
        execution_fn=_evaluation_fn,
        default_status=default_status,
    )


# ---------------------------------------------------------------------------
# Asset selections for the fast-cadence jobs.
#
# IMPORTANT: these selections are SUBTRACTED from materialize_all_assets_job.
# Before 2026-07-31 the same assets were materialized both every 15 minutes
# (these jobs) and inside the 6-hourly all-assets job. Whenever the two
# overlapped (the all-assets run takes hours), the same asset ran twice
# concurrently and corrupted its own shared state -- see
# _make_skip_if_running_schedule's docstring for the failure signatures.
# The 15-minute cadence strictly dominates the 6-hour one, so the all-assets
# job loses nothing by not re-syncing these.
# ---------------------------------------------------------------------------

# Unified YSWS refresh, daily Parquet backup, and warehouse assets
UNIFIED_YSWS_SELECTION = (
    dg.AssetSelection.groups("ysws_true_spend_sync") |
    dg.AssetSelection.groups("airtable_unified_ysws_projects_db_refresh") |
    dg.AssetSelection.groups("dlt_airtable_unified_ysws") |
    dg.AssetSelection.assets("unified_ysws_ysws_programs_weighted_referral_count")
)

# dbt models refreshed by the frequent job. Named once here so the freshness
# asset can resolve their cadence even where dbt assets are not loaded.
FREQUENT_DBT_ASSETS: tuple[dg.AssetKey, ...] = (
    dg.AssetKey(["finance_2026_analytics", "monthly_summary"]),
    dg.AssetKey(["finance_2026_analytics", "major_gifts"]),
    dg.AssetKey(["finance_2026_analytics", "metadata"]),
    # Stardance analytics (per-user journey stages for Metabase)
    dg.AssetKey(["stardance_analytics", "journey_user_stages"]),
)

# Frequent sync selection (every 15 minutes)
# Includes: Slack NPS, Campfire, Campfire Flagship (sources + warehouse mirrors), Zenventory
FREQUENT_SELECTION = (
    # Slack NPS
    dg.AssetSelection.assets("airtable/slack_nps/nps") |
    dg.AssetSelection.assets("slack_nps_nps_warehouse") |
    # Campfire Flagship tables
    dg.AssetSelection.assets("airtable/campfire_flagship/rsvps") |
    dg.AssetSelection.assets("airtable/campfire_flagship/hour_estimation") |
    dg.AssetSelection.assets("airtable/campfire_flagship/cool_game_hour_reduction") |
    # Campfire Flagship warehouse mirrors
    dg.AssetSelection.assets("campfire_flagship_rsvps_warehouse") |
    dg.AssetSelection.assets("campfire_flagship_hour_estimation_warehouse") |
    dg.AssetSelection.assets("campfire_flagship_cool_game_hour_reduction_warehouse") |
    # Campfire tables
    dg.AssetSelection.assets("airtable/campfire/event") |
    dg.AssetSelection.assets("airtable/campfire/organizer") |
    dg.AssetSelection.assets("airtable/campfire/hcb") |
    dg.AssetSelection.assets("airtable/campfire/regions") |
    dg.AssetSelection.assets("airtable/campfire/rsvp") |
    dg.AssetSelection.assets("airtable/campfire/regional_managers") |
    dg.AssetSelection.assets("airtable/campfire/organizer_interest") |
    dg.AssetSelection.assets("airtable/campfire/daydream_events") |
    # Campfire warehouse mirrors
    dg.AssetSelection.assets("campfire_event_warehouse") |
    dg.AssetSelection.assets("campfire_organizer_warehouse") |
    dg.AssetSelection.assets("campfire_hcb_warehouse") |
    dg.AssetSelection.assets("campfire_regions_warehouse") |
    dg.AssetSelection.assets("campfire_rsvp_warehouse") |
    dg.AssetSelection.assets("campfire_regional_managers_warehouse") |
    dg.AssetSelection.assets("campfire_organizer_interest_warehouse") |
    dg.AssetSelection.assets("campfire_daydream_events_warehouse") |
    # Zenventory (AGH Fulfillment)
    dg.AssetSelection.assets("agh_fulfillment_zenventory_items") |
    dg.AssetSelection.assets("agh_fulfillment_zenventory_inventory") |
    dg.AssetSelection.assets("agh_fulfillment_zenventory_customer_orders") |
    dg.AssetSelection.assets("agh_fulfillment_zenventory_purchase_orders") |
    dg.AssetSelection.assets("agh_fulfillment_zenventory_shipments") |
    dg.AssetSelection.assets("agh_fulfillment_labor_costs") |
    # Zenventory -> Airtable inventory sync
    dg.AssetSelection.assets("zenventory_inventory_airtable_sync") |
    # Finance 2026 and Stardance analytics (dbt models)
    dg.AssetSelection.assets(*FREQUENT_DBT_ASSETS) |
    # Sleepover (source + warehouse mirrors)
    dg.AssetSelection.groups("airtable_sleepover") |
    dg.AssetSelection.groups("dlt_airtable_sleepover") |
    # Daydream game-jam series (two bases: submissions/podium + events/attendees)
    dg.AssetSelection.groups("airtable_daydream") |
    dg.AssetSelection.groups("dlt_airtable_daydream") |
    dg.AssetSelection.groups("airtable_daydream_ops") |
    dg.AssetSelection.groups("dlt_airtable_daydream_ops") |
    # Stardance (Sling warehouse mirrors)
    dg.AssetSelection.assets("stardance_warehouse_mirror") |
    dg.AssetSelection.assets("stardance_ahoy_warehouse_mirror") |
    # Hack Club Videos DB (source + warehouse mirrors)
    dg.AssetSelection.groups("airtable_hack_club_videos_db") |
    dg.AssetSelection.groups("dlt_airtable_hack_club_videos_db") |
    # Per-mirror freshness view (marts_ops.mirror_freshness)
    dg.AssetSelection.assets("warehouse_mirror_freshness")
)

# Hackatime DAU refresh selection (hourly).
# Keep this separate from the broad all-assets job so Summer 2026 DAU freshness
# does not depend on unrelated mirrors. The hourly Hackatime model scans the
# large heartbeat mirror, so hourly is a safer cadence than the 15-minute job
# unless that dbt model becomes incremental.
HACKATIME_DAU_DBT_ASSETS: tuple[dg.AssetKey, ...] = (
    dg.AssetKey(["hackatime_analytics", "hourly_project_activity"]),
    dg.AssetKey(["summer_2026_analytics", "summer_unified_time_log"]),
    dg.AssetKey(["summer_2026_analytics", "daily_active_users"]),
    dg.AssetKey(["summer_2026_analytics", "daily_active_users_deduped"]),
    dg.AssetKey(["summer_2026_analytics", "daily_hours_logged_by_program"]),
    dg.AssetKey(["summer_2026_analytics", "dashboard_daily_totals"]),
    dg.AssetKey(["summer_2026_analytics", "dashboard_dau_methodology"]),
    dg.AssetKey(["summer_2026_analytics", "summer_2026_metadata"]),
    dg.AssetKey(["summer_2026_analytics", "dashboard_data_health"]),
)

# Auto-include upstream source mirrors (sling + airtable DLT) that the DAU dbt
# models depend on, via deps: metadata in sources.yml. This prevents the "new
# program added but its mirror hasn't run yet" failure that killed DAU for 9
# days when crescent was added. Dashbored wires these deps automatically, so new
# programs are picked up with no manual selection changes.
#
# Subtract FREQUENT_SELECTION to avoid running the same asset in two concurrent
# jobs. Exclude airtable_raw_all_bases (the multi-hour all-bases sync used by
# shiba, a historical program whose data never changes).
_dau_upstream_mirrors = (
    dg.AssetSelection.assets(*HACKATIME_DAU_DBT_ASSETS).upstream()
    - FREQUENT_SELECTION
    - dg.AssetSelection.assets("airtable_raw_all_bases_sync")
)

HACKATIME_DAU_SELECTION = (
    dg.AssetSelection.assets(*HACKATIME_DAU_DBT_ASSETS) |
    _dau_upstream_mirrors
)

# Project search (YSWS mention search + upstream processing deps)
PROJECT_SEARCH_SELECTION = dg.AssetSelection.groups("unified_ysws_db_processing")

# The raw all-Airtable-bases sync takes ~4 h (238-277 min per run, 2026-11-13 to
# 11-27). Inside materialize_all_assets_job it started only when that job did,
# and the all-assets schedule skips while a run is in flight, so it ran about
# every 15 h instead of every 6 h. Its own job keeps it on a 6 h cadence.
AIRTABLE_RAW_ALL_BASES_SELECTION = dg.AssetSelection.assets("airtable_raw_all_bases_sync")

# dbt models not already refreshed by the frequent or Hackatime DAU jobs.
# my_dbt_assets is one multi-asset step. Inside materialize_all_assets_job,
# Dagster does not start that step while any upstream step in the same run has
# failed, so one broken mirror (HCB, a program DB, an Airtable base) stopped
# every model from rebuilding: in late November 2026 the step ran in only a
# handful of all-assets runs over ten days. In their own job the models rebuild from whatever
# the mirrors last loaded. A failing mirror stays visible: its own step still
# fails in the all-assets run, and marts_ops.mirror_freshness marks it
# stale.
DBT_SELECTION = (
    dg.AssetSelection.kind("dbt")
    - dg.AssetSelection.assets(*FREQUENT_DBT_ASSETS)
    - dg.AssetSelection.assets(*HACKATIME_DAU_DBT_ASSETS)
)

# Zoom report assets run once daily right after Zoom's 00:00 UTC daily quota
# reset so quota exhaustion cannot fail the 6-hourly materialize_all_assets_job.
ZOOM_SELECTION = dg.AssetSelection.groups("zoom")

# The HCB Postgres mirror (Sling, schema `base_hcb`) on its own 15-minute job.
# Every HCB stream is an incremental upsert on (id, updated_at), so a run only
# reads what changed since the last one (about 100 s a run inside the 6-hourly
# all-assets job in December 2026). Only the raw mirror moves: the dbt models
# built on it keep their own cadence (DBT_SELECTION, FREQUENT_DBT_ASSETS).
# Skipping a tick loses nothing: the next run reads from the warehouse's own
# max(updated_at). The asset must stay in no other job selection, and it holds
# a warehouse advisory lock while it writes (orpheus_engine_tests/
# test_hcb_mirror_schedule.py checks both).
HCB_MIRROR_ASSET_KEY = dg.AssetKey("hcb_warehouse_mirror")
HCB_MIRROR_SELECTION = dg.AssetSelection.assets(HCB_MIRROR_ASSET_KEY)

# The 15-minute jobs opt out of the instance-wide automatic run retry
# (docker_deploy/dagster.yaml run_retries). Their next tick is at most 15 minutes
# away, so a retry gains little. And when run monitoring kills a run at its
# max_runtime, Dagster marks it failed while its step process can still be inside
# a blocked database call: the retry then starts a second copy of the same sync
# next to it (2026-11-26 and 2026-12-01, two TRUNCATEs on unified_ysws queued
# behind one dbt model).
NO_AUTO_RETRY_TAGS = {"dagster/max_retries": "0"}

# ---------------------------------------------------------------------------
# Jobs
#
# Every job carries a dagster/max_runtime tag so that a hung run (stuck on a
# Postgres lock, a dead source DB, an API that never returns) is terminated by
# run monitoring instead of blocking its skip-if-running schedule forever.
# Caps are ~10x the observed p50 duration (14-day window, successful runs):
#   frequent:      p50 ~3.5 min, p90 ~5 min   -> 60 min cap
#   unified_ysws:  p50 ~4 min,   p90 ~6 min   -> 60 min cap
#   hackatime_dau: p50 ~12 min,  p90 ~2.2 h   -> 4 h cap
#   project_search: new job, no p50 data yet   -> 2 h cap
#   zoom:          new job, no p50 data yet   -> 4 h cap (daily, after quota reset)
#   airtable_raw_all_bases: p50 ~4.1 h, max ~4.6 h -> 5.5 h cap (under its 6 h cadence)
#   dbt:           2 min to 2 h inside all-assets -> 4 h cap (under its 6 h cadence)
#   hcb_mirror:    98-103 s inside all-assets -> 40 min cap (above the 30 min
#                  HCB source statement_timeout, so Postgres ends a stuck read first)
#   all_assets:    takes hours                -> 6 h cap (its own cadence)
# ---------------------------------------------------------------------------

# 1. "All assets" job (excluding assets in EXCLUDED_FROM_MAIN_JOB and everything
# already synced on a faster cadence by the jobs below).
# warehouse_row_hashes is included - it dynamically depends on ALL other assets,
# so Dagster will automatically run it last after all dependencies complete
materialize_all_assets_job = dg.define_asset_job(
    name="materialize_all_assets_job",
    selection=(
        dg.AssetSelection.all()
        - dg.AssetSelection.assets(*EXCLUDED_FROM_MAIN_JOB)
        - UNIFIED_YSWS_SELECTION
        - FREQUENT_SELECTION
        - HACKATIME_DAU_SELECTION
        - PROJECT_SEARCH_SELECTION
        - ZOOM_SELECTION
        - AIRTABLE_RAW_ALL_BASES_SELECTION
        - DBT_SELECTION
        - HCB_MIRROR_SELECTION
    ),
    tags={
        "dagster/max_runtime": "21600",  # 6 h
        "orpheus/serial-job": "materialize_all_assets_job",
    },
)

# 2. Every 6 hours schedule (30 minutes past every 6 hours, NY time)
materialize_all_assets_schedule = _make_skip_if_running_schedule(
    name="materialize_all_assets",
    job=materialize_all_assets_job,
    cron_schedule="30 */6 * * *",                           # minute hour day month weekday
)

# 3. Unified YSWS refresh, daily Parquet backup, and warehouse assets job
materialize_unified_ysws_job = dg.define_asset_job(
    name="materialize_unified_ysws_job",
    selection=UNIFIED_YSWS_SELECTION,
    tags={
        "dagster/max_runtime": "3600",  # 60 min
        "orpheus/serial-job": "materialize_unified_ysws_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

# 4. Every 15 minutes schedule for unified YSWS assets
unified_ysws_15min_schedule = _make_skip_if_running_schedule(
    name="unified_ysws_15min_schedule",
    job=materialize_unified_ysws_job,
    cron_schedule="*/15 * * * *",                          # every 15 minutes
)

# 5. Hackatime DAU refresh job and schedule.
materialize_hackatime_dau_job = dg.define_asset_job(
    name="materialize_hackatime_dau_job",
    selection=HACKATIME_DAU_SELECTION,
    tags={
        "dagster/max_runtime": "14400",  # 4 h
        "orpheus/serial-job": "materialize_hackatime_dau_job",
    },
)

hackatime_dau_hourly_schedule = _make_skip_if_running_schedule(
    name="hackatime_dau_hourly_schedule",
    job=materialize_hackatime_dau_job,
    # Every 2 hours: the run's p90 is ~2.2h, so hourly ticks mostly hit the
    # skip-if-running guard anyway, and each extra run is another chance to
    # deadlock against the 6-hourly all-assets job's warehouse-wide scans.
    # (Schedule name stays "hourly" -- renaming would disable it on deploy,
    # see test_schedule_names_unchanged.)
    cron_schedule="10 */2 * * *",                          # offset from all-assets :30 runs
)

# 6. Frequent sync job and schedule (every 15 minutes)
materialize_frequent_job = dg.define_asset_job(
    name="materialize_frequent_job",
    selection=FREQUENT_SELECTION,
    tags={
        "dagster/max_runtime": "3600",  # 60 min
        "orpheus/serial-job": "materialize_frequent_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

frequent_15min_schedule = _make_skip_if_running_schedule(
    name="frequent_15min_schedule",
    job=materialize_frequent_job,
    cron_schedule="*/15 * * * *",                          # every 15 minutes
)

# 7. Project search job and schedule (every 2 hours)
materialize_project_search_job = dg.define_asset_job(
    name="materialize_project_search_job",
    selection=PROJECT_SEARCH_SELECTION,
    tags={
        "dagster/max_runtime": "7200",  # 2 h
        "orpheus/serial-job": "materialize_project_search_job",
    },
)

project_search_2h_schedule = _make_skip_if_running_schedule(
    name="project_search_2h_schedule",
    job=materialize_project_search_job,
    cron_schedule="50 */2 * * *",                          # offset from hackatime :10 and all-assets :30
)

# 8. Zoom once-daily job and schedule (00:10 UTC, immediately after Zoom's 00:00 UTC quota reset)
materialize_zoom_job = dg.define_asset_job(
    name="materialize_zoom_job",
    selection=ZOOM_SELECTION,
    tags={
        "dagster/max_runtime": "14400",  # 4 h
        "orpheus/serial-job": "materialize_zoom_job",
    },
)

zoom_daily_schedule = _make_skip_if_running_schedule(
    name="zoom_daily_schedule",
    job=materialize_zoom_job,
    cron_schedule="10 0 * * *",
    execution_timezone="UTC",
)

# 9. Raw all-Airtable-bases job and schedule (every 6 hours, its own job)
materialize_airtable_raw_all_bases_job = dg.define_asset_job(
    name="materialize_airtable_raw_all_bases_job",
    selection=AIRTABLE_RAW_ALL_BASES_SELECTION,
    tags={
        "dagster/max_runtime": "19800",  # 5.5 h
        "orpheus/serial-job": "materialize_airtable_raw_all_bases_job",
    },
)

# The legacy 6-hourly raw all-Airtable-bases sync and the Dagster-native
# airtable_sync Option C dual-writer both target base_airtable_raw_all_bases.
# Keep them mutually exclusive: once any airtable_sync data schedule/sensor is
# turned on (or AIRTABLE_SYNC_OWNS_RAW_ALL_BASES=1 is set), the legacy schedule
# and asset automatically yield so the legacy job never overwrites approval
# exclusions or redactions written by the dual-writer.
AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR = "AIRTABLE_SYNC_OWNS_RAW_ALL_BASES"
AIRTABLE_DUAL_WRITER_INSTIGATORS: frozenset[str] = frozenset({
    "airtable_warm_cold_schedule",
    "airtable_daily_reconcile_schedule",
    "airtable_hot_sync_sensor",
})
AIRTABLE_DUAL_WRITER_JOBS: tuple[str, ...] = (
    "airtable_hot_sync_job",
    "airtable_warm_cold_sync_job",
    "airtable_daily_reconcile_job",
)


def airtable_dual_writer_active_reason(instance: Any | None = None) -> str | None:
    """Return a non-empty reason when the Dagster-native Airtable dual-writer owns raw_all_bases."""
    if (os.environ.get(AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR) or "").strip().lower() in {"1", "true", "yes"}:
        return f"{AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR} is enabled"
    if instance is None:
        return None
    if hasattr(instance, "all_instigator_state"):
        try:
            for state in instance.all_instigator_state():
                status_val = getattr(state.status, "value", str(state.status))
                if state.name in AIRTABLE_DUAL_WRITER_INSTIGATORS and status_val in {
                    "RUNNING",
                    "AUTOMATICALLY_RUNNING",
                }:
                    return f"{state.name} is {status_val}"
        except Exception:
            pass
    if hasattr(instance, "get_runs"):
        try:
            for job_name in AIRTABLE_DUAL_WRITER_JOBS:
                in_flight = instance.get_runs(
                    filters=dg.RunsFilter(job_name=job_name, statuses=IN_FLIGHT_STATUSES),
                    limit=1,
                )
                if in_flight:
                    return f"{job_name} run {in_flight[0].run_id} is {in_flight[0].status.value}"
        except Exception:
            pass
    return None


def _airtable_raw_all_bases_schedule_fn(context: dg.ScheduleEvaluationContext):
    active_reason = airtable_dual_writer_active_reason(context.instance)
    if active_reason:
        return dg.SkipReason(
            f"Skipping legacy materialize_airtable_raw_all_bases_job: "
            f"Dagster-native airtable_sync dual-writer is active ({active_reason})."
        )
    in_flight = context.instance.get_runs(
        filters=dg.RunsFilter(
            job_name=materialize_airtable_raw_all_bases_job.name,
            statuses=IN_FLIGHT_STATUSES,
        ),
        limit=1,
    )
    if in_flight:
        run = in_flight[0]
        return dg.SkipReason(
            f"Skipping {materialize_airtable_raw_all_bases_job.name} tick: run {run.run_id} is still "
            f"{run.status.value}. Overlapping runs of the same sync assets "
            "corrupt shared dlt/sling state; the next tick will pick up."
        )
    return dg.RunRequest()


airtable_raw_all_bases_6h_schedule = dg.ScheduleDefinition(
    name="airtable_raw_all_bases_6h_schedule",
    job=materialize_airtable_raw_all_bases_job,
    cron_schedule="15 */6 * * *",                          # offset from all-assets :30
    execution_timezone="America/New_York",
    execution_fn=_airtable_raw_all_bases_schedule_fn,
    # New schedules deploy STOPPED unless told otherwise; this one replaces
    # cadence the all-assets job used to give, so it starts on deploy.
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

# 10. dbt models job and schedule (every 6 hours, its own job; see DBT_SELECTION)
materialize_dbt_job = dg.define_asset_job(
    name="materialize_dbt_job",
    selection=DBT_SELECTION,
    tags={
        "dagster/max_runtime": "14400",  # 4 h
        "orpheus/serial-job": "materialize_dbt_job",
    },
)

dbt_6h_schedule = _make_skip_if_running_schedule(
    name="dbt_6h_schedule",
    job=materialize_dbt_job,
    # Three hours after each all-assets tick (:30 every 6 h), so most mirrors
    # in that run have loaded; offset from hackatime :10 and project search :50.
    # (Not 02:30: that hour is skipped on the spring DST change.)
    cron_schedule="30 3-23/6 * * *",
    # Replaces cadence the all-assets job used to give, so it starts on deploy.
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

# 11. HCB mirror job and schedule (every 15 minutes, its own job; see
# HCB_MIRROR_SELECTION). Ticks at :02/:17/:32/:47, clear of the :00/:15/:30/:45
# jobs, hackatime :10, project search :50 and the secret-column purge :40.
materialize_hcb_mirror_job = dg.define_asset_job(
    name="materialize_hcb_mirror_job",
    selection=HCB_MIRROR_SELECTION,
    tags={
        "dagster/max_runtime": "2400",  # 40 min
        "orpheus/serial-job": "materialize_hcb_mirror_job",
        **NO_AUTO_RETRY_TAGS,
    },
)

hcb_mirror_15min_schedule = _make_skip_if_running_schedule(
    name="hcb_mirror_15min_schedule",
    job=materialize_hcb_mirror_job,
    cron_schedule="2,17,32,47 * * * *",
    # The same change takes the mirror out of the all-assets job, so this
    # schedule must start on deploy or HCB stops syncing. To go back to the
    # 6-hourly cadence, revert the change; the data needs no reload.
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

# 12. Wrap in a Definitions so Dagster can find it
defs = dg.Definitions(
    jobs=[
        materialize_all_assets_job,
        materialize_unified_ysws_job,
        materialize_hackatime_dau_job,
        materialize_frequent_job,
        materialize_project_search_job,
        materialize_zoom_job,
        materialize_airtable_raw_all_bases_job,
        materialize_dbt_job,
        materialize_hcb_mirror_job,
    ],
    schedules=[
        materialize_all_assets_schedule,
        unified_ysws_15min_schedule,
        hackatime_dau_hourly_schedule,
        frequent_15min_schedule,
        project_search_2h_schedule,
        zoom_daily_schedule,
        airtable_raw_all_bases_6h_schedule,
        dbt_6h_schedule,
        hcb_mirror_15min_schedule,
    ],
)
