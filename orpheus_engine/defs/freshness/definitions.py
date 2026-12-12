"""Per-asset and per-schema warehouse freshness tables and live SQL views.

Materializes ``ops.asset_sync_status`` (hidden) from Dagster's latest
successful ``ASSET_MATERIALIZATION`` timestamps (plus the newest
``_fivetran_synced`` stamp of each live Fivetran schema, one row per native
``base_airtable_*`` / ``base_orchard_*`` schema from the Dagster-native syncs'
own state tables (``ops.airtable_sync_state`` / ``ops.airtable_sync_table_status``
and ``ops.orchard_sync_state`` / ``ops.orchard_sync_table_status``), and
explicit untracked entries for unmanaged warehouse schemas) and exposes two live SQL views in
``marts_ops`` (``security_invoker``, so a reader needs read access to the table,
as the agents' and query tool's logins have through ``pg_read_all_data``):

- ``marts_ops.asset_freshness``: one row per tracked asset (or
  untracked schema), evaluating ``age_hours``, ``is_stale``, and ``status``
  against ``NOW()`` at query time.
- ``marts_ops.mirror_freshness``: one row per warehouse schema using
  a worst-of rollup across all assets writing to that schema, so a schema with
  even one stale or never-synced asset is flagged ``is_stale = TRUE``. A native
  schema whose tables all wait for a review (``drift_paused``,
  ``pending_initial_review``) or error is ``paused``; one that still syncs
  some tables but has ``drift_paused`` or ``error`` tables is
  ``partially_paused`` and stale. ``drift_paused_table_count``,
  ``pending_review_table_count``, ``error_table_count``,
  ``table_status_counts`` and ``sync_note`` show each native schema's tables
  by sync status.

Every Dagster asset's expected cadence is derived directly from the job
selections in ``orpheus_engine.schedules`` rather than hand-maintained.
"""

import hashlib
import importlib
import json
import logging
import os
import pkgutil
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import dagster as dg
from dagster import AssetExecutionContext, Nothing
import psycopg2

from orpheus_engine.defs.sling import programs as sling_programs_pkg

logger = logging.getLogger(__name__)

# The table is sync bookkeeping (hidden ops schema); the views agents query are
# the marts_ops interface (warehouse_catalog.json).
FRESHNESS_TABLE_SCHEMA = "ops"
FRESHNESS_SCHEMA = "marts_ops"
FRESHNESS_TABLE = f"{FRESHNESS_TABLE_SCHEMA}.asset_sync_status"
ASSET_FRESHNESS_VIEW = f"{FRESHNESS_SCHEMA}.asset_freshness"
FRESHNESS_VIEW = f"{FRESHNESS_SCHEMA}.mirror_freshness"

# Schedules in orpheus_engine.schedules, fastest first. An asset in several
# selections takes the first (fastest) one. The cadence must equal the schedule's
# cron interval; test_scheduled_cadences_match_cron enforces that.
# (schedule attribute name, expected_cadence_minutes, default_stale_after_minutes)
#
# The HCB mirror is stale after 30 minutes: two missed 15-minute ticks. Its age
# is measured from its last successful materialization (fetch_latest_materializations),
# never from schedule ticks, so skipped or failed runs let it age. It covers the
# raw `base_hcb` schema only; the dbt models built on it keep their own rows and cadence.
_SCHEDULED_JOB_CADENCES: tuple[tuple[str, int, int], ...] = (
    ("hcb_mirror_15min_schedule", 15, 30),
    ("frequent_15min_schedule", 15, 60),
    ("unified_ysws_15min_schedule", 15, 60),
    ("hackatime_dau_hourly_schedule", 120, 360),
    ("project_search_2h_schedule", 120, 360),
    ("materialize_all_assets_schedule", 360, 720),
    ("dbt_6h_schedule", 360, 720),
    ("zoom_daily_schedule", 1440, 2160),
)

# Keep the freshness write from queueing agents' reads behind it, or hanging.
_WAREHOUSE_CONNECT_OPTIONS = "-c lock_timeout=10000 -c statement_timeout=120000"

# Assets that hit external daily API quotas, so they get a daily stale window
# while still running inside a faster derived schedule. (Zoom has its own daily
# job, zoom_daily_schedule, so its cadence already covers this.)
_DAILY_TOLERANCE_STALE_MINUTES = 1440
_DAILY_TOLERANCE_PREFIXES: tuple[str, ...] = ("quickbooks_",)

_CORE_SLING_MIRRORS: tuple[tuple[str, str], ...] = (
    ("base_hackatime", "hackatime_warehouse_mirror"),
    ("base_hcer_public_github_data", "hcer_public_github_data_warehouse_mirror"),
    ("base_hcb", "hcb_warehouse_mirror"),
    ("base_auth", "auth_warehouse_mirror"),
)

# Map Dagster asset group names to target warehouse schemas for multi-asset groups.
_GROUP_TO_SCHEMA: dict[str, tuple[str, str]] = {
    "agh_fulfillment_zenventory": ("base_zenventory", "api"),
    "fillout": ("base_fillout", "api"),
    "quickbooks": ("base_quickbooks", "api"),
    "zoom": ("base_zoom", "api"),
}

# Individual non-Sling, non-group-mapped warehouse-writing assets -> (schema, sync_type).
_EXPLICIT_ASSET_TO_SCHEMA: dict[str, tuple[str, str]] = {
    "airtable_audit_log_events": ("base_airtable_audit_logs", "api"),
    "airtable_enterprise_users": ("base_airtable_users", "api"),
    "loops_audience": ("base_loops", "dlt"),
    "loops_audience_mailing_lists_to_warehouse": ("base_loops", "api"),
    "loops_campaigns_to_warehouse": ("base_loops", "api"),
    "loops_campaign_contents_to_warehouse": ("base_loops", "api"),
    "loops_campaign_email_contents": ("base_loops", "api"),
    "loops_campaign_metrics_to_warehouse": ("base_loops", "api"),
    "loops_campaign_publishable_content_to_warehouse": ("base_loops", "api"),
    "loops_mailing_lists_to_warehouse": ("base_loops", "api"),
    "slack_audit_logs": ("base_slack", "api"),
    "slack_member_metadata": ("base_slack", "api"),
    "slack_public_channel_analytics": ("base_slack", "api"),
    "slack_public_channel_metadata": ("base_slack", "api"),
}

# Explicit reasons for warehouse schemas not managed by a scheduled Dagster sync.
_KNOWN_UNTRACKED_REASONS: dict[str, str] = {
    "base_orchard_canvas": "Ended program (2026-10-22; mirror disabled in Dagster)",
    "base_fallout": "Ended program (2026-07-07; mirror disabled in Dagster)",
    "base_highway_github": "Manual-only one-time backfill (Highway ended Oct 2025; excluded from scheduled jobs)",
    "ops_metabase_uploads": "Hidden schema: Metabase user-uploaded tables (not synced by Dagster)",
    "base_moonshot": "Historical/legacy schema (not synced by Dagster)",
    "public": "Postgres default schema: shared extension functions (not a mirror)",
    "marts_ops": "Warehouse freshness views (asset_freshness, mirror_freshness)",
    "ops": "Hidden internal schema: dlt staging tables and sync bookkeeping (not data)",
    "private": "Hidden internal schema: sync credentials (not data)",
    "internal": "Hidden internal schema: Postgres extensions (not data)",
}

# Fivetran connectors that still sync. Fivetran's own _fivetran_log stopped on
# 2026-07-19 (and is dropped), so freshness comes from the data itself: Fivetran
# stamps every row it writes with _fivetran_synced, and the Google Sheets
# connector rewrites a whole sheet when it changes. Every other schema with
# _fivetran_synced columns is a paused snapshot.
LIVE_FIVETRAN_SCHEMAS: tuple[str, ...] = ("finance_2026",)

_FIVETRAN_CADENCE_MINUTES = 360
_FIVETRAN_STALE_MINUTES = 1440


def fivetran_synced_sql(tables: Sequence[tuple[str, str]]) -> str:
    """SQL for MAX(_fivetran_synced) per schema over the given (schema, table) pairs."""
    if not tables:
        raise ValueError("no Fivetran tables")
    parts = [
        f"SELECT {_sql_literal(schema)} AS schema_name, MAX(_fivetran_synced) AS last_synced "
        f"FROM {_sql_ident(schema)}.{_sql_ident(table)}"
        for schema, table in sorted(tables)
    ]
    return (
        "SELECT schema_name, MAX(last_synced) FROM (\n"
        + "\nUNION ALL\n".join(parts)
        + "\n) t GROUP BY schema_name"
    )


def _sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


@dataclass(frozen=True)
class AssetFreshnessSpec:
    schema_name: str
    asset_key: str  # slash-joined for multi-part keys (e.g. "unified_analytics/events")
    sync_type: str  # sling | dlt | api | dbt | fivetran | airtable_sync | orchard_sync | untracked
    schedule_name: str
    expected_cadence_minutes: int
    stale_after_minutes: int
    tracking_status: str = "tracked"  # tracked | paused | untracked
    untracked_reason: str | None = None
    # Native per-base/per-database syncs only: the schema's tables by sync status,
    # as sorted (status, count) pairs, and a one-line summary for readers.
    table_status_counts: tuple[tuple[str, int], ...] | None = None
    sync_note: str | None = None

    def dagster_asset_key(self) -> dg.AssetKey:
        return dg.AssetKey(self.asset_key.split("/"))


def _extract_target_schema(replication_config: Mapping[str, Any] | None, fallback: str) -> str:
    """Derive the target warehouse schema from a Sling replication_config."""
    if not replication_config:
        return fallback
    default_obj = (replication_config.get("defaults") or {}).get("object", "")
    if isinstance(default_obj, str) and "." in default_obj:
        return default_obj.split(".", 1)[0]
    for stream_cfg in (replication_config.get("streams") or {}).values():
        if isinstance(stream_cfg, Mapping):
            obj = stream_cfg.get("object", "")
            if isinstance(obj, str) and "." in obj:
                return obj.split(".", 1)[0]
    return fallback


def _discover_dbt_model_assets() -> list[tuple[str, str]]:
    """Return (schema, '<dir>/<model>') pairs from orpheus_engine_dbt/models/.

    Each model has two rows: derived_<domain>, where dbt builds its table
    (orpheus_engine_dbt/macros/generate_schema_name.sql), and marts_<domain>,
    where consumers read its view (macros/mart_views.sql). <domain> is <dir>
    without its "_analytics" suffix. The view is as fresh as the table, so
    both rows carry the model's last materialization, and a reader filtering
    mirror_freshness on either schema name sees it.
    """
    models_root = Path(__file__).resolve().parents[3] / "orpheus_engine_dbt" / "models"
    if not models_root.is_dir():
        return []
    pairs: list[tuple[str, str]] = []
    for subdir in sorted(models_root.iterdir()):
        if not subdir.is_dir() or subdir.name in ("sources", "__pycache__"):
            continue
        domain = subdir.name.removesuffix("_analytics")
        for sql_file in sorted(subdir.glob("*.sql")):
            for layer in ("derived", "marts"):
                pairs.append((f"{layer}_{domain}", f"{subdir.name}/{sql_file.stem}"))
    return pairs


def resolve_asset_schedule_map(
    defs: dg.Definitions | None = None,
) -> dict[str, tuple[str, int, int]]:
    """Derive (schedule_name, expected_cadence_minutes, stale_after_minutes) per asset key
    directly from the job selections in orpheus_engine.schedules."""
    from orpheus_engine import schedules

    if defs is None:
        import orpheus_engine.definitions as defs_mod

        defs = defs_mod.defs

    asset_graph = defs.resolve_asset_graph()

    # dbt assets are not loaded locally without WAREHOUSE_COOLIFY_URL, so the
    # selections above miss them; name the scheduled ones explicitly.
    frequent_dbt_keys = {"/".join(k.path) for k in schedules.FREQUENT_DBT_ASSETS}
    dau_dbt_keys = {"/".join(k.path) for k in schedules.HACKATIME_DAU_DBT_ASSETS}

    schedule_map: dict[str, tuple[str, int, int]] = {}
    for sched_attr, cadence, stale_after in _SCHEDULED_JOB_CADENCES:
        schedule_def = getattr(schedules, sched_attr)
        sched_name = schedule_def.name
        resolved = schedule_def.job.selection.resolve(asset_graph, allow_missing=True)
        for key in resolved:
            key_str = "/".join(key.path)
            if key_str in schedule_map:
                continue
            effective_stale = (
                max(stale_after, _DAILY_TOLERANCE_STALE_MINUTES)
                if key_str.startswith(_DAILY_TOLERANCE_PREFIXES)
                else stale_after
            )
            schedule_map[key_str] = (sched_name, cadence, effective_stale)

    cadence_by_attr = {attr: (cad, stale) for attr, cad, stale in _SCHEDULED_JOB_CADENCES}
    for keys, sched_attr in (
        (frequent_dbt_keys, "frequent_15min_schedule"),
        (dau_dbt_keys, "hackatime_dau_hourly_schedule"),
        ({key for _, key in _discover_dbt_model_assets()}, "dbt_6h_schedule"),
    ):
        sched_name = getattr(schedules, sched_attr).name
        cadence, stale_after = cadence_by_attr[sched_attr]
        for key_str in sorted(keys):
            schedule_map.setdefault(key_str, (sched_name, cadence, stale_after))

    return schedule_map


def build_asset_specs(defs: dg.Definitions | None = None) -> list[AssetFreshnessSpec]:
    """Return every tracked warehouse-writing asset spec, with cadences derived from
    the actual Dagster job selections."""
    from orpheus_engine.schedules import EXCLUDED_FROM_MAIN_JOB

    if defs is None:
        import orpheus_engine.definitions as defs_mod

        defs = defs_mod.defs

    schedule_map = resolve_asset_schedule_map(defs)
    excluded_keys = {"/".join(k.path) for k in EXCLUDED_FROM_MAIN_JOB}

    # Collect (schema_name, asset_key, sync_type) tuples.
    entries: dict[tuple[str, str], str] = {}

    # 1. Core + program Sling mirrors.
    for schema_name, asset_key in _CORE_SLING_MIRRORS:
        entries[(schema_name, asset_key)] = "sling"

    for _, mod_name, _ in pkgutil.iter_modules(sling_programs_pkg.__path__):
        mod = importlib.import_module(f"orpheus_engine.defs.sling.programs.{mod_name}")
        if getattr(mod, "__disabled__", False):
            continue
        if getattr(mod, f"{mod_name}_warehouse_mirror", None) is None:
            continue
        repl_cfg = getattr(mod, f"{mod_name}_replication_config", None)
        schema_name = _extract_target_schema(repl_cfg, fallback=mod_name)
        entries[(schema_name, f"{mod_name}_warehouse_mirror")] = "sling"

    # 2. All other warehouse-writing Dagster assets (Zenventory, Loops, Fillout,
    #    Zoom, QuickBooks, Slack, Airtable audit/users).
    asset_graph = defs.resolve_asset_graph()
    for asset in defs.assets:
        for key in asset.keys if hasattr(asset, "keys") else [asset.key]:
            key_str = "/".join(key.path)
            if key_str in excluded_keys:
                continue
            group = asset_graph.get(key).group_name or ""

            if key_str in _EXPLICIT_ASSET_TO_SCHEMA:
                schema_name, sync_type = _EXPLICIT_ASSET_TO_SCHEMA[key_str]
                entries[(schema_name, key_str)] = sync_type
            elif group in _GROUP_TO_SCHEMA:
                schema_name, sync_type = _GROUP_TO_SCHEMA[group]
                entries[(schema_name, key_str)] = sync_type

    # 2b. base_airtable_raw_all_bases: written by the native Airtable sync, whose
    #     assets step 2 skips (they are in EXCLUDED_FROM_MAIN_JOB). The per-base
    #     base_airtable_<base> schemas come from discover_warehouse_extra_specs.
    entries[(RAW_ALL_BASES_SCHEMA, RAW_ALL_BASES_ASSET)] = AIRTABLE_NATIVE_SYNC_TYPE

    # 3. dbt models: derived_<domain> tables and their marts_<domain> views.
    for schema_name, key_str in _discover_dbt_model_assets():
        entries[(schema_name, key_str)] = "dbt"

    specs: list[AssetFreshnessSpec] = []
    for (schema_name, asset_key), sync_type in sorted(entries.items()):
        if (schema_name, asset_key) == (RAW_ALL_BASES_SCHEMA, RAW_ALL_BASES_ASSET):
            sched_name, cadence, stale_after = (
                AIRTABLE_WARM_COLD_SCHEDULE,
                _AIRTABLE_WARM_COLD_CADENCE_MINUTES,
                _AIRTABLE_WARM_COLD_STALE_MINUTES,
            )
        else:
            sched_name, cadence, stale_after = schedule_map.get(
                asset_key, ("materialize_all_assets", 360, 720)
            )
        specs.append(
            AssetFreshnessSpec(
                schema_name=schema_name,
                asset_key=asset_key,
                sync_type=sync_type,
                schedule_name=sched_name,
                expected_cadence_minutes=cadence,
                stale_after_minutes=stale_after,
            )
        )
    return specs


# Table sync statuses both native syncs use (their *_sync_table_status CHECKs).
NATIVE_STATUS_SYNCING = "syncing"
NATIVE_STATUS_DRIFT_PAUSED = "drift_paused"
NATIVE_STATUS_PENDING_REVIEW = "pending_initial_review"
NATIVE_STATUS_ERROR = "error"
NATIVE_STATUS_EXCLUDED = "excluded"

FRESHNESS_DDL_STATEMENTS: tuple[str, ...] = (
    f"CREATE SCHEMA IF NOT EXISTS {FRESHNESS_TABLE_SCHEMA}",
    f"CREATE SCHEMA IF NOT EXISTS {FRESHNESS_SCHEMA}",
    f"""
    CREATE TABLE IF NOT EXISTS {FRESHNESS_TABLE} (
        schema_name TEXT NOT NULL,
        asset_key TEXT NOT NULL,
        sync_type TEXT NOT NULL,
        schedule_name TEXT NOT NULL,
        expected_cadence_minutes INTEGER NOT NULL,
        stale_after_minutes INTEGER NOT NULL,
        last_synced_at TIMESTAMPTZ,
        tracking_status TEXT NOT NULL DEFAULT 'tracked',
        untracked_reason TEXT,
        recorded_at TIMESTAMPTZ NOT NULL,
        table_status_counts JSONB,
        sync_note TEXT,
        PRIMARY KEY (schema_name, asset_key)
    )
    """,
)

# Columns added after the table first shipped. Added only when the views are
# rebuilt (below), so a routine run takes no ACCESS EXCLUSIVE lock for them.
FRESHNESS_TABLE_UPGRADE_STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {FRESHNESS_TABLE} ADD COLUMN IF NOT EXISTS table_status_counts JSONB",
    f"ALTER TABLE {FRESHNESS_TABLE} ADD COLUMN IF NOT EXISTS sync_note TEXT",
)

# The views are only rebuilt when this text changes (see _ensure_freshness_views),
# not on every 15-minute run: each rebuild takes an ACCESS EXCLUSIVE lock.
#
# tracking_status is tracked, paused or untracked. paused rows are native
# Airtable/Orchard schemas whose tables all wait for a review (or error): they
# count as stale, with their own status so a reader can tell them from a broken sync.
#
# A native schema that still syncs some tables but has drift_paused or error
# tables is partially_paused and stale: those tables stopped updating, so part
# of the schema is out of date. pending_initial_review tables were never
# copied, so they leave the schema's existing data current; they show only in
# pending_review_table_count.
FRESHNESS_VIEW_DDL_STATEMENTS: tuple[str, ...] = (
    f"""
    CREATE VIEW {ASSET_FRESHNESS_VIEW} WITH (security_invoker = true) AS
    WITH counted AS (
        SELECT
            s.*,
            CASE WHEN s.table_status_counts IS NOT NULL
                THEN COALESCE((s.table_status_counts ->> '{NATIVE_STATUS_DRIFT_PAUSED}')::integer, 0)
            END AS drift_paused_table_count,
            CASE WHEN s.table_status_counts IS NOT NULL
                THEN COALESCE((s.table_status_counts ->> '{NATIVE_STATUS_PENDING_REVIEW}')::integer, 0)
            END AS pending_review_table_count,
            CASE WHEN s.table_status_counts IS NOT NULL
                THEN COALESCE((s.table_status_counts ->> '{NATIVE_STATUS_ERROR}')::integer, 0)
            END AS error_table_count,
            CASE
                WHEN s.tracking_status = 'untracked' THEN 'untracked'
                WHEN s.tracking_status = 'paused' THEN 'paused'
                WHEN s.last_synced_at IS NULL THEN 'never_synced'
                WHEN NOW() - s.last_synced_at > make_interval(mins => s.stale_after_minutes) THEN 'stale'
                WHEN COALESCE((s.table_status_counts ->> '{NATIVE_STATUS_DRIFT_PAUSED}')::integer, 0)
                   + COALESCE((s.table_status_counts ->> '{NATIVE_STATUS_ERROR}')::integer, 0) > 0
                    THEN 'partially_paused'
                ELSE 'fresh'
            END AS computed_status
        FROM {FRESHNESS_TABLE} s
    )
    SELECT
        schema_name,
        asset_key,
        sync_type,
        schedule_name,
        tracking_status,
        untracked_reason,
        last_synced_at,
        CASE
            WHEN tracking_status = 'untracked' OR last_synced_at IS NULL THEN NULL
            ELSE ROUND((EXTRACT(EPOCH FROM (NOW() - last_synced_at)) / 3600.0)::numeric, 2)
        END AS age_hours,
        expected_cadence_minutes,
        stale_after_minutes,
        CASE
            WHEN computed_status = 'untracked' THEN NULL
            ELSE computed_status <> 'fresh'
        END AS is_stale,
        computed_status AS status,
        drift_paused_table_count,
        pending_review_table_count,
        error_table_count,
        table_status_counts,
        sync_note,
        recorded_at
    FROM counted
    ORDER BY
        CASE
            WHEN computed_status = 'untracked' THEN 2
            WHEN computed_status = 'fresh' THEN 1
            ELSE 0
        END,
        age_hours DESC NULLS FIRST,
        schema_name,
        asset_key
    """,
    f"""
    CREATE VIEW {FRESHNESS_VIEW} WITH (security_invoker = true) AS
    WITH ranked AS (
        SELECT
            af.*,
            ROW_NUMBER() OVER (
                PARTITION BY af.schema_name
                ORDER BY
                    CASE af.status
                        WHEN 'never_synced' THEN 0
                        WHEN 'stale' THEN 1
                        WHEN 'paused' THEN 2
                        WHEN 'partially_paused' THEN 3
                        WHEN 'fresh' THEN 4
                        ELSE 5
                    END,
                    af.age_hours DESC NULLS FIRST,
                    af.asset_key
            ) AS worst_rank
        FROM {ASSET_FRESHNESS_VIEW} af
    ),
    rolled AS (
        SELECT
            schema_name,
            COUNT(*) FILTER (WHERE tracking_status <> 'untracked')::integer AS asset_count,
            COUNT(*) FILTER (WHERE tracking_status <> 'untracked' AND is_stale IS TRUE)::integer AS stale_asset_count,
            MIN(last_synced_at) FILTER (WHERE tracking_status <> 'untracked') AS oldest_synced_at,
            MAX(last_synced_at) FILTER (WHERE tracking_status <> 'untracked') AS newest_synced_at,
            BOOL_OR(is_stale) FILTER (WHERE tracking_status <> 'untracked') AS any_stale,
            BOOL_OR(status = 'never_synced') FILTER (WHERE tracking_status <> 'untracked') AS any_never_synced,
            BOOL_OR(status = 'stale') FILTER (WHERE tracking_status <> 'untracked') AS any_synced_stale,
            BOOL_OR(status = 'paused') AS any_paused,
            BOOL_OR(status = 'partially_paused') AS any_partially_paused,
            BOOL_AND(tracking_status = 'untracked') AS all_untracked,
            MAX(untracked_reason) AS untracked_reason,
            SUM(drift_paused_table_count)::integer AS drift_paused_table_count,
            SUM(pending_review_table_count)::integer AS pending_review_table_count,
            SUM(error_table_count)::integer AS error_table_count,
            (ARRAY_AGG(table_status_counts ORDER BY asset_key)
                FILTER (WHERE table_status_counts IS NOT NULL))[1] AS table_status_counts,
            STRING_AGG(sync_note, ' ' ORDER BY asset_key) AS sync_note,
            MAX(recorded_at) AS recorded_at
        FROM {ASSET_FRESHNESS_VIEW}
        GROUP BY schema_name
    )
    SELECT
        r.schema_name,
        w.asset_key AS worst_asset_key,
        w.sync_type,
        w.schedule_name,
        r.asset_count,
        r.stale_asset_count,
        CASE
            WHEN r.all_untracked THEN NULL
            WHEN r.any_never_synced THEN NULL
            ELSE r.oldest_synced_at
        END AS last_synced_at,
        r.newest_synced_at,
        w.age_hours,
        w.expected_cadence_minutes,
        w.stale_after_minutes,
        CASE
            WHEN r.all_untracked THEN NULL
            ELSE COALESCE(r.any_stale, TRUE)
        END AS is_stale,
        CASE
            WHEN r.all_untracked THEN 'untracked'
            WHEN r.any_never_synced AND NOT COALESCE(r.any_synced_stale, FALSE) THEN 'never_synced'
            WHEN COALESCE(r.any_synced_stale, FALSE) THEN 'stale'
            WHEN r.any_paused THEN 'paused'
            WHEN r.any_partially_paused THEN 'partially_paused'
            WHEN COALESCE(r.any_stale, TRUE) THEN 'stale'
            ELSE 'fresh'
        END AS status,
        r.untracked_reason,
        r.drift_paused_table_count,
        r.pending_review_table_count,
        r.error_table_count,
        r.table_status_counts,
        r.sync_note,
        r.recorded_at
    FROM rolled r
    JOIN ranked w ON w.schema_name = r.schema_name AND w.worst_rank = 1
    ORDER BY
        CASE
            WHEN r.all_untracked THEN 2
            WHEN COALESCE(r.any_stale, TRUE) THEN 0
            ELSE 1
        END,
        w.age_hours DESC NULLS FIRST,
        r.schema_name
    """,
)


def fetch_latest_materializations(
    instance: dg.DagsterInstance,
    specs: Sequence[AssetFreshnessSpec],
) -> dict[str, datetime | None]:
    """Query Dagster for the latest successful materialization UTC time per asset_key."""
    dagster_specs = [s for s in specs if s.tracking_status == "tracked" and s.sync_type != "fivetran"]
    asset_keys = [spec.dagster_asset_key() for spec in dagster_specs]
    if not asset_keys:
        return {}
    latest = instance.get_latest_materialization_events(asset_keys)
    result: dict[str, datetime | None] = {}
    for spec in dagster_specs:
        event = latest.get(spec.dagster_asset_key())
        if event is None or event.timestamp is None:
            result[spec.asset_key] = None
        else:
            result[spec.asset_key] = datetime.fromtimestamp(event.timestamp, tz=timezone.utc)
    return result


# base_airtable_raw_all_bases is written by the Dagster-native Airtable sync's
# hot, warm/cold and reconcile assets in the same pass as the typed schemas (the
# 6-hourly airtable_raw_all_bases_sync that also wrote it was retired 2026-12).
# Its row is keyed by the warm/cold asset and takes the time the native writer
# last covered every base (see native_raw_all_bases_coverage).
RAW_ALL_BASES_SCHEMA = "base_airtable_raw_all_bases"
RAW_ALL_BASES_ASSET = "airtable_warm_cold_sync"
NATIVE_HOT_SYNC = "airtable_hot_sync"
NATIVE_WARM_COLD_SYNC = "airtable_warm_cold_sync"
NATIVE_DAILY_RECONCILE = "airtable_daily_reconcile"
NATIVE_RAW_ALL_BASES_WRITERS: tuple[str, ...] = (
    NATIVE_HOT_SYNC,
    NATIVE_WARM_COLD_SYNC,
    NATIVE_DAILY_RECONCILE,
)
# How far back to look past skipped or empty native materializations.
_NATIVE_MATERIALIZATION_LOOKBACK = 50


def _metadata_value(metadata: Mapping[str, Any], name: str) -> Any:
    entry = metadata.get(name)
    return getattr(entry, "value", entry)


@dataclass(frozen=True)
class NativeSyncHistory:
    """What one native Airtable asset's recent materializations show."""

    last_synced: datetime | None  # newest run that synced at least one base
    tier_has_bases: bool | None  # newest non-skipped run scanned any base; None if no such run


def native_sync_history(instance: dg.DagsterInstance, key: dg.AssetKey) -> NativeSyncHistory:
    """Newest run of key that synced a base, and whether its tier had any base at all.

    A run counts as a sync only if its metadata says bases_synced > 0. Skipped
    runs (skipped=True: lock held, config missing) and empty runs (a hot cycle
    with no hot base reports status ok and bases_synced 0) are not syncs. Nor is
    a run whose time budget left bases or tables for the next run
    (bases_deferred or tables_deferred > 0), or a reconcile that swept only the
    bases and tables due (bases_not_due or tables_fresh > 0): it did not cover
    every base.
    """
    records = instance.fetch_materializations(key, limit=_NATIVE_MATERIALIZATION_LOOKBACK).records
    last_synced = None
    tier_has_bases = None
    for record in records:
        materialization = record.asset_materialization
        metadata = materialization.metadata if materialization else {}
        if _metadata_value(metadata, "skipped") is True:
            continue
        if tier_has_bases is None:
            scanned = _metadata_value(metadata, "bases_scanned")
            synced = _metadata_value(metadata, "bases_synced")
            tier_has_bases = bool((scanned or 0) > 0 or (synced or 0) > 0)
        if any(
            (_metadata_value(metadata, name) or 0) > 0
            for name in ("bases_deferred", "tables_deferred", "bases_not_due", "tables_fresh")
        ):
            continue
        if (_metadata_value(metadata, "bases_synced") or 0) > 0:
            last_synced = datetime.fromtimestamp(record.timestamp, tz=timezone.utc)
            break
    return NativeSyncHistory(last_synced=last_synced, tier_has_bases=tier_has_bases)


def native_raw_all_bases_coverage(
    hot: NativeSyncHistory,
    warm_cold: NativeSyncHistory,
    daily_reconcile: NativeSyncHistory,
) -> datetime | None:
    """When the native writer last brought every base up to date.

    The hourly warm/cold cycle covers every base outside the hot tier, the hot
    cycle covers the hot tier, and the daily reconcile covers all of them. So
    the schema is as fresh as the older of hot and warm/cold, or the daily
    reconcile if that is newer. When the hot tier is empty (or no hot cycle has
    run), warm/cold alone stands for the incremental tiers. A fresh hot cycle
    never hides a stalled warm/cold cycle.
    """
    def newest(*times: datetime | None) -> datetime | None:
        return max((t for t in times if t is not None), default=None)

    if hot.tier_has_bases:
        incremental = (
            min(hot.last_synced, warm_cold.last_synced)
            if hot.last_synced and warm_cold.last_synced
            else None
        )
    else:
        incremental = warm_cold.last_synced
    return newest(incremental, daily_reconcile.last_synced)


def apply_raw_all_bases_coverage(
    instance: dg.DagsterInstance,
    specs: Sequence[AssetFreshnessSpec],
    times: dict[str, datetime | None],
) -> datetime | None:
    """Set the raw_all_bases row's time to the native writer's last full coverage.

    Updates times in place and returns that time (None when the native writer
    has not covered every base yet, or when no spec tracks the schema).
    """
    if not any(s.schema_name == RAW_ALL_BASES_SCHEMA and s.asset_key == RAW_ALL_BASES_ASSET for s in specs):
        return None
    coverage = native_raw_all_bases_coverage(
        native_sync_history(instance, dg.AssetKey(NATIVE_HOT_SYNC)),
        native_sync_history(instance, dg.AssetKey(NATIVE_WARM_COLD_SYNC)),
        native_sync_history(instance, dg.AssetKey(NATIVE_DAILY_RECONCILE)),
    )
    times[RAW_ALL_BASES_ASSET] = coverage
    return coverage


# --- Dagster-native per-base Airtable and per-database Orchard schemas ------------
#
# The native syncs create one schema per Airtable base (base_airtable_<base>) or
# Orchard database (base_orchard_<db>) at run time, so no static asset maps to
# them. Their freshness and table status come from the syncs' own state tables
# (warehouse_catalog.json "dynamic_schemas" names the same registries).
AIRTABLE_NATIVE_SYNC_TYPE = "airtable_sync"
ORCHARD_NATIVE_SYNC_TYPE = "orchard_sync"
AIRTABLE_NATIVE_PREFIX = "base_airtable_"
ORCHARD_NATIVE_PREFIX = "base_orchard_"
AIRTABLE_SYNC_STATE_TABLE = "ops.airtable_sync_state"
AIRTABLE_SYNC_TABLE_STATUS_TABLE = "ops.airtable_sync_table_status"
ORCHARD_SYNC_STATE_TABLE = "ops.orchard_sync_state"
ORCHARD_SYNC_TABLE_STATUS_TABLE = "ops.orchard_sync_table_status"

# Table sync statuses: NATIVE_STATUS_* near the top (the view DDL uses them).
# Statuses where a table should sync but does not: a schema change or a new
# table waits for a human review, or the table errors. Approvals are made
# outside this asset; freshness only reports them.
NATIVE_HELD_STATUSES: tuple[str, ...] = (
    NATIVE_STATUS_DRIFT_PAUSED,
    NATIVE_STATUS_PENDING_REVIEW,
    NATIVE_STATUS_ERROR,
)
_NATIVE_STATUS_ORDER: tuple[str, ...] = (
    NATIVE_STATUS_SYNCING,
    *NATIVE_HELD_STATUSES,
    NATIVE_STATUS_EXCLUDED,
)
_NATIVE_STATUS_MEANING: dict[str, str] = {
    NATIVE_STATUS_DRIFT_PAUSED: "schema changed, paused until reviewed",
    NATIVE_STATUS_PENDING_REVIEW: "new, waiting for first review",
    NATIVE_STATUS_ERROR: "sync error",
}

# Airtable: hot bases sync from airtable_hot_sync_sensor (every 120 s, hot
# interval 60 s); every other base from airtable_warm_cold_schedule (*/5, skip-if-
# running; a sweep takes ~7-8 min, so each base syncs about every 10-13 minutes,
# inside the 15-minute target). The daily reconcile covers all of them. Either kind
# is stale at twice that target: the warm/cold sweep also takes back any hot base
# the hot sync leaves unsynced for 10 minutes.
AIRTABLE_HOT_SCHEDULE = "airtable_hot_sync_sensor"
AIRTABLE_WARM_COLD_SCHEDULE = "airtable_warm_cold_schedule"
_AIRTABLE_HOT_CADENCE_MINUTES = 2
_AIRTABLE_HOT_STALE_MINUTES = 30
_AIRTABLE_WARM_COLD_CADENCE_MINUTES = 5
_AIRTABLE_WARM_COLD_STALE_MINUTES = 30

# Orchard: orchard_data_sync_sensor (every 120 s) syncs a database when its
# activity tier is due (SyncSettings defaults: hot 60 s, warm 300 s, cold
# 1800 s; repeated errors back off to at most the cold interval).
ORCHARD_SCHEDULE = "orchard_data_sync_sensor"
_ORCHARD_TIER_CADENCE_MINUTES: dict[str, int] = {"hot": 2, "warm": 5, "cold": 30}
_ORCHARD_STALE_MINUTES = 120


@dataclass(frozen=True)
class NativeSchemaState:
    """What a native sync's state tables say about one warehouse schema."""

    schema_name: str
    sync_type: str  # AIRTABLE_NATIVE_SYNC_TYPE | ORCHARD_NATIVE_SYNC_TYPE
    table_status_counts: Mapping[str, int]
    # The time the schema's syncing tables were last all brought up to date:
    # the oldest syncing table (Airtable) or the database's last clean sync
    # cycle (Orchard). None if one has never synced.
    last_synced_at: datetime | None
    # The newest sync of any of its tables, syncing or not.
    newest_synced_at: datetime | None = None
    consecutive_errors: int = 0
    tier: str | None = None  # Airtable: hot if any table is hot. Orchard: activity tier.


def _native_cadence(state: NativeSchemaState) -> tuple[str, int, int]:
    if state.sync_type == AIRTABLE_NATIVE_SYNC_TYPE:
        if state.tier == "hot":
            return AIRTABLE_HOT_SCHEDULE, _AIRTABLE_HOT_CADENCE_MINUTES, _AIRTABLE_HOT_STALE_MINUTES
        return (
            AIRTABLE_WARM_COLD_SCHEDULE,
            _AIRTABLE_WARM_COLD_CADENCE_MINUTES,
            _AIRTABLE_WARM_COLD_STALE_MINUTES,
        )
    cadence = _ORCHARD_TIER_CADENCE_MINUTES.get(state.tier or "", _ORCHARD_TIER_CADENCE_MINUTES["cold"])
    return ORCHARD_SCHEDULE, cadence, _ORCHARD_STALE_MINUTES


def _ordered_status_counts(counts: Mapping[str, int]) -> list[tuple[str, int]]:
    known = [(s, counts[s]) for s in _NATIVE_STATUS_ORDER if counts.get(s)]
    other = sorted((s, n) for s, n in counts.items() if s not in _NATIVE_STATUS_ORDER and n)
    return known + other


def native_sync_note(state: NativeSchemaState) -> str:
    """One line for readers: who syncs the schema and what each table is doing."""
    source = "Airtable base" if state.sync_type == AIRTABLE_NATIVE_SYNC_TYPE else "Orchard database"
    total = sum(state.table_status_counts.values())
    parts = []
    for status, count in _ordered_status_counts(state.table_status_counts):
        meaning = _NATIVE_STATUS_MEANING.get(status)
        parts.append(f"{count} {status}" + (f" ({meaning})" if meaning else ""))
    note = f"Native {source} sync, {total} table{'s' if total != 1 else ''}: " + (
        ", ".join(parts) if parts else "none"
    )
    if state.consecutive_errors > 0:
        note += f"; last {state.consecutive_errors} sync attempt(s) failed"
    return note + "."


def has_stopped_tables(spec: AssetFreshnessSpec) -> bool:
    """True if a native schema has drift_paused or error tables (they stopped updating)."""
    counts = dict(spec.table_status_counts or ())
    return counts.get(NATIVE_STATUS_DRIFT_PAUSED, 0) + counts.get(NATIVE_STATUS_ERROR, 0) > 0


def native_schema_spec(state: NativeSchemaState) -> tuple[AssetFreshnessSpec, datetime | None]:
    """The freshness row and sync time for one native Airtable or Orchard schema.

    - Any table syncing: tracked, judged by the syncing tables only.
    - No table syncing, but some held (drift_paused, pending_initial_review,
      error): paused. Nothing keeps the schema current until a review.
    - Every table excluded (or none known): untracked.
    """
    counts = state.table_status_counts
    syncing = counts.get(NATIVE_STATUS_SYNCING, 0)
    held = sum(counts.get(s, 0) for s in NATIVE_HELD_STATUSES)
    schedule_name, cadence, stale_after = _native_cadence(state)
    note = native_sync_note(state)
    reason = None
    if syncing > 0:
        tracking, synced_at = "tracked", state.last_synced_at
    elif held > 0:
        tracking, synced_at = "paused", state.newest_synced_at
    else:
        tracking, synced_at = "untracked", None
        reason = "Native sync enrolled this schema but no table in it is approved to sync"
    spec = AssetFreshnessSpec(
        schema_name=state.schema_name,
        asset_key=f"{state.sync_type}/{state.schema_name}",
        sync_type=state.sync_type,
        schedule_name=schedule_name,
        expected_cadence_minutes=cadence,
        stale_after_minutes=stale_after,
        tracking_status=tracking,
        untracked_reason=reason,
        table_status_counts=tuple(_ordered_status_counts(counts)),
        sync_note=note,
    )
    return spec, synced_at


def _regclass_exists(cur: Any, name: str) -> bool:
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (name,))
    return bool(cur.fetchone()[0])


def _like_prefix(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("_", "\\_").replace("%", "\\%") + "%"


def fetch_native_schema_states(cur: Any) -> list[NativeSchemaState]:
    """Read the native Airtable and Orchard state tables (read-only), one entry per schema.

    A state table that does not exist yet (the sync never ran) contributes nothing.
    """
    states: list[NativeSchemaState] = []

    if _regclass_exists(cur, AIRTABLE_SYNC_STATE_TABLE):
        has_status = _regclass_exists(cur, AIRTABLE_SYNC_TABLE_STATUS_TABLE)
        # A table with sync state but no status row yet was written by the data
        # sync, so it counts as syncing until the catalog sync classifies it.
        status_expr = f"COALESCE(ts.sync_status, '{NATIVE_STATUS_SYNCING}')" if has_status else f"'{NATIVE_STATUS_SYNCING}'"
        status_join = (
            f"LEFT JOIN {AIRTABLE_SYNC_TABLE_STATUS_TABLE} ts "
            "ON ts.base_id = s.base_id AND ts.table_id = s.table_id"
            if has_status
            else ""
        )
        cur.execute(
            f"""
            SELECT s.target_schema,
                   {status_expr} AS sync_status,
                   COUNT(*)::integer,
                   MIN(s.last_synced_at),
                   MAX(s.last_synced_at),
                   BOOL_OR(s.last_synced_at IS NULL),
                   MAX(s.consecutive_errors)::integer,
                   BOOL_OR(s.tier = 'hot')
            FROM {AIRTABLE_SYNC_STATE_TABLE} s
            {status_join}
            WHERE s.target_schema LIKE %s
            GROUP BY 1, 2
            """,
            (_like_prefix(AIRTABLE_NATIVE_PREFIX),),
        )
        by_schema: dict[str, list[tuple]] = {}
        for row in cur.fetchall():
            by_schema.setdefault(row[0], []).append(row[1:])
        for schema_name, rows in sorted(by_schema.items()):
            syncing = [r for r in rows if r[0] == NATIVE_STATUS_SYNCING]
            if syncing and not any(r[4] for r in syncing):
                last_synced = min(r[2] for r in syncing)
            else:
                last_synced = None
            states.append(
                NativeSchemaState(
                    schema_name=schema_name,
                    sync_type=AIRTABLE_NATIVE_SYNC_TYPE,
                    table_status_counts={r[0]: r[1] for r in rows},
                    last_synced_at=last_synced,
                    newest_synced_at=max((r[3] for r in rows if r[3] is not None), default=None),
                    consecutive_errors=max((r[5] or 0 for r in syncing), default=0),
                    tier="hot" if any(r[6] for r in rows) else "warm",
                )
            )

    orchard_counts: dict[str, dict[str, int]] = {}
    orchard_newest: dict[str, datetime | None] = {}
    if _regclass_exists(cur, ORCHARD_SYNC_TABLE_STATUS_TABLE):
        cur.execute(
            f"""
            SELECT target_schema, sync_status, COUNT(*)::integer, MAX(last_synced_at)
            FROM {ORCHARD_SYNC_TABLE_STATUS_TABLE}
            WHERE target_schema LIKE %s
            GROUP BY 1, 2
            """,
            (_like_prefix(ORCHARD_NATIVE_PREFIX),),
        )
        for schema_name, status, count, newest in cur.fetchall():
            orchard_counts.setdefault(schema_name, {})[status] = count
            if newest is not None:
                prev = orchard_newest.get(schema_name)
                orchard_newest[schema_name] = newest if prev is None else max(prev, newest)
    orchard_db: dict[str, tuple[str | None, datetime | None, int]] = {}
    if _regclass_exists(cur, ORCHARD_SYNC_STATE_TABLE):
        cur.execute(
            f"""
            SELECT target_schema, activity_tier, last_synced_at, consecutive_errors
            FROM {ORCHARD_SYNC_STATE_TABLE}
            WHERE target_schema LIKE %s
            """,
            (_like_prefix(ORCHARD_NATIVE_PREFIX),),
        )
        for schema_name, tier, synced, errors in cur.fetchall():
            orchard_db[schema_name] = (tier, synced, errors or 0)
    for schema_name in sorted(set(orchard_counts) | set(orchard_db)):
        tier, db_synced, errors = orchard_db.get(schema_name, (None, None, 0))
        states.append(
            NativeSchemaState(
                schema_name=schema_name,
                sync_type=ORCHARD_NATIVE_SYNC_TYPE,
                table_status_counts=orchard_counts.get(schema_name, {}),
                # A clean cycle brings every approved, syncing table up to date.
                last_synced_at=db_synced,
                newest_synced_at=orchard_newest.get(schema_name),
                consecutive_errors=errors,
                tier=tier,
            )
        )
    return states


def orchard_orphan_reasons(cur: Any) -> dict[str, str]:
    """Schema -> untracked reason for orphan ``base_orchard_*`` schemas (read-only).

    A superseded copy of an Orchard database names the schema the database syncs
    into now; one that needs review says why (orchard_sync/superseded.py). Inside
    a savepoint: if the check fails, the reasons stay generic and the rest of the
    freshness run carries on.
    """
    from orpheus_engine.defs.orchard_sync.superseded import find_orphan_schemas

    in_transaction = not getattr(cur.connection, "autocommit", False)
    if in_transaction:
        cur.execute("SAVEPOINT orchard_orphans")
    try:
        orphans = find_orphan_schemas(cur)
    except Exception:  # noqa: BLE001 - a reason string is not worth failing freshness
        if in_transaction:
            cur.execute("ROLLBACK TO SAVEPOINT orchard_orphans")
        logger.warning("Could not classify orphan Orchard schemas", exc_info=True)
        return {}
    if in_transaction:
        cur.execute("RELEASE SAVEPOINT orchard_orphans")
    return {o.schema_name: o.describe() for o in orphans}


def discover_warehouse_extra_specs(
    conn: Any,
    tracked_schemas: set[str],
) -> tuple[list[AssetFreshnessSpec], dict[str, datetime | None]]:
    """Inspect the warehouse Postgres read-only for:
    1. Native per-base Airtable and per-database Orchard schemas (their sync state tables),
    2. Live Fivetran schemas (LIVE_FIVETRAN_SCHEMAS: MAX(_fivetran_synced) over their tables), and
    3. Any remaining non-system schemas with tables, recorded explicitly as untracked.
    """
    extra_specs: list[AssetFreshnessSpec] = []
    extra_times: dict[str, datetime | None] = {}
    seen = set(tracked_schemas)

    with conn.cursor() as cur:
        # 1. Discover all non-system schemas that hold at least one table or view.
        cur.execute(
            """
            SELECT DISTINCT table_schema
            FROM information_schema.tables
            WHERE table_schema NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
              AND table_schema NOT LIKE 'pg_temp_%'
              AND table_schema NOT LIKE 'pg_toast_temp_%'
            ORDER BY table_schema
            """
        )
        all_schemas = [row[0] for row in cur.fetchall()]

        # 2. Live Fivetran schemas: newest _fivetran_synced over their tables.
        cur.execute(
            """
            SELECT c.table_schema, c.table_name
            FROM information_schema.columns c
            JOIN information_schema.tables t
              ON t.table_schema = c.table_schema AND t.table_name = c.table_name
            WHERE c.column_name = '_fivetran_synced'
              AND t.table_type = 'BASE TABLE'
              AND c.table_schema = ANY(%s)
            ORDER BY 1, 2
            """,
            (list(LIVE_FIVETRAN_SCHEMAS),),
        )
        live_fivetran_tables = [(row[0], row[1]) for row in cur.fetchall()]

        fivetran_schemas: dict[str, tuple[bool, datetime | None]] = {}
        if live_fivetran_tables:
            cur.execute(fivetran_synced_sql(live_fivetran_tables))
            for sch, last_sync in cur.fetchall():
                fivetran_schemas[sch] = (False, last_sync)

        # Also identify legacy Fivetran-created schemas via _fivetran_synced column.
        cur.execute(
            """
            SELECT DISTINCT table_schema
            FROM information_schema.columns
            WHERE column_name = '_fivetran_synced'
              AND table_schema NOT IN ('pg_catalog', 'information_schema')
            """
        )
        fivetran_synced_schemas = {row[0] for row in cur.fetchall()}

        native_states = fetch_native_schema_states(cur)
        orphan_reasons = orchard_orphan_reasons(cur)

    # Native schemas that hold tables get a row even if a Dagster asset also
    # writes there, so the rollup sees both writers.
    live_schemas = set(all_schemas)
    for state in native_states:
        if state.schema_name not in live_schemas:
            continue
        spec, synced_at = native_schema_spec(state)
        extra_specs.append(spec)
        if spec.tracking_status != "untracked":
            extra_times[spec.asset_key] = synced_at
        seen.add(state.schema_name)

    for schema_name in all_schemas:
        if schema_name in seen:
            continue
        if schema_name in fivetran_schemas:
            all_paused, last_sync = fivetran_schemas[schema_name]
            asset_key = f"fivetran/{schema_name}"
            if all_paused:
                extra_specs.append(
                    AssetFreshnessSpec(
                        schema_name=schema_name,
                        asset_key=asset_key,
                        sync_type="fivetran",
                        schedule_name="fivetran_paused",
                        expected_cadence_minutes=0,
                        stale_after_minutes=0,
                        tracking_status="untracked",
                        untracked_reason="Paused Fivetran connector (historical snapshot)",
                    )
                )
            else:
                extra_specs.append(
                    AssetFreshnessSpec(
                        schema_name=schema_name,
                        asset_key=asset_key,
                        sync_type="fivetran",
                        schedule_name="fivetran",
                        expected_cadence_minutes=_FIVETRAN_CADENCE_MINUTES,
                        stale_after_minutes=_FIVETRAN_STALE_MINUTES,
                        tracking_status="tracked",
                    )
                )
                extra_times[asset_key] = last_sync
            seen.add(schema_name)
        elif schema_name in fivetran_synced_schemas:
            extra_specs.append(
                AssetFreshnessSpec(
                    schema_name=schema_name,
                    asset_key=f"untracked/{schema_name}",
                    sync_type="untracked",
                    schedule_name="untracked",
                    expected_cadence_minutes=0,
                    stale_after_minutes=0,
                    tracking_status="untracked",
                    untracked_reason="Legacy Fivetran snapshot schema (connector paused or removed)",
                )
            )
            seen.add(schema_name)
        else:
            reason = _KNOWN_UNTRACKED_REASONS.get(schema_name) or orphan_reasons.get(
                schema_name,
                "Not tracked by a scheduled Dagster mirror or Fivetran connector (freshness unknown)",
            )
            extra_specs.append(
                AssetFreshnessSpec(
                    schema_name=schema_name,
                    asset_key=f"untracked/{schema_name}",
                    sync_type="untracked",
                    schedule_name="untracked",
                    expected_cadence_minutes=0,
                    stale_after_minutes=0,
                    tracking_status="untracked",
                    untracked_reason=reason,
                )
            )
            seen.add(schema_name)

    return extra_specs, extra_times


_DELETED_ROWS_CAVEAT = (
    "Freshness is the time of the last successful sync only. It does not show "
    "that the data is complete: incremental mirrors may keep rows that were "
    "deleted at the source."
)

# Agents find these through SQL alone: obj_description / col_description, or
# warehouse-mcp's describe_schema, which lists views with their view and column
# comments. So they explain how to read the views. They are part of the
# DDL hash, so changing them rebuilds the views.
FRESHNESS_VIEW_DESCRIPTIONS: dict[str, str] = {
    ASSET_FRESHNESS_VIEW: (
        "Sync freshness, one row per Dagster asset, per native Airtable base or "
        "Orchard database schema, and per untracked schema. "
        "Query this before trusting recent data. " + _DELETED_ROWS_CAVEAT
    ),
    FRESHNESS_VIEW: (
        "Sync freshness, one row per warehouse schema. The row shows the worst "
        "asset in the schema (worst_asset_key): one stale asset makes the schema "
        "stale. A native Airtable or Orchard schema whose tables all wait for a "
        "review is paused; one that still syncs some tables but has "
        "drift_paused or error tables is partially_paused and stale (see "
        "drift_paused_table_count, pending_review_table_count, "
        "error_table_count). Query this "
        "before trusting recent data; use "
        f"{ASSET_FRESHNESS_VIEW} for each asset. " + _DELETED_ROWS_CAVEAT
    ),
}

_SHARED_COLUMN_DESCRIPTIONS: dict[str, str] = {
    "schema_name": "Warehouse schema (Postgres namespace) the data lands in.",
    "sync_type": (
        "How the data arrives: sling, dlt, api, dbt, fivetran, airtable_sync "
        "(native per-base Airtable sync), orchard_sync (native per-database "
        "Orchard sync) or untracked."
    ),
    "schedule_name": (
        "Dagster schedule or sensor that runs the sync (materialize_all_assets, "
        "frequent_15min_schedule, airtable_warm_cold_schedule, "
        "orchard_data_sync_sensor, ...), or untracked."
    ),
    "last_synced_at": (
        "Time of the last successful sync (Dagster materialization, Fivetran "
        "sync, or for native Airtable/Orchard schemas the oldest syncing "
        "table's or the database's last clean sync). For a paused schema, its "
        "newest table sync. NULL if never synced or untracked."
    ),
    "age_hours": "Hours since last_synced_at, computed at query time. NULL if never synced or untracked.",
    "expected_cadence_minutes": "How often the schedule runs, in minutes (taken from its cron).",
    "stale_after_minutes": "Age in minutes after which the row is stale. Larger than the cadence, to allow for slow runs.",
    "is_stale": (
        "TRUE if older than stale_after_minutes, never synced, paused or "
        "partially_paused (status other than fresh). NULL for untracked."
    ),
    "status": (
        "fresh = synced within stale_after_minutes; stale = older than that; "
        "never_synced = tracked but no successful sync recorded; paused = a "
        "native Airtable or Orchard schema where no table syncs because each "
        "waits for a review (drift_paused, pending_initial_review) or errors, "
        "so its data is not kept current; partially_paused = a native schema "
        "whose syncing tables are fresh but where drift_paused or error tables "
        "(drift_paused_table_count, error_table_count) stopped updating, so "
        "those tables are out of date; untracked = no "
        "Dagster asset or live connector syncs it, so freshness is unknown "
        "(see untracked_reason)."
    ),
    "untracked_reason": "Why the schema is untracked (for example a paused Fivetran connector). NULL if tracked.",
    "drift_paused_table_count": (
        "Native Airtable/Orchard schemas only: tables whose source schema "
        "changed, so syncing stopped until a review. Their warehouse data is "
        "out of date; any makes the schema stale (partially_paused or paused). "
        "NULL for other schemas."
    ),
    "pending_review_table_count": (
        "Native Airtable/Orchard schemas only: new tables waiting for their "
        "first review. They were never copied, so they do not make the "
        "schema's existing data stale. NULL for other schemas."
    ),
    "error_table_count": (
        "Native Airtable/Orchard schemas only: tables whose sync is in error. "
        "They stopped updating; any makes the schema stale (partially_paused "
        "or paused). NULL for other schemas."
    ),
    "table_status_counts": (
        "Native Airtable/Orchard schemas only: number of tables per sync status "
        "(syncing, drift_paused, pending_initial_review, error, excluded) as "
        "JSON, e.g. {\"syncing\": 4, \"drift_paused\": 1}. Tables other than "
        "syncing are not updated. NULL for other schemas."
    ),
    "sync_note": (
        "Native Airtable/Orchard schemas only: a one-line summary of the "
        "schema's tables by sync status and any failing sync attempts. NULL "
        "for other schemas."
    ),
    "recorded_at": "When the warehouse_mirror_freshness asset last wrote this row (it runs every 15 minutes).",
}

FRESHNESS_COLUMN_DESCRIPTIONS: dict[str, dict[str, str]] = {
    ASSET_FRESHNESS_VIEW: {
        **_SHARED_COLUMN_DESCRIPTIONS,
        "asset_key": (
            "Dagster asset key (path joined with /), airtable_sync/<schema> or "
            "orchard_sync/<schema> for a native schema, or untracked/<schema> "
            "for an untracked schema."
        ),
        "tracking_status": (
            "tracked, paused (native schema with no table syncing while tables "
            "wait for review or error) or untracked. A tracked native schema "
            "with some drift_paused or error tables has status partially_paused."
        ),
    },
    FRESHNESS_VIEW: {
        **_SHARED_COLUMN_DESCRIPTIONS,
        "worst_asset_key": "The least fresh asset in the schema; its cadence and age fill this row.",
        "asset_count": "Number of tracked or paused assets that write to the schema.",
        "stale_asset_count": "Number of those assets that are not fresh (stale, never synced, paused or partially paused).",
        "last_synced_at": (
            "Oldest last successful sync across the schema's assets. NULL if any "
            "asset never synced, or the schema is untracked."
        ),
        "newest_synced_at": "Newest last successful sync across the schema's assets.",
        "age_hours": "Hours since the worst asset's last sync, computed at query time.",
        "is_stale": (
            "TRUE if any tracked asset in the schema is stale, never synced, "
            "paused or partially_paused (a drift_paused or error table). NULL "
            "for untracked."
        ),
    },
}


def _view_ddl_comment(view: str) -> str:
    payload = "\n".join(FRESHNESS_VIEW_DDL_STATEMENTS) + "\n" + repr(
        (sorted(FRESHNESS_VIEW_DESCRIPTIONS.items()),
         sorted((v, sorted(c.items())) for v, c in FRESHNESS_COLUMN_DESCRIPTIONS.items()))
    )
    digest = hashlib.sha256(payload.encode()).hexdigest()[:16]
    return (
        f"{FRESHNESS_VIEW_DESCRIPTIONS[view]} "
        f"Managed by Dagster asset warehouse_mirror_freshness (ddl {digest})."
    )


def _ensure_freshness_views(cur: Any) -> bool:
    """Rebuild the views only when their DDL or comments changed. Returns True if rebuilt.

    The comment on each view records a hash of the DDL and of the view and
    column descriptions that made it. Dropping and
    recreating (rather than CREATE OR REPLACE) lets a later change remove or
    reorder columns.
    """
    views = (ASSET_FRESHNESS_VIEW, FRESHNESS_VIEW)
    cur.execute(
        "SELECT obj_description(to_regclass(%s), 'pg_class'), "
        "obj_description(to_regclass(%s), 'pg_class')",
        views,
    )
    existing = cur.fetchone()
    if all(found == _view_ddl_comment(view) for found, view in zip(existing, views)):
        return False
    cur.execute(f"DROP VIEW IF EXISTS {FRESHNESS_VIEW}")
    cur.execute(f"DROP VIEW IF EXISTS {ASSET_FRESHNESS_VIEW}")
    for ddl in FRESHNESS_TABLE_UPGRADE_STATEMENTS:
        cur.execute(ddl)
    for ddl in FRESHNESS_VIEW_DDL_STATEMENTS:
        cur.execute(ddl)
    for view in views:
        for column, text in FRESHNESS_COLUMN_DESCRIPTIONS[view].items():
            cur.execute(f"COMMENT ON COLUMN {view}.{column} IS %s", (text,))
        # Written last: the hash comment marks a complete rebuild.
        cur.execute(f"COMMENT ON VIEW {view} IS %s", (_view_ddl_comment(view),))
    return True


def write_mirror_freshness(
    conn: Any,
    specs: Sequence[AssetFreshnessSpec],
    materializations: Mapping[str, datetime | None],
    recorded_at: datetime | None = None,
) -> int:
    """Create/update the freshness table and views atomically in one transaction."""
    now = recorded_at or datetime.now(timezone.utc)
    rows = [
        (
            spec.schema_name,
            spec.asset_key,
            spec.sync_type,
            spec.schedule_name,
            spec.expected_cadence_minutes,
            spec.stale_after_minutes,
            materializations.get(spec.asset_key),
            spec.tracking_status,
            spec.untracked_reason,
            now,
            None if spec.table_status_counts is None else json.dumps(dict(spec.table_status_counts)),
            spec.sync_note,
        )
        for spec in specs
    ]

    with conn.cursor() as cur:
        for ddl in FRESHNESS_DDL_STATEMENTS:
            cur.execute(ddl)
        _ensure_freshness_views(cur)
        cur.execute(f"DELETE FROM {FRESHNESS_TABLE}")
        cur.executemany(
            f"""
            INSERT INTO {FRESHNESS_TABLE} (
                schema_name,
                asset_key,
                sync_type,
                schedule_name,
                expected_cadence_minutes,
                stale_after_minutes,
                last_synced_at,
                tracking_status,
                untracked_reason,
                recorded_at,
                table_status_counts,
                sync_note
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s)
            """,
            rows,
        )
    conn.commit()
    return len(rows)


@dg.asset(
    name="warehouse_mirror_freshness",
    group_name="freshness",
    compute_kind="postgres",
)
def warehouse_mirror_freshness(context: AssetExecutionContext) -> Nothing:
    """Refresh ops.asset_sync_status and the marts_ops freshness views."""
    warehouse_url = os.getenv("WAREHOUSE_COOLIFY_URL")
    if not warehouse_url:
        raise ValueError("WAREHOUSE_COOLIFY_URL is required to update mirror freshness")

    specs = build_asset_specs()
    materializations = fetch_latest_materializations(context.instance, specs)
    raw_coverage = apply_raw_all_bases_coverage(context.instance, specs, materializations)
    context.log.info(
        f"{RAW_ALL_BASES_SCHEMA} last fully covered by the Airtable sync at {raw_coverage}."
    )
    recorded_at = datetime.now(timezone.utc)

    conn = psycopg2.connect(warehouse_url, options=_WAREHOUSE_CONNECT_OPTIONS)
    try:
        tracked_schemas = {s.schema_name for s in specs}
        extra_specs, extra_times = discover_warehouse_extra_specs(conn, tracked_schemas)
        all_specs = list(specs) + extra_specs
        all_times = {**materializations, **extra_times}
        count = write_mirror_freshness(conn, all_specs, all_times, recorded_at=recorded_at)
    finally:
        conn.close()

    tracked_only = [s for s in all_specs if s.tracking_status == "tracked"]
    stale_count = sum(
        1
        for spec in tracked_only
        if all_times.get(spec.asset_key) is None
        or (recorded_at - all_times[spec.asset_key]).total_seconds()
        > spec.stale_after_minutes * 60
        or has_stopped_tables(spec)
    )
    untracked_count = sum(1 for s in all_specs if s.tracking_status == "untracked")
    paused_count = sum(1 for s in all_specs if s.tracking_status == "paused")
    native_count = sum(
        1 for s in all_specs if s.sync_type in (AIRTABLE_NATIVE_SYNC_TYPE, ORCHARD_NATIVE_SYNC_TYPE)
    )
    context.log.info(
        "Updated %s and %s with %d rows (%d tracked assets, %d stale, %d paused, "
        "%d untracked schemas; %d native Airtable/Orchard schemas)",
        ASSET_FRESHNESS_VIEW,
        FRESHNESS_VIEW,
        count,
        len(tracked_only),
        stale_count,
        paused_count,
        untracked_count,
        native_count,
    )
    context.add_output_metadata(
        {
            "row_count": count,
            "tracked_asset_count": len(tracked_only),
            "stale_asset_count": stale_count,
            "untracked_schema_count": untracked_count,
            "paused_schema_count": paused_count,
            "native_schema_count": native_count,
            "view": FRESHNESS_VIEW,
            "asset_view": ASSET_FRESHNESS_VIEW,
        }
    )
    return None


defs = dg.Definitions(assets=[warehouse_mirror_freshness])
