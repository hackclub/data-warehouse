"""Read the detectors' inputs from a Dagster instance and the warehouse.

Every read here is read-only and bounded: run history covers the lookback
window, step failures are read only for the failed runs the job check can
report, and each warehouse query has a statement timeout (set by the caller's
session) and reads only sync bookkeeping and catalog statistics, never row
data.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping

import dagster as dg
import polars as pl

from orpheus_engine import warehouse_catalog as wc
from orpheus_engine.defs.integrity import checks
from orpheus_engine.defs.integrity.checks import (
    AIRTABLE_TABLES_SCHEMA,
    CHUNK_PROGRESS_SCHEMA,
    FRESHNESS_SCHEMA,
    LIVE_SCHEMAS_SCHEMA,
    MATERIALIZATIONS_SCHEMA,
    ORCHARD_DATABASES_SCHEMA,
    ORCHARD_TABLES_SCHEMA,
    PERMISSION_SYNCS_SCHEMA,
    RUNS_SCHEMA,
    STEP_FAILURES_SCHEMA,
    CatalogEntry,
    Thresholds,
    frame,
)

# Upper bounds so one check can never read the whole history.
MAX_RUNS = 5_000
MAX_FAILED_RUNS_FOR_STEPS = 400
MATERIALIZATIONS_PER_ASSET = 20


def _ts(value: float | None) -> datetime | None:
    return datetime.fromtimestamp(value, tz=timezone.utc) if value is not None else None


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


# ---------------------------------------------------------------------------
# Dagster
# ---------------------------------------------------------------------------


def collect_runs(instance: dg.DagsterInstance, *, now: datetime, thresholds: Thresholds) -> pl.DataFrame:
    records = instance.get_run_records(
        filters=dg.RunsFilter(
            statuses=[dg.DagsterRunStatus.SUCCESS, dg.DagsterRunStatus.FAILURE],
            updated_after=now - thresholds.failure_lookback,
        ),
        limit=MAX_RUNS,
    )
    rows = []
    for record in records:
        run = record.dagster_run
        rows.append(
            {
                "run_id": run.run_id,
                "job_name": run.job_name,
                "status": run.status.value,
                "root_run_id": run.tags.get("dagster/root_run_id"),
                "ended_at": _ts(record.end_time) or _utc(record.update_timestamp),
            }
        )
    return frame(rows, RUNS_SCHEMA)


def _deepest_message(error: Any) -> str:
    """The innermost cause's message: Dagster wraps the real error two levels down."""
    message = ""
    seen = 0
    while error is not None and seen < 10:
        if getattr(error, "message", None):
            message = error.message
        error = getattr(error, "cause", None)
        seen += 1
    return message


def failed_runs_to_explain(runs: pl.DataFrame, thresholds: Thresholds) -> list[str]:
    """The failed runs among each job's latest attempts: the only ones a finding can cite."""
    attempts = checks.job_attempts(runs)
    latest = attempts.group_by("job_name", maintain_order=True).head(thresholds.flap_window_runs)
    failed = latest.filter(pl.col("status") == "FAILURE").sort("ended_at", descending=True)
    return failed["run_id"].head(MAX_FAILED_RUNS_FOR_STEPS).to_list()


def collect_step_failures(instance: dg.DagsterInstance, run_ids: list[str]) -> pl.DataFrame:
    rows = []
    for run_id in run_ids:
        for entry in instance.all_logs(run_id, of_type=dg.DagsterEventType.STEP_FAILURE):
            event = entry.dagster_event
            data = event.step_failure_data if event is not None else None
            rows.append(
                {
                    "run_id": run_id,
                    "step_key": entry.step_key or (event.step_key if event else None),
                    "error": _deepest_message(data.error if data else None),
                    "at": _ts(entry.timestamp),
                }
            )
    return frame(rows, STEP_FAILURES_SCHEMA)


def _meta(metadata: Mapping[str, Any], name: str) -> Any:
    entry = metadata.get(name)
    return getattr(entry, "value", entry)


def materialization_row(asset_key: str, run_id: str, timestamp: float, metadata: Mapping[str, Any]) -> dict:
    row: dict[str, Any] = {
        "asset_key": asset_key,
        "run_id": run_id,
        "at": _ts(timestamp),
        "skipped": _meta(metadata, "skipped") is True,
        "status": _meta(metadata, "status"),
    }
    for name in MATERIALIZATIONS_SCHEMA:
        if MATERIALIZATIONS_SCHEMA[name] == pl.Int64:
            value = _meta(metadata, name)
            row[name] = int(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None
    if row["status"] is not None and not isinstance(row["status"], str):
        row["status"] = str(row["status"])
    return row


def collect_native_materializations(instance: dg.DagsterInstance) -> pl.DataFrame:
    rows = []
    for name in checks.NATIVE_SYNC_ASSETS:
        result = instance.fetch_materializations(dg.AssetKey(name), limit=MATERIALIZATIONS_PER_ASSET)
        for record in result.records:
            materialization = record.asset_materialization
            metadata = materialization.metadata if materialization else {}
            rows.append(materialization_row(name, record.run_id, record.timestamp, metadata))
    return frame(rows, MATERIALIZATIONS_SCHEMA)


# ---------------------------------------------------------------------------
# Warehouse
# ---------------------------------------------------------------------------


def _exists(cur: Any, relation: str) -> bool:
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (relation,))
    return bool(cur.fetchone()[0])


def _query(cur: Any, sql: str, schema: Mapping[str, pl.DataType], params: tuple = ()) -> pl.DataFrame:
    cur.execute(sql, params)
    names = [d[0] for d in cur.description]
    return frame([dict(zip(names, row)) for row in cur.fetchall()], schema)


FRESHNESS_SQL = """
SELECT schema_name, asset_key, sync_type, schedule_name, status, untracked_reason,
       last_synced_at, age_hours::float8 AS age_hours, stale_after_minutes::bigint AS stale_after_minutes,
       recorded_at
FROM marts_ops.asset_freshness
"""

AIRTABLE_TABLES_SQL = """
SELECT t.base_id, t.table_id, coalesce(s.target_schema, t.base_id) AS target_schema, t.sync_status,
       s.first_seen_at, s.last_synced_at, s.last_reconciled_at,
       s.consecutive_errors::bigint AS consecutive_errors, t.drift_detected_at, t.updated_at AS status_updated_at
FROM ops.airtable_sync_table_status t
LEFT JOIN ops.airtable_sync_state s USING (base_id, table_id)
"""

ORCHARD_TABLES_SQL = """
SELECT st.database_id, st.target_schema, st.source_schema || '.' || st.table_name AS table_name, st.sync_status,
       ts.last_synced_at, ts.last_reconciled_at, st.drift_detected_at, st.updated_at AS status_updated_at
FROM ops.orchard_sync_table_status st
LEFT JOIN ops.orchard_table_sync_state ts USING (database_id, source_schema, table_name)
"""

ORCHARD_DATABASES_SQL = """
SELECT database_id, target_schema, consecutive_errors::bigint AS consecutive_errors, last_error
FROM ops.orchard_sync_state
"""

CHUNK_PROGRESS_SQL = """
SELECT database_id, source_schema || '.' || table_name AS table_name, updated_at
FROM ops.orchard_chunked_copy_progress
"""

# The newest full (unscoped) ok run per permission sync source (bounded: one row per source).
PERMISSION_SYNCS_SQL = """
SELECT source_system, max(finished_at) AS last_ok_at
FROM ops.permission_sync_runs
WHERE status = 'ok' AND finished_at IS NOT NULL AND org_scope IS NULL
GROUP BY source_system
"""

# Catalog statistics only: relation counts and planner row estimates, no data reads.
LIVE_SCHEMAS_SQL = """
SELECT n.nspname AS schema_name,
       count(c.oid) FILTER (WHERE c.relkind IN ('r', 'p'))::bigint AS table_count,
       count(c.oid)::bigint AS relation_count,
       coalesce(sum(greatest(c.reltuples, coalesce(s.n_live_tup, 0), 0))
                FILTER (WHERE c.relkind IN ('r', 'p')), 0)::bigint AS row_estimate
FROM pg_namespace n
LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
LEFT JOIN pg_stat_all_tables s ON s.relid = c.oid
WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
GROUP BY n.nspname
"""


@dataclass(frozen=True)
class WarehouseInputs:
    freshness: pl.DataFrame
    airtable_tables: pl.DataFrame
    orchard_tables: pl.DataFrame
    orchard_databases: pl.DataFrame
    chunk_progress: pl.DataFrame
    live_schemas: pl.DataFrame
    registered_dynamic: frozenset[str]
    # Empty (so both sources read as stale) when ops.permission_sync_runs is missing.
    permission_syncs: pl.DataFrame = field(default_factory=lambda: checks.empty(PERMISSION_SYNCS_SCHEMA))


def _optional(cur: Any, relation: str, sql: str, schema: Mapping[str, pl.DataType]) -> pl.DataFrame:
    if not _exists(cur, relation):
        return checks.empty(schema)
    return _query(cur, sql, schema)


def registered_dynamic_schemas(cur: Any) -> frozenset[str]:
    names: set[str] = set()
    for family in wc.dynamic_schema_families():
        for registry in family.registries:
            if not _exists(cur, registry.table):
                continue
            schema_name, table_name = registry.table.split(".", 1)
            cur.execute(
                f'SELECT DISTINCT "{registry.column}" FROM "{schema_name}"."{table_name}" '
                f'WHERE "{registry.column}" LIKE %s',
                (family.prefix.replace("_", r"\_") + "%",),
            )
            names.update(row[0] for row in cur.fetchall() if row[0])
    return frozenset(names)


def collect_warehouse(conn: Any) -> WarehouseInputs:
    with conn.cursor() as cur:
        inputs = WarehouseInputs(
            freshness=_optional(cur, "marts_ops.asset_freshness", FRESHNESS_SQL, FRESHNESS_SCHEMA),
            airtable_tables=_optional(cur, "ops.airtable_sync_table_status", AIRTABLE_TABLES_SQL, AIRTABLE_TABLES_SCHEMA),
            orchard_tables=_optional(cur, "ops.orchard_sync_table_status", ORCHARD_TABLES_SQL, ORCHARD_TABLES_SCHEMA),
            orchard_databases=_optional(cur, "ops.orchard_sync_state", ORCHARD_DATABASES_SQL, ORCHARD_DATABASES_SCHEMA),
            chunk_progress=_optional(cur, "ops.orchard_chunked_copy_progress", CHUNK_PROGRESS_SQL, CHUNK_PROGRESS_SCHEMA),
            live_schemas=_query(cur, LIVE_SCHEMAS_SQL, LIVE_SCHEMAS_SCHEMA),
            registered_dynamic=registered_dynamic_schemas(cur),
            permission_syncs=_optional(cur, "ops.permission_sync_runs", PERMISSION_SYNCS_SQL, PERMISSION_SYNCS_SCHEMA),
        )
    conn.commit()
    return inputs


def catalog_entries() -> tuple[list[CatalogEntry], list[str]]:
    entries = [CatalogEntry(s.name, s.layer, s.status, s.source) for s in wc.load_schemas()]
    prefixes = [family.prefix for family in wc.dynamic_schema_families()]
    return entries, prefixes
