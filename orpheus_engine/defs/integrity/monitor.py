"""Run every integrity check once: collect inputs, detect, and report what was scanned.

Used by the Dagster job and by ``scripts/warehouse_integrity_check.py`` (the
read-only dry run), so both run the same code. One area's failure (a missing
table, a timeout) becomes a finding for that area instead of hiding the others.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

import dagster as dg

from orpheus_engine.defs.integrity import alerts, checks, collect
from orpheus_engine.defs.integrity.checks import DEFAULT_THRESHOLDS, Thresholds
from orpheus_engine.defs.integrity.findings import (
    AREA_JOB_FAILURES,
    AREA_RECONCILIATION,
    AREA_SOURCE_COVERAGE,
    AREA_STALE_MODELS,
    CRITICAL,
    Finding,
)

MONITOR_JOB_NAME = "warehouse_integrity_monitor_job"
# Its own failures are how it announces criticals; never count them as job failures.
IGNORED_JOBS = (MONITOR_JOB_NAME,)

# Warehouse session limits: never queue behind a sync's lock or run away.
WAREHOUSE_SESSION_OPTIONS = "-c lock_timeout=5000 -c statement_timeout=120000 -c default_transaction_read_only=on"


@dataclass
class MonitorResult:
    findings: list[Finding] = field(default_factory=list)
    scanned: dict[str, int] = field(default_factory=dict)
    seconds: dict[str, float] = field(default_factory=dict)


def _check_error(area: str, exc: BaseException) -> Finding:
    # Only the exception type: driver messages can carry hosts and logins.
    return Finding(
        check=f"{area}.{alerts.CHECK_ERROR}",
        subject=area,
        severity=CRITICAL,
        summary=f"The {area} integrity check could not run ({type(exc).__name__})",
        remediation=(
            f"Read the {MONITOR_JOB_NAME} run log for the traceback. Until this is fixed, {area} problems go "
            "unreported."
        ),
        details={"error_type": type(exc).__name__},
    )


def _timed(result: MonitorResult, area: str, fn: Callable[[], list[Finding]], log: Any) -> None:
    started = time.monotonic()
    try:
        result.findings.extend(fn())
    except Exception as exc:  # noqa: BLE001 - reported as a finding below
        if log is not None:
            log.exception(f"Integrity check {area} failed")
        result.findings.append(_check_error(area, exc))
    finally:
        result.seconds[area] = round(time.monotonic() - started, 2)


def evaluate(
    instance: dg.DagsterInstance,
    warehouse_conn: Any,
    *,
    now: datetime,
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
    log: Any = None,
) -> MonitorResult:
    result = MonitorResult()
    state: dict[str, Any] = {}

    def job_failures() -> list[Finding]:
        runs = collect.collect_runs(instance, now=now, thresholds=thresholds)
        steps = collect.collect_step_failures(instance, collect.failed_runs_to_explain(runs, thresholds))
        result.scanned["runs"] = runs.height
        result.scanned["step_failures"] = steps.height
        return checks.detect_repeated_job_failures(
            runs, steps, now=now, thresholds=thresholds, ignore_jobs=IGNORED_JOBS
        )

    def warehouse() -> collect.WarehouseInputs:
        if "warehouse" not in state:
            state["warehouse"] = collect.collect_warehouse(warehouse_conn)
            inputs = state["warehouse"]
            result.scanned.update(
                freshness_rows=inputs.freshness.height,
                airtable_tables=inputs.airtable_tables.height,
                orchard_tables=inputs.orchard_tables.height,
                orchard_databases=inputs.orchard_databases.height,
                live_schemas=inputs.live_schemas.height,
                permission_sync_sources=inputs.permission_syncs.height,
            )
        return state["warehouse"]

    def reconciliation() -> list[Finding]:
        materializations = collect.collect_native_materializations(instance)
        result.scanned["native_materializations"] = materializations.height
        inputs = warehouse()
        return checks.detect_incomplete_native_runs(
            materializations, now=now, thresholds=thresholds
        ) + checks.detect_reconcile_backlog(
            inputs.airtable_tables,
            inputs.orchard_tables,
            inputs.orchard_databases,
            inputs.chunk_progress,
            now=now,
            thresholds=thresholds,
        ) + checks.detect_stale_permission_syncs(inputs.permission_syncs, now=now, thresholds=thresholds)

    def stale_models() -> list[Finding]:
        return checks.detect_stale_reporting_models(warehouse().freshness, now=now, thresholds=thresholds)

    def source_coverage() -> list[Finding]:
        inputs = warehouse()
        catalog, prefixes = collect.catalog_entries()
        result.scanned["catalog_schemas"] = len(catalog)
        return checks.detect_missing_source_coverage(
            catalog,
            prefixes,
            inputs.registered_dynamic,
            inputs.live_schemas,
            inputs.freshness,
            inputs.airtable_tables,
            inputs.orchard_tables,
            now=now,
            thresholds=thresholds,
        )

    _timed(result, AREA_JOB_FAILURES, job_failures, log)
    _timed(result, AREA_RECONCILIATION, reconciliation, log)
    _timed(result, AREA_STALE_MODELS, stale_models, log)
    _timed(result, AREA_SOURCE_COVERAGE, source_coverage, log)
    return result
