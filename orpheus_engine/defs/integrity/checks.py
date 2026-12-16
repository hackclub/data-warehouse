"""The integrity detectors: pure functions from Polars frames to findings.

Each detector takes frames shaped like the ``*_SCHEMA`` constants below (the
collectors in ``collect`` build them from Dagster and the warehouse; the tests
build them by hand) and the current time, and returns :class:`Finding` objects.
Nothing here does I/O, so the Dagster job and the read-only dry-run script run
exactly the same logic.

The four areas:

``job_failures``
    A job whose latest runs keep failing (a streak), or that fails about half
    the time (flapping). Retries of one run count once: a run and its automatic
    retries are one attempt, judged by the last of them. Canceled runs (a
    deploy cancels every run in flight) are not failures.
``reconciliation``
    Syncs that report success without finishing the job: Dagster-native syncs
    whose runs keep skipping (lock held, config missing) or succeed with
    locked, errored or deferred tables or a tripped delete circuit breaker; and
    sync state whose per-table reconcile clock has fallen behind, or whose
    errors keep repeating, even though every run is green; and an Orchard or
    Airtable permission sync with no ``ok`` run in the window scoped access
    needs (the access reconcile stops until it recovers).
``stale_models``
    dbt reporting models (``derived_*`` tables and their ``marts_*`` views)
    whose last successful build is past their schedule's stale window, and the
    freshness snapshot that every freshness view reads.
``source_coverage``
    Catalog schemas missing from the warehouse or with no data, data-layer
    schemas the catalog does not know, schemas no sync keeps fresh, declared
    syncs that never ran, and native-sync tables held for review for days.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Iterable, Mapping, Sequence

import polars as pl

from orpheus_engine.defs.integrity.findings import (
    CRITICAL,
    MAX_SAMPLE,
    WARNING,
    Finding,
    error_headline,
)
from orpheus_engine.defs.warehouse_access.reconcile import PERMISSION_SYNC_MAX_AGE, UPSTREAM_SOURCES

UTC_DT = pl.Datetime("us", "UTC")

RUNS_SCHEMA = {
    "run_id": pl.Utf8,
    "job_name": pl.Utf8,
    "status": pl.Utf8,  # SUCCESS or FAILURE (terminal, not canceled)
    "root_run_id": pl.Utf8,  # the first run of a retry chain; the run itself if none
    "ended_at": UTC_DT,
}
STEP_FAILURES_SCHEMA = {
    "run_id": pl.Utf8,
    "step_key": pl.Utf8,
    "error": pl.Utf8,
    "at": UTC_DT,
}
# One row per successful materialization of a Dagster-native sync asset, newest first.
MATERIALIZATIONS_SCHEMA = {
    "asset_key": pl.Utf8,
    "run_id": pl.Utf8,
    "at": UTC_DT,
    "skipped": pl.Boolean,
    "status": pl.Utf8,
    "tables_errored": pl.Int64,
    "tables_skipped_locked": pl.Int64,
    "bases_deferred": pl.Int64,
    "tables_deferred": pl.Int64,
    "circuit_breakers_tripped": pl.Int64,
    "targets_locked": pl.Int64,
}
FRESHNESS_SCHEMA = {
    "schema_name": pl.Utf8,
    "asset_key": pl.Utf8,
    "sync_type": pl.Utf8,
    "schedule_name": pl.Utf8,
    "status": pl.Utf8,
    "untracked_reason": pl.Utf8,
    "last_synced_at": UTC_DT,
    "age_hours": pl.Float64,
    "stale_after_minutes": pl.Int64,
    "recorded_at": UTC_DT,
}
AIRTABLE_TABLES_SCHEMA = {
    "base_id": pl.Utf8,
    "table_id": pl.Utf8,
    "target_schema": pl.Utf8,
    "sync_status": pl.Utf8,
    "first_seen_at": UTC_DT,
    "last_synced_at": UTC_DT,
    "last_reconciled_at": UTC_DT,
    "consecutive_errors": pl.Int64,
    "drift_detected_at": UTC_DT,
    "status_updated_at": UTC_DT,
}
ORCHARD_TABLES_SCHEMA = {
    "database_id": pl.Utf8,
    "target_schema": pl.Utf8,
    "table_name": pl.Utf8,
    "sync_status": pl.Utf8,
    "last_synced_at": UTC_DT,
    "last_reconciled_at": UTC_DT,
    "drift_detected_at": UTC_DT,
    "status_updated_at": UTC_DT,
}
ORCHARD_DATABASES_SCHEMA = {
    "database_id": pl.Utf8,
    "target_schema": pl.Utf8,
    "consecutive_errors": pl.Int64,
    "last_error": pl.Utf8,
}
CHUNK_PROGRESS_SCHEMA = {
    "database_id": pl.Utf8,
    "table_name": pl.Utf8,
    "updated_at": UTC_DT,
}
# One row per permission sync source: when its newest ``ok`` run finished.
PERMISSION_SYNCS_SCHEMA = {
    "source_system": pl.Utf8,
    "last_ok_at": UTC_DT,
}
LIVE_SCHEMAS_SCHEMA = {
    "schema_name": pl.Utf8,
    "table_count": pl.Int64,  # ordinary and partitioned tables
    "relation_count": pl.Int64,  # tables, views, materialized views, foreign tables
    "row_estimate": pl.Int64,  # sum over tables of max(reltuples, n_live_tup)
}


def empty(schema: Mapping[str, pl.DataType]) -> pl.DataFrame:
    return pl.DataFrame(schema=schema)


def frame(rows: Sequence[Mapping[str, object]], schema: Mapping[str, pl.DataType]) -> pl.DataFrame:
    """A frame with exactly ``schema``'s columns; missing keys are null."""
    if not rows:
        return empty(schema)
    return pl.DataFrame([{k: row.get(k) for k in schema} for row in rows], schema=schema, orient="row")


@dataclass(frozen=True)
class Thresholds:
    # job_failures
    failure_lookback: timedelta = timedelta(days=3)
    streak_warning: int = 3
    streak_critical: int = 6
    # A streak of streak_warning or more with no success for this long is critical.
    no_success_critical: timedelta = timedelta(hours=24)
    flap_window_runs: int = 12
    flap_min_runs: int = 6
    flap_failure_ratio: float = 0.5
    # reconciliation
    skipped_streak: int = 3
    incomplete_streak: int = 3
    # Both syncs reconcile every table at least once a day (reconcile_interval_s);
    # alert when a table's clock is two intervals behind.
    reconcile_overdue: timedelta = timedelta(hours=48)
    reconcile_overdue_critical: timedelta = timedelta(days=7)
    persistent_errors: int = 3
    chunked_copy_stalled: timedelta = timedelta(hours=24)
    # Past this, warehouse_access_reconcile_job refuses to run (the same constant).
    permission_sync_stale: timedelta = PERMISSION_SYNC_MAX_AGE
    # stale_models
    model_stale_critical: timedelta = timedelta(hours=48)
    freshness_snapshot_stale: timedelta = timedelta(hours=1)
    # source_coverage
    review_overdue: timedelta = timedelta(days=3)


DEFAULT_THRESHOLDS = Thresholds()


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _hours(delta: timedelta) -> float:
    return round(delta.total_seconds() / 3600, 1)


def _sample(values: Iterable[object], limit: int = MAX_SAMPLE) -> list[str]:
    out: list[str] = []
    for value in values:
        if value is None:
            continue
        text = str(value)
        if text not in out:
            out.append(text)
        if len(out) >= limit:
            break
    return out


# ---------------------------------------------------------------------------
# 1. Repeated Dagster job failures
# ---------------------------------------------------------------------------


def job_attempts(runs: pl.DataFrame) -> pl.DataFrame:
    """One row per attempt (a run plus its retries), judged by its last run."""
    if runs.is_empty():
        return pl.DataFrame(
            schema={"job_name": pl.Utf8, "root_run_id": pl.Utf8, "run_id": pl.Utf8, "status": pl.Utf8, "ended_at": UTC_DT}
        )
    return (
        runs.filter(pl.col("status").is_in(["SUCCESS", "FAILURE"]) & pl.col("ended_at").is_not_null())
        .with_columns(pl.coalesce("root_run_id", "run_id").alias("root_run_id"))
        .sort("ended_at")
        .group_by("job_name", "root_run_id")
        .agg(pl.col("run_id").last(), pl.col("status").last(), pl.col("ended_at").last())
        .sort(["job_name", "ended_at"], descending=[False, True])
    )


def detect_repeated_job_failures(
    runs: pl.DataFrame,
    step_failures: pl.DataFrame,
    *,
    now: datetime,
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
    ignore_jobs: Iterable[str] = (),
) -> list[Finding]:
    ignored = set(ignore_jobs)
    attempts = job_attempts(runs.filter(~pl.col("job_name").is_in(list(ignored))) if ignored else runs)
    findings: list[Finding] = []
    for (job_name,), group in attempts.group_by("job_name", maintain_order=True):
        statuses = group["status"].to_list()  # newest first
        streak = 0
        for status in statuses:
            if status != "FAILURE":
                break
            streak += 1
        successes = group.filter(pl.col("status") == "SUCCESS")
        last_success = successes["ended_at"].max() if successes.height else None
        failed = group.filter(pl.col("status") == "FAILURE")
        last_failure = failed["ended_at"].max() if failed.height else None
        recent = statuses[: thresholds.flap_window_runs]
        recent_failures = sum(1 for s in recent if s == "FAILURE")

        if streak >= thresholds.streak_warning:
            failing_runs = group.head(streak)["run_id"].to_list()
            since_success = (now - last_success) if last_success is not None else None
            critical = streak >= thresholds.streak_critical or (
                since_success is None or since_success >= thresholds.no_success_critical
            )
            check = "job_failures.repeated"
            summary = (
                f"{job_name} failed its last {streak} run(s)"
                + (
                    f"; last success {_hours(since_success)} h ago"
                    if since_success is not None
                    else "; no success in the lookback window"
                )
            )
        elif len(recent) >= thresholds.flap_min_runs and recent_failures / len(recent) >= thresholds.flap_failure_ratio:
            failing_runs = group.head(len(recent)).filter(pl.col("status") == "FAILURE")["run_id"].to_list()
            critical = False
            check = "job_failures.flapping"
            summary = f"{job_name} failed {recent_failures} of its last {len(recent)} runs"
        else:
            continue

        steps = step_failures.filter(pl.col("run_id").is_in(failing_runs))
        failing_steps = (
            steps.group_by("step_key").agg(pl.len().alias("failures"), pl.col("at").max().alias("last"))
            .sort(["failures", "last"], descending=True)
            .head(MAX_SAMPLE)
        )
        latest_error = steps.sort("at", descending=True)["error"].head(1).to_list()
        details = {
            "job": job_name,
            "failure_streak": streak,
            "failures_in_window": int(failed.height),
            "attempts_in_window": int(group.height),
            "last_success_at": _iso(last_success),
            "last_failure_at": _iso(last_failure),
            "latest_failed_run_id": failing_runs[0] if failing_runs else None,
            "failing_steps": [
                {"step": row["step_key"], "failures": int(row["failures"])} for row in failing_steps.iter_rows(named=True)
            ],
            "latest_error": error_headline(latest_error[0]) if latest_error else "",
        }
        if details["failing_steps"]:
            top = details["failing_steps"][0]["step"]
            summary += f"; top failing step {top}"
        step_hint = details["failing_steps"][0]["step"] if details["failing_steps"] else "<asset key>"
        findings.append(
            Finding(
                check=check,
                subject=job_name,
                severity=CRITICAL if critical else WARNING,
                summary=summary,
                remediation=(
                    f"Open run {details['latest_failed_run_id']} in Dagster and read the failing step's cause chain "
                    "(the real error is two causes down). Fix the step, deploy, then verify with "
                    f"`bin/warehouse-smoke --reason \"<why>\" run --job {job_name} --asset {step_hint}`."
                ),
                details=details,
            )
        )
    return findings


# ---------------------------------------------------------------------------
# 2. Incomplete reconciliation behind successful runs
# ---------------------------------------------------------------------------

# Dagster-native sync assets whose metadata reports how much of the work a
# successful run actually did.
NATIVE_SYNC_ASSETS = (
    "airtable_hot_sync",
    "airtable_warm_cold_sync",
    "airtable_daily_reconcile",
    "orchard_data_sync",
)
# Counters in a successful run's metadata that mean "not everything was done".
_INCOMPLETE_COUNTERS = (
    "tables_errored",
    "tables_skipped_locked",
    "circuit_breakers_tripped",
    "targets_locked",
)


def _leading_streak(values: Sequence[bool]) -> int:
    streak = 0
    for value in values:
        if not value:
            break
        streak += 1
    return streak


def detect_incomplete_native_runs(
    materializations: pl.DataFrame,
    *,
    now: datetime,
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
) -> list[Finding]:
    """Successful native-sync runs that kept skipping, or kept leaving work undone."""
    findings: list[Finding] = []
    if materializations.is_empty():
        return findings
    for (asset_key,), group in materializations.sort("at", descending=True).group_by("asset_key", maintain_order=True):
        skipped = group["skipped"].fill_null(False).to_list()
        skip_streak = _leading_streak(skipped)
        if skip_streak >= thresholds.skipped_streak:
            last_real = group.filter(~pl.col("skipped").fill_null(False))["at"].max()
            findings.append(
                Finding(
                    check="reconciliation.skipped_runs",
                    subject=asset_key,
                    severity=WARNING,
                    summary=(
                        f"{asset_key}: last {skip_streak} successful run(s) skipped without syncing"
                        + (f"; last real run {_hours(now - last_real)} h ago" if last_real else "")
                    ),
                    remediation=(
                        f"Read the `reason` metadata of {asset_key}'s latest materialization in Dagster: a held "
                        "advisory lock means an earlier cycle is still running or stuck (check the warehouse's "
                        "pg_stat_activity); missing configuration means an environment variable is unset in Coolify."
                    ),
                    details={"asset": asset_key, "skipped_streak": skip_streak, "last_real_run_at": _iso(last_real)},
                )
            )
            continue

        real = group.filter(~pl.col("skipped").fill_null(False))
        if real.is_empty():
            continue
        counters = real.select(
            [pl.col(c).fill_null(0) for c in _INCOMPLETE_COUNTERS]
            + [(pl.col("status").fill_null("ok").is_in(["ok"]).not_()).alias("bad_status")]
        )
        incomplete = [
            any(int(row[c]) > 0 for c in _INCOMPLETE_COUNTERS) or bool(row["bad_status"])
            for row in counters.iter_rows(named=True)
        ]
        streak = _leading_streak(incomplete)
        # A tripped circuit breaker withholds deletes: one is enough to report.
        breaker = int(real["circuit_breakers_tripped"].fill_null(0).head(1).item())
        if streak < thresholds.incomplete_streak and breaker == 0:
            continue
        latest = real.row(0, named=True)
        totals = {c: int(real.head(max(streak, 1))[c].fill_null(0).sum()) for c in _INCOMPLETE_COUNTERS}
        findings.append(
            Finding(
                check="reconciliation.incomplete_success",
                subject=asset_key,
                severity=WARNING,
                summary=(
                    f"{asset_key}: {max(streak, 1)} successful run(s) in a row left work undone ("
                    + ", ".join(f"{k}={v}" for k, v in totals.items() if v)
                    + (f", status={latest['status']}" if latest["status"] not in (None, "ok") else "")
                    + ")"
                ),
                remediation=(
                    "Tables skipped for a lock go next cycle, so a streak means a long-held lock (check "
                    "pg_stat_activity for the blocker); errored tables are in the run's error_details metadata; a "
                    "tripped delete circuit breaker withholds deletes until someone checks the source "
                    "(see the sync's docs in orpheus_engine/defs/airtable_sync or orchard_sync)."
                ),
                details={
                    "asset": asset_key,
                    "incomplete_streak": streak,
                    "latest_status": latest["status"],
                    "latest_run_id": latest["run_id"],
                    **{f"{k}_in_streak": v for k, v in totals.items()},
                },
            )
        )
    return findings


def _overdue_finding(
    family: str,
    tables: pl.DataFrame,
    overdue: pl.DataFrame,
    *,
    now: datetime,
    thresholds: Thresholds,
    unit: str,
) -> Finding | None:
    if overdue.is_empty():
        return None
    oldest = overdue["last_reconciled_at"].min()
    never = int(overdue["last_reconciled_at"].is_null().sum())
    oldest_age = (now - oldest) if oldest is not None else None
    share = overdue.height / max(tables.height, 1)
    critical = share >= 0.1 or (oldest_age is not None and oldest_age >= thresholds.reconcile_overdue_critical)
    schemas = (
        overdue.group_by("target_schema").agg(pl.len().alias("n")).sort("n", descending=True)["target_schema"]
    )
    return Finding(
        check="reconciliation.overdue",
        subject=family,
        severity=CRITICAL if critical else WARNING,
        summary=(
            f"{family}: {overdue.height} of {tables.height} syncing {unit} not fully reconciled in "
            f"{_hours(thresholds.reconcile_overdue)} h"
            + (f" ({never} never)" if never else "")
            + (f"; oldest {_hours(oldest_age)} h ago" if oldest_age is not None else "")
        ),
        remediation=(
            f"Incremental {family} syncs keep succeeding, but deletes and missed updates are only caught by a full "
            "reconcile. Check the reconcile runs' bases_deferred/tables_deferred metadata and errors, and whether "
            "the listed schemas' tables keep failing or are skipped for locks."
        ),
        details={
            "family": family,
            "overdue_count": overdue.height,
            "syncing_count": tables.height,
            "never_reconciled": never,
            "oldest_reconciled_at": _iso(oldest),
            "schemas": _sample(schemas),
        },
    )


def detect_reconcile_backlog(
    airtable_tables: pl.DataFrame,
    orchard_tables: pl.DataFrame,
    orchard_databases: pl.DataFrame,
    chunk_progress: pl.DataFrame,
    *,
    now: datetime,
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
) -> list[Finding]:
    """Reconcile clocks and error counters in the native syncs' own state tables.

    Only tables in ``syncing`` status count: excluded tables and tables waiting
    for review are never reconciled by design (an Orchard database whose
    tables are all excluded keeps an old database-level clock forever).
    """
    cutoff = now - thresholds.reconcile_overdue
    findings: list[Finding] = []

    at_syncing = airtable_tables.filter(pl.col("sync_status") == "syncing")
    at_overdue = at_syncing.filter(
        pl.col("last_reconciled_at").is_null() & (pl.col("first_seen_at") < cutoff)
        | (pl.col("last_reconciled_at") < cutoff)
    )
    found = _overdue_finding("airtable", at_syncing, at_overdue, now=now, thresholds=thresholds, unit="tables")
    if found:
        findings.append(found)

    or_syncing = orchard_tables.filter(pl.col("sync_status") == "syncing")
    or_overdue = or_syncing.filter(
        pl.col("last_reconciled_at").is_null() & (pl.col("last_synced_at") < cutoff)
        | (pl.col("last_reconciled_at") < cutoff)
    )
    found = _overdue_finding("orchard", or_syncing, or_overdue, now=now, thresholds=thresholds, unit="tables")
    if found:
        findings.append(found)

    at_err = at_syncing.filter(pl.col("consecutive_errors").fill_null(0) >= thresholds.persistent_errors)
    if not at_err.is_empty():
        findings.append(
            Finding(
                check="reconciliation.persistent_errors",
                subject="airtable",
                severity=CRITICAL if at_err.height >= 10 else WARNING,
                summary=(
                    f"airtable: {at_err.height} syncing table(s) failed {thresholds.persistent_errors}+ syncs in a row "
                    f"(max {int(at_err['consecutive_errors'].max())})"
                ),
                remediation=(
                    "Read last_error in ops.airtable_sync_state for these tables (bin/warehouse-ops airtable status). "
                    "Each run reports success while these tables fall behind."
                ),
                details={
                    "family": "airtable",
                    "table_count": at_err.height,
                    "max_consecutive_errors": int(at_err["consecutive_errors"].max()),
                    "schemas": _sample(at_err.sort("consecutive_errors", descending=True)["target_schema"]),
                },
            )
        )

    db_err = orchard_databases.filter(pl.col("consecutive_errors").fill_null(0) >= thresholds.persistent_errors)
    if not db_err.is_empty():
        worst = db_err.sort("consecutive_errors", descending=True)
        findings.append(
            Finding(
                check="reconciliation.persistent_errors",
                subject="orchard",
                severity=CRITICAL if db_err.height >= 10 else WARNING,
                summary=(
                    f"orchard: {db_err.height} database(s) failed {thresholds.persistent_errors}+ sync cycles in a row "
                    f"(max {int(worst['consecutive_errors'].max())})"
                ),
                remediation=(
                    "Read last_error in ops.orchard_sync_state (bin/warehouse-ops orchard status). The database-level "
                    "reconcile clock only advances on a cycle with no table errors."
                ),
                details={
                    "family": "orchard",
                    "database_count": db_err.height,
                    "max_consecutive_errors": int(worst["consecutive_errors"].max()),
                    "schemas": _sample(worst["target_schema"]),
                    "latest_error": error_headline(worst["last_error"].head(1).item()),
                },
            )
        )

    stalled = chunk_progress.filter(pl.col("updated_at") < now - thresholds.chunked_copy_stalled)
    if not stalled.is_empty():
        findings.append(
            Finding(
                check="reconciliation.stalled_chunked_copy",
                subject="orchard",
                severity=WARNING,
                summary=(
                    f"orchard: {stalled.height} chunked copy(ies) have not advanced in "
                    f"{_hours(thresholds.chunked_copy_stalled)} h"
                ),
                remediation=(
                    "A chunked copy resumes each cycle; one that stops advancing keeps readers on the old table. "
                    "Check orchard_data_sync logs for the table and ops.orchard_chunked_copy_progress."
                ),
                details={
                    "family": "orchard",
                    "stalled_count": stalled.height,
                    "oldest_progress_at": _iso(stalled["updated_at"].min()),
                },
            )
        )
    return findings


def detect_stale_permission_syncs(
    permission_syncs: pl.DataFrame,
    *,
    now: datetime,
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
) -> list[Finding]:
    """An Orchard or Airtable permission sync with no ``ok`` run within ``permission_sync_stale``.

    ``warehouse_access_reconcile_job`` refuses to run then, so grants revoked
    upstream never close, and warehouse-mcp refuses every scoped caller about
    30 minutes later. Critical: both are visible to people.
    """
    last_ok = {
        row["source_system"]: row["last_ok_at"]
        for row in permission_syncs.iter_rows(named=True)
        if row["source_system"] in UPSTREAM_SOURCES
    }
    findings: list[Finding] = []
    for source in UPSTREAM_SOURCES:
        at = last_ok.get(source)
        age = (now - at) if at is not None else None
        if age is not None and age <= thresholds.permission_sync_stale:
            continue
        findings.append(
            Finding(
                check="reconciliation.permission_sync_stale",
                subject=source,
                severity=CRITICAL,
                summary=(
                    f"{source} permission sync: "
                    + (f"last ok run {_hours(age)} h ago" if age is not None else "never finished ok")
                    + f" (limit {_hours(thresholds.permission_sync_stale)} h); scoped warehouse access is not "
                    "being updated"
                ),
                remediation=(
                    f"Fix the {source}_permissions_sync asset (its runs and ops.permission_sync_runs errors). Until "
                    "it finishes ok, warehouse_access_reconcile_job fails with upstream_stale and warehouse-mcp "
                    "refuses scoped callers."
                ),
                details={
                    "source_system": source,
                    "last_ok_at": _iso(at),
                    "age_hours": _hours(age) if age is not None else None,
                },
            )
        )
    return findings


# ---------------------------------------------------------------------------
# 3. Stale reporting models
# ---------------------------------------------------------------------------


def _domain(schema_name: str) -> str:
    for prefix in ("derived_", "marts_"):
        if schema_name.startswith(prefix):
            return schema_name[len(prefix):]
    return schema_name


def detect_stale_reporting_models(
    freshness: pl.DataFrame,
    *,
    now: datetime,
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
) -> list[Finding]:
    findings: list[Finding] = []
    if freshness.is_empty():
        return [
            Finding(
                check="stale_models.freshness_snapshot",
                subject="marts_ops.asset_freshness",
                severity=CRITICAL,
                summary="marts_ops.asset_freshness is empty or missing, so no model's freshness can be checked",
                remediation="Run warehouse_mirror_freshness (materialize_frequent_job) and check its logs.",
                details={},
            )
        ]
    recorded = freshness["recorded_at"].max()
    if recorded is None or now - recorded > thresholds.freshness_snapshot_stale:
        findings.append(
            Finding(
                check="stale_models.freshness_snapshot",
                subject="marts_ops.asset_freshness",
                severity=CRITICAL,
                summary=(
                    "The freshness snapshot (ops.asset_sync_status) was last written "
                    + (f"{_hours(now - recorded)} h ago" if recorded else "never")
                    + ": new syncs and model builds are not being recorded"
                ),
                remediation=(
                    "warehouse_mirror_freshness runs in materialize_frequent_job every 15 minutes. Check that job's "
                    "latest runs; if the step itself fails, its error is in the step's cause chain."
                ),
                details={"recorded_at": _iso(recorded)},
            )
        )

    dbt = freshness.filter((pl.col("sync_type") == "dbt") & pl.col("status").is_in(["stale", "never_synced"]))
    if dbt.is_empty():
        return findings
    # Each model has a derived_* row and a marts_* row; count it once.
    dbt = dbt.with_columns(pl.col("schema_name").map_elements(_domain, return_dtype=pl.Utf8).alias("domain"))
    for (domain,), group in dbt.group_by("domain", maintain_order=True):
        models = group.unique("asset_key")
        never = int((models["status"] == "never_synced").sum())
        oldest = models["last_synced_at"].min()
        oldest_age = (now - oldest) if oldest is not None else None
        critical = oldest_age is not None and oldest_age >= thresholds.model_stale_critical
        worst = models.sort("last_synced_at", nulls_last=False)["asset_key"]
        schedules = _sample(models["schedule_name"])
        findings.append(
            Finding(
                check="stale_models.dbt",
                subject=f"marts_{domain}",
                severity=CRITICAL if critical else WARNING,
                summary=(
                    f"marts_{domain}: {models.height} dbt model(s) past their stale window"
                    + (f" ({never} never built)" if never else "")
                    + (f"; oldest build {_hours(oldest_age)} h ago" if oldest_age is not None else "")
                ),
                remediation=(
                    "A dbt model goes stale when its build or an upstream model or test fails, which skips everything "
                    f"downstream. Check the latest runs of the jobs that select it ({', '.join(schedules)}) for the "
                    "failing dbt node; then verify with bin/warehouse-smoke for that job and asset."
                ),
                details={
                    "domain": domain,
                    "model_count": models.height,
                    "never_built": never,
                    "oldest_build_at": _iso(oldest),
                    "schedules": schedules,
                    "models": _sample(worst),
                },
            )
        )
    return findings


# ---------------------------------------------------------------------------
# 4. Missing source coverage
# ---------------------------------------------------------------------------

DATA_PREFIXES = ("base_", "derived_", "marts_")
# Catalog statuses for schemas that should exist and be written.
EXPECTED_STATUSES = ("live", "new_phase2", "new_phase3")


@dataclass(frozen=True)
class CatalogEntry:
    name: str
    layer: str
    status: str
    source: str


def detect_missing_source_coverage(
    catalog: Sequence[CatalogEntry],
    dynamic_prefixes: Sequence[str],
    registered_dynamic: Iterable[str],
    live_schemas: pl.DataFrame,
    freshness: pl.DataFrame,
    airtable_tables: pl.DataFrame,
    orchard_tables: pl.DataFrame,
    *,
    now: datetime,
    thresholds: Thresholds = DEFAULT_THRESHOLDS,
) -> list[Finding]:
    findings: list[Finding] = []
    by_name = {e.name: e for e in catalog}
    live = {row["schema_name"]: row for row in live_schemas.iter_rows(named=True)}
    registered = set(registered_dynamic)

    expected = [e for e in catalog if e.status in EXPECTED_STATUSES and e.layer in ("base", "derived", "marts")]
    missing = sorted(e.name for e in expected if e.name not in live)
    if missing:
        marts_missing = [n for n in missing if n.startswith("marts_")]
        findings.append(
            Finding(
                check="source_coverage.catalog_schema_missing",
                subject="warehouse_catalog.json",
                severity=CRITICAL if marts_missing else WARNING,
                summary=f"{len(missing)} schema(s) the catalog lists as live do not exist in the warehouse",
                remediation=(
                    "A missing base_* schema means its sync never wrote (or was renamed); a missing marts_* or "
                    "derived_* schema means dbt has not built it. Compare with warehouse_catalog.json and the sync's "
                    "latest run; fix the catalog if the schema was retired."
                ),
                details={"count": len(missing), "schemas": missing[:20]},
            )
        )

    empty_sources = sorted(
        e.name
        for e in expected
        if e.layer == "base"
        and e.name in live
        and (int(live[e.name]["table_count"] or 0) == 0 or int(live[e.name]["row_estimate"] or 0) == 0)
    )
    if empty_sources:
        findings.append(
            Finding(
                check="source_coverage.empty_source",
                subject="base",
                severity=WARNING,
                summary=f"{len(empty_sources)} live base schema(s) have no tables or no rows",
                remediation=(
                    "Check the schema's sync: a mirror that connects but copies nothing (wrong source database, "
                    "revoked grants, every stream disabled) still reports success."
                ),
                details={"count": len(empty_sources), "schemas": empty_sources[:20]},
            )
        )

    unmapped = sorted(
        name
        for name in live
        if name.startswith(DATA_PREFIXES)
        and name not in by_name
        and not (name.startswith(tuple(dynamic_prefixes)) and name in registered)
    )
    if unmapped:
        findings.append(
            Finding(
                check="source_coverage.unmapped_schema",
                subject="warehouse_catalog.json",
                severity=WARNING,
                summary=f"{len(unmapped)} data schema(s) in the warehouse are in neither the catalog nor a native sync's registry",
                remediation=(
                    "Add each to warehouse_catalog.json (with its sync), or drop it if nothing writes it any more. "
                    "A base_orchard_* or base_airtable_* schema here is usually an old copy a native sync left "
                    "behind when its target schema was renamed: agents cannot tell it from live data."
                ),
                details={"count": len(unmapped), "schemas": unmapped[:20]},
            )
        )

    # Schemas no sync keeps fresh. The catalog's frozen and retired schemas are
    # untracked on purpose; anything else untracked is a coverage gap.
    untracked = freshness.filter(
        (pl.col("status") == "untracked") & pl.col("schema_name").str.starts_with("base_")
    )
    no_sync = sorted(
        row["schema_name"]
        for row in untracked.iter_rows(named=True)
        # An unmapped schema is already reported above; say it once.
        if row["schema_name"] not in unmapped
        and (by_name.get(row["schema_name"]) is None or by_name[row["schema_name"]].status in EXPECTED_STATUSES)
    )
    if no_sync:
        findings.append(
            Finding(
                check="source_coverage.no_active_sync",
                subject="base",
                severity=WARNING,
                summary=f"{len(no_sync)} base schema(s) hold data that no scheduled sync keeps fresh",
                remediation=(
                    "Each is listed as untracked in marts_ops.mirror_freshness. If its source is still live, approve "
                    "it in the native sync (bin/warehouse-ops) or add a mirror; if not, mark it frozen in "
                    "warehouse_catalog.json or drop it."
                ),
                details={"count": len(no_sync), "schemas": no_sync[:20]},
            )
        )

    never = freshness.filter((pl.col("status") == "never_synced") & (pl.col("sync_type") != "dbt"))
    if not never.is_empty():
        findings.append(
            Finding(
                check="source_coverage.never_synced",
                subject="assets",
                severity=WARNING,
                summary=f"{never.height} declared sync asset(s) have never materialized",
                remediation=(
                    "Each is scheduled but has no successful run. Check that its schedule is running in Dagster "
                    "(new schedules start STOPPED unless their default says otherwise) and its first run's error."
                ),
                details={"count": never.height, "assets": _sample(never["asset_key"], 20)},
            )
        )

    review_cutoff = now - thresholds.review_overdue
    for family, tables in (("airtable", airtable_tables), ("orchard", orchard_tables)):
        held = tables.filter(
            (pl.col("sync_status") == "drift_paused")
            & (pl.coalesce("drift_detected_at", "status_updated_at") < review_cutoff)
            | (pl.col("sync_status") == "pending_initial_review") & (pl.col("status_updated_at") < review_cutoff)
        )
        if held.is_empty():
            continue
        drift = int((held["sync_status"] == "drift_paused").sum())
        findings.append(
            Finding(
                check="source_coverage.paused_for_review",
                subject=family,
                severity=WARNING,
                summary=(
                    f"{family}: {held.height} table(s) held for review for more than "
                    f"{int(thresholds.review_overdue.total_seconds() // 86400)} days "
                    f"({drift} schema drift, {held.height - drift} new)"
                ),
                remediation=(
                    f"Review them with `bin/warehouse-ops {family} pending-reviews` and apply an approval; until then "
                    "the warehouse copy stops updating (drift) or never starts (new)."
                ),
                details={
                    "family": family,
                    "table_count": held.height,
                    "drift_paused": drift,
                    "pending_initial_review": held.height - drift,
                    "schemas": _sample(held["target_schema"]),
                },
            )
        )
    return findings
