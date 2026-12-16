"""Warehouse integrity monitoring (orpheus_engine/defs/integrity).

Pure detector tests build the input frames by hand. The real-Postgres tests
run the collectors and the alert store against tables made by the syncs' own
DDL on a throwaway cluster, and the Dagster tests run real jobs in process on
an ephemeral instance. Every name here is synthetic.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import dagster as dg
import psycopg2
import pytest

from orpheus_engine.defs.integrity import alerts, checks, collect, monitor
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
    frame,
)
from orpheus_engine.defs.integrity.findings import CRITICAL, WARNING, Finding, error_headline, redact
from orpheus_engine_tests import local_postgres

NOW = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
FAKE_PASSWORD = "s3cr3t-not-real"


def ago(**kw) -> datetime:
    return NOW - timedelta(**kw)


def by_check(findings: list[Finding]) -> dict[str, list[Finding]]:
    out: dict[str, list[Finding]] = {}
    for f in findings:
        out.setdefault(f.check, []).append(f)
    return out


# ---------------------------------------------------------------------------
# Findings and redaction
# ---------------------------------------------------------------------------


def test_redact_removes_credentials_and_truncates():
    text = (
        f"could not connect to postgresql://sync_user:{FAKE_PASSWORD}@db.example.test:5432/x "
        f"password={FAKE_PASSWORD} Authorization: Bearer abcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdef0123"
    )
    out = redact(text)
    assert FAKE_PASSWORD not in out and "sync_user" not in out
    assert "abcdefabcdef" not in out
    assert "postgresql://[REDACTED]@db.example.test" in out
    assert len(redact("x" * 10 + " " + "word " * 200)) <= 300


def test_error_headline_prefers_the_last_error_line():
    message = "Traceback (most recent call last):\n  File x\nValueError: first\npsycopg2.errors.LockNotAvailable: lock timeout\n"
    assert error_headline(message) == "psycopg2.errors.LockNotAvailable: lock timeout"
    assert error_headline("just one line") == "just one line"
    dbt = (
        "dagster_dbt.errors.DagsterDbtCliRuntimeError: The dbt CLI process failed\n"
        "Errors parsed from dbt logs:\n"
        "\x1b[31mFailure in model metadata (models/fin/metadata.sql)\x1b[0m\n"
        "  Database Error in model metadata (models/fin/metadata.sql)\n"
        "  tuple concurrently updated\n"
        '  CONTEXT:  SQL statement "GRANT USAGE ON SCHEMA derived_fin TO reader"\n'
        "  PL/pgSQL function inline_code_block line 62 at EXECUTE\n"
        "  compiled code at /app/target/run/metadata.sql\n"
    )
    assert error_headline(dbt) == (
        "Database Error in model metadata (models/fin/metadata.sql): tuple concurrently updated"
    )
    assert error_headline('CONTEXT: x\nDETAIL: y') == ""
    assert error_headline(None) == ""


def test_finding_validates_area_and_severity():
    with pytest.raises(ValueError):
        Finding("nonsense.check", "x", WARNING, "s", "r")
    with pytest.raises(ValueError):
        Finding("job_failures.repeated", "x", "info", "s", "r")
    f = Finding("job_failures.repeated", "job_a", CRITICAL, "s", "r", {"at": NOW})
    assert f.fingerprint == "job_failures.repeated:job_a" and f.area == "job_failures"
    assert json.loads(f.details_json()) == {"at": NOW.isoformat()}


# ---------------------------------------------------------------------------
# 1. Repeated job failures
# ---------------------------------------------------------------------------


def runs_frame(job: str, statuses: str, *, start_hours_ago: float = 0, spacing_minutes: int = 15, retries=None):
    """``statuses`` newest first as letters (F/S); each run is spaced ``spacing_minutes`` apart."""
    rows = []
    for i, letter in enumerate(statuses):
        rows.append(
            {
                "run_id": f"{job}-{i}",
                "job_name": job,
                "status": {"F": "FAILURE", "S": "SUCCESS"}[letter],
                "root_run_id": None,
                "ended_at": ago(hours=start_hours_ago, minutes=i * spacing_minutes),
            }
        )
    for run_id, root in (retries or {}).items():
        for row in rows:
            if row["run_id"] == run_id:
                row["root_run_id"] = root
    return frame(rows, RUNS_SCHEMA)


def steps_frame(rows):
    return frame(rows, STEP_FAILURES_SCHEMA)


def test_streak_with_recent_success_is_a_warning_with_failing_steps_and_redacted_error():
    runs = runs_frame("job_a", "FFFS")
    steps = steps_frame(
        [
            {"run_id": "job_a-0", "step_key": "dbt_assets", "error": f"RuntimeError: dbt failed password={FAKE_PASSWORD}", "at": ago(minutes=1)},
            {"run_id": "job_a-1", "step_key": "dbt_assets", "error": "RuntimeError: dbt failed", "at": ago(minutes=16)},
            {"run_id": "job_a-2", "step_key": "mirror", "error": "x", "at": ago(minutes=31)},
            {"run_id": "other", "step_key": "unrelated", "error": "x", "at": ago(minutes=1)},
        ]
    )
    [finding] = checks.detect_repeated_job_failures(runs, steps, now=NOW)
    assert finding.check == "job_failures.repeated" and finding.severity == WARNING
    assert finding.details["failure_streak"] == 3
    assert finding.details["failing_steps"] == [{"step": "dbt_assets", "failures": 2}, {"step": "mirror", "failures": 1}]
    assert FAKE_PASSWORD not in finding.details["latest_error"]
    assert "--job job_a --asset dbt_assets" in finding.remediation
    assert finding.details["latest_failed_run_id"] == "job_a-0"


def test_streak_is_critical_after_a_day_without_success_or_when_long():
    no_success = runs_frame("job_b", "FFF", spacing_minutes=60 * 10)
    [f] = checks.detect_repeated_job_failures(no_success, steps_frame([]), now=NOW)
    assert f.severity == CRITICAL and f.details["last_success_at"] is None

    stale_success = runs_frame("job_c", "FFFS", spacing_minutes=60 * 9)
    [f] = checks.detect_repeated_job_failures(stale_success, steps_frame([]), now=NOW)
    assert f.severity == CRITICAL  # last success 27 h ago

    long_streak = runs_frame("job_d", "FFFFFFS", spacing_minutes=5)
    [f] = checks.detect_repeated_job_failures(long_streak, steps_frame([]), now=NOW)
    assert f.severity == CRITICAL


def test_a_failure_its_retry_fixed_counts_as_one_successful_attempt():
    # Newest first: retry of run 1 succeeded (run 0), and so on: every attempt recovered.
    runs = runs_frame(
        "job_e", "SFSFSF", retries={"job_e-0": "job_e-1", "job_e-2": "job_e-3", "job_e-4": "job_e-5"}
    )
    attempts = checks.job_attempts(runs)
    assert attempts.height == 3 and set(attempts["status"]) == {"SUCCESS"}
    assert checks.detect_repeated_job_failures(runs, steps_frame([]), now=NOW) == []


def test_flapping_job_is_a_warning_and_a_recovered_job_is_quiet():
    flapping = runs_frame("job_f", "SFSFSFSFSFSF")
    [f] = checks.detect_repeated_job_failures(flapping, steps_frame([]), now=NOW)
    assert f.check == "job_failures.flapping" and f.severity == WARNING
    recovered = runs_frame("job_g", "SSSSSSSSSSSS" + "F" * 30)
    assert checks.detect_repeated_job_failures(recovered, steps_frame([]), now=NOW) == []


def test_ignored_jobs_and_empty_inputs():
    runs = runs_frame(monitor.MONITOR_JOB_NAME, "FFFFFF")
    assert checks.detect_repeated_job_failures(runs, steps_frame([]), now=NOW, ignore_jobs=monitor.IGNORED_JOBS) == []
    assert checks.detect_repeated_job_failures(checks.empty(RUNS_SCHEMA), steps_frame([]), now=NOW) == []


# ---------------------------------------------------------------------------
# 2. Reconciliation
# ---------------------------------------------------------------------------


def mats(asset: str, rows: list[dict]):
    out = []
    for i, row in enumerate(rows):
        out.append({"asset_key": asset, "run_id": f"{asset}-{i}", "at": ago(minutes=5 * i), "status": "ok", "skipped": False, **row})
    return frame(out, MATERIALIZATIONS_SCHEMA)


def test_successful_runs_that_keep_skipping_are_reported():
    m = mats("orchard_data_sync", [{"skipped": True}] * 3 + [{}])
    [f] = checks.detect_incomplete_native_runs(m, now=NOW)
    assert f.check == "reconciliation.skipped_runs" and f.details["skipped_streak"] == 3
    assert f.details["last_real_run_at"] == ago(minutes=15).isoformat()
    assert checks.detect_incomplete_native_runs(mats("orchard_data_sync", [{"skipped": True}] * 2 + [{}]), now=NOW) == []


def test_successful_runs_that_leave_tables_behind_are_reported():
    m = mats("airtable_hot_sync", [{"tables_skipped_locked": 2}, {"tables_errored": 1}, {"status": "partial_error"}, {}])
    [f] = checks.detect_incomplete_native_runs(m, now=NOW)
    assert f.check == "reconciliation.incomplete_success" and f.details["incomplete_streak"] == 3
    assert f.details["tables_skipped_locked_in_streak"] == 2 and f.details["tables_errored_in_streak"] == 1


def test_time_budget_deferral_alone_is_not_incomplete_and_one_breaker_trip_is():
    # Deferral is by design (the next run takes them first); the state clocks catch a real backlog.
    deferred = mats("airtable_daily_reconcile", [{"bases_deferred": 900, "tables_deferred": 40}] * 4)
    assert checks.detect_incomplete_native_runs(deferred, now=NOW) == []
    breaker = mats("airtable_daily_reconcile", [{"circuit_breakers_tripped": 1}])
    [f] = checks.detect_incomplete_native_runs(breaker, now=NOW)
    assert f.check == "reconciliation.incomplete_success"
    assert "circuit_breakers_tripped=1" in f.summary


def at_tables(rows):
    base = {"base_id": "appSynthetic000001", "sync_status": "syncing", "consecutive_errors": 0, "first_seen_at": ago(days=10)}
    return frame([{**base, "table_id": f"tbl{i}", **row} for i, row in enumerate(rows)], AIRTABLE_TABLES_SCHEMA)


def or_tables(rows):
    base = {"database_id": "db1", "sync_status": "syncing", "last_synced_at": ago(minutes=5)}
    return frame([{**base, "table_name": f"public.t{i}", **row} for i, row in enumerate(rows)], ORCHARD_TABLES_SCHEMA)


def test_reconcile_clocks_behind_are_reported_only_for_syncing_tables():
    airtable = at_tables(
        [{"target_schema": "base_airtable_a", "last_reconciled_at": ago(hours=1)}] * 30
        + [
            {"target_schema": "base_airtable_b", "last_reconciled_at": ago(hours=60)},
            {"target_schema": "base_airtable_c", "last_reconciled_at": None},  # first seen 10 days ago
            {"target_schema": "base_airtable_d", "last_reconciled_at": None, "first_seen_at": ago(hours=3)},  # new
            {"target_schema": "base_airtable_e", "last_reconciled_at": ago(days=30), "sync_status": "excluded"},
        ]
    )
    orchard = or_tables(
        [{"target_schema": "base_orchard_a", "last_reconciled_at": ago(hours=2)}] * 5
        + [{"target_schema": "base_orchard_b", "last_reconciled_at": ago(days=8)}]
        + [{"target_schema": "base_orchard_c", "last_reconciled_at": ago(days=30), "sync_status": "excluded"}]
    )
    found = by_check(
        checks.detect_reconcile_backlog(
            airtable, orchard, checks.empty(ORCHARD_DATABASES_SCHEMA), checks.empty(CHUNK_PROGRESS_SCHEMA), now=NOW
        )
    )
    at, orc = sorted(found["reconciliation.overdue"], key=lambda f: f.subject)
    assert at.subject == "airtable" and at.details["overdue_count"] == 2 and at.details["never_reconciled"] == 1
    assert at.details["syncing_count"] == 33 and at.severity == WARNING
    assert set(at.details["schemas"]) == {"base_airtable_b", "base_airtable_c"}
    assert orc.subject == "orchard" and orc.severity == CRITICAL  # 1 of 6 tables (>10%) and 8 days old
    assert orc.details["schemas"] == ["base_orchard_b"]


def test_persistent_errors_and_stalled_chunked_copies():
    airtable = at_tables([{"target_schema": "base_airtable_x", "consecutive_errors": 4}, {"target_schema": "base_airtable_y", "consecutive_errors": 1}])
    databases = frame(
        [
            {"database_id": "db1", "target_schema": "base_orchard_x", "consecutive_errors": 5,
             "last_error": f"OperationalError: connection to postgresql://u:{FAKE_PASSWORD}@h/x failed"},
            {"database_id": "db2", "target_schema": "base_orchard_y", "consecutive_errors": 0, "last_error": None},
        ],
        ORCHARD_DATABASES_SCHEMA,
    )
    chunks = frame([{"database_id": "db1", "table_name": "public.big", "updated_at": ago(hours=30)}], CHUNK_PROGRESS_SCHEMA)
    found = by_check(checks.detect_reconcile_backlog(airtable, checks.empty(ORCHARD_TABLES_SCHEMA), databases, chunks, now=NOW))
    errs = {f.subject: f for f in found["reconciliation.persistent_errors"]}
    assert errs["airtable"].details["table_count"] == 1
    assert errs["orchard"].details["schemas"] == ["base_orchard_x"]
    assert FAKE_PASSWORD not in json.dumps(errs["orchard"].details)
    assert found["reconciliation.stalled_chunked_copy"][0].details["stalled_count"] == 1


def test_orchard_database_with_only_excluded_tables_is_not_overdue():
    # Production shape: a database whose tables are all excluded keeps an old
    # database-level reconcile clock forever. Only syncing tables count.
    orchard = or_tables([{"target_schema": "base_orchard_z", "sync_status": "excluded", "last_reconciled_at": None}] * 10)
    assert checks.detect_reconcile_backlog(
        checks.empty(AIRTABLE_TABLES_SCHEMA), orchard, checks.empty(ORCHARD_DATABASES_SCHEMA),
        checks.empty(CHUNK_PROGRESS_SCHEMA), now=NOW,
    ) == []


def test_stale_or_missing_permission_syncs_are_critical():
    syncs = frame(
        [
            {"source_system": "orchard", "last_ok_at": ago(hours=3)},
            {"source_system": "airtable", "last_ok_at": ago(minutes=20)},
        ],
        PERMISSION_SYNCS_SCHEMA,
    )
    found = checks.detect_stale_permission_syncs(syncs, now=NOW)
    assert [(f.check, f.subject, f.severity) for f in found] == [
        ("reconciliation.permission_sync_stale", "orchard", CRITICAL)
    ]
    assert found[0].details == {"source_system": "orchard", "last_ok_at": ago(hours=3).isoformat(), "age_hours": 3.0}
    assert "warehouse_access_reconcile_job" in found[0].remediation

    only_orchard = frame([{"source_system": "orchard", "last_ok_at": ago(minutes=5)}], PERMISSION_SYNCS_SCHEMA)
    missing = checks.detect_stale_permission_syncs(only_orchard, now=NOW)
    assert [f.subject for f in missing] == ["airtable"]
    assert missing[0].details["last_ok_at"] is None and "never" in missing[0].summary

    fresh = frame(
        [{"source_system": s, "last_ok_at": ago(hours=2)} for s in ("orchard", "airtable")]
        + [{"source_system": "slack", "last_ok_at": ago(days=30)}],  # not a source the reconcile reads
        PERMISSION_SYNCS_SCHEMA,
    )
    assert checks.detect_stale_permission_syncs(fresh, now=NOW) == []
    both = checks.detect_stale_permission_syncs(checks.empty(PERMISSION_SYNCS_SCHEMA), now=NOW)
    assert [f.subject for f in both] == ["orchard", "airtable"]


# ---------------------------------------------------------------------------
# 3. Stale reporting models
# ---------------------------------------------------------------------------


def fresh_rows(rows, recorded_at=None):
    base = {"recorded_at": recorded_at or ago(minutes=5), "stale_after_minutes": 720, "schedule_name": "dbt_6h_schedule"}
    return frame([{**base, **row} for row in rows], FRESHNESS_SCHEMA)


def test_stale_dbt_models_are_counted_once_per_domain():
    rows = []
    for model, hours in (("finance/ledger", 30), ("finance/summary", 20)):
        for layer in ("derived_finance", "marts_finance"):
            rows.append({"schema_name": layer, "asset_key": model, "sync_type": "dbt", "status": "stale", "last_synced_at": ago(hours=hours)})
    rows.append({"schema_name": "marts_other", "asset_key": "other/m", "sync_type": "dbt", "status": "fresh", "last_synced_at": ago(hours=1)})
    rows.append({"schema_name": "base_x", "asset_key": "x", "sync_type": "sling", "status": "stale", "last_synced_at": ago(hours=99)})
    [f] = checks.detect_stale_reporting_models(fresh_rows(rows), now=NOW)
    assert f.check == "stale_models.dbt" and f.subject == "marts_finance"
    assert f.details["model_count"] == 2 and f.severity == WARNING
    assert f.details["models"] == ["finance/ledger", "finance/summary"]


def test_very_stale_or_never_built_models_and_a_stale_snapshot():
    rows = [
        {"schema_name": "derived_a", "asset_key": "a/m1", "sync_type": "dbt", "status": "stale", "last_synced_at": ago(hours=50)},
        {"schema_name": "marts_b", "asset_key": "b/m2", "sync_type": "dbt", "status": "never_synced", "last_synced_at": None},
    ]
    found = by_check(checks.detect_stale_reporting_models(fresh_rows(rows, recorded_at=ago(hours=3)), now=NOW))
    assert found["stale_models.freshness_snapshot"][0].severity == CRITICAL
    dbt = {f.subject: f for f in found["stale_models.dbt"]}
    assert dbt["marts_a"].severity == CRITICAL
    assert dbt["marts_b"].details["never_built"] == 1 and dbt["marts_b"].severity == WARNING
    [empty] = checks.detect_stale_reporting_models(checks.empty(FRESHNESS_SCHEMA), now=NOW)
    assert empty.check == "stale_models.freshness_snapshot" and empty.severity == CRITICAL


# ---------------------------------------------------------------------------
# 4. Missing source coverage
# ---------------------------------------------------------------------------

CATALOG = [
    CatalogEntry("base_live", "base", "live", "sling"),
    CatalogEntry("base_empty", "base", "live", "dlt"),
    CatalogEntry("base_gone", "base", "live", "sling"),
    CatalogEntry("base_frozen", "base", "frozen", "fivetran"),
    CatalogEntry("derived_fin", "derived", "new_phase3", "dbt"),
    CatalogEntry("marts_fin", "marts", "live", "dbt"),
    CatalogEntry("ops", "ops", "live", "dagster"),
]


def live_frame(rows):
    return frame([{"relation_count": r.get("table_count", 0), **r} for r in rows], LIVE_SCHEMAS_SCHEMA)


def coverage(live, freshness, airtable=None, orchard=None, registered=()):
    return by_check(
        checks.detect_missing_source_coverage(
            CATALOG,
            ["base_airtable_", "base_orchard_"],
            registered,
            live,
            freshness,
            airtable if airtable is not None else checks.empty(AIRTABLE_TABLES_SCHEMA),
            orchard if orchard is not None else checks.empty(ORCHARD_TABLES_SCHEMA),
            now=NOW,
        )
    )


def test_catalog_schemas_missing_or_empty_and_unknown_schemas():
    live = live_frame(
        [
            {"schema_name": "base_live", "table_count": 3, "row_estimate": 100},
            {"schema_name": "base_empty", "table_count": 2, "row_estimate": 0},
            {"schema_name": "base_frozen", "table_count": 1, "row_estimate": 0},
            {"schema_name": "derived_fin", "table_count": 1, "row_estimate": 10},
            {"schema_name": "ops", "table_count": 9, "row_estimate": 9},
            {"schema_name": "base_orchard_registered", "table_count": 1, "row_estimate": 5},
            {"schema_name": "base_orchard_orphan", "table_count": 4, "row_estimate": 500},
            {"schema_name": "base_stray", "table_count": 1, "row_estimate": 1},
            {"schema_name": "scratch_area", "table_count": 1, "row_estimate": 1},
        ]
    )
    found = coverage(live, fresh_rows([]), registered={"base_orchard_registered"})
    [missing] = found["source_coverage.catalog_schema_missing"]
    assert missing.details["schemas"] == ["base_gone", "marts_fin"] and missing.severity == CRITICAL
    assert found["source_coverage.empty_source"][0].details["schemas"] == ["base_empty"]
    assert found["source_coverage.unmapped_schema"][0].details["schemas"] == ["base_orchard_orphan", "base_stray"]


def test_untracked_schemas_need_a_sync_unless_frozen_and_are_reported_once():
    live = live_frame(
        [
            {"schema_name": n, "table_count": 1, "row_estimate": 1}
            for n in ("base_live", "base_empty", "base_gone", "derived_fin", "marts_fin", "base_frozen", "base_orchard_old")
        ]
    )
    freshness = fresh_rows(
        [
            {"schema_name": "base_live", "asset_key": "untracked/base_live", "sync_type": "untracked", "status": "untracked"},
            {"schema_name": "base_frozen", "asset_key": "untracked/base_frozen", "sync_type": "untracked", "status": "untracked"},
            {"schema_name": "base_orchard_old", "asset_key": "untracked/old", "sync_type": "untracked", "status": "untracked"},
            {"schema_name": "ops", "asset_key": "untracked/ops", "sync_type": "untracked", "status": "untracked"},
            {"schema_name": "base_x", "asset_key": "x_mirror", "sync_type": "sling", "status": "never_synced"},
        ]
    )
    found = coverage(live, freshness)
    assert found["source_coverage.unmapped_schema"][0].details["schemas"] == ["base_orchard_old"]
    # base_orchard_old is already reported as unmapped; base_frozen is untracked on purpose.
    assert found["source_coverage.no_active_sync"][0].details["schemas"] == ["base_live"]
    assert found["source_coverage.never_synced"][0].details["assets"] == ["x_mirror"]


def test_tables_held_for_review_for_days():
    airtable = at_tables(
        [
            {"target_schema": "base_airtable_a", "sync_status": "drift_paused", "drift_detected_at": ago(days=5)},
            {"target_schema": "base_airtable_b", "sync_status": "drift_paused", "drift_detected_at": ago(hours=5)},
            {"target_schema": "base_airtable_c", "sync_status": "pending_initial_review", "status_updated_at": ago(days=4)},
        ]
    )
    live = live_frame([{"schema_name": n, "table_count": 1, "row_estimate": 1} for n in ("base_live", "base_empty", "base_gone", "derived_fin", "marts_fin")])
    [f] = coverage(live, fresh_rows([]), airtable=airtable)["source_coverage.paused_for_review"]
    assert f.subject == "airtable" and f.details["drift_paused"] == 1 and f.details["pending_initial_review"] == 1
    assert "bin/warehouse-ops airtable pending-reviews" in f.remediation


def test_the_real_catalog_loads_into_entries():
    entries, prefixes = collect.catalog_entries()
    assert any(e.layer == "marts" for e in entries)
    assert "base_orchard_" in prefixes and "base_airtable_" in prefixes


# ---------------------------------------------------------------------------
# Alert dedup, cooldown and resolution
# ---------------------------------------------------------------------------


def finding(severity=WARNING, subject="job_a", check="job_failures.repeated"):
    return Finding(check, subject, severity, f"{subject} broke", "fix it")


def state(f: Finding, *, notified=None, severity=None, resolved=None, resolution_notified=None):
    return alerts.AlertState(
        f.fingerprint, severity or f.severity, ago(days=1), resolved, notified, (severity or f.severity) if notified else None,
        f.summary, f.subject, f.check, resolution_notified,
    )


def kinds(p: alerts.Plan) -> list[tuple[str, str]]:
    return [(n.kind, n.fingerprint) for n in p.notifications]


def test_plan_announces_new_then_respects_cooldown_then_reminds():
    f = finding()
    assert kinds(alerts.plan({}, [f], now=NOW)) == [("new", f.fingerprint)]
    assert kinds(alerts.plan({f.fingerprint: state(f, notified=ago(hours=23))}, [f], now=NOW)) == []
    assert kinds(alerts.plan({f.fingerprint: state(f, notified=ago(hours=25))}, [f], now=NOW)) == [("reminder", f.fingerprint)]
    crit = finding(CRITICAL)
    assert kinds(alerts.plan({crit.fingerprint: state(crit, notified=ago(hours=5))}, [crit], now=NOW)) == []
    assert kinds(alerts.plan({crit.fingerprint: state(crit, notified=ago(hours=7))}, [crit], now=NOW)) == [("reminder", crit.fingerprint)]


def test_plan_escalates_and_dedupes_one_fingerprint():
    warn, crit = finding(WARNING), finding(CRITICAL)
    p = alerts.plan({warn.fingerprint: state(warn, notified=ago(minutes=30))}, [crit, crit], now=NOW)
    assert kinds(p) == [("escalated", crit.fingerprint)] and len(p.upserts) == 1


def test_plan_resolves_quietly_then_announces_after_the_grace():
    f = finding()
    p = alerts.plan({f.fingerprint: state(f, notified=ago(hours=1))}, [], now=NOW)
    assert p.resolve == [f.fingerprint] and p.notifications == []
    # Resolved 1 h ago: still inside the 2 h grace.
    assert kinds(alerts.plan({f.fingerprint: state(f, notified=ago(hours=3), resolved=ago(hours=1))}, [], now=NOW)) == []
    after = alerts.plan({f.fingerprint: state(f, notified=ago(hours=3), resolved=ago(hours=2, minutes=5))}, [], now=NOW)
    assert kinds(after) == [("resolved", f.fingerprint)]
    # Announced once only.
    done = state(f, notified=ago(hours=3), resolved=ago(hours=3), resolution_notified=ago(hours=1))
    assert kinds(alerts.plan({f.fingerprint: done}, [], now=NOW)) == []
    # Never announced (e.g. it appeared and vanished between runs): nothing to resolve out loud.
    assert kinds(alerts.plan({f.fingerprint: state(f, resolved=ago(hours=5))}, [], now=NOW)) == []


def test_plan_flicker_inside_the_grace_is_silent_and_a_real_reopen_is_new():
    f = finding()
    flicker = state(f, notified=ago(hours=1), resolved=ago(minutes=30))
    assert kinds(alerts.plan({f.fingerprint: flicker}, [f], now=NOW)) == []
    # Its resolution was announced (last_notified cleared): a reopen is news.
    reopened = alerts.AlertState(f.fingerprint, WARNING, ago(days=2), ago(hours=5), None, None, f.summary, f.subject, f.check, ago(hours=3))
    assert kinds(alerts.plan({f.fingerprint: reopened}, [f], now=NOW)) == [("new", f.fingerprint)]


def check_error(area: str) -> Finding:
    return Finding(f"{area}.check_error", area, CRITICAL, f"The {area} integrity check could not run", "read the log")


def test_plan_leaves_an_errored_areas_open_alerts_untouched_and_resolves_healthy_areas():
    job = finding(CRITICAL, "materialize_frequent_job")  # job_failures
    stale = finding(WARNING, "marts_fin", check="stale_models.dbt")
    existing = {
        job.fingerprint: state(job, notified=ago(hours=3)),
        stale.fingerprint: state(stale, notified=ago(hours=3)),
    }
    # job_failures timed out; stale_models ran and no longer sees its alert.
    p = alerts.plan(existing, [check_error("job_failures")], now=NOW)
    assert p.resolve == [stale.fingerprint]
    assert p.held == [job.fingerprint]
    assert job.fingerprint not in {f.fingerprint for f in p.upserts}  # untouched, not refreshed
    assert kinds(p) == [("new", "job_failures.check_error:job_failures")]


def test_plan_holds_a_pending_resolution_while_its_area_errors_then_announces_it():
    job = finding(CRITICAL, "materialize_frequent_job")
    resolved = {job.fingerprint: state(job, notified=ago(hours=5), resolved=ago(hours=3))}
    assert kinds(alerts.plan(resolved, [check_error("job_failures")], now=NOW)) == [
        ("new", "job_failures.check_error:job_failures")
    ]
    assert kinds(alerts.plan(resolved, [], now=NOW)) == [("resolved", job.fingerprint)]
    assert alerts.plan(resolved, [check_error("job_failures")], now=NOW).held == [job.fingerprint]
    # A resolution already announced waits on nothing, so it is not counted as held.
    done = {job.fingerprint: state(job, notified=None, resolved=ago(hours=30))}
    assert alerts.plan(done, [check_error("job_failures")], now=NOW).held == []


def test_plan_an_error_in_one_area_never_holds_another_areas_alerts():
    unmapped = finding(WARNING, "warehouse_catalog.json", check="source_coverage.unmapped_schema")
    p = alerts.plan({unmapped.fingerprint: state(unmapped, notified=ago(hours=1))}, [check_error("reconciliation")], now=NOW)
    assert p.resolve == [unmapped.fingerprint] and p.held == []


def test_errored_area_across_the_grace_period_on_real_postgres(pg):
    dsn = _create_database(pg, "wh_held")
    conn = psycopg2.connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA ops")
        conn.commit()
        alerts.ensure_table(conn)
        job = finding(CRITICAL, "materialize_frequent_job")
        stale = finding(WARNING, "marts_fin", check="stale_models.dbt")

        def run(at, found):
            p = alerts.plan(alerts.load_states(conn), found, now=at)
            alerts.apply(conn, p, now=at, notified=[n.fingerprint for n in p.notifications])
            return p

        run(NOW, [job, stale])
        before = alerts.load_states(conn)[job.fingerprint]
        # job_failures errors for 4 hours (8 runs, well past the 2 h grace); stale_models
        # is fixed in the first of them.
        held_runs = [run(NOW + timedelta(minutes=30 * i), [check_error("job_failures")]) for i in range(1, 9)]
        assert all(job.fingerprint in p.held for p in held_runs)
        assert all(("resolved", job.fingerprint) not in kinds(p) for p in held_runs)
        assert any(("resolved", stale.fingerprint) in kinds(p) for p in held_runs)
        after = alerts.load_states(conn)[job.fingerprint]
        assert after == before  # open and untouched
        with conn.cursor() as cur:
            cur.execute(f"SELECT last_seen_at, occurrences FROM {alerts.ALERTS_TABLE} WHERE fingerprint = %s", (job.fingerprint,))
            assert cur.fetchone() == (NOW, 1)
        conn.commit()
        assert alerts.load_states(conn)[stale.fingerprint].resolution_notified_at is not None

        # The area runs again and the problem is gone: resolve quietly, announce after the grace.
        back = NOW + timedelta(hours=5)
        p = run(back, [])
        assert set(p.resolve) == {job.fingerprint, "job_failures.check_error:job_failures"} and p.held == []
        assert kinds(p) == []
        later = run(back + timedelta(hours=2, minutes=5), [])
        assert ("resolved", job.fingerprint) in kinds(later)
        assert alerts.load_states(conn)[job.fingerprint].resolved_at == back
    finally:
        conn.close()


def test_slack_message_orders_criticals_first_and_never_echoes_the_webhook():
    notes = [
        alerts.Notification("resolved", "a", WARNING, "a fixed", check_name="stale_models.dbt"),
        alerts.Notification("new", "b", WARNING, "b warn", "do b", "source_coverage.unmapped_schema"),
        alerts.Notification("escalated", "c", CRITICAL, "c crit", "do c", "job_failures.repeated"),
    ]
    text = alerts.format_slack(notes, run_id="run-1")["text"]
    assert text.index("c crit") < text.index("b warn") < text.index("a fixed")
    assert "2 alert(s) to act on, 1 resolved" in text and "_Next:_ do c" in text and "run-1" in text
    many = [alerts.Notification("new", str(i), WARNING, f"s{i}", "r", "job_failures.repeated") for i in range(20)]
    assert "and 5 more" in alerts.format_slack(many)["text"]

    class Resp:
        status_code = 404

    calls = []
    with pytest.raises(RuntimeError) as err:
        alerts.send_slack("https://hooks.example.test/T000/SECRETPATH", {"text": "x"}, post=lambda *a, **k: calls.append((a, k)) or Resp())
    assert "SECRETPATH" not in str(err.value) and "404" in str(err.value)
    assert json.loads(calls[0][1]["data"]) == {"text": "x"}


# ---------------------------------------------------------------------------
# Real Postgres: alert store and warehouse collectors
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("integritypg"))
    try:
        yield server
    finally:
        server.stop()


def connect(pg, **kw):
    return psycopg2.connect(pg.dsn(), **kw)


def _create_database(pg, name: str) -> str:
    admin = connect(pg)
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute(f"CREATE DATABASE {name}")
    finally:
        admin.close()
    return pg.dsn(name)


def test_alert_store_round_trip_and_ops_api_grant(pg):
    conn = connect(pg)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE ROLE hc_warehouse_ops")
            cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        conn.commit()
        alerts.ensure_table(conn)
        alerts.ensure_table(conn)  # idempotent
        f1, f2 = finding(CRITICAL, "job_a"), finding(WARNING, "job_b")
        first = alerts.plan(alerts.load_states(conn), [f1, f2], now=NOW)
        alerts.apply(conn, first, now=NOW, notified=[f1.fingerprint])  # f2's announcement "failed"
        states = alerts.load_states(conn)
        assert states[f1.fingerprint].last_notified_at == NOW and states[f1.fingerprint].notified_severity == CRITICAL
        assert states[f2.fingerprint].last_notified_at is None

        # Next run: f2 is due again (never announced), f1 is in cooldown, f1 still seen.
        later = NOW + timedelta(minutes=30)
        second = alerts.plan(states, [f1, f2], now=later)
        assert kinds(second) == [("new", f2.fingerprint)]
        alerts.apply(conn, second, now=later, notified=[f2.fingerprint])

        # f1 disappears: resolved quietly, then announced after the grace.
        third_at = later + timedelta(minutes=30)
        third = alerts.plan(alerts.load_states(conn), [f2], now=third_at)
        assert third.resolve == [f1.fingerprint] and kinds(third) == []
        alerts.apply(conn, third, now=third_at)
        fourth_at = third_at + timedelta(hours=3)
        fourth = alerts.plan(alerts.load_states(conn), [f2], now=fourth_at)
        assert ("resolved", f1.fingerprint) in kinds(fourth)
        alerts.apply(conn, fourth, now=fourth_at, notified=[n.fingerprint for n in fourth.notifications])
        s1 = alerts.load_states(conn)[f1.fingerprint]
        assert s1.resolved_at == third_at and s1.last_notified_at is None and s1.resolution_notified_at == fourth_at
        assert kinds(alerts.plan(alerts.load_states(conn), [f2], now=fourth_at + timedelta(hours=1))) == []

        with conn.cursor() as cur:
            cur.execute(f"SELECT occurrences, details, area FROM {alerts.ALERTS_TABLE} WHERE fingerprint = %s", (f2.fingerprint,))
            occurrences, details, area = cur.fetchone()
            assert occurrences == 4 and details == {} and area == "job_failures"
            cur.execute(f"SELECT has_table_privilege('hc_warehouse_ops', '{alerts.ALERTS_TABLE}', 'SELECT')")
            assert cur.fetchone()[0] is True
            cur.execute(f"SELECT has_table_privilege('hc_warehouse_ops', '{alerts.ALERTS_TABLE}', 'UPDATE')")
            assert cur.fetchone()[0] is False
        conn.commit()
    finally:
        conn.close()


def _make_sync_tables(conn) -> None:
    from orpheus_engine.defs.airtable_sync.approvals import ensure_approvals_schema as at_ensure_approvals
    from orpheus_engine.defs.airtable_sync.engine import ensure_sync_state_schema
    from orpheus_engine.defs.airtable_sync.schema_history import ensure_catalog_schema as at_ensure_catalog
    from orpheus_engine.defs.freshness.definitions import FRESHNESS_DDL_STATEMENTS, FRESHNESS_VIEW_DDL_STATEMENTS
    from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema

    ensure_orchard_sync_schema(conn)
    at_ensure_catalog(conn)
    at_ensure_approvals(conn)
    ensure_sync_state_schema(conn)
    with conn.cursor() as cur:
        for stmt in FRESHNESS_DDL_STATEMENTS + FRESHNESS_VIEW_DDL_STATEMENTS:
            cur.execute(stmt)
        cur.execute(
            """
            INSERT INTO ops.asset_sync_status
                (schema_name, asset_key, sync_type, schedule_name, expected_cadence_minutes,
                 stale_after_minutes, last_synced_at, recorded_at)
            VALUES ('derived_fin', 'fin/ledger', 'dbt', 'dbt_6h_schedule', 360, 720, now() - interval '30 hours', now()),
                   ('marts_fin', 'fin/ledger', 'dbt', 'dbt_6h_schedule', 360, 720, now() - interval '30 hours', now())
            """
        )
        cur.execute(
            "INSERT INTO ops.airtable_sync_state (base_id, table_id, tier, row_count, target_schema, first_seen_at, last_reconciled_at)"
            " VALUES ('appSynthetic000001', 'tblOne', 'warm', 5, 'base_airtable_synth', now() - interval '9 days', now() - interval '3 days')"
        )
        cur.execute(
            "INSERT INTO ops.airtable_sync_table_status (base_id, table_id, base_name, table_name, sync_status, updated_at)"
            " VALUES ('appSynthetic000001', 'tblOne', 'Synth', 'One', 'syncing', now())"
        )
        cur.execute(
            "INSERT INTO ops.orchard_sync_state (database_id, target_schema, project_id, consecutive_errors, last_error)"
            " VALUES ('db-synth', 'base_orchard_synth', 'p1', 4, 'boom')"
        )
        cur.execute("CREATE SCHEMA base_orchard_synth")
        cur.execute("CREATE TABLE base_orchard_synth.items (id int)")
        cur.execute("INSERT INTO base_orchard_synth.items SELECT generate_series(1, 50)")
        cur.execute("ANALYZE base_orchard_synth.items")
        cur.execute("CREATE SCHEMA base_orchard_orphan")
        cur.execute("CREATE TABLE base_orchard_orphan.t (id int)")
    conn.commit()


def test_collect_warehouse_reads_the_syncs_real_tables_in_a_read_only_session(pg):
    _create_database(pg, "wh")
    admin = psycopg2.connect(pg.dsn("wh"))
    try:
        _make_sync_tables(admin)
    finally:
        admin.close()

    conn = psycopg2.connect(pg.dsn("wh"), options=monitor.WAREHOUSE_SESSION_OPTIONS)
    conn.autocommit = True
    try:
        inputs = collect.collect_warehouse(conn)
        with pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
            with conn.cursor() as cur:
                cur.execute("CREATE TABLE ops.nope (id int)")
    finally:
        conn.close()

    assert inputs.freshness.height == 2 and set(inputs.freshness["sync_type"]) == {"dbt"}
    assert inputs.airtable_tables.row(0, named=True)["target_schema"] == "base_airtable_synth"
    assert inputs.orchard_databases["consecutive_errors"].to_list() == [4]
    live = {r["schema_name"]: r for r in inputs.live_schemas.iter_rows(named=True)}
    assert live["base_orchard_synth"]["table_count"] == 1 and live["base_orchard_synth"]["row_estimate"] == 50
    assert "base_orchard_synth" in inputs.registered_dynamic and "base_orchard_orphan" not in inputs.registered_dynamic

    found = by_check(
        checks.detect_reconcile_backlog(
            inputs.airtable_tables, inputs.orchard_tables, inputs.orchard_databases, inputs.chunk_progress,
            now=datetime.now(timezone.utc),
        )
        + checks.detect_stale_reporting_models(inputs.freshness, now=datetime.now(timezone.utc))
    )
    assert found["reconciliation.overdue"][0].subject == "airtable"
    assert found["reconciliation.persistent_errors"][0].subject == "orchard"
    assert found["stale_models.dbt"][0].details["model_count"] == 1


def test_collect_warehouse_reads_the_newest_full_ok_permission_sync_per_source(pg):
    from orpheus_engine import permission_grants

    _create_database(pg, "wh_perm")
    admin = psycopg2.connect(pg.dsn("wh_perm"))
    try:
        permission_grants.ensure_permission_schema(admin)
        with admin.cursor() as cur:
            for source, status, age, org_scope in (
                ("orchard", "ok", "3 hours", None),
                ("orchard", "error", "1 minute", None),  # a failed run never counts
                ("orchard", "running", "0 minutes", None),
                ("orchard", "ok", "5 minutes", "org_scoped"),  # nor does a run scoped to some orgs
                ("airtable", "ok", "2 days", None),
                ("airtable", "ok", "10 minutes", None),
            ):
                cur.execute(
                    "INSERT INTO ops.permission_sync_runs"
                    " (sync_run_id, source_system, org_scope, status, started_at, finished_at)"
                    " VALUES (gen_random_uuid(), %s, %s, %s, now() - %s::interval, now() - %s::interval)",
                    (source, org_scope, status, age, age),
                )
        admin.commit()
    finally:
        admin.close()

    conn = psycopg2.connect(pg.dsn("wh_perm"), options=monitor.WAREHOUSE_SESSION_OPTIONS)
    conn.autocommit = True
    try:
        inputs = collect.collect_warehouse(conn)
    finally:
        conn.close()
    assert sorted(inputs.permission_syncs["source_system"].to_list()) == ["airtable", "orchard"]
    found = checks.detect_stale_permission_syncs(inputs.permission_syncs, now=datetime.now(timezone.utc))
    assert [f.subject for f in found] == ["orchard"]


def test_collect_warehouse_tolerates_missing_sync_tables(pg):
    conn = connect(pg)
    conn.autocommit = True
    try:
        inputs = collect.collect_warehouse(conn)
    finally:
        conn.close()
    assert inputs.freshness.is_empty() and inputs.airtable_tables.is_empty() and inputs.live_schemas.height > 0


# ---------------------------------------------------------------------------
# Dagster: collectors on a real instance, and the job
# ---------------------------------------------------------------------------


@dg.op
def _boom():
    raise ValueError(f"synthetic cause password={FAKE_PASSWORD}")


@dg.job(name="synthetic_failing_job")
def _failing_job():
    _boom()


def test_collectors_read_runs_step_errors_and_native_metadata_from_an_instance():
    instance = dg.DagsterInstance.ephemeral()
    for _ in range(3):
        _failing_job.execute_in_process(instance=instance, raise_on_error=False)

    @dg.asset(name="orchard_data_sync")
    def fake_orchard_data_sync():
        return dg.MaterializeResult(metadata={"skipped": True, "reason": "lock held"})

    for _ in range(3):
        dg.materialize([fake_orchard_data_sync], instance=instance)

    now = datetime.now(timezone.utc)
    runs = collect.collect_runs(instance, now=now, thresholds=checks.DEFAULT_THRESHOLDS)
    assert runs.filter(runs["job_name"] == "synthetic_failing_job").height == 3
    run_ids = collect.failed_runs_to_explain(runs, checks.DEFAULT_THRESHOLDS)
    steps = collect.collect_step_failures(instance, run_ids)
    assert steps.height == 3 and set(steps["step_key"]) == {"_boom"}
    assert "synthetic cause" in steps["error"][0]

    [job] = checks.detect_repeated_job_failures(runs, steps, now=now)
    assert job.subject == "synthetic_failing_job" and job.severity == CRITICAL  # no success at all
    assert job.details["failing_steps"] == [{"step": "_boom", "failures": 3}]
    assert FAKE_PASSWORD not in job.details["latest_error"] and "synthetic cause" in job.details["latest_error"]

    materializations = collect.collect_native_materializations(instance)
    assert materializations.height == 3 and materializations["skipped"].all()
    [skipped] = checks.detect_incomplete_native_runs(materializations, now=now)
    assert skipped.check == "reconciliation.skipped_runs" and skipped.subject == "orchard_data_sync"


def test_materialization_row_reads_metadata_values():
    row = collect.materialization_row(
        "airtable_daily_reconcile", "r1", NOW.timestamp(),
        {"status": dg.MetadataValue.text("ok"), "tables_deferred": dg.MetadataValue.int(4), "bases_deferred": 2, "skipped": False},
    )
    assert row["status"] == "ok" and row["tables_deferred"] == 4 and row["bases_deferred"] == 2
    assert row["skipped"] is False and row["tables_errored"] is None


def _run_monitor(monkeypatch, pg_dsn, findings, *, webhook=None, sent=None):
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", pg_dsn)
    if webhook:
        monkeypatch.setenv(alerts.WEBHOOK_ENV, webhook)
    else:
        monkeypatch.delenv(alerts.WEBHOOK_ENV, raising=False)
    import orpheus_engine.defs.integrity.definitions as integrity_defs

    monkeypatch.setattr(
        integrity_defs, "evaluate", lambda instance, conn, now, log=None: monitor.MonitorResult(findings=list(findings), scanned={"runs": 1})
    )
    if sent is not None:
        monkeypatch.setattr(alerts, "send_slack", lambda url, payload, post=None: sent.append(payload))
    return integrity_defs.warehouse_integrity_monitor_job.execute_in_process(
        instance=dg.DagsterInstance.ephemeral(), raise_on_error=False
    )


def test_monitor_job_fails_once_for_a_new_critical_then_passes_in_cooldown(pg, monkeypatch):
    dsn = pg.dsn("wh_job")
    _create_database(pg, "wh_job")
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA ops")

    crit = finding(CRITICAL, "materialize_frequent_job")
    warn = finding(WARNING, "base", check="source_coverage.unmapped_schema")
    first = _run_monitor(monkeypatch, dsn, [crit, warn])
    assert not first.success
    failure = first.get_step_failure_events()[0].event_specific_data.error.message
    assert "1 critical alert(s) announced" in failure and "materialize_frequent_job broke" in failure

    second = _run_monitor(monkeypatch, dsn, [crit, warn])
    assert second.success  # in cooldown: nothing new to announce

    sent: list[dict] = []
    third = _run_monitor(monkeypatch, dsn, [warn], webhook="https://hooks.example.test/x", sent=sent)
    assert third.success and sent == []  # crit resolved quietly; warn in cooldown

    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT fingerprint, resolved_at IS NOT NULL, notify_count FROM {alerts.ALERTS_TABLE} ORDER BY 1")
        rows = cur.fetchall()
    assert rows == [(crit.fingerprint, True, 1), (warn.fingerprint, False, 1)]


def test_monitor_job_sends_one_slack_message_and_retries_when_it_fails(pg, monkeypatch):
    dsn = pg.dsn("wh_slack")
    _create_database(pg, "wh_slack")
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA ops")
    warn = finding(WARNING, "airtable", check="reconciliation.overdue")

    def broken(url, payload, post=None):
        raise RuntimeError("HTTP 500")

    monkeypatch.setattr(alerts, "send_slack", broken)
    assert _run_monitor(monkeypatch, dsn, [warn], webhook="https://hooks.example.test/x").success
    sent: list[dict] = []
    assert _run_monitor(monkeypatch, dsn, [warn], webhook="https://hooks.example.test/x", sent=sent).success
    assert len(sent) == 1 and "airtable broke" in sent[0]["text"]  # the failed announcement was retried


def test_monitor_job_keeps_alerts_of_an_area_that_could_not_run(pg, monkeypatch):
    dsn = _create_database(pg, "wh_job_held")
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA ops")
    warn = finding(WARNING, "materialize_dbt_job", check="job_failures.flapping")
    other = finding(WARNING, "marts_fin", check="stale_models.dbt")
    assert _run_monitor(monkeypatch, dsn, [warn, other]).success
    result = _run_monitor(monkeypatch, dsn, [monitor._check_error("job_failures", TimeoutError())])
    assert not result.success  # the check_error itself is a new critical
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(f"SELECT fingerprint, resolved_at IS NULL FROM {alerts.ALERTS_TABLE} ORDER BY 1")
        open_by_fp = dict(cur.fetchall())
    assert open_by_fp[warn.fingerprint] is True
    assert open_by_fp[other.fingerprint] is False


def test_job_and_schedule_are_registered_running_and_ignore_themselves():
    from orpheus_engine.definitions import defs

    job = defs.resolve_job_def(monitor.MONITOR_JOB_NAME)
    assert job.tags["dagster/max_retries"] == "0"
    schedule = defs.resolve_schedule_def("warehouse_integrity_monitor_schedule")
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING
    assert schedule.cron_schedule == "25,55 * * * *"
    assert monitor.MONITOR_JOB_NAME in monitor.IGNORED_JOBS


def test_one_failing_area_becomes_a_finding_and_the_others_still_run(monkeypatch):
    monkeypatch.setattr(collect, "collect_runs", lambda *a, **k: (_ for _ in ()).throw(TimeoutError("db slow")))
    monkeypatch.setattr(collect, "collect_native_materializations", lambda instance: checks.empty(MATERIALIZATIONS_SCHEMA))
    empty_inputs = collect.WarehouseInputs(
        freshness=fresh_rows([{"schema_name": "base_x", "asset_key": "x", "sync_type": "sling", "status": "fresh"}]),
        airtable_tables=checks.empty(AIRTABLE_TABLES_SCHEMA),
        orchard_tables=checks.empty(ORCHARD_TABLES_SCHEMA),
        orchard_databases=checks.empty(ORCHARD_DATABASES_SCHEMA),
        chunk_progress=checks.empty(CHUNK_PROGRESS_SCHEMA),
        live_schemas=checks.empty(LIVE_SCHEMAS_SCHEMA),
        registered_dynamic=frozenset(),
    )
    monkeypatch.setattr(collect, "collect_warehouse", lambda conn: empty_inputs)
    result = monitor.evaluate(dg.DagsterInstance.ephemeral(), None, now=datetime.now(timezone.utc))
    errors = [f for f in result.findings if f.check.endswith("check_error")]
    assert [f.check for f in errors] == ["job_failures.check_error"]
    assert errors[0].details == {"error_type": "TimeoutError"}
    assert set(result.seconds) == {"job_failures", "reconciliation", "stale_models", "source_coverage"}
    # Coverage still ran: the live catalog schemas are all missing from the empty warehouse.
    assert any(f.check == "source_coverage.catalog_schema_missing" for f in result.findings)
    # Reconciliation reads the permission syncs too: with no ok run, both are stale.
    stale = sorted(f.subject for f in result.findings if f.check == "reconciliation.permission_sync_stale")
    assert stale == ["airtable", "orchard"]


# ---------------------------------------------------------------------------
# The dry-run script
# ---------------------------------------------------------------------------


def test_dry_run_script_parses_env_files_and_needs_both_urls(tmp_path, monkeypatch, capsys):
    from scripts import warehouse_integrity_check as script

    env = tmp_path / ".env"
    env.write_text(
        "# comment\nPROD_DAGSTER_DB_URL='postgres://u:p@h:1/db?a=1&b=2'\nexport OTHER=x\nWAREHOUSE_COOLIFY_URL=\n",
        encoding="utf-8",
    )
    values = script.read_env_file(env)
    assert values["PROD_DAGSTER_DB_URL"] == "postgres://u:p@h:1/db?a=1&b=2" and values["OTHER"] == "x"
    monkeypatch.delenv("PROD_DAGSTER_DB_URL", raising=False)
    monkeypatch.delenv("WAREHOUSE_COOLIFY_URL", raising=False)
    assert script.main(["--env-file", str(env)]) == 2
    err = capsys.readouterr().err
    assert "WAREHOUSE_COOLIFY_URL" in err and "u:p@" not in err


def test_dry_run_script_opens_a_read_only_instance_on_postgres(pg, tmp_path, monkeypatch):
    from scripts import warehouse_integrity_check as script

    _create_database(pg, "dagster_db")
    url = pg.dsn("dagster_db").replace("postgresql://", "postgres://", 1)
    # Create Dagster's tables once, as the app would; the script itself never creates them.
    from dagster_postgres import DagsterPostgresStorage

    DagsterPostgresStorage(pg.dsn("dagster_db"), should_autocreate_tables=True)
    home = tmp_path / "home"
    home.mkdir()
    instance = script.open_instance(url, Path(home))
    try:
        assert instance.get_run_records(limit=1) == []
        assert "should_autocreate_tables: false" in (home / "dagster.yaml").read_text()
    finally:
        instance.dispose()
