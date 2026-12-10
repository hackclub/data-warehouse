"""Dagster wiring for the Orchard Postgres sync (orpheus_engine/defs/orchard_sync/definitions.py).

Everything here is synthetic: no Orchard API, source database or warehouse is reached.
"""

import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import dagster as dg
import pytest

from orpheus_engine.defs.orchard_sync import definitions as od
from orpheus_engine.defs.orchard_sync.catalog import CatalogSyncReport
from orpheus_engine.defs.orchard_sync.config import generate_encryption_key
from orpheus_engine.defs.orchard_sync.engine import CycleReport, TableSyncResult, TargetSyncReport
from orpheus_engine.defs.orchard_sync.permissions import PermissionSyncReport
from orpheus_engine.schedules import EXCLUDED_FROM_MAIN_JOB, IN_FLIGHT_STATUSES

REPO_ROOT = Path(__file__).resolve().parents[1]
FAKE_URL = "postgresql://synthetic:synthetic@127.0.0.1:5432/warehouse"
ENV_VARS = (
    "WAREHOUSE_COOLIFY_URL",
    "ORCHARD_SYNC_WAREHOUSE_URL",
    "ORCHARD_API_TOKEN",
    "ORCHARD_SYNC_ENCRYPTION_KEY",
    "ORCHARD_SYNC_ORG_ID",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for var in ENV_VARS:
        monkeypatch.delenv(var, raising=False)


@pytest.fixture()
def configured(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", FAKE_URL)
    monkeypatch.setenv("ORCHARD_API_TOKEN", "synthetic-token")
    monkeypatch.setenv("ORCHARD_SYNC_ENCRYPTION_KEY", generate_encryption_key())


@pytest.fixture()
def instance():
    with dg.instance_for_test() as inst:
        yield inst


class _Cursor:
    def __init__(self, conn):
        self.conn = conn
        self._result = []

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def execute(self, query, params=None):
        self.conn.queries.append((query, params))
        if "to_regclass" in query:
            self._result = [(self.conn.tables_exist,)]
        elif "pg_try_advisory_lock" in query:
            self._result = [(self.conn.lock_available,)]
        elif "GROUP BY sync_status" in query:
            self._result = list(self.conn.status_counts)
        else:
            self._result = [(True,)]

    def fetchone(self):
        return self._result[0]

    def fetchall(self):
        return self._result


class _Conn:
    def __init__(self, *, lock_available=True, tables_exist=True, status_counts=()):
        self.lock_available = lock_available
        self.tables_exist = tables_exist
        self.status_counts = status_counts
        self.queries = []
        self.closed = False
        self.autocommit = False

    def cursor(self):
        return _Cursor(self)

    def close(self):
        self.closed = True


class _Client:
    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False


def _materialize(asset_def, instance, *, raise_on_error=True):
    return dg.materialize([asset_def], instance=instance, raise_on_error=raise_on_error)


def _metadata(result, key):
    mats = result.asset_materializations_for_node(key.path[-1])
    assert len(mats) == 1
    return {k: v.value for k, v in mats[0].metadata.items()}


# ---------------------------------------------------------------------------
# Registration and job wiring
# ---------------------------------------------------------------------------


def test_assets_jobs_schedule_and_sensor_are_registered():
    from orpheus_engine.definitions import defs

    repo = defs.get_repository_def()
    asset_keys = {a.key for a in defs.assets if hasattr(a, "key")}
    for key in od.ORCHARD_ASSET_KEYS:
        assert key in asset_keys
    assert {"orchard_metadata_sync_job", "orchard_data_sync_job"} <= set(repo.job_names)
    assert repo.get_schedule_def("orchard_metadata_schedule").job_name == "orchard_metadata_sync_job"
    assert repo.get_sensor_def("orchard_data_sync_sensor").job_name == "orchard_data_sync_job"


def test_assets_are_in_their_own_group():
    for asset_def in (
        od.orchard_target_discovery,
        od.orchard_catalog_sync,
        od.orchard_permissions_sync,
        od.orchard_data_sync,
    ):
        assert asset_def.group_names_by_key[asset_def.key] == "orchard_sync"


def test_assets_are_excluded_from_the_all_assets_job_and_row_hashes():
    from orpheus_engine.definitions import defs

    for key in od.ORCHARD_ASSET_KEYS:
        assert key in EXCLUDED_FROM_MAIN_JOB
    row_hashes = next(a for a in defs.assets if getattr(a, "key", None) == dg.AssetKey("warehouse_row_hashes"))
    deps = {dep.asset_key for dep in row_hashes.specs_by_key[row_hashes.key].deps}
    assert deps, "warehouse_row_hashes should depend on the other assets"
    assert not deps & set(od.ORCHARD_ASSET_KEYS)


_ALL_ASSETS_JOB_SCRIPT = """
import shutil
import orpheus_engine.defs.dbt.definitions as dbt_defs
from orpheus_engine.definitions import defs
from orpheus_engine.defs.orchard_sync.definitions import ORCHARD_ASSET_KEYS
try:
    repo = defs.get_repository_def()
    selected = repo.get_job("materialize_all_assets_job").asset_layer.selected_asset_keys
    assert selected, "all-assets job selected nothing"
    leaked = set(ORCHARD_ASSET_KEYS) & set(selected)
    assert not leaked, leaked
    for name in ("orchard_metadata_sync_job", "orchard_data_sync_job"):
        assert set(repo.get_job(name).asset_layer.selected_asset_keys) <= set(ORCHARD_ASSET_KEYS)
finally:
    shutil.rmtree(getattr(dbt_defs, "DBT_PROFILES_DIR_PATH", "") or "/nonexistent", ignore_errors=True)
"""


def test_all_assets_job_resolved_with_dbt_does_not_select_orchard_assets():
    env = os.environ.copy()
    env["WAREHOUSE_COOLIFY_URL"] = "postgresql://stub:stub@127.0.0.1:5432/stub"
    env.setdefault("HACK_CLUBBERS_LOCATION_SALT", "test-salt-for-dagster-load")
    venv_bin = str(Path(sys.executable).parent)
    env["PATH"] = f"{venv_bin}{os.pathsep}{env.get('PATH', '')}"
    result = subprocess.run(
        [sys.executable, "-c", _ALL_ASSETS_JOB_SCRIPT],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stderr[-4000:]


def test_jobs_are_capped_serialized_and_not_auto_retried():
    expected = [
        (od.orchard_metadata_sync_job, set(od.ORCHARD_METADATA_ASSET_KEYS)),
        (od.orchard_data_sync_job, {od.ORCHARD_DATA_SYNC_KEY}),
    ]
    for job, keys in expected:
        assert int(job.tags["dagster/max_runtime"]) == 1800
        assert job.tags["orpheus/serial-job"] == job.name
        assert job.tags["dagster/max_retries"] == "0"
        assert set(job.selection.selected_keys) == keys


def test_schedule_and_sensor_deploy_stopped():
    assert od.orchard_metadata_schedule.cron_schedule == "*/15 * * * *"
    assert od.orchard_metadata_schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    assert od.orchard_data_sync_sensor.default_status == dg.DefaultSensorStatus.STOPPED
    assert od.orchard_data_sync_sensor.minimum_interval_seconds == 120


def _fake_run(instance, job_name, status):
    from dagster._core.storage.dagster_run import DagsterRun

    run = DagsterRun(job_name=job_name, status=status)
    instance.run_storage.add_run(run)
    return run


def test_schedule_skips_while_a_run_is_in_flight(instance):
    context = dg.build_schedule_context(instance=instance)
    assert od.orchard_metadata_schedule.evaluate_tick(context).run_requests

    _fake_run(instance, "orchard_metadata_sync_job", dg.DagsterRunStatus.STARTED)
    result = od.orchard_metadata_schedule.evaluate_tick(dg.build_schedule_context(instance=instance))
    assert not result.run_requests
    assert "still" in result.skip_message


# ---------------------------------------------------------------------------
# Sensor
# ---------------------------------------------------------------------------


def _evaluate_sensor(instance):
    return od.orchard_data_sync_sensor.evaluate_tick(dg.build_sensor_context(instance=instance))


def _candidate(database_id, *, last_probed_at=None, consecutive_errors=0, sync_tier="auto", has_state=True):
    now = datetime.now(timezone.utc)
    if not has_state:
        return (database_id, f"base_orchard_{database_id}", "proj", sync_tier) + (None,) * 11
    return (
        database_id,
        f"base_orchard_{database_id}",
        "proj",
        sync_tier,
        "warm",
        last_probed_at,
        last_probed_at,
        now - timedelta(days=30),  # last_change_at: cold unless sync_tier overrides
        last_probed_at,
        None,
        3,
        0,
        10,
        consecutive_errors,
        None,
    )


def test_sensor_skips_when_a_run_is_in_flight(instance, configured, monkeypatch):
    called = []
    monkeypatch.setattr(od, "_query_due_candidates", lambda url: called.append(url) or [])
    _fake_run(instance, "orchard_data_sync_job", dg.DagsterRunStatus.STARTED)
    result = _evaluate_sensor(instance)
    assert not result.run_requests
    assert "still" in result.skip_message
    assert not called
    assert dg.DagsterRunStatus.QUEUED in IN_FLIGHT_STATUSES


@pytest.mark.parametrize("missing", ["WAREHOUSE_COOLIFY_URL", "ORCHARD_SYNC_ENCRYPTION_KEY"])
def test_sensor_skips_when_configuration_is_missing(instance, configured, monkeypatch, missing):
    monkeypatch.delenv(missing)
    monkeypatch.setattr(od, "_query_due_candidates", lambda url: pytest.fail("must not query"))
    result = _evaluate_sensor(instance)
    assert not result.run_requests
    assert missing in result.skip_message


def test_sensor_skips_on_invalid_key_missing_tables_and_db_errors(instance, configured, monkeypatch):
    monkeypatch.setattr(od, "_query_due_candidates", lambda url: None)
    result = _evaluate_sensor(instance)
    assert not result.run_requests and "do not exist" in result.skip_message

    def _boom(url):
        raise RuntimeError(f"could not connect to {url}")

    monkeypatch.setattr(od, "_query_due_candidates", _boom)
    result = _evaluate_sensor(instance)
    assert not result.run_requests and "Could not read" in result.skip_message
    assert "synthetic:synthetic" not in result.skip_message

    monkeypatch.setenv("ORCHARD_SYNC_ENCRYPTION_KEY", "not-a-fernet-key")
    result = _evaluate_sensor(instance)
    assert not result.run_requests and "invalid" in result.skip_message


def test_sensor_skips_when_no_approved_target_is_due(instance, configured, monkeypatch):
    just_now = datetime.now(timezone.utc) - timedelta(seconds=5)
    monkeypatch.setattr(
        od,
        "_query_due_candidates",
        lambda url: [_candidate("db-a", last_probed_at=just_now), _candidate("db-b", last_probed_at=just_now)],
    )
    result = _evaluate_sensor(instance)
    assert not result.run_requests
    assert "No approved Orchard target is due" in result.skip_message

    monkeypatch.setattr(od, "_query_due_candidates", lambda url: [])
    assert not _evaluate_sensor(instance).run_requests


def test_sensor_requests_a_run_with_a_stable_run_key_when_targets_are_due(instance, configured, monkeypatch):
    long_ago = datetime(2026, 12, 1, tzinfo=timezone.utc)
    just_now = datetime.now(timezone.utc) - timedelta(seconds=5)
    rows = [
        _candidate("db-due", last_probed_at=long_ago),
        _candidate("db-new", has_state=False),
        _candidate("db-fresh", last_probed_at=just_now),
    ]
    monkeypatch.setattr(od, "_query_due_candidates", lambda url: rows)

    first = _evaluate_sensor(instance)
    assert len(first.run_requests) == 1
    request = first.run_requests[0]
    assert request.run_key.startswith("orchard_data_sync:")
    assert request.tags["orchard/due_targets"] == "2"
    # Same state on the next tick -> same key, so Dagster dedupes it.
    assert _evaluate_sensor(instance).run_requests[0].run_key == request.run_key
    # Row order does not matter.
    monkeypatch.setattr(od, "_query_due_candidates", lambda url: list(reversed(rows)))
    assert _evaluate_sensor(instance).run_requests[0].run_key == request.run_key

    # A finished run changes the key so the next due tick is not suppressed.
    _fake_run(instance, "orchard_data_sync_job", dg.DagsterRunStatus.SUCCESS)
    after_run = _evaluate_sensor(instance).run_requests[0].run_key
    assert after_run != request.run_key

    # Probing a target moves its last_probed_at -> new key next time it is due.
    rows[0] = _candidate("db-due", last_probed_at=long_ago + timedelta(hours=1))
    monkeypatch.setattr(od, "_query_due_candidates", lambda url: rows)
    assert _evaluate_sensor(instance).run_requests[0].run_key != after_run


def test_sensor_backs_off_after_recent_failure_and_resumes_after_cooldown(instance, configured, monkeypatch):
    long_ago = datetime(2026, 12, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(
        od,
        "_query_due_candidates",
        lambda url: [_candidate("db-due", last_probed_at=long_ago)],
    )
    _fake_run(instance, "orchard_data_sync_job", dg.DagsterRunStatus.FAILURE)

    # Immediately after a failed run, the sensor backs off instead of retrying every 2 minutes.
    backed_off = _evaluate_sensor(instance)
    assert not backed_off.run_requests
    assert "Backing off after failed run" in backed_off.skip_message

    # Once the cooldown elapses, the sensor triggers again with a fresh run_key.
    monkeypatch.setattr(od, "FAILURE_BACKOFF_SECONDS", 0)
    resumed = _evaluate_sensor(instance)
    assert len(resumed.run_requests) == 1


def test_run_key_is_deterministic():
    t = datetime(2026, 12, 1, tzinfo=timezone.utc)
    a = od.compute_data_sync_run_key([("b", t), ("a", None)], "run-1")
    assert a == od.compute_data_sync_run_key([("a", None), ("b", t)], "run-1")
    assert a != od.compute_data_sync_run_key([("a", None), ("b", t)], "run-2")
    assert a != od.compute_data_sync_run_key([("a", None)], "run-1")


def test_sensor_hot_tier_target_is_due_after_its_interval(instance, configured, monkeypatch):
    two_minutes_ago = datetime.now(timezone.utc) - timedelta(minutes=2)
    monkeypatch.setattr(
        od,
        "_query_due_candidates",
        lambda url: [_candidate("db-hot", last_probed_at=two_minutes_ago, sync_tier="hot")],
    )
    assert _evaluate_sensor(instance).run_requests
    monkeypatch.setattr(
        od,
        "_query_due_candidates",
        lambda url: [_candidate("db-cold", last_probed_at=two_minutes_ago, sync_tier="cold")],
    )
    assert not _evaluate_sensor(instance).run_requests


def test_due_candidates_query_needs_an_included_approval_and_never_reads_passwords():
    sql = od._DUE_CANDIDATES_SQL
    assert "encrypted_password" not in sql
    assert "t.enabled = TRUE" in sql
    assert "a.is_current = TRUE" in sql
    assert "a.table_action = 'include'" in sql
    assert "a.db_action = 'include'" in sql
    assert "NOT (a.source_schema = '*' AND a.table_name = '*')" in sql
    assert "ops.orchard_table_sync_state" in sql


# ---------------------------------------------------------------------------
# Assets
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("asset_name", "unset", "reason_word"),
    [
        ("orchard_catalog_sync", "ORCHARD_API_TOKEN", "ORCHARD_API_TOKEN"),
        ("orchard_permissions_sync", "ORCHARD_API_TOKEN", "ORCHARD_API_TOKEN"),
        ("orchard_target_discovery", "ORCHARD_API_TOKEN", "ORCHARD_API_TOKEN"),
        ("orchard_target_discovery", "ORCHARD_SYNC_ENCRYPTION_KEY", "ORCHARD_SYNC_ENCRYPTION_KEY"),
        ("orchard_data_sync", "ORCHARD_SYNC_ENCRYPTION_KEY", "ORCHARD_SYNC_ENCRYPTION_KEY"),
        ("orchard_data_sync", "WAREHOUSE_COOLIFY_URL", "WAREHOUSE_COOLIFY_URL"),
        ("orchard_catalog_sync", "WAREHOUSE_COOLIFY_URL", "WAREHOUSE_COOLIFY_URL"),
    ],
)
def test_assets_skip_gracefully_when_configuration_is_missing(
    instance, configured, monkeypatch, asset_name, unset, reason_word
):
    monkeypatch.delenv(unset)

    def _must_not_connect(*_a, **_k):
        raise AssertionError("must not connect when unconfigured")

    monkeypatch.setattr(od.psycopg2, "connect", _must_not_connect)
    asset_def = getattr(od, asset_name)
    result = _materialize(asset_def, instance)
    meta = _metadata(result, asset_def.key)
    assert meta["skipped"] is True
    assert reason_word in meta["reason"]


def test_catalog_sync_calls_sync_and_emits_metadata(instance, configured, monkeypatch):
    conn = _Conn(status_counts=[("pending_initial_review", 4), ("drift_paused", 2), ("syncing", 7)])
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: conn)
    monkeypatch.setattr(od.OrchardApiClient, "from_env", classmethod(lambda cls, **_k: _Client()))
    calls = []

    def _fake_catalog(client, wh_conn, **kwargs):
        calls.append(kwargs)
        assert wh_conn is conn
        return CatalogSyncReport(
            sync_run_id="run-1",
            status="ok",
            databases_scanned=3,
            tables_scanned=12,
            columns_scanned=80,
            events_written=5,
            skipped_sling_managed=2,
            duration_ms=900,
        )

    monkeypatch.setattr(od, "sync_orchard_catalog", _fake_catalog)
    meta = _metadata(_materialize(od.orchard_catalog_sync, instance), od.ORCHARD_CATALOG_SYNC_KEY)
    assert calls and not calls[0].get("include_sling_managed", False)
    assert calls[0]["source_sslmode"] == "require"
    assert calls[0]["use_enrolled_targets"] is True
    assert calls[0]["encryption_key"] == os.environ["ORCHARD_SYNC_ENCRYPTION_KEY"]
    deps = {dep.asset_key for dep in od.orchard_catalog_sync.specs_by_key[od.ORCHARD_CATALOG_SYNC_KEY].deps}
    assert od.ORCHARD_TARGET_DISCOVERY_KEY not in deps
    assert meta["databases_scanned"] == 3
    assert meta["tables_scanned"] == 12
    assert meta["columns_scanned"] == 80
    assert meta["events_written"] == 5
    assert meta["skipped_sling_managed"] == 2
    assert meta["pending_reviews"] == 4
    assert meta["drift_paused"] == 2
    assert meta["tables_syncing"] == 7
    assert conn.closed


def test_catalog_sync_runs_standalone_without_encryption_key(instance, configured, monkeypatch):
    monkeypatch.delenv("ORCHARD_SYNC_ENCRYPTION_KEY")
    conn = _Conn()
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: conn)
    monkeypatch.setattr(od.OrchardApiClient, "from_env", classmethod(lambda cls, **_k: _Client()))
    calls = []

    def _fake_catalog(client, wh_conn, **kwargs):
        calls.append(kwargs)
        return CatalogSyncReport(sync_run_id="run-standalone", status="ok", databases_scanned=1)

    monkeypatch.setattr(od, "sync_orchard_catalog", _fake_catalog)
    meta = _metadata(_materialize(od.orchard_catalog_sync, instance), od.ORCHARD_CATALOG_SYNC_KEY)
    assert calls[0]["use_enrolled_targets"] is False
    assert calls[0]["encryption_key"] is None
    assert meta["databases_scanned"] == 1
    assert conn.closed


def test_catalog_sync_fails_closed_on_error_status(instance, configured, monkeypatch):
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: _Conn())
    monkeypatch.setattr(od.OrchardApiClient, "from_env", classmethod(lambda cls, **_k: _Client()))
    monkeypatch.setattr(
        od,
        "sync_orchard_catalog",
        lambda *_a, **_k: CatalogSyncReport(sync_run_id="r", status="partial_error", databases_scanned=1),
    )
    result = _materialize(od.orchard_catalog_sync, instance, raise_on_error=False)
    assert not result.success


def test_permissions_sync_emits_metadata_and_tolerates_lock(instance, configured, monkeypatch):
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: _Conn())
    monkeypatch.setattr(od.OrchardApiClient, "from_env", classmethod(lambda cls, **_k: _Client()))
    monkeypatch.setattr(
        od,
        "sync_orchard_permissions",
        lambda *_a, **_k: PermissionSyncReport(
            sync_run_id="p1",
            status="ok",
            active_grants=10,
            grants_added=2,
            grants_revoked=1,
            grants_changed=3,
            duration_ms=40,
        ),
    )
    meta = _metadata(_materialize(od.orchard_permissions_sync, instance), od.ORCHARD_PERMISSIONS_SYNC_KEY)
    assert (meta["active_grants"], meta["grants_added"], meta["grants_revoked"], meta["grants_changed"]) == (10, 2, 1, 3)
    assert meta["duration_ms"] == 40

    monkeypatch.setattr(
        od, "sync_orchard_permissions", lambda *_a, **_k: PermissionSyncReport(sync_run_id="p2", status="skipped_locked")
    )
    assert _materialize(od.orchard_permissions_sync, instance).success

    monkeypatch.setattr(
        od, "sync_orchard_permissions", lambda *_a, **_k: PermissionSyncReport(sync_run_id="p3", status="error", error="x")
    )
    assert not _materialize(od.orchard_permissions_sync, instance, raise_on_error=False).success


def test_target_discovery_keeps_the_sling_guard_and_reports(instance, configured, monkeypatch):
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: _Conn())
    monkeypatch.setattr(od.OrchardApiClient, "from_env", classmethod(lambda cls, **_k: _Client()))
    calls = []

    def _fake_discover(client, conn, key, **kwargs):
        calls.append(kwargs)
        return {"enrolled": [{"database_id": "a"}], "skipped": [{}, {}], "errors": [], "skipped_sling_managed": 1}

    monkeypatch.setattr(od, "discover_and_upsert_targets", _fake_discover)
    meta = _metadata(_materialize(od.orchard_target_discovery, instance), od.ORCHARD_TARGET_DISCOVERY_KEY)
    assert not calls[0].get("include_sling_managed", False)
    assert (meta["enrolled"], meta["targets_skipped"], meta["skipped_sling_managed"], meta["errors"]) == (1, 2, 1, 0)


def _target_report(database_id, *, status="ok", tables_synced=1, rows_synced=10, actions=()):
    return TargetSyncReport(
        database_id=database_id,
        target_schema=f"base_orchard_{database_id}",
        status=status,
        activity_tier="hot",
        reconciled=False,
        tables_probed=len(actions),
        tables_synced=tables_synced,
        tables_unchanged=0,
        tables_skipped=0,
        tables_dropped=0,
        rows_synced=rows_synced,
        rows_deleted=0,
        duration_ms=5,
        table_results=tuple(
            TableSyncResult(source_schema="public", table_name=f"t{i}", target_table=f"t{i}", action=a, strategy="full_copy")
            for i, a in enumerate(actions)
        ),
        error="synthetic failure" if status == "error" else None,
    )


def _cycle(*reports):
    now = datetime.now(timezone.utc)
    return CycleReport(
        started_at=now,
        finished_at=now + timedelta(seconds=2),
        targets_total=5,
        targets_due=len(reports),
        reports=tuple(reports),
    )


def test_data_sync_runs_one_cycle_under_the_advisory_lock(instance, configured, monkeypatch):
    lock_conn = _Conn(lock_available=True)
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: lock_conn)
    calls = []

    def _fake_run_cycle(settings, **kwargs):
        calls.append(kwargs)
        assert any("pg_try_advisory_lock" in q for q, _ in lock_conn.queries)
        assert not any("pg_advisory_unlock" in q for q, _ in lock_conn.queries)
        return _cycle(
            _target_report("a", actions=("synced", "drift_paused", "skipped_pending_review")),
            _target_report("b", tables_synced=2, rows_synced=5, actions=("synced", "synced")),
            _target_report("c", tables_synced=0, rows_synced=0, actions=("skipped_unchanged",)),
        )

    monkeypatch.setattr(od, "run_cycle", _fake_run_cycle)
    meta = _metadata(_materialize(od.orchard_data_sync, instance), od.ORCHARD_DATA_SYNC_KEY)
    assert calls == [{}]  # due targets only: no force_all / force_reconcile
    assert meta["targets_checked"] == 3
    assert meta["targets_synced"] == 2
    assert meta["tables_synced"] == 3
    assert meta["rows_synced"] == 15
    assert meta["drift_paused"] == 1
    assert meta["pending_initial_review"] == 1
    assert meta["errors"] == 0
    assert any("pg_advisory_unlock" in q for q, _ in lock_conn.queries)
    assert lock_conn.closed


def test_data_sync_skips_when_another_cycle_holds_the_lock(instance, configured, monkeypatch):
    lock_conn = _Conn(lock_available=False)
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: lock_conn)
    monkeypatch.setattr(od, "run_cycle", lambda *_a, **_k: pytest.fail("must not run while locked"))
    meta = _metadata(_materialize(od.orchard_data_sync, instance), od.ORCHARD_DATA_SYNC_KEY)
    assert meta["skipped"] is True and "advisory lock" in meta["reason"]
    assert not any("pg_advisory_unlock" in q for q, _ in lock_conn.queries)
    assert lock_conn.closed


def test_data_sync_lock_is_released_when_the_cycle_raises(instance, configured, monkeypatch):
    lock_conn = _Conn(lock_available=True)
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: lock_conn)

    def _boom(*_a, **_k):
        raise RuntimeError("synthetic warehouse outage")

    monkeypatch.setattr(od, "run_cycle", _boom)
    assert not _materialize(od.orchard_data_sync, instance, raise_on_error=False).success
    assert any("pg_advisory_unlock" in q for q, _ in lock_conn.queries)
    assert lock_conn.closed


def test_data_sync_fails_when_a_target_errors(instance, configured, monkeypatch):
    monkeypatch.setattr(od.psycopg2, "connect", lambda *_a, **_k: _Conn())
    monkeypatch.setattr(
        od, "run_cycle", lambda *_a, **_k: _cycle(_target_report("a"), _target_report("b", status="error"))
    )
    assert not _materialize(od.orchard_data_sync, instance, raise_on_error=False).success


def test_lock_key_is_stable_and_distinct():
    assert od._advisory_lock_key("orchard_data_sync") == od._advisory_lock_key("orchard_data_sync")
    assert od._advisory_lock_key("orchard_data_sync") != od._advisory_lock_key("hcb_warehouse_mirror")
    assert -(2**63) <= od._advisory_lock_key("orchard_data_sync") < 2**63


def test_daemon_artifacts_are_gone():
    assert not (REPO_ROOT / "docker_deploy" / "Dockerfile.orchard-sync").exists()
    assert not (REPO_ROOT / "scripts" / "start_orchard_sync.sh").exists()
    from orpheus_engine.defs.orchard_sync import cli, engine

    assert not hasattr(engine, "run_daemon") and not hasattr(engine, "write_heartbeat")
    parser = cli.build_parser()
    for removed in ("daemon", "healthcheck"):
        with pytest.raises(SystemExit):
            parser.parse_args([removed])
    for kept in ("init-schema", "pending-reviews", "status", "sync-permissions"):
        assert parser.parse_args([kept]).command == kept


def test_orchard_dagster_code_has_no_pdw_dependency():
    import re

    word = re.compile(r"\bpdw\b", re.IGNORECASE)
    for path in (REPO_ROOT / "orpheus_engine").rglob("*.py"):
        assert not word.search(path.read_text(encoding="utf-8")), path
