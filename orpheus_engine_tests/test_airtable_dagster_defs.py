"""Tests for Dagster-native Airtable sync definitions (Phase 2)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import dagster as dg
import pytest

from orpheus_engine.defs.airtable_sync import definitions as at_defs
from orpheus_engine.defs.airtable_sync.config import AirtableSyncSettings
from orpheus_engine.defs.airtable_sync.engine import SweepBudget, SyncCycleReport
from orpheus_engine.schedules import EXCLUDED_FROM_MAIN_JOB, materialize_all_assets_job


def test_airtable_sync_assets_excluded_from_main_job_and_default_stopped():
    expected_keys = {
        dg.AssetKey("airtable_catalog_sync"),
        dg.AssetKey("airtable_permissions_sync"),
        dg.AssetKey("airtable_hot_sync"),
        dg.AssetKey("airtable_warm_cold_sync"),
        dg.AssetKey("airtable_daily_reconcile"),
        dg.AssetKey("airtable_permissions_audit"),
    }
    assert expected_keys <= EXCLUDED_FROM_MAIN_JOB

    # All schedules and sensors deploy STOPPED, except the permissions schedule,
    # which takes over work the metadata schedule used to do (see its comment), and
    # the read-only permissions audit.
    for sched in (
        at_defs.airtable_metadata_schedule,
        at_defs.airtable_warm_cold_schedule,
        at_defs.airtable_daily_reconcile_schedule,
    ):
        assert sched.default_status == dg.DefaultScheduleStatus.STOPPED
    assert at_defs.airtable_permissions_schedule.default_status == dg.DefaultScheduleStatus.RUNNING
    assert at_defs.airtable_permissions_audit_schedule.default_status == dg.DefaultScheduleStatus.RUNNING

    assert at_defs.airtable_hot_sync_sensor.default_status == dg.DefaultSensorStatus.STOPPED
    assert at_defs.airtable_hot_sync_sensor.minimum_interval_seconds == 120

    # Serial job + no-auto-retry tags present on all jobs
    for job in (
        at_defs.airtable_metadata_sync_job,
        at_defs.airtable_permissions_sync_job,
        at_defs.airtable_hot_sync_job,
        at_defs.airtable_warm_cold_sync_job,
        at_defs.airtable_daily_reconcile_job,
        at_defs.airtable_permissions_audit_job,
    ):
        assert job.tags.get("dagster/max_retries") == "0"
        assert job.tags.get("orpheus/serial-job") == job.name
        assert int(job.tags["dagster/max_runtime"]) > 0

    # Definitions object loads cleanly with all 6 assets
    asset_keys = {a.key for a in at_defs.defs.assets}
    assert asset_keys == expected_keys
    assert materialize_all_assets_job is not None


def _cron_interval_s(cron: str) -> int:
    """Seconds between consecutive ticks for the simple cron shapes used here."""
    from dagster._utils.schedules import cron_string_iterator

    start = datetime(2026, 1, 5, tzinfo=timezone.utc).timestamp()
    it = cron_string_iterator(start, cron, "UTC")
    first, second = next(it), next(it)
    return int((second - first).total_seconds())


def test_permissions_sync_runs_on_its_own_job_and_schedule():
    """The slow Enterprise permissions walk must not share the 15-minute catalog job.

    Sharing it made the metadata job overrun its cadence, so the skip-if-running
    schedule dropped catalog ticks.
    """
    metadata_job = at_defs.defs.resolve_job_def(at_defs.airtable_metadata_sync_job.name)
    permissions_job = at_defs.defs.resolve_job_def(at_defs.airtable_permissions_sync_job.name)

    metadata_keys = set(metadata_job.asset_layer.executable_asset_keys)
    permissions_keys = set(permissions_job.asset_layer.executable_asset_keys)
    assert metadata_keys == {at_defs.AIRTABLE_CATALOG_SYNC_KEY}
    assert permissions_keys == {at_defs.AIRTABLE_PERMISSIONS_SYNC_KEY}

    # Each asset belongs to exactly one Airtable job.
    all_job_keys: list[dg.AssetKey] = []
    for job in at_defs.defs.jobs:
        all_job_keys.extend(at_defs.defs.resolve_job_def(job.name).asset_layer.executable_asset_keys)
    assert len(all_job_keys) == len(set(all_job_keys)) == len(at_defs.AIRTABLE_ASSET_KEYS)

    sched_by_name = {s.name: s for s in at_defs.defs.schedules}
    metadata_sched = sched_by_name["airtable_metadata_schedule"]
    permissions_sched = sched_by_name["airtable_permissions_schedule"]
    assert metadata_sched.job_name == metadata_job.name
    assert permissions_sched.job_name == permissions_job.name

    # Every run is killed before the next tick of its own schedule, so a stuck run
    # never makes the skip-if-running schedule drop a tick.
    for sched, job in ((metadata_sched, metadata_job), (permissions_sched, permissions_job)):
        interval = _cron_interval_s(sched.cron_schedule)
        assert 0 < int(job.tags["dagster/max_runtime"]) < interval, sched.name

    # Catalog stays at 15 minutes; permissions run every 1 to 2 hours.
    assert _cron_interval_s(metadata_sched.cron_schedule) == 15 * 60
    assert 60 * 60 <= _cron_interval_s(permissions_sched.cron_schedule) <= 2 * 60 * 60


def test_permissions_schedule_skips_while_previous_run_in_flight():
    from dagster._core.storage.dagster_run import DagsterRun

    sched = at_defs.airtable_permissions_schedule
    with dg.instance_for_test() as instance:
        assert sched.evaluate_tick(dg.build_schedule_context(instance=instance)).run_requests

        # A run of another job does not block the permissions schedule.
        instance.run_storage.add_run(
            DagsterRun(job_name="airtable_metadata_sync_job", status=dg.DagsterRunStatus.STARTED)
        )
        assert sched.evaluate_tick(dg.build_schedule_context(instance=instance)).run_requests

        instance.run_storage.add_run(
            DagsterRun(job_name="airtable_permissions_sync_job", status=dg.DagsterRunStatus.STARTED)
        )
        result = sched.evaluate_tick(dg.build_schedule_context(instance=instance))
        assert not result.run_requests
        assert "still" in result.skip_message


@pytest.mark.parametrize(
    "asset_fn",
    [
        at_defs.airtable_catalog_sync,
        at_defs.airtable_permissions_sync,
        at_defs.airtable_hot_sync,
        at_defs.airtable_warm_cold_sync,
        at_defs.airtable_daily_reconcile,
    ],
)
def test_assets_skip_cleanly_when_config_missing(monkeypatch, asset_fn):
    for var in (
        "AIRTABLE_SYNC_PAT",
        "AIRTABLE_PERSONAL_ACCESS_TOKEN",
        "AIRTABLE_ENTERPRISE_PAT",
        "AIRTABLE_ENTERPRISE_ACCOUNT_ID",
        "WAREHOUSE_COOLIFY_URL",
        "AIRTABLE_SYNC_WAREHOUSE_URL",
    ):
        monkeypatch.delenv(var, raising=False)
    ctx = dg.build_asset_context()
    result = asset_fn(ctx)
    assert isinstance(result, dg.MaterializeResult)
    assert result.metadata["skipped"] is True


@pytest.mark.parametrize(
    "asset_fn",
    [
        at_defs.airtable_hot_sync,
        at_defs.airtable_warm_cold_sync,
        at_defs.airtable_daily_reconcile,
    ],
)
def test_data_assets_skip_when_advisory_lock_held(monkeypatch, asset_fn):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")

    @contextmanager
    def _locked(_url: str, _name: str):
        yield False

    monkeypatch.setattr(at_defs, "_try_warehouse_lock", _locked)
    ctx = dg.build_asset_context()
    result = asset_fn(ctx)
    assert isinstance(result, dg.MaterializeResult)
    assert result.metadata["skipped"] is True
    assert "advisory lock" in str(result.metadata["reason"])


def test_hot_sync_asset_succeeds_with_structured_metadata(monkeypatch):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")

    @contextmanager
    def _unlocked(_url: str, _name: str):
        yield True

    class _DummyConn:
        def close(self) -> None:
            pass

    monkeypatch.setattr(at_defs, "_try_warehouse_lock", _unlocked)
    monkeypatch.setattr(at_defs, "_connect_warehouse", lambda _url: _DummyConn())
    monkeypatch.setattr(
        at_defs,
        "run_hot_sync",
        lambda _client, _conn, **_kw: SyncCycleReport(
            mode="hot",
            status="ok",
            bases_scanned=1,
            bases_synced=1,
            tables_synced=2,
            rows_fetched=10,
            rows_written_typed=10,
            rows_written_raw=10,
        ),
    )

    ctx = dg.build_asset_context()
    result = at_defs.airtable_hot_sync(ctx)
    assert isinstance(result, dg.MaterializeResult)
    assert result.metadata["bases_synced"] == 1
    assert result.metadata["rows_written_typed"] == 10
    assert result.metadata["rows_written_raw"] == 10


class _FakeInstance:
    def __init__(self, *, in_flight: list[Any] | None = None, run_records: list[Any] | None = None):
        self._in_flight = in_flight or []
        self._run_records = run_records or []

    def get_runs(self, **_kw: Any):
        return self._in_flight

    def get_run_records(self, **_kw: Any):
        return self._run_records


def _eval_hot_sensor(instance: _FakeInstance) -> Any:
    ctx = SimpleNamespace(instance=instance, log=SimpleNamespace(warning=lambda *_a, **_k: None))
    return at_defs.airtable_hot_sync_sensor._raw_fn(ctx)


def test_hot_sync_sensor_skips_in_flight(monkeypatch):
    run = SimpleNamespace(run_id="run-inflight-1", status=dg.DagsterRunStatus.STARTED)
    res = _eval_hot_sensor(_FakeInstance(in_flight=[run]))
    assert isinstance(res, dg.SkipReason)
    assert "run-inflight-1" in res.skip_message


def test_hot_sync_sensor_skips_missing_config(monkeypatch):
    for var in ("AIRTABLE_SYNC_PAT", "AIRTABLE_PERSONAL_ACCESS_TOKEN", "WAREHOUSE_COOLIFY_URL", "AIRTABLE_SYNC_WAREHOUSE_URL"):
        monkeypatch.delenv(var, raising=False)
    res = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res, dg.SkipReason)
    assert "not configured" in res.skip_message


def test_hot_sync_sensor_enforces_failure_backoff(monkeypatch):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "appHotBase000001")

    recent_failure = SimpleNamespace(
        dagster_run=SimpleNamespace(run_id="run-failed-1", status=dg.DagsterRunStatus.FAILURE),
        end_time=datetime.now(timezone.utc) - timedelta(seconds=60),
        update_timestamp=None,
        create_timestamp=None,
    )
    res = _eval_hot_sensor(_FakeInstance(run_records=[recent_failure]))
    assert isinstance(res, dg.SkipReason)
    assert "Backing off after failed run run-failed-1" in res.skip_message


def test_hot_sync_sensor_skips_when_no_hot_bases_configured(monkeypatch):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")
    monkeypatch.delenv("AIRTABLE_SYNC_HOT_BASE_IDS", raising=False)
    monkeypatch.setattr(at_defs, "_query_hot_base_sync_times", lambda _url: {})
    monkeypatch.setattr(at_defs, "_query_last_synced_for_bases", lambda _url, _ids: {})

    res = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res, dg.SkipReason)
    assert "No hot Airtable bases right now" in res.skip_message


def test_hot_sync_sensor_triggers_when_hot_base_due(monkeypatch):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "appHotBase000001")
    monkeypatch.setattr(at_defs, "_query_hot_base_sync_times", lambda _url: {})
    monkeypatch.setattr(at_defs, "_query_catalog_base_status", lambda _url, _ids: None)
    monkeypatch.setattr(
        at_defs,
        "_query_last_synced_for_bases",
        lambda _url, _ids: {"appHotBase000001": datetime.now(timezone.utc) - timedelta(minutes=5)},
    )

    res = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res, dg.RunRequest)
    assert res.run_key.startswith("airtable_hot_sync:")
    assert res.tags["airtable/due_hot_bases"] == "1"


def test_hot_sync_sensor_skips_when_hot_base_recently_synced(monkeypatch):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "appHotBase000001")
    monkeypatch.setattr(at_defs, "_query_hot_base_sync_times", lambda _url: {})
    monkeypatch.setattr(at_defs, "_query_catalog_base_status", lambda _url, _ids: None)
    monkeypatch.setattr(
        at_defs,
        "_query_last_synced_for_bases",
        lambda _url, _ids: {"appHotBase000001": datetime.now(timezone.utc) - timedelta(seconds=5)},
    )

    res = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res, dg.SkipReason)
    assert "No hot Airtable base is due" in res.skip_message


def test_hot_sync_sensor_unions_db_hot_with_pins_and_skips_inaccessible_catalog_bases(monkeypatch):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")

    # 1) Automatic tiering (DB tier='hot') and pins in AIRTABLE_SYNC_HOT_BASE_IDS are both hot.
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "appHotPinned0001")
    monkeypatch.setattr(at_defs, "_query_catalog_base_status", lambda _url, _ids: None)
    monkeypatch.setattr(
        at_defs,
        "_query_hot_base_sync_times",
        lambda _url: {"appHotAutoTier01": datetime.now(timezone.utc) - timedelta(minutes=5)},
    )
    pin_lookups: list[tuple[str, ...]] = []

    def _pin_times(_url, ids):
        pin_lookups.append(tuple(ids))
        return {"appHotPinned0001": datetime.now(timezone.utc) - timedelta(seconds=5)}

    monkeypatch.setattr(at_defs, "_query_last_synced_for_bases", _pin_times)
    res_union = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res_union, dg.RunRequest)
    assert res_union.tags["airtable/due_hot_bases"] == "1"  # the auto-tiered base; the pin is fresh
    assert pin_lookups == [("appHotPinned0001",)]

    # 1b) No pins: the automatically tiered hot bases alone drive the sensor.
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "")
    res_auto_only = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res_auto_only, dg.RunRequest)
    assert res_auto_only.tags["airtable/due_hot_bases"] == "1"
    monkeypatch.setattr(at_defs, "_query_hot_base_sync_times", lambda _url: {})

    # 2) Inaccessible or empty hot base IDs in a populated catalog do not trigger infinite empty runs
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "appInaccessible1,appNoTables00001")
    monkeypatch.setattr(at_defs, "_query_last_synced_for_bases", lambda _url, _ids: {})
    monkeypatch.setattr(
        at_defs,
        "_query_catalog_base_status",
        lambda _url, _ids: {
            "appInaccessible1": (False, True),
            "appNoTables00001": (True, False),
        },
    )
    res_inaccessible = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res_inaccessible, dg.SkipReason)
    assert "inaccessible or have no catalog tables" in res_inaccessible.skip_message

    # 3) Previously-synced base that later lost PAT access is skipped while accessible hot base still runs
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "appAccessible001,appLostAccess002")
    monkeypatch.setattr(
        at_defs,
        "_query_last_synced_for_bases",
        lambda _url, _ids: {
            "appAccessible001": datetime.now(timezone.utc) - timedelta(minutes=10),
            "appLostAccess002": datetime.now(timezone.utc) - timedelta(minutes=10),
        },
    )
    monkeypatch.setattr(
        at_defs,
        "_query_catalog_base_status",
        lambda _url, _ids: {
            "appAccessible001": (True, True),
            "appLostAccess002": (False, True),
        },
    )
    res_mixed = _eval_hot_sensor(_FakeInstance())
    assert isinstance(res_mixed, dg.RunRequest)
    assert res_mixed.tags["airtable/due_hot_bases"] == "1"


def test_airtable_enterprise_resource_resolves_sync_pat(monkeypatch):
    from orpheus_engine.defs.shared.airtable_enterprise import AirtableEnterpriseResource

    for var in ("AIRTABLE_SYNC_PAT", "AIRTABLE_ENTERPRISE_PAT", "AIRTABLE_PERSONAL_ACCESS_TOKEN"):
        monkeypatch.delenv(var, raising=False)

    res = AirtableEnterpriseResource(enterprise_account_id="entSynth01")
    with pytest.raises(ValueError, match="AIRTABLE_SYNC_PAT or AIRTABLE_ENTERPRISE_PAT"):
        res.resolve_api_key()

    # Fallback to AIRTABLE_ENTERPRISE_PAT when AIRTABLE_SYNC_PAT is unset
    monkeypatch.setenv("AIRTABLE_ENTERPRISE_PAT", "patEntFallback123")
    assert res.resolve_api_key() == "patEntFallback123"

    # AIRTABLE_SYNC_PAT takes precedence over AIRTABLE_ENTERPRISE_PAT
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patUnifiedPrimary")
    assert res.resolve_api_key() == "patUnifiedPrimary"

    # Explicit api_key wins when provided
    explicit = AirtableEnterpriseResource(api_key="patExplicit", enterprise_account_id="entSynth01")
    assert explicit.resolve_api_key() == "patExplicit"



def test_only_the_native_sync_writes_raw_all_bases():
    """The 6-hourly airtable_raw_all_bases_sync was retired in 2026-12: no asset, job or
    schedule of it is left, and the native sync assets no longer wait for it."""
    import orpheus_engine.definitions as defs_mod
    from orpheus_engine import schedules
    from orpheus_engine.defs.airtable_sync import definitions as ad

    defs = defs_mod.defs
    keys = {"/".join(k.path) for k in defs.resolve_asset_graph().get_all_asset_keys()}
    assert "airtable_raw_all_bases_sync" not in keys
    assert {"airtable_hot_sync", "airtable_warm_cold_sync", "airtable_daily_reconcile"} <= keys
    assert not hasattr(schedules, "airtable_raw_all_bases_6h_schedule")
    assert not hasattr(schedules, "airtable_dual_writer_active_reason")
    assert not hasattr(ad, "_legacy_raw_all_bases_in_flight")


@pytest.mark.parametrize(
    ("asset_fn", "runner_attr", "mode", "workers_var"),
    [
        (at_defs.airtable_hot_sync, "run_hot_sync", "hot", "AIRTABLE_SYNC_MAX_WORKERS"),
        (at_defs.airtable_warm_cold_sync, "run_warm_cold_sync", "warm_cold", "AIRTABLE_SYNC_WARM_COLD_MAX_WORKERS"),
        (at_defs.airtable_daily_reconcile, "run_reconcile", "reconcile", "AIRTABLE_SYNC_RECONCILE_MAX_WORKERS"),
    ],
)
def test_data_assets_wire_max_workers_and_conn_factory_under_advisory_lock(
    monkeypatch, asset_fn, runner_attr, mode, workers_var
):
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")
    monkeypatch.setenv("AIRTABLE_SYNC_MAX_WORKERS", "5")
    monkeypatch.setenv(workers_var, "6")

    events: list[str] = []
    conns: list[Any] = []

    @contextmanager
    def _track_lock(_url: str, lock_name: str):
        events.append(f"lock_acquired:{lock_name}")
        try:
            yield True
        finally:
            events.append(f"lock_released:{lock_name}")

    class _DummyConn:
        def __init__(self) -> None:
            self.closed = False
            conns.append(self)

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(at_defs, "_try_warehouse_lock", _track_lock)
    monkeypatch.setattr(at_defs, "_connect_warehouse", lambda _url: _DummyConn())

    captured: dict[str, Any] = {}

    def _fake_runner(_client, _conn, **kw):
        captured.update(kw)
        events.append("runner_started")
        wconn = kw["conn_factory"]()
        wconn.close()
        events.append("runner_finished")
        return SyncCycleReport(mode=mode, status="ok", bases_scanned=2, bases_synced=2)

    monkeypatch.setattr(at_defs, runner_attr, _fake_runner)

    res = asset_fn(dg.build_asset_context())
    assert isinstance(res, dg.MaterializeResult)
    assert captured["max_workers"] == 6
    assert callable(captured["conn_factory"])
    if mode == "reconcile":
        budget = captured["budget"]
        assert isinstance(budget, SweepBudget)
        assert budget.may_start() and not budget.must_abort()
        assert callable(captured["progress_fn"])
        assert captured["reconcile_interval_s"] == 86_400
        assert captured["reconcile_chunk_pages"] == 25
        assert captured["due_after_s"] == 64_800
        assert captured["max_age_s"] == 100_800
    if mode == "warm_cold":
        budget = captured["budget"]
        assert isinstance(budget, SweepBudget)
        assert budget.soft_deadline is not None and budget.hard_deadline is not None
        assert captured["hot_stale_after_s"] == 600
        # Tiering failed on the dummy connection; the sweep still ran and says why.
        assert "auto_tier_error" in res.metadata
    assert captured["lock_wait_s"] == 30
    # Main connection + worker connection opened inside lock and both closed before lock release
    assert len(conns) == 2 and all(c.closed for c in conns)
    assert events[0].startswith("lock_acquired:")
    assert events[1:3] == ["runner_started", "runner_finished"]
    assert events[3].startswith("lock_released:")


def test_metadata_assets_accept_real_report_dataclasses(monkeypatch):
    """Ensure catalog and permissions assets read only real fields of their report dataclasses."""
    from orpheus_engine.defs.airtable_sync.permissions import PermissionSyncReport
    from orpheus_engine.defs.airtable_sync.schema_history import CatalogSyncReport

    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("AIRTABLE_ENTERPRISE_ACCOUNT_ID", "entSynthetic00001")
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")

    class _DummyConn:
        def close(self) -> None:
            pass

    monkeypatch.setattr(at_defs, "_connect_warehouse", lambda _url: _DummyConn())
    monkeypatch.setattr(
        at_defs,
        "_table_status_counts",
        lambda _conn: {status: 0 for status in at_defs._TABLE_STATUSES},
    )
    monkeypatch.setattr(
        at_defs,
        "sync_airtable_catalog",
        lambda *_a, **_kw: CatalogSyncReport(
            sync_run_id="run-cat-1",
            status="ok",
            bases_listed=3,
            bases_introspected=2,
            tables_scanned=10,
            fields_scanned=50,
            events_written=4,
            pat_access_missing=1,
            bases_removed=0,
            bases_skipped_locked=0,
            duration_ms=123,
        ),
    )
    perm_calls: list[tuple[Any, dict[str, Any]]] = []

    def _fake_permissions(client, *_a, **kw):
        perm_calls.append((client, kw))
        return PermissionSyncReport(
            sync_run_id="run-perm-1",
            status="ok",
            active_grants=42,
            grants_added=2,
            grants_revoked=1,
            grants_changed=0,
            grants_unchanged=39,
            metadata_updated=0,
            duration_ms=456,
            stats={"bases_scanned": 1395, "bases_shares_forbidden": 0, "orphaned_runs_closed": 2},
        )

    monkeypatch.setattr(at_defs, "sync_airtable_permissions", _fake_permissions)

    cat_res = at_defs.airtable_catalog_sync(dg.build_asset_context())
    assert isinstance(cat_res, dg.MaterializeResult)
    assert cat_res.metadata["sync_run_id"] == "run-cat-1"
    assert cat_res.metadata["pat_access_missing"] == 1
    assert cat_res.metadata["bases_removed"] == 0

    perm_res = at_defs.airtable_permissions_sync(dg.build_asset_context())
    assert isinstance(perm_res, dg.MaterializeResult)
    assert perm_res.metadata["sync_run_id"] == "run-perm-1"
    assert perm_res.metadata["active_grants"] == 42
    assert perm_res.metadata["bases_scanned"] == 1395
    assert perm_res.metadata["orphaned_runs_closed"] == 2
    assert perm_res.metadata["bases_shares_skipped"] == 0
    # The parallel walk runs on its own rate-capped client with the configured workers.
    (client, kw), = perm_calls
    assert kw["max_workers"] == AirtableSyncSettings().permissions_max_workers
    assert client.limiter.global_bucket.rate == AirtableSyncSettings().permissions_global_rate_per_s


def _run_reconcile_asset_with_report(monkeypatch, report: SyncCycleReport) -> Any:
    monkeypatch.setenv("AIRTABLE_SYNC_PAT", "patSynthetic12345.0123456789abcdef" * 2)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")

    @contextmanager
    def _lock(_url: str, _name: str):
        yield True

    class _DummyConn:
        def close(self) -> None:
            pass

    monkeypatch.setattr(at_defs, "_try_warehouse_lock", _lock)
    monkeypatch.setattr(at_defs, "_connect_warehouse", lambda _url: _DummyConn())
    monkeypatch.setattr(at_defs, "run_reconcile", lambda *_a, **_kw: report)
    return at_defs.airtable_daily_reconcile(dg.build_asset_context())


def test_daily_reconcile_fails_when_a_table_goes_without_a_deletion_check_too_long(monkeypatch):
    """A once-a-day run swept a small share of the bases, deferred the rest and still
    reported success. Deferring is normal now (the next 2-hourly run takes it up), but a
    table that has had no completed reconcile for reconcile_max_age_s fails the run."""
    oldest = datetime.now(timezone.utc) - timedelta(hours=47)
    report = SyncCycleReport(
        mode="reconcile", status="ok", bases_scanned=100, bases_synced=6, bases_deferred=94,
        tables_deferred=5, coverage_checked=True, tables_overdue=300, bases_overdue=94,
        oldest_reconciled_at=oldest,
    )
    with pytest.raises(dg.Failure) as exc:
        _run_reconcile_asset_with_report(monkeypatch, report)
    assert "300 table(s) in 94 base(s)" in exc.value.description
    assert "28.0 h" in exc.value.description
    meta = exc.value.metadata
    assert meta["coverage_complete"].value is False
    assert meta["bases_deferred"].value == 94
    assert 46.9 < meta["oldest_reconcile_age_h"].value < 47.1


def test_daily_reconcile_deferral_within_coverage_succeeds_and_says_so(monkeypatch):
    oldest = datetime.now(timezone.utc) - timedelta(hours=20)
    report = SyncCycleReport(
        mode="reconcile", status="ok", bases_scanned=300, bases_synced=250, bases_deferred=50,
        bases_not_due=1097, tables_fresh=12, coverage_checked=True, oldest_reconciled_at=oldest,
    )
    res = _run_reconcile_asset_with_report(monkeypatch, report)
    assert isinstance(res, dg.MaterializeResult)
    meta = res.metadata
    assert meta["coverage_complete"] is True
    assert (meta["tables_overdue"], meta["bases_not_due"], meta["tables_fresh"]) == (0, 1097, 12)
    assert meta["coverage_max_age_h"] == 28.0


def test_daily_reconcile_runs_often_enough_to_take_up_deferred_work():
    """The job runs every 2 hours and each run needs at most its 4 h max_runtime, so a
    table that becomes due is swept well inside the coverage limit: it waits for at
    most one running sweep and the next tick, then the sweep's own budget."""
    settings = AirtableSyncSettings()
    assert at_defs.airtable_daily_reconcile_schedule.cron_schedule == "0 */2 * * *"
    tick_s = at_defs.AIRTABLE_RECONCILE_INTERVAL_H * 3600
    worst_start_s = settings.reconcile_due_after_s + settings.reconcile_hard_deadline_s + tick_s
    assert worst_start_s + settings.reconcile_soft_deadline_s <= settings.reconcile_max_age_s
    assert settings.reconcile_due_after_s <= settings.reconcile_interval_s < settings.reconcile_max_age_s
    with pytest.raises(ValueError):
        AirtableSyncSettings(reconcile_due_after_s=90_000)
    with pytest.raises(ValueError):
        AirtableSyncSettings(reconcile_max_age_s=86_400)


def test_daily_reconcile_time_budget_ends_well_inside_the_job_max_runtime():
    """A full sweep at 8 workers was cancelled at the 4 h max_runtime. The sweep's own budget must end first, with room for the final
    vanished-base pass and for in-flight tables to roll back."""
    settings = AirtableSyncSettings()
    max_runtime_s = int(at_defs.airtable_daily_reconcile_job.tags["dagster/max_runtime"])
    assert settings.reconcile_soft_deadline_s < settings.reconcile_hard_deadline_s
    assert settings.reconcile_hard_deadline_s + 1800 <= max_runtime_s
    assert settings.reconcile_max_workers == 13
    # Every reconcile worker waits on a 1 req/s per-base bucket; all of them together
    # must fit the reconcile job's slice of the token budget.
    reconcile = settings.for_role("reconcile")
    assert settings.reconcile_max_workers * settings.reconcile_per_base_rate_per_s <= reconcile.global_rate_per_s
