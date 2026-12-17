"""The HCB Postgres mirror's own 15-minute job.

Config tests (no network): the job selects only hcb_warehouse_mirror; no other job
selects it; its schedule is staggered from every other schedule, skips while a run
is in flight, is serialized, bounded and never auto-retried; and the asset holds a
warehouse advisory lock while it writes.

Database tests (skipped without initdb/pg_ctl, and the Sling ones without the Sling
binary): the advisory lock refuses a second holder and is released when the holder
ends; and the shipped HCB replication defaults (incremental upsert on id, updated_at
watermark), run through Sling against a throwaway loopback Postgres, pick up inserts
and updates on a second run without a reload and do not duplicate rows when run
again. Two known gaps of the updated_at watermark are pinned down as they behave
today, so a change in Sling's behaviour shows up here: a row tied with the
watermark that commits after a run, and a row that commits late with an updated_at
below the watermark. Neither is ever read by a later incremental run. All data is
fake.
"""

from __future__ import annotations

import copy
import json
import os
import subprocess
from contextlib import closing

import dagster as dg
import psycopg2
import pytest

from orpheus_engine_tests import local_postgres
import yaml

from orpheus_engine import schedules
from orpheus_engine.defs.sling import assets as sling_assets
from orpheus_engine.defs.sling._helpers import (
    WarehouseSyncAlreadyRunning,
    _advisory_lock_key,
    _exclusive_warehouse_sync,
)
from orpheus_engine.defs.sling.assets import hcb_replication_config

HCB_KEY = dg.AssetKey("hcb_warehouse_mirror")


def _evaluate(schedule, instance):
    return schedule.evaluate_tick(dg.build_schedule_context(instance=instance))


def _fake_run(instance, job_name: str, status: dg.DagsterRunStatus):
    from dagster._core.storage.dagster_run import DagsterRun

    run = DagsterRun(job_name=job_name, status=status)
    instance.run_storage.add_run(run)
    return run


def _minutes(cron: str) -> set[int]:
    field = cron.split()[0]
    if field == "*":
        return set(range(60))
    minutes: set[int] = set()
    for part in field.split(","):
        if part.startswith("*/"):
            minutes |= set(range(0, 60, int(part[2:])))
        elif "-" in part:
            start, _, rest = part.partition("-")
            end, _, step = rest.partition("/")
            minutes |= set(range(int(start), int(end) + 1, int(step or 1)))
        else:
            minutes.add(int(part))
    return minutes


# --- Schedule and job selection ---


def test_hcb_job_selects_only_the_hcb_mirror():
    import orpheus_engine.definitions as defs_mod

    graph = defs_mod.defs.resolve_asset_graph()
    assert schedules.materialize_hcb_mirror_job.selection.resolve(graph) == {HCB_KEY}
    assert schedules.hcb_mirror_15min_schedule.job_name == "materialize_hcb_mirror_job"


# Op jobs (no asset selection), each checked by hand not to write the `hcb` tables:
# grant drift reads catalogs; the janitor prunes the Dagster DB; the secret-column
# purge drops only inventory columns that exist, and the HCB streams' selects
# already leave those out, so it finds none in `hcb`.
REVIEWED_OP_JOBS = {
    "warehouse_reader_grant_drift_job",
    "dagster_storage_janitor_job",
    "warehouse_secret_column_purge_job",
    # Reads Dagster and the warehouse read-only; writes only ops.warehouse_integrity_alerts.
    "warehouse_integrity_monitor_job",
    # Changes only roles and grants on base_orchard_*, base_airtable_* and
    # marts_timeline, and writes only ops.warehouse_access_*.
    "warehouse_access_reconcile_job",
    # Changes only the wh_s_ roles, their grants and the marts_scope_* schemas,
    # and writes only ops.warehouse_limited_scopes.
    "warehouse_limited_scopes_job",
}
# Sensors reviewed for which jobs they launch:
# - orchard_data_sync_sensor -> orchard_data_sync_job (writes only base_orchard_* and ops.orchard_*)
# - airtable_hot_sync_sensor -> airtable_hot_sync_job (writes only base_airtable_* and ops.airtable_*)
# - warehouse_access_after_permission_sync_sensor -> warehouse_access_reconcile_job (above)
REVIEWED_SENSORS = {
    "orchard_data_sync_sensor",
    "airtable_hot_sync_sensor",
    "warehouse_access_after_permission_sync_sensor",
}


def test_no_other_job_in_the_code_location_selects_the_hcb_mirror():
    import orpheus_engine.definitions as defs_mod

    graph = defs_mod.defs.resolve_asset_graph()
    selecting, op_jobs = set(), set()
    for job in defs_mod.defs.jobs:
        selection = getattr(job, "selection", None)
        if selection is None:
            op_jobs.add(job.name)
        elif HCB_KEY in selection.resolve(graph, allow_missing=True):
            selecting.add(job.name)
    assert selecting == {"materialize_hcb_mirror_job"}
    # A new op job must be reviewed for writes to `hcb` and added above.
    assert op_jobs == REVIEWED_OP_JOBS
    # A new sensor must be reviewed and added here; none may launch a job that
    # selects the mirror.
    sensors = list(defs_mod.defs.sensors or [])
    assert {s.name for s in sensors} == REVIEWED_SENSORS
    for sensor in sensors:
        for job in sensor.jobs:
            selection = getattr(job, "selection", None)
            if selection is None:  # an op job, reviewed in REVIEWED_OP_JOBS
                assert job.name in REVIEWED_OP_JOBS, sensor.name
                continue
            assert HCB_KEY not in selection.resolve(graph, allow_missing=True), sensor.name
    # The all-assets job lost it in the same change, so the two never overlap.
    assert HCB_KEY not in schedules.materialize_all_assets_job.selection.resolve(
        graph, allow_missing=True
    )


def test_jobs_with_dbt_models_built_on_hcb_do_not_pull_in_the_mirror():
    # dbt assets only load with warehouse credentials, so build a stand-in graph:
    # the mirror, an HCB model on the frequent job, an HCB model on the dbt job,
    # and the DAU models whose upstream mirrors the DAU job auto-includes.
    @dg.asset(name="hcb_warehouse_mirror")
    def mirror():
        return None

    @dg.multi_asset(
        specs=[
            dg.AssetSpec(schedules.FREQUENT_DBT_ASSETS[0], deps=[HCB_KEY], kinds={"dbt"}),
            dg.AssetSpec(["hcb_analytics", "ledger"], deps=[HCB_KEY], kinds={"dbt"}),
            dg.AssetSpec(schedules.HACKATIME_DAU_DBT_ASSETS[0], kinds={"dbt"}),
        ],
        can_subset=True,
    )
    def my_dbt_assets():
        return None

    graph = dg.Definitions(assets=[mirror, my_dbt_assets]).resolve_asset_graph()
    for name, selection in (
        ("frequent", schedules.FREQUENT_SELECTION),
        ("dbt", schedules.DBT_SELECTION),
        ("hackatime_dau", schedules.HACKATIME_DAU_SELECTION),
        ("unified_ysws", schedules.UNIFIED_YSWS_SELECTION),
        ("project_search", schedules.PROJECT_SEARCH_SELECTION),
        ("all_assets", schedules.materialize_all_assets_job.selection),
    ):
        assert HCB_KEY not in selection.resolve(graph, allow_missing=True), name
    assert schedules.HCB_MIRROR_SELECTION.resolve(graph) == {HCB_KEY}


def test_schedule_is_every_15_minutes_staggered_from_every_other_schedule():
    from dagster._utils.schedules import get_smallest_cron_interval
    from datetime import timedelta

    hcb = schedules.hcb_mirror_15min_schedule
    assert hcb.cron_schedule == "2,17,32,47 * * * *"
    assert get_smallest_cron_interval(hcb.cron_schedule, hcb.execution_timezone) == timedelta(minutes=15)
    import orpheus_engine.definitions as defs_mod

    all_schedules = list(defs_mod.defs.schedules)
    assert hcb.name in {s.name for s in all_schedules}
    hcb_minutes = _minutes(hcb.cron_schedule)
    for schedule in all_schedules:
        if schedule.name == hcb.name:
            continue
        crons = schedule.cron_schedule if isinstance(schedule.cron_schedule, list) else [schedule.cron_schedule]
        for cron in crons:
            assert not (hcb_minutes & _minutes(cron)), (schedule.name, cron)


def test_schedule_starts_on_deploy():
    # It replaces the cadence the all-assets job gave HCB in the same change.
    assert schedules.hcb_mirror_15min_schedule.default_status == dg.DefaultScheduleStatus.RUNNING


# --- Overlap protection ---


class TestOverlapProtection:
    def test_requests_a_run_when_idle(self):
        with dg.instance_for_test() as inst:
            assert _evaluate(schedules.hcb_mirror_15min_schedule, inst).run_requests

    @pytest.mark.parametrize(
        "status",
        [dg.DagsterRunStatus.STARTED, dg.DagsterRunStatus.NOT_STARTED, dg.DagsterRunStatus.CANCELING],
    )
    def test_skips_while_an_hcb_run_is_in_flight(self, status):
        with dg.instance_for_test() as inst:
            _fake_run(inst, "materialize_hcb_mirror_job", status)
            result = _evaluate(schedules.hcb_mirror_15min_schedule, inst)
            assert not result.run_requests
            assert "still" in result.skip_message

    def test_finished_runs_and_other_jobs_do_not_block(self):
        with dg.instance_for_test() as inst:
            _fake_run(inst, "materialize_hcb_mirror_job", dg.DagsterRunStatus.FAILURE)
            _fake_run(inst, "materialize_hcb_mirror_job", dg.DagsterRunStatus.SUCCESS)
            _fake_run(inst, "materialize_all_assets_job", dg.DagsterRunStatus.STARTED)
            assert _evaluate(schedules.hcb_mirror_15min_schedule, inst).run_requests

    def test_job_is_serialized_bounded_and_never_auto_retried(self):
        tags = schedules.materialize_hcb_mirror_job.tags
        # docker_deploy/dagster.yaml queues a second run with the same value.
        assert tags["orpheus/serial-job"] == "materialize_hcb_mirror_job"
        assert tags["dagster/max_retries"] == "0"
        # Above the 30-minute source statement_timeout, so Postgres cancels a
        # stuck read before run monitoring kills the run, and well under an hour.
        max_runtime = int(tags["dagster/max_runtime"])
        assert int(sling_assets.HCB_SOURCE_STATEMENT_TIMEOUT_MS) // 1000 < max_runtime <= 3600

    def test_asset_writes_only_inside_the_advisory_lock(self, monkeypatch):
        events: list[str] = []

        class _Lock:
            def __init__(self, name):
                events.append(f"lock:{name}")

            def __enter__(self):
                events.append("acquired")

            def __exit__(self, *exc):
                events.append("released")
                return False

        class _Sling:
            def replicate(self, context, replication_config):
                events.append("replicate")
                # The module's current config: test_sling_orchard_connections
                # reloads sling.assets, which can leave this file's import stale.
                assert replication_config is sling_assets.hcb_replication_config
                return iter(())

        monkeypatch.setattr(sling_assets, "_exclusive_warehouse_sync", _Lock)
        monkeypatch.setattr(
            sling_assets, "_ensure_incremental_target_indexes",
            lambda context, config: events.append("indexes"),
        )
        sling_assets.hcb_warehouse_mirror(context=dg.build_asset_context(), sling=_Sling())
        assert events == ["lock:hcb_warehouse_mirror", "acquired", "indexes", "replicate", "released"]

    def test_asset_does_not_replicate_when_another_copy_holds_the_lock(self, monkeypatch):
        calls: list[str] = []

        def _held(name):
            raise WarehouseSyncAlreadyRunning(name)

        class _Sling:
            def replicate(self, **kwargs):
                calls.append("replicate")
                return iter(())

        monkeypatch.setattr(sling_assets, "_exclusive_warehouse_sync", _held)
        monkeypatch.setattr(
            sling_assets, "_ensure_incremental_target_indexes",
            lambda context, config: calls.append("indexes"),
        )
        with pytest.raises(WarehouseSyncAlreadyRunning):
            sling_assets.hcb_warehouse_mirror(context=dg.build_asset_context(), sling=_Sling())
        assert calls == []

    def test_lock_key_is_stable(self):
        # A changed key would let an old and a new deploy run side by side.
        assert _advisory_lock_key("hcb_warehouse_mirror") == _advisory_lock_key("hcb_warehouse_mirror")
        assert -(2**63) <= _advisory_lock_key("hcb_warehouse_mirror") < 2**63
        assert _advisory_lock_key("hcb_warehouse_mirror") != _advisory_lock_key("auth_warehouse_mirror")


# --- Throwaway Postgres (and Sling) ---


def _sling_bin() -> str | None:
    try:
        import sling

        path = sling.SLING_BIN
    except Exception:  # noqa: BLE001
        return None
    return path if path and os.path.exists(path) else None


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    pg = local_postgres.start(tmp_path_factory.mktemp("pg"))
    root, port = pg.root, pg.port

    def url(dbname: str) -> str:
        return f"postgresql://postgres@127.0.0.1:{port}/{dbname}"

    def connect(dbname: str, autocommit: bool = True):
        conn = psycopg2.connect(url(dbname))
        conn.autocommit = autocommit
        return conn

    try:
        with closing(connect("postgres")) as conn, conn.cursor() as cur:
            cur.execute("CREATE DATABASE hcb_source")
            cur.execute("CREATE DATABASE warehouse")
        yield {"port": port, "root": root, "url": url, "connect": connect}
    finally:
        pg.stop()


class TestAdvisoryLock:
    def test_second_holder_is_refused_until_the_first_ends(self, cluster):
        url = cluster["url"]("warehouse")
        with _exclusive_warehouse_sync("hcb_warehouse_mirror", warehouse_url=url):
            with pytest.raises(WarehouseSyncAlreadyRunning):
                with _exclusive_warehouse_sync("hcb_warehouse_mirror", warehouse_url=url):
                    pytest.fail("a second copy must not get the lock")
            # A different sync's lock is independent.
            with _exclusive_warehouse_sync("auth_warehouse_mirror", warehouse_url=url):
                pass
        with _exclusive_warehouse_sync("hcb_warehouse_mirror", warehouse_url=url):
            pass

    def test_lock_is_released_when_the_body_raises(self, cluster):
        url = cluster["url"]("warehouse")
        with pytest.raises(RuntimeError):
            with _exclusive_warehouse_sync("hcb_warehouse_mirror", warehouse_url=url):
                raise RuntimeError("sling failed")
        with _exclusive_warehouse_sync("hcb_warehouse_mirror", warehouse_url=url):
            pass

    def test_lock_is_released_when_the_holding_session_dies(self, cluster):
        key = _advisory_lock_key("hcb_warehouse_mirror")
        holder = cluster["connect"]("warehouse")
        with holder.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (key,))
            assert cur.fetchone() == (True,)
            cur.execute("SELECT pg_backend_pid()")
            pid = cur.fetchone()[0]
        url = cluster["url"]("warehouse")
        with pytest.raises(WarehouseSyncAlreadyRunning):
            with _exclusive_warehouse_sync("hcb_warehouse_mirror", warehouse_url=url):
                pass
        with closing(cluster["connect"]("postgres")) as admin, admin.cursor() as cur:
            cur.execute("SELECT pg_terminate_backend(%s)", (pid,))
        holder.close()
        with _exclusive_warehouse_sync("hcb_warehouse_mirror", warehouse_url=url):
            pass


# --- The shipped incremental defaults, end to end through Sling ---

STREAM = "public.organizer_positions"  # a stream on the shipped defaults (config None)


@pytest.fixture(scope="module")
def sling_cluster(cluster):
    sling_bin = _sling_bin()
    if not sling_bin:
        pytest.skip("Sling binary not installed")
    assert hcb_replication_config["streams"][STREAM] is None
    with closing(cluster["connect"]("hcb_source")) as conn, conn.cursor() as cur:
        # As in HCB's db/schema.rb: Rails timestamps without time zone.
        cur.execute(
            "CREATE TABLE public.organizer_positions (id bigserial PRIMARY KEY, user_id bigint, "
            "event_id bigint, created_at timestamp NOT NULL, updated_at timestamp NOT NULL)"
        )
        cur.execute(
            "INSERT INTO public.organizer_positions (user_id, event_id, created_at, updated_at) "
            "SELECT g, g % 7, ts, ts FROM (SELECT g, timestamp '2025-01-01' + g * interval '1 minute' AS ts "
            "FROM generate_series(1, 500) g) s"
        )
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_hcb")
    return {**cluster, "sling": sling_bin}


def _run_sling(c) -> str:
    config = copy.deepcopy(hcb_replication_config)
    config["streams"] = {STREAM: config["streams"][STREAM]}
    source = {"type": "postgres", "host": "127.0.0.1", "port": c["port"], "database": "hcb_source",
              "user": "postgres", "sslmode": "disable"}
    target = {"type": "postgres", "host": "127.0.0.1", "port": c["port"], "database": "warehouse",
              "user": "postgres", "sslmode": "disable"}
    path = c["root"] / "replication.yaml"
    path.write_text(yaml.safe_dump(config))
    env = dict(os.environ, HCB_DB=json.dumps(source), WAREHOUSE_DB=json.dumps(target),
               SLING_HOME_DIR=str(c["root"] / "sling-home"))
    run = subprocess.run([c["sling"], "run", "-r", str(path)], env=env,
                         capture_output=True, text=True, timeout=300, check=False)
    output = run.stdout + run.stderr
    assert run.returncode == 0, output[-2000:]
    return output


def _target(c, sql: str, params=()):
    with closing(c["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def _source(c, sql: str, params=()):
    with closing(c["connect"]("hcb_source")) as conn, conn.cursor() as cur:
        cur.execute(sql, params)


def _counts(c):
    return _target(c, "SELECT count(*), count(DISTINCT id) FROM base_hcb.organizer_positions")[0]


@pytest.fixture(scope="module")
def first_load(sling_cluster):
    _run_sling(sling_cluster)
    return sling_cluster


class TestIncrementalWatermark:
    """Ordered: each test builds on the previous run's target state."""

    def test_first_run_loads_every_row(self, first_load):
        assert _counts(first_load) == (500, 500)

    def test_second_run_picks_up_inserts_and_updates_without_a_reload(self, first_load):
        c = first_load
        _source(c, "UPDATE public.organizer_positions SET event_id = 99, updated_at = '2026-06-01 00:00:00' "
                   "WHERE id IN (1, 2)")
        _source(c, "INSERT INTO public.organizer_positions (user_id, event_id, created_at, updated_at) "
                   "VALUES (1001, 5, '2026-06-01 00:00:01', '2026-06-01 00:00:01')")
        output = _run_sling(c)
        # Only the changed rows are read; nothing is truncated or reloaded.
        assert 'inserted 3 rows into "base_hcb"."organizer_positions"' in output
        assert _counts(c) == (501, 501)
        assert _target(c, "SELECT id FROM base_hcb.organizer_positions WHERE event_id = 99 ORDER BY id") == [(1,), (2,)]

    def test_rerun_without_changes_reads_nothing_and_duplicates_nothing(self, first_load):
        c = first_load
        output = _run_sling(c)
        assert 'inserted 0 rows into "base_hcb"."organizer_positions"' in output
        assert _counts(c) == (501, 501)

    def test_rows_tied_in_one_run_are_all_copied_once(self, first_load):
        c = first_load
        _source(c, "INSERT INTO public.organizer_positions (user_id, event_id, created_at, updated_at) "
                   "SELECT 1100 + g, 1, '2026-06-15 12:00:00', '2026-06-15 12:00:00' FROM generate_series(1, 5) g")
        output = _run_sling(c)
        assert 'inserted 5 rows into "base_hcb"."organizer_positions"' in output
        assert _counts(c) == (506, 506)

    def test_row_tied_with_the_watermark_committed_after_a_run_is_missed(self, first_load):
        """KNOWN GAP (unchanged by the 15-minute schedule).

        Sling (1.5.4) reads `updated_at > max(updated_at)` of the warehouse
        table, a strict comparison. A row that commits after a run, with an
        updated_at exactly equal to the newest one that run copied, is never
        read by a later incremental run. HCB stamps updated_at in microseconds,
        so an exact tie needs two writes in the same microsecond, or a write
        that copies another row's updated_at; rare, but not impossible.
        """
        c = first_load
        (watermark,) = _target(c, "SELECT max(updated_at) FROM base_hcb.organizer_positions")[0]
        _source(c, "INSERT INTO public.organizer_positions (user_id, event_id, created_at, updated_at) "
                   "VALUES (1002, 6, %s, %s)", (watermark, watermark))
        output = _run_sling(c)
        assert 'inserted 0 rows into "base_hcb"."organizer_positions"' in output
        assert _target(c, "SELECT count(*) FROM base_hcb.organizer_positions WHERE user_id = 1002") == [(0,)]
        assert _counts(c) == (506, 506)

    def test_late_commit_below_the_watermark_is_missed(self, first_load):
        """KNOWN GAP (unchanged by the 15-minute schedule).

        Rails stamps updated_at when it writes the row, not when the transaction
        commits. If a run reads while such a transaction is still open, and a
        row with a later updated_at has already committed, the watermark moves
        past the open row. When it commits, its updated_at is below the
        watermark, so no later incremental run reads it. The row stays missing
        (insert) or out of date (update) until it changes again or the stream is
        reloaded. A shorter interval does not widen the window per run, but
        there are more runs to fall into it. Fixing it needs a read overlap
        (re-read a lookback window and upsert on id) or a periodic id
        reconciliation; neither is in the shipped config.
        """
        c = first_load
        late = c["connect"]("hcb_source", autocommit=False)
        try:
            with late.cursor() as cur:
                cur.execute(
                    "INSERT INTO public.organizer_positions (user_id, event_id, created_at, updated_at) "
                    "VALUES (2001, 1, '2026-07-01 00:00:00', '2026-07-01 00:00:00')"
                )
            _source(c, "INSERT INTO public.organizer_positions (user_id, event_id, created_at, updated_at) "
                       "VALUES (2002, 1, '2026-07-01 00:00:05', '2026-07-01 00:00:05')")
            _run_sling(c)  # reads while the first insert is still uncommitted
            late.commit()
        finally:
            late.close()
        _run_sling(c)
        _run_sling(c)
        copied = {row[0] for row in _target(c, "SELECT user_id FROM base_hcb.organizer_positions WHERE user_id >= 2001")}
        assert copied == {2002}, "the late-committed row is not mirrored (known gap)"
        assert _counts(c)[0] == _counts(c)[1]
