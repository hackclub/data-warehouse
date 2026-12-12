"""Automatic Airtable tiering, the per-job rate budget, chunked reconcile locking and
Component Library classification.

Strictly synthetic fixtures (public repo): made-up base, table and workspace ids.
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg2
import pytest

from orpheus_engine.defs.airtable_sync import (
    AirtableSyncSettings,
    BaseActivity,
    TieringPolicy,
    acquire_table_lock,
    apply_auto_tiering,
    decide_tiers,
    hot_bases_kept_fresh,
    order_bases_for_incremental,
    run_reconcile,
    run_sync_cycle,
    run_warm_cold_sync,
    sync_airtable_catalog,
    sync_table,
)
from orpheus_engine.defs.airtable_sync import engine as sync_engine
from orpheus_engine.defs.airtable_sync.config import RATE_ROLE_FIELDS, RATE_ROLES, TOKEN_RATE_CAP_PER_S
from orpheus_engine.defs.airtable_sync.engine import airtable_table_lock_key
from orpheus_engine.defs.airtable_sync.tiering import MANUAL
from orpheus_engine_tests.test_airtable_sync import FakeDualWriteClient, FakePatClient, _n, _q, _wh
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)

NOW = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
POLICY = TieringPolicy()


def _act(base_id: str, tier: str = "warm", *, auto: str | None = None, bins: int = 0, rows: int = 0,
         changed_ago: timedelta | None = None, tier_ago: timedelta = timedelta(days=1)) -> BaseActivity:
    return BaseActivity(
        base_id=base_id,
        tier=tier,
        auto_tier=auto if auto is not None else tier,
        tier_changed_at=NOW - tier_ago,
        last_changed_at=None if changed_ago is None else NOW - changed_ago,
        active_bins=bins,
        rows_changed=rows,
    )


def _decide(*bases: BaseActivity, policy: TieringPolicy = POLICY, pinned=()) -> dict[str, Any]:
    return {d.base_id: d for d in decide_tiers(bases, policy, now=NOW, pinned=pinned)}


# --- Tiering rules (pure) -------------------------------------------------------------------


def test_sustained_changes_promote_but_one_burst_does_not():
    d = _decide(
        _act("appSustained0001", bins=2, rows=40, changed_ago=timedelta(minutes=3)),
        _act("appOneBurst00001", bins=1, rows=900, changed_ago=timedelta(minutes=3)),
        _act("appQuiet00000001", changed_ago=timedelta(days=2)),
    )
    assert (d["appSustained0001"].new_tier, d["appSustained0001"].reason) == ("hot", "promoted_active")
    assert d["appSustained0001"].restart_clock
    assert d["appOneBurst00001"].new_tier == "warm" and not d["appOneBurst00001"].changed
    assert d["appQuiet00000001"].new_tier == "warm"


def test_bulk_rewrites_stay_out_of_hot():
    d = _decide(
        _act("appBulkRewrite01", bins=6, rows=6 * 20_000, changed_ago=timedelta(minutes=1)),
        _act("appBulkWasHot001", "hot", bins=6, rows=6 * 20_000, changed_ago=timedelta(minutes=1)),
    )
    assert (d["appBulkRewrite01"].new_tier, d["appBulkRewrite01"].reason) == ("warm", "bulk_changes")
    assert (d["appBulkWasHot001"].new_tier, d["appBulkWasHot001"].reason) == ("warm", "bulk_changes")


def test_hot_stays_hot_while_changing_and_demotes_after_idle_then_goes_cold():
    d = _decide(
        _act("appStillActive01", "hot", changed_ago=timedelta(minutes=90), tier_ago=timedelta(hours=5)),
        _act("appWentIdle00001", "hot", changed_ago=timedelta(hours=3), tier_ago=timedelta(hours=5)),
        # Just promoted: the tier clock protects it even though its last change is older.
        _act("appJustPromoted1", "hot", changed_ago=timedelta(hours=3), tier_ago=timedelta(minutes=10)),
        _act("appIdleForAWeek1", "warm", changed_ago=timedelta(days=8), tier_ago=timedelta(days=8)),
        _act("appNeverChanged1", "warm", changed_ago=None, tier_ago=timedelta(days=8)),
        _act("appNewlyTracked1", "warm", changed_ago=None, tier_ago=timedelta(days=1)),
    )
    assert d["appStillActive01"].new_tier == "hot" and not d["appStillActive01"].changed
    assert (d["appWentIdle00001"].new_tier, d["appWentIdle00001"].reason) == ("warm", "idle")
    assert d["appJustPromoted1"].new_tier == "hot"
    assert d["appIdleForAWeek1"].new_tier == "cold" and d["appIdleForAWeek1"].restart_clock
    assert d["appNeverChanged1"].new_tier == "cold"
    assert d["appNewlyTracked1"].new_tier == "warm"


def test_idle_hot_base_steps_down_to_warm_not_straight_to_cold():
    d = _decide(_act("appLongIdleHot01", "hot", changed_ago=timedelta(days=30), tier_ago=timedelta(days=30)))
    assert d["appLongIdleHot01"].new_tier == "warm"


def test_cold_base_with_any_change_returns_to_warm():
    d = _decide(_act("appColdWakes0001", "cold", bins=1, rows=3, changed_ago=timedelta(minutes=5),
                     tier_ago=timedelta(days=9)))
    assert d["appColdWakes0001"].new_tier == "warm" and d["appColdWakes0001"].changed


def test_cap_keeps_the_most_active_and_counts_pins():
    policy = TieringPolicy(max_hot_bases=2)
    d = _decide(
        _act("appPinned0000001", changed_ago=None),
        _act("appMostActive001", bins=6, rows=60, changed_ago=timedelta(minutes=1)),
        _act("appLessActive001", "hot", bins=3, rows=30, changed_ago=timedelta(minutes=1)),
        _act("appLeastActive01", bins=2, rows=20, changed_ago=timedelta(minutes=1)),
        policy=policy,
        pinned=["appPinned0000001"],
    )
    assert d["appPinned0000001"].new_tier == "hot" and d["appPinned0000001"].reason == "pinned"
    # The hot base still meets the bar and keeps the one free slot; warm ones wait.
    assert d["appLessActive001"].new_tier == "hot" and not d["appLessActive001"].changed
    assert (d["appMostActive001"].new_tier, d["appMostActive001"].reason) == ("warm", "hot_cap")
    assert (d["appLeastActive01"].new_tier, d["appLeastActive01"].reason) == ("warm", "hot_cap")
    # With no incumbent, the most active wins the slot.
    d = _decide(
        _act("appPinned0000001", changed_ago=None),
        _act("appMostActive001", bins=6, rows=60, changed_ago=timedelta(minutes=1)),
        _act("appLeastActive01", bins=2, rows=20, changed_ago=timedelta(minutes=1)),
        policy=policy,
        pinned=["appPinned0000001"],
    )
    assert d["appMostActive001"].new_tier == "hot" and d["appLeastActive01"].new_tier == "warm"


def test_a_hot_base_keeps_its_slot_against_an_equally_active_challenger():
    policy = TieringPolicy(max_hot_bases=1)
    d = _decide(
        _act("appIncumbent0001", "hot", bins=3, rows=30, changed_ago=timedelta(minutes=9)),
        _act("appChallenger001", bins=3, rows=30, changed_ago=timedelta(minutes=1)),
        policy=policy,
    )
    assert d["appIncumbent0001"].new_tier == "hot" and not d["appIncumbent0001"].changed
    assert (d["appChallenger001"].new_tier, d["appChallenger001"].reason) == ("warm", "hot_cap")
    # An incumbent still meeting the promotion bar keeps its slot even against a busier one.
    d = _decide(
        _act("appIncumbent0001", "hot", bins=2, rows=20, changed_ago=timedelta(minutes=9)),
        _act("appChallenger001", bins=5, rows=50, changed_ago=timedelta(minutes=1)),
        policy=policy,
    )
    assert d["appIncumbent0001"].new_tier == "hot" and d["appChallenger001"].new_tier == "warm"
    # One that has slowed below the bar (but is not idle yet) gives the slot up.
    d = _decide(
        _act("appIncumbent0001", "hot", bins=1, rows=10, changed_ago=timedelta(minutes=9)),
        _act("appChallenger001", bins=2, rows=20, changed_ago=timedelta(minutes=1)),
        policy=policy,
    )
    assert d["appChallenger001"].new_tier == "hot"
    assert (d["appIncumbent0001"].new_tier, d["appIncumbent0001"].reason) == ("warm", "hot_cap")


def test_pins_never_demote_and_a_zero_cap_still_keeps_pins():
    d = _decide(
        _act("appPinnedIdle001", "hot", changed_ago=timedelta(days=60), tier_ago=timedelta(days=60)),
        policy=TieringPolicy(max_hot_bases=0),
        pinned=["appPinnedIdle001"],
    )
    assert d["appPinnedIdle001"].new_tier == "hot"


def test_a_manual_tier_change_is_held_then_managed_again():
    # The ops API promoted a base: tier hot, but auto_tier still says warm.
    noticed = _decide(_act("appManualHot0001", "hot", auto="warm", changed_ago=timedelta(days=3)))
    d = noticed["appManualHot0001"]
    assert (d.new_tier, d.auto_tier, d.reason, d.restart_clock) == ("hot", MANUAL, "manual_change_held", True)

    held = _decide(_act("appManualHot0001", "hot", auto=MANUAL, changed_ago=timedelta(days=3),
                        tier_ago=timedelta(minutes=30)))
    assert held["appManualHot0001"].new_tier == "hot" and not held["appManualHot0001"].restart_clock

    released = _decide(_act("appManualHot0001", "hot", auto=MANUAL, changed_ago=timedelta(days=3),
                            tier_ago=timedelta(hours=3)))
    assert (released["appManualHot0001"].new_tier, released["appManualHot0001"].auto_tier) == ("warm", "warm")

    # A manual demotion of an active base is held too, instead of being undone at once.
    demoted = _decide(_act("appManualWarm001", "warm", auto="hot", bins=5, rows=50,
                           changed_ago=timedelta(minutes=1)))
    assert demoted["appManualWarm001"].new_tier == "warm"
    assert demoted["appManualWarm001"].reason == "manual_change_held"


def test_a_hot_base_never_tiered_before_counts_as_manual():
    legacy = BaseActivity("appLegacyHot0001", "hot", None, NOW - timedelta(days=1), None)
    d = _decide(legacy)
    assert d["appLegacyHot0001"].new_tier == "hot" and d["appLegacyHot0001"].reason == "manual_change_held"
    fresh = BaseActivity("appLegacyWarm001", "warm", None, NOW - timedelta(days=1), None, 2, 10)
    assert decide_tiers([fresh], POLICY, now=NOW)[0].new_tier == "hot"


def test_order_bases_for_incremental_puts_never_synced_then_warm_then_cold_stalest_first():
    bases = [{"id": b} for b in ("appColdOld000001", "appWarmNew000001", "appWarmOld000001", "appNever00000001")]
    stats = {
        "appColdOld000001": ("cold", NOW - timedelta(minutes=30)),
        "appWarmNew000001": ("warm", NOW - timedelta(minutes=2)),
        "appWarmOld000001": ("warm", NOW - timedelta(minutes=12)),
    }
    assert [b["id"] for b in order_bases_for_incremental(bases, stats)] == [
        "appNever00000001", "appWarmOld000001", "appWarmNew000001", "appColdOld000001",
    ]


# --- Rate budget ---------------------------------------------------------------------------


def test_job_rate_slices_fit_the_token_cap_and_for_role_applies_them():
    settings = AirtableSyncSettings()
    total = sum(getattr(settings, field) for field in RATE_ROLE_FIELDS.values())
    assert total <= TOKEN_RATE_CAP_PER_S - 4  # keep headroom for retries and clock skew
    for role in RATE_ROLES:
        sliced = settings.for_role(role)
        assert sliced.global_rate_per_s == getattr(settings, RATE_ROLE_FIELDS[role])
        assert sliced.per_base_rate_per_s <= sliced.global_rate_per_s
        assert sliced.global_burst <= sliced.global_rate_per_s
    # Workers x per-base rate fill (and never need more than) the job's slice.
    assert settings.warm_cold_max_workers * settings.per_base_rate_per_s >= settings.warm_cold_rate_per_s
    assert settings.reconcile_max_workers * settings.reconcile_per_base_rate_per_s <= settings.reconcile_rate_per_s
    # A full warm/cold sweep (~7,100 requests for ~1,400 bases) fits well inside 15 minutes.
    assert 7_100 / settings.warm_cold_rate_per_s < 10 * 60
    # A full reconcile (~120k pages) at ~9 pages/s takes about 3.7 h: more
    # than one run's soft deadline, but well inside the hours between a table coming
    # due and it counting as overdue, which the 2-hourly runs fill.
    full_sweep_s = 120_000 / 9
    assert full_sweep_s > settings.reconcile_soft_deadline_s
    assert full_sweep_s < settings.reconcile_max_age_s - settings.reconcile_due_after_s
    # The daily catalog sweep (~1,400 schema reads) is not rate-bound at the catalog's
    # slice, and its introspection budget leaves at least 4 minutes under the job limit.
    from orpheus_engine.defs.airtable_sync import definitions as at_defs

    assert 1_400 / settings.catalog_rate_per_s < at_defs.AIRTABLE_CATALOG_INTROSPECT_BUDGET_S
    assert at_defs.AIRTABLE_CATALOG_INTROSPECT_BUDGET_S + 4 * 60 <= at_defs.AIRTABLE_METADATA_MAX_RUNTIME_S
    assert int(at_defs.airtable_metadata_sync_job.tags["dagster/max_runtime"]) == at_defs.AIRTABLE_METADATA_MAX_RUNTIME_S
    with pytest.raises(ValueError, match="unknown Airtable rate role"):
        settings.for_role("everything")


def test_slices_over_the_token_cap_are_rejected():
    with pytest.raises(ValueError, match="over the token"):
        AirtableSyncSettings(warm_cold_rate_per_s=30.0)
    with pytest.raises(ValueError, match="over the token"):
        AirtableSyncSettings.from_env({"AIRTABLE_SYNC_HOT_RATE_PER_S": "25"})
    with pytest.raises(ValueError, match="hot_idle_s"):
        AirtableSyncSettings(hot_idle_s=60)


def test_warm_cold_schedule_meets_the_15_minute_target():
    from dagster._utils.schedules import get_smallest_cron_interval

    from orpheus_engine.defs.airtable_sync import definitions as at_defs

    sched = at_defs.airtable_warm_cold_schedule
    settings = AirtableSyncSettings()
    cadence = get_smallest_cron_interval(sched.cron_schedule, sched.execution_timezone)
    assert cadence == timedelta(minutes=5)
    max_runtime_s = int(at_defs.airtable_warm_cold_sync_job.tags["dagster/max_runtime"])
    assert settings.warm_cold_hard_deadline_s < max_runtime_s
    assert settings.hot_stale_after_s <= 15 * 60


# --- Real Postgres: change log, tiering, hot exclusion -------------------------------------

BASE_ACTIVE = "appTierActive001"
BASE_QUIET = "appTierQuiet0001"
TBL_ACTIVE = "tblTierActive001"
TBL_QUIET = "tblTierQuiet0001"


def _one_table(tid: str) -> list[dict[str, Any]]:
    return [{"id": tid, "name": "Rows", "fields": [{"id": "fldV", "name": "V", "type": "singleLineText"}]}]


def _page(records: list[tuple[str, str]], at: datetime) -> tuple[dict[str, Any], datetime]:
    return {"records": [{"id": rid, "fields": {"fldV": v}} for rid, v in records]}, at


def test_change_log_records_only_real_incremental_changes_and_drives_tiering_real_postgres(
    ephemeral_pg,  # noqa: F811
):
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_tier_changes"))
    t0 = datetime.now(timezone.utc) - timedelta(minutes=50)
    client = FakeDualWriteClient(
        bases=[{"id": BASE_ACTIVE, "name": "Active"}, {"id": BASE_QUIET, "name": "Quiet"}],
        tables_by_base={BASE_ACTIVE: _one_table(TBL_ACTIVE), BASE_QUIET: _one_table(TBL_QUIET)},
        pages_by_table={
            (BASE_ACTIVE, TBL_ACTIVE): [_page([("recA1", "a"), ("recA2", "b")], t0)],
            (BASE_QUIET, TBL_QUIET): [_page([("recQ1", "q")], t0)],
        },
    )
    # First sync is a full backfill: not activity.
    assert run_sync_cycle(client, conn, mode="incremental", now_fn=lambda: t0).status == "ok"
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_change_log") == 0

    # An incremental pass that re-fetches unchanged rows (the 5-minute overlap) is not activity.
    t1 = t0 + timedelta(minutes=12)
    client.pages_by_table[(BASE_QUIET, TBL_QUIET)] = [_page([("recQ1", "q")], t1)]
    client.pages_by_table[(BASE_ACTIVE, TBL_ACTIVE)] = [_page([("recA1", "a2")], t1)]
    run_sync_cycle(client, conn, mode="incremental", now_fn=lambda: t1)
    assert _q(conn, "SELECT base_id, rows_changed FROM ops.airtable_sync_change_log") == [(BASE_ACTIVE, 1)]

    # A reconcile that rewrites a row is not activity either (it corrects missed changes).
    t2 = t0 + timedelta(minutes=13)
    client.pages_by_table[(BASE_QUIET, TBL_QUIET)] = [_page([("recQ1", "q-fixed")], t2)]
    run_reconcile(client, conn, base_ids=[BASE_QUIET], confirm_deletes_via_api=False, now_fn=lambda: t2)
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_change_log WHERE base_id = %s", (BASE_QUIET,)) == 0

    # One active window is not enough to promote.
    report, _ = apply_auto_tiering(conn, POLICY)
    assert report.promoted == []

    # A second change in another 10-minute window promotes the active base.
    t3 = t0 + timedelta(minutes=35)
    client.pages_by_table[(BASE_ACTIVE, TBL_ACTIVE)] = [_page([("recA2", "b2")], t3)]
    run_sync_cycle(client, conn, mode="incremental", base_ids=[BASE_ACTIVE], now_fn=lambda: t3)
    assert _q(conn, "SELECT last_changed_at FROM ops.airtable_sync_state WHERE base_id = %s", (BASE_ACTIVE,)) == [(t3,)]
    report, _ = apply_auto_tiering(conn, POLICY)
    assert report.promoted == [BASE_ACTIVE]
    assert _q(conn, "SELECT tier, auto_tier FROM ops.airtable_sync_state WHERE base_id = %s", (BASE_ACTIVE,)) == [
        ("hot", "hot")]
    assert _q(conn, "SELECT tier FROM ops.airtable_sync_state WHERE base_id = %s", (BASE_QUIET,)) == [("warm",)]

    # Re-running changes nothing; a dry run never writes.
    report, decisions = apply_auto_tiering(conn, POLICY, dry_run=True)
    assert report.promoted == [] and all(not d.changed for d in decisions)

    # Hours later with no change, the base goes back to warm; old log rows are pruned.
    later = datetime.now(timezone.utc) + timedelta(days=9)
    report, _ = apply_auto_tiering(conn, POLICY, now=later)
    assert report.demoted == [BASE_ACTIVE] and report.change_log_pruned == 2
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_change_log") == 0
    conn.close()


def test_ops_api_tier_change_is_held_by_auto_tiering_real_postgres(ephemeral_pg):  # noqa: F811
    from warehouse_ops.operations import airtable_set_tier

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_tier_manual"))
    t0 = datetime.now(timezone.utc) - timedelta(minutes=5)
    client = FakeDualWriteClient(
        bases=[{"id": BASE_QUIET, "name": "Quiet"}],
        tables_by_base={BASE_QUIET: _one_table(TBL_QUIET)},
        pages_by_table={(BASE_QUIET, TBL_QUIET): [_page([("recQ1", "q")], t0)]},
    )
    run_sync_cycle(client, conn, mode="incremental", now_fn=lambda: t0)
    apply_auto_tiering(conn, POLICY)  # marks the base as automatically managed (warm)
    airtable_set_tier(conn, BASE_QUIET, True, max_hot_bases=25)

    report, _ = apply_auto_tiering(conn, POLICY)
    assert report.manual_holds == 1 and report.demoted == []
    assert _q(conn, "SELECT tier, auto_tier FROM ops.airtable_sync_state") == [("hot", MANUAL)]
    report, _ = apply_auto_tiering(conn, POLICY, now=datetime.now(timezone.utc) + timedelta(hours=3))
    assert report.demoted == [BASE_QUIET]
    conn.close()


def test_warm_cold_sweep_takes_back_hot_bases_the_hot_sync_leaves_stale_real_postgres(
    ephemeral_pg,  # noqa: F811
):
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_tier_hot_stale"))
    now = datetime.now(timezone.utc)
    t_old = now - timedelta(minutes=30)
    client = FakeDualWriteClient(
        bases=[{"id": BASE_ACTIVE, "name": "Active"}, {"id": BASE_QUIET, "name": "Quiet"}],
        tables_by_base={BASE_ACTIVE: _one_table(TBL_ACTIVE), BASE_QUIET: _one_table(TBL_QUIET)},
        pages_by_table={
            (BASE_ACTIVE, TBL_ACTIVE): [_page([("recA1", "a")], t_old)],
            (BASE_QUIET, TBL_QUIET): [_page([("recQ1", "q")], t_old)],
        },
    )
    run_sync_cycle(client, conn, mode="incremental", now_fn=lambda: t_old)
    with conn.cursor() as cur:
        cur.execute("UPDATE ops.airtable_sync_state SET tier = 'hot'")
    conn.commit()
    # Both hot, both last synced 30 minutes ago: the hot sync is not keeping up.
    assert hot_bases_kept_fresh(conn, [BASE_ACTIVE, BASE_QUIET], stale_after_s=600, now=now) == []
    report = run_warm_cold_sync(client, conn, hot_stale_after_s=600)
    assert {b.base_id for b in report.base_results} == {BASE_ACTIVE, BASE_QUIET}
    # Now both are fresh, so the next warm/cold sweep leaves them to the hot sync.
    assert hot_bases_kept_fresh(conn, [BASE_ACTIVE, BASE_QUIET], stale_after_s=600, now=datetime.now(timezone.utc)) == [
        BASE_ACTIVE, BASE_QUIET]
    report = run_warm_cold_sync(client, conn, hot_stale_after_s=600)
    assert report.bases_scanned == 0
    conn.close()


# --- Real Postgres: table locks and chunked reconcile --------------------------------------


def test_acquire_table_lock_waits_then_gives_up_real_postgres(ephemeral_pg):  # noqa: F811
    dsn = _wh(ephemeral_pg, "at_tier_lock_wait")
    holder, waiter = psycopg2.connect(dsn), psycopg2.connect(dsn)
    key = airtable_table_lock_key("appLockBase00001", "tblLockTable0001")
    assert acquire_table_lock(holder, key)
    assert not acquire_table_lock(waiter, key)  # try once
    started = time.monotonic()
    assert not acquire_table_lock(waiter, key, wait_s=0.3)
    assert time.monotonic() - started >= 0.25
    sync_engine.release_table_lock(holder, key)
    assert acquire_table_lock(waiter, key, wait_s=1)
    # The wait's lock_timeout does not leak into the session.
    assert _q(waiter, "SHOW lock_timeout") == [("0",)]
    holder.close()
    waiter.close()


BASE_BIG = "appBigReconcile1"
TBL_BIG = "tblBigReconcile1"


def _big_pages(values: dict[str, str], at: datetime, per_page: int = 2) -> list[tuple[dict[str, Any], datetime]]:
    ids = sorted(values)
    pages = []
    for i in range(0, len(ids), per_page):
        page: dict[str, Any] = {"records": [{"id": r, "fields": {"fldV": values[r]}} for r in ids[i:i + per_page]]}
        if i + per_page < len(ids):
            page["offset"] = str(len(pages) + 1)
        pages.append((page, at))
    return pages


def test_chunked_reconcile_lets_incremental_syncs_through_without_stale_overwrites_real_postgres(
    ephemeral_pg, monkeypatch,  # noqa: F811
):
    dsn = _wh(ephemeral_pg, "at_tier_chunked")
    conn = psycopg2.connect(dsn)
    side = psycopg2.connect(dsn)
    table_meta = _one_table(TBL_BIG)[0]
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    values = {f"rec{i:02d}": f"v{i}" for i in range(6)}
    client = FakeDualWriteClient(
        bases=[{"id": BASE_BIG, "name": "Big"}],
        tables_by_base={BASE_BIG: [table_meta]},
        pages_by_table={(BASE_BIG, TBL_BIG): _big_pages(values, t0)},
    )
    run_sync_cycle(client, conn, mode="incremental", now_fn=lambda: t0)
    # rec05 was deleted in Airtable long ago and missed once already.
    with conn.cursor() as cur:
        cur.execute("UPDATE ops.airtable_sync_record_presence SET missed_sweep_count = 1 WHERE record_id = 'rec05'")
    conn.commit()

    t_rec = datetime.now(timezone.utc) - timedelta(minutes=20)
    t_inc = datetime.now(timezone.utc) - timedelta(minutes=10)
    live = {k: v for k, v in values.items() if k != "rec05"}
    client.pages_by_table[(BASE_BIG, TBL_BIG)] = _big_pages(live, t_rec)
    incremental_client = FakeDualWriteClient(
        bases=client.bases,
        tables_by_base=client.tables_by_base,
        # rec00 (already swept by the reconcile) changes while the reconcile runs.
        pages_by_table={(BASE_BIG, TBL_BIG): [_page([("rec00", "edited-during-reconcile")], t_inc)]},
    )
    side_results: list[Any] = []
    real_release = sync_engine.release_table_lock

    def _release_then_let_incremental_in(c, key):
        real_release(c, key)
        if c is conn and not side_results:
            side_results.append(sync_table(
                incremental_client, side, base_id=BASE_BIG, base_name="Big", table_meta=table_meta,
                base_credential_ids=frozenset(), target_schema="base_airtable_big", target_table="rows",
                write_typed=True, mode="incremental", lock_wait_s=5, now_fn=lambda: t_inc,
            ))

    monkeypatch.setattr(sync_engine, "release_table_lock", _release_then_let_incremental_in)
    report = run_reconcile(
        client, conn, confirm_deletes_via_api=False, now_fn=lambda: t_rec, reconcile_chunk_pages=1, lock_wait_s=5
    )
    assert report.status == "ok", report.errors
    assert [r.status for r in side_results] == ["ok"]  # got the table between chunks, not skipped
    assert report.rows_deleted == 1  # delete detection still runs once, at the end
    assert _q(conn, "SELECT v FROM base_airtable_big.rows WHERE record_id = 'rec00'") == [("edited-during-reconcile",)]
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_big.rows") == 5
    cursor, synced, reconciled = _q(
        conn, "SELECT last_cursor_ts, last_synced_at, last_reconciled_at FROM ops.airtable_sync_state"
    )[0]
    # The reconcile never moves the cursor or last_synced_at back past the incremental sync.
    assert cursor == t_inc - timedelta(minutes=5) and synced == t_inc and reconciled == t_rec
    side.close()
    conn.close()


def test_chunked_reconcile_that_runs_out_of_time_commits_upserts_but_no_deletes_real_postgres(
    ephemeral_pg,  # noqa: F811
):
    from orpheus_engine.defs.airtable_sync import SweepBudget

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_tier_chunk_abort"))
    table_meta = _one_table(TBL_BIG)[0]
    t0 = datetime.now(timezone.utc) - timedelta(hours=1)
    values = {f"rec{i:02d}": f"v{i}" for i in range(6)}
    client = FakeDualWriteClient(
        bases=[{"id": BASE_BIG, "name": "Big"}],
        tables_by_base={BASE_BIG: [table_meta]},
        pages_by_table={(BASE_BIG, TBL_BIG): _big_pages(values, t0)},
    )
    run_sync_cycle(client, conn, mode="incremental", now_fn=lambda: t0)

    t_rec = datetime.now(timezone.utc) - timedelta(minutes=20)
    changed = dict(values, rec00="changed")
    pages = _big_pages(changed, t_rec)
    budget = SweepBudget()
    calls = {"n": 0}
    real_page = client.list_records_page_with_meta

    def _stop_after_two_pages(*a, **kw):
        calls["n"] += 1
        if calls["n"] == 2:
            budget.request_stop()
        return real_page(*a, **kw)

    client.pages_by_table[(BASE_BIG, TBL_BIG)] = pages
    client.list_records_page_with_meta = _stop_after_two_pages  # type: ignore[method-assign]
    report = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t_rec,
                           reconcile_chunk_pages=1, budget=budget)
    assert report.tables_deferred == 1 and report.rows_deleted == 0
    # The first chunk's upsert committed (current data); nothing else did.
    assert _q(conn, "SELECT v FROM base_airtable_big.rows WHERE record_id = 'rec00'") == [("changed",)]
    assert _q(conn, "SELECT last_reconciled_at FROM ops.airtable_sync_state") == [(None,)]
    conn.close()


# --- Real Postgres: Component Library classification ---------------------------------------

WS_REGULAR = "wspRegularWork01"
WS_LIBRARY = "wspComponentLib1"
WS_SHARING = "wspSharesComps01"
BASE_READABLE = "appReadableBase1"
BASE_GAP = "appRealAccessGap"
BASE_LIBRARY = "appLibraryBase01"


class _FakeEnterprise:
    def get_enterprise_account(self, _account_id):
        return {"workspaceIds": [WS_REGULAR, WS_SHARING]}

    def get_workspace(self, ws_id):
        return {"baseIds": [BASE_GAP] if ws_id == WS_REGULAR else []}


def test_component_library_bases_are_not_reported_as_access_gaps_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_component_library"))
    client = FakePatClient({BASE_READABLE: _one_table("tblReadable00001")})
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_audit_logs")
        cur.execute(
            "CREATE TABLE base_airtable_audit_logs.events (event_id TEXT PRIMARY KEY, timestamp TIMESTAMPTZ, "
            "action TEXT, model_type TEXT, workspace_id TEXT, base_id TEXT)"
        )
        cur.execute(
            "INSERT INTO base_airtable_audit_logs.events VALUES "
            # The library base is seen in the audit log; its workspace publishes components
            # long ago (outside the 30-day window) and is not an Enterprise workspace.
            "('e1', NOW() - interval '1 day', 'viewBase', 'base', %s, %s), "
            "('e2', NOW() - interval '90 days', 'publishComponent', 'component', %s, %s), "
            # A regular Enterprise workspace that also publishes a component stays regular.
            "('e3', NOW() - interval '2 days', 'publishComponent', 'component', %s, NULL), "
            "('e4', NOW() - interval '1 day', 'viewBase', 'base', %s, %s)",
            (WS_LIBRARY, BASE_LIBRARY, WS_LIBRARY, BASE_LIBRARY, WS_SHARING, WS_REGULAR, BASE_GAP),
        )
    conn.commit()

    report = sync_airtable_catalog(client, conn, enterprise_client=_FakeEnterprise(), enterprise_account_id="entSynth01")
    assert report.status == "ok" and report.component_library_bases == 1
    rows = dict(_q(conn, "SELECT base_id, inaccessible_reason FROM ops.airtable_catalog_bases"))
    assert rows == {
        BASE_READABLE: None,
        BASE_GAP: "pat_access_missing",
        BASE_LIBRARY: "component_library",
    }
    # Sync gaps are the inaccessible bases that are not Component Library artifacts.
    gaps = _q(conn, "SELECT base_id FROM ops.airtable_catalog_bases WHERE NOT pat_accessible "
                    "AND removed_at IS NULL AND inaccessible_reason = 'pat_access_missing'")
    assert gaps == [(BASE_GAP,)]

    # The PAT gets access to the gap: it is no longer classified as inaccessible.
    client.bases[BASE_GAP] = _one_table("tblGapNowOpen001")
    time.sleep(0.01)
    sync_airtable_catalog(client, conn, enterprise_client=_FakeEnterprise(), enterprise_account_id="entSynth01")
    assert _q(conn, "SELECT inaccessible_reason FROM ops.airtable_catalog_bases WHERE base_id = %s",
              (BASE_GAP,)) == [(None,)]
    conn.close()


def test_old_component_library_bases_outside_the_audit_window_are_classified_real_postgres(ephemeral_pg):  # noqa: F811
    """A published component with no activity in the last 30 days still reaches the
    catalog as ``component_library``. A deleted library base, an old base in a regular
    workspace, a base moved out of the library and a base ID with no audit history
    stay out."""
    from orpheus_engine.defs.airtable_sync import audit_component_library_bases

    base_old_library = "appOldLibrary001"
    base_deleted_library = "appDeletedLib001"
    base_restored_library = "appRestoredLib01"
    base_old_regular = "appOldRegular001"
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_component_library_old"))
    client = FakePatClient({BASE_READABLE: _one_table("tblReadable00001")})
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_audit_logs")
        cur.execute(
            "CREATE TABLE base_airtable_audit_logs.events (event_id TEXT PRIMARY KEY, timestamp TIMESTAMPTZ, "
            "action TEXT, model_type TEXT, workspace_id TEXT, base_id TEXT)"
        )
        cur.execute(
            "INSERT INTO base_airtable_audit_logs.events VALUES "
            # Published four months ago, last viewed 120 days ago: outside the 30-day window.
            "('o1', NOW() - interval '160 days', 'createBase', 'base', %(lib)s, %(old)s), "
            "('o2', NOW() - interval '160 days', 'publishComponent', 'component', %(lib)s, %(old)s), "
            "('o3', NOW() - interval '120 days', 'viewBase', 'base', %(lib)s, %(old)s), "
            # Published, then deleted 90 days ago (outside the window too).
            "('d1', NOW() - interval '100 days', 'publishComponent', 'component', %(lib)s, %(del)s), "
            "('d2', NOW() - interval '90 days', 'deleteBase', 'base', %(lib)s, %(del)s), "
            # Trashed, then restored: still a library base.
            "('r1', NOW() - interval '80 days', 'trashBase', 'base', %(lib)s, %(res)s), "
            "('r2', NOW() - interval '70 days', 'restoreBaseFromTrash', 'base', %(lib)s, %(res)s), "
            # An old base in a regular Enterprise workspace is not read here.
            "('g1', NOW() - interval '120 days', 'viewBase', 'base', %(reg)s, %(oldreg)s), "
            # Moved out of the library 60 days ago: its latest workspace is not a library.
            "('m1', NOW() - interval '150 days', 'publishComponent', 'component', %(lib)s, %(moved)s), "
            "('m2', NOW() - interval '60 days', 'moveBase', 'base', %(reg)s, %(moved)s)",
            {"lib": WS_LIBRARY, "old": base_old_library, "del": base_deleted_library,
             "res": base_restored_library, "reg": WS_REGULAR, "oldreg": base_old_regular,
             "moved": "appMovedOutLib01"},
        )
    conn.commit()

    assert audit_component_library_bases(conn, []) == {}
    assert set(audit_component_library_bases(conn, [WS_LIBRARY])) == {base_old_library, base_restored_library}

    report = sync_airtable_catalog(client, conn, enterprise_client=_FakeEnterprise(), enterprise_account_id="entSynth01")
    assert report.status == "ok" and report.component_library_bases == 2
    rows = {r[0]: r[1:] for r in _q(conn, "SELECT base_id, inaccessible_reason, workspace_id, seen_via "
                                          "FROM ops.airtable_catalog_bases WHERE removed_at IS NULL")}
    assert rows == {
        BASE_READABLE: (None, None, ["pat"]),
        BASE_GAP: ("pat_access_missing", WS_REGULAR, ["enterprise_workspace"]),
        base_old_library: ("component_library", WS_LIBRARY, ["audit_log"]),
        base_restored_library: ("component_library", WS_LIBRARY, ["audit_log"]),
    }
    # Unchanged on the next run: no duplicate pat_access_missing events, nothing removed.
    again = sync_airtable_catalog(client, conn, enterprise_client=_FakeEnterprise(), enterprise_account_id="entSynth01")
    assert again.status == "ok" and again.component_library_bases == 2
    assert again.pat_access_missing == 0 and again.bases_removed == 0
    conn.close()


def test_component_library_detection_without_enterprise_listing_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import component_library_workspaces

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_component_library_no_ent"))
    assert component_library_workspaces(conn, None) == set()  # no audit table
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_audit_logs")
        # An older audit table without model_type still works through the action names.
        cur.execute(
            "CREATE TABLE base_airtable_audit_logs.events (event_id TEXT PRIMARY KEY, timestamp TIMESTAMPTZ, "
            "action TEXT, workspace_id TEXT, base_id TEXT)"
        )
        cur.execute(
            "INSERT INTO base_airtable_audit_logs.events VALUES "
            "('e1', NOW(), 'createComponent', %s, NULL), ('e2', NOW(), 'viewBase', %s, %s)",
            (WS_LIBRARY, WS_REGULAR, BASE_GAP),
        )
    conn.commit()
    assert component_library_workspaces(conn, None) == {WS_LIBRARY}
    assert component_library_workspaces(conn, [WS_LIBRARY]) == set()
    conn.close()


def test_catalog_introspection_budget_defers_bases_and_still_classifies_libraries_real_postgres(
    ephemeral_pg, monkeypatch,  # noqa: F811
):
    """The daily sweep re-reads every base. Past its time budget no base starts, the
    least recently introspected go first, leftovers go next run, and the Component
    Library classification after the loop still runs."""
    import types

    from orpheus_engine.defs.airtable_sync import schema_history

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog_budget"))
    bases = [f"appBudgetCat0000{i}" for i in range(5)]
    client = FakePatClient({b: _one_table(f"tblBudgetCat000{i}") for i, b in enumerate(bases)})
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_audit_logs")
        cur.execute(
            "CREATE TABLE base_airtable_audit_logs.events (event_id TEXT PRIMARY KEY, timestamp TIMESTAMPTZ, "
            "action TEXT, model_type TEXT, workspace_id TEXT, base_id TEXT)"
        )
        cur.execute(
            "INSERT INTO base_airtable_audit_logs.events VALUES "
            "('e1', NOW() - interval '1 day', 'viewBase', 'base', %s, %s), "
            "('e2', NOW() - interval '2 days', 'publishComponent', 'component', %s, %s)",
            (WS_LIBRARY, BASE_LIBRARY, WS_LIBRARY, BASE_LIBRARY),
        )
    conn.commit()
    first = sync_airtable_catalog(client, conn, enterprise_client=_FakeEnterprise(), enterprise_account_id="entSynth01")
    assert first.bases_introspected == 5 and first.bases_deferred == 0
    # Every base is due for the daily sweep; base 3 is the most overdue, then 1, 4, 0, 2.
    with conn.cursor() as cur:
        for hours, base_id in ((30, bases[3]), (29, bases[1]), (28, bases[4]), (27, bases[0]), (26, bases[2])):
            cur.execute("UPDATE ops.airtable_catalog_bases SET last_introspected_at = NOW() - %s * interval '1 hour' "
                        "WHERE base_id = %s", (hours, base_id))
    conn.commit()

    # Each /tables read takes 100 s on a fake clock; the budget is 250 s.
    clock = {"t": 0.0}
    monkeypatch.setattr(schema_history, "time", types.SimpleNamespace(monotonic=lambda: clock["t"]))
    real_read = client.get_base_tables

    def _slow_read(base_id):
        clock["t"] += 100.0
        return real_read(base_id)

    client.get_base_tables = _slow_read  # type: ignore[method-assign]
    client.table_calls.clear()
    report = sync_airtable_catalog(client, conn, enterprise_client=_FakeEnterprise(),
                                   enterprise_account_id="entSynth01", introspect_budget_s=250)
    assert client.table_calls == [bases[3], bases[1], bases[4]]
    assert report.status == "ok" and report.bases_introspected == 3 and report.bases_deferred == 2
    assert report.component_library_bases == 1
    assert _q(conn, "SELECT inaccessible_reason FROM ops.airtable_catalog_bases WHERE base_id = %s",
              (BASE_LIBRARY,)) == [("component_library",)]

    # The next run takes the two left over, and only those.
    client.table_calls.clear()
    nxt = sync_airtable_catalog(client, conn, enterprise_client=_FakeEnterprise(),
                                enterprise_account_id="entSynth01", introspect_budget_s=250)
    assert client.table_calls == [bases[0], bases[2]] and nxt.bases_deferred == 0
    conn.close()
