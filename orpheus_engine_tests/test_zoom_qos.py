"""zoom_meeting_participant_qos: checkpointed, newest-first, time-budgeted.

The asset used to re-fetch every meeting of the last 180 days, oldest first, on
every run. That takes far longer than the job's 4-hour limit, so it never
materialized. These tests pin the fix.
"""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest
import requests

from orpheus_engine.defs.shared.zoom import ZoomDailyQuotaError
from orpheus_engine.defs.zoom import meetings
from orpheus_engine.defs.zoom.meetings import (
    QOS_COLUMNS,
    QOS_VALUE_TEMPLATE,
    ZOOM_JOB_MAX_RUNTIME_SECONDS,
    ZoomQosSyncConfig,
    _qos_row,
    zoom_meeting_participant_qos,
)

NOW = datetime.now(timezone.utc)
OLD = NOW - timedelta(days=10)  # settled: ended long before the run
RECENT = NOW - timedelta(hours=2)  # not settled yet


class FakeClock:
    def __init__(self, start=1_000_000.0):
        self.t = start

    def __call__(self):
        return self.t


@pytest.fixture
def harness(monkeypatch):
    """Patch the DB layer; record upserted rows, checkpoints and the call order."""
    state = SimpleNamespace(rows=[], checkpoints=[], order=[], pending=[], clock=FakeClock())

    def fake_upsert(conn, table, columns, rows, conflict, update_cols, template):
        assert table == "meeting_participant_qos"
        for row in rows:
            assert template.count("%s") == len(row) == len(columns)
        state.rows.extend(rows)
        state.order.append(("rows", len(rows)))

    def fake_checkpoints(conn, marks):
        state.checkpoints.extend(marks)
        state.order.append(("checkpoints", len(marks)))

    monkeypatch.setattr(meetings, "get_db_connection", lambda: MagicMock())
    monkeypatch.setattr(meetings, "ensure_table", lambda *a, **kw: None)
    monkeypatch.setattr(meetings, "_ensure_qos_sync_state_table", lambda conn: None)
    monkeypatch.setattr(meetings, "_get_pending_qos_meetings", lambda start: list(state.pending))
    monkeypatch.setattr(meetings, "upsert_rows", fake_upsert)
    monkeypatch.setattr(meetings, "_save_qos_checkpoints", fake_checkpoints)
    monkeypatch.setattr(meetings, "_clock", state.clock)
    return state


def _run(zoom, config=None):
    return zoom_meeting_participant_qos(
        context=dg.build_asset_context(),
        config=config or ZoomQosSyncConfig(),
        zoom=zoom,
    )


def _participants(uuid, n):
    return [{"participant_uuid": f"{uuid}-p{i}", "join_time": f"2026-12-01T00:00:0{i}Z"} for i in range(n)]


def test_qos_value_template_matches_columns_and_row():
    row = _qos_row({"participant_uuid": "p1"}, "mtg-1", NOW)
    assert len(row) == len(QOS_COLUMNS) == QOS_VALUE_TEMPLATE.count("%s")


def test_job_max_runtime_tag_matches_the_qos_deadline_constant():
    from orpheus_engine.schedules import materialize_zoom_job

    assert int(materialize_zoom_job.tags["dagster/max_runtime"]) == ZOOM_JOB_MAX_RUNTIME_SECONDS


def test_qos_checkpoints_settled_meetings_and_materializes(harness):
    harness.pending = [("new", RECENT), ("old-1", OLD), ("old-empty", OLD)]
    fetched = []

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            fetched.append(meeting_id)
            return _participants(meeting_id, 0 if meeting_id == "old-empty" else 2)

    res = _run(FakeZoom())

    assert fetched == ["new", "old-1", "old-empty"]  # pending order is kept (newest first)
    assert len(harness.rows) == 4
    # The recent meeting is saved but not checkpointed, so the next run fetches it again.
    marks = {m[0]: (m[1], m[2]) for m in harness.checkpoints}
    assert marks == {"old-1": ("ok", 2), "old-empty": ("ok", 0)}
    md = res.metadata
    assert md["qos_records_synced"].value == 4
    assert md["meetings_processed"].value == 3
    assert md["meetings_checkpointed"].value == 2
    assert md["meetings_remaining"].value == 0
    assert md["stopped_at_time_budget"].value is False


def test_qos_rows_are_saved_before_their_checkpoints(harness):
    harness.pending = [("old-1", OLD)]

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            return _participants(meeting_id, 1)

    _run(FakeZoom())
    assert harness.order == [("rows", 1), ("checkpoints", 1)]


def test_qos_stops_at_time_budget_and_still_materializes(harness):
    harness.pending = [(f"m{i}", OLD) for i in range(10)]
    fetched = []

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            fetched.append(meeting_id)
            harness.clock.t += 100  # each meeting takes 100 s
            return _participants(meeting_id, 1)

    res = _run(FakeZoom(), ZoomQosSyncConfig(time_budget_seconds=250))

    # Meetings start at t=0, 100, 200; at t=300 the budget (250) is spent.
    assert fetched == ["m0", "m1", "m2"]
    assert [m[0] for m in harness.checkpoints] == ["m0", "m1", "m2"]
    md = res.metadata
    assert md["stopped_at_time_budget"].value is True
    assert md["meetings_processed"].value == 3
    assert md["meetings_remaining"].value == 7


def test_qos_meeting_started_before_soft_deadline_may_finish(harness):
    """A meeting that runs past the soft deadline (but not the hard stop) is kept and checkpointed."""
    harness.pending = [("long", OLD), ("next", OLD)]

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            for p in _participants(meeting_id, 3):
                harness.clock.t += 100
                yield p

    res = _run(FakeZoom(), ZoomQosSyncConfig(time_budget_seconds=150))
    assert [m[0] for m in harness.checkpoints] == ["long"]
    assert res.metadata["meetings_processed"].value == 1
    assert res.metadata["meetings_remaining"].value == 1


def test_qos_meeting_cut_off_at_hard_stop_keeps_rows_but_is_not_checkpointed(harness):
    harness.pending = [("big", OLD), ("next", OLD)]
    budget = 250
    hard_after = budget + meetings.QOS_RUN_SAFETY_MARGIN_SECONDS - meetings.QOS_HARD_STOP_MARGIN_SECONDS
    step = hard_after // 2 + 1  # the second record lands past the hard stop

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            for p in _participants(meeting_id, 5):
                harness.clock.t += step
                yield p

    res = _run(FakeZoom(), ZoomQosSyncConfig(time_budget_seconds=budget))

    assert len(harness.rows) == 2  # rows fetched before the hard stop are kept
    assert harness.checkpoints == []  # but "big" is fetched again next run
    assert res.metadata["meetings_processed"].value == 0
    assert res.metadata["meetings_remaining"].value == 2
    assert res.metadata["stopped_at_time_budget"].value is True


def test_qos_soft_deadline_respects_the_job_max_runtime(harness, monkeypatch):
    """A run that started long ago leaves little time, whatever the asset budget."""
    harness.pending = [(f"m{i}", OLD) for i in range(10)]
    run_start = harness.clock.t - ZOOM_JOB_MAX_RUNTIME_SECONDS + meetings.QOS_RUN_SAFETY_MARGIN_SECONDS + 150
    monkeypatch.setattr(meetings, "_run_start_epoch", lambda context, log: run_start)

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            harness.clock.t += 100
            return _participants(meeting_id, 1)

    res = _run(FakeZoom(), ZoomQosSyncConfig(time_budget_seconds=10_000))
    # Soft deadline is 150 s away: meetings start at 0 and 100, not at 200.
    assert res.metadata["meetings_processed"].value == 2
    assert res.metadata["stopped_at_time_budget"].value is True


def test_qos_checkpoints_permanent_client_errors_but_retries_others(harness):
    harness.pending = [("webinar", OLD), ("flaky", OLD), ("ok", OLD)]

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            if meeting_id == "webinar":
                resp = requests.Response()
                resp.status_code = 400
                raise requests.exceptions.HTTPError("400 Client Error", response=resp)
            if meeting_id == "flaky":
                raise requests.exceptions.ConnectionError("reset")
            return _participants(meeting_id, 1)

    res = _run(FakeZoom())
    marks = {m[0]: m[1] for m in harness.checkpoints}
    assert marks == {"webinar": "http_400", "ok": "ok"}
    assert res.metadata["errors"].value == 2


def test_qos_quota_error_saves_finished_meetings_then_raises(harness):
    harness.pending = [("old-1", OLD), ("old-2", OLD)]

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            if meeting_id == "old-2":
                raise ZoomDailyQuotaError("daily quota")
            return _participants(meeting_id, 2)

    with pytest.raises(ZoomDailyQuotaError):
        _run(FakeZoom())
    assert len(harness.rows) == 2
    assert [m[0] for m in harness.checkpoints] == ["old-1"]


def test_qos_flushes_checkpoints_for_meetings_without_rows(harness):
    n = meetings.QOS_CHECKPOINT_EVERY_MEETINGS
    harness.pending = [(f"m{i}", OLD) for i in range(n + 3)]

    class FakeZoom:
        def fetch_meeting_participant_qos(self, meeting_id, log=None):
            return []

    _run(FakeZoom())
    assert harness.order == [("rows", 0), ("checkpoints", n), ("rows", 0), ("checkpoints", 3)]
