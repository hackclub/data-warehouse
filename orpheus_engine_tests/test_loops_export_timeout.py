"""Unit tests for Loops audience export timeout, HCB reimbursement_expenses stream, and Shredder Airtable config."""

from __future__ import annotations

from types import SimpleNamespace
import dagster as dg
import pytest

import orpheus_engine.defs.loops.definitions as loops_defs
from orpheus_engine.defs.airtable.definitions import airtable_config
from orpheus_engine.defs.airtable.generated_ids import AirtableIDs
from orpheus_engine.defs.sling.assets import hcb_replication_config


class _FakeResponse:
    def __init__(self, payload: dict | None = None, content: bytes = b"email\na@example.invalid\n", status_code: int = 200):
        self._payload = payload
        self.content = content
        self.status_code = status_code
        self.text = ""

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


def test_loops_export_timeout_is_35_to_40_minutes():
    assert 35 * 60 <= loops_defs.LOOPS_EXPORT_TIMEOUT_SECONDS <= 40 * 60


def test_loops_raw_audience_completes_after_20_minutes(monkeypatch):
    """Exports taking >15 minutes (formerly 300-poll cap) succeed within the 40-minute deadline."""
    clock = [0.0]

    def fake_monotonic():
        return clock[0]

    def fake_sleep(seconds):
        clock[0] += seconds

    status_calls = [0]

    def fake_loops_request(method, url, token, **kwargs):
        if "lists.exportContacts" in url:
            return _FakeResponse({"result": {"data": {"json": {"id": "job-123"}}}})
        if "audienceDownload.getAudienceDownload" in url:
            status_calls[0] += 1
            # Still pending until 20 minutes (1200s) have elapsed — well past old 15m cap
            if clock[0] < 20 * 60:
                return _FakeResponse({"result": {"data": {"json": {"status": "Processing"}}}})
            return _FakeResponse({"result": {"data": {"json": {"status": "Complete"}}}})
        if "audienceDownload.signs3Url" in url:
            return _FakeResponse(
                {
                    "result": {
                        "data": {
                            "json": {
                                "presignedUrl": "https://example.invalid/export.csv",
                                "filename": "export.csv",
                            }
                        }
                    }
                }
            )
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setenv("DAGSTER_ENV", "production")
    monkeypatch.setattr(loops_defs, "write_daily_parquet_backup", lambda *a, **k: None)
    monkeypatch.setattr(loops_defs.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(loops_defs.time, "sleep", fake_sleep)
    monkeypatch.setattr(loops_defs, "loops_session_request", fake_loops_request)
    monkeypatch.setattr(loops_defs.requests, "get", lambda url, timeout=600: _FakeResponse())

    ctx = dg.build_asset_context(
        resources={"loops_session_token": SimpleNamespace(get_value=lambda: "fake-token")}
    )
    df = loops_defs.loops_raw_audience(ctx)
    assert df.height == 1
    assert clock[0] >= 20 * 60
    assert status_calls[0] > 300


def test_loops_raw_audience_times_out_after_deadline(monkeypatch):
    """Exports that never complete raise RuntimeError once the monotonic deadline is reached."""
    clock = [0.0]

    def fake_monotonic():
        return clock[0]

    def fake_sleep(seconds):
        clock[0] += seconds

    def fake_loops_request(method, url, token, **kwargs):
        if "lists.exportContacts" in url:
            return _FakeResponse({"result": {"data": {"json": {"id": "job-timeout"}}}})
        if "audienceDownload.getAudienceDownload" in url:
            return _FakeResponse({"result": {"data": {"json": {"status": "Processing"}}}})
        raise AssertionError(f"Unexpected URL: {url}")

    monkeypatch.setenv("DAGSTER_ENV", "production")
    monkeypatch.setattr(loops_defs, "write_daily_parquet_backup", lambda *a, **k: None)
    monkeypatch.setattr(loops_defs.time, "monotonic", fake_monotonic)
    monkeypatch.setattr(loops_defs.time, "sleep", fake_sleep)
    monkeypatch.setattr(loops_defs, "loops_session_request", fake_loops_request)

    ctx = dg.build_asset_context(
        resources={"loops_session_token": SimpleNamespace(get_value=lambda: "fake-token")}
    )
    with pytest.raises(RuntimeError, match="timed out"):
        loops_defs.loops_raw_audience(ctx)

    assert clock[0] >= loops_defs.LOOPS_EXPORT_TIMEOUT_SECONDS


def test_hcb_reimbursement_expenses_uses_transaction_category_slug_and_full_refresh():
    stream = hcb_replication_config["streams"]["public.reimbursement_expenses"]
    assert stream["mode"] == "full-refresh"
    assert "transaction_category_slug" in stream["select"]
    assert "category" not in stream["select"]


def test_shredder_replaces_deleted_reviews_with_ships():
    shredder_tables = airtable_config.bases["shredder"].tables
    assert "reviews" not in shredder_tables
    assert "ships" in shredder_tables
    assert shredder_tables["ships"].table_id == "tblSxcqn3OOmfkpxr"
    assert not hasattr(AirtableIDs.shredder, "reviews")
    assert AirtableIDs.shredder.ships.TABLE_ID == "tblSxcqn3OOmfkpxr"
