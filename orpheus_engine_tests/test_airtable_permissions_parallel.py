"""Parallel per-base reads, the ``/shares`` 403 breaker and orphaned-run cleanup for the
Airtable permissions sync. All data is synthetic."""

from __future__ import annotations

import json
import threading
import time
from typing import Any

import psycopg2
import pytest

from orpheus_engine.defs.airtable_sync.client import AirtableApiError, AirtableClient
from orpheus_engine.defs.airtable_sync.config import AirtableSyncSettings
from orpheus_engine.defs.airtable_sync.permissions import (
    SHARES_FORBIDDEN_TRIP,
    SHARES_SCOPE,
    collect_airtable_permissions,
    sync_airtable_permissions,
)
from orpheus_engine.permission_grants import ORPHANED_RUN_STATUS, permission_lock_key
from orpheus_engine_tests.test_airtable_sync import (
    ACCOUNT_ID,
    FAKE_PAT,
    WS2,
    FakeEnterpriseClient,
    FakeResponse,
    _airtable_world,
    _n,
    _q,
    _wh,
    _ws_collab,
)
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)

MANY = 60


def _many_base_world(n: int = MANY) -> dict[str, Any]:
    """The shared synthetic world plus ``n`` bases in WS2, each with a guest and a share link."""
    world = _airtable_world()
    for i in range(n):
        base_id = f"appSynthMany{i:05d}"
        world["workspaces"][WS2]["baseIds"].append(base_id)
        world["bases"][base_id] = {
            "id": base_id, "name": f"Synthetic many {i}", "workspaceId": WS2,
            "individualCollaborators": {
                "workspaceCollaborators": [],
                "baseCollaborators": [_ws_collab(f"usrMany{i:05d}", f"guest{i}@external.example.test", "edit")],
            },
            "groupCollaborators": {"workspaceCollaborators": [], "baseCollaborators": []},
            "inviteLinks": {"workspaceInviteLinks": [], "baseInviteLinks": []},
        }
        world["shares"][base_id] = [{"shareId": f"shrSynthMany{i:05d}", "type": "view", "state": "enabled"}]
    return world


class SlowEnterpriseClient(FakeEnterpriseClient):
    """Adds per-request latency, tracks peak concurrency and can fail chosen requests."""

    def __init__(self, world: dict[str, Any], *, latency_s: float = 0.0):
        super().__init__(world)
        self.latency_s = latency_s
        self.lock = threading.Lock()
        self.in_flight = 0
        self.peak = 0
        self.detail_calls: list[str] = []
        self.share_calls: list[str] = []
        self.fail_detail: dict[str, BaseException] = {}

    def _enter(self) -> None:
        with self.lock:
            self.in_flight += 1
            self.peak = max(self.peak, self.in_flight)

    def _exit(self) -> None:
        with self.lock:
            self.in_flight -= 1

    def get_base_collaborators(self, base_id):
        self._enter()
        try:
            with self.lock:
                self.detail_calls.append(base_id)
            time.sleep(self.latency_s)
            if base_id in self.fail_detail:
                raise self.fail_detail[base_id]
            return super().get_base_collaborators(base_id)
        finally:
            self._exit()

    def list_base_shares(self, base_id):
        self._enter()
        try:
            with self.lock:
                self.share_calls.append(base_id)
            time.sleep(self.latency_s)
            return super().list_base_shares(base_id)
        finally:
            self._exit()


def _grant_rows(collected) -> list[tuple]:
    return sorted((k, g.role, g.grant_source, g.details_json, g.org_id, g.resource_name)
                  for k, g in collected.grants.items())


def test_parallel_reads_match_serial_reads_and_stay_within_the_worker_cap():
    serial = collect_airtable_permissions(SlowEnterpriseClient(_many_base_world()), ACCOUNT_ID, max_workers=1)

    client = SlowEnterpriseClient(_many_base_world(), latency_s=0.01)
    started = time.monotonic()
    parallel = collect_airtable_permissions(client, ACCOUNT_ID, max_workers=8)
    elapsed = time.monotonic() - started

    assert _grant_rows(parallel) == _grant_rows(serial)
    assert parallel.stats["bases_scanned"] == serial.stats["bases_scanned"] >= MANY
    assert parallel.stats["shares_enabled"] == serial.stats["shares_enabled"] >= MANY
    assert parallel.stats["permissions_max_workers"] == 8
    assert 1 < client.peak <= 8
    # Serially: (MANY + 3 bases) x 2 requests x 10 ms, about 1.3 s.
    assert elapsed < 0.9
    assert sorted(client.detail_calls) == sorted(set(client.detail_calls))  # each base read once


def test_max_workers_defaults_to_the_client_settings():
    client = SlowEnterpriseClient(_many_base_world(5))
    client.settings = AirtableSyncSettings(permissions_max_workers=3)
    collected = collect_airtable_permissions(client, ACCOUNT_ID)
    assert collected.stats["permissions_max_workers"] == 3


def test_a_fatal_error_stops_new_bases_and_raises():
    client = SlowEnterpriseClient(_many_base_world(), latency_s=0.005)
    client.fail_detail["appSynthMany00003"] = AirtableApiError(503, "GET", "/v0/meta/bases/x", "unavailable")
    with pytest.raises(AirtableApiError) as excinfo:
        collect_airtable_permissions(client, ACCOUNT_ID, max_workers=4)
    assert excinfo.value.status_code == 503
    assert len(client.detail_calls) < MANY  # queued bases never started


def test_non_fatal_detail_errors_are_preserved_per_base():
    client = SlowEnterpriseClient(_many_base_world())
    client.fail_detail["appSynthMany00007"] = AirtableApiError(403, "GET", "/v0/meta/bases/x", "forbidden")
    client.fail_detail["appSynthMany00008"] = AirtableApiError(404, "GET", "/v0/meta/bases/x", "gone")
    collected = collect_airtable_permissions(client, ACCOUNT_ID, max_workers=8)
    assert collected.stats["unreadable_bases"] == [
        {"base_id": "appSynthMany00007", "status_code": 403, "error": "forbidden"}]
    assert ("base", "appSynthMany00007") in collected.preserve_resources
    assert "appSynthMany00008" not in client.share_calls  # deleted: no /shares read


@pytest.mark.parametrize("workers", [1, 8])
def test_systematic_share_403s_trip_the_breaker_and_name_the_scope(workers, caplog):
    world = _many_base_world()
    world["shares_errors"] = {base_id: 403 for base_id in world["bases"]}
    client = SlowEnterpriseClient(world)
    with caplog.at_level("WARNING"):
        collected = collect_airtable_permissions(client, ACCOUNT_ID, max_workers=workers)

    total = collected.stats["bases_scanned"]
    assert SHARES_FORBIDDEN_TRIP <= len(client.share_calls) <= SHARES_FORBIDDEN_TRIP + workers
    assert len(client.share_calls) < total
    assert collected.stats["bases_shares_forbidden"] == len(client.share_calls)
    assert collected.stats["bases_shares_skipped"] == total - len(client.share_calls)
    # Every base keeps its share links; collaborator grants still come through.
    assert len(collected.stats["share_unreadable_bases"]) == total
    assert collected.stats["shares_scanned"] == 0
    assert any(k[0] == "guest0@external.example.test" for k in collected.grants)

    messages = [r.getMessage() for r in caplog.records if "airtable_share_read_forbidden" in r.getMessage()]
    assert len(messages) == 1
    payload = json.loads(messages[0])
    assert payload["systematic"] is True and payload["status_code"] == 403
    assert SHARES_SCOPE == "workspacesAndBases.shares:manage" and SHARES_SCOPE in payload["fix"]
    assert len(payload["base_ids"]) == 20


def test_a_few_share_403s_never_stop_share_reads(caplog):
    world = _many_base_world()
    world["shares_errors"] = {"appSynthMany00001": 403, "appSynthMany00002": 403}
    client = SlowEnterpriseClient(world)
    with caplog.at_level("WARNING"):
        collected = collect_airtable_permissions(client, ACCOUNT_ID, max_workers=8)
    assert len(client.share_calls) == collected.stats["bases_scanned"]
    assert collected.stats["bases_shares_skipped"] == 0
    payload = json.loads(next(r.getMessage() for r in caplog.records
                              if "airtable_share_read_forbidden" in r.getMessage()))
    assert payload["systematic"] is False and payload["base_ids"] == ["appSynthMany00001", "appSynthMany00002"]


def test_permissions_client_caps_the_whole_walk_at_its_own_rate():
    # The other jobs' slices shrink so the permissions slice can be large and the
    # per-job total still fits the token cap.
    settings = AirtableSyncSettings(
        permissions_global_rate_per_s=40.0, global_burst=10,
        hot_rate_per_s=1.0, warm_cold_rate_per_s=1.0, reconcile_rate_per_s=1.0, catalog_rate_per_s=1.0,
    )
    assert AirtableSyncSettings().permissions_global_rate_per_s == 6.0
    assert AirtableSyncSettings().permissions_max_workers == 8
    with pytest.raises(ValueError, match="permissions_max_workers"):
        AirtableSyncSettings(permissions_max_workers=0)
    with pytest.raises(ValueError, match="permissions_global_rate_per_s"):
        AirtableSyncSettings(permissions_global_rate_per_s=0)
    assert AirtableSyncSettings.from_env(env={"AIRTABLE_SYNC_PERMISSIONS_MAX_WORKERS": "12"}).permissions_max_workers == 12

    class _Session:
        def request(self, method, url, params=None, json=None, headers=None, timeout=None):
            return FakeResponse(200, {"id": "x", "shares": []})

    client = AirtableClient.for_permissions(FAKE_PAT, settings, session=_Session())
    assert client.limiter.global_bucket.rate == 40.0
    assert client.limiter.global_bucket.capacity == 10
    requests_made = 40
    started = time.monotonic()
    barrier = threading.Barrier(8)

    def worker(offset: int) -> None:
        barrier.wait(timeout=5)
        for i in range(offset, requests_made, 8):
            client.list_base_shares(f"appSynthRate{i:05d}")

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # 10 burst tokens, then 40/s: at least 30 / 40 = 0.75 s however many threads ask.
    assert time.monotonic() - started >= 0.55
    assert client.stats["requests"] == requests_made


# --- Orphaned runs & the run lock (real Postgres) -------------------------------------------

def _insert_run(conn, run_id: str, source: str, status: str = "running", age: str = "2 hours") -> None:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO ops.permission_sync_runs (sync_run_id, source_system, status, started_at) "
            "VALUES (%s, %s, %s, NOW() - %s::interval)",
            (run_id, source, status, age),
        )
    conn.commit()


def test_orphaned_running_rows_are_closed_by_the_next_run_real_postgres(ephemeral_pg, caplog):  # noqa: F811
    from orpheus_engine.permission_grants import ensure_permission_schema

    dsn = _wh(ephemeral_pg, "at_permission_orphans")
    conn = psycopg2.connect(dsn)
    ensure_permission_schema(conn)
    dead_a = "00000000-0000-4000-8000-00000000000a"
    dead_b = "00000000-0000-4000-8000-00000000000b"
    orchard = "00000000-0000-4000-8000-00000000000c"
    _insert_run(conn, dead_a, "airtable")
    _insert_run(conn, dead_b, "airtable", age="5 minutes")
    _insert_run(conn, orchard, "orchard")

    # Another session holds the lock (a live run): nothing is read, nothing is closed.
    holder = psycopg2.connect(dsn)
    holder.autocommit = True
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (permission_lock_key("airtable"),))
    client = SlowEnterpriseClient(_many_base_world(3))
    try:
        skipped = sync_airtable_permissions(client, conn, ACCOUNT_ID)
    finally:
        # Unlock explicitly: close() returns before the server process exits and
        # drops the lock, so the next run could still find it held.
        with holder.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (permission_lock_key("airtable"),))
        holder.close()
    assert skipped.status == "skipped_locked"
    assert client.calls == [] and client.detail_calls == []
    assert _q(conn, "SELECT status, finished_at IS NOT NULL FROM ops.permission_sync_runs WHERE sync_run_id = %s",
              (skipped.sync_run_id,)) == [("skipped_locked", True)]
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_sync_runs WHERE status = 'running'") == 3

    with caplog.at_level("WARNING"):
        report = sync_airtable_permissions(client, conn, ACCOUNT_ID)
    assert report.status == "ok" and report.stats["orphaned_runs_closed"] == 2
    rows = dict(((r[0], r[1:]) for r in _q(
        conn, "SELECT sync_run_id::text, status, finished_at IS NOT NULL, error IS NOT NULL "
              "FROM ops.permission_sync_runs")))
    assert rows[dead_a] == rows[dead_b] == (ORPHANED_RUN_STATUS, True, True)
    assert rows[orchard] == ("running", False, False)  # another source's rows are never touched
    assert rows[report.sync_run_id] == ("ok", True, False)
    assert _n(conn, "SELECT (stats->>'orphaned_runs_closed')::int FROM ops.permission_sync_runs "
                    "WHERE sync_run_id = %s", (report.sync_run_id,)) == 2
    warning = next(r.getMessage() for r in caplog.records if "airtable_permission_runs_orphaned" in r.getMessage())
    assert json.loads(warning)["sync_run_ids"] == [dead_a, dead_b]

    # The lock is released when the run ends.
    other = psycopg2.connect(dsn)
    with other.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (permission_lock_key("airtable"),))
        assert cur.fetchone()[0] is True
        cur.execute("SELECT pg_advisory_unlock(%s)", (permission_lock_key("airtable"),))
    other.close()

    # The next run finds nothing to close.
    assert sync_airtable_permissions(client, conn, ACCOUNT_ID).stats["orphaned_runs_closed"] == 0
    conn.close()


def test_interrupted_and_failed_runs_record_their_status_and_release_the_lock_real_postgres(ephemeral_pg):  # noqa: F811
    dsn = _wh(ephemeral_pg, "at_permission_interrupt")
    conn = psycopg2.connect(dsn)

    class _Interrupted(BaseException):
        """Stands in for Dagster's run-cancel interrupt, which is not an Exception."""

    client = SlowEnterpriseClient(_many_base_world(), latency_s=0.002)
    client.fail_detail["appSynthMany00010"] = _Interrupted("run cancelled")
    with pytest.raises(_Interrupted):
        sync_airtable_permissions(client, conn, ACCOUNT_ID, max_workers=4)
    assert _q(conn, "SELECT status, finished_at IS NOT NULL FROM ops.permission_sync_runs") == [("cancelled", True)]

    client.fail_detail = {"appSynthMany00010": AirtableApiError(401, "GET", "/v0/meta/bases/x", "bad token")}
    with pytest.raises(AirtableApiError):
        sync_airtable_permissions(client, conn, ACCOUNT_ID, max_workers=4)
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_sync_runs WHERE status = 'error'") == 1

    # Neither run left the lock held: a clean run goes through.
    client.fail_detail = {}
    assert sync_airtable_permissions(client, conn, ACCOUNT_ID).status == "ok"
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_sync_runs WHERE status = 'running'") == 0
    conn.close()
