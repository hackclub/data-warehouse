"""Target discovery outcomes must be recorded and surfaced in ``status``.

When ``orchard_target_discovery`` fails (a per-database enrolment error or an
Orchard API outage), ``status`` must show the failure count, last error, and
error state so the daily review catches it the same day. A passing discovery
resets the failure counter and clears the error.

Synthetic names only: this repository is public.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import psycopg2
import pytest

from orpheus_engine.defs.orchard_sync import cli as orchard_cli
from orpheus_engine.defs.orchard_sync.cli import discover_and_upsert_targets
from orpheus_engine.defs.orchard_sync.config import OrchardSyncTarget, generate_encryption_key
from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema, upsert_sync_target
from orpheus_engine_tests import local_postgres

STALE_ID = "db-stale-holder"
COLLIDING_ID = "db-alpha-new"
COLLIDING_SCHEMA = "base_orchard_alpha"
HEALTHY = [("db-bravo", "bravo"), ("db-charlie", "charlie")]


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("pg"))
    try:
        yield server
    finally:
        server.stop()


@pytest.fixture
def warehouse(pg, request):
    """A fresh database with the sync's tables, plus its connection URL."""
    name = "wh_" + request.node.name.lower()[:40].replace("[", "_").replace("]", "_")
    admin = psycopg2.connect(**pg.kwargs())
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f'DROP DATABASE IF EXISTS "{name}"')
        cur.execute(f'CREATE DATABASE "{name}"')
    admin.close()
    conn = psycopg2.connect(**pg.kwargs(dbname=name))
    ensure_orchard_sync_schema(conn)
    try:
        yield conn, conn.dsn
    finally:
        conn.close()


def _target(database_id: str, slug: str, schema: str) -> OrchardSyncTarget:
    return OrchardSyncTarget(
        database_id=database_id,
        project_id=f"proj-{slug}",
        project_slug=slug,
        db_name="app_prod",
        target_schema=schema,
        internal_host=f"pg-{slug}-rw.demo.svc.cluster.local",
        port=5432,
        reader_user="u_demo",
        password="synthetic-password-xyz",
    )


class _Client:
    def __init__(self, projects: list[tuple[str, str]], *, fail_list: str | None = None):
        self.projects = projects
        self.fail_list = fail_list

    def list_databases(self, *, org_id=None):
        if self.fail_list:
            raise RuntimeError(self.fail_list)
        return [
            {"id": db_id, "status": "ready", "project": {"id": f"proj-{slug}", "slug": slug}}
            for db_id, slug in self.projects
        ]

    def get_database(self, database_id, *, fast=True):
        slug = dict(self.projects)[database_id]
        return {
            "id": database_id,
            "projectId": f"proj-{slug}",
            "name": "main",
            "internalHost": f"pg-{slug}-rw.demo.svc.cluster.local",
            "project": {"id": f"proj-{slug}", "slug": slug},
        }

    def get_database_connection(self, database_id):
        return {"user": "u_demo", "password": "synthetic-password-xyz", "database": "app_prod"}


def _empty_catalog(tmp_path):
    path = tmp_path / "warehouse_catalog.json"
    path.write_text('{"version": 1, "schemas": []}', encoding="utf-8")
    return path


def _run_status_cli(url: str, capsys) -> dict:
    rc = orchard_cli.main(["--warehouse-url", url, "status"])
    assert rc == 0
    return json.loads(capsys.readouterr().out)


def test_failing_discovery_is_visible_in_status_and_passing_discovery_resets_it(
    warehouse, tmp_path, capsys
):
    conn, url = warehouse
    key = generate_encryption_key()
    catalog = _empty_catalog(tmp_path)

    # A stale row holds base_orchard_alpha so enrolling COLLIDING_ID raises UniqueViolation.
    upsert_sync_target(conn, _target(STALE_ID, "alpha", COLLIDING_SCHEMA), key)

    summary = discover_and_upsert_targets(
        _Client([(COLLIDING_ID, "alpha"), *HEALTHY]), conn, key, catalog_path=catalog
    )
    assert len(summary["errors"]) == 1
    assert len(summary["enrolled"]) == len(HEALTHY)

    payload = _run_status_cli(url, capsys)
    assert isinstance(payload, dict)
    assert "discovery" in payload
    disc = payload["discovery"]
    assert disc["consecutive_failures"] == 1
    assert disc["error_count"] == 1
    assert disc["enrolled_count"] == len(HEALTHY)
    assert disc["last_success_at"] is None
    assert disc["last_run_at"] is not None
    assert disc["status"] == "error"
    assert disc["is_error"] is True
    assert disc["last_error"] and COLLIDING_ID in disc["last_error"]
    assert "synthetic-password-xyz" not in disc["last_error"]

    # A passing discovery resets consecutive failures, clears last_error, and clears the error state.
    ok_summary = discover_and_upsert_targets(
        _Client(HEALTHY), conn, key, catalog_path=catalog
    )
    assert ok_summary["errors"] == []

    payload_after = _run_status_cli(url, capsys)
    disc_after = payload_after["discovery"]
    assert disc_after["consecutive_failures"] == 0
    assert disc_after["error_count"] == 0
    assert disc_after["enrolled_count"] == len(HEALTHY)
    assert disc_after["last_success_at"] is not None
    assert disc_after["last_error"] is None
    assert disc_after["status"] == "ok"
    assert disc_after["is_error"] is False


def test_two_consecutive_failures_after_success_marks_error(warehouse, tmp_path, capsys):
    conn, url = warehouse
    key = generate_encryption_key()
    catalog = _empty_catalog(tmp_path)

    # First: a healthy discovery establishes a recent last_success_at.
    discover_and_upsert_targets(_Client(HEALTHY), conn, key, catalog_path=catalog)
    initial = _run_status_cli(url, capsys)["discovery"]
    assert initial["status"] == "ok"
    assert initial["is_error"] is False
    first_success = initial["last_success_at"]
    assert first_success is not None

    # Introduce a colliding target and fail once: consecutive_failures == 1, recent success -> still ok.
    upsert_sync_target(conn, _target(STALE_ID, "alpha", COLLIDING_SCHEMA), key)
    failing_client = _Client([(COLLIDING_ID, "alpha"), *HEALTHY])
    discover_and_upsert_targets(failing_client, conn, key, catalog_path=catalog)
    after_one = _run_status_cli(url, capsys)["discovery"]
    assert after_one["consecutive_failures"] == 1
    assert after_one["last_success_at"] == first_success
    assert after_one["last_error"] is not None
    assert after_one["status"] == "ok"
    assert after_one["is_error"] is False

    # Fail a second time in a row: consecutive_failures == 2 -> error state.
    discover_and_upsert_targets(failing_client, conn, key, catalog_path=catalog)
    after_two = _run_status_cli(url, capsys)["discovery"]
    assert after_two["consecutive_failures"] == 2
    assert after_two["last_success_at"] == first_success
    assert after_two["status"] == "error"
    assert after_two["is_error"] is True

    # Recovering resets it.
    discover_and_upsert_targets(_Client(HEALTHY), conn, key, catalog_path=catalog)
    recovered = _run_status_cli(url, capsys)["discovery"]
    assert recovered["consecutive_failures"] == 0
    assert recovered["last_error"] is None
    assert recovered["status"] == "ok"
    assert recovered["is_error"] is False


def test_stale_last_success_marks_discovery_as_error(warehouse, tmp_path):
    from orpheus_engine.defs.orchard_sync.state import (
        DISCOVERY_STALE_AFTER_SECONDS,
        load_discovery_state,
    )

    conn, _url = warehouse
    key = generate_encryption_key()
    discover_and_upsert_targets(_Client(HEALTHY), conn, key, catalog_path=_empty_catalog(tmp_path))
    state = load_discovery_state(conn)
    assert state is not None and state.last_success_at is not None

    fresh = orchard_cli.evaluate_discovery_status(
        state, now=state.last_success_at + timedelta(seconds=DISCOVERY_STALE_AFTER_SECONDS - 1)
    )
    assert fresh["status"] == "ok" and fresh["is_error"] is False

    stale = orchard_cli.evaluate_discovery_status(
        state, now=state.last_success_at + timedelta(seconds=DISCOVERY_STALE_AFTER_SECONDS + 1)
    )
    assert stale["status"] == "error" and stale["is_error"] is True
    assert stale["error_reason"] and "stale" in stale["error_reason"]


def test_unhandled_list_databases_error_is_recorded(warehouse, tmp_path, capsys):
    conn, url = warehouse
    key = generate_encryption_key()
    with pytest.raises(RuntimeError, match="Orchard API 503"):
        discover_and_upsert_targets(
            _Client([], fail_list="Orchard API 503"), conn, key, catalog_path=_empty_catalog(tmp_path)
        )
    disc = _run_status_cli(url, capsys)["discovery"]
    assert disc["consecutive_failures"] == 1
    assert disc["status"] == "error"
    assert disc["is_error"] is True
    assert "Orchard API 503" in (disc["last_error"] or "")


def test_status_handles_missing_and_empty_discovery_table_gracefully(warehouse, capsys):
    conn, url = warehouse
    # Table exists, no row yet.
    empty = _run_status_cli(url, capsys)["discovery"]
    assert empty["status"] == "unknown"
    assert empty["is_error"] is False
    assert empty["last_success_at"] is None
    assert empty["consecutive_failures"] == 0

    # Table dropped (e.g. before init-schema / first discovery after deploy).
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS ops.orchard_discovery_state")
    conn.commit()
    missing = _run_status_cli(url, capsys)["discovery"]
    assert missing["status"] == "unknown"
    assert missing["is_error"] is False
    assert missing["last_success_at"] is None
    assert missing["consecutive_failures"] == 0


def test_first_error_text_is_truncated(warehouse):
    from orpheus_engine.defs.orchard_sync.state import (
        DISCOVERY_ERROR_MAX_CHARS,
        record_discovery_run,
    )

    conn, _url = warehouse
    long_error = "x" * (DISCOVERY_ERROR_MAX_CHARS + 200)
    state = record_discovery_run(
        conn,
        enrolled_count=1,
        skipped_count=0,
        error_count=1,
        first_error=long_error,
        ran_at=datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc),
    )
    assert state.last_error is not None
    assert len(state.last_error) <= DISCOVERY_ERROR_MAX_CHARS
    assert state.last_error.endswith("...")


def test_targeted_discovery_does_not_overwrite_global_state(warehouse, tmp_path, capsys):
    conn, url = warehouse
    key = generate_encryption_key()
    catalog = _empty_catalog(tmp_path)

    discover_and_upsert_targets(_Client(HEALTHY), conn, key, catalog_path=catalog)
    before = _run_status_cli(url, capsys)["discovery"]
    assert before["status"] == "ok" and before["enrolled_count"] == 2

    # Targeted single-DB run does not clobber global discovery counts.
    discover_and_upsert_targets(
        _Client(HEALTHY), conn, key, database_ids=[HEALTHY[0][0]], catalog_path=catalog
    )
    after = _run_status_cli(url, capsys)["discovery"]
    assert after["enrolled_count"] == 2
    assert after["last_run_at"] == before["last_run_at"]


def test_setup_failure_in_load_claimed_schemas_is_recorded(warehouse, tmp_path, monkeypatch, capsys):
    conn, url = warehouse
    key = generate_encryption_key()

    def _boom(_conn):
        with _conn.cursor() as cur:
            cur.execute("SELECT 1/0")

    monkeypatch.setattr(orchard_cli, "load_claimed_orchard_schemas", _boom)
    with pytest.raises(psycopg2.errors.DivisionByZero):
        discover_and_upsert_targets(
            _Client(HEALTHY), conn, key, catalog_path=_empty_catalog(tmp_path)
        )

    disc = _run_status_cli(url, capsys)["discovery"]
    assert disc["consecutive_failures"] == 1
    assert disc["status"] == "error"
    assert disc["is_error"] is True
    assert "DivisionByZero" in (disc["last_error"] or "")
