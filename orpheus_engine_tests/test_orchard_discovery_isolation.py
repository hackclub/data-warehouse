"""One database's enrolment error must not fail the rest of target discovery.

``discover_and_upsert_targets`` enrols every Orchard database on one warehouse
connection. A stale row in ``private.orchard_sync_targets`` that already holds a
database's target schema makes that database's upsert raise ``UniqueViolation``
on ``orchard_sync_targets_target_schema_key``. Before each upsert ran in its own
savepoint, that error aborted the shared transaction and every later database
failed with ``InFailedSqlTransaction``. These tests run discovery against a
throwaway Postgres to check the failing database is reported, by schema and
cause, while every other database enrols and commits.

Synthetic names only: this repository is public.
"""

from __future__ import annotations

import logging

import psycopg2
import psycopg2.extensions
import pytest

from orpheus_engine.defs.orchard_sync import cli as orchard_cli
from orpheus_engine.defs.orchard_sync.cli import discover_and_upsert_targets
from orpheus_engine.defs.orchard_sync.config import OrchardSyncTarget, generate_encryption_key
from orpheus_engine.defs.orchard_sync.state import (
    disable_removed_targets,
    ensure_orchard_sync_schema,
    upsert_sync_target,
)
from orpheus_engine_tests import local_postgres

STALE_ID = "db-stale-holder"
COLLIDING_ID = "db-papa-new"
COLLIDING_SCHEMA = "base_orchard_papa"
HEALTHY = [("db-quebec", "quebec"), ("db-romeo", "romeo"), ("db-sierra", "sierra")]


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
    """A fresh database with the sync's tables, and a connection outside autocommit."""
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
        yield conn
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
    def __init__(self, projects: list[tuple[str, str]]):
        self.projects = projects

    def list_databases(self, *, org_id=None):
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


def _targets(conn) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute("SELECT database_id, target_schema FROM private.orchard_sync_targets")
        rows = dict(cur.fetchall())
    conn.commit()
    return rows


def test_a_unique_violation_fails_one_database_and_the_rest_enrol(warehouse, tmp_path, caplog):
    # A stale row (a database no longer in Orchard) still holds the schema the new
    # database derives. Discovery's claimed-schema lookup reads ops tables, not
    # private.orchard_sync_targets, so it does not steer the new database away.
    upsert_sync_target(warehouse, _target(STALE_ID, "papa", COLLIDING_SCHEMA), generate_encryption_key())

    # The colliding database comes first so every healthy one runs after the error.
    client = _Client([(COLLIDING_ID, "papa"), *HEALTHY])
    with caplog.at_level(logging.ERROR, logger=orchard_cli.logger.name):
        summary = discover_and_upsert_targets(
            client, warehouse, generate_encryption_key(), catalog_path=_empty_catalog(tmp_path)
        )

    assert summary["discovered"] == 4
    assert [e["database_id"] for e in summary["enrolled"]] == [db_id for db_id, _ in HEALTHY]
    assert len(summary["errors"]) == 1
    error = summary["errors"][0]
    assert error["database_id"] == COLLIDING_ID
    assert error["target_schema"] == COLLIDING_SCHEMA
    assert error["error_type"] == "UniqueViolation"
    assert "orchard_sync_targets_target_schema_key" in error["error"]
    assert not any("InFailedSqlTransaction" in str(e) or "current transaction is aborted" in str(e)
                   for e in summary["errors"])
    assert COLLIDING_ID in caplog.text and COLLIDING_SCHEMA in caplog.text
    assert "synthetic-password-xyz" not in caplog.text

    # The healthy databases are committed: a second connection sees them.
    assert warehouse.info.transaction_status != psycopg2.extensions.TRANSACTION_STATUS_INERROR
    other = psycopg2.connect(warehouse.dsn)
    try:
        assert _targets(other) == {
            STALE_ID: COLLIDING_SCHEMA,
            **{db_id: f"base_orchard_{slug}" for db_id, slug in HEALTHY},
        }
    finally:
        other.close()


def test_errors_in_the_middle_and_at_the_end_are_isolated_too(warehouse, tmp_path):
    key = generate_encryption_key()
    upsert_sync_target(warehouse, _target("db-stale-1", "papa", "base_orchard_papa"), key)
    upsert_sync_target(warehouse, _target("db-stale-2", "tango", "base_orchard_tango"), key)
    projects = [HEALTHY[0], ("db-papa-new", "papa"), HEALTHY[1], HEALTHY[2], ("db-tango-new", "tango")]

    summary = discover_and_upsert_targets(
        _Client(projects), warehouse, key, catalog_path=_empty_catalog(tmp_path)
    )

    assert [e["database_id"] for e in summary["enrolled"]] == [db_id for db_id, _ in HEALTHY]
    assert [(e["database_id"], e["error_type"]) for e in summary["errors"]] == [
        ("db-papa-new", "UniqueViolation"),
        ("db-tango-new", "UniqueViolation"),
    ]
    # The last database failed, yet the connection is usable and nothing healthy is lost.
    assert warehouse.info.transaction_status != psycopg2.extensions.TRANSACTION_STATUS_INERROR
    assert set(_targets(warehouse)) == {"db-stale-1", "db-stale-2", *(db_id for db_id, _ in HEALTHY)}


def test_no_errors_enrols_everything_as_before(warehouse, tmp_path):
    key = generate_encryption_key()
    summary = discover_and_upsert_targets(
        _Client(HEALTHY), warehouse, key, catalog_path=_empty_catalog(tmp_path)
    )
    assert summary["errors"] == []
    assert [e["target_schema"] for e in summary["enrolled"]] == [f"base_orchard_{s}" for _, s in HEALTHY]
    assert warehouse.info.transaction_status == psycopg2.extensions.TRANSACTION_STATUS_IDLE

    # Running again updates the same rows in place.
    again = discover_and_upsert_targets(
        _Client(HEALTHY), warehouse, key, catalog_path=_empty_catalog(tmp_path)
    )
    assert again["errors"] == [] and len(again["enrolled"]) == len(HEALTHY)
    assert _targets(warehouse) == {db_id: f"base_orchard_{slug}" for db_id, slug in HEALTHY}


def test_upsert_sync_target_keeps_earlier_work_and_raises(warehouse):
    """A failed upsert rolls back only its own savepoint, then re-raises."""
    key = generate_encryption_key()
    upsert_sync_target(warehouse, _target("db-holder", "uniform", "base_orchard_uniform"), key)
    with warehouse.cursor() as cur:
        cur.execute("CREATE TABLE public.pending_marker (id int)")
    with pytest.raises(psycopg2.errors.UniqueViolation):
        upsert_sync_target(warehouse, _target("db-intruder", "uniform", "base_orchard_uniform"), key)
    assert warehouse.info.transaction_status == psycopg2.extensions.TRANSACTION_STATUS_INTRANS
    with warehouse.cursor() as cur:
        cur.execute("SELECT to_regclass('public.pending_marker') IS NOT NULL")
        assert cur.fetchone()[0] is True
    warehouse.rollback()


def test_upsert_sync_target_in_autocommit_skips_the_savepoint(warehouse):
    key = generate_encryption_key()
    warehouse.autocommit = True
    try:
        upsert_sync_target(warehouse, _target("db-victor", "victor", "base_orchard_victor"), key)
        with pytest.raises(psycopg2.errors.UniqueViolation):
            upsert_sync_target(warehouse, _target("db-whiskey", "victor", "base_orchard_victor"), key)
        upsert_sync_target(warehouse, _target("db-xray", "xray", "base_orchard_xray"), key)
    finally:
        warehouse.autocommit = False
    assert set(_targets(warehouse)) == {"db-victor", "db-xray"}


def test_an_aborted_transaction_from_another_step_is_rolled_back(monkeypatch, tmp_path, warehouse):
    """The loop's safety net: an error outside upsert_sync_target's savepoint."""
    real_upsert = orchard_cli.upsert_sync_target

    def flaky_upsert(conn, target, key):
        if target.database_id == HEALTHY[0][0]:
            with conn.cursor() as cur:
                cur.execute("SELECT 1/0")
        real_upsert(conn, target, key)

    monkeypatch.setattr(orchard_cli, "upsert_sync_target", flaky_upsert)
    summary = discover_and_upsert_targets(
        _Client(HEALTHY), warehouse, generate_encryption_key(), catalog_path=_empty_catalog(tmp_path)
    )
    assert [(e["database_id"], e["error_type"]) for e in summary["errors"]] == [
        (HEALTHY[0][0], "DivisionByZero")
    ]
    assert [e["database_id"] for e in summary["enrolled"]] == [HEALTHY[1][0], HEALTHY[2][0]]


def test_recover_aborted_transaction_ignores_fake_connections():
    orchard_cli._recover_aborted_transaction(object())


def test_full_discovery_disables_removed_databases_and_clears_sync_state(warehouse, tmp_path):
    """A database deleted from Orchard is disabled and its stale sync state is cleared."""
    key = generate_encryption_key()
    removed_id = "db-deleted-old"
    stopped_id = "db-stopped-keep"
    upsert_sync_target(warehouse, _target(removed_id, "deleted", "base_orchard_deleted"), key)
    upsert_sync_target(warehouse, _target(stopped_id, "stopped", "base_orchard_stopped"), key)
    with warehouse.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.orchard_sync_state (database_id, target_schema, project_id, consecutive_errors)
            VALUES (%s, 'base_orchard_deleted', 'proj-deleted', 117),
                   (%s, 'base_orchard_stopped', 'proj-stopped', 0)
            """,
            (removed_id, stopped_id),
        )
    warehouse.commit()

    class _ClientWithStopped(_Client):
        def list_databases(self, *, org_id=None):
            return super().list_databases(org_id=org_id) + [
                {"id": stopped_id, "status": "stopped", "project": {"id": "proj-stopped", "slug": "stopped"}}
            ]

    summary = discover_and_upsert_targets(
        _ClientWithStopped(HEALTHY), warehouse, key, catalog_path=_empty_catalog(tmp_path)
    )

    assert summary["errors"] == []
    assert summary["disabled_removed"] == [
        {"database_id": removed_id, "target_schema": "base_orchard_deleted"}
    ]
    with warehouse.cursor() as cur:
        cur.execute(
            "SELECT database_id, enabled, excluded_reason FROM private.orchard_sync_targets "
            "WHERE database_id IN (%s, %s) ORDER BY database_id",
            (removed_id, stopped_id),
        )
        assert cur.fetchall() == [
            (removed_id, False, "removed_from_orchard"),
            (stopped_id, True, None),
        ]
        cur.execute("SELECT database_id FROM ops.orchard_sync_state ORDER BY database_id")
        assert [r[0] for r in cur.fetchall()] == [stopped_id]
    warehouse.commit()


def _enabled(conn) -> dict[str, bool]:
    with conn.cursor() as cur:
        cur.execute("SELECT database_id, enabled FROM private.orchard_sync_targets")
        rows = dict(cur.fetchall())
    conn.commit()
    return rows


def test_disable_removed_targets_does_nothing_without_seen_ids(warehouse):
    """An empty Orchard listing must never read as "every database was deleted"."""
    upsert_sync_target(warehouse, _target("db-kept", "kept", "base_orchard_kept"), generate_encryption_key())

    assert disable_removed_targets(warehouse, set()) == []
    assert _enabled(warehouse) == {"db-kept": True}


def test_empty_listing_disables_nothing(warehouse, tmp_path):
    upsert_sync_target(warehouse, _target("db-kept", "kept", "base_orchard_kept"), generate_encryption_key())

    summary = discover_and_upsert_targets(
        _Client([]), warehouse, generate_encryption_key(), catalog_path=_empty_catalog(tmp_path)
    )

    assert summary["disabled_removed"] == []
    assert _enabled(warehouse) == {"db-kept": True}


def test_org_scoped_discovery_disables_nothing(warehouse, tmp_path):
    """One organisation's listing omits every other organisation's databases."""
    upsert_sync_target(warehouse, _target("db-other-org", "other", "base_orchard_other"), generate_encryption_key())

    summary = discover_and_upsert_targets(
        _Client(HEALTHY), warehouse, generate_encryption_key(),
        org_id="org-demo", catalog_path=_empty_catalog(tmp_path),
    )

    assert summary["disabled_removed"] == []
    assert _enabled(warehouse)["db-other-org"] is True


def test_targeted_discovery_disables_nothing(warehouse, tmp_path):
    """A run for named databases never lists Orchard, so it cannot tell what was removed."""
    upsert_sync_target(warehouse, _target("db-untouched", "untouched", "base_orchard_untouched"), generate_encryption_key())

    summary = discover_and_upsert_targets(
        _Client(HEALTHY), warehouse, generate_encryption_key(),
        database_ids=[HEALTHY[0][0]], catalog_path=_empty_catalog(tmp_path),
    )

    assert summary["disabled_removed"] == []
    assert _enabled(warehouse)["db-untouched"] is True
