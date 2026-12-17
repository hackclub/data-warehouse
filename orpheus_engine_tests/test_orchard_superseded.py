"""Superseded copies of Orchard databases: found from the sync's own records, never dropped.

When an Orchard database moves to a new schema, the native sync stops writing the
old one, which keeps a frozen copy. ``orchard_sync/superseded.py`` finds those
copies from the sync's registries and catalog history, calls one superseded only
when its replacement holds all of it and is current, and keeps every doubtful one
for review. These tests build the sync's real ``ops`` tables on a throwaway
Postgres and read them as the agents' read-only login.
"""

from __future__ import annotations

import inspect
from contextlib import closing
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import pytest

from orpheus_engine.defs.freshness import definitions as fresh
from orpheus_engine.defs.orchard_sync import superseded as sup
from orpheus_engine.defs.orchard_sync.approvals import ensure_approvals_schema
from orpheus_engine.defs.orchard_sync.catalog import ensure_catalog_schema
from orpheus_engine.defs.orchard_sync.catalog import sync_orchard_catalog
from orpheus_engine.defs.orchard_sync.cli import (
    discover_and_upsert_targets,
    load_claimed_orchard_schemas,
    pinned_target_schema,
)
from orpheus_engine.defs.orchard_sync.config import generate_encryption_key
from orpheus_engine.defs.orchard_sync.permissions import current_target_schemas, resolve_orchard_grants
from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema
from orpheus_engine_tests.test_warehouse_agent_login import server  # noqa: F401  (fixture)

REPO = Path(__file__).resolve().parents[1]
NOW = datetime.now(timezone.utc)

# Synthetic names only: this repository is public.
CLEAN = ("db-clean", "base_orchard_alpha_alpha_db", "base_orchard_alpha")
MISSING = ("db-missing", "base_orchard_bravo_bravo_db", "base_orchard_bravo")
EXTRA_COL = ("db-extracol", "base_orchard_charlie_charlie_db", "base_orchard_charlie")
VIEWED = ("db-viewed", "base_orchard_delta_delta_db", "base_orchard_delta")
GRANTED = ("db-granted", "base_orchard_echo_echo_db", "base_orchard_echo")
STALE = ("db-stale", "base_orchard_foxtrot_foxtrot_db", "base_orchard_foxtrot")
EXCLUDED = ("db-excluded", "base_orchard_golf_golf_db", "base_orchard_golf")
EMPTY = ("db-empty", "base_orchard_hotel_hotel_db", "base_orchard_hotel")
NO_HISTORY = "base_orchard_india_unknown"


def _q(name: str) -> str:
    return '"' + name + '"'


def _seed(conn, database_id, old, new, *, old_tables=None, new_tables=None, status="syncing",
          last_synced=None):
    """One database that moved from ``old`` to ``new``, as the native sync records it."""
    old_tables = {"users": ["id", "handle"], "orders": ["id", "amount"]} if old_tables is None else old_tables
    new_tables = {"users": ["id", "handle", "created_at"], "orders": ["id", "amount"]} if new_tables is None else new_tables
    last_synced = NOW - timedelta(minutes=3) if last_synced is None else last_synced
    with conn.cursor() as cur:
        for schema, tables in ((old, old_tables), (new, new_tables)):
            cur.execute(f"DROP SCHEMA IF EXISTS {_q(schema)} CASCADE")
            cur.execute(f"CREATE SCHEMA {_q(schema)}")
            for table, cols in tables.items():
                cur.execute(f"CREATE TABLE {_q(schema)}.{_q(table)} ({', '.join(c + ' text' for c in cols)})")
        cur.execute("DELETE FROM ops.orchard_sync_state WHERE database_id = %s", (database_id,))
        cur.execute("DELETE FROM ops.orchard_sync_table_status WHERE database_id = %s", (database_id,))
        cur.execute("DELETE FROM ops.orchard_catalog_databases WHERE database_id = %s", (database_id,))
        cur.execute("DELETE FROM ops.orchard_catalog_history WHERE database_id = %s", (database_id,))
        cur.execute(
            "INSERT INTO ops.orchard_sync_state (database_id, target_schema, project_id, last_synced_at) "
            "VALUES (%s, %s, 'p', %s)",
            (database_id, new, last_synced),
        )
        cur.execute(
            "INSERT INTO ops.orchard_catalog_databases (database_id, project_id, project_slug, db_name, "
            "target_schema, first_seen_at, last_seen_at) VALUES (%s, 'p', 'proj', 'app_db', %s, now(), now())",
            (database_id, new),
        )
        for table in new_tables:
            cur.execute(
                "INSERT INTO ops.orchard_sync_table_status (database_id, target_schema, source_schema, "
                "table_name, warehouse_table_name, sync_status, last_synced_at) "
                "VALUES (%s, %s, 'public', %s, %s, %s, %s)",
                (database_id, new, table, table, status, last_synced),
            )
        # The catalog history keeps the schema the database was first catalogued under.
        for table, cols in (old_tables or {"users": ["id"]}).items():
            for pos, col in enumerate(cols, 1):
                cur.execute(
                    "INSERT INTO ops.orchard_catalog_history (database_id, target_schema, source_schema, "
                    "table_name, column_name, pg_type, is_nullable, ordinal_position, "
                    "table_schema_fingerprint, valid_from, open_run_id) "
                    "VALUES (%s, %s, 'public', %s, %s, 'text', true, %s, 'fp', now() - interval '2 days', %s)",
                    (database_id, old, table, col, pos, str(uuid.uuid4())),
                )


@pytest.fixture(scope="module")
def world(server):  # noqa: F811
    with server.admin() as conn:
        ensure_orchard_sync_schema(conn)
        ensure_approvals_schema(conn)
        ensure_catalog_schema(conn)
        _seed(conn, *CLEAN)
        _seed(conn, *MISSING, old_tables={"users": ["id"], "audit_log": ["id"]}, new_tables={"users": ["id"]})
        _seed(conn, *EXTRA_COL, old_tables={"users": ["id", "secret_note"]}, new_tables={"users": ["id"]})
        _seed(conn, *VIEWED)
        _seed(conn, *GRANTED)
        _seed(conn, *STALE, last_synced=NOW - timedelta(days=2))
        _seed(conn, *EXCLUDED, status="excluded")
        _seed(conn, *EMPTY, old_tables={})
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS synced")
            cur.execute(f"CREATE OR REPLACE VIEW synced.uses_old AS SELECT * FROM {VIEWED[1]}.users")
            cur.execute(f"GRANT USAGE ON SCHEMA {GRANTED[1]} TO fake_reader")
            cur.execute(f"DROP SCHEMA IF EXISTS {NO_HISTORY} CASCADE")
            cur.execute(f"CREATE SCHEMA {NO_HISTORY}")
            cur.execute(f"CREATE TABLE {NO_HISTORY}.t (id int)")
        from orpheus_engine.warehouse_reader_grants import reconcile_full_reader_grants

        reconcile_full_reader_grants(conn)
    return server


def _orphans(server, **kw):  # noqa: F811
    with server.agent(read_only_default=True) as conn, conn.cursor() as cur:
        return {o.schema_name: o for o in sup.find_orphan_schemas(cur, declared=kw.get("declared", ()))}


def test_the_agents_read_only_login_classifies_every_moved_database(world):
    orphans = _orphans(world)
    assert NO_HISTORY not in orphans, "an orphan with no history is left alone"
    for _db, _old, new in (CLEAN, MISSING, EXTRA_COL, VIEWED, GRANTED, STALE, EXCLUDED, EMPTY):
        assert new not in orphans, "a registered schema is never an orphan"

    clean = orphans[CLEAN[1]]
    assert clean.superseded and clean.replacement == CLEAN[2]
    assert clean.database_ids == (CLEAN[0],) and clean.relation_count == 2
    assert orphans[EMPTY[1]].superseded and orphans[EMPTY[1]].relation_count == 0

    expected = {
        MISSING[1]: "1 table missing from the replacement",
        EXTRA_COL[1]: "1 column found only in the old copy",
        VIEWED[1]: "1 view or constraint elsewhere depends on it",
        GRANTED[1]: "1 grant to roles other than its owner",
        STALE[1]: f"{STALE[2]} last synced 48 h ago",
        EXCLUDED[1]: "2 tables not syncing in the replacement",
    }
    for schema, reason in expected.items():
        orphan = orphans[schema]
        assert orphan.verdict == sup.VERDICT_NEEDS_REVIEW, schema
        assert reason in orphan.reasons, (schema, orphan.reasons)


def test_a_declared_schema_is_kept_for_review(world):
    orphan = _orphans(world, declared={CLEAN[1]})[CLEAN[1]]
    assert orphan.verdict == sup.VERDICT_NEEDS_REVIEW
    assert "declared in warehouse_catalog.json" in orphan.reasons


def test_the_catalog_declares_every_pinned_orchard_schema():
    declared = sup.declared_orchard_schemas()
    assert "base_orchard_ari" in declared and "base_orchard_flavortown" in declared
    assert all(name.startswith("base_orchard_") for name in declared)


def test_no_registry_tables_means_no_orphans():
    class Cur:
        def __init__(self):
            self.sql = []

        def execute(self, sql, params=None):
            self.sql.append(sql)

        def fetchone(self):
            return (False,)

    cur = Cur()
    assert sup.fetch_orphan_evidence(cur) == []
    assert len(cur.sql) == 1


# --- Drops: rendered for a person, guarded, never run by the code -----------------------


def test_render_drop_sql_refuses_anything_not_superseded(world):
    orphans = list(_orphans(world).values())
    with pytest.raises(ValueError, match="needs review"):
        sup.render_drop_sql(orphans, [CLEAN[1], MISSING[1]])
    with pytest.raises(ValueError, match="not an orphan"):
        sup.render_drop_sql(orphans, [CLEAN[2]])
    with pytest.raises(ValueError, match="at least one"):
        sup.render_drop_sql(orphans, [])


def test_rendered_drop_rechecks_the_registries_when_run(world):
    sql = sup.render_drop_sql(list(_orphans(world).values()), [EMPTY[1]])
    assert sql.startswith("-- Drops superseded Orchard copies") and "BEGIN;" in sql and sql.rstrip().endswith("COMMIT;")
    assert f'DROP SCHEMA "{EMPTY[1]}" CASCADE;' in sql
    # A sync that starts writing the schema again blocks the drop.
    with world.admin() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO ops.orchard_sync_state (database_id, target_schema, project_id) VALUES ('db-back', %s, 'p')",
            (EMPTY[1],),
        )
        with pytest.raises(psycopg2.errors.RaiseException, match="a sync registry names"):
            cur.execute(sql)
        cur.execute("ROLLBACK")
        cur.execute("DELETE FROM ops.orchard_sync_state WHERE database_id = 'db-back'")
        cur.execute("SELECT to_regnamespace(%s) IS NOT NULL", (EMPTY[1],))
        assert cur.fetchone()[0], "the refused drop left the schema in place"
        # Reviewed and approved: the drop removes only the old copy.
        cur.execute(sql)
        cur.execute("SELECT to_regnamespace(%s) IS NOT NULL, to_regnamespace(%s) IS NOT NULL", (EMPTY[1], EMPTY[2]))
        assert cur.fetchone() == (False, True)


def test_the_read_only_script_lists_and_renders(world, tmp_path, capsys):
    sys.path.insert(0, str(REPO))
    from scripts import orchard_superseded_schemas as script

    env = tmp_path / ".env"
    env.write_text(f"WAREHOUSE_COOLIFY_URL={world.agent_url()}\n", encoding="utf-8")
    assert script.main(["check", "--env-file", str(env)]) == 0
    out = capsys.readouterr().out
    assert f"superseded    {CLEAN[1]} -> {CLEAN[2]} (2 relations)" in out
    assert f"needs_review  {MISSING[1]} -> {MISSING[2]}" in out
    assert "    - 1 table missing from the replacement" in out
    assert script.main(["render-drop-sql", "--env-file", str(env), "--schema", MISSING[1]]) == 1
    assert "needs review" in capsys.readouterr().err
    assert script.main(["render-drop-sql", "--env-file", str(env), "--schema", CLEAN[1]]) == 0
    assert f'DROP SCHEMA "{CLEAN[1]}" CASCADE;' in capsys.readouterr().out
    with world.admin() as conn, conn.cursor() as cur:
        cur.execute("SELECT to_regnamespace(%s) IS NOT NULL", (CLEAN[1],))
        assert cur.fetchone()[0], "the script only prints SQL"


# --- Freshness says which schema to use ---------------------------------------------------


def test_freshness_names_the_replacement_and_the_review_reasons(world):
    conn = world.admin_connection(autocommit=False)
    try:
        specs, _ = fresh.discover_warehouse_extra_specs(conn, set())
        conn.rollback()
    finally:
        conn.close()
    reasons = {s.schema_name: s.untracked_reason for s in specs}
    assert reasons[CLEAN[1]] == (
        f"Superseded copy of Orchard database {CLEAN[0]}: no sync writes it since the "
        f"database moved to {CLEAN[2]}. Use {CLEAN[2]}."
    )
    assert reasons[MISSING[1]].startswith(f"Orphaned Orchard schema (database moved to {MISSING[2]}), needs review:")
    assert reasons[NO_HISTORY].startswith("Not tracked by a scheduled Dagster mirror")


def test_freshness_carries_on_when_the_orphan_check_fails(world, monkeypatch):
    def failing_find(cur, **kw):
        cur.execute("SELECT * FROM ops.no_such_table")

    monkeypatch.setattr(sup, "find_orphan_schemas", failing_find)
    conn = world.admin_connection(autocommit=False)
    try:
        specs, _ = fresh.discover_warehouse_extra_specs(conn, set())
        with conn.cursor() as cur:
            cur.execute("SELECT 1")  # the transaction is still usable
            assert cur.fetchone() == (1,)
        conn.rollback()
    finally:
        conn.close()
    reasons = {s.schema_name: s.untracked_reason for s in specs}
    assert reasons[CLEAN[1]].startswith("Not tracked by a scheduled Dagster mirror")


# --- The sync never hands a superseded copy's name to another database --------------------


def test_a_new_database_never_takes_a_name_another_database_left_behind(world):
    with world.admin() as conn:
        claimed = load_claimed_orchard_schemas(conn)
    assert claimed[CLEAN[1]] == frozenset({CLEAN[0]})
    assert claimed[CLEAN[2]] == frozenset({CLEAN[0]})
    # Another database whose derived name is the old copy's name gets its own name.
    assert pinned_target_schema("NEWDB-1234-5678", CLEAN[1], {}, claimed) == f"{CLEAN[1]}_newdb123"
    # The database itself, and names nobody has used, are unchanged.
    assert pinned_target_schema(CLEAN[0], CLEAN[1], {}, claimed) == CLEAN[1]
    assert pinned_target_schema("NEWDB-1234-5678", "base_orchard_fresh", {}, claimed) == "base_orchard_fresh"
    # Pins still win.
    assert pinned_target_schema("NEWDB-1234-5678", CLEAN[1], {"NEWDB-1234-5678": "base_orchard_pin"}, claimed) == (
        "base_orchard_pin"
    )


def test_claimed_names_are_empty_before_the_sync_ever_ran():
    class Conn:
        def cursor(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

        def execute(self, *_a):
            pass

        def fetchone(self):
            return (False,)

        def commit(self):
            pass

    assert load_claimed_orchard_schemas(Conn()) == {}


def test_catalog_sync_then_discovery_keep_a_new_database_off_an_orphan(world, tmp_path):
    """The catalog sync names databases before discovery enrols them; both must agree.

    A new database whose name derives to an orphan's is catalogued under a suffixed
    name, so the history never ties it to the orphan, discovery enrols it there, and
    the orphan stays a superseded copy. Two new databases deriving one name in a
    batch get distinct names, the same ones whatever order discovery sees them in.
    """
    base = world.admin_url().rsplit("/", 1)[0]
    with closing(psycopg2.connect(f"{base}/postgres")) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for name in ("collide_wh", "collide_src"):
                cur.execute(f"DROP DATABASE IF EXISTS {name}")
                cur.execute(f"CREATE DATABASE {name}")
    with closing(psycopg2.connect(f"{base}/collide_src")) as src:
        src.autocommit = True
        with src.cursor() as cur:
            cur.execute("CREATE TABLE public.items (id int PRIMARY KEY, title text)")

    moved = ("db-moved", "base_orchard_kilo_app", "base_orchard_kilo")
    newcomer, twin_a, twin_b = "db-newcomer-01", "db-twin-a", "db-twin-b"
    projects = {newcomer: "kilo", twin_a: "lima", twin_b: "lima"}

    class Client:
        def get_database(self, db_id, fast=True):
            slug = projects[db_id]
            return {"id": db_id, "projectId": f"p-{slug}", "project": {"slug": slug}, "name": "app",
                    "internalHost": f"127.0.0.1:{world.port}", "dbName": "collide_src",
                    "dbUser": "postgres", "status": "ready"}

        def get_database_connection(self, db_id):
            return {"password": "synthetic-password"}

    catalog = tmp_path / "warehouse_catalog.json"
    catalog.write_text('{"schemas": []}', encoding="utf-8")
    wh = psycopg2.connect(f"{base}/collide_wh")
    try:
        wh.autocommit = True
        ensure_orchard_sync_schema(wh)
        ensure_approvals_schema(wh)
        ensure_catalog_schema(wh)
        _seed(wh, *moved)
        assert pinned_target_schema(newcomer, moved[1], {}) == moved[1], "the names really collide"
        wh.autocommit = False

        report = sync_orchard_catalog(
            Client(), wh, database_ids=[newcomer, twin_a, twin_b], include_db_label=True,
            catalog_path=catalog, source_sslmode="disable",
            connect_source_fn=lambda _target, **_kw: psycopg2.connect(f"{base}/collide_src"),
        )
        assert report.database_errors == [] and report.databases_scanned == 3
        expected = {
            newcomer: "base_orchard_kilo_app_dbnewcom",
            twin_a: "base_orchard_lima_app",
            twin_b: "base_orchard_lima_app_dbtwinb",
        }
        with wh.cursor() as cur:
            cur.execute("SELECT database_id, target_schema FROM ops.orchard_catalog_databases "
                        "WHERE database_id = ANY(%s)", (list(expected),))
            assert dict(cur.fetchall()) == expected
            cur.execute("SELECT DISTINCT target_schema FROM ops.orchard_catalog_history "
                        "WHERE database_id = %s", (newcomer,))
            assert [r[0] for r in cur.fetchall()] == [expected[newcomer]]
        wh.commit()

        # Discovery sees the twins in the other order and still agrees with the catalog.
        summary = discover_and_upsert_targets(
            Client(), wh, generate_encryption_key(), database_ids=[twin_b, twin_a, newcomer],
            include_db_label=True, catalog_path=catalog,
        )
        assert {e["database_id"]: e["target_schema"] for e in summary["enrolled"]} == expected
        with wh.cursor() as cur:
            cur.execute("SELECT database_id, target_schema FROM private.orchard_sync_targets "
                        "WHERE database_id = ANY(%s)", (list(expected),))
            assert dict(cur.fetchall()) == expected
            orphans = {o.schema_name: o for o in sup.find_orphan_schemas(cur)}
        wh.commit()
        assert orphans[moved[1]].superseded and orphans[moved[1]].database_ids == (moved[0],)
        assert load_claimed_orchard_schemas(wh)[moved[1]] == frozenset({moved[0]})
    finally:
        wh.close()


# --- Permission grants name the schema each database syncs into ------------------------


def test_grants_name_the_schema_the_database_syncs_into(world):
    with world.admin() as conn:
        targets = current_target_schemas(conn)
    assert targets[CLEAN[0]] == CLEAN[2]
    # Catalog pins cover databases the sync has not enrolled yet.
    assert "de97b5b3-7d43-48cc-ba9e-e8fe441f9506" in current_target_schemas(None)

    orgs = [{"id": "org-1", "slug": "org"}]
    members = {"org-1": [{"role": "owner", "status": "active", "user": {"id": "u1", "email": "owner@example.org"}}]}
    projects = [{"id": "p1", "slug": "alpha", "organizationId": "org-1"}]
    databases = [{"id": CLEAN[0], "name": "alpha-db", "status": "ready", "projectId": "p1",
                  "project": {"id": "p1", "slug": "alpha", "organizationId": "org-1"}}]
    derived = resolve_orchard_grants(orgs, members, projects, databases)
    moved = resolve_orchard_grants(orgs, members, projects, databases, {CLEAN[0]: CLEAN[2]})
    by_db = lambda c: {g.resource_id: g.target_schema for g in c.grants.values() if g.resource_type == "database"}  # noqa: E731
    assert by_db(derived)[CLEAN[0]] == "base_orchard_alpha"
    assert by_db(moved)[CLEAN[0]] == CLEAN[2]


def test_grants_for_an_unenrolled_database_skip_a_claimed_name(world):
    """A database the sync has not enrolled, whose name derives to a superseded copy,
    gets the suffixed name discovery would give it, so its grants never name the copy
    (and still do not once the copy is dropped: the history keeps the claim)."""
    newcomer = "f00dcafe-0000-4000-8000-000000000001"
    orgs = [{"id": "org-1", "slug": "org"}]
    members = {"org-1": [{"role": "owner", "status": "active", "user": {"id": "u1", "email": "owner@example.org"}}]}
    projects = [{"id": "p1", "slug": "alpha", "organizationId": "org-1"}]
    project = {"id": "p1", "slug": "alpha", "organizationId": "org-1"}
    databases = [
        {"id": CLEAN[0], "name": "main", "status": "ready", "projectId": "p1", "project": project},
        # Derives to CLEAN[1], the copy CLEAN[0] left behind when it moved.
        {"id": newcomer, "name": "alpha-db", "status": "ready", "projectId": "p1", "project": project},
    ]
    with world.admin() as conn:
        targets = current_target_schemas(conn)
        claimed = load_claimed_orchard_schemas(conn)
    assert newcomer not in targets and claimed[CLEAN[1]] == frozenset({CLEAN[0]})

    by_db = lambda c: {g.resource_id: g.target_schema for g in c.grants.values() if g.resource_type == "database"}  # noqa: E731
    unguarded = by_db(resolve_orchard_grants(orgs, members, projects, databases, targets))
    assert unguarded[newcomer] == CLEAN[1]
    guarded = by_db(resolve_orchard_grants(orgs, members, projects, databases, targets, claimed))
    assert guarded[CLEAN[0]] == CLEAN[2]
    assert guarded[newcomer] == pinned_target_schema(newcomer, CLEAN[1], targets, claimed)
    assert guarded[newcomer] == CLEAN[1] + "_f00dcafe"


# --- warehouse-mcp's copy -----------------------------------------------------------------


def _mcp_superseded():
    import importlib.util

    spec = importlib.util.spec_from_file_location("mcp_superseded", REPO / "warehouse-mcp" / "superseded.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["mcp_superseded"] = module
    spec.loader.exec_module(module)
    return module


def test_warehouse_mcp_copy_matches(world):
    mcp = _mcp_superseded()
    for name in ("SUPERSEDED_SCHEMAS_SQL", "REPLACEMENT_MAX_AGE", "REPLACEMENT_HOLDS_DATA_STATUSES",
                 "VERDICT_SUPERSEDED", "VERDICT_NEEDS_REVIEW"):
        assert getattr(mcp, name) == getattr(sup, name), (
            f"warehouse-mcp/superseded.py {name} drifted from orchard_sync/superseded.py"
        )
    for name in ("OrphanEvidence", "OrphanSchema", "_plural", "classify"):
        assert inspect.getsource(getattr(mcp, name)) == inspect.getsource(getattr(sup, name)), (
            f"warehouse-mcp/superseded.py {name} drifted from orchard_sync/superseded.py"
        )
    # Same rows, same verdicts.
    with world.agent(read_only_default=True) as conn, conn.cursor() as cur:
        evidence = sup.fetch_orphan_evidence(cur)
    ours = [sup.classify(e, now=NOW) for e in evidence]
    theirs = [mcp.classify(mcp.OrphanEvidence(**vars(e)), now=NOW) for e in evidence]
    assert [o and o.as_dict() for o in ours] == [t and t.as_dict() for t in theirs]
