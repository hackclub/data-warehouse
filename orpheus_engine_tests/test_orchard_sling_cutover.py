"""The move of the Sling-mirrored Orchard databases onto the native Orchard sync.

Covers the pinned schema names (discovery and catalog sync), the migration spec,
the cutover planner, and an end-to-end cutover on a throwaway Postgres: an
excluded, enrolled database whose pinned schema still holds Sling tables is moved
onto its pin, approved as its Sling config copied it, and synced in place, keeping
the grants a read-only login had and leaving credential columns out.
"""

from __future__ import annotations

import copy
import json
from datetime import datetime, timezone

import psycopg2
import pytest

from orpheus_engine.defs.orchard_sync import sling_cutover
from orpheus_engine.defs.orchard_sync.approvals import (
    STATUS_EXCLUDED,
    STATUS_SYNCING,
    apply_approval_spec,
    drop_inventory_secret_columns,
    load_table_statuses,
)
from orpheus_engine.defs.orchard_sync.catalog import (
    CatalogDatabaseInfo,
    apply_database_catalog_snapshot,
)
from orpheus_engine.defs.orchard_sync.cli import main as cli_main
from orpheus_engine.defs.orchard_sync.cli import (
    _schemas_held_for_excluded_databases,
    build_target_from_orchard_payload,
    discover_and_upsert_targets,
    load_pinned_orchard_schemas,
    pinned_target_schema,
)
from orpheus_engine.defs.orchard_sync.config import (
    OrchardSyncTarget,
    SyncSettings,
    generate_encryption_key,
)
from orpheus_engine.defs.orchard_sync.engine import run_cycle
from orpheus_engine.defs.orchard_sync.introspect import (
    ColumnSpec,
    TableMetadata,
    compute_schema_hash,
    compute_table_schema_fingerprint,
    introspect_database_columns,
)
from orpheus_engine.defs.orchard_sync.sling_cutover import (
    CurrentApproval,
    DatabaseState,
    check_mirrors_match_pins,
    plan_database,
)
from orpheus_engine.defs.orchard_sync.sling_migration import (
    KEEP_ALL,
    SLING_MIRRORS,
    SlingMirror,
    TableRule,
    exclude,
    only,
)
from orpheus_engine.defs.orchard_sync.state import (
    DATA_SYNC_LOCK_NAME,
    cycle_advisory_lock_key,
    ensure_orchard_sync_schema,
    upsert_sync_target,
)
from orpheus_engine.defs.secret_columns.inventory import excluded_columns as inventory_excluded_columns
from orpheus_engine_tests import local_postgres

PINNED_DB = "11111111-2222-3333-4444-555555555555"
OTHER_DB = "99999999-8888-7777-6666-555555555555"
# A real pinned name, so the secret-column inventory applies to it.
PIN = "base_orchard_flavortown"
DERIVED = "base_orchard_flavortown_flavortown_db_prod"


# --- Pins ------------------------------------------------------------------------


def test_pinned_target_schema_rules():
    pins = {PINNED_DB: PIN}
    assert pinned_target_schema(PINNED_DB, DERIVED, pins) == PIN
    assert pinned_target_schema(OTHER_DB, "base_orchard_new_app", pins) == "base_orchard_new_app"
    # A database never takes another database's pinned name.
    assert pinned_target_schema(OTHER_DB, PIN, pins) == f"{PIN}_99999999"
    assert pinned_target_schema("X-Y", PIN, pins) == f"{PIN}_xy"


def test_catalog_pins_cover_the_migration_spec():
    pins = load_pinned_orchard_schemas()
    assert len(pins) == 44
    check_mirrors_match_pins(pins, SLING_MIRRORS)
    with pytest.raises(ValueError, match="pinned only"):
        check_mirrors_match_pins({**pins, OTHER_DB: "base_orchard_not_recorded"}, SLING_MIRRORS)


def test_build_target_uses_the_pin():
    payload = {
        "id": PINNED_DB,
        "name": "flavortown-db-prod",
        "internalHost": "pg-rw.demo.svc.cluster.local",
        "project": {"id": "p1", "slug": "flavortown"},
    }
    connection = {"user": "u_demo", "password": "synthetic-password-xyz", "database": "app_prod"}
    target = build_target_from_orchard_payload(
        payload, connection=connection, include_db_label=True, pins={PINNED_DB: PIN}
    )
    assert target.target_schema == PIN
    target = build_target_from_orchard_payload(payload, connection=connection, include_db_label=True, pins={})
    assert target.target_schema == DERIVED


def _write_pinned_catalog(tmp_path, pins):
    path = tmp_path / "warehouse_catalog.json"
    path.write_text(
        json.dumps(
            {
                "version": 2,
                "schemas": [],
                "dynamic_schemas": {
                    "families": [
                        {
                            "prefix": "base_orchard_",
                            "layer": "base",
                            "source": "dagster",
                            "access": "agents",
                            "discoverable": True,
                            "comment": "synthetic",
                            "source_host": "orchard",
                            "registries": [],
                            "pinned_schemas": [
                                {"source_id": db, "schema": schema, "replaced": "sling", "comment": "x"}
                                for db, schema in pins.items()
                            ],
                        }
                    ]
                },
            }
        )
    )
    return path


class _FakeClient:
    def __init__(self, ids):
        self.ids = ids

    def list_databases(self, *, org_id=None):
        return [{"id": i, "status": "ready", "project": {"id": i, "slug": "flavortown"}} for i in self.ids]

    def get_database(self, database_id, *, fast=True):
        return {
            "id": database_id,
            "name": "flavortown-db-prod" if database_id == PINNED_DB else "other",
            "internalHost": "pg-rw.demo.svc.cluster.local",
            "project": {"id": database_id, "slug": "flavortown"},
        }

    def get_database_connection(self, database_id):
        return {"user": "u_demo", "password": "synthetic-password-xyz", "database": "app_prod"}


def _discover(monkeypatch, tmp_path, held, pins=None):
    upserted = []
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.ensure_orchard_sync_schema", lambda _c: None)
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli._schemas_held_for_excluded_databases", lambda _c: held
    )
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.load_claimed_orchard_schemas", lambda _conn: {})
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.upsert_sync_target",
        lambda _c, target, _k: upserted.append(target),
    )
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.record_discovery_run",
        lambda _c, **_k: None,
    )
    summary = discover_and_upsert_targets(
        _FakeClient([PINNED_DB]),
        object(),  # type: ignore[arg-type]
        generate_encryption_key(),
        catalog_path=_write_pinned_catalog(tmp_path, {PINNED_DB: PIN} if pins is None else pins),
    )
    return summary, upserted


def test_discovery_enrolls_a_new_database_under_its_pin(monkeypatch, tmp_path):
    summary, upserted = _discover(monkeypatch, tmp_path, held={})
    assert [t.target_schema for t in upserted] == [PIN]
    assert summary["held_back"] == 0


def test_discovery_keeps_an_excluded_database_off_its_pin(monkeypatch, tmp_path):
    """Its data sync would drop the Sling tables there; sling-cutover moves it."""
    summary, upserted = _discover(monkeypatch, tmp_path, held={PINNED_DB: DERIVED})
    assert [t.target_schema for t in upserted] == [DERIVED]
    assert summary["held_back"] == 1
    assert "synthetic-password-xyz" not in json.dumps(summary)


def test_discovery_holds_back_only_pinned_databases(monkeypatch, tmp_path):
    """An excluded database with no pin still follows its derived name."""
    summary, upserted = _discover(
        monkeypatch, tmp_path, held={PINNED_DB: "base_orchard_flavortown_old"}, pins={}
    )
    assert [t.target_schema for t in upserted] == ["base_orchard_flavortown"]
    assert summary["held_back"] == 0


# --- Migration spec ---------------------------------------------------------------


def test_table_rules():
    assert KEEP_ALL.excluded_columns(["a", "b"]) == ()
    assert exclude("b", "z").excluded_columns(["a", "b"]) == ("b",)
    assert only("a").excluded_columns(["a", "b", "c"]) == ("b", "c")
    with pytest.raises(ValueError):
        TableRule(exclude=("a",), only=("b",))
    with pytest.raises(ValueError):
        TableRule(only=())


def test_rule_for_listed_and_wildcard_mirrors():
    listed = SlingMirror("demo", {"public.users": exclude("token")})
    assert listed.rule_for("public", "users") == exclude("token")
    assert listed.rule_for("public", "sessions") is None
    wildcard = SlingMirror("demo", {"public.users": exclude("token")}, all_public_tables=True, skip_tables=("public.logs",))
    assert wildcard.rule_for("public", "orders") == KEEP_ALL
    assert wildcard.rule_for("public", "logs") is None
    assert wildcard.rule_for("audit", "orders") is None


def test_every_mirror_excludes_the_inventory_secret_columns_it_copies():
    """The planner adds them anyway; the spec itself should not need it."""
    for schema, mirror in SLING_MIRRORS.items():
        assert schema == f"base_orchard_{mirror.program}"
        for key, rule in mirror.tables.items():
            src_schema, _, table = key.partition(".")
            from orpheus_engine.defs.orchard_sync.config import target_table_name

            secret = inventory_excluded_columns(schema, target_table_name(src_schema, table))
            if secret:
                assert set(secret) <= set(rule.excluded_columns(list(secret))), (schema, key)


# --- Planner (pure) -------------------------------------------------------------


MIRROR = SlingMirror(
    "flavortown",
    {
        "public.users": exclude("email"),
        "public.projects": KEEP_ALL,
        "ariw.drafts": KEEP_ALL,
        "public.gone": KEEP_ALL,
    },
)
COLUMNS = {
    ("public", "users"): {"id": "bigint", "email": "text", "api_key": "text", "name": "text"},
    ("public", "projects"): {"id": "bigint", "title": "text"},
    ("public", "sessions"): {"id": "text", "token": "text"},
    ("ariw", "drafts"): {"id": "bigint", "body": "text"},
}


def _state(**overrides):
    base = dict(
        database_id=PINNED_DB,
        enrolled_schema=DERIVED,
        catalog_schema=DERIVED,
        catalog_columns=COLUMNS,
        db_action="exclude_db",
        approvals={},
        warehouse_tables=("users", "projects", "drafts", "draft_tmp"),
    )
    base.update(overrides)
    return DatabaseState(**base)


def test_plan_for_an_excluded_enrolled_database():
    plan = plan_database(schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=_state())
    assert plan.status == "ready" and plan.rekey and not plan.blockers
    by_table = {t.warehouse_table: t for t in plan.tables}
    assert by_table["users"].action == "include"
    # The Sling config's exclusion plus the inventory's credential column.
    assert set(by_table["users"].excluded_columns) == {"email", "api_key"}
    assert by_table["users"].secret_columns == ("api_key",)
    assert by_table["sessions"].action == "exclude"
    assert by_table["ariw__drafts"].action == "include"
    assert plan.missing_tables == ["public.gone"]
    assert plan.leftovers == ["draft_tmp", "drafts"]
    assert plan.kept_tables == []
    spec = plan.approval_spec
    assert spec["target_schema"] == PIN and spec["db_action"] == "include"
    assert spec["approved_by"] == "sling-cutover"
    users = spec["tables"]["public.users"]
    assert users["table_schema_fingerprint"] == compute_table_schema_fingerprint(COLUMNS[("public", "users")].items())
    assert users["columns"]["api_key"]["action"] == "exclude"
    assert "inventory" in users["columns"]["api_key"]["reason"]
    assert users["columns"]["email"]["action"] == "exclude"
    assert users["columns"]["name"] == {"action": "include"}
    summary = plan.summary()
    assert summary["renamed_tables"] == ["ariw.drafts -> ariw__drafts"]
    assert summary["secret_columns_excluded"] == ["users.api_key"]
    assert summary["tables_included"] == 3 and summary["tables_excluded"] == 1


def test_a_listed_table_the_source_no_longer_has_is_kept():
    """Sling copied a view (or the app dropped the table): its copy is never dropped."""
    state = _state(warehouse_tables=("users", "projects", "drafts", "gone", "draft_tmp"))
    plan = plan_database(schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=state)
    assert plan.kept_tables == ["gone"]
    assert "gone" not in plan.leftovers
    assert plan.summary()["kept_tables"] == ["gone"]


def test_plan_blockers():
    blocked = plan_database(
        schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=_state(enrolled_schema=None, catalog_columns={})
    )
    assert blocked.status == "blocked"
    assert any("discover-targets" in b for b in blocked.blockers)
    assert any("sync-catalog" in b for b in blocked.blockers)

    clash = plan_database(
        schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=_state(schema_owners={OTHER_DB: PIN})
    )
    assert clash.status == "blocked" and OTHER_DB in clash.blockers[0]

    wrong_catalog = plan_database(
        schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=_state(catalog_schema="base_orchard_elsewhere")
    )
    assert wrong_catalog.status == "blocked"

    keeps_nothing = SlingMirror("flavortown", {"public.projects": only("not_a_column")})
    plan = plan_database(schema=PIN, database_id=PINNED_DB, mirror=keeps_nothing, state=_state())
    assert any("keeps none" in b for b in plan.blockers)
    assert plan.summary()["unknown_rule_columns"] == ["public.projects.not_a_column"]


def test_plan_is_done_when_the_approvals_already_match():
    first = plan_database(schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=_state())
    approvals = {}
    for (src_schema, table), columns in COLUMNS.items():
        entry = first.approval_spec["tables"][f"{src_schema}.{table}"]
        approvals[(src_schema, table)] = CurrentApproval(
            table_action=entry["table_action"],
            target_schema=PIN,
            table_schema_fingerprint=entry.get("table_schema_fingerprint"),
            column_actions={c: r["action"] for c, r in entry.get("columns", {}).items()},
        )
    state = _state(enrolled_schema=PIN, catalog_schema=PIN, db_action="include", approvals=approvals)
    again = plan_database(schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=state)
    assert again.status == "done" and again.approval_spec is None and not again.rekey
    assert not any(t.changed for t in again.tables)

    # A new source column changes the fingerprint: only that table is re-approved.
    columns = {**COLUMNS, ("public", "projects"): {"id": "bigint", "title": "text", "slug": "text"}}
    state = dataclasses_replace(state, catalog_columns=columns)
    drifted = plan_database(schema=PIN, database_id=PINNED_DB, mirror=MIRROR, state=state)
    assert drifted.status == "ready" and list(drifted.approval_spec["tables"]) == ["public.projects"]


def dataclasses_replace(obj, **changes):
    import dataclasses

    return dataclasses.replace(obj, **changes)


# --- Inventory guard in the engine ------------------------------------------------


def test_drop_inventory_secret_columns_leaves_out_credentials_whatever_the_approval():
    cols = tuple(
        ColumnSpec(name=n, pg_type="text", target_type="text", needs_text_cast=False, nullable=n != "id", ordinal=i)
        for i, n in enumerate(("id", "api_key", "name"), start=1)
    )
    meta = TableMetadata(
        schema_name="public",
        table_name="users",
        columns=cols,
        excluded_columns={},
        pk_columns=("id",),
        indexed_leading_columns=frozenset({"id", "api_key"}),
        schema_hash=compute_schema_hash(cols, ("id",)),
        table_schema_fingerprint="fp",
        redacted_columns=(),
    )
    guarded = drop_inventory_secret_columns(meta, PIN, "users")
    assert [c.name for c in guarded.columns] == ["id", "name"]
    assert guarded.excluded_columns == {"api_key": "secret_column_inventory"}
    assert guarded.pk_columns == ("id",) and guarded.indexed_leading_columns == frozenset({"id"})
    assert guarded.schema_hash != meta.schema_hash
    # Another schema's users table is not in the inventory.
    assert drop_inventory_secret_columns(meta, "base_orchard_elsewhere", "users") is meta


# --- End to end on a throwaway Postgres ---------------------------------------------


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    pw = "test_sling_cutover_pw"
    with local_postgres.start_with_password(tmp_path_factory.mktemp("cutover_pg"), pw) as server:
        yield {"port": server.port, "password": pw, "admin_dsn": server.dsn(password=pw)}


def test_cli_dry_run_reports_every_pin_and_writes_nothing(pg, capsys):
    admin = psycopg2.connect(pg["admin_dsn"])
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute("CREATE DATABASE cutover_cli")
    admin.close()
    url = f"postgresql://postgres:{pg['password']}@127.0.0.1:{pg['port']}/cutover_cli"

    assert cli_main(["--warehouse-url", url, "sling-cutover", "--drop-leftovers"]) == 2
    assert "needs --apply" in capsys.readouterr().err

    assert cli_main(["--warehouse-url", url, "sling-cutover", "--dry-run"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["mode"] == "dry-run" and payload["databases"] == 44
    # Nothing is enrolled in an empty warehouse: every database is blocked.
    assert payload["by_status"] == {"blocked": 44}
    assert all("discover-targets" in r["blockers"][0] for r in payload["results"])

    assert cli_main(["--warehouse-url", url, "sling-cutover", "--apply", "--lock-wait-s", "0"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["mode"] == "apply" and not any(r["applied"] for r in payload["results"])
    conn = psycopg2.connect(url)
    # The dry run and the no-op apply created nothing.
    assert _rows(conn, "SELECT count(*) FROM pg_namespace WHERE nspname IN ('ops', 'private')") == [(0,)]
    conn.close()


def _rows(conn, query, args=()):
    with conn.cursor() as cur:
        cur.execute(query, args)
        rows = cur.fetchall()
    conn.commit()
    return rows


def test_end_to_end_cutover_on_real_postgres(pg, monkeypatch):
    port, pw = pg["port"], pg["password"]
    admin = psycopg2.connect(pg["admin_dsn"])
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute("CREATE DATABASE cutover_src")
        cur.execute("CREATE DATABASE cutover_wh")
    admin.close()
    src = psycopg2.connect(f"postgresql://postgres:{pw}@127.0.0.1:{port}/cutover_src")
    wh = psycopg2.connect(f"postgresql://postgres:{pw}@127.0.0.1:{port}/cutover_wh")

    with src.cursor() as cur:
        cur.execute(
            """
            CREATE TYPE role_kind AS ENUM ('user', 'admin');
            CREATE TABLE users (
                id BIGINT PRIMARY KEY, email TEXT, api_key TEXT, name TEXT NOT NULL, role role_kind NOT NULL
            );
            INSERT INTO users VALUES (1, 'a@example.com', 'sk-secret-1', 'alpha', 'user'),
                                     (2, 'b@example.com', 'sk-secret-2', 'beta', 'admin');
            CREATE TABLE projects (id BIGINT PRIMARY KEY, title TEXT NOT NULL);
            INSERT INTO projects VALUES (10, 'first'), (11, 'second'), (12, 'third');
            CREATE TABLE sessions (id TEXT PRIMARY KEY, token TEXT);
            INSERT INTO sessions VALUES ('s1', 'session-secret');
            CREATE SCHEMA ariw;
            CREATE TABLE ariw.drafts (id BIGINT PRIMARY KEY, body TEXT);
            INSERT INTO ariw.drafts VALUES (1, 'draft');
            CREATE VIEW project_titles AS SELECT id, title FROM projects;
            """
        )
    src.commit()

    # The warehouse as Sling left it: text columns, no primary keys, a read-only
    # login with SELECT through the schema's default privileges, and two tables
    # no approved table replaces.
    with wh.cursor() as cur:
        cur.execute(
            f"""
            CREATE ROLE dashboards_ro NOLOGIN;
            CREATE SCHEMA {PIN};
            GRANT USAGE ON SCHEMA {PIN} TO dashboards_ro;
            ALTER DEFAULT PRIVILEGES IN SCHEMA {PIN} GRANT SELECT ON TABLES TO dashboards_ro;
            CREATE TABLE {PIN}.users (id TEXT, email TEXT, name TEXT, role TEXT);
            INSERT INTO {PIN}.users VALUES ('1', 'a@example.com', 'alpha', 'user');
            CREATE TABLE {PIN}.projects (id TEXT, title TEXT);
            INSERT INTO {PIN}.projects VALUES ('10', 'first');
            CREATE TABLE {PIN}.drafts (id TEXT, body TEXT);
            CREATE TABLE {PIN}.draft_tmp (id TEXT);
            CREATE TABLE {PIN}.project_titles (id TEXT, title TEXT);
            CREATE ROLE one_table_ro NOLOGIN;
            GRANT USAGE ON SCHEMA {PIN} TO one_table_ro;
            GRANT SELECT ON {PIN}.projects TO one_table_ro;
            """
        )
    wh.commit()

    # Enrolled under its derived name with a whole-database exclusion, as on prod.
    enc_key = generate_encryption_key()
    target = OrchardSyncTarget(
        database_id=PINNED_DB,
        project_id="proj-1",
        project_slug="flavortown",
        db_name="cutover_src",
        target_schema=DERIVED,
        internal_host="127.0.0.1",
        port=port,
        reader_user="postgres",
        password=pw,
    )
    ensure_orchard_sync_schema(wh)
    upsert_sync_target(wh, target, enc_key)
    apply_database_catalog_snapshot(
        wh,
        CatalogDatabaseInfo(
            database_id=PINNED_DB,
            project_id="proj-1",
            project_slug="flavortown",
            db_name="cutover_src",
            target_schema=DERIVED,
        ),
        introspect_database_columns(src),
    )
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": PINNED_DB,
            "target_schema": DERIVED,
            "ops_run_ref": "test",
            "approved_by": "test",
            "db_action": "exclude_db",
            "db_rationale": "Duplicate of active Sling mirror",
            "tables": {},
        },
    )
    assert _schemas_held_for_excluded_databases(wh) == {PINNED_DB: DERIVED}

    mirror = SlingMirror(
        "flavortown",
        {
            "public.users": exclude("email"),
            "public.projects": KEEP_ALL,
            "ariw.drafts": KEEP_ALL,
            "public.project_titles": KEEP_ALL,  # a view in the source
        },
    )
    monkeypatch.setattr(sling_cutover, "SLING_MIRRORS", {PIN: mirror})
    pins = {PINNED_DB: PIN}

    def _target_schemas():
        return _rows(wh, "SELECT target_schema FROM private.orchard_sync_targets WHERE database_id = %s", (PINNED_DB,))

    # 1. Plan (reads only).
    [plan] = sling_cutover.plan_all(wh, pins)
    assert plan.status == "ready" and plan.rekey
    assert plan.leftovers == ["draft_tmp", "drafts"]
    assert plan.missing_tables == ["public.project_titles"] and plan.kept_tables == ["project_titles"]
    assert _target_schemas() == [(DERIVED,)]

    # 2. The data sync's lock is held elsewhere: nothing changes.
    holder = psycopg2.connect(f"postgresql://postgres:{pw}@127.0.0.1:{port}/cutover_wh")
    holder.autocommit = True
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (cycle_advisory_lock_key(DATA_SYNC_LOCK_NAME),))
    with pytest.raises(RuntimeError, match="orchard_data_sync"):
        sling_cutover.apply_plans(wh, [plan], lock_wait_s=0)
    # Unlock explicitly: close() returns before the server ends the session and
    # frees the lock, so the next lock_wait_s=0 apply could still find it held.
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (cycle_advisory_lock_key(DATA_SYNC_LOCK_NAME),))
    holder.close()
    assert _target_schemas() == [(DERIVED,)]

    # 3. A failing approval puts the database back on its old schema.
    broken = copy.deepcopy(plan)
    broken.approval_spec["tables"]["public.users"]["table_schema_fingerprint"] = "stale"
    [result] = sling_cutover.apply_plans(wh, [broken], lock_wait_s=0)
    assert not result["applied"] and result["rekey_undone"] and "error" in result
    assert _target_schemas() == [(DERIVED,)]
    assert _rows(wh, "SELECT DISTINCT target_schema FROM ops.orchard_catalog_columns WHERE database_id = %s", (PINNED_DB,)) == [(DERIVED,)]
    assert _schemas_held_for_excluded_databases(wh) == {PINNED_DB: DERIVED}

    # 4. Apply.
    [result] = sling_cutover.apply_plans(wh, [plan], drop_leftovers=True, lock_wait_s=0)
    assert result["applied"], result
    assert result["approvals_written"] >= 4
    assert result["leftovers_dropped"] == ["draft_tmp", "drafts"]
    assert _target_schemas() == [(PIN,)]
    assert _schemas_held_for_excluded_databases(wh) == {}
    assert _rows(wh, "SELECT DISTINCT target_schema FROM ops.orchard_catalog_databases WHERE database_id = %s", (PINNED_DB,)) == [(PIN,)]
    statuses = {key: s.sync_status for key, s in load_table_statuses(wh, PINNED_DB).items()}
    wh.commit()
    assert statuses[("public", "sessions")] == STATUS_EXCLUDED
    assert statuses[("public", "users")] == STATUS_SYNCING
    # The Sling tables stay until the data sync replaces them.
    assert _rows(wh, f"SELECT count(*) FROM {PIN}.users") == [(1,)]

    # 5. Idempotent: a second plan has nothing to do.
    [again] = sling_cutover.plan_all(wh, pins)
    assert again.status == "done" and again.approval_spec is None and again.leftovers == []
    [noop] = sling_cutover.apply_plans(wh, [again], drop_leftovers=True, lock_wait_s=0)
    assert noop["applied"] is False and "error" not in noop

    # 6. The data sync replaces each Sling table in place.
    settings = SyncSettings(
        warehouse_url=f"postgresql://postgres:{pw}@127.0.0.1:{port}/cutover_wh",
        encryption_key=enc_key,
        source_sslmode="disable",
        reconcile_interval_s=86_400,
    )
    cycle = run_cycle(settings, force_all=True, now=datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc))
    assert cycle.error_count == 0 and cycle.ok_count == 1, cycle
    tables = _rows(
        wh,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = %s ORDER BY 1",
        (PIN,),
    )
    # The copy of the source view stays (frozen) for someone to decide about.
    assert tables == [("ariw__drafts",), ("project_titles",), ("projects",), ("users",)]
    user_cols = [r[0] for r in _rows(
        wh,
        "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = 'users' "
        "AND column_name NOT LIKE '\\_%%' ORDER BY ordinal_position",
        (PIN,),
    )]
    assert user_cols == ["id", "name", "role"]
    assert _rows(wh, f"SELECT count(*) FROM {PIN}.users") == [(2,)]
    assert _rows(wh, f"SELECT count(*) FROM {PIN}.projects") == [(3,)]
    # The rebuilt tables keep the read-only login's access.
    for table in ("users", "projects", "ariw__drafts"):
        assert _rows(wh, "SELECT has_table_privilege('dashboards_ro', %s, 'SELECT')", (f"{PIN}.{table}",)) == [(True,)]
        assert _rows(wh, "SELECT has_table_privilege('dashboards_ro', %s, 'INSERT')", (f"{PIN}.{table}",)) == [(False,)]
    # A grant on one table, with no default privilege behind it, is carried over too.
    assert _rows(wh, "SELECT has_table_privilege('one_table_ro', %s, 'SELECT')", (f"{PIN}.projects",)) == [(True,)]
    assert _rows(wh, "SELECT has_table_privilege('one_table_ro', %s, 'SELECT')", (f"{PIN}.users",)) == [(False,)]
    # No credential reached the warehouse.
    dump = json.dumps(_rows(wh, f"SELECT row_to_json(u)::text FROM {PIN}.users u"))
    assert "sk-secret" not in dump and "@example.com" not in dump
    src.close()
    wh.close()
