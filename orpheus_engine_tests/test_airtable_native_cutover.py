"""scripts/airtable_native_cutover.py: hand pinned Airtable schemas to the native sync.

Runs the rendered SQL on a real Postgres with a fake per-base dlt schema, then
checks that the native Airtable sync keeps writing the pinned name without
reloading the base. Base and record values are made up.
"""

from __future__ import annotations

from datetime import datetime, timezone

import psycopg2
import pytest

from orpheus_engine.defs.airtable_sync.engine import airtable_table_lock_key
from orpheus_engine_tests.test_airtable_sync import FakeDualWriteClient, _q, _wh
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)
from scripts import airtable_native_cutover as cutover

CAMPFIRE = "appNV5AaqOvyDryyQ"  # pinned to base_airtable_campfire in warehouse_catalog.json
TABLE = "tblSynthEvents01"


def _client(records: list[dict]) -> FakeDualWriteClient:
    t = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
    return FakeDualWriteClient(
        bases=[{"id": CAMPFIRE, "name": "Campfire"}],
        tables_by_base={
            CAMPFIRE: [{
                "id": TABLE,
                "name": "event",
                "fields": [
                    {"id": "fldTitle", "name": "Title", "type": "singleLineText"},
                    {"id": "fldCity", "name": "City", "type": "singleLineText"},
                ],
            }]
        },
        pages_by_table={(CAMPFIRE, TABLE): [({"records": records}, t)]},
    )


def _exec(conn, sql: str) -> None:
    with conn.cursor() as cur:
        cur.execute(sql)
    conn.commit()


def _backup(dsn: str, restore_dsn: str, out_dir, only=("base_airtable_campfire",)) -> dict:
    """backup + verify-backup through the CLI, against local databases."""
    only = list(only)
    assert cutover.main(["backup", "--only", *only, "--dsn", dsn, "--out-dir", str(out_dir)]) == 0
    (manifest,) = sorted(out_dir.glob("*.manifest.json"))
    assert cutover.main(["verify-backup", "--only", *only, "--manifest", str(manifest), "--restore-dsn", restore_dsn]) == 0
    return {"path": manifest, "manifest": cutover.load_manifest(manifest)}


def test_pins_cover_the_catalog_and_only_filters():
    assert len(cutover.pins()) == 24
    assert [p.schema for p in cutover.pins(["base_airtable_campfire"])] == ["base_airtable_campfire"]
    with pytest.raises(SystemExit, match="not pinned"):
        cutover.pins(["base_airtable_raw_all_bases"])


def test_sql_lock_keys_match_the_sync(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_cutover_keys"))
    for base_id, table_id in ((CAMPFIRE, TABLE), ("appAAAAAAAAAAAAAA", "tblZZZZZZZZZZZZZZ")):
        (key,) = _q(
            conn,
            "SELECT ('x' || left(encode(sha256(convert_to('airtable_sync_table:' || %s || ':' || %s, 'UTF8')), 'hex'), 16))::bit(64)::bigint",
            (base_id, table_id),
        )[0]
        assert key == airtable_table_lock_key(base_id, table_id)


def test_rendered_sql_is_one_transaction_and_sends_only_with_execute(capsys):
    sql = cutover.render_cutover_sql(cutover.pins(["base_airtable_campfire", "base_airtable_arcade"]))
    assert sql.startswith("BEGIN;") and sql.rstrip().endswith("COMMIT;")
    assert "'appNV5AaqOvyDryyQ', 'base_airtable_campfire', 'dlt_stg__base_airtable_campfire__'" in sql
    # Fivetran snapshots had no dlt staging tables.
    assert "'app4kCWulfB02bV8Q', 'base_airtable_arcade', ''" in sql
    assert cutover.main(["run", "--reason", "test", "--only", "base_airtable_campfire"]) == 0
    assert "dry run" in capsys.readouterr().out


def test_cutover_swaps_the_native_schema_in_and_the_sync_keeps_its_cursor(ephemeral_pg, tmp_path):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    dsn = _wh(ephemeral_pg, "at_cutover_swap")
    restore_dsn = _wh(ephemeral_pg, "at_cutover_swap_restore")
    conn = psycopg2.connect(dsn)
    _exec(conn, """
        CREATE ROLE cut_reader NOLOGIN;
        CREATE ROLE cut_dashboard NOLOGIN;
        CREATE SCHEMA ops;
        CREATE SCHEMA base_airtable_campfire;
        CREATE TABLE base_airtable_campfire._dlt_loads (load_id text);
        CREATE TABLE base_airtable_campfire.event (id text, title text, city text, _dlt_id text);
        CREATE TABLE base_airtable_campfire.event__tags (value text, _dlt_parent_id text);
        INSERT INTO base_airtable_campfire.event VALUES ('recOld', 'Old', 'X', 'd1');
        GRANT USAGE ON SCHEMA base_airtable_campfire TO cut_reader, cut_dashboard;
        GRANT SELECT ON ALL TABLES IN SCHEMA base_airtable_campfire TO cut_reader;
        GRANT SELECT (title, _dlt_id) ON base_airtable_campfire.event TO cut_dashboard;
        CREATE TABLE ops.dlt_stg__base_airtable_campfire__event (id text);
        CREATE TABLE ops.dlt_stg__base_airtable_campfire_flagship__rsvps (id text);
    """)

    # 1) The new engine stages the base next to the dlt schema.
    rec = {"id": "rec1", "createdTime": "2026-12-01T00:00:00.000Z", "fields": {"fldTitle": "Jam", "fldCity": "Y"}}
    report = run_sync_cycle(_client([rec]), conn, mode="incremental")
    assert report.status == "ok" and report.rows_written_typed == 1
    (staging,) = _q(conn, "SELECT DISTINCT target_schema FROM ops.airtable_sync_state WHERE base_id = %s", (CAMPFIRE,))[0]
    assert staging == "base_airtable_campfire_ydryyq"
    cursor_before = _q(conn, "SELECT last_cursor_ts FROM ops.airtable_sync_state WHERE base_id = %s", (CAMPFIRE,))[0][0]
    assert cursor_before is not None

    # Plan sees it ready.
    with conn.cursor() as cur:
        (row,) = cutover.plan(cur, cutover.pins(["base_airtable_campfire"]))
    conn.commit()
    assert row["ready"] and row["action"].startswith("drop base_airtable_campfire")

    # Without a verified backup the old schema is never dropped.
    with pytest.raises(psycopg2.Error, match="not in a verified backup"):
        _exec(conn, cutover.render_cutover_sql(cutover.pins(["base_airtable_campfire"])))
    conn.rollback()
    with pytest.raises(SystemExit, match="--backup-manifest"):
        cutover.main(["run", "--reason", "t", "--only", "base_airtable_campfire", "--execute"])

    # 2) Back up the old schema (it alone: the native one is not dropped), prove
    #    the dump restores with every count, then the cutover.
    backup = _backup(dsn, restore_dsn, tmp_path)
    assert backup["manifest"]["schemas"] == {
        "base_airtable_campfire": {"_dlt_loads": 0, "event": 1, "event__tags": 0}
    }
    assert backup["manifest"]["verified_restore"]["ok"] is True
    sql = cutover.render_cutover_sql(cutover.pins(["base_airtable_campfire"]), backup["manifest"])
    _exec(conn, sql)
    assert _q(conn, "SELECT count(*) FROM base_airtable_campfire.event")[0][0] == 1
    assert _q(conn, "SELECT title FROM base_airtable_campfire.event")[0][0] == "Jam"
    assert _q(conn, "SELECT to_regnamespace('base_airtable_campfire_ydryyq') IS NULL")[0][0]
    assert _q(conn, "SELECT to_regclass('base_airtable_campfire._dlt_loads') IS NULL")[0][0]
    assert _q(conn, "SELECT DISTINCT target_schema FROM ops.airtable_sync_state WHERE base_id = %s", (CAMPFIRE,)) == [
        ("base_airtable_campfire",)
    ]
    # Grants: schema USAGE, full readers get every table and future tables,
    # column grants follow same-named columns only.
    assert _q(conn, "SELECT has_schema_privilege('cut_reader', 'base_airtable_campfire', 'USAGE')")[0][0]
    assert _q(conn, "SELECT has_schema_privilege('cut_dashboard', 'base_airtable_campfire', 'USAGE')")[0][0]
    assert _q(conn, "SELECT has_table_privilege('cut_reader', 'base_airtable_campfire.event', 'SELECT')")[0][0]
    assert not _q(conn, "SELECT has_table_privilege('cut_dashboard', 'base_airtable_campfire.event', 'SELECT')")[0][0]
    assert _q(conn, "SELECT has_column_privilege('cut_dashboard', 'base_airtable_campfire.event', 'title', 'SELECT')")[0][0]
    assert not _q(conn, "SELECT has_column_privilege('cut_dashboard', 'base_airtable_campfire.event', 'city', 'SELECT')")[0][0]
    assert _q(conn, """
        SELECT count(*) FROM pg_default_acl d JOIN pg_namespace n ON n.oid = d.defaclnamespace
        WHERE n.nspname = 'base_airtable_campfire' AND d.defaclacl::text LIKE '%%cut_reader=r/%%'
    """)[0][0] == 1
    # Only this base's dlt staging tables are dropped.
    assert _q(conn, "SELECT to_regclass('ops.dlt_stg__base_airtable_campfire__event') IS NULL")[0][0]
    assert _q(conn, "SELECT to_regclass('ops.dlt_stg__base_airtable_campfire_flagship__rsvps') IS NOT NULL")[0][0]

    # The dropped schema comes back from the dump, into a separate database.
    again_dsn = _wh(ephemeral_pg, "at_cutover_swap_again")
    dump = backup["path"].parent / backup["manifest"]["dump"]
    import subprocess

    subprocess.run(["pg_restore", "--no-owner", "--no-privileges", "--dbname", again_dsn, str(dump)], check=True)
    again = psycopg2.connect(again_dsn)
    assert _q(again, "SELECT id, title, city FROM base_airtable_campfire.event") == [("recOld", "Old", "X")]
    again.close()

    # 3) Running it again changes nothing.
    _exec(conn, sql)
    assert _q(conn, "SELECT count(*) FROM base_airtable_campfire.event")[0][0] == 1

    # 4) The next sync writes the pinned schema incrementally: same cursor, no reload.
    rec2 = {"id": "rec2", "createdTime": "2026-12-02T00:00:00.000Z", "fields": {"fldTitle": "Hack", "fldCity": "Z"}}
    client = _client([rec2])
    report = run_sync_cycle(client, conn, mode="incremental")
    assert report.status == "ok" and report.rows_written_typed == 1
    assert client.list_calls[0]["filter_by_formula"]  # incremental, not a full reload
    assert _q(conn, "SELECT count(*) FROM base_airtable_campfire.event")[0][0] == 2
    assert _q(conn, "SELECT DISTINCT target_schema FROM ops.airtable_sync_state WHERE base_id = %s", (CAMPFIRE,)) == [
        ("base_airtable_campfire",)
    ]
    assert _q(conn, "SELECT to_regnamespace('base_airtable_campfire_ydryyq') IS NULL")[0][0]


def test_cutover_refuses_unsafe_states(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_cutover_refuse"))
    sql = cutover.render_cutover_sql(cutover.pins(["base_airtable_campfire"]))

    def refused(match: str) -> None:
        with pytest.raises(psycopg2.Error, match=match):
            _exec(conn, sql)
        conn.rollback()

    # No native schema yet.
    _exec(conn, "CREATE SCHEMA ops")
    from orpheus_engine.defs.airtable_sync import ensure_sync_state_schema

    ensure_sync_state_schema(conn)
    refused("exactly one native schema")

    # A view outside the old schema depends on it.
    _exec(conn, """
        CREATE SCHEMA base_airtable_campfire;
        CREATE TABLE base_airtable_campfire._dlt_loads (load_id text);
        CREATE TABLE base_airtable_campfire.event (id text);
        CREATE VIEW public.reads_campfire AS SELECT id FROM base_airtable_campfire.event;
    """)
    rec = {"id": "rec1", "fields": {"fldTitle": "Jam"}}
    assert run_sync_cycle(_client([rec]), conn, mode="incremental").status == "ok"
    refused("depends on it")
    _exec(conn, "DROP VIEW public.reads_campfire")

    # The pinned name holds no dlt or Fivetran tables: never dropped.
    _exec(conn, "DROP TABLE base_airtable_campfire._dlt_loads")
    refused("holds no dlt or Fivetran tables")
    _exec(conn, "CREATE TABLE base_airtable_campfire._dlt_loads (load_id text)")

    # The native schema lacks a table the sync lists.
    _exec(conn, "DROP TABLE base_airtable_campfire_ydryyq.event")
    refused("lacks tables")


def test_resolve_base_schema_names_with_pins_and_unavailable_names():
    from orpheus_engine.defs.airtable_sync import resolve_base_schema_names

    bases = [
        ("appPinnedFree0001", "Some New Title"),
        ("appPinnedHeld0002", "Unified YSWS Projects DB"),
        ("appPinnedDupe0003", "Sleepover - Athena"),
        ("appOtherBase00004", "Unified YSWS Projects DB"),
        ("appOtherBase00005", "Campfire"),
    ]
    pinned = {
        "appPinnedFree0001": "base_airtable_campfire",
        "appPinnedHeld0002": "base_airtable_unified_ysws_projects_db",
        "appPinnedDupe0003": "base_airtable_sleepover",
    }
    resolved = resolve_base_schema_names(
        bases,
        persisted={"appPinnedDupe0003": "base_airtable_sleepover_athena", "appOtherBase00005": "base_airtable_campfire"},
        pinned=pinned,
        unavailable={"base_airtable_unified_ysws_projects_db", "base_airtable_sleepover"},
    )
    # A free pinned name is used whatever the base is called now.
    assert resolved["appPinnedFree0001"] == "base_airtable_campfire"
    # A pinned name still held by an old loader: a schema of its own, suffixed.
    assert resolved["appPinnedHeld0002"] == "base_airtable_unified_ysws_projects_db_" + "pheld0002"[-6:]
    # ... or the schema it already had.
    assert resolved["appPinnedDupe0003"] == "base_airtable_sleepover_athena"
    # No other base gets a pinned or held name, even one it had persisted.
    assert resolved["appOtherBase00004"].startswith("base_airtable_unified_ysws_projects_db_")
    assert resolved["appOtherBase00005"].startswith("base_airtable_campfire_")
    assert len(set(resolved.values())) == len(resolved)


@pytest.mark.real_always_hot
def test_always_hot_bases_are_hot_without_any_configuration(ephemeral_pg, monkeypatch):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import (
        ALWAYS_HOT_BASE_IDS,
        ensure_sync_state_schema,
        resolve_hot_base_ids,
        sync_hot_tier_from_env,
    )

    monkeypatch.delenv("AIRTABLE_SYNC_HOT_BASE_IDS", raising=False)
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_always_hot"))
    ensure_sync_state_schema(conn)
    _exec(conn, f"""
        INSERT INTO ops.airtable_sync_state (base_id, table_id, tier) VALUES
          ('{ALWAYS_HOT_BASE_IDS[0]}', 'tbl1', 'warm'),
          ('appOperatorHot001', 'tbl1', 'hot'),
          ('appPlainWarm00001', 'tbl1', 'warm');
    """)
    assert sync_hot_tier_from_env(conn) == 0  # nothing demoted without an env list
    tiers = dict(_q(conn, "SELECT base_id, tier FROM ops.airtable_sync_state"))
    assert tiers == {ALWAYS_HOT_BASE_IDS[0]: "hot", "appOperatorHot001": "hot", "appPlainWarm00001": "warm"}
    hot = resolve_hot_base_ids(conn)
    assert set(ALWAYS_HOT_BASE_IDS) <= set(hot) and "appOperatorHot001" in hot

    # An explicit env list adds to the always-hot bases and demotes the rest.
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "appPlainWarm00001")
    sync_hot_tier_from_env(conn)
    tiers = dict(_q(conn, "SELECT base_id, tier FROM ops.airtable_sync_state"))
    assert tiers == {ALWAYS_HOT_BASE_IDS[0]: "hot", "appOperatorHot001": "warm", "appPlainWarm00001": "hot"}
    assert set(resolve_hot_base_ids(conn)) == set(ALWAYS_HOT_BASE_IDS) | {"appPlainWarm00001"}


def test_cutover_refuses_a_stale_or_incomplete_backup(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_cutover_stale"))
    _exec(conn, """
        CREATE SCHEMA base_airtable_campfire;
        CREATE TABLE base_airtable_campfire._dlt_loads (load_id text);
        CREATE TABLE base_airtable_campfire.event (id text);
    """)
    assert run_sync_cycle(_client([{"id": "rec1", "fields": {"fldTitle": "Jam"}}]), conn, mode="incremental").status == "ok"
    selected = cutover.pins(["base_airtable_campfire"])

    def manifest(tables):
        return {"dump": "x.pgdump", "verified_restore": {"ok": True}, "schemas": {"base_airtable_campfire": tables}}

    with pytest.raises(ValueError, match="verify-backup"):
        cutover.render_cutover_sql(selected, {**manifest({}), "verified_restore": None})

    for tables, match in (
        ({"_dlt_loads": 0}, "not in the backup: event"),  # a table the dump lacks
        ({"_dlt_loads": 0, "event": 0, "gone": 3}, "from the backup is gone"),
    ):
        with pytest.raises(psycopg2.Error, match=match):
            _exec(conn, cutover.render_cutover_sql(selected, manifest(tables)))
        conn.rollback()

    # Rows written after the dump: refuse, take a new backup.
    _exec(conn, "INSERT INTO base_airtable_campfire.event VALUES ('recLate')")
    with pytest.raises(psycopg2.Error, match="take a new backup"):
        _exec(conn, cutover.render_cutover_sql(selected, manifest({"_dlt_loads": 0, "event": 0})))
    conn.rollback()
    assert _q(conn, "SELECT to_regclass('base_airtable_campfire.event') IS NOT NULL")[0][0]

    # Matching counts: the swap goes through.
    _exec(conn, cutover.render_cutover_sql(selected, manifest({"_dlt_loads": 0, "event": 1})))
    assert _q(conn, "SELECT count(*) FROM base_airtable_campfire.event")[0][0] == 1
    assert _q(conn, "SELECT to_regclass('base_airtable_campfire._dlt_loads') IS NULL")[0][0]


def test_one_element_lists_fill_scalar_columns():
    """A formula typed as a number can return [x] (Unified YSWS "Hours Spent"):
    keep x, as the old per-base loads did, instead of NULL."""
    from orpheus_engine.defs.airtable_sync.engine import coerce_pg_value

    assert coerce_pg_value([12.5], "DOUBLE PRECISION") == 12.5
    assert coerce_pg_value([3], "BIGINT") == 3
    assert coerce_pg_value([True], "BOOLEAN") is True
    assert coerce_pg_value(["2026-01-02"], "DATE") == "2026-01-02"
    assert coerce_pg_value([None], "DOUBLE PRECISION") is None
    # Longer lists are not guessed at; text and jsonb keep the whole list.
    assert coerce_pg_value([1, 2], "DOUBLE PRECISION") is None
    assert coerce_pg_value(["Arcade"], "TEXT") == '["Arcade"]'
    assert coerce_pg_value(["Arcade"], "JSONB") == '["Arcade"]'


def test_a_new_pin_renames_the_base_schema_in_place(ephemeral_pg, tmp_path):  # noqa: F811
    """dashbored pins a program's base to base_airtable_<program>; the sync renames the
    schema it already writes for that base, keeps its rows and cursors, and leaves no copy."""
    import json

    from orpheus_engine import warehouse_catalog as wc
    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    base, table = "appSynthAdopt0001", "tblSynthAdopt0001"
    t = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)

    def client(records):
        return FakeDualWriteClient(
            bases=[{"id": base, "name": "Some Airtable Title"}],
            tables_by_base={base: [{"id": table, "name": "Projects",
                                    "fields": [{"id": "fldName", "name": "Name", "type": "singleLineText"}]}]},
            pages_by_table={(base, table): [({"records": records}, t)]},
        )

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_adopt_pin"))
    first = run_sync_cycle(client([{"id": "rec1", "fields": {"fldName": "one"}}]), conn, mode="incremental")
    assert first.status == "ok"
    assert _q(conn, "SELECT count(*) FROM base_airtable_some_airtable_title.projects")[0][0] == 1

    doc = json.loads(wc.CATALOG_PATH.read_text())
    family = next(f for f in doc["dynamic_schemas"]["families"] if f["prefix"] == "base_airtable_")
    family["pinned_schemas"].append({"source_id": base, "schema": "base_airtable_new_program", "comment": "test"})
    catalog = tmp_path / "warehouse_catalog.json"
    catalog.write_text(json.dumps(doc))

    c2 = client([{"id": "rec2", "fields": {"fldName": "two"}}])
    second = run_sync_cycle(c2, conn, mode="incremental", catalog_path=catalog)
    assert second.status == "ok"
    assert c2.list_calls[0]["filter_by_formula"]  # incremental: the cursor survived the rename
    assert _q(conn, "SELECT count(*) FROM base_airtable_new_program.projects")[0][0] == 2
    assert _q(conn, "SELECT to_regnamespace('base_airtable_some_airtable_title') IS NULL")[0][0]
    assert _q(conn, "SELECT DISTINCT target_schema FROM ops.airtable_sync_state WHERE base_id = %s", (base,)) == [
        ("base_airtable_new_program",)
    ]
