"""Edit-to-appearance lag: the time from a source edit until the warehouse holds it.

Freshness reports when a sync last checked a database. These tests pin the
measurement that is independent of it: each edit is followed from the source
until its warehouse copy holds the same edit time, bounded by the polls on
either side.
"""

from __future__ import annotations

import io
import json
import time
from datetime import datetime, timedelta, timezone

import polars as pl
import psycopg2
import pytest

from orpheus_engine.defs.freshness.edit_lag import (
    EDIT_COL,
    KEY_COL,
    KEY_SEPARATOR,
    EditLagTracker,
    LagTableSpec,
    current_lag_seconds,
    pending_edits,
    read_source_edits,
    read_warehouse_versions,
    warehouse_key_types,
)
from orpheus_engine_tests import local_postgres
from scripts import measure_edit_lag

T0 = datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc)


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


def frame(*rows: tuple[str, float]) -> pl.DataFrame:
    return pl.DataFrame(
        {KEY_COL: [k for k, _ in rows], EDIT_COL: [at(s) for _, s in rows]},
        schema={KEY_COL: pl.Utf8, EDIT_COL: pl.Datetime("us", "UTC")},
    )


# --- table specs -------------------------------------------------------------


def test_parse_full_spec():
    spec = LagTableSpec.parse("public.posts=base_orchard_example.posts:id:updated_at")
    assert (spec.source_schema, spec.source_table) == ("public", "posts")
    assert (spec.warehouse_schema, spec.warehouse_table) == ("base_orchard_example", "posts")
    assert spec.key_columns == ("id",)
    assert spec.edit_column == "updated_at"
    assert spec.label == "base_orchard_example.posts"


def test_parse_defaults_and_composite_keys():
    spec = LagTableSpec.parse("base_orchard_example.daily:user_id, day:updatedAt")
    assert (spec.source_schema, spec.source_table) == ("public", "daily")
    assert spec.key_columns == ("user_id", "day")
    assert spec.edit_column == "updatedAt"
    own = spec.warehouse_only()
    assert (own.source_schema, own.source_table) == ("base_orchard_example", "daily")


@pytest.mark.parametrize(
    "text",
    [
        "posts=posts:id:updated_at",  # warehouse table not schema-qualified
        "public.posts=base_orchard_example.posts:id",  # no edit column
        "public.posts=base_orchard_example.posts::updated_at",  # no key
        'public.posts=base_orchard_example.po"sts:id:updated_at',  # not a plain name
        "a.b.c=base_orchard_example.posts:id:updated_at",
    ],
)
def test_parse_rejects_bad_specs(text):
    with pytest.raises(ValueError):
        LagTableSpec.parse(text)


# --- one snapshot ------------------------------------------------------------


def test_pending_edits_are_missing_or_older_in_the_warehouse():
    source = frame(("1", 10), ("2", 20), ("3", 30))
    warehouse = frame(("1", 10), ("2", 5))  # 2 holds an older edit, 3 has no row
    pending = pending_edits(source, warehouse)
    assert sorted(pending.get_column(KEY_COL).to_list()) == ["2", "3"]
    assert current_lag_seconds(source, warehouse, at(100)) == 80.0


def test_current_lag_is_zero_when_the_warehouse_holds_every_edit():
    source = frame(("1", 10))
    assert current_lag_seconds(source, frame(("1", 10)), at(500)) == 0.0
    # A newer warehouse edit time also counts: the source moved on after the read.
    assert current_lag_seconds(source, frame(("1", 11)), at(500)) == 0.0


# --- following edits across polls -------------------------------------------


def test_edit_followed_until_it_appears():
    tracker = EditLagTracker(at(0))
    # Poll at 60 s: edit made at 30 s is not in the warehouse yet.
    tracker.observe(at(60), frame(("1", 30)), frame())
    # Poll at 120 s: still missing. Poll at 180 s: there.
    tracker.observe(at(120), frame(("1", 30)), frame())
    tracker.observe(at(180), frame(("1", 30)), frame(("1", 30)))
    row = tracker.lags().row(0, named=True)
    assert row["lag_low_s"] == 90.0  # it was still missing at 120 s
    assert row["lag_high_s"] == 150.0  # it was there at 180 s
    s = tracker.summary()
    assert (s["edits"], s["appeared"], s["still_missing"]) == (1, 1, 0)
    assert s["lag_max_s"] == 150.0
    assert s["lag_max_low_s"] == 90.0
    assert s["polls"] == 3


def test_edit_already_there_is_bounded_by_the_previous_poll():
    tracker = EditLagTracker(at(0))
    tracker.observe(at(60), frame(), frame())
    tracker.observe(at(120), frame(("1", 70)), frame(("1", 70)))
    row = tracker.lags().row(0, named=True)
    assert row["lag_low_s"] == 0.0  # it may have appeared right after its edit
    assert row["lag_high_s"] == 50.0
    # A first poll bounds it by the start instead.
    first = EditLagTracker(at(0))
    first.observe(at(60), frame(("1", 20)), frame(("1", 20)))
    assert first.lags().row(0, named=True)["lag_high_s"] == 40.0


def test_edits_before_the_start_are_not_followed():
    tracker = EditLagTracker(at(100))
    tracker.observe(at(160), frame(("1", 50), ("2", 130)), frame())
    assert tracker.edits.get_column(KEY_COL).to_list() == ["2"]


def test_superseded_edit_appears_with_the_newer_one():
    tracker = EditLagTracker(at(0))
    tracker.observe(at(60), frame(("1", 30)), frame())
    # The row is edited again at 90 s; the source now shows only that edit.
    tracker.observe(at(120), frame(("1", 90)), frame())
    assert set(tracker.keys_to_check(frame())) == {"1"}  # the old edit still waits
    tracker.observe(at(180), frame(("1", 90)), frame(("1", 90)))
    lags = tracker.lags().sort(EDIT_COL)
    assert lags.get_column("lag_high_s").to_list() == [150.0, 90.0]


def test_summary_reports_missing_edits_by_age():
    tracker = EditLagTracker(at(0))
    tracker.observe(at(60), frame(("1", 10), ("2", 40)), frame(("2", 40)))
    s = tracker.summary(at(600))
    assert (s["appeared"], s["still_missing"]) == (1, 1)
    assert s["oldest_missing_age_s"] == 590.0
    # Only edits made before 30 s: the missing one.
    early = tracker.summary(at(600), edited_before=at(30))
    assert (early["edits"], early["appeared"], early["lag_p50_s"]) == (1, 0, None)


def test_summary_percentiles():
    tracker = EditLagTracker(at(0))
    edits = [(str(i), float(i)) for i in range(1, 11)]
    tracker.observe(at(100), frame(*edits), frame(*edits))
    s = tracker.summary()
    assert s["lag_max_s"] == 99.0
    assert s["lag_p50_s"] in (94.0, 95.0)
    assert s["lag_p90_s"] in (98.0, 99.0)


def test_warehouse_only_mode_counts_each_edit_when_it_first_appears():
    """With the copy as its own source, an edit is seen when it appears."""
    tracker = EditLagTracker(at(0))
    copy = frame()
    tracker.observe(at(60), copy, copy)
    copy = frame(("1", 10), ("2", 50))  # a sync between 60 s and 120 s brought both
    tracker.observe(at(120), copy, copy)
    lags = tracker.lags().sort(EDIT_COL)
    assert lags.get_column("lag_low_s").to_list() == [50.0, 10.0]
    assert lags.get_column("lag_high_s").to_list() == [110.0, 70.0]


# --- against PostgreSQL ------------------------------------------------------

@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("PostgreSQL binaries not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("edit_lag_pg"))
    admin = psycopg2.connect(**server.kwargs())
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute("CREATE DATABASE source_app")
        cur.execute("CREATE DATABASE warehouse")
    admin.close()
    yield server
    server.stop()


def _exec(server, dbname: str, statement: str, params=None) -> None:
    conn = psycopg2.connect(**server.kwargs(dbname))
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SET TimeZone = 'UTC'")
        cur.execute(statement, params)
    conn.close()


@pytest.fixture()
def tables(pg):
    # Rails-style naive UTC timestamps in the source, a composite key, and a
    # mixed-case edit column as Prisma apps use.
    for db in ("source_app", "warehouse"):
        schema = "public" if db == "source_app" else "base_orchard_example"
        _exec(pg, db, f"CREATE SCHEMA IF NOT EXISTS {schema}")
        _exec(pg, db, f"DROP TABLE IF EXISTS {schema}.posts, {schema}.daily")
        _exec(pg, db, f"CREATE TABLE {schema}.posts (id bigint PRIMARY KEY, body text, updated_at timestamp NOT NULL)")
        _exec(
            pg,
            db,
            f'CREATE TABLE {schema}.daily (user_id integer, day date, "updatedAt" timestamp(3) NOT NULL, '
            "PRIMARY KEY (user_id, day))",
        )
    return pg


def _sync(server) -> None:
    """Copy the source tables into the warehouse, as one sync pass would."""
    src = psycopg2.connect(**server.kwargs("source_app"))
    wh = psycopg2.connect(**server.kwargs("warehouse"))
    with src.cursor() as s, wh.cursor() as w:
        s.execute("SELECT id, body, updated_at FROM posts")
        w.execute("TRUNCATE base_orchard_example.posts")
        for row in s.fetchall():
            w.execute("INSERT INTO base_orchard_example.posts VALUES (%s, %s, %s)", row)
        s.execute('SELECT user_id, day, "updatedAt" FROM daily')
        w.execute("TRUNCATE base_orchard_example.daily")
        for row in s.fetchall():
            w.execute("INSERT INTO base_orchard_example.daily VALUES (%s, %s, %s)", row)
    wh.commit()
    src.close()
    wh.close()


POSTS = LagTableSpec.parse("public.posts=base_orchard_example.posts:id:updated_at")
DAILY = LagTableSpec.parse("public.daily=base_orchard_example.daily:user_id,day:updatedAt")


def test_reads_source_edits_and_warehouse_versions(tables):
    now = "now() AT TIME ZONE 'UTC'"
    _exec(tables, "source_app", f"INSERT INTO posts VALUES (1, 'a', {now} - interval '1 hour'), (2, 'b', {now})")
    _exec(tables, "source_app", f"INSERT INTO daily VALUES (7, '2026-01-05', {now})")
    _sync(tables)
    _exec(tables, "source_app", f"UPDATE posts SET body = 'b2', updated_at = {now} + interval '1 second' WHERE id = 2")

    src = measure_edit_lag.connect(tables.dsn("source_app"))
    wh = measure_edit_lag.connect(tables.dsn("warehouse"))
    since = datetime.now(timezone.utc) - timedelta(minutes=5)
    source = read_source_edits(src, POSTS, since)
    assert source.get_column(KEY_COL).to_list() == ["2"]  # the hour-old edit is before `since`
    assert warehouse_key_types(wh, POSTS) == ["bigint"]
    warehouse = read_warehouse_versions(wh, POSTS, ["2"])
    assert pending_edits(source, warehouse).height == 1  # the new edit has not synced

    daily_src = read_source_edits(src, DAILY, since)
    assert daily_src.get_column(KEY_COL).to_list() == [f"7{KEY_SEPARATOR}2026-01-05"]
    assert warehouse_key_types(wh, DAILY) == ["integer", "date"]
    daily_wh = read_warehouse_versions(wh, DAILY, daily_src.get_column(KEY_COL).to_list())
    assert pending_edits(daily_src, daily_wh).is_empty()
    # The naive timestamps are read as UTC on both sides.
    assert daily_src.get_column(EDIT_COL).to_list() == daily_wh.get_column(EDIT_COL).to_list()

    with pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
        with wh.cursor() as cur:
            cur.execute("DELETE FROM base_orchard_example.posts")
    src.close()
    wh.close()


def test_warehouse_key_types_requires_the_columns(tables):
    wh = measure_edit_lag.connect(tables.dsn("warehouse"))
    bad = LagTableSpec.parse("public.posts=base_orchard_example.posts:id:modified_at")
    with pytest.raises(ValueError, match="modified_at"):
        warehouse_key_types(wh, bad)
    wh.close()


def _scripted_sleep(*steps):
    """A sleep that runs one step per call (after sleeping), then just sleeps."""
    pending = list(steps)

    def sleep(seconds: float) -> None:
        time.sleep(seconds)
        if pending:
            pending.pop(0)()

    return sleep


def test_run_measures_an_edit_that_syncs_between_polls(tables):
    _sync(tables)
    edit = "INSERT INTO posts VALUES (10, 'x', now() AT TIME ZONE 'UTC')"
    out = io.StringIO()
    # Poll 1 sees nothing, then the edit; poll 2 sees it missing, then a sync;
    # poll 3 finds it in the warehouse.
    result = measure_edit_lag.run(
        tables.dsn("source_app"),
        tables.dsn("warehouse"),
        [POSTS, DAILY],
        interval_s=0.5,
        duration_s=2.5,
        max_rows=1000,
        out=out,
        sleep=_scripted_sleep(lambda: _exec(tables, "source_app", edit), lambda: _sync(tables)),
    )
    posts = result["tables"][POSTS.label]
    assert result["mode"] == "source"
    assert (posts["edits"], posts["appeared"], posts["still_missing"]) == (1, 1, 0)
    # It was missing at the second poll, so its lower bound is that poll.
    assert 0 <= posts["lag_max_low_s"] < posts["lag_max_s"] < 30, out.getvalue()
    assert result["tables"][DAILY.label]["edits"] == 0
    assert "missing 1" in out.getvalue()  # a poll saw it missing
    assert "db checked" not in out.getvalue()  # no Orchard sync state in this warehouse
    json.dumps(result, default=str)


def test_run_reports_an_edit_still_missing_at_the_end(tables):
    _sync(tables)
    edit = "INSERT INTO posts VALUES (11, 'x', now() AT TIME ZONE 'UTC')"
    result = measure_edit_lag.run(
        tables.dsn("source_app"),
        tables.dsn("warehouse"),
        [POSTS],
        interval_s=0.5,
        duration_s=0.8,
        max_rows=1000,
        out=io.StringIO(),
        sleep=_scripted_sleep(lambda: _exec(tables, "source_app", edit)),
    )
    posts = result["tables"][POSTS.label]
    assert (posts["edits"], posts["appeared"], posts["still_missing"]) == (1, 0, 1)
    assert posts["oldest_missing_age_s"] >= 0


def test_run_warehouse_only(tables):
    _sync(tables)
    row = "INSERT INTO base_orchard_example.posts VALUES (20, 'y', now() AT TIME ZONE 'UTC')"
    result = measure_edit_lag.run(
        None,
        tables.dsn("warehouse"),
        [POSTS],
        interval_s=0.5,
        duration_s=0.8,
        max_rows=1000,
        out=io.StringIO(),
        sleep=_scripted_sleep(lambda: _exec(tables, "warehouse", row)),
    )
    assert result["mode"] == "warehouse_only"
    posts = result["tables"][POSTS.label]
    assert (posts["edits"], posts["appeared"], posts["still_missing"]) == (1, 1, 0)
    assert 0 <= posts["lag_max_low_s"] <= posts["lag_max_s"] < 30


def test_orchard_checked_reads_the_sync_state_tables(pg):
    # The Orchard sync's own DDL, so a renamed column breaks this test.
    from orpheus_engine.defs.orchard_sync.approvals import ensure_approvals_schema
    from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema

    _exec(pg, "postgres", "DROP DATABASE IF EXISTS orchard_ops")
    _exec(pg, "postgres", "CREATE DATABASE orchard_ops")
    conn = psycopg2.connect(**pg.kwargs("orchard_ops"))
    try:
        assert measure_edit_lag.orchard_checked(conn, POSTS) is None  # no sync state yet
        conn.commit()
        ensure_orchard_sync_schema(conn)
        ensure_approvals_schema(conn)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO ops.orchard_sync_state (database_id, target_schema, project_id, last_synced_at) "
                "VALUES ('db1', 'base_orchard_example', 'p1', %s)",
                (at(0),),
            )
            cur.execute(
                "INSERT INTO ops.orchard_table_sync_state (database_id, source_schema, table_name, strategy, "
                "last_synced_at) VALUES ('db1', 'public', 'posts', 'full_refresh', %s)",
                (at(-600),),
            )
            cur.execute(
                "INSERT INTO ops.orchard_sync_table_status (database_id, target_schema, source_schema, table_name, "
                "warehouse_table_name, sync_status) "
                "VALUES ('db1', 'base_orchard_example', 'public', 'posts', 'posts', 'syncing')"
            )
        conn.commit()
        assert measure_edit_lag.orchard_checked(conn, POSTS) == {
            "database_checked_at": at(0),
            "table_copied_at": at(-600),
            "strategy": "full_refresh",
        }
        assert measure_edit_lag.orchard_checked(conn, DAILY) is None  # not a synced table
        not_orchard = LagTableSpec.parse("public.posts=base_example.posts:id:updated_at")
        assert measure_edit_lag.orchard_checked(conn, not_orchard) is None
    finally:
        conn.close()


def test_main_requires_the_url_variables(tmp_path, capsys):
    env = tmp_path / "env"
    env.write_text("WAREHOUSE_COOLIFY_URL=\n")
    with pytest.raises(SystemExit):
        measure_edit_lag.main(["--env-file", str(env), "--table", "base_orchard_example.posts:id:updated_at"])
    assert "WAREHOUSE_COOLIFY_URL is not set" in capsys.readouterr().err
