"""Orchard sync: chunked copies of large tables and per-table reconcile clocks.

A whole-table COPY of a table with tens of millions of rows cannot finish inside
the 5-minute source and warehouse statement timeouts, and a run is killed after
30 minutes. These tests pin the fix: large tables with a single integer primary
key are copied in key ranges that resume across runs, and one failing table no
longer sends every other table of its database through a full copy each run.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import itertools

import psycopg2
import pytest

from orpheus_engine_tests import local_postgres

from orpheus_engine.defs.orchard_sync import engine as eng
from orpheus_engine.defs.orchard_sync.approvals import (
    STATUS_ERROR,
    STATUS_SYNCING,
    apply_approval_spec,
    load_table_statuses,
)
from orpheus_engine.defs.orchard_sync.catalog import (
    CatalogDatabaseInfo,
    apply_database_catalog_snapshot,
)
from orpheus_engine.defs.orchard_sync.config import (
    OrchardSyncTarget,
    SyncSettings,
    generate_encryption_key,
)
from orpheus_engine.defs.orchard_sync.engine import (
    chunk_pk_column,
    is_table_reconcile_due,
    plan_chunked_copy,
    sync_target,
)
from orpheus_engine.defs.orchard_sync.introspect import (
    ColumnSpec,
    RedactRule,
    TableMetadata,
    TableStats,
    compute_schema_hash,
    compute_table_schema_fingerprint,
    introspect_database_columns,
)
from orpheus_engine.defs.orchard_sync.state import (
    CHUNK_PROGRESS_TABLE,
    ChunkedCopyProgress,
    TableSyncState,
    ensure_orchard_sync_schema,
    load_db_state,
    load_table_states,
    upsert_sync_target,
)

CHUNK = 7
T0 = datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc)
_db_counter = itertools.count()


# --- Unit tests -----------------------------------------------------------------


def _meta(cols: tuple[ColumnSpec, ...], pk: tuple[str, ...]) -> TableMetadata:
    return TableMetadata(
        "public",
        "events",
        cols,
        {},
        pk,
        frozenset(pk),
        compute_schema_hash(cols, pk),
    )


def _settings(**overrides) -> SyncSettings:
    return SyncSettings(
        warehouse_url="postgresql://unused@127.0.0.1/unused",
        encryption_key=generate_encryption_key(),
        **overrides,
    )


def test_chunk_pk_column_needs_a_single_unredacted_integer_key():
    bigint_id = ColumnSpec("id", "bigint", "bigint", False, False, 1)
    name = ColumnSpec("name", "text", "text", False, True, 2)
    assert chunk_pk_column(_meta((bigint_id, name), ("id",))) == "id"
    assert chunk_pk_column(_meta((ColumnSpec("id", "integer", "integer", False, False, 1),), ("id",))) == "id"

    # No key, a composite key, a text or uuid key, or a redacted key: never chunked.
    assert chunk_pk_column(_meta((bigint_id, name), ())) is None
    other_id = ColumnSpec("other_id", "bigint", "bigint", False, False, 3)
    assert chunk_pk_column(_meta((bigint_id, other_id), ("id", "other_id"))) is None
    assert chunk_pk_column(_meta((ColumnSpec("id", "text", "text", False, False, 1),), ("id",))) is None
    assert chunk_pk_column(_meta((ColumnSpec("id", "uuid", "uuid", False, False, 1),), ("id",))) is None
    redacted = ColumnSpec("id", "bigint", "bigint", False, False, 1, (RedactRule("\\d", "x"),))
    assert chunk_pk_column(_meta((redacted,), ("id",))) is None


def test_plan_chunked_copy_uses_the_row_threshold_unless_a_copy_is_in_progress():
    settings = _settings(copy_chunk_rows=1_000)
    meta = _meta((ColumnSpec("id", "bigint", "bigint", False, False, 1),), ("id",))
    small = TableStats("public", "events", 10, 0, 0, 999)
    large = TableStats("public", "events", 10, 0, 0, 1_000)

    assert plan_chunked_copy(meta, small, settings, database_id="db", progress=None, deadline=None) is None
    plan = plan_chunked_copy(meta, large, settings, database_id="db", progress=None, deadline=5.0)
    assert plan is not None
    assert (plan.pk_column, plan.chunk_rows, plan.deadline) == ("id", 1_000, 5.0)

    # A copy that started while the table was large finishes chunked even if
    # the row estimate has since dropped.
    progress = ChunkedCopyProgress("db", "public", "events", "reconcile", meta.schema_hash, None, 10, 10, 0, None)
    resumed = plan_chunked_copy(meta, small, settings, database_id="db", progress=progress, deadline=None)
    assert resumed is not None and resumed.progress == progress


def test_settings_defaults_and_validation():
    settings = _settings()
    assert settings.copy_chunk_rows == 250_000
    assert settings.chunked_copy_budget_s == 900
    with pytest.raises(ValueError, match="copy_chunk_rows"):
        _settings(copy_chunk_rows=0)
    with pytest.raises(ValueError, match="chunked_copy_budget_s"):
        _settings(chunked_copy_budget_s=0)


def test_settings_from_env_reads_chunk_settings(monkeypatch):
    monkeypatch.setenv("ORCHARD_SYNC_COPY_CHUNK_ROWS", "1234")
    monkeypatch.setenv("ORCHARD_SYNC_CHUNKED_COPY_BUDGET_S", "321")
    settings = SyncSettings.from_env(
        warehouse_url="postgresql://unused@127.0.0.1/unused",
        encryption_key=generate_encryption_key(),
    )
    assert (settings.copy_chunk_rows, settings.chunked_copy_budget_s) == (1234, 321)


def test_is_table_reconcile_due_uses_the_tables_own_clock():
    settings = _settings(reconcile_interval_s=86_400)

    def state(last_reconciled_at):
        return TableSyncState(
            "db", "public", "events", "full_copy", ("id",), None, None, 0, 0, 0, 0, "h", {}, None,
            T0, last_reconciled_at, 0,
        )

    assert is_table_reconcile_due(None, T0, settings) is True
    assert is_table_reconcile_due(state(None), T0, settings) is True
    assert is_table_reconcile_due(state(T0 - timedelta(hours=23)), T0, settings) is False
    assert is_table_reconcile_due(state(T0 - timedelta(hours=24)), T0, settings) is True


# --- Real Postgres --------------------------------------------------------------


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    pw = "test_orchard_chunked_pw"
    with local_postgres.start_with_password(tmp_path_factory.mktemp("orchard_chunked_pg"), pw) as server:
        yield {"port": server.port, "password": pw, "admin_dsn": server.dsn(password=pw)}


class _Env:
    """One source database, one warehouse database and an enrolled target."""

    def __init__(self, pg, **settings_overrides):
        n = next(_db_counter)
        self.src_db = f"chunk_src_{n}"
        self.wh_db = f"chunk_wh_{n}"
        admin = psycopg2.connect(pg["admin_dsn"])
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute(f"CREATE DATABASE {self.src_db}")
            cur.execute(f"CREATE DATABASE {self.wh_db}")
        admin.close()
        pw, port = pg["password"], pg["port"]
        self.src = psycopg2.connect(f"postgresql://postgres:{pw}@127.0.0.1:{port}/{self.src_db}")
        self.wh = psycopg2.connect(f"postgresql://postgres:{pw}@127.0.0.1:{port}/{self.wh_db}")
        self.settings = SyncSettings(
            warehouse_url=f"postgresql://postgres:{pw}@127.0.0.1:{port}/{self.wh_db}",
            encryption_key=generate_encryption_key(),
            source_sslmode="disable",
            copy_chunk_rows=CHUNK,
            **settings_overrides,
        )
        self.target = OrchardSyncTarget(
            database_id=f"db-chunk-{n}",
            project_id=f"proj-chunk-{n}",
            project_slug=f"chunk{n}",
            db_name=self.src_db,
            target_schema=f"base_orchard_chunk{n}",
            internal_host="127.0.0.1",
            port=port,
            reader_user="postgres",
            password=pw,
        )
        ensure_orchard_sync_schema(self.wh)
        upsert_sync_target(self.wh, self.target, self.settings.encryption_key)

    def close(self):
        self.src.close()
        self.wh.close()

    def src_exec(self, statement, params=None):
        with self.src.cursor() as cur:
            cur.execute(statement, params)
        self.src.commit()
        # Publish pg_stat_user_tables counters now, as a busy server would.
        with self.src.cursor() as cur:
            cur.execute("SELECT pg_stat_force_next_flush()")
        self.src.commit()

    def wh_rows(self, statement, params=None):
        with self.wh.cursor() as cur:
            cur.execute(statement, params)
            rows = cur.fetchall()
        self.wh.commit()
        return rows

    def src_rows(self, statement, params=None):
        with self.src.cursor() as cur:
            cur.execute(statement, params)
            rows = cur.fetchall()
        self.src.commit()
        return rows

    def approve_all(self):
        cols = introspect_database_columns(self.src)
        self.src.commit()
        apply_database_catalog_snapshot(
            self.wh,
            CatalogDatabaseInfo(
                database_id=self.target.database_id,
                project_id=self.target.project_id,
                project_slug=self.target.project_slug,
                db_name=self.target.db_name,
                target_schema=self.target.target_schema,
            ),
            cols,
        )
        by_table: dict[str, list] = {}
        for c in cols:
            by_table.setdefault(f"{c.source_schema}.{c.table_name}", []).append(c)
        apply_approval_spec(
            self.wh,
            {
                "schema_version": 1,
                "database_id": self.target.database_id,
                "target_schema": self.target.target_schema,
                "ops_run_ref": "runs/chunked-copy-test",
                "approved_by": "test-reviewer",
                "db_action": "include",
                "db_rationale": "Approve all",
                "tables": {
                    key: {
                        "table_action": "include",
                        "table_schema_fingerprint": compute_table_schema_fingerprint(t_cols),
                        "rationale": "Approve",
                        "columns": {c.column_name: {"action": "include"} for c in t_cols},
                    }
                    for key, t_cols in by_table.items()
                },
            },
        )

    def sync(self, now, **kwargs):
        return sync_target(self.target, self.settings, now=now, **kwargs)

    def progress_rows(self):
        return self.wh_rows(
            f"SELECT table_name, mode, last_pk, rows_copied, stage_table FROM {CHUNK_PROGRESS_TABLE} "
            "WHERE database_id = %s ORDER BY table_name",
            (self.target.database_id,),
        )

    def stage_tables(self):
        return [
            r[0]
            for r in self.wh_rows(
                "SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'ops' AND c.relkind = 'r' AND left(relname, 16) = '__orchard_stage_' "
                "ORDER BY relname"
            )
        ]


@pytest.fixture
def env_factory(pg):
    envs: list[_Env] = []

    def make(**overrides) -> _Env:
        env = _Env(pg, **overrides)
        envs.append(env)
        return env

    yield make
    for env in envs:
        env.close()


def _result(report, table_name):
    matches = [r for r in report.table_results if r.table_name == table_name]
    assert len(matches) == 1, report
    return matches[0]


def _stop_after_chunks(monkeypatch, n):
    """Make every chunked copy use up the run's budget after ``n`` ranges."""
    monkeypatch.setattr(eng, "_budget_spent", lambda plan, chunks_done: chunks_done >= n)


def _count_copy_queries(monkeypatch):
    """Record the source SELECT behind every COPY the engine runs."""
    seen: list[str] = []
    real = eng._spool_source_copy

    def spy(src_conn, select_query, buf, **kwargs):
        seen.append(select_query.as_string(src_conn))
        return real(src_conn, select_query, buf, **kwargs)

    monkeypatch.setattr(eng, "_spool_source_copy", spy)
    return seen


def test_chunked_rebuild_replaces_a_keyless_sling_table_and_keeps_grants(env_factory, monkeypatch):
    """The Flavortown case: a big Sling copy without a primary key is rebuilt range by range."""
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.visits (id BIGSERIAL PRIMARY KEY, started_at TIMESTAMPTZ NOT NULL, label TEXT);
        INSERT INTO public.visits (started_at, label)
        SELECT TIMESTAMPTZ '2026-12-01' + g * INTERVAL '1 minute', 'v' || g FROM generate_series(1, 50) g;
        """
    )
    schema = env.target.target_schema
    # What Sling left behind: same name, no primary key, and a reader's grant.
    with env.wh.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"CREATE TABLE {schema}.visits (id BIGINT, started_at TIMESTAMPTZ, label TEXT)")
        cur.execute(f"INSERT INTO {schema}.visits SELECT g, NOW(), 'old' FROM generate_series(1, 3) g")
        cur.execute("CREATE ROLE chunk_dashboard_reader")
        cur.execute(f"GRANT SELECT ON {schema}.visits TO chunk_dashboard_reader")
    env.wh.commit()
    env.approve_all()

    queries = _count_copy_queries(monkeypatch)
    report = env.sync(T0)
    assert report.status == "ok", report.error
    res = _result(report, "visits")
    assert (res.action, res.rows_synced) == ("synced", 50)

    # 50 rows in ranges of 7: 8 range queries (the last one short), each bounded.
    visit_queries = [q for q in queries if '"visits"' in q]
    assert len(visit_queries) == 8
    assert all('ORDER BY "id" LIMIT 7' in q for q in visit_queries)
    assert '"id" >' not in visit_queries[0]
    assert '"id" > 49' in visit_queries[-1]

    assert env.wh_rows(f"SELECT count(*), min(id), max(id), count(DISTINCT label) FROM {schema}.visits") == [
        (50, 1, 50, 50)
    ]
    assert env.wh_rows(
        "SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
        f"WHERE i.indrelid = '{schema}.visits'::regclass AND i.indisprimary"
    ) == [("id",)]
    assert env.wh_rows(
        f"SELECT has_table_privilege('chunk_dashboard_reader', '{schema}.visits', 'SELECT')"
    ) == [(True,)]
    assert env.progress_rows() == []
    assert env.stage_tables() == []

    state = load_table_states(env.wh, env.target.database_id)[("public", "visits")]
    env.wh.commit()
    assert state.last_watermark == "50"


def test_chunked_rebuild_resumes_across_runs_and_keeps_the_old_table_readable(env_factory, monkeypatch):
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.events (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.events (name) SELECT 'e' || g FROM generate_series(1, 40) g;
        """
    )
    schema = env.target.target_schema
    with env.wh.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {schema}")
        cur.execute(f"CREATE TABLE {schema}.events (id BIGINT, name TEXT)")
        cur.execute(f"INSERT INTO {schema}.events VALUES (1, 'old')")
    env.wh.commit()
    env.approve_all()
    _stop_after_chunks(monkeypatch, 2)

    rep1 = env.sync(T0)
    # Pausing is not an error: the database run is ok and the table reports progress.
    assert rep1.status == "ok", rep1.error
    res1 = _result(rep1, "events")
    assert res1.action == "copy_in_progress"
    assert res1.reason == "chunked_rebuild_in_progress: 14 rows through id=14"
    progress = env.progress_rows()
    assert len(progress) == 1
    stage = progress[0][4]
    assert progress[0][:4] == ("events", "rebuild", 14, 14)
    assert env.stage_tables() == [stage]
    # Readers still see the old table until the swap.
    assert env.wh_rows(f"SELECT count(*) FROM {schema}.events") == [(1,)]
    assert ("public", "events") not in load_table_states(env.wh, env.target.database_id)
    env.wh.commit()

    # Rows added at the source mid-copy land in a later range.
    env.src_exec("INSERT INTO public.events (name) SELECT 'late' || g FROM generate_series(1, 5) g")

    queries = _count_copy_queries(monkeypatch)
    rep2 = env.sync(T0 + timedelta(minutes=5))
    assert _result(rep2, "events").action == "copy_in_progress"
    # The second run resumed after id 14 instead of starting again.
    assert '"id" > 14' in [q for q in queries if '"events"' in q][0]
    assert env.progress_rows()[0][:4] == ("events", "rebuild", 28, 28)
    assert env.stage_tables() == [stage]

    rep3 = env.sync(T0 + timedelta(minutes=10))
    assert _result(rep3, "events").action == "copy_in_progress"
    rep4 = env.sync(T0 + timedelta(minutes=15))
    res4 = _result(rep4, "events")
    assert (res4.action, res4.rows_synced) == ("synced", 45)
    assert env.wh_rows(f"SELECT count(*), max(id) FROM {schema}.events") == [(45, 45)]
    assert env.progress_rows() == []
    assert env.stage_tables() == []
    statuses = load_table_statuses(env.wh, env.target.database_id)
    env.wh.commit()
    assert statuses[("public", "events")].sync_status == STATUS_SYNCING


def test_chunked_reconcile_in_place_applies_updates_deletes_and_inserts(env_factory, monkeypatch):
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.items (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.items SELECT g, 'i' || g FROM generate_series(1, 30) g;
        """
    )
    env.approve_all()
    rep1 = env.sync(T0)
    assert rep1.status == "ok", rep1.error
    schema = env.target.target_schema
    oid_before = env.wh_rows(f"SELECT '{schema}.items'::regclass::oid")[0][0]

    # Deletes at the start, middle and end of the key space, updates, and new
    # rows past the old end (including a gap).
    env.src_exec(
        """
        DELETE FROM public.items WHERE id IN (1, 2, 15, 30);
        UPDATE public.items SET name = 'changed' WHERE id IN (3, 16, 29);
        INSERT INTO public.items SELECT g, 'new' || g FROM generate_series(31, 33) g;
        INSERT INTO public.items VALUES (100, 'far');
        """
    )
    # Rows only the warehouse has, past every source key, must go too.
    with env.wh.cursor() as cur:
        cur.execute(f"INSERT INTO {schema}.items VALUES (500, 'ghost')")
    env.wh.commit()

    rep2 = env.sync(T0 + timedelta(days=2))  # past the reconcile interval
    assert rep2.status == "ok", rep2.error
    res = _result(rep2, "items")
    assert res.action == "synced"
    assert res.rows_deleted == 5
    assert env.wh_rows(f"SELECT id, name FROM {schema}.items ORDER BY id") == env.src_rows(
        "SELECT id, name FROM public.items ORDER BY id"
    )
    # Reconciled in place: same table, views and grants untouched.
    assert env.wh_rows(f"SELECT '{schema}.items'::regclass::oid")[0][0] == oid_before
    assert env.progress_rows() == []
    state = load_table_states(env.wh, env.target.database_id)[("public", "items")]
    env.wh.commit()
    assert state.last_reconciled_at == T0 + timedelta(days=2)


def test_chunked_reconcile_resumes_and_finishes_deletes_in_later_ranges(env_factory, monkeypatch):
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.items (id BIGINT PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.items SELECT g, 'i' || g FROM generate_series(1, 30) g;
        """
    )
    env.approve_all()
    assert env.sync(T0).status == "ok"
    schema = env.target.target_schema
    env.src_exec("DELETE FROM public.items WHERE id IN (3, 25)")

    _stop_after_chunks(monkeypatch, 2)
    t1 = T0 + timedelta(days=2)
    rep1 = env.sync(t1)
    assert rep1.status == "ok", rep1.error
    assert _result(rep1, "items").action == "copy_in_progress"
    # Range one (keys up to 8) is done; key 25 is in a range not reached yet.
    assert env.progress_rows()[0][:3] == ("items", "reconcile", 15)
    assert env.wh_rows(f"SELECT array_agg(id ORDER BY id) FROM {schema}.items WHERE id IN (3, 25)") == [([25],)]

    # One hour later the table is not due by its own clock any more, but the
    # unfinished reconcile still resumes rather than waiting a day.
    monkeypatch.setattr(eng, "_budget_spent", lambda plan, chunks_done: False)
    rep2 = env.sync(t1 + timedelta(hours=1))
    res2 = _result(rep2, "items")
    assert res2.action == "synced"
    assert res2.rows_deleted == 2
    assert env.wh_rows(f"SELECT count(*) FROM {schema}.items WHERE id IN (3, 25)") == [(0,)]
    assert env.wh_rows(f"SELECT count(*) FROM {schema}.items") == [(28,)]
    assert env.progress_rows() == []


def test_append_only_catch_up_is_chunked_and_saves_progress_when_budget_runs_out(env_factory, monkeypatch):
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.ahoy_events (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.ahoy_events (name) SELECT 'e' || g FROM generate_series(1, 3) g;
        """
    )
    env.approve_all()
    assert env.sync(T0).status == "ok"
    state = load_table_states(env.wh, env.target.database_id)[("public", "ahoy_events")]
    env.wh.commit()
    assert state.strategy == "incremental_append_id"

    env.src_exec("INSERT INTO public.ahoy_events (name) SELECT 'n' || g FROM generate_series(1, 30) g")
    ranges_read = {"n": 0}
    real_spool = eng._spool_source_copy
    real_monotonic = eng.time.monotonic

    def counting_spool(src_conn, select_query, buf, **kwargs):
        ranges_read["n"] += 1
        return real_spool(src_conn, select_query, buf, **kwargs)

    def clock():
        # The run's budget is used up once two ranges have been read.
        return real_monotonic() + (10_000 if ranges_read["n"] >= 2 else 0)

    monkeypatch.setattr(eng, "_spool_source_copy", counting_spool)
    monkeypatch.setattr(eng.time, "monotonic", clock)
    rep = env.sync(T0 + timedelta(minutes=5))
    monkeypatch.setattr(eng.time, "monotonic", real_monotonic)
    assert rep.status == "ok", rep.error
    res = _result(rep, "ahoy_events")
    # Two ranges of 7 were appended and saved; the rest waits for the next run.
    assert (res.action, res.rows_synced) == ("synced", 14)
    assert ranges_read["n"] == 2
    state = load_table_states(env.wh, env.target.database_id)[("public", "ahoy_events")]
    env.wh.commit()
    assert state.last_watermark == "17"

    rep2 = env.sync(T0 + timedelta(minutes=10))
    res2 = _result(rep2, "ahoy_events")
    assert (res2.action, res2.rows_synced) == ("synced", 16)
    schema = env.target.target_schema
    assert env.wh_rows(f"SELECT count(*), max(id) FROM {schema}.ahoy_events") == [(33, 33)]


def test_chunked_updated_at_copy_restarts_incremental_reads_from_the_pre_copy_maximum(env_factory, monkeypatch):
    """A row changed in an already-copied range during a multi-run copy is not lost."""
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.projects (
            id BIGSERIAL PRIMARY KEY,
            title TEXT NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        );
        CREATE INDEX idx_projects_updated_at ON public.projects (updated_at);
        INSERT INTO public.projects (title, updated_at)
        SELECT 'p' || g, TIMESTAMPTZ '2026-12-01 00:00+00' + g * INTERVAL '1 hour' FROM generate_series(1, 20) g;
        """
    )
    env.approve_all()
    _stop_after_chunks(monkeypatch, 1)
    rep1 = env.sync(T0)
    assert _result(rep1, "projects").action == "copy_in_progress"  # ids 1-7 copied

    # Between runs: row 2 (already copied) is edited, then row 15 (not yet copied).
    env.src_exec(
        "UPDATE public.projects SET title = 'edited', updated_at = TIMESTAMPTZ '2026-12-05 00:00+00' WHERE id = 2"
    )
    env.src_exec(
        "UPDATE public.projects SET title = 'later', updated_at = TIMESTAMPTZ '2026-12-06 00:00+00' WHERE id = 15"
    )
    monkeypatch.setattr(eng, "_budget_spent", lambda plan, chunks_done: False)
    rep2 = env.sync(T0 + timedelta(minutes=5))
    res2 = _result(rep2, "projects")
    assert res2.action == "synced"
    # 20 rows copied, then rows 2, 15 and 20 (changed at or after the
    # pre-copy maximum) re-read; only row 2 actually differed.
    assert res2.rows_synced == 21
    schema = env.target.target_schema
    # Without the re-read, row 2 would stay "p2": its edit is older than the
    # copy's maximum (row 15), and the next run sees no new changes.
    assert env.wh_rows(f"SELECT id, title FROM {schema}.projects WHERE id IN (2, 15) ORDER BY id") == [
        (2, "edited"),
        (15, "later"),
    ]
    state = load_table_states(env.wh, env.target.database_id)[("public", "projects")]
    env.wh.commit()
    assert state.strategy == "incremental_updated_at"
    assert env.wh_rows(
        "SELECT %s::timestamptz = TIMESTAMPTZ '2026-12-06 00:00+00'", (state.last_watermark,)
    ) == [(True,)]

    rep3 = env.sync(T0 + timedelta(minutes=10))
    assert _result(rep3, "projects").action == "skipped_unchanged"


def test_one_failing_table_no_longer_forces_full_copies_of_the_others(env_factory, monkeypatch):
    """Before the fix the database clock stayed due while any table failed."""
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.good (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.good (name) SELECT 'g' || g FROM generate_series(1, 3) g;
        CREATE TABLE public.bad (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.bad (name) VALUES ('b');
        """
    )
    env.approve_all()

    real_sync_one = eng._sync_one_table

    def failing_sync_one(src_conn, wh_conn, target, stats, *args, **kwargs):
        if stats.table_name == "bad":
            raise psycopg2.errors.QueryCanceled("canceling statement due to statement timeout")
        return real_sync_one(src_conn, wh_conn, target, stats, *args, **kwargs)

    monkeypatch.setattr(eng, "_sync_one_table", failing_sync_one)
    full_copies: list[str] = []
    real_full = eng._sync_full_in_place

    def tracking_full(src_conn, wh_conn, target_schema, tgt_table, meta, **kwargs):
        full_copies.append(tgt_table)
        return real_full(src_conn, wh_conn, target_schema, tgt_table, meta, **kwargs)

    monkeypatch.setattr(eng, "_sync_full_in_place", tracking_full)

    rep1 = env.sync(T0)
    assert rep1.status == "error"
    assert "public.bad: QueryCanceled" in (rep1.error or "")
    db_state = load_db_state(env.wh, env.target.database_id)
    env.wh.commit()
    assert db_state.last_reconciled_at is None  # the database-level clock never advanced

    env.src_exec("INSERT INTO public.good (name) VALUES ('g4')")
    full_copies.clear()
    rep2 = env.sync(T0 + timedelta(minutes=5))
    assert rep2.status == "error"
    good = _result(rep2, "good")
    assert (good.action, good.rows_synced) == ("synced", 1)
    assert full_copies == []  # an append, not another full copy
    statuses = load_table_statuses(env.wh, env.target.database_id)
    env.wh.commit()
    assert statuses[("public", "bad")].sync_status == STATUS_ERROR
    assert statuses[("public", "good")].sync_status == STATUS_SYNCING

    # The good table still gets its daily full pass by its own clock.
    rep3 = env.sync(T0 + timedelta(days=1, minutes=1))
    assert _result(rep3, "good").action == "synced"
    assert full_copies == ["good"]


def test_stats_reset_is_recorded_even_when_a_table_fails(env_factory, monkeypatch):
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.good (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.good (name) VALUES ('g');
        CREATE TABLE public.bad (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.bad (name) VALUES ('b');
        """
    )
    env.approve_all()
    assert env.sync(T0).status == "ok"
    env.src_exec("SELECT pg_stat_reset()")

    real_sync_one = eng._sync_one_table

    def failing_sync_one(src_conn, wh_conn, target, stats, *args, **kwargs):
        if stats.table_name == "bad":
            raise psycopg2.errors.QueryCanceled("canceling statement due to statement timeout")
        return real_sync_one(src_conn, wh_conn, target, stats, *args, **kwargs)

    monkeypatch.setattr(eng, "_sync_one_table", failing_sync_one)
    rep = env.sync(T0 + timedelta(minutes=5))
    assert rep.status == "error"
    source_reset = env.src_rows(
        "SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()"
    )[0][0]
    assert source_reset is not None
    db_state = load_db_state(env.wh, env.target.database_id)
    env.wh.commit()
    assert db_state.last_stats_reset == source_reset


def test_dropping_or_excluding_a_table_removes_its_unfinished_staging_copy(env_factory, monkeypatch):
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.events (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO public.events (name) SELECT 'e' || g FROM generate_series(1, 20) g;
        """
    )
    env.approve_all()
    _stop_after_chunks(monkeypatch, 1)
    rep1 = env.sync(T0)
    assert _result(rep1, "events").action == "copy_in_progress"
    assert len(env.stage_tables()) == 1

    eng._drop_warehouse_table_if_exists(env.wh, env.target.target_schema, "events")
    assert env.stage_tables() == []

    # With the staging table gone the progress row is stale; the next run
    # starts the rebuild over instead of resuming into a missing table.
    monkeypatch.setattr(eng, "_budget_spent", lambda plan, chunks_done: False)
    rep2 = env.sync(T0 + timedelta(minutes=5))
    res2 = _result(rep2, "events")
    assert (res2.action, res2.rows_synced) == ("synced", 20)
    assert env.progress_rows() == []


def test_progress_for_a_table_that_no_longer_qualifies_is_forgotten(env_factory):
    env = env_factory()
    env.src_exec(
        """
        CREATE TABLE public.sessions_meta (id TEXT PRIMARY KEY, note TEXT);
        INSERT INTO public.sessions_meta VALUES ('a', 'x'), ('b', 'y');
        """
    )
    env.approve_all()
    assert env.sync(T0).status == "ok"
    # A leftover from when the table had an integer key.
    with env.wh.cursor() as cur:
        cur.execute(
            f"INSERT INTO {CHUNK_PROGRESS_TABLE} (database_id, source_schema, table_name, mode, schema_hash, last_pk) "
            "VALUES (%s, 'public', 'sessions_meta', 'reconcile', 'old', 5)",
            (env.target.database_id,),
        )
    env.wh.commit()

    rep = env.sync(T0 + timedelta(minutes=5))
    assert _result(rep, "sessions_meta").action == "synced"
    assert env.progress_rows() == []
    # Without the leftover the table is no longer due: nothing changed.
    rep2 = env.sync(T0 + timedelta(minutes=10))
    assert _result(rep2, "sessions_meta").action == "skipped_unchanged"
