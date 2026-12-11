"""
The dlt full-refresh syncs must not freeze readers of the tables they replace.

dlt's default replace TRUNCATEs the live table. TRUNCATE needs ACCESS EXCLUSIVE,
so it waited behind a long dbt read and every Metabase query queued behind it
(2026-11-26 and 2026-12-01). LockSafePostgres loads into a staging schema and
swaps the rows in with DELETE + INSERT in one transaction, under a lock timeout.

The Postgres tests run dlt against a throwaway loopback server with fake data and
are skipped when initdb/pg_ctl are not installed.
"""

from __future__ import annotations

import re
import threading
import time
from contextlib import closing
from pathlib import Path

import dlt
import psycopg2
import pytest

from orpheus_engine.defs.dlt import lock_safe_postgres
from orpheus_engine_tests import local_postgres
from orpheus_engine.defs.dlt.assets import warehouse_coolify_destination
from orpheus_engine.defs.dlt.lock_safe_postgres import (
    LOCK_SAFE_REPLACE_STRATEGY,
    OPS_SCHEMA,
    LockSafePostgres,
    LockSafePostgresClient,
    connection_options,
    staging_table_identifier,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SYNC_ROLE = "sync_test"
DATASET = "airtable_lock_test"


# --- Config tests (no database) ----------------------------------------------


def test_warehouse_destination_is_lock_safe(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgresql://u:p@127.0.0.1:1/db")
    destination = warehouse_coolify_destination()
    assert isinstance(destination, LockSafePostgres)
    assert destination.config_params["replace_strategy"] == "insert-from-staging"
    assert destination.destination_name == "postgres"


def test_lock_safe_client_refuses_truncating_strategies():
    for strategy in ("truncate-and-insert", "staging-optimized"):
        destination = LockSafePostgres(
            credentials="postgresql://u:p@127.0.0.1:1/db", replace_strategy=strategy
        )
        config = destination.configuration(destination.spec(), accept_partial=True)
        with pytest.raises(ValueError, match="ACCESS EXCLUSIVE"):
            LockSafePostgresClient(dlt.Schema("s"), config, destination.capabilities())


def test_connection_options_set_lock_timeout_and_liveness_check():
    options = connection_options("my_schema,public")
    assert "-c search_path=my_schema,public" in options
    assert f"-c lock_timeout={lock_safe_postgres.SYNC_LOCK_TIMEOUT_MS}" in options
    assert (
        "-c client_connection_check_interval="
        f"{lock_safe_postgres.CLIENT_CONNECTION_CHECK_INTERVAL_MS}"
    ) in options
    # Short enough that readers never queue behind a sync for long.
    assert 0 < lock_safe_postgres.SYNC_LOCK_TIMEOUT_MS <= 60_000


_TRUNCATE_EXECUTE = re.compile(r"""execute\(\s*f?["']{1,3}\s*TRUNCATE\b""", re.IGNORECASE)


def test_no_sync_code_truncates_warehouse_tables():
    """Full-refresh code must replace rows with DELETE in a transaction, not TRUNCATE."""
    offenders = []
    for path in (REPO_ROOT / "orpheus_engine").rglob("*.py"):
        if "ducklake" in path.parts:  # DuckDB files, not the warehouse
            continue
        for lineno, line in enumerate(path.read_text().splitlines(), 1):
            if _TRUNCATE_EXECUTE.search(line):
                offenders.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {line.strip()}")
    assert not offenders, "TRUNCATE on a warehouse table:\n" + "\n".join(offenders)


def test_warehouse_dlt_loads_use_the_lock_safe_destination():
    """Only lock_safe_postgres.py may build dlt's plain Postgres destination (it TRUNCATEs)."""
    plain = re.compile(r"destinations\.postgres\(|\bpostgres\(\s*credentials")
    offenders = []
    for path in (REPO_ROOT / "orpheus_engine").rglob("*.py"):
        if path.name == "lock_safe_postgres.py":
            continue
        for lineno, line in enumerate(path.read_text().splitlines(), 1):
            if plain.search(line):
                offenders.append(f"{path.relative_to(REPO_ROOT)}:{lineno}: {line.strip()}")
    assert not offenders, (
        "Use warehouse_coolify_destination() (LockSafePostgres):\n" + "\n".join(offenders)
    )


# --- Local Postgres ------------------------------------------------------------


@pytest.fixture(scope="module")
def pg_url(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    with local_postgres.start(tmp_path_factory.mktemp("pg")) as server:
        admin = psycopg2.connect(**server.kwargs())
        admin.autocommit = True
        with closing(admin), admin.cursor() as cur:
            cur.execute("CREATE DATABASE warehouse")
            # Like the Dagster sync login: not a superuser, may create schemas.
            cur.execute(f"CREATE ROLE {SYNC_ROLE} LOGIN NOSUPERUSER")
            cur.execute(f"GRANT CREATE ON DATABASE warehouse TO {SYNC_ROLE}")
        # trust auth ignores the password; dlt requires one in the URL.
        yield server.dsn("warehouse", SYNC_ROLE, "unused")


def _connect(url: str):
    conn = psycopg2.connect(url)
    conn.autocommit = True
    return conn


def _load(
    url: str,
    tmp_path: Path,
    rows: list[dict],
    name: str = "projects",
    columns: dict | None = None,
    destination=None,
):
    """Load rows the way create_airtable_sync_assets does."""
    pipeline = dlt.pipeline(
        pipeline_name=f"lock_test_{name}",
        destination=destination or LockSafePostgres(credentials=url),
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path / f"pipelines_{time.monotonic_ns()}"),
    )
    return pipeline.run(
        rows,
        table_name=name,
        write_disposition="replace",
        primary_key="id",
        columns=columns,
        loader_file_format="insert_values",
    )


def _rows(cur, sql: str):
    cur.execute(sql)
    return cur.fetchall()


V1 = [
    {"id": "rec1", "name": "one", "tags": ["a", "b"]},
    {"id": "rec2", "name": "two", "tags": ["c"]},
    {"id": "rec3", "name": "three", "tags": []},
]
V2 = [
    {"id": "rec2", "name": "two (edited)", "tags": ["d"], "hours": 4},
    {"id": "rec4", "name": "four", "tags": []},
]


def test_replace_swaps_live_rows_including_nested_tables(pg_url, tmp_path):
    _load(pg_url, tmp_path, V1)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id, name FROM {DATASET}.projects ORDER BY id") == [
            ("rec1", "one"), ("rec2", "two"), ("rec3", "three"),
        ]
        assert _rows(cur, f"SELECT count(*) FROM {DATASET}.projects__tags") == [(3,)]

    # Second load: fewer rows, a new column, fewer nested values.
    _load(pg_url, tmp_path, V2)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id, name, hours FROM {DATASET}.projects ORDER BY id") == [
            ("rec2", "two (edited)", 4), ("rec4", "four", None),
        ]
        assert _rows(cur, f"SELECT value FROM {DATASET}.projects__tags") == [("d",)]
        # The rows went through staging tables in ops, not a <dataset>_staging schema.
        assert _rows(
            cur, f"SELECT count(*) FROM pg_namespace WHERE nspname = '{DATASET}_staging'"
        ) == [(0,)]
        for table in ("projects", "projects__tags"):
            staging = staging_table_identifier(DATASET, table)
            # The staging table exists and was emptied once the swap committed.
            assert _rows(cur, f'SELECT count(*) FROM {OPS_SCHEMA}."{staging}"') == [(0,)]

    # A load whose nested list is empty everywhere still clears the nested table.
    _load(pg_url, tmp_path, [{"id": "rec5", "name": "five", "tags": []}])
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id FROM {DATASET}.projects") == [("rec5",)]
        assert _rows(cur, f"SELECT count(*) FROM {DATASET}.projects__tags") == [(0,)]


def _run_in_thread(fn, timeout: float):
    result: dict = {}

    def target():
        try:
            result["value"] = fn()
        except BaseException as exc:  # noqa: BLE001 - reported to the test
            result["error"] = exc

    thread = threading.Thread(target=target, daemon=True)
    started = time.monotonic()
    thread.start()
    thread.join(timeout)
    return thread.is_alive(), result, time.monotonic() - started


def _open_long_reader(url: str, table: str, expected_rows: int):
    """A session like a long dbt model: an open transaction holding ACCESS SHARE."""
    reader = psycopg2.connect(url)  # not autocommit: the lock lasts until rollback
    reader.set_session(isolation_level="REPEATABLE READ")
    with reader.cursor() as cur:
        assert _rows(cur, f"SELECT count(*) FROM {DATASET}.{table}") == [(expected_rows,)]
    return reader


def _wait_for_lock_waiter(url: str, table: str, thread: threading.Thread, timeout: float) -> bool:
    """Poll pg_locks until a session waits (not granted) for a lock on the table.

    Returns False if the loading thread finished, or the timeout passed, first.
    """
    deadline = time.monotonic() + timeout
    with closing(_connect(url)) as conn, conn.cursor() as cur:
        while time.monotonic() < deadline and thread.is_alive():
            cur.execute(
                "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE NOT l.granted AND n.nspname = %s AND c.relname = %s",
                (DATASET, table),
            )
            if cur.fetchone()[0]:
                return True
            time.sleep(0.05)
    return False


def _quick_read(url: str, table: str):
    """A Metabase-style read that gives up after 1 s if it is queued behind a lock."""
    with closing(_connect(url)) as conn, conn.cursor() as cur:
        cur.execute("SET lock_timeout = '1s'")
        return _rows(cur, f"SELECT id FROM {DATASET}.{table} ORDER BY id")


# Same columns as V1, so the load needs no ALTER TABLE.
V2_SAME_COLUMNS = [
    {"id": "rec2", "name": "two (edited)", "tags": ["d"]},
    {"id": "rec4", "name": "four", "tags": []},
]


def test_default_dlt_replace_reproduces_the_wedge(pg_url, tmp_path):
    """Control: dlt's default TRUNCATE waits behind a reader and queues every later reader."""
    _load(pg_url, tmp_path, V1, name="wedge_test")
    reader = _open_long_reader(pg_url, "wedge_test", 3)
    try:
        def default_load():
            pipeline = dlt.pipeline(
                pipeline_name="lock_test_default_wedge",
                destination=dlt.destinations.postgres(credentials=pg_url),
                dataset_name=DATASET,
                pipelines_dir=str(tmp_path / "pipelines_default"),
            )
            return pipeline.run(
                V2_SAME_COLUMNS, table_name="wedge_test", write_disposition="replace",
                primary_key="id", loader_file_format="insert_values",
            )

        thread = threading.Thread(target=lambda: _run_in_thread(default_load, 120), daemon=True)
        thread.start()
        waiting = _wait_for_lock_waiter(pg_url, "wedge_test", thread, timeout=60)
        assert waiting, "expected the default TRUNCATE to wait for a lock on the table"
        assert thread.is_alive(), "expected the default TRUNCATE to wait behind the reader"
        with pytest.raises(psycopg2.errors.LockNotAvailable):
            _quick_read(pg_url, "wedge_test")  # queued behind the waiting TRUNCATE
    finally:
        reader.rollback()
        reader.close()
    thread.join(60)
    assert not thread.is_alive()


def test_replace_does_not_wait_for_a_long_reader(pg_url, tmp_path, monkeypatch):
    """A long read (a dbt model) neither blocks the load nor queues other readers."""
    monkeypatch.setattr(lock_safe_postgres, "SYNC_LOCK_TIMEOUT_MS", 3_000)
    _load(pg_url, tmp_path, V1, name="reader_test")

    reader = _open_long_reader(pg_url, "reader_test", 3)
    try:
        alive, result, _ = _run_in_thread(
            lambda: _load(pg_url, tmp_path, V2_SAME_COLUMNS, name="reader_test"), timeout=120
        )
        assert not alive, "the load hung behind an open reader"
        # A TRUNCATE would have waited for the reader and failed on the 3 s timeout.
        assert "error" not in result, result.get("error")
        assert _quick_read(pg_url, "reader_test") == [("rec2",), ("rec4",)]
        # The long reader's snapshot still has the old rows: it never saw an empty table.
        with reader.cursor() as cur:
            assert _rows(cur, f"SELECT count(*) FROM {DATASET}.reader_test") == [(3,)]
    finally:
        reader.rollback()
        reader.close()


def test_new_column_during_a_long_reader_fails_fast_and_readers_keep_going(
    pg_url, tmp_path, monkeypatch
):
    """ALTER TABLE ADD COLUMN still needs ACCESS EXCLUSIVE: it must give up, not queue readers."""
    monkeypatch.setattr(lock_safe_postgres, "SYNC_LOCK_TIMEOUT_MS", 2_000)
    _load(pg_url, tmp_path, V1, name="ddl_test")

    reader = _open_long_reader(pg_url, "ddl_test", 3)
    try:
        alive, result, elapsed = _run_in_thread(
            lambda: _load(pg_url, tmp_path, V2, name="ddl_test"), timeout=120
        )
        assert not alive, "the schema change waited for the lock with no timeout"
        assert "lock timeout" in str(result.get("error", "")).lower()
        # Nothing is left waiting, so readers are not queued.
        assert _quick_read(pg_url, "ddl_test") == [("rec1",), ("rec2",), ("rec3",)]
    finally:
        reader.rollback()
        reader.close()

    # Once the reader is gone, the next run adds the column.
    _load(pg_url, tmp_path, V2, name="ddl_test")
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id, hours FROM {DATASET}.ddl_test ORDER BY id") == [
            ("rec2", 4), ("rec4", None),
        ]


def test_load_gives_up_on_a_lock_instead_of_queueing_readers(pg_url, tmp_path, monkeypatch):
    """When a lock really conflicts, the sync fails after lock_timeout, not hours later."""
    monkeypatch.setattr(lock_safe_postgres, "SYNC_LOCK_TIMEOUT_MS", 2_000)
    _load(pg_url, tmp_path, V1, name="blocked_test")

    locker = psycopg2.connect(pg_url)
    try:
        with locker.cursor() as cur:
            cur.execute(f"LOCK TABLE {DATASET}.blocked_test IN ACCESS EXCLUSIVE MODE")
        alive, result, elapsed = _run_in_thread(
            lambda: _load(pg_url, tmp_path, V2, name="blocked_test"), timeout=120
        )
        assert not alive, "the load waited for the lock with no timeout"
        assert "error" in result
        assert "lock timeout" in str(result["error"]).lower()
    finally:
        locker.rollback()
        locker.close()

    # Nothing changed: the failed swap rolled back as a whole.
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT count(*) FROM {DATASET}.blocked_test") == [(3,)]
        assert _rows(cur, f"SELECT count(*) FROM {DATASET}.blocked_test__tags") == [(3,)]


def test_sync_sessions_carry_the_timeouts(pg_url, tmp_path):
    pipeline = dlt.pipeline(
        pipeline_name="lock_test_settings",
        destination=LockSafePostgres(credentials=pg_url),
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path / "pipelines_settings"),
    )
    with pipeline.sql_client() as client:
        assert client.execute_sql("SHOW lock_timeout") == [("10s",)]
        assert client.execute_sql("SHOW client_connection_check_interval") == [("10s",)]


def test_ducklake_leaves_out_dlt_staging_schemas():
    from orpheus_engine.defs.ducklake.definitions import dlt_staging_schemas

    tables = [
        ("airtable_unified_ysws_projects_db", "_dlt_version"),
        ("airtable_unified_ysws_projects_db", "approved_projects"),
        ("airtable_unified_ysws_projects_db_staging", "_dlt_version"),
        ("airtable_unified_ysws_projects_db_staging", "approved_projects"),
        # Not a dlt dataset's staging copy: no "<name>" schema with _dlt_version.
        ("events_staging", "rows"),
    ]
    assert dlt_staging_schemas(tables) == {"airtable_unified_ysws_projects_db_staging"}


def test_staging_is_truncated_and_live_tables_are_deleted(pg_url, tmp_path, monkeypatch):
    """Staging (private to the load) is TRUNCATEd; live tables only ever see DELETE."""
    executed: list[str] = []
    original = lock_safe_postgres.LockSafePsycopg2SqlClient.execute_sql

    def recording_execute_sql(self, sql, *args, **kwargs):
        executed.append(sql if isinstance(sql, str) else str(sql))
        return original(self, sql, *args, **kwargs)

    monkeypatch.setattr(
        lock_safe_postgres.LockSafePsycopg2SqlClient, "execute_sql", recording_execute_sql
    )
    _load(pg_url, tmp_path, V1, name="clear_test")
    _load(pg_url, tmp_path, V2_SAME_COLUMNS, name="clear_test")

    statements = [s.strip() for sql in executed for s in sql.split(";") if s.strip()]
    live = f'"{DATASET}".'
    staging = f'"{OPS_SCHEMA}".'
    staging_root = f'{staging}"{staging_table_identifier(DATASET, "clear_test")}"'
    staging_nested = f'{staging}"{staging_table_identifier(DATASET, "clear_test__tags")}"'
    truncates = [s for s in statements if s.upper().startswith("TRUNCATE")]
    deletes = [s for s in statements if s.upper().startswith("DELETE FROM")]

    assert any(staging_root in s for s in truncates), statements
    assert any(staging_nested in s for s in truncates), statements
    assert all(staging in s for s in truncates), truncates  # never a live table
    assert any(f"{live}\"clear_test\"" in s for s in deletes), statements
    assert any(f"{live}\"clear_test__tags\"" in s for s in deletes), statements
    assert not any(staging in s for s in deletes), deletes
    # Each load ends with a post-swap TRUNCATE of both staging tables: the last
    # TRUNCATEs come after the last DELETE on a live table.
    last_delete = max(i for i, s in enumerate(statements) if s.upper().startswith("DELETE FROM"))
    post_swap = [s for s in statements[last_delete:] if s.upper().startswith("TRUNCATE")]
    assert any(staging_root in s for s in post_swap), post_swap
    assert any(staging_nested in s for s in post_swap), post_swap


# --- Live tables whose columns differ from dlt's schema ------------------------
#
# dlt never changes an existing column's type, so live tables keep the types
# they were created with while dlt's stored schema moves on. Each test below
# builds one such table the way production has it (2026-12-02) and loads it again.


def _column_type(cur, schema: str, table: str, column: str):
    rows = _rows(
        cur,
        "SELECT data_type FROM information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}' AND column_name = '{column}'",
    )
    return rows[0][0] if rows else None


def _alter_live(url: str, sql: str):
    with closing(_connect(url)) as conn, conn.cursor() as cur:
        cur.execute(sql)


TS_TEXT = {"deleted_at": {"data_type": "text", "nullable": True}}


def _make_text_schema_timestamptz_live(url, tmp_path, name):
    """Like base_airtable_flavortown.projects.deleted_at: dlt schema text, live timestamptz."""
    _load(url, tmp_path, [{"id": "rec1", "deleted_at": None}], name=name, columns=TS_TEXT)
    _alter_live(
        url,
        f"ALTER TABLE {DATASET}.{name} ALTER COLUMN deleted_at TYPE timestamptz "
        "USING deleted_at::timestamptz",
    )


TS_ROWS = [
    {"id": "rec1", "deleted_at": "2026-11-30T15:04:05.000Z"},
    {"id": "rec2", "deleted_at": None},
]


def test_text_into_timestamptz_live_column(pg_url, tmp_path):
    """Flavortown projects.deleted_at (runs 2d701a50, 387d4b00)."""
    _make_text_schema_timestamptz_live(pg_url, tmp_path, "drift_ts")
    _load(pg_url, tmp_path, TS_ROWS, name="drift_ts", columns=TS_TEXT)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        assert _rows(
            cur, f"SELECT id, deleted_at::text FROM {DATASET}.drift_ts ORDER BY id"
        ) == [("rec1", "2026-11-30 15:04:05+00"), ("rec2", None)]
        assert _column_type(cur, DATASET, "drift_ts", "deleted_at") == "timestamp with time zone"
        # Staging took the live type, so dlt's literals convert as they did into live.
        assert (
            _column_type(cur, OPS_SCHEMA, staging_table_identifier(DATASET, "drift_ts"), "deleted_at")
            == "timestamp with time zone"
        )


def test_generic_dlt_copy_fails_on_the_same_drift(pg_url, tmp_path, monkeypatch):
    """Control: without the alignment, dlt's own copy job fails as production did."""
    _make_text_schema_timestamptz_live(pg_url, tmp_path, "drift_ts_control")
    monkeypatch.setattr(
        lock_safe_postgres.LockSafePostgresClient,
        "_align_staging_column_types",
        lambda self, table_name: None,
    )
    monkeypatch.setattr(
        lock_safe_postgres.LockSafePostgresClient,
        "_create_replace_followup_jobs",
        lock_safe_postgres.PostgresClient._create_replace_followup_jobs,
    )
    with pytest.raises(Exception, match="is of type timestamp with time zone but expression"):
        _load(pg_url, tmp_path, TS_ROWS, name="drift_ts_control", columns=TS_TEXT)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        # The failed swap left the live rows alone.
        assert _rows(cur, f"SELECT id, deleted_at FROM {DATASET}.drift_ts_control") == [
            ("rec1", None)
        ]


def test_copy_casts_when_staging_still_differs(pg_url, tmp_path, monkeypatch):
    """The copy's explicit cast is the fallback if the staging types were not aligned."""
    _make_text_schema_timestamptz_live(pg_url, tmp_path, "drift_ts_cast")
    monkeypatch.setattr(
        lock_safe_postgres.LockSafePostgresClient,
        "_align_staging_column_types",
        lambda self, table_name: None,
    )
    _load(pg_url, tmp_path, TS_ROWS, name="drift_ts_cast", columns=TS_TEXT)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        assert (
            _column_type(
                cur, OPS_SCHEMA, staging_table_identifier(DATASET, "drift_ts_cast"), "deleted_at"
            )
            == "character varying"
        )
        assert _rows(
            cur, f"SELECT id, deleted_at::text FROM {DATASET}.drift_ts_cast ORDER BY id"
        ) == [("rec1", "2026-11-30 15:04:05+00"), ("rec2", None)]


def test_bad_value_fails_the_swap_and_keeps_live_rows(pg_url, tmp_path):
    _make_text_schema_timestamptz_live(pg_url, tmp_path, "drift_ts_bad")
    with pytest.raises(Exception, match="timestamp"):
        _load(
            pg_url, tmp_path, [{"id": "recX", "deleted_at": "not a date"}],
            name="drift_ts_bad", columns=TS_TEXT,
        )
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id FROM {DATASET}.drift_ts_bad") == [("rec1",)]


def test_null_bigint_into_boolean_live_column(pg_url, tmp_path):
    """Loops audience.unsubscribed: dlt schema bigint, live boolean, every value NULL."""
    hint = {"unsubscribed": {"data_type": "bigint", "nullable": True}}
    _load(pg_url, tmp_path, [{"id": "a", "unsubscribed": None}], name="drift_bool", columns=hint)
    _alter_live(
        pg_url,
        f"ALTER TABLE {DATASET}.drift_bool ALTER COLUMN unsubscribed TYPE boolean USING NULL",
    )
    rows = [{"id": "a", "unsubscribed": None}, {"id": "b", "unsubscribed": None}]
    _load(pg_url, tmp_path, rows, name="drift_bool", columns=hint)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id, unsubscribed FROM {DATASET}.drift_bool ORDER BY id") == [
            ("a", None), ("b", None),
        ]
        assert _column_type(cur, DATASET, "drift_bool", "unsubscribed") == "boolean"


def test_column_dropped_from_live_nested_table(pg_url, tmp_path):
    """Milkyway users__otp: the secret-column purge dropped "value" from the live table."""
    _load(pg_url, tmp_path, V1, name="drift_nested")
    _alter_live(pg_url, f"ALTER TABLE {DATASET}.drift_nested__tags DROP COLUMN value")
    # The asset drops the list field, so the nested table gets no rows.
    _load(pg_url, tmp_path, [{"id": "rec5", "name": "five"}], name="drift_nested")
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id, name FROM {DATASET}.drift_nested") == [("rec5", "five")]
        assert _rows(cur, f"SELECT count(*) FROM {DATASET}.drift_nested__tags") == [(0,)]
        assert _column_type(cur, DATASET, "drift_nested__tags", "value") is None


def test_text_live_column_keeps_dlts_timestamp_format(pg_url, tmp_path):
    """Loops *_approved_at: dlt schema timestamp, live varchar(256).

    Before the staging swap, dlt's ISO literal went straight into the live text
    column. A typed copy from a timestamptz staging column writes Postgres's
    format instead. The staging alignment keeps the old text.
    """
    from datetime import datetime, timezone

    rows = [{"id": "a", "approved_at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)}]
    stored = {}
    for name, destination in (
        ("fmt_lock_safe", LockSafePostgres(credentials=pg_url)),
        ("fmt_plain_dlt", dlt.destinations.postgres(credentials=pg_url)),
    ):
        _load(pg_url, tmp_path, rows, name=name, destination=destination)
        _alter_live(
            pg_url,
            f"ALTER TABLE {DATASET}.{name} ALTER COLUMN approved_at TYPE varchar(256) USING NULL",
        )
        _load(pg_url, tmp_path, rows, name=name, destination=destination)
        with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
            stored[name] = _rows(cur, f"SELECT approved_at FROM {DATASET}.{name}")
    assert stored["fmt_lock_safe"] == stored["fmt_plain_dlt"]
    assert "T" in stored["fmt_lock_safe"][0][0], stored
