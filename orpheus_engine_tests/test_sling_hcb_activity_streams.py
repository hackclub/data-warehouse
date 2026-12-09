"""HCB's dashboard activity feed (public.activities) and comments (public.comments).

Config tests: each stream copies only its metadata columns (never the activity
`parameters` YAML or the comment body), syncs incrementally on (updated_at, id), and
the HCB source connection raises the replication role's 30s statement_timeout.

End-to-end test (skipped without initdb/pg_ctl or the Sling binary): the real
replication config and connection settings run through Sling against a throwaway
loopback Postgres whose source role has a short statement_timeout, as HCB's does.
The first load is cancelled without the override and finishes with it; a second run
picks up only changed rows; and the schema reader for the HCB growth app can read
the tables Sling created. A source login granted SELECT on only the allowlisted
columns (as HCB grants it: no `parameters`, no comment body) loads both tables, and
the same login without those grants is refused. All data is fake.
"""

from __future__ import annotations

import copy
import json
import os
import shutil
import socket
import subprocess
from contextlib import closing
from pathlib import Path

import psycopg2
import pytest
import yaml

from orpheus_engine.defs.sling import assets as sling_assets
from orpheus_engine.defs.sling._helpers import _replication_index_specs
from orpheus_engine.defs.sling.assets import hcb_db_connection, hcb_replication_config
from scripts import provision_warehouse_schema_reader as schema_reader

ACTIVITY_COLUMNS = [
    "id", "key", "owner_id", "owner_type", "recipient_id", "recipient_type",
    "trackable_id", "trackable_type", "event_id", "created_at", "updated_at",
]
COMMENT_COLUMNS = [
    "id", "user_id", "commentable_type", "commentable_id", "admin_only", "action",
    "has_untracked_edit", "deleted_at", "created_at", "updated_at",
]
STREAMS = {"public.activities": ACTIVITY_COLUMNS, "public.comments": COMMENT_COLUMNS}

# HCB's source role: a 30s statement_timeout (Sling reads a stream in one SELECT).
HCB_ROLE_TIMEOUT_MS = 30_000


def _effective(stream: str) -> dict:
    return {**hcb_replication_config["defaults"], **(hcb_replication_config["streams"][stream] or {})}


def _shipped_config(streams) -> dict:
    """A copy of the shipped HCB config with only `streams`."""
    config = copy.deepcopy(hcb_replication_config)
    config["streams"] = {k: v for k, v in config["streams"].items() if k in streams}
    return config


# --- Config ---


@pytest.mark.parametrize("stream,columns", STREAMS.items())
def test_stream_selects_exactly_its_metadata_columns(stream, columns):
    assert _effective(stream)["select"] == columns


def test_activity_parameters_are_not_mirrored():
    assert "parameters" not in _effective("public.activities")["select"]


def test_comment_body_and_free_text_are_not_mirrored():
    select = _effective("public.comments")["select"]
    for column in ("content", "content_ciphertext", "body"):
        assert column not in select


@pytest.mark.parametrize("stream", STREAMS)
def test_select_lists_are_allowlists(stream):
    # An exclusion list ("-col") would copy any column HCB adds later.
    assert not any(c.startswith("-") for c in _effective(stream)["select"])
    assert "sql" not in _effective(stream)


@pytest.mark.parametrize("stream", STREAMS)
def test_stream_is_incremental_on_updated_at_and_id(stream):
    options = _effective(stream)
    assert options["mode"] == "incremental"
    assert options["primary_key"] == ["id"]
    assert options["update_key"] == "updated_at"
    assert options["object"] == "base_hcb.{stream_table}"


@pytest.mark.parametrize("stream", STREAMS)
def test_stream_is_enabled(stream):
    assert not _effective(stream).get("disabled")


@pytest.mark.parametrize("stream", STREAMS)
def test_stream_needs_no_sling_pro_feature(stream):
    # Chunked reads (source_options.chunk_size) need a paid Sling Pro token.
    assert "chunk_size" not in (_effective(stream).get("source_options") or {})


def test_hcb_source_connection_raises_the_role_statement_timeout():
    timeout_ms = int(hcb_db_connection.statement_timeout)
    assert timeout_ms > HCB_ROLE_TIMEOUT_MS
    # Capped, so a stuck query on HCB's replica still ends.
    assert 0 < timeout_ms <= 60 * 60 * 1000


def test_statement_timeout_reaches_sling_in_the_connection_env():
    env = sling_assets.SlingResource(connections=[hcb_db_connection]).prepare_environment()
    assert json.loads(env["HCB_DB"])["statement_timeout"] == sling_assets.HCB_SOURCE_STATEMENT_TIMEOUT_MS


@pytest.mark.parametrize("table", ["activities", "comments"])
def test_mirror_indexes_the_new_streams_id_and_watermark(table):
    specs = set(_replication_index_specs(hcb_replication_config))
    assert ("base_hcb", table, ("id",)) in specs
    assert ("base_hcb", table, ("updated_at",)) in specs


# --- End to end through Sling ---


def _pg_bin(name: str) -> str | None:
    found = shutil.which(name)
    if found:
        return found
    candidates = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"), reverse=True)
    return str(candidates[0]) if candidates else None


def _sling_bin() -> str | None:
    try:
        import sling

        path = sling.SLING_BIN
    except Exception:  # noqa: BLE001
        return None
    return path if path and os.path.exists(path) else None


SOURCE_ROLE = "fake_hcb_replica"
COLUMN_GRANT_ROLE = "fake_hcb_replica_columns"  # SELECT on the allowlisted columns only
NO_GRANT_ROLE = "fake_hcb_replica_no_grant"  # no SELECT on the two tables at all
OTHER_STREAM = "public.organizer_positions"  # another HCB stream both logins can read
SYNC_ROLE = "hc_warehouse_dagster"  # a TABLE_CREATOR, so the reader's default privileges apply
SOURCE_ROLE_TIMEOUT = "200ms"  # HCB's 30s, scaled to this test's data
ACTIVITY_ROWS = 300_000


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    initdb, pg_ctl, sling_bin = _pg_bin("initdb"), _pg_bin("pg_ctl"), _sling_bin()
    if not initdb or not pg_ctl:
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    if not sling_bin:
        pytest.skip("Sling binary not installed")
    root = tmp_path_factory.mktemp("pg")
    pgdata = root / "pgdata"
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    subprocess.run(
        [initdb, "-D", str(pgdata), "-U", "postgres", "-A", "trust", "--no-instructions"],
        check=True, capture_output=True,
    )
    options = f"-F -p {port} -h 127.0.0.1 -k '' -c ssl=off"
    subprocess.run(
        [pg_ctl, "-D", str(pgdata), "-l", str(root / "log"), "-o", options, "-w", "start"],
        check=True, capture_output=True,
    )

    def connect(dbname: str, user: str = "postgres"):
        conn = psycopg2.connect(host="127.0.0.1", port=port, user=user, dbname=dbname)
        conn.autocommit = True
        return conn

    try:
        with closing(connect("postgres")) as conn, conn.cursor() as cur:
            cur.execute("CREATE DATABASE hcb_source")
            cur.execute("CREATE DATABASE warehouse")
            cur.execute(f"CREATE ROLE {SOURCE_ROLE} LOGIN")
            cur.execute(f"ALTER ROLE {SOURCE_ROLE} SET statement_timeout = '{SOURCE_ROLE_TIMEOUT}'")
            cur.execute(f"CREATE ROLE {NO_GRANT_ROLE} LOGIN")
            cur.execute(f"CREATE ROLE {COLUMN_GRANT_ROLE} LOGIN")
            cur.execute(f"CREATE ROLE {SYNC_ROLE} LOGIN")
        with closing(connect("hcb_source")) as conn, conn.cursor() as cur:
            # Column sets follow HCB's db/schema.rb.
            cur.execute(
                "CREATE TABLE public.activities (id bigserial PRIMARY KEY, created_at timestamp NOT NULL, "
                "event_id bigint, key varchar, owner_id bigint, owner_type varchar, parameters text, "
                "recipient_id bigint, recipient_type varchar, trackable_id bigint, trackable_type varchar, "
                "updated_at timestamp NOT NULL)"
            )
            cur.execute(
                "INSERT INTO public.activities (created_at, updated_at, event_id, key, owner_id, "
                "owner_type, parameters, trackable_id, trackable_type) "
                "SELECT ts, ts, g % 50, 'hcb_code.update', g % 90, 'User', '--- fake: ' || g, g, 'HcbCode' "
                "FROM (SELECT g, timestamp '2024-05-21' + g * interval '1 minute' AS ts "
                f"FROM generate_series(1, {ACTIVITY_ROWS}) g) s"
            )
            cur.execute(
                "CREATE TABLE public.comments (id bigserial PRIMARY KEY, action integer NOT NULL DEFAULT 0, "
                "admin_only boolean NOT NULL DEFAULT false, commentable_id bigint, commentable_type varchar, "
                "content_ciphertext text, created_at timestamp NOT NULL, deleted_at timestamp, "
                "has_untracked_edit boolean NOT NULL DEFAULT false, updated_at timestamp NOT NULL, user_id bigint)"
            )
            cur.execute(
                "INSERT INTO public.comments (admin_only, commentable_id, commentable_type, "
                "content_ciphertext, created_at, updated_at, user_id) "
                "SELECT g % 3 = 0, g, 'HcbCode', 'fake-cipher-' || g, ts, ts, g % 40 "
                "FROM (SELECT g, timestamp '2024-01-01' + g * interval '1 hour' AS ts "
                "FROM generate_series(1, 1000) g) s"
            )
            cur.execute(
                "CREATE TABLE public.organizer_positions (id bigserial PRIMARY KEY, user_id bigint, "
                "event_id bigint, created_at timestamp NOT NULL, updated_at timestamp NOT NULL)"
            )
            cur.execute(
                "INSERT INTO public.organizer_positions (user_id, event_id, created_at, updated_at) "
                "SELECT g, g, now(), now() FROM generate_series(1, 10) g"
            )
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {SOURCE_ROLE}")
            cur.execute(f"GRANT SELECT ON public.organizer_positions TO {NO_GRANT_ROLE}, {COLUMN_GRANT_ROLE}")
            # The column-level grants HCB runs for the mirror's login.
            for table, columns in (("activities", ACTIVITY_COLUMNS), ("comments", COMMENT_COLUMNS)):
                cur.execute(
                    f"GRANT SELECT ({', '.join(columns)}) ON public.{table} TO {COLUMN_GRANT_ROLE}"
                )
        with closing(connect("warehouse")) as conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA base_hcb AUTHORIZATION {SYNC_ROLE}")
            # The reader's other schema, made by dbt in production.
            cur.execute(f"CREATE SCHEMA marts_hcb AUTHORIZATION {SYNC_ROLE}")
            reader = schema_reader.READERS["hcb_growth"]
            cur.execute(f"CREATE ROLE {reader.role} LOGIN NOINHERIT")
            cur.execute(schema_reader.render_grants_sql(reader))
        yield {"port": port, "sling": sling_bin, "connect": connect, "root": root}
    finally:
        subprocess.run([pg_ctl, "-D", str(pgdata), "-m", "immediate", "-w", "stop"], capture_output=True, check=False)


def _run_sling(
    cluster, *, with_override: bool = True, user: str = SOURCE_ROLE, config: dict | None = None,
) -> subprocess.CompletedProcess:
    # The real connection's settings, minus where it connects and how it logs in.
    settings = {
        k: v for k, v in dict(hcb_db_connection).items()
        if k not in {"name", "type", "host", "port", "database", "user", "password",
                     "ssh_tunnel", "ssh_private_key", "connection_string"} and v is not None
    }
    if not with_override:
        settings.pop("statement_timeout", None)
    source = {"type": "postgres", "host": "127.0.0.1", "port": cluster["port"],
              "database": "hcb_source", "user": user, "sslmode": "disable", **settings}
    target = {"type": "postgres", "host": "127.0.0.1", "port": cluster["port"],
              "database": "warehouse", "user": SYNC_ROLE, "sslmode": "disable"}
    if config is None:
        config = _shipped_config(STREAMS)
    path = cluster["root"] / "replication.yaml"
    path.write_text(yaml.safe_dump(config))
    env = dict(os.environ, HCB_DB=json.dumps(source), WAREHOUSE_DB=json.dumps(target),
               SLING_HOME_DIR=str(cluster["root"] / "sling-home"))
    return subprocess.run([cluster["sling"], "run", "-r", str(path)], env=env,
                          capture_output=True, text=True, timeout=600, check=False)


def _columns(cur, table: str) -> list[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'base_hcb' AND table_name = %s ORDER BY ordinal_position",
        (table,),
    )
    return [r[0] for r in cur.fetchall()]


@pytest.fixture(scope="module")
def first_load(cluster):
    without = _run_sling(cluster, with_override=False)
    with_override = _run_sling(cluster, with_override=True)
    return without, with_override


def test_first_load_is_cancelled_by_the_role_timeout_without_the_override(first_load):
    without, _ = first_load
    assert without.returncode != 0
    assert "statement timeout" in without.stdout + without.stderr


def test_first_load_finishes_with_the_connection_override(cluster, first_load):
    _, done = first_load
    assert done.returncode == 0, (done.stdout + done.stderr)[-2000:]
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM base_hcb.activities")
        assert cur.fetchone()[0] == ACTIVITY_ROWS
        cur.execute("SELECT count(*), count(*) FILTER (WHERE admin_only) FROM base_hcb.comments")
        assert cur.fetchone() == (1000, 333)


def test_only_metadata_columns_land_in_the_warehouse(cluster, first_load):
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        assert _columns(cur, "activities") == ACTIVITY_COLUMNS
        assert _columns(cur, "comments") == COMMENT_COLUMNS


def test_second_run_copies_only_changed_rows(cluster, first_load):
    with closing(cluster["connect"]("hcb_source")) as conn, conn.cursor() as cur:
        cur.execute("UPDATE public.activities SET key = 'fake.changed', updated_at = '2030-01-01' WHERE id <= 3")
        cur.execute("INSERT INTO public.activities (created_at, updated_at, key) VALUES (now(), '2030-01-01', 'fake.new')")
        cur.execute("UPDATE public.comments SET admin_only = NOT admin_only, updated_at = '2030-01-01' WHERE id = 1")
    run = _run_sling(cluster, with_override=True)
    assert run.returncode == 0, (run.stdout + run.stderr)[-2000:]
    output = run.stdout + run.stderr
    assert 'inserted 4 rows into "base_hcb"."activities"' in output
    assert 'inserted 1 rows into "base_hcb"."comments"' in output
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*), count(*) FILTER (WHERE key = 'fake.changed') FROM base_hcb.activities")
        assert cur.fetchone() == (ACTIVITY_ROWS + 1, 3)
        cur.execute("SELECT admin_only FROM base_hcb.comments WHERE id = 1")
        assert cur.fetchone() == (True,)


def test_hcb_growth_reader_can_read_the_tables_sling_created(cluster, first_load):
    role = schema_reader.READERS["hcb_growth"].role
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        for table in ("base_hcb.activities", "base_hcb.comments"):
            cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", (role, table))
            assert cur.fetchone() == (True,), table



def test_without_select_the_streams_are_refused(cluster):
    run = _run_sling(cluster, user=NO_GRANT_ROLE, config=_shipped_config([*STREAMS, OTHER_STREAM]))
    assert run.returncode != 0
    assert "permission denied for table activities" in run.stdout + run.stderr
    assert "permission denied for table comments" in run.stdout + run.stderr


def test_column_grants_hide_the_left_out_columns(cluster):
    with closing(cluster["connect"]("hcb_source", COLUMN_GRANT_ROLE)) as conn, conn.cursor() as cur:
        for sql in ("SELECT parameters FROM public.activities LIMIT 1",
                    "SELECT content_ciphertext FROM public.comments LIMIT 1",
                    "SELECT * FROM public.activities LIMIT 1"):
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                cur.execute(sql)


def test_column_level_grants_are_enough_for_the_shipped_config(cluster):
    # A first load into its own schema, so it does not depend on the other tests.
    config = _shipped_config([*STREAMS, OTHER_STREAM])
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA hcb_columns AUTHORIZATION " + SYNC_ROLE)
    config["defaults"]["object"] = "hcb_columns.{stream_table}"
    run = _run_sling(cluster, user=COLUMN_GRANT_ROLE, config=config)
    output = run.stdout + run.stderr
    assert run.returncode == 0, output[-2000:]
    assert "permission denied" not in output
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM hcb_columns.activities")
        assert cur.fetchone()[0] >= ACTIVITY_ROWS
        cur.execute("SELECT count(*) FROM hcb_columns.comments")
        assert cur.fetchone() == (1000,)
        cur.execute("SELECT count(*) FROM hcb_columns.organizer_positions")
        assert cur.fetchone() == (10,)
        cur.execute(
            "SELECT table_name, column_name FROM information_schema.columns "
            "WHERE table_schema = 'hcb_columns' AND column_name IN ('parameters', 'content_ciphertext')"
        )
        assert cur.fetchall() == []
