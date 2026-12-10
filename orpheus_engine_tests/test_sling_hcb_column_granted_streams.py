"""HCB tables the mirror can read column by column: lost receipt statements, admin
ledger audits, their tasks, and invoice sponsors.

HCB grants the mirror's login SELECT on an allowlist of columns of each table, not on
the table, so a column HCB adds later stays unreadable until HCB grants it. A
`SELECT *` (or a `-col` exclusion list, which Sling expands to every other column)
would then be refused and stop the whole HCB mirror, so every stream must name its
columns.

Config tests: each stream selects exactly the granted columns, names them (no
exclusions, no SQL), leaves out the free text and personal columns, and syncs in the
right mode (sponsors has no granted updated_at, so it is reloaded in full).

End-to-end test (skipped without initdb/pg_ctl or the Sling binary): the shipped
streams run through Sling against a throwaway loopback Postgres. The source login
has only the column grants HCB gave, so `SELECT *` is refused on any table with an
ungranted column. Every value that must stay on the source is planted in it, and
none reaches the warehouse. A second run after HCB adds an ungranted column still
succeeds, picks up changed rows, and drops a deleted sponsor. The HCB growth app's
reader can read the new tables. All data is fake.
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

from orpheus_engine.defs.sling._helpers import _replication_index_specs
from orpheus_engine.defs.sling.assets import hcb_db_connection, hcb_replication_config
from scripts import provision_warehouse_schema_reader as schema_reader

# The columns HCB granted to the mirror's login (2026-12-09), in stream order.
GRANTED_COLUMNS = {
    "public.lost_receipt_statements": [
        "id", "receipt_id", "submitter_id", "total_amount_cents", "confirmed_at",
        "created_at", "updated_at",
    ],
    "public.admin_ledger_audits": ["id", "start", "created_at", "updated_at"],
    "public.admin_ledger_audit_tasks": [
        "id", "admin_ledger_audit_id", "hcb_code_id", "ledger_item_id", "reviewer_id",
        "status", "created_at", "updated_at",
    ],
    "public.sponsors": ["id", "event_id"],
}
INCREMENTAL = ["public.lost_receipt_statements", "public.admin_ledger_audits", "public.admin_ledger_audit_tasks"]
FULL_REFRESH = ["public.sponsors"]

# Source columns HCB did not grant (from HCB's schema). None may be selected.
UNGRANTED_COLUMNS = {
    "public.lost_receipt_statements": ["merchant", "date", "purpose", "signer_name"],
    "public.admin_ledger_audits": [],
    "public.admin_ledger_audit_tasks": [],
    "public.sponsors": [
        "name", "contact_email", "address_line1", "address_line2", "address_city",
        "address_state", "address_postal_code", "address_country", "stripe_customer_id",
        "slug", "created_at", "updated_at",
    ],
}


def _effective(stream: str) -> dict:
    return {**hcb_replication_config["defaults"], **(hcb_replication_config["streams"][stream] or {})}


def _shipped_config(streams) -> dict:
    config = copy.deepcopy(hcb_replication_config)
    config["streams"] = {k: v for k, v in config["streams"].items() if k in streams}
    return config


# --- Config ---


@pytest.mark.parametrize("stream,columns", GRANTED_COLUMNS.items())
def test_stream_selects_exactly_the_granted_columns(stream, columns):
    assert _effective(stream)["select"] == columns


@pytest.mark.parametrize("stream", GRANTED_COLUMNS)
def test_stream_names_every_column(stream):
    options = _effective(stream)
    select = options["select"]
    # "*" or a "-col" exclusion would read columns HCB has not granted.
    assert not any(c == "*" or c.startswith("-") for c in select)
    assert len(set(select)) == len(select)
    assert "sql" not in options


@pytest.mark.parametrize("stream", GRANTED_COLUMNS)
def test_stream_leaves_out_ungranted_columns(stream):
    assert set(_effective(stream)["select"]).isdisjoint(UNGRANTED_COLUMNS[stream])


@pytest.mark.parametrize("stream", INCREMENTAL)
def test_dated_streams_are_incremental_on_updated_at(stream):
    options = _effective(stream)
    assert options["mode"] == "incremental"
    assert options["primary_key"] == ["id"]
    assert options["update_key"] == "updated_at"
    assert options["update_key"] in options["select"]
    assert options["object"] == "base_hcb.{stream_table}"
    assert not options.get("disabled")


def test_sponsors_is_reloaded_in_full():
    # No updated_at is granted, so an incremental stream could not see an edited
    # event_id or a deleted sponsor. The table is small: two integer columns.
    options = _effective("public.sponsors")
    assert options["mode"] == "full-refresh"
    assert options["object"] == "base_hcb.{stream_table}"
    assert not options.get("disabled")


def test_mirror_indexes_the_incremental_streams():
    specs = set(_replication_index_specs(hcb_replication_config))
    for stream in INCREMENTAL:
        table = stream.split(".", 1)[1]
        assert ("base_hcb", table, ("id",)) in specs
        assert ("base_hcb", table, ("updated_at",)) in specs
    assert not any(table == "sponsors" for _, table, _ in specs)


def test_dbt_sources_list_the_new_tables():
    path = Path(__file__).resolve().parents[1] / "orpheus_engine_dbt" / "models" / "sources" / "hcb.yml"
    (source,) = yaml.safe_load(path.read_text())["sources"]
    names = {t["name"] for t in source["tables"]}
    assert {s.split(".", 1)[1] for s in GRANTED_COLUMNS} <= names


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


SOURCE_ROLE = "fake_hcb_column_reader"  # only HCB's column grants, as in production
SYNC_ROLE = "hc_warehouse_dagster"
PLANTED = "fake-secret"  # every value that must stay on the source contains this
TS = "timestamp(6) without time zone"

SOURCE_DDL = [
    f"""CREATE TABLE public.lost_receipt_statements (
        id bigserial PRIMARY KEY, receipt_id bigint, submitter_id bigint,
        merchant varchar NOT NULL, date date NOT NULL, purpose text NOT NULL,
        total_amount_cents bigint NOT NULL, signer_name varchar NOT NULL,
        confirmed_at {TS} NOT NULL, created_at {TS} NOT NULL, updated_at {TS} NOT NULL)""",
    f"""CREATE TABLE public.admin_ledger_audits (
        id bigserial PRIMARY KEY, start date, created_at {TS} NOT NULL, updated_at {TS} NOT NULL)""",
    f"""CREATE TABLE public.admin_ledger_audit_tasks (
        id bigserial PRIMARY KEY, hcb_code_id bigint, admin_ledger_audit_id bigint,
        reviewer_id bigint, status varchar, created_at {TS} NOT NULL,
        updated_at {TS} NOT NULL, ledger_item_id bigint)""",
    """CREATE TABLE public.sponsors (
        id bigserial PRIMARY KEY, event_id bigint, name text, contact_email text,
        address_line1 text, address_line2 text, address_city text, address_state text,
        address_postal_code text, stripe_customer_id text,
        created_at timestamp NOT NULL, updated_at timestamp NOT NULL, slug text,
        address_country text)""",
]


def _seed(cur) -> None:
    p = PLANTED
    cur.execute(
        "INSERT INTO public.lost_receipt_statements (receipt_id, submitter_id, merchant, date, purpose, "
        "total_amount_cents, signer_name, confirmed_at, created_at, updated_at) "
        f"SELECT g, g + 100, '{p} merchant ' || g, date '2026-12-01', '{p} purpose ' || g, g * 250, "
        f"'{p} signer ' || g, now(), now(), now() FROM generate_series(1, 12) g"
    )
    cur.execute(
        "INSERT INTO public.admin_ledger_audits (start, created_at, updated_at) "
        "SELECT date '2026-01-05' + g * 7, now(), now() FROM generate_series(1, 5) g"
    )
    cur.execute(
        "INSERT INTO public.admin_ledger_audit_tasks (hcb_code_id, admin_ledger_audit_id, reviewer_id, "
        "status, created_at, updated_at, ledger_item_id) "
        "SELECT g, 1 + g % 5, 7, 'pending', now(), now(), g + 1000 FROM generate_series(1, 30) g"
    )
    cur.execute(
        "INSERT INTO public.sponsors (event_id, name, contact_email, address_line1, address_line2, "
        "address_city, address_state, address_postal_code, stripe_customer_id, created_at, updated_at, "
        "slug, address_country) "
        f"SELECT g % 4, '{p} name ' || g, '{p}' || g || '@example.org', '{p} line1', '{p} line2', "
        f"'{p} city', '{p} state', '{p} zip', '{p} cus_' || g, now(), now(), '{p}-slug-' || g, '{p} country' "
        "FROM generate_series(1, 9) g"
    )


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
            cur.execute(f"CREATE ROLE {SYNC_ROLE} LOGIN")
        with closing(connect("hcb_source")) as conn, conn.cursor() as cur:
            for ddl in SOURCE_DDL:
                cur.execute(ddl)
            _seed(cur)
            for stream, columns in GRANTED_COLUMNS.items():
                cols = ", ".join(f'"{c}"' for c in columns)
                cur.execute(f"GRANT SELECT ({cols}) ON {stream} TO {SOURCE_ROLE}")
        with closing(connect("warehouse")) as conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA base_hcb AUTHORIZATION {SYNC_ROLE}")
            cur.execute(f"CREATE SCHEMA marts_hcb AUTHORIZATION {SYNC_ROLE}")
            reader = schema_reader.READERS["hcb_growth"]
            cur.execute(f"CREATE ROLE {reader.role} LOGIN NOINHERIT")
            cur.execute(schema_reader.render_grants_sql(reader))
        yield {"port": port, "sling": sling_bin, "connect": connect, "root": root}
    finally:
        subprocess.run([pg_ctl, "-D", str(pgdata), "-m", "immediate", "-w", "stop"], capture_output=True, check=False)


def _run_sling(cluster) -> subprocess.CompletedProcess:
    settings = {
        k: v for k, v in dict(hcb_db_connection).items()
        if k not in {"name", "type", "host", "port", "database", "user", "password",
                     "ssh_tunnel", "ssh_private_key", "connection_string"} and v is not None
    }
    source = {"type": "postgres", "host": "127.0.0.1", "port": cluster["port"],
              "database": "hcb_source", "user": SOURCE_ROLE, "sslmode": "disable", **settings}
    target = {"type": "postgres", "host": "127.0.0.1", "port": cluster["port"],
              "database": "warehouse", "user": SYNC_ROLE, "sslmode": "disable"}
    path = cluster["root"] / "replication.yaml"
    path.write_text(yaml.safe_dump(_shipped_config(GRANTED_COLUMNS)))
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


def _count(cur, table: str) -> int:
    cur.execute(f"SELECT count(*) FROM base_hcb.{table}")
    return cur.fetchone()[0]


@pytest.fixture(scope="module")
def first_load(cluster):
    run = _run_sling(cluster)
    assert run.returncode == 0, (run.stdout + run.stderr)[-3000:]
    return run


def _select_star_refused(cluster, stream: str) -> bool:
    with closing(cluster["connect"]("hcb_source", SOURCE_ROLE)) as conn, conn.cursor() as cur:
        try:
            cur.execute(f"SELECT * FROM {stream} LIMIT 1")
        except psycopg2.errors.InsufficientPrivilege:
            return True
    return False


@pytest.mark.parametrize("stream", [s for s, cols in UNGRANTED_COLUMNS.items() if cols])
def test_source_login_cannot_select_star(cluster, stream):
    # The audit tables have every current column granted, so `SELECT *` works on
    # them only until HCB adds a column (see the last test).
    assert _select_star_refused(cluster, stream)


def test_only_the_granted_columns_land(cluster, first_load):
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        for stream, columns in GRANTED_COLUMNS.items():
            assert _columns(cur, stream.split(".", 1)[1]) == columns, stream
        assert _count(cur, "lost_receipt_statements") == 12
        assert _count(cur, "admin_ledger_audits") == 5
        assert _count(cur, "admin_ledger_audit_tasks") == 30
        assert _count(cur, "sponsors") == 9
        cur.execute("SELECT start FROM base_hcb.admin_ledger_audits ORDER BY id LIMIT 1")
        assert str(cur.fetchone()[0]).startswith("2026-01-12")


def test_no_planted_value_reaches_the_warehouse(cluster, first_load):
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        for stream in GRANTED_COLUMNS:
            table = stream.split(".", 1)[1]
            cur.execute(f"SELECT count(*) FROM base_hcb.{table} t WHERE t::text LIKE %s", (f"%{PLANTED}%",))
            assert cur.fetchone() == (0,), table


def test_hcb_growth_reader_can_read_the_new_tables(cluster, first_load):
    role = schema_reader.READERS["hcb_growth"].role
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        for stream in GRANTED_COLUMNS:
            table = f"base_hcb.{stream.split('.', 1)[1]}"
            cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", (role, table))
            assert cur.fetchone() == (True,), table


def test_new_ungranted_source_column_does_not_break_the_sync(cluster, first_load):
    """HCB adds a column it does not grant; the next run still succeeds without it."""
    with closing(cluster["connect"]("hcb_source")) as conn, conn.cursor() as cur:
        for stream in GRANTED_COLUMNS:
            cur.execute(f"ALTER TABLE {stream} ADD COLUMN new_secret text DEFAULT '{PLANTED} new'")
        cur.execute(
            "UPDATE public.admin_ledger_audit_tasks SET status = 'reviewed', reviewer_id = 8, "
            "updated_at = now() + interval '1 minute' WHERE id <= 3"
        )
        cur.execute(
            "INSERT INTO public.lost_receipt_statements (receipt_id, submitter_id, merchant, date, purpose, "
            "total_amount_cents, signer_name, confirmed_at, created_at, updated_at) VALUES "
            f"(99, 199, '{PLANTED} m', date '2026-12-09', '{PLANTED} p', 4200, '{PLANTED} s', now(), "
            "now() + interval '1 minute', now() + interval '1 minute')"
        )
        cur.execute("UPDATE public.sponsors SET event_id = 42 WHERE id = 1")
        cur.execute("DELETE FROM public.sponsors WHERE id = 2")
    for stream in GRANTED_COLUMNS:
        assert _select_star_refused(cluster, stream), stream
    run = _run_sling(cluster)
    output = run.stdout + run.stderr
    assert run.returncode == 0, output[-3000:]
    with closing(cluster["connect"]("warehouse")) as conn, conn.cursor() as cur:
        for stream, columns in GRANTED_COLUMNS.items():
            assert _columns(cur, stream.split(".", 1)[1]) == columns, stream
        cur.execute("SELECT count(*) FROM base_hcb.admin_ledger_audit_tasks WHERE status = 'reviewed' AND reviewer_id = 8")
        assert cur.fetchone() == (3,)
        assert _count(cur, "admin_ledger_audit_tasks") == 30
        assert _count(cur, "lost_receipt_statements") == 13
        cur.execute("SELECT id, event_id FROM base_hcb.sponsors WHERE id IN (1, 2) ORDER BY id")
        assert cur.fetchall() == [(1, 42)]
        assert _count(cur, "sponsors") == 8
        for stream in GRANTED_COLUMNS:
            table = stream.split(".", 1)[1]
            cur.execute(f"SELECT count(*) FROM base_hcb.{table} t WHERE t::text LIKE %s", (f"%{PLANTED}%",))
            assert cur.fetchone() == (0,), table
