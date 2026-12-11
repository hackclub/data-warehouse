"""DuckLake keeps the warehouse's marts_* names after the derived layer.

The DuckLake sync copies tables, so dbt's tables arrive as derived_<domain>.*;
publish_mart_views_ducklake gives the lake a marts_<domain> view of each, in
place of the marts_* copy an earlier sync made. Runs on a local DuckLake
catalog (skipped when the ducklake extension cannot load) and a throwaway
Postgres.
"""

from __future__ import annotations

from contextlib import closing

import duckdb
import pytest

from orpheus_engine.defs.ducklake import definitions as ducklake
from orpheus_engine_tests.test_dlt_lock_safe_replace import _connect, pg_url  # noqa: F401


def _lake(tmp_path, alias="ducklake"):
    conn = duckdb.connect()
    try:
        conn.execute("LOAD ducklake")
    except Exception:
        try:
            conn.execute("INSTALL ducklake")
            conn.execute("LOAD ducklake")
        except Exception as exc:  # offline CI without the extension cached
            pytest.skip(f"ducklake extension unavailable: {exc}")
    (tmp_path / "data").mkdir(exist_ok=True)
    conn.execute(f"ATTACH 'ducklake:{tmp_path / 'meta.ducklake'}' AS {alias} (DATA_PATH '{tmp_path / 'data'}')")
    return conn


def test_marts_copies_become_views_of_the_derived_tables(tmp_path):
    conn = _lake(tmp_path)
    conn.execute('CREATE SCHEMA ducklake.derived_hcb; CREATE SCHEMA ducklake.marts_hcb')
    conn.execute("CREATE TABLE ducklake.derived_hcb.ledger AS SELECT range AS id FROM range(3)")
    # The copy an earlier sync made of marts_hcb.ledger when it was a table.
    conn.execute("CREATE TABLE ducklake.marts_hcb.ledger AS SELECT 99 AS id")
    views = [("marts_hcb", "ledger", "derived_hcb"), ("marts_unified", "events", "derived_unified")]
    for _ in range(2):  # running again changes nothing
        result = ducklake.publish_mart_views_ducklake(conn, views)
        assert result == {"published": 1, "missing": ["derived_unified.events"], "failed": []}
    assert conn.execute(
        "SELECT table_type FROM information_schema.tables WHERE table_catalog = 'ducklake' "
        "AND table_schema = 'marts_hcb' AND table_name = 'ledger'"
    ).fetchall() == [("VIEW",)]
    assert conn.execute("SELECT id FROM ducklake.marts_hcb.ledger ORDER BY id").fetchall() == [(0,), (1,), (2,)]
    conn.close()

    # A reader that attaches the lake under another name reads the view too.
    reader = _lake(tmp_path, alias="lake")
    assert reader.execute("SELECT count(*) FROM lake.marts_hcb.ledger").fetchall() == [(3,)]
    reader.close()


def test_mart_views_sql_finds_only_marts_views_over_derived_tables(pg_url):
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("""
            DROP SCHEMA IF EXISTS derived_hcb, marts_hcb, marts_ops, marts_unified CASCADE;
            CREATE SCHEMA derived_hcb; CREATE SCHEMA marts_hcb; CREATE SCHEMA marts_ops; CREATE SCHEMA marts_unified;
            CREATE TABLE derived_hcb.ledger (id int);
            CREATE VIEW marts_hcb.ledger WITH (security_invoker = true) AS SELECT * FROM derived_hcb.ledger;
            CREATE VIEW marts_hcb.handmade AS SELECT 1 AS one;
            CREATE VIEW marts_ops.mirror_freshness AS SELECT 1 AS one;
            CREATE TABLE marts_unified.events (id int);
        """)
        assert ducklake.get_mart_views(conn) == [("marts_hcb", "ledger", "derived_hcb")]
        cur.execute("DROP SCHEMA derived_hcb, marts_hcb, marts_ops, marts_unified CASCADE")
