"""Real-Postgres regression test for finance_2026_analytics/major_gifts.sql over base_finance_2026.major_gifts."""

from __future__ import annotations

from decimal import Decimal
import re
from pathlib import Path

from orpheus_engine_tests.test_warehouse_agent_login import server  # noqa: F401

MAJOR_GIFTS_SQL_PATH = (
    Path(__file__).resolve().parents[1]
    / "orpheus_engine_dbt"
    / "models"
    / "finance_2026_analytics"
    / "major_gifts.sql"
)


def _render_major_gifts_sql(table_ref: str) -> str:
    text = MAJOR_GIFTS_SQL_PATH.read_text()
    text = re.sub(r"\{\{\s*config\([\s\S]*?\)\s*\}\}", "", text, count=1)
    return text.replace("{{ source('finance_2026', 'major_gifts') }}", table_ref).strip()


def test_major_gifts_sql_parses_varchar_amounts_and_handles_tbd(server):
    """Non-numeric values like 'TBD' become NULL::numeric while keeping the row; SUM(amount) works."""
    query = _render_major_gifts_sql("test_finance.major_gifts_varchar")

    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS test_finance")
        cur.execute("DROP TABLE IF EXISTS test_finance.major_gifts_varchar")
        cur.execute(
            """
            CREATE TABLE test_finance.major_gifts_varchar (
                internal_name TEXT,
                amount TEXT,
                received_at TEXT,
                donor_origin TEXT,
                _synced_at TIMESTAMPTZ
            )
            """
        )
        cur.execute(
            """
            INSERT INTO test_finance.major_gifts_varchar VALUES
                ('Org A', '100000', '01/15/2026', 'US', NOW()),
                ('Org B', '$25,500.50', '02/01/26', 'US', NOW()),
                ('Org C', 'TBD', NULL, 'US', NOW()),
                ('Org D', '  ', '04/01/2026', 'US', NOW()),
                ('   ', '5000', '04/02/2026', 'US', NOW()),
                ('Org E', NULL, '04/03/2026', 'US', NOW())
            """
        )
        conn.commit()

        cur.execute(query)
        rows = {row[0]: (row[1], row[3]) for row in cur.fetchall()}
        cur.execute(f"SELECT donor, date FROM ({query}) q")
        dates = dict(cur.fetchall())

        # Verify downstream SUM(amount) compiles and computes accurately
        cur.execute(f"SELECT SUM(amount) FROM ({query}) q")
        total = cur.fetchone()[0]

    assert set(rows.keys()) == {"Org A", "Org B", "Org C"}
    assert rows["Org A"] == (Decimal("100000"), "Received")
    assert rows["Org B"] == (Decimal("25500.50"), "Received")
    assert rows["Org C"] == (None, "Awaiting Receipt")
    assert dates["Org A"].isoformat() == "2026-01-15" and dates["Org B"].isoformat() == "2026-02-01"
    assert dates["Org C"] is None  # awaiting receipt: no received date
    assert total == Decimal("125500.50")


def test_major_gifts_sql_works_when_source_amount_is_numeric(server):
    """Model still compiles and runs if the source column reverts from varchar to numeric."""
    query = _render_major_gifts_sql("test_finance.major_gifts_numeric")

    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS test_finance")
        cur.execute("DROP TABLE IF EXISTS test_finance.major_gifts_numeric")
        cur.execute(
            """
            CREATE TABLE test_finance.major_gifts_numeric (
                internal_name TEXT,
                amount NUMERIC,
                received_at TEXT,
                donor_origin TEXT,
                _synced_at TIMESTAMPTZ
            )
            """
        )
        cur.execute(
            """
            INSERT INTO test_finance.major_gifts_numeric VALUES
                ('Org A', 50000, '01/15/2026', 'US', NOW()),
                ('Org B', 1234.5, '02/15/2026', 'US', NOW()),
                ('Org C', NULL, '03/15/2026', 'US', NOW())
            """
        )
        conn.commit()

        cur.execute(f"SELECT SUM(amount) FROM ({query}) q")
        total = cur.fetchone()[0]

    assert total == Decimal("51234.5")
