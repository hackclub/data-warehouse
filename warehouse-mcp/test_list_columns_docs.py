"""list_columns prints the warehouse's table and column documentation.

The comments come from orpheus_engine_dbt/macros/warehouse_docs.sql. A documented
table gets its comment under the header and a Comment column, uncut; an undocumented
one keeps the four-column layout. test_db.py checks the database side.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

import db as warehouse_db  # noqa: E402
import server as mcp_server  # noqa: E402


def _column(name, data_type="integer", comment=None):
    return {
        "column_name": name,
        "data_type": data_type,
        "is_nullable": "YES",
        "column_default": None,
        "character_maximum_length": None,
        "column_comment": comment,
    }


def _call(monkeypatch, result):
    fake = MagicMock()
    fake.list_columns = AsyncMock(return_value=result)
    monkeypatch.setattr(mcp_server, "get_database", lambda: fake)
    out = asyncio.run(
        mcp_server.call_tool("list_columns", {"schema_name": "marts_hcb", "table_name": "ledger"})
    )
    return out[0].text


def test_documented_table_shows_its_comment_and_a_comment_column(monkeypatch):
    result = warehouse_db.ColumnListResult(
        [
            _column("transaction_id", "bigint"),
            _column("display_memo", "text", "What HCB shows | use this.\nThere is no memo column."),
        ],
        2,
        table_comment="Every HCB transaction mapped to an org.",
    )
    text = _call(monkeypatch, result)
    lines = text.splitlines()
    assert lines[0] == "Columns for marts_hcb.ledger (1-2 of 2):"
    assert lines[1] == "Every HCB transaction mapped to an org."
    assert "| Column | Type | Nullable | Default | Comment |" in lines
    # One line per column: newlines folded, pipes escaped for the Markdown table.
    assert "| display_memo | text | YES |  | What HCB shows \\| use this. There is no memo column. |" in lines
    assert "| transaction_id | bigint | YES |  |  |" in lines


def test_undocumented_table_keeps_the_four_column_layout(monkeypatch):
    result = warehouse_db.ColumnListResult([_column("id")], 1)
    text = _call(monkeypatch, result)
    assert "| Column | Type | Nullable | Default |" in text.splitlines()
    assert "Comment" not in text
    assert text.splitlines()[1] == ""


def test_long_column_comments_are_not_cut(monkeypatch):
    long_comment = "Signed amount in cents. " * 10 + "TRAP: the end of a comment matters."
    result = warehouse_db.ColumnListResult([_column("amount_cents", "bigint", long_comment)], 1)
    text = _call(monkeypatch, result)
    assert "TRAP: the end of a comment matters. |" in text
