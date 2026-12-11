"""Real-Postgres test for hackatime_analytics/hackatime_users.sql.

Dashboards (Metabase) read this model for Hackatime sign-ups and the Slack ID to
Hackatime user mapping, because their logins cannot read base_hackatime. The
model must pass through only the three columns below, never a token, email or
address column of the raw users table.
"""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

from orpheus_engine_tests.test_warehouse_agent_login import server  # noqa: F401

MODEL = (
    Path(__file__).resolve().parents[1]
    / "orpheus_engine_dbt"
    / "models"
    / "hackatime_analytics"
    / "hackatime_users.sql"
)


def _render() -> str:
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", MODEL.read_text(), flags=re.DOTALL)
    return sql.replace("{{ source('hackatime_raw', 'users') }}", "test_hu.users").strip()


def test_model_is_a_hackatime_analytics_table():
    config = re.search(r"\{\{\s*config\((.*?)\)\s*\}\}", MODEL.read_text(), flags=re.DOTALL)
    assert config, "model must set its config"
    assert "schema='hackatime_analytics'" in config.group(1)
    assert "materialized='table'" in config.group(1)


def test_only_id_slack_id_and_sign_up_time_leave_the_raw_table(server):
    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS test_hu CASCADE")
        cur.execute("CREATE SCHEMA test_hu")
        cur.execute(
            """
            CREATE TABLE test_hu.users (
                id bigint, slack_uid text, created_at timestamp,
                username text, github_access_token text, email text
            )
            """
        )
        cur.execute(
            """
            INSERT INTO test_hu.users VALUES
                (1, 'U001', '2026-01-02 03:04:05', 'one', 'secret-token-1', 'a@example.com'),
                (2, NULL,   '2026-02-03 04:05:06', 'two', NULL, NULL)
            """
        )
        cur.execute(f"SELECT * FROM ({_render()}) m ORDER BY hackatime_user_id")
        columns = [d.name for d in cur.description]
        rows = cur.fetchall()
        cur.execute("DROP SCHEMA test_hu CASCADE")

    assert columns == ["hackatime_user_id", "slack_uid", "created_at"]
    assert rows == [
        (1, "U001", datetime(2026, 1, 2, 3, 4, 5)),
        (2, None, datetime(2026, 2, 3, 4, 5, 6)),
    ]
