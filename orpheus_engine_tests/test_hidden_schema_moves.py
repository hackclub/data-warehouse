"""
Sync state and credentials move into the hidden ops and private schemas.

- base_quickbooks._qbo_oauth -> private.quickbooks_oauth (QuickBooks sync)
- base_slack._audit_logs_sync_state -> ops.slack_audit_logs_sync_state (Slack audit logs)

Each sync moves its own table the first time the new code runs, with ALTER TABLE
... SET SCHEMA, so the stored refresh token and the backfill flag move with it and
the deploy needs no manual step. These tests run the moves against a throwaway
local Postgres (skipped when initdb/pg_ctl are not installed).
"""

from __future__ import annotations

from contextlib import closing

import psycopg2
import pytest

from orpheus_engine.defs.quickbooks_online import definitions as qbo
from orpheus_engine.defs.slack import definitions as slack_defs
from orpheus_engine_tests.test_dlt_lock_safe_replace import (  # noqa: F401 - pytest fixture
    _connect,
    _rows,
    pg_url,
)


def _tx(url):
    conn = psycopg2.connect(url)
    conn.autocommit = False
    return conn


@pytest.fixture
def clean(pg_url):
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS base_quickbooks CASCADE")
        cur.execute("DROP SCHEMA IF EXISTS private CASCADE")
        cur.execute("DROP SCHEMA IF EXISTS base_slack CASCADE")
        cur.execute("DROP SCHEMA IF EXISTS ops CASCADE")
    return pg_url


def _make_legacy_qbo(url, token="legacy-token", updated="2026-12-01 00:00:00+00"):
    with closing(_connect(url)) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_quickbooks")
        cur.execute(
            "CREATE TABLE base_quickbooks._qbo_oauth (client_id text PRIMARY KEY, "
            "refresh_token text NOT NULL, updated_at timestamptz NOT NULL)"
        )
        cur.execute("ALTER TABLE base_quickbooks._qbo_oauth ENABLE ROW LEVEL SECURITY")
        cur.execute(
            "INSERT INTO base_quickbooks._qbo_oauth VALUES ('client', %s, %s)", (token, updated)
        )


def test_qbo_token_table_moves_with_its_row(clean):
    _make_legacy_qbo(clean)
    conn = _tx(clean)
    try:
        qbo.ensure_schema_and_tables(conn)
    finally:
        conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT to_regclass('base_quickbooks._qbo_oauth')") == [(None,)]
        assert _rows(cur, "SELECT client_id, refresh_token FROM private.quickbooks_oauth") == [
            ("client", "legacy-token")
        ]
        assert _rows(
            cur, "SELECT relrowsecurity FROM pg_class WHERE oid = 'private.quickbooks_oauth'::regclass"
        ) == [(True,)]
        assert _rows(cur, "SELECT to_regclass('private.quickbooks_oauth_pkey') IS NOT NULL") == [(True,)]
        # The entity tables still live in quickbooks.
        assert _rows(cur, "SELECT to_regclass('base_quickbooks.invoices') IS NOT NULL") == [(True,)]


def test_qbo_move_is_idempotent(clean):
    _make_legacy_qbo(clean)
    for _ in range(3):
        conn = _tx(clean)
        try:
            qbo.ensure_schema_and_tables(conn)
        finally:
            conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT count(*) FROM private.quickbooks_oauth") == [(1,)]


def test_qbo_fresh_install_creates_only_the_private_table(clean):
    conn = _tx(clean)
    try:
        qbo.ensure_schema_and_tables(conn)
    finally:
        conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT to_regclass('base_quickbooks._qbo_oauth')") == [(None,)]
        assert _rows(cur, "SELECT to_regclass('private.quickbooks_oauth') IS NOT NULL") == [(True,)]


def test_qbo_failed_move_leaves_the_old_table(clean, monkeypatch):
    _make_legacy_qbo(clean)
    real = qbo.move_legacy_token_table

    def failing(cur):
        real(cur)
        raise RuntimeError("boom after the move")

    monkeypatch.setattr(qbo, "move_legacy_token_table", failing)
    conn = _tx(clean)
    try:
        with pytest.raises(RuntimeError):
            qbo.ensure_schema_and_tables(conn)
        conn.rollback()
    finally:
        conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT refresh_token FROM base_quickbooks._qbo_oauth") == [("legacy-token",)]
        assert _rows(cur, "SELECT to_regclass('private.quickbooks_oauth')") == [(None,)]


def test_stored_tokens_read_both_tables_newest_first(clean):
    """An older deploy re-created the legacy table after the move: no token is lost."""
    conn = _tx(clean)
    try:
        qbo.ensure_schema_and_tables(conn)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO private.quickbooks_oauth VALUES ('client', 'new-token', '2026-12-09 00:00+00')"
            )
        conn.commit()
    finally:
        conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        cur.execute(
            "CREATE TABLE base_quickbooks._qbo_oauth (client_id text PRIMARY KEY, "
            "refresh_token text NOT NULL, updated_at timestamptz NOT NULL)"
        )
        cur.execute(
            "INSERT INTO base_quickbooks._qbo_oauth VALUES ('client', 'rotated-by-old-code', '2026-12-10 00:00+00')"
        )
    with closing(_connect(clean)) as conn:
        tokens = qbo.stored_refresh_tokens(conn, "client")
        assert tokens == [("stored-legacy", "rotated-by-old-code"), ("stored", "new-token")]
        assert qbo.stored_refresh_tokens(conn, "other-client") == []
    # Both exist, so the move does nothing and never overwrites the new table.
    conn = _tx(clean)
    try:
        qbo.ensure_schema_and_tables(conn)
    finally:
        conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT refresh_token FROM private.quickbooks_oauth") == [("new-token",)]


def test_candidate_tokens_skip_duplicates_and_end_with_env_seed(clean, monkeypatch):
    _make_legacy_qbo(clean, token="same-token")
    conn = _tx(clean)
    try:
        qbo.ensure_schema_and_tables(conn)
    finally:
        conn.close()
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", clean)
    monkeypatch.setenv("QBO_CLIENT_ID", "client")
    monkeypatch.setenv("QBO_CLIENT_SECRET", "secret")
    monkeypatch.setenv("QBO_REFRESH_TOKEN", "same-token")
    manager = qbo.TokenManager(log=None)
    assert list(manager._candidate_refresh_tokens()) == [("stored", "same-token")]
    monkeypatch.setenv("QBO_REFRESH_TOKEN", "seed-token")
    assert list(manager._candidate_refresh_tokens()) == [
        ("stored", "same-token"), ("env-seed", "seed-token"),
    ]


# --- Slack audit-log sync state ----------------------------------------------------


def test_slack_sync_state_moves_with_its_rows(clean):
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_slack")
        cur.execute(
            "CREATE TABLE base_slack._audit_logs_sync_state (key TEXT PRIMARY KEY, value TEXT NOT NULL, "
            "updated_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )
        cur.execute("INSERT INTO base_slack._audit_logs_sync_state (key, value) VALUES ('backfill_complete', 'true')")
    for _ in range(2):  # idempotent
        conn = _tx(clean)
        try:
            with conn.cursor() as cur:
                slack_defs.ensure_audit_logs_sync_state_table(cur)
            conn.commit()
        finally:
            conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT to_regclass('base_slack._audit_logs_sync_state')") == [(None,)]
        assert _rows(cur, f"SELECT key, value FROM {slack_defs.AUDIT_LOGS_SYNC_STATE_TABLE}") == [
            ("backfill_complete", "true")
        ]
        assert slack_defs.AUDIT_LOGS_SYNC_STATE_TABLE == "ops.slack_audit_logs_sync_state"
        assert _rows(
            cur, "SELECT to_regclass('ops.slack_audit_logs_sync_state_pkey') IS NOT NULL"
        ) == [(True,)]


def test_slack_sync_state_fresh_install(clean):
    conn = _tx(clean)
    try:
        with conn.cursor() as cur:
            slack_defs.ensure_audit_logs_sync_state_table(cur)
        conn.commit()
    finally:
        conn.close()
    with closing(_connect(clean)) as conn, conn.cursor() as cur:
        assert _rows(cur, "SELECT count(*) FROM ops.slack_audit_logs_sync_state") == [(0,)]
        assert _rows(cur, "SELECT to_regclass('base_slack._audit_logs_sync_state')") == [(None,)]
