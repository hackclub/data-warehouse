"""Orchard tables that only gain columns keep syncing their approved columns.

The new columns are withheld until a review approves them, the table stays in
the review queue meanwhile, and any other drift (removed, renamed or retyped
columns) still pauses the table.

Strictly synthetic fixtures (public repo: no real hostnames, emails, or credentials).
"""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

import psycopg2
import pytest

from orpheus_engine_tests import local_postgres

from orpheus_engine.defs.orchard_sync.approvals import (
    STATUS_DRIFT_PAUSED,
    STATUS_ERROR,
    STATUS_SYNCING,
    TableStatusRecord,
    additive_drift_new_columns,
    apply_approval_spec,
    drift_detected_since,
    ensure_approvals_schema,
    format_pending_columns_reason,
    load_table_statuses,
)
from orpheus_engine.defs.orchard_sync.catalog import (
    CATALOG_EVENTS_TABLE,
    CatalogDatabaseInfo,
    apply_database_catalog_snapshot,
    ensure_catalog_schema,
    load_pending_reviews,
)
from orpheus_engine.defs.orchard_sync.config import (
    OrchardSyncTarget,
    SyncSettings,
    generate_encryption_key,
)
from orpheus_engine.defs.orchard_sync.engine import (
    DRIFT_BANNER_PREFIX,
    orchard_table_comment,
    sync_target,
)
from orpheus_engine.defs.orchard_sync.introspect import (
    compute_table_schema_fingerprint,
    introspect_database_columns,
)
from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema, upsert_sync_target


# ---------------------------------------------------------------------------
# Pure unit tests
# ---------------------------------------------------------------------------

_APPROVED_LIVE = {"id": "bigint", "email": "text", "secret": "text", "amount": "numeric(10,2)"}
_RULES = {
    "id": {"action": "include", "pg_type": "bigint"},
    "email": {"action": "redact_regex", "pg_type": "text", "rules": []},
    "secret": {"action": "exclude", "pg_type": "text"},
    "amount": {"action": "include", "pg_type": "numeric(10,2)"},
}
_FP = compute_table_schema_fingerprint(_APPROVED_LIVE.items())


def test_additive_drift_returns_sorted_new_columns():
    live = {**_APPROVED_LIVE, "zeta": "text", "alpha": "jsonb"}
    assert additive_drift_new_columns(_RULES, _FP, live) == ("alpha", "zeta")


def test_additive_drift_ignores_type_spelling_differences():
    live = {"id": "BIGINT", "email": " text ", "secret": "text", "amount": "NUMERIC(10,2)", "extra": "text"}
    assert additive_drift_new_columns(_RULES, _FP, live) == ("extra",)


@pytest.mark.parametrize(
    "live",
    [
        pytest.param(dict(_APPROVED_LIVE), id="no-change"),
        pytest.param({k: v for k, v in _APPROVED_LIVE.items() if k != "secret"}, id="dropped-excluded-column"),
        pytest.param(
            {**{k: v for k, v in _APPROVED_LIVE.items() if k != "email"}, "email_address": "text"},
            id="renamed-column",
        ),
        pytest.param({**_APPROVED_LIVE, "amount": "numeric(12,2)"}, id="type-modifier-changed"),
        pytest.param({**_APPROVED_LIVE, "id": "integer"}, id="type-changed"),
        pytest.param({**_APPROVED_LIVE, "amount": "integer", "extra": "text"}, id="added-plus-type-changed"),
        pytest.param(
            {**{k: v for k, v in _APPROVED_LIVE.items() if k != "secret"}, "extra": "text"},
            id="added-plus-dropped",
        ),
    ],
)
def test_non_additive_drift_is_incompatible(live):
    assert additive_drift_new_columns(_RULES, _FP, live) is None


def test_additive_drift_fails_closed_without_a_matching_approved_fingerprint():
    live = {**_APPROVED_LIVE, "extra": "text"}
    # Rules the approved fingerprint does not describe (e.g. a hand-edited approval).
    assert additive_drift_new_columns(_RULES, "not-the-fingerprint", live) is None
    assert additive_drift_new_columns(_RULES, None, live) is None
    assert additive_drift_new_columns({}, _FP, live) is None
    # Rules that lost their pg_type still cannot hide a type change: the
    # fingerprint, not the rules, decides.
    untyped = {k: {"action": v["action"]} for k, v in _RULES.items()}
    assert additive_drift_new_columns(untyped, _FP, {**live, "amount": "integer"}) is None
    assert additive_drift_new_columns(untyped, _FP, live) == ("extra",)


def test_drift_detected_since_keeps_first_detection_while_drifted():
    t0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
    now = t0 + timedelta(days=3)

    def _st(status: str, at, diff) -> TableStatusRecord:
        return TableStatusRecord("db", "s", "public", "t", "t", status, drift_detected_at=at, drift_diff_json=diff)

    diff = {"added": [{"column": "x", "pg_type": "text"}], "removed": [], "type_changed": []}
    assert drift_detected_since(None, now) == now
    assert drift_detected_since(_st(STATUS_SYNCING, None, None), now) == now
    assert drift_detected_since(_st(STATUS_SYNCING, t0, diff), now) == t0
    assert drift_detected_since(_st(STATUS_DRIFT_PAUSED, t0, diff), now) == t0
    # A stale timestamp without a diff (drift already resolved) starts over.
    assert drift_detected_since(_st(STATUS_SYNCING, t0, None), now) == now


def test_table_comment_lists_withheld_columns_apart_from_excluded_ones():
    target = OrchardSyncTarget(
        database_id="db-c", project_id="p", project_slug="demo-app", db_name="appdb",
        target_schema="base_orchard_demo_app", internal_host="127.0.0.1", port=5432,
        reader_user="reader", password="unused",
    )
    comment = orchard_table_comment(
        target, "public", "users",
        excluded_columns=["secret", "new_b", "new_a"],
        redacted_columns=["email"],
        pending_columns=["new_b", "new_a"],
    )
    assert comment == (
        "Synced from Orchard (demo-app/appdb, source table public.users). "
        "Excluded secret columns: secret. "
        "Redacted columns: email. "
        "New source columns not synced until reviewed: new_a, new_b."
    )
    assert format_pending_columns_reason(("new_a", "new_b")).endswith("new_a, new_b")


# ---------------------------------------------------------------------------
# Real Postgres integration tests
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    pw = "synthetic-additive-test-pw"
    with local_postgres.start_with_password(tmp_path_factory.mktemp("pg_additive"), pw) as server:
        yield {"port": server.port, "password": pw, "admin_dsn": server.dsn(password=pw)}


def _db_pair(pg: dict, prefix: str) -> tuple[str, str]:
    admin = psycopg2.connect(pg["admin_dsn"])
    admin.autocommit = True
    with admin.cursor() as cur:
        for name in (f"{prefix}_src", f"{prefix}_wh"):
            cur.execute(f"DROP DATABASE IF EXISTS {name}")
            cur.execute(f"CREATE DATABASE {name}")
    admin.close()
    base = f"postgresql://postgres:{pg['password']}@127.0.0.1:{pg['port']}"
    return f"{base}/{prefix}_src", f"{base}/{prefix}_wh"


class _Env:
    def __init__(self, pg: dict, prefix: str):
        src_dsn, wh_dsn = _db_pair(pg, prefix)
        self.src = psycopg2.connect(src_dsn)
        self.wh = psycopg2.connect(wh_dsn)
        key = generate_encryption_key()
        self.settings = SyncSettings(warehouse_url=wh_dsn, encryption_key=key, source_sslmode="disable")
        slug = prefix.replace("_", "-")
        self.target = OrchardSyncTarget(
            database_id=f"db-{slug}",
            project_id=f"proj-{slug}",
            project_slug=slug,
            db_name=f"{prefix}_src",
            target_schema=f"base_orchard_{prefix}",
            internal_host="127.0.0.1",
            port=pg["port"],
            reader_user="postgres",
            password=pg["password"],
        )
        ensure_orchard_sync_schema(self.wh)
        ensure_catalog_schema(self.wh)
        ensure_approvals_schema(self.wh)
        upsert_sync_target(self.wh, self.target, key)

    def close(self) -> None:
        self.src.close()
        self.wh.close()

    def src_exec(self, *stmts: str) -> None:
        with self.src.cursor() as cur:
            for stmt in stmts:
                cur.execute(stmt)
            cur.execute("SELECT pg_stat_force_next_flush()")
        self.src.commit()
        time.sleep(0.3)

    def wh_query(self, query: str, params=None) -> list[tuple]:
        with self.wh.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()
        self.wh.commit()
        return rows

    def catalog(self):
        cols = introspect_database_columns(self.src)
        t = self.target
        apply_database_catalog_snapshot(
            self.wh, CatalogDatabaseInfo(t.database_id, t.project_id, t.project_slug, t.db_name, t.target_schema), cols
        )
        return cols

    def approve(self, cols, tables: dict[str, dict], run_ref: str) -> dict:
        spec_tables = {}
        for table, columns in tables.items():
            table_cols = [c for c in cols if c.table_name == table]
            spec_tables[f"public.{table}"] = {
                "table_action": "include",
                "table_schema_fingerprint": compute_table_schema_fingerprint(table_cols),
                "rationale": f"{table} reviewed",
                "columns": {c.column_name: columns.get(c.column_name, {"action": "include"}) for c in table_cols},
            }
        return apply_approval_spec(self.wh, {
            "schema_version": 1,
            "database_id": self.target.database_id,
            "target_schema": self.target.target_schema,
            "ops_run_ref": run_ref,
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": spec_tables,
        })

    def sync(self, now: datetime) -> dict[str, str]:
        rep = sync_target(self.target, self.settings, now=now)
        assert rep.status == "ok", rep
        return {r.table_name: r.action for r in rep.table_results}

    def wh_columns(self, table: str) -> list[str]:
        return [r[0] for r in self.wh_query(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (self.target.target_schema, table),
        )]

    def table_comment(self, table: str) -> str | None:
        return self.wh_query(
            "SELECT obj_description(to_regclass(%s), 'pg_class')", (f"{self.target.target_schema}.{table}",)
        )[0][0]

    def reviews(self) -> dict[str, dict]:
        return {r["table_name"]: r for r in load_pending_reviews(self.wh, database_ids=[self.target.database_id])}


_PROFILE_RULES = {
    "bio": {
        "action": "redact_regex",
        "reason": "embedded tokens",
        "rules": [{"pattern": "tok_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}],
    },
    "secret_col": {"action": "exclude", "reason": "raw secret"},
}


def test_added_columns_keep_approved_columns_syncing_until_review_approves_them(pg):
    env = _Env(pg, "additive")
    try:
        env.src_exec(
            """
            CREATE TABLE profiles (
                id BIGSERIAL PRIMARY KEY,
                bio TEXT,
                secret_col TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT '2026-12-01T00:00:00Z'
            );
            INSERT INTO profiles (bio, secret_col) VALUES ('hi tok_aaa111', 'raw-secret-1');
            CREATE TABLE notes (id BIGSERIAL PRIMARY KEY, body TEXT);
            INSERT INTO notes (body) VALUES ('n1');
            """
        )
        cols_v1 = env.catalog()
        env.approve(cols_v1, {"profiles": _PROFILE_RULES, "notes": {}}, "runs/additive@1")

        t0 = datetime(2026, 12, 12, 9, 0, tzinfo=timezone.utc)
        assert env.sync(t0) == {"profiles": "synced", "notes": "synced"}
        approved_cols = ["id", "bio", "updated_at"]
        assert env.wh_columns("profiles") == approved_cols
        assert env.reviews() == {}

        # 1) Columns are added; no row changes. The table is not paused, nothing
        #    new is copied, and the review queue shows the new columns.
        env.src_exec(
            "ALTER TABLE profiles ADD COLUMN api_key TEXT, ADD COLUMN nickname TEXT",
        )
        t1 = t0 + timedelta(minutes=2)
        assert env.sync(t1) == {"profiles": "skipped_unchanged", "notes": "skipped_unchanged"}
        assert env.wh_columns("profiles") == approved_cols

        status = load_table_statuses(env.wh, env.target.database_id)[("public", "profiles")]
        assert status.sync_status == STATUS_SYNCING
        assert status.drift_detected_at == t1
        assert status.drift_diff_json == {
            "added": [{"column": "api_key", "pg_type": "text"}, {"column": "nickname", "pg_type": "text"}],
            "removed": [],
            "type_changed": [],
        }
        assert "api_key, nickname" in (status.status_reason or "")
        assert status.excluded_columns == ("secret_col",)
        assert status.redacted_columns == ("bio",)
        assert status.last_synced_at == t0  # nothing was copied

        reviews = env.reviews()
        assert set(reviews) == {"profiles"}
        assert reviews["profiles"]["sync_status"] == STATUS_SYNCING
        assert reviews["profiles"]["pending_new_columns"] == ["api_key", "nickname"]
        assert reviews["profiles"]["prior_column_rules"]["secret_col"]["action"] == "exclude"

        events = env.wh_query(
            f"SELECT column_name FROM {CATALOG_EVENTS_TABLE} "
            "WHERE database_id = %s AND table_name = 'profiles' AND event_type = 'column_added' "
            "AND column_name IN ('api_key', 'nickname') ORDER BY column_name",
            (env.target.database_id,),
        )
        assert [r[0] for r in events] == ["api_key", "nickname"]

        comment = env.table_comment("profiles")
        assert comment is not None and not comment.startswith(DRIFT_BANNER_PREFIX)
        assert "Excluded secret columns: secret_col." in comment
        assert "Redacted columns: bio." in comment
        assert "New source columns not synced until reviewed: api_key, nickname." in comment
        schema_comment = env.wh_query(
            "SELECT obj_description(%s::regnamespace, 'pg_namespace')", (env.target.target_schema,)
        )[0][0]
        assert "syncing=2" in schema_comment and "drift_paused=0" in schema_comment

        # 2) Rows change: approved columns keep syncing with their rules; the new
        #    columns never reach the warehouse.
        env.src_exec(
            "INSERT INTO profiles (bio, secret_col, api_key, nickname, updated_at) "
            "VALUES ('new tok_bbb222', 'raw-secret-2', 'synthetic-key-1', 'nick', '2026-12-12T09:03:00Z')",
            "UPDATE profiles SET bio = 'edited tok_ccc333', api_key = 'synthetic-key-0', "
            "updated_at = '2026-12-12T09:03:00Z' WHERE id = 1",
        )
        t2 = t1 + timedelta(minutes=2)
        assert env.sync(t2)["profiles"] == "synced"
        assert env.wh_columns("profiles") == approved_cols
        assert env.wh_query(f"SELECT id, bio FROM {env.target.target_schema}.profiles ORDER BY id") == [
            (1, "edited [REDACTED]"),
            (2, "new [REDACTED]"),
        ]
        status = load_table_statuses(env.wh, env.target.database_id)[("public", "profiles")]
        assert status.sync_status == STATUS_SYNCING
        assert status.last_synced_at == t2
        assert status.drift_detected_at == t1  # first detection is kept
        assert [a["column"] for a in status.drift_diff_json["added"]] == ["api_key", "nickname"]
        assert status.excluded_columns == ("secret_col",)
        assert env.reviews()["profiles"]["pending_new_columns"] == ["api_key", "nickname"]

        # 3) The catalog refresh (what the scheduled review reads) agrees: syncing,
        #    still queued, not paused.
        cols_v2 = env.catalog()
        status = load_table_statuses(env.wh, env.target.database_id)[("public", "profiles")]
        assert status.sync_status == STATUS_SYNCING
        assert status.drift_detected_at == t1
        review = env.reviews()["profiles"]
        assert review["pending_new_columns"] == ["api_key", "nickname"]
        # The reviewer sees the new columns' catalog entries to write rules for.
        assert {c["column_name"] for c in review["columns"]} >= {"api_key", "nickname"}

        # 4) Re-applying the old approval cannot sneak in: its fingerprint no longer
        #    matches the catalog. The review approves the new columns (one excluded,
        #    one included); only profiles gets a new version.
        res = env.approve(
            cols_v2,
            {
                "profiles": {**_PROFILE_RULES, "api_key": {"action": "exclude", "reason": "credential"}},
                "notes": {},
            },
            "runs/additive@2",
        )
        assert [(a["table_name"], a["version"]) for a in res["approvals"]] == [("profiles", 2)]
        assert [u["table_name"] for u in res["unchanged"]] == ["notes"]

        t3 = t2 + timedelta(minutes=2)
        assert env.sync(t3)["profiles"] == "synced"
        assert env.wh_columns("profiles") == ["id", "bio", "updated_at", "nickname"]
        assert env.wh_query(f"SELECT id, bio, nickname FROM {env.target.target_schema}.profiles ORDER BY id") == [
            (1, "edited [REDACTED]", None),
            (2, "new [REDACTED]", "nick"),
        ]
        status = load_table_statuses(env.wh, env.target.database_id)[("public", "profiles")]
        assert status.sync_status == STATUS_SYNCING
        assert status.approval_version == 2
        assert status.drift_detected_at is None and status.drift_diff_json is None
        assert status.status_reason is None
        assert status.excluded_columns == ("api_key", "secret_col")
        assert env.reviews() == {}
        assert env.table_comment("profiles") == (
            f"Synced from Orchard ({env.target.project_slug}/{env.target.db_name}, source table public.profiles). "
            "Excluded secret columns: api_key, secret_col. "
            "Redacted columns: bio."
        )
    finally:
        env.close()


@pytest.mark.parametrize(
    ("ddl", "expect_diff_key"),
    [
        pytest.param("ALTER TABLE things DROP COLUMN label", "removed", id="dropped"),
        pytest.param("ALTER TABLE things RENAME COLUMN label TO title", "removed", id="renamed"),
        pytest.param("ALTER TABLE things ALTER COLUMN qty TYPE BIGINT", "type_changed", id="type-changed"),
        pytest.param("ALTER TABLE things DROP COLUMN hidden", "removed", id="dropped-excluded"),
        pytest.param(
            "ALTER TABLE things ADD COLUMN extra TEXT, ALTER COLUMN qty TYPE BIGINT",
            "type_changed",
            id="added-and-type-changed",
        ),
    ],
)
def test_incompatible_drift_still_pauses(pg, request, ddl, expect_diff_key):
    prefix = "incompat_" + request.node.callspec.id.replace("-", "_")
    env = _Env(pg, prefix)
    try:
        env.src_exec(
            "CREATE TABLE things (id BIGSERIAL PRIMARY KEY, label TEXT, qty INTEGER, hidden TEXT)",
            "INSERT INTO things (label, qty, hidden) VALUES ('a', 1, 'h')",
        )
        cols = env.catalog()
        env.approve(cols, {"things": {"hidden": {"action": "exclude", "reason": "private"}}}, "runs/incompat@1")
        t0 = datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc)
        assert env.sync(t0) == {"things": "synced"}

        env.src_exec(ddl, "INSERT INTO things (qty) VALUES (2)")
        assert env.sync(t0 + timedelta(minutes=2)) == {"things": "drift_paused"}
        status = load_table_statuses(env.wh, env.target.database_id)[("public", "things")]
        assert status.sync_status == STATUS_DRIFT_PAUSED
        assert status.drift_diff_json[expect_diff_key]
        assert env.wh_query(f"SELECT count(*) FROM {env.target.target_schema}.things") == [(1,)]
        assert (env.table_comment("things") or "").startswith(DRIFT_BANNER_PREFIX)
        review = env.reviews()["things"]
        assert review["sync_status"] == STATUS_DRIFT_PAUSED
        assert review["pending_new_columns"] == []

        # The catalog refresh keeps it paused too.
        env.catalog()
        assert load_table_statuses(env.wh, env.target.database_id)[("public", "things")].sync_status == (
            STATUS_DRIFT_PAUSED
        )
    finally:
        env.close()


def test_paused_table_resumes_when_drift_becomes_additive_only(pg):
    env = _Env(pg, "paused_then_additive")
    try:
        env.src_exec(
            "CREATE TABLE items (id BIGSERIAL PRIMARY KEY, name TEXT, qty INTEGER)",
            "INSERT INTO items (name, qty) VALUES ('a', 1)",
        )
        cols = env.catalog()
        env.approve(cols, {"items": {}}, "runs/pta@1")
        t0 = datetime(2026, 12, 12, 11, 0, tzinfo=timezone.utc)
        assert env.sync(t0) == {"items": "synced"}

        env.src_exec("ALTER TABLE items ALTER COLUMN qty TYPE BIGINT, ADD COLUMN extra TEXT")
        t1 = t0 + timedelta(minutes=2)
        assert env.sync(t1) == {"items": "drift_paused"}

        # The retype is reverted at source; the added column remains.
        env.src_exec(
            "ALTER TABLE items ALTER COLUMN qty TYPE INTEGER",
            "INSERT INTO items (name, qty, extra) VALUES ('b', 2, 'x')",
        )
        t2 = t1 + timedelta(minutes=2)
        assert env.sync(t2) == {"items": "synced"}
        assert env.wh_columns("items") == ["id", "name", "qty"]
        assert env.wh_query(f"SELECT name FROM {env.target.target_schema}.items ORDER BY id") == [("a",), ("b",)]
        status = load_table_statuses(env.wh, env.target.database_id)[("public", "items")]
        assert status.sync_status == STATUS_SYNCING
        assert status.drift_detected_at == t1
        assert [a["column"] for a in status.drift_diff_json["added"]] == ["extra"]
        assert not (env.table_comment("items") or "").startswith(DRIFT_BANNER_PREFIX)
        assert env.reviews()["items"]["pending_new_columns"] == ["extra"]
    finally:
        env.close()


def test_catalog_refresh_keeps_an_error_row_but_queues_its_new_columns(pg):
    env = _Env(pg, "error_additive")
    try:
        env.src_exec("CREATE TABLE logs (id BIGSERIAL PRIMARY KEY, msg TEXT)", "INSERT INTO logs (msg) VALUES ('m')")
        cols = env.catalog()
        env.approve(cols, {"logs": {}}, "runs/err@1")
        assert env.sync(datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)) == {"logs": "synced"}
        with env.wh.cursor() as cur:
            cur.execute(
                "UPDATE ops.orchard_sync_table_status SET sync_status = %s, status_reason = 'copy failed' "
                "WHERE database_id = %s",
                (STATUS_ERROR, env.target.database_id),
            )
        env.wh.commit()

        env.src_exec("ALTER TABLE logs ADD COLUMN level TEXT")
        env.catalog()
        status = load_table_statuses(env.wh, env.target.database_id)[("public", "logs")]
        assert status.sync_status == STATUS_ERROR
        assert status.status_reason == "copy failed"
        assert env.reviews()["logs"]["pending_new_columns"] == ["level"]

        # The engine's next pass copies the approved columns and clears the error.
        assert env.sync(datetime(2026, 12, 12, 12, 5, tzinfo=timezone.utc)) == {"logs": "synced"}
        status = load_table_statuses(env.wh, env.target.database_id)[("public", "logs")]
        assert status.sync_status == STATUS_SYNCING
        assert env.wh_columns("logs") == ["id", "msg"]
        assert env.reviews()["logs"]["pending_new_columns"] == ["level"]
    finally:
        env.close()
