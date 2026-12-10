"""Unit and real Postgres 18 integration tests for Orchard catalog history,
immutable versioned approvals, source-side regex redaction, table-level drift pause,
and CLI subcommands.

Strictly synthetic fixtures (public repo — no real hostnames, emails, or credentials).
"""

from __future__ import annotations

import json
import os
import shutil
import socket
import subprocess
import time
from datetime import datetime, timedelta, timezone

import psycopg2
import pytest

from orpheus_engine.defs.orchard_sync.approvals import (
    APPROVALS_TABLE,
    STATUS_DRIFT_PAUSED,
    STATUS_EXCLUDED,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_SYNCING,
    TABLE_STATUS_TABLE,
    ApprovalValidationError,
    apply_approval_spec,
    compute_drift_diff,
    ensure_approvals_schema,
    load_current_approvals,
    load_table_statuses,
)
from orpheus_engine.defs.orchard_sync.catalog import (
    CATALOG_COLUMNS_TABLE,
    CATALOG_DATABASES_TABLE,
    CATALOG_EVENTS_TABLE,
    CATALOG_HISTORY_TABLE,
    CATALOG_SYNC_RUNS_TABLE,
    CatalogDatabaseInfo,
    apply_database_catalog_snapshot,
    ensure_catalog_schema,
    load_pending_reviews,
    record_removed_databases,
    sync_orchard_catalog,
)
from orpheus_engine.defs.orchard_sync.cli import main as cli_main, sample_source_table
from orpheus_engine.defs.orchard_sync.config import (
    OrchardSyncTarget,
    SyncSettings,
    generate_encryption_key,
)
from orpheus_engine.defs.orchard_sync.engine import DRIFT_BANNER_PREFIX, sync_target
from orpheus_engine.defs.orchard_sync.introspect import (
    CatalogColumn,
    compute_database_schema_fingerprint,
    compute_table_schema_fingerprint,
    introspect_database_columns,
)
from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema, upsert_sync_target


# ---------------------------------------------------------------------------
# Pure unit tests
# ---------------------------------------------------------------------------


def test_table_and_database_fingerprints_are_deterministic_and_sensitive():
    cols_a = [("id", "bigint"), ("name", "character varying(100)")]
    cols_b = [("name", "CHARACTER VARYING(100)"), ("id", "bigint")]
    fp_a = compute_table_schema_fingerprint(cols_a)
    fp_b = compute_table_schema_fingerprint(cols_b)
    assert fp_a == fp_b
    assert len(fp_a) == 64

    # Sensitive to column add, drop, rename, and type/modifier change
    assert fp_a != compute_table_schema_fingerprint(cols_a + [("extra", "text")])
    assert fp_a != compute_table_schema_fingerprint([("id", "bigint")])
    assert fp_a != compute_table_schema_fingerprint([("id", "bigint"), ("full_name", "character varying(100)")])
    assert fp_a != compute_table_schema_fingerprint([("id", "bigint"), ("name", "character varying(255)")])
    assert fp_a != compute_table_schema_fingerprint([("id", "integer"), ("name", "character varying(100)")])

    db_fp1 = compute_database_schema_fingerprint([("public", "b", fp_a), ("public", "a", fp_b)])
    db_fp2 = compute_database_schema_fingerprint([("public", "a", fp_b), ("public", "b", fp_a)])
    assert db_fp1 == db_fp2
    assert len(db_fp1) == 64


def test_compute_drift_diff_reports_added_removed_and_type_changed():
    approved = {
        "id": {"action": "include", "pg_type": "integer"},
        "old_col": {"action": "exclude", "pg_type": "text"},
        "amount": {"action": "include", "pg_type": "integer"},
    }
    live = {
        "id": "integer",
        "amount": "numeric(10,2)",
        "new_col": "text",
    }
    diff = compute_drift_diff(approved, live)
    assert diff["added"] == [{"column": "new_col", "pg_type": "text"}]
    assert diff["removed"] == [{"column": "old_col", "pg_type": "text"}]
    assert diff["type_changed"] == [{"column": "amount", "before": "integer", "after": "numeric(10,2)"}]


# ---------------------------------------------------------------------------
# Real Postgres 18 Docker integration tests
# ---------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def pg18():
    if shutil.which("docker") is None:
        pytest.skip("docker not installed")
    probe = subprocess.run(["docker", "info"], capture_output=True)
    if probe.returncode != 0:
        pytest.skip("docker daemon not accessible")

    port = _free_port()
    name = f"orchard-cat-test-{os.getpid()}-{port}"
    pw = "synthetic-pg18-test-pw"
    res = subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--rm",
            "--name",
            name,
            "-e",
            f"POSTGRES_PASSWORD={pw}",
            "-p",
            f"127.0.0.1:{port}:5432",
            "postgres:18-alpine",
        ],
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        pytest.skip(f"Could not start postgres:18-alpine container: {res.stderr.strip()}")

    dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/postgres"
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            conn = psycopg2.connect(dsn, connect_timeout=2)
            conn.close()
            break
        except Exception:
            time.sleep(0.3)
    else:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
        pytest.fail("Timed out waiting for postgres:18-alpine container")

    try:
        yield {"port": port, "password": pw, "admin_dsn": dsn}
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def _create_db_pair(pg18: dict, prefix: str) -> tuple[str, str]:
    port = pg18["port"]
    pw = pg18["password"]
    admin = psycopg2.connect(pg18["admin_dsn"])
    admin.autocommit = True
    src_db = f"{prefix}_src"
    wh_db = f"{prefix}_wh"
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {src_db}")
        cur.execute(f"DROP DATABASE IF EXISTS {wh_db}")
        cur.execute(f"CREATE DATABASE {src_db}")
        cur.execute(f"CREATE DATABASE {wh_db}")
    admin.close()
    return (
        f"postgresql://postgres:{pw}@127.0.0.1:{port}/{src_db}",
        f"postgresql://postgres:{pw}@127.0.0.1:{port}/{wh_db}",
    )


def test_catalog_sync_scd2_history_and_sling_guard(pg18, tmp_path):
    src_dsn, wh_dsn = _create_db_pair(pg18, "cat_scd2")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)

    with src.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE users (
                id BIGSERIAL PRIMARY KEY,
                handle TEXT NOT NULL,
                score INTEGER
            );
            CREATE TABLE ephemeral_tbl (
                id INT PRIMARY KEY,
                note TEXT
            );
            """
        )
    src.commit()

    db_info = CatalogDatabaseInfo(
        database_id="db-cat-1",
        project_id="proj-cat-1",
        project_slug="cat-demo",
        db_name="cat_scd2_src",
        target_schema="base_orchard_cat_demo",
    )

    t0 = datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc)
    cols0 = introspect_database_columns(src)
    res0 = apply_database_catalog_snapshot(wh, db_info, cols0, now=t0)
    assert res0["status"] == "ok"
    assert res0["tables"] == 2
    assert res0["columns"] == 5

    # Verify events: db_added + 2 table_added + 5 column_added = 8 events
    with wh.cursor() as cur:
        cur.execute(f"SELECT event_type, count(*) FROM {CATALOG_EVENTS_TABLE} GROUP BY 1")
        ev_counts = dict(cur.fetchall())
        assert ev_counts == {"db_added": 1, "table_added": 2, "column_added": 5}
        # All 5 history rows open (valid_to IS NULL)
        cur.execute(f"SELECT count(*) FROM {CATALOG_HISTORY_TABLE} WHERE valid_to IS NULL")
        assert cur.fetchone()[0] == 5
    wh.commit()

    # No-op re-sync writes zero events and zero new history rows
    t1 = t0 + timedelta(minutes=5)
    res1 = apply_database_catalog_snapshot(wh, db_info, cols0, now=t1)
    assert res1["events_written"] == 0
    with wh.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {CATALOG_HISTORY_TABLE}")
        assert cur.fetchone()[0] == 5
    wh.commit()

    # Evolve source schema: add column, change column type, drop table
    with src.cursor() as cur:
        cur.execute("ALTER TABLE users ADD COLUMN bio TEXT")
        cur.execute("ALTER TABLE users ALTER COLUMN score TYPE NUMERIC(10, 2)")
        cur.execute("DROP TABLE ephemeral_tbl")
    src.commit()

    t2 = t1 + timedelta(minutes=5)
    cols2 = introspect_database_columns(src)
    res2 = apply_database_catalog_snapshot(wh, db_info, cols2, now=t2)
    assert res2["tables"] == 1
    assert res2["columns"] == 4

    with wh.cursor() as cur:
        cur.execute(
            f"SELECT event_type, table_name, column_name FROM {CATALOG_EVENTS_TABLE} WHERE observed_at = %s ORDER BY event_id",
            (t2,),
        )
        evs = cur.fetchall()
        ev_types = [e[0] for e in evs]
        assert "table_removed" in ev_types
        assert "column_added" in ev_types
        assert "column_type_changed" in ev_types
        assert ev_types.count("column_removed") == 2  # id + note from dropped ephemeral_tbl

        # SCD Type 2 history for users.score has 1 closed interval [t0, t2) with integer and 1 open [t2, NULL) with numeric(10,2)
        cur.execute(
            f"""
            SELECT pg_type, valid_from, valid_to
            FROM {CATALOG_HISTORY_TABLE}
            WHERE database_id = 'db-cat-1' AND table_name = 'users' AND column_name = 'score'
            ORDER BY valid_from
            """
        )
        score_hist = cur.fetchall()
        assert len(score_hist) == 2
        assert score_hist[0][0] == "integer" and score_hist[0][2] == t2
        assert score_hist[1][0] == "numeric(10,2)" and score_hist[1][1] == t2 and score_hist[1][2] is None
    wh.commit()

    # DB removal emits db_removed and closes all open history intervals
    t3 = t2 + timedelta(minutes=5)
    removed_ev = record_removed_databases(wh, {"some-other-db"}, sync_run_id="00000000-0000-0000-0000-000000000001", now=t3)
    assert removed_ev == 1
    with wh.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {CATALOG_HISTORY_TABLE} WHERE database_id = 'db-cat-1' AND valid_to IS NULL")
        assert cur.fetchone()[0] == 0
        cur.execute(f"SELECT count(*) FROM {CATALOG_EVENTS_TABLE} WHERE event_type = 'db_removed'")
        assert cur.fetchone()[0] == 1
    wh.commit()

    # Sling-coexistence guard in sync_orchard_catalog
    cat_file = tmp_path / "warehouse_catalog.json"
    cat_file.write_text(
        json.dumps({
            "schemas": [
                {
                    "name": "base_orchard_sling_app",
                    "layer": "base",
                    "source": "sling",
                    "domain": "programs",
                    "status": "active",
                    "access": "default",
                    "discoverable": True,
                    "comment": "Synthetic Sling mirror",
                },
            ]
        }),
        encoding="utf-8",
    )

    class _FakeClient:
        def list_databases(self, org_id=None):
            return [
                {"id": "db-sling", "status": "ready", "project": {"id": "p1", "slug": "sling-app"}},
                {"id": "db-fresh", "status": "ready", "project": {"id": "p2", "slug": "cat-demo"}},
            ]

        def get_database(self, db_id, fast=True):
            slug = "sling-app" if db_id == "db-sling" else "cat-demo"
            return {
                "id": db_id,
                "projectId": "p1" if db_id == "db-sling" else "p2",
                "name": "primary",
                "dbName": "cat_scd2_src",
                "internalHost": f"127.0.0.1:{pg18['port']}",
                "project": {"id": "p1", "slug": slug},
                "status": "ready",
            }

        def get_database_connection(self, db_id):
            return {
                "host": "127.0.0.1",
                "port": pg18["port"],
                "database": "cat_scd2_src",
                "user": "postgres",
                "password": pg18["password"],
            }

    rep = sync_orchard_catalog(
        _FakeClient(),
        wh,
        catalog_path=cat_file,
        source_sslmode="disable",
    )
    assert rep.status == "ok"
    assert rep.skipped_sling_managed == 1
    assert rep.databases_scanned == 1
    with wh.cursor() as cur:
        cur.execute(f"SELECT status, databases_scanned FROM {CATALOG_SYNC_RUNS_TABLE} WHERE sync_run_id = %s::uuid", (rep.sync_run_id,))
        assert cur.fetchone() == ("ok", 1)

    src.close()
    wh.close()


def test_immutable_versioned_approvals_and_fail_closed_validation(pg18):
    src_dsn, wh_dsn = _create_db_pair(pg18, "app_val")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)

    with src.cursor() as cur:
        cur.execute("CREATE TABLE users (id BIGSERIAL PRIMARY KEY, email TEXT, metadata JSONB)")
    src.commit()

    cols = introspect_database_columns(src)
    fp = compute_table_schema_fingerprint(cols)
    apply_database_catalog_snapshot(
        wh,
        CatalogDatabaseInfo("db-v1", "p-1", "app-val", "app_val_src", "base_orchard_app_val"),
        cols,
    )

    def _base_spec(**overrides):
        spec = {
            "schema_version": 1,
            "database_id": "db-v1",
            "target_schema": "base_orchard_app_val",
            "ops_run_ref": "runs/2026-12-10-1000-review.md@abc1234",
            "approved_by": "agent:data-warehouse-ops",
            "db_action": "include",
            "db_rationale": "Synthetic test",
            "tables": {
                "public.users": {
                    "table_action": "include",
                    "table_schema_fingerprint": fp,
                    "rationale": "Users table",
                    "columns": {
                        "id": {"action": "include"},
                        "email": {"action": "exclude", "reason": "pii"},
                        "metadata": {
                            "action": "redact_regex",
                            "reason": "tokens in json",
                            "rules": [{"pattern": "sk_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}],
                        },
                    },
                }
            },
        }
        spec.update(overrides)
        return spec

    # Fail-closed validation checks
    with pytest.raises(ApprovalValidationError, match="schema_version"):
        apply_approval_spec(wh, _base_spec(schema_version=2))

    bad_fp = _base_spec()
    bad_fp["tables"]["public.users"]["table_schema_fingerprint"] = "0" * 64
    with pytest.raises(ApprovalValidationError, match="fingerprint mismatch"):
        apply_approval_spec(wh, bad_fp)

    missing_col = _base_spec()
    del missing_col["tables"]["public.users"]["columns"]["email"]
    with pytest.raises(ApprovalValidationError, match="missing column rules"):
        apply_approval_spec(wh, missing_col)

    unknown_col = _base_spec()
    unknown_col["tables"]["public.users"]["columns"]["phantom"] = {"action": "include"}
    with pytest.raises(ApprovalValidationError, match="unknown columns"):
        apply_approval_spec(wh, unknown_col)

    bad_flags = _base_spec()
    bad_flags["tables"]["public.users"]["columns"]["metadata"]["rules"][0]["flags"] = "z"
    with pytest.raises(ApprovalValidationError, match="invalid regex flags"):
        apply_approval_spec(wh, bad_flags)

    bad_regex = _base_spec()
    bad_regex["tables"]["public.users"]["columns"]["metadata"]["rules"][0]["pattern"] = "[unclosed"
    with pytest.raises(ApprovalValidationError, match="Postgres rejected regex"):
        apply_approval_spec(wh, bad_regex)

    # Valid v1 approval
    res1 = apply_approval_spec(wh, _base_spec())
    assert len(res1["approvals"]) == 1
    v1_id = res1["approvals"][0]["approval_id"]
    assert res1["approvals"][0]["version"] == 1

    # Valid v2 approval: v1 row stays immutable except is_current=FALSE
    spec2 = _base_spec(ops_run_ref="runs/2026-12-10-1100-review.md@def5678")
    spec2["tables"]["public.users"]["rationale"] = "Updated rationale v2"
    res2 = apply_approval_spec(wh, spec2)
    v2_id = res2["approvals"][0]["approval_id"]
    assert res2["approvals"][0]["version"] == 2
    assert v2_id != v1_id

    with wh.cursor() as cur:
        cur.execute(
            f"SELECT approval_id::text, version, is_current, rationale FROM {APPROVALS_TABLE} "
            "WHERE database_id = 'db-v1' ORDER BY version"
        )
        rows = cur.fetchall()
        assert rows == [
            (v1_id, 1, False, "Users table"),
            (v2_id, 2, True, "Updated rationale v2"),
        ]
    wh.commit()

    # DB-level exclude_db
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": "db-v1",
            "target_schema": "base_orchard_app_val",
            "ops_run_ref": "runs/2026-12-10-1200-review.md@9999999",
            "approved_by": "agent:data-warehouse-ops",
            "db_action": "exclude_db",
            "db_rationale": "Internal staging only",
        },
    )
    db_app, _ = load_current_approvals(wh, "db-v1")
    assert db_app is not None and db_app.db_action == "exclude_db"
    statuses = load_table_statuses(wh, "db-v1")
    assert statuses[("public", "users")].sync_status == STATUS_EXCLUDED

    src.close()
    wh.close()


def test_source_side_redaction_drift_pause_reapproval_and_cli(pg18, tmp_path, capsys):
    src_dsn, wh_dsn = _create_db_pair(pg18, "redact_drift")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)

    with src.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE profiles (
                id BIGSERIAL PRIMARY KEY,
                bio TEXT,
                tag VARCHAR(100),
                payload JSONB,
                secret_col TEXT
            );
            INSERT INTO profiles (bio, tag, payload, secret_col) VALUES
                ('contact tok_secret123 and tok_secret456', 'key=abc_999', '{"token": "tok_json789", "ok": true}'::jsonb, 'raw-secret-1'),
                (NULL, NULL, NULL, 'raw-secret-2');

            CREATE TABLE sibling_events (
                id BIGSERIAL PRIMARY KEY,
                label TEXT NOT NULL
            );
            INSERT INTO sibling_events (label) VALUES ('ev1');

            CREATE TABLE unreviewed_tbl (
                id INT PRIMARY KEY,
                note TEXT
            );
            INSERT INTO unreviewed_tbl VALUES (1, 'hidden');
            """
        )
        cur.execute("SELECT pg_stat_force_next_flush()")
    src.commit()

    enc_key = generate_encryption_key()
    settings = SyncSettings(warehouse_url=wh_dsn, encryption_key=enc_key, source_sslmode="disable")
    target = OrchardSyncTarget(
        database_id="db-rd-1",
        project_id="proj-rd-1",
        project_slug="rd-app",
        db_name="redact_drift_src",
        target_schema="base_orchard_rd_app",
        internal_host="127.0.0.1",
        port=pg18["port"],
        reader_user="postgres",
        password=pg18["password"],
    )
    ensure_orchard_sync_schema(wh)
    ensure_catalog_schema(wh)
    ensure_approvals_schema(wh)
    upsert_sync_target(wh, target, enc_key)

    cols = introspect_database_columns(src)
    apply_database_catalog_snapshot(
        wh,
        CatalogDatabaseInfo(
            target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
        ),
        cols,
    )

    # CLI pending-reviews works keyless!
    old_key = os.environ.pop("ORCHARD_SYNC_ENCRYPTION_KEY", None)
    try:
        assert cli_main(["--warehouse-url", wh_dsn, "pending-reviews", "--json"]) == 0
        pending_out = json.loads(capsys.readouterr().out)
        assert {p["table_name"] for p in pending_out} == {"profiles", "sibling_events", "unreviewed_tbl"}
    finally:
        if old_key is not None:
            os.environ["ORCHARD_SYNC_ENCRYPTION_KEY"] = old_key

    # Build approval for profiles (with text, varchar, jsonb regex redaction + secret_col exclude) and sibling_events; leave unreviewed_tbl unapproved!
    by_tbl: dict[str, list[CatalogColumn]] = {}
    for c in cols:
        by_tbl.setdefault(c.table_name, []).append(c)

    spec = {
        "schema_version": 1,
        "database_id": target.database_id,
        "target_schema": target.target_schema,
        "ops_run_ref": "runs/2026-12-10-1400-review.md@1111111",
        "approved_by": "agent:data-warehouse-ops",
        "db_action": "include",
        "db_rationale": "Approve profiles and sibling_events",
        "tables": {
            "public.profiles": {
                "table_action": "include",
                "table_schema_fingerprint": compute_table_schema_fingerprint(by_tbl["profiles"]),
                "rationale": "Redact tokens on source",
                "columns": {
                    "id": {"action": "include"},
                    "bio": {
                        "action": "redact_regex",
                        "reason": "embedded tokens",
                        "rules": [{"pattern": "tok_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}],
                    },
                    "tag": {
                        "action": "redact_regex",
                        "reason": "key param",
                        "rules": [{"pattern": "key=[a-z0-9_]+", "replacement": "key=[MASKED]", "flags": "gi"}],
                    },
                    "payload": {
                        "action": "redact_regex",
                        "reason": "json token",
                        "rules": [{"pattern": "tok_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}],
                    },
                    "secret_col": {"action": "exclude", "reason": "raw secret"},
                },
            },
            "public.sibling_events": {
                "table_action": "include",
                "table_schema_fingerprint": compute_table_schema_fingerprint(by_tbl["sibling_events"]),
                "rationale": "Safe events",
                "columns": {
                    "id": {"action": "include"},
                    "label": {"action": "include"},
                },
            },
        },
    }

    # Test sample-table read-only dry-run with redact spec before applying!
    sample_res = sample_source_table(
        src,
        "public",
        "profiles",
        limit=5,
        max_chars=200,
        redact_rules_by_col={
            "bio": [{"pattern": "tok_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}],
            "payload": [{"pattern": "tok_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}],
        },
    )
    assert sample_res["redact_dry_run"]["match_counts"] == {"bio": 1, "payload": 1}
    assert all("tok_secret123" not in str(r["bio"]) for r in sample_res["rows"])

    # Apply approval via CLI --file
    spec_path = tmp_path / "approval_v1.json"
    spec_path.write_text(json.dumps(spec), encoding="utf-8")
    assert cli_main(["--warehouse-url", wh_dsn, "apply-approval", "--file", str(spec_path)]) == 0
    _ = capsys.readouterr()

    # Sync: profiles + sibling_events sync; unreviewed_tbl stays unmaterialized (pending_initial_review)
    t0 = datetime(2026, 12, 10, 14, 0, 0, tzinfo=timezone.utc)
    rep1 = sync_target(target, settings, now=t0)
    assert rep1.status == "ok"
    assert rep1.tables_synced == 2

    with wh.cursor() as cur:
        # unreviewed_tbl must NOT exist
        cur.execute("SELECT to_regclass('base_orchard_rd_app.unreviewed_tbl')")
        assert cur.fetchone()[0] is None

        # payload (originally jsonb) and tag (varchar) must be text in warehouse so COPY never fails
        cur.execute(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = 'base_orchard_rd_app' AND table_name = 'profiles'
            """
        )
        col_types = dict(cur.fetchall())
        assert "secret_col" not in col_types
        assert col_types["bio"] == "text"
        assert col_types["tag"] == "text"
        assert col_types["payload"] == "text"

        # Verify raw secrets NEVER entered warehouse AND NULLs preserved!
        cur.execute("SELECT id, bio, tag, payload FROM base_orchard_rd_app.profiles ORDER BY id")
        rows = cur.fetchall()
        assert rows[0][1] == "contact [REDACTED] and [REDACTED]"
        assert rows[0][2] == "key=[MASKED]"
        assert "[REDACTED]" in rows[0][3] and "tok_json789" not in rows[0][3]
        assert rows[1] == (2, None, None, None)
    wh.commit()

    # --- Table-level drift pause ---
    # Alter ONLY profiles; insert a new row into sibling_events!
    with src.cursor() as cur:
        cur.execute("ALTER TABLE profiles ADD COLUMN extra_col TEXT")
        cur.execute("INSERT INTO sibling_events (label) VALUES ('ev2_during_drift')")
        cur.execute("SELECT pg_stat_force_next_flush()")
    src.commit()
    time.sleep(0.3)

    t1 = t0 + timedelta(minutes=2)
    rep2 = sync_target(target, settings, now=t1)
    assert rep2.status == "ok"
    by_res2 = {r.table_name: r for r in rep2.table_results}
    assert by_res2["profiles"].action == "drift_paused"
    assert by_res2["sibling_events"].action == "synced"
    assert by_res2["unreviewed_tbl"].action == "skipped_pending_review"

    # Verify sibling_events synced normally while profiles has [DRIFT PAUSED ...] comment & drift_diff_json!
    with wh.cursor() as cur:
        cur.execute("SELECT label FROM base_orchard_rd_app.sibling_events ORDER BY id")
        assert [r[0] for r in cur.fetchall()] == ["ev1", "ev2_during_drift"]

        cur.execute("SELECT obj_description('base_orchard_rd_app.profiles'::regclass, 'pg_class')")
        tbl_comment = cur.fetchone()[0]
        assert tbl_comment is not None and tbl_comment.startswith(DRIFT_BANNER_PREFIX)
        assert "extra_col" in tbl_comment

        cur.execute("SELECT obj_description('base_orchard_rd_app'::regnamespace, 'pg_namespace')")
        sch_comment = cur.fetchone()[0]
        assert "syncing=1" in sch_comment
        assert "drift_paused=1" in sch_comment
        assert "pending_initial_review=1" in sch_comment
    wh.commit()

    statuses_drift = load_table_statuses(wh, target.database_id)
    assert statuses_drift[("public", "profiles")].sync_status == STATUS_DRIFT_PAUSED
    assert statuses_drift[("public", "profiles")].drift_diff_json["added"] == [
        {"column": "extra_col", "pg_type": "text"}
    ]

    # --- Re-approve profiles (v2) -> resumes sync, clears [DRIFT PAUSED ...], updates schema comment ---
    cols_v2 = introspect_database_columns(src)
    apply_database_catalog_snapshot(
        wh,
        CatalogDatabaseInfo(
            target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
        ),
        cols_v2,
    )
    prof_cols_v2 = [c for c in cols_v2 if c.table_name == "profiles"]
    spec_v2 = {
        "schema_version": 1,
        "database_id": target.database_id,
        "target_schema": target.target_schema,
        "ops_run_ref": "runs/2026-12-10-1410-review.md@2222222",
        "approved_by": "agent:data-warehouse-ops",
        "db_action": "include",
        "db_rationale": "Approve extra_col on profiles",
        "tables": {
            "public.profiles": {
                "table_action": "include",
                "table_schema_fingerprint": compute_table_schema_fingerprint(prof_cols_v2),
                "rationale": "Approved v2 with extra_col",
                "columns": {
                    **spec["tables"]["public.profiles"]["columns"],
                    "extra_col": {"action": "include"},
                },
            }
        },
    }
    apply_approval_spec(wh, spec_v2)

    t2 = t1 + timedelta(minutes=2)
    rep3 = sync_target(target, settings, now=t2)
    assert rep3.status == "ok"
    by_res3 = {r.table_name: r for r in rep3.table_results}
    assert by_res3["profiles"].action == "synced"

    statuses_resumed = load_table_statuses(wh, target.database_id)
    assert statuses_resumed[("public", "profiles")].sync_status == STATUS_SYNCING
    assert statuses_resumed[("public", "profiles")].approval_version == 2
    assert statuses_resumed[("public", "profiles")].drift_detected_at is None

    with wh.cursor() as cur:
        cur.execute("SELECT obj_description('base_orchard_rd_app.profiles'::regclass, 'pg_class')")
        assert cur.fetchone()[0] is None
        cur.execute("SELECT obj_description('base_orchard_rd_app'::regnamespace, 'pg_namespace')")
        sch_comment2 = cur.fetchone()[0]
        assert "syncing=2" in sch_comment2
        assert "drift_paused=0" in sch_comment2
    wh.commit()

    src.close()
    wh.close()
