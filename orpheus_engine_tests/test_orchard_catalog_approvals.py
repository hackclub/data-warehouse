"""Unit and real Postgres 18 integration tests for Orchard catalog history,
immutable versioned approvals, source-side regex redaction, table-level drift pause,
and CLI subcommands.

Strictly synthetic fixtures (public repo — no real hostnames, emails, or credentials).
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone

import psycopg2
import pytest

from orpheus_engine_tests import local_postgres

from orpheus_engine.defs.orchard_sync.approvals import (
    APPROVALS_TABLE,
    STATUS_DRIFT_PAUSED,
    STATUS_EXCLUDED,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_SYNCING,
    TABLE_STATUS_TABLE,
    ApprovalValidationError,
    TableApproval,
    apply_approval_spec,
    apply_approval_to_metadata,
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
from orpheus_engine.defs.orchard_sync.cli import (
    _extract_excluded_columns_for_table,
    main as cli_main,
    sample_source_table,
)
from orpheus_engine.defs.orchard_sync.config import (
    OrchardSyncTarget,
    SyncSettings,
    generate_encryption_key,
)
from orpheus_engine.defs.orchard_sync.engine import (
    DRIFT_BANNER_PREFIX,
    PENDING_REVIEW_BANNER_PREFIX,
    sync_target,
)
from orpheus_engine.defs.orchard_sync.introspect import (
    CatalogColumn,
    ColumnSpec,
    TableMetadata,
    compute_database_schema_fingerprint,
    compute_table_schema_fingerprint,
    introspect_database_columns,
    probe_source_stats,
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


@pytest.fixture(scope="module")
def pg18(tmp_path_factory):
    """A throwaway local PostgreSQL that, like the postgres image, needs a password."""
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    pw = "synthetic-pg18-test-pw"
    with local_postgres.start_with_password(tmp_path_factory.mktemp("pg18"), pw) as server:
        yield {"port": server.port, "password": pw, "admin_dsn": server.dsn(password=pw)}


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
    # Alter ONLY profiles incompatibly (an approved column is retyped and one is
    # added); insert a new row into sibling_events!
    with src.cursor() as cur:
        cur.execute("ALTER TABLE profiles ALTER COLUMN tag TYPE VARCHAR(200)")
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
    assert statuses_drift[("public", "profiles")].drift_diff_json["type_changed"] == [
        {"column": "tag", "before": "character varying(100)", "after": "character varying(200)"}
    ]
    paused_review = next(r for r in load_pending_reviews(wh) if r["table_name"] == "profiles")
    assert paused_review["sync_status"] == STATUS_DRIFT_PAUSED
    assert paused_review["pending_new_columns"] == []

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
        resumed_comment = cur.fetchone()[0]
        assert resumed_comment is not None
        assert not resumed_comment.startswith(DRIFT_BANNER_PREFIX)
        assert resumed_comment == (
            "Synced from Orchard (rd-app/redact_drift_src, source table public.profiles). "
            "Excluded secret columns: secret_col. "
            "Redacted columns: bio, payload, tag."
        )
        cur.execute("SELECT obj_description('base_orchard_rd_app'::regnamespace, 'pg_namespace')")
        sch_comment2 = cur.fetchone()[0]
        assert "syncing=2" in sch_comment2
        assert "drift_paused=0" in sch_comment2
    wh.commit()

    src.close()
    wh.close()


def test_apply_approval_to_metadata_clears_pk_when_pk_column_redacted():
    now = datetime(2026, 12, 10, 14, 0, 0, tzinfo=timezone.utc)
    meta = TableMetadata(
        schema_name="public",
        table_name="tokens",
        columns=(
            ColumnSpec("id", "text", "text", False, False, 1),
            ColumnSpec("sub_id", "integer", "integer", False, False, 2),
            ColumnSpec("note", "text", "text", False, True, 3),
        ),
        excluded_columns={},
        pk_columns=("id", "sub_id"),
        indexed_leading_columns=frozenset({"id"}),
        schema_hash="abc",
        table_schema_fingerprint="fp",
    )
    # Redacting a PK column must force keyless mode (pk_columns == ())
    app_redacted_pk = TableApproval(
        approval_id="a1",
        database_id="db-pk",
        target_schema="base_orchard_pk",
        source_schema="public",
        table_name="tokens",
        version=1,
        is_current=True,
        approved_at=now,
        approved_by="test",
        ops_run_ref="runs/test",
        db_action="include",
        table_action="include",
        table_schema_fingerprint="fp",
        column_rules={
            "id": {
                "action": "redact_regex",
                "pg_type": "text",
                "rules": [{"pattern": ".*", "replacement": "X", "flags": "g"}],
            },
            "sub_id": {"action": "include", "pg_type": "integer"},
            "note": {"action": "include", "pg_type": "text"},
        },
        rationale="test",
    )
    out_pk_redacted = apply_approval_to_metadata(meta, app_redacted_pk)
    assert out_pk_redacted.pk_columns == ()
    assert out_pk_redacted.redacted_columns == ("id",)

    # Redacting only a non-PK column preserves pk_columns
    app_redacted_note = TableApproval(
        approval_id="a2",
        database_id="db-pk",
        target_schema="base_orchard_pk",
        source_schema="public",
        table_name="tokens",
        version=2,
        is_current=True,
        approved_at=now,
        approved_by="test",
        ops_run_ref="runs/test",
        db_action="include",
        table_action="include",
        table_schema_fingerprint="fp",
        column_rules={
            "id": {"action": "include", "pg_type": "text"},
            "sub_id": {"action": "include", "pg_type": "integer"},
            "note": {
                "action": "redact_regex",
                "pg_type": "text",
                "rules": [{"pattern": "secret", "replacement": "[X]", "flags": "g"}],
            },
        },
        rationale="test",
    )
    out_note_redacted = apply_approval_to_metadata(meta, app_redacted_note)
    assert out_note_redacted.pk_columns == ("id", "sub_id")
    assert out_note_redacted.redacted_columns == ("note",)


def _make_target(
    pg18: dict,
    *,
    db_name: str,
    database_id: str,
    project_slug: str,
    target_schema: str,
) -> OrchardSyncTarget:
    return OrchardSyncTarget(
        database_id=database_id,
        project_id=f"proj-{project_slug}",
        project_slug=project_slug,
        db_name=db_name,
        target_schema=target_schema,
        internal_host="127.0.0.1",
        port=pg18["port"],
        reader_user="postgres",
        password=pg18["password"],
    )


def _make_settings(wh_dsn: str) -> SyncSettings:
    return SyncSettings(
        warehouse_url=wh_dsn,
        encryption_key=generate_encryption_key(),
        source_sslmode="disable",
    )


def test_steady_state_sync_runs_zero_comment_on_schema_ddl(pg18, monkeypatch):
    from orpheus_engine.defs.orchard_sync import engine as engine_mod

    src_dsn, wh_dsn = _create_db_pair(pg18, "zero_ddl")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    with src.cursor() as cur:
        cur.execute("CREATE TABLE items (id SERIAL PRIMARY KEY, name TEXT)")
        cur.execute("INSERT INTO items (name) VALUES ('one')")
    src.commit()

    target = _make_target(
        pg18,
        db_name="zero_ddl_src",
        database_id="db-zero-ddl",
        project_slug="zero-ddl",
        target_schema="base_orchard_zero_ddl",
    )
    settings = _make_settings(wh_dsn)
    cols = introspect_database_columns(src)
    apply_database_catalog_snapshot(
        wh,
        CatalogDatabaseInfo(
            target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
        ),
        cols,
    )
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": target.database_id,
            "target_schema": target.target_schema,
            "ops_run_ref": "runs/zero-ddl@1",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.items": {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint(cols),
                    "columns": {
                        "id": {"action": "include"},
                        "name": {"action": "include"},
                    },
                }
            },
        },
    )

    t0 = datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)
    rep1 = sync_target(target, settings, now=t0)
    assert rep1.status == "ok"

    executed_sql: list[str] = []
    real_connect_wh = engine_mod._connect_warehouse

    class _TracingCursor:
        def __init__(self, inner):
            self._inner = inner

        def execute(self, query, vars=None):
            rendered = query.as_string(self._inner.connection) if hasattr(query, "as_string") else str(query)
            executed_sql.append(rendered)
            return self._inner.execute(query, vars)

        def __getattr__(self, item):
            return getattr(self._inner, item)

        def __enter__(self):
            self._inner.__enter__()
            return self

        def __exit__(self, *args):
            return self._inner.__exit__(*args)

    class _TracingConn:
        def __init__(self, inner):
            self._inner = inner

        def cursor(self, *args, **kwargs):
            return _TracingCursor(self._inner.cursor(*args, **kwargs))

        def __getattr__(self, item):
            return getattr(self._inner, item)

    monkeypatch.setattr(engine_mod, "_connect_warehouse", lambda s: _TracingConn(real_connect_wh(s)))

    t1 = t0 + timedelta(seconds=30)
    rep2 = sync_target(target, settings, now=t1)
    assert rep2.status == "ok"
    comment_ddls = [q for q in executed_sql if "COMMENT ON SCHEMA" in q.upper()]
    assert comment_ddls == [], f"Expected zero COMMENT ON SCHEMA in steady state, got: {comment_ddls}"

    src.close()
    wh.close()


def test_catalog_sync_followed_by_sync_target_does_not_duplicate_drift_events(pg18):
    src_dsn, wh_dsn = _create_db_pair(pg18, "dedup")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    with src.cursor() as cur:
        cur.execute("CREATE TABLE metrics (id SERIAL PRIMARY KEY, amount INTEGER)")
        cur.execute("INSERT INTO metrics (amount) VALUES (42)")
    src.commit()

    target = _make_target(
        pg18,
        db_name="dedup_src",
        database_id="db-dedup",
        project_slug="dedup",
        target_schema="base_orchard_dedup",
    )
    settings = _make_settings(wh_dsn)
    db_info = CatalogDatabaseInfo(
        target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
    )
    cols_v1 = introspect_database_columns(src)
    apply_database_catalog_snapshot(wh, db_info, cols_v1)
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": target.database_id,
            "target_schema": target.target_schema,
            "ops_run_ref": "runs/dedup@1",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.metrics": {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint(cols_v1),
                    "columns": {
                        "id": {"action": "include"},
                        "amount": {"action": "include"},
                    },
                }
            },
        },
    )
    t0 = datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)
    assert sync_target(target, settings, now=t0).status == "ok"

    # Drift: add a column AND change amount from integer -> numeric(10,2)
    with src.cursor() as cur:
        cur.execute("ALTER TABLE metrics ADD COLUMN currency TEXT")
        cur.execute("ALTER TABLE metrics ALTER COLUMN amount TYPE NUMERIC(10,2)")
    src.commit()

    # Catalog sync records column_added and column_type_changed (with is_nullable/ordinal_position)
    cols_v2 = introspect_database_columns(src)
    apply_database_catalog_snapshot(wh, db_info, cols_v2)

    # sync_target detects drift and calls record_drift_events_if_missing -> must NOT duplicate!
    rep_drift = sync_target(target, settings, now=t0 + timedelta(minutes=1))
    assert rep_drift.status == "ok"
    assert rep_drift.table_results[0].action == "drift_paused"

    with wh.cursor() as cur:
        cur.execute(
            f"""
            SELECT event_type, column_name, COUNT(*)
            FROM {CATALOG_EVENTS_TABLE}
            WHERE database_id = %s AND table_name = 'metrics'
              AND event_type IN ('column_added', 'column_type_changed')
              AND column_name IN ('currency', 'amount')
            GROUP BY event_type, column_name
            ORDER BY event_type, column_name
            """,
            (target.database_id,),
        )
        counts = cur.fetchall()
    wh.commit()
    assert counts == [
        ("column_added", "amount", 1),
        ("column_added", "currency", 1),
        ("column_type_changed", "amount", 1),
    ]

    src.close()
    wh.close()


def test_sync_target_followed_by_catalog_sync_does_not_duplicate_drift_events(pg18):
    """Reverse order (normal daemon cadence): sync_target detects drift first, then catalog sync runs."""
    src_dsn, wh_dsn = _create_db_pair(pg18, "dedup_rev")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    with src.cursor() as cur:
        cur.execute("CREATE TABLE metrics (id SERIAL PRIMARY KEY, amount INTEGER, legacy TEXT)")
        cur.execute("INSERT INTO metrics (amount, legacy) VALUES (42, 'x')")
    src.commit()

    target = _make_target(
        pg18,
        db_name="dedup_rev_src",
        database_id="db-dedup-rev",
        project_slug="dedup_rev",
        target_schema="base_orchard_dedup_rev",
    )
    settings = _make_settings(wh_dsn)
    db_info = CatalogDatabaseInfo(
        target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
    )
    cols_v1 = introspect_database_columns(src)
    apply_database_catalog_snapshot(wh, db_info, cols_v1)
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": target.database_id,
            "target_schema": target.target_schema,
            "ops_run_ref": "runs/dedup-rev@1",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.metrics": {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint(cols_v1),
                    "columns": {
                        "id": {"action": "include"},
                        "amount": {"action": "include"},
                        "legacy": {"action": "include"},
                    },
                }
            },
        },
    )
    t0 = datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)
    assert sync_target(target, settings, now=t0).status == "ok"

    # Drift: add currency, change amount type, drop legacy
    with src.cursor() as cur:
        cur.execute("ALTER TABLE metrics ADD COLUMN currency TEXT")
        cur.execute("ALTER TABLE metrics ALTER COLUMN amount TYPE NUMERIC(10,2)")
        cur.execute("ALTER TABLE metrics DROP COLUMN legacy")
    src.commit()

    # sync_target runs FIRST and logs column_added / column_type_changed / column_removed
    rep_drift = sync_target(target, settings, now=t0 + timedelta(minutes=1))
    assert rep_drift.status == "ok"
    assert rep_drift.table_results[0].action == "drift_paused"

    # Catalog sync runs SECOND -> must NOT emit duplicate events!
    cols_v2 = introspect_database_columns(src)
    apply_database_catalog_snapshot(wh, db_info, cols_v2)

    with wh.cursor() as cur:
        cur.execute(
            f"""
            SELECT event_type, column_name, COUNT(*)
            FROM {CATALOG_EVENTS_TABLE}
            WHERE database_id = %s AND table_name = 'metrics'
              AND event_type IN ('column_added', 'column_type_changed', 'column_removed')
              AND column_name IN ('currency', 'amount', 'legacy')
            GROUP BY event_type, column_name
            ORDER BY event_type, column_name
            """,
            (target.database_id,),
        )
        counts = cur.fetchall()
    wh.commit()
    assert counts == [
        ("column_added", "amount", 1),
        ("column_added", "currency", 1),
        ("column_added", "legacy", 1),
        ("column_removed", "legacy", 1),
        ("column_type_changed", "amount", 1),
    ]

    src.close()
    wh.close()


def test_exclude_after_sync_drops_table_and_pending_review_banners_legacy_table(pg18):
    src_dsn, wh_dsn = _create_db_pair(pg18, "excl_drop")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    with src.cursor() as cur:
        cur.execute("CREATE TABLE accounts (id SERIAL PRIMARY KEY, handle TEXT)")
        cur.execute("CREATE TABLE legacy_unreviewed (id SERIAL PRIMARY KEY, note TEXT)")
        cur.execute("CREATE TABLE will_drop_src (id SERIAL PRIMARY KEY, v TEXT)")
        cur.execute("INSERT INTO accounts (handle) VALUES ('alice')")
        cur.execute("INSERT INTO legacy_unreviewed (note) VALUES ('old')")
        cur.execute("INSERT INTO will_drop_src (v) VALUES ('bye')")
    src.commit()

    target = _make_target(
        pg18,
        db_name="excl_drop_src",
        database_id="db-excl-drop",
        project_slug="excl-drop",
        target_schema="base_orchard_excl_drop",
    )
    settings = _make_settings(wh_dsn)
    db_info = CatalogDatabaseInfo(
        target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
    )
    cols = introspect_database_columns(src)
    apply_database_catalog_snapshot(wh, db_info, cols)

    # Pre-create a legacy warehouse table for legacy_unreviewed AND will_drop_src (simulating pre-cutover state)
    with wh.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS base_orchard_excl_drop")
        cur.execute("CREATE TABLE base_orchard_excl_drop.legacy_unreviewed (id INT, note TEXT)")
        cur.execute("CREATE TABLE base_orchard_excl_drop.will_drop_src (id INT, v TEXT)")
    wh.commit()

    acct_cols = [c for c in cols if c.table_name == "accounts"]
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": target.database_id,
            "target_schema": target.target_schema,
            "ops_run_ref": "runs/excl@1",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.accounts": {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint(acct_cols),
                    "columns": {
                        "id": {"action": "include"},
                        "handle": {"action": "include"},
                    },
                }
            },
        },
    )

    t0 = datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)
    rep1 = sync_target(target, settings, now=t0)
    assert rep1.status == "ok"
    with wh.cursor() as cur:
        cur.execute("SELECT to_regclass('base_orchard_excl_drop.accounts')")
        assert cur.fetchone()[0] is not None
        # legacy_unreviewed was unapproved -> must carry [PENDING INITIAL REVIEW] banner
        cur.execute("SELECT obj_description('base_orchard_excl_drop.legacy_unreviewed'::regclass, 'pg_class')")
        pending_comment = cur.fetchone()[0]
        assert pending_comment is not None and pending_comment.startswith(PENDING_REVIEW_BANNER_PREFIX)
    wh.commit()

    # Now re-approve accounts as exclude, and drop will_drop_src at source (whose prev_state was STRATEGY_SKIPPED!)
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": target.database_id,
            "target_schema": target.target_schema,
            "ops_run_ref": "runs/excl@2",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.accounts": {
                    "table_action": "exclude",
                    "rationale": "Revoked after sync",
                }
            },
        },
    )
    with src.cursor() as cur:
        cur.execute("DROP TABLE will_drop_src")
    src.commit()

    rep2 = sync_target(target, settings, now=t0 + timedelta(minutes=1))
    assert rep2.status == "ok"
    with wh.cursor() as cur:
        # accounts MUST be dropped after exclude-after-sync
        cur.execute("SELECT to_regclass('base_orchard_excl_drop.accounts')")
        assert cur.fetchone()[0] is None
        # will_drop_src MUST also be dropped even though prev_state.strategy was STRATEGY_SKIPPED
        cur.execute("SELECT to_regclass('base_orchard_excl_drop.will_drop_src')")
        assert cur.fetchone()[0] is None
    wh.commit()

    statuses = load_table_statuses(wh, target.database_id)
    assert statuses[("public", "accounts")].sync_status == STATUS_EXCLUDED

    # Approving legacy_unreviewed and syncing must clear the [PENDING INITIAL REVIEW] banner
    legacy_cols = [c for c in cols if c.table_name == "legacy_unreviewed"]
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": target.database_id,
            "target_schema": target.target_schema,
            "ops_run_ref": "runs/excl@3",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.legacy_unreviewed": {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint(legacy_cols),
                    "columns": {
                        "id": {"action": "include"},
                        "note": {"action": "include"},
                    },
                }
            },
        },
    )
    rep3 = sync_target(target, settings, now=t0 + timedelta(minutes=2))
    assert rep3.status == "ok"
    with wh.cursor() as cur:
        cur.execute("SELECT obj_description('base_orchard_excl_drop.legacy_unreviewed'::regclass, 'pg_class')")
        resumed_legacy = cur.fetchone()[0]
        assert resumed_legacy is not None
        assert not resumed_legacy.startswith(PENDING_REVIEW_BANNER_PREFIX)
        assert resumed_legacy == (
            "Synced from Orchard (excl-drop/excl_drop_src, source table public.legacy_unreviewed)."
        )
    wh.commit()

    src.close()
    wh.close()


def test_target_schema_validation_and_exclude_db_closes_prior_approvals(pg18):
    _, wh_dsn = _create_db_pair(pg18, "val_excl_db")
    wh = psycopg2.connect(wh_dsn)
    db_info = CatalogDatabaseInfo("db-val-1", "proj-v", "val-app", "appdb", "base_orchard_val_app")
    cols = [
        CatalogColumn("public", "alpha", "id", "integer", False, 1),
        CatalogColumn("public", "beta", "id", "integer", False, 1),
    ]
    apply_database_catalog_snapshot(wh, db_info, cols)

    # 1. Wrong target_schema must be rejected
    with pytest.raises(ApprovalValidationError, match="target_schema"):
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": "db-val-1",
                "target_schema": "base_orchard_wrong_name",
                "ops_run_ref": "runs/val@1",
                "approved_by": "agent:test",
                "db_action": "include",
                "tables": {
                    "public.alpha": {
                        "table_action": "include",
                        "table_schema_fingerprint": compute_table_schema_fingerprint([cols[0]]),
                        "columns": {"id": {"action": "include"}},
                    }
                },
            },
        )

    # 2. Include alpha
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": "db-val-1",
            "target_schema": "base_orchard_val_app",
            "ops_run_ref": "runs/val@2",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.alpha": {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint([cols[0]]),
                    "columns": {"id": {"action": "include"}},
                }
            },
        },
    )
    _, tbl_apps_before = load_current_approvals(wh, "db-val-1")
    assert ("public", "alpha") in tbl_apps_before

    # 3. exclude_db closes alpha's current approval (preserving history immutably)
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": "db-val-1",
            "target_schema": "base_orchard_val_app",
            "ops_run_ref": "runs/val@3",
            "approved_by": "agent:test",
            "db_action": "exclude_db",
            "db_rationale": "Temporarily excluded",
        },
    )
    db_app_excl, tbl_apps_excl = load_current_approvals(wh, "db-val-1")
    assert db_app_excl is not None and db_app_excl.db_action == "exclude_db"
    assert tbl_apps_excl == {}

    # 4. Re-include DB approving ONLY beta -> alpha must remain closed (not silently reactivated!)
    apply_approval_spec(
        wh,
        {
            "schema_version": 1,
            "database_id": "db-val-1",
            "target_schema": "base_orchard_val_app",
            "ops_run_ref": "runs/val@4",
            "approved_by": "agent:test",
            "db_action": "include",
            "tables": {
                "public.beta": {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint([cols[1]]),
                    "columns": {"id": {"action": "include"}},
                }
            },
        },
    )
    db_app_re, tbl_apps_re = load_current_approvals(wh, "db-val-1")
    assert db_app_re is not None and db_app_re.db_action == "include"
    assert set(tbl_apps_re.keys()) == {("public", "beta")}

    # Prior alpha approval row is still preserved in audit table with is_current = FALSE
    with wh.cursor() as cur:
        cur.execute(
            f"SELECT version, is_current FROM {APPROVALS_TABLE} WHERE database_id = %s AND table_name = 'alpha'",
            ("db-val-1",),
        )
        assert cur.fetchall() == [(1, False)]
    wh.commit()
    wh.close()


def test_catalog_bookkeeping_partitions_and_sample_excluded_masking(pg18, monkeypatch, tmp_path):
    from orpheus_engine.defs.orchard_sync import catalog as catalog_mod

    src_dsn, wh_dsn = _create_db_pair(pg18, "misc_fixes")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    with src.cursor() as cur:
        cur.execute(
            "CREATE TABLE partitioned_events (id INT NOT NULL, created_at DATE NOT NULL) "
            "PARTITION BY RANGE (created_at)"
        )
        cur.execute(
            "CREATE TABLE partitioned_events_2026 PARTITION OF partitioned_events "
            "FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')"
        )
        cur.execute("CREATE TABLE secrets_tbl (id SERIAL PRIMARY KEY, public_name TEXT, api_secret TEXT)")
        cur.execute("INSERT INTO secrets_tbl (public_name, api_secret) VALUES ('demo', 'super_secret_value_123')")
    src.commit()

    # 1. probe_source_stats must filter out child partition tables (relispartition=true)
    probe = probe_source_stats(src)
    assert ("public", "partitioned_events_2026") not in probe.tables
    assert ("public", "secrets_tbl") in probe.tables

    # 2. sample-table with excluded columns masks them as "[EXCLUDED]"
    spec_data = {
        "schema_version": 1,
        "tables": {
            "public.secrets_tbl": {
                "table_action": "include",
                "columns": {
                    "id": {"action": "include"},
                    "public_name": {"action": "include"},
                    "api_secret": {"action": "exclude", "reason": "secret"},
                },
            }
        },
    }
    excluded_cols = _extract_excluded_columns_for_table(spec_data, "public", "secrets_tbl")
    assert excluded_cols == {"api_secret"}
    sample = sample_source_table(
        src,
        "public",
        "secrets_tbl",
        excluded_columns=excluded_cols,
    )
    assert sample["rows"][0]["public_name"] == "demo"
    assert sample["rows"][0]["api_secret"] == "[EXCLUDED]"
    assert "super_secret_value_123" not in json.dumps(sample)
    assert sample["redact_dry_run"]["excluded_columns"] == ["api_secret"]

    # 3. sync_orchard_catalog: non-ready DB in API must NOT be marked db_removed,
    #    and skipped_locked DB must NOT increment databases_scanned.
    db_ready = CatalogDatabaseInfo("db-ready-1", "p1", "ready-app", "misc_fixes_src", "base_orchard_ready_app")
    db_restarting = CatalogDatabaseInfo("db-restart-2", "p2", "restart-app", "appdb", "base_orchard_restart_app")
    apply_database_catalog_snapshot(wh, db_ready, [CatalogColumn("public", "secrets_tbl", "id", "integer", False, 1)])
    apply_database_catalog_snapshot(wh, db_restarting, [CatalogColumn("public", "t", "id", "integer", False, 1)])

    class _FakeClient:
        def list_databases(self, org_id=None):
            return [
                {"id": "db-ready-1", "status": "ready", "project": {"slug": "ready-app"}},
                {"id": "db-restart-2", "status": "restarting", "project": {"slug": "restart-app"}},
            ]

        def get_database(self, db_id, fast=True):
            return {
                "id": db_id,
                "projectId": "p1",
                "project": {"slug": "ready-app"},
                "name": "main",
                "internalHost": f"127.0.0.1:{pg18['port']}",
                "dbName": "misc_fixes_src",
                "dbUser": "postgres",
                "dbPassword": pg18["password"],
                "status": "ready",
            }

        def get_database_connection(self, db_id):
            return {"password": pg18["password"]}

    cat_file = tmp_path / "warehouse_catalog.json"
    cat_file.write_text(json.dumps({"schemas": []}), encoding="utf-8")

    # Simulate skipped_locked on db-ready-1
    monkeypatch.setattr(
        catalog_mod,
        "apply_database_catalog_snapshot",
        lambda *a, **kw: {"status": "skipped_locked", "events_written": 0, "tables": 0, "columns": 0},
    )
    report = sync_orchard_catalog(
        _FakeClient(),
        wh,
        catalog_path=cat_file,
        source_sslmode="disable",
    )
    assert report.databases_scanned == 0

    # db-restart-2 was returned by Orchard API (status=restarting) so it MUST NOT be removed!
    with wh.cursor() as cur:
        cur.execute(f"SELECT database_id FROM {CATALOG_DATABASES_TABLE} ORDER BY database_id")
        assert [r[0] for r in cur.fetchall()] == ["db-ready-1", "db-restart-2"]
        cur.execute(f"SELECT COUNT(*) FROM {CATALOG_EVENTS_TABLE} WHERE event_type = 'db_removed'")
        assert cur.fetchone()[0] == 0
    wh.commit()

    src.close()
    wh.close()


def test_sync_orchard_catalog_reuses_enrolled_targets_and_detects_removed_dbs(pg18, tmp_path):
    """Real Postgres 18 test: enrolled catalog sync uses 1 list_databases call, 0 per-DB API calls,
    skips deleted/not-ready enrolled DBs without connecting, and records db_removed events."""
    src_dsn, wh_dsn = _create_db_pair(pg18, "cat_enrolled")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    try:
        with src.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE items (
                    id BIGSERIAL PRIMARY KEY,
                    title TEXT NOT NULL
                );
                """
            )
        src.commit()

        enc_key = generate_encryption_key()
        ensure_orchard_sync_schema(wh)
        ensure_catalog_schema(wh)
        ensure_approvals_schema(wh)

        upsert_sync_target(
            wh,
            OrchardSyncTarget(
                database_id="db-enrolled-1",
                project_id="proj-enr-1",
                project_slug="enrolled-app",
                db_name="cat_enrolled_src",
                target_schema="base_orchard_enrolled_app",
                internal_host="127.0.0.1",
                port=pg18["port"],
                reader_user="postgres",
                password=pg18["password"],
            ),
            enc_key,
        )
        # Enroll a second target with an unreachable host that has since been removed from Orchard,
        # and seed a prior catalog snapshot for it so we can verify db_removed detection.
        upsert_sync_target(
            wh,
            OrchardSyncTarget(
                database_id="db-enrolled-deleted",
                project_id="proj-enr-del",
                project_slug="deleted-app",
                db_name="deleted_src",
                target_schema="base_orchard_deleted_app",
                internal_host="192.0.2.99",
                port=5432,
                reader_user="postgres",
                password="unused",
            ),
            enc_key,
        )
        apply_database_catalog_snapshot(
            wh,
            CatalogDatabaseInfo(
                database_id="db-enrolled-deleted",
                project_id="proj-enr-del",
                project_slug="deleted-app",
                db_name="deleted_src",
                target_schema="base_orchard_deleted_app",
                orchard_status="ready",
            ),
            [CatalogColumn("public", "old_tbl", "id", "bigint", False, 1)],
        )

        cat_file = tmp_path / "warehouse_catalog.json"
        cat_file.write_text(json.dumps({"schemas": []}), encoding="utf-8")

        enrolled_api_calls: list[str] = []

        class _EnrolledListOnlyClient:
            def list_databases(self, org_id=None):
                enrolled_api_calls.append("list_databases")
                return [
                    {"id": "db-enrolled-1", "status": "ready", "project": {"slug": "enrolled-app"}},
                ]

            def get_database(self, *_a, **_k):
                raise AssertionError("get_database must not be called for already-enrolled targets")

            def get_database_connection(self, *_a, **_k):
                raise AssertionError("get_database_connection must not be called for already-enrolled targets")

        report = sync_orchard_catalog(
            _EnrolledListOnlyClient(),
            wh,
            catalog_path=cat_file,
            source_sslmode="disable",
            use_enrolled_targets=True,
            encryption_key=enc_key,
        )
        assert report.status == "ok"
        assert report.database_errors == []
        assert report.databases_scanned == 1
        assert report.tables_scanned == 1
        assert report.columns_scanned == 2
        assert enrolled_api_calls == ["list_databases"]

        with wh.cursor() as cur:
            cur.execute(
                f"SELECT database_id, target_schema, table_count, orchard_status "
                f"FROM {CATALOG_DATABASES_TABLE} ORDER BY database_id"
            )
            assert cur.fetchall() == [
                ("db-enrolled-1", "base_orchard_enrolled_app", 1, "ready"),
            ]
            cur.execute(
                f"SELECT event_type FROM {CATALOG_EVENTS_TABLE} "
                f"WHERE database_id = 'db-enrolled-deleted' AND event_type = 'db_removed'"
            )
            assert cur.fetchall() == [("db_removed",)]
        wh.commit()

        # Standalone mode (use_enrolled_targets=False) still uses the Orchard API client.
        api_calls: list[str] = []

        class _StandaloneClient:
            def list_databases(self, org_id=None):
                api_calls.append("list_databases")
                return [{"id": "db-enrolled-1", "status": "ready", "project": {"slug": "enrolled-app"}}]

            def get_database(self, db_id, fast=True):
                api_calls.append("get_database")
                return {
                    "id": db_id,
                    "projectId": "proj-enr-1",
                    "project": {"slug": "enrolled-app"},
                    "name": "main",
                    "internalHost": f"127.0.0.1:{pg18['port']}",
                    "dbName": "cat_enrolled_src",
                    "dbUser": "postgres",
                    "dbPassword": pg18["password"],
                    "status": "ready",
                }

            def get_database_connection(self, db_id):
                api_calls.append("get_database_connection")
                return {"password": pg18["password"]}

        standalone_report = sync_orchard_catalog(
            _StandaloneClient(),
            wh,
            catalog_path=cat_file,
            source_sslmode="disable",
            use_enrolled_targets=False,
        )
        assert standalone_report.status == "ok"
        assert standalone_report.databases_scanned == 1
        assert api_calls == ["list_databases", "get_database", "get_database_connection"]
    finally:
        src.close()
        wh.close()


def test_orchard_healthy_table_provenance_comment_idempotency_and_drift_transition(pg18, monkeypatch):
    """Real Postgres 18 test: healthy provenance COMMENT ON TABLE, zero-DDL no-op pass, excluded/redacted display, and drift->resume transition."""
    from orpheus_engine.defs.orchard_sync import engine as orchard_engine_mod
    from orpheus_engine.defs.orchard_sync.engine import orchard_table_comment

    src_dsn, wh_dsn = _create_db_pair(pg18, "prov_comment")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    try:
        with src.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE public.accounts (
                    id BIGSERIAL PRIMARY KEY,
                    email TEXT NOT NULL,
                    notes TEXT,
                    api_token TEXT,
                    password_hash TEXT
                );
                CREATE TABLE public.events (
                    id BIGSERIAL PRIMARY KEY,
                    kind TEXT NOT NULL
                );
                INSERT INTO public.accounts (email, notes, api_token, password_hash)
                VALUES ('ada@example.test', 'token=abc123', 'tok_secret', 'hash_secret');
                INSERT INTO public.events (kind) VALUES ('signup');
                """
            )
            cur.execute("SELECT pg_stat_force_next_flush()")
        src.commit()
        time.sleep(0.3)

        target = OrchardSyncTarget(
            database_id="db-prov-1",
            project_id="proj-prov-1",
            project_slug="prov-app",
            db_name="prov_comment_src",
            target_schema="base_orchard_prov_app",
            internal_host="127.0.0.1",
            port=pg18["port"],
            reader_user="postgres",
            password=pg18["password"],
        )
        # Pure helper safety check: never leaks host, login, or password
        sample_comment = orchard_table_comment(
            target,
            "public",
            "accounts",
            excluded_columns=["password_hash", "api_token"],
            redacted_columns=["notes"],
        )
        assert sample_comment == (
            "Synced from Orchard (prov-app/prov_comment_src, source table public.accounts). "
            "Excluded secret columns: api_token, password_hash. "
            "Redacted columns: notes."
        )
        assert "127.0.0.1" not in sample_comment
        assert pg18["password"] not in sample_comment
        assert "postgres" not in sample_comment
        clean_comment = orchard_table_comment(target, "public", "events")
        assert clean_comment == "Synced from Orchard (prov-app/prov_comment_src, source table public.events)."
        assert "Excluded" not in clean_comment
        assert "Redacted" not in clean_comment

        ensure_orchard_sync_schema(wh)
        ensure_catalog_schema(wh)
        ensure_approvals_schema(wh)
        cols_v1 = introspect_database_columns(src)
        apply_database_catalog_snapshot(
            wh,
            CatalogDatabaseInfo(
                target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
            ),
            cols_v1,
        )
        acct_fp = compute_table_schema_fingerprint([c for c in cols_v1 if c.table_name == "accounts"])
        ev_fp = compute_table_schema_fingerprint([c for c in cols_v1 if c.table_name == "events"])
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": target.database_id,
                "target_schema": target.target_schema,
                "ops_run_ref": "prov-v1",
                "approved_by": "reviewer@example.test",
                "db_action": "include",
                "tables": {
                    "public.accounts": {
                        "table_action": "include",
                        "table_schema_fingerprint": acct_fp,
                        "columns": {
                            "id": {"action": "include"},
                            "email": {"action": "include"},
                            "notes": {
                                "action": "redact_regex",
                                "rules": [{"pattern": "token=[a-z0-9]+", "replacement": "token=[REDACTED]", "flags": "g"}],
                            },
                            "api_token": {"action": "exclude", "reason": "secret"},
                            "password_hash": {"action": "exclude", "reason": "secret"},
                        },
                    },
                    "public.events": {
                        "table_action": "include",
                        "table_schema_fingerprint": ev_fp,
                        "columns": {
                            "id": {"action": "include"},
                            "kind": {"action": "include"},
                        },
                    },
                },
            },
        )

        settings = SyncSettings(
            warehouse_url=wh_dsn,
            encryption_key=generate_encryption_key(),
            source_sslmode="disable",
        )
        t0 = datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)

        # Spy on _ensure_table_comment DDL executions
        ddl_writes: list[tuple[str, str]] = []
        orig_ensure = orchard_engine_mod._ensure_table_comment

        def _spy_ensure(wh_conn, target_schema, tgt_table, comment):
            ran = orig_ensure(wh_conn, target_schema, tgt_table, comment)
            if ran:
                ddl_writes.append((tgt_table, comment))
            return ran

        monkeypatch.setattr(orchard_engine_mod, "_ensure_table_comment", _spy_ensure)

        # 1) Initial healthy sync sets provenance comments on both tables
        rep1 = sync_target(target, settings, now=t0)
        assert rep1.status == "ok"
        assert {t for t, _ in ddl_writes} == {"accounts", "events"}

        with wh.cursor() as cur:
            cur.execute("SELECT obj_description('base_orchard_prov_app.accounts'::regclass, 'pg_class')")
            assert cur.fetchone()[0] == sample_comment
            cur.execute("SELECT obj_description('base_orchard_prov_app.events'::regclass, 'pg_class')")
            assert cur.fetchone()[0] == clean_comment
        wh.commit()

        # 2) Repeated no-op pass executes ZERO COMMENT ON TABLE DDL
        ddl_writes.clear()
        rep2 = sync_target(target, settings, now=t0 + timedelta(minutes=2))
        assert rep2.status == "ok"
        assert rep2.tables_unchanged == 2
        assert ddl_writes == [], f"expected zero COMMENT ON TABLE DDL on no-op pass, got {ddl_writes}"

        # 3) Incompatible schema drift (a retyped column) pauses accounts and
        #    overwrites comment with [DRIFT PAUSED ...]
        with src.cursor() as cur:
            cur.execute("ALTER TABLE public.accounts ALTER COLUMN email TYPE VARCHAR(320)")
            cur.execute("ALTER TABLE public.accounts ADD COLUMN recovery_code TEXT")
        src.commit()

        ddl_writes.clear()
        rep3 = sync_target(target, settings, now=t0 + timedelta(minutes=4))
        assert rep3.status == "ok"
        with wh.cursor() as cur:
            cur.execute("SELECT obj_description('base_orchard_prov_app.accounts'::regclass, 'pg_class')")
            paused_comment = cur.fetchone()[0]
            assert paused_comment is not None and paused_comment.startswith(DRIFT_BANNER_PREFIX)
            assert "recovery_code" in paused_comment
            # events comment untouched and zero DDL for events
            cur.execute("SELECT obj_description('base_orchard_prov_app.events'::regclass, 'pg_class')")
            assert cur.fetchone()[0] == clean_comment
        wh.commit()
        assert [t for t, _ in ddl_writes] == ["accounts"]

        # 4) Re-approve v2 excluding recovery_code -> resumes sync and reverts to updated provenance comment
        cols_v2 = introspect_database_columns(src)
        apply_database_catalog_snapshot(
            wh,
            CatalogDatabaseInfo(
                target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
            ),
            cols_v2,
        )
        acct_fp_v2 = compute_table_schema_fingerprint([c for c in cols_v2 if c.table_name == "accounts"])
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": target.database_id,
                "target_schema": target.target_schema,
                "ops_run_ref": "prov-v2",
                "approved_by": "reviewer@example.test",
                "db_action": "include",
                "tables": {
                    "public.accounts": {
                        "table_action": "include",
                        "table_schema_fingerprint": acct_fp_v2,
                        "columns": {
                            "id": {"action": "include"},
                            "email": {"action": "include"},
                            "notes": {
                                "action": "redact_regex",
                                "rules": [{"pattern": "token=[a-z0-9]+", "replacement": "token=[REDACTED]", "flags": "g"}],
                            },
                            "api_token": {"action": "exclude", "reason": "secret"},
                            "password_hash": {"action": "exclude", "reason": "secret"},
                            "recovery_code": {"action": "exclude", "reason": "secret"},
                        },
                    },
                },
            },
        )
        ddl_writes.clear()
        rep4 = sync_target(target, settings, now=t0 + timedelta(minutes=6))
        assert rep4.status == "ok"
        expected_v2 = (
            "Synced from Orchard (prov-app/prov_comment_src, source table public.accounts). "
            "Excluded secret columns: api_token, password_hash, recovery_code. "
            "Redacted columns: notes."
        )
        with wh.cursor() as cur:
            cur.execute("SELECT obj_description('base_orchard_prov_app.accounts'::regclass, 'pg_class')")
            assert cur.fetchone()[0] == expected_v2
        wh.commit()
        assert ddl_writes == [("accounts", expected_v2)]

        # 5) Another no-op pass after resume again does ZERO DDL
        ddl_writes.clear()
        rep5 = sync_target(target, settings, now=t0 + timedelta(minutes=8))
        assert rep5.status == "ok"
        assert ddl_writes == []
    finally:
        src.close()
        wh.close()


# ---------------------------------------------------------------------------
# Idempotent re-apply of a full-database approval spec
# ---------------------------------------------------------------------------


def _include_table_spec(cols, table: str, *, rationale: str = "", overrides: dict | None = None) -> dict:
    table_cols = [c for c in cols if c.table_name == table]
    columns = {c.column_name: {"action": "include"} for c in table_cols}
    columns.update(overrides or {})
    return {
        "table_action": "include",
        "table_schema_fingerprint": compute_table_schema_fingerprint(table_cols),
        "rationale": rationale,
        "columns": columns,
    }


def _versions(wh, database_id: str) -> dict[str, list[tuple[int, bool]]]:
    with wh.cursor() as cur:
        cur.execute(
            f"SELECT table_name, version, is_current FROM {APPROVALS_TABLE} "
            "WHERE database_id = %s ORDER BY table_name, version",
            (database_id,),
        )
        rows = cur.fetchall()
    wh.commit()
    out: dict[str, list[tuple[int, bool]]] = {}
    for table_name, version, is_current in rows:
        out.setdefault(table_name, []).append((version, is_current))
    return out


def test_full_spec_reapply_after_one_table_drifts_only_resyncs_that_table(pg18, monkeypatch):
    from orpheus_engine.defs.orchard_sync import engine as engine_mod

    src_dsn, wh_dsn = _create_db_pair(pg18, "idem_drift")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    try:
        with src.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE alpha (id SERIAL PRIMARY KEY, name TEXT);
                CREATE TABLE beta (id SERIAL PRIMARY KEY, note TEXT, secret TEXT);
                CREATE TABLE gamma (id SERIAL PRIMARY KEY, body TEXT);
                CREATE TABLE delta (id SERIAL PRIMARY KEY, raw TEXT);
                INSERT INTO alpha (name) VALUES ('a1'), ('a2');
                INSERT INTO beta (note, secret) VALUES ('token sk_abc123', 'x');
                INSERT INTO gamma (body) VALUES ('g1');
                INSERT INTO delta (raw) VALUES ('d1');
                """
            )
            cur.execute("SELECT pg_stat_force_next_flush()")
        src.commit()
        time.sleep(0.3)

        target = _make_target(
            pg18,
            db_name="idem_drift_src",
            database_id="db-idem-drift",
            project_slug="idem-drift",
            target_schema="base_orchard_idem_drift",
        )
        settings = _make_settings(wh_dsn)
        db_info = CatalogDatabaseInfo(
            target.database_id, target.project_id, target.project_slug, target.db_name, target.target_schema
        )

        def _full_spec(cols, run_ref: str) -> dict:
            return {
                "schema_version": 1,
                "database_id": target.database_id,
                "target_schema": target.target_schema,
                "ops_run_ref": run_ref,
                "approved_by": "agent:test",
                "db_action": "include",
                "tables": {
                    "public.alpha": _include_table_spec(cols, "alpha", rationale="Alpha"),
                    "public.beta": _include_table_spec(
                        cols,
                        "beta",
                        rationale="Beta",
                        overrides={
                            "secret": {"action": "exclude", "reason": "secret"},
                            "note": {
                                "action": "redact_regex",
                                "reason": "tokens",
                                "rules": [{"pattern": "sk_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}],
                            },
                        },
                    ),
                    "public.gamma": _include_table_spec(cols, "gamma", rationale="Gamma"),
                    "public.delta": {"table_action": "exclude", "rationale": "Raw dump"},
                },
            }

        cols_v1 = introspect_database_columns(src)
        apply_database_catalog_snapshot(wh, db_info, cols_v1)
        res1 = apply_approval_spec(wh, _full_spec(cols_v1, "runs/idem@1"))
        assert len(res1["approvals"]) == 4 and res1["unchanged"] == []

        # Re-applying the identical spec immediately writes nothing.
        res_same = apply_approval_spec(wh, _full_spec(cols_v1, "runs/idem@1b"))
        assert res_same["approvals"] == []
        assert sorted(u["table_name"] for u in res_same["unchanged"]) == ["alpha", "beta", "delta", "gamma"]
        assert {u["version"] for u in res_same["unchanged"]} == {1}

        full_syncs: list[str] = []
        real_full = engine_mod._sync_full_in_place

        def _tracking_full(read_conn, wh_conn, target_schema, tgt_table, meta, **kw):
            full_syncs.append(tgt_table)
            return real_full(read_conn, wh_conn, target_schema, tgt_table, meta, **kw)

        monkeypatch.setattr(engine_mod, "_sync_full_in_place", _tracking_full)

        t0 = datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)
        rep1 = sync_target(target, settings, now=t0)
        assert rep1.status == "ok"
        assert {r.table_name: r.action for r in rep1.table_results} == {
            "alpha": "synced", "beta": "synced", "gamma": "synced", "delta": "skipped_excluded",
        }
        rep2 = sync_target(target, settings, now=t0 + timedelta(minutes=1))
        assert {r.table_name: r.action for r in rep2.table_results if r.table_name != "delta"} == {
            "alpha": "skipped_unchanged", "beta": "skipped_unchanged", "gamma": "skipped_unchanged",
        }

        # alpha gains a column at source; the catalog notices. Additive-only drift
        # does not pause alpha: it keeps its approved columns and waits for review.
        with src.cursor() as cur:
            cur.execute("ALTER TABLE alpha ADD COLUMN extra TEXT")
        src.commit()
        cols_v2 = introspect_database_columns(src)
        apply_database_catalog_snapshot(wh, db_info, cols_v2)
        rep3 = sync_target(target, settings, now=t0 + timedelta(minutes=2))
        assert {r.table_name: r.action for r in rep3.table_results}["alpha"] == "skipped_unchanged"
        alpha_review = [r for r in load_pending_reviews(wh) if r["table_name"] == "alpha"]
        assert len(alpha_review) == 1
        assert alpha_review[0]["sync_status"] == STATUS_SYNCING
        assert alpha_review[0]["pending_new_columns"] == ["extra"]

        # The reviewer re-applies the whole database's spec with alpha updated.
        before = load_current_approvals(wh, target.database_id)[1]
        res2 = apply_approval_spec(wh, _full_spec(cols_v2, "runs/idem@2"))
        assert [(a["table_name"], a["version"]) for a in res2["approvals"]] == [("alpha", 2)]
        assert sorted((u["table_name"], u["version"]) for u in res2["unchanged"]) == [
            ("beta", 1), ("delta", 1), ("gamma", 1),
        ]
        after = load_current_approvals(wh, target.database_id)[1]
        for name in ("beta", "gamma", "delta"):
            assert after[("public", name)].approval_id == before[("public", name)].approval_id
            assert after[("public", name)].ops_run_ref == "runs/idem@1"
        assert _versions(wh, target.database_id) == {
            "alpha": [(1, False), (2, True)],
            "beta": [(1, True)],
            "delta": [(1, True)],
            "gamma": [(1, True)],
        }

        full_syncs.clear()
        rep4 = sync_target(target, settings, now=t0 + timedelta(minutes=3))
        assert rep4.status == "ok"
        assert {r.table_name: r.action for r in rep4.table_results} == {
            "alpha": "synced",
            "beta": "skipped_unchanged",
            "gamma": "skipped_unchanged",
            "delta": "skipped_excluded",
        }
        assert full_syncs == ["alpha"]
    finally:
        src.close()
        wh.close()


def test_reapply_repairs_unsteady_status_and_bumps_on_rationale_change(pg18):
    _, wh_dsn = _create_db_pair(pg18, "idem_repair")
    wh = psycopg2.connect(wh_dsn)
    try:
        db_id = "db-idem-repair"
        names = ["t_error", "t_drift", "t_pending", "t_missing", "t_calm", "t_excl"]
        cols = [CatalogColumn("public", n, "id", "integer", False, 1) for n in names]
        apply_database_catalog_snapshot(
            wh, CatalogDatabaseInfo(db_id, "proj-r", "repair-app", "appdb", "base_orchard_repair_app"), cols
        )

        def _spec(run_ref: str, *, calm_rationale: str = "Calm", excl_rationale: str = "Not needed") -> dict:
            tables = {f"public.{n}": _include_table_spec(cols, n, rationale=n) for n in names[:4]}
            tables["public.t_calm"] = _include_table_spec(cols, "t_calm", rationale=calm_rationale)
            tables["public.t_excl"] = {"table_action": "exclude", "rationale": excl_rationale}
            return {
                "schema_version": 1,
                "database_id": db_id,
                "target_schema": "base_orchard_repair_app",
                "ops_run_ref": run_ref,
                "approved_by": "agent:test",
                "db_action": "include",
                "tables": tables,
            }

        res1 = apply_approval_spec(wh, _spec("runs/repair@1"))
        assert len(res1["approvals"]) == 6

        # Knock four tables out of their steady state.
        with wh.cursor() as cur:
            for name, status in (("t_error", "error"), ("t_drift", STATUS_DRIFT_PAUSED),
                                 ("t_pending", STATUS_PENDING_INITIAL_REVIEW)):
                cur.execute(
                    f"UPDATE {TABLE_STATUS_TABLE} SET sync_status = %s WHERE database_id = %s AND table_name = %s",
                    (status, db_id, name),
                )
            cur.execute(
                f"DELETE FROM {TABLE_STATUS_TABLE} WHERE database_id = %s AND table_name = 't_missing'",
                (db_id,),
            )
        wh.commit()

        res2 = apply_approval_spec(wh, _spec("runs/repair@2"))
        assert sorted(a["table_name"] for a in res2["approvals"]) == ["t_drift", "t_error", "t_missing", "t_pending"]
        assert sorted(u["table_name"] for u in res2["unchanged"]) == ["t_calm", "t_excl"]
        statuses = load_table_statuses(wh, db_id)
        for name in names[:4]:
            assert statuses[("public", name)].sync_status == STATUS_SYNCING
            assert statuses[("public", name)].approval_version == 2
        assert statuses[("public", "t_calm")].approval_version == 1
        assert statuses[("public", "t_excl")].sync_status == STATUS_EXCLUDED

        # Changing only a rationale is a new approval version (include and exclude alike).
        res3 = apply_approval_spec(
            wh, _spec("runs/repair@3", calm_rationale="Calm, re-reviewed", excl_rationale="Still not needed")
        )
        assert sorted((a["table_name"], a["version"]) for a in res3["approvals"]) == [("t_calm", 2), ("t_excl", 2)]
        assert len(res3["unchanged"]) == 4
        assert load_current_approvals(wh, db_id)[1][("public", "t_calm")].rationale == "Calm, re-reviewed"

        # Changing a column rule is a new version too.
        spec4 = _spec("runs/repair@4", calm_rationale="Calm, re-reviewed", excl_rationale="Still not needed")
        spec4["tables"]["public.t_calm"]["columns"]["id"] = {"action": "include", "reason": "primary key"}
        res4 = apply_approval_spec(wh, spec4)
        assert [(a["table_name"], a["version"]) for a in res4["approvals"]] == [("t_calm", 3)]
    finally:
        wh.close()


def test_reapply_still_rejects_stale_or_invalid_unchanged_tables(pg18):
    _, wh_dsn = _create_db_pair(pg18, "idem_failclosed")
    wh = psycopg2.connect(wh_dsn)
    try:
        db_id = "db-idem-fc"
        db_info = CatalogDatabaseInfo(db_id, "proj-fc", "fc-app", "appdb", "base_orchard_fc_app")
        cols_v1 = [
            CatalogColumn("public", "one", "id", "integer", False, 1),
            CatalogColumn("public", "two", "id", "integer", False, 1),
            CatalogColumn("public", "two", "note", "text", True, 2),
        ]
        apply_database_catalog_snapshot(wh, db_info, cols_v1)

        def _spec(cols, run_ref: str) -> dict:
            return {
                "schema_version": 1,
                "database_id": db_id,
                "target_schema": "base_orchard_fc_app",
                "ops_run_ref": run_ref,
                "approved_by": "agent:test",
                "db_action": "include",
                "tables": {
                    "public.one": _include_table_spec(cols, "one"),
                    "public.two": _include_table_spec(cols, "two"),
                },
            }

        apply_approval_spec(wh, _spec(cols_v1, "runs/fc@1"))
        baseline = _versions(wh, db_id)

        # "two" drifts in the catalog. A spec that still carries two's old fingerprint is
        # rejected even though nothing else changed, and nothing is written for "one".
        cols_v2 = cols_v1 + [CatalogColumn("public", "two", "extra", "text", True, 3)]
        apply_database_catalog_snapshot(wh, db_info, cols_v2)
        stale = _spec(cols_v1, "runs/fc@2")
        with pytest.raises(ApprovalValidationError, match="fingerprint mismatch"):
            apply_approval_spec(wh, stale)
        assert _versions(wh, db_id) == baseline

        # An invalid regex on an otherwise-unchanged table also rejects the whole spec,
        # including the valid change to "two".
        bad = _spec(cols_v2, "runs/fc@3")
        bad["tables"]["public.one"]["columns"]["id"] = {
            "action": "redact_regex",
            "rules": [{"pattern": "[unclosed", "replacement": "x", "flags": "g"}],
        }
        with pytest.raises(ApprovalValidationError, match="Postgres rejected regex"):
            apply_approval_spec(wh, bad)
        assert _versions(wh, db_id) == baseline

        # A table missing from the catalog is still rejected.
        missing = _spec(cols_v2, "runs/fc@4")
        missing["tables"]["public.ghost"] = {
            "table_action": "include",
            "table_schema_fingerprint": "0" * 64,
            "columns": {"id": {"action": "include"}},
        }
        with pytest.raises(ApprovalValidationError, match="not present"):
            apply_approval_spec(wh, missing)
        assert _versions(wh, db_id) == baseline

        res = apply_approval_spec(wh, _spec(cols_v2, "runs/fc@5"))
        assert [(a["table_name"], a["version"]) for a in res["approvals"]] == [("two", 2)]
        assert [(u["table_name"], u["version"]) for u in res["unchanged"]] == [("one", 1)]
    finally:
        wh.close()


def test_exclude_db_reapply_is_a_noop_only_when_nothing_changed(pg18):
    _, wh_dsn = _create_db_pair(pg18, "idem_excl_db")
    wh = psycopg2.connect(wh_dsn)
    try:
        db_id = "db-idem-excl"
        db_info = CatalogDatabaseInfo(db_id, "proj-x", "excl-app", "appdb", "base_orchard_excl_app")
        cols = [
            CatalogColumn("public", "alpha", "id", "integer", False, 1),
            CatalogColumn("public", "beta", "id", "integer", False, 1),
        ]
        apply_database_catalog_snapshot(wh, db_info, cols)

        def _excl(run_ref: str, rationale: str = "Staging only") -> dict:
            return {
                "schema_version": 1,
                "database_id": db_id,
                "target_schema": "base_orchard_excl_app",
                "ops_run_ref": run_ref,
                "approved_by": "agent:test",
                "db_action": "exclude_db",
                "db_rationale": rationale,
            }

        res1 = apply_approval_spec(wh, _excl("runs/x@1"))
        assert [(a["table_name"], a["version"]) for a in res1["approvals"]] == [("*", 1)]
        assert res1["unchanged"] == []

        res2 = apply_approval_spec(wh, _excl("runs/x@2"))
        assert res2["approvals"] == []
        assert [(u["table_name"], u["version"], u["db_action"]) for u in res2["unchanged"]] == [("*", 1, "exclude_db")]
        assert _versions(wh, db_id) == {"*": [(1, True)]}

        # A new rationale is a new version.
        res3 = apply_approval_spec(wh, _excl("runs/x@3", "Staging only, confirmed"))
        assert [(a["table_name"], a["version"]) for a in res3["approvals"]] == [("*", 2)]

        # A table that is no longer excluded under the current approval is repaired.
        with wh.cursor() as cur:
            cur.execute(
                f"UPDATE {TABLE_STATUS_TABLE} SET sync_status = 'error' WHERE database_id = %s AND table_name = 'beta'",
                (db_id,),
            )
        wh.commit()
        res4 = apply_approval_spec(wh, _excl("runs/x@4", "Staging only, confirmed"))
        assert [(a["table_name"], a["version"]) for a in res4["approvals"]] == [("*", 3)]
        statuses = load_table_statuses(wh, db_id)
        assert {k[1]: (s.sync_status, s.approval_version) for k, s in statuses.items()} == {
            "alpha": (STATUS_EXCLUDED, 3),
            "beta": (STATUS_EXCLUDED, 3),
        }

        # A newly cataloged table is excluded under the current approval by the catalog
        # refresh, so re-applying is still a no-op...
        apply_database_catalog_snapshot(wh, db_info, cols + [CatalogColumn("public", "gamma", "id", "integer", False, 1)])
        gamma = load_table_statuses(wh, db_id)[("public", "gamma")]
        assert (gamma.sync_status, gamma.approval_version) == (STATUS_EXCLUDED, 3)
        res5 = apply_approval_spec(wh, _excl("runs/x@5", "Staging only, confirmed"))
        assert res5["approvals"] == []
        # ...but a table without a status row is not steady.
        with wh.cursor() as cur:
            cur.execute(f"DELETE FROM {TABLE_STATUS_TABLE} WHERE database_id = %s AND table_name = 'gamma'", (db_id,))
        wh.commit()
        res5b = apply_approval_spec(wh, _excl("runs/x@5b", "Staging only, confirmed"))
        assert [(a["table_name"], a["version"]) for a in res5b["approvals"]] == [("*", 4)]
        assert load_table_statuses(wh, db_id)[("public", "gamma")].sync_status == STATUS_EXCLUDED

        # Re-including the database writes new versions for every table, since exclude_db closed them.
        res6 = apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": db_id,
                "target_schema": "base_orchard_excl_app",
                "ops_run_ref": "runs/x@6",
                "approved_by": "agent:test",
                "db_action": "include",
                "tables": {"public.alpha": _include_table_spec(cols, "alpha")},
            },
        )
        assert [(a["table_name"], a["version"]) for a in res6["approvals"]] == [("alpha", 1)]
        db_app, _ = load_current_approvals(wh, db_id)
        assert db_app is not None and db_app.db_action == "include" and db_app.version == 5
    finally:
        wh.close()
