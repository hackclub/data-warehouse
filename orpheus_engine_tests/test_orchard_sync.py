"""Unit and real-Postgres integration tests for orchard_sync.

Uses strictly synthetic fixtures (public repo — no real hostnames, emails, or credentials).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
import shutil
import socket
import subprocess
import time

import psycopg2
import pytest

from orpheus_engine.defs.orchard_sync.approvals import (
    STATUS_DRIFT_PAUSED,
    STATUS_EXCLUDED,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_SYNCING,
    apply_approval_spec,
    load_table_statuses,
)
from orpheus_engine.defs.orchard_sync.catalog import (
    CatalogDatabaseInfo,
    apply_database_catalog_snapshot,
)
from orpheus_engine.defs.orchard_sync.cli import (
    DEFAULT_CATALOG_PATH,
    build_parser,
    build_target_from_orchard_payload,
    discover_and_upsert_targets,
    load_sling_managed_orchard_schemas,
    main as cli_main,
)
from orpheus_engine.defs.orchard_sync.orchard_api import OrchardApiClient
from orpheus_engine.defs.orchard_sync.config import (
    OrchardSyncTarget,
    SyncSettings,
    decrypt_password,
    encrypt_password,
    generate_encryption_key,
    resolve_probe_host,
    resolve_read_replica_host,
    resolve_source_host,
    sanitize_target_schema,
    target_table_name,
)
from orpheus_engine.defs.orchard_sync.engine import (
    CycleReport,
    _ensure_target_schema_exists,
    compute_activity_tier,
    is_reconcile_due,
    is_target_due,
    orchard_schema_comment,
    run_cycle,
    run_daemon,
    sanitize_error_message,
    sync_target,
    write_heartbeat,
)
from orpheus_engine.defs.orchard_sync.introspect import (
    STRATEGY_FULL_COPY,
    STRATEGY_INCREMENTAL_APPEND_ID,
    STRATEGY_INCREMENTAL_UPDATED_AT,
    STRATEGY_SKIPPED,
    ColumnSpec,
    TableMetadata,
    TableStats,
    choose_table_strategy,
    compute_schema_hash,
    compute_table_schema_fingerprint,
    introspect_database_columns,
    is_internal_pg_schema,
    map_source_type_to_warehouse,
    normalize_pg_base_type,
)
from orpheus_engine.defs.orchard_sync.state import (
    DbSyncState,
    ensure_orchard_sync_schema,
    load_all_db_states,
    load_enabled_targets,
    load_table_states,
    release_advisory_lock_database,
    try_advisory_lock_database,
    upsert_sync_target,
)
from orpheus_engine.defs.orchard_sync.tunnel import build_relay_argv


# --- Config & encryption -------------------------------------------------------


def test_sanitize_target_schema_rules():
    assert sanitize_target_schema("acme-app") == "base_orchard_acme_app"
    assert sanitize_target_schema("Acme App 2026") == "base_orchard_acme_app_2026"
    assert sanitize_target_schema("acme-app", "analytics", include_db_label=True) == "base_orchard_acme_app_analytics"
    assert sanitize_target_schema("acme-app", "db", include_db_label=True) == "base_orchard_acme_app"

    very_long = sanitize_target_schema("a" * 80)
    assert len(very_long.encode("utf-8")) <= 63
    assert very_long.startswith("base_orchard_")
    assert very_long == sanitize_target_schema("a" * 80)

    with pytest.raises(ValueError):
        sanitize_target_schema("!!!")


def test_resolve_source_host_prefers_read_replica():
    single = OrchardSyncTarget(
        database_id="db-1",
        project_id="proj-1",
        project_slug="acme",
        db_name="acme_db",
        target_schema="base_orchard_acme",
        internal_host="pg-db-rw.demo-ns.svc.cluster.local",
        ro_host="pg-db-ro.demo-ns.svc.cluster.local",
        replicas=1,
        port=5432,
        reader_user="reader",
        password="synthetic-test-password",
    )
    assert resolve_probe_host(single) == "pg-db-rw.demo-ns.svc.cluster.local"
    assert resolve_read_replica_host(single) is None
    assert resolve_source_host(single) == "pg-db-rw.demo-ns.svc.cluster.local"
    assert "synthetic-test-password" not in repr(single)

    multi = OrchardSyncTarget(
        database_id="db-2",
        project_id="proj-2",
        project_slug="acme-multi",
        db_name="acme_db",
        target_schema="base_orchard_acme_multi",
        internal_host="pg-db-rw.demo-ns.svc.cluster.local",
        ro_host="pg-db-ro.demo-ns.svc.cluster.local",
        replicas=2,
        port=5432,
        reader_user="reader",
        password="synthetic-test-password",
    )
    # Stats probes MUST always hit primary even when replicas > 1.
    assert resolve_probe_host(multi) == "pg-db-rw.demo-ns.svc.cluster.local"
    assert resolve_read_replica_host(multi) == "pg-db-ro.demo-ns.svc.cluster.local"
    assert resolve_source_host(multi) == "pg-db-ro.demo-ns.svc.cluster.local"


def test_password_encryption_roundtrip_and_redaction():
    key1 = generate_encryption_key()
    key2 = generate_encryption_key()
    ciphertext = encrypt_password("synthetic-secret-value", key1)
    assert "synthetic-secret-value" not in ciphertext
    assert decrypt_password(ciphertext, key1) == "synthetic-secret-value"

    with pytest.raises(ValueError):
        decrypt_password(ciphertext, key2)
    with pytest.raises(ValueError):
        encrypt_password("synthetic-secret-value", "not-a-fernet-key")

    err = RuntimeError(
        "failed postgresql://reader:topsecret123@198.51.100.1:5432/db "
        "password='quoted secret value' raw=verbatim-pw-99"
    )
    redacted = sanitize_error_message(err, secrets_to_redact=("verbatim-pw-99",))
    assert "topsecret123" not in redacted
    assert "quoted secret value" not in redacted
    assert "verbatim-pw-99" not in redacted
    assert "[REDACTED]" in redacted

    settings = SyncSettings(
        warehouse_url="postgresql://wh:super-secret-url-pw@127.0.0.1:5432/wh",
        encryption_key=key1,
    )
    assert "super-secret-url-pw" not in repr(settings)
    assert key1 not in repr(settings)


def test_target_table_name_handles_non_public_and_long_names():
    assert target_table_name("public", "users") == "users"
    assert target_table_name("analytics", "events") == "analytics__events"
    long_name = target_table_name("analytics", "x" * 70)
    assert len(long_name.encode("utf-8")) <= 63
    assert long_name == target_table_name("analytics", "x" * 70)


def test_build_target_from_orchard_payload():
    payload = {
        "id": "11111111-1111-1111-1111-111111111111",
        "projectId": "22222222-2222-2222-2222-222222222222",
        "name": "primary",
        "dbName": "demo_prod",
        "dbUser": "u_demo_prod",
        "dbPassword": "synthetic-password-123",
        "internalHost": "pg-primary-rw.demo-ns.svc.cluster.local:5432",
        "endpoints": {"ro": "pg-primary-ro.demo-ns.svc.cluster.local"},
        "replicas": 2,
        "project": {"id": "22222222-2222-2222-2222-222222222222", "slug": "demo-app"},
    }
    target = build_target_from_orchard_payload(payload)
    assert target.target_schema == "base_orchard_demo_app"
    assert target.internal_host == "pg-primary-rw.demo-ns.svc.cluster.local"
    assert target.ro_host == "pg-primary-ro.demo-ns.svc.cluster.local"
    assert target.replicas == 2
    assert resolve_source_host(target) == "pg-primary-ro.demo-ns.svc.cluster.local"


def test_build_target_from_orchard_payload_connection_string_fallback():
    payload = {
        "id": "33333333-3333-3333-3333-333333333333",
        "projectId": "44444444-4444-4444-4444-444444444444",
        "name": "appdb",
        "dbName": None,
        "dbUser": None,
        "dbPassword": None,
        "connectionString": "postgresql://u_app:p%40ss%2Fword%3A1@pg-app-rw.demo-ns.svc.cluster.local:5432/app_prod?sslmode=require",
        "internalHost": "pg-app-rw.demo-ns.svc.cluster.local",
        "replicas": 1,
        "project": {"id": "44444444-4444-4444-4444-444444444444", "slug": "demo-connstr"},
    }
    target = build_target_from_orchard_payload(payload)
    assert target.reader_user == "u_app"
    assert target.password == "p@ss/word:1"
    assert target.db_name == "app_prod"
    assert target.port == 5432

    masked_payload = {
        **payload,
        "connectionString": "postgresql://u_app:****@pg-app-rw.demo-ns.svc.cluster.local:5432/app_prod",
    }
    with pytest.raises(ValueError, match="masked password"):
        build_target_from_orchard_payload(masked_payload)

    merged = build_target_from_orchard_payload(
        masked_payload,
        connection={
            "host": "pg-app-rw.demo-ns.svc.cluster.local",
            "port": 5432,
            "user": "u_app",
            "password": "real-synthetic-password",
            "database": "app_prod",
        },
    )
    assert merged.password == "real-synthetic-password"
    assert merged.reader_user == "u_app"

    # Masked dbPassword in payload must fall through to unmasked connectionString password.
    fallthrough = build_target_from_orchard_payload(
        {**masked_payload, "dbPassword": "****"},
        connection={
            "connectionString": "postgresql://u_app:real%23pw@pg-app-rw.demo-ns.svc.cluster.local:5432/app_prod",
        },
    )
    assert fallthrough.password == "real#pw"


def test_orchard_api_client_redacts_token_and_normalizes_base():
    secret_tok = "orch_synthetic_test_token_123456"
    c1 = OrchardApiClient("https://orchard.example.test/", secret_tok)
    c2 = OrchardApiClient("https://orchard.example.test/apiv1/", secret_tok)
    try:
        assert c1.api_base == "https://orchard.example.test/apiv1"
        assert c2.api_base == "https://orchard.example.test/apiv1"
        assert secret_tok not in repr(c1)
    finally:
        c1.close()
        c2.close()


def test_orchard_sync_has_zero_pdw_dependency():
    from pathlib import Path

    repo_root = Path(__file__).resolve().parents[1]
    pkg_dir = repo_root / "orpheus_engine" / "defs" / "orchard_sync"
    extra_files = [
        repo_root / "scripts" / "orchard_sync.py",
        repo_root / "scripts" / "start_orchard_sync.sh",
        repo_root / "docker_deploy" / "Dockerfile.orchard-sync",
        repo_root / "bin" / "warehouse-orchard-sync",
        repo_root / "bin" / "_warehouse_orchard_sync_container.py",
    ]
    for path in [*pkg_dir.glob("*.py"), *extra_files]:
        text = path.read_text(encoding="utf-8")
        assert "pdw" not in text.lower(), f"Forbidden pdw reference found in {path}"


def test_discover_and_upsert_targets_filters_stopped_and_disambiguates(monkeypatch):
    class _FakeClient:
        def list_databases(self, *, org_id=None):
            return [
                {"id": "db-1", "status": "ready", "project": {"id": "p1", "slug": "multi-app"}},
                {"id": "db-2", "status": "ready", "project": {"id": "p1", "slug": "multi-app"}},
                {"id": "db-stopped", "status": "stopped", "project": {"id": "p2", "slug": "idle-app"}},
                {"id": "db-broken", "status": "ready", "project": {"id": "p3", "slug": "broken-app"}},
            ]

        def get_database(self, database_id, *, fast=True):
            assert fast is True
            if database_id == "db-broken":
                raise RuntimeError("boom")
            label = "primary" if database_id == "db-1" else "analytics"
            return {
                "id": database_id,
                "projectId": "p1",
                "name": label,
                "internalHost": f"pg-{label}-rw.demo.svc.cluster.local",
                "replicas": 1,
                "project": {"id": "p1", "slug": "multi-app"},
            }

        def get_database_connection(self, database_id):
            return {
                "host": "pg-rw.demo.svc.cluster.local",
                "port": 5432,
                "user": "u_demo",
                "password": "synthetic-password-xyz",
                "database": "app_prod",
            }

    upserted = []
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.ensure_orchard_sync_schema", lambda _conn: None)
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.upsert_sync_target",
        lambda _conn, target, _key: upserted.append(target),
    )

    summary = discover_and_upsert_targets(_FakeClient(), object(), generate_encryption_key())  # type: ignore[arg-type]
    assert summary["discovered"] == 3
    assert [t.target_schema for t in upserted] == [
        "base_orchard_multi_app_primary",
        "base_orchard_multi_app_analytics",
    ]
    assert len(summary["skipped"]) == 1 and summary["skipped"][0]["database_id"] == "db-stopped"
    assert len(summary["errors"]) == 1 and summary["errors"][0]["database_id"] == "db-broken"
    assert summary["skipped_sling_managed"] == 0


# --- Sling coexistence guard ----------------------------------------------------


def _write_catalog(tmp_path, schemas):
    full_schemas = [
        {
            "layer": "base",
            "domain": "test",
            "status": "live",
            "discoverable": True,
            "access": "agents",
            "comment": "synthetic test entry",
            **entry,
        }
        for entry in schemas
    ]
    path = tmp_path / "warehouse_catalog.json"
    path.write_text(json.dumps({"version": 1, "schemas": full_schemas}))
    return path


def test_load_sling_managed_orchard_schemas_reads_only_sling_base_orchard(tmp_path):
    catalog = _write_catalog(
        tmp_path,
        [
            {"name": "base_orchard_legacy_app", "source": "sling"},
            {"name": "base_orchard_new_app", "source": "orchard_sync"},
            {"name": "base_other_source", "source": "sling"},
            {"name": "marts_demo", "source": "dbt"},
        ],
    )
    assert load_sling_managed_orchard_schemas(catalog) == frozenset({"base_orchard_legacy_app"})


def test_default_catalog_declares_sling_orchard_mirrors():
    assert DEFAULT_CATALOG_PATH.name == "warehouse_catalog.json"
    assert DEFAULT_CATALOG_PATH.is_file()
    managed = load_sling_managed_orchard_schemas()
    assert managed and all(name.startswith("base_orchard_") for name in managed)


def test_load_sling_managed_orchard_schemas_fails_closed(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_sling_managed_orchard_schemas(tmp_path / "missing.json")
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"version": 1}))
    with pytest.raises(ValueError):
        load_sling_managed_orchard_schemas(bad)


class _SlingFakeClient:
    def list_databases(self, *, org_id=None):
        return [
            {"id": "db-legacy", "status": "ready", "project": {"id": "p1", "slug": "legacy-app"}},
            {"id": "db-new", "status": "ready", "project": {"id": "p2", "slug": "new-app"}},
        ]

    def get_database(self, database_id, *, fast=True):
        slug = "legacy-app" if database_id == "db-legacy" else "new-app"
        return {
            "id": database_id,
            "name": "main",
            "internalHost": f"pg-{slug}-rw.demo.svc.cluster.local",
            "project": {"id": f"proj-{slug}", "slug": slug},
        }

    def get_database_connection(self, database_id):
        return {"user": "u_demo", "password": "synthetic-password-xyz", "database": "app_prod"}


def _patch_state(monkeypatch):
    upserted = []
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.ensure_orchard_sync_schema", lambda _conn: None)
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.upsert_sync_target",
        lambda _conn, target, _key: upserted.append(target),
    )
    return upserted


def test_discover_skips_sling_managed_schemas_by_default(monkeypatch, tmp_path, caplog):
    catalog = _write_catalog(tmp_path, [{"name": "base_orchard_legacy_app", "source": "sling"}])
    upserted = _patch_state(monkeypatch)
    with caplog.at_level("WARNING"):
        summary = discover_and_upsert_targets(
            _SlingFakeClient(), object(), generate_encryption_key(), catalog_path=catalog  # type: ignore[arg-type]
        )
    assert [t.target_schema for t in upserted] == ["base_orchard_new_app"]
    assert summary["skipped_sling_managed"] == 1
    assert summary["skipped"] == [
        {
            "database_id": "db-legacy",
            "project_slug": "legacy-app",
            "target_schema": "base_orchard_legacy_app",
            "reason": "sling_managed",
        }
    ]
    assert [e["target_schema"] for e in summary["enrolled"]] == ["base_orchard_new_app"]
    assert "base_orchard_legacy_app is a Sling mirror" in caplog.text
    assert "synthetic-password-xyz" not in caplog.text + json.dumps(summary)


def test_discover_include_sling_managed_opts_in(monkeypatch, tmp_path):
    upserted = _patch_state(monkeypatch)
    summary = discover_and_upsert_targets(
        _SlingFakeClient(),
        object(),  # type: ignore[arg-type]
        generate_encryption_key(),
        include_sling_managed=True,
        catalog_path=tmp_path / "never-read.json",
    )
    assert sorted(t.target_schema for t in upserted) == ["base_orchard_legacy_app", "base_orchard_new_app"]
    assert summary["skipped_sling_managed"] == 0 and summary["skipped"] == []


def test_discover_targets_cli_flag():
    parser = build_parser()
    assert parser.parse_args(["discover-targets"]).include_sling_managed is False
    assert parser.parse_args(["discover-targets", "--include-sling-managed"]).include_sling_managed is True


# --- Schema comments ------------------------------------------------------------


def _render_sql(query):
    """Render psycopg2.sql objects without a server connection."""
    from psycopg2 import sql as pg_sql

    if isinstance(query, str):
        return query
    if isinstance(query, pg_sql.Composed):
        return "".join(_render_sql(part) for part in query.seq)
    if isinstance(query, pg_sql.SQL):
        return query.string
    if isinstance(query, pg_sql.Identifier):
        return ".".join('"' + part + '"' for part in query.strings)
    raise TypeError(type(query))


class _RecordingCursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, params=None):
        text = _render_sql(query)
        self.conn.executed.append((text, params))

    def fetchone(self):
        return self.conn.namespace_row


class _RecordingConn:
    def __init__(self, namespace_row):
        self.namespace_row = namespace_row
        self.executed = []
        self.commits = 0

    def cursor(self):
        return _RecordingCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


def _demo_target(**overrides):
    fields = dict(
        database_id="demo-db-1",
        project_id="demo-proj-1",
        project_slug="demo-app",
        db_name="app_prod",
        target_schema="base_orchard_demo_app",
        internal_host="pg-demo-rw.demo.svc.cluster.local",
        port=5432,
        reader_user="u_demo",
        password="synthetic-password-xyz",
    )
    fields.update(overrides)
    return OrchardSyncTarget(**fields)


def test_orchard_schema_comment_names_slug_and_id_only():
    target = _demo_target()
    comment = orchard_schema_comment(target)
    assert "orchard_sync" in comment
    assert "demo-app" in comment and "demo-db-1" in comment
    for leaked in ("synthetic-password-xyz", "svc.cluster.local", "u_demo", "app_prod"):
        assert leaked not in comment
    odd = orchard_schema_comment(_demo_target(project_slug="x'; DROP SCHEMA y; --"))
    assert odd.startswith("Orchard project x-DROP-SCHEMA-y: ") and ";" not in odd


def _executed_sql(conn):
    return [text for text, _ in conn.executed]


@pytest.mark.parametrize(
    "namespace_row, expect_create, expect_comment",
    [
        (None, True, True),  # missing schema: create it and set the comment
        (("Old comment",), False, True),  # existing schema with another comment
        ((None,), False, True),  # existing schema with no comment
    ],
)
def test_ensure_target_schema_sets_comment(namespace_row, expect_create, expect_comment):
    comment = orchard_schema_comment(_demo_target())
    conn = _RecordingConn(namespace_row)
    _ensure_target_schema_exists(conn, "base_orchard_demo_app", comment)
    statements = _executed_sql(conn)
    assert any("CREATE SCHEMA" in s for s in statements) is expect_create
    comment_calls = [(t, p) for t, p in conn.executed if "COMMENT ON SCHEMA" in t]
    assert bool(comment_calls) is expect_comment
    assert comment_calls[0][1] == (comment,)
    assert comment_calls[0][0] == 'COMMENT ON SCHEMA "base_orchard_demo_app" IS %s'
    # Re-running once the comment is stored changes nothing.
    conn.executed.clear()
    conn.namespace_row = (comment,)
    _ensure_target_schema_exists(conn, "base_orchard_demo_app", comment)
    assert len(conn.executed) == 1


def test_ensure_target_schema_is_a_noop_when_comment_matches():
    comment = orchard_schema_comment(_demo_target())
    conn = _RecordingConn((comment,))
    _ensure_target_schema_exists(conn, "base_orchard_demo_app", comment)
    assert len(conn.executed) == 1 and "pg_namespace" in conn.executed[0][0]
    assert conn.commits == 0


def test_build_relay_argv_single_and_multi_hop():
    one_hop = build_relay_argv(
        ["python3", "-c", "print('hi')"],
        relay_command=["ssh", "user@host.example"],
    )
    assert one_hop == ["ssh", "user@host.example", "python3 -c 'print('\"'\"'hi'\"'\"')'"]

    two_hop = build_relay_argv(
        ["python3", "-c", "print(1)"],
        relay_command=["ssh", "jump.example", "ssh", "target.example"],
    )
    assert two_hop[:4] == ["ssh", "jump.example", "ssh", "target.example"]
    # Outer shell unquotes once for hop 1, leaving a quoted command for hop 2.
    assert two_hop[4] == "'python3 -c '\"'\"'print(1)'\"'\"''"

    with pytest.raises(RuntimeError):
        build_relay_argv(["true"], relay_command=["echo", "not-ssh"])


# --- Internal PG schema filter -------------------------------------------------


@pytest.mark.parametrize(
    ("schema", "expected_internal"),
    [
        ("public", False),
        ("analytics", False),
        ("pg_catalog", True),
        ("information_schema", True),
        ("pg_toast", True),
        ("pg_temp_1", True),
        ("pg_toast_temp_1", True),
        ("_orchard", True),
        ("repack", True),
        ("pgbouncer", True),
        ("pg_partman", True),
        ("__orchard_stage_tmp", True),
    ],
)
def test_is_internal_pg_schema(schema: str, expected_internal: bool):
    assert is_internal_pg_schema(schema) is expected_internal


# --- Type mapping & strategy ---------------------------------------------------


def test_map_source_type_to_warehouse():
    assert normalize_pg_base_type("timestamp(6) without time zone") == "timestamp without time zone"
    assert normalize_pg_base_type("timestamp(3) with time zone") == "timestamp with time zone"
    assert normalize_pg_base_type("time(6) with time zone") == "time with time zone"
    assert map_source_type_to_warehouse("bigint") == ("bigint", False)
    assert map_source_type_to_warehouse("character varying(255)") == ("character varying(255)", False)
    assert map_source_type_to_warehouse("numeric(12,2)") == ("numeric(12,2)", False)
    assert map_source_type_to_warehouse("timestamp(6) without time zone") == ("timestamp(6) without time zone", False)
    assert map_source_type_to_warehouse("timestamp(3) with time zone") == ("timestamp(3) with time zone", False)
    assert map_source_type_to_warehouse("text[]", elem_typtype="b") == ("text[]", False)
    assert map_source_type_to_warehouse("project_status", typtype="e", type_namespace="public") == ("text", True)
    assert map_source_type_to_warehouse("project_status[]", typtype="b", elem_typtype="e", type_namespace="public") == ("text[]", True)
    assert map_source_type_to_warehouse("citext", typtype="b", type_namespace="public") == ("text", True)


def test_choose_table_strategy():
    cols_updated = (
        ColumnSpec("id", "bigint", "bigint", False, False, 1),
        ColumnSpec("name", "text", "text", False, True, 2),
        ColumnSpec("updated_at", "timestamp(6) without time zone", "timestamp(6) without time zone", False, False, 3),
    )
    stats_mut = TableStats("public", "projects", 100, 20, 2, 98)

    # Indexed NOT NULL precision timestamp updated_at -> incremental_updated_at
    meta_idx = TableMetadata(
        "public",
        "projects",
        cols_updated,
        {},
        ("id",),
        frozenset({"id", "updated_at"}),
        compute_schema_hash(cols_updated, ("id",)),
    )
    assert choose_table_strategy(meta_idx, stats_mut).strategy == STRATEGY_INCREMENTAL_UPDATED_AT

    # Nullable updated_at must NOT use incremental_updated_at (would skip NULL rows)
    cols_nullable_updated = (
        ColumnSpec("id", "bigint", "bigint", False, False, 1),
        ColumnSpec("updated_at", "timestamp with time zone", "timestamp with time zone", False, True, 2),
    )
    meta_nullable = TableMetadata(
        "public",
        "projects",
        cols_nullable_updated,
        {},
        ("id",),
        frozenset({"id", "updated_at"}),
        compute_schema_hash(cols_nullable_updated, ("id",)),
    )
    assert choose_table_strategy(meta_nullable, stats_mut).strategy == STRATEGY_FULL_COPY

    # Unindexed updated_at + large mutable -> full_copy with is_large_unindexed=True
    meta_noidx = TableMetadata(
        "public",
        "projects",
        cols_updated,
        {},
        ("id",),
        frozenset({"id"}),
        compute_schema_hash(cols_updated, ("id",)),
    )
    plan_large = choose_table_strategy(
        meta_noidx,
        TableStats("public", "projects", 100_000, 500, 10, 99_990),
        small_table_row_threshold=50_000,
    )
    assert plan_large.strategy == STRATEGY_FULL_COPY
    assert plan_large.is_large_unindexed is True

    # Append-only integer PK -> incremental_append_id only when stats are reliable
    stats_append = TableStats("public", "events", 5000, 0, 0, 5000)
    assert choose_table_strategy(meta_noidx, stats_append, stats_reliable=True).strategy == STRATEGY_INCREMENTAL_APPEND_ID
    assert choose_table_strategy(meta_noidx, stats_append, stats_reliable=False).strategy == STRATEGY_FULL_COPY

    # No safe columns -> skipped
    meta_empty = TableMetadata("public", "secrets", (), {"token": "token_column"}, (), frozenset(), "deadbeef")
    assert choose_table_strategy(meta_empty, stats_mut).strategy == STRATEGY_SKIPPED


# --- Adaptive cadence ----------------------------------------------------------


def test_adaptive_cadence_and_reconcile_rules():
    settings = SyncSettings(
        warehouse_url="postgresql://user:pass@127.0.0.1:5432/wh",
        encryption_key=generate_encryption_key(),
    )
    now = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)

    assert compute_activity_tier(now - timedelta(minutes=2), now, settings) == "hot"
    assert compute_activity_tier(now - timedelta(hours=2), now, settings) == "warm"
    assert compute_activity_tier(now - timedelta(days=3), now, settings) == "cold"
    # Explicit sync_tier override is honored
    assert compute_activity_tier(now - timedelta(days=3), now, settings, sync_tier="hot") == "hot"
    assert compute_activity_tier(now - timedelta(seconds=5), now, settings, sync_tier="cold") == "cold"

    assert is_target_due(None, now, settings) is True

    hot_recent = DbSyncState(
        database_id="db-1",
        target_schema="base_orchard_a",
        project_id="p1",
        activity_tier="hot",
        last_probed_at=now - timedelta(seconds=30),
        last_synced_at=now - timedelta(seconds=30),
        last_change_at=now - timedelta(seconds=30),
        last_reconciled_at=now - timedelta(hours=1),
        last_stats_reset=now - timedelta(days=1),
        table_count=3,
        rows_synced_last_run=5,
        last_duration_ms=20,
        consecutive_errors=0,
        last_error=None,
    )
    assert is_target_due(hot_recent, now, settings) is False
    assert is_target_due(hot_recent, now + timedelta(seconds=31), settings) is True

    # Stats reset triggers immediate reconciliation
    assert is_reconcile_due(hot_recent, now - timedelta(days=1), now, settings) is False
    assert is_reconcile_due(hot_recent, now - timedelta(minutes=5), now, settings) is True
    assert is_reconcile_due(hot_recent, now - timedelta(days=1), now + timedelta(hours=25), settings) is True


# --- Real Postgres end-to-end integration test ---------------------------------


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def ephemeral_pg():
    if shutil.which("docker") is None:
        pytest.skip("docker not available for real-Postgres orchard_sync integration test")
    port = _free_port()
    name = f"orchard-sync-test-{os.getpid()}-{port}"
    pw = "test_orchard_sync_pw"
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
    deadline = time.monotonic() + 25.0
    while time.monotonic() < deadline:
        try:
            conn = psycopg2.connect(dsn, connect_timeout=2)
            conn.close()
            break
        except Exception:
            time.sleep(0.3)
    else:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
        pytest.fail("Timed out waiting for ephemeral Postgres container")

    try:
        yield {"port": port, "password": pw, "admin_dsn": dsn}
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def test_end_to_end_real_postgres_sync_and_rls(ephemeral_pg):
    port = ephemeral_pg["port"]
    pw = ephemeral_pg["password"]
    admin = psycopg2.connect(ephemeral_pg["admin_dsn"])
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute("CREATE DATABASE src_app")
        cur.execute("CREATE DATABASE wh_target")
        cur.execute("CREATE ROLE reader_agent LOGIN PASSWORD 'agent_pw'")
        cur.execute("GRANT pg_read_all_data TO reader_agent")
    admin.close()

    src_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/src_app"
    wh_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/wh_target"
    agent_wh_dsn = f"postgresql://reader_agent:agent_pw@127.0.0.1:{port}/wh_target"

    # Build realistic source DB with ENUMs, secret columns, append-only, keyless,
    # composite PK-only join table, and excluded framework/credential tables.
    src = psycopg2.connect(src_dsn)
    with src.cursor() as cur:
        cur.execute("CREATE TYPE project_status AS ENUM ('draft', 'shipped', 'archived')")
        cur.execute(
            """
            CREATE TABLE users (
                id BIGSERIAL PRIMARY KEY,
                handle TEXT NOT NULL,
                status project_status NOT NULL,
                tags project_status[] NOT NULL,
                password_digest TEXT NOT NULL,
                api_key TEXT,
                token_balance INTEGER NOT NULL DEFAULT 0,
                token_expires_at TIMESTAMPTZ,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX idx_users_updated_at ON users (updated_at);
            INSERT INTO users (handle, status, tags, password_digest, api_key, token_balance, updated_at)
            VALUES
                ('alpha', 'draft', ARRAY['draft']::project_status[], 'secret-hash-1', 'sk-live-1', 10, '2026-12-09T10:00:00Z'),
                ('beta', 'shipped', ARRAY['draft','shipped']::project_status[], 'secret-hash-2', 'sk-live-2', 25, '2026-12-09T10:05:00Z'),
                ('gamma', 'archived', ARRAY['archived']::project_status[], 'secret-hash-3', NULL, 5, '2026-12-09T10:10:00Z');

            CREATE TABLE events (
                id BIGSERIAL PRIMARY KEY,
                event_name TEXT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            INSERT INTO events (event_name) VALUES ('signup'), ('ship');

            CREATE TABLE memberships (
                user_id BIGINT NOT NULL,
                team_id BIGINT NOT NULL,
                PRIMARY KEY (user_id, team_id)
            );
            INSERT INTO memberships VALUES (1, 10), (2, 10);

            CREATE TABLE metrics_log (
                metric TEXT NOT NULL,
                val DOUBLE PRECISION NOT NULL
            );
            INSERT INTO metrics_log VALUES ('latency_ms', 12.5);

            CREATE TABLE temp_drop_me (id INT PRIMARY KEY, note TEXT);
            INSERT INTO temp_drop_me VALUES (1, 'soon gone');

            CREATE TABLE articles (
                id BIGSERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                subtitle TEXT,
                score INTEGER NOT NULL DEFAULT 1,
                title_upper TEXT GENERATED ALWAYS AS (upper(title)) STORED,
                meta_json JSON,
                doc_xml XML,
                updated_at TIMESTAMP(6) WITHOUT TIME ZONE NOT NULL
            );
            CREATE INDEX idx_articles_updated_at ON articles (updated_at);
            INSERT INTO articles (title, subtitle, score, meta_json, doc_xml, updated_at)
            VALUES
                ('hello', 'sub-1', 10, '{"a": 1}'::json, '<doc>one</doc>'::xml, '2026-12-09 10:00:00.123456'),
                ('world', 'sub-2', 20, '{"b": 2}'::json, '<doc>two</doc>'::xml, '2026-12-09 10:05:00.654321');

            CREATE TABLE hash_only_ts (
                id BIGSERIAL PRIMARY KEY,
                updated_at TIMESTAMPTZ NOT NULL
            );
            CREATE INDEX idx_hash_only_ts ON hash_only_ts USING HASH (updated_at);
            INSERT INTO hash_only_ts (updated_at) VALUES ('2026-12-09T10:00:00Z');

            CREATE TABLE sessions (id TEXT PRIMARY KEY, session_token TEXT);
            INSERT INTO sessions VALUES ('s1', 'tok-secret');

            CREATE TABLE solid_queue_jobs (id BIGSERIAL PRIMARY KEY, payload TEXT);
            INSERT INTO solid_queue_jobs (payload) VALUES ('job1');
            """
        )
    src.commit()
    # Flush Postgres stats collector quickly so pg_stat_user_tables reflects writes.
    with src.cursor() as cur:
        cur.execute("SELECT pg_stat_force_next_flush()")
    src.commit()

    enc_key = generate_encryption_key()
    settings = SyncSettings(
        warehouse_url=wh_dsn,
        encryption_key=enc_key,
        source_sslmode="disable",
        reconcile_interval_s=86_400,
    )
    target = OrchardSyncTarget(
        database_id="demo-db-1",
        project_id="demo-proj-1",
        project_slug="demo-app",
        db_name="src_app",
        target_schema="base_orchard_demo_app",
        internal_host="127.0.0.1",
        port=port,
        reader_user="postgres",
        password=pw,
    )

    wh = psycopg2.connect(wh_dsn)
    ensure_orchard_sync_schema(wh)
    upsert_sync_target(wh, target, enc_key)
    loaded = load_enabled_targets(wh, enc_key)
    assert len(loaded) == 1 and loaded[0].password == pw

    # Verify RLS on private.orchard_sync_targets blocks pg_read_all_data login!
    agent_conn = psycopg2.connect(agent_wh_dsn)
    with agent_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM private.orchard_sync_targets")
        assert cur.fetchone()[0] == 0
    agent_conn.close()

    # --- Cycle 0: Fail-closed before any approvals ---
    t_pre = datetime(2026, 12, 9, 11, 55, 0, tzinfo=timezone.utc)
    cycle0 = run_cycle(settings, force_all=True, now=t_pre)
    assert cycle0.ok_count == 1 and cycle0.error_count == 0
    assert cycle0.reports[0].tables_synced == 0
    assert cycle0.reports[0].tables_skipped == 9
    statuses0 = load_table_statuses(wh, "demo-db-1")
    assert all(st.sync_status == STATUS_PENDING_INITIAL_REVIEW for st in statuses0.values())
    with wh.cursor() as cur:
        cur.execute("SELECT to_regnamespace('base_orchard_demo_app')")
        assert cur.fetchone()[0] is None
    wh.commit()

    def _sync_catalog_and_approve(
        *,
        exclude_tables: set[str] = frozenset({"sessions", "solid_queue_jobs"}),
        exclude_cols_by_table: dict[str, set[str]] | None = None,
        only_tables: set[str] | None = None,
        run_ref: str = "runs/2026-12-09-1200-review.md@deadbeef",
    ) -> None:
        exclude_cols = exclude_cols_by_table or {
            "users": {"password_digest", "api_key", "oauth_access_token"}
        }
        cols = introspect_database_columns(src)
        db_info = CatalogDatabaseInfo(
            database_id=target.database_id,
            project_id=target.project_id,
            project_slug=target.project_slug,
            db_name=target.db_name,
            target_schema=target.target_schema,
        )
        apply_database_catalog_snapshot(wh, db_info, cols)
        by_tbl: dict[tuple[str, str], list] = {}
        for c in cols:
            by_tbl.setdefault((c.source_schema, c.table_name), []).append(c)
        tables_spec: dict[str, dict] = {}
        for (s_schema, t_name), t_cols in by_tbl.items():
            if only_tables is not None and t_name not in only_tables:
                continue
            key = f"{s_schema}.{t_name}"
            if t_name in exclude_tables:
                tables_spec[key] = {
                    "table_action": "exclude",
                    "rationale": f"Excluded {t_name}",
                }
            else:
                excl_set = exclude_cols.get(t_name, set())
                tables_spec[key] = {
                    "table_action": "include",
                    "table_schema_fingerprint": compute_table_schema_fingerprint(t_cols),
                    "rationale": f"Approved {t_name}",
                    "columns": {
                        c.column_name: (
                            {"action": "exclude", "reason": "credential_column"}
                            if c.column_name in excl_set
                            else {"action": "include"}
                        )
                        for c in t_cols
                    },
                }
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": target.database_id,
                "target_schema": target.target_schema,
                "ops_run_ref": run_ref,
                "approved_by": "agent:data-warehouse-ops",
                "db_action": "include",
                "db_rationale": "Initial review",
                "tables": tables_spec,
            },
        )

    _sync_catalog_and_approve()

    # --- Cycle 1: Initial full sync ---
    t0 = datetime(2026, 12, 9, 12, 0, 0, tzinfo=timezone.utc)
    cycle1 = run_cycle(settings, force_all=True, now=t0)
    assert cycle1.ok_count == 1 and cycle1.error_count == 0
    rep1 = cycle1.reports[0]
    assert rep1.status == "ok"
    assert rep1.tables_synced == 7
    assert rep1.tables_skipped == 2  # sessions + solid_queue_jobs

    with wh.cursor() as cur:
        cur.execute("SELECT obj_description('base_orchard_demo_app'::regnamespace, 'pg_namespace')")
        schema_comment = cur.fetchone()[0]
        assert schema_comment.startswith(orchard_schema_comment(target))
        assert "syncing=7" in schema_comment
        assert "excluded=2" in schema_comment
    wh.commit()

    with wh.cursor() as cur:
        # Excluded tables must NOT exist in target schema
        cur.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'base_orchard_demo_app' ORDER BY 1"
        )
        assert [r[0] for r in cur.fetchall()] == [
            "articles",
            "events",
            "hash_only_ts",
            "memberships",
            "metrics_log",
            "temp_drop_me",
            "users",
        ]

        # Secret columns must NOT exist on users; ENUM & ENUM[] mapped to text / text[]
        cur.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'base_orchard_demo_app' AND table_name = 'users' ORDER BY ordinal_position"
        )
        user_cols = [r[0] for r in cur.fetchall()]
        assert "password_digest" not in user_cols
        assert "api_key" not in user_cols
        assert "token_balance" in user_cols
        assert "token_expires_at" in user_cols

        # Precision timestamp(6) without time zone + generated stored column preserved natively
        cur.execute(
            """
            SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod)
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'base_orchard_demo_app' AND c.relname = 'articles' AND a.attnum > 0 AND NOT a.attisdropped
            """
        )
        article_types = dict(cur.fetchall())
        assert article_types["updated_at"] == "timestamp(6) without time zone"
        assert article_types["meta_json"] == "json"
        assert article_types["doc_xml"] == "xml"
        assert "title_upper" in article_types

        cur.execute("SELECT title_upper FROM base_orchard_demo_app.articles ORDER BY id")
        assert [r[0] for r in cur.fetchall()] == ["HELLO", "WORLD"]

        cur.execute("SELECT handle, status, tags, token_balance FROM base_orchard_demo_app.users ORDER BY id")
        assert cur.fetchall() == [
            ("alpha", "draft", ["draft"], 10),
            ("beta", "shipped", ["draft", "shipped"], 25),
            ("gamma", "archived", ["archived"], 5),
        ]

        # Create a dependent view to verify in-place updates preserve OID/views!
        cur.execute("CREATE VIEW base_orchard_demo_app.v_user_count AS SELECT count(*) AS n FROM base_orchard_demo_app.users")
    wh.commit()

    # Check strategies recorded in ops.orchard_table_sync_state
    tstates = load_table_states(wh, "demo-db-1")
    assert tstates[("public", "users")].strategy == STRATEGY_INCREMENTAL_UPDATED_AT
    assert tstates[("public", "articles")].strategy == STRATEGY_INCREMENTAL_UPDATED_AT
    assert tstates[("public", "hash_only_ts")].strategy != STRATEGY_INCREMENTAL_UPDATED_AT
    assert tstates[("public", "users")].excluded_columns == {
        "password_digest": "credential_column",
        "api_key": "credential_column",
    }
    assert tstates[("public", "events")].strategy == STRATEGY_INCREMENTAL_APPEND_ID
    assert tstates[("public", "sessions")].strategy == STRATEGY_SKIPPED

    # --- Cycle 2: Zero source writes -> all tables skipped_unchanged ---
    t1 = t0 + timedelta(minutes=2)
    rep2 = sync_target(target, settings, now=t1)
    assert rep2.status == "ok"
    assert rep2.tables_synced == 0
    assert rep2.tables_unchanged == 7

    # --- Cycle 3: Pure DML (NO DDL!) -> exercises _sync_incremental_updated_at (incl json/xml/timestamp(6)) + _delete_missing_pks + _sync_incremental_append_id ---
    with src.cursor() as cur:
        cur.execute(
            "UPDATE users SET handle = 'alpha-inc', updated_at = '2026-12-09T12:03:00Z' WHERE id = 1"
        )
        cur.execute(
            "INSERT INTO users (handle, status, tags, password_digest, token_balance, updated_at) "
            "VALUES ('delta', 'shipped', ARRAY['shipped']::project_status[], 'secret-hash-4', 99, '2026-12-09T12:03:10Z')"
        )
        cur.execute("DELETE FROM users WHERE id = 3")
        cur.execute(
            "UPDATE articles SET meta_json = '{\"a\": 99}'::json, doc_xml = '<doc>updated</doc>'::xml, "
            "updated_at = '2026-12-09 12:03:00.000000' WHERE id = 1"
        )
        cur.execute("DELETE FROM articles WHERE id = 2")
        cur.execute("INSERT INTO events (event_name) VALUES ('deploy')")
        cur.execute("INSERT INTO memberships VALUES (2, 20)")
        cur.execute("INSERT INTO metrics_log VALUES ('latency_ms', 8.0)")
        cur.execute("DROP TABLE temp_drop_me")
        cur.execute("SELECT pg_stat_force_next_flush()")
    src.commit()
    time.sleep(0.3)

    t2 = t1 + timedelta(minutes=2)
    rep3 = sync_target(target, settings, now=t2)
    assert rep3.status == "ok"
    assert rep3.tables_dropped == 1
    assert rep3.rows_deleted == 2  # 1 user + 1 article via PK anti-join!
    by_table3 = {r.table_name: r for r in rep3.table_results}
    assert by_table3["users"].strategy == STRATEGY_INCREMENTAL_UPDATED_AT
    assert by_table3["users"].rows_deleted == 1
    assert by_table3["articles"].strategy == STRATEGY_INCREMENTAL_UPDATED_AT
    assert by_table3["articles"].rows_deleted == 1
    assert by_table3["events"].strategy == STRATEGY_INCREMENTAL_APPEND_ID
    assert by_table3["events"].rows_synced == 1

    with wh.cursor() as cur:
        cur.execute("SELECT n FROM base_orchard_demo_app.v_user_count")
        assert cur.fetchone()[0] == 3
        cur.execute("SELECT id, meta_json::text, doc_xml::text FROM base_orchard_demo_app.articles ORDER BY id")
        assert cur.fetchall() == [(1, '{"a": 99}', "<doc>updated</doc>")]
        cur.execute("SELECT event_name FROM base_orchard_demo_app.events ORDER BY id")
        assert [r[0] for r in cur.fetchall()] == ["signup", "ship", "deploy"]
        cur.execute("SELECT user_id, team_id FROM base_orchard_demo_app.memberships ORDER BY 1, 2")
        assert cur.fetchall() == [(1, 10), (2, 10), (2, 20)]
        cur.execute("SELECT count(*) FROM base_orchard_demo_app.metrics_log")
        assert cur.fetchone()[0] == 2
        cur.execute("SELECT to_regclass('base_orchard_demo_app.temp_drop_me')")
        assert cur.fetchone()[0] is None
    wh.commit()

    # --- Cycle 4: Additive DDL + TWO consecutive incompatible rebuilds on PK table `articles` ---
    # First: DDL without re-approval triggers table-level drift pause!
    with src.cursor() as cur:
        cur.execute("ALTER TABLE users ADD COLUMN display_name TEXT, ADD COLUMN oauth_access_token TEXT")
        cur.execute("UPDATE users SET display_name = 'Alpha', oauth_access_token = 'tok-999', updated_at = '2026-12-09T12:05:00Z' WHERE id = 1")
        cur.execute("ALTER TABLE articles DROP COLUMN subtitle")
        cur.execute("UPDATE articles SET title = 'hello-v2', updated_at = '2026-12-09 12:05:00.000000' WHERE id = 1")
        cur.execute("SELECT pg_stat_force_next_flush()")
    src.commit()
    time.sleep(0.3)

    t3 = t2 + timedelta(minutes=2)
    rep4_paused = sync_target(target, settings, now=t3)
    assert rep4_paused.status == "ok"
    by_tbl4p = {r.table_name: r for r in rep4_paused.table_results}
    assert by_tbl4p["users"].action == "drift_paused"
    assert by_tbl4p["articles"].action == "drift_paused"

    # Re-approve users + articles with updated fingerprints -> resumes sync cleanly!
    _sync_catalog_and_approve(only_tables={"users", "articles"}, run_ref="runs/2026-12-09-1206-review.md@cafebabe")
    rep4 = sync_target(target, settings, now=t3 + timedelta(seconds=30))
    assert rep4.status == "ok"

    # Second incompatible rebuild (type change) on the SAME PK table must NOT hit DuplicateTable on *_pkey!
    with src.cursor() as cur:
        cur.execute("ALTER TABLE articles ALTER COLUMN score TYPE NUMERIC(10, 2)")
        cur.execute("UPDATE articles SET score = 42.50, updated_at = '2026-12-09 12:07:00.000000' WHERE id = 1")
        cur.execute("SELECT pg_stat_force_next_flush()")
    src.commit()
    time.sleep(0.3)

    _sync_catalog_and_approve(only_tables={"articles"}, run_ref="runs/2026-12-09-1208-review.md@feedface")
    t4 = t3 + timedelta(minutes=2)
    rep5 = sync_target(target, settings, now=t4)
    assert rep5.status == "ok"

    with wh.cursor() as cur:
        # Dependent view on users survived additive DDL
        cur.execute("SELECT n FROM base_orchard_demo_app.v_user_count")
        assert cur.fetchone()[0] == 3
        cur.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = 'base_orchard_demo_app' AND table_name = 'users'"
        )
        cols_after = {r[0] for r in cur.fetchall()}
        assert "display_name" in cols_after
        assert "oauth_access_token" not in cols_after
        cur.execute("SELECT score FROM base_orchard_demo_app.articles WHERE id = 1")
        assert float(cur.fetchone()[0]) == 42.5
    wh.commit()

    # --- Cycle 5: Advisory lock skip & per-table error isolation ---
    lock_holder = psycopg2.connect(wh_dsn)
    assert try_advisory_lock_database(lock_holder, target.database_id) is True
    try:
        rep_locked = sync_target(target, settings, now=t4 + timedelta(minutes=1))
        assert rep_locked.status == "skipped_locked"
    finally:
        release_advisory_lock_database(lock_holder, target.database_id)
        lock_holder.close()

    # Block articles rebuild via dependent view while events still receives a new row
    with wh.cursor() as cur:
        cur.execute("CREATE VIEW base_orchard_demo_app.v_articles_block AS SELECT id, title FROM base_orchard_demo_app.articles")
    wh.commit()
    with src.cursor() as cur:
        cur.execute("ALTER TABLE articles DROP COLUMN doc_xml")
        cur.execute("UPDATE articles SET title = 'blocked-rebuild', updated_at = '2026-12-09 12:09:00.000000' WHERE id = 1")
        cur.execute("INSERT INTO events (event_name) VALUES ('survived_other_table_error')")
        cur.execute("SELECT pg_stat_force_next_flush()")
    src.commit()
    time.sleep(0.3)

    _sync_catalog_and_approve(only_tables={"articles"}, run_ref="runs/2026-12-09-1210-review.md@baddcafe")
    rep_partial = sync_target(target, settings, now=t4 + timedelta(minutes=3))
    assert rep_partial.status == "error"
    by_table_p = {r.table_name: r for r in rep_partial.table_results}
    assert by_table_p["articles"].action == "error"
    assert by_table_p["events"].action == "synced"
    with wh.cursor() as cur:
        cur.execute("SELECT event_name FROM base_orchard_demo_app.events ORDER BY id")
        assert cur.fetchall()[-1][0] == "survived_other_table_error"

    db_states = load_all_db_states(wh)
    assert db_states["demo-db-1"].activity_tier == "hot"
    assert db_states["demo-db-1"].consecutive_errors == 1

    # Verify CLI status & init-schema work WITHOUT ORCHARD_SYNC_ENCRYPTION_KEY
    old_key = os.environ.pop("ORCHARD_SYNC_ENCRYPTION_KEY", None)
    try:
        assert cli_main(["--warehouse-url", wh_dsn, "init-schema"]) == 0
        assert cli_main(["--warehouse-url", wh_dsn, "status"]) == 0
    finally:
        if old_key is not None:
            os.environ["ORCHARD_SYNC_ENCRYPTION_KEY"] = old_key

    src.close()
    wh.close()


# ---------------------------------------------------------------------------
# Daemon heartbeat, healthcheck CLI, and independent permissions interval
# ---------------------------------------------------------------------------


def _fake_settings() -> SyncSettings:
    return SyncSettings(
        warehouse_url="postgres://synthetic:synthetic@127.0.0.1:5432/warehouse",
        encryption_key=generate_encryption_key(),
    )


def test_run_daemon_writes_atomic_heartbeat_and_recovers_from_errors(tmp_path, monkeypatch):
    hb = tmp_path / "orchard_sync_heartbeat"
    now = datetime.now(timezone.utc)
    fake_report = CycleReport(
        started_at=now,
        finished_at=now,
        targets_total=3,
        targets_due=1,
        reports=(),
    )
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.engine.run_cycle",
        lambda *_args, **_kwargs: fake_report,
    )

    run_daemon(_fake_settings(), max_cycles=1, poll_sleep_s=0.0, heartbeat_file=hb)

    data = json.loads(hb.read_text(encoding="utf-8"))
    assert data["status"] == "ok"
    assert data["cycle"] == 1
    assert data["pid"] == os.getpid()
    assert data["targets_total"] == 3
    assert data["targets_due"] == 1
    assert data["errors"] == 0
    assert abs(time.time() - data["updated_at"]) < 10.0
    assert data["iso_utc"].endswith("+00:00")

    # When run_cycle raises, daemon logs and records status="error" without crashing.
    def _boom(*_args, **_kwargs):
        raise RuntimeError("synthetic transient error")

    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.engine.run_cycle", _boom)
    run_daemon(_fake_settings(), max_cycles=1, poll_sleep_s=0.0, heartbeat_file=hb)
    err_data = json.loads(hb.read_text(encoding="utf-8"))
    assert err_data["status"] == "error"
    assert err_data["cycle"] == 1


def test_run_daemon_heartbeat_disabled_and_os_error_non_fatal(tmp_path, monkeypatch):
    now = datetime.now(timezone.utc)
    fake_report = CycleReport(
        started_at=now,
        finished_at=now,
        targets_total=0,
        targets_due=0,
        reports=(),
    )
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.engine.run_cycle",
        lambda *_args, **_kwargs: fake_report,
    )

    # Empty string / None disables heartbeat cleanly.
    run_daemon(_fake_settings(), max_cycles=1, poll_sleep_s=0.0, heartbeat_file="")
    run_daemon(_fake_settings(), max_cycles=1, poll_sleep_s=0.0, heartbeat_file=None)

    # Transient OS error while writing heartbeat never crashes the daemon.
    bad_parent = tmp_path / "not_a_dir"
    bad_parent.write_text("file-blocking-dir", encoding="utf-8")
    run_daemon(
        _fake_settings(),
        max_cycles=1,
        poll_sleep_s=0.0,
        heartbeat_file=bad_parent / "heartbeat",
    )


def test_healthcheck_cli_fresh_missing_malformed_and_stale(tmp_path, monkeypatch, capsys):
    # Ensure healthcheck requires NO DB credentials, encryption key, or API token.
    for var in (
        "WAREHOUSE_COOLIFY_URL",
        "ORCHARD_SYNC_WAREHOUSE_URL",
        "ORCHARD_SYNC_ENCRYPTION_KEY",
        "ORCHARD_API_TOKEN",
        "ORCHARD_SYNC_HEARTBEAT_FILE",
        "ORCHARD_SYNC_HEALTHCHECK_MAX_AGE_S",
    ):
        monkeypatch.delenv(var, raising=False)

    hb = tmp_path / "hb.json"

    # Missing file -> exit 1
    assert cli_main(["healthcheck", "--heartbeat-file", str(hb)]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is False and out["reason"] == "missing"

    # Fresh heartbeat -> exit 0
    write_heartbeat(hb, status="ok", cycle=4)
    assert cli_main(["healthcheck", "--heartbeat-file", str(hb), "--max-age-s", "60"]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is True and out["status"] == "ok" and out["cycle"] == 4

    # Env vars respected when flags are omitted
    monkeypatch.setenv("ORCHARD_SYNC_HEARTBEAT_FILE", str(hb))
    monkeypatch.setenv("ORCHARD_SYNC_HEALTHCHECK_MAX_AGE_S", "60")
    assert cli_main(["healthcheck"]) == 0
    assert json.loads(capsys.readouterr().out)["healthy"] is True

    # Stale heartbeat -> exit 1
    stale_payload = {"updated_at": time.time() - 900.0, "status": "ok", "cycle": 4}
    hb.write_text(json.dumps(stale_payload), encoding="utf-8")
    assert cli_main(["healthcheck", "--heartbeat-file", str(hb), "--max-age-s", "600"]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is False and out["reason"] == "stale"

    # Future timestamp -> exit 1
    future_payload = {"updated_at": time.time() + 300.0, "status": "ok", "cycle": 4}
    hb.write_text(json.dumps(future_payload), encoding="utf-8")
    assert cli_main(["healthcheck", "--heartbeat-file", str(hb), "--max-age-s", "600"]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is False and out["reason"] == "future_timestamp"

    # Malformed JSON -> exit 1
    hb.write_text("{not-json", encoding="utf-8")
    assert cli_main(["healthcheck", "--heartbeat-file", str(hb)]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is False and out["reason"] == "malformed"

    # Malformed timestamp (boolean / huge integer overflow) -> exit 1
    hb.write_text(json.dumps({"updated_at": True}), encoding="utf-8")
    assert cli_main(["healthcheck", "--heartbeat-file", str(hb)]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is False and out["reason"] == "malformed_timestamp"

    hb.write_text('{"updated_at": ' + ("9" * 400) + "}", encoding="utf-8")
    assert cli_main(["healthcheck", "--heartbeat-file", str(hb)]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["healthy"] is False and out["reason"] == "malformed_timestamp"

    # Empty ORCHARD_SYNC_HEARTBEAT_FILE env var falls back to DEFAULT_HEARTBEAT_FILE
    # (consistent with start_orchard_sync.sh), rather than reporting heartbeat_disabled.
    monkeypatch.setenv("ORCHARD_SYNC_HEARTBEAT_FILE", "")
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.DEFAULT_HEARTBEAT_FILE", str(hb))
    write_heartbeat(hb, status="ok", cycle=5)
    assert cli_main(["healthcheck"]) == 0
    assert json.loads(capsys.readouterr().out)["healthy"] is True


def test_daemon_independent_permissions_interval_and_sling_guard(tmp_path, monkeypatch):
    key = generate_encryption_key()
    hb = tmp_path / "daemon_hb.json"
    monkeypatch.setenv("ORCHARD_SYNC_WAREHOUSE_URL", "postgres://synthetic:synthetic@127.0.0.1:5432/warehouse")
    monkeypatch.setenv("ORCHARD_SYNC_ENCRYPTION_KEY", key)
    monkeypatch.setenv("ORCHARD_SYNC_POLL_SLEEP_S", "0")
    monkeypatch.setenv("ORCHARD_SYNC_HEARTBEAT_FILE", str(hb))

    clock = [1000.0]
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.time.monotonic", lambda: clock[0])

    class _DummyConn:
        def close(self):
            pass

    class _DummyClient:
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return False

    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.psycopg2.connect",
        lambda *_args, **_kwargs: _DummyConn(),
    )
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.OrchardApiClient.from_env",
        lambda **_kwargs: _DummyClient(),
    )

    discover_calls: list[dict] = []
    perm_calls: list[dict] = []
    catalog_calls: list[dict] = []

    def _fake_discover(client, conn, encryption_key, **kwargs):
        discover_calls.append(kwargs)
        return {"enrolled": [], "skipped": [], "errors": []}

    class _FakePermReport:
        status = "ok"
        active_grants = 0
        grants_added = 0
        grants_revoked = 0
        grants_changed = 0

    def _fake_sync_perms(client, conn, **kwargs):
        perm_calls.append(kwargs)
        return _FakePermReport()

    class _FakeCatReport:
        status = "ok"
        databases_scanned = 0
        tables_scanned = 0
        columns_scanned = 0
        events_written = 0

    def _fake_sync_catalog(client, conn, **kwargs):
        catalog_calls.append(kwargs)
        return _FakeCatReport()

    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.discover_and_upsert_targets", _fake_discover)
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.sync_orchard_permissions", _fake_sync_perms)
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.sync_orchard_catalog", _fake_sync_catalog)

    captured_run_daemon: dict = {}

    def _fake_run_daemon(settings, **kwargs):
        captured_run_daemon.update(kwargs)
        before = kwargs["before_cycle"]
        # Cycle 1 at t=1000 -> both discovery and permissions run.
        before()
        # Cycle 2 at t=1070 (+70s) -> permissions (>=60s) runs again, discovery (300s) does NOT.
        clock[0] += 70.0
        before()
        # Cycle 3 at t=1310 (+240s, +310s total) -> both run again.
        clock[0] += 240.0
        before()

    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.run_daemon", _fake_run_daemon)

    rc = cli_main([
        "daemon",
        "--auto-discover",
        "--discovery-interval-s",
        "300",
        "--permissions-interval-s",
        "60",
        "--max-cycles",
        "3",
    ])
    assert rc == 0
    assert len(discover_calls) == 2
    assert len(perm_calls) == 3
    assert len(catalog_calls) == 2
    # Sling coexistence guard stays ON (include_sling_managed is never passed as True).
    assert all(not call.get("include_sling_managed", False) for call in discover_calls)
    assert captured_run_daemon["poll_sleep_s"] == 0.0
    assert captured_run_daemon["heartbeat_file"] == str(hb)

    # Non-finite or negative daemon intervals are rejected.
    with pytest.raises(ValueError, match="poll_sleep_s"):
        cli_main(["daemon", "--poll-sleep-s", "inf"])
    with pytest.raises(ValueError, match="poll_sleep_s"):
        cli_main(["daemon", "--poll-sleep-s", "-1"])
    with pytest.raises(ValueError, match="discovery_interval_s"):
        cli_main(["daemon", "--discovery-interval-s", "nan"])
