"""Unit and real-Postgres integration tests for orchard_sync.

Uses strictly synthetic fixtures (public repo — no real hostnames, emails, or credentials).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
import time

import psycopg2
import pytest

from orpheus_engine_tests import local_postgres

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
    _ensure_target_schema_exists,
    compute_activity_tier,
    is_reconcile_due,
    is_target_due,
    orchard_schema_comment,
    run_cycle,
    sanitize_error_message,
    sync_target,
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
        "orpheus_engine.defs.orchard_sync.cli._schemas_held_for_excluded_databases", lambda _conn: {}
    )
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.load_claimed_orchard_schemas", lambda _conn: {})
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.upsert_sync_target",
        lambda _conn, target, _key: upserted.append(target),
    )
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.record_discovery_run",
        lambda _conn, **_kwargs: None,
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


def test_default_catalog_has_no_sling_orchard_mirrors():
    """Every Orchard mirror moved to the native sync (2026-12); the guard stays for any new one."""
    assert DEFAULT_CATALOG_PATH.name == "warehouse_catalog.json"
    assert DEFAULT_CATALOG_PATH.is_file()
    assert load_sling_managed_orchard_schemas() == frozenset()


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
        "orpheus_engine.defs.orchard_sync.cli._schemas_held_for_excluded_databases", lambda _conn: {}
    )
    monkeypatch.setattr("orpheus_engine.defs.orchard_sync.cli.load_claimed_orchard_schemas", lambda _conn: {})
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.upsert_sync_target",
        lambda _conn, target, _key: upserted.append(target),
    )
    monkeypatch.setattr(
        "orpheus_engine.defs.orchard_sync.cli.record_discovery_run",
        lambda _conn, **_kwargs: None,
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
        catalog_path=_write_catalog(tmp_path, [{"name": "base_orchard_legacy_app", "source": "sling"}]),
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


@pytest.fixture(scope="module")
def ephemeral_pg(tmp_path_factory):
    """A throwaway local PostgreSQL that, like the postgres image, needs a password."""
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    pw = "test_orchard_sync_pw"
    with local_postgres.start_with_password(tmp_path_factory.mktemp("orchard_pg"), pw) as server:
        yield {"port": server.port, "password": pw, "admin_dsn": server.dsn(password=pw)}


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

    # --- Cycle 0: Fail-closed before any approvals (never even opens source connection) ---
    t_pre = datetime(2026, 12, 9, 11, 55, 0, tzinfo=timezone.utc)
    cycle0 = run_cycle(settings, force_all=True, now=t_pre)
    assert cycle0.targets_total == 0 and cycle0.targets_due == 0 and cycle0.error_count == 0
    assert cycle0.reports == ()
    rep0 = sync_target(target, settings, now=t_pre)
    assert rep0.status == "skipped_unapproved"
    assert rep0.tables_probed == 0 and rep0.tables_synced == 0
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
    # First: DDL without re-approval. `users` only gains columns, so it keeps syncing
    # its approved columns and withholds the new ones; `articles` loses a column, so
    # it pauses.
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
    assert by_tbl4p["users"].action == "synced"
    assert by_tbl4p["articles"].action == "drift_paused"
    with wh.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'base_orchard_demo_app' AND table_name = 'users'"
        )
        users_cols = {r[0] for r in cur.fetchall()}
        assert "display_name" not in users_cols and "oauth_access_token" not in users_cols
        cur.execute(
            "SELECT sync_status, drift_diff_json FROM ops.orchard_sync_table_status "
            "WHERE database_id = %s AND table_name = 'users'",
            (target.database_id,),
        )
        users_status, users_diff = cur.fetchone()
        assert users_status == STATUS_SYNCING
        assert [a["column"] for a in users_diff["added"]] == ["display_name", "oauth_access_token"]
    wh.commit()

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


def test_run_cycle_scopes_to_approved_and_handles_exclude_db_cleanup(ephemeral_pg, monkeypatch):
    """Real Postgres 18 test: run_cycle never connects to unapproved/excluded DBs, and exclude_db cleans up once."""
    from orpheus_engine.defs.orchard_sync import definitions as od
    from orpheus_engine.defs.orchard_sync import engine as eng_mod
    from orpheus_engine.defs.orchard_sync.approvals import STATUS_EXCLUDED, ensure_approvals_schema
    from orpheus_engine.defs.orchard_sync.catalog import ensure_catalog_schema

    port = ephemeral_pg["port"]
    pw = ephemeral_pg["password"]
    admin = psycopg2.connect(ephemeral_pg["admin_dsn"])
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute("DROP DATABASE IF EXISTS scope_src")
            cur.execute("DROP DATABASE IF EXISTS scope_wh")
            cur.execute("CREATE DATABASE scope_src")
            cur.execute("CREATE DATABASE scope_wh")
    finally:
        admin.close()

    src_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/scope_src"
    wh_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/scope_wh"

    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    try:
        with src.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE widgets (
                    id BIGSERIAL PRIMARY KEY,
                    name TEXT NOT NULL
                );
                INSERT INTO widgets (name) VALUES ('alpha'), ('beta');
                SELECT pg_stat_force_next_flush();
                """
            )
        src.commit()

        enc_key = generate_encryption_key()
        settings = SyncSettings(
            warehouse_url=wh_dsn,
            encryption_key=enc_key,
            source_sslmode="disable",
            max_concurrency=2,
        )
        ensure_orchard_sync_schema(wh)
        ensure_catalog_schema(wh)
        ensure_approvals_schema(wh)

        t_approved = OrchardSyncTarget(
            database_id="db-scope-approved",
            project_id="proj-1",
            project_slug="scope-approved",
            db_name="scope_src",
            target_schema="base_orchard_scope_approved",
            internal_host="127.0.0.1",
            port=port,
            reader_user="postgres",
            password=pw,
        )
        t_unapproved = OrchardSyncTarget(
            database_id="db-scope-unapproved",
            project_id="proj-2",
            project_slug="scope-unapproved",
            db_name="unreachable_db",
            target_schema="base_orchard_scope_unapproved",
            internal_host="192.0.2.1",  # TEST-NET-1: unreachable bogus host
            port=1,
            reader_user="postgres",
            password=pw,
        )
        t_excluded = OrchardSyncTarget(
            database_id="db-scope-excluded",
            project_id="proj-3",
            project_slug="scope-excluded",
            db_name="unreachable_excl_db",
            target_schema="base_orchard_scope_excluded",
            internal_host="192.0.2.2",  # TEST-NET-1: unreachable bogus host
            port=1,
            reader_user="postgres",
            password=pw,
        )
        for tgt in (t_approved, t_unapproved, t_excluded):
            upsert_sync_target(wh, tgt, enc_key)

        # Approve widgets on db-scope-approved and exclude_db on db-scope-excluded.
        cols = introspect_database_columns(src)
        apply_database_catalog_snapshot(
            wh,
            CatalogDatabaseInfo(
                database_id=t_approved.database_id,
                project_id=t_approved.project_id,
                project_slug=t_approved.project_slug,
                db_name=t_approved.db_name,
                target_schema=t_approved.target_schema,
            ),
            cols,
        )
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": t_approved.database_id,
                "target_schema": t_approved.target_schema,
                "ops_run_ref": "runs/2026-12-10-scope-test.md@1111111",
                "approved_by": "agent:test",
                "db_action": "include",
                "db_rationale": "Approved for sync",
                "tables": {
                    "public.widgets": {
                        "table_action": "include",
                        "table_schema_fingerprint": compute_table_schema_fingerprint(cols),
                        "rationale": "Approve widgets",
                        "columns": {c.column_name: {"action": "include"} for c in cols},
                    }
                },
            },
        )
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": t_excluded.database_id,
                "target_schema": t_excluded.target_schema,
                "ops_run_ref": "runs/2026-12-10-scope-test.md@1111112",
                "approved_by": "agent:test",
                "db_action": "exclude_db",
                "db_rationale": "Excluded scratch DB",
            },
        )

        # Spy on _connect_source to guarantee unapproved & excluded DBs are NEVER touched.
        connected_ids: list[str] = []
        real_connect_source = eng_mod._connect_source

        def _spy_connect_source(target, *args, **kwargs):
            connected_ids.append(target.database_id)
            return real_connect_source(target, *args, **kwargs)

        monkeypatch.setattr(eng_mod, "_connect_source", _spy_connect_source)

        t0 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
        cycle1 = run_cycle(settings, now=t0)
        assert cycle1.error_count == 0
        assert cycle1.targets_total == 1
        assert cycle1.targets_due == 1
        assert cycle1.ok_count == 1
        assert cycle1.reports[0].database_id == t_approved.database_id
        assert cycle1.reports[0].tables_synced == 1
        assert connected_ids == [t_approved.database_id]

        with wh.cursor() as cur:
            cur.execute("SELECT name FROM base_orchard_scope_approved.widgets ORDER BY id")
            assert [r[0] for r in cur.fetchall()] == ["alpha", "beta"]
        wh.commit()

        # Direct sync_target calls on unapproved / excluded DBs also short-circuit without connecting.
        connected_ids.clear()
        rep_unapp = sync_target(t_unapproved, settings, now=t0)
        rep_excl = sync_target(t_excluded, settings, now=t0)
        assert rep_unapp.status == "skipped_unapproved"
        assert rep_excl.status == "skipped_excluded"
        assert connected_ids == []

        # Flip db-scope-approved to exclude_db and point its host to an unreachable IP:
        # sensor MUST wake up for one-time cleanup, and run_cycle MUST drop the table & clear state
        # without ever connecting to the excluded source DB.
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": t_approved.database_id,
                "target_schema": t_approved.target_schema,
                "ops_run_ref": "runs/2026-12-10-scope-test.md@2222222",
                "approved_by": "agent:test",
                "db_action": "exclude_db",
                "db_rationale": "Retired database",
            },
        )
        with wh.cursor() as cur:
            cur.execute(
                "UPDATE private.orchard_sync_targets SET internal_host = '192.0.2.3', port = 1 "
                "WHERE database_id = %s",
                (t_approved.database_id,),
            )
        wh.commit()

        due_before_cleanup = od._query_due_candidates(wh_dsn)
        assert due_before_cleanup is not None
        assert [row[0] for row in due_before_cleanup] == [t_approved.database_id]

        t1 = t0 + timedelta(hours=2)
        cycle2 = run_cycle(settings, now=t1)
        assert cycle2.error_count == 0
        assert cycle2.targets_total == 1
        assert cycle2.reports[0].status == "ok"
        assert cycle2.reports[0].tables_dropped == 1
        assert connected_ids == []

        with wh.cursor() as cur:
            cur.execute("SELECT to_regclass('base_orchard_scope_approved.widgets')")
            assert cur.fetchone()[0] is None
            cur.execute(
                "SELECT count(*) FROM ops.orchard_table_sync_state WHERE database_id = %s",
                (t_approved.database_id,),
            )
            assert cur.fetchone()[0] == 0
        wh.commit()
        assert load_table_statuses(wh, t_approved.database_id)[("public", "widgets")].sync_status == STATUS_EXCLUDED

        # After one-time cleanup, sensor and subsequent run_cycle skip db-scope-approved completely.
        due_after_cleanup = od._query_due_candidates(wh_dsn)
        assert due_after_cleanup == []

        t2 = t1 + timedelta(hours=2)
        cycle3 = run_cycle(settings, now=t2)
        assert cycle3.targets_total == 0
        assert cycle3.targets_due == 0
        assert cycle3.reports == ()
        assert connected_ids == []

        # Legacy unreviewed DB with only STRATEGY_SKIPPED state rows must NOT be dropped or polled:
        # sensor and run_cycle skip it without opening a source connection, and the legacy table stays intact.
        from orpheus_engine.defs.orchard_sync.introspect import STRATEGY_SKIPPED
        from orpheus_engine.defs.orchard_sync.state import TableSyncState, save_table_state

        t_legacy = OrchardSyncTarget(
            database_id="db-scope-legacy",
            project_id="proj-scope-4",
            project_slug="scope-legacy",
            db_name="legacy_db",
            target_schema="base_orchard_scope_legacy",
            internal_host="192.0.2.4",
            port=5432,
            reader_user="postgres",
            password="unused",
        )
        upsert_sync_target(wh, t_legacy, enc_key)
        with wh.cursor() as cur:
            cur.execute("CREATE SCHEMA base_orchard_scope_legacy")
            cur.execute("CREATE TABLE base_orchard_scope_legacy.legacy_items (id INT PRIMARY KEY)")
            cur.execute("INSERT INTO base_orchard_scope_legacy.legacy_items VALUES (42)")
        wh.commit()
        save_table_state(
            wh,
            TableSyncState(
                database_id=t_legacy.database_id,
                source_schema="public",
                table_name="legacy_items",
                strategy=STRATEGY_SKIPPED,
                pk_columns=("id",),
                watermark_column=None,
                last_watermark=None,
                last_n_tup_ins=1,
                last_n_tup_upd=0,
                last_n_tup_del=0,
                last_live_tup=1,
                schema_hash="legacy",
                excluded_columns={},
                excluded_reason="pending_initial_review",
                last_synced_at=t0,
                last_reconciled_at=t0,
                rows_synced_last_run=1,
            ),
        )

        assert od._query_due_candidates(wh_dsn) == []
        t3 = t2 + timedelta(hours=2)
        cycle4 = run_cycle(settings, now=t3)
        assert cycle4.error_count == 0
        assert cycle4.targets_total == 0
        assert cycle4.targets_due == 0
        assert cycle4.reports == ()
        assert connected_ids == []

        with wh.cursor() as cur:
            cur.execute("SELECT id FROM base_orchard_scope_legacy.legacy_items")
            assert cur.fetchall() == [(42,)]
        wh.commit()
    finally:
        src.close()
        wh.close()


def test_orchard_sync_preserves_ducklake_row_hash_columns_without_rebuild(ephemeral_pg):  # noqa: F811
    """Real Postgres 18: DuckLake's _row_hash and _row_hash_at columns must NOT trigger table rebuilds."""
    port = ephemeral_pg["port"]
    pw = ephemeral_pg["password"]
    admin = psycopg2.connect(ephemeral_pg["admin_dsn"])
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute("CREATE DATABASE orch_rowhash_src")
            cur.execute("CREATE DATABASE orch_rowhash_wh")
    finally:
        admin.close()

    src_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/orch_rowhash_src"
    wh_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/orch_rowhash_wh"
    enc_key = generate_encryption_key()
    settings = SyncSettings(warehouse_url=wh_dsn, encryption_key=enc_key, source_sslmode="disable")
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    try:
        ensure_orchard_sync_schema(wh)
        with src.cursor() as cur:
            cur.execute("CREATE TABLE public.items (id INT PRIMARY KEY, name TEXT NOT NULL)")
            cur.execute("INSERT INTO public.items VALUES (1, 'alpha'), (2, 'beta')")
        src.commit()

        target = OrchardSyncTarget(
            database_id="db-rowhash-1",
            project_id="proj-rowhash-1",
            project_slug="rowhash",
            db_name="orch_rowhash_src",
            target_schema="base_orchard_rowhash",
            internal_host="127.0.0.1",
            port=port,
            reader_user="postgres",
            password=pw,
        )
        upsert_sync_target(wh, target, enc_key)
        cols = introspect_database_columns(src)
        apply_database_catalog_snapshot(
            wh,
            CatalogDatabaseInfo(
                database_id=target.database_id,
                project_id=target.project_id,
                project_slug=target.project_slug,
                db_name=target.db_name,
                target_schema=target.target_schema,
            ),
            cols,
        )
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": target.database_id,
                "target_schema": target.target_schema,
                "ops_run_ref": "runs/rowhash-test",
                "approved_by": "test-reviewer",
                "db_action": "include",
                "db_rationale": "Approve items",
                "tables": {
                    "public.items": {
                        "table_action": "include",
                        "table_schema_fingerprint": compute_table_schema_fingerprint(cols),
                        "rationale": "Approve items",
                        "columns": {c.column_name: {"action": "include"} for c in cols},
                    }
                },
            },
        )

        t0 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
        rep1 = sync_target(target, settings, now=t0)
        assert rep1.status == "ok"

        # Simulate warehouse_row_hashes adding _row_hash & _row_hash_at plus a dependent view.
        with wh.cursor() as cur:
            cur.execute(
                "ALTER TABLE base_orchard_rowhash.items "
                "ADD COLUMN _row_hash bytea, ADD COLUMN _row_hash_at timestamptz"
            )
            cur.execute(
                "UPDATE base_orchard_rowhash.items SET _row_hash = decode('deadbeef', 'hex'), _row_hash_at = NOW()"
            )
            cur.execute(
                "CREATE VIEW base_orchard_rowhash.items_view AS SELECT id, name FROM base_orchard_rowhash.items"
            )
            cur.execute("SELECT 'base_orchard_rowhash.items'::regclass::oid")
            oid_before = cur.fetchone()[0]
        wh.commit()

        # Insert a third row in source and force a full reconcile sync.
        with src.cursor() as cur:
            cur.execute("INSERT INTO public.items VALUES (3, 'gamma')")
        src.commit()

        t1 = t0 + timedelta(days=2)
        rep2 = sync_target(target, settings, now=t1)
        assert rep2.status == "ok"

        with wh.cursor() as cur:
            cur.execute("SELECT 'base_orchard_rowhash.items'::regclass::oid")
            oid_after = cur.fetchone()[0]
            assert oid_after == oid_before  # Preserved OID: no DROP/CREATE rebuild!
            cur.execute("SELECT id, name FROM base_orchard_rowhash.items ORDER BY id")
            assert cur.fetchall() == [(1, "alpha"), (2, "beta"), (3, "gamma")]
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'base_orchard_rowhash' AND table_name = 'items' "
                "AND column_name IN ('_row_hash', '_row_hash_at') ORDER BY column_name"
            )
            assert [r[0] for r in cur.fetchall()] == ["_row_hash", "_row_hash_at"]
    finally:
        src.close()
        wh.close()


def test_materialized_views_stay_out_of_pending_review(ephemeral_pg):
    """Real Postgres 18: discovery sees the same base tables as the column catalog.

    ``pg_stat_user_tables`` also lists materialized views, which the column catalog
    (and so approvals) never covers. Older runs filed them as pending review on every
    pass. The sync must leave them out, clear the bookkeeping older runs left, keep a
    real unapproved table in pending review, and never drop a warehouse table that
    happens to share the view's name (an older mirror's copy).
    """
    from orpheus_engine.defs.orchard_sync.approvals import (
        TableStatusRecord,
        ensure_approvals_schema,
        upsert_table_status,
    )
    from orpheus_engine.defs.orchard_sync.catalog import ensure_catalog_schema, load_pending_reviews
    from orpheus_engine.defs.orchard_sync.introspect import probe_source_stats
    from orpheus_engine.defs.orchard_sync.state import TableSyncState, save_table_state

    port = ephemeral_pg["port"]
    pw = ephemeral_pg["password"]
    admin = psycopg2.connect(ephemeral_pg["admin_dsn"])
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute("DROP DATABASE IF EXISTS matview_src")
            cur.execute("DROP DATABASE IF EXISTS matview_wh")
            cur.execute("CREATE DATABASE matview_src")
            cur.execute("CREATE DATABASE matview_wh")
    finally:
        admin.close()

    src_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/matview_src"
    wh_dsn = f"postgresql://postgres:{pw}@127.0.0.1:{port}/matview_wh"
    src = psycopg2.connect(src_dsn)
    wh = psycopg2.connect(wh_dsn)
    try:
        with src.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE widgets (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL);
                INSERT INTO widgets (name) VALUES ('alpha'), ('beta');
                CREATE TABLE drafts (id BIGSERIAL PRIMARY KEY, body TEXT);
                CREATE MATERIALIZED VIEW widget_metrics AS
                    SELECT count(*)::bigint AS widget_count FROM widgets;
                SELECT pg_stat_force_next_flush();
                """
            )
        src.commit()

        # Discovery and the column catalog agree: base tables only.
        probe = probe_source_stats(src)
        cols = introspect_database_columns(src)
        catalog_keys = {(c.source_schema, c.table_name) for c in cols}
        assert set(probe.tables) == catalog_keys == {("public", "widgets"), ("public", "drafts")}
        assert probe.non_base_relations == frozenset({("public", "widget_metrics")})

        enc_key = generate_encryption_key()
        settings = SyncSettings(
            warehouse_url=wh_dsn,
            encryption_key=enc_key,
            source_sslmode="disable",
            max_concurrency=1,
        )
        ensure_orchard_sync_schema(wh)
        ensure_catalog_schema(wh)
        ensure_approvals_schema(wh)

        target = OrchardSyncTarget(
            database_id="db-matview",
            project_id="proj-matview",
            project_slug="matview-app",
            db_name="matview_src",
            target_schema="base_orchard_matview_app",
            internal_host="127.0.0.1",
            port=port,
            reader_user="postgres",
            password=pw,
        )
        upsert_sync_target(wh, target, enc_key)
        apply_database_catalog_snapshot(
            wh,
            CatalogDatabaseInfo(
                database_id=target.database_id,
                project_id=target.project_id,
                project_slug=target.project_slug,
                db_name=target.db_name,
                target_schema=target.target_schema,
            ),
            cols,
        )
        widget_cols = [c for c in cols if c.table_name == "widgets"]
        apply_approval_spec(
            wh,
            {
                "schema_version": 1,
                "database_id": target.database_id,
                "target_schema": target.target_schema,
                "ops_run_ref": "runs/2026-12-12-matview-test.md@1111111",
                "approved_by": "agent:test",
                "db_action": "include",
                "db_rationale": "Approved for sync",
                "tables": {
                    "public.widgets": {
                        "table_action": "include",
                        "table_schema_fingerprint": compute_table_schema_fingerprint(widget_cols),
                        "rationale": "Approve widgets",
                        "columns": {c.column_name: {"action": "include"} for c in widget_cols},
                    }
                },
            },
        )

        # What older runs left behind for the materialized view, plus a warehouse
        # table of the same name from an older mirror.
        save_table_state(
            wh,
            TableSyncState(
                database_id=target.database_id,
                source_schema="public",
                table_name="widget_metrics",
                strategy=STRATEGY_SKIPPED,
                pk_columns=(),
                watermark_column=None,
                last_watermark=None,
                last_n_tup_ins=0,
                last_n_tup_upd=0,
                last_n_tup_del=0,
                last_live_tup=1,
                schema_hash=None,
                excluded_columns={},
                excluded_reason=STATUS_PENDING_INITIAL_REVIEW,
                last_synced_at=None,
                last_reconciled_at=None,
                rows_synced_last_run=0,
            ),
        )
        upsert_table_status(
            wh,
            TableStatusRecord(
                database_id=target.database_id,
                target_schema=target.target_schema,
                source_schema="public",
                table_name="widget_metrics",
                warehouse_table_name="widget_metrics",
                sync_status=STATUS_PENDING_INITIAL_REVIEW,
                status_reason="Awaiting initial approval",
                live_schema_fingerprint=None,
                approved_schema_fingerprint=None,
                drift_detected_at=None,
                drift_diff_json=None,
                excluded_columns=(),
                redacted_columns=(),
                last_synced_at=None,
                approval_id=None,
                approval_version=None,
                ops_run_ref=None,
            ),
        )
        with wh.cursor() as cur:
            cur.execute("CREATE SCHEMA base_orchard_matview_app")
            cur.execute("CREATE TABLE base_orchard_matview_app.widget_metrics (widget_count BIGINT)")
            cur.execute("INSERT INTO base_orchard_matview_app.widget_metrics VALUES (2)")
        wh.commit()

        t0 = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        for run_at in (t0, t0 + timedelta(hours=1)):
            report = sync_target(target, settings, now=run_at)
            assert report.status == "ok", report.error
            assert {(r.source_schema, r.table_name) for r in report.table_results} >= {
                ("public", "widgets"),
                ("public", "drafts"),
            }
            assert all(r.table_name != "widget_metrics" for r in report.table_results)
            assert report.tables_dropped == 0

            statuses = load_table_statuses(wh, target.database_id)
            assert ("public", "widget_metrics") not in statuses
            assert statuses[("public", "drafts")].sync_status == STATUS_PENDING_INITIAL_REVIEW
            assert statuses[("public", "widgets")].sync_status == STATUS_SYNCING
            assert ("public", "widget_metrics") not in load_table_states(wh, target.database_id)
            pending = load_pending_reviews(wh, database_ids=[target.database_id])
            assert [(p["source_schema"], p["table_name"]) for p in pending] == [("public", "drafts")]

            # The same-named warehouse table is left alone.
            with wh.cursor() as cur:
                cur.execute("SELECT widget_count FROM base_orchard_matview_app.widget_metrics")
                assert cur.fetchall() == [(2,)]
            wh.commit()
    finally:
        src.close()
        wh.close()
