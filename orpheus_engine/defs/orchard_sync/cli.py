"""CLI for seeding, running, and inspecting the Orchard real-time sync flow."""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import unquote, urlsplit

import psycopg2
import psycopg2.errors
from psycopg2 import sql

from orpheus_engine.warehouse_catalog import CATALOG_PATH, load_schemas, pinned_schemas

from .approvals import (
    ALLOWED_REGEX_FLAGS,
    APPROVALS_TABLE,
    ApprovalValidationError,
    apply_approval_spec,
    ensure_approvals_schema,
)
from .catalog import (
    CATALOG_HISTORY_TABLE,
    ensure_catalog_schema,
    load_pending_reviews,
    sync_orchard_catalog,
)
from .config import (
    ORCHARD_TARGET_PREFIX,
    READY_DB_STATUSES,
    OrchardSyncTarget,
    SyncSettings,
    application_name,
    default_warehouse_session_options,
    generate_encryption_key,
    resolve_probe_host,
    resolve_warehouse_url,
    sanitize_target_schema,
    truncate_pg_identifier,
)
from .engine import run_cycle, sanitize_error_message
from .introspect import introspect_table, is_internal_pg_schema
from .orchard_api import OrchardApiClient
from .permissions import sync_orchard_permissions
from .state import (
    DB_STATE_TABLE,
    DISCOVERY_ERROR_FAILURE_THRESHOLD,
    DISCOVERY_STALE_AFTER_SECONDS,
    DISCOVERY_STATE_TABLE,
    TARGETS_TABLE,
    DiscoveryState,
    disable_removed_targets,
    ensure_orchard_sync_schema,
    load_all_db_states,
    load_discovery_state,
    load_enabled_targets,
    load_table_states,
    record_discovery_run,
    upsert_sync_target,
)
from .tunnel import SshRelayTunnel, resolve_ssh_relay_command

logger = logging.getLogger(__name__)

_READY_DB_STATUSES = READY_DB_STATUSES

DEFAULT_CATALOG_PATH = CATALOG_PATH
SKIP_REASON_SLING_MANAGED = "sling_managed"


def load_sling_managed_orchard_schemas(catalog_path: Path | None = None) -> frozenset[str]:
    """The ``base_orchard_*`` schemas ``warehouse_catalog.json`` declares as Sling mirrors.

    Raises if the catalog is missing or malformed, so the guard never silently turns off.
    """
    path = Path(catalog_path) if catalog_path is not None else DEFAULT_CATALOG_PATH
    try:
        schemas = load_schemas(path)
    except (KeyError, TypeError) as exc:
        raise ValueError(f"{path.name} has a malformed schemas list") from exc
    return frozenset(
        schema.name
        for schema in schemas
        if schema.name.startswith(ORCHARD_TARGET_PREFIX) and schema.source == "sling"
    )


def load_pinned_orchard_schemas(catalog_path: Path | None = None) -> dict[str, str]:
    """Orchard database ID -> fixed ``base_orchard_*`` schema, from ``warehouse_catalog.json``.

    The program databases Sling mirrored before the native sync took them over keep
    their ``base_orchard_<program>`` names (``dynamic_schemas`` > ``pinned_schemas``).
    """
    path = Path(catalog_path) if catalog_path is not None else DEFAULT_CATALOG_PATH
    pins = pinned_schemas(ORCHARD_TARGET_PREFIX, path)
    for database_id, schema in pins.items():
        if not schema.startswith(ORCHARD_TARGET_PREFIX):
            raise ValueError(f"Pinned Orchard schema {schema!r} for {database_id!r} lacks {ORCHARD_TARGET_PREFIX!r}")
    if len(set(pins.values())) != len(pins):
        raise ValueError("Two Orchard databases are pinned to one schema in warehouse_catalog.json")
    return pins


def pinned_target_schema(
    database_id: str,
    derived_schema: str,
    pins: Mapping[str, str],
    claimed: Mapping[str, frozenset[str]] | None = None,
) -> str:
    """The schema a database syncs into: its pin, else the derived name.

    A database never takes another database's pinned name, nor a name the sync's
    records tie to other databases only (``claimed``: schema -> database IDs, from
    ``load_claimed_orchard_schemas``), such as a superseded copy a moved database
    left behind. In either case it gets the derived name plus its own ID's first
    8 characters.
    """
    pinned = pins.get(database_id)
    if pinned:
        return pinned
    owners = (claimed or {}).get(derived_schema)
    taken_by_other = bool(owners) and database_id not in owners
    if derived_schema in set(pins.values()) or taken_by_other:
        suffix = re.sub(r"[^a-z0-9]+", "", database_id.lower())[:8] or "db"
        return truncate_pg_identifier(f"{derived_schema}_{suffix}")
    return derived_schema


def load_claimed_orchard_schemas(conn: Any) -> dict[str, frozenset[str]]:
    """``base_orchard_*`` schema -> the databases the sync has written there (read-only).

    From ``ops.orchard_sync_state`` (where each database syncs now) and
    ``ops.orchard_catalog_history`` (every schema a database was catalogued under,
    including copies left behind when it moved). Empty if neither table exists.
    """
    claimed: dict[str, set[str]] = {}
    with conn.cursor() as cur:
        for table in (DB_STATE_TABLE, CATALOG_HISTORY_TABLE):
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (table,))
            if not cur.fetchone()[0]:
                continue
            cur.execute(
                f"SELECT DISTINCT target_schema, database_id FROM {table} "
                "WHERE target_schema LIKE %s",
                (ORCHARD_TARGET_PREFIX.replace("_", "\\_") + "%",),
            )
            for schema, database_id in cur.fetchall():
                claimed.setdefault(str(schema), set()).add(str(database_id))
    conn.commit()
    return {schema: frozenset(ids) for schema, ids in claimed.items()}


def claim_target_schema(claimed: dict[str, frozenset[str]], target_schema: str, database_id: str) -> None:
    """Record that ``database_id`` now holds ``target_schema``.

    Call it after each target is built from one batch, so two new databases whose
    names derive to the same schema don't both take it.
    """
    claimed[target_schema] = claimed.get(target_schema, frozenset()) | {database_id}


def _schemas_held_for_excluded_databases(conn: Any) -> dict[str, str]:
    """Enrolled databases whose whole-database approval is ``exclude_db``, with their schema.

    The data sync drops a table of the same name in an excluded database's target
    schema. Moving such a database to a pinned schema (one a Sling mirror still
    fills, until ``sling-cutover`` runs) would therefore drop the Sling tables, so
    discovery leaves its schema where it is. ``sling-cutover`` moves it, under the
    data sync's lock, in the same step that replaces the exclusion.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
            (TARGETS_TABLE, APPROVALS_TABLE),
        )
        if not cur.fetchone()[0]:
            conn.commit()
            return {}
        cur.execute(
            f"""
            SELECT t.database_id, t.target_schema
            FROM {TARGETS_TABLE} t
            JOIN {APPROVALS_TABLE} a
              ON a.database_id = t.database_id
             AND a.source_schema = '*' AND a.table_name = '*'
             AND a.is_current AND a.db_action = 'exclude_db'
            """
        )
        rows = cur.fetchall()
    conn.commit()
    return {str(r[0]): str(r[1]) for r in rows}


def _recover_aborted_transaction(conn: Any) -> None:
    """Roll back ``conn`` if a failed statement left its transaction aborted.

    Every write in discovery commits as it goes, so the rollback loses only the
    failed statement's work.
    """
    info = getattr(conn, "info", None)
    status = getattr(info, "transaction_status", None)
    if status == psycopg2.extensions.TRANSACTION_STATUS_INERROR:
        conn.rollback()


def _format_first_discovery_error(errors: list[dict[str, Any]]) -> str | None:
    if not errors:
        return None
    first = errors[0]
    parts: list[str] = []
    db_id = first.get("database_id")
    schema = first.get("target_schema")
    if db_id and schema:
        parts.append(f"{db_id} ({schema})")
    elif db_id:
        parts.append(str(db_id))
    elif schema:
        parts.append(str(schema))
    err_type = first.get("error_type")
    err_msg = first.get("error") or ""
    if err_type and err_msg and not str(err_msg).startswith(f"{err_type}:"):
        detail = f"{err_type}: {err_msg}"
    elif err_msg:
        detail = str(err_msg)
    elif err_type:
        detail = str(err_type)
    else:
        detail = "discovery error"
    return f"{': '.join(parts)}: {detail}" if parts else detail


def discover_and_upsert_targets(
    client: OrchardApiClient,
    conn: Any,
    encryption_key: str,
    *,
    database_ids: list[str] | None = None,
    org_id: str | None = None,
    include_db_label: bool = False,
    include_sling_managed: bool = False,
    catalog_path: Path | None = None,
) -> dict[str, Any]:
    """Discover Orchard Postgres databases via the Orchard REST API and upsert targets.

    Unless ``include_sling_managed`` is set, a database whose target schema is already
    a Sling mirror in ``warehouse_catalog.json`` is skipped, so the two syncs never
    write the same schema. Set it only when moving that schema off Sling.

    A full run (no ``database_ids``) records its outcome in ``ops.orchard_discovery_state``
    whether it succeeds, has per-database errors, or raises. A targeted run does not,
    so it never overwrites the scheduled run's counts.
    """
    should_record = not database_ids
    skipped_sling_managed = 0
    held_back = 0
    skipped: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    enrolled: list[dict[str, Any]] = []
    disabled_removed: list[dict[str, str]] = []
    all_orchard_database_ids: set[str] = set()

    try:
        sling_managed = (
            frozenset() if include_sling_managed else load_sling_managed_orchard_schemas(catalog_path)
        )
        ensure_orchard_sync_schema(conn)
        pins = load_pinned_orchard_schemas(catalog_path)
        claimed = dict(load_claimed_orchard_schemas(conn))
        held_schemas = _schemas_held_for_excluded_databases(conn)

        if database_ids:
            target_ids = list(dict.fromkeys(database_ids))
            summary_slug_counts: dict[str, int] = {}
        else:
            summaries = client.list_databases(org_id=org_id)
            summary_slug_counts = {}
            target_ids = []
            for row in summaries:
                if row.get("id"):
                    all_orchard_database_ids.add(str(row["id"]))
                status = str(row.get("status") or "").lower()
                if status and status not in _READY_DB_STATUSES:
                    skipped.append({"database_id": row.get("id"), "status": status})
                    continue
                proj = row.get("project") or {}
                slug = (proj.get("slug") or proj.get("name") or "").lower()
                summary_slug_counts[slug] = summary_slug_counts.get(slug, 0) + 1
                if row.get("id"):
                    target_ids.append(str(row["id"]))

        records: list[tuple[dict[str, Any], dict[str, Any]]] = []
        for db_id in target_ids:
            try:
                meta = client.get_database(db_id, fast=True)
                conn_payload = client.get_database_connection(db_id)
                records.append((meta, conn_payload))
            except Exception as exc:
                err_msg = sanitize_error_message(exc)
                logger.warning("Orchard discovery failed for database %s: %s", db_id, err_msg)
                errors.append({"database_id": db_id, "error": err_msg})

        # Include the DB label in schema names whenever two DBs share a project slug.
        slug_counts = dict(summary_slug_counts)
        if database_ids:
            for payload, _conn_payload in records:
                proj = payload.get("project") or {}
                slug = (proj.get("slug") or proj.get("name") or "").lower()
                slug_counts[slug] = slug_counts.get(slug, 0) + 1

        for payload, conn_payload in records:
            db_id = str(payload.get("id") or "")
            target_schema: str | None = None
            try:
                proj = payload.get("project") or {}
                slug = (proj.get("slug") or proj.get("name") or "").lower()
                target = build_target_from_orchard_payload(
                    payload,
                    connection=conn_payload,
                    include_db_label=include_db_label or slug_counts.get(slug, 0) > 1,
                    pins=pins,
                    claimed=claimed,
                )
                target_schema = target.target_schema
                claim_target_schema(claimed, target.target_schema, target.database_id)
                held = held_schemas.get(target.database_id) if target.database_id in pins else None
                if held is not None and held != target.target_schema:
                    logger.info(
                        "Keeping Orchard database %s in %s (excluded); sling-cutover moves it to %s",
                        target.database_id,
                        held,
                        target.target_schema,
                    )
                    target = dataclasses.replace(target, target_schema=held)
                    target_schema = held
                    held_back += 1
                if target.target_schema in sling_managed:
                    logger.warning(
                        "Skipping Orchard database %s (project %s): %s is a Sling mirror in "
                        "warehouse_catalog.json; pass --include-sling-managed to migrate it",
                        target.database_id,
                        target.project_slug,
                        target.target_schema,
                    )
                    skipped.append({
                        "database_id": target.database_id,
                        "project_slug": target.project_slug,
                        "target_schema": target.target_schema,
                        "reason": SKIP_REASON_SLING_MANAGED,
                    })
                    skipped_sling_managed += 1
                    continue
                upsert_sync_target(conn, target, encryption_key)
                enrolled.append({
                    "database_id": target.database_id,
                    "project_slug": target.project_slug,
                    "target_schema": target.target_schema,
                    "internal_host": target.internal_host,
                    "replicas": target.replicas,
                })
            except Exception as exc:
                # upsert_sync_target rolls back its own savepoint; this catches an
                # aborted transaction left by anything else, so one database's error
                # never fails the rest with InFailedSqlTransaction.
                _recover_aborted_transaction(conn)
                err_msg = sanitize_error_message(exc)
                logger.error(
                    "Failed enrolling Orchard database %s (target schema %s): %s: %s",
                    db_id,
                    target_schema or "unknown",
                    type(exc).__name__,
                    err_msg,
                )
                errors.append({
                    "database_id": db_id,
                    "target_schema": target_schema,
                    "error_type": type(exc).__name__,
                    "error": err_msg,
                })
        if should_record and not org_id and all_orchard_database_ids:
            disabled_removed = disable_removed_targets(conn, all_orchard_database_ids)
            for item in disabled_removed:
                logger.info(
                    "Disabled removed Orchard sync target %s (%s)",
                    item["database_id"],
                    item["target_schema"],
                )
    except Exception as exc:
        if should_record:
            _recover_aborted_transaction(conn)
            try:
                record_discovery_run(
                    conn,
                    enrolled_count=len(enrolled),
                    skipped_count=len(skipped),
                    error_count=max(len(errors), 1),
                    first_error=f"{type(exc).__name__}: {sanitize_error_message(exc)}",
                )
            except Exception:
                logger.warning("Failed recording Orchard discovery failure state", exc_info=True)
        raise

    if should_record:
        record_discovery_run(
            conn,
            enrolled_count=len(enrolled),
            skipped_count=len(skipped),
            error_count=len(errors),
            first_error=_format_first_discovery_error(errors),
        )

    return {
        "discovered": len(target_ids),
        "enrolled": enrolled,
        "disabled_removed": disabled_removed,
        "skipped": skipped,
        "skipped_sling_managed": skipped_sling_managed,
        "held_back": held_back,
        "errors": errors,
    }


def _is_masked_password(value: str) -> bool:
    stripped = value.strip()
    return not stripped or set(stripped) == {"*"} or stripped in {"[REDACTED]", "REDACTED"}


def build_target_from_orchard_payload(
    payload: dict[str, Any],
    *,
    connection: dict[str, Any] | None = None,
    include_db_label: bool = False,
    pins: Mapping[str, str] | None = None,
    claimed: Mapping[str, frozenset[str]] | None = None,
) -> OrchardSyncTarget:
    """Convert Orchard ``get_database`` (+ optional ``get_database_connection``) payloads into an ``OrchardSyncTarget``.

    ``pins`` (database ID -> schema) defaults to ``warehouse_catalog.json``'s pinned Orchard schemas.
    ``claimed`` (schema -> database IDs, ``load_claimed_orchard_schemas``) keeps a
    database off a name the sync's records tie to other databases.
    """
    conn = connection or {}
    project = payload.get("project") or {}
    project_slug = project.get("slug") or project.get("name") or payload.get("namespace") or ""

    parsed_conn = None
    conn_str = (conn.get("connectionString") or payload.get("connectionString") or "").strip()
    if conn_str:
        parsed_conn = urlsplit(conn_str)

    internal_raw = (
        payload.get("internalHost")
        or conn.get("host")
        or payload.get("host")
        or ""
    ).strip()
    if ":" in internal_raw:
        internal_host, port_str = internal_raw.rsplit(":", 1)
        port = int(port_str)
    else:
        internal_host = internal_raw or (parsed_conn.hostname if parsed_conn else "") or ""
        port = int(
            conn.get("port")
            or payload.get("port")
            or (parsed_conn.port if parsed_conn else None)
            or 5432
        )

    endpoints = payload.get("endpoints") or {}
    ro_raw = (endpoints.get("ro") or "").strip()
    ro_host = ro_raw.rsplit(":", 1)[0] if ":" in ro_raw else (ro_raw or None)

    db_user = (
        (conn.get("user") or "").strip()
        or (payload.get("dbUser") or "").strip()
        or (unquote(parsed_conn.username) if parsed_conn and parsed_conn.username else "")
    )
    password_candidates = [
        conn.get("password"),
        unquote(parsed_conn.password) if parsed_conn and parsed_conn.password else None,
        payload.get("dbPassword"),
    ]
    non_empty_passwords = [str(p) for p in password_candidates if p]
    unmasked_passwords = [p for p in non_empty_passwords if not _is_masked_password(p)]
    db_password = unmasked_passwords[0] if unmasked_passwords else ""
    db_name = (
        (conn.get("database") or "").strip()
        or (payload.get("dbName") or "").strip()
        or (parsed_conn.path.lstrip("/") if parsed_conn and parsed_conn.path else "")
    )
    if not (internal_host and db_user and db_name) or not non_empty_passwords:
        raise ValueError(
            f"Orchard database {payload.get('id')!r} is missing required connection fields"
        )
    if not db_password:
        raise ValueError(
            f"Orchard database {payload.get('id')!r} has a masked password; fetch credentials via get_database_connection"
        )

    target_schema = pinned_target_schema(
        str(payload["id"]),
        sanitize_target_schema(
            project_slug,
            payload.get("name"),
            include_db_label=include_db_label,
        ),
        load_pinned_orchard_schemas() if pins is None else pins,
        claimed,
    )
    return OrchardSyncTarget(
        database_id=str(payload["id"]),
        project_id=str(payload.get("projectId") or project.get("id") or ""),
        project_slug=project_slug,
        db_name=db_name,
        target_schema=target_schema,
        internal_host=internal_host,
        ro_host=ro_host,
        replicas=int(payload.get("replicas") or 1),
        port=port,
        reader_user=db_user,
        password=str(db_password),
    )


def _cmd_generate_key(_args: argparse.Namespace) -> int:
    print(generate_encryption_key())
    return 0


def _cmd_init_schema(args: argparse.Namespace) -> int:
    warehouse_url = resolve_warehouse_url(args.warehouse_url)
    conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
    try:
        ensure_orchard_sync_schema(conn)
        ensure_catalog_schema(conn)
        ensure_approvals_schema(conn)
    finally:
        conn.close()
    print(
        json.dumps({
            "status": "ok",
            "tables": [
                "private.orchard_sync_targets",
                "ops.orchard_sync_state",
                "ops.orchard_table_sync_state",
                "ops.orchard_chunked_copy_progress",
                DISCOVERY_STATE_TABLE,
                "ops.orchard_catalog_databases",
                "ops.orchard_catalog_columns",
                "ops.orchard_catalog_events",
                "ops.orchard_catalog_history",
                "ops.orchard_catalog_sync_runs",
                "ops.orchard_sync_approvals",
                "ops.orchard_sync_table_status",
            ],
        })
    )
    return 0


def _cmd_discover_targets(args: argparse.Namespace) -> int:
    settings = SyncSettings.from_env(
        warehouse_url=args.warehouse_url,
        encryption_key=args.encryption_key,
    )
    conn = psycopg2.connect(settings.warehouse_url, options=settings.warehouse_session_options)
    try:
        with OrchardApiClient.from_env(api_url=args.orchard_api_url) as client:
            summary = discover_and_upsert_targets(
                client,
                conn,
                settings.encryption_key,
                database_ids=args.database_id or None,
                org_id=args.org_id,
                include_db_label=args.include_db_label,
                include_sling_managed=args.include_sling_managed,
            )
    finally:
        conn.close()

    print(json.dumps(summary, indent=2))
    return 0 if not summary["errors"] else 1


def _cmd_run_once(args: argparse.Namespace) -> int:
    settings = SyncSettings.from_env(
        warehouse_url=args.warehouse_url,
        encryption_key=args.encryption_key,
        source_sslmode=args.source_sslmode,
    )
    relay_cmd = resolve_ssh_relay_command(args.ssh_relay_cmd) if args.ssh_relay else None
    cycle = run_cycle(
        settings,
        database_ids=args.database_id or None,
        force_all=args.force_all,
        force_reconcile=args.force_reconcile,
        use_ssh_relay=args.ssh_relay,
        relay_command=relay_cmd,
    )
    out = {
        "targets_total": cycle.targets_total,
        "targets_due": cycle.targets_due,
        "ok": cycle.ok_count,
        "errors": cycle.error_count,
        "reports": [
            {
                "database_id": r.database_id,
                "target_schema": r.target_schema,
                "status": r.status,
                "activity_tier": r.activity_tier,
                "reconciled": r.reconciled,
                "tables_probed": r.tables_probed,
                "tables_synced": r.tables_synced,
                "tables_unchanged": r.tables_unchanged,
                "tables_skipped": r.tables_skipped,
                "tables_dropped": r.tables_dropped,
                "rows_synced": r.rows_synced,
                "rows_deleted": r.rows_deleted,
                "duration_ms": r.duration_ms,
                "error": r.error,
                "tables": [
                    {
                        "source": f"{t.source_schema}.{t.table_name}",
                        "target": t.target_table,
                        "action": t.action,
                        "strategy": t.strategy,
                        "rows_synced": t.rows_synced,
                        "rows_deleted": t.rows_deleted,
                        "excluded_columns": t.excluded_columns,
                        "reason": t.reason,
                    }
                    for t in r.table_results
                ],
            }
            for r in cycle.reports
        ],
    }
    print(json.dumps(out, indent=2, default=str))
    return 0 if cycle.error_count == 0 else 1


def _cmd_sync_permissions(args: argparse.Namespace) -> int:
    """Keyless: needs only ORCHARD_API_TOKEN and a warehouse URL, never the encryption key."""
    warehouse_url = resolve_warehouse_url(args.warehouse_url)
    conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
    try:
        with OrchardApiClient.from_env(api_url=args.orchard_api_url) as client:
            report = sync_orchard_permissions(
                client,
                conn,
                org_id=args.org_id,
                allow_empty=args.allow_empty,
            )
    finally:
        conn.close()
    print(json.dumps(report.as_dict(), indent=2, default=str))
    return 0 if report.status in {"ok", "skipped_locked"} else 1


def _cmd_sync_catalog(args: argparse.Namespace) -> int:
    """Metadata-only catalog sync across ready Orchard Postgres databases."""
    warehouse_url = resolve_warehouse_url(args.warehouse_url)
    relay_cmd = resolve_ssh_relay_command(args.ssh_relay_cmd) if args.ssh_relay else None
    source_sslmode = args.source_sslmode or os.environ.get("ORCHARD_SYNC_SOURCE_SSLMODE", "require")
    conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
    try:
        with OrchardApiClient.from_env(api_url=args.orchard_api_url) as client:
            report = sync_orchard_catalog(
                client,
                conn,
                database_ids=args.database_id or None,
                org_id=args.org_id,
                include_db_label=args.include_db_label,
                include_sling_managed=args.include_sling_managed,
                source_sslmode=source_sslmode,
                use_ssh_relay=args.ssh_relay,
                relay_command=relay_cmd,
            )
    finally:
        conn.close()
    print(json.dumps(report.as_dict(), indent=2, default=str))
    return 0 if report.status == "ok" else 1


def _cmd_pending_reviews(args: argparse.Namespace) -> int:
    """Keyless read of tables awaiting review, paused by schema drift, or with new columns."""
    warehouse_url = resolve_warehouse_url(args.warehouse_url)
    conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
    try:
        reviews = load_pending_reviews(conn, database_ids=args.database_id or None)
    finally:
        conn.close()
    if args.json:
        print(json.dumps(reviews, indent=2, default=str))
    else:
        if not reviews:
            print("No tables pending review, drift-paused, or with new columns.")
        else:
            for item in reviews:
                print(
                    f"{item['target_schema']}.{item['table_name']} "
                    f"({item['source_schema']}.{item['table_name']}, db={item['database_id']}): "
                    f"{item['sync_status']} fp={item['live_schema_fingerprint']}"
                )
                if item.get("status_reason"):
                    print(f"  reason: {item['status_reason']}")
                if item.get("pending_new_columns"):
                    print(f"  new columns awaiting review: {', '.join(item['pending_new_columns'])}")
                col_summary = ", ".join(f"{c['column_name']}:{c['pg_type']}" for c in item["columns"])
                print(f"  columns: {col_summary}")
    return 0


def _extract_table_column_rules(
    spec_data: Any,
    source_schema: str,
    table_name: str,
) -> dict[str, Any]:
    if not isinstance(spec_data, dict):
        raise ValueError("Redact spec must be a JSON object")
    if isinstance(spec_data.get("tables"), dict):
        table_key = f"{source_schema}.{table_name}"
        table_spec = spec_data["tables"].get(table_key) or {}
        return table_spec.get("columns") or {}
    if isinstance(spec_data.get("columns"), dict):
        return spec_data["columns"]
    return spec_data


def _extract_excluded_columns_for_table(
    spec_data: Any,
    source_schema: str,
    table_name: str,
) -> set[str]:
    """Extract column names marked ``action == 'exclude'`` for ``sample-table`` masking."""
    col_rules = _extract_table_column_rules(spec_data, source_schema, table_name)
    return {
        col_name
        for col_name, rule_spec in col_rules.items()
        if isinstance(rule_spec, dict) and rule_spec.get("action") == "exclude"
    }


def _extract_redact_rules_for_table(
    spec_data: Any,
    source_schema: str,
    table_name: str,
) -> dict[str, list[dict[str, str]]]:
    """Accept full approval JSON, table-level spec, or column-rules mapping for sample-table dry-run."""
    col_rules = _extract_table_column_rules(spec_data, source_schema, table_name)

    out: dict[str, list[dict[str, str]]] = {}
    for col_name, rule_spec in col_rules.items():
        if not isinstance(rule_spec, dict) or rule_spec.get("action") != "redact_regex":
            continue
        rules = rule_spec.get("rules")
        if not isinstance(rules, list) or not rules:
            raise ValueError(f"Column {col_name!r} redact_regex requires a non-empty 'rules' list")
        cleaned: list[dict[str, str]] = []
        for r in rules:
            if not isinstance(r, dict) or not isinstance(r.get("pattern"), str) or not r["pattern"]:
                raise ValueError(f"Column {col_name!r} has invalid regex rule")
            replacement = r.get("replacement")
            if not isinstance(replacement, str):
                raise ValueError(f"Column {col_name!r} regex rule requires string 'replacement'")
            flags = str(r.get("flags", "g"))
            if any(ch not in ALLOWED_REGEX_FLAGS for ch in flags) or len(set(flags)) != len(flags):
                raise ValueError(f"Column {col_name!r} has invalid regex flags {flags!r}")
            cleaned.append({"pattern": r["pattern"], "replacement": replacement, "flags": flags})
        out[col_name] = cleaned
    return out


def sample_source_table(
    src_conn: Any,
    source_schema: str,
    table_name: str,
    *,
    limit: int = 10,
    max_chars: int = 300,
    redact_rules_by_col: dict[str, list[dict[str, str]]] | None = None,
    excluded_columns: set[str] | frozenset[str] | None = None,
    non_null_column: str | None = None,
) -> dict[str, Any]:
    """Strictly read-only bounded sample (with optional regex redaction dry-run) of a source table.

    ``non_null_column`` samples only rows where that column is not NULL, so a newly
    added nullable column is not hidden behind a heap prefix of NULLs.

    Each redacted column's match count scans the whole table. If one hits the source's
    ``statement_timeout`` its count is ``None`` and it is listed in
    ``match_count_timed_out``, with every later column (the same full scan): the
    sample itself is still returned.
    """
    if is_internal_pg_schema(source_schema):
        raise ValueError(f"Refusing to sample internal Postgres schema {source_schema!r}")
    limit = max(1, min(int(limit), 100))
    max_chars = max(1, min(int(max_chars), 2000))

    meta = introspect_table(src_conn, source_schema, table_name)
    if not meta.columns:
        raise ValueError(f"Table {source_schema}.{table_name} not found or has no readable columns")

    redact_map = redact_rules_by_col or {}
    excluded_set = set(excluded_columns or ())
    col_names = [c.name for c in meta.columns]
    if non_null_column is not None and non_null_column not in col_names:
        raise ValueError(
            f"non_null_column {non_null_column!r} is not a column of {source_schema}.{table_name}"
        )
    select_exprs: list[sql.Composable] = []
    for col in meta.columns:
        if col.name in excluded_set:
            select_exprs.append(
                sql.SQL("{} AS {}").format(
                    sql.Literal("[EXCLUDED]"),
                    sql.Identifier(col.name),
                )
            )
            continue
        expr: sql.Composable = sql.SQL("{}::text").format(sql.Identifier(col.name))
        if col.name in redact_map:
            for r in redact_map[col.name]:
                expr = sql.SQL("regexp_replace({}, {}, {}, {})").format(
                    expr,
                    sql.Literal(r["pattern"]),
                    sql.Literal(r["replacement"]),
                    sql.Literal(r["flags"]),
                )
        select_exprs.append(
            sql.SQL("LEFT({}, {}) AS {}").format(
                expr,
                sql.Literal(max_chars),
                sql.Identifier(col.name),
            )
        )

    where = (
        sql.SQL(" WHERE {} IS NOT NULL").format(sql.Identifier(non_null_column))
        if non_null_column is not None
        else sql.SQL("")
    )
    query = sql.SQL("SELECT {} FROM {}.{}{} LIMIT {}").format(
        sql.SQL(", ").join(select_exprs),
        sql.Identifier(source_schema),
        sql.Identifier(table_name),
        where,
        sql.Literal(limit),
    )
    with src_conn.cursor() as cur:
        cur.execute(query)
        rows = [dict(zip(col_names, r)) for r in cur.fetchall()]

        match_counts: dict[str, int | None] = {}
        timed_out: list[str] = []
        for col_name, rules in redact_map.items():
            if col_name not in col_names:
                continue
            if timed_out:
                # The same full-table scan just timed out; don't spend another timeout on it.
                match_counts[col_name] = None
                timed_out.append(col_name)
                continue
            redacted_expr: sql.Composable = sql.SQL("{}::text").format(sql.Identifier(col_name))
            for r in rules:
                redacted_expr = sql.SQL("regexp_replace({}, {}, {}, {})").format(
                    redacted_expr,
                    sql.Literal(r["pattern"]),
                    sql.Literal(r["replacement"]),
                    sql.Literal(r["flags"]),
                )
            count_q = sql.SQL(
                "SELECT COUNT(*) FILTER (WHERE {} IS NOT NULL AND {}::text IS DISTINCT FROM {}) FROM {}.{}"
            ).format(
                sql.Identifier(col_name),
                sql.Identifier(col_name),
                redacted_expr,
                sql.Identifier(source_schema),
                sql.Identifier(table_name),
            )
            try:
                cur.execute(count_q)
            except psycopg2.errors.QueryCanceled:
                # Outside autocommit the transaction is now aborted; clear it.
                if not src_conn.autocommit:
                    src_conn.rollback()
                match_counts[col_name] = None
                timed_out.append(col_name)
                continue
            match_counts[col_name] = int(cur.fetchone()[0])

    result: dict[str, Any] = {
        "source_schema": source_schema,
        "table_name": table_name,
        "table_schema_fingerprint": meta.table_schema_fingerprint,
        "columns": [
            {"name": c.name, "pg_type": c.pg_type, "nullable": c.nullable}
            for c in meta.columns
        ],
        "row_count": len(rows),
        "rows": rows,
    }
    if non_null_column is not None:
        result["non_null_column"] = non_null_column
    if redact_map or excluded_set:
        result["redact_dry_run"] = {
            "redacted_columns": sorted(redact_map.keys()),
            "excluded_columns": sorted(excluded_set & set(col_names)),
            "match_counts": match_counts,
        }
        if timed_out:
            result["redact_dry_run"]["match_count_timed_out"] = timed_out
    return result


def _resolve_target_for_sample(args: argparse.Namespace) -> OrchardSyncTarget:
    enc_key = args.encryption_key or os.environ.get("ORCHARD_SYNC_ENCRYPTION_KEY") or ""
    if enc_key:
        warehouse_url = resolve_warehouse_url(args.warehouse_url)
        conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
        try:
            targets = load_enabled_targets(conn, enc_key, database_ids=[args.database_id])
            if targets:
                return targets[0]
        finally:
            conn.close()
    with OrchardApiClient.from_env(api_url=args.orchard_api_url) as client:
        meta = client.get_database(args.database_id, fast=True)
        conn_payload = client.get_database_connection(args.database_id)
        return build_target_from_orchard_payload(meta, connection=conn_payload)


def _cmd_sample_table(args: argparse.Namespace) -> int:
    """Strictly read-only bounded sample of a source Orchard table with optional regex dry-run."""
    redact_rules: dict[str, list[dict[str, str]]] | None = None
    excluded_cols: set[str] | None = None
    if args.redact_spec_file:
        if args.redact_spec_file == "-":
            raw_spec = sys.stdin.read()
        else:
            raw_spec = Path(args.redact_spec_file).read_text(encoding="utf-8")
        spec_obj = json.loads(raw_spec)
        redact_rules = _extract_redact_rules_for_table(
            spec_obj,
            args.schema,
            args.table,
        )
        excluded_cols = _extract_excluded_columns_for_table(
            spec_obj,
            args.schema,
            args.table,
        )

    target = _resolve_target_for_sample(args)
    source_sslmode = args.source_sslmode or os.environ.get("ORCHARD_SYNC_SOURCE_SSLMODE", "require")
    options = (
        "-c default_transaction_read_only=on "
        "-c statement_timeout=30000 "
        "-c lock_timeout=2000 "
        "-c idle_in_transaction_session_timeout=15000 "
        f"-c application_name={application_name()}"
    )
    relay_cmd = resolve_ssh_relay_command(args.ssh_relay_cmd) if args.ssh_relay else None
    try:
        if args.ssh_relay:
            with SshRelayTunnel(resolve_probe_host(target), target.port, relay_command=relay_cmd) as tun:
                src_conn = psycopg2.connect(
                    host=tun.local_host,
                    port=tun.local_port,
                    dbname=target.db_name,
                    user=target.reader_user,
                    password=target.password,
                    sslmode=source_sslmode,
                    options=options,
                    connect_timeout=10,
                )
                try:
                    src_conn.autocommit = True
                    payload = sample_source_table(
                        src_conn,
                        args.schema,
                        args.table,
                        limit=args.limit,
                        max_chars=args.max_chars,
                        redact_rules_by_col=redact_rules,
                        excluded_columns=excluded_cols,
                        non_null_column=args.non_null_column,
                    )
                finally:
                    src_conn.close()
        else:
            src_conn = psycopg2.connect(
                host=resolve_probe_host(target),
                port=target.port,
                dbname=target.db_name,
                user=target.reader_user,
                password=target.password,
                sslmode=source_sslmode,
                options=options,
                connect_timeout=10,
            )
            try:
                src_conn.autocommit = True
                payload = sample_source_table(
                    src_conn,
                    args.schema,
                    args.table,
                    limit=args.limit,
                    max_chars=args.max_chars,
                    redact_rules_by_col=redact_rules,
                    excluded_columns=excluded_cols,
                    non_null_column=args.non_null_column,
                )
            finally:
                src_conn.close()
    except Exception as exc:
        print(
            json.dumps({"error": sanitize_error_message(exc, secrets_to_redact=(target.password,))}),
            file=sys.stderr,
        )
        return 1

    payload["database_id"] = target.database_id
    payload["target_schema"] = target.target_schema
    print(json.dumps(payload, indent=2, default=str))
    return 0


def _cmd_apply_approval(args: argparse.Namespace) -> int:
    """Validate and apply an immutable versioned approval JSON spec."""
    try:
        if args.stdin:
            raw = sys.stdin.read()
        else:
            raw = Path(args.file).read_text(encoding="utf-8")
        spec = json.loads(raw)
    except Exception as exc:
        print(json.dumps({"error": f"Failed reading approval spec JSON: {exc}"}), file=sys.stderr)
        return 1

    warehouse_url = resolve_warehouse_url(args.warehouse_url)
    conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
    try:
        result = apply_approval_spec(conn, spec)
    except ApprovalValidationError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 1
    finally:
        conn.close()

    print(json.dumps(result, indent=2, default=str))
    return 0


def orchard_status_payload(
    conn: Any,
    database_ids: list[str] | None = None,
    *,
    include_tables: bool = True,
) -> list[dict[str, Any]]:
    """``ops.orchard_sync_state`` per database, with per-table strategies (read-only)."""
    states = load_all_db_states(conn)
    wanted = set(database_ids) if database_ids else None
    payload = []
    for db_id, st in states.items():
        if wanted is not None and db_id not in wanted:
            continue
        tables = load_table_states(conn, db_id) if include_tables else {}
        payload.append({
            "database_id": db_id,
            "target_schema": st.target_schema,
            "activity_tier": st.activity_tier,
            "last_probed_at": st.last_probed_at,
            "last_synced_at": st.last_synced_at,
            "last_reconciled_at": st.last_reconciled_at,
            "table_count": st.table_count,
            "rows_synced_last_run": st.rows_synced_last_run,
            "last_duration_ms": st.last_duration_ms,
            "consecutive_errors": st.consecutive_errors,
            "last_error": st.last_error,
            **({"tables": [
                {
                    "source": f"{t.source_schema}.{t.table_name}",
                    "strategy": t.strategy,
                    "watermark": t.last_watermark,
                    "excluded_columns": t.excluded_columns,
                    "excluded_reason": t.excluded_reason,
                    "rows_synced_last_run": t.rows_synced_last_run,
                }
                for t in sorted(tables.values(), key=lambda x: (x.source_schema, x.table_name))
            ]} if include_tables else {}),
        })
    return payload


def extract_sample_rules(
    spec_data: Any,
    source_schema: str,
    table_name: str,
) -> tuple[dict[str, list[dict[str, str]]], set[str]]:
    """``(redact_regex rules by column, excluded columns)`` for ``sample-table``'s dry-run."""
    return (
        _extract_redact_rules_for_table(spec_data, source_schema, table_name),
        _extract_excluded_columns_for_table(spec_data, source_schema, table_name),
    )


def evaluate_discovery_status(
    state: DiscoveryState | None,
    *,
    now: datetime | None = None,
    stale_after_seconds: int = DISCOVERY_STALE_AFTER_SECONDS,
    failure_threshold: int = DISCOVERY_ERROR_FAILURE_THRESHOLD,
) -> dict[str, Any]:
    """Summarize ``ops.orchard_discovery_state`` for ``status``.

    Marks discovery as an error when ``consecutive_failures >= failure_threshold``
    or when ``last_success_at`` is missing (after at least one run) or older than
    ``stale_after_seconds`` (2 discovery intervals).
    """
    if state is None:
        return {
            "status": "unknown",
            "is_error": False,
            "error_reason": None,
            "last_run_at": None,
            "last_success_at": None,
            "enrolled_count": 0,
            "skipped_count": 0,
            "error_count": 0,
            "consecutive_failures": 0,
            "last_error": None,
            "stale_after_seconds": stale_after_seconds,
        }

    now_dt = now or datetime.now(timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=timezone.utc)

    reasons: list[str] = []
    if state.consecutive_failures >= failure_threshold:
        reasons.append(
            f"{state.consecutive_failures} consecutive failures (threshold {failure_threshold})"
        )
    if state.last_success_at is None:
        reasons.append("no successful discovery run recorded")
    else:
        last_ok = state.last_success_at
        if last_ok.tzinfo is None:
            last_ok = last_ok.replace(tzinfo=timezone.utc)
        age_s = (now_dt - last_ok).total_seconds()
        if age_s > stale_after_seconds:
            reasons.append(
                f"last success was {int(age_s)}s ago (stale after {stale_after_seconds}s)"
            )

    is_error = bool(reasons)
    return {
        "status": "error" if is_error else "ok",
        "is_error": is_error,
        "error_reason": "; ".join(reasons) if reasons else None,
        "last_run_at": state.last_run_at,
        "last_success_at": state.last_success_at,
        "enrolled_count": state.enrolled_count,
        "skipped_count": state.skipped_count,
        "error_count": state.error_count,
        "consecutive_failures": state.consecutive_failures,
        "last_error": state.last_error,
        "stale_after_seconds": stale_after_seconds,
    }


def orchard_discovery_status(conn: Any, *, now: datetime | None = None) -> dict[str, Any]:
    """Read ``ops.orchard_discovery_state`` and evaluate its health (read-only)."""
    try:
        state = load_discovery_state(conn)
    except PermissionError as exc:
        payload = evaluate_discovery_status(None)
        payload.update(status="error", is_error=True, error_reason=str(exc), last_error=str(exc))
        return payload
    return evaluate_discovery_status(state, now=now)


def _cmd_status(args: argparse.Namespace) -> int:
    warehouse_url = resolve_warehouse_url(args.warehouse_url)
    conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
    try:
        databases = orchard_status_payload(conn)
        discovery = orchard_discovery_status(conn)
        payload = {
            "count": len(databases),
            "databases": databases,
            "discovery": discovery,
        }
    finally:
        conn.close()
    print(json.dumps(payload, indent=2, default=str))
    return 0


def _cmd_sling_cutover(args: argparse.Namespace) -> int:
    from .sling_cutover import apply_plans, plan_all

    if args.drop_leftovers and not args.apply:
        print("sling-cutover: --drop-leftovers needs --apply", file=sys.stderr)
        return 2
    warehouse_url = resolve_warehouse_url(args.warehouse_url)
    conn = psycopg2.connect(warehouse_url, options=default_warehouse_session_options())
    if not args.apply:
        conn.set_session(readonly=True)  # a dry run cannot write, whatever it runs
    try:
        pins = load_pinned_orchard_schemas()
        plans = plan_all(conn, pins, database_ids=args.database_id or None)
        if args.apply:
            results = apply_plans(
                conn,
                plans,
                drop_leftovers=args.drop_leftovers,
                lock_wait_s=args.lock_wait_s,
            )
        else:
            results = [p.summary() for p in plans]
            if args.show_spec:
                for entry, plan in zip(results, plans):
                    entry["approval_spec"] = plan.approval_spec
    finally:
        conn.close()
    counts: dict[str, int] = {}
    for entry in results:
        counts[entry["status"]] = counts.get(entry["status"], 0) + 1
    payload = {
        "mode": "apply" if args.apply else "dry-run",
        "drop_leftovers": bool(args.drop_leftovers),
        "databases": len(results),
        "by_status": counts,
        "errors": sum(1 for r in results if r.get("error")),
        "results": results,
    }
    print(json.dumps(payload, indent=2, default=str))
    return 1 if payload["errors"] else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Orchard real-time deterministic Postgres sync")
    parser.add_argument(
        "--warehouse-url",
        default=None,
        help="Target warehouse Postgres URL (prefer ORCHARD_SYNC_WAREHOUSE_URL env var)",
    )
    parser.add_argument(
        "--encryption-key",
        default=None,
        help="Fernet key for private.orchard_sync_targets (prefer ORCHARD_SYNC_ENCRYPTION_KEY env var)",
    )
    parser.add_argument(
        "--orchard-api-url",
        default=None,
        help="Orchard REST API base URL (default: ORCHARD_API_URL or https://orchard.infra.hackclub.com)",
    )
    parser.add_argument("--source-sslmode", default=None, help="Source Postgres sslmode (default: require)")
    parser.add_argument("--verbose", action="store_true", help="Enable INFO logging")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("generate-key", help="Print a fresh Fernet encryption key")
    sub.add_parser("init-schema", help="Create private/ops orchard_sync tables (with RLS)")

    discover = sub.add_parser(
        "discover-targets",
        help="Discover and enroll Orchard Postgres databases via Orchard REST API (ORCHARD_API_TOKEN)",
    )
    discover.add_argument("--database-id", action="append", help="Limit to specific Orchard database UUID(s)")
    discover.add_argument("--org-id", default=None, help="Limit discovery to one Orchard organization UUID")
    discover.add_argument("--include-db-label", action="store_true", help="Always include DB label in schema name")
    discover.add_argument(
        "--include-sling-managed",
        action="store_true",
        help="Also enroll databases whose schema is a Sling mirror in warehouse_catalog.json (migration only)",
    )

    run_once = sub.add_parser("run-once", help="Run one sync cycle across due targets")
    run_once.add_argument("--database-id", action="append", help="Limit to specific Orchard database UUID(s)")
    run_once.add_argument("--force-all", action="store_true", help="Probe all enabled targets regardless of cadence")
    run_once.add_argument("--force-reconcile", action="store_true", help="Force full deterministic reconciliation")
    run_once.add_argument("--ssh-relay", action="store_true", help="Connect to private Orchard DBs via WAREHOUSE_SSH_RELAY")
    run_once.add_argument("--ssh-relay-cmd", default=None, help="Override WAREHOUSE_SSH_RELAY command")

    perms = sub.add_parser(
        "sync-permissions",
        help="Sync Orchard org/project/database access into ops.permission_* (needs ORCHARD_API_TOKEN only)",
    )
    perms.add_argument("--org-id", default=None, help="Limit the sync (and revocations) to one Orchard organization UUID")
    perms.add_argument(
        "--orchard-api-url",
        default=argparse.SUPPRESS,
        help="Orchard REST API base URL (same as the top-level flag; either position works)",
    )
    perms.add_argument(
        "--allow-empty",
        action="store_true",
        help="Allow an empty Orchard snapshot to revoke every existing grant",
    )

    cat = sub.add_parser(
        "sync-catalog",
        help="Metadata-only pg_catalog sync + SCD Type 2 schema history across ready Orchard DBs",
    )
    cat.add_argument("--database-id", action="append", help="Limit to specific Orchard database UUID(s)")
    cat.add_argument("--org-id", default=None, help="Limit catalog sync to one Orchard organization UUID")
    cat.add_argument("--include-db-label", action="store_true", help="Always include DB label in schema name")
    cat.add_argument(
        "--include-sling-managed",
        action="store_true",
        help="Also scan databases whose schema is a Sling mirror in warehouse_catalog.json",
    )
    cat.add_argument("--ssh-relay", action="store_true", help="Connect to private Orchard DBs via WAREHOUSE_SSH_RELAY")
    cat.add_argument("--ssh-relay-cmd", default=None, help="Override WAREHOUSE_SSH_RELAY command")

    pending = sub.add_parser(
        "pending-reviews",
        help="Keyless read of tables awaiting initial approval, paused by schema drift, or with new columns",
    )
    pending.add_argument("--database-id", action="append", help="Limit to specific Orchard database UUID(s)")
    pending.add_argument("--json", action="store_true", help="Output structured JSON")

    sample = sub.add_parser(
        "sample-table",
        help="Strictly read-only bounded sample of one source Orchard table (with optional regex dry-run)",
    )
    sample.add_argument("--database-id", required=True, help="Orchard database UUID")
    sample.add_argument("--schema", required=True, help="Source Postgres schema name")
    sample.add_argument("--table", required=True, help="Source Postgres table name")
    sample.add_argument("--limit", type=int, default=10, help="Max sample rows (default: 10, max: 100)")
    sample.add_argument("--max-chars", type=int, default=300, help="Max chars per cell value (default: 300)")
    sample.add_argument(
        "--redact-spec-file",
        default=None,
        help="Optional JSON file (or '-' for stdin) with redact_regex rules for dry-run preview & match counts",
    )
    sample.add_argument(
        "--non-null-column",
        default=None,
        help="Sample only rows where this column is not NULL (to review a newly added nullable column)",
    )
    sample.add_argument("--ssh-relay", action="store_true", help="Connect to private Orchard DBs via WAREHOUSE_SSH_RELAY")
    sample.add_argument("--ssh-relay-cmd", default=None, help="Override WAREHOUSE_SSH_RELAY command")

    apply_app = sub.add_parser(
        "apply-approval",
        help="Validate and apply an immutable versioned approval JSON spec (schema_version=1)",
    )
    apply_src = apply_app.add_mutually_exclusive_group(required=True)
    apply_src.add_argument("--file", default=None, help="Path to approval JSON spec file")
    apply_src.add_argument("--stdin", action="store_true", help="Read approval JSON spec from stdin")

    sub.add_parser("status", help="Show ops.orchard_sync_state and per-table strategies")

    cutover = sub.add_parser(
        "sling-cutover",
        help=(
            "Move the Orchard databases Sling mirrored onto the native sync: approvals from "
            "sling_migration.py, schemas pinned in warehouse_catalog.json (dry run unless --apply)"
        ),
    )
    cutover.add_argument("--database-id", action="append", default=[], help="Only this pinned database (repeatable)")
    cutover_mode = cutover.add_mutually_exclusive_group()
    cutover_mode.add_argument("--dry-run", action="store_true", help="Plan only; write nothing (the default)")
    cutover_mode.add_argument("--apply", action="store_true", help="Move schemas and record the approvals")
    cutover.add_argument(
        "--drop-leftovers",
        action="store_true",
        help="With --apply, also drop the old Sling tables no approved table replaces",
    )
    cutover.add_argument("--show-spec", action="store_true", help="With a dry run, print each approval spec")
    cutover.add_argument(
        "--lock-wait-s",
        type=float,
        default=900.0,
        help="How long --apply waits for a running orchard_data_sync cycle to finish (default 900)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    dispatch = {
        "generate-key": _cmd_generate_key,
        "init-schema": _cmd_init_schema,
        "discover-targets": _cmd_discover_targets,
        "sync-catalog": _cmd_sync_catalog,
        "pending-reviews": _cmd_pending_reviews,
        "sample-table": _cmd_sample_table,
        "apply-approval": _cmd_apply_approval,
        "run-once": _cmd_run_once,
        "sync-permissions": _cmd_sync_permissions,
        "status": _cmd_status,
        "sling-cutover": _cmd_sling_cutover,
    }
    return dispatch[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
