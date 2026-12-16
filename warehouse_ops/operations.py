"""The operations behind each endpoint: input checks, then the existing sync libraries.

Nothing here knows about HTTP. Each function takes an open warehouse connection
(as ``hc_warehouse_ops``) or the pieces it needs, and returns JSON-able data.
Raise :class:`OpsInputError` for a caller mistake (HTTP 400), :class:`NotFound`
for 404, :class:`Conflict` for 409.
"""

from __future__ import annotations

import dataclasses
import re
import uuid
from typing import Any, Callable, Iterable

from orpheus_engine.defs.airtable_sync.approvals import (
    AirtableApprovalError,
    apply_airtable_approval_spec,
    list_pending_airtable_reviews,
)
from orpheus_engine.defs.airtable_sync.cli import airtable_status_payload
from orpheus_engine.defs.orchard_sync.approvals import ApprovalValidationError, apply_approval_spec
from orpheus_engine.defs.orchard_sync.catalog import _default_connect_source as _catalog_connect_source
from orpheus_engine.defs.orchard_sync.catalog import load_pending_reviews, sync_orchard_catalog
from orpheus_engine.defs.orchard_sync.cli import (
    build_target_from_orchard_payload,
    extract_sample_rules,
    orchard_discovery_status,
    orchard_status_payload,
    sample_source_table,
)
from orpheus_engine.defs.orchard_sync.config import OrchardSyncTarget
from orpheus_engine.defs.orchard_sync.engine import sanitize_error_message

SYNC_STATE_TABLE = "ops.airtable_sync_state"
CATALOG_BASES_TABLE = "ops.airtable_catalog_bases"
CATALOG_DATABASES_TABLE = "ops.orchard_catalog_databases"
MIRROR_FRESHNESS_VIEW = "marts_ops.mirror_freshness"
ASSET_FRESHNESS_VIEW = "marts_ops.asset_freshness"
# Written by warehouse_integrity_monitor_job (orpheus_engine/defs/integrity/alerts.py).
INTEGRITY_ALERTS_TABLE = "ops.warehouse_integrity_alerts"
INTEGRITY_SEVERITIES = frozenset({"warning", "critical"})
INTEGRITY_AREAS = frozenset({"job_failures", "reconciliation", "stale_models", "source_coverage"})

_BASE_ID_RE = re.compile(r"^app[A-Za-z0-9]{14}$")
_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 ._:/#@+-]{0,199}$")
_PG_NAME_MAX = 63
FRESHNESS_STATUSES = frozenset({
    "fresh", "stale", "never_synced", "paused", "partially_paused", "untracked",
})


class OpsInputError(ValueError):
    """The caller sent something invalid (HTTP 400)."""


class NotFound(LookupError):
    """HTTP 404."""


class Conflict(RuntimeError):
    """HTTP 409."""


# Input checks


def database_id(value: Any) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, TypeError, AttributeError):
        raise OpsInputError("database_id must be an Orchard database UUID") from None


def database_ids(values: Iterable[Any] | None) -> list[str] | None:
    if values is None:
        return None
    if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        raise OpsInputError("database_ids must be a list of UUIDs")
    out = list(dict.fromkeys(database_id(v) for v in values))
    if len(out) > 500:
        raise OpsInputError("at most 500 database_ids")
    return out or None


def base_id(value: Any) -> str:
    if not isinstance(value, str) or not _BASE_ID_RE.match(value):
        raise OpsInputError("base_id must look like app followed by 14 letters or digits")
    return value


def base_ids(values: Iterable[Any] | None) -> list[str] | None:
    if values is None:
        return None
    if isinstance(values, (str, bytes)):
        raise OpsInputError("base_ids must be a list")
    out = list(dict.fromkeys(base_id(v) for v in values))
    return out or None


def pg_name(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value or len(value.encode()) > _PG_NAME_MAX or "\x00" in value:
        raise OpsInputError(f"{field} must be a Postgres identifier of 1-63 bytes")
    return value


def ops_run_ref(value: Any, *, required: bool = True) -> str | None:
    if value is None or value == "":
        if required:
            raise OpsInputError("ops_run_ref is required for this endpoint (your run's id or commit)")
        return None
    if not isinstance(value, str) or not _REF_RE.match(value.strip()):
        raise OpsInputError("ops_run_ref must be 1-200 characters: letters, digits, spaces or ._:/#@+-")
    return value.strip()


def reason(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > 500:
        raise OpsInputError("reason must be a string of at most 500 characters")
    return value.strip() or None


def bounded_int(value: Any, field: str, default: int, low: int, high: int) -> int:
    if value is None or value == "":
        return default
    try:
        number = int(value)
    except (TypeError, ValueError):
        raise OpsInputError(f"{field} must be an integer") from None
    if isinstance(value, bool) or not low <= number <= high:
        raise OpsInputError(f"{field} must be from {low} to {high}")
    return number


def approval_spec(spec: Any, run_ref: str | None) -> tuple[dict[str, Any], str]:
    """A schema_version 1 spec whose ops_run_ref matches the request's (when both are given)."""
    if not isinstance(spec, dict):
        raise OpsInputError("spec must be a JSON object (the approval spec)")
    version = spec.get("schema_version")
    if isinstance(version, bool) or version != 1:
        raise OpsInputError(f"Unsupported schema_version {version!r}; expected 1")
    spec_ref = ops_run_ref(spec.get("ops_run_ref"))
    if run_ref is not None and run_ref != spec_ref:
        raise OpsInputError("ops_run_ref in the request does not match spec.ops_run_ref")
    return spec, spec_ref


# Orchard


def orchard_pending_reviews(conn: Any, ids: list[str] | None) -> dict[str, Any]:
    reviews = load_pending_reviews(conn, database_ids=ids)
    conn.commit()
    return {"count": len(reviews), "reviews": reviews}


def orchard_status(conn: Any, ids: list[str] | None, include_tables: bool) -> dict[str, Any]:
    databases = orchard_status_payload(conn, ids, include_tables=include_tables)
    discovery = orchard_discovery_status(conn)
    conn.commit()
    return {"count": len(databases), "databases": databases, "discovery": discovery}


def orchard_apply_approval(conn: Any, spec: dict[str, Any]) -> dict[str, Any]:
    try:
        return apply_approval_spec(conn, spec)
    except ApprovalValidationError as exc:
        conn.rollback()
        raise OpsInputError(str(exc)) from exc


def orchard_sync_catalog(
    conn: Any,
    client: Any,
    ids: list[str] | None,
    *,
    source_sslmode: str,
    connect_source_fn: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Metadata-only catalog sync. Keeps the Sling guard (never include_sling_managed)."""
    report = sync_orchard_catalog(
        client,
        conn,
        database_ids=ids,
        source_sslmode=source_sslmode,
        connect_source_fn=connect_source_fn,
    )
    return report.as_dict()


def cataloged_target_schema(conn: Any, db_id: str) -> str | None:
    """The database's ``target_schema`` from ops.orchard_catalog_databases, or None if uncataloged.

    The catalog sync names multi-database projects with the database label
    (``base_orchard_<project>_<db>``); the Orchard API payload alone cannot.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (CATALOG_DATABASES_TABLE,))
        row = None
        if cur.fetchone()[0]:
            cur.execute(
                f"SELECT target_schema FROM {CATALOG_DATABASES_TABLE} WHERE database_id = %s",
                (db_id,),
            )
            row = cur.fetchone()
    conn.commit()
    value = row[0] if row else None
    return value.strip() if isinstance(value, str) and value.strip() else None


def resolve_orchard_target(
    client: Any, db_id: str, *, target_schema: str | None = None,
) -> OrchardSyncTarget:
    """The database's connection, from the Orchard API (never private.orchard_sync_targets).

    ``target_schema`` (the cataloged name) wins over the one computed from the
    payload, which lacks the database label for multi-database projects.
    """
    meta = client.get_database(db_id, fast=True)
    conn_payload = client.get_database_connection(db_id)
    target = build_target_from_orchard_payload(meta, connection=conn_payload)
    if target_schema:
        target = dataclasses.replace(target, target_schema=target_schema)
    return target


def default_connect_source(target: OrchardSyncTarget, *, sslmode: str) -> Any:
    """A read-only session on the source, as the catalog sync opens one."""
    return _catalog_connect_source(target, source_sslmode=sslmode)


def orchard_sample_table(
    client: Any,
    body: dict[str, Any],
    *,
    source_sslmode: str,
    connect_source: Callable[..., Any] = default_connect_source,
    target_schema: str | None = None,
) -> dict[str, Any]:
    """Strictly read-only bounded sample of one Orchard source table.

    With ``redact_spec`` it previews ``redact_regex`` rules (applied by the source's
    ``regexp_replace``) and counts how many rows each column's rules change. With
    ``include_rows: false`` it returns only columns, fingerprint and match counts.
    ``non_null_column`` samples only rows where that column is not NULL.
    ``target_schema`` is the cataloged name (see :func:`cataloged_target_schema`);
    without it the name is computed from the Orchard payload.
    Nothing is written anywhere; the audit row keeps only counts.
    """
    db_id = database_id(body.get("database_id"))
    schema = pg_name(body.get("schema"), "schema")
    table = pg_name(body.get("table"), "table")
    limit = bounded_int(body.get("limit"), "limit", 10, 1, 100)
    max_chars = bounded_int(body.get("max_chars"), "max_chars", 300, 1, 2000)
    include_rows = body.get("include_rows", True)
    if not isinstance(include_rows, bool):
        raise OpsInputError("include_rows must be true or false")
    non_null_column = body.get("non_null_column")
    if non_null_column is not None:
        non_null_column = pg_name(non_null_column, "non_null_column")
    redact_rules: dict[str, list[dict[str, str]]] | None = None
    excluded: set[str] | None = None
    spec = body.get("redact_spec")
    if spec is not None:
        try:
            redact_rules, excluded = extract_sample_rules(spec, schema, table)
        except ValueError as exc:
            raise OpsInputError(f"redact_spec: {exc}") from exc

    target = resolve_orchard_target(client, db_id, target_schema=target_schema)
    try:
        src = connect_source(target, sslmode=source_sslmode)
        try:
            src.autocommit = True
            payload = sample_source_table(
                src,
                schema,
                table,
                limit=limit,
                max_chars=max_chars,
                redact_rules_by_col=redact_rules,
                excluded_columns=excluded,
                non_null_column=non_null_column,
            )
        finally:
            src.close()
    except ValueError as exc:
        raise OpsInputError(sanitize_error_message(exc, secrets_to_redact=(target.password,))) from exc
    except Exception as exc:
        raise RuntimeError(sanitize_error_message(exc, secrets_to_redact=(target.password,))) from None
    payload["database_id"] = target.database_id
    payload["target_schema"] = target.target_schema
    if not include_rows:
        payload.pop("rows", None)
        payload["rows_omitted"] = True
    return payload


# Airtable


def airtable_pending_reviews(conn: Any, ids: list[str] | None) -> dict[str, Any]:
    reviews = list_pending_airtable_reviews(conn, base_ids=ids)
    conn.commit()
    return {"count": len(reviews), "reviews": reviews}


def airtable_status(conn: Any, ids: list[str] | None) -> dict[str, Any]:
    return airtable_status_payload(conn, ids)


def airtable_apply_approval(conn: Any, spec: dict[str, Any]) -> dict[str, Any]:
    try:
        return apply_airtable_approval_spec(conn, spec)
    except AirtableApprovalError as exc:
        conn.rollback()
        raise OpsInputError(str(exc)) from exc


def airtable_hot_bases(conn: Any) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (CATALOG_BASES_TABLE,))
        has_catalog = cur.fetchone()[0]
        name_expr = "b.base_name" if has_catalog else "NULL::text"
        join = f"LEFT JOIN {CATALOG_BASES_TABLE} b ON b.base_id = s.base_id" if has_catalog else ""
        cur.execute(
            f"""
            SELECT s.base_id, {name_expr} AS base_name, count(*) AS tables,
                   min(s.last_synced_at) AS oldest_synced_at, max(s.last_synced_at) AS newest_synced_at,
                   max(s.consecutive_errors) AS max_consecutive_errors
            FROM {SYNC_STATE_TABLE} s {join}
            WHERE s.tier = 'hot'
            GROUP BY s.base_id, {name_expr}
            ORDER BY s.base_id
            """
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    return {"count": len(rows), "bases": rows}


def airtable_set_tier(conn: Any, bid: str, hot: bool, *, max_hot_bases: int) -> dict[str, Any]:
    """Promote a base's tables to tier 'hot', or return them to 'warm'.

    Only bases the sync already tracks (rows in ops.airtable_sync_state) can change.
    Automatic tiering (orpheus_engine airtable_sync tiering.py) holds a change made here
    for 2 hours, then manages the base again; bases pinned in AIRTABLE_SYNC_HOT_BASE_IDS stay hot.
    """
    new_tier = "hot" if hot else "warm"
    with conn.cursor() as cur:
        # Serialize tier changes so the cap holds under concurrent requests.
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('warehouse-ops:airtable-hot-tier'))")
        cur.execute(f"SELECT count(*), count(*) FILTER (WHERE tier = 'hot') FROM {SYNC_STATE_TABLE} WHERE base_id = %s", (bid,))
        total, already_hot = cur.fetchone()
        if not total:
            conn.rollback()
            raise NotFound(
                f"{bid} has no rows in {SYNC_STATE_TABLE}: the sync does not track it yet "
                "(approve its tables first)"
            )
        if hot:
            cur.execute(f"SELECT count(DISTINCT base_id) FROM {SYNC_STATE_TABLE} WHERE tier = 'hot' AND base_id <> %s", (bid,))
            others = cur.fetchone()[0]
            if others >= max_hot_bases:
                conn.rollback()
                raise Conflict(f"{others} bases are already hot (cap {max_hot_bases}); demote one first")
        cur.execute(
            f"UPDATE {SYNC_STATE_TABLE} SET tier = %s, updated_at = now() WHERE base_id = %s AND tier <> %s",
            (new_tier, bid, new_tier),
        )
        changed = cur.rowcount
    conn.commit()
    return {
        "base_id": bid,
        "tier": new_tier,
        "tables": total,
        "tables_changed": changed,
        "was_hot_tables": already_hot,
    }


# Freshness


def _view_exists(cur: Any, view: str) -> bool:
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (view,))
    return bool(cur.fetchone()[0])


def freshness(conn: Any, *, schema: str | None, status: str | None, stale_only: bool) -> dict[str, Any]:
    if status is not None and status not in FRESHNESS_STATUSES:
        raise OpsInputError(f"status must be one of {sorted(FRESHNESS_STATUSES)}")
    with conn.cursor() as cur:
        if not _view_exists(cur, MIRROR_FRESHNESS_VIEW):
            raise NotFound(f"{MIRROR_FRESHNESS_VIEW} does not exist yet")
        cur.execute(f"SELECT * FROM {MIRROR_FRESHNESS_VIEW} LIMIT 5000")
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    summary: dict[str, int] = {}
    for row in rows:
        summary[str(row.get("status"))] = summary.get(str(row.get("status")), 0) + 1
    if schema:
        rows = [r for r in rows if r.get("schema_name") == schema]
    if status:
        rows = [r for r in rows if r.get("status") == status]
    if stale_only:
        rows = [r for r in rows if r.get("is_stale") is True]
    return {
        "schemas_total": sum(summary.values()),
        "status_counts": summary,
        "count": len(rows),
        "schemas": rows,
    }


def integrity_alerts(
    conn: Any, *, severity: str | None, area: str | None, include_resolved: bool
) -> dict[str, Any]:
    """Open warehouse integrity alerts (and resolved ones on request), most severe and newest first."""
    if severity is not None and severity not in INTEGRITY_SEVERITIES:
        raise OpsInputError(f"severity must be one of {sorted(INTEGRITY_SEVERITIES)}")
    if area is not None and area not in INTEGRITY_AREAS:
        raise OpsInputError(f"area must be one of {sorted(INTEGRITY_AREAS)}")
    with conn.cursor() as cur:
        if not _view_exists(cur, INTEGRITY_ALERTS_TABLE):
            raise NotFound(f"{INTEGRITY_ALERTS_TABLE} does not exist yet")
        cur.execute(
            f"SELECT severity, count(*) FROM {INTEGRITY_ALERTS_TABLE} WHERE resolved_at IS NULL GROUP BY 1"
        )
        open_counts = {"critical": 0, "warning": 0, **{r[0]: int(r[1]) for r in cur.fetchall()}}
        where = ["TRUE"] if include_resolved else ["resolved_at IS NULL"]
        params: list[Any] = []
        if severity:
            where.append("severity = %s")
            params.append(severity)
        if area:
            where.append("area = %s")
            params.append(area)
        cur.execute(
            f"""
            SELECT fingerprint, check_name, area, subject, severity, summary, remediation, details,
                   first_seen_at, last_seen_at, resolved_at, occurrences, last_notified_at
            FROM {INTEGRITY_ALERTS_TABLE}
            WHERE {' AND '.join(where)}
            ORDER BY resolved_at IS NOT NULL, severity = 'critical' DESC, last_seen_at DESC
            LIMIT 500
            """,
            params,
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    return {"open_counts": open_counts, "count": len(rows), "alerts": rows}


def asset_freshness(conn: Any, *, schema: str | None, stale_only: bool) -> dict[str, Any]:
    with conn.cursor() as cur:
        if not _view_exists(cur, ASSET_FRESHNESS_VIEW):
            raise NotFound(f"{ASSET_FRESHNESS_VIEW} does not exist yet")
        if schema:
            cur.execute(f"SELECT * FROM {ASSET_FRESHNESS_VIEW} WHERE schema_name = %s LIMIT 5000", (schema,))
        else:
            cur.execute(f"SELECT * FROM {ASSET_FRESHNESS_VIEW} LIMIT 5000")
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    if stale_only:
        rows = [r for r in rows if r.get("is_stale") is True]
    return {"count": len(rows), "assets": rows}


# Timeline (marts_timeline; orpheus_engine/timeline)


def timeline_mapping(value: Any) -> dict[str, Any]:
    """The mapping as an object, or as JSON text (which also refuses duplicate keys)."""
    from orpheus_engine.timeline import spec as tspec

    try:
        doc = tspec.loads(value) if isinstance(value, str) else value
        tspec.plan(doc)
    except tspec.SpecError as exc:
        raise OpsInputError(f"invalid mapping: {exc}") from None
    return doc


def timeline_sha(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise OpsInputError("expected_sha256 must be the 64-character hex spec_sha256 from timeline status")
    return value


def _timeline_call(fn: Callable[[], Any]) -> Any:
    from orpheus_engine.timeline import manage
    from orpheus_engine.timeline.spec import SpecError

    try:
        return fn()
    except SpecError as exc:
        raise OpsInputError(str(exc)) from None
    except manage.Conflict as exc:
        raise Conflict(str(exc)) from None


def timeline_pending(conn: Any, *, schema: str | None, table: str | None, include_ok: bool) -> dict[str, Any]:
    from orpheus_engine.timeline import manage

    return _timeline_call(lambda: manage.pending(conn, schema=schema, table=table, include_ok=include_ok))


def timeline_status(conn: Any) -> dict[str, Any]:
    from orpheus_engine.timeline import manage

    return _timeline_call(lambda: manage.status(conn))


def timeline_apply(conn: Any, doc: dict[str, Any], *, connect_query: Callable[[], Any], **kwargs: Any) -> dict[str, Any]:
    from orpheus_engine.timeline import manage

    return _timeline_call(lambda: manage.apply(conn, doc, connect_query=connect_query, **kwargs))
