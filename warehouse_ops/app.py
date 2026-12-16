"""The warehouse-ops HTTP server (Starlette, run by uvicorn).

Every request under ``/api/ops/`` except the docs goes through :func:`_handle`:

1. ``WAREHOUSE_OPS_DISABLED`` (the environment kill switch) refuses everything.
2. An optional client allowlist (``WAREHOUSE_OPS_ALLOWED_CIDRS``).
3. ``Authorization: Bearer whops_…``: a live, unexpired, unrevoked key.
4. The endpoint's scope must be on the key.
5. The database kill switch refuses every non-admin endpoint while engaged.
6. Inputs are checked; then the audit row is written. If it cannot be written,
   nothing runs (fail closed). The row is finished with the outcome.
"""

from __future__ import annotations

import ipaddress
import json
import logging
import os
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Awaitable, Callable

import psycopg2
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import PlainTextResponse, Response
from starlette.routing import Route

from . import operations as ops
from . import query as wq
from .store import SCOPES, Store, StoreError, looks_like_token, PREFIX_LEN

logger = logging.getLogger("warehouse_ops")

DOCS_PATH = Path(__file__).with_name("docs.md")
MAX_BODY_BYTES = 1_000_000
DEFAULT_ORCHARD_API_URL = "https://orchard.infra.hackclub.com"


def _truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "on"}


@dataclass
class Settings:
    database_url: str
    orchard_api_url: str = DEFAULT_ORCHARD_API_URL
    orchard_api_token: str = ""
    source_sslmode: str = "require"
    disabled: bool = False
    allowed_networks: tuple[Any, ...] = ()
    trust_forwarded_for: bool = True
    # Automatic tiering keeps up to 20 bases hot; this leaves room for 5 manual ones.
    max_hot_bases: int = 25
    public_url: str = ""
    commit: str = ""
    # The read-only login for POST /api/ops/warehouse/query; unset turns it off.
    query_database_url: str = ""
    max_concurrent_queries: int = 3

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> "Settings":
        env = dict(os.environ if env is None else env)
        url = (env.get("WAREHOUSE_OPS_DATABASE_URL") or "").strip()
        if not url:
            raise RuntimeError("WAREHOUSE_OPS_DATABASE_URL must be set (the hc_warehouse_ops login)")
        query_url = (env.get("WAREHOUSE_OPS_QUERY_DATABASE_URL") or "").strip()
        if query_url and query_url == url:
            raise RuntimeError(
                "WAREHOUSE_OPS_QUERY_DATABASE_URL must be the hc_warehouse_ops_query login, "
                "not the same URL as WAREHOUSE_OPS_DATABASE_URL"
            )
        networks = []
        for part in (env.get("WAREHOUSE_OPS_ALLOWED_CIDRS") or "").split(","):
            if part.strip():
                networks.append(ipaddress.ip_network(part.strip(), strict=False))
        return cls(
            database_url=url,
            orchard_api_url=(env.get("ORCHARD_API_URL") or DEFAULT_ORCHARD_API_URL).strip(),
            orchard_api_token=(env.get("ORCHARD_API_TOKEN") or "").strip(),
            source_sslmode=(env.get("ORCHARD_SYNC_SOURCE_SSLMODE") or "require").strip(),
            disabled=_truthy(env.get("WAREHOUSE_OPS_DISABLED")),
            allowed_networks=tuple(networks),
            max_hot_bases=int(env.get("WAREHOUSE_OPS_MAX_HOT_BASES") or 25),
            public_url=(env.get("WAREHOUSE_OPS_PUBLIC_URL") or "").strip().rstrip("/"),
            commit=(env.get("SOURCE_COMMIT") or "").strip()[:40],
            query_database_url=query_url,
            max_concurrent_queries=int(env.get("WAREHOUSE_OPS_MAX_CONCURRENT_QUERIES") or 3),
        )


# JSON


def _default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (uuid.UUID, set, frozenset, tuple)):
        return list(value) if not isinstance(value, uuid.UUID) else str(value)
    return str(value)


def json_response(payload: Any, status: int = 200, request_id: str | None = None) -> Response:
    headers = {"Cache-Control": "no-store"}
    if request_id:
        headers["X-Request-Id"] = request_id
    body = json.dumps(payload, default=_default, indent=2, sort_keys=True)
    return Response(body + "\n", status_code=status, media_type="application/json", headers=headers)


def error(status: int, message: str, request_id: str | None = None, **extra: Any) -> Response:
    return json_response({"error": message, "request_id": request_id, **extra}, status, request_id)


class HttpError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


# Background jobs (sync-catalog takes minutes)


@dataclass
class Job:
    id: str
    kind: str
    key_id: int
    started_at: datetime
    status: str = "running"
    finished_at: datetime | None = None
    result: Any = None
    error: str | None = None
    done: threading.Event = field(default_factory=threading.Event)

    def as_dict(self) -> dict[str, Any]:
        return {
            "job_id": self.id,
            "kind": self.kind,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "result": self.result,
            "error": self.error,
        }


class Jobs:
    def __init__(self, keep: int = 100):
        self._lock = threading.Lock()
        self._jobs: OrderedDict[str, Job] = OrderedDict()
        self._keep = keep

    def start(self, job_id: str, kind: str, key_id: int, work: Callable[[], Any],
              on_done: Callable[[Job], None]) -> Job:
        with self._lock:
            for job in self._jobs.values():
                if job.kind == kind and job.status == "running":
                    raise ops.Conflict(f"a {kind} job is already running: {job.id}")
            job = Job(job_id, kind, key_id, datetime.now(timezone.utc))
            self._jobs[job_id] = job
            while len(self._jobs) > self._keep:
                oldest = next(iter(self._jobs))
                if self._jobs[oldest].status == "running":
                    break
                self._jobs.pop(oldest)

        def run() -> None:
            try:
                job.result = work()
                # A report that caught its own failure (sync-catalog's status "error") is a
                # failed job; "partial_error" finished and stays "ok" with its details.
                if isinstance(job.result, dict) and job.result.get("status") == "error":
                    job.status = "error"
                    job.error = str(job.result.get("error") or f"{kind} reported status error")[:2000]
                else:
                    job.status = "ok"
            except Exception as exc:  # reported to the caller and the audit row
                job.status = "error"
                job.error = _safe_message(exc)
                logger.exception("job %s failed", job.id)
            finally:
                job.finished_at = datetime.now(timezone.utc)
                try:
                    on_done(job)
                finally:
                    job.done.set()

        threading.Thread(target=run, name=f"job-{kind}-{job_id[:8]}", daemon=True).start()
        return job

    def get(self, job_id: str) -> Job | None:
        with self._lock:
            return self._jobs.get(job_id)


def _safe_message(exc: Exception) -> str:
    from orpheus_engine.defs.orchard_sync.engine import sanitize_error_message

    return sanitize_error_message(exc)[:2000]


# Endpoint specs


@dataclass
class Prepared:
    """What an endpoint will do, decided before the audit row is written."""

    call: Callable[[], Any]
    target: str | None = None
    ops_run_ref: str | None = None
    reason: str | None = None
    summarize: Callable[[Any], dict[str, Any]] = lambda result: {}
    status: int = 200
    background_kind: str | None = None
    wait_seconds: int = 0
    # What the audit row keeps when the call fails; default {"error": message}.
    audit_error: Callable[[Exception, str], dict[str, Any]] | None = None


@dataclass(frozen=True)
class Endpoint:
    name: str
    scope: str
    prepare: Callable[["OpsApp", Request, dict[str, Any], str], Prepared]
    mutating: bool = False


def _count_summary(key: str = "count") -> Callable[[Any], dict[str, Any]]:
    return lambda result: {key: result.get(key)} if isinstance(result, dict) else {}


def _flat_summary(result: Any) -> dict[str, Any]:
    """Scalars as they are and lists as counts: what an apply-approval audit row keeps."""
    if not isinstance(result, dict):
        return {}
    out = {k: v for k, v in result.items() if isinstance(v, (str, int, float, bool)) or v is None}
    for k, v in result.items():
        if isinstance(v, list):
            out[f"{k}_count"] = len(v)
    return out


def _query_list(request: Request, name: str) -> list[str] | None:
    values = [v for v in request.query_params.getlist(name) if v]
    return values or None


def _query_bool(request: Request, name: str) -> bool:
    raw = request.query_params.get(name)
    if raw is None:
        return False
    if raw.lower() in {"1", "true", "yes"}:
        return True
    if raw.lower() in {"0", "false", "no", ""}:
        return False
    raise ops.OpsInputError(f"{name} must be true or false")


# Orchard


def _orchard_pending(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    ids = ops.database_ids(_query_list(request, "database_id"))
    return Prepared(
        call=lambda: app.with_conn("orchard-pending-reviews", rid, lambda c: ops.orchard_pending_reviews(c, ids)),
        target=",".join(ids) if ids else None,
        summarize=_count_summary(),
    )


def _orchard_status(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    ids = ops.database_ids(_query_list(request, "database_id"))
    include_tables = _query_bool(request, "include_tables")
    return Prepared(
        call=lambda: app.with_conn(
            "orchard-status", rid, lambda c: ops.orchard_status(c, ids, include_tables)
        ),
        target=",".join(ids) if ids else None,
        summarize=_count_summary(),
    )


def _orchard_sample(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    db_id = ops.database_id(body.get("database_id"))
    schema = ops.pg_name(body.get("schema"), "schema")
    table = ops.pg_name(body.get("table"), "table")
    run_ref = ops.ops_run_ref(body.get("ops_run_ref"), required=False)
    app.require_orchard_token()

    def call() -> Any:
        # The cataloged schema name, in its own short connection: closed before the
        # (possibly slow) source query so a sample never holds a warehouse connection.
        target_schema = app.with_conn(
            "orchard-sample-table", rid, lambda c: ops.cataloged_target_schema(c, db_id),
        )
        with app.orchard_client() as client:
            return ops.orchard_sample_table(
                client, body, source_sslmode=app.settings.source_sslmode,
                connect_source=app.connect_source, target_schema=target_schema,
            )

    def summarize(result: Any) -> dict[str, Any]:
        # Counts and column names only: never a sampled value.
        dry = result.get("redact_dry_run") or {}
        return {
            "row_count": result.get("row_count"),
            "column_count": len(result.get("columns") or []),
            "redacted_columns": dry.get("redacted_columns"),
            "excluded_columns": dry.get("excluded_columns"),
            "match_counts": dry.get("match_counts"),
            "match_count_timed_out": dry.get("match_count_timed_out"),
            "non_null_column": result.get("non_null_column"),
            "rows_returned": "rows" in result,
        }

    return Prepared(
        call=call, target=f"{db_id}:{schema}.{table}", ops_run_ref=run_ref,
        reason=ops.reason(body.get("reason")), summarize=summarize,
    )


def _orchard_apply(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    spec, run_ref = ops.approval_spec(body.get("spec"), ops.ops_run_ref(body.get("ops_run_ref"), required=False))
    target = f"{spec.get('database_id')}:{spec.get('target_schema')}"
    return Prepared(
        call=lambda: app.with_conn("orchard-apply-approval", rid, lambda c: ops.orchard_apply_approval(c, spec)),
        target=target, ops_run_ref=run_ref, reason=ops.reason(body.get("reason")), summarize=_flat_summary,
    )


def _orchard_sync_catalog(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    ids = ops.database_ids(body.get("database_ids"))
    run_ref = ops.ops_run_ref(body.get("ops_run_ref"))
    wait = ops.bounded_int(body.get("wait_seconds"), "wait_seconds", 0, 0, 55)
    app.require_orchard_token()

    def call() -> Any:
        with app.orchard_client() as client:
            return app.with_conn(
                "orchard-sync-catalog", rid,
                lambda c: ops.orchard_sync_catalog(
                    c, client, ids, source_sslmode=app.settings.source_sslmode,
                    connect_source_fn=app.catalog_connect_source,
                ),
            )

    def summarize(result: Any) -> dict[str, Any]:
        if not isinstance(result, dict):
            return {}
        return {k: v for k, v in result.items() if not isinstance(v, (list, dict))} | {
            f"{k}_count": len(v) for k, v in result.items() if isinstance(v, list)
        }

    return Prepared(
        call=call, target=",".join(ids) if ids else "all", ops_run_ref=run_ref,
        reason=ops.reason(body.get("reason")), summarize=summarize, status=202,
        background_kind="orchard-sync-catalog", wait_seconds=wait,
    )


# Airtable


def _airtable_pending(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    ids = ops.base_ids(_query_list(request, "base_id"))
    return Prepared(
        call=lambda: app.with_conn("airtable-pending-reviews", rid, lambda c: ops.airtable_pending_reviews(c, ids)),
        target=",".join(ids) if ids else None, summarize=_count_summary(),
    )


def _airtable_status(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    ids = ops.base_ids(_query_list(request, "base_id"))
    return Prepared(
        call=lambda: app.with_conn("airtable-status", rid, lambda c: ops.airtable_status(c, ids)),
        target=",".join(ids) if ids else None,
        summarize=lambda r: {"status_counts": r.get("status_counts")} if isinstance(r, dict) else {},
    )


def _airtable_apply(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    spec, run_ref = ops.approval_spec(body.get("spec"), ops.ops_run_ref(body.get("ops_run_ref"), required=False))
    ops.base_id(spec.get("base_id"))
    return Prepared(
        call=lambda: app.with_conn("airtable-apply-approval", rid, lambda c: ops.airtable_apply_approval(c, spec)),
        target=spec["base_id"], ops_run_ref=run_ref, reason=ops.reason(body.get("reason")), summarize=_flat_summary,
    )


def _airtable_hot_list(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    return Prepared(
        call=lambda: app.with_conn("airtable-hot-bases", rid, ops.airtable_hot_bases),
        summarize=_count_summary(),
    )


def _airtable_hot_set(hot: bool) -> Callable[["OpsApp", Request, dict, str], Prepared]:
    def prepare(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
        bid = ops.base_id(request.path_params.get("base_id"))
        run_ref = ops.ops_run_ref(body.get("ops_run_ref"))
        return Prepared(
            call=lambda: app.with_conn(
                "airtable-hot-tier", rid,
                lambda c: ops.airtable_set_tier(c, bid, hot, max_hot_bases=app.settings.max_hot_bases),
            ),
            target=bid, ops_run_ref=run_ref, reason=ops.reason(body.get("reason")),
            summarize=lambda r: dict(r) if isinstance(r, dict) else {},
        )

    return prepare


# Freshness


def _freshness(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    schema = request.query_params.get("schema") or None
    status = request.query_params.get("status") or None
    stale_only = _query_bool(request, "stale_only")
    return Prepared(
        call=lambda: app.with_conn(
            "freshness", rid, lambda c: ops.freshness(c, schema=schema, status=status, stale_only=stale_only)
        ),
        target=schema,
        summarize=lambda r: {"count": r.get("count"), "status_counts": r.get("status_counts")},
    )


def _integrity(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    severity = request.query_params.get("severity") or None
    area = request.query_params.get("area") or None
    include_resolved = _query_bool(request, "include_resolved")
    return Prepared(
        call=lambda: app.with_conn(
            "integrity", rid,
            lambda c: ops.integrity_alerts(c, severity=severity, area=area, include_resolved=include_resolved),
        ),
        target=area,
        summarize=lambda r: {"count": r.get("count"), "open_counts": r.get("open_counts")},
    )


def _asset_freshness(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    schema = request.query_params.get("schema") or None
    stale_only = _query_bool(request, "stale_only")
    return Prepared(
        call=lambda: app.with_conn(
            "asset-freshness", rid, lambda c: ops.asset_freshness(c, schema=schema, stale_only=stale_only)
        ),
        target=schema, summarize=_count_summary(),
    )


# Timeline (marts_timeline)


def _timeline_pending(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    schema = request.query_params.get("schema") or None
    table = request.query_params.get("table") or None
    if schema is not None:
        ops.pg_name(schema, "schema")
    if table is not None:
        ops.pg_name(table, "table")
    include_ok = _query_bool(request, "include_ok")
    return Prepared(
        call=lambda: app.with_conn(
            "timeline-pending", rid,
            lambda c: ops.timeline_pending(c, schema=schema, table=table, include_ok=include_ok),
        ),
        target=f"{schema}.{table}" if table else schema,
        summarize=lambda r: {"count": r.get("count"), "status_counts": r.get("status_counts")},
    )


def _timeline_status(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    return Prepared(
        call=lambda: app.with_conn("timeline-status", rid, ops.timeline_status),
        summarize=lambda r: {"count": r.get("count"), "in_sync": (r.get("compiled") or {}).get("in_sync")},
    )


def _timeline_apply(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    if "mapping" not in body:
        raise ops.OpsInputError("mapping is required: the version 2 timeline mapping (object or JSON text)")
    run_ref = ops.ops_run_ref(body.get("ops_run_ref"))
    doc = ops.timeline_mapping(body.get("mapping"))
    dry_run = body.get("dry_run", False)
    if not isinstance(dry_run, bool):
        raise ops.OpsInputError("dry_run must be true or false")
    status = body.get("status", "active")
    if status not in ("active", "paused"):
        raise ops.OpsInputError("status must be active or paused")
    expected = ops.timeline_sha(body.get("expected_sha256"))
    why = ops.reason(body.get("reason"))
    if not app.settings.query_database_url:
        raise HttpError(503, "timeline apply counts events as the read-only query login, which is not set up "
                             "on this server (WAREHOUSE_OPS_QUERY_DATABASE_URL)")
    actor = f"key:{request.state.key.id}:{request.state.key.name}"[:100]

    def call() -> Any:
        return app.with_conn(
            "timeline-apply", rid,
            lambda c: ops.timeline_apply(
                c, doc, connect_query=lambda: app.checked_query_conn(f"warehouse-ops:timeline-count:{rid[:8]}", 110),
                ops_run_ref=run_ref, applied_by=actor, reason=why, dry_run=dry_run,
                expected_sha256=expected, status=status, request_id=rid,
            ),
        )

    def summarize(result: Any) -> dict[str, Any]:
        # Digests and counts per kind: never a row value.
        keys = ("program", "dry_run", "applied", "changed", "status", "version", "previous_version",
                "spec_sha256", "previous_sha256", "compiled_sha256", "totals", "counts")
        return {k: result.get(k) for k in keys} if isinstance(result, dict) else {}

    return Prepared(call=call, target=f"timeline:{doc['program']}", ops_run_ref=run_ref, reason=why,
                    summarize=summarize)


# Warehouse (read-only SQL)


def _warehouse_query(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    if not app.settings.query_database_url:
        raise HttpError(503, "read-only SQL is not set up on this server (WAREHOUSE_OPS_QUERY_DATABASE_URL)")
    sql = wq.sql_input(body.get("sql"))
    max_rows = ops.bounded_int(body.get("max_rows"), "max_rows", wq.DEFAULT_MAX_ROWS, 1, wq.MAX_ROWS)
    timeout = ops.bounded_int(body.get("timeout_seconds"), "timeout_seconds", wq.DEFAULT_TIMEOUT_SECONDS,
                              1, wq.MAX_TIMEOUT_SECONDS)
    run_ref = ops.ops_run_ref(body.get("ops_run_ref"), required=False)
    tagged = wq.tagged_sql(sql, rid, request.state.key.id)
    fingerprint = {"sql_sha256": wq.sql_fingerprint(sql), "sql_chars": len(sql)}

    def call() -> Any:
        if not app.query_slots.acquire(blocking=False):
            raise HttpError(429, f"{app.settings.max_concurrent_queries} queries are already running; "
                                 "try again when one finishes")
        try:
            return wq.run_query(
                lambda: app.connect_query(f"warehouse-ops:warehouse-query:{rid[:8]}", timeout),
                tagged, max_rows=max_rows, timeout_seconds=timeout,
            )
        finally:
            app.query_slots.release()

    def summarize(result: Any) -> dict[str, Any]:
        # Shape only: never a value, a column name or the SQL text.
        return fingerprint | {
            "row_count": result.get("row_count"),
            "column_count": len(result.get("columns") or []),
            "truncated_reason": result.get("truncated_reason"),
            "max_rows": max_rows,
            "timeout_seconds": timeout,
        }

    def audit_error(exc: Exception, message: str) -> dict[str, Any]:
        if isinstance(exc, wq.QueryError):
            return fingerprint | {"error": "the query failed", "sqlstate": exc.sqlstate}
        return fingerprint | {"error": message}

    return Prepared(call=call, ops_run_ref=run_ref, reason=ops.reason(body.get("reason")),
                    summarize=summarize, audit_error=audit_error)


# Whoami, jobs, admin


def _whoami(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    key = request.state.key
    return Prepared(call=lambda: {
        "key": {"id": key.id, "name": key.name, "prefix": key.prefix, "scopes": list(key.scopes),
                "expires_at": key.expires_at},
        "kill_switch_engaged": app.store.kill_switch()["engaged"],
        "commit": app.settings.commit or None,
    })


def _job(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    job_id = request.path_params["job_id"]

    def call() -> Any:
        job = app.jobs.get(job_id)
        if job is None:
            raise ops.NotFound("no such job in this process (jobs are kept in memory; check the audit log)")
        return job.as_dict()

    return Prepared(call=call, target=job_id, summarize=lambda r: {"status": r.get("status")})


def _admin_keys_list(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    return Prepared(
        call=lambda: {"keys": [k.as_dict() for k in app.store.list_keys()], "scopes": SCOPES},
        summarize=lambda r: {"count": len(r["keys"])},
    )


def _admin_keys_create(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    actor = f"key:{request.state.key.id}:{request.state.key.name}"[:100]
    name, scopes, days = body.get("name"), body.get("scopes"), body.get("expires_in_days")

    def call() -> Any:
        try:
            key, token = app.store.create_key(name, scopes, actor, expires_in_days=days)
        except StoreError as exc:
            raise ops.OpsInputError(str(exc)) from exc
        return {"key": key.as_dict(), "token": token,
                "note": "The token is shown only now. Store it in Vaultwarden; it cannot be read back."}

    return Prepared(
        call=call, target=str(name), reason=ops.reason(body.get("reason")), status=201,
        summarize=lambda r: {"created_key_id": r["key"]["id"], "scopes": r["key"]["scopes"]},
    )


def _admin_keys_revoke(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    try:
        key_id = int(request.path_params["key_id"])
    except ValueError:
        raise ops.OpsInputError("key id must be an integer") from None
    why = ops.reason(body.get("reason"))
    if not why:
        raise ops.OpsInputError("reason is required to revoke a key")
    actor = f"key:{request.state.key.id}:{request.state.key.name}"[:100]

    def call() -> Any:
        try:
            return {"key": app.store.revoke_key(key_id, actor, why).as_dict()}
        except StoreError as exc:
            raise ops.NotFound(str(exc)) from exc

    return Prepared(call=call, target=f"key:{key_id}", reason=why,
                    summarize=lambda r: {"revoked_at": r["key"]["revoked_at"]})


def _admin_kill_switch_get(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    return Prepared(call=app.store.kill_switch, summarize=lambda r: {"engaged": r.get("engaged")})


def _admin_kill_switch_set(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    engaged = body.get("engaged")
    if not isinstance(engaged, bool):
        raise ops.OpsInputError("engaged must be true or false")
    why = ops.reason(body.get("reason"))
    if not why:
        raise ops.OpsInputError("reason is required to change the kill switch")
    actor = f"key:{request.state.key.id}:{request.state.key.name}"[:100]
    return Prepared(
        call=lambda: app.store.set_kill_switch(engaged, actor, why),
        target="kill-switch", reason=why, summarize=lambda r: {"engaged": r.get("engaged")},
    )


def _admin_audit(app: "OpsApp", request: Request, body: dict, rid: str) -> Prepared:
    limit = ops.bounded_int(request.query_params.get("limit"), "limit", 100, 1, 1000)
    raw_key = request.query_params.get("key_id")
    key_id = ops.bounded_int(raw_key, "key_id", 0, 1, 2**62) if raw_key else None
    endpoint = request.query_params.get("endpoint") or None
    return Prepared(
        call=lambda: {"rows": app.store.audit_rows(limit=limit, key_id=key_id, endpoint=endpoint)},
        summarize=lambda r: {"count": len(r["rows"])},
    )


# (method, path, endpoint)
ENDPOINTS: list[tuple[str, str, Endpoint]] = [
    ("GET", "/api/ops/whoami", Endpoint("whoami", "", _whoami)),
    ("GET", "/api/ops/jobs/{job_id}", Endpoint("job", "orchard:write", _job)),
    ("GET", "/api/ops/orchard/pending-reviews", Endpoint("orchard.pending-reviews", "orchard:read", _orchard_pending)),
    ("GET", "/api/ops/orchard/status", Endpoint("orchard.status", "orchard:read", _orchard_status)),
    ("POST", "/api/ops/orchard/sample-table", Endpoint("orchard.sample-table", "orchard:sample", _orchard_sample)),
    ("POST", "/api/ops/orchard/apply-approval",
     Endpoint("orchard.apply-approval", "orchard:write", _orchard_apply, mutating=True)),
    ("POST", "/api/ops/orchard/sync-catalog",
     Endpoint("orchard.sync-catalog", "orchard:write", _orchard_sync_catalog, mutating=True)),
    ("GET", "/api/ops/airtable/pending-reviews", Endpoint("airtable.pending-reviews", "airtable:read", _airtable_pending)),
    ("GET", "/api/ops/airtable/status", Endpoint("airtable.status", "airtable:read", _airtable_status)),
    ("POST", "/api/ops/airtable/apply-approval",
     Endpoint("airtable.apply-approval", "airtable:write", _airtable_apply, mutating=True)),
    ("GET", "/api/ops/airtable/hot-bases", Endpoint("airtable.hot-bases", "airtable:read", _airtable_hot_list)),
    ("PUT", "/api/ops/airtable/hot-bases/{base_id}",
     Endpoint("airtable.hot-bases.set", "airtable:write", _airtable_hot_set(True), mutating=True)),
    ("DELETE", "/api/ops/airtable/hot-bases/{base_id}",
     Endpoint("airtable.hot-bases.unset", "airtable:write", _airtable_hot_set(False), mutating=True)),
    ("GET", "/api/ops/freshness", Endpoint("freshness", "freshness:read", _freshness)),
    ("GET", "/api/ops/freshness/assets", Endpoint("freshness.assets", "freshness:read", _asset_freshness)),
    ("GET", "/api/ops/integrity", Endpoint("integrity", "freshness:read", _integrity)),
    ("GET", "/api/ops/timeline/pending", Endpoint("timeline.pending", "timeline:read", _timeline_pending)),
    ("GET", "/api/ops/timeline/status", Endpoint("timeline.status", "timeline:read", _timeline_status)),
    ("POST", "/api/ops/timeline/apply",
     Endpoint("timeline.apply", "timeline:write", _timeline_apply, mutating=True)),
    ("POST", "/api/ops/warehouse/query", Endpoint("warehouse.query", "warehouse:query", _warehouse_query)),
    ("GET", "/api/ops/admin/keys", Endpoint("admin.keys", "admin", _admin_keys_list)),
    ("POST", "/api/ops/admin/keys", Endpoint("admin.keys.create", "admin", _admin_keys_create, mutating=True)),
    ("POST", "/api/ops/admin/keys/{key_id}/revoke",
     Endpoint("admin.keys.revoke", "admin", _admin_keys_revoke, mutating=True)),
    ("GET", "/api/ops/admin/kill-switch", Endpoint("admin.kill-switch", "admin", _admin_kill_switch_get)),
    ("PUT", "/api/ops/admin/kill-switch",
     Endpoint("admin.kill-switch.set", "admin", _admin_kill_switch_set, mutating=True)),
    ("GET", "/api/ops/admin/audit", Endpoint("admin.audit", "admin", _admin_audit)),
]


class _UnauthAuditLimiter:
    """At most ``per_minute`` audit rows a minute for requests with no valid key.

    A scanner must not be able to fill the table; the rest go to the log only.
    """

    def __init__(self, per_minute: int = 60):
        self.per_minute = per_minute
        self._lock = threading.Lock()
        self._window = 0
        self._count = 0

    def allow(self) -> bool:
        with self._lock:
            window = int(time.monotonic() // 60)
            if window != self._window:
                self._window, self._count = window, 0
            self._count += 1
            return self._count <= self.per_minute


class OpsApp:
    def __init__(
        self,
        settings: Settings,
        *,
        connect: Callable[..., Any] | None = None,
        orchard_client_factory: Callable[[], Any] | None = None,
        connect_source: Callable[..., Any] | None = None,
        catalog_connect_source: Callable[..., Any] | None = None,
        connect_query: Callable[..., Any] | None = None,
    ):
        self.settings = settings
        self._connect = connect or self._default_connect
        self.store = Store(lambda app_name: self._connect(app_name, store=True))
        self._orchard_client_factory = orchard_client_factory
        self.connect_source = connect_source or ops.default_connect_source
        self.catalog_connect_source = catalog_connect_source
        self.jobs = Jobs()
        self._connect_query = connect_query or wq.connect
        self.query_slots = threading.BoundedSemaphore(max(1, settings.max_concurrent_queries))
        self._unauth_limiter = _UnauthAuditLimiter()
        self.docs = DOCS_PATH.read_text(encoding="utf-8")

    # Connections

    def _default_connect(self, app_name: str, *, store: bool = False) -> Any:
        # Store calls are tiny; operations may scan the catalog.
        timeout = 10_000 if store else 300_000
        return psycopg2.connect(
            self.settings.database_url,
            application_name=app_name[:63],
            options=(f"-c statement_timeout={timeout} -c lock_timeout=10000 "
                     "-c idle_in_transaction_session_timeout=60000"),
            connect_timeout=10,
        )

    def with_conn(self, purpose: str, request_id: str, fn: Callable[[Any], Any]) -> Any:
        conn = self._connect(f"warehouse-ops:{purpose}:{request_id[:8]}")
        try:
            return fn(conn)
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            conn.close()

    def connect_query(self, app_name: str, timeout_seconds: int) -> Any:
        """A new connection as the read-only query login (never the ops login)."""
        return self._connect_query(self.settings.query_database_url, app_name, timeout_seconds)

    def checked_query_conn(self, app_name: str, timeout_seconds: int) -> Any:
        """A query-login connection that has passed wq.check_login (a limited reader, not this login)."""
        conn = self.connect_query(app_name, timeout_seconds)
        try:
            with conn.cursor() as cur:
                wq.check_login(cur)
            conn.rollback()
        except Exception:
            conn.close()
            raise
        return conn

    def require_orchard_token(self) -> None:
        if not self._orchard_client_factory and not self.settings.orchard_api_token:
            raise HttpError(503, "ORCHARD_API_TOKEN is not set on this server")

    def orchard_client(self) -> Any:
        if self._orchard_client_factory:
            return self._orchard_client_factory()
        from orpheus_engine.defs.orchard_sync.orchard_api import OrchardApiClient

        return OrchardApiClient(self.settings.orchard_api_url, self.settings.orchard_api_token)

    # Request handling

    def client_ip(self, request: Request) -> str | None:
        # Traefik (Coolify's proxy) appends the peer it saw as the last X-Forwarded-For
        # entry; earlier entries come from the client and are not trusted.
        if self.settings.trust_forwarded_for:
            forwarded = request.headers.get("x-forwarded-for")
            if forwarded:
                return forwarded.split(",")[-1].strip() or None
        return request.client.host if request.client else None

    def _audit_quietly(self, record: dict[str, Any], *, authenticated: bool) -> None:
        logger.info("audit %s", json.dumps(record, default=_default, sort_keys=True))
        if not authenticated and not self._unauth_limiter.allow():
            return
        try:
            self.store.audit_start(record)
        except Exception:
            logger.exception("could not write the audit row for a refused request")

    async def handle(self, request: Request, endpoint: Endpoint) -> Response:
        rid = str(uuid.uuid4())
        started = time.monotonic()
        ip = self.client_ip(request)
        record: dict[str, Any] = {
            "request_id": rid, "method": request.method, "endpoint": endpoint.name, "client_ip": ip,
        }

        def refuse(status: int, message: str, *, authenticated: bool, **extra: Any) -> Response:
            record.update(outcome="denied", http_status=status, detail={"error": message, **extra},
                          duration_ms=int((time.monotonic() - started) * 1000))
            self._audit_quietly(record, authenticated=authenticated)
            return error(status, message, rid)

        if self.settings.disabled:
            return refuse(503, "the ops API is turned off (WAREHOUSE_OPS_DISABLED)", authenticated=False)

        if self.settings.allowed_networks:
            try:
                addr = ipaddress.ip_address(ip or "")
                allowed = any(addr in net for net in self.settings.allowed_networks)
            except ValueError:
                allowed = False
            if not allowed:
                return refuse(403, "this client address may not use the ops API", authenticated=False)

        auth = request.headers.get("authorization") or ""
        scheme, _, token = auth.partition(" ")
        token = token.strip()
        if scheme.lower() != "bearer" or not token:
            return refuse(401, "send your API key as Authorization: Bearer whops_…", authenticated=False)
        if looks_like_token(token):
            record["key_prefix"] = token[:PREFIX_LEN]
        try:
            key = await run_in_threadpool(self.store.key_for_token, token)
        except Exception:
            logger.exception("key lookup failed")
            return error(503, "the key store is unavailable", rid)
        if key is None:
            return refuse(401, "this API key doesn't exist, expired or was revoked", authenticated=False)
        request.state.key = key
        record.update(key_id=key.id, key_prefix=key.prefix, key_name=key.name)

        if endpoint.scope and endpoint.scope not in key.scopes:
            return refuse(403, f"this key lacks the {endpoint.scope} scope", authenticated=True)

        if endpoint.scope not in ("admin", ""):  # whoami and admin still answer when killed
            try:
                kill = await run_in_threadpool(self.store.kill_switch)
            except Exception:
                logger.exception("kill switch lookup failed")
                return error(503, "the settings table is unavailable", rid)
            if kill["engaged"]:
                return refuse(503, "the ops API kill switch is engaged", authenticated=True,
                              kill_switch_reason=kill.get("reason"))

        body: dict[str, Any] = {}
        if request.method in {"POST", "PUT", "DELETE"}:
            raw = await request.body()
            if len(raw) > MAX_BODY_BYTES:
                return refuse(413, "request body is over 1 MB", authenticated=True)
            if raw.strip():
                try:
                    body = json.loads(raw)
                except ValueError:
                    return refuse(400, "request body must be JSON", authenticated=True)
                if not isinstance(body, dict):
                    return refuse(400, "request body must be a JSON object", authenticated=True)

        try:
            prepared = endpoint.prepare(self, request, body, rid)
        except ops.OpsInputError as exc:
            return refuse(400, str(exc), authenticated=True)
        except HttpError as exc:
            return refuse(exc.status, exc.message, authenticated=True)

        record.update(target=prepared.target, ops_run_ref=prepared.ops_run_ref, reason=prepared.reason,
                      outcome="started")
        logger.info("start %s", json.dumps(record, default=_default, sort_keys=True))
        try:
            await run_in_threadpool(self.store.audit_start, record)
        except Exception:
            logger.exception("audit write failed; refusing %s", endpoint.name)
            return error(503, "the audit log is unavailable, so nothing was run", rid)

        if prepared.background_kind:
            return await self._start_job(prepared, record, key.id, rid, started)

        try:
            result = await run_in_threadpool(prepared.call)
        except Exception as exc:
            status, message = _status_for(exc)
            detail = {"error": message}
            if prepared.audit_error:
                try:
                    detail = prepared.audit_error(exc, message)
                except Exception:
                    detail = {"error": "failed"}
            self._finish(rid, started, "error", status, detail)
            return error(status, message, rid)
        try:
            detail = prepared.summarize(result)
        except Exception:
            detail = {}
        self._finish(rid, started, "ok", prepared.status, detail)
        return json_response(result, prepared.status, rid)

    def _finish(self, rid: str, started: float, outcome: str, status: int, detail: dict[str, Any]) -> None:
        duration = int((time.monotonic() - started) * 1000)
        logger.info("finish %s", json.dumps({"request_id": rid, "outcome": outcome, "http_status": status,
                                              "duration_ms": duration, "detail": detail},
                                             default=_default, sort_keys=True))
        try:
            self.store.audit_finish(rid, outcome=outcome, http_status=status, detail=detail, duration_ms=duration)
        except Exception:
            logger.exception("could not finish audit row %s", rid)

    async def _start_job(self, prepared: Prepared, record: dict[str, Any], key_id: int, rid: str,
                         started: float) -> Response:
        def on_done(job: Job) -> None:
            if job.status == "ok":
                try:
                    detail = prepared.summarize(job.result)
                except Exception:
                    detail = {}
                self._finish(rid, started, "ok", 200, detail)
            else:
                detail: dict[str, Any] = {}
                if job.result is not None:
                    try:
                        detail = prepared.summarize(job.result)
                    except Exception:
                        detail = {}
                self._finish(rid, started, "error", 500, detail | {"error": job.error})

        try:
            job = self.jobs.start(rid, prepared.background_kind or "job", key_id, prepared.call, on_done)
        except ops.Conflict as exc:
            self._finish(rid, started, "error", 409, {"error": str(exc)})
            return error(409, str(exc), rid)
        if prepared.wait_seconds:
            await run_in_threadpool(job.done.wait, prepared.wait_seconds)
        payload = job.as_dict() | {"status_url": f"/api/ops/jobs/{job.id}"}
        return json_response(payload, 200 if job.done.is_set() else 202, rid)

    # Public routes

    def base_url(self, request: Request) -> str:
        if self.settings.public_url:
            return self.settings.public_url
        return str(request.base_url).rstrip("/")

    async def docs_route(self, request: Request) -> Response:
        text = self.docs.replace("{BASE_URL}", self.base_url(request))
        return PlainTextResponse(text, media_type="text/markdown; charset=utf-8",
                                 headers={"Cache-Control": "no-store"})

    async def health_route(self, request: Request) -> Response:
        def check() -> bool:
            conn = self._connect("warehouse-ops:healthz", store=True)
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    return cur.fetchone()[0] == 1
            finally:
                conn.close()

        try:
            db_ok = await run_in_threadpool(check)
        except Exception:
            db_ok = False
        payload = {"ok": db_ok, "database": db_ok, "disabled": self.settings.disabled,
                   "commit": self.settings.commit or None}
        return json_response(payload, 200 if db_ok else 503)

    def routes(self) -> list[Route]:
        routes = [
            Route("/", lambda r: Response(status_code=307, headers={"Location": "/api/ops"})),
            Route("/healthz", self.health_route),
            Route("/api/ops", self.docs_route),
            Route("/api/ops/", self.docs_route),
        ]
        by_path: dict[str, dict[str, Endpoint]] = {}
        for method, path, endpoint in ENDPOINTS:
            by_path.setdefault(path, {})[method] = endpoint
        for path, methods in by_path.items():
            routes.append(Route(path, self._dispatcher(methods), methods=list(methods)))
        return routes

    def _dispatcher(self, methods: dict[str, Endpoint]) -> Callable[[Request], Awaitable[Response]]:
        async def dispatch(request: Request) -> Response:
            return await self.handle(request, methods[request.method])

        return dispatch


def _status_for(exc: Exception) -> tuple[int, str]:
    if isinstance(exc, ops.OpsInputError):
        return 400, str(exc)
    if isinstance(exc, ops.NotFound):
        return 404, str(exc)
    if isinstance(exc, ops.Conflict):
        return 409, str(exc)
    if isinstance(exc, HttpError):
        return exc.status, exc.message
    if isinstance(exc, wq.QueryUnavailable):
        logger.warning("warehouse query unavailable: %s", exc)
        return 503, str(exc)
    if isinstance(exc, psycopg2.errors.InsufficientPrivilege):
        logger.exception("permission denied")
        return 500, "the ops login lacks a privilege for this operation (see the server log)"
    logger.exception("operation failed")
    return 500, f"operation failed: {_safe_message(exc)}"


def create_app(settings: Settings | None = None, **kwargs: Any) -> Starlette:
    ops_app = OpsApp(settings or Settings.from_env(), **kwargs)
    app = Starlette(routes=ops_app.routes())
    app.state.ops = ops_app
    return app


def main() -> None:
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    uvicorn.run(
        create_app(),
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8000")),
        proxy_headers=False,
        server_header=False,
        access_log=False,
    )


if __name__ == "__main__":
    main()
