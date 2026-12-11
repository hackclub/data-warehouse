"""Airtable REST, Metadata and Enterprise API client with a dual-level rate limiter.

* One in-process token bucket for the whole token (``global_rate_per_s``) and one
  per base (``per_base_rate_per_s``). A request takes a token from both.
* A ``429`` is recognized only by ``response.status_code == 429``, never by text
  in an error message. It honours ``Retry-After`` (seconds or an HTTP date),
  backs off exponentially with jitter, and halves that base's rate (never below
  ``throttle_floor_per_s``, never above ``throttle_ceiling_after_429_per_s``
  right after a 429). Runs of successes raise it again, up to the configured rate.
* ``list_records`` asks for ``fields[]`` by field id; when the GET URL would pass
  ``max_get_url_bytes`` it sends ``POST /v0/{baseId}/{tableId}/listRecords`` instead.
* ``sanitize_attachments`` strips the expiring signed ``url``/``thumbnails`` from
  attachment cells only (fields whose schema type, or lookup result type, is
  ``multipleAttachments``); a ``url`` key anywhere else is left alone.
"""

from __future__ import annotations

import copy
import email.utils
import logging
import random
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Iterator, Mapping
from urllib.parse import urlencode

from .config import AirtableSyncSettings
from .redaction import redact_secrets

logger = logging.getLogger(__name__)

ATTACHMENT_FIELD_TYPE = "multipleAttachments"
ATTACHMENT_KEEP_KEYS = ("id", "filename", "size", "type", "width", "height")
_LOOKUP_TYPES = frozenset({"multipleLookupValues", "lookup", "rollup"})
_RETRYABLE_STATUSES = frozenset({500, 502, 503, 504})
_MAX_RETRY_AFTER_S = 300.0
# Float slack for token arithmetic, and the shortest sleep: without them a wait of
# 1e-16 s can fail to advance the clock and spin forever.
_TOKEN_EPSILON = 1e-9
_MIN_SLEEP_S = 0.001


class AirtableApiError(RuntimeError):
    """A non-retryable (or retries-exhausted) Airtable API response."""

    def __init__(self, status_code: int | None, method: str, path: str, message: str, error_type: str | None = None):
        self.status_code = status_code
        self.method = method
        self.path = path
        self.error_type = error_type
        self.message = message
        super().__init__(f"Airtable {method} {path} -> {status_code}: {message}")


# --- Base id extraction (same rules as email-tools' AirtableService) --------------------

def extract_base_id(path_or_url: str) -> str | None:
    """The base a request counts against, from ``/v0/meta/bases/{id}/…``, ``/v0/bases/{id}/…`` or ``/v0/{id}/{table}``."""
    path = path_or_url
    if "://" in path:
        path = "/" + path.split("://", 1)[1].split("/", 1)[-1]
    path = path.split("?", 1)[0]
    parts = [p for p in path.split("/") if p]
    if len(parts) < 2 or parts[0] != "v0":
        return None
    if parts[1] == "meta":
        if len(parts) >= 4 and parts[2] == "bases" and parts[3].startswith("app"):
            return parts[3]
        return None
    if parts[1] == "bases":
        return parts[2] if len(parts) >= 3 and parts[2].startswith("app") else None
    return parts[1] if parts[1].startswith("app") else None


# --- Rate limiting ----------------------------------------------------------------------

class TokenBucket:
    """Classic token bucket; not thread-safe on its own (``DualRateLimiter`` holds the lock)."""

    def __init__(self, rate_per_s: float, burst: int, now: float):
        self.rate = float(rate_per_s)
        self.capacity = float(max(1, burst))
        self.tokens = self.capacity
        self.updated = now
        self.paused_until = 0.0

    def refill(self, now: float) -> None:
        if now > self.updated:
            self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rate)
            self.updated = now

    def wait_time(self, now: float) -> float:
        self.refill(now)
        pause = max(0.0, self.paused_until - now)
        if self.tokens >= 1.0 - _TOKEN_EPSILON:
            return pause
        return max(pause, (1.0 - self.tokens) / self.rate)

    def take(self) -> None:
        self.tokens = max(0.0, self.tokens - 1.0)


@dataclass
class _BaseThrottle:
    bucket: TokenBucket
    configured_rate: float
    successes: int = 0
    throttled_429s: int = 0


class DualRateLimiter:
    """Global + per-base token buckets with an adaptive per-base throttle."""

    def __init__(
        self,
        settings: AirtableSyncSettings,
        *,
        per_base_rate_per_s: float | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.settings = settings
        self.per_base_rate = per_base_rate_per_s or settings.per_base_rate_per_s
        self.clock = clock
        self.sleep = sleep
        self._lock = threading.Lock()
        self.global_bucket = TokenBucket(settings.global_rate_per_s, settings.global_burst, clock())
        self._bases: dict[str, _BaseThrottle] = {}

    def _base(self, base_id: str, now: float) -> _BaseThrottle:
        throttle = self._bases.get(base_id)
        if throttle is None:
            burst = min(self.settings.per_base_burst, max(1, int(self.per_base_rate)))
            throttle = _BaseThrottle(TokenBucket(self.per_base_rate, burst, now), self.per_base_rate)
            self._bases[base_id] = throttle
        return throttle

    def base_rate(self, base_id: str) -> float:
        with self._lock:
            return self._base(base_id, self.clock()).bucket.rate

    def acquire(self, base_id: str | None = None) -> float:
        """Block until both buckets have a token; returns seconds spent waiting."""
        waited = 0.0
        while True:
            with self._lock:
                now = self.clock()
                wait = self.global_bucket.wait_time(now)
                base = self._base(base_id, now) if base_id else None
                if base is not None:
                    wait = max(wait, base.bucket.wait_time(now))
                if wait <= 0:
                    self.global_bucket.take()
                    if base is not None:
                        base.bucket.take()
                    return waited
            wait = max(wait, _MIN_SLEEP_S)
            self.sleep(wait)
            waited += wait

    def record_success(self, base_id: str | None) -> None:
        if not base_id:
            return
        with self._lock:
            throttle = self._base(base_id, self.clock())
            if throttle.bucket.rate >= throttle.configured_rate:
                return
            throttle.successes += 1
            if throttle.successes >= self.settings.recovery_successes:
                throttle.successes = 0
                throttle.bucket.rate = min(throttle.configured_rate, throttle.bucket.rate * self.settings.recovery_factor)

    def record_429(self, base_id: str | None, pause_s: float) -> None:
        """Slow down after a 429: pause the bucket for ``pause_s`` and halve the base's rate."""
        with self._lock:
            now = self.clock()
            if base_id:
                throttle = self._base(base_id, now)
                throttle.throttled_429s += 1
                throttle.successes = 0
                bucket = throttle.bucket
                bucket.refill(now)
                # The floor never lifts a base above its configured rate (a reconcile
                # client may run below throttle_floor_per_s).
                floor = min(self.settings.throttle_floor_per_s, throttle.configured_rate)
                bucket.rate = max(floor, min(bucket.rate * 0.5, self.settings.throttle_ceiling_after_429_per_s))
                bucket.tokens = min(bucket.tokens, 0.0)
                bucket.paused_until = max(bucket.paused_until, now + pause_s)
            else:
                self.global_bucket.paused_until = max(self.global_bucket.paused_until, now + pause_s)


def parse_http_date(value: str | None) -> datetime | None:
    """Parse an HTTP ``Date`` header into a timezone-aware UTC ``datetime``."""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    try:
        when = email.utils.parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return when.astimezone(timezone.utc)


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Seconds to wait from a ``Retry-After`` header (delta-seconds or an HTTP date)."""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    try:
        seconds = float(raw)
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
        if when is None:
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        seconds = (when - (now or datetime.now(timezone.utc))).total_seconds()
    if seconds != seconds:  # NaN
        return None
    return min(max(0.0, seconds), _MAX_RETRY_AFTER_S)


# --- Attachments ----------------------------------------------------------------------------

def _options_dict(field: Mapping[str, Any]) -> Mapping[str, Any]:
    opts = field.get("options")
    return opts if isinstance(opts, Mapping) else {}


def effective_field_type(field: Mapping[str, Any]) -> str | None:
    """A lookup/rollup's result type when the schema gives one, else the field's own type."""
    ftype = field.get("type")
    if ftype in _LOOKUP_TYPES:
        result = _options_dict(field).get("result")
        if isinstance(result, Mapping) and result.get("type"):
            return str(result["type"])
    return ftype


def attachment_field_ids(fields: Iterable[Mapping[str, Any]]) -> frozenset[str]:
    """Ids of fields whose values are attachment objects (``multipleAttachments`` or a lookup of one)."""
    out = set()
    for f in fields:
        if f.get("type") == ATTACHMENT_FIELD_TYPE or effective_field_type(f) == ATTACHMENT_FIELD_TYPE:
            if f.get("id"):
                out.add(str(f["id"]))
    return frozenset(out)


def _strip_attachment(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {k: value[k] for k in ATTACHMENT_KEEP_KEYS if k in value}
    return value


def sanitize_attachments(record_fields: Mapping[str, Any], attachment_ids: Iterable[str]) -> dict[str, Any]:
    """Copy of ``record_fields`` (keyed by field id) with signed URLs removed from attachment fields only."""
    ids = set(attachment_ids)
    out: dict[str, Any] = {}
    for key, value in record_fields.items():
        if key in ids and isinstance(value, list):
            out[key] = [_strip_attachment(v) for v in value]
        else:
            out[key] = copy.deepcopy(value)
    return out


# --- HTTP client -----------------------------------------------------------------------------

class AirtableClient:
    """Thread-safe for concurrent requests; one instance per token."""

    def __init__(
        self,
        token: str,
        settings: AirtableSyncSettings,
        *,
        session: Any | None = None,
        limiter: DualRateLimiter | None = None,
        sleep: Callable[[float], None] = time.sleep,
        rng: random.Random | None = None,
    ):
        if not token:
            raise ValueError("An Airtable token is required")
        self._token = token
        self.settings = settings
        self._injected_session = session
        self._session_local = threading.local()
        self._sessions_lock = threading.Lock()
        self._created_sessions: list[Any] = []
        self._stats_lock = threading.Lock()
        self._rng_lock = threading.Lock()
        self.limiter = limiter or DualRateLimiter(settings, sleep=sleep)
        self.sleep = sleep
        self.rng = rng or random.Random()
        self.stats = {"requests": 0, "retries_429": 0, "retries_5xx": 0, "post_list_records": 0}

    def _get_session(self) -> Any:
        if self._injected_session is not None:
            return self._injected_session
        local = self._session_local
        sess = getattr(local, "session", None)
        if sess is None:
            import requests

            sess = requests.Session()
            with self._sessions_lock:
                self._created_sessions.append(sess)
                self._session_local.session = sess
        return sess

    @property
    def session(self) -> Any:
        """Current thread's HTTP session (or the caller-injected session)."""
        return self._get_session()

    def _inc_stat(self, key: str, delta: int = 1) -> None:
        with self._stats_lock:
            self.stats[key] += delta

    @classmethod
    def for_reconcile(cls, token: str, settings: AirtableSyncSettings, **kwargs: Any) -> "AirtableClient":
        limiter = DualRateLimiter(
            settings,
            per_base_rate_per_s=settings.reconcile_per_base_rate_per_s,
            sleep=kwargs.get("sleep", time.sleep),
        )
        return cls(token, settings, limiter=limiter, **kwargs)

    @classmethod
    def for_permissions(cls, token: str, settings: AirtableSyncSettings, **kwargs: Any) -> "AirtableClient":
        """A client whose token-wide bucket is ``permissions_global_rate_per_s`` (the Enterprise walk)."""
        rate = settings.permissions_global_rate_per_s
        limiter_settings = settings.with_overrides(
            global_rate_per_s=rate,
            global_burst=max(1, min(settings.global_burst, int(rate))),
            per_base_rate_per_s=min(settings.per_base_rate_per_s, rate),
            throttle_floor_per_s=min(settings.throttle_floor_per_s, rate),
        )
        limiter = DualRateLimiter(limiter_settings, sleep=kwargs.get("sleep", time.sleep))
        return cls(token, settings, limiter=limiter, **kwargs)

    def __enter__(self) -> "AirtableClient":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        if self._injected_session is not None:
            close = getattr(self._injected_session, "close", None)
            if callable(close):
                close()
            return
        with self._sessions_lock:
            sessions = list(self._created_sessions)
            self._created_sessions.clear()
            self._session_local = threading.local()
        first_exc: Exception | None = None
        for sess in sessions:
            close = getattr(sess, "close", None)
            if callable(close):
                try:
                    close()
                except Exception as exc:
                    if first_exc is None:
                        first_exc = exc
        if first_exc is not None:
            raise first_exc

    def __repr__(self) -> str:
        return f"AirtableClient(api_root={self.settings.api_root!r}, token=<set>)"

    def _backoff(self, attempt: int) -> float:
        base = min(self.settings.backoff_max_s, self.settings.backoff_base_s * (2 ** attempt))
        with self._rng_lock:
            jitter = self.rng.uniform(0, self.settings.backoff_base_s)
        return base + jitter

    def _redact(self, text: Any) -> str:
        return redact_secrets(text, (self._token,), max_chars=500)

    def request_with_headers(
        self,
        method: str,
        path: str,
        *,
        params: list[tuple[str, str]] | Mapping[str, Any] | None = None,
        json_body: Mapping[str, Any] | None = None,
    ) -> tuple[dict[str, Any], dict[str, str]]:
        url = self.settings.api_root + path
        base_id = extract_base_id(path)
        headers = {"Authorization": f"Bearer {self._token}"}
        if json_body is not None:
            headers["Content-Type"] = "application/json"
        attempt = 0
        while True:
            self.limiter.acquire(base_id)
            self._inc_stat("requests")
            try:
                resp = self._get_session().request(
                    method, url, params=params, json=json_body, headers=headers,
                    timeout=self.settings.request_timeout_s,
                )
            except Exception as exc:  # connection errors, timeouts
                if attempt >= self.settings.max_retries:
                    raise AirtableApiError(None, method, path, self._redact(exc)) from None
                self._inc_stat("retries_5xx")
                self.sleep(self._backoff(attempt))
                attempt += 1
                continue

            status = int(resp.status_code)
            if status == 429:
                if attempt >= self.settings.max_retries:
                    raise AirtableApiError(429, method, path, "rate limited; retries exhausted", "RATE_LIMITED")
                retry_after = parse_retry_after((resp.headers or {}).get("Retry-After"))
                wait = max(retry_after or 0.0, self._backoff(attempt))
                self._inc_stat("retries_429")
                logger.warning(
                    "Airtable 429 on %s %s (base=%s); waiting %.1fs, attempt %d",
                    method, path.split("?", 1)[0], base_id, wait, attempt + 1,
                )
                self.limiter.record_429(base_id, wait)
                attempt += 1
                continue
            if status in _RETRYABLE_STATUSES and attempt < self.settings.max_retries:
                self._inc_stat("retries_5xx")
                self.sleep(self._backoff(attempt))
                attempt += 1
                continue
            if status >= 400:
                raise self._error(resp, method, path)
            self.limiter.record_success(base_id)
            resp_headers = {str(k): str(v) for k, v in (getattr(resp, "headers", None) or {}).items()}
            if status == 204 or not getattr(resp, "content", b"x"):
                return {}, resp_headers
            return resp.json(), resp_headers

    def request(
        self,
        method: str,
        path: str,
        *,
        params: list[tuple[str, str]] | Mapping[str, Any] | None = None,
        json_body: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        body, _ = self.request_with_headers(method, path, params=params, json_body=json_body)
        return body

    def _error(self, resp: Any, method: str, path: str) -> AirtableApiError:
        error_type = None
        message = ""
        try:
            body = resp.json()
            err = body.get("error") if isinstance(body, Mapping) else None
            if isinstance(err, Mapping):
                error_type = err.get("type")
                message = str(err.get("message") or error_type or "")
            elif err:
                error_type = str(err)
                message = str(body.get("message") or err)
        except Exception:
            message = str(getattr(resp, "text", "") or "")
        return AirtableApiError(int(resp.status_code), method, path.split("?", 1)[0], self._redact(message), error_type)

    # --- Records -------------------------------------------------------------------------

    def list_records_request(
        self,
        base_id: str,
        table_id: str,
        *,
        field_ids: Iterable[str] = (),
        page_size: int = 100,
        offset: str | None = None,
        filter_by_formula: str | None = None,
        sort: Iterable[Mapping[str, str]] = (),
    ) -> tuple[str, str, list[tuple[str, str]] | None, dict[str, Any] | None]:
        """``(method, path, params, json)`` for one page: GET unless the URL would pass ``max_get_url_bytes``."""
        fids = list(field_ids)
        sort_list = list(sort)
        params: list[tuple[str, str]] = [("fields[]", f) for f in fids]
        params += [("pageSize", str(page_size)), ("returnFieldsByFieldId", "true")]
        if offset:
            params.append(("offset", offset))
        if filter_by_formula:
            params.append(("filterByFormula", filter_by_formula))
        for i, s in enumerate(sort_list):
            params.append((f"sort[{i}][field]", s["field"]))
            params.append((f"sort[{i}][direction]", s.get("direction", "asc")))
        path = f"/v0/{base_id}/{table_id}"
        url = self.settings.api_root + path + "?" + urlencode(params)
        if len(url.encode("utf-8")) <= self.settings.max_get_url_bytes:
            return "GET", path, params, None
        body: dict[str, Any] = {"pageSize": page_size, "returnFieldsByFieldId": True}
        if fids:
            body["fields"] = fids
        if offset:
            body["offset"] = offset
        if filter_by_formula:
            body["filterByFormula"] = filter_by_formula
        if sort_list:
            body["sort"] = [{"field": s["field"], "direction": s.get("direction", "asc")} for s in sort_list]
        return "POST", path + "/listRecords", None, body

    def list_records_page_with_meta(
        self, base_id: str, table_id: str, **kwargs: Any
    ) -> tuple[dict[str, Any], datetime | None]:
        """Fetch one page of records plus the parsed UTC ``Date`` header from Airtable."""
        method, path, params, body = self.list_records_request(base_id, table_id, **kwargs)
        if method == "POST":
            self._inc_stat("post_list_records")
        page, resp_headers = self.request_with_headers(method, path, params=params, json_body=body)
        date_header = resp_headers.get("Date") or resp_headers.get("date")
        return page, parse_http_date(date_header)

    def list_records_page(self, base_id: str, table_id: str, **kwargs: Any) -> dict[str, Any]:
        page, _ = self.list_records_page_with_meta(base_id, table_id, **kwargs)
        return page

    def get_record(self, base_id: str, table_id: str, record_id: str) -> dict[str, Any]:
        """Fetch a single record by id (used for small-batch 404 delete confirmation)."""
        return self.request(
            "GET",
            f"/v0/{base_id}/{table_id}/{record_id}",
            params=[("returnFieldsByFieldId", "true")],
        )

    def iter_records(self, base_id: str, table_id: str, **kwargs: Any) -> Iterator[dict[str, Any]]:
        offset = None
        while True:
            page = self.list_records_page(base_id, table_id, offset=offset, **kwargs)
            yield from page.get("records") or []
            offset = page.get("offset")
            if not offset:
                return

    # --- Metadata ------------------------------------------------------------------------

    def list_bases(self) -> list[dict[str, Any]]:
        bases: list[dict[str, Any]] = []
        offset = None
        while True:
            params = {"offset": offset} if offset else None
            page = self.request("GET", "/v0/meta/bases", params=params)
            bases.extend(page.get("bases") or [])
            offset = page.get("offset")
            if not offset:
                return bases

    def get_base_tables(self, base_id: str) -> list[dict[str, Any]]:
        return self.request("GET", f"/v0/meta/bases/{base_id}/tables").get("tables") or []

    # --- Enterprise ----------------------------------------------------------------------

    def get_enterprise_account(self, account_id: str) -> dict[str, Any]:
        return self.request("GET", f"/v0/meta/enterpriseAccounts/{account_id}")

    def get_enterprise_users(
        self,
        account_id: str,
        user_ids: Iterable[str],
        *,
        include_collaborations: bool = True,
        batch_size: int = 100,
    ) -> list[dict[str, Any]]:
        ids = list(user_ids)
        users: list[dict[str, Any]] = []
        for i in range(0, len(ids), batch_size):
            params: list[tuple[str, str]] = [("id", uid) for uid in ids[i:i + batch_size]]
            if include_collaborations:
                params.append(("include", "collaborations"))
            users.extend(
                self.request("GET", f"/v0/meta/enterpriseAccounts/{account_id}/users", params=params).get("users") or []
            )
        return users

    def get_workspace(self, workspace_id: str) -> dict[str, Any]:
        params = [("include", "collaborators"), ("include", "inviteLinks")]
        return self.request("GET", f"/v0/meta/workspaces/{workspace_id}", params=params)

    def get_base_collaborators(self, base_id: str) -> dict[str, Any]:
        params = [("include", "collaborators"), ("include", "inviteLinks"), ("include", "interfaces")]
        return self.request("GET", f"/v0/meta/bases/{base_id}", params=params)

    def list_base_shares(self, base_id: str) -> list[dict[str, Any]]:
        return self.request("GET", f"/v0/meta/bases/{base_id}/shares").get("shares") or []

    def get_group(self, group_id: str) -> dict[str, Any]:
        return self.request("GET", f"/v0/meta/groups/{group_id}")
