"""Settings for the polling-based near-realtime Airtable sync.

Standard library only. Every token and the warehouse DSN are held with
``repr=False`` and the custom ``__repr__``/``__str__`` print only whether they
are set, so a settings object can be logged safely.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field, fields, replace
from typing import Mapping

SYNC_PAT_VAR = "AIRTABLE_SYNC_PAT"
PAT_VAR = "AIRTABLE_PERSONAL_ACCESS_TOKEN"
ENTERPRISE_PAT_VAR = "AIRTABLE_ENTERPRISE_PAT"
ENTERPRISE_ACCOUNT_VAR = "AIRTABLE_ENTERPRISE_ACCOUNT_ID"
HOT_BASE_IDS_VAR = "AIRTABLE_SYNC_HOT_BASE_IDS"
WAREHOUSE_URL_VAR = "WAREHOUSE_COOLIFY_URL"
# Overrides WAREHOUSE_COOLIFY_URL for local runs; bin/warehouse-airtable-sync drops it.
WAREHOUSE_OVERRIDE_VAR = "AIRTABLE_SYNC_WAREHOUSE_URL"
APPLICATION_NAME_VAR = "AIRTABLE_SYNC_APPLICATION_NAME"
DEFAULT_APPLICATION_NAME = "airtable-sync"

API_ROOT = "https://api.airtable.com"
AUDIT_LOG_EVENTS_TABLE = "base_airtable_audit_logs.events"

_SECRET_FIELDS = ("pat", "enterprise_pat", "warehouse_url")


@dataclass(frozen=True)
class AirtableSyncSettings:
    """Runtime settings. Rates are requests per second; intervals are seconds."""

    pat: str = field(default="", repr=False)
    enterprise_pat: str = field(default="", repr=False)
    enterprise_account_id: str = ""
    warehouse_url: str = field(default="", repr=False)
    api_root: str = API_ROOT

    # Airtable allows 5 req/s per base; stay well under it, and under the
    # account-wide 50 req/s cap for one token.
    global_rate_per_s: float = 20.0
    global_burst: int = 20
    per_base_rate_per_s: float = 2.0
    per_base_burst: int = 2
    reconcile_per_base_rate_per_s: float = 1.0
    # Adaptive throttle: a 429 halves the base's rate, never below the floor;
    # each run of ``recovery_successes`` successes raises it by ``recovery_factor``.
    throttle_floor_per_s: float = 0.5
    throttle_ceiling_after_429_per_s: float = 1.0
    recovery_successes: int = 20
    recovery_factor: float = 1.25

    max_retries: int = 8
    backoff_base_s: float = 1.0
    backoff_max_s: float = 60.0
    request_timeout_s: float = 60.0

    # GET /v0/{base}/{table}?fields[]=… falls back to POST …/listRecords past this many URL bytes.
    max_get_url_bytes: int = 6000

    # Bounded multi-base concurrency sharing DualRateLimiter (1 <= max_workers <= 32).
    max_workers: int = 8

    # Daily reconcile. Every request waits on its base's 1 req/s bucket, so the sweep
    # moves at about one request per second per worker. A full sweep is well over 100k
    # requests, so 8 workers needed more than 4 h and hit
    # the job's 4 h max_runtime. 16 workers stay under the 20 req/s global bucket.
    # Each cycle has its own limiter, so with the hourly warm/cold cycle and the hot
    # sync running at once (each 8 workers x 2 req/s = 16 req/s) the token peaks at
    # about 48 req/s, under Airtable's 50 req/s per-token cap.
    reconcile_max_workers: int = 16

    # Enterprise permissions walk: two metadata reads per base (detail, then /shares),
    # about 2,800 requests for about 1,400 bases. Serially that took about 20 minutes,
    # long enough for deploys to cancel it mid-run. Its own limiter caps the walk at
    # 15 req/s (about 3 minutes); 8 workers are enough to keep that bucket full at
    # Airtable's usual metadata latency. 15 req/s on its own is well under the 50 req/s
    # per-token cap, and the client's 429 backoff covers the rare hour when every
    # other cycle is at its peak too.
    permissions_max_workers: int = 8
    permissions_global_rate_per_s: float = 15.0
    # After the soft deadline no new base or table starts; bases left over go first
    # next run. At the hard deadline in-flight tables stop at the next page and roll
    # back (nothing is half-written and no delete is counted). Both are measured from
    # the start of the sweep and must leave room under the job's 4 h max_runtime.
    reconcile_soft_deadline_s: int = 10_800
    reconcile_hard_deadline_s: int = 12_600

    hot_interval_s: int = 60
    warm_interval_s: int = 300
    cold_interval_s: int = 1800
    reconcile_interval_s: int = 86_400
    catalog_full_sweep_interval_s: int = 86_400

    def __post_init__(self) -> None:
        for name in (
            "global_rate_per_s",
            "per_base_rate_per_s",
            "reconcile_per_base_rate_per_s",
            "permissions_global_rate_per_s",
            "throttle_floor_per_s",
            "throttle_ceiling_after_429_per_s",
            "recovery_factor",
            "backoff_base_s",
            "backoff_max_s",
            "request_timeout_s",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        for name in (
            "global_burst",
            "per_base_burst",
            "recovery_successes",
            "max_get_url_bytes",
            "hot_interval_s",
            "warm_interval_s",
            "cold_interval_s",
            "reconcile_interval_s",
            "catalog_full_sweep_interval_s",
            "reconcile_soft_deadline_s",
            "reconcile_hard_deadline_s",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        if self.max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        for name in ("max_workers", "reconcile_max_workers", "permissions_max_workers"):
            value = getattr(self, name)
            if isinstance(value, bool) or not (1 <= value <= 32):
                raise ValueError(f"{name} must be between 1 and 32")
        if self.reconcile_soft_deadline_s > self.reconcile_hard_deadline_s:
            raise ValueError("reconcile_soft_deadline_s must not exceed reconcile_hard_deadline_s")
        if self.throttle_floor_per_s > self.per_base_rate_per_s:
            raise ValueError("throttle_floor_per_s must not exceed per_base_rate_per_s")
        if self.per_base_rate_per_s > self.global_rate_per_s:
            raise ValueError("per_base_rate_per_s must not exceed global_rate_per_s")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None, **overrides: object) -> "AirtableSyncSettings":
        source = os.environ if env is None else env

        def get(name: str) -> str:
            return (source.get(name) or "").strip()

        sync_pat = get(SYNC_PAT_VAR)
        values: dict[str, object] = {
            "pat": sync_pat or get(PAT_VAR),
            "enterprise_pat": sync_pat or get(ENTERPRISE_PAT_VAR),
            "enterprise_account_id": get(ENTERPRISE_ACCOUNT_VAR),
            "warehouse_url": get(WAREHOUSE_OVERRIDE_VAR) or get(WAREHOUSE_URL_VAR),
        }
        numeric = {f.name: f for f in fields(cls) if f.type in ("float", "int")}
        for name, f in numeric.items():
            raw = get(f"AIRTABLE_SYNC_{name.upper()}")
            if raw:
                values[name] = float(raw) if f.type == "float" else int(raw)
        values.update({k: v for k, v in overrides.items() if v is not None})
        return cls(**values)  # type: ignore[arg-type]

    def with_overrides(self, **overrides: object) -> "AirtableSyncSettings":
        return replace(self, **{k: v for k, v in overrides.items() if v is not None})

    def require_pat(self) -> str:
        if not self.pat:
            raise ValueError(f"{SYNC_PAT_VAR} or {PAT_VAR} must be set")
        return self.pat

    def require_enterprise(self) -> tuple[str, str]:
        if not self.enterprise_pat or not self.enterprise_account_id:
            raise ValueError(
                f"{SYNC_PAT_VAR} (or {ENTERPRISE_PAT_VAR}) and {ENTERPRISE_ACCOUNT_VAR} must be set"
            )
        return self.enterprise_pat, self.enterprise_account_id

    def require_warehouse_url(self) -> str:
        if not self.warehouse_url:
            raise ValueError(f"{WAREHOUSE_OVERRIDE_VAR} or {WAREHOUSE_URL_VAR} must be set")
        return self.warehouse_url

    @property
    def secrets(self) -> tuple[str, ...]:
        return tuple(v for v in (self.pat, self.enterprise_pat, self.warehouse_url) if v)

    def __repr__(self) -> str:
        parts = []
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name in _SECRET_FIELDS:
                parts.append(f"{f.name}={'<set>' if value else '<unset>'}")
            else:
                parts.append(f"{f.name}={value!r}")
        return f"AirtableSyncSettings({', '.join(parts)})"

    __str__ = __repr__


def resolve_warehouse_url(explicit: str | None = None, env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    url = (explicit or source.get(WAREHOUSE_OVERRIDE_VAR) or source.get(WAREHOUSE_URL_VAR) or "").strip()
    if not url:
        raise ValueError(f"{WAREHOUSE_OVERRIDE_VAR} or {WAREHOUSE_URL_VAR} must be set")
    return url


def parse_hot_base_ids(raw: str | None = None, env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """Parse comma- or whitespace-separated Airtable base IDs from env or raw string."""
    if raw is None:
        source = os.environ if env is None else env
        raw = source.get(HOT_BASE_IDS_VAR) or ""
    out: list[str] = []
    seen: set[str] = set()
    for part in str(raw).replace(",", " ").split():
        cleaned = part.strip()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return tuple(out)


def application_name() -> str:
    """``application_name`` for every connection; bin/warehouse-airtable-sync labels elevated runs."""
    raw = (os.environ.get(APPLICATION_NAME_VAR) or DEFAULT_APPLICATION_NAME).strip()
    cleaned = "".join(ch if ch.isalnum() or ch in "-_:." else "-" for ch in raw)
    return cleaned[:63] or DEFAULT_APPLICATION_NAME


def warehouse_session_options() -> str:
    return (
        f"-c application_name={application_name()} "
        "-c lock_timeout=10000 -c statement_timeout=300000"
    )
