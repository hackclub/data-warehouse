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

# Airtable's per-token request cap, and the jobs that share it (each a separate process).
TOKEN_RATE_CAP_PER_S = 50.0
# Each role's settings field; the Enterprise permissions walk keeps its own field name.
RATE_ROLE_FIELDS = {
    "hot": "hot_rate_per_s",
    "warm_cold": "warm_cold_rate_per_s",
    "reconcile": "reconcile_rate_per_s",
    "catalog": "catalog_rate_per_s",
    "permissions": "permissions_global_rate_per_s",
}
RATE_ROLES = tuple(RATE_ROLE_FIELDS)


@dataclass(frozen=True)
class AirtableSyncSettings:
    """Runtime settings. Rates are requests per second; intervals are seconds."""

    pat: str = field(default="", repr=False)
    enterprise_pat: str = field(default="", repr=False)
    enterprise_account_id: str = ""
    warehouse_url: str = field(default="", repr=False)
    api_root: str = API_ROOT

    # Airtable allows 5 req/s per base and 50 req/s per token. ``global_rate_per_s``
    # is the default in-process cap (CLI runs). Each Dagster job is a separate process
    # with its own limiter, so each gets its own slice of the token (``*_rate_per_s``
    # below) and the slices together stay under TOKEN_RATE_CAP_PER_S even when every
    # job runs at once (see ``for_role``).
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
    # the job's 4 h max_runtime. 13 workers fill the reconcile job's 13 req/s slice
    # (reconcile_rate_per_s). In practice a 3 h run reads fewer pages than a full
    # sweep needs (plus a schema read per base), so a full sweep spans two or more
    # runs (reconcile_due_after_s below). With every
    # other job at its slice too, the token peaks at 46 req/s, under Airtable's
    # 50 req/s cap.
    reconcile_max_workers: int = 13

    # Enterprise permissions walk: two metadata reads per base (detail, then /shares),
    # about 2,800 requests for about 1,400 bases. Serially that took about 20 minutes,
    # long enough for deploys to cancel it mid-run. Its own limiter caps the walk at
    # its 6 req/s slice of the token budget (about 8 minutes); 8 workers are enough to
    # keep that bucket full at Airtable's usual metadata latency.
    permissions_max_workers: int = 8
    permissions_global_rate_per_s: float = 6.0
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
    # The reconcile job runs every 2 hours and sweeps only what is due: a table last
    # reconciled more than reconcile_due_after_s ago (or never). A full sweep needs
    # more than one run's 3 h budget, so each run takes up what the last one
    # deferred and every table is swept about once a day. 18 h leaves room for a
    # table to wait for a running sweep (up to 3.5 h) and the next 2-hourly tick.
    # A run fails when any table's last completed reconcile (its last deletion
    # check) is older than reconcile_max_age_s, so missed daily coverage is visible.
    reconcile_due_after_s: int = 64_800
    reconcile_max_age_s: int = 100_800
    catalog_full_sweep_interval_s: int = 86_400

    # Per-job slices of the token's request budget (req/s). Every job that uses the
    # sync PAT can overlap the others; the sum must stay under TOKEN_RATE_CAP_PER_S.
    # permissions_global_rate_per_s (above) is the permissions job's slice.
    hot_rate_per_s: float = 5.0
    warm_cold_rate_per_s: float = 16.0
    reconcile_rate_per_s: float = 13.0
    catalog_rate_per_s: float = 6.0

    # The warm/cold sweep covers every non-hot base each run, stalest first. It runs
    # every 5 minutes (skip-if-running); a full sweep of ~1,400 bases is ~7,000
    # requests, about 7-8 minutes at 16 req/s. No base starts after the soft deadline
    # (it goes first next run); in-flight tables roll back at the hard deadline.
    warm_cold_max_workers: int = 12
    warm_cold_soft_deadline_s: int = 1_200
    warm_cold_hard_deadline_s: int = 1_500
    # A hot base is left out of the warm/cold sweep only while the hot sync keeps it
    # fresher than this; if the hot sensor is stopped or failing, the sweep covers it.
    hot_stale_after_s: int = 600

    # Automatic tiering from observed record changes (see tiering.py). 0 disables it.
    auto_tier: int = 1
    activity_bin_s: int = 600
    hot_window_s: int = 3_600
    hot_promote_bins: int = 2
    hot_idle_s: int = 7_200
    cold_idle_s: int = 604_800
    # 20 hot bases at ~10 requests a cycle is ~200 requests every 2-3 minutes, ~40 s of
    # the hot job's 5 req/s. The ops API allows 25 so a few manual promotions still fit.
    max_hot_bases: int = 20
    hot_max_rows_per_bin: int = 5_000
    change_log_retention_s: int = 691_200

    # Table locks. Incremental syncs wait up to table_lock_wait_s for a table another
    # sync holds instead of skipping it. Reconcile commits its upserts every
    # reconcile_chunk_pages pages and releases the table lock between chunks, so a
    # large table being reconciled stays fresh through the incremental syncs.
    table_lock_wait_s: int = 30
    reconcile_chunk_pages: int = 25

    def __post_init__(self) -> None:
        for name in (
            "global_rate_per_s",
            "per_base_rate_per_s",
            "hot_rate_per_s",
            "warm_cold_rate_per_s",
            "reconcile_rate_per_s",
            "catalog_rate_per_s",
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
            "reconcile_due_after_s",
            "reconcile_max_age_s",
            "catalog_full_sweep_interval_s",
            "reconcile_soft_deadline_s",
            "reconcile_hard_deadline_s",
            "warm_cold_soft_deadline_s",
            "warm_cold_hard_deadline_s",
            "hot_stale_after_s",
            "activity_bin_s",
            "hot_window_s",
            "hot_promote_bins",
            "hot_idle_s",
            "cold_idle_s",
            "hot_max_rows_per_bin",
            "change_log_retention_s",
            "table_lock_wait_s",
            "reconcile_chunk_pages",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")
        if self.max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        if self.max_hot_bases < 0:
            raise ValueError("max_hot_bases must be non-negative")
        if self.auto_tier not in (0, 1):
            raise ValueError("auto_tier must be 0 or 1")
        if self.hot_idle_s < self.hot_window_s:
            raise ValueError("hot_idle_s must be at least hot_window_s")
        if self.change_log_retention_s < max(self.hot_idle_s, self.hot_window_s):
            raise ValueError("change_log_retention_s must cover hot_idle_s and hot_window_s")
        if self.warm_cold_soft_deadline_s > self.warm_cold_hard_deadline_s:
            raise ValueError("warm_cold_soft_deadline_s must not exceed warm_cold_hard_deadline_s")
        role_total = sum(getattr(self, field) for field in RATE_ROLE_FIELDS.values())
        if role_total > TOKEN_RATE_CAP_PER_S:
            raise ValueError(
                f"the per-job Airtable rates add up to {role_total:g} req/s, over the token's "
                f"{TOKEN_RATE_CAP_PER_S:g} req/s cap"
            )
        for name in ("max_workers", "reconcile_max_workers", "permissions_max_workers", "warm_cold_max_workers"):
            value = getattr(self, name)
            if isinstance(value, bool) or not (1 <= value <= 32):
                raise ValueError(f"{name} must be between 1 and 32")
        if self.reconcile_soft_deadline_s > self.reconcile_hard_deadline_s:
            raise ValueError("reconcile_soft_deadline_s must not exceed reconcile_hard_deadline_s")
        if not (self.reconcile_due_after_s <= self.reconcile_interval_s < self.reconcile_max_age_s):
            raise ValueError(
                "reconcile_due_after_s must not exceed reconcile_interval_s, "
                "and reconcile_max_age_s must exceed it"
            )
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

    def for_role(self, role: str) -> "AirtableSyncSettings":
        """These settings with the global bucket set to ``role``'s slice of the token budget.

        ``role`` is one of ``RATE_ROLES``. The per-base rate is lowered to the slice if
        the slice is smaller, so the settings stay valid.
        """
        if role not in RATE_ROLES:
            raise ValueError(f"unknown Airtable rate role {role!r}; expected one of {RATE_ROLES}")
        rate = float(getattr(self, RATE_ROLE_FIELDS[role]))
        return replace(
            self,
            global_rate_per_s=rate,
            global_burst=max(1, min(self.global_burst, int(rate))),
            per_base_rate_per_s=min(self.per_base_rate_per_s, rate),
            reconcile_per_base_rate_per_s=min(self.reconcile_per_base_rate_per_s, rate),
            throttle_floor_per_s=min(self.throttle_floor_per_s, rate),
        )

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
