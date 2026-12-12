"""Option C single-fetch dual-writer polling engine for near-realtime Airtable sync.

Each updated Airtable page is fetched ONCE, filtered and sanitized ONCE in memory
(deterministic credential-field filter + ``multipleAttachments``-only signed URL
stripping + optional non-blocking ``ops.airtable_sync_approvals`` exclusions and
``redact_regex`` rules), and written in a single per-table Postgres transaction to:

1. Per-base typed schemas (``base_airtable_<slug>.<table>``), skipping any schema
   declared as dlt/fivetran-managed in ``warehouse_catalog.json`` unless
   ``include_dlt_managed=True``.
2. ``base_airtable_raw_all_bases.{bases, records}`` (unless
   ``dual_write_raw_all_bases=False``), preserving field-name JSONB keys for
   backwards compatibility while using ``fields_hash`` to skip unchanged writes.

Incremental polling uses Airtable's HTTP ``Date`` response header minus a 5-minute
overlap window (never the local clock) and commits rows + cursor atomically in the
same transaction. Daily reconciliation performs a full sweep under a per-table
advisory lock with a 10-minute new-record grace period, 2-sweep absence (or
small-batch 404 confirmation), and a >5% (and >10 rows) delete circuit breaker.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping

from psycopg2 import errors as pg_errors
from psycopg2 import sql
from psycopg2.extras import execute_values

from orpheus_engine.warehouse_catalog import CATALOG_PATH, MAX_IDENTIFIER_BYTES, load_schemas, pinned_schemas

from .approvals import (
    APPROVALS_TABLE,
    BASE_ROW,
    STATUS_DRIFT_PAUSED,
    STATUS_ERROR,
    STATUS_EXCLUDED,
    STATUS_REASON_APPROVAL_AND_DETERMINISTIC,
    STATUS_REASON_DETERMINISTIC,
    STATUS_SYNCING,
    TABLE_STATUS_TABLE,
    AirtableApproval,
    TableDecision,
    airtable_base_lock_key,
    airtable_schema_lock_key,
    classify_table,
    ensure_approvals_schema,
    load_current_approvals,
)
from .client import AirtableApiError, AirtableClient, attachment_field_ids, sanitize_attachments
from .config import AirtableSyncSettings, parse_hot_base_ids
from .fields import (
    CatalogField,
    _effective_field_type,
    clean_field_value,
    compute_table_schema_fingerprint,
    credential_field_ids,
    jsonb_safe,
    propagate_approval_exclusions,
)
from .redaction import apply_redact_rules, redact_secrets

logger = logging.getLogger(__name__)

SYNC_STATE_TABLE = "ops.airtable_sync_state"
CHANGE_LOG_TABLE = "ops.airtable_sync_change_log"
RECORD_PRESENCE_TABLE = "ops.airtable_sync_record_presence"
MISSING_OBJECTS_TABLE = "ops.airtable_sync_missing_objects"
RAW_ALL_BASES_SCHEMA = "base_airtable_raw_all_bases"
RAW_ALL_BASES_BASES_TABLE = f"{RAW_ALL_BASES_SCHEMA}.bases"
RAW_ALL_BASES_RECORDS_TABLE = f"{RAW_ALL_BASES_SCHEMA}.records"

AIRTABLE_TARGET_PREFIX = "base_airtable_"
RESERVED_AIRTABLE_SCHEMAS = frozenset({
    "base_airtable_raw_all_bases",
    "base_airtable_audit_logs",
    "base_airtable_users",
})
SYSTEM_COLUMNS = frozenset({"record_id", "_created_time", "_synced_at"})

CURSOR_OVERLAP = timedelta(minutes=5)
DELETE_GRACE_PERIOD = timedelta(minutes=10)
DELETE_CIRCUIT_BREAKER_RATIO = 0.05
DELETE_CIRCUIT_BREAKER_MIN_ROWS = 10
CONFIRM_DELETE_MAX_CANDIDATES = 25
MISSING_OBJECT_PURGE_SWEEPS = 2
MAX_SYNC_WORKERS = 32
# How long a chunked reconcile queues to re-take a table lock an incremental sync took
# between its chunks. An incremental pass over one table takes seconds.
RECONCILE_RELOCK_WAIT_S = 120

_NON_IDENT_RE = re.compile(r"[^a-z0-9]+")
_FIELD_ID_COMMENT_RE = re.compile(r"airtable_field_id=(fld[A-Za-z0-9]+)")

# Postgres integer/date/timestamptz safety limits for coerce_pg_value()
_PG_SMALLINT_MIN = -32_768
_PG_SMALLINT_MAX = 32_767
_PG_INT_MIN = -2_147_483_648
_PG_INT_MAX = 2_147_483_647
_PG_BIGINT_MIN = -9_223_372_036_854_775_808
_PG_BIGINT_MAX = 9_223_372_036_854_775_807
_PG_NUMERIC_MAX_ADJUSTED = 131_071
_PG_NUMERIC_MIN_EXPONENT = -16_383
_PG_MAX_TZ_OFFSET = timedelta(hours=15, minutes=59, seconds=59)

# Strict ASCII 4-digit year ISO-8601 patterns (rejects expanded years like +020007-05-26,
# negative years like -000500-01-01, ISO week dates, and Unicode digits).
_ISO_DATE_PREFIX_RE = re.compile(r"^([0-9]{4}-[0-9]{2}-[0-9]{2})(?:\Z|[Tt ])")
_ISO_DATETIME_RE = re.compile(
    r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}"
    r"(?::[0-9]{2}(?:\.[0-9]+)?)?"
    r"(?:[Zz]|[+-][0-9]{2}(?::?[0-9]{2}(?::?[0-9]{2})?)?)?\Z"
)


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------


@dataclass
class TableSyncResult:
    base_id: str
    table_id: str
    table_name: str
    target_schema: str | None
    target_table: str | None
    # "ok", "skipped_excluded", "skipped_locked", "skipped_fresh", "deferred", "error"
    status: str
    mode: str  # "incremental", "full", "reconcile"
    rows_fetched: int = 0
    rows_written_typed: int = 0
    rows_written_raw: int = 0
    rows_deleted: int = 0
    typed_skipped_dlt_managed: bool = False
    circuit_breaker_tripped: bool = False
    cursor_ts: datetime | None = None
    error: str | None = None


@dataclass
class BaseSyncResult:
    base_id: str
    base_name: str
    target_schema: str
    status: str  # "ok", "skipped_excluded", "deferred", "error"
    typed_skipped_dlt_managed: bool = False
    tables: list[TableSyncResult] = field(default_factory=list)
    tables_purged: int = 0
    purged_table_rows_deleted: int = 0
    circuit_breaker_tripped: bool = False
    error: str | None = None

    @property
    def rows_fetched(self) -> int:
        return sum(t.rows_fetched for t in self.tables)

    @property
    def rows_written_typed(self) -> int:
        return sum(t.rows_written_typed for t in self.tables)

    @property
    def rows_written_raw(self) -> int:
        return sum(t.rows_written_raw for t in self.tables)

    @property
    def rows_deleted(self) -> int:
        return sum(t.rows_deleted for t in self.tables) + self.purged_table_rows_deleted


@dataclass
class SyncCycleReport:
    mode: str
    status: str  # "ok", "partial_error", "error"
    bases_scanned: int = 0
    bases_synced: int = 0
    bases_skipped_dlt_managed: int = 0
    tables_synced: int = 0
    tables_excluded: int = 0
    tables_errored: int = 0
    # Tables another sync held for longer than the lock wait; they go next cycle.
    tables_skipped_locked: int = 0
    # Bases/tables a time budget or stop request left for the next cycle.
    bases_deferred: int = 0
    tables_deferred: int = 0
    # Reconcile with a due window: bases whose every table was swept recently were
    # left out of the run, and tables swept recently inside a visited base.
    bases_not_due: int = 0
    tables_fresh: int = 0
    # Reconcile coverage after the run (``reconcile_max_age_s``): tables, and the
    # bases holding them, whose last completed deletion check is older than that.
    coverage_checked: bool = False
    tables_overdue: int = 0
    bases_overdue: int = 0
    oldest_reconciled_at: datetime | None = None
    rows_fetched: int = 0
    rows_written_typed: int = 0
    rows_written_raw: int = 0
    rows_deleted: int = 0
    circuit_breakers_tripped: int = 0
    duration_ms: int = 0
    base_results: list[BaseSyncResult] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "status": self.status,
            "bases_scanned": self.bases_scanned,
            "bases_synced": self.bases_synced,
            "bases_skipped_dlt_managed": self.bases_skipped_dlt_managed,
            "tables_synced": self.tables_synced,
            "tables_excluded": self.tables_excluded,
            "tables_errored": self.tables_errored,
            "tables_skipped_locked": self.tables_skipped_locked,
            "bases_deferred": self.bases_deferred,
            "tables_deferred": self.tables_deferred,
            "bases_not_due": self.bases_not_due,
            "tables_fresh": self.tables_fresh,
            "coverage_checked": self.coverage_checked,
            "tables_overdue": self.tables_overdue,
            "bases_overdue": self.bases_overdue,
            "oldest_reconciled_at": self.oldest_reconciled_at.isoformat() if self.oldest_reconciled_at else None,
            "rows_fetched": self.rows_fetched,
            "rows_written_typed": self.rows_written_typed,
            "rows_written_raw": self.rows_written_raw,
            "rows_deleted": self.rows_deleted,
            "circuit_breakers_tripped": self.circuit_breakers_tripped,
            "duration_ms": self.duration_ms,
            "errors": self.errors,
        }


class SweepDeferred(Exception):
    """Raised inside one table's page loop when its sweep must stop; the table rolls back."""


class SweepBudget:
    """Time budget and stop signal shared by every worker of one sync cycle.

    ``may_start()`` turns False at the soft deadline: no new base or table starts.
    ``must_abort()`` turns True at the hard deadline or after ``request_stop()``
    (e.g. the run was cancelled): in-flight tables stop at the next page and roll
    back their whole transaction, so no row, cursor, presence mark or delete from
    that table is committed. Deadlines are seconds from construction.
    """

    def __init__(
        self,
        soft_deadline_s: float | None = None,
        hard_deadline_s: float | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ):
        if soft_deadline_s is not None and hard_deadline_s is not None and soft_deadline_s > hard_deadline_s:
            raise ValueError("soft_deadline_s must not exceed hard_deadline_s")
        self._clock = clock
        start = clock()
        self.soft_deadline = None if soft_deadline_s is None else start + float(soft_deadline_s)
        self.hard_deadline = None if hard_deadline_s is None else start + float(hard_deadline_s)
        self._stop = threading.Event()

    def request_stop(self) -> None:
        self._stop.set()

    @property
    def stop_requested(self) -> bool:
        return self._stop.is_set()

    def may_start(self) -> bool:
        if self._stop.is_set():
            return False
        return self.soft_deadline is None or self._clock() < self.soft_deadline

    def must_abort(self) -> bool:
        if self._stop.is_set():
            return True
        return self.hard_deadline is not None and self._clock() >= self.hard_deadline


# ---------------------------------------------------------------------------
# Advisory locks & DDL
# ---------------------------------------------------------------------------


def airtable_table_lock_key(base_id: str, table_id: str) -> int:
    """Stable signed 64-bit advisory lock key for one Airtable table."""
    digest = hashlib.sha256(f"airtable_sync_table:{base_id}:{table_id}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def acquire_table_lock(conn: Any, lock_key: int, wait_s: float = 0) -> bool:
    """Take the session-level advisory lock ``lock_key``; False if another session keeps it.

    With ``wait_s <= 0`` this is one ``pg_try_advisory_lock``. Otherwise it queues
    for the lock for up to ``wait_s`` seconds. Postgres grants a queued advisory lock
    before a later request for it, so a sync waiting here gets the table when a
    chunked reconcile releases it between chunks. Runs in its own short transaction
    and commits it; the session lock outlives the commit.
    """
    with conn.cursor() as cur:
        if wait_s <= 0:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,))
            acquired = bool(cur.fetchone()[0])
            conn.commit()
            return acquired
        try:
            cur.execute("SELECT set_config('lock_timeout', %s, true)", (f"{int(wait_s * 1000)}ms",))
            cur.execute("SELECT pg_advisory_lock(%s)", (lock_key,))
        except pg_errors.LockNotAvailable:
            conn.rollback()
            return False
    conn.commit()
    return True


def release_table_lock(conn: Any, lock_key: int) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
    conn.commit()


def ensure_sync_state_schema(conn: Any) -> None:
    """Create ``ops.airtable_sync_state``, ``ops.airtable_sync_record_presence``,
    ``ops.airtable_sync_missing_objects`` and ``ops.airtable_sync_change_log`` idempotently.

    Also adds the tiering columns (``last_changed_at``, ``tier_changed_at``,
    ``auto_tier``) to a sync state table created before them.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL "
            "AND to_regclass(%s) IS NOT NULL "
            "AND to_regclass(%s) IS NOT NULL "
            "AND to_regclass(%s) IS NOT NULL "
            "AND EXISTS (SELECT 1 FROM information_schema.columns "
            "            WHERE table_schema = 'ops' AND table_name = 'airtable_sync_state' "
            "              AND column_name = 'auto_tier')",
            (SYNC_STATE_TABLE, RECORD_PRESENCE_TABLE, MISSING_OBJECTS_TABLE, CHANGE_LOG_TABLE),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (airtable_schema_lock_key(),))
        cur.execute("SET LOCAL lock_timeout = '30s'")
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SYNC_STATE_TABLE} (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                last_cursor_ts TIMESTAMPTZ,
                last_synced_at TIMESTAMPTZ,
                last_reconciled_at TIMESTAMPTZ,
                tier TEXT NOT NULL DEFAULT 'warm' CHECK (tier IN ('hot', 'warm', 'cold')),
                consecutive_errors INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                row_count BIGINT NOT NULL DEFAULT 0,
                target_schema TEXT,
                target_table TEXT,
                first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (base_id, table_id)
            );
            CREATE INDEX IF NOT EXISTS airtable_sync_state_tier_idx
                ON {SYNC_STATE_TABLE} (tier, last_synced_at);
            CREATE INDEX IF NOT EXISTS airtable_sync_state_target_idx
                ON {SYNC_STATE_TABLE} (target_schema, target_table);

            CREATE TABLE IF NOT EXISTS {RECORD_PRESENCE_TABLE} (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_seen_sweep_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                missed_sweep_count INTEGER NOT NULL DEFAULT 0,
                missing_since TIMESTAMPTZ,
                PRIMARY KEY (base_id, table_id, record_id)
            );
            CREATE INDEX IF NOT EXISTS airtable_sync_record_presence_sweep_idx
                ON {RECORD_PRESENCE_TABLE} (base_id, table_id, last_seen_sweep_at);

            CREATE TABLE IF NOT EXISTS {MISSING_OBJECTS_TABLE} (
                object_type TEXT NOT NULL CHECK (object_type IN ('base', 'table')),
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL DEFAULT '',
                missed_sweep_count INTEGER NOT NULL DEFAULT 1,
                first_missed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_missed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (object_type, base_id, table_id)
            );

            -- Tiering signals. last_changed_at: the last incremental sync that wrote a
            -- changed row. tier_changed_at / auto_tier: when the tier last changed, and
            -- the tier automatic tiering last set (a different tier means someone else
            -- set it, e.g. the ops API, and tiering holds it for a while).
            ALTER TABLE {SYNC_STATE_TABLE}
                ADD COLUMN IF NOT EXISTS last_changed_at TIMESTAMPTZ,
                ADD COLUMN IF NOT EXISTS tier_changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                ADD COLUMN IF NOT EXISTS auto_tier TEXT;

            -- One row per incremental table sync that wrote changed rows (counts only,
            -- never record values); automatic tiering reads it and prunes it.
            CREATE TABLE IF NOT EXISTS {CHANGE_LOG_TABLE} (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                synced_at TIMESTAMPTZ NOT NULL,
                rows_changed INTEGER NOT NULL,
                PRIMARY KEY (base_id, table_id, synced_at)
            );
            CREATE INDEX IF NOT EXISTS airtable_sync_change_log_synced_idx
                ON {CHANGE_LOG_TABLE} (synced_at);
            """
        )
    conn.commit()


def ensure_raw_all_bases_schema(conn: Any) -> None:
    """Create/upgrade ``base_airtable_raw_all_bases.{bases, records}`` with ``fields_hash``."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT to_regclass(%s) IS NOT NULL
               AND to_regclass(%s) IS NOT NULL
               AND EXISTS (
                   SELECT 1
                   FROM information_schema.columns
                   WHERE table_schema = %s
                     AND table_name = 'records'
                     AND column_name = 'fields_hash'
               )
            """,
            (RAW_ALL_BASES_BASES_TABLE, RAW_ALL_BASES_RECORDS_TABLE, RAW_ALL_BASES_SCHEMA),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (airtable_schema_lock_key(),))
        cur.execute("SET LOCAL lock_timeout = '30s'")
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(RAW_ALL_BASES_SCHEMA)))
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {RAW_ALL_BASES_BASES_TABLE} (
                base_id TEXT PRIMARY KEY,
                base_name TEXT,
                schema JSONB,
                _synced_at TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS {RAW_ALL_BASES_RECORDS_TABLE} (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                fields JSONB,
                fields_hash TEXT,
                _synced_at TIMESTAMPTZ DEFAULT NOW(),
                PRIMARY KEY (base_id, table_id, record_id)
            );
            ALTER TABLE {RAW_ALL_BASES_RECORDS_TABLE}
                ADD COLUMN IF NOT EXISTS fields_hash TEXT;
            """
        )
    conn.commit()


# ---------------------------------------------------------------------------
# Naming, dlt-coexistence guard & Postgres type mapping
# ---------------------------------------------------------------------------


def _truncate_ident_bytes(name: str, max_bytes: int = MAX_IDENTIFIER_BYTES) -> str:
    encoded = name.encode("utf-8")
    if len(encoded) <= max_bytes:
        return name
    trimmed = encoded[:max_bytes]
    while trimmed:
        try:
            return trimmed.decode("utf-8").rstrip("_")
        except UnicodeDecodeError:
            trimmed = trimmed[:-1]
    return "x"


def _append_suffix_bytes(base: str, suffix: str, max_bytes: int = MAX_IDENTIFIER_BYTES) -> str:
    suffix_bytes = suffix.encode("utf-8")
    budget = max(1, max_bytes - len(suffix_bytes))
    head = _truncate_ident_bytes(base, budget).rstrip("_")
    return f"{head}{suffix}"


def slugify_identifier(name: str, *, fallback: str = "item", digit_prefix: str = "t_") -> str:
    """Deterministic lowercase Postgres-safe identifier slug."""
    slug = _NON_IDENT_RE.sub("_", (name or "").strip().lower()).strip("_")
    if not slug:
        slug = _NON_IDENT_RE.sub("_", fallback.lower()).strip("_") or "item"
    if slug[0].isdigit():
        slug = f"{digit_prefix}{slug}"
    return slug


def _short_id(airtable_id: str) -> str:
    cleaned = _NON_IDENT_RE.sub("", (airtable_id or "").lower())
    return cleaned[-6:] if len(cleaned) > 6 else (cleaned or "id")


def canonical_base_schema_name(base_id: str, base_name: str) -> str:
    """Canonical ``base_airtable_<slug>`` name BEFORE any ``_<short_base_id>`` disambiguation."""
    slug = slugify_identifier(base_name, fallback=base_id.lower(), digit_prefix="b_")
    return _truncate_ident_bytes(f"{AIRTABLE_TARGET_PREFIX}{slug}")


def resolve_base_schema_names(
    bases: Iterable[tuple[str, str]],
    *,
    persisted: Mapping[str, str] | None = None,
    pinned: Mapping[str, str] | None = None,
    unavailable: Iterable[str] = (),
) -> dict[str, str]:
    """Deterministically map ``base_id -> base_airtable_<slug>`` (<= 63 UTF-8 bytes).

    ``pinned`` (``warehouse_catalog.json``: ``dynamic_schemas`` pinned_schemas) fixes
    a base's schema name; no other base ever gets a pinned name. ``unavailable``
    names schemas the sync must not write, such as one that still holds the tables
    of a per-base dlt load or a Fivetran snapshot. A pinned base whose pinned name
    is unavailable keeps its previously persisted schema, or gets a schema of its
    own (``<pinned>_<short_base_id>``), until the old schema is gone.

    Previously persisted ``target_schema`` assignments (from ``ops.airtable_sync_state``)
    are otherwise preserved verbatim so adding a duplicate-named base or renaming a base never
    splits data or churns existing schemas. Unassigned bases whose names produce the
    same slug, collide with a persisted, pinned or unavailable schema, or collide with
    ``RESERVED_AIRTABLE_SCHEMAS`` are disambiguated with ``_<short_base_id>``.
    """
    entries = sorted(((str(bid), str(bname or "")) for bid, bname in bases), key=lambda x: x[0])
    pinned_map = {str(k): str(v) for k, v in (pinned or {}).items() if k and v}
    blocked = set(unavailable)
    persisted_map = {
        str(k): str(v)
        for k, v in (persisted or {}).items()
        if k and v and str(v) not in blocked
        # A persisted pinned name belongs to its own base only.
        and (str(v) not in pinned_map.values() or pinned_map.get(str(k)) == str(v))
    }
    resolved: dict[str, str] = {}
    used: set[str] = set(persisted_map.values()) | set(pinned_map.values()) | blocked

    unassigned: list[tuple[str, str]] = []
    raw_names: dict[str, str] = {}
    counts: dict[str, int] = {}
    for base_id, base_name in entries:
        pin = pinned_map.get(base_id)
        if pin is not None and pin not in blocked:
            resolved[base_id] = pin
            continue
        if base_id in persisted_map and persisted_map[base_id] != pin:
            resolved[base_id] = persisted_map[base_id]
            continue
        unassigned.append((base_id, base_name))
        candidate = pin or canonical_base_schema_name(base_id, base_name)
        raw_names[base_id] = candidate
        counts[candidate] = counts.get(candidate, 0) + 1

    for base_id, _base_name in unassigned:
        candidate = raw_names[base_id]
        needs_disambig = (
            counts[candidate] > 1
            or candidate in RESERVED_AIRTABLE_SCHEMAS
            or candidate in used
        )
        if needs_disambig:
            candidate = _append_suffix_bytes(candidate, f"_{_short_id(base_id)}")
            if candidate in used:
                candidate = _append_suffix_bytes(candidate, f"_{hashlib.sha256(base_id.encode()).hexdigest()[:6]}")
        used.add(candidate)
        resolved[base_id] = candidate
    return resolved


def resolve_table_names(
    tables: Iterable[tuple[str, str]],
    *,
    persisted: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Deterministically map ``table_id -> pg_table_name`` (<= 63 UTF-8 bytes), preserving persisted names."""
    entries = sorted(((str(tid), str(tname or "")) for tid, tname in tables), key=lambda x: x[0])
    persisted_map = {str(k): str(v) for k, v in (persisted or {}).items() if k and v}
    resolved: dict[str, str] = {}
    used: set[str] = set(persisted_map.values())

    unassigned: list[tuple[str, str]] = []
    raw_names: dict[str, str] = {}
    counts: dict[str, int] = {}
    for table_id, table_name in entries:
        if table_id in persisted_map:
            resolved[table_id] = persisted_map[table_id]
            continue
        unassigned.append((table_id, table_name))
        candidate = _truncate_ident_bytes(slugify_identifier(table_name, fallback=table_id.lower(), digit_prefix="t_"))
        raw_names[table_id] = candidate
        counts[candidate] = counts.get(candidate, 0) + 1

    for table_id, _table_name in unassigned:
        candidate = raw_names[table_id]
        if counts[candidate] > 1 or candidate in used:
            candidate = _append_suffix_bytes(candidate, f"_{_short_id(table_id)}")
            if candidate in used:
                candidate = _append_suffix_bytes(candidate, f"_{hashlib.sha256(table_id.encode()).hexdigest()[:6]}")
        used.add(candidate)
        resolved[table_id] = candidate
    return resolved


def resolve_column_names(
    fields: Iterable[Mapping[str, Any]],
    *,
    persisted: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Deterministically map ``field_id -> pg_column_name`` (<= 63 UTF-8 bytes).

    When ``persisted`` maps ``field_id -> existing_pg_column_name`` for fields whose
    name has not changed, those existing column names are reserved first so adding
    a new colliding field (e.g. ``"Status!"`` next to ``"Status"``) suffixes only
    the newcomer instead of renaming existing columns.
    """
    entries = sorted(
        ((str(f["id"]), str(f.get("name") or "")) for f in fields if f.get("id")),
        key=lambda x: x[0],
    )
    persisted_map = {
        str(fid): str(cname)
        for fid, cname in (persisted or {}).items()
        if fid and cname and str(cname) not in SYSTEM_COLUMNS
    }

    resolved: dict[str, str] = {}
    used: set[str] = set(SYSTEM_COLUMNS)
    unassigned: list[tuple[str, str]] = []
    for field_id, field_name in entries:
        existing_col = persisted_map.get(field_id)
        if existing_col and existing_col not in used:
            resolved[field_id] = existing_col
            used.add(existing_col)
        else:
            unassigned.append((field_id, field_name))

    raw_names: dict[str, str] = {}
    counts: dict[str, int] = {}
    for field_id, field_name in unassigned:
        candidate = _truncate_ident_bytes(slugify_identifier(field_name, fallback=field_id.lower(), digit_prefix="c_"))
        raw_names[field_id] = candidate
        counts[candidate] = counts.get(candidate, 0) + 1

    for field_id, _field_name in unassigned:
        candidate = raw_names[field_id]
        if counts[candidate] > 1 or candidate in used:
            candidate = _append_suffix_bytes(candidate, f"_{_short_id(field_id)}")
            if candidate in used:
                candidate = _append_suffix_bytes(candidate, f"_{hashlib.sha256(field_id.encode()).hexdigest()[:6]}")
        used.add(candidate)
        resolved[field_id] = candidate
    return resolved


def load_dlt_managed_airtable_schemas(catalog_path: Path | None = None) -> frozenset[str]:
    """``base_airtable_*`` schemas ``warehouse_catalog.json`` declares as dlt- or Fivetran-loaded.

    After the 2026-12 migration only frozen Fivetran snapshots of bases the sync
    cannot see remain; the native sync never writes into them.
    """
    path = Path(catalog_path) if catalog_path is not None else CATALOG_PATH
    schemas = load_schemas(path)
    return frozenset(
        s.name
        for s in schemas
        if s.name.startswith(AIRTABLE_TARGET_PREFIX)
        and s.name not in RESERVED_AIRTABLE_SCHEMAS
        and s.source in ("dlt", "fivetran")
    )


def adopt_pinned_schemas(
    conn: Any,
    *,
    pinned: Mapping[str, str],
    persisted: Mapping[str, str],
    resolved: Mapping[str, str],
) -> list[tuple[str, str, str]]:
    """Rename a base's existing schema to its newly pinned name.

    When ``warehouse_catalog.json`` pins a base that the sync already writes under
    another name (a program added after its base was first synced), and the pinned
    name is free, the existing schema is renamed in place and
    ``ops.airtable_sync_state`` follows, so nothing is reloaded and no copy is left
    behind. A pinned name that still holds an old loader's schema is not resolved to
    (see ``resolve_base_schema_names``) and is left to
    ``scripts/airtable_native_cutover.py``. Returns ``(base_id, old, new)`` per rename.
    """
    moves = [
        (bid, old, resolved[bid])
        for bid, old in persisted.items()
        if bid in pinned and resolved.get(bid) == pinned[bid] and old and old != pinned[bid]
    ]
    done: list[tuple[str, str, str]] = []
    for base_id, old, new in moves:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (airtable_schema_lock_key(),))
            cur.execute("SET LOCAL lock_timeout = '10s'")
            cur.execute(
                "SELECT to_regnamespace(%s) IS NOT NULL, to_regnamespace(%s) IS NOT NULL",
                (_quote_ident_text(old), _quote_ident_text(new)),
            )
            old_exists, new_exists = cur.fetchone()
            renamed = bool(old_exists and not new_exists)
            if renamed:
                # Only a real rename keeps the cursors; otherwise the tables reload
                # into the pinned schema (sync_table resets on a target change).
                cur.execute(sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(sql.Identifier(old), sql.Identifier(new)))
                cur.execute(
                    f"UPDATE {SYNC_STATE_TABLE} SET target_schema = %s, updated_at = NOW() "
                    "WHERE base_id = %s AND target_schema = %s",
                    (new, base_id, old),
                )
        conn.commit()
        if renamed:
            logger.info("Pinned Airtable base %s: renamed schema %s to %s", base_id, old, new)
            done.append((base_id, old, new))
    return done


def _quote_ident_text(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def load_pinned_airtable_schemas(catalog_path: Path | None = None) -> dict[str, str]:
    """``base_id -> schema`` for the bases whose schema name ``warehouse_catalog.json`` pins."""
    path = Path(catalog_path) if catalog_path is not None else CATALOG_PATH
    return pinned_schemas(AIRTABLE_TARGET_PREFIX, path)


# Tables and columns only an old loader writes: a schema with any of them still
# holds a per-base dlt load (its bookkeeping tables) or a Fivetran snapshot.
LEGACY_LOADER_TABLES = ("_dlt_loads", "_dlt_version", "_dlt_pipeline_state", "fivetran_audit")
LEGACY_LOADER_COLUMNS = ("_fivetran_synced",)


def load_legacy_held_schemas(conn: Any) -> frozenset[str]:
    """``base_airtable_*`` schemas in the warehouse that hold dlt or Fivetran tables.

    The sync never writes typed tables into such a schema, whatever the catalog
    says, so a pinned name is only taken over after the old schema is moved away
    (``scripts/airtable_native_cutover.py``).
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT n.nspname
            FROM pg_catalog.pg_namespace n
            JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relkind IN ('r', 'p', 'v')
            WHERE starts_with(n.nspname, %s)
              AND (
                c.relname = ANY(%s)
                OR EXISTS (
                  SELECT 1 FROM pg_catalog.pg_attribute a
                  WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                    AND a.attname = ANY(%s)
                )
              )
            """,
            (AIRTABLE_TARGET_PREFIX, list(LEGACY_LOADER_TABLES), list(LEGACY_LOADER_COLUMNS)),
        )
        found = frozenset(str(r[0]) for r in cur.fetchall())
    conn.commit()
    return found


def airtable_type_to_pg(field_obj: Mapping[str, Any]) -> str:
    """Map an Airtable field schema dict to a Postgres column type."""
    ftype = str(field_obj.get("type") or "")
    if ftype in ("multipleLookupValues", "lookup"):
        return "JSONB"
    if ftype in ("formula", "rollup"):
        eff = _effective_field_type(field_obj)
        if eff == "checkbox":
            return "BOOLEAN"
        if eff in ("number", "currency", "percent", "duration", "rating"):
            return "DOUBLE PRECISION"
        if eff == "date":
            return "DATE"
        if eff in ("dateTime", "createdTime", "lastModifiedTime"):
            return "TIMESTAMPTZ"
        if eff in ("singleLineText", "multilineText", "richText", "email", "url", "phoneNumber", "singleSelect"):
            return "TEXT"
        return "JSONB"
    if ftype == "checkbox":
        return "BOOLEAN"
    if ftype in ("autoNumber", "count"):
        return "BIGINT"
    if ftype in ("number", "currency", "percent", "duration", "rating"):
        return "DOUBLE PRECISION"
    if ftype == "date":
        return "DATE"
    if ftype in ("dateTime", "createdTime", "lastModifiedTime"):
        return "TIMESTAMPTZ"
    if ftype in (
        "multipleSelects",
        "multipleRecordLinks",
        "multipleAttachments",
        "multipleCollaborators",
        "singleCollaborator",
        "createdBy",
        "lastModifiedBy",
        "button",
        "externalSyncSource",
    ):
        return "JSONB"
    return "TEXT"


def _normalize_pg_type_name(pg_type: str) -> str:
    t = pg_type.strip().lower()
    if t.startswith(("numeric(", "decimal(")):
        return "numeric"
    if t.startswith(("character varying(", "varchar(", "character(", "char(")):
        return "text"
    if t.startswith("timestamp(") and t.endswith("with time zone"):
        return "timestamptz"
    if t.startswith("timestamp(") and t.endswith("without time zone"):
        return "timestamp"
    aliases = {
        "double precision": "double precision",
        "float8": "double precision",
        "real": "double precision",
        "float4": "double precision",
        "numeric": "numeric",
        "decimal": "numeric",
        "bigint": "bigint",
        "int8": "bigint",
        "integer": "integer",
        "int": "integer",
        "int4": "integer",
        "smallint": "smallint",
        "int2": "smallint",
        "boolean": "boolean",
        "bool": "boolean",
        "timestamp with time zone": "timestamptz",
        "timestamptz": "timestamptz",
        "timestamp without time zone": "timestamp",
        "timestamp": "timestamp",
        "date": "date",
        "jsonb": "jsonb",
        "json": "jsonb",
        "text": "text",
        "character varying": "text",
        "varchar": "text",
        "character": "text",
        "char": "text",
        "text[]": "text[]",
        "_text": "text[]",
        "character varying[]": "text[]",
        "varchar[]": "text[]",
        "_varchar": "text[]",
    }
    return aliases.get(t, t)


def _is_airtable_error_or_special(value: Any) -> bool:
    return isinstance(value, Mapping) and ("error" in value or "specialValue" in value)


def _coerce_int(value: Any, min_val: int, max_val: int) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if min_val <= value <= max_val else None
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        n = int(value)
        return n if min_val <= n <= max_val else None
    if isinstance(value, Decimal):
        if not value.is_finite():
            return None
        if value < min_val or value > max_val:
            return None
        n = int(value)
        return n if min_val <= n <= max_val else None
    if isinstance(value, str):
        text = value.replace("\x00", "").strip()
        if not text or "_" in text:
            return None
        try:
            n = int(text)
            return n if min_val <= n <= max_val else None
        except ValueError:
            pass
        try:
            d = Decimal(text)
        except InvalidOperation:
            return None
        if not d.is_finite() or d < min_val or d > max_val:
            return None
        n = int(d)
        return n if min_val <= n <= max_val else None
    return None


def _coerce_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float, Decimal)):
        try:
            f = float(value)
        except (OverflowError, ValueError):
            return None
        return f if math.isfinite(f) else None
    if isinstance(value, str):
        text = value.replace("\x00", "").strip()
        if not text or "_" in text:
            return None
        try:
            f = float(text)
        except (OverflowError, ValueError):
            return None
        return f if math.isfinite(f) else None
    return None


def _coerce_numeric(value: Any) -> Decimal | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        d = Decimal(value)
    elif isinstance(value, float):
        if not math.isfinite(value):
            return None
        d = Decimal(str(value))
    elif isinstance(value, Decimal):
        d = value
    elif isinstance(value, str):
        text = value.replace("\x00", "").strip()
        if not text or "_" in text:
            return None
        try:
            d = Decimal(text)
        except InvalidOperation:
            return None
    else:
        return None
    if not d.is_finite():
        return None
    exp = d.as_tuple().exponent
    if d.adjusted() > _PG_NUMERIC_MAX_ADJUSTED or (isinstance(exp, int) and exp < _PG_NUMERIC_MIN_EXPONENT):
        return None
    return d


def _coerce_timestamptz(value: Any) -> str | None:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            offset = value.utcoffset()
            if offset is not None and abs(offset) > _PG_MAX_TZ_OFFSET:
                return None
        return value.isoformat()
    if not isinstance(value, str):
        return None
    text = value.replace("\x00", "").strip()
    if not _ISO_DATETIME_RE.match(text):
        return None
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is not None:
        offset = dt.utcoffset()
        if offset is not None and abs(offset) > _PG_MAX_TZ_OFFSET:
            return None
    return text


def _coerce_date(value: Any) -> str | None:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if not isinstance(value, str):
        return None
    text = value.replace("\x00", "").strip()
    match = _ISO_DATE_PREFIX_RE.match(text)
    if not match:
        return None
    date_part = match.group(1)
    try:
        parsed = date.fromisoformat(date_part)
    except ValueError:
        return None
    if len(text) > 10 and _coerce_timestamptz(text) is None:
        return None
    return parsed.isoformat()


def coerce_pg_value(value: Any, pg_type: str) -> Any:
    """Coerce a cleaned Airtable cell value to fit ``pg_type`` safely.

    Never lets malformed dates/timestamps (e.g. ISO-8601 expanded 6-digit years
    like ``"+020007-05-26"``), numeric overflows / NaN / Infinity / booleans,
    Airtable formula error objects, or embedded NUL bytes (``\\x00``) abort a
    Postgres ``INSERT``. Uncoerceable scalar values fall back to ``None`` while
    ``base_airtable_raw_all_bases.records.fields`` preserves NUL-sanitized raw values.
    """
    if value is None:
        return None
    norm = _normalize_pg_type_name(pg_type)
    if norm == "jsonb":
        return json.dumps(jsonb_safe(value), ensure_ascii=False, allow_nan=False)
    # A formula or rollup typed as a number, date or checkbox can still return a
    # one-element list (Unified YSWS "Hours Spent" does for about 1 project in 7).
    # Store the element, as the old per-base loads did, instead of NULL. Text
    # columns keep the list as JSON text, and longer lists stay unconverted.
    if isinstance(value, (list, tuple)) and len(value) == 1 and norm not in ("text", "text[]"):
        value = value[0]
        if value is None:
            return None
    if _is_airtable_error_or_special(value):
        return None
    if norm == "text":
        safe_val = jsonb_safe(value)
        if safe_val is None:
            return None
        if isinstance(safe_val, (dict, list)):
            return json.dumps(safe_val, ensure_ascii=False, allow_nan=False)
        return jsonb_safe(str(safe_val))
    if norm == "text[]":
        if isinstance(value, (list, tuple)):
            out: list[str | None] = []
            for item in value:
                if item is None or _is_airtable_error_or_special(item):
                    out.append(None)
                    continue
                safe_item = jsonb_safe(item)
                if safe_item is None:
                    out.append(None)
                elif isinstance(safe_item, (dict, list)):
                    out.append(json.dumps(safe_item, ensure_ascii=False, allow_nan=False))
                else:
                    out.append(jsonb_safe(str(safe_item)))
            return out
        coerced_scalar = coerce_pg_value(value, "text")
        return [coerced_scalar] if coerced_scalar is not None else None
    if norm == "boolean":
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)):
            if isinstance(value, float) and not math.isfinite(value):
                return None
            return bool(value)
        if isinstance(value, str):
            low = value.replace("\x00", "").strip().lower()
            if low in ("true", "t", "1", "yes"):
                return True
            if low in ("false", "f", "0", "no"):
                return False
        return None
    if norm == "smallint":
        return _coerce_int(value, _PG_SMALLINT_MIN, _PG_SMALLINT_MAX)
    if norm == "integer":
        return _coerce_int(value, _PG_INT_MIN, _PG_INT_MAX)
    if norm == "bigint":
        return _coerce_int(value, _PG_BIGINT_MIN, _PG_BIGINT_MAX)
    if norm == "double precision":
        return _coerce_float(value)
    if norm == "numeric":
        return _coerce_numeric(value)
    if norm == "date":
        return _coerce_date(value)
    if norm in ("timestamptz", "timestamp"):
        return _coerce_timestamptz(value)
    return jsonb_safe(value)


def compute_fields_hash(fields_by_name: Mapping[str, Any]) -> str:
    """Stable SHA-256 hex digest of a record's cleaned ``fields`` JSONB payload."""
    safe = jsonb_safe(fields_by_name)
    canonical = json.dumps(safe, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_incremental_formula(since: datetime) -> str:
    """Airtable ``filterByFormula`` returning records created or modified after ``since`` (UTC).

    ``LAST_MODIFIED_TIME()`` is BLANK for a record nobody has edited since it was created.
    ``IS_AFTER(BLANK, ...)`` is an ERROR, ``OR`` propagates an ERROR even when another
    argument is TRUE, and Airtable drops every record whose filter is an ERROR. An
    unguarded ``IS_AFTER(LAST_MODIFIED_TIME(), ...)`` therefore hid every new, never-edited
    record from incremental syncs until the daily reconcile. ``IF`` guards the blank case.
    """
    iso = since.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    since_expr = f"DATETIME_PARSE('{iso}')"
    return (
        f"OR(IS_AFTER(CREATED_TIME(), {since_expr}), "
        f"IF(LAST_MODIFIED_TIME(), IS_AFTER(LAST_MODIFIED_TIME(), {since_expr})))"
    )


# ---------------------------------------------------------------------------
# Field filtering & single-pass sanitization
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class TableFilterPlan:
    table_excluded: bool
    excluded_field_ids: frozenset[str]
    attachment_ids: frozenset[str]
    redact_rules_by_field_id: dict[str, list[dict[str, str]]]
    included_fields: list[dict[str, Any]]
    field_names_by_id: dict[str, str]
    field_types_by_id: dict[str, str]


def build_table_filter_plan(
    table_fields: Iterable[Mapping[str, Any]],
    base_credential_ids: frozenset[str],
    approval: AirtableApproval | None = None,
    *,
    base_fields_by_id: Mapping[str, Any] | None = None,
    base_approval_excluded_ids: Iterable[str] | None = None,
) -> TableFilterPlan:
    """Combine deterministic credential filtering, attachment stripping, and optional approvals."""
    fields_list = [dict(f) for f in table_fields if f.get("id")]
    if approval is not None and approval.table_action == "exclude":
        return TableFilterPlan(
            table_excluded=True,
            excluded_field_ids=frozenset(str(f["id"]) for f in fields_list),
            attachment_ids=frozenset(),
            redact_rules_by_field_id={},
            included_fields=[],
            field_names_by_id={},
            field_types_by_id={},
        )

    extra_excluded: set[str] = {str(fid) for fid in (base_approval_excluded_ids or ()) if fid}
    redact_rules: dict[str, list[dict[str, str]]] = {}
    if approval is not None:
        for fid, cfg in (approval.approved_fields or {}).items():
            action = cfg.get("action")
            if action == "exclude":
                extra_excluded.add(str(fid))
            elif action == "redact_regex":
                rules = cfg.get("rules") or cfg.get("redact_regex") or []
                if rules:
                    redact_rules[str(fid)] = [dict(r) for r in rules]

    all_fields_map: dict[str, Any] = dict(base_fields_by_id) if base_fields_by_id is not None else {}
    for f in fields_list:
        all_fields_map[str(f["id"])] = f
    propagated_excluded = propagate_approval_exclusions(
        all_fields_map,
        extra_excluded,
        redact_rules.keys(),
    )

    excluded = base_credential_ids | propagated_excluded
    redact_rules = {fid: rules for fid, rules in redact_rules.items() if fid not in excluded}
    included = [f for f in fields_list if str(f["id"]) not in excluded]
    att_ids = attachment_field_ids(included)
    names_by_id = {str(f["id"]): str(f.get("name") or f["id"]) for f in fields_list}
    types_by_id = {str(f["id"]): str(f.get("type") or "") for f in fields_list}
    return TableFilterPlan(
        table_excluded=False,
        excluded_field_ids=excluded,
        attachment_ids=att_ids,
        redact_rules_by_field_id=redact_rules,
        included_fields=included,
        field_names_by_id=names_by_id,
        field_types_by_id=types_by_id,
    )


def sanitize_record_once(
    record: Mapping[str, Any],
    plan: TableFilterPlan,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Sanitize one Airtable record ONCE into ``(clean_by_field_id, clean_by_field_name)``.

    1. Drops excluded fields (deterministic credential filter + optional approval exclusions).
    2. Strips expiring signed URLs from ``multipleAttachments`` fields ONLY.
    3. Applies optional approval ``redact_regex`` rules.
    4. Applies ``clean_field_value`` (drops NULs/surrogates, turns Airtable error/specialValue dicts into None).
    """
    raw_fields = record.get("fields") or {}
    if not plan.included_fields:
        return {}, {}
    # Step 1: keep only fields explicitly in the table's included schema plan (fail-closed on unknown field IDs)
    kept_raw: dict[str, Any] = {}
    for key, val in raw_fields.items():
        fid = str(key)
        if fid in plan.excluded_field_ids:
            continue
        if fid not in plan.field_names_by_id:
            continue
        kept_raw[fid] = val

    # Step 2: attachment-only signed URL stripping
    att_clean = sanitize_attachments(kept_raw, plan.attachment_ids)

    # Step 3 & 4: optional redact_regex + JSONB value cleaning
    clean_by_id: dict[str, Any] = {}
    clean_by_name: dict[str, Any] = {}
    for fid, val in att_clean.items():
        rules = plan.redact_rules_by_field_id.get(fid)
        if rules:
            val = apply_redact_rules(val, rules)
        cleaned = clean_field_value(val)
        clean_by_id[fid] = cleaned
        fname = jsonb_safe(plan.field_names_by_id.get(fid, fid))
        clean_by_name[fname] = cleaned

    return clean_by_id, clean_by_name


# ---------------------------------------------------------------------------
# Typed schema DDL, evolution & renameField
# ---------------------------------------------------------------------------


def _load_existing_columns(cur: Any, schema_name: str, table_name: str) -> dict[str, tuple[str, str | None, str | None]]:
    """Return ``{col_name: (normalized_pg_type, field_id_from_comment, field_name_from_comment)}``."""
    cur.execute(
        """
        SELECT c.column_name,
               CASE WHEN c.data_type = 'ARRAY' THEN c.udt_name ELSE c.data_type END AS resolved_type,
               pg_catalog.col_description(cls.oid, c.ordinal_position::int) AS col_comment
        FROM information_schema.columns c
        JOIN pg_catalog.pg_namespace n ON n.nspname = c.table_schema
        JOIN pg_catalog.pg_class cls ON cls.relnamespace = n.oid AND cls.relname = c.table_name
        WHERE c.table_schema = %s AND c.table_name = %s
        """,
        (schema_name, table_name),
    )
    out: dict[str, tuple[str, str | None, str | None]] = {}
    for col_name, data_type, comment in cur.fetchall():
        fid = None
        fname = None
        if comment:
            m = _FIELD_ID_COMMENT_RE.search(comment)
            if m:
                fid = m.group(1)
            if "; name=" in comment:
                fname = comment.split("; name=", 1)[1]
        out[str(col_name)] = (_normalize_pg_type_name(str(data_type)), fid, fname)
    return out


def _strip_excluded_fields_from_raw(
    cur: Any,
    base_id: str,
    table_id: str,
    excluded_names: Iterable[str],
) -> int:
    """Strip excluded field keys from existing ``base_airtable_raw_all_bases.records`` rows."""
    names = sorted({jsonb_safe(str(n)) for n in excluded_names if n})
    if not names:
        return 0
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
    if not cur.fetchone()[0]:
        return 0
    cur.execute(
        f"""
        UPDATE {RAW_ALL_BASES_RECORDS_TABLE}
        SET fields = fields - %s::text[],
            fields_hash = NULL
        WHERE base_id = %s
          AND table_id = %s
          AND fields ?| %s::text[]
        """,
        (names, base_id, table_id, names),
    )
    return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0


def handle_field_rename(
    conn_or_cur: Any,
    base_id: str,
    table_id: str,
    field_id: str,
    old_name: str,
    new_name: str,
    *,
    target_schema: str | None = None,
    target_table: str | None = None,
    old_column: str | None = None,
    new_column: str | None = None,
    dual_write_raw_all_bases: bool = True,
) -> dict[str, Any]:
    """Propagate an Airtable ``renameField`` without extra Airtable API calls.

    Renames the typed Postgres column (when ``target_schema``/``target_table`` exist)
    and rewrites the JSONB key in ``base_airtable_raw_all_bases.records`` in a single
    SQL ``UPDATE`` (setting ``fields_hash = NULL``).
    """
    is_conn = hasattr(conn_or_cur, "cursor")
    cur = conn_or_cur.cursor() if is_conn else conn_or_cur
    renamed_column = False
    raw_rows_updated = 0
    try:
        if target_schema and target_table:
            existing = _load_existing_columns(cur, target_schema, target_table)
            src_col = old_column
            if not src_col:
                for col_name, (_dtype, comment_fid, _comment_name) in existing.items():
                    if comment_fid == field_id:
                        src_col = col_name
                        break
            if not src_col:
                candidate_old = _truncate_ident_bytes(
                    slugify_identifier(old_name, fallback=field_id.lower(), digit_prefix="c_")
                )
                if candidate_old in existing:
                    src_col = candidate_old
            dst_col = new_column or _truncate_ident_bytes(
                slugify_identifier(new_name, fallback=field_id.lower(), digit_prefix="c_")
            )
            if dst_col in SYSTEM_COLUMNS:
                dst_col = _append_suffix_bytes(dst_col, f"_{_short_id(field_id)}")
            if src_col and src_col in existing and src_col != dst_col and dst_col not in existing:
                cur.execute(
                    sql.SQL("ALTER TABLE {}.{} RENAME COLUMN {} TO {}").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(target_table),
                        sql.Identifier(src_col),
                        sql.Identifier(dst_col),
                    )
                )
                cur.execute(
                    sql.SQL("COMMENT ON COLUMN {}.{}.{} IS %s").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(target_table),
                        sql.Identifier(dst_col),
                    ),
                    (jsonb_safe(f"airtable_field_id={field_id}; name={new_name}"),),
                )
                renamed_column = True
            elif src_col and src_col in existing and src_col == dst_col and old_name != new_name:
                cur.execute(
                    sql.SQL("COMMENT ON COLUMN {}.{}.{} IS %s").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(target_table),
                        sql.Identifier(src_col),
                    ),
                    (jsonb_safe(f"airtable_field_id={field_id}; name={new_name}"),),
                )

        if dual_write_raw_all_bases and old_name and new_name and old_name != new_name:
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
            if cur.fetchone()[0]:
                safe_old = jsonb_safe(old_name)
                safe_new = jsonb_safe(new_name)
                cur.execute(
                    f"""
                    UPDATE {RAW_ALL_BASES_RECORDS_TABLE}
                    SET fields = (fields - %s) || jsonb_build_object(%s, fields -> %s),
                        fields_hash = NULL
                    WHERE base_id = %s AND table_id = %s AND fields ? %s
                    """,
                    (safe_old, safe_new, safe_old, base_id, table_id, safe_old),
                )
                raw_rows_updated = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0

        # Do NOT mutate ops.airtable_catalog_fields here: the catalog sync owns
        # ops.airtable_catalog_* and needs to observe the rename to record a
        # field_renamed event and roll over the SCD2 history interval.

        if is_conn:
            conn_or_cur.commit()
    finally:
        if is_conn:
            cur.close()

    return {
        "renamed_column": renamed_column,
        "raw_rows_updated": raw_rows_updated,
    }


def _ensure_typed_table(
    cur: Any,
    *,
    base_id: str,
    base_name: str,
    table_id: str,
    table_name: str,
    target_schema: str,
    target_table: str,
    included_fields: list[dict[str, Any]],
    dual_write_raw_all_bases: bool,
    excluded_field_ids: frozenset[str] = frozenset(),
    prev_field_names: Mapping[str, str] | None = None,
) -> tuple[dict[str, tuple[str, str]], set[str]]:
    """Ensure typed schema, table, columns, comments, renames, excluded-column drops, and safe type widening.

    Avoids ``CREATE SCHEMA`` / ``COMMENT ON SCHEMA`` / ``COMMENT ON TABLE`` when already
    present with matching comments so concurrent syncs on different tables in the same base
    never contend on schema-level locks.

    Returns ``(col_plan, dropped_old_field_names)`` where ``col_plan`` is
    ``{field_id: (pg_col_name, effective_pg_type)}``.
    """
    desired_schema_comment = jsonb_safe(f"Airtable base {base_name} ({base_id}), synced by airtable_sync.")
    cur.execute(
        "SELECT pg_catalog.obj_description(oid, 'pg_namespace') "
        "FROM pg_catalog.pg_namespace WHERE nspname = %s",
        (target_schema,),
    )
    schema_row = cur.fetchone()
    if schema_row is None:
        cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(target_schema)))
        cur.execute(
            sql.SQL("COMMENT ON SCHEMA {} IS %s").format(sql.Identifier(target_schema)),
            (desired_schema_comment,),
        )
    elif schema_row[0] != desired_schema_comment:
        cur.execute(
            sql.SQL("COMMENT ON SCHEMA {} IS %s").format(sql.Identifier(target_schema)),
            (desired_schema_comment,),
        )

    desired_table_comment = jsonb_safe(f"Airtable table {table_name} ({table_id}) in base {base_name} ({base_id}).")
    cur.execute(
        """
        SELECT pg_catalog.obj_description(c.oid, 'pg_class')
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'p')
        """,
        (target_schema, target_table),
    )
    table_row = cur.fetchone()
    if table_row is None:
        cur.execute(
            sql.SQL(
                """
                CREATE TABLE IF NOT EXISTS {}.{} (
                    record_id TEXT PRIMARY KEY,
                    _created_time TIMESTAMPTZ,
                    _synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            ).format(sql.Identifier(target_schema), sql.Identifier(target_table))
        )
        cur.execute(
            sql.SQL("COMMENT ON TABLE {}.{} IS %s").format(
                sql.Identifier(target_schema), sql.Identifier(target_table)
            ),
            (desired_table_comment,),
        )
    elif table_row[0] != desired_table_comment:
        cur.execute(
            sql.SQL("COMMENT ON TABLE {}.{} IS %s").format(
                sql.Identifier(target_schema), sql.Identifier(target_table)
            ),
            (desired_table_comment,),
        )

    existing = _load_existing_columns(cur, target_schema, target_table)

    # Drop any existing columns that belong to newly excluded fields (e.g. renamed to "API Key" or excluded by approval)
    dropped_old_names: set[str] = set()
    if excluded_field_ids:
        for col_name in list(existing.keys()):
            if col_name in SYSTEM_COLUMNS:
                continue
            _dtype, comment_fid, comment_name = existing[col_name]
            if comment_fid and comment_fid in excluded_field_ids:
                cur.execute(
                    sql.SQL("ALTER TABLE {}.{} DROP COLUMN IF EXISTS {}").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(target_table),
                        sql.Identifier(col_name),
                    )
                )
                if comment_name:
                    dropped_old_names.add(comment_name)
                existing.pop(col_name, None)

    existing_by_fid = {fid: col for col, (_dtype, fid, _cname) in existing.items() if fid}
    prev_names = dict(prev_field_names or {})

    # Preserve existing column names for unchanged fields so adding a colliding field never renames existing columns.
    unchanged_persisted: dict[str, str] = {}
    for f in included_fields:
        fid = str(f["id"])
        fname = str(f.get("name") or fid)
        prev_col = existing_by_fid.get(fid)
        if prev_col and prev_col in existing:
            comment_old_name = existing[prev_col][2]
            if not comment_old_name or comment_old_name == fname:
                unchanged_persisted[fid] = prev_col
    desired_cols = resolve_column_names(included_fields, persisted=unchanged_persisted)

    # Pass 1: process field renames before adding/claiming any new columns so a simultaneous
    # rename (Foo -> Bar) + new field (Foo) cannot clobber each other.
    for f in included_fields:
        fid = str(f["id"])
        fname = str(f.get("name") or fid)
        desired_col = desired_cols[fid]
        prev_col = existing_by_fid.get(fid)
        comment_old_name = existing[prev_col][2] if prev_col and prev_col in existing else None
        old_name = comment_old_name or prev_names.get(fid) or ""
        name_changed = bool(old_name and old_name != fname)

        if prev_col and (prev_col != desired_col or name_changed):
            if prev_col != desired_col and desired_col in existing:
                # Collision with an existing column: keep prev_col to stay safe
                desired_col = prev_col
                desired_cols[fid] = prev_col
            handle_field_rename(
                cur,
                base_id,
                table_id,
                fid,
                old_name=old_name,
                new_name=fname,
                target_schema=target_schema,
                target_table=target_table,
                old_column=prev_col,
                new_column=desired_col,
                dual_write_raw_all_bases=dual_write_raw_all_bases,
            )
            if prev_col != desired_col:
                prev_dtype, prev_fid, _ = existing.pop(prev_col)
                existing[desired_col] = (prev_dtype, prev_fid, fname)
                existing_by_fid[fid] = desired_col
            else:
                prev_dtype, prev_fid, _ = existing[prev_col]
                existing[prev_col] = (prev_dtype, prev_fid, fname)
        elif not prev_col and name_changed and dual_write_raw_all_bases:
            handle_field_rename(
                cur,
                base_id,
                table_id,
                fid,
                old_name=old_name,
                new_name=fname,
                target_schema=None,
                target_table=None,
                dual_write_raw_all_bases=True,
            )

    # Pass 2: add new columns and widen types as needed
    col_plan: dict[str, tuple[str, str]] = {}
    for f in included_fields:
        fid = str(f["id"])
        fname = str(f.get("name") or fid)
        desired_col = desired_cols[fid]
        desired_pg_type = airtable_type_to_pg(f)
        desired_norm = _normalize_pg_type_name(desired_pg_type)

        if desired_col not in existing:
            cur.execute(
                sql.SQL("ALTER TABLE {}.{} ADD COLUMN IF NOT EXISTS {} " + desired_pg_type).format(
                    sql.Identifier(target_schema),
                    sql.Identifier(target_table),
                    sql.Identifier(desired_col),
                )
            )
            cur.execute(
                sql.SQL("COMMENT ON COLUMN {}.{}.{} IS %s").format(
                    sql.Identifier(target_schema),
                    sql.Identifier(target_table),
                    sql.Identifier(desired_col),
                ),
                (jsonb_safe(f"airtable_field_id={fid}; name={fname}"),),
            )
            existing[desired_col] = (desired_norm, fid, fname)
            col_plan[fid] = (desired_col, desired_norm)
        else:
            existing_type, existing_fid, existing_cname = existing[desired_col]
            effective_type = existing_type
            if existing_type != desired_norm and existing_type != "text":
                # Safe widening to TEXT when Airtable field type changes
                cur.execute(
                    sql.SQL("ALTER TABLE {}.{} ALTER COLUMN {} TYPE TEXT USING {}::text").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(target_table),
                        sql.Identifier(desired_col),
                        sql.Identifier(desired_col),
                    )
                )
                effective_type = "text"
                existing[desired_col] = ("text", fid, fname)
            if existing_fid != fid or existing_cname != fname:
                cur.execute(
                    sql.SQL("COMMENT ON COLUMN {}.{}.{} IS %s").format(
                        sql.Identifier(target_schema),
                        sql.Identifier(target_table),
                        sql.Identifier(desired_col),
                    ),
                    (jsonb_safe(f"airtable_field_id={fid}; name={fname}"),),
                )
            col_plan[fid] = (desired_col, effective_type)

    return col_plan, dropped_old_names


# ---------------------------------------------------------------------------
# Batch dual-write helpers
# ---------------------------------------------------------------------------


def _upsert_typed_batch(
    cur: Any,
    target_schema: str,
    target_table: str,
    col_plan: Mapping[str, tuple[str, str]],
    rows: list[tuple[str, Any, dict[str, Any]]],
    synced_at: datetime,
) -> int:
    """Upsert sanitized rows into ``target_schema.target_table`` with ``IS DISTINCT FROM`` guard."""
    if not rows:
        return 0
    ordered_fids = sorted(col_plan.keys())
    data_cols = [col_plan[fid][0] for fid in ordered_fids]
    all_cols = ["record_id", "_created_time", "_synced_at", *data_cols]

    values: list[tuple[Any, ...]] = []
    template_parts = ["%s", "%s::timestamptz", "%s::timestamptz"]
    for fid in ordered_fids:
        pg_type = col_plan[fid][1]
        if pg_type == "jsonb":
            template_parts.append("%s::jsonb")
        elif pg_type == "timestamptz":
            template_parts.append("%s::timestamptz")
        elif pg_type == "timestamp":
            template_parts.append("%s::timestamp")
        elif pg_type == "date":
            template_parts.append("%s::date")
        elif pg_type == "text[]":
            template_parts.append("%s::text[]")
        elif pg_type == "numeric":
            template_parts.append("%s::numeric")
        else:
            template_parts.append("%s")

    for rec_id, created_time, clean_by_id in rows:
        row_vals: list[Any] = [
            jsonb_safe(str(rec_id)),
            coerce_pg_value(created_time, "timestamptz"),
            synced_at,
        ]
        for fid in ordered_fids:
            pg_type = col_plan[fid][1]
            row_vals.append(coerce_pg_value(clean_by_id.get(fid), pg_type))
        values.append(tuple(row_vals))

    table_ident = sql.SQL("{}.{}").format(sql.Identifier(target_schema), sql.Identifier(target_table))
    col_idents = sql.SQL(", ").join(sql.Identifier(c) for c in all_cols)

    if data_cols:
        update_cols = ["_created_time", *data_cols, "_synced_at"]
        set_clause = sql.SQL(", ").join(
            sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c))
            for c in update_cols
        )
        distinct_clause = sql.SQL(" OR ").join(
            sql.SQL("{}.{} IS DISTINCT FROM EXCLUDED.{}").format(
                table_ident, sql.Identifier(c), sql.Identifier(c)
            )
            for c in ("_created_time", *data_cols)
        )
        query = sql.SQL(
            "INSERT INTO {table} ({cols}) VALUES %s "
            "ON CONFLICT (record_id) DO UPDATE SET {sets} WHERE {distinct}"
        ).format(table=table_ident, cols=col_idents, sets=set_clause, distinct=distinct_clause)
    else:
        query = sql.SQL(
            "INSERT INTO {table} ({cols}) VALUES %s ON CONFLICT (record_id) DO NOTHING"
        ).format(table=table_ident, cols=col_idents)

    execute_values(cur, query.as_string(cur), values, template=f"({', '.join(template_parts)})", page_size=500)
    return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0


def _build_raw_base_schema_json(tables_schema: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Build the exact backwards-compatible ``base_airtable_raw_all_bases.bases.schema`` JSON list.

    The shape the retired 6-hourly raw all-bases sync wrote, kept for readers.
    """
    tables: list[dict[str, Any]] = []
    for table in tables_schema:
        if not table.get("id"):
            continue
        fields_out = [
            {
                "id": f["id"],
                "name": f.get("name"),
                "type": f.get("type"),
            }
            for f in (table.get("fields") or [])
            if f.get("id")
        ]
        tables.append(
            {
                "table_id": table["id"],
                "table_name": table.get("name"),
                "fields": fields_out,
            }
        )
    return jsonb_safe(tables)


def _upsert_raw_base(cur: Any, base_id: str, base_name: str, tables_schema: list[dict[str, Any]], synced_at: datetime) -> None:
    schema_payload = _build_raw_base_schema_json(tables_schema)
    cur.execute(
        f"""
        INSERT INTO {RAW_ALL_BASES_BASES_TABLE} (base_id, base_name, schema, _synced_at)
        VALUES (%s, %s, %s::jsonb, %s::timestamptz)
        ON CONFLICT (base_id) DO UPDATE SET
            base_name = EXCLUDED.base_name,
            schema = EXCLUDED.schema,
            _synced_at = EXCLUDED._synced_at
        """,
        (base_id, jsonb_safe(base_name), json.dumps(schema_payload, ensure_ascii=False, allow_nan=False), synced_at),
    )


def _upsert_raw_records_batch(
    cur: Any,
    base_id: str,
    table_id: str,
    rows: list[tuple[str, dict[str, Any]]],
    synced_at: datetime,
) -> int:
    """Upsert sanitized records into ``base_airtable_raw_all_bases.records`` skipping unchanged rows."""
    if not rows:
        return 0
    values: list[tuple[Any, ...]] = []
    safe_base_id = jsonb_safe(base_id)
    safe_table_id = jsonb_safe(table_id)
    for rec_id, clean_by_name in rows:
        safe_fields = jsonb_safe(clean_by_name)
        values.append(
            (
                safe_base_id,
                safe_table_id,
                jsonb_safe(rec_id),
                json.dumps(safe_fields, ensure_ascii=False, allow_nan=False),
                compute_fields_hash(safe_fields),
                synced_at,
            )
        )
    execute_values(
        cur,
        f"""
        INSERT INTO {RAW_ALL_BASES_RECORDS_TABLE}
            (base_id, table_id, record_id, fields, fields_hash, _synced_at)
        VALUES %s
        ON CONFLICT (base_id, table_id, record_id) DO UPDATE SET
            fields = EXCLUDED.fields,
            fields_hash = EXCLUDED.fields_hash,
            _synced_at = EXCLUDED._synced_at
        WHERE {RAW_ALL_BASES_RECORDS_TABLE}.fields_hash IS DISTINCT FROM EXCLUDED.fields_hash
           OR {RAW_ALL_BASES_RECORDS_TABLE}.fields IS DISTINCT FROM EXCLUDED.fields
        """,
        values,
        template="(%s, %s, %s, %s::jsonb, %s, %s::timestamptz)",
        page_size=500,
    )
    return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0


def _upsert_record_presence_batch(
    cur: Any,
    base_id: str,
    table_id: str,
    record_ids: Iterable[str],
    seen_at: datetime,
) -> None:
    ids = [(base_id, table_id, rid, seen_at, seen_at) for rid in record_ids]
    if not ids:
        return
    execute_values(
        cur,
        f"""
        INSERT INTO {RECORD_PRESENCE_TABLE}
            (base_id, table_id, record_id, first_seen_at, last_seen_sweep_at, missed_sweep_count, missing_since)
        VALUES %s
        ON CONFLICT (base_id, table_id, record_id) DO UPDATE SET
            last_seen_sweep_at = EXCLUDED.last_seen_sweep_at,
            missed_sweep_count = 0,
            missing_since = NULL
        """,
        ids,
        template="(%s, %s, %s, %s::timestamptz, %s::timestamptz, 0, NULL)",
        page_size=1000,
    )


# ---------------------------------------------------------------------------
# Per-table sync & reconciliation
# ---------------------------------------------------------------------------


def _load_table_state(cur: Any, base_id: str, table_id: str) -> dict[str, Any] | None:
    cur.execute(
        f"""
        SELECT last_cursor_ts, last_synced_at, last_reconciled_at, tier,
               consecutive_errors, row_count, target_schema, target_table
        FROM {SYNC_STATE_TABLE}
        WHERE base_id = %s AND table_id = %s
        """,
        (base_id, table_id),
    )
    row = cur.fetchone()
    if not row:
        return None
    return {
        "last_cursor_ts": row[0],
        "last_synced_at": row[1],
        "last_reconciled_at": row[2],
        "tier": row[3],
        "consecutive_errors": int(row[4] or 0),
        "row_count": int(row[5] or 0),
        "target_schema": row[6],
        "target_table": row[7],
    }


def _record_table_error(
    conn: Any,
    *,
    base_id: str,
    table_id: str,
    base_name: str | None = None,
    table_name: str | None = None,
    target_schema: str | None,
    target_table: str | None,
    tier: str,
    error_message: str,
) -> None:
    """Increment ``consecutive_errors`` without ever advancing ``last_cursor_ts``."""
    safe_err = jsonb_safe(error_message)[:1000]
    safe_base_name = jsonb_safe(base_name) if base_name is not None else None
    safe_table_name = jsonb_safe(table_name) if table_name is not None else None
    with conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO {SYNC_STATE_TABLE}
                (base_id, table_id, tier, consecutive_errors, last_error, target_schema, target_table, updated_at)
            VALUES (%s, %s, %s, 1, %s, %s, %s, NOW())
            ON CONFLICT (base_id, table_id) DO UPDATE SET
                consecutive_errors = {SYNC_STATE_TABLE}.consecutive_errors + 1,
                last_error = EXCLUDED.last_error,
                target_schema = COALESCE(EXCLUDED.target_schema, {SYNC_STATE_TABLE}.target_schema),
                target_table = COALESCE(EXCLUDED.target_table, {SYNC_STATE_TABLE}.target_table),
                updated_at = NOW()
            """,
            (base_id, table_id, tier, safe_err, target_schema, target_table),
        )
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
        if cur.fetchone()[0]:
            cur.execute(
                f"""
                INSERT INTO {TABLE_STATUS_TABLE}
                    (base_id, table_id, base_name, table_name, sync_status, status_reason, updated_at)
                VALUES (%s, %s, %s, %s, %s, %s, NOW())
                ON CONFLICT (base_id, table_id) DO UPDATE SET
                    base_name = COALESCE(EXCLUDED.base_name, {TABLE_STATUS_TABLE}.base_name),
                    table_name = COALESCE(EXCLUDED.table_name, {TABLE_STATUS_TABLE}.table_name),
                    sync_status = CASE
                        WHEN {TABLE_STATUS_TABLE}.sync_status = %s THEN {TABLE_STATUS_TABLE}.sync_status
                        ELSE EXCLUDED.sync_status
                    END,
                    status_reason = CASE
                        WHEN {TABLE_STATUS_TABLE}.sync_status = %s THEN {TABLE_STATUS_TABLE}.status_reason
                        ELSE EXCLUDED.status_reason
                    END,
                    updated_at = NOW()
                """,
                (
                    base_id,
                    table_id,
                    safe_base_name,
                    safe_table_name,
                    STATUS_ERROR,
                    safe_err,
                    STATUS_DRIFT_PAUSED,
                    STATUS_DRIFT_PAUSED,
                ),
            )
    conn.commit()


def _upsert_drift_paused_table_status(
    cur: Any,
    *,
    base_id: str,
    table_id: str,
    base_name: str | None,
    table_name: str | None,
    table_meta: Mapping[str, Any],
    decision: TableDecision,
    approval: AirtableApproval,
) -> None:
    """Record or preserve ``drift_paused`` without resetting ``drift_detected_at``."""
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
    if not cur.fetchone()[0]:
        return
    live_fp = compute_table_schema_fingerprint(
        [f for f in (table_meta.get("fields") or []) if f.get("id")]
    )
    drift_diff_json = json.dumps(decision.drift_diff, sort_keys=True) if decision.drift_diff else None
    cur.execute(
        f"""
        INSERT INTO {TABLE_STATUS_TABLE} (
            base_id, table_id, base_name, table_name, sync_status, status_reason,
            live_schema_fingerprint, approved_schema_fingerprint,
            pending_new_fields_count, pending_new_fields,
            drift_detected_at, drift_diff_json,
            excluded_fields, redacted_fields,
            approval_id, approval_version, ops_run_ref, updated_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s,
            %s, %s,
            NOW(), %s::jsonb,
            %s, %s,
            %s::uuid, %s, %s, NOW()
        )
        ON CONFLICT (base_id, table_id) DO UPDATE SET
            base_name = COALESCE(EXCLUDED.base_name, {TABLE_STATUS_TABLE}.base_name),
            table_name = COALESCE(EXCLUDED.table_name, {TABLE_STATUS_TABLE}.table_name),
            sync_status = EXCLUDED.sync_status,
            status_reason = EXCLUDED.status_reason,
            live_schema_fingerprint = EXCLUDED.live_schema_fingerprint,
            approved_schema_fingerprint = EXCLUDED.approved_schema_fingerprint,
            pending_new_fields_count = EXCLUDED.pending_new_fields_count,
            pending_new_fields = EXCLUDED.pending_new_fields,
            drift_detected_at = CASE
                WHEN {TABLE_STATUS_TABLE}.sync_status = %s AND {TABLE_STATUS_TABLE}.drift_detected_at IS NOT NULL
                THEN {TABLE_STATUS_TABLE}.drift_detected_at
                ELSE NOW()
            END,
            drift_diff_json = EXCLUDED.drift_diff_json,
            excluded_fields = EXCLUDED.excluded_fields,
            redacted_fields = EXCLUDED.redacted_fields,
            approval_id = EXCLUDED.approval_id,
            approval_version = EXCLUDED.approval_version,
            ops_run_ref = EXCLUDED.ops_run_ref,
            updated_at = NOW()
        """,
        (
            base_id,
            table_id,
            base_name,
            table_name,
            STATUS_DRIFT_PAUSED,
            decision.status_reason,
            live_fp,
            approval.table_schema_fingerprint,
            len(decision.pending_new_field_ids),
            decision.pending_new_field_ids,
            drift_diff_json,
            decision.excluded_fields,
            decision.redacted_fields,
            approval.approval_id,
            approval.version,
            approval.ops_run_ref,
            STATUS_DRIFT_PAUSED,
        ),
    )


def _upsert_engine_table_status(
    cur: Any,
    *,
    base_id: str,
    table_id: str,
    base_name: str | None,
    table_name: str | None,
    table_meta: Mapping[str, Any],
    plan: TableFilterPlan,
    approval: AirtableApproval | None,
    last_synced_at: str,
    last_reconciled_at: str | None,
) -> None:
    """Keep ``ops.airtable_sync_table_status`` consistent with the engine's deterministic filter."""
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
    if not cur.fetchone()[0]:
        return
    table_field_ids = set(plan.field_names_by_id)
    excluded_names = sorted(
        {
            plan.field_names_by_id[fid]
            for fid in plan.excluded_field_ids
            if fid in table_field_ids
        }
    )
    redacted_names = sorted(
        {
            plan.field_names_by_id[fid]
            for fid in plan.redact_rules_by_field_id
            if fid in table_field_ids and fid not in plan.excluded_field_ids
        }
    )
    has_include_approval = approval is not None and approval.table_action == "include"
    status_reason = (
        STATUS_REASON_APPROVAL_AND_DETERMINISTIC
        if has_include_approval
        else STATUS_REASON_DETERMINISTIC
    )
    live_fp = compute_table_schema_fingerprint(
        [f for f in (table_meta.get("fields") or []) if f.get("id")]
    )
    cur.execute(
        f"""
        INSERT INTO {TABLE_STATUS_TABLE} (
            base_id, table_id, base_name, table_name, sync_status, status_reason,
            live_schema_fingerprint, approved_schema_fingerprint,
            excluded_fields, redacted_fields,
            approval_id, approval_version, ops_run_ref,
            last_synced_at, last_reconciled_at, updated_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s,
            %s, %s,
            %s::uuid, %s, %s,
            %s::timestamptz, %s::timestamptz, NOW()
        )
        ON CONFLICT (base_id, table_id) DO UPDATE SET
            base_name = COALESCE(EXCLUDED.base_name, {TABLE_STATUS_TABLE}.base_name),
            table_name = COALESCE(EXCLUDED.table_name, {TABLE_STATUS_TABLE}.table_name),
            sync_status = CASE
                WHEN {TABLE_STATUS_TABLE}.sync_status = %s
                     AND EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                THEN {TABLE_STATUS_TABLE}.sync_status
                ELSE EXCLUDED.sync_status
            END,
            status_reason = CASE
                WHEN {TABLE_STATUS_TABLE}.sync_status = %s
                     AND EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                THEN {TABLE_STATUS_TABLE}.status_reason
                WHEN {TABLE_STATUS_TABLE}.sync_status = %s
                     AND {TABLE_STATUS_TABLE}.pending_new_fields_count > 0
                     AND EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                     AND {TABLE_STATUS_TABLE}.status_reason IS NOT NULL
                THEN {TABLE_STATUS_TABLE}.status_reason
                ELSE EXCLUDED.status_reason
            END,
            live_schema_fingerprint = COALESCE(EXCLUDED.live_schema_fingerprint, {TABLE_STATUS_TABLE}.live_schema_fingerprint),
            approved_schema_fingerprint = EXCLUDED.approved_schema_fingerprint,
            pending_new_fields_count = CASE
                WHEN EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                THEN {TABLE_STATUS_TABLE}.pending_new_fields_count
                ELSE 0
            END,
            pending_new_fields = CASE
                WHEN EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                THEN {TABLE_STATUS_TABLE}.pending_new_fields
                ELSE '{{}}'::text[]
            END,
            drift_detected_at = CASE
                WHEN {TABLE_STATUS_TABLE}.sync_status = %s
                     AND EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                THEN {TABLE_STATUS_TABLE}.drift_detected_at
                ELSE NULL
            END,
            drift_diff_json = CASE
                WHEN {TABLE_STATUS_TABLE}.sync_status = %s
                     AND EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                THEN {TABLE_STATUS_TABLE}.drift_diff_json
                WHEN EXCLUDED.approval_id IS NOT NULL
                     AND {TABLE_STATUS_TABLE}.approval_id = EXCLUDED.approval_id
                THEN {TABLE_STATUS_TABLE}.drift_diff_json
                ELSE NULL
            END,
            excluded_fields = EXCLUDED.excluded_fields,
            redacted_fields = EXCLUDED.redacted_fields,
            approval_id = EXCLUDED.approval_id,
            approval_version = EXCLUDED.approval_version,
            ops_run_ref = EXCLUDED.ops_run_ref,
            last_synced_at = EXCLUDED.last_synced_at,
            last_reconciled_at = COALESCE(EXCLUDED.last_reconciled_at, {TABLE_STATUS_TABLE}.last_reconciled_at),
            updated_at = NOW()
        """,
        (
            base_id,
            table_id,
            jsonb_safe(base_name) if base_name is not None else None,
            jsonb_safe(table_name) if table_name is not None else None,
            STATUS_SYNCING,
            status_reason,
            live_fp,
            approval.table_schema_fingerprint if has_include_approval else None,
            [jsonb_safe(n) for n in excluded_names],
            [jsonb_safe(n) for n in redacted_names],
            approval.approval_id if has_include_approval else None,
            approval.version if has_include_approval else None,
            approval.ops_run_ref if has_include_approval else None,
            last_synced_at,
            last_reconciled_at,
            STATUS_DRIFT_PAUSED,
            STATUS_DRIFT_PAUSED,
            STATUS_SYNCING,
            STATUS_DRIFT_PAUSED,
            STATUS_DRIFT_PAUSED,
        ),
    )


def _load_persisted_base_schemas(conn: Any) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SYNC_STATE_TABLE,))
        if not cur.fetchone()[0]:
            return {}
        cur.execute(
            f"""
            SELECT DISTINCT ON (base_id) base_id, target_schema
            FROM {SYNC_STATE_TABLE}
            WHERE target_schema IS NOT NULL AND target_schema <> ''
            ORDER BY base_id, first_seen_at ASC, updated_at DESC
            """
        )
        return {str(bid): str(schema) for bid, schema in cur.fetchall()}


def _load_persisted_table_names(conn: Any, base_id: str) -> dict[str, str]:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SYNC_STATE_TABLE,))
        if not cur.fetchone()[0]:
            return {}
        cur.execute(
            f"""
            SELECT table_id, target_table
            FROM {SYNC_STATE_TABLE}
            WHERE base_id = %s
              AND target_table IS NOT NULL
              AND target_table <> ''
            """,
            (base_id,),
        )
        return {str(tid): str(tname) for tid, tname in cur.fetchall()}


def _load_previous_base_field_names(conn: Any, base_id: str) -> dict[str, dict[str, str]]:
    """Return ``{table_id: {field_id: previous_field_name}}`` from raw schema snapshot and catalog."""
    out: dict[str, dict[str, str]] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_BASES_TABLE,))
        if cur.fetchone()[0]:
            cur.execute(
                f"SELECT schema FROM {RAW_ALL_BASES_BASES_TABLE} WHERE base_id = %s",
                (base_id,),
            )
            row = cur.fetchone()
            if row and row[0]:
                schema_obj = row[0]
                tables_list = (
                    schema_obj
                    if isinstance(schema_obj, list)
                    else (schema_obj.get("tables") if isinstance(schema_obj, Mapping) else [])
                )
                for tbl in tables_list or []:
                    if not isinstance(tbl, Mapping):
                        continue
                    tid = tbl.get("table_id") or tbl.get("id")
                    if not tid:
                        continue
                    tmap = out.setdefault(str(tid), {})
                    for f in tbl.get("fields") or []:
                        if isinstance(f, Mapping) and f.get("id") and f.get("name"):
                            tmap[str(f["id"])] = str(f["name"])

        cur.execute("SELECT to_regclass('ops.airtable_catalog_fields') IS NOT NULL")
        if cur.fetchone()[0]:
            cur.execute(
                """
                SELECT table_id, field_id, field_name
                FROM ops.airtable_catalog_fields
                WHERE base_id = %s
                """,
                (base_id,),
            )
            for tid, fid, fname in cur.fetchall():
                if tid and fid and fname:
                    out.setdefault(str(tid), {}).setdefault(str(fid), str(fname))
    return out


def _cleanup_excluded_table(
    cur: Any,
    *,
    base_id: str,
    table_id: str,
    base_name: str | None = None,
    table_name: str | None = None,
    approval: AirtableApproval | None = None,
    target_schema: str,
    target_table: str,
    write_typed: bool,
    dual_write_raw_all_bases: bool,
) -> None:
    """Clear previously synced rows/tables for a table whose approval sets ``table_action='exclude'``."""
    state = _load_table_state(cur, base_id, table_id)
    targets_to_drop: set[tuple[str, str]] = set()
    if write_typed and target_schema and target_table:
        targets_to_drop.add((target_schema, target_table))
    if write_typed and state and state.get("target_schema") and state.get("target_table"):
        targets_to_drop.add((str(state["target_schema"]), str(state["target_table"])))

    for sch, tbl in sorted(targets_to_drop):
        cur.execute(
            sql.SQL("DROP TABLE IF EXISTS {}.{}").format(sql.Identifier(sch), sql.Identifier(tbl))
        )

    if dual_write_raw_all_bases:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
        if cur.fetchone()[0]:
            cur.execute(
                f"DELETE FROM {RAW_ALL_BASES_RECORDS_TABLE} WHERE base_id = %s AND table_id = %s",
                (base_id, table_id),
            )

    cur.execute(
        f"DELETE FROM {RECORD_PRESENCE_TABLE} WHERE base_id = %s AND table_id = %s",
        (base_id, table_id),
    )
    if state is not None:
        cur.execute(
            f"""
            UPDATE {SYNC_STATE_TABLE}
            SET last_cursor_ts = NULL,
                row_count = 0,
                updated_at = NOW()
            WHERE base_id = %s AND table_id = %s
            """,
            (base_id, table_id),
        )
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
    if cur.fetchone()[0]:
        reason = (approval.rationale if approval and approval.rationale else None) or "Table excluded by approval"
        cur.execute(
            f"""
            INSERT INTO {TABLE_STATUS_TABLE}
                (base_id, table_id, base_name, table_name, sync_status, status_reason,
                 excluded_fields, redacted_fields, approval_id, approval_version, ops_run_ref, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, '{{}}', '{{}}', %s::uuid, %s, %s, NOW())
            ON CONFLICT (base_id, table_id) DO UPDATE SET
                base_name = COALESCE(EXCLUDED.base_name, {TABLE_STATUS_TABLE}.base_name),
                table_name = COALESCE(EXCLUDED.table_name, {TABLE_STATUS_TABLE}.table_name),
                sync_status = EXCLUDED.sync_status,
                status_reason = EXCLUDED.status_reason,
                excluded_fields = EXCLUDED.excluded_fields,
                redacted_fields = EXCLUDED.redacted_fields,
                approval_id = COALESCE(EXCLUDED.approval_id, {TABLE_STATUS_TABLE}.approval_id),
                approval_version = COALESCE(EXCLUDED.approval_version, {TABLE_STATUS_TABLE}.approval_version),
                ops_run_ref = COALESCE(EXCLUDED.ops_run_ref, {TABLE_STATUS_TABLE}.ops_run_ref),
                updated_at = NOW()
            """,
            (
                base_id,
                table_id,
                base_name,
                table_name,
                STATUS_EXCLUDED,
                reason,
                approval.approval_id if approval else None,
                approval.version if approval else None,
                approval.ops_run_ref if approval else None,
            ),
        )


def sync_table(
    client: AirtableClient,
    conn: Any,
    *,
    base_id: str,
    base_name: str,
    table_meta: Mapping[str, Any],
    base_credential_ids: frozenset[str],
    target_schema: str,
    target_table: str,
    write_typed: bool,
    dual_write_raw_all_bases: bool = True,
    approval: AirtableApproval | None = None,
    mode: str = "incremental",
    tier: str = "warm",
    confirm_deletes_via_api: bool = True,
    prev_field_names: Mapping[str, str] | None = None,
    base_fields_by_id: Mapping[str, Any] | None = None,
    base_approval_excluded_ids: Iterable[str] | None = None,
    other_tables_for_drift: Mapping[str, tuple[Mapping[str, CatalogField], set[str] | None]] | None = None,
    now_fn: Any = None,
    secrets: Iterable[str] = (),
    budget: SweepBudget | None = None,
    lock_wait_s: float = 0,
    reconcile_chunk_pages: int = 0,
) -> TableSyncResult:
    """Fetch, sanitize ONCE, and dual-write one Airtable table atomically.

    ``mode`` is ``"incremental"``, ``"full"``, or ``"reconcile"``. When ``budget``
    says to abort, the page loop stops and the table's data transaction rolls back
    (status ``"deferred"``): no rows, cursor, presence marks or deletes commit.

    ``lock_wait_s`` is how long to queue for the per-table advisory lock another
    sync holds (0: try once, then ``"skipped_locked"``).

    With ``reconcile_chunk_pages > 0`` a reconcile commits its row upserts and
    presence marks every that many pages and releases the table lock between
    chunks, so incremental syncs keep a large table fresh while it is reconciled.
    Each chunk's fetch and write happen under the lock, so an incremental write is
    never overwritten by older reconcile data. Delete detection, the cursor and
    ``last_reconciled_at`` still commit only in the last chunk; a deferred or
    failed reconcile leaves only upserts of current rows and presence marks behind.
    """
    table_id = str(table_meta["id"])
    table_name = str(table_meta.get("name") or table_id)
    plan = build_table_filter_plan(
        table_meta.get("fields") or [],
        base_credential_ids,
        approval=approval,
        base_fields_by_id=base_fields_by_id,
        base_approval_excluded_ids=base_approval_excluded_ids,
    )
    if plan.table_excluded:
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_xact_lock(%s)", (airtable_table_lock_key(base_id, table_id),))
                if cur.fetchone()[0]:
                    _cleanup_excluded_table(
                        cur,
                        base_id=base_id,
                        table_id=table_id,
                        base_name=base_name,
                        table_name=table_name,
                        approval=approval,
                        target_schema=target_schema,
                        target_table=target_table,
                        write_typed=write_typed,
                        dual_write_raw_all_bases=dual_write_raw_all_bases,
                    )
                    conn.commit()
                else:
                    conn.rollback()
        except Exception as exc:
            conn.rollback()
            redacted = redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500)
            return TableSyncResult(
                base_id=base_id,
                table_id=table_id,
                table_name=table_name,
                target_schema=target_schema if write_typed else None,
                target_table=target_table if write_typed else None,
                status="error",
                mode=mode,
                typed_skipped_dlt_managed=not write_typed,
                error=redacted,
            )
        return TableSyncResult(
            base_id=base_id,
            table_id=table_id,
            table_name=table_name,
            target_schema=target_schema if write_typed else None,
            target_table=target_table if write_typed else None,
            status="skipped_excluded",
            mode=mode,
            typed_skipped_dlt_managed=not write_typed,
        )

    # Respect drift_paused when an explicit include approval's approved fields drifted.
    if approval is not None and approval.table_action == "include":
        live_cf = {
            str(f["id"]): CatalogField.from_api(table_id, f)
            for f in (table_meta.get("fields") or [])
            if f.get("id")
        }
        decision = classify_table(
            approval,
            live_cf,
            other_tables=other_tables_for_drift,
            base_credential_ids=base_credential_ids,
            base_approval_excluded_ids=base_approval_excluded_ids,
        )
        if decision.sync_status == STATUS_DRIFT_PAUSED:
            try:
                with conn.cursor() as cur:
                    _upsert_drift_paused_table_status(
                        cur,
                        base_id=base_id,
                        table_id=table_id,
                        base_name=base_name,
                        table_name=table_name,
                        table_meta=table_meta,
                        decision=decision,
                        approval=approval,
                    )
                conn.commit()
            except Exception as exc:
                conn.rollback()
                logger.warning(
                    "Failed recording drift_paused status for %s/%s: %s",
                    base_id,
                    table_id,
                    redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=200),
                )
            return TableSyncResult(
                base_id=base_id,
                table_id=table_id,
                table_name=table_name,
                target_schema=target_schema if write_typed else None,
                target_table=target_table if write_typed else None,
                status="drift_paused",
                mode=mode,
                typed_skipped_dlt_managed=not write_typed,
                error=decision.status_reason,
            )

    clock_now = now_fn or (lambda: datetime.now(timezone.utc))
    sweep_started_at = clock_now()
    rows_fetched = 0
    rows_written_typed = 0
    rows_written_raw = 0
    rows_deleted = 0
    circuit_breaker_tripped = False
    new_cursor_ts: datetime | None = None

    lock_key = airtable_table_lock_key(base_id, table_id)
    lock_acquired = False
    chunked = mode == "reconcile" and reconcile_chunk_pages > 0
    try:
        # Per-table session advisory lock (held across short DDL tx + atomic data/cursor tx)
        lock_acquired = acquire_table_lock(conn, lock_key, lock_wait_s)
        with conn.cursor() as cur:
            if not lock_acquired:
                return TableSyncResult(
                    base_id=base_id,
                    table_id=table_id,
                    table_name=table_name,
                    target_schema=target_schema if write_typed else None,
                    target_table=target_table if write_typed else None,
                    status="skipped_locked",
                    mode=mode,
                    typed_skipped_dlt_managed=not write_typed,
                )

            state = _load_table_state(cur, base_id, table_id)
            effective_tier = (state["tier"] if state and state.get("tier") else tier)
            target_changed = False
            if write_typed and state is not None:
                prev_schema = state.get("target_schema")
                prev_table = state.get("target_table")
                if prev_schema != target_schema or prev_table != target_table:
                    target_changed = True
                    logger.info(
                        "Target changed for %s/%s (%s.%s -> %s.%s); resetting cursor for full backfill",
                        base_id,
                        table_id,
                        prev_schema,
                        prev_table,
                        target_schema,
                        target_table,
                    )
            last_cursor = None if target_changed else (state["last_cursor_ts"] if state else None)
            effective_mode = mode
            if mode == "incremental" and last_cursor is None:
                effective_mode = "full"

            formula = (
                build_incremental_formula(last_cursor)
                if effective_mode == "incremental" and last_cursor is not None
                else None
            )

            prev_names_map = dict(prev_field_names or {})
            col_plan: dict[str, tuple[str, str]] = {}
            dropped_old_names: set[str] = set()
            if write_typed:
                col_plan, dropped_old_names = _ensure_typed_table(
                    cur,
                    base_id=base_id,
                    base_name=base_name,
                    table_id=table_id,
                    table_name=table_name,
                    target_schema=target_schema,
                    target_table=target_table,
                    included_fields=plan.included_fields,
                    dual_write_raw_all_bases=dual_write_raw_all_bases,
                    excluded_field_ids=plan.excluded_field_ids,
                    prev_field_names=prev_names_map,
                )
            elif dual_write_raw_all_bases and prev_names_map:
                # Propagate field renames into raw_all_bases even when typed table writes are skipped
                for f in plan.included_fields:
                    fid = str(f["id"])
                    fname = str(f.get("name") or fid)
                    old_name = prev_names_map.get(fid)
                    if old_name and old_name != fname:
                        handle_field_rename(
                            cur,
                            base_id,
                            table_id,
                            fid,
                            old_name=old_name,
                            new_name=fname,
                            target_schema=None,
                            target_table=None,
                            dual_write_raw_all_bases=True,
                        )

            # Strip any newly excluded field names (current or previous) from raw_all_bases.records
            if dual_write_raw_all_bases and plan.excluded_field_ids:
                excluded_names_to_strip: set[str] = set(dropped_old_names)
                for fid in plan.excluded_field_ids:
                    if fid in plan.field_names_by_id:
                        excluded_names_to_strip.add(plan.field_names_by_id[fid])
                    if fid in prev_names_map:
                        excluded_names_to_strip.add(prev_names_map[fid])
                _strip_excluded_fields_from_raw(cur, base_id, table_id, excluded_names_to_strip)

        # Commit short DDL/rename/strip transaction BEFORE starting paginated Airtable fetches so
        # AccessExclusiveLock from ADD/DROP/ALTER/RENAME is never held across HTTP I/O.
        conn.commit()

        with conn.cursor() as cur:

            included_fids = [str(f["id"]) for f in plan.included_fields]
            offset: str | None = None
            earliest_server_date: datetime | None = None

            if not included_fids:
                logger.warning(
                    "Table %s/%s has 0 included fields after filtering; skipping list_records to avoid unfiltered fetch",
                    base_id,
                    table_id,
                )
            else:
                pages_in_chunk = 0
                while True:
                    if budget is not None and budget.must_abort():
                        raise SweepDeferred(f"{base_id}/{table_id}")
                    page, server_date = client.list_records_page_with_meta(
                        base_id,
                        table_id,
                        field_ids=included_fids,
                        offset=offset,
                        filter_by_formula=formula,
                    )
                    if server_date is not None:
                        if earliest_server_date is None or server_date < earliest_server_date:
                            earliest_server_date = server_date

                    records = page.get("records") or []
                    if records:
                        rows_fetched += len(records)
                        typed_batch: list[tuple[str, Any, dict[str, Any]]] = []
                        raw_batch: list[tuple[str, dict[str, Any]]] = []
                        page_ids: list[str] = []
                        for rec in records:
                            rec_id = str(rec["id"])
                            page_ids.append(rec_id)
                            clean_by_id, clean_by_name = sanitize_record_once(rec, plan)
                            if write_typed:
                                typed_batch.append((rec_id, rec.get("createdTime"), clean_by_id))
                            if dual_write_raw_all_bases:
                                raw_batch.append((rec_id, clean_by_name))

                        if write_typed:
                            rows_written_typed += _upsert_typed_batch(
                                cur, target_schema, target_table, col_plan, typed_batch, sweep_started_at
                            )
                        if dual_write_raw_all_bases:
                            rows_written_raw += _upsert_raw_records_batch(
                                cur, base_id, table_id, raw_batch, sweep_started_at
                            )
                        _upsert_record_presence_batch(cur, base_id, table_id, page_ids, sweep_started_at)

                    offset = page.get("offset")
                    if not offset:
                        break
                    pages_in_chunk += 1
                    if chunked and pages_in_chunk >= reconcile_chunk_pages:
                        # Commit this chunk and let a waiting incremental sync have the
                        # table before the next one (it queues ahead of our re-lock).
                        conn.commit()
                        release_table_lock(conn, lock_key)
                        lock_acquired = False
                        lock_acquired = acquire_table_lock(
                            conn, lock_key, max(lock_wait_s, RECONCILE_RELOCK_WAIT_S)
                        )
                        if not lock_acquired:
                            raise SweepDeferred(f"{base_id}/{table_id}: could not re-take the table lock")
                        pages_in_chunk = 0

            # Cursor comes strictly from Airtable's HTTP Date header minus 5-minute overlap.
            # Never fall back to the local clock if the header is missing.
            if earliest_server_date is not None:
                new_cursor_ts = earliest_server_date - CURSOR_OVERLAP
            else:
                new_cursor_ts = None if target_changed else last_cursor
                if included_fids:
                    logger.warning(
                        "Airtable HTTP Date header missing for %s/%s; keeping last_cursor_ts unchanged (%s)",
                        base_id,
                        table_id,
                        new_cursor_ts.isoformat() if new_cursor_ts else "NULL",
                    )

            # Daily full reconciliation + safe hard-delete detection (skip if nothing was fetched, e.g. 0 included fields)
            if effective_mode == "reconcile" and included_fids:
                grace_cutoff = sweep_started_at - DELETE_GRACE_PERIOD
                if dual_write_raw_all_bases:
                    _seed_presence_from_raw_records(
                        cur,
                        base_id=base_id,
                        table_id=table_id,
                        sweep_started_at=sweep_started_at,
                        grace_cutoff=grace_cutoff,
                    )
                cur.execute(
                    f"""
                    SELECT COUNT(*) FROM {RECORD_PRESENCE_TABLE}
                    WHERE base_id = %s AND table_id = %s
                    """,
                    (base_id, table_id),
                )
                total_known = int(cur.fetchone()[0] or 0)

                cur.execute(
                    f"""
                    UPDATE {RECORD_PRESENCE_TABLE}
                    SET missed_sweep_count = missed_sweep_count + 1,
                        missing_since = COALESCE(missing_since, %s::timestamptz)
                    WHERE base_id = %s
                      AND table_id = %s
                      AND last_seen_sweep_at < %s::timestamptz
                      AND first_seen_at < %s::timestamptz
                    RETURNING record_id, missed_sweep_count
                    """,
                    (sweep_started_at, base_id, table_id, sweep_started_at, grace_cutoff),
                )
                missing_rows = cur.fetchall()
                confirmed_to_delete: list[str] = []
                single_miss_candidates: list[str] = []
                for rec_id, missed_count in missing_rows:
                    if int(missed_count) >= 2:
                        confirmed_to_delete.append(str(rec_id))
                    else:
                        single_miss_candidates.append(str(rec_id))

                # Optional small-batch 404 confirmation for 1st-miss candidates
                if (
                    confirm_deletes_via_api
                    and single_miss_candidates
                    and len(single_miss_candidates) <= CONFIRM_DELETE_MAX_CANDIDATES
                ):
                    abort_deletes_due_to_api = False
                    for rec_id in single_miss_candidates:
                        try:
                            client.get_record(base_id, table_id, rec_id)
                        except AirtableApiError as api_exc:
                            if api_exc.status_code == 404:
                                confirmed_to_delete.append(rec_id)
                            else:
                                # 403 / 5xx -> abort all deletes for safety
                                abort_deletes_due_to_api = True
                                break
                    if abort_deletes_due_to_api:
                        confirmed_to_delete = []

                # Circuit breaker: abort deletes if >5% of table AND >10 rows
                if (
                    len(confirmed_to_delete) > DELETE_CIRCUIT_BREAKER_MIN_ROWS
                    and total_known > 0
                    and (len(confirmed_to_delete) / total_known) > DELETE_CIRCUIT_BREAKER_RATIO
                ):
                    circuit_breaker_tripped = True
                    logger.warning(
                        "Airtable delete circuit breaker tripped for %s/%s: "
                        "%d of %d rows (%.1f%%) missing; aborting deletes",
                        base_id,
                        table_id,
                        len(confirmed_to_delete),
                        total_known,
                        100.0 * len(confirmed_to_delete) / total_known,
                    )
                    confirmed_to_delete = []

                if confirmed_to_delete:
                    if write_typed:
                        cur.execute(
                            sql.SQL("DELETE FROM {}.{} WHERE record_id = ANY(%s)").format(
                                sql.Identifier(target_schema), sql.Identifier(target_table)
                            ),
                            (confirmed_to_delete,),
                        )
                    if dual_write_raw_all_bases:
                        cur.execute(
                            f"""
                            DELETE FROM {RAW_ALL_BASES_RECORDS_TABLE}
                            WHERE base_id = %s AND table_id = %s AND record_id = ANY(%s)
                            """,
                            (base_id, table_id, confirmed_to_delete),
                        )
                    cur.execute(
                        f"""
                        DELETE FROM {RECORD_PRESENCE_TABLE}
                        WHERE base_id = %s AND table_id = %s AND record_id = ANY(%s)
                        """,
                        (base_id, table_id, confirmed_to_delete),
                    )
                    rows_deleted = len(confirmed_to_delete)

            # Compute current row count from presence table
            cur.execute(
                f"SELECT COUNT(*) FROM {RECORD_PRESENCE_TABLE} WHERE base_id = %s AND table_id = %s",
                (base_id, table_id),
            )
            current_row_count = int(cur.fetchone()[0] or 0)

            # Activity signal for automatic tiering: an incremental sync (not a first
            # full backfill or a reconcile) that wrote rows whose content changed.
            rows_changed = max(rows_written_raw, rows_written_typed)
            changed_at_val = (
                sweep_started_at if effective_mode == "incremental" and rows_changed > 0 else None
            )
            if changed_at_val is not None:
                cur.execute(
                    f"""
                    INSERT INTO {CHANGE_LOG_TABLE} (base_id, table_id, synced_at, rows_changed)
                    VALUES (%s, %s, %s::timestamptz, %s)
                    ON CONFLICT (base_id, table_id, synced_at) DO UPDATE SET rows_changed = EXCLUDED.rows_changed
                    """,
                    (base_id, table_id, changed_at_val, min(rows_changed, 2_147_483_647)),
                )

            # Commit (rows, new_cursor) atomically in the SAME transaction. A reconcile
            # never moves the cursor or last_synced_at back past an incremental sync
            # that ran between its chunks into the same target.
            reconciled_at_val = sweep_started_at if effective_mode == "reconcile" else None
            keep_newer = effective_mode == "reconcile"
            cur.execute(
                f"""
                INSERT INTO {SYNC_STATE_TABLE} AS s (
                    base_id, table_id, last_cursor_ts, last_synced_at, last_reconciled_at,
                    tier, consecutive_errors, last_error, row_count,
                    target_schema, target_table, first_seen_at, updated_at, last_changed_at
                )
                VALUES (
                    %s, %s, %s::timestamptz, %s::timestamptz, %s::timestamptz,
                    %s, 0, NULL, %s,
                    %s, %s, %s::timestamptz, NOW(), %s::timestamptz
                )
                ON CONFLICT (base_id, table_id) DO UPDATE SET
                    last_cursor_ts = CASE
                        WHEN %s AND s.target_schema IS NOT DISTINCT FROM EXCLUDED.target_schema
                             AND s.target_table IS NOT DISTINCT FROM EXCLUDED.target_table
                        THEN GREATEST(s.last_cursor_ts, EXCLUDED.last_cursor_ts)
                        ELSE EXCLUDED.last_cursor_ts
                    END,
                    last_synced_at = CASE
                        WHEN %s THEN GREATEST(s.last_synced_at, EXCLUDED.last_synced_at)
                        ELSE EXCLUDED.last_synced_at
                    END,
                    last_changed_at = COALESCE(EXCLUDED.last_changed_at, s.last_changed_at),
                    last_reconciled_at = COALESCE(EXCLUDED.last_reconciled_at, s.last_reconciled_at),
                    consecutive_errors = 0,
                    last_error = NULL,
                    row_count = EXCLUDED.row_count,
                    target_schema = EXCLUDED.target_schema,
                    target_table = EXCLUDED.target_table,
                    updated_at = NOW()
                """,
                (
                    base_id,
                    table_id,
                    new_cursor_ts,
                    sweep_started_at,
                    reconciled_at_val,
                    effective_tier,
                    current_row_count,
                    target_schema if write_typed else None,
                    target_table if write_typed else None,
                    sweep_started_at,
                    changed_at_val,
                    keep_newer,
                    keep_newer,
                ),
            )

            _upsert_engine_table_status(
                cur,
                base_id=base_id,
                table_id=table_id,
                base_name=base_name,
                table_name=table_name,
                table_meta=table_meta,
                plan=plan,
                approval=approval,
                last_synced_at=sweep_started_at,
                last_reconciled_at=reconciled_at_val,
            )

        conn.commit()
        return TableSyncResult(
            base_id=base_id,
            table_id=table_id,
            table_name=table_name,
            target_schema=target_schema if write_typed else None,
            target_table=target_table if write_typed else None,
            status="ok",
            mode=effective_mode,
            rows_fetched=rows_fetched,
            rows_written_typed=rows_written_typed,
            rows_written_raw=rows_written_raw,
            rows_deleted=rows_deleted,
            typed_skipped_dlt_managed=not write_typed,
            circuit_breaker_tripped=circuit_breaker_tripped,
            cursor_ts=new_cursor_ts,
        )
    except SweepDeferred:
        conn.rollback()
        return TableSyncResult(
            base_id=base_id,
            table_id=table_id,
            table_name=table_name,
            target_schema=target_schema if write_typed else None,
            target_table=target_table if write_typed else None,
            status="deferred",
            mode=mode,
            typed_skipped_dlt_managed=not write_typed,
        )
    except Exception as exc:
        conn.rollback()
        redacted = redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500)
        try:
            _record_table_error(
                conn,
                base_id=base_id,
                table_id=table_id,
                base_name=base_name,
                table_name=table_name,
                target_schema=target_schema if write_typed else None,
                target_table=target_table if write_typed else None,
                tier=tier,
                error_message=redacted,
            )
        except Exception:
            conn.rollback()
        return TableSyncResult(
            base_id=base_id,
            table_id=table_id,
            table_name=table_name,
            target_schema=target_schema if write_typed else None,
            target_table=target_table if write_typed else None,
            status="error",
            mode=mode,
            typed_skipped_dlt_managed=not write_typed,
            error=redacted,
        )
    finally:
        if lock_acquired:
            try:
                conn.rollback()
                release_table_lock(conn, lock_key)
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass


# ---------------------------------------------------------------------------
# Legacy-row presence seeding & vanished table/base reconciliation
# ---------------------------------------------------------------------------


def _seed_presence_from_raw_records(
    cur: Any,
    *,
    base_id: str,
    table_id: str,
    sweep_started_at: datetime,
    grace_cutoff: datetime,
) -> int:
    """Seed ``ops.airtable_sync_record_presence`` from pre-existing rows in
    ``base_airtable_raw_all_bases.records`` that were not seen in this full sweep.

    This ensures records written by the retired 6-hourly raw all-bases sync
    and deleted before cutover pass through the exact same grace period, 2-sweep /
    404 confirmation, and >5% (and >10 rows) delete circuit breaker.
    """
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
    if not cur.fetchone()[0]:
        return 0
    fallback_old = grace_cutoff - timedelta(seconds=1)
    before_sweep = sweep_started_at - timedelta(microseconds=1)
    cur.execute(
        f"""
        INSERT INTO {RECORD_PRESENCE_TABLE} (
            base_id, table_id, record_id, first_seen_at, last_seen_sweep_at,
            missed_sweep_count, missing_since
        )
        SELECT
            r.base_id,
            r.table_id,
            r.record_id,
            LEAST(COALESCE(r._synced_at, %s::timestamptz), %s::timestamptz),
            LEAST(COALESCE(r._synced_at, %s::timestamptz), %s::timestamptz),
            0,
            NULL
        FROM {RAW_ALL_BASES_RECORDS_TABLE} r
        WHERE r.base_id = %s
          AND r.table_id = %s
          AND NOT EXISTS (
              SELECT 1
              FROM {RECORD_PRESENCE_TABLE} p
              WHERE p.base_id = r.base_id
                AND p.table_id = r.table_id
                AND p.record_id = r.record_id
          )
        ON CONFLICT (base_id, table_id, record_id) DO NOTHING
        """,
        (fallback_old, before_sweep, fallback_old, before_sweep, base_id, table_id),
    )
    return max(0, cur.rowcount or 0)


def _distinct_raw_table_ids(cur: Any, base_id: str) -> set[str]:
    """Loose index scan (skip scan) for distinct ``table_id`` values of one base in ``raw_all_bases.records``."""
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
    if not cur.fetchone()[0]:
        return set()
    cur.execute(
        f"""
        WITH RECURSIVE distinct_tables AS (
            (
                SELECT table_id
                FROM {RAW_ALL_BASES_RECORDS_TABLE}
                WHERE base_id = %s
                ORDER BY table_id
                LIMIT 1
            )
            UNION ALL
            SELECT next_row.table_id
            FROM distinct_tables d
            CROSS JOIN LATERAL (
                SELECT r.table_id
                FROM {RAW_ALL_BASES_RECORDS_TABLE} r
                WHERE r.base_id = %s
                  AND r.table_id > d.table_id
                ORDER BY r.table_id
                LIMIT 1
            ) next_row
        )
        SELECT table_id FROM distinct_tables
        """,
        (base_id, base_id),
    )
    return {str(row[0]) for row in cur.fetchall() if row[0]}


def _distinct_raw_base_ids(cur: Any) -> set[str]:
    """Return distinct ``base_id`` values across ``raw_all_bases.bases`` and ``raw_all_bases.records`` (skip scan)."""
    out: set[str] = set()
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_BASES_TABLE,))
    if cur.fetchone()[0]:
        cur.execute(f"SELECT base_id FROM {RAW_ALL_BASES_BASES_TABLE}")
        out.update(str(row[0]) for row in cur.fetchall() if row[0])
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
    if cur.fetchone()[0]:
        cur.execute(
            f"""
            WITH RECURSIVE distinct_bases AS (
                (
                    SELECT base_id
                    FROM {RAW_ALL_BASES_RECORDS_TABLE}
                    ORDER BY base_id
                    LIMIT 1
                )
                UNION ALL
                SELECT next_row.base_id
                FROM distinct_bases d
                CROSS JOIN LATERAL (
                    SELECT r.base_id
                    FROM {RAW_ALL_BASES_RECORDS_TABLE} r
                    WHERE r.base_id > d.base_id
                    ORDER BY r.base_id
                    LIMIT 1
                ) next_row
            )
            SELECT base_id FROM distinct_bases
            """
        )
        out.update(str(row[0]) for row in cur.fetchall() if row[0])
    return out


def _reconcile_missing_tables(
    conn: Any,
    *,
    base_id: str,
    live_table_ids: set[str],
    write_typed: bool,
    is_dlt_managed: bool,
    dlt_managed_schemas: frozenset[str],
    dual_write_raw_all_bases: bool,
    now_fn: Any = None,
    min_miss_gap_s: float | None = None,
) -> tuple[int, int, bool]:
    """Prune tables no longer returned by ``get_base_tables(base_id)`` after
    ``MISSING_OBJECT_PURGE_SWEEPS`` consecutive reconcile sweeps.

    With ``min_miss_gap_s`` a sweep counts as another miss only if the last
    counted miss is at least that old, so a reconcile that visits a base several
    times a day still needs misses about a day apart before it purges.

    Returns ``(tables_purged, rows_deleted, circuit_breaker_tripped)``.
    """
    if not live_table_ids:
        return 0, 0, False

    now = (now_fn or (lambda: datetime.now(timezone.utc)))()
    miss_cutoff = now - timedelta(seconds=min_miss_gap_s) if min_miss_gap_s else None
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (MISSING_OBJECTS_TABLE,))
        has_missing_table = bool(cur.fetchone()[0])
    if not has_missing_table:
        ensure_sync_state_schema(conn)

    state_targets: dict[str, tuple[str | None, str | None]] = {}
    known_table_ids: set[str] = set()
    with conn.cursor() as cur:
        cur.execute(
            f"""
            DELETE FROM {MISSING_OBJECTS_TABLE}
            WHERE object_type = 'table'
              AND base_id = %s
              AND table_id = ANY(%s)
            """,
            (base_id, sorted(live_table_ids)),
        )
        cur.execute(
            f"SELECT table_id, target_schema, target_table FROM {SYNC_STATE_TABLE} WHERE base_id = %s",
            (base_id,),
        )
        for tid, sch, tbl in cur.fetchall():
            if tid:
                tid_s = str(tid)
                known_table_ids.add(tid_s)
                state_targets[tid_s] = (str(sch) if sch else None, str(tbl) if tbl else None)
        cur.execute(
            f"SELECT DISTINCT table_id FROM {RECORD_PRESENCE_TABLE} WHERE base_id = %s",
            (base_id,),
        )
        for (tid,) in cur.fetchall():
            if tid:
                known_table_ids.add(str(tid))
        if dual_write_raw_all_bases:
            known_table_ids.update(_distinct_raw_table_ids(cur, base_id))
    conn.commit()

    missing_table_ids = sorted(known_table_ids - live_table_ids)
    if not missing_table_ids:
        return 0, 0, False

    total_tables = len(live_table_ids) + len(missing_table_ids)
    if (
        len(missing_table_ids) > DELETE_CIRCUIT_BREAKER_MIN_ROWS
        and total_tables > 0
        and (len(missing_table_ids) / total_tables) > DELETE_CIRCUIT_BREAKER_RATIO
    ):
        logger.warning(
            "Airtable missing-table circuit breaker tripped for %s: %d of %d tables (%.1f%%) missing; aborting table purges",
            base_id,
            len(missing_table_ids),
            total_tables,
            100.0 * len(missing_table_ids) / total_tables,
        )
        return 0, 0, True

    tables_purged = 0
    rows_deleted = 0
    for tid in missing_table_ids:
        lock_key = airtable_table_lock_key(base_id, tid)
        lock_acquired = False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,))
                lock_acquired = bool(cur.fetchone()[0])
            conn.commit()
            if not lock_acquired:
                continue

            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    INSERT INTO {MISSING_OBJECTS_TABLE} (
                        object_type, base_id, table_id, missed_sweep_count, first_missed_at, last_missed_at
                    )
                    VALUES ('table', %s, %s, 1, %s::timestamptz, %s::timestamptz)
                    ON CONFLICT (object_type, base_id, table_id) DO UPDATE SET
                        missed_sweep_count = {MISSING_OBJECTS_TABLE}.missed_sweep_count + 1,
                        last_missed_at = EXCLUDED.last_missed_at
                    WHERE %s::timestamptz IS NULL
                       OR {MISSING_OBJECTS_TABLE}.last_missed_at <= %s::timestamptz
                    RETURNING missed_sweep_count
                    """,
                    (base_id, tid, now, now, miss_cutoff, miss_cutoff),
                )
                # No row back: the last miss was less than min_miss_gap_s ago, so
                # this sweep does not count as another miss (and purges nothing).
                returned = cur.fetchone()
                missed_count = int(returned[0] or 0) if returned else 0
                if missed_count >= MISSING_OBJECT_PURGE_SWEEPS:
                    st_schema, st_table = state_targets.get(tid, (None, None))
                    if (
                        write_typed
                        and not is_dlt_managed
                        and st_schema
                        and st_table
                        and st_schema.startswith(AIRTABLE_TARGET_PREFIX)
                        and st_schema not in RESERVED_AIRTABLE_SCHEMAS
                        and st_schema not in dlt_managed_schemas
                    ):
                        cur.execute(
                            sql.SQL("DROP TABLE IF EXISTS {}.{}").format(
                                sql.Identifier(st_schema), sql.Identifier(st_table)
                            )
                        )
                    if dual_write_raw_all_bases:
                        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
                        if cur.fetchone()[0]:
                            cur.execute(
                                f"DELETE FROM {RAW_ALL_BASES_RECORDS_TABLE} WHERE base_id = %s AND table_id = %s",
                                (base_id, tid),
                            )
                            rows_deleted += max(0, cur.rowcount or 0)
                    cur.execute(
                        f"DELETE FROM {RECORD_PRESENCE_TABLE} WHERE base_id = %s AND table_id = %s",
                        (base_id, tid),
                    )
                    cur.execute(
                        f"DELETE FROM {SYNC_STATE_TABLE} WHERE base_id = %s AND table_id = %s",
                        (base_id, tid),
                    )
                    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
                    if cur.fetchone()[0]:
                        cur.execute(
                            f"DELETE FROM {TABLE_STATUS_TABLE} WHERE base_id = %s AND table_id = %s",
                            (base_id, tid),
                        )
                    cur.execute(
                        f"DELETE FROM {MISSING_OBJECTS_TABLE} WHERE object_type = 'table' AND base_id = %s AND table_id = %s",
                        (base_id, tid),
                    )
                    tables_purged += 1
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            if lock_acquired:
                try:
                    with conn.cursor() as unlock_cur:
                        unlock_cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
                    conn.commit()
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass

    return tables_purged, rows_deleted, False


def _reconcile_missing_bases(
    conn: Any,
    *,
    available_ids: set[str],
    active_schemas: set[str],
    dlt_managed_schemas: frozenset[str],
    include_dlt_managed: bool,
    dual_write_raw_all_bases: bool,
    now_fn: Any = None,
    min_miss_gap_s: float | None = None,
) -> tuple[int, int, bool]:
    """Prune bases missing from ``list_bases()`` after ``MISSING_OBJECT_PURGE_SWEEPS``
    consecutive full-account reconcile sweeps, guarded by a >5% (and >10 bases) circuit breaker.

    With ``min_miss_gap_s`` a sweep counts as another miss only if the last counted
    miss is at least that old (see ``_reconcile_missing_tables``).

    Returns ``(bases_purged, rows_deleted, circuit_breaker_tripped)``.
    """
    if not available_ids:
        return 0, 0, False

    now = (now_fn or (lambda: datetime.now(timezone.utc)))()
    miss_cutoff = now - timedelta(seconds=min_miss_gap_s) if min_miss_gap_s else None
    known_base_ids: set[str] = set()
    schemas_by_base: dict[str, set[str]] = {}
    with conn.cursor() as cur:
        cur.execute(
            f"""
            DELETE FROM {MISSING_OBJECTS_TABLE}
            WHERE object_type = 'base'
              AND base_id = ANY(%s)
            """,
            (sorted(available_ids),),
        )
        cur.execute(f"SELECT DISTINCT base_id, target_schema FROM {SYNC_STATE_TABLE}")
        for bid, sch in cur.fetchall():
            if bid:
                bid_s = str(bid)
                known_base_ids.add(bid_s)
                if sch:
                    schemas_by_base.setdefault(bid_s, set()).add(str(sch))
        cur.execute(f"SELECT DISTINCT base_id FROM {RECORD_PRESENCE_TABLE}")
        for (bid,) in cur.fetchall():
            if bid:
                known_base_ids.add(str(bid))
        if dual_write_raw_all_bases:
            known_base_ids.update(_distinct_raw_base_ids(cur))
    conn.commit()

    missing_base_ids = sorted(known_base_ids - available_ids)
    if not missing_base_ids:
        return 0, 0, False

    total_known_bases = len(known_base_ids | available_ids)
    if (
        len(missing_base_ids) > DELETE_CIRCUIT_BREAKER_MIN_ROWS
        and total_known_bases > 0
        and (len(missing_base_ids) / total_known_bases) > DELETE_CIRCUIT_BREAKER_RATIO
    ):
        logger.warning(
            "Airtable missing-base circuit breaker tripped: %d of %d bases (%.1f%%) missing from list_bases(); aborting base purges",
            len(missing_base_ids),
            total_known_bases,
            100.0 * len(missing_base_ids) / total_known_bases,
        )
        return 0, 0, True

    bases_purged = 0
    rows_deleted = 0
    for bid in missing_base_ids:
        lock_key = airtable_base_lock_key(bid)
        lock_acquired = False
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(%s)", (lock_key,))
                lock_acquired = bool(cur.fetchone()[0])
            conn.commit()
            if not lock_acquired:
                continue

            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    INSERT INTO {MISSING_OBJECTS_TABLE} (
                        object_type, base_id, table_id, missed_sweep_count, first_missed_at, last_missed_at
                    )
                    VALUES ('base', %s, '', 1, %s::timestamptz, %s::timestamptz)
                    ON CONFLICT (object_type, base_id, table_id) DO UPDATE SET
                        missed_sweep_count = {MISSING_OBJECTS_TABLE}.missed_sweep_count + 1,
                        last_missed_at = EXCLUDED.last_missed_at
                    WHERE %s::timestamptz IS NULL
                       OR {MISSING_OBJECTS_TABLE}.last_missed_at <= %s::timestamptz
                    RETURNING missed_sweep_count
                    """,
                    (bid, now, now, miss_cutoff, miss_cutoff),
                )
                # No row back: the last miss was less than min_miss_gap_s ago, so
                # this sweep does not count as another miss (and purges nothing).
                returned = cur.fetchone()
                missed_count = int(returned[0] or 0) if returned else 0
                if missed_count >= MISSING_OBJECT_PURGE_SWEEPS:
                    for sch in sorted(schemas_by_base.get(bid, ())):
                        if (
                            sch.startswith(AIRTABLE_TARGET_PREFIX)
                            and sch not in RESERVED_AIRTABLE_SCHEMAS
                            and sch not in active_schemas
                            and (include_dlt_managed or sch not in dlt_managed_schemas)
                        ):
                            cur.execute(
                                f"SELECT EXISTS (SELECT 1 FROM {SYNC_STATE_TABLE} WHERE target_schema = %s AND base_id <> %s)",
                                (sch, bid),
                            )
                            if not cur.fetchone()[0]:
                                cur.execute("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = %s", (sch,))
                                if cur.fetchone() is not None:
                                    cur.execute(
                                        sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(sch))
                                    )
                    if dual_write_raw_all_bases:
                        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
                        if cur.fetchone()[0]:
                            cur.execute(f"DELETE FROM {RAW_ALL_BASES_RECORDS_TABLE} WHERE base_id = %s", (bid,))
                            rows_deleted += max(0, cur.rowcount or 0)
                        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_BASES_TABLE,))
                        if cur.fetchone()[0]:
                            cur.execute(f"DELETE FROM {RAW_ALL_BASES_BASES_TABLE} WHERE base_id = %s", (bid,))
                    cur.execute(f"DELETE FROM {RECORD_PRESENCE_TABLE} WHERE base_id = %s", (bid,))
                    cur.execute(f"DELETE FROM {SYNC_STATE_TABLE} WHERE base_id = %s", (bid,))
                    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
                    if cur.fetchone()[0]:
                        cur.execute(f"DELETE FROM {TABLE_STATUS_TABLE} WHERE base_id = %s", (bid,))
                    cur.execute(f"DELETE FROM {MISSING_OBJECTS_TABLE} WHERE base_id = %s", (bid,))
                    bases_purged += 1
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            if lock_acquired:
                try:
                    with conn.cursor() as unlock_cur:
                        unlock_cur.execute("SELECT pg_advisory_unlock(%s)", (lock_key,))
                    conn.commit()
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass

    return bases_purged, rows_deleted, False


# ---------------------------------------------------------------------------
# Base & cycle orchestration
# ---------------------------------------------------------------------------


def _load_approvals_if_present(conn: Any, base_id: str) -> dict[str, AirtableApproval]:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (APPROVALS_TABLE,))
        if not cur.fetchone()[0]:
            return {}
        return load_current_approvals(cur, base_id)


def sync_base(
    client: AirtableClient,
    conn: Any,
    *,
    base_id: str,
    base_name: str,
    target_schema: str,
    dlt_managed_schemas: frozenset[str],
    include_dlt_managed: bool = False,
    dual_write_raw_all_bases: bool = True,
    mode: str = "incremental",
    tier: str = "warm",
    confirm_deletes_via_api: bool = True,
    now_fn: Any = None,
    secrets: Iterable[str] = (),
    budget: SweepBudget | None = None,
    lock_wait_s: float = 0,
    reconcile_chunk_pages: int = 0,
    skip_table_ids: Iterable[str] = (),
    min_miss_gap_s: float | None = None,
) -> BaseSyncResult:
    """Sync all tables of one Airtable base.

    Past ``budget``'s soft deadline no further table starts; those tables are
    reported ``"deferred"`` and the base's status is ``"deferred"`` (unless a table
    errored). Tables in ``skip_table_ids`` (a reconcile's tables already swept
    recently) are not read and are reported ``"skipped_fresh"``.
    """
    skip_tables = frozenset(str(t) for t in skip_table_ids)
    # resolve_base_schema_names never hands out a schema that still holds dlt or
    # Fivetran tables, so this only trips when a caller passes such a target.
    is_dlt_managed = target_schema in dlt_managed_schemas
    write_typed = include_dlt_managed or not is_dlt_managed

    try:
        approvals = _load_approvals_if_present(conn, base_id)
        base_approval = approvals.get(BASE_ROW)
        if base_approval is not None and base_approval.base_action == "exclude_base":
            with conn.cursor() as cur:
                if write_typed and target_schema and target_schema not in RESERVED_AIRTABLE_SCHEMAS and not is_dlt_managed:
                    cur.execute("SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = %s", (target_schema,))
                    if cur.fetchone() is not None:
                        cur.execute(
                            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(target_schema))
                        )
                if dual_write_raw_all_bases:
                    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_RECORDS_TABLE,))
                    if cur.fetchone()[0]:
                        cur.execute(f"DELETE FROM {RAW_ALL_BASES_RECORDS_TABLE} WHERE base_id = %s", (base_id,))
                    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RAW_ALL_BASES_BASES_TABLE,))
                    if cur.fetchone()[0]:
                        cur.execute(f"DELETE FROM {RAW_ALL_BASES_BASES_TABLE} WHERE base_id = %s", (base_id,))
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (RECORD_PRESENCE_TABLE,))
                if cur.fetchone()[0]:
                    cur.execute(f"DELETE FROM {RECORD_PRESENCE_TABLE} WHERE base_id = %s", (base_id,))
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SYNC_STATE_TABLE,))
                if cur.fetchone()[0]:
                    cur.execute(
                        f"UPDATE {SYNC_STATE_TABLE} SET last_cursor_ts = NULL, row_count = 0, updated_at = NOW() WHERE base_id = %s",
                        (base_id,),
                    )
                cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
                if cur.fetchone()[0]:
                    cur.execute(
                        f"""
                        UPDATE {TABLE_STATUS_TABLE}
                        SET sync_status = %s,
                            status_reason = %s,
                            excluded_fields = '{{}}',
                            redacted_fields = '{{}}',
                            approval_id = %s::uuid,
                            approval_version = %s,
                            ops_run_ref = %s,
                            updated_at = NOW()
                        WHERE base_id = %s
                        """,
                        (
                            STATUS_EXCLUDED,
                            "Base excluded by approval",
                            base_approval.approval_id,
                            base_approval.version,
                            base_approval.ops_run_ref,
                            base_id,
                        ),
                    )
            conn.commit()
            return BaseSyncResult(
                base_id=base_id,
                base_name=base_name,
                target_schema=target_schema,
                status="skipped_excluded",
                typed_skipped_dlt_managed=not write_typed,
            )

        tables = client.get_base_tables(base_id)

        # Compute credential_field_ids and propagated approval exclusions across ALL tables of the base
        base_fields_by_id: dict[str, dict[str, Any]] = {}
        for tbl in tables:
            for f in tbl.get("fields") or []:
                if f.get("id"):
                    base_fields_by_id[str(f["id"])] = dict(f)
        base_cred_ids = credential_field_ids(base_fields_by_id)

        base_explicit_excluded: set[str] = set()
        base_explicit_redacted: set[str] = set()
        has_include_approval = False
        for tid_k, appr in approvals.items():
            if tid_k == BASE_ROW or appr.table_action != "include":
                continue
            has_include_approval = True
            for fid, cfg in (appr.approved_fields or {}).items():
                act = cfg.get("action")
                if act == "exclude":
                    base_explicit_excluded.add(str(fid))
                elif act == "redact_regex":
                    base_explicit_redacted.add(str(fid))
        base_propagated_excl = propagate_approval_exclusions(
            base_fields_by_id,
            base_explicit_excluded,
            base_explicit_redacted,
        )

        other_tables_for_drift: dict[str, tuple[Mapping[str, CatalogField], set[str] | None]] | None = None
        if has_include_approval:
            other_tables_for_drift = {}
            for tbl in tables:
                t_id = str(tbl.get("id") or "")
                if not t_id:
                    continue
                t_cf = {
                    str(f["id"]): CatalogField.from_api(t_id, f)
                    for f in (tbl.get("fields") or [])
                    if f.get("id")
                }
                t_appr = approvals.get(t_id)
                synced_ids = t_appr.synced_field_ids() if t_appr and t_appr.table_action == "include" else None
                other_tables_for_drift[t_id] = (t_cf, synced_ids)

        prev_field_names_by_table = _load_previous_base_field_names(conn, base_id)

        if dual_write_raw_all_bases:
            synced_at = (now_fn or (lambda: datetime.now(timezone.utc)))()
            with conn.cursor() as cur:
                _upsert_raw_base(cur, base_id, base_name, tables, synced_at)
            conn.commit()

        persisted_tables = _load_persisted_table_names(conn, base_id)
        table_names = resolve_table_names(
            ((str(t["id"]), str(t.get("name") or t["id"])) for t in tables if t.get("id")),
            persisted=persisted_tables,
        )
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        redacted = redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500)
        return BaseSyncResult(
            base_id=base_id,
            base_name=base_name,
            target_schema=target_schema,
            status="error",
            typed_skipped_dlt_managed=not write_typed,
            error=redacted,
        )

    table_results: list[TableSyncResult] = []
    for tbl in tables:
        tid = str(tbl.get("id") or "")
        if not tid:
            continue
        if tid in skip_tables:
            table_results.append(
                TableSyncResult(
                    base_id=base_id,
                    table_id=tid,
                    table_name=str(tbl.get("name") or tid),
                    target_schema=target_schema if write_typed else None,
                    target_table=table_names[tid] if write_typed else None,
                    status="skipped_fresh",
                    mode=mode,
                    typed_skipped_dlt_managed=not write_typed,
                )
            )
            continue
        if budget is not None and not budget.may_start():
            table_results.append(
                TableSyncResult(
                    base_id=base_id,
                    table_id=tid,
                    table_name=str(tbl.get("name") or tid),
                    target_schema=target_schema if write_typed else None,
                    target_table=table_names[tid] if write_typed else None,
                    status="deferred",
                    mode=mode,
                    typed_skipped_dlt_managed=not write_typed,
                )
            )
            continue
        res = sync_table(
            client,
            conn,
            base_id=base_id,
            base_name=base_name,
            table_meta=tbl,
            base_credential_ids=base_cred_ids,
            target_schema=target_schema,
            target_table=table_names[tid],
            write_typed=write_typed,
            dual_write_raw_all_bases=dual_write_raw_all_bases,
            approval=approvals.get(tid),
            mode=mode,
            tier=tier,
            confirm_deletes_via_api=confirm_deletes_via_api,
            prev_field_names=prev_field_names_by_table.get(tid),
            base_fields_by_id=base_fields_by_id,
            base_approval_excluded_ids=base_propagated_excl,
            other_tables_for_drift=other_tables_for_drift,
            now_fn=now_fn,
            secrets=secrets,
            budget=budget,
            lock_wait_s=lock_wait_s,
            reconcile_chunk_pages=reconcile_chunk_pages,
        )
        table_results.append(res)

    tables_purged = 0
    purged_table_rows_deleted = 0
    base_cb_tripped = False
    # Missing-table detection compares the live table list with what the warehouse
    # knows, so it does not depend on which tables were swept this run. Skip it
    # only when the cycle was told to stop (e.g. the run was cancelled).
    if mode == "reconcile" and not (budget is not None and budget.stop_requested):
        live_table_ids = {str(t["id"]) for t in tables if t.get("id")}
        try:
            tables_purged, purged_table_rows_deleted, base_cb_tripped = _reconcile_missing_tables(
                conn,
                base_id=base_id,
                live_table_ids=live_table_ids,
                write_typed=write_typed,
                is_dlt_managed=is_dlt_managed,
                dlt_managed_schemas=dlt_managed_schemas,
                dual_write_raw_all_bases=dual_write_raw_all_bases,
                now_fn=now_fn,
                min_miss_gap_s=min_miss_gap_s,
            )
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            redacted = redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500)
            return BaseSyncResult(
                base_id=base_id,
                base_name=base_name,
                target_schema=target_schema,
                status="error",
                typed_skipped_dlt_managed=not write_typed,
                tables=table_results,
                error=redacted,
            )

    has_error = any(t.status == "error" for t in table_results)
    has_deferred = any(t.status == "deferred" for t in table_results)
    return BaseSyncResult(
        base_id=base_id,
        base_name=base_name,
        target_schema=target_schema,
        status="error" if has_error else ("deferred" if has_deferred else "ok"),
        typed_skipped_dlt_managed=not write_typed,
        tables=table_results,
        tables_purged=tables_purged,
        purged_table_rows_deleted=purged_table_rows_deleted,
        circuit_breaker_tripped=base_cb_tripped,
    )


def sync_hot_tier_from_env(conn: Any, env_hot_ids: Iterable[str] | None = None) -> int:
    """Pin the bases listed in ``AIRTABLE_SYNC_HOT_BASE_IDS`` (or ``env_hot_ids``) to ``tier = 'hot'``.

    The list is optional: automatic tiering (``tiering.py``) promotes and demotes
    every other base from observed record changes and never demotes a pinned one.
    Listing a base only adds it; removing it from the list hands it back to
    automatic tiering (which demotes it once idle). Returns the number of table
    rows promoted.
    """
    if env_hot_ids is None:
        pins = list(parse_hot_base_ids())
    else:
        pins = list(dict.fromkeys(str(b).strip() for b in env_hot_ids if str(b).strip()))
    if not pins:
        return 0
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SYNC_STATE_TABLE,))
        if not cur.fetchone()[0]:
            conn.commit()
            return 0
        cur.execute(
            f"""
            UPDATE {SYNC_STATE_TABLE}
            SET tier = 'hot', tier_changed_at = NOW(), updated_at = NOW()
            WHERE base_id = ANY(%s) AND tier <> 'hot'
            """,
            (pins,),
        )
        promoted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
    conn.commit()
    return promoted


def resolve_hot_base_ids(conn: Any, explicit_base_ids: Iterable[str] | None = None) -> list[str]:
    """Hot bases: explicit args, else ``tier = 'hot'`` in the DB plus any pinned in ``AIRTABLE_SYNC_HOT_BASE_IDS``."""
    if explicit_base_ids is not None:
        explicit = list(dict.fromkeys(str(bid).strip() for bid in explicit_base_ids if str(bid).strip()))
        if explicit:
            return explicit
    ids: set[str] = set(parse_hot_base_ids())
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (SYNC_STATE_TABLE,))
        if cur.fetchone()[0]:
            cur.execute(f"SELECT DISTINCT base_id FROM {SYNC_STATE_TABLE} WHERE tier = 'hot'")
            ids.update(str(bid) for (bid,) in cur.fetchall() if bid)
    conn.commit()
    return sorted(ids)


def hot_bases_kept_fresh(conn: Any, hot_ids: Iterable[str], *, stale_after_s: float, now: datetime) -> list[str]:
    """The hot bases the hot sync is actually keeping fresh (every table synced within ``stale_after_s``).

    The warm/cold sweep leaves only these out. A hot base whose hot sync is stopped,
    failing or behind stays in the warm/cold sweep, so it is never left unsynced.
    """
    ids = sorted({str(b) for b in hot_ids if b})
    if not ids:
        return []
    cutoff = now - timedelta(seconds=stale_after_s)
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT base_id
            FROM {SYNC_STATE_TABLE}
            WHERE base_id = ANY(%s)
            GROUP BY base_id
            HAVING bool_and(last_synced_at IS NOT NULL AND last_synced_at >= %s)
            """,
            (ids, cutoff),
        )
        fresh = sorted(str(r[0]) for r in cur.fetchall())
    conn.commit()
    return fresh


def _reconcilable_tables_sql(cur: Any) -> str:
    """FROM/WHERE over ``ops.airtable_sync_state`` rows (alias ``s``) a reconcile sweeps.

    Tables the sync does not read (excluded, waiting for a review, paused by drift)
    keep their old ``last_reconciled_at``; they are not part of reconcile coverage.
    Nor are tables or bases Airtable no longer lists (already counted as missing,
    waiting for the second miss that purges them). A table with no status row yet
    counts.
    """
    not_missing = (
        f"NOT EXISTS (SELECT 1 FROM {MISSING_OBJECTS_TABLE} m WHERE m.base_id = s.base_id "
        "AND ((m.object_type = 'table' AND m.table_id = s.table_id) OR m.object_type = 'base'))"
    )
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
    if not cur.fetchone()[0]:
        return f"FROM {SYNC_STATE_TABLE} s WHERE {not_missing}"
    return (
        f"FROM {SYNC_STATE_TABLE} s LEFT JOIN {TABLE_STATUS_TABLE} ts "
        "ON ts.base_id = s.base_id AND ts.table_id = s.table_id "
        f"WHERE (ts.sync_status IS NULL OR ts.sync_status = '{STATUS_SYNCING}') AND {not_missing}"
    )


def _load_reconcile_table_state(conn: Any) -> dict[str, dict[str, tuple[datetime | None, int]]]:
    """``{base_id: {table_id: (last_reconciled_at, row_count)}}`` for every table a reconcile sweeps."""
    with conn.cursor() as cur:
        cur.execute(f"SELECT s.base_id, s.table_id, s.last_reconciled_at, s.row_count {_reconcilable_tables_sql(cur)}")
        rows = cur.fetchall()
    conn.commit()
    out: dict[str, dict[str, tuple[datetime | None, int]]] = {}
    for bid, tid, last, count in rows:
        if bid and tid:
            if last is not None and last.tzinfo is None:
                last = last.replace(tzinfo=timezone.utc)
            out.setdefault(str(bid), {})[str(tid)] = (last, int(count or 0))
    return out


def _base_reconcile_stats(
    table_state: Mapping[str, Mapping[str, tuple[datetime | None, int]]],
) -> dict[str, tuple[datetime | None, int]]:
    """``{base_id: (oldest last_reconciled_at, total row_count)}``; None if any table was never reconciled."""
    stats: dict[str, tuple[datetime | None, int]] = {}
    for bid, tables in table_state.items():
        stamps = [last for last, _ in tables.values()]
        oldest = None if any(t is None for t in stamps) else min(stamps, default=None)
        stats[bid] = (oldest, sum(rows for _, rows in tables.values()))
    return stats


def _load_reconcile_base_stats(conn: Any) -> dict[str, tuple[datetime | None, int]]:
    """``{base_id: (oldest last_reconciled_at, total row_count)}`` from ``ops.airtable_sync_state``."""
    return _base_reconcile_stats(_load_reconcile_table_state(conn))


@dataclass(frozen=True)
class ReconcileCoverage:
    """How many swept tables have gone longer than ``max_age_s`` without a completed reconcile."""

    tables_total: int
    tables_overdue: int
    bases_overdue: int
    oldest_reconciled_at: datetime | None  # oldest COALESCE(last_reconciled_at, first_seen_at)


def reconcile_coverage(
    conn: Any,
    *,
    base_ids: Iterable[str],
    now: datetime,
    max_age_s: float,
) -> ReconcileCoverage:
    """Reconcile coverage of ``base_ids``: tables whose last full sweep (the only pass
    that detects hard deletes) finished more than ``max_age_s`` before ``now``.

    A table never reconciled counts from when the sync first saw it, so a table
    added since the last sweep is not overdue at once.
    """
    ids = sorted({str(b) for b in base_ids if b})
    if not ids:
        return ReconcileCoverage(0, 0, 0, None)
    cutoff = now - timedelta(seconds=max_age_s)
    with conn.cursor() as cur:
        where = _reconcilable_tables_sql(cur)
        cur.execute(
            f"""
            SELECT COUNT(*),
                   COUNT(*) FILTER (WHERE COALESCE(s.last_reconciled_at, s.first_seen_at) < %s),
                   COUNT(DISTINCT s.base_id) FILTER (WHERE COALESCE(s.last_reconciled_at, s.first_seen_at) < %s),
                   MIN(COALESCE(s.last_reconciled_at, s.first_seen_at))
            {where} AND s.base_id = ANY(%s)
            """,
            (cutoff, cutoff, ids),
        )
        total, overdue, bases_overdue, oldest = cur.fetchone()
    conn.commit()
    if oldest is not None and oldest.tzinfo is None:
        oldest = oldest.replace(tzinfo=timezone.utc)
    return ReconcileCoverage(int(total or 0), int(overdue or 0), int(bases_overdue or 0), oldest)


def order_bases_for_reconcile(
    bases: Iterable[Mapping[str, Any]],
    stats: Mapping[str, tuple[datetime | None, int]],
    *,
    now: datetime,
    interval_s: float,
) -> list[Mapping[str, Any]]:
    """Order bases so a time-budgeted reconcile is fair and finishes early.

    Most overdue first: never reconciled, then by how many reconcile intervals ago
    the base's oldest table was reconciled (rounded, so one daily cycle's bases tie
    whatever hour they ran). A base deferred by yesterday's budget is two cycles
    behind and goes before every base swept yesterday. Within a tie, the largest
    base (by stored row count) goes first, so the long bases start while every
    worker is free instead of running alone at the end.
    """

    def key(base: Mapping[str, Any]) -> tuple[float, int, str]:
        bid = str(base.get("id") or "")
        last, rows = stats.get(bid, (None, 0))
        if last is None:
            behind = math.inf
        else:
            if last.tzinfo is None:
                last = last.replace(tzinfo=timezone.utc)
            behind = float(round(max(0.0, (now - last).total_seconds()) / interval_s))
        return (-behind, -int(rows), bid)

    return sorted(bases, key=key)


_TIER_ORDER = {"hot": 0, "warm": 1, "cold": 2}


def _load_incremental_base_stats(conn: Any) -> dict[str, tuple[str, datetime | None]]:
    """``{base_id: (tier, oldest last_synced_at)}`` from ``ops.airtable_sync_state``."""
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT base_id,
                   CASE WHEN bool_or(tier = 'hot') THEN 'hot'
                        WHEN bool_or(tier = 'warm') THEN 'warm'
                        ELSE 'cold' END,
                   MIN(last_synced_at)
            FROM {SYNC_STATE_TABLE}
            GROUP BY base_id
            """
        )
        rows = cur.fetchall()
    conn.commit()
    return {str(bid): (str(tier), last) for bid, tier, last in rows if bid}


def order_bases_for_incremental(
    bases: Iterable[Mapping[str, Any]],
    stats: Mapping[str, tuple[str, datetime | None]],
) -> list[Mapping[str, Any]]:
    """Never-synced bases first, then warm before cold, each by oldest ``last_synced_at``.

    The warm/cold sweep runs every few minutes over every non-hot base; when a time
    budget cuts a run short, the bases it left are the stalest and go first next run.
    """
    epoch = datetime.min.replace(tzinfo=timezone.utc)

    def key(base: Mapping[str, Any]) -> tuple[int, int, datetime, str]:
        bid = str(base.get("id") or "")
        tier, last = stats.get(bid, ("warm", None))
        if last is None:
            return (0, 0, epoch, bid)
        if last.tzinfo is None:
            last = last.replace(tzinfo=timezone.utc)
        return (1, _TIER_ORDER.get(tier, 1), last, bid)

    return sorted(bases, key=key)


def run_sync_cycle(
    client: AirtableClient,
    conn: Any,
    *,
    mode: str = "incremental",
    tier: str = "warm",
    base_ids: Iterable[str] | None = None,
    exclude_base_ids: Iterable[str] | None = None,
    include_dlt_managed: bool = False,
    dual_write_raw_all_bases: bool = True,
    confirm_deletes_via_api: bool = True,
    require_requested_bases: bool = True,
    catalog_path: Path | None = None,
    now_fn: Any = None,
    secrets: Iterable[str] = (),
    max_workers: int = 1,
    conn_factory: Callable[[], Any] | None = None,
    budget: SweepBudget | None = None,
    reconcile_interval_s: float = 86_400,
    progress_fn: Callable[[BaseSyncResult, int, int], None] | None = None,
    lock_wait_s: float = 0,
    reconcile_chunk_pages: int = 0,
    stalest_first: bool = False,
    reconcile_due_after_s: float | None = None,
    reconcile_max_age_s: float | None = None,
) -> SyncCycleReport:
    """Run one sync cycle across selected Airtable bases.

    When ``max_workers > 1``, ``conn_factory`` is provided, and more than one base is
    selected, bases are synced concurrently across a bounded ``ThreadPoolExecutor``
    where each worker thread reuses one thread-local Postgres connection (closed
    unconditionally before returning). All shared schema/table DDL completes and
    commits on ``conn`` before any worker threads start.

    ``budget`` bounds the cycle (see ``SweepBudget``); bases it leaves unstarted are
    reported ``"deferred"``, not as errors. If the calling thread is interrupted
    (e.g. Dagster cancels the run), queued bases are cancelled and in-flight tables
    stop at their next page and roll back before the interrupt propagates.
    Reconcile cycles visit the most overdue, then largest, bases first
    (``order_bases_for_reconcile``). ``progress_fn(result, done, total)`` is called
    on the calling thread after each base. With ``stalest_first`` an incremental
    cycle visits warm bases before cold ones, each stalest first
    (``order_bases_for_incremental``), so bases a time budget defers go first next run.

    With ``reconcile_due_after_s`` a reconcile only sweeps what is due: a base is
    visited when one of its tables was last reconciled more than that long ago (or
    never), and inside it tables reconciled within the window are skipped
    (``"skipped_fresh"``). The reconcile can then run several times a day, each run
    taking up what the last one deferred, while every table is still swept at most
    once per window; missing tables and bases also count only one miss per window,
    so the two-sweep delete rules keep their spacing. With ``reconcile_max_age_s``
    the report says how many tables of the cycle's bases have gone longer than
    that without a completed reconcile (``reconcile_coverage``).
    """
    t0 = time.monotonic()
    budget = budget if budget is not None else SweepBudget()
    # CRITICAL DDL pre-step: complete & commit all shared schema/table DDL and
    # schema-name resolution on the main connection BEFORE spawning any workers so
    # worker threads never race on CREATE TABLE / ALTER TABLE on shared tables.
    ensure_sync_state_schema(conn)
    ensure_approvals_schema(conn)
    if dual_write_raw_all_bases:
        ensure_raw_all_bases_schema(conn)

    # Schemas the sync must not write typed tables into: frozen snapshots the
    # catalog declares, and any schema that still holds dlt or Fivetran tables.
    dlt_managed = load_dlt_managed_airtable_schemas(catalog_path) | load_legacy_held_schemas(conn)
    all_bases = client.list_bases()
    persisted_schemas = _load_persisted_base_schemas(conn)
    pinned = load_pinned_airtable_schemas(catalog_path)
    all_schema_names = resolve_base_schema_names(
        ((str(b["id"]), str(b.get("name") or b["id"])) for b in all_bases if b.get("id")),
        persisted=persisted_schemas,
        pinned=pinned,
        unavailable=dlt_managed,
    )
    adopt_pinned_schemas(conn, pinned=pinned, persisted=persisted_schemas, resolved=all_schema_names)

    include_set = {str(b).strip() for b in base_ids if str(b).strip()} if base_ids is not None else None
    exclude_set = {str(b).strip() for b in (exclude_base_ids or ()) if str(b).strip()}
    available_ids = {str(b["id"]) for b in all_bases if b.get("id")}
    missing_requested = (
        sorted(bid for bid in include_set if bid not in available_ids and bid not in exclude_set)
        if include_set is not None
        else []
    )

    selected: list[Mapping[str, Any]] = []
    seen_selected_ids: set[str] = set()
    for b in all_bases:
        raw_id = b.get("id")
        if not raw_id:
            continue
        bid = str(raw_id)
        if bid in seen_selected_ids:
            continue
        if (include_set is None or bid in include_set) and bid not in exclude_set:
            seen_selected_ids.add(bid)
            selected.append(b)

    cycle_now = (now_fn or (lambda: datetime.now(timezone.utc)))()
    cycle_base_ids = [str(b["id"]) for b in selected]
    fresh_tables_by_base: dict[str, frozenset[str]] = {}
    bases_not_due = 0
    due_window = mode == "reconcile" and bool(reconcile_due_after_s)
    if mode == "reconcile" and (len(selected) > 1 or due_window):
        table_state = _load_reconcile_table_state(conn)
        if len(selected) > 1:
            selected = order_bases_for_reconcile(
                selected,
                _base_reconcile_stats(table_state),
                now=cycle_now,
                interval_s=reconcile_interval_s,
            )
        if due_window:
            due_cutoff = cycle_now - timedelta(seconds=float(reconcile_due_after_s or 0))
            due: list[Mapping[str, Any]] = []
            for b in selected:
                known = table_state.get(str(b["id"]), {})
                fresh = frozenset(tid for tid, (last, _) in known.items() if last is not None and last >= due_cutoff)
                if known and len(fresh) == len(known):
                    bases_not_due += 1
                    continue
                fresh_tables_by_base[str(b["id"])] = fresh
                due.append(b)
            selected = due

    elif stalest_first and len(selected) > 1:
        selected = order_bases_for_incremental(selected, _load_incremental_base_stats(conn))

    miss_gap_s = float(reconcile_due_after_s) if due_window else None
    report = SyncCycleReport(mode=mode, status="ok", bases_scanned=len(selected), bases_not_due=bases_not_due)
    for missing_bid in missing_requested:
        if require_requested_bases or not selected:
            report.errors.append(
                {
                    "base_id": missing_bid,
                    "error": f"Requested base {missing_bid} was not found or is inaccessible to the Airtable token",
                }
            )
        else:
            logger.warning(
                "Skipping inaccessible hot/configured Airtable base %s (not visible to token); continuing with %d accessible base(s)",
                missing_bid,
                len(selected),
            )

    def _deferred_base(base: Mapping[str, Any]) -> BaseSyncResult:
        bid = str(base["id"])
        return BaseSyncResult(
            base_id=bid,
            base_name=str(base.get("name") or bid),
            target_schema=all_schema_names[bid],
            status="deferred",
        )

    def _run_one_base(base: Mapping[str, Any], active_conn: Any) -> BaseSyncResult:
        bid = str(base["id"])
        bname = str(base.get("name") or bid)
        if not budget.may_start():
            return _deferred_base(base)
        try:
            return sync_base(
                client,
                active_conn,
                base_id=bid,
                base_name=bname,
                target_schema=all_schema_names[bid],
                dlt_managed_schemas=dlt_managed,
                include_dlt_managed=include_dlt_managed,
                dual_write_raw_all_bases=dual_write_raw_all_bases,
                mode=mode,
                tier=tier,
                confirm_deletes_via_api=confirm_deletes_via_api,
                now_fn=now_fn,
                secrets=secrets,
                budget=budget,
                lock_wait_s=lock_wait_s,
                reconcile_chunk_pages=reconcile_chunk_pages,
                skip_table_ids=fresh_tables_by_base.get(bid, frozenset()),
                min_miss_gap_s=miss_gap_s,
            )
        except Exception as exc:
            try:
                active_conn.rollback()
            except Exception:
                pass
            redacted = redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500)
            return BaseSyncResult(
                base_id=bid,
                base_name=bname,
                target_schema=all_schema_names[bid],
                status="error",
                error=redacted,
            )

    effective_workers = (
        min(max_workers, len(selected), MAX_SYNC_WORKERS)
        if max_workers > 1 and conn_factory is not None and len(selected) > 1
        else 1
    )

    if effective_workers == 1:
        base_results = []
        for done, base in enumerate(selected, start=1):
            bres = _run_one_base(base, conn)
            base_results.append(bres)
            if progress_fn is not None:
                progress_fn(bres, done, len(selected))
    else:
        # Close the read transaction opened by _load_persisted_base_schemas() so the main
        # connection does not sit idle-in-transaction while worker threads execute.
        conn.commit()
        worker_local = threading.local()
        conns_lock = threading.Lock()
        opened_conns: list[Any] = []

        def _get_worker_conn() -> Any:
            wconn = getattr(worker_local, "conn", None)
            if wconn is None or getattr(wconn, "closed", 0):
                wconn = conn_factory()
                with conns_lock:
                    opened_conns.append(wconn)
                worker_local.conn = wconn
            return wconn

        def _worker(base: Mapping[str, Any]) -> BaseSyncResult:
            bid = str(base["id"])
            bname = str(base.get("name") or bid)
            try:
                wconn = _get_worker_conn()
            except Exception as exc:
                redacted = redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500)
                return BaseSyncResult(
                    base_id=bid,
                    base_name=bname,
                    target_schema=all_schema_names[bid],
                    status="error",
                    error=redacted,
                )
            res = _run_one_base(base, wconn)
            if getattr(wconn, "closed", 0):
                worker_local.conn = None
            else:
                try:
                    wconn.rollback()
                except Exception:
                    worker_local.conn = None
                    try:
                        wconn.close()
                    except Exception:
                        pass
            return res

        ordered_results: list[BaseSyncResult | None] = [None] * len(selected)
        executor = ThreadPoolExecutor(max_workers=effective_workers, thread_name_prefix="airtable-sync")
        try:
            future_to_idx = {
                executor.submit(_worker, base): idx for idx, base in enumerate(selected)
            }
            done = 0
            for fut in as_completed(future_to_idx):
                idx = future_to_idx[fut]
                base = selected[idx]
                try:
                    ordered_results[idx] = fut.result()
                except Exception as exc:
                    bid = str(base["id"])
                    bname = str(base.get("name") or bid)
                    redacted = redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500)
                    ordered_results[idx] = BaseSyncResult(
                        base_id=bid,
                        base_name=bname,
                        target_schema=all_schema_names[bid],
                        status="error",
                        error=redacted,
                    )
                done += 1
                if progress_fn is not None:
                    progress_fn(ordered_results[idx], done, len(selected))
        except BaseException:
            # Interrupted (e.g. Dagster cancelled the run at max_runtime). A plain
            # `with ThreadPoolExecutor` would keep draining every queued base after
            # the run was marked failed (a cancelled run kept writing for 40 min).
            # Drop the queue and make in-flight tables roll back at their next page.
            budget.request_stop()
            executor.shutdown(wait=True, cancel_futures=True)
            raise
        else:
            executor.shutdown(wait=True)
        finally:
            with conns_lock:
                to_close = list(opened_conns)
                opened_conns.clear()
            for wconn in to_close:
                try:
                    if not getattr(wconn, "closed", 0):
                        wconn.close()
                except Exception:
                    pass
        base_results = [r for r in ordered_results if r is not None]

    for bres in base_results:
        bid = bres.base_id
        bname = bres.base_name
        report.base_results.append(bres)
        if bres.typed_skipped_dlt_managed:
            report.bases_skipped_dlt_managed += 1
        if bres.status == "ok":
            report.bases_synced += 1
        elif bres.status == "deferred":
            report.bases_deferred += 1
        elif bres.status == "error" and bres.error:
            report.errors.append({"base_id": bid, "base_name": bname, "error": bres.error})

        report.rows_deleted += bres.purged_table_rows_deleted
        if bres.circuit_breaker_tripped:
            report.circuit_breakers_tripped += 1

        for tres in bres.tables:
            report.rows_fetched += tres.rows_fetched
            report.rows_written_typed += tres.rows_written_typed
            report.rows_written_raw += tres.rows_written_raw
            report.rows_deleted += tres.rows_deleted
            if tres.circuit_breaker_tripped:
                report.circuit_breakers_tripped += 1
            if tres.status == "ok":
                report.tables_synced += 1
            elif tres.status == "skipped_excluded":
                report.tables_excluded += 1
            elif tres.status == "deferred":
                report.tables_deferred += 1
            elif tres.status == "skipped_fresh":
                report.tables_fresh += 1
            elif tres.status == "skipped_locked":
                report.tables_skipped_locked += 1
            elif tres.status == "error":
                report.tables_errored += 1
                report.errors.append(
                    {
                        "base_id": bid,
                        "table_id": tres.table_id,
                        "table_name": tres.table_name,
                        "error": tres.error,
                    }
                )

    if mode == "reconcile" and include_set is None and not exclude_set and available_ids:
        active_schemas = {all_schema_names[bid] for bid in available_ids if bid in all_schema_names}
        try:
            _bases_purged, missing_base_rows_deleted, base_prune_cb = _reconcile_missing_bases(
                conn,
                available_ids=available_ids,
                active_schemas=active_schemas,
                dlt_managed_schemas=dlt_managed,
                include_dlt_managed=include_dlt_managed,
                dual_write_raw_all_bases=dual_write_raw_all_bases,
                now_fn=now_fn,
                min_miss_gap_s=miss_gap_s,
            )
            report.rows_deleted += missing_base_rows_deleted
            if base_prune_cb:
                report.circuit_breakers_tripped += 1
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            report.errors.append(
                {
                    "base_id": "*",
                    "error": redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500),
                }
            )

    if report.bases_deferred or report.tables_deferred:
        logger.warning(
            "Airtable %s cycle hit its time budget: %d base(s) and %d table(s) deferred to the next cycle",
            mode,
            report.bases_deferred,
            report.tables_deferred,
        )
    if mode == "reconcile" and reconcile_max_age_s:
        try:
            coverage = reconcile_coverage(
                conn,
                base_ids=cycle_base_ids,
                now=(now_fn or (lambda: datetime.now(timezone.utc)))(),
                max_age_s=float(reconcile_max_age_s),
            )
            report.coverage_checked = True
            report.tables_overdue = coverage.tables_overdue
            report.bases_overdue = coverage.bases_overdue
            report.oldest_reconciled_at = coverage.oldest_reconciled_at
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            report.errors.append(
                {
                    "base_id": "*",
                    "error": "reconcile coverage check failed: "
                    + redact_secrets(f"{type(exc).__name__}: {exc}", secrets, max_chars=500),
                }
            )
    report.duration_ms = int((time.monotonic() - t0) * 1000)
    if report.errors:
        report.status = "error" if report.tables_synced == 0 and report.bases_synced == 0 else "partial_error"
    return report


def run_hot_sync(
    client: AirtableClient,
    conn: Any,
    *,
    base_ids: Iterable[str] | None = None,
    include_dlt_managed: bool = False,
    dual_write_raw_all_bases: bool = True,
    catalog_path: Path | None = None,
    now_fn: Any = None,
    secrets: Iterable[str] = (),
    max_workers: int = 1,
    conn_factory: Callable[[], Any] | None = None,
    lock_wait_s: float = 0,
) -> SyncCycleReport:
    """Run incremental sync over hot bases (or ad-hoc ``base_ids`` without making them hot)."""
    ensure_sync_state_schema(conn)
    sync_hot_tier_from_env(conn)
    explicit = [str(b).strip() for b in base_ids if str(b).strip()] if base_ids is not None else None
    hot_ids = resolve_hot_base_ids(conn, explicit)
    if not hot_ids:
        return SyncCycleReport(mode="hot", status="ok")
    # Ad-hoc `run-hot --base-id X` does not permanently mark X as tier='hot'.
    effective_tier = "warm" if explicit else "hot"
    report = run_sync_cycle(
        client,
        conn,
        mode="incremental",
        tier=effective_tier,
        base_ids=hot_ids,
        include_dlt_managed=include_dlt_managed,
        dual_write_raw_all_bases=dual_write_raw_all_bases,
        require_requested_bases=bool(explicit),
        catalog_path=catalog_path,
        now_fn=now_fn,
        secrets=secrets,
        max_workers=max_workers,
        conn_factory=conn_factory,
        lock_wait_s=lock_wait_s,
    )
    report.mode = "hot"
    return report


def run_warm_cold_sync(
    client: AirtableClient,
    conn: Any,
    *,
    base_ids: Iterable[str] | None = None,
    include_dlt_managed: bool = False,
    dual_write_raw_all_bases: bool = True,
    catalog_path: Path | None = None,
    now_fn: Any = None,
    secrets: Iterable[str] = (),
    max_workers: int = 1,
    conn_factory: Callable[[], Any] | None = None,
    budget: SweepBudget | None = None,
    lock_wait_s: float = 0,
    hot_stale_after_s: float = 600,
) -> SyncCycleReport:
    """Run incremental sync over every non-hot base (or explicit ``base_ids``), stalest first.

    Hot bases are left out only while the hot sync keeps them fresher than
    ``hot_stale_after_s`` (``hot_bases_kept_fresh``).
    """
    ensure_sync_state_schema(conn)
    sync_hot_tier_from_env(conn)
    hot_ids: list[str] = []
    if base_ids is None:
        now = (now_fn or (lambda: datetime.now(timezone.utc)))()
        hot_ids = hot_bases_kept_fresh(
            conn, resolve_hot_base_ids(conn), stale_after_s=hot_stale_after_s, now=now
        )
    report = run_sync_cycle(
        client,
        conn,
        mode="incremental",
        tier="warm",
        base_ids=base_ids,
        exclude_base_ids=hot_ids,
        include_dlt_managed=include_dlt_managed,
        dual_write_raw_all_bases=dual_write_raw_all_bases,
        catalog_path=catalog_path,
        now_fn=now_fn,
        secrets=secrets,
        max_workers=max_workers,
        conn_factory=conn_factory,
        budget=budget,
        lock_wait_s=lock_wait_s,
        stalest_first=True,
    )
    report.mode = "warm_cold"
    return report


def run_reconcile(
    client: AirtableClient,
    conn: Any,
    *,
    base_ids: Iterable[str] | None = None,
    include_dlt_managed: bool = False,
    dual_write_raw_all_bases: bool = True,
    confirm_deletes_via_api: bool = True,
    catalog_path: Path | None = None,
    now_fn: Any = None,
    secrets: Iterable[str] = (),
    max_workers: int = 1,
    conn_factory: Callable[[], Any] | None = None,
    budget: SweepBudget | None = None,
    reconcile_interval_s: float = 86_400,
    progress_fn: Callable[[BaseSyncResult, int, int], None] | None = None,
    lock_wait_s: float = 0,
    reconcile_chunk_pages: int = 0,
    due_after_s: float | None = None,
    max_age_s: float | None = None,
) -> SyncCycleReport:
    """Run daily full reconciliation + safe hard-delete detection.

    With ``due_after_s`` only bases and tables not reconciled within that window are
    swept, so the job can run every few hours and take up whatever the last run
    deferred; ``max_age_s`` fills the report's coverage counts (see ``run_sync_cycle``).

    With a ``budget``, bases the budget leaves unswept are reported as deferred and
    go first next time (most overdue first). Hard-delete safety is per table and
    unchanged: a record is deleted only after two consecutive reconcile sweeps of
    its table missed it (or one miss plus a 404), past the 10-minute grace period,
    and never when more than 5% (and more than 10 rows) of the table would go.
    """
    return run_sync_cycle(
        client,
        conn,
        mode="reconcile",
        tier="warm",
        base_ids=base_ids,
        include_dlt_managed=include_dlt_managed,
        dual_write_raw_all_bases=dual_write_raw_all_bases,
        confirm_deletes_via_api=confirm_deletes_via_api,
        catalog_path=catalog_path,
        now_fn=now_fn,
        secrets=secrets,
        max_workers=max_workers,
        conn_factory=conn_factory,
        budget=budget,
        reconcile_interval_s=reconcile_interval_s,
        progress_fn=progress_fn,
        lock_wait_s=lock_wait_s,
        reconcile_chunk_pages=reconcile_chunk_pages,
        reconcile_due_after_s=due_after_s,
        reconcile_max_age_s=max_age_s,
    )


def create_reconcile_client(settings: AirtableSyncSettings) -> AirtableClient:
    return AirtableClient.for_reconcile(settings.require_pat(), settings)
