"""Configuration, target schema naming, and credential encryption for orchard_sync."""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass, field

from cryptography.fernet import Fernet, InvalidToken

MAX_PG_IDENTIFIER_BYTES = 63
ORCHARD_TARGET_PREFIX = "base_orchard_"
# Orchard database statuses that discovery enrolls (and counts for schema disambiguation).
READY_DB_STATUSES = frozenset({"ready", "running", "healthy", "active"})
_NON_IDENT_RE = re.compile(r"[^a-z0-9]+")
_VALID_SCHEMA_RE = re.compile(r"^base_orchard_[a-z0-9][a-z0-9_]*$")


@dataclass(frozen=True)
class SyncSettings:
    """Runtime settings for the adaptive Orchard Postgres sync engine."""

    warehouse_url: str = field(repr=False)
    encryption_key: str = field(repr=False)
    hot_interval_s: int = 60
    warm_interval_s: int = 300
    cold_interval_s: int = 1800
    hot_window_s: int = 600
    warm_window_s: int = 86_400
    reconcile_interval_s: int = 86_400
    small_table_row_threshold: int = 50_000
    large_unindexed_interval_s: int = 1800
    watermark_overlap_s: int = 5
    max_concurrency: int = 12
    source_connect_timeout_s: int = 10
    source_statement_timeout_ms: int = 30_000
    source_copy_statement_timeout_ms: int = 300_000
    source_lock_timeout_ms: int = 2_000
    source_idle_in_tx_timeout_ms: int = 15_000
    warehouse_lock_timeout_ms: int = 10_000
    warehouse_statement_timeout_ms: int = 300_000
    # Tables with a single integer primary key and at least this many live rows
    # are copied in primary-key ranges of this many rows, one source COPY and one
    # warehouse transaction per range, so no statement has to move the whole
    # table inside source_copy_statement_timeout_ms / warehouse_statement_timeout_ms.
    copy_chunk_rows: int = 250_000
    # Wall-clock budget per database per run for chunked copies. A chunked copy
    # that runs past it stops after the current range and resumes from there on
    # the next run, so a table of any size never pushes a run past the job's
    # dagster/max_runtime (30 min).
    chunked_copy_budget_s: int = 900
    source_sslmode: str = "require"

    def __post_init__(self) -> None:
        if not self.warehouse_url:
            raise ValueError("warehouse_url must be non-empty")
        validate_encryption_key(self.encryption_key)
        for field_name in (
            "hot_interval_s",
            "warm_interval_s",
            "cold_interval_s",
            "hot_window_s",
            "warm_window_s",
            "reconcile_interval_s",
            "small_table_row_threshold",
            "large_unindexed_interval_s",
            "max_concurrency",
            "source_connect_timeout_s",
            "source_statement_timeout_ms",
            "source_copy_statement_timeout_ms",
            "source_lock_timeout_ms",
            "source_idle_in_tx_timeout_ms",
            "warehouse_lock_timeout_ms",
            "warehouse_statement_timeout_ms",
            "copy_chunk_rows",
            "chunked_copy_budget_s",
        ):
            if getattr(self, field_name) <= 0:
                raise ValueError(f"{field_name} must be positive")
        if self.watermark_overlap_s < 0:
            raise ValueError("watermark_overlap_s must be non-negative")

    @property
    def source_session_options(self) -> str:
        return (
            "-c default_transaction_read_only=on "
            f"-c statement_timeout={self.source_statement_timeout_ms} "
            f"-c lock_timeout={self.source_lock_timeout_ms} "
            f"-c idle_in_transaction_session_timeout={self.source_idle_in_tx_timeout_ms} "
            f"-c application_name={application_name()}"
        )

    @property
    def warehouse_session_options(self) -> str:
        return (
            f"-c lock_timeout={self.warehouse_lock_timeout_ms} "
            f"-c statement_timeout={self.warehouse_statement_timeout_ms} "
            "-c client_connection_check_interval=10000 "
            f"-c application_name={application_name()}"
        )

    @classmethod
    def from_env(
        cls,
        *,
        warehouse_url: str | None = None,
        encryption_key: str | None = None,
        source_sslmode: str | None = None,
    ) -> "SyncSettings":
        url = resolve_warehouse_url(warehouse_url)
        key = encryption_key or os.environ.get("ORCHARD_SYNC_ENCRYPTION_KEY") or ""
        return cls(
            warehouse_url=url,
            encryption_key=key,
            hot_interval_s=_env_int("ORCHARD_SYNC_HOT_INTERVAL_S", 60),
            warm_interval_s=_env_int("ORCHARD_SYNC_WARM_INTERVAL_S", 300),
            cold_interval_s=_env_int("ORCHARD_SYNC_COLD_INTERVAL_S", 1800),
            hot_window_s=_env_int("ORCHARD_SYNC_HOT_WINDOW_S", 600),
            warm_window_s=_env_int("ORCHARD_SYNC_WARM_WINDOW_S", 86_400),
            reconcile_interval_s=_env_int("ORCHARD_SYNC_RECONCILE_INTERVAL_S", 86_400),
            small_table_row_threshold=_env_int("ORCHARD_SYNC_SMALL_TABLE_ROWS", 50_000),
            large_unindexed_interval_s=_env_int("ORCHARD_SYNC_LARGE_UNINDEXED_INTERVAL_S", 1800),
            watermark_overlap_s=_env_int("ORCHARD_SYNC_WATERMARK_OVERLAP_S", 5),
            max_concurrency=_env_int("ORCHARD_SYNC_MAX_CONCURRENCY", 12),
            source_statement_timeout_ms=_env_int("ORCHARD_SYNC_SOURCE_STATEMENT_TIMEOUT_MS", 30_000),
            source_copy_statement_timeout_ms=_env_int("ORCHARD_SYNC_SOURCE_COPY_STATEMENT_TIMEOUT_MS", 300_000),
            copy_chunk_rows=_env_int("ORCHARD_SYNC_COPY_CHUNK_ROWS", 250_000),
            chunked_copy_budget_s=_env_int("ORCHARD_SYNC_CHUNKED_COPY_BUDGET_S", 900),
            source_sslmode=source_sslmode or os.environ.get("ORCHARD_SYNC_SOURCE_SSLMODE", "require"),
        )


@dataclass(frozen=True)
class OrchardSyncTarget:
    """One Orchard CNPG Postgres database onboarded into orchard_sync."""

    database_id: str
    project_id: str
    project_slug: str
    db_name: str
    target_schema: str
    internal_host: str
    port: int
    reader_user: str
    password: str
    ro_host: str | None = None
    replicas: int = 1
    sync_tier: str = "auto"
    enabled: bool = True
    excluded_reason: str | None = None

    def __post_init__(self) -> None:
        if not _VALID_SCHEMA_RE.match(self.target_schema):
            raise ValueError(f"Invalid Orchard target_schema: {self.target_schema!r}")
        if len(self.target_schema.encode("utf-8")) > MAX_PG_IDENTIFIER_BYTES:
            raise ValueError(f"target_schema exceeds {MAX_PG_IDENTIFIER_BYTES} bytes: {self.target_schema!r}")
        if self.sync_tier not in {"auto", "hot", "warm", "cold"}:
            raise ValueError(f"Invalid sync_tier: {self.sync_tier!r}")

    def __repr__(self) -> str:
        return (
            f"OrchardSyncTarget(database_id={self.database_id!r}, "
            f"target_schema={self.target_schema!r}, internal_host={self.internal_host!r}, "
            f"replicas={self.replicas!r}, enabled={self.enabled!r})"
        )


def resolve_warehouse_url(explicit: str | None = None) -> str:
    """Resolve the warehouse DSN from explicit arg, env, or ``WAREHOUSE_COOLIFY_URL``."""
    url = (
        explicit
        or os.environ.get("ORCHARD_SYNC_WAREHOUSE_URL")
        or os.environ.get("WAREHOUSE_COOLIFY_URL")
        or ""
    ).strip()
    if not url:
        raise ValueError("ORCHARD_SYNC_WAREHOUSE_URL or WAREHOUSE_COOLIFY_URL must be set")
    return url


DEFAULT_APPLICATION_NAME = "orchard-sync"
APPLICATION_NAME_VAR = "ORCHARD_SYNC_APPLICATION_NAME"


def application_name() -> str:
    """``application_name`` for every connection: ORCHARD_SYNC_APPLICATION_NAME or ``orchard-sync``.

    bin/warehouse-orchard-sync sets it so elevated runs are labelled in pg_stat_activity.
    Limited to characters that are safe inside a libpq ``options`` string.
    """
    raw = os.environ.get(APPLICATION_NAME_VAR) or ""
    cleaned = re.sub(r"[^A-Za-z0-9_.:-]+", "-", raw.strip()).strip("-")[:63]
    return cleaned or DEFAULT_APPLICATION_NAME


def default_warehouse_session_options() -> str:
    """Default safe session options for read/admin CLI calls that do not need SyncSettings."""
    return (
        "-c lock_timeout=10000 "
        "-c statement_timeout=300000 "
        "-c client_connection_check_interval=10000 "
        f"-c application_name={application_name()}"
    )


def truncate_pg_identifier(name: str, *, suffix: str = "", hash_len: int = 8) -> str:
    """Truncate ``name + suffix`` deterministically to at most 63 UTF-8 bytes."""
    full = f"{name}{suffix}"
    raw_bytes = full.encode("utf-8")
    if len(raw_bytes) <= MAX_PG_IDENTIFIER_BYTES:
        return full
    digest = hashlib.sha256(raw_bytes).hexdigest()[:hash_len]
    tail = f"_{digest}{suffix}"
    max_prefix_bytes = MAX_PG_IDENTIFIER_BYTES - len(tail.encode("utf-8"))
    if max_prefix_bytes < 1:
        raise ValueError(f"Identifier suffix too long for 63-byte limit: {suffix!r}")
    prefix = name.encode("utf-8")[:max_prefix_bytes].decode("utf-8", errors="ignore").rstrip("_")
    return f"{prefix}{tail}"


def target_table_name(source_schema: str, table_name: str) -> str:
    """Map a source ``(schema, table)`` into a safe table name inside ``base_orchard_*``."""
    raw = table_name if source_schema == "public" else f"{source_schema}__{table_name}"
    return truncate_pg_identifier(raw)


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return int(raw.strip())


def _slug_part(value: str) -> str:
    cleaned = _NON_IDENT_RE.sub("_", value.lower()).strip("_")
    return cleaned


def sanitize_target_schema(
    project_slug: str,
    db_label: str | None = None,
    *,
    include_db_label: bool = False,
) -> str:
    """Build a valid, deterministic ``base_orchard_<project>[_<db>]`` schema name."""
    proj = _slug_part(project_slug)
    if not proj:
        raise ValueError(f"project_slug has no valid identifier characters: {project_slug!r}")
    parts = [proj]
    if include_db_label and db_label:
        label = _slug_part(db_label)
        if label and label != proj and label != "db":
            parts.append(label)
    suffix = "_".join(parts)
    candidate = truncate_pg_identifier(f"{ORCHARD_TARGET_PREFIX}{suffix}")
    if not _VALID_SCHEMA_RE.match(candidate):
        raise ValueError(f"Derived invalid target schema {candidate!r} from {project_slug!r}")
    return candidate


def resolve_probe_host(target: OrchardSyncTarget) -> str:
    """Return the primary host for ``pg_stat_user_tables`` probing.

    PostgreSQL physical standbys do not populate ``pg_stat_user_tables`` DML
    counters during WAL replay, so stats probes must always hit the primary.
    """
    return target.internal_host


def resolve_read_replica_host(target: OrchardSyncTarget) -> str | None:
    """Return the CNPG ``-ro`` host for bulk COPY offload when ``replicas > 1``."""
    if target.replicas > 1 and target.ro_host and target.ro_host != target.internal_host:
        return target.ro_host
    return None


def resolve_source_host(target: OrchardSyncTarget) -> str:
    """Return the preferred host for data reads (``-ro`` when ``replicas > 1``)."""
    return resolve_read_replica_host(target) or target.internal_host


def generate_encryption_key() -> str:
    """Generate a fresh Fernet key suitable for ``ORCHARD_SYNC_ENCRYPTION_KEY``."""
    return Fernet.generate_key().decode("ascii")


def validate_encryption_key(key: str) -> None:
    """Fail closed if the Fernet encryption key is missing or malformed."""
    if not key or not key.strip():
        raise ValueError("ORCHARD_SYNC_ENCRYPTION_KEY must be set")
    try:
        Fernet(key.encode("ascii"))
    except Exception as exc:
        raise ValueError("ORCHARD_SYNC_ENCRYPTION_KEY is not a valid Fernet key") from exc


def encrypt_password(plaintext: str, key: str) -> str:
    """Encrypt a source DB password for storage in ``private.orchard_sync_targets``."""
    validate_encryption_key(key)
    if not plaintext:
        raise ValueError("Cannot encrypt an empty password")
    return Fernet(key.encode("ascii")).encrypt(plaintext.encode("utf-8")).decode("ascii")


def decrypt_password(ciphertext: str, key: str) -> str:
    """Decrypt a stored source DB password without exposing plaintext on error."""
    validate_encryption_key(key)
    try:
        return Fernet(key.encode("ascii")).decrypt(ciphertext.encode("ascii")).decode("utf-8")
    except InvalidToken as exc:
        raise ValueError("Failed to decrypt stored Orchard DB password (wrong key or corrupt token)") from exc
