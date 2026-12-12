"""Immutable versioned approval specs (ops.orchard_sync_approvals) and table status visibility."""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping

from .config import target_table_name
from .introspect import (
    CatalogColumn,
    ColumnSpec,
    RedactRule,
    TableMetadata,
    compute_schema_hash,
    compute_table_schema_fingerprint,
    normalize_pg_type_for_fingerprint,
)

APPROVALS_TABLE = "ops.orchard_sync_approvals"
TABLE_STATUS_TABLE = "ops.orchard_sync_table_status"
_CATALOG_DATABASES_TABLE = "ops.orchard_catalog_databases"
_CATALOG_COLUMNS_TABLE = "ops.orchard_catalog_columns"

VALID_DB_ACTIONS = frozenset({"include", "exclude_db"})
VALID_TABLE_ACTIONS = frozenset({"include", "exclude"})
VALID_COLUMN_ACTIONS = frozenset({"include", "exclude", "redact_regex"})
ALLOWED_REGEX_FLAGS = frozenset({"g", "i", "n", "m", "s", "x"})

STATUS_SYNCING = "syncing"
STATUS_PENDING_INITIAL_REVIEW = "pending_initial_review"
STATUS_DRIFT_PAUSED = "drift_paused"
STATUS_EXCLUDED = "excluded"
STATUS_ERROR = "error"


class ApprovalValidationError(ValueError):
    """Raised when an approval specification fails fail-closed validation."""


@dataclass(frozen=True)
class TableApproval:
    approval_id: str
    database_id: str
    target_schema: str
    source_schema: str
    table_name: str
    version: int
    is_current: bool
    approved_at: datetime
    approved_by: str
    ops_run_ref: str
    db_action: str
    table_action: str
    table_schema_fingerprint: str | None
    column_rules: dict[str, dict[str, Any]]
    rationale: str


@dataclass(frozen=True)
class TableStatusRecord:
    database_id: str
    target_schema: str
    source_schema: str
    table_name: str
    warehouse_table_name: str
    sync_status: str
    status_reason: str | None = None
    live_schema_fingerprint: str | None = None
    approved_schema_fingerprint: str | None = None
    drift_detected_at: datetime | None = None
    drift_diff_json: dict[str, Any] | None = None
    excluded_columns: tuple[str, ...] = ()
    redacted_columns: tuple[str, ...] = ()
    last_synced_at: datetime | None = None
    approval_id: str | None = None
    approval_version: int | None = None
    ops_run_ref: str | None = None
    updated_at: datetime | None = None


def ensure_approvals_schema(conn: Any) -> None:
    """Create ``ops.orchard_sync_approvals`` and ``ops.orchard_sync_table_status`` with to_regclass fast path."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
            (APPROVALS_TABLE, TABLE_STATUS_TABLE),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return

        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {APPROVALS_TABLE} (
                approval_id UUID PRIMARY KEY,
                database_id TEXT NOT NULL,
                target_schema TEXT NOT NULL,
                source_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                version INTEGER NOT NULL CHECK (version >= 1),
                is_current BOOLEAN NOT NULL DEFAULT TRUE,
                approved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                approved_by TEXT NOT NULL,
                ops_run_ref TEXT NOT NULL,
                db_action TEXT NOT NULL CHECK (db_action IN ('include', 'exclude_db')),
                table_action TEXT NOT NULL CHECK (table_action IN ('include', 'exclude')),
                table_schema_fingerprint TEXT,
                column_rules_json JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                rationale TEXT NOT NULL DEFAULT ''
            );
            CREATE UNIQUE INDEX IF NOT EXISTS orchard_sync_approvals_current_uidx
                ON {APPROVALS_TABLE} (database_id, source_schema, table_name)
                WHERE is_current;
            CREATE UNIQUE INDEX IF NOT EXISTS orchard_sync_approvals_version_uidx
                ON {APPROVALS_TABLE} (database_id, source_schema, table_name, version);
            CREATE INDEX IF NOT EXISTS orchard_sync_approvals_db_current_idx
                ON {APPROVALS_TABLE} (database_id, is_current);
            CREATE INDEX IF NOT EXISTS orchard_sync_approvals_schema_current_idx
                ON {APPROVALS_TABLE} (target_schema, is_current);

            CREATE TABLE IF NOT EXISTS {TABLE_STATUS_TABLE} (
                database_id TEXT NOT NULL,
                target_schema TEXT NOT NULL,
                source_schema TEXT NOT NULL,
                table_name TEXT NOT NULL,
                warehouse_table_name TEXT NOT NULL,
                sync_status TEXT NOT NULL CHECK (
                    sync_status IN ('syncing', 'pending_initial_review', 'drift_paused', 'excluded', 'error')
                ),
                status_reason TEXT,
                live_schema_fingerprint TEXT,
                approved_schema_fingerprint TEXT,
                drift_detected_at TIMESTAMPTZ,
                drift_diff_json JSONB,
                excluded_columns TEXT[] NOT NULL DEFAULT '{{}}',
                redacted_columns TEXT[] NOT NULL DEFAULT '{{}}',
                last_synced_at TIMESTAMPTZ,
                approval_id UUID,
                approval_version INTEGER,
                ops_run_ref TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (database_id, source_schema, table_name)
            );
            CREATE INDEX IF NOT EXISTS orchard_sync_table_status_schema_idx
                ON {TABLE_STATUS_TABLE} (target_schema, warehouse_table_name);
            CREATE INDEX IF NOT EXISTS orchard_sync_table_status_status_idx
                ON {TABLE_STATUS_TABLE} (sync_status);
            """
        )
    conn.commit()


def _row_to_approval(row: tuple[Any, ...]) -> TableApproval:
    rules = row[13] if isinstance(row[13], dict) else json.loads(row[13] or "{}")
    return TableApproval(
        approval_id=str(row[0]),
        database_id=row[1],
        target_schema=row[2],
        source_schema=row[3],
        table_name=row[4],
        version=int(row[5]),
        is_current=bool(row[6]),
        approved_at=row[7],
        approved_by=row[8],
        ops_run_ref=row[9],
        db_action=row[10],
        table_action=row[11],
        table_schema_fingerprint=row[12],
        column_rules=rules,
        rationale=row[14] or "",
    )


def load_current_approvals(
    conn: Any,
    database_id: str,
) -> tuple[TableApproval | None, dict[tuple[str, str], TableApproval]]:
    """Load current DB-level approval (if any) and current per-table approvals for ``database_id``."""
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                approval_id, database_id, target_schema, source_schema, table_name,
                version, is_current, approved_at, approved_by, ops_run_ref,
                db_action, table_action, table_schema_fingerprint, column_rules_json, rationale
            FROM {APPROVALS_TABLE}
            WHERE database_id = %s AND is_current = TRUE
            """,
            (database_id,),
        )
        rows = cur.fetchall()

    db_approval: TableApproval | None = None
    table_approvals: dict[tuple[str, str], TableApproval] = {}
    for row in rows:
        app = _row_to_approval(row)
        if app.source_schema == "*" and app.table_name == "*":
            db_approval = app
        else:
            table_approvals[(app.source_schema, app.table_name)] = app
    return db_approval, table_approvals


def _row_to_table_status(row: tuple[Any, ...]) -> TableStatusRecord:
    drift_diff = row[10]
    if isinstance(drift_diff, str):
        drift_diff = json.loads(drift_diff)
    return TableStatusRecord(
        database_id=row[0],
        target_schema=row[1],
        source_schema=row[2],
        table_name=row[3],
        warehouse_table_name=row[4],
        sync_status=row[5],
        status_reason=row[6],
        live_schema_fingerprint=row[7],
        approved_schema_fingerprint=row[8],
        drift_detected_at=row[9],
        drift_diff_json=drift_diff,
        excluded_columns=tuple(row[11] or ()),
        redacted_columns=tuple(row[12] or ()),
        last_synced_at=row[13],
        approval_id=str(row[14]) if row[14] is not None else None,
        approval_version=int(row[15]) if row[15] is not None else None,
        ops_run_ref=row[16],
        updated_at=row[17],
    )


def load_table_statuses(conn: Any, database_id: str) -> dict[tuple[str, str], TableStatusRecord]:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                database_id, target_schema, source_schema, table_name, warehouse_table_name,
                sync_status, status_reason, live_schema_fingerprint, approved_schema_fingerprint,
                drift_detected_at, drift_diff_json, excluded_columns, redacted_columns,
                last_synced_at, approval_id, approval_version, ops_run_ref, updated_at
            FROM {TABLE_STATUS_TABLE}
            WHERE database_id = %s
            """,
            (database_id,),
        )
        rows = cur.fetchall()
    return {(r[2], r[3]): _row_to_table_status(r) for r in rows}


def _upsert_table_status_cur(cur: Any, status: TableStatusRecord) -> None:
    cur.execute(
        f"""
        INSERT INTO {TABLE_STATUS_TABLE} (
            database_id, target_schema, source_schema, table_name, warehouse_table_name,
            sync_status, status_reason, live_schema_fingerprint, approved_schema_fingerprint,
            drift_detected_at, drift_diff_json, excluded_columns, redacted_columns,
            last_synced_at, approval_id, approval_version, ops_run_ref, updated_at
        ) VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s::jsonb, %s, %s,
            %s, %s::uuid, %s, %s, NOW()
        )
        ON CONFLICT (database_id, source_schema, table_name) DO UPDATE SET
            target_schema = EXCLUDED.target_schema,
            warehouse_table_name = EXCLUDED.warehouse_table_name,
            sync_status = EXCLUDED.sync_status,
            status_reason = EXCLUDED.status_reason,
            live_schema_fingerprint = EXCLUDED.live_schema_fingerprint,
            approved_schema_fingerprint = EXCLUDED.approved_schema_fingerprint,
            drift_detected_at = EXCLUDED.drift_detected_at,
            drift_diff_json = EXCLUDED.drift_diff_json,
            excluded_columns = EXCLUDED.excluded_columns,
            redacted_columns = EXCLUDED.redacted_columns,
            last_synced_at = EXCLUDED.last_synced_at,
            approval_id = EXCLUDED.approval_id,
            approval_version = EXCLUDED.approval_version,
            ops_run_ref = EXCLUDED.ops_run_ref,
            updated_at = NOW()
        """,
        (
            status.database_id,
            status.target_schema,
            status.source_schema,
            status.table_name,
            status.warehouse_table_name,
            status.sync_status,
            status.status_reason,
            status.live_schema_fingerprint,
            status.approved_schema_fingerprint,
            status.drift_detected_at,
            json.dumps(status.drift_diff_json, sort_keys=True) if status.drift_diff_json is not None else None,
            list(status.excluded_columns),
            list(status.redacted_columns),
            status.last_synced_at,
            status.approval_id,
            status.approval_version,
            status.ops_run_ref,
        ),
    )


def upsert_table_status(conn: Any, status: TableStatusRecord) -> None:
    with conn.cursor() as cur:
        _upsert_table_status_cur(cur, status)
    conn.commit()


def delete_table_status(conn: Any, database_id: str, source_schema: str, table_name: str) -> None:
    with conn.cursor() as cur:
        cur.execute(
            f"DELETE FROM {TABLE_STATUS_TABLE} WHERE database_id = %s AND source_schema = %s AND table_name = %s",
            (database_id, source_schema, table_name),
        )
    conn.commit()


def compute_drift_diff(
    approved_column_rules: Mapping[str, Mapping[str, Any]],
    live_columns: Mapping[str, str],
) -> dict[str, list[dict[str, Any]]]:
    """Compute exact column-level schema drift between approved columns and live source columns."""
    approved_names = set(approved_column_rules.keys())
    live_names = set(live_columns.keys())

    added = [
        {"column": col, "pg_type": live_columns[col]}
        for col in sorted(live_names - approved_names)
    ]
    removed = [
        {"column": col, "pg_type": approved_column_rules[col].get("pg_type")}
        for col in sorted(approved_names - live_names)
    ]
    type_changed: list[dict[str, Any]] = []
    for col in sorted(approved_names & live_names):
        approved_type = approved_column_rules[col].get("pg_type")
        live_type = live_columns[col]
        if approved_type is not None and (
            normalize_pg_type_for_fingerprint(str(approved_type))
            != normalize_pg_type_for_fingerprint(str(live_type))
        ):
            type_changed.append({
                "column": col,
                "before": str(approved_type),
                "after": str(live_type),
            })
    return {
        "added": added,
        "removed": removed,
        "type_changed": type_changed,
    }


def additive_drift_new_columns(
    approved_column_rules: Mapping[str, Mapping[str, Any]],
    approved_schema_fingerprint: str | None,
    live_columns: Mapping[str, str],
) -> tuple[str, ...] | None:
    """The new column names when the live table only gained columns, else ``None``.

    Additive-only means every approved column is still there with the same type
    (the fingerprint of the live columns, restricted to the approved ones, equals
    the approved fingerprint) and at least one column was added. A removed,
    renamed or retyped column, or a mismatch the column rules cannot explain,
    returns ``None``: that drift stays incompatible and pauses the table.
    """
    if not approved_column_rules or not approved_schema_fingerprint:
        return None
    approved_names = set(approved_column_rules)
    live_names = set(live_columns)
    if not approved_names <= live_names:
        return None
    added = live_names - approved_names
    if not added:
        return None
    approved_live_fp = compute_table_schema_fingerprint(
        (name, live_columns[name]) for name in approved_names
    )
    if approved_live_fp != approved_schema_fingerprint:
        return None
    return tuple(sorted(added))


def format_pending_columns_reason(new_columns: tuple[str, ...] | list[str]) -> str:
    """``status_reason`` for a table that syncs its approved columns while new ones wait."""
    return (
        "Syncing approved columns; new columns withheld pending review: "
        + ", ".join(new_columns)
    )


def drift_detected_since(existing: TableStatusRecord | None, now: datetime) -> datetime:
    """Keep the first detection time while a table stays drifted (paused or awaiting review)."""
    if existing is not None and existing.drift_detected_at and existing.drift_diff_json is not None:
        return existing.drift_detected_at
    return now


def format_drift_summary(drift_diff: Mapping[str, list[dict[str, Any]]]) -> str:
    parts: list[str] = []
    added = drift_diff.get("added") or []
    removed = drift_diff.get("removed") or []
    type_changed = drift_diff.get("type_changed") or []
    if added:
        parts.append("added: " + ", ".join(str(x["column"]) for x in added))
    if removed:
        parts.append("removed: " + ", ".join(str(x["column"]) for x in removed))
    if type_changed:
        parts.append(
            "type_changed: "
            + ", ".join(f"{x['column']} ({x.get('before')} -> {x.get('after')})" for x in type_changed)
        )
    return "; ".join(parts) if parts else "schema fingerprint mismatch"


def apply_approval_to_metadata(meta: TableMetadata, approval: TableApproval) -> TableMetadata:
    """Filter and annotate ``TableMetadata`` according to an approved table spec.

    - Only columns with action ``include`` or ``redact_regex`` are retained.
    - Columns with ``redact_regex`` are forced to warehouse type ``text`` so
      source-side ``regexp_replace`` output never breaks typed COPY (e.g. jsonb).
    - ``schema_hash`` incorporates redaction rules so rule edits trigger re-sync.
    """
    included: list[ColumnSpec] = []
    excluded: dict[str, str] = {}
    redacted: list[str] = []

    for col in meta.columns:
        rule = approval.column_rules.get(col.name)
        if rule is None:
            # Fail-closed: unlisted columns are never synced.
            excluded[col.name] = "unlisted_in_approval"
            continue
        action = rule.get("action")
        if action == "exclude":
            excluded[col.name] = str(rule.get("reason") or "excluded_by_approval")
            continue
        if action == "include":
            included.append(col)
            continue
        if action == "redact_regex":
            parsed_rules = tuple(
                RedactRule(
                    pattern=str(r["pattern"]),
                    replacement=str(r["replacement"]),
                    flags=str(r.get("flags", "g")),
                )
                for r in (rule.get("rules") or ())
            )
            redacted.append(col.name)
            included.append(
                ColumnSpec(
                    name=col.name,
                    pg_type=col.pg_type,
                    target_type="text",
                    needs_text_cast=True,
                    nullable=col.nullable,
                    ordinal=col.ordinal,
                    redact_rules=parsed_rules,
                )
            )
            continue
        excluded[col.name] = f"invalid_action:{action}"

    included_names = {c.name for c in included}
    redacted_names = set(redacted)
    pk_columns = (
        tuple(meta.pk_columns)
        if meta.pk_columns
        and all(c in included_names and c not in redacted_names for c in meta.pk_columns)
        else ()
    )
    schema_hash = compute_schema_hash(tuple(included), pk_columns)
    return TableMetadata(
        schema_name=meta.schema_name,
        table_name=meta.table_name,
        columns=tuple(included),
        excluded_columns=excluded,
        pk_columns=pk_columns,
        indexed_leading_columns=meta.indexed_leading_columns & included_names,
        schema_hash=schema_hash,
        table_schema_fingerprint=meta.table_schema_fingerprint,
        redacted_columns=tuple(sorted(redacted)),
    )


def drop_inventory_secret_columns(
    meta: TableMetadata,
    target_schema: str,
    warehouse_table: str,
) -> TableMetadata:
    """Leave out the credential columns ``secret_columns/inventory.py`` lists for this table.

    Applied after the approval, whatever it says: an approval that includes a
    recorded credential column (by mistake, or carried over from an old one) never
    copies it, and the hourly purge job never fights the sync over it. The
    inventory names columns by warehouse schema and table.
    """
    from orpheus_engine.defs.secret_columns.inventory import excluded_columns

    secret = set(excluded_columns(target_schema, warehouse_table))
    if not secret or not any(c.name in secret for c in meta.columns):
        return meta
    kept = tuple(c for c in meta.columns if c.name not in secret)
    excluded = dict(meta.excluded_columns)
    for col in meta.columns:
        if col.name in secret:
            excluded[col.name] = "secret_column_inventory"
    kept_names = {c.name for c in kept}
    pk_columns = meta.pk_columns if all(c in kept_names for c in meta.pk_columns) else ()
    return TableMetadata(
        schema_name=meta.schema_name,
        table_name=meta.table_name,
        columns=kept,
        excluded_columns=excluded,
        pk_columns=pk_columns,
        indexed_leading_columns=meta.indexed_leading_columns & kept_names,
        schema_hash=compute_schema_hash(kept, pk_columns),
        table_schema_fingerprint=meta.table_schema_fingerprint,
        redacted_columns=tuple(c for c in meta.redacted_columns if c in kept_names),
    )


def _validate_regex_rule(cur: Any, col_name: str, rule: Any) -> dict[str, str]:
    if not isinstance(rule, dict):
        raise ApprovalValidationError(f"Column {col_name!r}: each redact_regex rule must be an object")
    pattern = rule.get("pattern")
    if not isinstance(pattern, str) or not pattern:
        raise ApprovalValidationError(f"Column {col_name!r}: redact_regex rule requires a non-empty string 'pattern'")
    replacement = rule.get("replacement")
    if not isinstance(replacement, str):
        raise ApprovalValidationError(f"Column {col_name!r}: redact_regex rule requires a string 'replacement'")
    flags = rule.get("flags", "g")
    if not isinstance(flags, str):
        raise ApprovalValidationError(f"Column {col_name!r}: redact_regex 'flags' must be a string")
    invalid_flags = [ch for ch in flags if ch not in ALLOWED_REGEX_FLAGS]
    if invalid_flags:
        raise ApprovalValidationError(
            f"Column {col_name!r}: invalid regex flags {invalid_flags!r}; allowed: {sorted(ALLOWED_REGEX_FLAGS)}"
        )
    if len(set(flags)) != len(flags):
        raise ApprovalValidationError(f"Column {col_name!r}: duplicate regex flags in {flags!r}")

    # Validate pattern compiles cleanly in Postgres using a savepoint so an error never poisons the tx.
    sp = f"sp_regex_{uuid.uuid4().hex[:12]}"
    cur.execute(f"SAVEPOINT {sp}")
    try:
        cur.execute("SELECT regexp_replace('', %s, %s, %s)", (pattern, replacement, flags))
        cur.fetchone()
    except Exception as exc:
        cur.execute(f"ROLLBACK TO SAVEPOINT {sp}")
        cur.execute(f"RELEASE SAVEPOINT {sp}")
        raise ApprovalValidationError(
            f"Column {col_name!r}: Postgres rejected regex pattern {pattern!r} with flags {flags!r}: {exc}"
        ) from exc
    cur.execute(f"RELEASE SAVEPOINT {sp}")
    return {"pattern": pattern, "replacement": replacement, "flags": flags}


def _insert_approval_version(
    cur: Any,
    *,
    database_id: str,
    target_schema: str,
    source_schema: str,
    table_name: str,
    approved_by: str,
    ops_run_ref: str,
    db_action: str,
    table_action: str,
    table_schema_fingerprint: str | None,
    column_rules_json: dict[str, Any],
    rationale: str,
) -> tuple[str, int]:
    cur.execute(
        f"""
        SELECT COALESCE(MAX(version), 0)
        FROM {APPROVALS_TABLE}
        WHERE database_id = %s AND source_schema = %s AND table_name = %s
        """,
        (database_id, source_schema, table_name),
    )
    next_version = int(cur.fetchone()[0]) + 1
    cur.execute(
        f"""
        UPDATE {APPROVALS_TABLE}
        SET is_current = FALSE
        WHERE database_id = %s AND source_schema = %s AND table_name = %s AND is_current = TRUE
        """,
        (database_id, source_schema, table_name),
    )
    approval_id = str(uuid.uuid4())
    cur.execute(
        f"""
        INSERT INTO {APPROVALS_TABLE} (
            approval_id, database_id, target_schema, source_schema, table_name,
            version, is_current, approved_at, approved_by, ops_run_ref,
            db_action, table_action, table_schema_fingerprint, column_rules_json, rationale
        ) VALUES (
            %s::uuid, %s, %s, %s, %s,
            %s, TRUE, NOW(), %s, %s,
            %s, %s, %s, %s::jsonb, %s
        )
        """,
        (
            approval_id,
            database_id,
            target_schema,
            source_schema,
            table_name,
            next_version,
            approved_by,
            ops_run_ref,
            db_action,
            table_action,
            table_schema_fingerprint,
            json.dumps(column_rules_json, sort_keys=True),
            rationale,
        ),
    )
    return approval_id, next_version


def _approval_lock_key(database_id: str) -> int:
    """Deterministic per-database advisory lock key matching ``catalog.catalog_lock_key``."""
    digest = hashlib.sha256(f"orchard_catalog:{database_id}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def _rules_equal(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Compare column rules the way they are stored (JSONB round trip, key order ignored)."""
    return json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def _approval_matches(
    current: TableApproval | None,
    *,
    target_schema: str,
    db_action: str,
    table_action: str,
    table_schema_fingerprint: str | None,
    column_rules: Mapping[str, Any],
    rationale: str,
) -> bool:
    return (
        current is not None
        and current.target_schema == target_schema
        and current.db_action == db_action
        and current.table_action == table_action
        and current.table_schema_fingerprint == table_schema_fingerprint
        and _rules_equal(current.column_rules, column_rules)
        and current.rationale == rationale
    )


def _status_is_steady(
    status: TableStatusRecord | None,
    approval: TableApproval,
    *,
    target_schema: str,
    sync_status: str,
    live_schema_fingerprint: str | None,
    approved_schema_fingerprint: str | None,
) -> bool:
    """True when the status row already reflects ``approval`` in its steady state.

    A row in ``error``, ``drift_paused`` or ``pending_initial_review``, a missing row, or one
    that points at another approval or fingerprint (as a ``syncing`` row withholding new
    columns does) is not steady: re-applying repairs it.
    """
    return (
        status is not None
        and status.sync_status == sync_status
        and status.target_schema == target_schema
        and status.approval_id == approval.approval_id
        and status.approval_version == approval.version
        and status.live_schema_fingerprint == live_schema_fingerprint
        and status.approved_schema_fingerprint == approved_schema_fingerprint
    )


def _approval_record(approval: TableApproval, **extra: Any) -> dict[str, Any]:
    return {
        "source_schema": approval.source_schema,
        "table_name": approval.table_name,
        "approval_id": approval.approval_id,
        "version": approval.version,
        **extra,
    }


@dataclass(frozen=True)
class _PlannedTable:
    """One validated table from an ``include`` spec, before anything is written."""

    source_schema: str
    table_name: str
    table_action: str
    rationale: str
    fingerprint: str | None
    column_rules: dict[str, dict[str, Any]] = field(default_factory=dict)
    excluded_columns: tuple[str, ...] = ()
    redacted_columns: tuple[str, ...] = ()


def _validate_table_spec(
    cur: Any,
    *,
    database_id: str,
    full_table_key: Any,
    table_spec: Any,
    catalog_by_table: Mapping[tuple[str, str], Mapping[str, str]],
) -> _PlannedTable:
    """Fail-closed validation of one table entry of an ``include`` spec."""
    if not isinstance(full_table_key, str) or "." not in full_table_key:
        raise ApprovalValidationError(
            f"Table key {full_table_key!r} must be '<source_schema>.<table_name>'"
        )
    src_schema, tbl_name = full_table_key.split(".", 1)
    if not src_schema or not tbl_name:
        raise ApprovalValidationError(
            f"Table key {full_table_key!r} must have non-empty schema and table name"
        )
    if not isinstance(table_spec, dict):
        raise ApprovalValidationError(f"Table spec for {full_table_key!r} must be an object")

    table_action = table_spec.get("table_action")
    if table_action not in VALID_TABLE_ACTIONS:
        raise ApprovalValidationError(
            f"Table {full_table_key!r}: invalid table_action {table_action!r}; "
            f"must be one of {sorted(VALID_TABLE_ACTIONS)}"
        )
    rationale = str(table_spec.get("rationale") or "")
    catalog_cols = catalog_by_table.get((src_schema, tbl_name))

    if table_action == "exclude":
        live_fp = (
            compute_table_schema_fingerprint(catalog_cols.items())
            if catalog_cols
            else table_spec.get("table_schema_fingerprint")
        )
        return _PlannedTable(
            source_schema=src_schema,
            table_name=tbl_name,
            table_action="exclude",
            rationale=rationale,
            fingerprint=live_fp,
        )

    # table_action == "include": strict fail-closed validation against live catalog.
    if not catalog_cols:
        raise ApprovalValidationError(
            f"Table {full_table_key!r} is not present in ops.orchard_catalog_columns "
            f"for database {database_id!r}; run sync-catalog first"
        )
    catalog_fp = compute_table_schema_fingerprint(catalog_cols.items())
    spec_fp = table_spec.get("table_schema_fingerprint")
    if not isinstance(spec_fp, str) or spec_fp != catalog_fp:
        raise ApprovalValidationError(
            f"Table {full_table_key!r}: table_schema_fingerprint mismatch "
            f"(spec={spec_fp!r}, catalog={catalog_fp!r})"
        )

    raw_columns = table_spec.get("columns")
    if not isinstance(raw_columns, dict) or not raw_columns:
        raise ApprovalValidationError(
            f"Table {full_table_key!r}: 'columns' must be a non-empty mapping covering every catalog column"
        )

    catalog_col_names = set(catalog_cols.keys())
    spec_col_names = set(raw_columns.keys())
    missing_cols = sorted(catalog_col_names - spec_col_names)
    if missing_cols:
        raise ApprovalValidationError(
            f"Table {full_table_key!r}: missing column rules for catalog columns: {missing_cols}"
        )
    unknown_cols = sorted(spec_col_names - catalog_col_names)
    if unknown_cols:
        raise ApprovalValidationError(
            f"Table {full_table_key!r}: unknown columns not in catalog: {unknown_cols}"
        )

    normalized_rules: dict[str, dict[str, Any]] = {}
    excluded_col_list: list[str] = []
    redacted_col_list: list[str] = []

    for col_name in sorted(catalog_col_names):
        col_spec = raw_columns[col_name]
        if not isinstance(col_spec, dict):
            raise ApprovalValidationError(
                f"Table {full_table_key!r}, column {col_name!r}: rule must be an object"
            )
        col_action = col_spec.get("action")
        if col_action not in VALID_COLUMN_ACTIONS:
            raise ApprovalValidationError(
                f"Table {full_table_key!r}, column {col_name!r}: invalid action {col_action!r}; "
                f"must be one of {sorted(VALID_COLUMN_ACTIONS)}"
            )
        entry: dict[str, Any] = {
            "action": col_action,
            "pg_type": catalog_cols[col_name],
        }
        if col_spec.get("reason"):
            entry["reason"] = str(col_spec["reason"])
        if col_action == "exclude":
            excluded_col_list.append(col_name)
        elif col_action == "redact_regex":
            rules = col_spec.get("rules")
            if not isinstance(rules, list) or not rules:
                raise ApprovalValidationError(
                    f"Table {full_table_key!r}, column {col_name!r}: "
                    "redact_regex requires a non-empty 'rules' list"
                )
            validated_rules = [_validate_regex_rule(cur, col_name, r) for r in rules]
            entry["rules"] = validated_rules
            redacted_col_list.append(col_name)
        normalized_rules[col_name] = entry

    return _PlannedTable(
        source_schema=src_schema,
        table_name=tbl_name,
        table_action="include",
        rationale=rationale,
        fingerprint=catalog_fp,
        column_rules=normalized_rules,
        excluded_columns=tuple(sorted(excluded_col_list)),
        redacted_columns=tuple(sorted(redacted_col_list)),
    )


def apply_approval_spec(conn: Any, spec: dict[str, Any]) -> dict[str, Any]:
    """Validate and apply an immutable versioned approval JSON spec (schema_version == 1).

    Fail-closed: rejects schema_version != 1, missing metadata, fingerprint mismatches,
    unlisted or unknown columns, invalid regex flags, or Postgres-invalid regexes.
    Every table in the spec is validated before anything is written.
    Never mutates or deletes prior approval versions (only flips ``is_current = FALSE``).
    Updates ``ops.orchard_sync_table_status`` immediately in the same transaction.

    Idempotent per table: a table whose current approval already matches the spec
    (action, fingerprint, column rules and rationale) and whose status row is already in
    its steady state for that approval keeps its approval version, so the sync engine does
    not re-copy it. Such tables are returned under ``"unchanged"``; tables that got a new
    approval version are returned under ``"approvals"``.
    """
    ensure_approvals_schema(conn)

    if not isinstance(spec, dict):
        raise ApprovalValidationError("Approval spec must be a JSON object")

    schema_version = spec.get("schema_version")
    if isinstance(schema_version, bool) or schema_version != 1:
        raise ApprovalValidationError(f"Unsupported schema_version {schema_version!r}; expected 1")

    for req_field in ("database_id", "target_schema", "ops_run_ref", "approved_by"):
        val = spec.get(req_field)
        if not isinstance(val, str) or not val.strip():
            raise ApprovalValidationError(f"{req_field!r} must be a non-empty string")

    database_id = spec["database_id"].strip()
    target_schema = spec["target_schema"].strip()
    ops_run_ref = spec["ops_run_ref"].strip()
    approved_by = spec["approved_by"].strip()
    db_action = spec.get("db_action")
    if db_action not in VALID_DB_ACTIONS:
        raise ApprovalValidationError(f"Invalid db_action {db_action!r}; must be one of {sorted(VALID_DB_ACTIONS)}")
    db_rationale = str(spec.get("db_rationale") or "")

    applied_records: list[dict[str, Any]] = []
    unchanged_records: list[dict[str, Any]] = []
    try:
        with conn.cursor() as cur:
            # Serialize concurrent approvals and catalog snapshots for this database.
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (_approval_lock_key(database_id),))

            # Validate target_schema against ops.orchard_catalog_databases when cataloged.
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (_CATALOG_DATABASES_TABLE,))
            if cur.fetchone()[0]:
                cur.execute(
                    f"SELECT target_schema FROM {_CATALOG_DATABASES_TABLE} WHERE database_id = %s",
                    (database_id,),
                )
                cat_db_row = cur.fetchone()
                if cat_db_row is not None and cat_db_row[0] != target_schema:
                    raise ApprovalValidationError(
                        f"target_schema {target_schema!r} does not match cataloged target_schema "
                        f"{cat_db_row[0]!r} for database {database_id!r}"
                    )

            # Load current catalog columns for this database (if catalog table exists).
            catalog_by_table: dict[tuple[str, str], dict[str, str]] = {}
            cur.execute("SELECT to_regclass(%s) IS NOT NULL", (_CATALOG_COLUMNS_TABLE,))
            if cur.fetchone()[0]:
                cur.execute(
                    f"""
                    SELECT source_schema, table_name, column_name, pg_type
                    FROM {_CATALOG_COLUMNS_TABLE}
                    WHERE database_id = %s
                    ORDER BY source_schema, table_name, ordinal_position
                    """,
                    (database_id,),
                )
                for src_schema, tbl_name, col_name, pg_type in cur.fetchall():
                    catalog_by_table.setdefault((src_schema, tbl_name), {})[col_name] = pg_type

            # Current approvals and table statuses, read under the advisory lock in this
            # transaction: they decide which tables are already approved as specified.
            current_db_approval, current_table_approvals = load_current_approvals(conn, database_id)
            existing_statuses = load_table_statuses(conn, database_id)

            def _last_synced(key: tuple[str, str]) -> datetime | None:
                existing = existing_statuses.get(key)
                return existing.last_synced_at if existing else None

            if db_action == "exclude_db":
                all_tables = set(catalog_by_table.keys()) | set(existing_statuses.keys())
                live_fps = {
                    key: (
                        compute_table_schema_fingerprint(catalog_by_table[key].items())
                        if catalog_by_table.get(key)
                        else None
                    )
                    for key in all_tables
                }

                # No-op re-apply: already exclude_db for the same reason, no per-table approval
                # left open, and every known table already excluded under that approval.
                if (
                    _approval_matches(
                        current_db_approval,
                        target_schema=target_schema,
                        db_action="exclude_db",
                        table_action="exclude",
                        table_schema_fingerprint=None,
                        column_rules={},
                        rationale=db_rationale,
                    )
                    and not current_table_approvals
                    and all(
                        _status_is_steady(
                            existing_statuses.get(key),
                            current_db_approval,
                            target_schema=target_schema,
                            sync_status=STATUS_EXCLUDED,
                            live_schema_fingerprint=live_fps[key],
                            approved_schema_fingerprint=None,
                        )
                        for key in all_tables
                    )
                ):
                    assert current_db_approval is not None
                    unchanged_records.append(
                        _approval_record(current_db_approval, db_action="exclude_db", table_action="exclude")
                    )
                    conn.commit()
                    return {
                        "database_id": database_id,
                        "target_schema": target_schema,
                        "db_action": db_action,
                        "ops_run_ref": ops_run_ref,
                        "approvals": applied_records,
                        "unchanged": unchanged_records,
                    }

                # Close all current per-table approvals (preserving prior rows immutably for audit
                # history) so re-including the DB later never silently reactivates stale approvals.
                cur.execute(
                    f"""
                    UPDATE {APPROVALS_TABLE}
                    SET is_current = FALSE
                    WHERE database_id = %s
                      AND NOT (source_schema = '*' AND table_name = '*')
                      AND is_current = TRUE
                    """,
                    (database_id,),
                )
                approval_id, version = _insert_approval_version(
                    cur,
                    database_id=database_id,
                    target_schema=target_schema,
                    source_schema="*",
                    table_name="*",
                    approved_by=approved_by,
                    ops_run_ref=ops_run_ref,
                    db_action="exclude_db",
                    table_action="exclude",
                    table_schema_fingerprint=None,
                    column_rules_json={},
                    rationale=db_rationale,
                )
                applied_records.append({
                    "source_schema": "*",
                    "table_name": "*",
                    "approval_id": approval_id,
                    "version": version,
                    "db_action": "exclude_db",
                    "table_action": "exclude",
                })
                # Mark all cataloged or status-tracked tables for this DB as excluded.
                for src_schema, tbl_name in sorted(all_tables):
                    _upsert_table_status_cur(
                        cur,
                        TableStatusRecord(
                            database_id=database_id,
                            target_schema=target_schema,
                            source_schema=src_schema,
                            table_name=tbl_name,
                            warehouse_table_name=target_table_name(src_schema, tbl_name),
                            sync_status=STATUS_EXCLUDED,
                            status_reason=db_rationale or "Database excluded by approval",
                            live_schema_fingerprint=live_fps[(src_schema, tbl_name)],
                            approved_schema_fingerprint=None,
                            drift_detected_at=None,
                            drift_diff_json=None,
                            excluded_columns=(),
                            redacted_columns=(),
                            last_synced_at=_last_synced((src_schema, tbl_name)),
                            approval_id=approval_id,
                            approval_version=version,
                            ops_run_ref=ops_run_ref,
                        ),
                    )
                conn.commit()
                return {
                    "database_id": database_id,
                    "target_schema": target_schema,
                    "db_action": db_action,
                    "ops_run_ref": ops_run_ref,
                    "approvals": applied_records,
                    "unchanged": unchanged_records,
                }

            tables = spec.get("tables")
            if not isinstance(tables, dict) or not tables:
                raise ApprovalValidationError("db_action='include' requires a non-empty 'tables' mapping")

            # Pass 1: validate every table before deciding anything or writing anything.
            planned = [
                _validate_table_spec(
                    cur,
                    database_id=database_id,
                    full_table_key=full_table_key,
                    table_spec=table_spec,
                    catalog_by_table=catalog_by_table,
                )
                for full_table_key, table_spec in tables.items()
            ]

            # db_action == "include": if DB was previously excluded, record a new 'include' DB-level version.
            # (exclude_db closed every per-table approval, so every table below gets a new version.)
            if current_db_approval is not None and current_db_approval.db_action == "exclude_db":
                _insert_approval_version(
                    cur,
                    database_id=database_id,
                    target_schema=target_schema,
                    source_schema="*",
                    table_name="*",
                    approved_by=approved_by,
                    ops_run_ref=ops_run_ref,
                    db_action="include",
                    table_action="include",
                    table_schema_fingerprint=None,
                    column_rules_json={},
                    rationale=db_rationale,
                )

            # Pass 2: write a new version only for tables whose approval or status differs.
            for plan in planned:
                key = (plan.source_schema, plan.table_name)
                current = current_table_approvals.get(key)
                if plan.table_action == "exclude":
                    steady_status = STATUS_EXCLUDED
                    extra: dict[str, Any] = {"table_action": "exclude"}
                else:
                    steady_status = STATUS_SYNCING
                    extra = {
                        "table_action": "include",
                        "table_schema_fingerprint": plan.fingerprint,
                        "excluded_columns": list(plan.excluded_columns),
                        "redacted_columns": list(plan.redacted_columns),
                    }

                if _approval_matches(
                    current,
                    target_schema=target_schema,
                    db_action="include",
                    table_action=plan.table_action,
                    table_schema_fingerprint=plan.fingerprint,
                    column_rules=plan.column_rules,
                    rationale=plan.rationale,
                ) and _status_is_steady(
                    existing_statuses.get(key),
                    current,
                    target_schema=target_schema,
                    sync_status=steady_status,
                    live_schema_fingerprint=plan.fingerprint,
                    approved_schema_fingerprint=plan.fingerprint,
                ):
                    assert current is not None
                    unchanged_records.append(_approval_record(current, **extra))
                    continue

                approval_id, version = _insert_approval_version(
                    cur,
                    database_id=database_id,
                    target_schema=target_schema,
                    source_schema=plan.source_schema,
                    table_name=plan.table_name,
                    approved_by=approved_by,
                    ops_run_ref=ops_run_ref,
                    db_action="include",
                    table_action=plan.table_action,
                    table_schema_fingerprint=plan.fingerprint,
                    column_rules_json=plan.column_rules,
                    rationale=plan.rationale,
                )
                if plan.table_action == "exclude":
                    status_reason: str | None = plan.rationale or "Excluded by approval"
                else:
                    status_reason = None
                _upsert_table_status_cur(
                    cur,
                    TableStatusRecord(
                        database_id=database_id,
                        target_schema=target_schema,
                        source_schema=plan.source_schema,
                        table_name=plan.table_name,
                        warehouse_table_name=target_table_name(plan.source_schema, plan.table_name),
                        sync_status=steady_status,
                        status_reason=status_reason,
                        live_schema_fingerprint=plan.fingerprint,
                        approved_schema_fingerprint=plan.fingerprint,
                        drift_detected_at=None,
                        drift_diff_json=None,
                        excluded_columns=plan.excluded_columns,
                        redacted_columns=plan.redacted_columns,
                        last_synced_at=_last_synced(key),
                        approval_id=approval_id,
                        approval_version=version,
                        ops_run_ref=ops_run_ref,
                    ),
                )
                applied_records.append({
                    "source_schema": plan.source_schema,
                    "table_name": plan.table_name,
                    "approval_id": approval_id,
                    "version": version,
                    **extra,
                })

        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "database_id": database_id,
        "target_schema": target_schema,
        "db_action": db_action,
        "ops_run_ref": ops_run_ref,
        "approvals": applied_records,
        "unchanged": unchanged_records,
    }


def refresh_database_table_statuses(
    conn: Any,
    database_id: str,
    target_schema: str,
    live_columns_by_table: Mapping[tuple[str, str], Mapping[str, str]],
    *,
    now: datetime | None = None,
    commit: bool = True,
) -> dict[str, int]:
    """Reconcile ``ops.orchard_sync_table_status`` against live catalog columns and current approvals."""
    if commit:
        ensure_approvals_schema(conn)
    run_now = now or datetime.now(timezone.utc)
    db_approval, table_approvals = load_current_approvals(conn, database_id)
    existing_statuses = load_table_statuses(conn, database_id)
    counts: dict[str, int] = {}

    with conn.cursor() as cur:
        # Remove status rows for tables that no longer exist at source.
        for key in list(existing_statuses.keys()):
            if key not in live_columns_by_table:
                cur.execute(
                    f"DELETE FROM {TABLE_STATUS_TABLE} WHERE database_id = %s AND source_schema = %s AND table_name = %s",
                    (database_id, key[0], key[1]),
                )

        for (src_schema, tbl_name), live_cols in sorted(live_columns_by_table.items()):
            live_fp = compute_table_schema_fingerprint(live_cols.items())
            existing = existing_statuses.get((src_schema, tbl_name))
            wh_table = target_table_name(src_schema, tbl_name)

            if db_approval is not None and db_approval.db_action == "exclude_db":
                rec = TableStatusRecord(
                    database_id=database_id,
                    target_schema=target_schema,
                    source_schema=src_schema,
                    table_name=tbl_name,
                    warehouse_table_name=wh_table,
                    sync_status=STATUS_EXCLUDED,
                    status_reason=db_approval.rationale or "Database excluded by approval",
                    live_schema_fingerprint=live_fp,
                    approved_schema_fingerprint=None,
                    drift_detected_at=None,
                    drift_diff_json=None,
                    excluded_columns=(),
                    redacted_columns=(),
                    last_synced_at=existing.last_synced_at if existing else None,
                    approval_id=db_approval.approval_id,
                    approval_version=db_approval.version,
                    ops_run_ref=db_approval.ops_run_ref,
                )
            else:
                approval = table_approvals.get((src_schema, tbl_name))
                if approval is None:
                    rec = TableStatusRecord(
                        database_id=database_id,
                        target_schema=target_schema,
                        source_schema=src_schema,
                        table_name=tbl_name,
                        warehouse_table_name=wh_table,
                        sync_status=STATUS_PENDING_INITIAL_REVIEW,
                        status_reason="Awaiting initial approval",
                        live_schema_fingerprint=live_fp,
                        approved_schema_fingerprint=None,
                        drift_detected_at=None,
                        drift_diff_json=None,
                        excluded_columns=(),
                        redacted_columns=(),
                        last_synced_at=existing.last_synced_at if existing else None,
                        approval_id=None,
                        approval_version=None,
                        ops_run_ref=None,
                    )
                elif approval.table_action == "exclude":
                    rec = TableStatusRecord(
                        database_id=database_id,
                        target_schema=target_schema,
                        source_schema=src_schema,
                        table_name=tbl_name,
                        warehouse_table_name=wh_table,
                        sync_status=STATUS_EXCLUDED,
                        status_reason=approval.rationale or "Excluded by approval",
                        live_schema_fingerprint=live_fp,
                        approved_schema_fingerprint=approval.table_schema_fingerprint,
                        drift_detected_at=None,
                        drift_diff_json=None,
                        excluded_columns=(),
                        redacted_columns=(),
                        last_synced_at=existing.last_synced_at if existing else None,
                        approval_id=approval.approval_id,
                        approval_version=approval.version,
                        ops_run_ref=approval.ops_run_ref,
                    )
                elif live_fp != approval.table_schema_fingerprint:
                    diff = compute_drift_diff(approval.column_rules, live_cols)
                    excluded_cols = tuple(
                        sorted(c for c, r in approval.column_rules.items() if r.get("action") == "exclude")
                    )
                    redacted_cols = tuple(
                        sorted(c for c, r in approval.column_rules.items() if r.get("action") == "redact_regex")
                    )
                    new_cols = additive_drift_new_columns(
                        approval.column_rules, approval.table_schema_fingerprint, live_cols
                    )
                    if new_cols is not None:
                        # Only gained columns: the approved ones keep syncing, the new
                        # ones wait for review. An error row stays an error until the
                        # engine's next pass clears it.
                        keep_error = existing is not None and existing.sync_status == STATUS_ERROR
                        sync_status = STATUS_ERROR if keep_error else STATUS_SYNCING
                        status_reason = (
                            existing.status_reason if keep_error and existing else format_pending_columns_reason(new_cols)
                        )
                    else:
                        sync_status = STATUS_DRIFT_PAUSED
                        status_reason = f"Schema drift detected: {format_drift_summary(diff)}"
                    rec = TableStatusRecord(
                        database_id=database_id,
                        target_schema=target_schema,
                        source_schema=src_schema,
                        table_name=tbl_name,
                        warehouse_table_name=wh_table,
                        sync_status=sync_status,
                        status_reason=status_reason,
                        live_schema_fingerprint=live_fp,
                        approved_schema_fingerprint=approval.table_schema_fingerprint,
                        drift_detected_at=drift_detected_since(existing, run_now),
                        drift_diff_json=diff,
                        excluded_columns=excluded_cols,
                        redacted_columns=redacted_cols,
                        last_synced_at=existing.last_synced_at if existing else None,
                        approval_id=approval.approval_id,
                        approval_version=approval.version,
                        ops_run_ref=approval.ops_run_ref,
                    )
                else:
                    excluded_cols = tuple(
                        sorted(c for c, r in approval.column_rules.items() if r.get("action") == "exclude")
                    )
                    redacted_cols = tuple(
                        sorted(c for c, r in approval.column_rules.items() if r.get("action") == "redact_regex")
                    )
                    rec = TableStatusRecord(
                        database_id=database_id,
                        target_schema=target_schema,
                        source_schema=src_schema,
                        table_name=tbl_name,
                        warehouse_table_name=wh_table,
                        sync_status=(
                            existing.sync_status
                            if (existing and existing.sync_status == STATUS_ERROR)
                            else STATUS_SYNCING
                        ),
                        status_reason=existing.status_reason if (existing and existing.sync_status == STATUS_ERROR) else None,
                        live_schema_fingerprint=live_fp,
                        approved_schema_fingerprint=approval.table_schema_fingerprint,
                        drift_detected_at=None,
                        drift_diff_json=None,
                        excluded_columns=excluded_cols,
                        redacted_columns=redacted_cols,
                        last_synced_at=existing.last_synced_at if existing else None,
                        approval_id=approval.approval_id,
                        approval_version=approval.version,
                        ops_run_ref=approval.ops_run_ref,
                    )

            _upsert_table_status_cur(cur, rec)
            counts[rec.sync_status] = counts.get(rec.sync_status, 0) + 1

    if commit:
        conn.commit()
    return counts
