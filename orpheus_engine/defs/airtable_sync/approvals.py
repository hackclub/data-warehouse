"""Optional versioned Airtable approval overrides and per-table sync status.

Airtable syncs every non-excluded table using the deterministic credential-field
filter (``credential_field_ids`` in :mod:`.fields`), without a blocking initial
approval gate. ``ops.airtable_sync_approvals`` stores optional immutable
versioned overrides keyed by ``(base_id, table_id)``:

* a base-level row (``table_id='*'``) can record ``exclude_base``;
* a table-level row can record ``table_action='exclude'`` to exclude a table, or
  ``table_action='include'`` with per-field ``exclude`` / ``redact_regex`` rules
  layered on top of the deterministic credential filter.

``ops.airtable_sync_table_status`` is recomputed from the catalog and any
current overrides whenever either changes, and is kept in sync by ``engine.py``
on every table sync:

* a table with no exclusion override classifies as ``syncing`` with
  ``status_reason = 'Deterministic credential filter'`` (or
  ``'Explicit approval + deterministic credential filter'`` when an explicit
  ``include`` approval exists) and ``excluded_fields`` populated with the
  sorted names of deterministically (and explicitly) excluded fields;
* for tables with an explicit ``include`` approval, brand-new fields raise
  ``pending_new_fields_count``, renames are recorded in ``drift_diff_json``
  without pausing unless renamed to a credential-like name, and semantic/type
  drift on approved fields pauses the table (``drift_paused``).
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable, Mapping

from .fields import (
    COMPUTED_FIELD_TYPES,
    CatalogField,
    compute_table_schema_fingerprint,
    credential_field_ids,
    is_sensitive_field_name,
    linked_lookup,
    propagate_approval_exclusions,
    referenced_field_ids,
)
from .redaction import InvalidRedactRule, validate_redact_rule

APPROVALS_TABLE = "ops.airtable_sync_approvals"
TABLE_STATUS_TABLE = "ops.airtable_sync_table_status"
CATALOG_BASES_TABLE = "ops.airtable_catalog_bases"
CATALOG_TABLES_TABLE = "ops.airtable_catalog_tables"
CATALOG_FIELDS_TABLE = "ops.airtable_catalog_fields"

BASE_ROW = "*"
VALID_BASE_ACTIONS = frozenset({"include", "exclude_base"})
VALID_TABLE_ACTIONS = frozenset({"include", "exclude"})
VALID_FIELD_ACTIONS = frozenset({"include", "exclude", "redact_regex"})
SYNCED_FIELD_ACTIONS = frozenset({"include", "redact_regex"})

STATUS_SYNCING = "syncing"
STATUS_PENDING_INITIAL_REVIEW = "pending_initial_review"
STATUS_DRIFT_PAUSED = "drift_paused"
STATUS_EXCLUDED = "excluded"
STATUS_ERROR = "error"
STATUSES = (STATUS_SYNCING, STATUS_PENDING_INITIAL_REVIEW, STATUS_DRIFT_PAUSED, STATUS_EXCLUDED, STATUS_ERROR)

STATUS_REASON_DETERMINISTIC = "Deterministic credential filter"
STATUS_REASON_APPROVAL_AND_DETERMINISTIC = "Explicit approval + deterministic credential filter"


class AirtableApprovalError(ValueError):
    """An approval spec failed fail-closed validation."""


@dataclass(frozen=True)
class AirtableApproval:
    approval_id: str
    base_id: str
    table_id: str
    version: int
    base_action: str
    table_action: str
    table_schema_fingerprint: str | None
    approved_fields: dict[str, dict[str, Any]]
    approved_by: str = ""
    ops_run_ref: str = ""
    rationale: str = ""
    approved_at: datetime | None = None

    def synced_field_ids(self) -> set[str]:
        return {fid for fid, r in self.approved_fields.items() if r.get("action") in SYNCED_FIELD_ACTIONS}


@dataclass
class TableDecision:
    sync_status: str
    status_reason: str | None
    pending_new_field_ids: list[str] = field(default_factory=list)
    drift_diff: dict[str, Any] = field(default_factory=dict)
    excluded_fields: list[str] = field(default_factory=list)
    redacted_fields: list[str] = field(default_factory=list)


def ensure_approvals_schema(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
            (APPROVALS_TABLE, TABLE_STATUS_TABLE),
        )
        if cur.fetchone()[0]:
            conn.commit()
            return
        # Serialize first-run DDL: concurrent CREATE TABLE IF NOT EXISTS can still
        # collide on pg_type. The lock is shared with the catalog schema.
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (airtable_schema_lock_key(),))
        cur.execute("SET LOCAL lock_timeout = '30s'")
        statuses = ", ".join(f"'{s}'" for s in STATUSES)
        cur.execute("CREATE SCHEMA IF NOT EXISTS ops")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {APPROVALS_TABLE} (
                approval_id UUID PRIMARY KEY,
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                base_name TEXT,
                table_name TEXT,
                version INTEGER NOT NULL CHECK (version >= 1),
                is_current BOOLEAN NOT NULL DEFAULT TRUE,
                approved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                approved_by TEXT NOT NULL,
                ops_run_ref TEXT NOT NULL,
                base_action TEXT NOT NULL CHECK (base_action IN ('include', 'exclude_base')),
                table_action TEXT NOT NULL CHECK (table_action IN ('include', 'exclude')),
                table_schema_fingerprint TEXT,
                approved_fields_json JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                rationale TEXT NOT NULL DEFAULT ''
            );
            CREATE UNIQUE INDEX IF NOT EXISTS airtable_sync_approvals_current_uidx
                ON {APPROVALS_TABLE} (base_id, table_id) WHERE is_current;
            CREATE UNIQUE INDEX IF NOT EXISTS airtable_sync_approvals_version_uidx
                ON {APPROVALS_TABLE} (base_id, table_id, version);
            CREATE INDEX IF NOT EXISTS airtable_sync_approvals_base_current_idx
                ON {APPROVALS_TABLE} (base_id, is_current);

            CREATE TABLE IF NOT EXISTS {TABLE_STATUS_TABLE} (
                base_id TEXT NOT NULL,
                table_id TEXT NOT NULL,
                base_name TEXT,
                table_name TEXT,
                sync_status TEXT NOT NULL CHECK (sync_status IN ({statuses})),
                status_reason TEXT,
                live_schema_fingerprint TEXT,
                approved_schema_fingerprint TEXT,
                pending_new_fields_count INTEGER NOT NULL DEFAULT 0,
                pending_new_fields TEXT[] NOT NULL DEFAULT '{{}}',
                drift_detected_at TIMESTAMPTZ,
                drift_diff_json JSONB,
                excluded_fields TEXT[] NOT NULL DEFAULT '{{}}',
                redacted_fields TEXT[] NOT NULL DEFAULT '{{}}',
                approval_id UUID,
                approval_version INTEGER,
                ops_run_ref TEXT,
                last_synced_at TIMESTAMPTZ,
                last_reconciled_at TIMESTAMPTZ,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (base_id, table_id)
            );
            CREATE INDEX IF NOT EXISTS airtable_sync_table_status_status_idx
                ON {TABLE_STATUS_TABLE} (sync_status);
            """
        )
    conn.commit()


def airtable_schema_lock_key() -> int:
    """Advisory lock for the Airtable ``ops`` DDL (approvals and catalog tables)."""
    digest = hashlib.sha256(b"airtable_schema:ddl").digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def airtable_base_lock_key(base_id: str) -> int:
    """Per-base advisory lock shared by catalog snapshots and approvals."""
    digest = hashlib.sha256(f"airtable_catalog:{base_id}".encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def _json(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value)
    return value


def load_current_approvals(cur: Any, base_id: str) -> dict[str, AirtableApproval]:
    """Current approvals for a base keyed by table id (``'*'`` is the base-level row)."""
    cur.execute(
        f"""
        SELECT approval_id, base_id, table_id, version, base_action, table_action,
               table_schema_fingerprint, approved_fields_json, approved_by, ops_run_ref,
               rationale, approved_at
        FROM {APPROVALS_TABLE}
        WHERE base_id = %s AND is_current
        """,
        (base_id,),
    )
    out: dict[str, AirtableApproval] = {}
    for r in cur.fetchall():
        out[r[2]] = AirtableApproval(
            approval_id=str(r[0]), base_id=r[1], table_id=r[2], version=int(r[3]),
            base_action=r[4], table_action=r[5], table_schema_fingerprint=r[6],
            approved_fields=_json(r[7]) or {}, approved_by=r[8], ops_run_ref=r[9],
            rationale=r[10], approved_at=r[11],
        )
    return out


def load_catalog_fields(cur: Any, base_id: str) -> dict[str, dict[str, CatalogField]]:
    """``{table_id: {field_id: CatalogField}}`` from ``ops.airtable_catalog_fields``."""
    cur.execute("SELECT to_regclass(%s) IS NOT NULL", (CATALOG_FIELDS_TABLE,))
    if not cur.fetchone()[0]:
        return {}
    cur.execute(
        f"""
        SELECT table_id, field_id, field_name, field_type, options_json, definition_fingerprint
        FROM {CATALOG_FIELDS_TABLE} WHERE base_id = %s
        """,
        (base_id,),
    )
    out: dict[str, dict[str, CatalogField]] = {}
    for table_id, field_id, name, ftype, options, def_fp in cur.fetchall():
        out.setdefault(table_id, {})[field_id] = CatalogField(
            table_id=table_id, field_id=field_id, field_name=name, field_type=ftype,
            options=_json(options) or {}, definition_fingerprint=def_fp,
        )
    return out


def live_table_fingerprint(fields: Mapping[str, CatalogField]) -> str:
    return compute_table_schema_fingerprint(f.as_raw() for f in fields.values())


# --- Drift classification (pure) ------------------------------------------------------

def _unapproved_references(
    f: CatalogField,
    table_fields: Mapping[str, CatalogField],
    synced_ids: set[str],
    other_tables: Mapping[str, tuple[Mapping[str, CatalogField], set[str] | None]],
) -> list[str]:
    """Fields a computed field reads that are not synced (included or redacted).

    ``other_tables`` maps a linked table id to ``(its live fields, its synced field ids
    or None when it has no include approval)``.
    """
    if f.field_type not in COMPUTED_FIELD_TYPES:
        return []
    raw = f.as_raw()
    missing = [ref for ref in referenced_field_ids(raw) if ref not in synced_ids]
    link_id, looked_up = linked_lookup(raw)
    if looked_up:
        link = table_fields.get(link_id or "")
        linked_table = (link.options.get("linkedTableId") if link else None) or ""
        linked = other_tables.get(str(linked_table))
        if linked is None or linked[1] is None or looked_up not in linked[1]:
            missing.append(f"{linked_table or '?'}.{looked_up}")
    return missing


def _collect_all_fields(
    live_fields: Mapping[str, CatalogField],
    other_tables: Mapping[str, tuple[Mapping[str, CatalogField], set[str] | None]] | None = None,
) -> dict[str, CatalogField]:
    all_fields: dict[str, CatalogField] = dict(live_fields)
    for _tid, (other_flds, _synced) in (other_tables or {}).items():
        for fid, cf in other_flds.items():
            all_fields.setdefault(fid, cf)
    return all_fields


def _resolve_base_credential_ids(
    live_fields: Mapping[str, CatalogField],
    other_tables: Mapping[str, tuple[Mapping[str, CatalogField], set[str] | None]] | None = None,
    base_credential_ids: Iterable[str] | None = None,
) -> frozenset[str]:
    if base_credential_ids is not None:
        return frozenset(str(fid) for fid in base_credential_ids)
    return credential_field_ids(_collect_all_fields(live_fields, other_tables))


def classify_table(
    approval: AirtableApproval | None,
    live_fields: Mapping[str, CatalogField],
    *,
    base_excluded: bool = False,
    other_tables: Mapping[str, tuple[Mapping[str, CatalogField], set[str] | None]] | None = None,
    base_credential_ids: Iterable[str] | None = None,
    base_approval_excluded_ids: Iterable[str] | None = None,
) -> TableDecision:
    """Decide one table's status from its optional approval and live catalog fields."""
    if base_excluded:
        return TableDecision(STATUS_EXCLUDED, "Base excluded by approval")
    if approval is not None and approval.table_action == "exclude":
        return TableDecision(STATUS_EXCLUDED, approval.rationale or "Table excluded by approval")

    cred_ids = _resolve_base_credential_ids(
        live_fields,
        other_tables=other_tables,
        base_credential_ids=base_credential_ids,
    )
    base_appr_excl = frozenset(str(fid) for fid in (base_approval_excluded_ids or ()))
    det_excluded_ids = {fid for fid in live_fields if fid in cred_ids or fid in base_appr_excl}

    if approval is None:
        excluded_names = sorted({live_fields[fid].field_name or fid for fid in det_excluded_ids})
        return TableDecision(
            STATUS_SYNCING,
            STATUS_REASON_DETERMINISTIC,
            excluded_fields=excluded_names,
            redacted_fields=[],
        )

    others = other_tables or {}
    approved = approval.approved_fields
    synced_ids = {fid for fid in approval.synced_field_ids() if fid in live_fields}
    diff: dict[str, list[dict[str, Any]]] = {
        "new_fields": [], "removed_fields": [], "renamed_fields": [],
        "type_changed": [], "definition_changed": [], "unapproved_references": [],
        "sensitive_renames": [],
    }
    pause: list[str] = []

    for fid, rule in sorted(approved.items()):
        live = live_fields.get(fid)
        action = rule.get("action")
        if live is None:
            diff["removed_fields"].append({"field_id": fid, "field_name": rule.get("field_name")})
            continue
        if rule.get("field_name") is not None and live.field_name != rule.get("field_name"):
            diff["renamed_fields"].append({
                "field_id": fid, "before": rule.get("field_name"), "after": live.field_name,
            })
            if (action in SYNCED_FIELD_ACTIONS and is_sensitive_field_name(live.field_name)
                    and not rule.get("allow_sensitive_name")):
                diff["sensitive_renames"].append({"field_id": fid, "after": live.field_name})
                pause.append(f"synced field {fid} renamed to a credential-like name")
        if action not in SYNCED_FIELD_ACTIONS:
            continue
        if rule.get("field_type") is not None and live.field_type != rule.get("field_type"):
            diff["type_changed"].append({"field_id": fid, "before": rule.get("field_type"), "after": live.field_type})
            pause.append(f"field {fid} type changed {rule.get('field_type')} -> {live.field_type}")
        elif (
            rule.get("definition_fingerprint") is not None
            and live.definition_fingerprint != rule.get("definition_fingerprint")
        ):
            diff["definition_changed"].append({"field_id": fid, "field_type": live.field_type})
            pause.append(f"field {fid} definition changed")
        refs = _unapproved_references(live, live_fields, synced_ids, others)
        if refs:
            diff["unapproved_references"].append({"field_id": fid, "references": refs})
            pause.append(f"field {fid} reads unapproved fields {refs}")

    new_ids = sorted(fid for fid in live_fields if fid not in approved)
    for fid in new_ids:
        f = live_fields[fid]
        diff["new_fields"].append({"field_id": fid, "field_name": f.field_name, "field_type": f.field_type})

    explicit_excluded_ids = {
        fid for fid, r in approved.items() if r.get("action") == "exclude"
    }
    explicit_redacted_ids = {
        fid for fid, r in approved.items() if r.get("action") == "redact_regex"
    }
    all_fields_for_prop = _collect_all_fields(live_fields, others)
    propagated_excl = propagate_approval_exclusions(
        all_fields_for_prop,
        explicit_excluded_ids | base_appr_excl,
        explicit_redacted_ids,
    )
    all_excluded_ids = det_excluded_ids | {fid for fid in propagated_excl if fid in live_fields}
    excluded_names = sorted({live_fields[fid].field_name or fid for fid in all_excluded_ids})
    redacted_ids = {
        fid for fid in explicit_redacted_ids
        if fid in live_fields and fid not in all_excluded_ids
    }
    redacted_names = sorted({live_fields[fid].field_name or fid for fid in redacted_ids})
    compact = {k: v for k, v in diff.items() if v}
    if pause:
        return TableDecision(
            STATUS_DRIFT_PAUSED, "; ".join(pause)[:1000], new_ids, compact, excluded_names, redacted_names,
        )
    reason = (
        f"{STATUS_REASON_APPROVAL_AND_DETERMINISTIC} ({len(new_ids)} new field(s) awaiting review)"
        if new_ids
        else STATUS_REASON_APPROVAL_AND_DETERMINISTIC
    )
    return TableDecision(STATUS_SYNCING, reason, new_ids, compact, excluded_names, redacted_names)


def approved_request_field_ids(approval: AirtableApproval, live_fields: Mapping[str, CatalogField]) -> list[str]:
    """The ``fields[]`` to request: approved include/redact fields that still exist."""
    return sorted(fid for fid in approval.synced_field_ids() if fid in live_fields)


# --- Status refresh ---------------------------------------------------------------------

def _catalog_names(cur: Any, base_id: str) -> tuple[str | None, dict[str, str]]:
    cur.execute("SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
                (CATALOG_BASES_TABLE, CATALOG_TABLES_TABLE))
    if not cur.fetchone()[0]:
        return None, {}
    cur.execute(f"SELECT base_name FROM {CATALOG_BASES_TABLE} WHERE base_id = %s", (base_id,))
    row = cur.fetchone()
    cur.execute(f"SELECT table_id, table_name FROM {CATALOG_TABLES_TABLE} WHERE base_id = %s", (base_id,))
    return (row[0] if row else None), {t: n for t, n in cur.fetchall()}


def refresh_base_table_statuses(cur: Any, base_id: str) -> dict[str, TableDecision]:
    """Recompute every table status of one base inside the caller's transaction."""
    catalog = load_catalog_fields(cur, base_id)
    approvals = load_current_approvals(cur, base_id)
    base_name, table_names = _catalog_names(cur, base_id)
    base_row = approvals.get(BASE_ROW)
    base_excluded = base_row is not None and base_row.base_action == "exclude_base"

    cur.execute(
        f"SELECT table_id, sync_status, status_reason, drift_detected_at, last_synced_at, last_reconciled_at "
        f"FROM {TABLE_STATUS_TABLE} WHERE base_id = %s",
        (base_id,),
    )
    previous = {r[0]: r[1:] for r in cur.fetchall()}

    all_base_fields: dict[str, CatalogField] = {}
    for fields in catalog.values():
        all_base_fields.update(fields)
    base_cred_ids = credential_field_ids(all_base_fields)
    base_explicit_excluded: set[str] = set()
    base_explicit_redacted: set[str] = set()
    if not base_excluded:
        for tid, appr in approvals.items():
            if tid == BASE_ROW or appr.table_action != "include":
                continue
            for fid, rule in (appr.approved_fields or {}).items():
                act = rule.get("action")
                if act == "exclude":
                    base_explicit_excluded.add(str(fid))
                elif act == "redact_regex":
                    base_explicit_redacted.add(str(fid))
    base_propagated_excl = propagate_approval_exclusions(
        all_base_fields,
        base_explicit_excluded,
        base_explicit_redacted,
    )

    others: dict[str, tuple[Mapping[str, CatalogField], set[str] | None]] = {}
    for table_id, fields in catalog.items():
        appr = approvals.get(table_id)
        synced = appr.synced_field_ids() if appr and appr.table_action == "include" and not base_excluded else None
        others[table_id] = (fields, synced)

    decisions: dict[str, TableDecision] = {}
    for table_id, fields in sorted(catalog.items()):
        approval = approvals.get(table_id)
        decision = classify_table(
            approval,
            fields,
            base_excluded=base_excluded,
            other_tables=others,
            base_credential_ids=base_cred_ids,
            base_approval_excluded_ids=base_propagated_excl,
        )
        prev = previous.get(table_id)
        if prev and prev[0] == STATUS_ERROR and decision.sync_status == STATUS_SYNCING:
            decision = TableDecision(
                STATUS_ERROR,
                prev[1],
                decision.pending_new_field_ids,
                decision.drift_diff,
                decision.excluded_fields,
                decision.redacted_fields,
            )
        decisions[table_id] = decision
        drift_at = None
        if decision.sync_status == STATUS_DRIFT_PAUSED:
            drift_at = prev[2] if prev and prev[0] == STATUS_DRIFT_PAUSED and prev[2] else "now"
        applied = base_row if base_excluded else approval
        _upsert_status(
            cur,
            base_id=base_id,
            table_id=table_id,
            base_name=base_name,
            table_name=table_names.get(table_id),
            decision=decision,
            live_fp=live_table_fingerprint(fields),
            approved_fp=approval.table_schema_fingerprint if approval else None,
            drift_detected_at=drift_at,
            approval=applied,
        )
    stale = [t for t in previous if t not in catalog]
    if stale:
        cur.execute(
            f"DELETE FROM {TABLE_STATUS_TABLE} WHERE base_id = %s AND table_id = ANY(%s)",
            (base_id, stale),
        )
    return decisions


def _upsert_status(
    cur: Any,
    *,
    base_id: str,
    table_id: str,
    base_name: str | None,
    table_name: str | None,
    decision: TableDecision,
    live_fp: str | None,
    approved_fp: str | None,
    drift_detected_at: Any,
    approval: AirtableApproval | None,
) -> None:
    drift_sql = "NOW()" if drift_detected_at == "now" else "%s"
    params: list[Any] = [
        base_id, table_id, base_name, table_name, decision.sync_status, decision.status_reason,
        live_fp, approved_fp, len(decision.pending_new_field_ids), decision.pending_new_field_ids,
    ]
    if drift_detected_at != "now":
        params.append(drift_detected_at)
    params += [
        json.dumps(decision.drift_diff, sort_keys=True) if decision.drift_diff else None,
        decision.excluded_fields, decision.redacted_fields,
        approval.approval_id if approval else None,
        approval.version if approval else None,
        approval.ops_run_ref if approval else None,
    ]
    cur.execute(
        f"""
        INSERT INTO {TABLE_STATUS_TABLE} (
            base_id, table_id, base_name, table_name, sync_status, status_reason,
            live_schema_fingerprint, approved_schema_fingerprint,
            pending_new_fields_count, pending_new_fields, drift_detected_at, drift_diff_json,
            excluded_fields, redacted_fields, approval_id, approval_version, ops_run_ref, updated_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, {drift_sql}, %s::jsonb, %s, %s, %s::uuid, %s, %s, NOW()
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
            drift_detected_at = EXCLUDED.drift_detected_at,
            drift_diff_json = EXCLUDED.drift_diff_json,
            excluded_fields = EXCLUDED.excluded_fields,
            redacted_fields = EXCLUDED.redacted_fields,
            approval_id = EXCLUDED.approval_id,
            approval_version = EXCLUDED.approval_version,
            ops_run_ref = EXCLUDED.ops_run_ref,
            updated_at = NOW()
        """,
        params,
    )


# --- Applying approval specs --------------------------------------------------------------

def _insert_approval_version(
    cur: Any,
    *,
    base_id: str,
    table_id: str,
    base_name: str | None,
    table_name: str | None,
    approved_by: str,
    ops_run_ref: str,
    base_action: str,
    table_action: str,
    table_schema_fingerprint: str | None,
    approved_fields: Mapping[str, Any],
    rationale: str,
) -> tuple[str, int]:
    cur.execute(
        f"SELECT COALESCE(MAX(version), 0) FROM {APPROVALS_TABLE} WHERE base_id = %s AND table_id = %s",
        (base_id, table_id),
    )
    version = int(cur.fetchone()[0]) + 1
    cur.execute(
        f"UPDATE {APPROVALS_TABLE} SET is_current = FALSE WHERE base_id = %s AND table_id = %s AND is_current",
        (base_id, table_id),
    )
    approval_id = str(uuid.uuid4())
    cur.execute(
        f"""
        INSERT INTO {APPROVALS_TABLE} (
            approval_id, base_id, table_id, base_name, table_name, version, is_current,
            approved_by, ops_run_ref, base_action, table_action, table_schema_fingerprint,
            approved_fields_json, rationale
        ) VALUES (%s::uuid, %s, %s, %s, %s, %s, TRUE, %s, %s, %s, %s, %s, %s::jsonb, %s)
        """,
        (
            approval_id, base_id, table_id, base_name, table_name, version, approved_by, ops_run_ref,
            base_action, table_action, table_schema_fingerprint,
            json.dumps(dict(approved_fields), sort_keys=True), rationale,
        ),
    )
    return approval_id, version


def _require_str(spec: Mapping[str, Any], key: str) -> str:
    value = spec.get(key)
    if not isinstance(value, str) or not value.strip():
        raise AirtableApprovalError(f"{key!r} must be a non-empty string")
    return value.strip()


def _normalize_field_rules(
    table_id: str,
    raw_fields: Any,
    catalog_fields: Mapping[str, CatalogField],
) -> dict[str, dict[str, Any]]:
    if not isinstance(raw_fields, Mapping) or not raw_fields:
        raise AirtableApprovalError(f"Table {table_id!r}: 'fields' must be a non-empty mapping covering every catalog field")
    missing = sorted(set(catalog_fields) - set(raw_fields))
    if missing:
        raise AirtableApprovalError(f"Table {table_id!r}: missing rules for catalog fields: {missing}")
    unknown = sorted(set(raw_fields) - set(catalog_fields))
    if unknown:
        raise AirtableApprovalError(f"Table {table_id!r}: unknown fields not in catalog: {unknown}")
    rules: dict[str, dict[str, Any]] = {}
    for fid in sorted(catalog_fields):
        spec = raw_fields[fid]
        live = catalog_fields[fid]
        label = f"Table {table_id!r}, field {fid!r}"
        if not isinstance(spec, Mapping):
            raise AirtableApprovalError(f"{label}: rule must be an object")
        action = spec.get("action")
        if action not in VALID_FIELD_ACTIONS:
            raise AirtableApprovalError(f"{label}: invalid action {action!r}; must be one of {sorted(VALID_FIELD_ACTIONS)}")
        entry: dict[str, Any] = {
            "action": action,
            "field_name": live.field_name,
            "field_type": live.field_type,
            "definition_fingerprint": live.definition_fingerprint,
        }
        if spec.get("reason"):
            entry["reason"] = str(spec["reason"])
        # A credential-like name is synced (included or redacted by a reviewer's
        # pattern, which may miss the secret) only with an explicit override.
        if action in SYNCED_FIELD_ACTIONS and is_sensitive_field_name(live.field_name):
            if spec.get("allow_sensitive_name") is not True or not spec.get("reason"):
                raise AirtableApprovalError(
                    f"{label}: {live.field_name!r} looks like a credential; exclude it, "
                    "or set allow_sensitive_name=true with a reason"
                )
            entry["allow_sensitive_name"] = True
        if action == "redact_regex":
            raw_rules = spec.get("rules")
            if not isinstance(raw_rules, list) or not raw_rules:
                raise AirtableApprovalError(f"{label}: redact_regex requires a non-empty 'rules' list")
            try:
                entry["rules"] = [validate_redact_rule(r, label=label) for r in raw_rules]
            except InvalidRedactRule as exc:
                raise AirtableApprovalError(str(exc)) from exc
        rules[fid] = entry
    return rules


def apply_airtable_approval_spec(conn: Any, spec: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and apply one approval JSON spec (``schema_version`` 1), fail-closed.

    Spec shape::

        {"schema_version": 1, "base_id": "app…", "ops_run_ref": "…", "approved_by": "…",
         "base_action": "include" | "exclude_base", "base_rationale": "…",
         "tables": {"tbl…": {"table_action": "include" | "exclude",
                             "table_schema_fingerprint": "<from pending-reviews>",
                             "rationale": "…",
                             "fields": {"fld…": {"action": "include" | "exclude" | "redact_regex",
                                                 "rules": [{"pattern", "replacement", "flags"}],
                                                 "reason": "…"}}}}}

    Rejects an unknown schema version, a fingerprint that is not the live catalog's,
    a field list that does not cover the catalog exactly, a credential-like field
    name marked ``include`` without an explicit override, a computed field that
    reads a field which is not synced, and any ``redact_regex`` rule RE2 refuses.
    """
    ensure_approvals_schema(conn)
    if not isinstance(spec, Mapping):
        raise AirtableApprovalError("Approval spec must be a JSON object")
    version = spec.get("schema_version")
    if isinstance(version, bool) or version != 1:
        raise AirtableApprovalError(f"Unsupported schema_version {version!r}; expected 1")
    base_id = _require_str(spec, "base_id")
    ops_run_ref = _require_str(spec, "ops_run_ref")
    approved_by = _require_str(spec, "approved_by")
    base_action = spec.get("base_action", "include")
    if base_action not in VALID_BASE_ACTIONS:
        raise AirtableApprovalError(f"Invalid base_action {base_action!r}; must be one of {sorted(VALID_BASE_ACTIONS)}")
    base_rationale = str(spec.get("base_rationale") or "")

    applied: list[dict[str, Any]] = []
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (airtable_base_lock_key(base_id),))
            catalog = load_catalog_fields(cur, base_id)
            base_name, table_names = _catalog_names(cur, base_id)
            current = load_current_approvals(cur, base_id)

            if base_action == "exclude_base":
                cur.execute(
                    f"UPDATE {APPROVALS_TABLE} SET is_current = FALSE WHERE base_id = %s AND table_id <> %s AND is_current",
                    (base_id, BASE_ROW),
                )
                approval_id, ver = _insert_approval_version(
                    cur, base_id=base_id, table_id=BASE_ROW, base_name=base_name, table_name=None,
                    approved_by=approved_by, ops_run_ref=ops_run_ref, base_action="exclude_base",
                    table_action="exclude", table_schema_fingerprint=None, approved_fields={},
                    rationale=base_rationale,
                )
                applied.append({"table_id": BASE_ROW, "approval_id": approval_id, "version": ver, "base_action": "exclude_base"})
            else:
                base_row = current.get(BASE_ROW)
                if base_row is not None and base_row.base_action == "exclude_base":
                    _insert_approval_version(
                        cur, base_id=base_id, table_id=BASE_ROW, base_name=base_name, table_name=None,
                        approved_by=approved_by, ops_run_ref=ops_run_ref, base_action="include",
                        table_action="include", table_schema_fingerprint=None, approved_fields={},
                        rationale=base_rationale,
                    )
                tables = spec.get("tables")
                if not isinstance(tables, Mapping) or not tables:
                    raise AirtableApprovalError("base_action='include' requires a non-empty 'tables' mapping")

                # Validate every table first, so cross-table lookups can see this spec's own rules.
                pending: dict[str, tuple[str, str, dict[str, dict[str, Any]], str]] = {}
                for table_id, tspec in tables.items():
                    if not isinstance(table_id, str) or not table_id:
                        raise AirtableApprovalError(f"Table key {table_id!r} must be a table id")
                    if not isinstance(tspec, Mapping):
                        raise AirtableApprovalError(f"Table spec for {table_id!r} must be an object")
                    action = tspec.get("table_action")
                    if action not in VALID_TABLE_ACTIONS:
                        raise AirtableApprovalError(
                            f"Table {table_id!r}: invalid table_action {action!r}; must be one of {sorted(VALID_TABLE_ACTIONS)}"
                        )
                    rationale = str(tspec.get("rationale") or "")
                    live = catalog.get(table_id)
                    if action == "exclude":
                        spec_fp = tspec.get("table_schema_fingerprint")
                        if spec_fp is not None and not isinstance(spec_fp, str):
                            raise AirtableApprovalError(
                                f"Table {table_id!r}: table_schema_fingerprint must be a string or null"
                            )
                        fp = live_table_fingerprint(live) if live else spec_fp
                        pending[table_id] = ("exclude", fp, {}, rationale)
                        continue
                    if not live:
                        raise AirtableApprovalError(
                            f"Table {table_id!r} is not in ops.airtable_catalog_fields for base {base_id!r}; run sync-catalog first"
                        )
                    fp = live_table_fingerprint(live)
                    spec_fp = tspec.get("table_schema_fingerprint")
                    if not isinstance(spec_fp, str) or spec_fp != fp:
                        raise AirtableApprovalError(
                            f"Table {table_id!r}: table_schema_fingerprint mismatch (spec={spec_fp!r}, catalog={fp!r})"
                        )
                    pending[table_id] = ("include", fp, _normalize_field_rules(table_id, tspec.get("fields"), live), rationale)

                synced_by_table: dict[str, set[str] | None] = {}
                for table_id, fields in catalog.items():
                    if table_id in pending:
                        act, _fp, rules, _r = pending[table_id]
                        synced_by_table[table_id] = (
                            {f for f, r in rules.items() if r["action"] in SYNCED_FIELD_ACTIONS} if act == "include" else None
                        )
                    else:
                        appr = current.get(table_id)
                        synced_by_table[table_id] = (
                            appr.synced_field_ids() if appr and appr.table_action == "include" else None
                        )
                others = {t: (catalog[t], synced_by_table.get(t)) for t in catalog}
                for table_id, (act, _fp, rules, _r) in pending.items():
                    if act != "include":
                        continue
                    synced = synced_by_table[table_id] or set()
                    for fid in sorted(synced):
                        refs = _unapproved_references(catalog[table_id][fid], catalog[table_id], synced, others)
                        if refs:
                            raise AirtableApprovalError(
                                f"Table {table_id!r}, field {fid!r}: computed field reads fields that are not "
                                f"included or redacted: {refs}; approve those first or exclude this field"
                            )

                for table_id, (act, fp, rules, rationale) in sorted(pending.items()):
                    approval_id, ver = _insert_approval_version(
                        cur, base_id=base_id, table_id=table_id, base_name=base_name,
                        table_name=table_names.get(table_id), approved_by=approved_by,
                        ops_run_ref=ops_run_ref, base_action="include", table_action=act,
                        table_schema_fingerprint=fp, approved_fields=rules, rationale=rationale,
                    )
                    record: dict[str, Any] = {
                        "table_id": table_id, "approval_id": approval_id, "version": ver,
                        "table_action": act, "table_schema_fingerprint": fp,
                    }
                    if act == "include":
                        record["excluded_fields"] = sorted(f for f, r in rules.items() if r["action"] == "exclude")
                        record["redacted_fields"] = sorted(f for f, r in rules.items() if r["action"] == "redact_regex")
                    applied.append(record)

            decisions = refresh_base_table_statuses(cur, base_id)
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "base_id": base_id,
        "base_action": base_action,
        "ops_run_ref": ops_run_ref,
        "approvals": applied,
        "table_statuses": {t: d.sync_status for t, d in decisions.items()},
    }


# --- Review queue ---------------------------------------------------------------------------

def list_pending_airtable_reviews(conn: Any, *, base_ids: Iterable[str] | None = None) -> list[dict[str, Any]]:
    """Tables awaiting initial review, paused by drift, or with new fields awaiting review."""
    ids = list(base_ids or [])
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL AND to_regclass(%s) IS NOT NULL",
                    (TABLE_STATUS_TABLE, CATALOG_FIELDS_TABLE))
        if not cur.fetchone()[0]:
            conn.commit()
            return []
        where = "WHERE (s.sync_status = ANY(%s) OR (s.sync_status = %s AND s.pending_new_fields_count > 0))"
        params: list[Any] = [[STATUS_PENDING_INITIAL_REVIEW, STATUS_DRIFT_PAUSED], STATUS_SYNCING]
        if ids:
            where += " AND s.base_id = ANY(%s)"
            params.append(ids)
        cur.execute(
            f"""
            SELECT s.base_id, s.table_id, s.base_name, s.table_name, s.sync_status, s.status_reason,
                   s.live_schema_fingerprint, s.approved_schema_fingerprint, s.pending_new_fields_count,
                   s.pending_new_fields, s.drift_detected_at, s.drift_diff_json, s.approval_id,
                   s.approval_version, s.ops_run_ref, a.approved_fields_json, a.rationale
            FROM {TABLE_STATUS_TABLE} s
            LEFT JOIN {APPROVALS_TABLE} a ON a.approval_id = s.approval_id
            {where}
            ORDER BY s.base_id, s.table_id
            """,
            params,
        )
        rows = cur.fetchall()
        bases = sorted({r[0] for r in rows})
        fields_by_table: dict[tuple[str, str], list[dict[str, Any]]] = {}
        if bases:
            cur.execute(
                f"""
                SELECT base_id, table_id, field_id, field_name, field_type, options_json, definition_fingerprint
                FROM {CATALOG_FIELDS_TABLE} WHERE base_id = ANY(%s)
                ORDER BY base_id, table_id, field_id
                """,
                (bases,),
            )
            for b, t, fid, name, ftype, options, def_fp in cur.fetchall():
                fields_by_table.setdefault((b, t), []).append({
                    "field_id": fid, "field_name": name, "field_type": ftype,
                    "options": _json(options) or {}, "definition_fingerprint": def_fp,
                    "credential_like_name": is_sensitive_field_name(name),
                })
    conn.commit()
    out = []
    for r in rows:
        out.append({
            "base_id": r[0], "table_id": r[1], "base_name": r[2], "table_name": r[3],
            "sync_status": r[4], "status_reason": r[5],
            "live_schema_fingerprint": r[6], "approved_schema_fingerprint": r[7],
            "pending_new_fields_count": int(r[8] or 0), "pending_new_fields": list(r[9] or []),
            "drift_detected_at": r[10].isoformat() if r[10] else None,
            "drift_diff": _json(r[11]),
            "approval_id": str(r[12]) if r[12] else None,
            "approval_version": int(r[13]) if r[13] is not None else None,
            "ops_run_ref": r[14],
            "prior_approved_fields": _json(r[15]) or {},
            "prior_rationale": r[16],
            "fields": fields_by_table.get((r[0], r[1]), []),
        })
    return out


def load_table_statuses(conn: Any, *, base_ids: Iterable[str] | None = None) -> list[dict[str, Any]]:
    ids = list(base_ids or [])
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE_STATUS_TABLE,))
        if not cur.fetchone()[0]:
            conn.commit()
            return []
        query = (
            f"SELECT base_id, table_id, base_name, table_name, sync_status, status_reason, "
            f"excluded_fields, redacted_fields, pending_new_fields_count, approval_version, "
            f"last_synced_at, last_reconciled_at, updated_at "
            f"FROM {TABLE_STATUS_TABLE}"
        )
        params: list[Any] = []
        if ids:
            query += " WHERE base_id = ANY(%s)"
            params.append(ids)
        cur.execute(query + " ORDER BY base_id, table_id", params)
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    conn.commit()
    return rows
