"""Polling-based near-realtime Airtable sync (Phase 1: catalog, approvals, permissions).

Imports only the standard library, ``requests``, ``psycopg2`` and (lazily)
``google-re2``, so ``bin/warehouse-airtable-sync`` can upload this package on
its own and run it in the app container.
"""

from .approvals import (
    APPROVALS_TABLE,
    STATUS_DRIFT_PAUSED,
    STATUS_ERROR,
    STATUS_EXCLUDED,
    STATUS_PENDING_INITIAL_REVIEW,
    STATUS_SYNCING,
    TABLE_STATUS_TABLE,
    AirtableApproval,
    AirtableApprovalError,
    TableDecision,
    apply_airtable_approval_spec,
    approved_request_field_ids,
    classify_table,
    ensure_approvals_schema,
    list_pending_airtable_reviews,
    load_table_statuses,
    refresh_base_table_statuses,
)
from .client import (
    AirtableApiError,
    AirtableClient,
    DualRateLimiter,
    TokenBucket,
    attachment_field_ids,
    extract_base_id,
    parse_retry_after,
    sanitize_attachments,
)
from .config import AirtableSyncSettings
from .fields import (
    CatalogField,
    compute_table_schema_fingerprint,
    field_definition_fingerprint,
    is_sensitive_field_name,
)
from .permissions import (
    SOURCE_SYSTEM_AIRTABLE,
    collect_airtable_permissions,
    resolve_airtable_grants,
    sync_airtable_permissions,
)
from .redaction import (
    InvalidRedactRule,
    RedactionUnavailable,
    apply_redact_rules,
    compile_linear,
    compile_redact_pattern,
    redact_secrets,
    validate_redact_rule,
)
from .schema_history import (
    BaseInfo,
    CatalogSyncReport,
    apply_base_catalog_snapshot,
    ensure_catalog_schema,
    record_pat_access_missing,
    record_removed_bases,
    sync_airtable_catalog,
)

__all__ = [
    "APPROVALS_TABLE",
    "STATUS_DRIFT_PAUSED",
    "STATUS_ERROR",
    "STATUS_EXCLUDED",
    "STATUS_PENDING_INITIAL_REVIEW",
    "STATUS_SYNCING",
    "TABLE_STATUS_TABLE",
    "SOURCE_SYSTEM_AIRTABLE",
    "AirtableApiError",
    "AirtableApproval",
    "AirtableApprovalError",
    "AirtableClient",
    "AirtableSyncSettings",
    "BaseInfo",
    "CatalogField",
    "CatalogSyncReport",
    "DualRateLimiter",
    "InvalidRedactRule",
    "RedactionUnavailable",
    "TableDecision",
    "TokenBucket",
    "apply_airtable_approval_spec",
    "apply_base_catalog_snapshot",
    "apply_redact_rules",
    "approved_request_field_ids",
    "attachment_field_ids",
    "classify_table",
    "collect_airtable_permissions",
    "compile_linear",
    "compile_redact_pattern",
    "compute_table_schema_fingerprint",
    "ensure_approvals_schema",
    "ensure_catalog_schema",
    "extract_base_id",
    "field_definition_fingerprint",
    "is_sensitive_field_name",
    "list_pending_airtable_reviews",
    "load_table_statuses",
    "parse_retry_after",
    "record_pat_access_missing",
    "record_removed_bases",
    "redact_secrets",
    "refresh_base_table_statuses",
    "resolve_airtable_grants",
    "sanitize_attachments",
    "sync_airtable_catalog",
    "sync_airtable_permissions",
    "validate_redact_rule",
]
