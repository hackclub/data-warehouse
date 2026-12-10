from dagster import EnvVar, Nothing
from dagster_sling import SlingResource, SlingConnectionResource
from typing import Any
from urllib.parse import urlparse, parse_qs
import dagster as dg
import ipaddress
import logging
import os
import base64
import psycopg2
from psycopg2 import sql
from ..secret_columns.inventory import excluded_columns
from ._helpers import (
    _drop_invalid_indexes,
    _ensure_target_indexes,
    _ensure_incremental_target_indexes,
    _exclusive_warehouse_sync,
    _sling_connection_url,
)

_logger = logging.getLogger(__name__)

def _validate_sslmode_disable_is_tailscale(env_var_name: str) -> None:
    """
    Validates that if a connection URL uses sslmode=disable, the host must be a
    Tailscale IP (100.64.0.0/10 CGNAT range). This prevents accidentally disabling
    SSL for public-facing databases.
    """
    url = os.getenv(env_var_name, "")
    if not url:
        return

    parsed = urlparse(url)
    query_params = parse_qs(parsed.query)

    # Check if sslmode=disable is set
    sslmode = query_params.get("sslmode", [None])[0]
    if sslmode != "disable":
        return

    # Validate host is a Tailscale IP (100.64.0.0/10)
    host = parsed.hostname
    if not host:
        return

    try:
        ip = ipaddress.ip_address(host)
        tailscale_range = ipaddress.ip_network("100.64.0.0/10")
        if ip not in tailscale_range:
            raise ValueError(
                f"{env_var_name}: sslmode=disable is only allowed for Tailscale IPs "
                f"(100.64.0.0/10). Got host: {host}"
            )
    except ValueError as e:
        if "does not appear to be an IPv4 or IPv6 address" in str(e):
            # Host is a hostname, not an IP - sslmode=disable not allowed
            raise ValueError(
                f"{env_var_name}: sslmode=disable is only allowed for Tailscale IPs "
                f"(100.64.0.0/10), not hostnames. Got host: {host}"
            )
        raise

# Validate special connection URLs at import time
# (Program connection URLs are validated by auto-discovery below)
_SLING_SPECIAL_ENV_VARS = [
    "HACKATIME_COOLIFY_URL",
    "HCER_PUBLIC_GITHUB_DATA_COOLIFY_URL",
    "WAREHOUSE_COOLIFY_URL",
]

for _env_var in _SLING_SPECIAL_ENV_VARS:
    _validate_sslmode_disable_is_tailscale(_env_var)


# --- Special Connection Resources ---
# (Program-specific connections are auto-discovered from programs/)

hackatime_db_connection = SlingConnectionResource(
    name="HACKATIME_DB",  # This name MUST match the 'source' key in replication_config
    type="postgres",
    connection_string=EnvVar("HACKATIME_COOLIFY_URL"),
)

hcer_public_github_data_connection = SlingConnectionResource(
    name="HCER_PUBLIC_GITHUB_DATA_DB",
    type="postgres",
    connection_string=EnvVar("HCER_PUBLIC_GITHUB_DATA_COOLIFY_URL"),
)


def _get_auth_ssh_private_key() -> str:
    """Decode base64-encoded SSH private key from env var."""
    key_b64 = os.getenv("AUTH_SSH_PRIVATE_KEY_B64", "")
    if not key_b64:
        return ""
    return base64.b64decode(key_b64).decode("utf-8")

auth_db_connection = SlingConnectionResource(
    name="AUTH_DB",
    type="postgres",
    host=EnvVar("AUTH_DB_HOST"),
    port=EnvVar("AUTH_DB_PORT"),
    database=EnvVar("AUTH_DB_DATABASE"),
    user=EnvVar("AUTH_DB_USER"),
    password=EnvVar("AUTH_DB_PASSWORD"),
    sslmode="disable",  # SSL not needed through SSH tunnel
    ssh_tunnel=EnvVar("AUTH_SSH_TUNNEL"),
    ssh_private_key=_get_auth_ssh_private_key(),
)


# 30 minutes, in milliseconds.
HCB_SOURCE_STATEMENT_TIMEOUT_MS = "1800000"


def _get_hcb_ssh_private_key() -> str:
    """Decode base64-encoded SSH private key from env var."""
    key_b64 = os.getenv("HCB_SSH_PRIVATE_KEY_B64", "")
    if not key_b64:
        return ""
    return base64.b64decode(key_b64).decode("utf-8")

hcb_db_connection = SlingConnectionResource(
    name="HCB_DB",
    type="postgres",
    host=EnvVar("HCB_DB_HOST"),
    port=EnvVar("HCB_DB_PORT"),
    database=EnvVar("HCB_DB_DATABASE"),
    user=EnvVar("HCB_DB_USER"),
    password=EnvVar("HCB_DB_PASSWORD"),
    ssh_tunnel=EnvVar("HCB_SSH_TUNNEL"),
    ssh_private_key=_get_hcb_ssh_private_key(),
    # HCB's replication role has a 30s statement_timeout. Sling reads each stream
    # in one SELECT, so a first load of a large table (base_hcb.activities has
    # millions of rows) is cancelled at 30s and never finishes. This session
    # setting (milliseconds) raises the limit for the mirror's own reads only,
    # and keeps a cap so a stuck query still ends. Sling's chunked reads would
    # avoid it, but they need a paid Sling Pro token.
    statement_timeout=HCB_SOURCE_STATEMENT_TIMEOUT_MS,
)

# 2. Target Connection (Warehouse Database)
warehouse_db_connection = SlingConnectionResource(
    name="WAREHOUSE_DB",  # This name MUST match the 'target' key in replication_config
    type="postgres",
    connection_string=_sling_connection_url("WAREHOUSE_COOLIFY_URL"),
)



def _isolate_missing_program_connection(conn: SlingConnectionResource) -> SlingConnectionResource:
    """
    Keep one program's missing env var from breaking every job that uses Sling.

    All program connections share the single `sling` resource. Dagster resolves
    every EnvVar in that resource's config before a run starts, so one unset
    `<PROGRAM>_DATABASE_URL` makes run-config validation fail for EVERY job that
    includes any Sling asset (materialize_all_assets_job, materialize_frequent_job).
    That is what froze the whole warehouse from 2026-10-09 to 2026-10-13, when
    `WRONG_TOOL_DATABASE_URL` was added in code but not in the prod environment.

    When the env var is unset, swap in a placeholder URL on an `.invalid` host
    (RFC 2606: it never resolves). Only that program's mirror asset fails, with an
    error that names the missing variable; everything else keeps syncing.
    A module can instead skip on purpose while its reader is not provisioned
    yet, without failing or logging a materialization (see programs/haggle.py).
    """
    env_var_name = getattr(conn.connection_string, "env_var_name", None)
    if not env_var_name or os.getenv(env_var_name):
        return conn

    host = f"missing-env-{env_var_name.lower().replace('_', '-')}.invalid"
    _logger.warning(
        "Sling connection %s: env var %s is not set; its mirror asset will fail "
        "until it is configured. Other Sling assets are unaffected.",
        conn.name,
        env_var_name,
    )
    return SlingConnectionResource(
        name=conn.name,
        type=conn.type,
        connection_string=f"postgres://{host}:5432/unset",
    )


# --- Auto-discover program connections and assets from programs/ ---
import pkgutil as _pkgutil
import importlib as _importlib
from . import programs as _programs_pkg

_program_connections = []
_program_assets = []

for _, _mod_name, _ in _pkgutil.iter_modules(_programs_pkg.__path__):
    _mod = _importlib.import_module(f".programs.{_mod_name}", __package__)
    if getattr(_mod, "__disabled__", False):
        continue
    _conn = getattr(_mod, f"{_mod_name}_db_connection", None)
    if _conn is not None:
        _conn = _isolate_missing_program_connection(_conn)
        _program_connections.append(_conn)
        # Validate SSL configuration
        if hasattr(_conn, 'connection_string') and hasattr(_conn.connection_string, 'env_var_name'):
            _validate_sslmode_disable_is_tailscale(_conn.connection_string.env_var_name)
    _asset_fn = getattr(_mod, f"{_mod_name}_warehouse_mirror", None)
    if _asset_fn is not None:
        _program_assets.append(_asset_fn)

sling_replication_resource = SlingResource(
    connections=[
        hackatime_db_connection,
        hcer_public_github_data_connection,
        auth_db_connection,
        hcb_db_connection,
        *_program_connections,
        warehouse_db_connection,
    ]
)

_HACKATIME_UPDATED_AT_STREAMS = {
    "admin_api_keys": ["id"],
    "api_keys": ["id"],
    "commits": ["sha"],
    "dashboard_rollups": ["id"],
    "deletion_requests": ["id"],
    "email_addresses": ["id"],
    "email_verification_requests": ["id"],
    "flipper_features": ["id"],
    "flipper_gates": ["id"],
    "goals": ["id"],
    "good_job_batches": ["id"],
    "good_job_executions": ["id"],
    "good_job_processes": ["id"],
    "good_job_settings": ["id"],
    "good_jobs": ["id"],
    "heartbeat_import_runs": ["id"],
    "heartbeat_import_sources": ["id"],
    "heartbeat_user_agents": ["user_agent"],
    "heartbeats": ["id"],
    "instance_import_sources": ["id"],
    "leaderboard_entries": ["id"],
    "leaderboards": ["id"],
    "mailkick_subscriptions": ["id"],
    "oauth_applications": ["id"],
    "project_labels": ["id"],
    "project_repo_mappings": ["id"],
    "repo_host_events": ["id"],
    "repositories": ["id"],
    "sailors_log_leaderboards": ["id"],
    "sailors_log_notification_preferences": ["id"],
    "sailors_log_slack_notifications": ["id"],
    "sailors_logs": ["id"],
    "sign_in_tokens": ["id"],
    "trust_level_audit_logs": ["id"],
    "users": ["id"],
    "wakatime_mirrors": ["id"],
}

_HACKATIME_CREATED_AT_STREAMS = {
    "active_storage_attachments": ["id"],
    "active_storage_blobs": ["id"],
    "notable_jobs": ["id"],
    "notable_requests": ["id"],
    "oauth_access_grants": ["id"],
    "oauth_access_tokens": ["id"],
    "versions": ["id"],
}

_HACKATIME_FULL_REFRESH_STREAMS = [
    # These tables currently have no safe timestamp cursor in the source.
    "active_storage_variant_records",
    "pghero_query_stats",
    "pghero_space_stats",
]

# Hackatime's application indexes (hackclub/hackatime db/schema.rb @ 0af027e),
# mirrored onto the warehouse copy so ad-hoc queries (hackatime-mcp, analytics)
# get the same access paths as production - base_hackatime.heartbeats is tens of
# millions of rows and unusable without them. Deliberate differences from
# production, because the warehouse is an eventually-consistent mirror queried
# with arbitrary SQL:
#   - plain non-unique btrees only: uniqueness can't hold when soft-deletes
#     land late, and partial WHERE / INCLUDE / DESC / gin-trgm variants are
#     dropped - a plain btree on the same columns serves a superset of the
#     queries those serve
#   - prefix-redundant specs collapsed: (user_id, project) is served by
#     (user_id, project, time, id)
#   - PK / sync-cursor indexes already come from _replication_index_specs
#   - expression indexes and indexes touching array columns skipped
_HACKATIME_APP_INDEXES: dict[str, list[tuple[str, ...]]] = {
    "active_storage_attachments": [
        ("blob_id",),
        ("record_type", "record_id", "name", "blob_id"),
    ],
    "active_storage_blobs": [
        ("key",),
    ],
    # Token columns are not mirrored (secret_columns/inventory.py), so prod's
    # token lookup indexes on admin_api_keys, api_keys, oauth_access_grants,
    # oauth_access_tokens and sign_in_tokens have no warehouse counterpart.
    "admin_api_keys": [
        ("user_id", "name"),
    ],
    "api_keys": [
        ("user_id", "name"),
    ],
    "commits": [
        ("repository_id",),
        ("user_id", "created_at"),
    ],
    "dashboard_rollups": [
        ("bucket_value",),
        ("dimension",),
        ("user_id", "dimension", "bucket_value_present", "bucket_value"),
    ],
    "deletion_requests": [
        ("status",),
        ("user_id", "status"),
    ],
    "email_addresses": [
        ("email",),
        ("user_id",),
    ],
    "email_verification_requests": [
        ("email",),
        ("user_id",),
    ],
    "flipper_features": [
        ("key",),
    ],
    "flipper_gates": [
        ("feature_key", "key", "value"),
    ],
    "goals": [
        ("user_id",),
    ],
    "good_job_executions": [
        ("active_job_id", "created_at"),
        ("process_id", "created_at"),
    ],
    "good_job_settings": [
        ("key",),
    ],
    "good_jobs": [
        ("active_job_id", "created_at"),
        ("batch_callback_id",),
        ("batch_id",),
        ("concurrency_key",),
        ("cron_key", "created_at"),
        ("cron_key", "cron_at"),
        ("finished_at",),
        ("locked_by_id",),
        ("priority", "created_at"),
        ("priority", "scheduled_at"),
        ("queue_name", "scheduled_at"),
        ("scheduled_at",),
    ],
    "heartbeat_import_runs": [
        ("user_id", "created_at"),
        ("user_id", "state"),
    ],
    "heartbeat_import_sources": [
        ("user_id",),
    ],
    "heartbeats": [
        ("category", "time"),
        ("fields_hash",),
        ("ip_address",),
        ("ja4_id",),
        ("machine",),
        ("project", "time"),
        ("source_type", "time", "user_id", "project"),
        ("time", "source_type"),
        ("time", "user_id"),
        ("user_agent",),
        ("user_id", "category", "time"),
        ("user_id", "editor", "time"),
        ("user_id", "id"),
        ("user_id", "language", "time", "id"),
        ("user_id", "operating_system", "time"),
        ("user_id", "project", "time", "id"),
        ("user_id", "source_type", "id"),
        ("user_id", "time", "category"),
        ("user_id", "time", "id"),
        ("user_id", "time", "language"),
        ("user_id", "time", "project"),
    ],
    "instance_import_sources": [
        ("user_id",),
    ],
    "leaderboard_entries": [
        ("leaderboard_id", "user_id"),
    ],
    "leaderboards": [
        ("start_date", "period_type", "timezone_utc_offset"),
    ],
    "mailkick_subscriptions": [
        ("subscriber_type", "subscriber_id", "list"),
    ],
    "notable_requests": [
        ("user_type", "user_id"),
    ],
    "oauth_access_grants": [
        ("application_id",),
        ("resource_owner_id",),
    ],
    "oauth_access_tokens": [
        ("application_id",),
        ("resource_owner_id",),
    ],
    "oauth_applications": [
        ("owner_type", "owner_id"),
        ("uid",),
    ],
    "project_labels": [
        ("user_id", "project_key"),
    ],
    "project_repo_mappings": [
        ("project_name",),
        ("repository_id",),
        ("user_id", "archived_at"),
        ("user_id", "project_name"),
    ],
    "repo_host_events": [
        ("provider",),
        ("user_id", "provider", "created_at"),
    ],
    "repositories": [
        ("url",),
    ],
    "sailors_log_notification_preferences": [
        ("slack_uid", "slack_channel_id"),
    ],
    "sailors_logs": [
        ("slack_uid",),
    ],
    "sign_in_tokens": [
        ("user_id",),
    ],
    "trust_level_audit_logs": [
        ("changed_by_id", "created_at"),
        ("user_id", "created_at"),
    ],
    "users": [
        # prod pairs this with github_access_token for token-auth lookups;
        # no warehouse query needs a secrets column as an index key
        ("github_uid",),
        ("hca_id",),
        ("leaderboard_shadowbanned",),
        ("leaderboard_shadowbanned_by_id",),
        ("slack_uid",),
        ("timezone", "trust_level"),
        ("username",),
    ],
    "versions": [
        ("item_type", "item_id"),
    ],
    "wakatime_mirrors": [
        ("user_id", "endpoint_url"),
    ],
}

def _hackatime_app_index_specs() -> list[tuple[str, str, tuple[str, ...]]]:
    """Target index specs for Hackatime's mirrored application indexes."""
    return [
        ("base_hackatime", table_name, columns)
        for table_name, specs in _HACKATIME_APP_INDEXES.items()
        for columns in specs
    ]



def _incremental_stream(primary_key: list[str], update_key: str) -> dict[str, Any]:
    return {
        "mode": "incremental",
        "primary_key": primary_key,
        "update_key": update_key,
    }


def _hackatime_stream(table_name: str, stream: dict[str, Any]) -> dict[str, Any]:
    """Leave the inventory's credential columns (API keys, OAuth and sign-in
    tokens, GitHub/Slack/Auth tokens on users) out of the copy. See
    orpheus_engine/defs/secret_columns/inventory.py."""
    excluded = excluded_columns("base_hackatime", table_name)
    if excluded:
        stream = {**stream, "select": [f"-{column}" for column in excluded]}
    return stream


def _hackatime_streams() -> dict[str, Any]:
    streams: dict[str, Any] = {
        "public.pg_stat_statements": {"disabled": True},
        "public.pg_stat_statements_info": {"disabled": True},
        "public.schema_migrations": {"disabled": True},
        "public.ar_internal_metadata": {"disabled": True},
        "public.solid_cache_entries": {"disabled": True},
    }

    for table_name, primary_key in _HACKATIME_UPDATED_AT_STREAMS.items():
        streams[f"public.{table_name}"] = _hackatime_stream(
            table_name, _incremental_stream(primary_key, "updated_at")
        )

    for table_name, primary_key in _HACKATIME_CREATED_AT_STREAMS.items():
        streams[f"public.{table_name}"] = _hackatime_stream(
            table_name, _incremental_stream(primary_key, "created_at")
        )

    for table_name in _HACKATIME_FULL_REFRESH_STREAMS:
        streams[f"public.{table_name}"] = _hackatime_stream(table_name, {"mode": "full-refresh"})

    # Dropped upstream: raw_heartbeat_uploads, ahoy_events, ahoy_visits.
    # Listing missing streams causes Sling to fail.
    return streams


# --- Define Replication Configuration ---
hackatime_replication_config = {
    "source": "HACKATIME_DB",
    "target": "WAREHOUSE_DB",

    "defaults": {
        "object": "base_hackatime.{stream_table}",
    },

    "streams": _hackatime_streams(),
}


# --- Hackatime missing-id reconciliation ---
# An incremental stream copies rows whose update_key is above the warehouse's
# max. A row committed late, or written with an old updated_at, sits below that
# watermark forever: a Hackatime users row never reached the warehouse while
# rows around it did. After each sync, compare ids with the source and upsert
# the missing rows by id.
_HACKATIME_RECONCILED_STREAMS: dict[str, str] = {
    "users": "id",  # integer ids: one id scan on each side, a few seconds
}
# A larger gap means something else is wrong (a reload, a source swap); copy this
# many per run and say so rather than build a huge IN list.
_HACKATIME_RECONCILE_MAX_IDS = 5000


def _missing_ids(source_ids, warehouse_ids) -> list[int]:
    """Ids in the source that the warehouse copy lacks, ascending."""
    return sorted(set(source_ids) - set(warehouse_ids))


def _quote_column(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _hackatime_backfill_config(
    table_name: str, key: str, ids: list[int], source_columns: list[str]
) -> dict[str, Any]:
    """A one-stream Sling config that upserts the given ids into base_hackatime.<table>.

    Incremental with a primary key and no update key makes Sling merge every row
    the query returns. The explicit column list leaves out the inventory's
    credential columns, as the main stream's `-col` list does.
    """
    excluded = set(excluded_columns("base_hackatime", table_name))
    columns = [c for c in source_columns if c not in excluded]
    if key not in columns:
        raise ValueError(f"base_hackatime.{table_name}: key {key} is not a source column")
    id_list = ", ".join(str(int(i)) for i in ids)
    return {
        "source": "HACKATIME_DB",
        "target": "WAREHOUSE_DB",
        "streams": {
            f"public.{table_name}": {
                "sql": (
                    f"select {', '.join(_quote_column(c) for c in columns)} "
                    f"from public.{_quote_column(table_name)} "
                    f"where {_quote_column(key)} in ({id_list})"
                ),
                "mode": "incremental",
                "primary_key": [key],
                "object": f"base_hackatime.{table_name}",
            },
        },
    }


def _fetch_ids(conn_url: str, schema: str, table_name: str, key: str) -> list[int]:
    conn = psycopg2.connect(
        conn_url,
        application_name="hackatime-id-reconcile",
        options="-c default_transaction_read_only=on -c statement_timeout=120000",
    )
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT {} FROM {}.{}").format(
                    sql.Identifier(key), sql.Identifier(schema), sql.Identifier(table_name)
                )
            )
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def _fetch_source_columns(conn_url: str, table_name: str) -> list[str]:
    conn = psycopg2.connect(
        conn_url,
        application_name="hackatime-id-reconcile",
        options="-c default_transaction_read_only=on -c statement_timeout=60000",
    )
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = %s ORDER BY ordinal_position",
                (table_name,),
            )
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()


def _reconcile_hackatime_missing_ids(context: dg.AssetExecutionContext, sling: SlingResource) -> dict[str, Any]:
    """Upsert source rows whose ids are missing from the warehouse. Returns metadata."""
    source_url = os.getenv("HACKATIME_COOLIFY_URL")
    warehouse_url = os.getenv("WAREHOUSE_COOLIFY_URL")
    if not source_url or not warehouse_url:
        context.log.warning("Hackatime id reconciliation skipped: a connection URL is not set")
        return {"reconcile_skipped": True}

    metadata: dict[str, Any] = {}
    for table_name, key in _HACKATIME_RECONCILED_STREAMS.items():
        missing = _missing_ids(
            _fetch_ids(source_url, "public", table_name, key),
            _fetch_ids(warehouse_url, "base_hackatime", table_name, key),
        )
        metadata[f"reconcile_{table_name}_missing"] = len(missing)
        if not missing:
            continue
        batch = missing[:_HACKATIME_RECONCILE_MAX_IDS]
        if len(missing) > len(batch):
            context.log.warning(
                f"base_hackatime.{table_name}: {len(missing)} ids missing; backfilling the "
                f"first {len(batch)} this run"
            )
        context.log.info(f"base_hackatime.{table_name}: backfilling {len(batch)} missing id(s)")
        config = _hackatime_backfill_config(
            table_name, key, batch, _fetch_source_columns(source_url, table_name)
        )
        for _ in sling.replicate(context=context, replication_config=config):
            pass
        metadata[f"reconcile_{table_name}_backfilled"] = len(batch)
    return metadata


# --- Define Replication Configuration ---
hcer_public_github_data_replication_config = {
    "source": "HCER_PUBLIC_GITHUB_DATA_DB",
    "target": "WAREHOUSE_DB",

    "defaults": {
        "mode": "full-refresh",
        "object": "base_hcer_public_github_data.{stream_table}",
    },

    "streams": {
        "public.*": None,
        "public.schema_migrations": {"disabled": True},
        "public.ar_internal_metadata": {"disabled": True},
        # GitHub OAuth tokens (secret_columns/inventory.py); keep the rest
        "public.access_tokens": {"select": ["-access_token"]},
    }
}

# --- HCB admin-workflow history (PaperTrail) ---
# HCB records who approved a transfer, closed a request or reviewed an invoice in
# its PaperTrail `versions` table (whodunnit = the acting user's id), not in
# public_activity. The mirror's login cannot read most of the admin-queue tables
# themselves (governance_admin_transfer_approval_attempts,
# organizer_position_deletion_requests, g_suite_accounts, fee_reimbursements,
# payroll_invoices, payroll_positions, w9s, tax_forms), but it can read
# `versions`, so `base_hcb.admin_workflow_versions` copies the versions of these
# models only. If HCB grants one of those tables later, add it as its own
# stream with an allowlisted `select`, as check_deposits below.
# (lost_receipt_statements, admin_ledger_audits, admin_ledger_audit_tasks and
# sponsors were granted column by column on 2026-12-09 and are their own
# streams below.)
#
# `versions` holds full before/after snapshots, including bank details, addresses,
# names, emails, free text and ciphertext. Neither `object` nor the raw
# `object_changes` is copied. The stream keeps:
#   - row metadata (who, when, which record, which event);
#   - `changed_fields`: the names of the changed attributes, never their values;
#   - `changes`: `object_changes` cut down on the source to the attributes in
#     HCB_VERSION_CHANGE_KEYS (states, actor and record ids, timestamps, amounts).
HCB_VERSION_ITEM_TYPES = (
    # Transfers an admin approves, rejects or sends.
    "AchTransfer", "Check", "CheckDeposit", "Disbursement", "IncreaseCheck",
    "PaypalTransfer", "Wire", "WiseTransfer",
    # Who approved a transfer, against which admin limit.
    "Governance::Admin::Transfer::ApprovalAttempt",
    "Governance::Admin::Transfer::Limit",
    # Admin review queues.
    "Contract", "Employee::Payment", "Event", "Event::Application",
    "FeeReimbursement", "GSuite", "GSuite::Revocation", "GSuiteAccount", "Invoice",
    "OrganizerPositionDeletionRequest", "Payroll::Invoice", "Payroll::Position",
    "Reimbursement::Report", "Tax::Form", "W9",
)
HCB_VERSION_CHANGE_KEYS = (
    # States and outcomes (enumerations)
    "aasm_state", "status", "result", "denial_reason", "increase_status",
    "column_status", "column_delivery_status", "rejection_reason", "form_type",
    "transfer_type", "payout_type", "currency", "same_day",
    # Who did it, or who it is for
    "user_id", "creator_id", "created_by_id", "processor_id", "fulfilled_by_id",
    "requested_by_id", "reviewed_by_id", "reviewer_id", "approved_by_id",
    "closed_by_id", "submitted_by_id", "assignee_id", "archived_by_id",
    "voided_by_id", "manually_marked_as_paid_user_id", "uploaded_by_id",
    "sent_by_id", "manager_id", "point_of_contact_id",
    # Which record it belongs to
    "event_id", "source_event_id", "transfer_id", "organizer_position_id",
    "organizer_position_invite_id", "governance_admin_transfer_limit_id",
    "governance_request_context_id", "g_suite_id", "payroll_position_id",
    "payment_id", "payout_id", "disbursement_id", "legal_entity_id",
    "fee_reimbursement_group_id", "entity_id", "entity_type",
    "contractable_id", "contractable_type",
    # When
    "approved_at", "rejected_at", "canceled_at", "processed_at", "fulfilled_at",
    "deposited_at", "errored_at", "in_transit_at", "pending_at", "closed_at",
    "accepted_at", "verified_at", "suspended_at", "sent_at", "completed_at",
    "failed_at", "signed_at", "submitted_at", "under_review_at", "archived_at",
    "void_at", "void_v2_at", "finalized_at", "manually_marked_as_paid_at",
    "deleted_at", "onboarding_at", "onboarded_at", "terminated_at",
    "scheduled_on", "scheduled_at", "activated_at", "hidden_at",
    "reimbursement_requested_at", "reimbursement_approved_at", "reimbursed_at",
    # How much
    "amount", "amount_cents", "attempted_amount_cents", "current_limit_amount_cents",
    "current_limit_used_amount_cents", "current_limit_remaining_amount_cents",
    "amount_due", "amount_paid", "total",
    # Organization controls an admin toggles
    "financially_frozen", "demo_mode", "risk_level", "can_front_balance",
)


def _sql_text_array(values: tuple[str, ...]) -> str:
    for value in values:
        if not value.replace("_", "").replace(":", "").isalnum():
            raise ValueError(f"unexpected character in {value!r}")
    return "array[" + ", ".join(f"'{v}'" for v in values) + "]::text[]"


HCB_ADMIN_WORKFLOW_VERSIONS_SQL = f"""
select v.id, v.item_type, v.item_id, v.event, v.whodunnit, v.impersonated_by_id,
       v.user_session_id, v.api_token_id, v.created_at,
       (select string_agg(k.key, ',' order by k.key)
          from jsonb_object_keys(v.object_changes) as k(key)) as changed_fields,
       (select jsonb_object_agg(c.key, c.value)
          from jsonb_each(v.object_changes) as c(key, value)
         where c.key = any({_sql_text_array(HCB_VERSION_CHANGE_KEYS)})) as changes
from public.versions v
where v.item_type = any({_sql_text_array(HCB_VERSION_ITEM_TYPES)})
  and {{incremental_where_cond}}
"""

# For calculating monthly actives and transaction ledger
hcb_replication_config = {
    "source": "HCB_DB",
    "target": "WAREHOUSE_DB",

    "defaults": {
        "mode": "incremental",
        "primary_key": ["id"],
        "update_key": "updated_at",
        "object": "base_hcb.{stream_table}",
    },

    "streams": {
        # --- Users & Activity ---
        "public.users": None,
        "public.user_seen_at_histories": None,
        "public.organizer_positions": None,
        # The dashboard activity feed (public_activity gem): who did what, to
        # which record, in which org. Metadata only: `parameters` is free-form
        # YAML that can hold names, emails and amounts, so it is not mirrored.
        # The first load reads every row in one query; see statement_timeout
        # on hcb_db_connection.
        "public.activities": {
            "primary_key": ["id"],
            "update_key": "updated_at",
            "select": [
                "id", "key", "owner_id", "owner_type", "recipient_id",
                "recipient_type", "trackable_id", "trackable_type", "event_id",
                "created_at", "updated_at",
            ],
        },
        # Comments on HCB records, including the team's admin-only notes.
        # Metadata only: the body (content_ciphertext) is not mirrored.
        "public.comments": {
            "primary_key": ["id"],
            "update_key": "updated_at",
            "select": [
                "id", "user_id", "commentable_type", "commentable_id",
                "admin_only", "action", "has_untracked_edit", "deleted_at",
                "created_at", "updated_at",
            ],
        },

        # --- Core Financial Tables ---
        "public.events": None,
        "public.event_plans": None,
        "public.canonical_transactions": None,
        "public.canonical_event_mappings": None,
        "public.canonical_pending_transactions": None,
        "public.canonical_pending_event_mappings": None,
        "public.canonical_pending_settled_mappings": None,
        "public.canonical_pending_declined_mappings": None,
        "public.hcb_codes": None,
        "public.fees": None,

        # --- Payment/Vendor Tables ---
        "public.disbursements": None,
        "public.ach_transfers": None,
        "public.donations": {"select": ["-stripe_client_secret"]},  # payment client secret
        "public.wires": None,
        "public.checks": None,
        "public.increase_checks": None,
        "public.wise_transfers": {
            "select": [
                "id", "aasm_state", "amount_cents", "approved_at", "sent_at",
                "currency", "payment_for", "recipient_country",
                "recipient_email", "recipient_name", "return_reason",
                "quoted_usd_amount_cents", "usd_amount_cents", "event_id",
                "user_id", "created_at", "updated_at",
            ],  # Excludes recipient bank/address/phone and *_ciphertext PII
        },
        "public.paypal_transfers": None,
        # Mobile check deposits an admin reviews. Excludes front_file_id and
        # back_file_id (the check images).
        "public.check_deposits": {
            "select": [
                "id", "event_id", "created_by_id", "amount_cents",
                "increase_status", "rejection_reason", "increase_id",
                "column_id", "created_at", "updated_at",
            ],
        },
        # Invoices to sponsors, and an admin marking one paid or voiding it.
        # Excludes memo, item_description and statement_descriptor (free text),
        # the hosted invoice and PDF links, Stripe ids, the payer's card and bank
        # details, and manually_marked_as_paid_reason (free text).
        "public.invoices": {
            "select": [
                "id", "sponsor_id", "creator_id", "aasm_state", "status",
                "amount_due", "amount_paid", "amount_remaining", "subtotal",
                "total", "due_date", "finalized_at", "attempted", "attempt_count",
                "auto_advance", "livemode", "payment_method_type",
                "manually_marked_as_paid_at", "manually_marked_as_paid_user_id",
                "archived_at", "archived_by_id", "voided_by_id", "void_v2_at",
                "payout_id", "payout_creation_queued_at",
                "payout_creation_queued_for",
                "payout_creation_balance_available_at",
                "payout_creation_balance_net",
                "payout_creation_balance_stripe_fee", "reimbursable",
                "fee_reimbursement_id", "created_at", "updated_at",
            ],
        },
        # Which organization each invoice sponsor belongs to
        # (invoices.sponsor_id -> sponsors.event_id). HCB grants SELECT on
        # these two columns only; the sponsor's name, contact email, address,
        # slug and Stripe customer id stay on HCB. With no updated_at to
        # follow, the stream reloads this small two-integer-column table
        # each run, so an edited event_id or a deleted sponsor is never stale.
        "public.sponsors": {
            "mode": "full-refresh",
            "select": ["id", "event_id"],
        },

        # --- Admin ledger audits ---
        # HCB's ledger reviews: an audit (with its `start` date) and its
        # tasks, each a transaction (hcb_code or ledger item) with a reviewer
        # and a status. HCB grants SELECT on these columns only.
        "public.admin_ledger_audits": {
            "select": ["id", "start", "created_at", "updated_at"],
        },
        "public.admin_ledger_audit_tasks": {
            "select": [
                "id", "admin_ledger_audit_id", "hcb_code_id", "ledger_item_id",
                "reviewer_id", "status", "created_at", "updated_at",
            ],
        },

        # --- Admin workflow history ---
        # See HCB_VERSION_ITEM_TYPES. PaperTrail rows are written once, so the
        # stream appends by id. The source has no index on created_at; it reads
        # through the (item_type, item_id) index on a first load and the id
        # index after that.
        "public.versions": {
            "sql": HCB_ADMIN_WORKFLOW_VERSIONS_SQL,
            "primary_key": ["id"],
            "update_key": "id",
            "object": "base_hcb.admin_workflow_versions",
        },

        # --- Reimbursements ---
        # The chain behind every HCB-710 expense-payout ledger row:
        # expense_payouts -> expenses (the human-readable memo) -> reports
        # (title + who gets reimbursed). payout_holdings links a report's
        # HCB-712 holding to the transfer that actually paid the person.
        "public.reimbursement_reports": {
            "select": [
                "id", "user_id", "event_id", "invited_by_id", "name",
                "maximum_amount_cents", "aasm_state", "submitted_at",
                "reimbursement_requested_at", "reimbursement_approved_at",
                "rejected_at", "reimbursed_at", "created_at", "updated_at",
                "deleted_at", "reviewer_id", "conversion_rate", "currency",
                "card_grant_id",
            ],  # Excludes invite_message free text
        },
        # Upstream hackclub/hcb PR #16301 dropped `category` in favor of
        # `transaction_category_slug` (#15936, backfilled via update_columns
        # without bumping updated_at). A full refresh drops the stale
        # column and backfills slugs cleanly on existing rows.
        "public.reimbursement_expenses": {
            "mode": "full-refresh",
            "select": [
                "id", "reimbursement_report_id", "approved_by_id", "memo",
                "amount_cents", "description", "aasm_state", "approved_at",
                "created_at", "updated_at", "expense_number", "deleted_at",
                "type", "value", "transaction_category_slug",
            ],
        },
        "public.reimbursement_expense_payouts": None,
        "public.reimbursement_payout_holdings": None,

        # --- Card/Authorization Tables ---
        "public.stripe_cards": None,
        "public.stripe_cardholders": None,
        "public.stripe_authorizations": None,  # Frozen upstream since 2023-09; kept for history
        "public.card_grants": None,
        # Modern card-transaction detail (merchant, card, cardholder, auth
        # method) lives in the stripe_transaction jsonb of these two tables.
        # NOTE: the replication role has a 30s source-side statement_timeout;
        # hcb_db_connection raises it for the mirror's session (see there), so
        # a from-scratch reload of raw_pending_stripe_transactions (~1 GB)
        # fits as long as it reads in under that cap.
        "public.raw_stripe_transactions": None,
        "public.raw_pending_stripe_transactions": None,

        # --- Tags/Metadata ---
        "public.tags": None,
        "public.event_tags": None,
        "public.hcb_codes_tags": {
            "primary_key": ["hcb_code_id", "tag_id"],  # Join table, no id column
        },

        # --- Receipts ---
        "public.receipts": {
            "select": [
                "id", "user_id", "receiptable_type", "receiptable_id",
                "upload_method", "suggested_memo", "data_extracted",
                "extracted_subtotal_amount_cents", "extracted_total_amount_cents",
                "extracted_date", "extracted_merchant_name", "extracted_merchant_url",
                "extracted_merchant_zip_code", "extracted_currency",
                "textual_content_source", "created_at", "updated_at"
            ],  # Excludes *_ciphertext and *_bidx columns
        },
        # A user's signed statement standing in for a lost receipt. HCB grants
        # SELECT on these columns only; merchant, date, purpose and the
        # signer's name stay on HCB.
        "public.lost_receipt_statements": {
            "select": [
                "id", "receipt_id", "submitter_id", "total_amount_cents",
                "confirmed_at", "created_at", "updated_at",
            ],
        },
    }
}

# --- Auth Database Replication Configuration ---
# Absolute minimum permissions - only columns needed to generate events for monthly
# active stats (e.g. "logged in at"). SELECT * is blocked, explicit columns only.
auth_replication_config = {
    "source": "AUTH_DB",
    "target": "WAREHOUSE_DB",

    "defaults": {
        "mode": "incremental",
        "primary_key": ["id"],
    },

    "streams": {
        "public.activities": {
            "object": "base_auth.activities",
            "select": ["id", "owner_id", "owner_type", "key", "trackable_type", "trackable_id", "parameters", "created_at", "updated_at"],
            "update_key": "updated_at",
        },
        "public.identities": {
            "object": "base_auth.identities",
            "select": ["id", "primary_email", "updated_at"],
            "update_key": "updated_at",
        },
        "public.oauth_access_tokens": {
            "object": "base_auth.oauth_access_tokens",
            "select": ["id", "application_id", "resource_owner_id", "created_at"],
            "update_key": "created_at",
        },
        "public.oauth_applications": {
            "object": "base_auth.oauth_applications",
            "select": ["id", "name", "trust_level", "updated_at"],
            "update_key": "updated_at",
        },
    }
}


# --- Special Asset Functions ---
# (Program-specific assets are auto-discovered from programs/)

@dg.asset(
    name="hackatime_warehouse_mirror",
    group_name="sling",
    compute_kind="sling",
)
def hackatime_warehouse_mirror(
    context: dg.AssetExecutionContext,
    sling: SlingResource,
) -> Nothing:
    """Replicates the entire Hackatime DB → warehouse in a single shot."""
    context.log.info("Starting Hackatime → warehouse Sling replication")
    _ensure_incremental_target_indexes(context, hackatime_replication_config)

    # Iterate through the generator **without yielding** its events.
    for _ in sling.replicate(
        context=context,
        replication_config=hackatime_replication_config,
    ):
        pass

    context.log.info("Replication finished")
    metadata: dict[str, Any] = {"replicated": True}
    # A reconciliation failure must not fail the mirror: the sync above is done,
    # and the DAU job depends on this asset. It is logged and in the metadata,
    # and the next run tries again.
    try:
        metadata.update(_reconcile_hackatime_missing_ids(context, sling))
    except Exception as error:  # noqa: BLE001
        context.log.warning(f"Hackatime id reconciliation failed: {type(error).__name__}: {error}")
        metadata["reconcile_error"] = type(error).__name__
    context.add_output_metadata(metadata)
    return None



@dg.asset(
    name="hackatime_warehouse_app_indexes",
    group_name="sling",
    compute_kind="postgres",
    deps=[dg.AssetKey("hackatime_warehouse_mirror")],
)
def hackatime_warehouse_app_indexes(
    context: dg.AssetExecutionContext,
) -> None:
    """Creates Hackatime's application indexes on the warehouse copy.

    Runs as a downstream dependency of hackatime_warehouse_mirror so that
    index creation never blocks the Sling sync. If this asset fails or times
    out, heartbeats keep flowing — queries are just slower until indexes land.
    """
    _drop_invalid_indexes(context, "base_hackatime")
    _ensure_target_indexes(context, _hackatime_app_index_specs())



@dg.asset(
    name="hcer_public_github_data_warehouse_mirror",
    group_name="sling",
    compute_kind="sling",
)
def hcer_public_github_data_warehouse_mirror(
    context: dg.AssetExecutionContext,
    sling: SlingResource,
) -> Nothing:
    """Replicates the entire HCER Public GitHub Data DB → warehouse in a single shot."""
    context.log.info("Starting HCER Public GitHub Data → warehouse Sling replication")

    for _ in sling.replicate(
        context=context,
        replication_config=hcer_public_github_data_replication_config,
    ):
        pass

    context.log.info("Replication finished")
    context.add_output_metadata({"replicated": True})
    return None


# Name of the warehouse advisory lock held while hcb_warehouse_mirror runs.
HCB_MIRROR_LOCK_NAME = "hcb_warehouse_mirror"


@dg.asset(
    name="hcb_warehouse_mirror",
    group_name="sling",
    compute_kind="sling",
)
def hcb_warehouse_mirror(
    context: dg.AssetExecutionContext,
    sling: SlingResource,
) -> Nothing:
    """Replicates HCB's tables (hcb_replication_config) → warehouse schema `base_hcb` via SSH tunnel.

    Runs every 15 minutes in its own job (orpheus_engine/schedules.py). The
    advisory lock makes sure only one copy writes the `base_hcb` tables at a time,
    whatever started it.
    """
    with _exclusive_warehouse_sync(HCB_MIRROR_LOCK_NAME):
        context.log.info("Starting HCB → warehouse Sling replication")
        _ensure_incremental_target_indexes(context, hcb_replication_config)

        for _ in sling.replicate(
            context=context,
            replication_config=hcb_replication_config,
        ):
            pass

    context.log.info("Replication finished")
    context.add_output_metadata({"replicated": True})
    return None


@dg.asset(
    name="auth_warehouse_mirror",
    group_name="sling",
    compute_kind="sling",
)
def auth_warehouse_mirror(
    context: dg.AssetExecutionContext,
    sling: SlingResource,
) -> Nothing:
    """Replicates Auth DB tables → warehouse with explicit column selection."""
    context.log.info("Starting Auth → warehouse Sling replication")
    _ensure_incremental_target_indexes(context, auth_replication_config)

    for _ in sling.replicate(
        context=context,
        replication_config=auth_replication_config,
    ):
        pass

    context.log.info("Replication finished")
    context.add_output_metadata({"replicated": True})
    return None
