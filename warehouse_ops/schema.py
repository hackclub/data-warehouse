"""The ops API's own tables, and every grant its login holds.

``hc_warehouse_ops`` owns three tables of its own, the timeline's mapping
tables and the ``marts_timeline`` schema (``orpheus_engine/timeline``), and may
otherwise read and write only the sync bookkeeping below. It has no predefined role such as
``pg_read_all_data``: it cannot read mirrored data (``base_*``, ``derived_*``,
``marts_*`` other than ``marts_ops``), ``private.orchard_sync_targets`` or any other
credential table. ``scripts/provision_warehouse_ops_login.py`` renders this
into SQL for the admin step; the tests run it on a throwaway Postgres.
"""

from __future__ import annotations

from orpheus_engine.timeline import install as timeline_install
from orpheus_engine.timeline.compiler import FUNCTION_SIGNATURE as TIMELINE_FUNCTION
from orpheus_engine.timeline.compiler import SCHEMA as TIMELINE_SCHEMA
from orpheus_engine.timeline.manage import HISTORY_TABLE as TIMELINE_HISTORY_TABLE
from orpheus_engine.timeline.manage import MAPPINGS_TABLE as TIMELINE_MAPPINGS_TABLE

OPS_ROLE = "hc_warehouse_ops"
# The second, read-only login that POST /api/ops/warehouse/query runs as
# (WAREHOUSE_OPS_QUERY_DATABASE_URL). It holds explicit schema-level USAGE +
# SELECT on data schemas and ops (no pg_read_all_data, no access to private,
# internal, ops_metabase_uploads, pg_authid, or pg_statistic) and writes
# nothing; see scripts/provision_warehouse_ops_login.py --query-login. OPS_ROLE
# never gets its read access.
QUERY_ROLE = "hc_warehouse_ops_query"

KEYS_TABLE = "private.ops_api_keys"
AUDIT_TABLE = "ops.ops_api_audit"
SETTINGS_TABLE = "ops.ops_api_settings"
# The timeline's mappings (POST /api/ops/timeline/apply writes them and
# recompiles marts_timeline, which this login also owns).
TIMELINE_TABLES = (TIMELINE_MAPPINGS_TABLE, TIMELINE_HISTORY_TABLE)
OWN_TABLES = (KEYS_TABLE, AUDIT_TABLE, SETTINGS_TABLE, *TIMELINE_TABLES)

# The schemas the login needs USAGE on. All exist in production; the grant
# SQL skips a missing one.
SCHEMAS = ("ops", "marts_ops", "private")

# Read only.
READ_TABLES = (
    "ops.orchard_catalog_databases",
    "ops.orchard_catalog_columns",
    "ops.orchard_catalog_events",
    "ops.orchard_catalog_history",
    "ops.orchard_catalog_sync_runs",
    "ops.orchard_sync_approvals",
    "ops.orchard_sync_table_status",
    "ops.orchard_sync_state",
    "ops.orchard_table_sync_state",
    "ops.orchard_discovery_state",
    "ops.airtable_catalog_bases",
    "ops.airtable_catalog_tables",
    "ops.airtable_catalog_fields",
    "ops.airtable_catalog_events",
    "ops.airtable_catalog_history",
    "ops.airtable_catalog_sync_runs",
    "ops.airtable_sync_approvals",
    "ops.airtable_sync_table_status",
    "ops.airtable_sync_state",
    "ops.permission_sync_runs",
    # marts_ops views are security_invoker, so the reader needs the table too.
    "ops.asset_sync_status",
    "marts_ops.mirror_freshness",
    "marts_ops.asset_freshness",
    # warehouse_integrity_monitor_job's alerts (GET /api/ops/integrity).
    "ops.warehouse_integrity_alerts",
)

# INSERT, UPDATE and DELETE (and SELECT, above): what sync-catalog and the two
# apply-approval operations write. DELETE covers catalog rows of removed
# databases and stale status rows.
WRITE_TABLES = (
    "ops.orchard_catalog_databases",
    "ops.orchard_catalog_columns",
    "ops.orchard_catalog_events",
    "ops.orchard_catalog_history",
    "ops.orchard_catalog_sync_runs",
    "ops.orchard_sync_table_status",
    "ops.airtable_sync_table_status",
)

# INSERT and UPDATE only: approval versions are added and marked not current,
# never deleted.
APPEND_TABLES = (
    "ops.orchard_sync_approvals",
    "ops.airtable_sync_approvals",
)

# Column-level UPDATE: the hot-tier endpoints change only these.
COLUMN_UPDATES = {
    "ops.airtable_sync_state": ("tier", "updated_at"),
}

SEQUENCES = (
    "ops.orchard_catalog_events_event_id_seq",
    "ops.orchard_catalog_history_history_id_seq",
)

OWN_TABLE_DDL = (
    f"""
    CREATE TABLE IF NOT EXISTS {KEYS_TABLE} (
        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        name TEXT NOT NULL CHECK (length(name) BETWEEN 1 AND 100),
        prefix TEXT NOT NULL,
        token_hash TEXT NOT NULL UNIQUE,
        scopes TEXT[] NOT NULL,
        created_by TEXT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        expires_at TIMESTAMPTZ,
        last_used_at TIMESTAMPTZ,
        revoked_at TIMESTAMPTZ,
        revoked_by TEXT,
        revoke_reason TEXT
    )
    """,
    # Row-level security with no policy: only the owning login (this service)
    # reads the key hashes, never pg_read_all_data holders.
    f"ALTER TABLE {KEYS_TABLE} ENABLE ROW LEVEL SECURITY",
    f"""
    CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
        id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        request_id UUID NOT NULL UNIQUE,
        recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        finished_at TIMESTAMPTZ,
        key_id BIGINT,
        key_prefix TEXT,
        key_name TEXT,
        method TEXT NOT NULL,
        endpoint TEXT NOT NULL,
        target TEXT,
        ops_run_ref TEXT,
        reason TEXT,
        outcome TEXT NOT NULL CHECK (outcome IN ('started', 'ok', 'error', 'denied')),
        http_status INTEGER,
        detail JSONB NOT NULL DEFAULT '{{}}'::jsonb,
        duration_ms INTEGER,
        client_ip TEXT
    )
    """,
    f"CREATE INDEX IF NOT EXISTS ops_api_audit_recorded_at_idx ON {AUDIT_TABLE} (recorded_at)",
    f"CREATE INDEX IF NOT EXISTS ops_api_audit_key_idx ON {AUDIT_TABLE} (key_id, recorded_at)",
    f"""
    CREATE TABLE IF NOT EXISTS {SETTINGS_TABLE} (
        singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
        kill_switch_engaged BOOLEAN NOT NULL DEFAULT FALSE,
        changed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        changed_by TEXT NOT NULL DEFAULT 'provisioning',
        reason TEXT NOT NULL DEFAULT ''
    )
    """,
    f"INSERT INTO {SETTINGS_TABLE} (singleton) VALUES (TRUE) ON CONFLICT DO NOTHING",
)


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _if_exists(relation: str, statement: str) -> str:
    """Run statement only when relation exists, so grants never depend on table order."""
    return (
        f"DO $$ BEGIN IF to_regclass({_literal(relation)}) IS NOT NULL THEN "
        f"EXECUTE {_literal(statement)}; END IF; END $$;"
    )


def render_grant_statements(role: str = OPS_ROLE) -> list[str]:
    """Every grant the login holds on objects it does not own. Idempotent."""
    r = _ident(role)
    lines = []
    for schema in SCHEMAS:
        lines.append(
            f"DO $$ BEGIN IF EXISTS (SELECT FROM pg_namespace WHERE nspname = {_literal(schema)}) "
            f"THEN EXECUTE {_literal(f'GRANT USAGE ON SCHEMA {_ident(schema)} TO {r}')}; END IF; END $$;"
        )
    for table in READ_TABLES:
        lines.append(_if_exists(table, f"GRANT SELECT ON {table} TO {r}"))
    for table in WRITE_TABLES:
        lines.append(_if_exists(table, f"GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO {r}"))
    for table in APPEND_TABLES:
        # REVOKE first so a login provisioned before this split loses DELETE.
        lines.append(_if_exists(table, f"REVOKE DELETE ON {table} FROM {r}"))
        lines.append(_if_exists(table, f"GRANT SELECT, INSERT, UPDATE ON {table} TO {r}"))
    for table, columns in COLUMN_UPDATES.items():
        cols = ", ".join(columns)
        lines.append(_if_exists(table, f"GRANT UPDATE ({cols}) ON {table} TO {r}"))
    for seq in SEQUENCES:
        lines.append(_if_exists(seq, f"GRANT USAGE, SELECT ON SEQUENCE {seq} TO {r}"))
    return lines


def render_timeline_statements(role: str = OPS_ROLE) -> list[str]:
    """Install marts_timeline and its mapping tables (as the admin), owned by the login.

    Idempotent; an installed events_for is kept. Grants read access to the
    reader logins that exist (orpheus_engine.timeline.install.READER_ROLES).
    """
    return timeline_install.render_statements(role)


def render_own_table_statements(role: str = OPS_ROLE) -> list[str]:
    """Create the service's own tables (as the admin) and hand them to the login."""
    lines = [stmt.strip() + ";" for stmt in OWN_TABLE_DDL]
    lines += render_timeline_statements(role)
    for table in OWN_TABLES:
        lines.append(f"ALTER TABLE {table} OWNER TO {_ident(role)};")
    return lines
