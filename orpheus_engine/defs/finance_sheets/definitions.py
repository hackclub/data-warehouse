"""Dagster asset: the finance team's 2026 Google Sheets -> ``base_finance_2026``.

Replaces the Fivetran Google Sheets connector that wrote ``finance_2026`` until
2026-12. It runs on its own 15-minute job (``finance_sheets_15min_schedule`` in
``orpheus_engine.schedules``), so a sheet that cannot be read (a header renamed,
text in a number column) fails only this asset; the dbt models in
``finance_2026_analytics`` keep rebuilding from the last good load. Its freshness
row in ``marts_ops.mirror_freshness`` is this asset's last successful
materialization.

The configuration is read when the asset runs, not as Dagster resources, so a
missing variable fails this asset alone and never a whole job's launch.
"""

import os
from datetime import datetime, timezone

import dagster as dg
import psycopg2

from orpheus_engine.defs.finance_sheets.sheets import (
    FINANCE_2026_TABLES,
    SERVICE_ACCOUNT_ENV,
    SheetsClient,
    parse_service_account,
    read_tables,
    workbook_ids_from_env,
)
from orpheus_engine.defs.finance_sheets.warehouse import TARGET_SCHEMA, write_tables

ASSET_NAME = "finance_2026_sheets_sync"
GROUP_NAME = "finance_2026_sheets"
_CONNECT_OPTIONS = "-c lock_timeout=10000 -c statement_timeout=120000"


@dg.asset(
    name=ASSET_NAME,
    group_name=GROUP_NAME,
    kinds={"google_sheets", "postgres"},
    description=(
        "Copies the finance team's 2026 Google Sheets (major gifts, monthly finances, HCB expense "
        f"reporting) into {TARGET_SCHEMA}: one table per named range, Fivetran's column names, "
        "_row (position under the header) and _synced_at (when this sync read the sheet)."
    ),
)
def finance_2026_sheets_sync(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    client = SheetsClient(parse_service_account(os.environ.get(SERVICE_ACCOUNT_ENV)))
    frames = read_tables(client, workbook_ids_from_env(os.environ))
    synced_at = datetime.now(timezone.utc)

    url = os.environ.get("WAREHOUSE_COOLIFY_URL")
    if not url:
        raise RuntimeError("WAREHOUSE_COOLIFY_URL is not set")
    conn = psycopg2.connect(url, options=_CONNECT_OPTIONS, application_name=ASSET_NAME)
    try:
        result = write_tables(conn, FINANCE_2026_TABLES, frames, synced_at)
    finally:
        conn.close()

    for grant in result["granted"]:
        context.log.info(f"granted {grant}")
    context.log.info(
        "wrote " + ", ".join(f"{TARGET_SCHEMA}.{t}: {n} rows" for t, n in result["rows"].items())
    )
    metadata: dict[str, dg.MetadataValue] = {
        "synced_at": dg.MetadataValue.timestamp(synced_at),
        "grants_added": dg.MetadataValue.int(len(result["granted"])),
    }
    for table, rows in result["rows"].items():
        metadata[f"rows_{table}"] = dg.MetadataValue.int(rows)
        metadata[f"columns_{table}"] = dg.MetadataValue.int(len(frames[table].columns))
    return dg.MaterializeResult(metadata=metadata)


defs = dg.Definitions(assets=[finance_2026_sheets_sync])
