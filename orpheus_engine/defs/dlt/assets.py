import dlt
from dlt.destinations import postgres # Import the specific destination class
from dlt.common.normalizers.naming.snake_case import NamingConvention as SnakeCaseNaming

import hashlib
import os
import re
import shutil
import tempfile
import time
from typing import Iterable, Dict, Any, Optional
import orpheus_engine.defs.loops.definitions as loops_defs
import polars as pl

from dagster import AssetExecutionContext, asset, Output, MetadataValue
# Removed DagsterDltResource, dlt_assets imports as they are no longer used

from .lock_safe_postgres import LockSafePostgres
from ..secret_columns.inventory import excluded_columns

# --- Helper Function for Destination ---
def warehouse_coolify_destination() -> postgres:
    """
    The warehouse as a dlt destination for full-refresh ("replace") loads.

    LockSafePostgres loads into a staging schema, then swaps the rows in with
    DELETE + INSERT in one transaction under a lock timeout, instead of dlt's
    default TRUNCATE. The TRUNCATE queued behind long dbt reads and froze
    Metabase (2026-11-26, 2026-12-01). See lock_safe_postgres.py.
    """
    creds = os.getenv("WAREHOUSE_COOLIFY_URL")
    if not creds:
        raise ValueError("Environment variable WAREHOUSE_COOLIFY_URL is not set or empty.")
    return LockSafePostgres(credentials=creds)


# --- The dataset a load writes to is the one the code names ---
#
# dlt keeps ``dataset_name`` in its pipeline state and stores that state in the
# destination's ``_dlt_pipeline_state`` table. Every load here starts from an
# empty working directory, so dlt restores the state from the warehouse, and
# restoring it overwrites the pipeline's dataset_name with the stored one.
#
# The Phase 2 schema rename (2026-12-09, ``airtable_<base>`` -> ``base_airtable_<base>``,
# ``loops`` -> ``base_loops``) moved each ``_dlt_pipeline_state`` table with
# its schema. The rows inside still named the old dataset, so after the rename
# every dlt load ran against the old schema name: dlt created the old schema
# again and loaded into it, and ``base_*`` stopped changing. A replace load also
# clears every nested table of the table it loads. Where a nested table had no
# rows in the load, dlt had not made it in the new copy of the old schema, so
# ``DELETE FROM "airtable_<base>"."<table>__<field>"`` failed. Those assets failed
# on every run.
#
# open_warehouse_pipeline restores the state first, then sets the dataset name
# back to the one the code asked for. The next load stores that name in the state,
# so later runs restore the right name.


class DltDatasetMismatch(RuntimeError):
    """A dlt load went to a different dataset (schema) than the code asked for."""


def pin_dataset_name(pipeline: "dlt.Pipeline", dataset_name: str, log: Any = None) -> Optional[str]:
    """Restore dlt state from the warehouse, then point the pipeline at dataset_name.

    Returns the stale dataset name found in the restored state, or None when it already matched.
    """
    pipeline.sync_destination()
    restored = pipeline.dataset_name
    if restored == dataset_name:
        return None
    if log is not None:
        log.warning(
            f"dlt state for pipeline '{pipeline.pipeline_name}' names dataset '{restored}'; "
            f"loading into '{dataset_name}' instead (the schema was renamed). "
            "This load stores the new name in the state."
        )
    pipeline.dataset_name = dataset_name
    return restored


def open_warehouse_pipeline(
    pipeline_name: str,
    dataset_name: str,
    pipelines_dir: str,
    log: Any = None,
) -> tuple["dlt.Pipeline", Optional[str]]:
    """A dlt pipeline into the warehouse whose dataset is dataset_name, whatever the stored state says.

    Returns the pipeline and the stale dataset name it replaced (None if there was none).
    """
    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name,
        destination=warehouse_coolify_destination(),
        dataset_name=dataset_name,
        progress="log",
        pipelines_dir=pipelines_dir,
    )
    return pipeline, pin_dataset_name(pipeline, dataset_name, log)


def check_loaded_dataset(load_info: Any, dataset_name: str) -> None:
    """Fail the asset if dlt loaded into another schema than dataset_name.

    Without this, a load into the wrong schema reports success and the freshness
    views call the asset fresh while its real tables stop changing.

    dlt (1.9) takes ``LoadInfo.dataset_name`` from the packages it loaded. When a
    run has nothing to load (no rows, no table dlt must replace, no state change),
    it loads no package: ``loads_ids`` and ``load_packages`` are empty and
    ``dataset_name`` is None. An Airtable table that has never had a record gives
    this on every run after the first. That is not a wrong schema, so for such a
    load check the dataset the pipeline was pointed at instead.
    """
    if not load_info.loads_ids and not load_info.load_packages:
        pipeline = getattr(load_info, "pipeline", None)
        target = getattr(pipeline, "dataset_name", None)
        if target != dataset_name:
            raise DltDatasetMismatch(
                f"dlt loaded nothing, and the pipeline points at dataset '{target}', "
                f"expected '{dataset_name}'."
            )
        return
    loaded = load_info.dataset_name
    if loaded != dataset_name:
        raise DltDatasetMismatch(
            f"dlt loaded into dataset '{loaded}', expected '{dataset_name}'."
        )


# --- Run-scoped dlt working directories ---
#
# All of these loads are full-refresh ("replace") syncs, so dlt's local working
# directory carries NO state worth keeping between runs. Sharing one directory
# per pipeline across runs caused two distinct production failure storms
# (2026-07-17..30, ~800 step failures):
#
#   1. A run killed mid-load (redeploy, OOM, max-runtime kill) left a pending
#      load package behind. Every later run tried to resume that package first
#      and died on FileNotFoundError (".../load/normalized/<id>/schema_updates
#      .json"), permanently red until someone happened to redeploy the
#      container (daydream_ysws_config failed this way for 13 days straight).
#   2. Overlapping runs of the same asset (15-min job overlapping itself while
#      the warehouse was slow, or overlapping the 6-hourly all-assets job)
#      raced on the same directory and deleted each other's normalize/load
#      files mid-flight.
#
# Giving every materialization its own throwaway directory removes the shared
# state entirely: nothing to resume, nothing to race on. Pipeline state that
# matters (schema versions) lives in the destination's _dlt tables and is
# restored from there on each run.
DLT_PIPELINES_ROOT = ".dlt_pipelines"


def _fresh_pipelines_dir(pipeline_name: str, run_id: str) -> str:
    """Create a unique, run-scoped dlt pipelines directory."""
    os.makedirs(DLT_PIPELINES_ROOT, exist_ok=True)
    return tempfile.mkdtemp(
        prefix=f"{pipeline_name}_{run_id[:8]}_", dir=DLT_PIPELINES_ROOT
    )


def _sweep_stale_pipeline_dirs(max_age_hours: float = 24.0) -> None:
    """
    Best-effort cleanup of run-scoped dirs leaked by crashed runs.

    Normal runs remove their own directory in a finally block; this only
    catches dirs orphaned by a hard kill. Anything older than max_age_hours is
    guaranteed dead (jobs carry dagster/max_runtime caps well below that).
    """
    try:
        now = time.time()
        for entry in os.scandir(DLT_PIPELINES_ROOT):
            try:
                if entry.is_dir(follow_symlinks=False) and (
                    now - entry.stat().st_mtime > max_age_hours * 3600
                ):
                    shutil.rmtree(entry.path, ignore_errors=True)
            except OSError:
                continue
    except OSError:
        pass


def _exception_chain_text(exc: BaseException) -> str:
    """Flatten an exception and its __cause__/__context__ chain to one string."""
    parts = []
    seen: set[int] = set()
    current: Optional[BaseException] = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(f"{type(current).__name__}: {current}")
        current = current.__cause__ or current.__context__
    return "\n".join(parts)


def _dlt_retryable_reason(exc: BaseException) -> Optional[str]:
    """
    Classify a pipeline.run failure as retryable-with-fresh-state, or None.

    These are exactly the failure signatures observed in prod event_logs where
    a retry with a clean working directory succeeds:
      - local load-package corruption (missing files inside the pipelines dir)
      - a normalize job failing on those missing files
      - the destination schema-creation race between parallel assets
    Genuine data/connectivity errors return None and propagate.
    """
    text = _exception_chain_text(exc)
    if "pg_namespace_nspname_index" in text and "already exists" in text:
        return "schema_create_race"
    if "FileNotFoundError" in text or "No such file or directory" in text:
        return "local_state_corruption"
    if (
        "NormalizeJobFailed" in text
        or "unterminated quoted string" in text
        or "LoadClientJobRetry" in text
    ):
        return "corrupted_load_package"
    return None

POSTGRES_MAX_IDENTIFIER_LENGTH = 63
# dlt's own snake_case convention, without its length cap, so we can see how
# long a name gets after dlt rewrites it.
_DLT_SNAKE_CASE = SnakeCaseNaming()


def _mailing_list_column_too_long_for_dlt(col_name: str, sanitized: str) -> bool:
    """True when dlt would shorten this Loops mailing list column.

    dlt turns "loopsMailingList_<id>_<name>" into
    "loops_mailing_list_<id>_<name>", two characters longer. A sanitized name
    of 62 or 63 characters then goes over Postgres' 63, and dlt shortens it by
    replacing the middle with a hash. That cuts into the list ID, so
    loops_audience_mailing_lists_to_warehouse can no longer find the column.
    (2026-12: some lists were stored that way and had no membership rows.) Such
    names take the short "loopsMailingList_<id>_<hash>" form instead.
    """
    if "loopsMailingList" not in col_name or len(col_name.split("-")) < 3:
        return False
    normalized = _DLT_SNAKE_CASE.normalize_identifier(sanitized)
    return len(normalized) > POSTGRES_MAX_IDENTIFIER_LENGTH


def sanitize_postgres_column_name(col_name: str) -> str:
    """
    Sanitize column names for PostgreSQL compatibility.
    
    PostgreSQL has specific rules for identifiers:
    - Hyphens are treated as minus operators unless quoted
    - Spaces and special characters need to be handled
    - Reserved words should be avoided
    - Maximum identifier length is 63 characters
    
    This function replaces problematic characters with underscores and handles length limits.
    """
    # Replace hyphens with underscores (most common issue)
    sanitized = col_name.replace('-', '_')
    
    # Replace spaces with underscores
    sanitized = sanitized.replace(' ', '_')
    
    # Replace other problematic characters
    sanitized = sanitized.replace('(', '_').replace(')', '_')
    sanitized = sanitized.replace('[', '_').replace(']', '_')
    sanitized = sanitized.replace('{', '_').replace('}', '_')
    sanitized = sanitized.replace('@', '_at_')
    sanitized = sanitized.replace('#', '_hash_')
    sanitized = sanitized.replace('%', '_percent_')
    sanitized = sanitized.replace('&', '_and_')
    sanitized = sanitized.replace('+', '_plus_')
    sanitized = sanitized.replace('=', '_equals_')
    sanitized = sanitized.replace('!', '_exclamation_')
    sanitized = sanitized.replace('?', '_question_')
    
    # Remove multiple consecutive underscores
    while '__' in sanitized:
        sanitized = sanitized.replace('__', '_')
    
    # Remove leading/trailing underscores
    sanitized = sanitized.strip('_')
    
    # Ensure the name doesn't start with a number
    if sanitized and sanitized[0].isdigit():
        sanitized = f"_{sanitized}"
    
    # PostgreSQL has a 63-character limit on identifiers
    # If the name is too long, truncate it and add a hash suffix
    if len(sanitized) > 63 or _mailing_list_column_too_long_for_dlt(col_name, sanitized):
        # Create a hash of the original name for uniqueness
        name_hash = hashlib.md5(col_name.encode('utf-8')).hexdigest()[:8]

        # For mailing list columns, try to preserve the ID part
        if 'loopsMailingList' in col_name and '-' in col_name:
            # Extract the ID part (between the first and second dash)
            parts = col_name.split('-')
            if len(parts) >= 3:
                mailing_list_id = parts[1]  # The ID part
                # Create a shorter name: loopsMailingList_ID_hash
                sanitized = f"loopsMailingList_{mailing_list_id}_{name_hash}"
            else:
                # Fallback to normal truncation (54 chars + _ + 8 char hash = 63)
                truncated = sanitized[:54]
                truncated = truncated.rstrip('_')
                sanitized = f"{truncated}_{name_hash}"
        else:
            # Normal truncation for non-mailing list columns (54 chars + _ + 8 char hash = 63)
            truncated = sanitized[:54]
            truncated = truncated.rstrip('_')
            sanitized = f"{truncated}_{name_hash}"

    return sanitized


def sanitize_df_columns_for_postgres(df: pl.DataFrame, context: AssetExecutionContext) -> tuple[pl.DataFrame, dict[str, str]]:
    """
    Sanitize all column names in a DataFrame for PostgreSQL compatibility.
    Logs any column name changes and returns the renamed DataFrame along with the mapping of changed columns.

    Returns:
        A tuple of (sanitized_dataframe, changed_columns_dict)
    """
    column_name_mapping = {col: sanitize_postgres_column_name(col) for col in df.columns}
    changed_columns = {k: v for k, v in column_name_mapping.items() if k != v}

    if changed_columns:
        context.log.info(f"Sanitizing {len(changed_columns)} column names for PostgreSQL compatibility:")
        for original, sanitized in changed_columns.items():
            context.log.info(f"  '{original}' -> '{sanitized}'")
        return df.rename(column_name_mapping), changed_columns

    return df, changed_columns


def _prune_dropped_columns_from_stored_schema(
    pipeline: dlt.Pipeline,
    table_name: str,
    drop_columns: Iterable[str],
) -> list[str]:
    """
    Remove dropped columns from the schema dlt restores from the destination.

    Each load starts from an empty working directory, so dlt restores its
    schema from the destination's _dlt_version table. A schema stored before a
    credential column was dropped still lists that column, and the
    insert_values writer emits every column the schema knows, filling absent
    ones with NULL. Once the purge job has dropped the column from the table,
    every load then fails with 'column "<name>" of relation "<table>" does not
    exist'. Removing the column from the restored schema before the load stops
    dlt from writing it; the load then stores the pruned schema as a new
    version, so later runs restore it already pruned.

    Nested tables dlt made from a dropped list field (<table>__<field>) stay in
    the schema: they get no new rows, and replace still empties them.

    Returns the schema column names removed.
    """
    drop_columns = list(drop_columns)
    if not drop_columns:
        return []
    pipeline.sync_destination()
    if not pipeline.default_schema_name:
        return []  # first load: nothing stored yet
    schema = pipeline.default_schema
    naming = schema.naming
    table = schema.tables.get(naming.normalize_table_identifier(table_name))
    if not table:
        return []
    removed = []
    for column in drop_columns:
        name = naming.normalize_identifier(sanitize_postgres_column_name(column))
        if table["columns"].pop(name, None) is not None:
            removed.append(name)
    if removed:
        pipeline.schemas.save_schema(schema)
    return removed


# Loops contact properties that hold per-person sign-in, invite or check-in
# links. The inventory (orpheus_engine/defs/secret_columns/inventory.py) lists
# them by warehouse name; the load drops every column that normalizes to one of
# them, so a full replace can never bring them back.
LOOPS_AUDIENCE_SCHEMA = "base_loops"
LOOPS_AUDIENCE_TABLE = "audience"
# dlt stores a value of a new type in a variant column, <name>__v_<type>.
_DLT_VARIANT_SUFFIX = re.compile(r"_+v_[a-z0-9]+$")


def loops_audience_secret_columns() -> list[str]:
    """Warehouse names of the inventory columns the Loops audience load leaves out."""
    return excluded_columns(LOOPS_AUDIENCE_SCHEMA, LOOPS_AUDIENCE_TABLE)


def drop_loops_secret_columns(df: pl.DataFrame) -> tuple[pl.DataFrame, list[str]]:
    """Drop inventory columns from a Loops audience frame, matched by warehouse name.

    Loops names properties in camelCase (summerCampMagicLink); dlt stores them
    snake_cased (summer_camp_magic_link). A column is dropped when its name, after
    the same sanitizing and dlt normalization the load applies, is in the
    inventory. dlt variant columns (<name>__v_text) are dropped with their base.
    Returns the frame and the dropped source column names.
    """
    secret = set(loops_audience_secret_columns())
    if not secret:
        return df, []
    naming = SnakeCaseNaming()
    dropped = []
    for col in df.columns:
        name = naming.normalize_identifier(sanitize_postgres_column_name(col))
        if name in secret or _DLT_VARIANT_SUFFIX.sub("", name) in secret:
            dropped.append(col)
    return (df.drop(dropped) if dropped else df), dropped


# --- DLT Asset: Loads Data into Warehouse using DLT ---
@asset(
    compute_kind="dlt", # Tagging the compute type for UI clarity
    group_name="dlt"    # Organizing asset in the UI
)
def loops_audience(
    context: AssetExecutionContext,
    loops_processed_audience: pl.DataFrame # <-- Changed dependency
):
    """
    Loads Loops contacts data from the upstream asset 'loops_processed_audience'
    into the data warehouse (Postgres) using dlt.
    """
    pipeline_name = "loops_to_warehouse"
    # Keep these literals (same values as LOOPS_AUDIENCE_SCHEMA/TABLE):
    # test_warehouse_catalog reads dataset_name="..." from this source.
    dataset_name = "base_loops"  # the Postgres schema
    table_name = "audience"  # the table within the schema

    context.log.info(f"Starting DLT pipeline '{pipeline_name}' to load data.")
    context.log.info(f"Destination: Postgres, Dataset (Schema): '{dataset_name}', Table: '{table_name}'")

    # Store original columns for error handling
    original_columns = loops_processed_audience.columns

    # Apply column name sanitization for PostgreSQL compatibility
    sanitized_df, changed_columns = sanitize_df_columns_for_postgres(loops_processed_audience, context)

    # Leave out the credential-like link columns before anything is logged or loaded.
    sanitized_df, secret_dropped = drop_loops_secret_columns(sanitized_df)
    if secret_dropped:
        context.log.info(f"Dropped {len(secret_dropped)} inventory secret column(s): {secret_dropped}")

    # Check for potential data type issues
    context.log.info(f"DataFrame schema:")
    for col, dtype in sanitized_df.schema.items():
        context.log.info(f"  {col}: {dtype}")
    
    context.log.info(f"Total columns to load: {len(sanitized_df.columns)}")

    # Log a sample of the data being loaded for debugging
    sample_data = sanitized_df.head(1).to_dicts()
    if sample_data:
        context.log.info(f"Sample data row (first record):")
        for key, value in sample_data[0].items():
            if 'loopsMailingList' in key:
                context.log.info(f"  {key}: {value} (type: {type(value).__name__})")

    # Run-scoped working directory + one fresh-state retry (see the
    # DLT_PIPELINES_ROOT comment above).
    _sweep_stale_pipeline_dirs()
    pipelines_dir = _fresh_pipelines_dir(pipeline_name, context.run_id)

    def _run_load(active_dir: str):
        pipeline, _ = open_warehouse_pipeline(pipeline_name, dataset_name, active_dir, log=context.log)
        # Once the purge job has dropped a column, a stored schema that still
        # lists it would make dlt insert NULLs into a column that is gone.
        pruned = _prune_dropped_columns_from_stored_schema(
            pipeline, table_name, loops_audience_secret_columns()
        )
        if pruned:
            context.log.info(
                f"Removed dropped column(s) {pruned} from the stored dlt schema for '{table_name}'."
            )
        # Convert Polars DataFrame to dict iterator - DLT will handle nested structures
        info = pipeline.run(
            data=sanitized_df.iter_rows(named=True),
            table_name=table_name,
            write_disposition="replace", # Options: "append", "replace", "merge"
            primary_key="email", # Specify primary key for potential merging or indexing
            loader_file_format="insert_values"  # Supports nested structures and datetime
        )
        check_loaded_dataset(info, dataset_name)
        return info

    try:
        try:
            load_info = _run_load(pipelines_dir)
        except Exception as e:
            reason = _dlt_retryable_reason(e)
            if reason is None:
                raise
            context.log.warning(
                f"DLT pipeline '{pipeline_name}' failed with recoverable condition "
                f"'{reason}' ({e}). Retrying once with fresh state..."
            )
            shutil.rmtree(pipelines_dir, ignore_errors=True)
            pipelines_dir = _fresh_pipelines_dir(pipeline_name, context.run_id)
            load_info = _run_load(pipelines_dir)
            context.log.info(f"DLT pipeline retry succeeded after '{reason}'.")

        context.log.info(f"DLT pipeline run finished successfully.")
        # Pretty-print the load info for detailed logs
        context.log.info(f"Load Info: {load_info}") # Use the __str__ representation for concise logging

        # Return Dagster metadata about the DLT load operation
        return Output(
            value=None, # This asset doesn't produce data for other Dagster assets
            metadata={
                "dlt_pipeline_name": MetadataValue.text(pipeline_name),
                "dlt_dataset_name": MetadataValue.text(dataset_name),
                "dlt_table_name": MetadataValue.text(table_name),
                "write_disposition": MetadataValue.text("replace"),
                "first_run": MetadataValue.bool(load_info.first_run),
                "columns_sanitized": MetadataValue.int(len(changed_columns)),
                "total_columns": MetadataValue.int(len(sanitized_df.columns)),
                "sanitized_column_names": MetadataValue.json(list(changed_columns.keys())) if changed_columns else MetadataValue.text("None")
            }
        )

    except Exception as e:
        context.log.error(f"DLT pipeline '{pipeline_name}' failed: {e}")
        
        # Additional debugging for column-related errors
        if "column" in str(e).lower() or "identifier" in str(e).lower():
            context.log.error("This appears to be a column-related error. Checking problematic columns:")
            for col in original_columns:
                sanitized_col = sanitize_postgres_column_name(col)
                if len(sanitized_col) > 60:  # Close to the 63-character limit
                    context.log.error(f"  Long column name: '{col}' -> '{sanitized_col}' ({len(sanitized_col)} chars)")
                if '-' in col or ' ' in col:
                    context.log.error(f"  Special chars in: '{col}' -> '{sanitized_col}'")
        
        # Re-raise the exception to mark the Dagster asset run as failed
        raise
    finally:
        shutil.rmtree(pipelines_dir, ignore_errors=True)

