"""
A dlt Postgres destination whose full-refresh ("replace") loads never take an
ACCESS EXCLUSIVE lock on the live tables.

Why
---
dlt's default replace strategy, ``truncate-and-insert``, runs
``TRUNCATE TABLE <live table>`` before it loads the new rows. TRUNCATE needs an
ACCESS EXCLUSIVE lock. Postgres grants table locks in arrival order, so a
TRUNCATE that waits behind one long reader also makes every later reader of that
table wait behind it, even plain SELECTs.

That is the warehouse wedge seen on 2026-11-26 (twice) and 2026-12-01: a dbt
model that reads the Unified YSWS tables (``unified_hack_clubbers``, 1-2 h) held
ACCESS SHARE on them, the 15-minute ``unified_ysws`` sync's TRUNCATE queued
behind it with no lock timeout, and every Metabase query on those tables queued
behind the TRUNCATE. The 60-minute run limit then failed the run in Dagster, but
the step process was stuck inside the blocked database call and its TRUNCATE
kept waiting. The automatic run retry started a second copy that queued a second
TRUNCATE.

How this destination avoids it
------------------------------
1. ``insert-from-staging``: dlt loads the new rows into staging tables first
   (see "Staging tables live in ``ops``" below). Only when every row is there
   does one SQL job replace the live rows.
   That job runs as one multi-statement query, so it is one implicit transaction:
   readers see the old rows until it commits and never an empty or half-loaded
   table. (With ``truncate-and-insert`` the TRUNCATE committed on its own, so a
   killed load left a table empty or half full, e.g. ``base_loops.audience`` on
   2026-11-11.)
2. The replace uses ``DELETE FROM`` instead of ``TRUNCATE``. DELETE takes ROW
   EXCLUSIVE, which does not conflict with the ACCESS SHARE locks of readers, so
   a long dbt model or Metabase query neither blocks the sync nor gets queued
   behind it. The staging tables, which nothing else reads, are still cleared
   with TRUNCATE.
3. Every connection sets ``lock_timeout``. The statements that still need a
   strong lock (``ALTER TABLE ... ADD COLUMN`` when an Airtable field is added,
   ``CREATE TABLE`` on the first load) give up after a few seconds instead of
   waiting for hours with every reader queued behind them. The asset fails and
   the next scheduled run tries again.
4. Every connection sets ``client_connection_check_interval``, so if the step
   process dies (run termination, OOM, redeploy) the server ends its backend
   within seconds instead of keeping its locks or lock request alive.

Staging tables live in ``ops``
------------------------------
dlt's default puts each dataset's staging copy in its own ``<dataset>_staging``
schema. That gave the warehouse 20 extra schemas (one per Airtable base, plus
``loops_staging``) that looked like data. Every staging table now lives in the
one hidden ``ops`` schema instead, as ``ops.dlt_stg__<dataset>__<table>``
(see ``staging_table_identifier``):

- The dataset is part of the name, so Airtable bases that share table names
  (``projects``, ``users``, ``rsvps``) never share a staging table, even when
  their syncs run at the same time.
- A name longer than 62 characters keeps its first 50 and ends in ``_`` plus 12
  hex characters of a SHA-256 of (dataset, table), so it fits Postgres's
  63-byte identifier limit. Short names are always 62 characters or fewer and
  hashed ones always exactly 63, so the two kinds can never collide.
- After a load completes, its staging tables are emptied with TRUNCATE (one
  table at a time, failures only logged), so ``ops`` does not keep a second copy
  of every synced table. The tables stay, so the next load does not have to
  create them again.

Staging tables take the live tables' column types
-------------------------------------------------
dlt never changes the type of a column that already exists, so a live table
keeps the types it was created with while dlt's stored schema can move on.
Airtable type detection works from a 100-row sample, so a column can be a
timestamp in one load and text in the next. Many live tables therefore differ
from dlt's schema: on 2026-12-02, 90 columns in 12 datasets did, for example
``base_airtable_flavortown.projects.deleted_at`` (live timestamptz, schema text) and
``base_loops.audience.unsubscribed`` (live boolean, schema bigint).

``truncate-and-insert`` never noticed: it inserted quoted literals straight into
the live table, and Postgres converts a literal to the column's type. The
staging tables are new, though, so dlt creates them with its schema's types,
and ``INSERT INTO live SELECT ... FROM staging`` converts typed values only
where Postgres has an assignment cast. text to timestamptz and bigint to boolean
have none, and the loads failed from 2026-12-01 on. Where a cast exists, it
quietly changed values: a timestamp copied into a live text column is written
as ``2026-01-02 03:04:05+00`` instead of dlt's ``2026-01-02T03:04:05+00:00``.

So after dlt creates or migrates the staging tables, this destination changes
each staging column whose type differs from its live column to the live type.
Staging is private to the load, so that ALTER blocks no reader. dlt's literals
then convert into staging exactly as they used to convert into the live
table, and the copy moves values between identical types.

The copy also lists only columns that both tables have. A column that
``warehouse_secret_column_purge_job`` dropped from the live table (such as
``base_airtable_milkyway.users__otp.value``) stays in dlt's schema and in staging,
and naming it in the INSERT would fail the load. If a type still differs at copy
time, the copy casts it explicitly through text, so a bad value fails the whole
swap (the live rows stay as they were) instead of loading something else.
"""

from __future__ import annotations

import hashlib
import re
import typing as t

import psycopg2

from dlt.common import logger
from dlt.common.schema.utils import get_columns_names_with_prop
from dlt.destinations import postgres
from dlt.destinations.impl.postgres.postgres import HINT_TO_POSTGRES_ATTR, PostgresClient
from dlt.destinations.impl.postgres.sql_client import Psycopg2SqlClient
from dlt.destinations.insert_job_client import InsertValuesJobClient
from dlt.destinations.sql_client import raise_open_connection_error
from dlt.destinations.sql_jobs import SqlStagingCopyFollowupJob

# Longest a sync statement may wait for a table lock. Readers queue behind a
# waiting ACCESS EXCLUSIVE request for at most this long.
SYNC_LOCK_TIMEOUT_MS = 10_000

# How often the server checks that the sync's client is still connected while a
# statement runs or waits, so a killed step process cannot leave a backend behind.
CLIENT_CONNECTION_CHECK_INTERVAL_MS = 10_000

# The only replace strategy this destination allows. "truncate-and-insert"
# TRUNCATEs the live table and "staging-optimized" DROPs it (which also needs
# ACCESS EXCLUSIVE and would drop dbt views that depend on it).
LOCK_SAFE_REPLACE_STRATEGY = "insert-from-staging"

# Hidden schema that holds every dataset's staging tables.
OPS_SCHEMA = "ops"
STAGING_TABLE_PREFIX = "dlt_stg__"
# Postgres truncates identifiers longer than NAMEDATALEN - 1 bytes.
MAX_IDENTIFIER_LENGTH = 63
# Names up to this length are used as they are; longer ones are hashed to
# exactly MAX_IDENTIFIER_LENGTH, so a plain name can never equal a hashed one.
_MAX_PLAIN_STAGING_NAME_LENGTH = MAX_IDENTIFIER_LENGTH - 1
_STAGING_HASH_LENGTH = 12
_STAGING_KEPT_PREFIX_LENGTH = MAX_IDENTIFIER_LENGTH - 1 - _STAGING_HASH_LENGTH  # 50
# "dlt_stg__<dataset>__" must fit in the kept prefix, so a dataset's staging
# tables can always be found by that prefix (drop_dataset relies on it).
MAX_LIVE_DATASET_NAME_LENGTH = _STAGING_KEPT_PREFIX_LENGTH - len(STAGING_TABLE_PREFIX) - 2  # 39
# Lower-case words joined by single underscores: no "__" (the separator before
# the table name) and no leading or trailing "_", so the first "__" after the
# prefix always ends the dataset name and a plain name decodes one way only.
_LIVE_DATASET_NAME_RE = re.compile(r"^[a-z0-9]+(?:_[a-z0-9]+)*$")


def validate_live_dataset_name(dataset_name: str) -> str:
    """Refuse a dataset name whose staging table names could be ambiguous."""
    if not _LIVE_DATASET_NAME_RE.match(dataset_name or ""):
        raise ValueError(
            f"dlt dataset name {dataset_name!r} must be lower-case words joined by single "
            "underscores, so its ops staging table names cannot collide with another dataset's."
        )
    if len(dataset_name) > MAX_LIVE_DATASET_NAME_LENGTH:
        raise ValueError(
            f"dlt dataset name {dataset_name!r} is longer than {MAX_LIVE_DATASET_NAME_LENGTH} "
            "characters; its ops staging tables would lose the dataset prefix."
        )
    return dataset_name


def staging_table_prefix(dataset_name: str) -> str:
    """Prefix shared by every ops staging table of one dataset."""
    return f"{STAGING_TABLE_PREFIX}{validate_live_dataset_name(dataset_name)}__"


def staging_table_identifier(dataset_name: str, table_name: str) -> str:
    """Name of ``dataset_name.table_name``'s staging table in ``ops`` (at most 63 characters).

    Deterministic, and different for every (dataset, table) pair: plain names
    decode to exactly one pair, and hashed names (always 63 characters long) end
    in 48 bits of SHA-256 of the pair.
    """
    if not table_name:
        raise ValueError("table_name is required")
    name = f"{staging_table_prefix(dataset_name)}{table_name}"
    if len(name) <= _MAX_PLAIN_STAGING_NAME_LENGTH:
        return name
    digest = hashlib.sha256(f"{dataset_name}\x00{table_name}".encode("utf-8")).hexdigest()
    return f"{name[:_STAGING_KEPT_PREFIX_LENGTH]}_{digest[:_STAGING_HASH_LENGTH]}"


def sync_session_timeout_options() -> str:
    """libpq ``options`` setting the lock timeout and liveness check for any sync connection."""
    return (
        f"-c lock_timeout={int(SYNC_LOCK_TIMEOUT_MS)} "
        f"-c client_connection_check_interval={int(CLIENT_CONNECTION_CHECK_INTERVAL_MS)}"
    )


def connection_options(search_path: str) -> str:
    """libpq ``options`` for a dlt sync connection (search path plus the timeouts)."""
    return f"-c search_path={search_path} {sync_session_timeout_options()}"


# Column name -> type (as format_type prints it) of one table; no rows if the
# table does not exist.
_COLUMN_TYPES_SQL = """
SELECT a.attname, format_type(a.atttypid, a.atttypmod)
FROM pg_catalog.pg_attribute a
WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
"""


class LockSafePsycopg2SqlClient(Psycopg2SqlClient):
    """Psycopg2 client that sets lock and liveness timeouts and never TRUNCATEs live tables."""

    def __init__(self, dataset_name, staging_dataset_name, credentials, capabilities) -> None:  # type: ignore[no-untyped-def]
        super().__init__(dataset_name, staging_dataset_name, credentials, capabilities)
        # dataset_name changes while with_staging_dataset() is active.
        self.live_dataset_name = validate_live_dataset_name(dataset_name)

    def make_qualified_table_name_path(self, table_name: t.Optional[str], escape: bool = True) -> list[str]:
        # Every dlt name (CREATE/ALTER, information_schema lookups, TRUNCATE,
        # the copy job, the staging _dlt_version table) goes through here, so
        # while staging is active the dataset becomes "ops" and each table
        # becomes dlt_stg__<dataset>__<table>.
        if not self.is_staging_dataset_active:
            return super().make_qualified_table_name_path(table_name, escape=escape)
        caps = self.capabilities
        path: list[str] = []
        if catalog_name := self.catalog_name(escape=escape):
            path.append(catalog_name)
        schema_name = caps.casefold_identifier(OPS_SCHEMA)
        path.append(caps.escape_identifier(schema_name) if escape else schema_name)
        if table_name:
            physical = staging_table_identifier(
                self.live_dataset_name, caps.casefold_identifier(table_name)
            )
            path.append(caps.escape_identifier(physical) if escape else physical)
        return path

    def create_dataset(self) -> None:
        if not self.is_staging_dataset_active:
            return super().create_dataset()
        # ops is shared by every dataset (and made by the landing script), so
        # two syncs may both try to create it.
        try:
            self.execute_sql(f"CREATE SCHEMA IF NOT EXISTS {self.fully_qualified_dataset_name()}")
        except Exception:
            if not self.has_dataset():
                raise

    def drop_dataset(self) -> None:
        if not self.is_staging_dataset_active:
            return super().drop_dataset()
        # Never drop ops itself: drop only this dataset's staging tables.
        rows = self.execute_sql(
            "SELECT c.relname FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND starts_with(c.relname, %s) "
            "ORDER BY c.relname",
            OPS_SCHEMA,
            staging_table_prefix(self.live_dataset_name),
        ) or []
        if rows:
            schema = self.capabilities.escape_identifier(OPS_SCHEMA)
            names = ", ".join(f"{schema}.{self.capabilities.escape_identifier(r[0])}" for r in rows)
            self.execute_sql(f"DROP TABLE IF EXISTS {names};")

    def live_table_name(self, table_name: str) -> str:
        with self.with_alternative_dataset_name(self.live_dataset_name):
            return self.make_qualified_table_name(table_name)

    def staging_table_name(self, table_name: str) -> str:
        with self.with_staging_dataset():
            return self.make_qualified_table_name(table_name)

    def column_types(self, qualified_table_name: str) -> dict[str, str]:
        """Column types of a table, or {} if it does not exist."""
        rows = self.execute_sql(_COLUMN_TYPES_SQL, qualified_table_name) or []
        return {name: type_ for name, type_ in rows}

    @raise_open_connection_error
    def open_connection(self) -> "psycopg2.connection":
        # Same as Psycopg2SqlClient.open_connection, plus the session settings.
        # dlt passes its own ``options`` keyword, which overrides any ``options``
        # in the connection URL, so the settings have to go in here.
        self._conn = psycopg2.connect(
            dsn=self.credentials.to_native_representation(),
            options=connection_options(f"{self.fully_qualified_dataset_name()},public"),
        )
        self._reset_connection()
        return self._conn

    def truncate_tables(self, *tables: str) -> None:
        # Called before a load to clear tables. Staging tables are private to the
        # load, so TRUNCATE is fine there; anything else is a live table.
        # The statements are built here, not by super(): dlt's truncate_tables
        # goes through _truncate_table_sql, which this class turns into DELETE.
        # DELETE on staging would leave a full table of dead rows every load.
        verb = "TRUNCATE TABLE" if self.is_staging_dataset_active else "DELETE FROM"
        statements = [f"{verb} {self.make_qualified_table_name(table)};" for table in tables]
        self.execute_many(statements)

    def _truncate_table_sql(self, qualified_table_name: str) -> str:
        # Used by the staging-to-live copy job: DELETE + INSERT ... SELECT in one
        # transaction, under ROW EXCLUSIVE instead of ACCESS EXCLUSIVE.
        return f"DELETE FROM {qualified_table_name};"


class LockSafeStagingCopyJob(SqlStagingCopyFollowupJob):
    """Staging-to-live copy that copies only shared columns and casts to the live types."""

    @classmethod
    def _generate_insert_sql(cls, table_chain, sql_client, params=None):  # type: ignore[no-untyped-def]
        # dlt builds this job on a client it has not connected.
        opened = sql_client.native_connection is None
        if opened:
            sql_client.open_connection()
        try:
            return [
                statement
                for table in table_chain
                for statement in cls._copy_table_sql(table, sql_client, params)
            ]
        finally:
            if opened:
                sql_client.close_connection()

    @classmethod
    def _copy_table_sql(cls, table, sql_client, params) -> list[str]:  # type: ignore[no-untyped-def]
        live_name = sql_client.live_table_name(table["name"])
        staging_name = sql_client.staging_table_name(table["name"])
        live_types = sql_client.column_types(live_name)
        staging_types = sql_client.column_types(staging_name)

        columns, expressions, left_out = [], [], []
        for column in get_columns_names_with_prop(table, "name"):
            live_type, staging_type = live_types.get(column), staging_types.get(column)
            # An empty dict means the table does not exist yet: copy as dlt would.
            if (live_types and live_type is None) or (staging_types and staging_type is None):
                left_out.append(column)
                continue
            escaped = sql_client.escape_column_name(column)
            columns.append(escaped)
            if live_type and staging_type and live_type != staging_type:
                expressions.append(f"CAST(CAST({escaped} AS text) AS {live_type})")
            else:
                expressions.append(escaped)
        if left_out:
            logger.warning(
                f"Not copying {left_out} into {live_name}: the column is missing from the "
                "live or staging table (dropped on purpose, e.g. a credential column)."
            )
        if not columns:
            raise ValueError(f"No column of {live_name} is in both the live and staging tables.")

        sql = []
        if params["replace"]:
            sql.append(sql_client._truncate_table_sql(live_name))
        sql.append(
            f"INSERT INTO {live_name}({', '.join(columns)}) "
            f"SELECT {', '.join(expressions)} FROM {staging_name};"
        )
        return sql


class LockSafePostgresClient(PostgresClient):
    """PostgresClient that uses LockSafePsycopg2SqlClient and only allows insert-from-staging."""

    def __init__(self, schema, config, capabilities) -> None:  # type: ignore[no-untyped-def]
        if config.replace_strategy != LOCK_SAFE_REPLACE_STRATEGY:
            raise ValueError(
                f"LockSafePostgres needs replace_strategy={LOCK_SAFE_REPLACE_STRATEGY!r}, "
                f"got {config.replace_strategy!r}: the other strategies TRUNCATE or DROP "
                "the live table under an ACCESS EXCLUSIVE lock."
            )
        sql_client = LockSafePsycopg2SqlClient(
            config.normalize_dataset_name(schema),
            config.normalize_staging_dataset_name(schema),
            config.credentials,
            capabilities,
        )
        # Mirrors PostgresClient.__init__ with our sql client.
        InsertValuesJobClient.__init__(self, schema, config, sql_client)
        self.config = config
        self.sql_client = sql_client
        self.active_hints = HINT_TO_POSTGRES_ATTR if self.config.create_indexes else {}
        self.type_mapper = self.capabilities.get_type_mapper()

    def update_stored_schema(self, only_tables=None, expected_update=None):  # type: ignore[no-untyped-def]
        if self.sql_client.is_staging_dataset_active:
            self._check_unique_staging_names()
        applied_update = super().update_stored_schema(only_tables, expected_update)
        # dlt migrates the live dataset first, then staging (load/utils.py init_client).
        if self.sql_client.is_staging_dataset_active:
            tables = only_tables if only_tables is not None else self.schema.data_table_names()
            for table_name in tables:
                if not table_name.startswith("_dlt"):
                    self._align_staging_column_types(table_name)
        return applied_update

    def _check_unique_staging_names(self) -> None:
        """Fail before any DDL if two tables of this dataset would share an ops staging table."""
        seen: dict[str, str] = {}
        for table_name in self.schema.tables:
            physical = self.sql_client.make_qualified_table_name_path(table_name, escape=False)[-1]
            other = seen.setdefault(physical, table_name)
            if other != table_name:
                raise ValueError(
                    f"Tables {other!r} and {table_name!r} would share the staging table "
                    f"{OPS_SCHEMA}.{physical}."
                )

    def complete_load(self, load_id: str) -> None:
        super().complete_load(load_id)
        self.truncate_staging_tables()

    def truncate_staging_tables(self) -> list[str]:
        """Empty this dataset's ops staging tables once the live tables have the rows.

        Runs after the swap committed. Each TRUNCATE is its own statement under the
        sync's lock timeout, and a failure is only logged: the next load empties
        staging before it loads anyway. Returns the tables it emptied.
        """
        sql_client = self.sql_client
        tables = [name for name in self.schema.data_table_names() if not name.startswith("_dlt")]
        if not tables:
            return []
        with sql_client.with_staging_dataset():
            physical = {
                sql_client.make_qualified_table_name_path(name, escape=False)[-1]: name
                for name in tables
            }
            rows = sql_client.execute_sql(
                "SELECT c.relname FROM pg_catalog.pg_class c "
                "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND c.relname = ANY(%s) "
                "ORDER BY c.relname",
                OPS_SCHEMA,
                sorted(physical),
            ) or []
            emptied = []
            for (relname,) in rows:
                qualified = sql_client.make_qualified_table_name(physical[relname])
                try:
                    sql_client.execute_sql(f"TRUNCATE TABLE {qualified};")
                    emptied.append(relname)
                except Exception as error:  # noqa: BLE001 - staging is emptied again before the next load
                    logger.warning(f"Could not empty staging table {qualified} after the swap: {error}")
        return emptied

    def _align_staging_column_types(self, table_name: str) -> None:
        """Give each staging column that has a live counterpart the live column's type."""
        sql_client = self.sql_client
        live_types = sql_client.column_types(sql_client.live_table_name(table_name))
        staging_name = sql_client.staging_table_name(table_name)
        staging_types = sql_client.column_types(staging_name)
        drift = {
            column: live_type
            for column, live_type in live_types.items()
            if column in staging_types and staging_types[column] != live_type
        }
        if not drift:
            return
        logger.warning(
            f"Changing {len(drift)} column type(s) of {staging_name} to match the live "
            f"table: {', '.join(f'{c} {staging_types[c]} -> {t}' for c, t in sorted(drift.items()))}"
        )
        # Staging is emptied before every load anyway. Emptying it first means the
        # USING expression is never evaluated, so no old staging row can fail it.
        sql_client.truncate_tables(table_name)
        alterations = ", ".join(
            f"ALTER COLUMN {sql_client.escape_column_name(column)} TYPE {live_type} "
            f"USING CAST(CAST({sql_client.escape_column_name(column)} AS text) AS {live_type})"
            for column, live_type in sorted(drift.items())
        )
        sql_client.execute_sql(f"ALTER TABLE {staging_name} {alterations};")

    def _create_replace_followup_jobs(self, table_chain):  # type: ignore[no-untyped-def]
        # PostgresClient's version only special-cases "staging-optimized", which
        # __init__ refuses, so this replaces the generic insert-from-staging job.
        return [LockSafeStagingCopyJob.from_table_chain(table_chain, self.sql_client, {"replace": True})]


class LockSafePostgres(postgres):
    """dlt Postgres destination for full-refresh syncs that readers may be reading."""

    def __init__(self, credentials: t.Any = None, **kwargs: t.Any) -> None:
        kwargs.setdefault("replace_strategy", LOCK_SAFE_REPLACE_STRATEGY)
        # Keep dlt's config section and logs as "postgres".
        kwargs.setdefault("destination_name", "postgres")
        super().__init__(credentials=credentials, **kwargs)

    @property
    def client_class(self) -> t.Type[PostgresClient]:
        return LockSafePostgresClient
