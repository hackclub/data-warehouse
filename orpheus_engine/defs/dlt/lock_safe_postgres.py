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
1. ``insert-from-staging``: dlt loads the new rows into ``<dataset>_staging``
   first. Only when every row is there does one SQL job replace the live rows.
   That job runs as one multi-statement query, so it is one implicit transaction:
   readers see the old rows until it commits and never an empty or half-loaded
   table. (With ``truncate-and-insert`` the TRUNCATE committed on its own, so a
   killed load left a table empty or half full, e.g. ``loops.audience`` on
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
"""

from __future__ import annotations

import typing as t

import psycopg2

from dlt.destinations import postgres
from dlt.destinations.impl.postgres.postgres import HINT_TO_POSTGRES_ATTR, PostgresClient
from dlt.destinations.impl.postgres.sql_client import Psycopg2SqlClient
from dlt.destinations.insert_job_client import InsertValuesJobClient
from dlt.destinations.sql_client import raise_open_connection_error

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


def sync_session_timeout_options() -> str:
    """libpq ``options`` setting the lock timeout and liveness check for any sync connection."""
    return (
        f"-c lock_timeout={int(SYNC_LOCK_TIMEOUT_MS)} "
        f"-c client_connection_check_interval={int(CLIENT_CONNECTION_CHECK_INTERVAL_MS)}"
    )


def connection_options(search_path: str) -> str:
    """libpq ``options`` for a dlt sync connection (search path plus the timeouts)."""
    return f"-c search_path={search_path} {sync_session_timeout_options()}"


class LockSafePsycopg2SqlClient(Psycopg2SqlClient):
    """Psycopg2 client that sets lock and liveness timeouts and never TRUNCATEs live tables."""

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
