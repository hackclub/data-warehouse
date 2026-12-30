"""Shared connection to the warehouse Postgres database."""

from contextlib import contextmanager
from typing import Iterator

import dagster as dg
import psycopg2


class WarehouseResource(dg.ConfigurableResource):
    """The warehouse database, configured once in `orpheus_engine.definitions`."""

    connection_url: str

    @property
    def url(self) -> str:
        # Values pasted into deployment settings can carry line breaks.
        return self.connection_url.replace("\n", "").replace("\r", "").strip()

    def connect(self, **kwargs) -> "psycopg2.extensions.connection":
        """Open a connection the caller must close. `kwargs` go to psycopg2."""
        return psycopg2.connect(self.url, **kwargs)

    @contextmanager
    def get_connection(self, **kwargs) -> Iterator["psycopg2.extensions.connection"]:
        """Yield a connection and close it on exit.

        Nothing is committed automatically. To commit on success and roll back
        on error, use `with warehouse.get_connection() as conn, conn:`.
        """
        conn = self.connect(**kwargs)
        try:
            yield conn
        finally:
            conn.close()
