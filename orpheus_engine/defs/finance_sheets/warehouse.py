"""Write the finance sheet frames to ``base_finance_2026`` in one transaction.

Each table is ``_row`` (primary key), the sheet's columns and ``_synced_at``:
when this sync read the sheet, the same for every row of a run, so
``max(_synced_at)`` is when the table was last confirmed current. The tables are
replaced with ``DELETE`` + ``INSERT`` inside one transaction (row locks only:
readers never wait and see the old rows or the new, never a mix). Tables are
never dropped, so views over them (the ``finance_2026`` compatibility views)
keep working; a new header adds a text column, and a column the sheet dropped
stays, NULL.

Logins outside ``pg_read_all_data`` that read these tables get USAGE on the
schema and SELECT on their tables whenever either is missing (``READER_GRANTS``);
a role that does not exist is skipped.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Iterable, Mapping, Sequence

import polars as pl
from psycopg2 import sql
from psycopg2.extras import execute_values

from orpheus_engine.defs.finance_sheets.sheets import (
    NUMBER,
    ROW_COLUMN,
    SYNCED_AT_COLUMN,
    Column,
    SheetError,
    SheetTable,
    frame_columns,
)

TARGET_SCHEMA = "base_finance_2026"
# Logins outside pg_read_all_data -> the tables each reads. The 2026 leadership
# dashboard reads major_gifts and monthly_finances (directly once it switches,
# and through the finance_2026 compatibility views until then: they are
# security_invoker). The same two tables it could read in finance_2026.
READER_GRANTS: dict[str, tuple[str, ...]] = {
    "zrl_2026-leadership-dashboard_crobat": ("major_gifts", "monthly_finances"),
}
LOCK_TIMEOUT = "10s"
STATEMENT_TIMEOUT = "120s"

PG_TYPES = {NUMBER: "double precision"}


def pg_type(column: Column) -> str:
    return PG_TYPES.get(column.kind, "text")


def _existing_columns(cur, table: str) -> dict[str, str]:
    cur.execute(
        """
        SELECT a.attname, format_type(a.atttypid, a.atttypmod)
        FROM pg_attribute a
        WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum
        """,
        (f"{TARGET_SCHEMA}.{table}",),
    )
    return dict(cur.fetchall())


def ensure_table(cur, spec: SheetTable, columns: Sequence[Column]) -> None:
    table = sql.Identifier(TARGET_SCHEMA, spec.table)
    existing = _existing_columns(cur, spec.table)
    if not existing:
        definitions = [sql.SQL("{} bigint PRIMARY KEY").format(sql.Identifier(ROW_COLUMN))]
        definitions += [
            sql.SQL("{} {}").format(sql.Identifier(c.name), sql.SQL(pg_type(c))) for c in columns
        ]
        definitions.append(sql.SQL("{} timestamptz NOT NULL").format(sql.Identifier(SYNCED_AT_COLUMN)))
        cur.execute(sql.SQL("CREATE TABLE {} ({})").format(table, sql.SQL(", ").join(definitions)))
        return
    for column in columns:
        have = existing.get(column.name)
        if have is None:
            cur.execute(
                sql.SQL("ALTER TABLE {} ADD COLUMN {} {}").format(
                    table, sql.Identifier(column.name), sql.SQL(pg_type(column))
                )
            )
        elif have != pg_type(column):
            raise SheetError(
                f"{TARGET_SCHEMA}.{spec.table}.{column.name} is {have}, the sheet declares {pg_type(column)}; "
                "change the column by hand (views read it) or the declaration"
            )


def replace_rows(cur, spec: SheetTable, frame: pl.DataFrame, synced_at: datetime) -> int:
    table = sql.Identifier(TARGET_SCHEMA, spec.table)
    names = list(frame.columns) + [SYNCED_AT_COLUMN]
    cur.execute(sql.SQL("DELETE FROM {}").format(table))
    rows = [row + (synced_at,) for row in frame.iter_rows()]
    if rows:
        execute_values(
            cur,
            sql.SQL("INSERT INTO {} ({}) VALUES %s")
            .format(table, sql.SQL(", ").join(sql.Identifier(n) for n in names))
            .as_string(cur),
            rows,
            page_size=500,
        )
    return len(rows)


def ensure_reader_grants(cur, grants: Mapping[str, Iterable[str]] = READER_GRANTS) -> list[str]:
    """USAGE on the schema and SELECT on its tables for every existing reader role
    that lacks them. Returns what it granted."""
    granted: list[str] = []
    for role, tables in grants.items():
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
        if cur.fetchone() is None:
            continue
        cur.execute("SELECT has_schema_privilege(%s, %s, 'USAGE')", (role, TARGET_SCHEMA))
        if not cur.fetchone()[0]:
            cur.execute(
                sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(TARGET_SCHEMA), sql.Identifier(role))
            )
            granted.append(f"USAGE ON SCHEMA {TARGET_SCHEMA} TO {role}")
        for table in tables:
            qualified = f"{TARGET_SCHEMA}.{table}"
            cur.execute("SELECT has_table_privilege(%s, %s, 'SELECT')", (role, qualified))
            if not cur.fetchone()[0]:
                cur.execute(
                    sql.SQL("GRANT SELECT ON {} TO {}").format(
                        sql.Identifier(TARGET_SCHEMA, table), sql.Identifier(role)
                    )
                )
                granted.append(f"SELECT ON {qualified} TO {role}")
    return granted


def write_tables(
    conn,
    specs: Sequence[SheetTable],
    frames: Mapping[str, pl.DataFrame],
    synced_at: datetime,
    reader_grants: Mapping[str, Iterable[str]] = READER_GRANTS,
) -> dict[str, Any]:
    """Replace every table's rows in one transaction. Returns rows per table and grants made."""
    counts: dict[str, int] = {}
    with conn:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = %s", (LOCK_TIMEOUT,))
            cur.execute("SET LOCAL statement_timeout = %s", (STATEMENT_TIMEOUT,))
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(TARGET_SCHEMA)))
            for spec in specs:
                frame = frames[spec.table]
                ensure_table(cur, spec, frame_columns(spec, frame))
                counts[spec.table] = replace_rows(cur, spec, frame, synced_at)
            granted = ensure_reader_grants(cur, reader_grants)
    return {"rows": counts, "granted": granted}
