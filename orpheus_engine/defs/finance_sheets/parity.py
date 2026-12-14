"""Compare ``base_finance_2026`` with the Fivetran tables it replaces, cell by cell.

``compare_table`` takes both tables' rows and reports, for one table, whether
they hold the same rows (matched on ``_row``) and the same value in every
shared column. It reports positions (column, ``_row``) and counts only, never
a cell value, so its output can go in a ticket or a public log.

Bookkeeping columns are left out on both sides: ``_fivetran_synced``,
``_row_hash`` and ``_row_hash_at`` (Fivetran's and the DuckLake hasher's) and
``_synced_at``. A column only one side has passes when every row of that side
is NULL there: Fivetran keeps columns a header rename left behind
(``leadership_flagged_donation_at``, ``donation_committed_at``), and the native
sync keeps headers whose cells are all blank (``monthly_finances.notes``).
Numbers match within 1e-9 relative; text must be identical.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

FINANCE_TABLES: tuple[str, ...] = ("major_gifts", "monthly_finances", "hcb_expense_reporting")
OLD_SCHEMA = "finance_2026"
NEW_SCHEMA = "base_finance_2026"
KEY = "_row"
IGNORED_COLUMNS = frozenset({"_fivetran_synced", "_row_hash", "_row_hash_at", "_synced_at"})
REL_TOLERANCE = 1e-9
MAX_LISTED = 20


@dataclass
class TableParity:
    table: str
    old_rows: int = 0
    new_rows: int = 0
    shared_columns: list[str] = field(default_factory=list)
    only_old_columns: dict[str, bool] = field(default_factory=dict)  # column -> all NULL there
    only_new_columns: dict[str, bool] = field(default_factory=dict)
    missing_rows: list[int] = field(default_factory=list)  # in old, not in new
    extra_rows: list[int] = field(default_factory=list)  # in new, not in old
    cell_mismatches: dict[str, list[int]] = field(default_factory=dict)  # column -> _row values
    cells_compared: int = 0

    @property
    def mismatch_count(self) -> int:
        return sum(len(rows) for rows in self.cell_mismatches.values())

    @property
    def ok(self) -> bool:
        return (
            not self.missing_rows
            and not self.extra_rows
            and not self.cell_mismatches
            and all(self.only_old_columns.values())
            and all(self.only_new_columns.values())
        )

    def lines(self) -> list[str]:
        out = [
            f"{self.table}: {'OK' if self.ok else 'DIFFERENT'}; rows old {self.old_rows}, new {self.new_rows}; "
            f"{len(self.shared_columns)} shared columns, {self.cells_compared} cells compared, "
            f"{self.mismatch_count} differ"
        ]
        for label, columns in (("only in old", self.only_old_columns), ("only in new", self.only_new_columns)):
            for column, all_null in sorted(columns.items()):
                out.append(f"  {label}: {column} ({'all NULL, ignored' if all_null else 'HAS VALUES'})")
        if self.missing_rows:
            out.append(f"  _row missing from new: {self.missing_rows[:MAX_LISTED]}")
        if self.extra_rows:
            out.append(f"  _row only in new: {self.extra_rows[:MAX_LISTED]}")
        for column, rows in sorted(self.cell_mismatches.items()):
            out.append(f"  {column}: {len(rows)} cell(s) differ at _row {rows[:MAX_LISTED]}")
        return out


def values_equal(old: Any, new: Any) -> bool:
    if old is None or new is None:
        return old is None and new is None
    numeric = (int, float)
    if isinstance(old, numeric) and isinstance(new, numeric) and not isinstance(old, bool):
        old_f, new_f = float(old), float(new)
        return math.isclose(old_f, new_f, rel_tol=REL_TOLERANCE, abs_tol=REL_TOLERANCE)
    if isinstance(old, numeric) or isinstance(new, numeric):
        return False  # a number on one side and text on the other: a type change
    return str(old) == str(new)


def _columns(rows: Sequence[Mapping[str, Any]], declared: Iterable[str] | None) -> list[str]:
    names = list(declared) if declared is not None else (list(rows[0]) if rows else [])
    return [n for n in names if n not in IGNORED_COLUMNS]


def compare_table(
    table: str,
    old_rows: Sequence[Mapping[str, Any]],
    new_rows: Sequence[Mapping[str, Any]],
    old_columns: Iterable[str] | None = None,
    new_columns: Iterable[str] | None = None,
) -> TableParity:
    report = TableParity(table=table, old_rows=len(old_rows), new_rows=len(new_rows))
    old_cols = _columns(old_rows, old_columns)
    new_cols = _columns(new_rows, new_columns)
    if KEY not in old_cols or KEY not in new_cols:
        raise ValueError(f"{table}: both sides need a {KEY} column")
    shared = [c for c in old_cols if c in new_cols and c != KEY]
    report.shared_columns = shared
    report.only_old_columns = {
        c: all(r.get(c) is None for r in old_rows) for c in old_cols if c not in new_cols
    }
    report.only_new_columns = {
        c: all(r.get(c) is None for r in new_rows) for c in new_cols if c not in old_cols
    }
    old_by_key = {r[KEY]: r for r in old_rows}
    new_by_key = {r[KEY]: r for r in new_rows}
    if len(old_by_key) != len(old_rows) or len(new_by_key) != len(new_rows):
        raise ValueError(f"{table}: duplicate {KEY} values")
    report.missing_rows = sorted(k for k in old_by_key if k not in new_by_key)
    report.extra_rows = sorted(k for k in new_by_key if k not in old_by_key)
    for key in sorted(k for k in old_by_key if k in new_by_key):
        for column in shared:
            report.cells_compared += 1
            if not values_equal(old_by_key[key].get(column), new_by_key[key].get(column)):
                report.cell_mismatches.setdefault(column, []).append(key)
    return report


def fetch_rows(cur, schema: str, table: str) -> tuple[list[str], list[dict[str, Any]]]:
    """Every row of schema.table as dicts (a few dozen rows per sheet)."""
    from psycopg2 import sql

    cur.execute(sql.SQL("SELECT * FROM {} ORDER BY {}").format(sql.Identifier(schema, table), sql.Identifier(KEY)))
    columns = [d[0] for d in cur.description]
    return columns, [dict(zip(columns, row)) for row in cur.fetchall()]


def compare_schemas(cur, tables: Sequence[str] = FINANCE_TABLES, old: str = OLD_SCHEMA, new: str = NEW_SCHEMA) -> list[TableParity]:
    reports = []
    for table in tables:
        old_columns, old_rows = fetch_rows(cur, old, table)
        new_columns, new_rows = fetch_rows(cur, new, table)
        reports.append(compare_table(table, old_rows, new_rows, old_columns, new_columns))
    return reports
