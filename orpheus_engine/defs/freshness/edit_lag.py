"""Measure the time from a source edit to its appearance in the warehouse.

Freshness (``marts_ops.mirror_freshness``) reports when a sync last *checked* a
source: for an Orchard database, the start of its last clean sync cycle. That is
not how old the warehouse copy is. A cycle can check a database and still leave
a table behind: a large table without an indexed ``updated_at`` is copied at most
once per ``ORCHARD_SYNC_LARGE_UNINDEXED_INTERVAL_S`` (30 minutes), a chunked copy
can take several runs, and every database waits while one long run is in flight.

This module measures the real lag edit by edit. It polls a source table and its
warehouse copy, both read-only:

1. Source: the key and edit time (``updated_at``, or ``created_at`` for inserts)
   of every row edited since the measurement started.
2. Warehouse: the edit time the copy holds for those keys.

An edit has appeared once the warehouse row exists with an edit time at least as
new as the source's. Each edit is followed from the poll that first sees it until
the poll that first finds it in the warehouse, so its appearance time is known to
within one poll interval:

    lag_low  = (last poll that saw it missing, or its edit time) - edit time
    lag_high = (first poll that saw it in the warehouse) - edit time

Edits still missing when the measurement ends are reported by age (a lower bound
on their lag). Deletes are not measured: a deleted row has no edit time. Nor are
updates that do not change the edit-time column (Rails ``update_columns``,
counter caches, raw SQL).

Without source access the warehouse copy can be its own source: each edit is
then seen first when it appears, which bounds its lag the same way, but an edit
that has not appeared yet is invisible. Summarize only edits made well before
the end (``summary(edited_before=...)``) so slow edits are not left out.

``scripts/measure_edit_lag.py`` runs this against a live source and the warehouse.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable, Sequence

import polars as pl
from psycopg2 import sql

KEY_COL = "_key"
EDIT_COL = "edit_at"
KEY_SEPARATOR = "\x1f"
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")

# One poll reads at most this many source edits per table; more means the
# window or the table is too busy to follow edit by edit.
DEFAULT_MAX_EDITS_PER_POLL = 50_000

_EDITS_SCHEMA = {
    KEY_COL: pl.Utf8,
    EDIT_COL: pl.Datetime("us", "UTC"),
    "lower_at": pl.Datetime("us", "UTC"),
    "visible_at": pl.Datetime("us", "UTC"),
}


def _validate_ident(name: str, what: str) -> str:
    # Quoted identifiers may hold any character, but table specs come from the
    # command line, so keep them to plain names (mixed case is fine).
    if not _IDENT_RE.match(name):
        raise ValueError(f"invalid {what} {name!r}")
    return name


def _split_qualified(name: str) -> tuple[str, str]:
    parts = name.split(".")
    if len(parts) == 1:
        return "public", _validate_ident(parts[0], "table name")
    if len(parts) == 2:
        return _validate_ident(parts[0], "schema name"), _validate_ident(parts[1], "table name")
    raise ValueError(f"expected [schema.]table, got {name!r}")


@dataclass(frozen=True)
class LagTableSpec:
    """One table to follow: its source name, warehouse name, key and edit-time column."""

    source_schema: str
    source_table: str
    warehouse_schema: str
    warehouse_table: str
    key_columns: tuple[str, ...]
    edit_column: str

    def __post_init__(self) -> None:
        for name in (self.source_schema, self.source_table, self.warehouse_schema, self.warehouse_table):
            _validate_ident(name, "identifier")
        if not self.key_columns:
            raise ValueError("key_columns must not be empty")
        for name in (*self.key_columns, self.edit_column):
            _validate_ident(name, "column name")

    @property
    def label(self) -> str:
        return f"{self.warehouse_schema}.{self.warehouse_table}"

    def warehouse_only(self) -> "LagTableSpec":
        """The same spec reading the warehouse copy as its own source."""
        return LagTableSpec(
            source_schema=self.warehouse_schema,
            source_table=self.warehouse_table,
            warehouse_schema=self.warehouse_schema,
            warehouse_table=self.warehouse_table,
            key_columns=self.key_columns,
            edit_column=self.edit_column,
        )

    @classmethod
    def parse(cls, text: str) -> "LagTableSpec":
        """Parse ``[[src_schema.]table=]wh_schema.wh_table:key[,key...]:edit_column``.

        ``public.posts=base_orchard_example.posts:id:updated_at`` follows edits to
        ``public.posts`` by ``updated_at`` into ``base_orchard_example.posts``.
        Without ``table=`` the source table is ``public.<warehouse table>``.
        """
        try:
            names, keys, edit_column = text.rsplit(":", 2)
            source, warehouse = names.split("=", 1) if "=" in names else (None, names)
        except ValueError:
            raise ValueError(
                f"table spec {text!r} is not [src_schema.]table=wh_schema.wh_table:key[,key]:edit_column"
            ) from None
        if source is None:
            source = warehouse.strip().split(".")[-1]
        src_schema, src_table = _split_qualified(source.strip())
        wh_schema, wh_table = _split_qualified(warehouse.strip())
        if "." not in warehouse:
            raise ValueError(f"warehouse table {warehouse!r} must be schema-qualified")
        return cls(
            source_schema=src_schema,
            source_table=src_table,
            warehouse_schema=wh_schema,
            warehouse_table=wh_table,
            key_columns=tuple(k.strip() for k in keys.split(",") if k.strip()),
            edit_column=edit_column.strip(),
        )


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _key_expr(alias: str | None, key_columns: Sequence[str]) -> sql.Composable:
    cols = [sql.Identifier(alias, c) if alias else sql.Identifier(c) for c in key_columns]
    parts: list[sql.Composable] = []
    for i, col in enumerate(cols):
        if i:
            parts.append(sql.Literal(KEY_SEPARATOR))
        parts.append(sql.SQL("COALESCE({}::text, '')").format(col))
    return sql.SQL(" || ").join(parts) if len(parts) > 1 else parts[0]


def source_edits_query(spec: LagTableSpec) -> sql.Composed:
    """Source rows edited after a time: ``(key, edit time)``, newest first, capped."""
    return sql.SQL(
        "SELECT {key} AS _key, {edit}::timestamptz AS edit_at FROM {table} "
        "WHERE {edit} > %s ORDER BY {edit} DESC LIMIT %s"
    ).format(
        key=_key_expr(None, spec.key_columns),
        edit=sql.Identifier(spec.edit_column),
        table=sql.Identifier(spec.source_schema, spec.source_table),
    )


_TYPE_RE = re.compile(r'^[A-Za-z0-9 _(),\[\]".]+$')


def warehouse_versions_query(spec: LagTableSpec, key_types: Sequence[str]) -> sql.Composed:
    """The warehouse copy's edit time for a list of keys.

    Takes one text array per key column (``%s`` each) and joins on the columns'
    own types, so the copy's primary-key index serves the lookup.
    """
    if len(key_types) != len(spec.key_columns):
        raise ValueError("need one type per key column")
    for type_name in key_types:
        if not _TYPE_RE.match(type_name):
            raise ValueError(f"unexpected column type {type_name!r}")
    aliases = [sql.Identifier(f"k{i}") for i in range(len(spec.key_columns))]
    on = sql.SQL(" AND ").join(
        sql.SQL("t.{} = k.{}::{}").format(sql.Identifier(col), alias, sql.SQL(type_name))
        for col, alias, type_name in zip(spec.key_columns, aliases, key_types)
    )
    unnest = sql.SQL(", ").join(sql.SQL("%s::text[]") for _ in spec.key_columns)
    return sql.SQL(
        "SELECT {key} AS _key, {edit}::timestamptz AS edit_at FROM {table} t "
        "JOIN unnest({unnest}) AS k({aliases}) ON {on}"
    ).format(
        key=_key_expr("t", spec.key_columns),
        edit=sql.SQL("t.{}").format(sql.Identifier(spec.edit_column)),
        table=sql.Identifier(spec.warehouse_schema, spec.warehouse_table),
        unnest=unnest,
        aliases=sql.SQL(", ").join(aliases),
        on=on,
    )


def warehouse_key_types(conn: Any, spec: LagTableSpec) -> list[str]:
    """The warehouse copy's type for each key column (fails if a column is missing)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT a.attname, format_type(a.atttypid, a.atttypmod)
            FROM pg_catalog.pg_attribute a
            WHERE a.attrelid = to_regclass(%s) AND a.attnum > 0 AND NOT a.attisdropped
            """,
            (sql.Identifier(spec.warehouse_schema, spec.warehouse_table).as_string(cur),),
        )
        types = dict(cur.fetchall())
    missing = [c for c in (*spec.key_columns, spec.edit_column) if c not in types]
    if missing:
        raise ValueError(f"{spec.label} has no column(s) {', '.join(missing)}")
    return [types[c] for c in spec.key_columns]


def _frame(rows: Iterable[tuple[Any, Any]]) -> pl.DataFrame:
    keys: list[str] = []
    edits: list[datetime | None] = []
    for key, edit_at in rows:
        keys.append(str(key))
        edits.append(_as_utc(edit_at) if edit_at is not None else None)
    return pl.DataFrame(
        {KEY_COL: keys, EDIT_COL: edits},
        schema={KEY_COL: pl.Utf8, EDIT_COL: pl.Datetime("us", "UTC")},
    )


def read_source_edits(
    conn: Any,
    spec: LagTableSpec,
    since: datetime,
    *,
    max_rows: int = DEFAULT_MAX_EDITS_PER_POLL,
) -> pl.DataFrame:
    """``(_key, edit_at)`` for source rows edited after ``since`` (read-only)."""
    with conn.cursor() as cur:
        cur.execute(source_edits_query(spec), (since, max_rows))
        return _frame(cur.fetchall())


def read_warehouse_versions(
    conn: Any,
    spec: LagTableSpec,
    keys: Sequence[str],
    key_types: Sequence[str] | None = None,
) -> pl.DataFrame:
    """``(_key, edit_at)`` the warehouse copy holds for ``keys`` (read-only)."""
    if not keys:
        return _frame(())
    if key_types is None:
        key_types = warehouse_key_types(conn, spec)
    width = len(spec.key_columns)
    columns: list[list[str]] = [[] for _ in range(width)]
    for key in keys:
        parts = key.split(KEY_SEPARATOR)
        if len(parts) != width:
            raise ValueError(f"key {key!r} does not have {width} part(s)")
        for i, part in enumerate(parts):
            columns[i].append(part)
    with conn.cursor() as cur:
        cur.execute(warehouse_versions_query(spec, key_types), columns)
        return _frame(cur.fetchall())


def pending_edits(source: pl.DataFrame, warehouse: pl.DataFrame) -> pl.DataFrame:
    """Source edits the warehouse does not hold yet: no row, or an older edit time."""
    wh = warehouse.group_by(KEY_COL).agg(pl.col(EDIT_COL).max().alias("warehouse_edit_at"))
    joined = source.join(wh, on=KEY_COL, how="left")
    return joined.filter(
        pl.col("warehouse_edit_at").is_null() | (pl.col("warehouse_edit_at") < pl.col(EDIT_COL))
    ).select(KEY_COL, EDIT_COL)


def current_lag_seconds(source: pl.DataFrame, warehouse: pl.DataFrame, now: datetime) -> float:
    """Age of the oldest source edit not yet in the warehouse at ``now`` (0 if none).

    One snapshot, no tracking: the lag the warehouse has right now.
    """
    pending = pending_edits(source, warehouse)
    if pending.is_empty():
        return 0.0
    oldest = pending.get_column(EDIT_COL).min()
    return max(0.0, (_as_utc(now) - oldest).total_seconds())


@dataclass
class EditLagTracker:
    """Follows every edit made after ``started_at`` until it appears in the warehouse."""

    started_at: datetime
    edits: pl.DataFrame = field(default_factory=lambda: pl.DataFrame(schema=_EDITS_SCHEMA))
    last_polled_at: datetime | None = None
    polls: int = 0

    def __post_init__(self) -> None:
        self.started_at = _as_utc(self.started_at)

    def keys_to_check(self, source: pl.DataFrame) -> list[str]:
        """Keys whose warehouse version the next poll must read."""
        waiting = self.edits.filter(pl.col("visible_at").is_null()).get_column(KEY_COL)
        return sorted(set(source.get_column(KEY_COL).to_list()) | set(waiting.to_list()))

    def observe(self, polled_at: datetime, source: pl.DataFrame, warehouse: pl.DataFrame) -> None:
        """Record one poll: ``source`` edits and the ``warehouse`` versions of their keys.

        ``polled_at`` is when the warehouse was read (after the source read), so an
        edit found in the warehouse appeared no later than it.
        """
        polled_at = _as_utc(polled_at)
        floor = self.last_polled_at or self.started_at
        fresh = (
            source.filter(pl.col(EDIT_COL) > self.started_at)
            .unique(subset=[KEY_COL, EDIT_COL])
            .join(self.edits.select(KEY_COL, EDIT_COL), on=[KEY_COL, EDIT_COL], how="anti")
            .with_columns(
                # It appeared after the later of its edit and the previous poll.
                pl.max_horizontal(pl.col(EDIT_COL), pl.lit(floor, dtype=pl.Datetime("us", "UTC"))).alias("lower_at"),
                pl.lit(None, dtype=pl.Datetime("us", "UTC")).alias("visible_at"),
            )
        )
        edits = pl.concat([self.edits, fresh.select(list(_EDITS_SCHEMA))], how="vertical")
        wh = warehouse.group_by(KEY_COL).agg(pl.col(EDIT_COL).max().alias("warehouse_edit_at"))
        edits = edits.join(wh, on=KEY_COL, how="left")
        waiting = pl.col("visible_at").is_null()
        arrived = pl.col("warehouse_edit_at").is_not_null() & (pl.col("warehouse_edit_at") >= pl.col(EDIT_COL))
        ts = pl.lit(polled_at, dtype=pl.Datetime("us", "UTC"))
        self.edits = edits.with_columns(
            pl.when(waiting & arrived).then(ts).otherwise(pl.col("visible_at")).alias("visible_at"),
            pl.when(waiting & ~arrived).then(ts).otherwise(pl.col("lower_at")).alias("lower_at"),
        ).select(list(_EDITS_SCHEMA))
        self.last_polled_at = polled_at
        self.polls += 1

    def lags(self) -> pl.DataFrame:
        """Every followed edit with ``lag_low_s`` / ``lag_high_s`` (null while missing)."""
        return self.edits.with_columns(
            ((pl.col("lower_at") - pl.col(EDIT_COL)).dt.total_microseconds() / 1e6).alias("lag_low_s"),
            ((pl.col("visible_at") - pl.col(EDIT_COL)).dt.total_microseconds() / 1e6).alias("lag_high_s"),
        )

    def summary(self, now: datetime | None = None, *, edited_before: datetime | None = None) -> dict[str, Any]:
        """Counts and percentiles (seconds) of edit-to-appearance lag so far.

        ``edited_before`` keeps only edits made before it. Use it when the source
        is the warehouse itself: an edit that has not appeared yet is invisible
        there, so only edits old enough to have surely appeared give a fair sample.
        """
        now = _as_utc(now or self.last_polled_at or self.started_at)
        lags = self.lags()
        if edited_before is not None:
            lags = lags.filter(pl.col(EDIT_COL) < _as_utc(edited_before))
        seen = lags.filter(pl.col("visible_at").is_not_null())
        missing = lags.filter(pl.col("visible_at").is_null())

        def pct(col: str, q: float) -> float | None:
            if seen.is_empty():
                return None
            return round(float(seen.get_column(col).quantile(q, interpolation="nearest")), 1)

        oldest_missing = None
        if not missing.is_empty():
            oldest_missing = round((now - missing.get_column(EDIT_COL).min()).total_seconds(), 1)
        return {
            "edits": lags.height,
            "appeared": seen.height,
            "still_missing": missing.height,
            "lag_p50_s": pct("lag_high_s", 0.5),
            "lag_p90_s": pct("lag_high_s", 0.9),
            "lag_max_s": pct("lag_high_s", 1.0),
            "lag_max_low_s": pct("lag_low_s", 1.0),
            "oldest_missing_age_s": oldest_missing,
            "polls": self.polls,
        }
