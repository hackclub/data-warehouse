"""
Tests for building base_loops.audience_mailing_lists from base_loops.audience.

Two bugs left mailing lists with no membership rows (2026-12-11):

1. A list can have several audience columns. The dlt load uses "replace",
   which keeps old columns, so a renamed list keeps an all-NULL column beside
   its live one. The asset took one column from an unordered set, and for
   Hack Club Announcements (cm03y2mi000ha0lmhff7pczm4) it took the empty one.
2. A sanitized name of 62 or 63 characters grew past Postgres' 63 when dlt
   rewrote "loopsMailingList" as "loops_mailing_list". dlt then shortened it
   by hashing the middle, which cut the list ID, so no list matched it.

All data here is synthetic. psycopg2 is mocked; no network or DB.
"""

import polars as pl
import pytest

import dagster as dg
from dlt.common.normalizers.naming.snake_case import NamingConvention
from psycopg2 import sql as pgsql

import orpheus_engine.defs.loops_campaign_and_metrics_export.definitions as loops_defs
from orpheus_engine.defs.shared.warehouse import WarehouseResource
from orpheus_engine.defs.dlt.assets import sanitize_postgres_column_name

ANNOUNCEMENTS_ID = "cm03y2mi000ha0lmhff7pczm4"
ANNOUNCEMENTS_LIVE = f"loops_mailing_list_{ANNOUNCEMENTS_ID}_165c4bfe"
ANNOUNCEMENTS_STALE = f"loops_mailing_list_{ANNOUNCEMENTS_ID}_blot"
RENAMED_ID = "cmuh7keo315fk0j1zhp942n60"
RENAMED_LIVE = f"loops_mailing_list_{RENAMED_ID}_voyage"
RENAMED_STALE = f"loops_mailing_list_{RENAMED_ID}_untitled_list"
SINGLE_ID = "cmazlomqs0b3k0i16bndyea6y"
SINGLE_COL = f"loops_mailing_list_{SINGLE_ID}_highway"
# What dlt made of a 64+ character snake_case name: the list ID is cut.
SHORTENED_BY_DLT = "loops_mailing_list_cmizzod5h24br1aa0lla_scrapyard_flagship_wait"

DLT_POSTGRES_NAMING = NamingConvention(max_length=63)


def _render(composed) -> str:
    """Render a psycopg2.sql object without a connection (test-only)."""
    if isinstance(composed, pgsql.Composed):
        return "".join(_render(part) for part in composed.seq)
    if isinstance(composed, pgsql.Identifier):
        return ".".join(f'"{s}"' for s in composed.strings)
    if isinstance(composed, pgsql.SQL):
        return composed.string
    raise TypeError(type(composed))


# --- map_mailing_list_columns -------------------------------------------


@pytest.mark.parametrize(
    "existing",
    [
        [ANNOUNCEMENTS_STALE, ANNOUNCEMENTS_LIVE],
        [ANNOUNCEMENTS_LIVE, ANNOUNCEMENTS_STALE],
        {ANNOUNCEMENTS_LIVE, ANNOUNCEMENTS_STALE},
    ],
)
def test_announcements_keeps_both_columns_in_any_order(existing):
    mapping, unclaimed = loops_defs.map_mailing_list_columns([ANNOUNCEMENTS_ID], existing)

    assert mapping == {ANNOUNCEMENTS_ID: sorted([ANNOUNCEMENTS_LIVE, ANNOUNCEMENTS_STALE])}
    assert unclaimed == []


def test_renamed_list_and_single_column_list():
    existing = {RENAMED_STALE, RENAMED_LIVE, SINGLE_COL}

    mapping, unclaimed = loops_defs.map_mailing_list_columns([RENAMED_ID, SINGLE_ID], existing)

    assert mapping == {
        RENAMED_ID: [RENAMED_STALE, RENAMED_LIVE],
        SINGLE_ID: [SINGLE_COL],
    }
    assert unclaimed == []


def test_list_without_column_is_left_out_and_shortened_column_is_unclaimed():
    mapping, unclaimed = loops_defs.map_mailing_list_columns(
        ["cmizzod5h2tmk0i1a0tym0lla", SINGLE_ID], {SHORTENED_BY_DLT, SINGLE_COL}
    )

    assert mapping == {SINGLE_ID: [SINGLE_COL]}
    assert unclaimed == [SHORTENED_BY_DLT]


def test_id_prefix_of_another_id_does_not_steal_its_columns():
    # The trailing "_" in the prefix keeps "abc" from matching "abcd"'s column.
    mapping, _ = loops_defs.map_mailing_list_columns(
        ["abc", "abcd"], {"loops_mailing_list_abc_x", "loops_mailing_list_abcd_y"}
    )

    assert mapping == {"abc": ["loops_mailing_list_abc_x"], "abcd": ["loops_mailing_list_abcd_y"]}


# --- mailing_list_membership_query --------------------------------------


def test_membership_query_ors_every_column_and_quotes_them():
    rendered = _render(
        loops_defs.mailing_list_membership_query([ANNOUNCEMENTS_LIVE, ANNOUNCEMENTS_STALE])
    )

    assert rendered == (
        "SELECT email FROM base_loops.audience WHERE "
        f'("{ANNOUNCEMENTS_LIVE}" IS TRUE OR "{ANNOUNCEMENTS_STALE}" IS TRUE) '
        "AND email IS NOT NULL AND email != ''"
    )


def test_membership_query_needs_a_column():
    with pytest.raises(ValueError):
        loops_defs.mailing_list_membership_query([])


# --- the asset, end to end on a fake warehouse --------------------------

AUDIENCE = pl.DataFrame(
    {
        "email": ["a@example.com", "b@example.com", "c@example.com", "d@example.com", ""],
        ANNOUNCEMENTS_LIVE: [True, True, False, True, True],
        ANNOUNCEMENTS_STALE: [None, None, None, None, None],
        RENAMED_LIVE: [False, True, None, False, False],
        RENAMED_STALE: [None, None, None, None, None],
        SINGLE_COL: [True, False, False, False, False],
        SHORTENED_BY_DLT: [True, True, True, True, True],
    },
    schema_overrides={ANNOUNCEMENTS_STALE: pl.Boolean, RENAMED_STALE: pl.Boolean},
)
LISTS = [
    (ANNOUNCEMENTS_ID, "Hack Club Announcements"),
    (RENAMED_ID, "Renamed list"),
    (SINGLE_ID, "Single column list"),
    ("cmizzod5h2tmk0i1a0tym0lla", "List whose column dlt shortened"),
]


class FakeWarehouse:
    """Answers the asset's queries from AUDIENCE; records COPYed rows."""

    def __init__(self, column_order):
        self.column_order = column_order
        self.copied = []
        self.committed = False
        self._result = []

    def execute(self, query, params=None):
        if not isinstance(query, str):
            self._result = self._members(query)
            return
        q = " ".join(query.split())
        if "FROM base_loops.mailing_lists" in q:
            self._result = list(LISTS)
        elif "information_schema.columns" in q:
            self._result = [(c,) for c in self.column_order]
        elif q == "COMMIT":
            self.committed = True
            self._result = []
        else:
            self._result = []
        self.rowcount = 0

    def _members(self, query):
        columns = [
            part.strings[0]
            for part in _walk(query)
            if isinstance(part, pgsql.Identifier)
        ]
        any_true = pl.any_horizontal([pl.col(c).fill_null(False) for c in columns])
        rows = AUDIENCE.filter(any_true & (pl.col("email") != ""))
        return [(e,) for e in rows["email"]]

    def fetchall(self):
        return self._result

    def copy_expert(self, sql_text, f):
        for line in f.read().splitlines():
            email, list_id = line.split(",")
            self.copied.append((email, list_id))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _walk(composed):
    if isinstance(composed, pgsql.Composed):
        for part in composed.seq:
            yield from _walk(part)
    else:
        yield composed


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.mark.parametrize("reverse", [False, True])
def test_asset_writes_announcements_members_whatever_the_column_order(monkeypatch, reverse):
    columns = [c for c in AUDIENCE.columns if c.startswith("loops_mailing_list_")]
    warehouse = FakeWarehouse(sorted(columns, reverse=reverse))
    monkeypatch.setattr("psycopg2.connect", lambda *_a, **_k: FakeConnection(warehouse))

    result = loops_defs.loops_audience_mailing_lists_to_warehouse(
        dg.build_asset_context(), WarehouseResource(connection_url="postgresql://fake")
    )

    assert warehouse.committed
    assert sorted(warehouse.copied) == sorted(
        [
            ("a@example.com", ANNOUNCEMENTS_ID),
            ("b@example.com", ANNOUNCEMENTS_ID),
            ("d@example.com", ANNOUNCEMENTS_ID),
            ("b@example.com", RENAMED_ID),
            ("a@example.com", SINGLE_ID),
        ]
    )
    assert result.metadata["num_records"].value == 5
    assert result.metadata["lists_without_column"].value == ["cmizzod5h2tmk0i1a0tym0lla"]
    assert result.metadata["num_unclaimed_columns"].value == 1


# --- sanitize_postgres_column_name keeps the list ID through dlt ---------


def _header(list_id: str, name: str) -> str:
    return f"loopsMailingList-{list_id}-{name}"


@pytest.mark.parametrize("name_length", range(1, 40))
def test_mailing_list_column_keeps_its_id_after_dlt_normalizes_it(name_length):
    list_id = "cmizzod5h2tmk0i1a0tym0lla"
    header = _header(list_id, "x" * name_length)

    stored = DLT_POSTGRES_NAMING.normalize_identifier(sanitize_postgres_column_name(header))

    assert len(stored) <= 63
    assert stored.startswith(f"loops_mailing_list_{list_id}_")


def test_63_character_sanitized_name_now_takes_the_short_form():
    # 17 + 25 + 1 + 20 = 63 characters: under the old check, but 65 after dlt.
    list_id = "cmizzod5h2tmk0i1a0tym0lla"
    header = _header(list_id, "scrapyard_flagship_w")

    sanitized = sanitize_postgres_column_name(header)

    assert sanitized.startswith(f"loopsMailingList_{list_id}_")
    assert len(sanitized) == len(f"loopsMailingList_{list_id}_") + 8


def test_short_mailing_list_names_are_unchanged():
    # Names that already fit keep their readable form, so existing columns keep their names.
    assert sanitize_postgres_column_name(_header(SINGLE_ID, "highway")) == (
        f"loopsMailingList_{SINGLE_ID}_highway"
    )


def test_non_mailing_list_columns_are_unchanged():
    # 63 characters with a camelCase word: still left as is, as before.
    name = "someCamelCaseField_" + "y" * 44
    assert len(name) == 63
    assert sanitize_postgres_column_name(name) == name
