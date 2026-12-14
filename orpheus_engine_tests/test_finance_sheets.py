"""The finance Google Sheets sync (orpheus_engine/defs/finance_sheets) and its Fivetran cutover.

Unit tests for the header and cell rules (checked against Fivetran's tables
cell by cell on 2026-12-14), the Google client with a fake HTTP session, the
parity report, then real-Postgres tests of the write and of
scripts/finance_2026_cutover.py's SQL. All data here is made up.
"""

from __future__ import annotations

import base64
import json
from contextlib import closing
from datetime import datetime, timedelta, timezone

import dagster as dg
import polars as pl
import psycopg2
import pytest
import yaml
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from orpheus_engine.defs.finance_sheets import parity, sheets, warehouse
from orpheus_engine.defs.finance_sheets.sheets import NUMBER, Column, SheetError, SheetTable
from orpheus_engine_tests import local_postgres

DASHBOARD = "zrl_2026-leadership-dashboard_crobat"


# ---------------------------------------------------------------------------
# Grid helpers: cells as the Sheets API returns them
# ---------------------------------------------------------------------------


def text(value: str) -> dict:
    return {"effectiveValue": {"stringValue": value}, "formattedValue": value}


def num(value: float, shown: str | None = None, fmt: str | None = None) -> dict:
    cell = {"effectiveValue": {"numberValue": value}, "formattedValue": shown if shown is not None else str(value)}
    if fmt:
        cell["effectiveFormat"] = {"numberFormat": {"type": fmt}}
    return cell


def date(serial: int, shown: str) -> dict:
    return num(serial, shown, "DATE")


def row(*cells) -> dict:
    return {"values": list(cells)}


GIFTS = SheetTable(
    table="gifts",
    workbook_env="WB",
    named_range="Gifts",
    columns=(Column("donor"), Column("amount"), Column("received_at"), Column("notes", optional=True)),
)
MONTHS = SheetTable(
    table="months",
    workbook_env="WB",
    named_range="Months",
    columns=(Column("month"), Column("expenses", NUMBER), Column("hack_club_runway_months_", NUMBER)),
)


# ---------------------------------------------------------------------------
# Header and cell rules
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "header, name",
    [
        ("HCB Owner", "hcb_owner"),
        ("Revenue - HQ Interest", "revenue_hq_interest"),
        ("Hack Club Runway (Months)", "hack_club_runway_months_"),
        ("Hack Club Projected 2026 Spend At Current Rate", "hack_club_projected_2026_spend_at_current_rate"),
        ("  Month ", "month"),
        ("2026 Total", "_2026_total"),
    ],
)
def test_headers_become_fivetrans_column_names(header, name):
    assert sheets.column_name(header) == name


def test_text_cells_keep_what_fivetran_stored():
    assert sheets.text_value(date(46027, "1/5/2026")) == "1/5/2026"
    assert sheets.text_value(num(46023, "Jan 2026", "DATE")) == "Jan 2026"
    # Currency-formatted numbers are stored bare, as Fivetran did.
    assert sheets.text_value(num(25000, "$25,000", "CURRENCY")) == "25000"
    assert sheets.text_value(num(1234.5, "$1,234.50", "CURRENCY")) == "1234.5"
    assert sheets.text_value(text("TBD")) == "TBD"
    assert sheets.text_value(text("")) is None
    assert sheets.text_value({}) is None
    assert sheets.text_value(None) is None
    assert sheets.text_value({"formattedValue": "x"}) is None  # no value: a blank cell
    assert sheets.text_value({"effectiveValue": {"boolValue": True}, "formattedValue": "TRUE"}) == "TRUE"


def test_number_cells_and_number_text():
    assert sheets.number_value(num(12.5), "w") == 12.5
    assert sheets.number_value(text("$1,234.50"), "w") == 1234.5
    assert sheets.number_value(text(" -7 "), "w") == -7.0
    assert sheets.number_value(text("  "), "w") is None
    assert sheets.number_value(None, "w") is None


@pytest.mark.parametrize(
    "cell, fragment",
    [
        (text("TBD"), "not a number"),
        ({"effectiveValue": {"errorValue": {"type": "REF"}}, "formattedValue": "#REF!"}, "an error"),
        ({"effectiveValue": {"boolValue": False}, "formattedValue": "FALSE"}, "TRUE/FALSE"),
    ],
)
def test_bad_number_cells_fail_without_echoing_the_value(cell, fragment):
    with pytest.raises(SheetError) as raised:
        sheets.number_value(cell, "months.expenses _row 3")
    message = str(raised.value)
    assert fragment in message and "months.expenses _row 3" in message
    assert "TBD" not in message and "#REF!" not in message


def test_number_text_is_the_bare_number():
    assert sheets.number_text(25000.0) == "25000"
    assert sheets.number_text(-3) == "-3"
    assert sheets.number_text(0.1) == "0.1"


# ---------------------------------------------------------------------------
# Grid -> frame
# ---------------------------------------------------------------------------


def test_frame_keeps_row_positions_skips_blank_rows_and_types_columns():
    grid = [
        row(text("Donor"), text("Amount"), text("Received At"), text("Extra Col")),
        row(text("Org A"), num(100, "$100", "CURRENCY"), date(46027, "1/5/2026")),
        {},  # a blank row: left out, but the next keeps its position
        row(text(""), {}, {}),
        row(text("Org B"), text("TBD"), {}, text("x")),
    ]
    frame = sheets.frame_from_grid(GIFTS, grid)
    assert frame.columns == ["_row", "donor", "amount", "received_at", "notes", "extra_col"]
    assert frame.schema["_row"] == pl.Int64 and frame.schema["amount"] == pl.Utf8
    assert frame.rows() == [
        (1, "Org A", "100", "1/5/2026", None, None),
        (4, "Org B", "TBD", None, None, "x"),
    ]
    assert [c.name for c in sheets.frame_columns(GIFTS, frame)] == ["donor", "amount", "received_at", "notes", "extra_col"]


def test_number_columns_are_float64_and_a_short_row_is_null_padded():
    grid = [
        row(text("Month"), text("Expenses"), text("Hack Club Runway (Months)")),
        row(date(46023, "Jan 2026"), num(10.5), num(14.25)),
        row(date(46054, "Feb 2026")),
    ]
    frame = sheets.frame_from_grid(MONTHS, grid)
    assert frame.schema["expenses"] == pl.Float64
    assert frame.rows() == [(1, "Jan 2026", 10.5, 14.25), (2, "Feb 2026", None, None)]


def test_header_problems_fail_the_sync():
    with pytest.raises(SheetError, match="has no column"):
        sheets.frame_from_grid(GIFTS, [row(text("Donor"), text("Amount"))])
    with pytest.raises(SheetError, match="two headers"):
        sheets.frame_from_grid(GIFTS, [row(text("Donor"), text("donor"), text("Amount"), text("Received At"))])
    # A header never becomes _row or _synced_at: leading underscores are dropped.
    assert sheets.column_name("_row") == "row" and sheets.column_name("_Synced At") == "synced_at"
    with pytest.raises(SheetError, match="empty"):
        sheets.frame_from_grid(GIFTS, [])


def test_text_in_a_number_column_names_the_cell_not_the_value():
    grid = [row(text("Month"), text("Expenses"), text("Hack Club Runway (Months)")), row(text("Jan 2026"), text("pending"))]
    with pytest.raises(SheetError, match=r"months\.expenses _row 1") as raised:
        sheets.frame_from_grid(MONTHS, grid)
    assert "pending" not in str(raised.value)


def test_the_declared_tables_match_the_fivetran_columns():
    by_table = {s.table: s for s in sheets.FINANCE_2026_TABLES}
    assert set(by_table) == set(parity.FINANCE_TABLES)
    assert all(s.workbook_env in (sheets.MONTHLY_ACTUALS_SHEET_ENV, sheets.HCB_EXPENSES_SHEET_ENV) for s in by_table.values())
    from scripts.finance_2026_cutover import VIEW_COLUMNS

    for table, columns in VIEW_COLUMNS.items():
        declared = {c.name for c in by_table[table].columns}
        for name, expr in columns:
            if expr in ("_row", "_synced_at") or expr.startswith("NULL"):
                continue
            assert expr == name and name in declared, (table, name)
    assert by_table["major_gifts"].column("amount").kind == sheets.TEXT  # 'TBD' lives there
    assert by_table["hcb_expense_reporting"].column("hcb_revenue_from_grants").kind == NUMBER


# ---------------------------------------------------------------------------
# Google client
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def service_account():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    info = {"type": "service_account", "client_email": "sync@example.iam.gserviceaccount.com", "private_key": pem.decode()}
    return info, key.public_key()


def _unb64(part: str) -> bytes:
    return base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))


def test_service_account_key_as_json_or_base64(service_account):
    info, _ = service_account
    raw = json.dumps(info, indent=2)
    assert sheets.parse_service_account(raw) == info
    assert sheets.parse_service_account(base64.b64encode(raw.encode()).decode() + "\n") == info


def test_assertion_is_a_signed_rs256_jwt_for_the_readonly_scope(service_account):
    info, public = service_account
    token = sheets.service_account_assertion(info, now=1_700_000_000)
    header, claims, signature = token.split(".")
    public.verify(_unb64(signature), f"{header}.{claims}".encode(), padding.PKCS1v15(), hashes.SHA256())
    assert json.loads(_unb64(header)) == {"alg": "RS256", "typ": "JWT"}
    body = json.loads(_unb64(claims))
    assert body["scope"] == "https://www.googleapis.com/auth/spreadsheets.readonly"
    assert body["iss"] == info["client_email"] and body["exp"] - body["iat"] == 3600


@pytest.mark.parametrize(
    "raw, fragment",
    [
        (None, "not set"),
        ("{", "not JSON"),
        ("not base64!", "neither JSON nor base64"),
        ('{"type": "authorized_user"}', "not a service account"),
        (base64.b64encode(b'{"type": "authorized_user"}').decode(), "not a service account"),
    ],
)
def test_bad_service_account_settings(raw, fragment):
    with pytest.raises(SheetError, match=fragment):
        sheets.parse_service_account(raw)


class FakeResponse:
    def __init__(self, status: int, body: dict):
        self.status_code = status
        self._body = body

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def post(self, url, data, timeout):
        self.calls.append(("POST", url, data))
        return self.responses.pop(0)

    def get(self, url, params, headers, timeout):
        self.calls.append(("GET", url, params, headers))
        return self.responses.pop(0)


def test_client_reads_a_named_range_and_retries_rate_limits(service_account):
    info, _ = service_account
    grid = [row(text("Donor")), row(text("Org A"))]
    session = FakeSession(
        [
            FakeResponse(200, {"access_token": "t0k"}),
            FakeResponse(429, {"error": {"message": "slow down"}}),
            FakeResponse(200, {"sheets": [{"data": [{"rowData": grid}]}]}),
        ]
    )
    sleeps = []
    client = sheets.SheetsClient(info, session=session, sleep=sleeps.append)
    assert client.range_grid("WORKBOOK", "Gifts") == grid
    assert len(sleeps) == 1
    method, url, params, headers = session.calls[-1]
    assert url.endswith("/spreadsheets/WORKBOOK") and params["ranges"] == "Gifts"
    assert params["includeGridData"] == "true" and "effectiveFormat/numberFormat/type" in params["fields"]
    assert headers["Authorization"] == "Bearer t0k"


def test_client_reports_googles_reason_on_a_refusal(service_account):
    info, _ = service_account
    session = FakeSession(
        [
            FakeResponse(200, {"access_token": "t0k"}),
            FakeResponse(403, {"error": {"message": "The caller does not have permission"}}),
        ]
    )
    client = sheets.SheetsClient(info, session=session, sleep=lambda _: None)
    with pytest.raises(SheetError, match=r"HTTP 403 \(The caller does not have permission\)"):
        client.range_grid("WORKBOOK", "Gifts")


def test_read_tables_needs_every_workbook_id():
    with pytest.raises(SheetError, match="WB is not set"):
        sheets.read_tables(object(), {"WB": ""}, [GIFTS])
    assert sheets.workbook_ids_from_env({"WB": " id "}, [GIFTS]) == {"WB": "id"}


def test_asset_fails_alone_when_the_service_account_is_missing(monkeypatch):
    from orpheus_engine.defs.finance_sheets.definitions import finance_2026_sheets_sync

    monkeypatch.delenv(sheets.SERVICE_ACCOUNT_ENV, raising=False)
    with pytest.raises(SheetError, match="FINANCE_SHEETS_SERVICE_ACCOUNT_KEY is not set"):
        finance_2026_sheets_sync(dg.build_asset_context())


# ---------------------------------------------------------------------------
# Parity report
# ---------------------------------------------------------------------------


def test_parity_matches_rows_on_row_and_never_prints_values():
    old = [
        {"_row": 1, "_fivetran_synced": "x", "amount": "100", "cash": 1.0, "legacy": None},
        {"_row": 2, "_fivetran_synced": "x", "amount": "SECRET-DONOR", "cash": 2.0, "legacy": None},
        {"_row": 3, "_fivetran_synced": "x", "amount": "7", "cash": 3, "legacy": None},
    ]
    new = [
        {"_row": 1, "_synced_at": "y", "amount": "100", "cash": 1.0 + 1e-12, "notes": None},
        {"_row": 2, "_synced_at": "y", "amount": "OTHER-DONOR", "cash": 2.0, "notes": None},
        {"_row": 4, "_synced_at": "y", "amount": "9", "cash": 4.0, "notes": None},
    ]
    report = parity.compare_table("t", old, new)
    assert not report.ok
    assert report.missing_rows == [3] and report.extra_rows == [4]
    assert report.cell_mismatches == {"amount": [2]}
    assert report.only_old_columns == {"legacy": True} and report.only_new_columns == {"notes": True}
    text_report = "\n".join(report.lines())
    assert "SECRET-DONOR" not in text_report and "OTHER-DONOR" not in text_report
    assert parity.compare_table("t", old[:2], [dict(new[0]), {**new[1], "amount": "SECRET-DONOR"}]).ok


def test_parity_flags_a_type_change_and_a_lost_column():
    assert not parity.values_equal(5, "5")
    assert parity.values_equal(5, 5.0) and parity.values_equal(None, None) and not parity.values_equal(None, 0)
    old = [{"_row": 1, "gone": "has value"}]
    new = [{"_row": 1}]
    assert not parity.compare_table("t", old, new).ok


# ---------------------------------------------------------------------------
# Real Postgres: the write and the cutover
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    with local_postgres.start(tmp_path_factory.mktemp("finance_pg")) as cluster:
        with closing(psycopg2.connect(cluster.dsn())) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                for role in ("fivetran", "hc_warehouse_dagster", DASHBOARD):
                    cur.execute(f'CREATE ROLE "{role}" LOGIN')
                cur.execute("CREATE SCHEMA ops")
        yield cluster


def _connect(pg, autocommit=True):
    conn = psycopg2.connect(pg.dsn())
    conn.autocommit = autocommit
    return closing(conn)


FIN_GRID = {
    "major_gifts": [
        row(*(text(h) for h in ("HCB Owner", "Donation Expected At", "Internal Name", "Legal Name", "Amount", "Received At", "Donor Origin", "Notes"))),
        row(text("Owner"), date(46100, "3/19/2026"), text("Donor A"), {}, num(5000, "$5,000", "CURRENCY"), date(46027, "1/5/2026"), text("US")),
        row(text("Owner"), {}, text("Donor B"), text("Legal B"), text("TBD")),
    ],
    "monthly_finances": [
        row(*(text(h) for h in ("Month", "Expenses", "Revenue - HQ Interest", "Revenue - Other", "Cash - Hack Club",
                                "Cash - Fiscally Sponsored Groups", "Cash - Total", "Hack Club Runway (Months)",
                                "Hack Club Projected 2026 Spend At Current Rate", "Notes"))),
        row(date(46023, "Jan 2026"), num(10.0), num(1.0), num(2.0), num(100.0), num(50.0), num(150.0), num(12.5), num(120.0)),
        row(date(46054, "Feb 2026"), num(11.0)),
    ],
    "hcb_expense_reporting": [
        row(text("Month"), text("HCB Expenses"), text("HCB Revenue From Bank Interest"), text("HCB Revenue From Grants")),
        row(date(46023, "Jan 2026"), num(3.0), num(4.0)),
        row(date(46054, "Feb 2026"), num(5.0), num(6.0), num(7)),
    ],
}


def _frames(grids=FIN_GRID):
    return {s.table: sheets.frame_from_grid(s, grids[s.table]) for s in sheets.FINANCE_2026_TABLES}


def _write(pg, frames, when):
    with _connect(pg, autocommit=False) as conn:
        return warehouse.write_tables(conn, sheets.FINANCE_2026_TABLES, frames, when)


def test_write_creates_typed_tables_replaces_rows_and_grants_the_dashboard(pg):
    first = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
    result = _write(pg, _frames(), first)
    assert result["rows"] == {"major_gifts": 2, "monthly_finances": 2, "hcb_expense_reporting": 2}
    assert sorted(result["granted"]) == sorted(
        [
            f"USAGE ON SCHEMA base_finance_2026 TO {DASHBOARD}",
            f"SELECT ON base_finance_2026.major_gifts TO {DASHBOARD}",
            f"SELECT ON base_finance_2026.monthly_finances TO {DASHBOARD}",
        ]
    )
    with _connect(pg) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT table_name, column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'base_finance_2026' AND column_name IN ('_row', 'amount', 'expenses', '_synced_at')"
        )
        types = {(t, c): d for t, c, d in cur.fetchall()}
        assert types[("major_gifts", "amount")] == "text"
        assert types[("monthly_finances", "expenses")] == "double precision"
        assert types[("hcb_expense_reporting", "_synced_at")] == "timestamp with time zone"
        cur.execute("SELECT _row, amount, received_at FROM base_finance_2026.major_gifts ORDER BY _row")
        assert cur.fetchall() == [(1, "5000", "1/5/2026"), (2, "TBD", None)]
        cur.execute("SELECT has_table_privilege(%s, 'base_finance_2026.hcb_expense_reporting', 'SELECT')", (DASHBOARD,))
        assert cur.fetchone()[0] is False  # only the two tables it could read before

    # Second load: one row fewer, a new header, the same tables (never dropped).
    grids = {k: list(v) for k, v in FIN_GRID.items()}
    grids["major_gifts"] = [
        row(*(text(h) for h in ("HCB Owner", "Donation Expected At", "Internal Name", "Legal Name", "Amount", "Received At", "Donor Origin", "Notes", "Pledge Year"))),
        grids["major_gifts"][1],
    ]
    second = first + timedelta(minutes=15)
    result = _write(pg, _frames(grids), second)
    assert result["rows"]["major_gifts"] == 1 and result["granted"] == []
    with _connect(pg) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*), min(_synced_at), max(pledge_year) FROM base_finance_2026.major_gifts")
        assert cur.fetchone() == (1, second, None)


def test_write_refuses_a_type_change_and_leaves_the_last_load(pg):
    _write(pg, _frames(), datetime(2026, 12, 14, 13, 0, tzinfo=timezone.utc))
    with _connect(pg) as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS base_finance_2026.type_probe (_row bigint)")
    spec = SheetTable("major_gifts", "WB", "R", (Column("amount", NUMBER),))
    frame = pl.DataFrame({"_row": [1], "amount": [1.0]})
    with _connect(pg, autocommit=False) as conn:
        with pytest.raises(SheetError, match="amount is text"):
            warehouse.write_tables(conn, [spec], {"major_gifts": frame}, datetime.now(timezone.utc))
    with _connect(pg) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM base_finance_2026.major_gifts")
        assert cur.fetchone()[0] == 2


def _make_fivetran_tables(cur):
    cur.execute("DROP SCHEMA IF EXISTS finance_2026 CASCADE")
    cur.execute("CREATE SCHEMA finance_2026 AUTHORIZATION fivetran")
    cur.execute(f'GRANT USAGE ON SCHEMA finance_2026 TO "{DASHBOARD}"')
    cur.execute("SET ROLE fivetran")
    cur.execute(
        "CREATE TABLE finance_2026.major_gifts (_row bigint PRIMARY KEY, _fivetran_synced timestamptz, legal_name varchar, "
        "amount varchar, internal_name varchar, donor_origin varchar, leadership_flagged_donation_at varchar, received_at varchar, "
        "hcb_owner varchar, donation_committed_at varchar, donation_expected_at varchar, notes varchar, _row_hash bytea, _row_hash_at timestamptz)"
    )
    cur.execute(
        "INSERT INTO finance_2026.major_gifts (_row, _fivetran_synced, legal_name, amount, internal_name, donor_origin, received_at, hcb_owner, donation_expected_at) "
        "VALUES (1, now(), NULL, '5000', 'Donor A', 'US', '1/5/2026', 'Owner', '3/19/2026'), (2, now(), 'Legal B', 'TBD', 'Donor B', NULL, NULL, 'Owner', NULL)"
    )
    cur.execute(
        "CREATE TABLE finance_2026.monthly_finances (_row bigint PRIMARY KEY, _fivetran_synced timestamptz, month varchar, "
        "cash_hack_club float8, expenses float8, cash_fiscally_sponsored_groups float8, hack_club_runway_months_ float8, "
        "hack_club_projected_2026_spend_at_current_rate float8, revenue_other float8, cash_total float8, revenue_hq_interest float8)"
    )
    cur.execute(
        "INSERT INTO finance_2026.monthly_finances VALUES (1, now(), 'Jan 2026', 100, 10, 50, 12.5, 120, 2, 150, 1), "
        "(2, now(), 'Feb 2026', NULL, 11, NULL, NULL, NULL, NULL, NULL, NULL)"
    )
    cur.execute(
        "CREATE TABLE finance_2026.hcb_expense_reporting (_row bigint PRIMARY KEY, _fivetran_synced timestamptz, month varchar, "
        "hcb_expenses float8, hcb_revenue_from_bank_interest float8, hcb_revenue_from_grants integer)"
    )
    cur.execute("INSERT INTO finance_2026.hcb_expense_reporting VALUES (1, now(), 'Jan 2026', 3, 4, NULL), (2, now(), 'Feb 2026', 5, 6, 7)")
    cur.execute(f'GRANT SELECT ON finance_2026.major_gifts, finance_2026.monthly_finances TO "{DASHBOARD}"')
    cur.execute("RESET ROLE")


def test_cutover_keeps_the_old_queries_working_then_rolls_back_and_drops(pg):
    from scripts import finance_2026_cutover as cutover

    _write(pg, _frames(), datetime(2026, 12, 14, 14, 0, tzinfo=timezone.utc))
    with _connect(pg) as conn, conn.cursor() as cur:
        _make_fivetran_tables(cur)
        # Before: the new tables equal Fivetran's, cell by cell.
        lines, ok = cutover.parity(cur)
        assert ok, lines
        assert any("leadership_flagged_donation_at (all NULL, ignored)" in line for line in lines)
        # The dashboard's own queries, verbatim in shape, before the cutover.
        dashboard_sql = [
            "SELECT internal_name AS donor, amount, received_at, leadership_flagged_donation_at, donation_expected_at, "
            "donor_origin AS country FROM finance_2026.major_gifts WHERE NULLIF(BTRIM(internal_name), '') IS NOT NULL "
            "AND NULLIF(BTRIM(amount::text), '') IS NOT NULL ORDER BY _row",
            "SELECT month, cash_hack_club, hack_club_runway_months_ FROM finance_2026.monthly_finances "
            "WHERE cash_hack_club IS NOT NULL ORDER BY _row DESC LIMIT 1",
            "SELECT hack_club_projected_2026_spend_at_current_rate FROM finance_2026.monthly_finances "
            "WHERE hack_club_projected_2026_spend_at_current_rate IS NOT NULL ORDER BY _row LIMIT 1",
        ]

        def as_dashboard():
            out = []
            cur.execute(f'SET ROLE "{DASHBOARD}"')
            try:
                for sql in dashboard_sql:
                    cur.execute(sql)
                    out.append(cur.fetchall())
            finally:
                cur.execute("RESET ROLE")
            return out

        before = as_dashboard()
        assert cutover.check(cur)  # not cut over yet: fails

        cur.execute(cutover.render_cutover_sql())
        assert cutover.check(cur) == []
        assert as_dashboard() == before
        cur.execute("SELECT rolcanlogin FROM pg_roles WHERE rolname = 'fivetran'")
        assert cur.fetchone()[0] is False
        cur.execute("SELECT count(*) FROM ops.finance_2026_fivetran_major_gifts")
        assert cur.fetchone()[0] == 2
        cur.execute("SELECT has_table_privilege(%s, 'ops.finance_2026_fivetran_major_gifts', 'SELECT')", (DASHBOARD,))
        assert cur.fetchone()[0] is False
        lines, ok = cutover.parity(cur)
        assert ok and any("already holds views" in line for line in lines)

        # The sync keeps running under the views: rows replaced, a column added.
        grids = {k: list(v) for k, v in FIN_GRID.items()}
        grids["major_gifts"] = [
            row(*(text(h) for h in ("HCB Owner", "Donation Expected At", "Internal Name", "Legal Name", "Amount", "Received At", "Donor Origin", "Notes", "Pledge Year"))),
            FIN_GRID["major_gifts"][1],
        ]
        _write(pg, _frames(grids), datetime(2026, 12, 14, 14, 15, tzinfo=timezone.utc))
        cur.execute("SELECT count(*), max(_fivetran_synced) FROM finance_2026.major_gifts")
        assert cur.fetchone() == (1, datetime(2026, 12, 14, 14, 15, tzinfo=timezone.utc))
        assert cutover.check(cur) == []

        # A second cutover refuses and changes nothing.
        with pytest.raises(psycopg2.Error, match="already ran"):
            cur.execute(cutover.render_cutover_sql())
        cur.execute("ROLLBACK")

        cur.execute(cutover.render_rollback_sql())
        cur.execute("SELECT c.relkind::text, pg_get_userbyid(c.relowner) FROM pg_class c WHERE c.oid = 'finance_2026.major_gifts'::regclass")
        assert cur.fetchone() == ("r", "fivetran")
        cur.execute("SELECT rolcanlogin FROM pg_roles WHERE rolname = 'fivetran'")
        assert cur.fetchone()[0] is True
        assert as_dashboard() == before

        cur.execute(cutover.render_cutover_sql())
        cur.execute(cutover.render_drop_sql())
        cur.execute("SELECT to_regnamespace('finance_2026'), to_regclass('ops.finance_2026_fivetran_major_gifts')")
        assert cur.fetchone() == (None, None)
        cur.execute("SELECT count(*) FROM base_finance_2026.major_gifts")
        assert cur.fetchone()[0] == 1


# ---------------------------------------------------------------------------
# Wiring: Dagster job, schedule, dbt sources
# ---------------------------------------------------------------------------


def test_own_job_and_schedule_start_on_deploy_and_stay_out_of_other_jobs():
    import orpheus_engine.definitions as defs_mod
    from orpheus_engine import schedules

    defs = defs_mod.defs
    graph = defs.resolve_asset_graph()
    key = dg.AssetKey("finance_2026_sheets_sync")
    job = defs.resolve_job_def("materialize_finance_sheets_job")
    assert set(schedules.FINANCE_SHEETS_SELECTION.resolve(graph)) == {key}
    assert job.tags["dagster/max_retries"] == "0" and job.tags["orpheus/serial-job"] == job.name
    for other in defs.jobs:
        if other.name != job.name and hasattr(other, "selection") and other.selection is not None:
            assert key not in other.selection.resolve(graph, allow_missing=True), other.name
    schedule = defs.resolve_schedule_def("finance_sheets_15min_schedule")
    assert schedule.cron_schedule == "7,22,37,52 * * * *"
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING


def test_dbt_sources_read_base_finance_2026_and_point_at_the_sync():
    from pathlib import Path

    path = Path(__file__).resolve().parents[1] / "orpheus_engine_dbt" / "models" / "sources" / "finance_2026.yml"
    (source,) = yaml.safe_load(path.read_text())["sources"]
    assert source["schema"] == "base_finance_2026" and source["meta"] == {"warehouse_docs": True}
    assert {t["name"] for t in source["tables"]} == set(parity.FINANCE_TABLES)
    for table in source["tables"]:
        assert table["meta"] == {"dagster": {"asset_key": ["finance_2026_sheets_sync"]}}
        names = [c["name"] for c in table["columns"]]
        spec = next(s for s in sheets.FINANCE_2026_TABLES if s.table == table["name"])
        assert names == ["_row", *[c.name for c in spec.columns], "_synced_at"], table["name"]
