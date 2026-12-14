"""Read the finance team's 2026 Google Sheets into Polars frames.

The finance team keeps three ranges for the warehouse, each a *named range* in
its workbook (the same ranges the Fivetran connector synced until 2026-12):

==========================  ===========================  ==============================
table                       workbook (env var)           named range
==========================  ===========================  ==============================
``major_gifts``             Monthly Actuals              ``_2026MajorGifts``
``monthly_finances``        Monthly Actuals              ``_2026MonthlyFinances``
``hcb_expense_reporting``   HCB Expense Reporting        ``MonthlyHCBExpenses``
==========================  ===========================  ==============================

The workbook IDs come from the environment (``FINANCE_2026_MONTHLY_ACTUALS_SHEET_ID``,
``FINANCE_2026_HCB_EXPENSES_SHEET_ID``), never the code: this repository is public.
The service account in ``FINANCE_SHEETS_SERVICE_ACCOUNT_KEY`` (its JSON
key, as is or base64-encoded on one line) has Viewer access to both workbooks
and nothing else.

The first row of a named range is its header. Each header becomes a column name
the way Fivetran named them (lower case, every run of other characters becomes
``_``: "Hack Club Runway (Months)" is ``hack_club_runway_months_``), so the
tables keep Fivetran's column names. ``_row`` is the row's position under the
header (1 = the first row below it), as Fivetran's ``_row`` was. A row whose
cells are all blank is left out.

Cells keep what Fivetran stored, checked cell by cell against its tables on
2026-12-14:

- a *text* column holds each cell as text: a date-formatted cell as it is
  displayed ("1/5/2026", "Jan 2026"), a number as the bare number ("25000",
  "1234.5", without the currency format), text as typed;
- a *number* column holds the cell's number (double precision). Text in it that
  is a number once ``$``, commas and spaces are removed is read as that number;
  any other text, an error or a TRUE/FALSE fails the sync (naming the table,
  column and ``_row``, never the value) rather than load a wrong figure;
- a blank cell is NULL.

A declared column the header no longer has fails the sync, unless it is
optional. A header the declaration does not know becomes an extra text column,
so the table keeps everything in the range. Columns without a header are not
read.
"""

from __future__ import annotations

import base64
import json
import math
import re
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Mapping, Sequence

import polars as pl
import requests

SERVICE_ACCOUNT_ENV = "FINANCE_SHEETS_SERVICE_ACCOUNT_KEY"
MONTHLY_ACTUALS_SHEET_ENV = "FINANCE_2026_MONTHLY_ACTUALS_SHEET_ID"
HCB_EXPENSES_SHEET_ENV = "FINANCE_2026_HCB_EXPENSES_SHEET_ID"

SHEETS_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
TOKEN_URL = "https://oauth2.googleapis.com/token"
SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets"
HTTP_TIMEOUT_SECONDS = 60
# 429 and 5xx: Google's documented "retry with backoff" answers.
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
MAX_ATTEMPTS = 5

TEXT = "text"
NUMBER = "number"
# Sheets number-format types whose cells Fivetran stored as the displayed text.
DATE_FORMAT_TYPES = frozenset({"DATE", "TIME", "DATE_TIME"})

ROW_COLUMN = "_row"
SYNCED_AT_COLUMN = "_synced_at"

_NUMBER_TEXT = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?")
_NUMBER_TEXT_STRIP = re.compile(r"[$,\s]")


@dataclass(frozen=True)
class Column:
    name: str
    kind: str = TEXT  # TEXT | NUMBER
    optional: bool = False


@dataclass(frozen=True)
class SheetTable:
    table: str
    workbook_env: str
    named_range: str
    columns: tuple[Column, ...]
    description: str = ""

    def column(self, name: str) -> Column | None:
        return next((c for c in self.columns if c.name == name), None)


def _numbers(*names: str) -> tuple[Column, ...]:
    return tuple(Column(n, NUMBER) for n in names)


FINANCE_2026_TABLES: tuple[SheetTable, ...] = (
    SheetTable(
        table="major_gifts",
        workbook_env=MONTHLY_ACTUALS_SHEET_ENV,
        named_range="_2026MajorGifts",
        description="Major gifts and pledges, one row per gift (Monthly Actuals workbook).",
        columns=(
            Column("hcb_owner"),
            Column("donation_expected_at"),
            Column("internal_name"),
            Column("legal_name"),
            # Text, as in the Fivetran table: the sheet holds "TBD" and the like.
            Column("amount"),
            Column("received_at"),
            Column("donor_origin"),
            Column("notes", optional=True),
        ),
    ),
    SheetTable(
        table="monthly_finances",
        workbook_env=MONTHLY_ACTUALS_SHEET_ENV,
        named_range="_2026MonthlyFinances",
        description="Expenses, other revenue, HQ interest, cash and runway per month (Monthly Actuals workbook).",
        columns=(
            Column("month"),
            *_numbers(
                "expenses",
                "revenue_hq_interest",
                "revenue_other",
                "cash_hack_club",
                "cash_fiscally_sponsored_groups",
                "cash_total",
                "hack_club_runway_months_",
                "hack_club_projected_2026_spend_at_current_rate",
            ),
            Column("notes", optional=True),
        ),
    ),
    SheetTable(
        table="hcb_expense_reporting",
        workbook_env=HCB_EXPENSES_SHEET_ENV,
        named_range="MonthlyHCBExpenses",
        description="HCB expenses, bank interest and grant revenue per month (HCB Expense Reporting workbook).",
        columns=(
            Column("month"),
            *_numbers("hcb_expenses", "hcb_revenue_from_bank_interest", "hcb_revenue_from_grants"),
        ),
    ),
)


class SheetError(RuntimeError):
    """The sheet cannot be loaded as declared. The message never holds a cell value."""


# ---------------------------------------------------------------------------
# Header and cell rules
# ---------------------------------------------------------------------------


def column_name(header: str) -> str:
    """A header as a column name, the way Fivetran named Google Sheets columns."""
    name = re.sub(r"[^a-z0-9]+", "_", header.strip().lower()).lstrip("_")
    if name and name[0].isdigit():
        name = f"_{name}"
    return name


def number_text(value: float) -> str:
    """A number cell in a text column: the bare number, as Fivetran stored it."""
    number = float(value)
    if number.is_integer() and abs(number) < 2**53:
        return str(int(number))
    return repr(number)


def _number_format_type(cell: Mapping[str, Any]) -> str | None:
    return ((cell.get("effectiveFormat") or {}).get("numberFormat") or {}).get("type")


def text_value(cell: Mapping[str, Any] | None) -> str | None:
    if not cell:
        return None
    value = cell.get("effectiveValue")
    if not value:
        return None
    if "numberValue" in value:
        if _number_format_type(cell) in DATE_FORMAT_TYPES:
            return cell.get("formattedValue") or None
        return number_text(value["numberValue"])
    if "stringValue" in value:
        return value["stringValue"] or None
    # TRUE/FALSE and errors (#REF!): what the sheet shows.
    return cell.get("formattedValue") or None


def number_value(cell: Mapping[str, Any] | None, where: str) -> float | None:
    if not cell:
        return None
    value = cell.get("effectiveValue")
    if not value:
        return None
    if "numberValue" in value:
        number = float(value["numberValue"])
        if not math.isfinite(number):
            raise SheetError(f"{where}: the cell is not a finite number")
        return number
    if "stringValue" in value:
        text = _NUMBER_TEXT_STRIP.sub("", value["stringValue"])
        if not text:
            return None
        if _NUMBER_TEXT.fullmatch(text):
            return float(text)
        raise SheetError(
            f"{where}: text that is not a number ({len(value['stringValue'])} characters) "
            "in a number column; fix the cell or declare the column as text"
        )
    kind = "an error" if "errorValue" in value else "TRUE/FALSE"
    raise SheetError(f"{where}: the cell holds {kind}, not a number")


# ---------------------------------------------------------------------------
# Grid -> frame
# ---------------------------------------------------------------------------


def _row_cells(row_data: Sequence[Mapping[str, Any]], index: int) -> list[Mapping[str, Any]]:
    if index >= len(row_data):
        return []
    return list((row_data[index] or {}).get("values") or [])


def frame_from_grid(spec: SheetTable, row_data: Sequence[Mapping[str, Any]]) -> pl.DataFrame:
    """The named range's grid (header row first) as a frame: ``_row``, the declared
    columns in declared order, then any extra columns in sheet order."""
    if not row_data:
        raise SheetError(f"{spec.table}: named range {spec.named_range} is empty (no header row)")

    header_cells = _row_cells(row_data, 0)
    positions: dict[str, int] = {}
    for position, cell in enumerate(header_cells):
        header = text_value(cell)
        if header is None or not header.strip():
            continue
        name = column_name(header)
        if not name:
            raise SheetError(f"{spec.table}: header in range column {position + 1} has no letters or digits")
        if name in positions:
            raise SheetError(f"{spec.table}: two headers become column {name!r}")
        positions[name] = position

    missing = [c.name for c in spec.columns if not c.optional and c.name not in positions]
    if missing:
        raise SheetError(
            f"{spec.table}: the header of {spec.named_range} has no column(s) {missing}; "
            f"it has {sorted(positions)}"
        )

    columns = [c for c in spec.columns] + [
        Column(name) for name in sorted(positions, key=positions.get) if spec.column(name) is None
    ]
    data: dict[str, list[Any]] = {ROW_COLUMN: []}
    for column in columns:
        data[column.name] = []

    for index in range(1, len(row_data)):
        cells = _row_cells(row_data, index)
        values: dict[str, Any] = {}
        for column in columns:
            position = positions.get(column.name)
            cell = cells[position] if position is not None and position < len(cells) else None
            if column.kind == NUMBER:
                values[column.name] = number_value(cell, f"{spec.table}.{column.name} _row {index}")
            else:
                values[column.name] = text_value(cell)
        if all(v is None for v in values.values()):
            continue
        data[ROW_COLUMN].append(index)
        for name, value in values.items():
            data[name].append(value)

    schema = {ROW_COLUMN: pl.Int64}
    schema.update({c.name: pl.Float64 if c.kind == NUMBER else pl.Utf8 for c in columns})
    return pl.DataFrame(data, schema=schema)


def frame_columns(spec: SheetTable, frame: pl.DataFrame) -> list[Column]:
    """The frame's data columns with their kinds (declared, then extra text columns)."""
    return [spec.column(name) or Column(name) for name in frame.columns if name != ROW_COLUMN]


# ---------------------------------------------------------------------------
# Google API
# ---------------------------------------------------------------------------


def _b64(data: bytes) -> bytes:
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def service_account_assertion(info: Mapping[str, Any], now: int | None = None) -> str:
    """A signed JWT for Google's OAuth token endpoint (RFC 7523 bearer grant)."""
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import padding

    issued = int(time.time()) if now is None else now
    header = _b64(json.dumps({"alg": "RS256", "typ": "JWT"}).encode())
    claims = _b64(
        json.dumps(
            {
                "iss": info["client_email"],
                "scope": SHEETS_SCOPE,
                "aud": info.get("token_uri") or TOKEN_URL,
                "iat": issued,
                "exp": issued + 3600,
            }
        ).encode()
    )
    key = serialization.load_pem_private_key(info["private_key"].encode(), password=None)
    signature = _b64(key.sign(header + b"." + claims, padding.PKCS1v15(), hashes.SHA256()))
    return (header + b"." + claims + b"." + signature).decode()


def parse_service_account(raw: str | None) -> dict[str, Any]:
    """The service account key: its JSON, or that JSON base64-encoded (one line,
    which survives an env file and Coolify's variable editor unchanged)."""
    if not raw or not raw.strip():
        raise SheetError(f"{SERVICE_ACCOUNT_ENV} is not set")
    key_text = raw.strip()
    if not key_text.startswith("{"):
        try:
            key_text = base64.b64decode(key_text, validate=True).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            raise SheetError(f"{SERVICE_ACCOUNT_ENV} is neither JSON nor base64-encoded JSON") from None
    try:
        info = json.loads(key_text)
    except json.JSONDecodeError:
        raise SheetError(f"{SERVICE_ACCOUNT_ENV} is not JSON (expected the service account's key file)") from None
    if info.get("type") != "service_account" or not info.get("client_email") or not info.get("private_key"):
        raise SheetError(f"{SERVICE_ACCOUNT_ENV} is not a service account key")
    return info


def _request(send: Callable[[], requests.Response], what: str, sleep: Callable[[float], None]) -> requests.Response:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        response = send()
        if response.status_code not in RETRY_STATUSES or attempt == MAX_ATTEMPTS:
            break
        sleep(min(30.0, 2.0**attempt))
    if response.status_code >= 400:
        # Google's error message names the problem (not shared, API off); no secrets in it.
        try:
            message = response.json().get("error", {})
            message = message.get("message") if isinstance(message, dict) else message
        except ValueError:
            message = None
        raise SheetError(f"{what}: HTTP {response.status_code}{f' ({message})' if message else ''}")
    return response


class SheetsClient:
    def __init__(
        self,
        service_account: Mapping[str, Any],
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self._info = dict(service_account)
        self._session = session or requests.Session()
        self._sleep = sleep
        self._token: str | None = None

    @property
    def client_email(self) -> str:
        return self._info["client_email"]

    def _access_token(self) -> str:
        if self._token is None:
            assertion = service_account_assertion(self._info)
            response = _request(
                lambda: self._session.post(
                    self._info.get("token_uri") or TOKEN_URL,
                    data={"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion},
                    timeout=HTTP_TIMEOUT_SECONDS,
                ),
                "Google token request",
                self._sleep,
            )
            self._token = response.json()["access_token"]
        return self._token

    def range_grid(self, spreadsheet_id: str, named_range: str) -> list[Mapping[str, Any]]:
        """The rows of a named range with each cell's value, displayed text and number format."""
        response = _request(
            lambda: self._session.get(
                f"{SHEETS_API}/{spreadsheet_id}",
                params={
                    "ranges": named_range,
                    "includeGridData": "true",
                    "fields": (
                        "sheets(data(startRow,startColumn,rowData(values("
                        "formattedValue,effectiveValue,effectiveFormat/numberFormat/type))))"
                    ),
                },
                headers={"Authorization": f"Bearer {self._access_token()}"},
                timeout=HTTP_TIMEOUT_SECONDS,
            ),
            f"reading named range {named_range}",
            self._sleep,
        )
        sheets = response.json().get("sheets") or []
        data = [d for s in sheets for d in (s.get("data") or [])]
        if len(data) != 1:
            raise SheetError(f"named range {named_range}: expected one grid, got {len(data)}")
        return list(data[0].get("rowData") or [])


def read_tables(
    client: SheetsClient,
    workbook_ids: Mapping[str, str],
    tables: Iterable[SheetTable] = FINANCE_2026_TABLES,
) -> dict[str, pl.DataFrame]:
    """Every table's frame. Reads all of them before returning, so a bad range
    fails the run before anything is written."""
    frames: dict[str, pl.DataFrame] = {}
    for spec in tables:
        workbook = workbook_ids.get(spec.workbook_env)
        if not workbook:
            raise SheetError(f"{spec.workbook_env} is not set")
        frames[spec.table] = frame_from_grid(spec, client.range_grid(workbook, spec.named_range))
    return frames


def workbook_ids_from_env(environ: Mapping[str, str], tables: Iterable[SheetTable] = FINANCE_2026_TABLES) -> dict[str, str]:
    return {spec.workbook_env: environ.get(spec.workbook_env, "").strip() for spec in tables}
