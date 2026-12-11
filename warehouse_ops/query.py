"""Read-only SQL against the warehouse, for ``POST /api/ops/warehouse/query``.

The query never runs as ``hc_warehouse_ops``. It runs as a second login,
``hc_warehouse_ops_query`` (``WAREHOUSE_OPS_QUERY_DATABASE_URL``), which reads
like warehouse-mcp's login and writes nothing. The layers, outermost first:

1. ``validate_sql`` (``sql_guard``, warehouse-mcp's check): one statement, no
   transaction control, no ``DO``, no write or DDL keyword, no function that
   sleeps, signals, runs text as SQL or touches files.
2. The login is checked on every request: not the ops login, not a superuser,
   no ``BYPASSRLS``, no ``pg_write_all_data``. A wrongly copied URL fails closed.
3. A ``READ ONLY`` transaction (also the session default), always rolled back,
   on a connection opened for this request and closed after it.
4. ``DECLARE CURSOR``: PostgreSQL accepts only a plain query there, never a
   data-modifying ``WITH``. Rows stream in batches, so a big result never sits
   in memory, and stop at ``max_rows`` or ``MAX_RESULT_BYTES``.
5. ``statement_timeout`` per request, and the login's own role settings.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from datetime import date, datetime, time as dt_time, timedelta
from decimal import Decimal
from typing import Any, Callable

import psycopg2
from psycopg2 import errors

from . import operations as ops
from .schema import OPS_ROLE, QUERY_ROLE
from .sql_guard import SQLValidationError, validate_sql

MAX_SQL_CHARS = 100_000
DEFAULT_MAX_ROWS = 1_000
MAX_ROWS = 10_000
DEFAULT_TIMEOUT_SECONDS = 30
# The client waits 120 s; leave room to answer before it gives up.
MAX_TIMEOUT_SECONDS = 110
# The rows' JSON, about what the response body holds.
MAX_RESULT_BYTES = 10_000_000
FETCH_BATCH = 500
CURSOR_NAME = "warehouse_ops_query"


class QueryError(ops.OpsInputError):
    """The query itself failed (syntax, privilege, timeout).

    The message goes back to the caller, who sent the SQL. It can quote a value
    (``invalid input syntax for type integer: "…"``), so the audit row keeps
    only the SQLSTATE.
    """

    def __init__(self, message: str, sqlstate: str | None):
        super().__init__(message)
        self.sqlstate = sqlstate


class QueryUnavailable(Exception):
    """The query login is not set up, or is not the read-only login it must be."""


def sql_input(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ops.OpsInputError("sql is required: one read-only SELECT")
    if len(value) > MAX_SQL_CHARS:
        raise ops.OpsInputError(f"sql is over {MAX_SQL_CHARS} characters")
    if "\x00" in value:
        raise ops.OpsInputError("sql must not contain a NUL character")
    try:
        validate_sql(value)
    except SQLValidationError as exc:
        raise ops.OpsInputError(f"{exc}. Only one read-only SELECT per call") from None
    return value


def sql_fingerprint(sql: str) -> str:
    """For the audit row: matches a query to the server's log without storing its text."""
    return hashlib.sha256(sql.encode("utf-8")).hexdigest()


def tagged_sql(sql: str, request_id: str, key_id: int) -> str:
    """Prefix a comment so the Postgres log line names the request and the key.

    Both parts are generated here (a UUID and an integer), so nothing the caller
    sent goes into the comment. The result is checked again before it runs.
    """
    tagged = f"/* warehouse-ops {uuid.UUID(request_id)} key:{int(key_id)} */ {sql}"
    validate_sql(tagged)
    return tagged


def _value(value: Any) -> Any:
    # Exact numbers stay exact: numeric comes back as a string.
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    if isinstance(value, (datetime, date, dt_time)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, list):
        return [_value(v) for v in value]
    if isinstance(value, (str, int, float, bool, dict)) or value is None:
        return value
    return str(value)


def check_login(cur: Any) -> None:
    """Refuse to run on any login but a limited reader."""
    cur.execute(
        "SELECT current_user, rolsuper, rolbypassrls, "
        "pg_has_role(current_user, 'pg_write_all_data', 'USAGE') "
        "FROM pg_roles WHERE rolname = current_user"
    )
    user, superuser, bypass, write_all = cur.fetchone()
    if user == OPS_ROLE:
        raise QueryUnavailable(
            f"WAREHOUSE_OPS_QUERY_DATABASE_URL is the {OPS_ROLE} login; it must be {QUERY_ROLE}"
        )
    if superuser or bypass or write_all:
        raise QueryUnavailable(
            "WAREHOUSE_OPS_QUERY_DATABASE_URL is a login that can write or bypass row security; "
            f"it must be {QUERY_ROLE}"
        )


def connect(url: str, app_name: str, timeout_seconds: int) -> Any:
    return psycopg2.connect(
        url,
        application_name=app_name[:63],
        options=(
            "-c default_transaction_read_only=on "
            f"-c statement_timeout={int(timeout_seconds) * 1000} "
            "-c lock_timeout=10000 -c idle_in_transaction_session_timeout=60000"
        ),
        connect_timeout=10,
    )


def _type_names(cur: Any, oids: list[int]) -> dict[int, str]:
    cur.execute("SELECT oid::int, format_type(oid, NULL) FROM pg_type WHERE oid = ANY(%s)", (oids,))
    return dict(cur.fetchall())


QUERY_CANCELED = "57014"


def _timed_out(timeout_seconds: int) -> QueryError:
    return QueryError(
        f"the query ran past its {timeout_seconds} s timeout and was cancelled; "
        "add a LIMIT or a narrower WHERE, or raise timeout_seconds (up to "
        f"{MAX_TIMEOUT_SECONDS})", QUERY_CANCELED,
    )


class _Deadline:
    """One time budget for the whole query, not per statement.

    The rows come through several statements (DECLARE, then one FETCH per
    batch), and statement_timeout starts again for each. So before each one
    the remaining budget is set as that statement's timeout, in the same
    transaction (SET LOCAL), and nothing runs once the budget is spent.
    """

    def __init__(self, conn: Any, timeout_seconds: int, started: float):
        self.conn = conn
        self.timeout_seconds = timeout_seconds
        self.ends = started + timeout_seconds

    def arm(self) -> None:
        remaining_ms = int((self.ends - time.monotonic()) * 1000)
        if remaining_ms <= 0:
            raise _timed_out(self.timeout_seconds)
        with self.conn.cursor() as cur:
            # An int from the clock, never caller input. 0 would mean no limit.
            cur.execute(f"SET LOCAL statement_timeout = {max(1, remaining_ms)}")


def _failure(exc: psycopg2.Error, timeout_seconds: int) -> Exception:
    if isinstance(exc, errors.QueryCanceled):
        return _timed_out(timeout_seconds)
    if exc.pgcode is None or exc.pgcode.startswith("08") or exc.pgcode in {"57P01", "57P02", "57P03"}:
        return QueryUnavailable("lost the connection to the warehouse; try again")
    diag = getattr(exc, "diag", None)
    primary = (getattr(diag, "message_primary", None) or str(exc).splitlines()[0]).strip()
    hint = getattr(diag, "message_hint", None)
    message = f"the query failed ({exc.pgcode}): {primary}"
    if hint:
        message += f" HINT: {hint.strip()}"
    return QueryError(message[:2000], exc.pgcode)


def run_query(
    connect_fn: Callable[[], Any],
    sql: str,
    *,
    max_rows: int = DEFAULT_MAX_ROWS,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    max_bytes: int = MAX_RESULT_BYTES,
) -> dict[str, Any]:
    """Run one validated SELECT and return ``{columns, rows, row_count, truncated, …}``."""
    validate_sql(sql)
    started = time.monotonic()
    try:
        conn = connect_fn()
    except psycopg2.OperationalError:
        raise QueryUnavailable("could not connect to the warehouse as the query login") from None
    try:
        rows: list[list[Any]] = []
        size = 0
        truncated: str | None = None
        description: Any = None
        try:
            with conn.cursor() as cur:
                # The first statement of the transaction, so it applies to all of it.
                cur.execute("SET TRANSACTION READ ONLY")
                check_login(cur)
            deadline = _Deadline(conn, timeout_seconds, started)
            with conn.cursor(name=CURSOR_NAME, withhold=False) as cur:
                cur.itersize = FETCH_BATCH
                deadline.arm()
                cur.execute(sql)
                while True:
                    deadline.arm()
                    batch = cur.fetchmany(min(FETCH_BATCH, max_rows + 1 - len(rows)))
                    if description is None:
                        description = cur.description
                    if not batch:
                        break
                    for raw in batch:
                        if len(rows) >= max_rows:
                            truncated = "max_rows"
                            break
                        row = [_value(v) for v in raw]
                        size += len(json.dumps(row, default=str)) + 1
                        if size > max_bytes:
                            truncated = "max_bytes"
                            break
                        rows.append(row)
                    if truncated:
                        break
        except psycopg2.Error as exc:
            raise _failure(exc, timeout_seconds) from None
        columns = []
        if description:
            with conn.cursor() as cur:
                names = _type_names(cur, sorted({d.type_code for d in description}))
            columns = [{"name": d.name, "type": names.get(d.type_code, str(d.type_code))}
                       for d in description]
        return {
            "columns": columns,
            "rows": rows,
            "row_count": len(rows),
            "truncated": truncated is not None,
            "truncated_reason": truncated,
            "max_rows": max_rows,
            "duration_ms": int((time.monotonic() - started) * 1000),
        }
    finally:
        try:
            conn.rollback()
        except Exception:
            pass
        conn.close()
