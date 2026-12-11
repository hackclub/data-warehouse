"""Regression tests for the incremental ``filterByFormula`` used by ``airtable_sync``.

Airtable returns BLANK from ``LAST_MODIFIED_TIME()`` for a record nobody has edited since it
was created. ``IS_AFTER(BLANK, x)`` is an ERROR, ``OR`` propagates an ERROR even when another
argument is TRUE, and ``filterByFormula`` drops every record whose formula is an ERROR. The old
formula ``OR(IS_AFTER(LAST_MODIFIED_TIME(), x), IS_AFTER(CREATED_TIME(), x))`` therefore hid
every new, never-edited record from incremental syncs until the daily reconcile (seen live on
2026-12-11: a new Users record created at 13:12 UTC was skipped by the 13:22, 14:22 and 15:22
UTC runs). These semantics were checked against the live Airtable API.

``AirtableFormula`` below evaluates the small formula subset the sync uses with those
BLANK/ERROR rules, so the tests fail if the formula ever loses its blank guard again.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg2
import pytest

from orpheus_engine.defs.airtable_sync import build_incremental_formula
from orpheus_engine_tests.test_airtable_sync import FakeDualWriteClient, _n, _wh
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)


class _Error:
    """Airtable #ERROR! value."""


ERROR = _Error()
BLANK = None

_TOKEN = re.compile(r"\s*(?:(?P<str>'[^']*')|(?P<name>[A-Z_]+)|(?P<punct>[(),]))")


def _truthy(value: Any) -> bool:
    return value is not BLANK and value is not ERROR and value is not False and value != "" and value != 0


class AirtableFormula:
    """Tiny evaluator for the functions in ``build_incremental_formula``, with Airtable's
    BLANK and ERROR propagation (verified against the live API on 2026-12-11)."""

    def __init__(self, formula: str):
        self.tokens: list[tuple[str, str]] = []
        pos = 0
        while pos < len(formula):
            m = _TOKEN.match(formula, pos)
            if not m or m.end() == pos:
                if formula[pos:].strip() == "":
                    break
                raise ValueError(f"unsupported formula syntax at {formula[pos:]!r}")
            kind = m.lastgroup
            self.tokens.append((kind, m.group(kind)))
            pos = m.end()
        self.ast, rest = self._parse(0)
        if rest != len(self.tokens):
            raise ValueError("trailing tokens in formula")

    def _parse(self, i: int) -> tuple[Any, int]:
        kind, text = self.tokens[i]
        if kind == "str":
            return ("str", text[1:-1]), i + 1
        if kind != "name" or self.tokens[i + 1] != ("punct", "("):
            raise ValueError(f"unexpected token {text!r}")
        args: list[Any] = []
        i += 2
        if self.tokens[i] == ("punct", ")"):
            return ("call", text, args), i + 1
        while True:
            node, i = self._parse(i)
            args.append(node)
            if self.tokens[i] == ("punct", ","):
                i += 1
                continue
            if self.tokens[i] == ("punct", ")"):
                return ("call", text, args), i + 1
            raise ValueError("expected , or )")

    def evaluate(self, record: dict[str, Any]) -> Any:
        return self._eval(self.ast, record)

    def matches(self, record: dict[str, Any]) -> bool:
        """``filterByFormula`` keeps a record only when the formula is truthy (never on ERROR)."""
        return _truthy(self.evaluate(record))

    def _eval(self, node: Any, rec: dict[str, Any]) -> Any:
        if node[0] == "str":
            return node[1]
        _, name, args = node
        if name == "CREATED_TIME":
            return rec["created"]
        if name == "LAST_MODIFIED_TIME":
            return rec.get("last_modified")  # BLANK when never edited after creation
        if name == "DATETIME_PARSE":
            raw = self._eval(args[0], rec)
            return datetime.strptime(raw, "%Y-%m-%dT%H:%M:%S.000Z").replace(tzinfo=timezone.utc)
        if name == "IS_AFTER":
            a, b = (self._eval(x, rec) for x in args)
            if a is BLANK or b is BLANK or a is ERROR or b is ERROR:
                return ERROR
            return a > b
        if name == "IF":
            cond = self._eval(args[0], rec)
            if cond is ERROR:
                return ERROR
            if _truthy(cond):
                return self._eval(args[1], rec)
            return self._eval(args[2], rec) if len(args) > 2 else BLANK
        if name in ("OR", "AND"):
            values = [self._eval(x, rec) for x in args]
            if any(v is ERROR for v in values):
                return ERROR
            return any(map(_truthy, values)) if name == "OR" else all(map(_truthy, values))
        raise ValueError(f"unsupported function {name}")


CURSOR = datetime(2026, 12, 11, 13, 0, 0, tzinfo=timezone.utc)
BEFORE = CURSOR - timedelta(days=3)
AFTER = CURSOR + timedelta(minutes=12)

OLD_FORMULA = (
    "OR(IS_AFTER(LAST_MODIFIED_TIME(), DATETIME_PARSE('2026-12-11T13:00:00.000Z')), "
    "IS_AFTER(CREATED_TIME(), DATETIME_PARSE('2026-12-11T13:00:00.000Z')))"
)


def test_evaluator_reproduces_the_live_airtable_bug_with_the_old_formula():
    """Guards the evaluator itself: the old formula must drop a new, never-edited record."""
    never_edited_new = {"created": AFTER, "last_modified": BLANK}
    assert AirtableFormula(OLD_FORMULA).evaluate(never_edited_new) is ERROR
    assert not AirtableFormula(OLD_FORMULA).matches(never_edited_new)


@pytest.mark.parametrize(
    ("record", "expected"),
    [
        pytest.param({"created": AFTER, "last_modified": BLANK}, True, id="new-never-edited"),
        pytest.param({"created": AFTER, "last_modified": AFTER + timedelta(minutes=1)}, True, id="new-then-edited"),
        pytest.param({"created": BEFORE, "last_modified": AFTER}, True, id="old-edited-after-cursor"),
        pytest.param({"created": BEFORE, "last_modified": BEFORE}, False, id="old-edited-before-cursor"),
        pytest.param({"created": BEFORE, "last_modified": BLANK}, False, id="old-never-edited"),
        pytest.param({"created": CURSOR, "last_modified": BLANK}, False, id="created-exactly-at-cursor"),
    ],
)
def test_incremental_formula_selects_created_or_modified_after_cursor(record, expected):
    formula = AirtableFormula(build_incremental_formula(CURSOR))
    value = formula.evaluate(record)
    assert value is not ERROR, "the incremental formula must never evaluate to ERROR"
    assert formula.matches(record) is expected


def test_incremental_formula_guards_every_last_modified_comparison():
    formula = build_incremental_formula(CURSOR)
    assert "2026-12-11T13:00:00.000Z" in formula
    # Every IS_AFTER(LAST_MODIFIED_TIME(), ...) sits inside an IF(LAST_MODIFIED_TIME(), ...) guard.
    assert formula.count("IS_AFTER(LAST_MODIFIED_TIME()") == formula.count("IF(LAST_MODIFIED_TIME(), IS_AFTER(")


def test_incremental_formula_converts_cursor_to_utc():
    eastern = timezone(timedelta(hours=-5))
    assert build_incremental_formula(datetime(2026, 12, 11, 8, 0, 0, tzinfo=eastern)) == build_incremental_formula(CURSOR)


class FormulaFilteringClient(FakeDualWriteClient):
    """Fake Airtable that applies ``filterByFormula`` to records the way the real API does."""

    def __init__(self, *args: Any, record_times: dict[str, dict[str, Any]], **kwargs: Any):
        super().__init__(*args, **kwargs)
        self.record_times = record_times

    def list_records_page_with_meta(self, base_id, table_id, *, field_ids=(), offset=None, filter_by_formula=None, **kw):
        page, server_date = super().list_records_page_with_meta(
            base_id, table_id, field_ids=field_ids, offset=offset, filter_by_formula=filter_by_formula, **kw
        )
        if filter_by_formula:
            formula = AirtableFormula(filter_by_formula)
            page["records"] = [r for r in page["records"] if formula.matches(self.record_times[r["id"]])]
        return page, server_date


def test_incremental_sync_picks_up_new_never_edited_record_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_incremental_blank_lmt"))
    base_id, table_id = "appSynthIncr0001", "tblSynthUsers001"
    fields = [{"id": "fldName", "name": "Name", "type": "singleLineText"}]
    server_t1 = datetime(2026, 12, 11, 12, 22, 0, tzinfo=timezone.utc)
    server_t2 = datetime(2026, 12, 11, 13, 22, 0, tzinfo=timezone.utc)

    old = {"id": "recSynthOld00001", "createdTime": "2026-12-01T10:00:00.000Z", "fields": {"fldName": "Old"}}
    new = {"id": "recSynthNew00001", "createdTime": "2026-12-11T13:12:18.000Z", "fields": {"fldName": "New"}}
    client = FormulaFilteringClient(
        bases=[{"id": base_id, "name": "Synthetic Incremental"}],
        tables_by_base={base_id: [{"id": table_id, "name": "Users", "fields": fields}]},
        pages_by_table={(base_id, table_id): [({"records": [old]}, server_t1)]},
        record_times={
            old["id"]: {"created": datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc), "last_modified": BLANK},
            new["id"]: {"created": datetime(2026, 12, 11, 13, 12, 18, tzinfo=timezone.utc), "last_modified": BLANK},
        },
    )

    # First run has no cursor, so it is a full fetch (no formula).
    assert run_sync_cycle(client, conn, mode="incremental").status == "ok"
    assert client.list_calls[0]["filter_by_formula"] is None

    # A record is created after the cursor and never edited: LAST_MODIFIED_TIME() is BLANK.
    client.pages_by_table[(base_id, table_id)] = [({"records": [old, new]}, server_t2)]
    client.list_calls.clear()
    rep = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_id])
    assert rep.status == "ok"
    assert "2026-12-11T12:17:00.000Z" in client.list_calls[0]["filter_by_formula"]
    assert rep.rows_fetched == 1
    assert _n(
        conn,
        "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE base_id = %s AND record_id = %s",
        (base_id, new["id"]),
    ) == 1
    assert _n(
        conn,
        "SELECT COUNT(*) FROM base_airtable_synthetic_incremental.users WHERE record_id = %s",
        (new["id"],),
    ) == 1
    conn.close()
