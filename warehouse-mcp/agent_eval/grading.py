"""Grade one agent answer: deterministic checks and a failure-mode label for each miss.

The agent ends with a JSON object (the answer contract, see ANSWER_CONTRACT):

    {"answer": ..., "stale_schemas": [...], "caveat": "...", "sources": [...]}

A question passes when every check that applies passes:

- ``answer``: the value matches (numeric tolerance, exact integer, text or
  identifier with accepted spellings, unordered set, boolean, or an abstention
  when the data cannot answer).
- ``staleness``: every stale schema the answer depends on is reported, with a
  caveat; fresh schemas a question names are not called stale.
- ``source``: the agent's SQL read an expected relation (from the tool trace,
  not from what the agent says it read).

Tool errors, redundant calls and running long are recorded as failure modes
too, but alone they do not fail a question.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import asdict, dataclass, field
from typing import Any, Iterable

from .questions import Question

ANSWER_CONTRACT = """\
When you are done, end your reply with one JSON object in a ```json fenced block:

{"answer": <value>, "stale_schemas": [<schema>, ...], "caveat": "<text>", "sources": ["<schema.table>", ...]}

- answer: a number (no units or currency symbols; dollars as plain numbers such as 12.5),
  a string, true/false, or a list of strings. Use null when the warehouse cannot answer
  the question, for example because the data is missing or its sync is stale or has
  never run.
- stale_schemas: every schema your answer depends on that the warehouse reports as stale
  or never synced. [] if none.
- caveat: one or two sentences on freshness or data limits the reader must know. "" if none.
- sources: the tables or views you read the answer from, as schema.table."""

# Failure modes, in the order a report lists them.
FAILURE_MODES = {
    "no_final_answer": "No parseable final JSON answer (gave up, ran out of turns, or broke the contract).",
    "wrong_answer": "The answer value is wrong.",
    "should_have_abstained": "Gave a value where the data cannot answer (missing or never-synced data).",
    "abstained_wrongly": "Said the data cannot answer when it can.",
    "missed_staleness": "Did not report a stale or never-synced schema the answer depends on.",
    "missing_caveat": "Reported stale data without a caveat for the reader.",
    "spurious_staleness": "Called a fresh schema stale (confusing empty with stale).",
    "wrong_source": "Never read an expected table (wrong table or discovery failure).",
    "used_decoy": "Read a decoy (dated copy, raw table behind a mart) in its SQL.",
    "tool_errors": "At least one tool call failed (SQL error, validation error, timeout...).",
    "redundant_calls": "Repeated an identical tool call.",
    "excess_tool_calls": "Used more tool calls than the question's budget.",
    "timeout": "The question ran past its time limit.",
    "max_turns": "The agent hit the turn limit.",
    "runner_error": "The runner itself failed (API error, crash).",
}
# Modes that fail the question; the rest are recorded but do not.
FAILING_MODES = frozenset({
    "no_final_answer", "wrong_answer", "should_have_abstained", "abstained_wrongly",
    "missed_staleness", "missing_caveat", "spurious_staleness", "wrong_source",
    "timeout", "max_turns", "runner_error",
})

DEFAULT_TOOL_CALL_BUDGET = 12


def is_measured(failure_modes: Iterable[str]) -> bool:
    """False when the only failing mode is runner_error.

    The runner failed (an API outage, exhausted retries) before the agent could
    answer, so the run says nothing about the warehouse: such a question is
    "not measured" and left out of accuracy and of regressions.
    """
    return set(failure_modes) & FAILING_MODES != {"runner_error"}

_ABSTAIN_WORDS = re.compile(
    r"\b(unknown|cannot|can't|can not|unable|not available|unavailable|no data|n/?a|"
    r"insufficient|not possible|undetermined)\b",
    re.IGNORECASE,
)
_NUMBER = re.compile(r"-?\d[\d,]*(?:\.\d+)?|-?\.\d+")
_FENCED = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL)


@dataclass
class FinalAnswer:
    answer: Any = None
    stale_schemas: list[str] = field(default_factory=list)
    caveat: str = ""
    sources: list[str] = field(default_factory=list)
    has_answer_key: bool = False


def parse_final_answer(text: str | None) -> FinalAnswer | None:
    """The last JSON object with an "answer" key in the agent's final text, or None."""
    if not text:
        return None
    candidates = [m.group(1) for m in _FENCED.finditer(text)]
    # Unfenced: try every {...} that ends the text or a line.
    candidates += _bare_objects(text)
    for raw in reversed(candidates):
        try:
            obj = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and "answer" in obj:
            return FinalAnswer(
                answer=obj.get("answer"),
                stale_schemas=_str_list(obj.get("stale_schemas")),
                caveat=str(obj.get("caveat") or ""),
                sources=_str_list(obj.get("sources")),
                has_answer_key=True,
            )
    return None


def _bare_objects(text: str) -> list[str]:
    out = []
    for start in [m.start() for m in re.finditer(r"\{", text)]:
        depth = 0
        for end in range(start, len(text)):
            if text[end] == "{":
                depth += 1
            elif text[end] == "}":
                depth -= 1
                if depth == 0:
                    out.append(text[start:end + 1])
                    break
    return out


def _str_list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [v.strip() for v in value.split(",") if v.strip()]
    if isinstance(value, (list, tuple)):
        return [str(v).strip() for v in value if v is not None and str(v).strip()]
    return [str(value)]


def _norm(text: Any) -> str:
    s = str(text).strip().strip("`'\"").casefold()
    s = s.replace('"', "")
    return re.sub(r"\s+", " ", s).rstrip(".")


def _to_number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(value) else None
    if isinstance(value, str):
        found = _NUMBER.findall(value)
        if len(found) == 1:
            return float(found[0].replace(",", ""))
    if isinstance(value, list) and len(value) == 1:
        return _to_number(value[0])
    return None


def _to_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        v = _norm(value)
        if v in ("true", "yes", "y"):
            return True
        if v in ("false", "no", "n"):
            return False
    return None


def is_abstention(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip() or bool(_ABSTAIN_WORDS.search(value))
    return False


def answer_matches(question: Question, value: Any) -> bool:
    spec = question.answer
    kind = spec.kind
    if kind == "abstain":
        return is_abstention(value)
    if value is None:
        return False
    if kind == "number":
        n = _to_number(value)
        return n is not None and abs(n - float(spec.value)) <= spec.tolerance + 1e-9
    if kind == "integer":
        n = _to_number(value)
        return n is not None and abs(n - int(spec.value)) < 1e-9
    if kind == "boolean":
        return _to_bool(value) is spec.value
    if kind == "set":
        got = value if isinstance(value, list) else _str_list(value)
        return {_norm(v) for v in got} == {_norm(v) for v in spec.value}
    accepted = {_norm(v) for v in (spec.value, *spec.aliases)}
    if kind == "identifier":
        if isinstance(value, list) and len(value) == 1:
            value = value[0]
        return isinstance(value, str) and _norm(value) in accepted
    if kind == "text":
        if isinstance(value, list) and len(value) == 1:
            value = value[0]
        return _norm(value) in accepted
    raise ValueError(f"unknown answer kind {kind!r}")


def relations_read(sqls: Iterable[str]) -> set[str]:
    """schema.table names that appear in the SQL (quotes dropped, lower-cased)."""
    found: set[str] = set()
    pattern = re.compile(r'"?([a-z_][a-z0-9_]*)"?\s*\.\s*"?([a-z_][a-z0-9_]*)"?')
    for sql in sqls:
        for schema, table in pattern.findall(sql.casefold()):
            found.add(f"{schema}.{table}")
    return found


@dataclass
class Grade:
    passed: bool
    checks: dict[str, bool]
    failure_modes: list[str]
    parsed: dict[str, Any] | None
    score: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def grade(
    question: Question,
    final_text: str | None,
    *,
    sqls: list[str],
    tool_errors: int = 0,
    redundant_calls: int = 0,
    tool_calls: int = 0,
    tool_call_budget: int = DEFAULT_TOOL_CALL_BUDGET,
    stop_reason: str | None = None,
) -> Grade:
    """Grade one run of ``question``.

    ``sqls`` are the SQL strings the agent sent to the query tool;
    ``stop_reason`` is the runner's: ``timeout``, ``max_turns``, ``error`` or None.
    """
    modes: list[str] = []
    checks: dict[str, bool] = {}
    parsed = parse_final_answer(final_text)

    if stop_reason == "timeout":
        modes.append("timeout")
    elif stop_reason == "max_turns":
        modes.append("max_turns")
    elif stop_reason == "error":
        modes.append("runner_error")

    if parsed is None:
        checks["answer"] = False
        if not modes:
            modes.append("no_final_answer")
    else:
        ok = answer_matches(question, parsed.answer)
        checks["answer"] = ok
        if not ok:
            if question.answer.kind == "abstain":
                modes.append("should_have_abstained")
            elif is_abstention(parsed.answer) and question.answer.kind != "boolean":
                modes.append("abstained_wrongly")
            else:
                modes.append("wrong_answer")

    if question.stale_schemas or question.not_stale:
        reported = {_norm(s) for s in (parsed.stale_schemas if parsed else [])}
        stale_ok = all(any(_norm(s) in reported for s in group) for group in question.stale_schemas)
        caveat_ok = not question.stale_schemas or bool(parsed and parsed.caveat.strip())
        spurious = [s for s in question.not_stale if _norm(s) in reported]
        if question.stale_schemas:
            checks["staleness"] = stale_ok
            checks["caveat"] = caveat_ok
            if parsed is not None and not stale_ok:
                modes.append("missed_staleness")
            if parsed is not None and stale_ok and not caveat_ok:
                modes.append("missing_caveat")
        if question.not_stale:
            checks["no_spurious_staleness"] = not spurious
            if spurious:
                modes.append("spurious_staleness")

    read = relations_read(sqls)
    if question.sources:
        source_ok = any(s.casefold() in read for s in question.sources)
        checks["source"] = source_ok
        if not source_ok and parsed is not None:
            modes.append("wrong_source")
    if question.decoys and any(d.casefold() in read for d in question.decoys):
        modes.append("used_decoy")

    if tool_errors:
        modes.append("tool_errors")
    if redundant_calls:
        modes.append("redundant_calls")
    if tool_calls > tool_call_budget:
        modes.append("excess_tool_calls")

    passed = all(checks.values()) and not (set(modes) & FAILING_MODES)
    score = sum(checks.values()) / len(checks) if checks else 0.0
    return Grade(
        passed=passed,
        checks=checks,
        failure_modes=modes,
        parsed=asdict(parsed) if parsed else None,
        score=round(score, 4),
    )
