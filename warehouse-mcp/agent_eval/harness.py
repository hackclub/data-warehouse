"""Run questions through an agent and measure accuracy, tool calls, time and failure modes."""

from __future__ import annotations

import logging
import statistics
import subprocess
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

from . import fixture
from .grading import DEFAULT_TOOL_CALL_BUDGET, FAILURE_MODES, grade, is_measured
from .questions import CATEGORIES, Question, question_set_hash
from .runners import Agent, AgentResult, Limits
from .tools import ToolCall, ToolSession, tool_descriptions_hash

RESULTS_VERSION = 1


@dataclass
class QuestionResult:
    id: str
    category: str
    tags: list[str]
    passed: bool
    measured: bool  # False: only the runner failed (see grading.is_measured)
    score: float
    checks: dict[str, bool]
    failure_modes: list[str]
    answer: Any
    expected: Any
    stale_schemas: list[str]
    caveat: str
    duration_s: float
    tool_time_s: float
    model_time_s: float
    tool_calls: int
    tool_breakdown: dict[str, int]
    tool_errors: int
    redundant_calls: int
    turns: int
    input_tokens: int
    output_tokens: int
    stop_reason: str | None
    runner_error: str | None
    api_retries: int
    final_text: str | None
    trace: list[dict[str, Any]]


def tool_metrics(calls: list[ToolCall]) -> dict[str, Any]:
    keys = Counter(c.key() for c in calls)
    return {
        "tool_calls": len(calls),
        "tool_breakdown": dict(Counter(c.tool for c in calls)),
        "tool_errors": sum(1 for c in calls if not c.ok),
        "redundant_calls": sum(n - 1 for n in keys.values() if n > 1),
        "tool_time_s": round(sum(c.duration_s for c in calls), 4),
    }


async def run_question(
    agent: Agent,
    question: Question,
    session: ToolSession,
    limits: Limits,
    *,
    tool_call_budget: int = DEFAULT_TOOL_CALL_BUDGET,
    include_responses: bool = False,
) -> QuestionResult:
    session.reset()
    started = time.monotonic()
    try:
        result = await agent.answer(question, session, limits)
    except Exception as exc:  # a broken runner must not stop the whole run
        result = AgentResult(final_text=None, stop_reason="error",
                             error=f"{type(exc).__name__}: {exc}"[:500])
    duration = time.monotonic() - started
    if result.stop_reason is None and duration > limits.timeout_s:
        result.stop_reason = "timeout"
    calls = session.reset()
    metrics = tool_metrics(calls)
    sqls = [str(c.arguments.get("sql", "")) for c in calls if c.tool == "query"]
    graded = grade(
        question,
        result.final_text,
        sqls=sqls,
        tool_errors=metrics["tool_errors"],
        redundant_calls=metrics["redundant_calls"],
        tool_calls=metrics["tool_calls"],
        tool_call_budget=tool_call_budget,
        stop_reason=result.stop_reason,
    )
    parsed = graded.parsed or {}
    return QuestionResult(
        id=question.id,
        category=question.category,
        tags=list(question.tags),
        passed=graded.passed,
        measured=is_measured(graded.failure_modes),
        score=graded.score,
        checks=graded.checks,
        failure_modes=graded.failure_modes,
        answer=parsed.get("answer"),
        expected=question.answer.value,
        stale_schemas=parsed.get("stale_schemas", []),
        caveat=parsed.get("caveat", ""),
        duration_s=round(duration, 4),
        tool_time_s=metrics["tool_time_s"],
        model_time_s=round(result.model_time_s, 4),
        tool_calls=metrics["tool_calls"],
        tool_breakdown=metrics["tool_breakdown"],
        tool_errors=metrics["tool_errors"],
        redundant_calls=metrics["redundant_calls"],
        turns=result.turns,
        input_tokens=result.input_tokens,
        output_tokens=result.output_tokens,
        stop_reason=result.stop_reason,
        runner_error=result.error,
        api_retries=result.retries,
        final_text=result.final_text,
        trace=[c.to_dict(include_response=include_responses) for c in calls],
    )


def _percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(q * (len(ordered) - 1))))
    return ordered[index]


def summarize(results: list[QuestionResult]) -> dict[str, Any]:
    def block(rows: list[QuestionResult]) -> dict[str, Any]:
        n = len(rows)
        durations = [r.duration_s for r in rows]
        calls = [r.tool_calls for r in rows]
        return {
            "questions": n,
            "passed": sum(r.passed for r in rows),
            "accuracy": round(sum(r.passed for r in rows) / n, 4) if n else 0.0,
            "mean_score": round(sum(r.score for r in rows) / n, 4) if n else 0.0,
            "tool_calls_total": sum(calls),
            "tool_calls_mean": round(sum(calls) / n, 2) if n else 0.0,
            "tool_errors_total": sum(r.tool_errors for r in rows),
            "redundant_calls_total": sum(r.redundant_calls for r in rows),
            "duration_total_s": round(sum(durations), 3),
            "duration_median_s": round(statistics.median(durations), 3) if n else 0.0,
            "duration_p90_s": round(_percentile(durations, 0.9), 3),
            "input_tokens_total": sum(r.input_tokens for r in rows),
            "output_tokens_total": sum(r.output_tokens for r in rows),
        }

    # Questions the runner never got to answer say nothing about the warehouse:
    # they are listed as not measured and left out of every figure below.
    measured = [r for r in results if r.measured]
    overall = block(measured)
    by_category = {
        cat: block([r for r in measured if r.category == cat])
        for cat in CATEGORIES
        if any(r.category == cat for r in measured)
    }
    modes = Counter(m for r in measured for m in r.failure_modes)
    tools = Counter()
    for r in measured:
        tools.update(r.tool_breakdown)
    return {
        "overall": overall,
        "by_category": by_category,
        "failure_modes": {m: modes[m] for m in FAILURE_MODES if modes[m]},
        "tool_breakdown": dict(sorted(tools.items())),
        "failed_questions": [r.id for r in measured if not r.passed],
        "not_measured": [{"id": r.id, "error": r.runner_error} for r in results if not r.measured],
        "api_retries_total": sum(r.api_retries for r in results),
    }


def git_commit() -> str | None:
    try:
        out = subprocess.run(["git", "rev-parse", "--short=12", "HEAD"], capture_output=True,
                             text=True, check=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout.strip() or None


async def run_eval(
    agent: Agent,
    questions: list[Question],
    database_url: str,
    *,
    label: str = "",
    limits: Limits | None = None,
    tool_call_budget: int = DEFAULT_TOOL_CALL_BUDGET,
    include_responses: bool = False,
    progress=None,
) -> dict[str, Any]:
    """Run every question and return the full results document."""
    limits = limits or Limits()
    logging.getLogger("server").setLevel(logging.WARNING)  # the per-call audit lines
    session = ToolSession()
    await session.open(database_url)
    started_at = datetime.now(timezone.utc)
    results: list[QuestionResult] = []
    try:
        tools_hash = await tool_descriptions_hash()
        for i, question in enumerate(questions, 1):
            result = await run_question(agent, question, session, limits,
                                        tool_call_budget=tool_call_budget,
                                        include_responses=include_responses)
            results.append(result)
            if progress:
                progress(i, len(questions), result)
    finally:
        await session.close()
    return {
        "version": RESULTS_VERSION,
        "label": label,
        "agent": agent.name,
        "started_at": started_at.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "git_commit": git_commit(),
        "question_set_hash": question_set_hash(),
        "fixture_hash": fixture.fixture_hash(),
        "tool_descriptions_hash": tools_hash,
        "limits": asdict(limits),
        "tool_call_budget": tool_call_budget,
        "summary": summarize(results),
        "results": [asdict(r) for r in results],
    }


def format_summary(doc: dict[str, Any]) -> str:
    """A Markdown summary of one run."""
    s = doc["summary"]
    o = s["overall"]
    lines = [
        f"# Agent eval: {doc.get('label') or doc['agent']}",
        "",
        f"- Agent: {doc['agent']}; commit {doc.get('git_commit')}; questions "
        f"{doc['question_set_hash']}; fixture {doc['fixture_hash']}; tools "
        f"{doc['tool_descriptions_hash']}",
        f"- Accuracy: {o['passed']}/{o['questions']} ({o['accuracy']:.1%}); mean check score "
        f"{o['mean_score']:.2f}",
        f"- Tool calls: {o['tool_calls_total']} ({o['tool_calls_mean']} per question), "
        f"{o['tool_errors_total']} errors, {o['redundant_calls_total']} redundant",
        f"- Time: {o['duration_total_s']}s total, median {o['duration_median_s']}s, "
        f"p90 {o['duration_p90_s']}s",
        f"- Tokens: {o['input_tokens_total']} in, {o['output_tokens_total']} out; "
        f"{s.get('api_retries_total', 0)} API retries",
        "",
        "| Category | Passed | Accuracy | Tool calls/q | Median s |",
        "|---|---|---|---|---|",
    ]
    for cat, b in s["by_category"].items():
        lines.append(f"| {cat} | {b['passed']}/{b['questions']} | {b['accuracy']:.1%} | "
                     f"{b['tool_calls_mean']} | {b['duration_median_s']} |")
    not_measured = s.get("not_measured") or []
    lines += ["", f"Not measured (the runner failed before an answer, for example an API "
                  f"outage; left out of every figure above): {len(not_measured)}"]
    for item in not_measured:
        lines.append(f"- `{item['id']}`: {item.get('error') or 'runner error'}")
    if s["failure_modes"]:
        lines += ["", "| Failure mode | Questions | Meaning |", "|---|---|---|"]
        for mode, n in s["failure_modes"].items():
            lines.append(f"| {mode} | {n} | {FAILURE_MODES[mode]} |")
    failed = [r for r in doc["results"] if not r["passed"] and r.get("measured", True)]
    if failed:
        lines += ["", "## Failed questions", ""]
        for r in failed:
            lines.append(f"- `{r['id']}` ({r['category']}): {', '.join(r['failure_modes'])}; "
                         f"answered {r['answer']!r}, expected {r['expected']!r}")
    return "\n".join(lines) + "\n"
