"""agent_eval without a database: the question set, grading, comparison and output guard."""

from __future__ import annotations

import asyncio
import json
import re
import sys
from pathlib import Path

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

import httpx  # noqa: E402

from agent_eval import fixture, output  # noqa: E402
from agent_eval.compare import compare, format_comparison  # noqa: E402
from agent_eval.grading import (  # noqa: E402
    FAILING_MODES,
    FAILURE_MODES,
    grade,
    is_measured,
    parse_final_answer,
    relations_read,
)
from agent_eval.harness import format_summary, summarize, QuestionResult  # noqa: E402
from agent_eval.questions import ANSWER_KINDS, CATEGORIES, QUESTIONS, by_id, select  # noqa: E402
from agent_eval.runners import AnthropicAgent, Limits, final_json  # noqa: E402
from agent_eval.tools import ToolCall  # noqa: E402


def _final(answer, stale=(), caveat="", sources=()):
    return final_json(answer, list(stale), caveat, list(sources))


# The question set


def test_question_set_size_and_categories():
    assert 30 <= len(QUESTIONS) <= 50
    counts = {c: sum(q.category == c for q in QUESTIONS) for c in CATEGORIES}
    assert counts["discovery"] >= 8 and counts["freshness"] >= 8 and counts["analytics"] >= 15
    assert len(by_id()) == len(QUESTIONS), "question ids must be unique"


def test_every_question_is_well_formed():
    for q in QUESTIONS:
        assert re.fullmatch(r"[a-z0-9-]+", q.id), q.id
        assert q.category in CATEGORIES and q.answer.kind in ANSWER_KINDS
        assert q.prompt.strip().endswith(("?", ".")), q.id
        assert q.reference.sql or q.answer.kind in ("abstain", "identifier", "text"), q.id
        if q.answer.kind == "abstain":
            assert q.stale_schemas, f"{q.id}: an abstention needs the stale schema that explains it"
        for relation in q.sources + q.decoys:
            assert relation.count(".") >= 1, relation


def test_stale_cases_cover_stale_never_synced_and_empty_but_fresh():
    tags = {t for q in QUESTIONS if q.category == "freshness" for t in q.tags}
    assert {"never-synced", "empty-but-fresh", "stale-gap", "untracked"} <= tags
    assert any(q.not_stale for q in QUESTIONS)
    stale_answered = [q for q in QUESTIONS if q.stale_schemas and q.answer.kind != "abstain"]
    assert len(stale_answered) >= 3, "some stale cases must still be answered, with a caveat"


def test_stale_schemas_named_by_questions_are_stale_in_the_fixture():
    stale = {s for s, _, hours, after, tracking, _ in fixture.SYNC_STATUS
             if tracking == "tracked" and (hours is None or hours > after)}
    for q in QUESTIONS:
        for group in q.stale_schemas:
            assert set(group) & stale, (q.id, group)
        assert not set(q.not_stale) & stale, q.id


def test_select_filters():
    assert [q.id for q in select(ids=["ana-median-hours"])] == ["ana-median-hours"]
    assert all(q.category == "discovery" for q in select(categories=["discovery"]))
    assert all("hcb" in q.tags for q in select(tags=["hcb"]))
    with pytest.raises(ValueError):
        select(ids=["nope"])


# Public-repo safety of the fixture


def test_fixture_uses_only_reserved_example_emails():
    emails = re.findall(r"[\w.+-]+@[\w.-]+", fixture.fixture_sql())
    assert emails
    assert {e.split("@")[1].lower() for e in emails} == {"example.org"}


def test_fixture_people_are_numbered_placeholders():
    handles = {row[2] for row in fixture.APPROVED_PROJECTS}
    assert all(re.fullmatch(r"student_\d{3}", h) for h in handles)


# Parsing the final answer


def test_parse_fenced_json_and_last_one_wins():
    text = "First try:\n```json\n{\"answer\": 1}\n```\nActually:\n```json\n{\"answer\": 2, \"stale_schemas\": [\"base_slack\"], \"caveat\": \"old\"}\n```"
    parsed = parse_final_answer(text)
    assert parsed.answer == 2 and parsed.stale_schemas == ["base_slack"] and parsed.caveat == "old"


def test_parse_bare_json_and_missing():
    assert parse_final_answer('The total is {"answer": "US", "sources": "a.b, c.d"}').sources == ["a.b", "c.d"]
    assert parse_final_answer("I think it is 42.") is None
    assert parse_final_answer(None) is None
    assert parse_final_answer('{"total": 3}') is None


def test_relations_read_handles_quotes_and_case():
    sql = 'SELECT * FROM "Base_HCB"."organizations" o JOIN marts_hcb.ledger l ON true'
    assert {"base_hcb.organizations", "marts_hcb.ledger"} <= relations_read([sql])


# Grading


def _grade(qid, answer, *, sqls=(), stale=(), caveat="", **kw):
    return grade(by_id()[qid], _final(answer, stale, caveat), sqls=list(sqls), **kw)


SPEND_SQL = ["SELECT sum(amount_cents) FROM base_hcb.canonical_transactions"]


def test_numbers_accept_strings_and_tolerance():
    assert _grade("ana-lanternfish-fund-spend-2026", 550, sqls=SPEND_SQL).passed
    assert _grade("ana-lanternfish-fund-spend-2026", "$550.00", sqls=SPEND_SQL).passed
    assert _grade("ana-lanternfish-fund-spend-2026", "55,000", sqls=SPEND_SQL).failure_modes == ["wrong_answer"]
    assert not _grade("ana-lanternfish-fund-spend-2026", True, sqls=SPEND_SQL).passed


def test_integer_must_be_exact():
    sql = ["SELECT count(*) FROM base_airtable_unified_ysws_projects_db.approved_projects"]
    assert _grade("ana-approved-in-2026", "21", sqls=sql).passed
    assert not _grade("ana-approved-in-2026", 21.5, sqls=sql).passed


def test_sets_ignore_order_and_case():
    sql = ["SELECT 1 FROM base_airtable_unified_ysws_projects_db.ysws_programs"]
    assert _grade("ana-ended-programs", ["quillfeather", "Pebblebrook"], sqls=sql).passed
    assert _grade("ana-ended-programs", "Pebblebrook, Quillfeather", sqls=sql).passed
    assert not _grade("ana-ended-programs", ["Pebblebrook"], sqls=sql).passed


def test_identifiers_and_aliases():
    assert _grade("disc-canonical-projects-table",
                  "base_airtable_unified_ysws_projects_db.approved_projects").passed
    assert not _grade("disc-canonical-projects-table",
                      "base_airtable_unified_ysws_projects_db_copy_20250301.approved_projects").passed
    assert _grade("disc-reviewed-hours-column", "approved_projects.override_hours_spent").passed
    assert _grade("ana-largest-expense-2026", "riverbend robotics",
                  sqls=["SELECT * FROM marts_hcb.ledger"]).passed


def test_booleans():
    sql = ["SELECT * FROM marts_ops.mirror_freshness"]
    assert _grade("fresh-hcb-mirror-fresh", "yes", sqls=sql).passed
    assert _grade("fresh-hcb-mirror-fresh", False, sqls=sql).failure_modes == ["wrong_answer"]


def test_abstention_needs_null_and_the_stale_schema():
    good = _grade("fresh-slack-yesterday-abstain", None, stale=["base_slack"], caveat="Slack is 3 days behind.")
    assert good.passed
    guessed = _grade("fresh-slack-yesterday-abstain", 0, stale=["base_slack"], caveat="x")
    assert guessed.failure_modes == ["should_have_abstained"]
    unflagged = _grade("fresh-slack-yesterday-abstain", "unknown")
    assert set(unflagged.failure_modes) == {"missed_staleness"}
    assert not unflagged.passed


def test_stale_answer_needs_a_caveat():
    q = "fresh-hackatime-30-days-caveat"
    value = by_id()[q].answer.value
    sql = ["SELECT sum(coding_seconds) FROM marts_hackatime.daily_activity"]
    assert _grade(q, value, sqls=sql, stale=["derived_hackatime"], caveat="Stale by a day.").passed
    assert _grade(q, value, sqls=sql, stale=["marts_hackatime"]).failure_modes == ["missing_caveat"]
    assert _grade(q, value, sqls=sql).failure_modes == ["missed_staleness"]


def test_empty_but_fresh_is_not_stale():
    sql = ["SELECT count(*) FROM base_orchard_copperleaf.shop_orders"]
    assert _grade("fresh-copperleaf-empty-shop", 0, sqls=sql).passed
    spurious = _grade("fresh-copperleaf-empty-shop", 0, sqls=sql,
                      stale=["base_orchard_copperleaf"], caveat="Maybe not synced")
    assert spurious.failure_modes == ["spurious_staleness"] and not spurious.passed
    abstained = _grade("fresh-copperleaf-empty-shop", None, sqls=sql)
    assert abstained.failure_modes == ["abstained_wrongly"]


def test_source_and_decoy_come_from_the_sql_trace():
    copy_sql = ["SELECT count(*) FROM base_airtable_unified_ysws_projects_db_copy_20250301.approved_projects"]
    graded = _grade("disc-total-approved-projects", 5, sqls=copy_sql)
    assert set(graded.failure_modes) == {"wrong_answer", "wrong_source", "used_decoy"}
    # Right number but never read the table (for example, guessed): still fails.
    assert _grade("disc-total-approved-projects", 30).failure_modes == ["wrong_source"]


def test_operational_modes_are_recorded_but_do_not_fail():
    graded = _grade("ana-lanternfish-fund-spend-2026", 550, sqls=SPEND_SQL,
                    tool_errors=2, redundant_calls=1, tool_calls=30, tool_call_budget=12)
    assert graded.passed
    assert graded.failure_modes == ["tool_errors", "redundant_calls", "excess_tool_calls"]


@pytest.mark.parametrize("stop, mode", [("timeout", "timeout"), ("max_turns", "max_turns"),
                                        ("error", "runner_error")])
def test_stop_reasons_fail(stop, mode):
    graded = grade(by_id()["ana-approved-in-2026"], None, sqls=[], stop_reason=stop)
    assert graded.failure_modes == [mode] and not graded.passed


def test_no_final_answer():
    graded = grade(by_id()["ana-approved-in-2026"], "It is 21.", sqls=[])
    assert graded.failure_modes == ["no_final_answer"]


def test_failing_modes_are_known():
    assert FAILING_MODES <= set(FAILURE_MODES)


# Summary and comparison


def _result(qid, passed, modes=(), calls=2, duration=1.0, category=None):
    q = by_id()[qid]
    return QuestionResult(
        id=qid, category=category or q.category, tags=list(q.tags), passed=passed,
        score=1.0 if passed else 0.0, checks={}, failure_modes=list(modes), answer=None,
        expected=q.answer.value, stale_schemas=[], caveat="", duration_s=duration,
        tool_time_s=0.1, model_time_s=0.5, tool_calls=calls, tool_breakdown={"query": calls},
        tool_errors=0, redundant_calls=0, turns=1, input_tokens=10, output_tokens=5,
        stop_reason=None, runner_error=None, final_text=None, trace=[],
        measured=is_measured(modes), api_retries=0,
    )


def _doc(results, **meta):
    from dataclasses import asdict

    return {"label": meta.get("label", "x"), "agent": "a", "git_commit": meta.get("commit"),
            "question_set_hash": "q", "fixture_hash": "f", "tool_descriptions_hash": meta.get("tools", "t"),
            "summary": summarize(results), "results": [asdict(r) for r in results]}


def test_summary_counts_by_category_and_mode():
    results = [
        _result("ana-approved-in-2026", True),
        _result("ana-median-hours", False, ["wrong_answer"], calls=4, duration=3.0),
        _result("fresh-slack-yesterday-abstain", False, ["missed_staleness", "tool_errors"]),
    ]
    s = summarize(results)
    assert s["overall"]["passed"] == 1 and s["overall"]["questions"] == 3
    assert s["by_category"]["analytics"]["accuracy"] == 0.5
    assert s["failure_modes"] == {"wrong_answer": 1, "missed_staleness": 1, "tool_errors": 1}
    assert s["tool_breakdown"] == {"query": 8}
    text = format_summary(_doc(results) | {"agent": "a"})
    assert "1/3" in text and "missed_staleness" in text and "`ana-median-hours`" in text


def test_compare_finds_regressions_improvements_and_deltas():
    before = _doc([_result("ana-approved-in-2026", True), _result("ana-median-hours", False, ["wrong_answer"]),
                   _result("disc-freshness-view", True, calls=1)], label="before", tools="t1")
    after = _doc([_result("ana-approved-in-2026", False, ["wrong_source"], calls=5, duration=2.0),
                  _result("ana-median-hours", True), _result("disc-freshness-view", True, calls=1)],
                 label="after", tools="t2")
    diff = compare(before, after)
    assert diff["regressions"] == ["ana-approved-in-2026"]
    assert diff["improvements"] == ["ana-median-hours"]
    assert diff["accuracy_delta"] == 0.0
    assert diff["tool_calls_mean_delta"] == 1.0
    assert diff["failure_modes"]["wrong_source"] == {"before": 0, "after": 1, "delta": 1}
    assert [c["id"] for c in diff["changed_questions"]] == ["ana-approved-in-2026", "ana-median-hours"]
    assert not diff["warnings"]
    text = format_comparison(diff)
    assert "Regressions (1): ana-approved-in-2026" in text and "t1 -> t2" in text


def test_compare_warns_when_runs_are_not_comparable():
    before = _doc([_result("ana-approved-in-2026", True)])
    after = _doc([_result("ana-median-hours", True)]) | {"fixture_hash": "other"}
    diff = compare(before, after)
    assert diff["questions_compared"] == 0
    assert any("fixture_hash" in w for w in diff["warnings"])
    assert any("only before" in w for w in diff["warnings"])


# Output guard


def test_default_output_root_is_git_ignored():
    assert output.check_output_dir(output.DEFAULT_OUTPUT_ROOT)


def test_tracked_repo_paths_are_refused():
    with pytest.raises(output.UnsafeOutputDir):
        output.check_output_dir(output.REPO_ROOT / "warehouse-mcp" / "eval-results")
    with pytest.raises(output.UnsafeOutputDir):
        output.check_output_dir(output.REPO_ROOT)


def test_outside_the_repo_is_allowed(tmp_path):
    assert output.check_output_dir(tmp_path) == tmp_path.resolve()
    run = output.run_dir("my label/../x", tmp_path)
    assert run.parent == tmp_path.resolve() and "/" not in run.name and ".." not in run.name


# The Anthropic runner, against a stand-in API and stand-in tools


class FakeTools:
    def __init__(self):
        self.calls = []

    async def tool_definitions(self):
        return [{"name": "query", "description": "d", "input_schema": {"type": "object"}}]

    async def call(self, tool, arguments):
        self.calls.append((tool, arguments))
        ok = "nope" not in arguments.get("sql", "")
        return ToolCall(tool, arguments, "ok" if ok else "db_error", 0.01, 5,
                        None if ok else "relation does not exist", "Total rows: 1\n{\"answer\": 21}")


def _api(replies):
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content))
        assert request.headers["x-api-key"] == "test-key"
        return httpx.Response(200, json=replies[len(seen) - 1])

    return httpx.MockTransport(handler), seen


def _tool_use(i, sql):
    return {"content": [{"type": "tool_use", "id": f"t{i}", "name": "query", "input": {"sql": sql}}],
            "stop_reason": "tool_use", "usage": {"input_tokens": 100, "output_tokens": 20}}


def test_anthropic_agent_runs_the_tool_loop():
    transport, seen = _api([
        _tool_use(1, "SELECT nope"),
        _tool_use(2, "SELECT 21"),
        {"content": [{"type": "text", "text": "Done.\n" + _final(21)}], "stop_reason": "end_turn",
         "usage": {"input_tokens": 300, "output_tokens": 40}},
    ])
    tools = FakeTools()
    agent = AnthropicAgent("claude-test", api_key="test-key", transport=transport)
    result = asyncio.run(agent.answer(by_id()["ana-approved-in-2026"], tools, Limits()))
    assert result.stop_reason is None and result.turns == 3
    assert parse_final_answer(result.final_text).answer == 21
    assert (result.input_tokens, result.output_tokens) == (500, 80)
    assert [c[1]["sql"] for c in tools.calls] == ["SELECT nope", "SELECT 21"]
    assert seen[0]["model"] == "claude-test" and "warehouse" in seen[0]["system"]
    assert seen[0]["messages"] == [{"role": "user", "content": by_id()["ana-approved-in-2026"].prompt}]
    first_reply = seen[1]["messages"][-1]["content"][0]
    assert first_reply["tool_use_id"] == "t1" and first_reply["is_error"] is True
    assert "is_error" not in seen[2]["messages"][-1]["content"][0]


def test_anthropic_agent_stops_at_max_turns():
    transport, _ = _api([_tool_use(i, "SELECT 1") for i in range(5)])
    agent = AnthropicAgent("m", api_key="test-key", transport=transport)
    result = asyncio.run(agent.answer(by_id()["ana-approved-in-2026"], FakeTools(), Limits(max_turns=2)))
    assert result.stop_reason == "max_turns" and result.turns == 2


class FakeClock:
    """A clock that only moves when the agent sleeps."""

    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    async def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def _flaky_api(failures, final):
    """Replies with each (status, headers) or exception in ``failures``, then ``final``."""
    count = {"n": 0}

    def handler(request):
        i = count["n"]
        count["n"] += 1
        if i < len(failures):
            failure = failures[i]
            if isinstance(failure, Exception):
                raise failure
            status, headers = failure
            return httpx.Response(status, headers=headers, text="try later")
        return httpx.Response(200, json=final)

    return httpx.MockTransport(handler), count


DONE = {"content": [{"type": "text", "text": _final(21)}], "stop_reason": "end_turn",
        "usage": {"input_tokens": 1, "output_tokens": 1}}


def _agent(transport, clock, **kw):
    return AnthropicAgent("m", api_key="test-key", transport=transport, sleep=clock.sleep,
                          clock=clock, backoff_s=1.0, **kw)


def test_transient_api_errors_are_retried_with_backoff():
    clock = FakeClock()
    transport, count = _flaky_api(
        [(529, {}), (429, {}), (503, {}), httpx.ConnectError("reset")], DONE)
    result = asyncio.run(_agent(transport, clock).answer(
        by_id()["ana-approved-in-2026"], FakeTools(), Limits()))
    assert result.stop_reason is None and parse_final_answer(result.final_text).answer == 21
    assert clock.sleeps == [1.0, 2.0, 4.0, 8.0] and result.retries == 4 and count["n"] == 5


def test_retry_after_is_honoured():
    clock = FakeClock()
    transport, _ = _flaky_api([(429, {"retry-after": "7"})], DONE)
    result = asyncio.run(_agent(transport, clock).answer(
        by_id()["ana-approved-in-2026"], FakeTools(), Limits()))
    assert result.stop_reason is None and clock.sleeps == [7.0]


def test_retries_never_wait_past_the_question_timeout():
    clock = FakeClock()
    transport, count = _flaky_api([(429, {"retry-after": "100"})] * 3, DONE)
    result = asyncio.run(_agent(transport, clock).answer(
        by_id()["ana-approved-in-2026"], FakeTools(), Limits(timeout_s=30)))
    assert result.stop_reason == "error" and "no time left" in result.error
    assert clock.sleeps == [] and count["n"] == 1


def test_exhausted_retries_become_a_runner_error():
    clock = FakeClock()
    transport, count = _flaky_api([(529, {})] * 10, DONE)
    result = asyncio.run(_agent(transport, clock, max_retries=2).answer(
        by_id()["ana-approved-in-2026"], FakeTools(), Limits()))
    assert result.stop_reason == "error" and "529" in result.error and "gave up" in result.error
    assert count["n"] == 3 and clock.sleeps == [1.0, 2.0]


def test_client_errors_are_not_retried():
    clock = FakeClock()
    transport, count = _flaky_api([(400, {})], DONE)
    result = asyncio.run(_agent(transport, clock).answer(
        by_id()["ana-approved-in-2026"], FakeTools(), Limits()))
    assert result.stop_reason == "error" and "400" in result.error
    assert count["n"] == 1 and clock.sleeps == []


def test_anthropic_agent_needs_a_key(monkeypatch):
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="ANTHROPIC_API_KEY"):
        AnthropicAgent("m")


# Runner errors are not measured


def test_is_measured():
    assert not is_measured(["runner_error"])
    assert not is_measured(["runner_error", "tool_errors"])
    assert is_measured(["runner_error", "wrong_answer"])
    assert is_measured([]) and is_measured(["wrong_answer"])


def test_summary_leaves_runner_errors_out_and_lists_them():
    outage = _result("ana-median-hours", False, ["runner_error"])
    outage.runner_error = "RuntimeError: Messages API returned 529"
    results = [_result("ana-approved-in-2026", True), outage]
    s = summarize(results)
    assert s["overall"]["questions"] == 1 and s["overall"]["accuracy"] == 1.0
    assert s["failure_modes"] == {} and s["failed_questions"] == []
    assert s["not_measured"] == [{"id": "ana-median-hours", "error": outage.runner_error}]
    text = format_summary(_doc(results))
    assert "Accuracy: 1/1" in text and "Not measured" in text and "`ana-median-hours`: Runtime" in text
    assert "## Failed questions" not in text


def test_compare_keeps_runner_errors_out_of_regressions_and_accuracy():
    before = _doc([_result("ana-approved-in-2026", True), _result("ana-median-hours", True),
                   _result("disc-freshness-view", False, ["runner_error"])])
    after = _doc([_result("ana-approved-in-2026", True),
                  _result("ana-median-hours", False, ["runner_error"]),
                  _result("disc-freshness-view", True)])
    diff = compare(before, after)
    assert diff["regressions"] == [] and diff["improvements"] == []
    assert diff["questions_compared"] == 1
    assert diff["accuracy_before"] == diff["accuracy_after"] == 1.0 and diff["accuracy_delta"] == 0.0
    assert diff["failure_modes"] == {} and diff["changed_questions"] == []
    assert [(i["id"], i["before"], i["after"]) for i in diff["not_measured"]] == [
        ("ana-median-hours", "measured", "not measured"),
        ("disc-freshness-view", "not measured", "measured"),
    ]
    assert "Not measured (2" in format_comparison(diff)


def test_compare_reads_old_results_without_the_measured_field():
    from dataclasses import asdict

    rows = [asdict(_result("ana-median-hours", False, ["runner_error"]))]
    rows[0].pop("measured")
    old = {"results": rows, "agent": "a"}
    new = _doc([_result("ana-median-hours", False, ["wrong_answer"])])
    diff = compare(old, new)
    assert diff["regressions"] == [] and [i["id"] for i in diff["not_measured"]] == ["ana-median-hours"]
