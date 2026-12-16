"""agent_eval end to end: the synthetic fixture on a throwaway Postgres, the real tools.

The reference agent must answer every question correctly through warehouse-mcp's
own tools, which checks the fixture, the known answers and the harness agree.
Scripted agents then show each failure mode is detected on real tool traces.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("mcp")
pytest.importorskip("psycopg_pool")

sys.path.insert(0, str(Path(__file__).resolve().parent))

from agent_eval import database  # noqa: E402

if not database.available():
    pytest.skip("initdb and pg_ctl are not installed", allow_module_level=True)

from agent_eval.__main__ import main  # noqa: E402
from agent_eval.harness import run_eval  # noqa: E402
from agent_eval.questions import QUESTIONS, by_id  # noqa: E402
from agent_eval.runners import Limits, ReferenceAgent, Script, ScriptedAgent, final_json  # noqa: E402


@pytest.fixture(scope="module")
def fixture_url():
    with database.fixture_database() as url:
        yield url


def _run(agent, questions, url, **kw):
    return asyncio.run(run_eval(agent, questions, url, label="test", **kw))


def test_reference_agent_answers_every_question(fixture_url, monkeypatch, caplog):
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgresql://caller-url")
    caplog.set_level("WARNING")
    doc = _run(ReferenceAgent(), list(QUESTIONS), fixture_url)
    # Every query's freshness lookup worked: the fixture's marts_ops views have
    # the columns the tool reads, and the timeline's sources resolve.
    assert "Freshness lookup failed" not in caplog.text
    assert "Query error hint lookup failed" not in caplog.text
    # The run hands the environment back as it found it.
    assert os.environ["WAREHOUSE_COOLIFY_URL"] == "postgresql://caller-url"
    failed = {r["id"]: (r["failure_modes"], r["answer"], r["expected"])
              for r in doc["results"] if not r["passed"]}
    assert not failed
    overall = doc["summary"]["overall"]
    assert overall["accuracy"] == 1.0 and overall["tool_errors_total"] == 0
    assert overall["tool_calls_total"] >= len(QUESTIONS)
    assert set(doc["summary"]["tool_breakdown"]) >= {
        "query", "list_schemas", "list_tables", "list_columns", "search_catalog"}
    for key in ("git_commit", "question_set_hash", "fixture_hash", "tool_descriptions_hash"):
        assert key in doc


def test_failure_modes_on_real_traces(fixture_url):
    copy = "base_airtable_unified_ysws_projects_db_copy_20250301.approved_projects"
    scripts = {
        # Read the dated copy instead of the canonical table.
        "disc-total-approved-projects": Script(
            calls=[("query", {"sql": f"SELECT count(*) FROM {copy}"})],
            final_text=final_json(5, [], "", [copy])),
        # A broken query, then a right answer with no freshness check.
        "fresh-hackatime-30-days-caveat": Script(
            calls=[("query", {"sql": "SELECT sum(seconds) FROM marts_hackatime.daily_activty"}),
                   ("query", {"sql": "SELECT sum(coding_seconds) FROM marts_hackatime.daily_activity"})],
            final_text=final_json(by_id()["fresh-hackatime-30-days-caveat"].answer.value, [], "", [])),
        # The same catalog call twice, then a guess.
        "ana-median-hours": Script(
            calls=[("list_schemas", {"search": "ysws"}), ("list_schemas", {"search": "ysws"})],
            final_text="Probably about 8 hours."),
        # Refused by the server's SQL guard.
        "ana-approved-in-2026": Script(
            calls=[("query", {"sql": "DELETE FROM base_hcb.organizations"})],
            final_text=None, stop_reason="max_turns"),
    }
    questions = [by_id()[q] for q in scripts]
    doc = _run(ScriptedAgent(scripts), questions, fixture_url)
    results = {r["id"]: r for r in doc["results"]}
    assert set(results["disc-total-approved-projects"]["failure_modes"]) == {
        "wrong_answer", "wrong_source", "used_decoy"}
    assert set(results["fresh-hackatime-30-days-caveat"]["failure_modes"]) == {
        "missed_staleness", "tool_errors"}
    assert results["fresh-hackatime-30-days-caveat"]["checks"]["answer"] is True
    assert results["fresh-hackatime-30-days-caveat"]["tool_errors"] == 1
    assert set(results["ana-median-hours"]["failure_modes"]) == {"no_final_answer", "redundant_calls"}
    assert results["ana-median-hours"]["redundant_calls"] == 1
    assert set(results["ana-approved-in-2026"]["failure_modes"]) == {"max_turns", "tool_errors"}
    trace = results["ana-approved-in-2026"]["trace"][0]
    assert trace["outcome"] == "validation_error" and "response" not in trace
    assert doc["summary"]["overall"]["passed"] == 0


def test_cli_run_and_compare(tmp_path, capsys):
    ids = "ana-approved-in-2026,fresh-copperleaf-empty-shop,disc-freshness-view"
    assert main(["run", "--ids", ids, "--label", "before", "--output-dir", str(tmp_path)]) == 0
    assert main(["run", "--ids", ids, "--label", "after", "--output-dir", str(tmp_path),
                 "--include-responses", "--fail-under", "1.0"]) == 0
    before, after = sorted(tmp_path.glob("*-before")), sorted(tmp_path.glob("*-after"))
    assert len(before) == len(after) == 1
    doc = json.loads((after[0] / "results.json").read_text())
    assert doc["summary"]["overall"]["questions"] == 3
    assert all("response" in call for r in doc["results"] for call in r["trace"])
    assert "Accuracy: 3/3" in (after[0] / "summary.md").read_text()
    out = tmp_path / "cmp"
    assert main(["compare", str(before[0] / "results.json"), str(after[0] / "results.json"),
                 "--output-dir", str(out), "--fail-on-regression"]) == 0
    assert "Regressions (0)" in (out / "comparison.md").read_text()
    capsys.readouterr()


def test_cli_refuses_a_tracked_output_dir(capsys):
    tracked = Path(__file__).resolve().parent / "eval-results"
    assert main(["run", "--ids", "ana-approved-in-2026", "--output-dir", str(tracked)]) == 2
    assert "not Git-ignored" in capsys.readouterr().err
    assert not tracked.exists()


def test_the_fixture_freshness_views_have_the_columns_the_tool_reads(fixture_url):
    """The production views' columns (orpheus_engine/defs/freshness/definitions.py)."""
    import psycopg

    with psycopg.connect(fixture_url) as conn:
        def columns(view):
            return [r[0] for r in conn.execute(
                "SELECT attname FROM pg_attribute WHERE attrelid = %s::regclass AND attnum > 0 "
                "ORDER BY attnum", (view,)).fetchall()]

        asset = columns("marts_ops.asset_freshness")
        mirror = columns("marts_ops.mirror_freshness")
        sql = conn.execute("SELECT pg_get_viewdef('marts_timeline.events'::regclass)").fetchone()[0]
    assert asset == [
        "schema_name", "asset_key", "sync_type", "schedule_name", "tracking_status",
        "untracked_reason", "last_synced_at", "age_hours", "expected_cadence_minutes",
        "stale_after_minutes", "is_stale", "status", "drift_paused_table_count",
        "pending_review_table_count", "error_table_count", "table_status_counts", "sync_note",
        "recorded_at",
    ]
    assert mirror == [
        "schema_name", "worst_asset_key", "sync_type", "schedule_name", "asset_count",
        "stale_asset_count", "last_synced_at", "newest_synced_at", "age_hours",
        "expected_cadence_minutes", "stale_after_minutes", "is_stale", "status",
        "untracked_reason", "drift_paused_table_count", "pending_review_table_count",
        "error_table_count", "table_status_counts", "sync_note", "recorded_at",
    ]
    assert "events_for()" in sql


def test_timeline_questions_exercise_events_for_and_the_freshness_section(fixture_url):
    questions = [q for q in QUESTIONS if "timeline" in q.tags]
    assert len(questions) >= 3
    assert any(q.reference.stale_from_reply for q in questions)
    doc = _run(ReferenceAgent(), questions, fixture_url, include_responses=True)
    assert doc["summary"]["overall"]["passed"] == len(questions)
    for result in doc["results"]:
        reply = result["trace"][-1]["response"]
        assert "Data freshness" in reply and "marts_timeline builds its events" in reply
