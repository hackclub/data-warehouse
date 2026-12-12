"""Command line: list questions, run an evaluation, compare two runs.

Run from warehouse-mcp/ in the tool's own environment:

    uv run python -m agent_eval list
    uv run python -m agent_eval run --runner reference --label baseline
    ANTHROPIC_API_KEY=... uv run python -m agent_eval run --runner anthropic \\
        --model claude-opus-5-5 --label before-change
    uv run python -m agent_eval compare <before>/results.json <after>/results.json

``run`` starts a throwaway local Postgres with the synthetic fixture (it needs
initdb and pg_ctl), so it never touches a real warehouse. Results go to the
Git-ignored work/agent-eval/ folder unless --output-dir names another
ignored or outside-the-repo directory.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from . import database, output
from .compare import compare, format_comparison
from .grading import DEFAULT_TOOL_CALL_BUDGET
from .harness import format_summary, run_eval
from .questions import CATEGORIES, QUESTIONS, select
from .runners import DEFAULT_MODEL, AnthropicAgent, Limits, ReferenceAgent


def _split(value: str | None) -> list[str] | None:
    return [v.strip() for v in value.split(",") if v.strip()] if value else None


def cmd_list(args) -> int:
    for q in select(_split(args.ids), _split(args.category), _split(args.tag)):
        print(f"{q.id:38} {q.category:10} {q.answer.kind:10} {q.prompt}")
    counts = {c: sum(q.category == c for q in QUESTIONS) for c in CATEGORIES}
    print(f"\n{len(QUESTIONS)} questions: " + ", ".join(f"{n} {c}" for c, n in counts.items()))
    return 0


def cmd_run(args) -> int:
    questions = select(_split(args.ids), _split(args.category), _split(args.tag))
    if not questions:
        print("No questions match.", file=sys.stderr)
        return 2
    if args.runner == "reference":
        agent = ReferenceAgent()
    else:
        agent = AnthropicAgent(model=args.model)
    label = args.label or agent.name
    try:
        out_dir = output.run_dir(label, Path(args.output_dir) if args.output_dir else None)
    except output.UnsafeOutputDir as exc:
        print(str(exc), file=sys.stderr)
        return 2
    if not database.available():
        print("initdb and pg_ctl are needed to start the fixture database.", file=sys.stderr)
        return 2

    def progress(i, n, result):
        if not result.measured:
            status = f"NOT MEASURED ({result.runner_error})"
        else:
            status = "PASS" if result.passed else "FAIL " + ",".join(result.failure_modes)
        print(f"[{i}/{n}] {result.id}: {status} ({result.tool_calls} calls, "
              f"{result.duration_s:.1f}s)", flush=True)

    limits = Limits(max_turns=args.max_turns, timeout_s=args.timeout)
    with database.fixture_database() as url:
        doc = asyncio.run(run_eval(
            agent, questions, url, label=label, limits=limits,
            tool_call_budget=args.tool_call_budget,
            include_responses=args.include_responses, progress=progress,
        ))
    output.write_json(out_dir / "results.json", doc)
    summary = format_summary(doc)
    output.write_text(out_dir / "summary.md", summary)
    print("\n" + summary)
    print(f"Results: {out_dir}")
    return int(doc["summary"]["overall"]["accuracy"] < args.fail_under)


def cmd_compare(args) -> int:
    before = json.loads(Path(args.before).read_text())
    after = json.loads(Path(args.after).read_text())
    diff = compare(before, after)
    text = format_comparison(diff)
    print(text)
    if args.output_dir:
        try:
            target = output.check_output_dir(Path(args.output_dir))
        except output.UnsafeOutputDir as exc:
            print(str(exc), file=sys.stderr)
            return 2
        target.mkdir(parents=True, exist_ok=True)
        output.write_json(target / "comparison.json", diff)
        output.write_text(target / "comparison.md", text)
    if args.fail_on_regression and diff["regressions"]:
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m agent_eval", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    def filters(p):
        p.add_argument("--ids", help="comma-separated question ids")
        p.add_argument("--category", help=f"comma-separated: {', '.join(CATEGORIES)}")
        p.add_argument("--tag", help="comma-separated tags (any match)")

    p_list = sub.add_parser("list", help="list the questions")
    filters(p_list)
    p_list.set_defaults(func=cmd_list)

    p_run = sub.add_parser("run", help="run the evaluation on the fixture database")
    filters(p_run)
    p_run.add_argument("--runner", choices=("reference", "anthropic"), default="reference")
    p_run.add_argument("--model", default=DEFAULT_MODEL, help="model for --runner anthropic")
    p_run.add_argument("--label", help="name for this run (default: the agent's name)")
    p_run.add_argument("--output-dir", help="Git-ignored or outside-the-repo directory "
                                            f"(default {output.DEFAULT_OUTPUT_ROOT})")
    p_run.add_argument("--max-turns", type=int, default=20)
    p_run.add_argument("--timeout", type=float, default=300.0, help="seconds per question")
    p_run.add_argument("--tool-call-budget", type=int, default=DEFAULT_TOOL_CALL_BUDGET)
    p_run.add_argument("--include-responses", action="store_true",
                       help="keep every tool reply in results.json")
    p_run.add_argument("--fail-under", type=float, default=0.0,
                       help="exit 1 when accuracy is below this fraction")
    p_run.set_defaults(func=cmd_run)

    p_cmp = sub.add_parser("compare", help="compare two results.json files")
    p_cmp.add_argument("before")
    p_cmp.add_argument("after")
    p_cmp.add_argument("--output-dir", help="also write comparison.json and comparison.md here")
    p_cmp.add_argument("--fail-on-regression", action="store_true",
                       help="exit 1 when a question passed before and fails after")
    p_cmp.set_defaults(func=cmd_compare)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
