# Agent evaluation for warehouse-mcp

46 representative Hack Club warehouse questions with known answers. Run an
agent on them before and after a warehouse change (tool descriptions, catalog
ranking, column docs, freshness views, server instructions) to measure the
change's effect on:

- **answer accuracy**: deterministic graders (numeric tolerance, exact integers,
  text and identifiers with accepted spellings, unordered sets, booleans, abstentions),
- **tool calls**: count, per-tool breakdown, failed calls, identical repeated calls,
- **time**: wall clock per question (median, p90, total), tool time and model time, plus tokens,
- **failure modes**: one label for each kind of miss (below).

The answers are about a **synthetic fixture**, never production. `fixture.py`
copies the warehouse's shape (`base_*`, `derived_*` and `marts_*` layers, Airtable
and Orchard mirrors, HCB amounts in cents, soft deletes, Postgres comments as
documentation, `marts_ops.mirror_freshness` and `asset_freshness` with the
production columns, and `marts_timeline`: a view over the PL/pgSQL `events_for`
compiled from `ops.timeline_mappings`) with invented programs, handles
(`student_001`) and `example.org` emails. `run` loads it into a throwaway local
Postgres (from `orpheus_engine_tests/local_postgres.py`) and calls warehouse-mcp's
tools in process through `server.call_tool`, so an agent sees the same tool
descriptions, limits and error messages as over HTTP.

## Questions

`uv run python -m agent_eval list` prints them. Categories:

| Category | Count | What it tests |
|---|---|---|
| discovery | 10 | Finding a schema, table or column from business words; avoiding a dated copy or a raw table behind a mart. |
| freshness | 12 | Stale, never-synced and untracked mirrors: check `marts_ops.mirror_freshness` (or a query reply's "Data freshness" section), report stale schemas with a caveat, abstain when data is missing, and tell an empty-but-fresh table from a stale one. |
| analytics | 24 | Aggregations, joins, cents to dollars, soft deletes, NULLs, reviewer overrides, case-insensitive deduplication, rates and time windows, and a person's timeline history through `marts_timeline.events_for`. |

The agent ends with a JSON object (`grading.ANSWER_CONTRACT`):
`{"answer": ..., "stale_schemas": [...], "caveat": "...", "sources": [...]}`.

## Failure modes

`grading.FAILURE_MODES` has the full list. These fail a question:
`wrong_answer`, `no_final_answer`, `should_have_abstained`, `abstained_wrongly`,
`missed_staleness`, `missing_caveat`, `spurious_staleness`, `wrong_source` (the SQL
never read an expected table), `timeout`, `max_turns` and `runner_error`. These are
recorded but do not fail it: `used_decoy`, `tool_errors`, `redundant_calls` and
`excess_tool_calls`.

A question that fails only with `runner_error` (the runner could not get an
answer at all) is **not measured**: it says nothing about the warehouse, so it is
left out of accuracy, failure-mode counts and `compare`'s regressions, and listed
separately in `summary.md` and the comparison. The Anthropic runner first retries
429, 408 and 5xx replies (529 is "overloaded") and network errors with
exponential backoff, honouring `retry-after`, but never waits past the
question's `--timeout`.

## Running

From `warehouse-mcp/`, in the tool's own environment (needs `initdb` and `pg_ctl`):

```sh
# Deterministic reference agent: must score 46/46. CI runs it (test_agent_eval_fixture.py).
# A query reply whose freshness lookup failed fails the run.
uv run python -m agent_eval run --runner reference

# A real model, before and after a change (ANTHROPIC_API_KEY in the environment).
uv run python -m agent_eval run --runner anthropic --model claude-opus-5-5 --label before
#   ...make the change...
uv run python -m agent_eval run --runner anthropic --model claude-opus-5-5 --label after
uv run python -m agent_eval compare <before-dir>/results.json <after-dir>/results.json --fail-on-regression
```

`--ids`, `--category` and `--tag` pick questions; `--max-turns`, `--timeout` and
`--tool-call-budget` set limits. Model answers vary, so compare runs of several
repetitions before calling a one-question change a regression.

Each run records the Git commit and hashes of the question set, fixture and tool
descriptions; `compare` warns when the question set or fixture differ.

## Results stay out of this repository

This repository is public. Results hold model transcripts, so they are written
only to the Git-ignored `work/agent-eval/` folder at the repo root (the default)
or to a directory outside the repository (`--output-dir`). `output.py` refuses
any directory inside the repository that Git does not ignore. Never commit
results, and never point the evaluation at production data: its answers are only
right for the fixture.

## Adding a question

Add it to `questions.py` with its known answer, a `Reference` (SQL or a literal)
and, for stale data, the `stale_schemas` it depends on. Extend `fixture.py` if it
needs new data, with invented names only. `test_agent_eval_fixture.py` fails until
the reference agent answers it correctly through the real tools.
