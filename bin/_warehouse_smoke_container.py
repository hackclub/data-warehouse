"""The smoke selection, and the program bin/warehouse-smoke runs in the app container.

Standard library only. bin/warehouse-smoke imports this file for the selection and
sends its text to the container's Python on stdin, with a call to container_main
added at the end. Inside the container it talks to the Dagster webserver on
localhost, launches one subset run (or one whole run of an allowed op job), waits
for it, and checks that every selected asset materialized (an op job: that it
ended SUCCESS). It never cancels or retries a run.
"""

import base64
import json
import sys
import time
import urllib.error
import urllib.request

APP_ROOT = "/app"
GRAPHQL_URL = "http://localhost:3000/graphql"
LOCATION = "orpheus_engine"
REPOSITORY = "__repository__"

# The engine smoke: one fast asset per engine in materialize_frequent_job (Sling
# and dbt). dlt now loads only Loops, in the 6-hourly job, and the native Airtable
# sync has its own jobs: smoke it with --job airtable_hot_sync_job --asset
# airtable_hot_sync.
# Launching them as a subset of that job gives the run the job's
# orpheus/serial-job tag, so Dagster queues it behind (or ahead of) the 15-minute
# run instead of syncing the same assets twice at once.
SMOKE_JOB = "materialize_frequent_job"
SMOKE_ASSETS = (
    # Sling: incremental Stardance Ahoy mirror. It also resolves the shared Sling
    # resource, so an unset program database setting fails it.
    ("stardance_ahoy_warehouse_mirror",),
    # dbt: a three-row table of the finance sheets' sync times. Its upstream
    # (finance_2026_sheets_sync) runs in its own job, not this one.
    ("finance_2026_analytics", "metadata"),
)
SMOKE_ENGINES = {
    "stardance_ahoy_warehouse_mirror": "sling",
    "finance_2026_analytics/metadata": "dbt",
}

# Op jobs (no assets) the smoke may launch whole, with no --asset. Launched whole,
# the run carries the job's own tags (orpheus/serial-job, dagster/max_retries), and
# it passes when it ends SUCCESS: there is no materialization to check.
# warehouse_access_reconcile_job: per-person Postgres roles and grants
# (orpheus_engine/defs/warehouse_access/). It is idempotent and advisory-locked,
# so an extra run beside a scheduled one is skipped or a no-op.
# warehouse_limited_scopes_job: the limited permission scopes' wh_s_ roles and
# marts_scope_* views (limited_scopes.py); idempotent and advisory-locked too.
OP_JOBS = ("warehouse_access_reconcile_job", "warehouse_limited_scopes_job")

TERMINAL = {"SUCCESS", "FAILURE", "CANCELED"}

LAUNCH = """
mutation Launch($params: ExecutionParams!) {
  launchRun(executionParams: $params) {
    __typename
    ... on LaunchRunSuccess { run { runId } }
    ... on PythonError { message }
    ... on InvalidSubsetError { message }
    ... on RunConfigValidationInvalid { errors { message } }
    ... on PipelineNotFoundError { message }
    ... on UnauthorizedError { message }
    ... on InvalidStepError { invalidStepKey }
    ... on InvalidOutputError { invalidOutputName }
    ... on RunConflict { message }
    ... on PresetNotFoundError { message }
    ... on ConflictingExecutionParamsError { message }
    ... on NoModeProvidedError { message }
  }
}
"""

STATUS = """
query Status($runId: ID!) {
  runOrError(runId: $runId) {
    __typename
    ... on Run {
      status
      stepStats { stepKey status startTime endTime }
      assetMaterializations { assetKey { path } }
    }
    ... on RunNotFoundError { message }
    ... on PythonError { message }
  }
}
"""


def launch_params(job, assets, reason):
    """An asset subset of job, or (no assets) the whole op job: no assetSelection at all."""
    selector = {
        "repositoryLocationName": LOCATION,
        "repositoryName": REPOSITORY,
        "jobName": job,
    }
    if assets:
        selector["assetSelection"] = [{"path": list(path)} for path in assets]
    return {
        "selector": selector,
        "executionMetadata": {"tags": [{"key": "orpheus/smoke-reason", "value": reason}]},
    }


def missing_materializations(assets, materialized_paths):
    seen = {tuple(path) for path in materialized_paths}
    return ["/".join(path) for path in assets if tuple(path) not in seen]


def _gql(query, variables, timeout=30):
    body = json.dumps({"query": query, "variables": variables}).encode()
    request = urllib.request.Request(
        GRAPHQL_URL, data=body, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        reply = json.loads(response.read().decode())
    if reply.get("errors"):
        raise RuntimeError("GraphQL errors: " + json.dumps(reply["errors"])[:500])
    return reply["data"]


def _say(message):
    print(f"warehouse-smoke: {message}", flush=True)


def container_main(payload_b64):
    payload = json.loads(base64.b64decode(payload_b64))
    job = payload["job"]
    assets = [tuple(path) for path in payload["assets"]]
    deadline = time.monotonic() + payload["timeout_seconds"]
    if not assets and job not in OP_JOBS:
        print(f"warehouse-smoke: {job} is not an allowed op job; name its assets", file=sys.stderr)
        return 2
    if assets and job in OP_JOBS:
        print(f"warehouse-smoke: {job} is an op job with no assets; launch it without assets", file=sys.stderr)
        return 2

    try:
        launched = _gql(LAUNCH, {"params": launch_params(job, assets, payload["reason"])})["launchRun"]
    except (urllib.error.URLError, OSError, RuntimeError, ValueError) as error:
        print(f"warehouse-smoke: could not reach Dagster's GraphQL: {error}", file=sys.stderr)
        return 2
    if launched.get("__typename") != "LaunchRunSuccess":
        print(f"warehouse-smoke: launch refused: {json.dumps(launched)[:500]}", file=sys.stderr)
        return 2
    run_id = launched["run"]["runId"]
    what = f"{len(assets)} assets" if assets else "op job, whole"
    _say(f"launched run {run_id} of {job} ({what}); waiting")

    run = None
    last_status = None
    while time.monotonic() < deadline:
        try:
            run = _gql(STATUS, {"runId": run_id})["runOrError"]
        except (urllib.error.URLError, OSError, RuntimeError, ValueError) as error:
            _say(f"status check failed, will retry: {error}")
            run = None
        if run and run.get("__typename") == "Run":
            if run["status"] != last_status:
                last_status = run["status"]
                _say(f"run {run_id}: {last_status}")
            if run["status"] in TERMINAL:
                break
        time.sleep(payload["poll_seconds"])
    else:
        _say(f"run {run_id} still {last_status} at the time limit; left running, not cancelled")
        return 3

    for step in run["stepStats"]:
        took = ""
        if step.get("startTime") and step.get("endTime"):
            took = f" in {step['endTime'] - step['startTime']:.0f}s"
        _say(f"step {step['stepKey']}: {step['status']}{took}")
    missing = missing_materializations(
        assets, [m["assetKey"]["path"] for m in run["assetMaterializations"]]
    )
    if run["status"] != "SUCCESS" or missing:
        _say(
            f"FAILED: run {run_id} ended {run['status']}"
            + (f"; not materialized: {', '.join(missing)}" if missing else "")
        )
        return 1
    if not assets:
        _say(f"PASSED: run {run_id} of op job {job} ended SUCCESS")
        return 0
    _say(f"PASSED: run {run_id} materialized all {len(assets)} assets")
    return 0
