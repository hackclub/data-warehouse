"""bin/warehouse-smoke and the program it runs in the app container.

A stub ssh and docker stand in for the warehouse host, and a local fake GraphQL
server stands in for the Dagster webserver. The GraphQL documents are checked
against Dagster's own schema, and the smoke assets against the loaded definitions.
All values are synthetic.
"""

from __future__ import annotations

import ast
import importlib.machinery
import importlib.util
import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
TOOL = REPO_ROOT / "bin" / "warehouse-smoke"
CONTAINER_SOURCE = REPO_ROOT / "bin" / "_warehouse_smoke_container.py"
APP_CONTAINER = "fake-app"

STUB_SSH = """#!/bin/sh
# Like real ssh: drop the host, join the rest and hand it to a shell.
printf '%s\\n' "ssh $*" >> "$STUB_LOG"
shift
exec sh -c "$*"
"""

STUB_DOCKER = """#!{python}
import json, os, subprocess, sys
args = sys.argv[1:]
with open(os.environ["STUB_LOG"], "a") as log:
    log.write("docker " + json.dumps(args) + "\\n")
if args[0] == "ps":
    print(os.environ["STUB_CONTAINERS"].replace(",", "\\n"))
    sys.exit(0)
assert args[:2] == ["exec", "-i"] and args[3:] == ["/app/.venv/bin/python", "-"], args
program = sys.stdin.read()
url = 'GRAPHQL_URL = "http://localhost:3000/graphql"'
assert url in program
program = program.replace(url, "GRAPHQL_URL = " + repr(os.environ["STUB_GRAPHQL_URL"]), 1)
sys.exit(subprocess.run([sys.executable, "-"], input=program, text=True).returncode)
"""


def _load(name: str, path: Path):
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


smoke = _load("_warehouse_smoke_container", CONTAINER_SOURCE)


class FakeDagster:
    """Answers launchRun and runOrError like the Dagster webserver."""

    def __init__(self):
        self.requests: list[dict] = []
        self.launch_reply: dict = {"__typename": "LaunchRunSuccess", "run": {"runId": "run-1"}}
        self.statuses = ["QUEUED", "STARTED", "SUCCESS"]
        self.materialized: list[list[str]] | None = None
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fake.requests.append(body)
                if "launchRun" in body["query"]:
                    data = {"launchRun": fake.launch_reply}
                else:
                    status = fake.statuses.pop(0) if len(fake.statuses) > 1 else fake.statuses[0]
                    selected = fake.requests[0]["variables"]["params"]["selector"].get("assetSelection", [])
                    paths = fake.materialized if fake.materialized is not None else [a["path"] for a in selected]
                    data = {
                        "runOrError": {
                            "__typename": "Run",
                            "status": status,
                            "stepStats": [
                                {"stepKey": "stardance_ahoy_warehouse_mirror", "status": "SUCCESS", "startTime": 1.0, "endTime": 3.0}
                            ],
                            "assetMaterializations": [{"assetKey": {"path": p}} for p in paths],
                        }
                    }
                out = json.dumps({"data": data}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/graphql"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


class Host:
    def __init__(self, root: Path, dagster: FakeDagster):
        self.root = root
        self.log = root / "stub.log"
        stub_bin = root / "stub-bin"
        stub_bin.mkdir()
        for name, content in (("ssh", STUB_SSH), ("docker", STUB_DOCKER.format(python=sys.executable))):
            (stub_bin / name).write_text(content)
            (stub_bin / name).chmod(0o755)
        dotenv = root / "fake.env"
        dotenv.write_text("")
        self.env = {
            "PATH": f"{stub_bin}:{os.environ['PATH']}",
            "HOME": str(root),
            "WAREHOUSE_DOTENV": str(dotenv),
            "WAREHOUSE_SSH_RELAY": "ssh fake-relay ssh fake-host",
            "WAREHOUSE_APP_CONTAINER": APP_CONTAINER,
            "STUB_LOG": str(self.log),
            "STUB_CONTAINERS": f"{APP_CONTAINER}-20261211,{APP_CONTAINER}-proxy,unrelated",
            "STUB_GRAPHQL_URL": dagster.url,
        }

    def run(self, *args: str, **env) -> subprocess.CompletedProcess:
        return subprocess.run(
            [str(TOOL), *args],
            env={**self.env, **env},
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=120,
        )

    def logged(self) -> str:
        return self.log.read_text() if self.log.exists() else ""


@pytest.fixture
def dagster():
    fake = FakeDagster()
    yield fake
    fake.server.shutdown()


@pytest.fixture
def host(tmp_path, dagster):
    return Host(tmp_path, dagster)


FAST = ("--poll-seconds", "2")


def test_tool_is_executable():
    assert os.access(TOOL, os.X_OK)


def test_plan_prints_the_engines_and_touches_nothing(host):
    result = host.run("plan")
    assert result.returncode == 0, result.stderr
    assert "job: materialize_frequent_job" in result.stdout
    for line in ("stardance_ahoy_warehouse_mirror  (sling)", "finance_2026_analytics/metadata  (dbt)"):
        assert line in result.stdout
    assert host.logged() == ""


@pytest.mark.parametrize(
    "args, message",
    [
        (["run"], "--reason is required"),
        (["--reason", "x", "run", "--asset", "a/b"], "--asset needs --job"),
        (["--reason", "x", "run", "--job", "materialize_all_assets_job"], "--job needs --asset"),
        (["--reason", "x", "run", "--job", "warehouse_reader_grant_drift_job"], "--job needs --asset"),
        (["plan", "--job", "materialize_all_assets_job"], "--job needs --asset"),
        (
            ["--reason", "x", "run", "--job", "warehouse_access_reconcile_job", "--asset", "a"],
            "op job with no assets: drop --asset",
        ),
        (["--reason", "x", "run", "--job", "j", "--asset", "a//b"], "is not an asset key"),
        (["--reason", "x", "run", "--timeout-minutes", "999"], "--timeout-minutes"),
    ],
)
def test_refuses_before_touching_the_host(host, args, message):
    result = host.run(*args)
    assert result.returncode == 2
    assert message in result.stderr
    assert host.logged() == ""


def test_smoke_launches_one_subset_run_and_passes_in_one_ssh_session(host, dagster):
    result = host.run("--reason", "deploy check", "run", *FAST)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "PASSED: run run-1 materialized all 2 assets" in result.stdout
    launch = dagster.requests[0]["variables"]["params"]
    assert launch["selector"] == {
        "repositoryLocationName": "orpheus_engine",
        "repositoryName": "__repository__",
        "jobName": "materialize_frequent_job",
        "assetSelection": [{"path": list(p)} for p in smoke.SMOKE_ASSETS],
    }
    assert launch["executionMetadata"]["tags"] == [{"key": "orpheus/smoke-reason", "value": "deploy-check"}]
    # No orpheus/serial-job override: the run keeps the job's own serial tag.
    assert not any(t["key"] == "orpheus/serial-job" for t in launch["executionMetadata"]["tags"])
    assert sum(line.startswith("ssh fake-relay ") for line in host.logged().splitlines()) == 1


def test_targeted_subset_uses_the_named_job_and_assets(host, dagster):
    result = host.run(
        "--reason", "fix", "run", "--job", "materialize_all_assets_job",
        "--asset", "loops_mailing_lists", "--asset", "a/b", *FAST,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    selector = dagster.requests[0]["variables"]["params"]["selector"]
    assert selector["jobName"] == "materialize_all_assets_job"
    assert selector["assetSelection"] == [{"path": ["loops_mailing_lists"]}, {"path": ["a", "b"]}]


def test_fails_when_an_asset_did_not_materialize(host, dagster):
    dagster.materialized = [["stardance_ahoy_warehouse_mirror"]]
    result = host.run("--reason", "x", "run", *FAST)
    assert result.returncode == 1
    assert "not materialized: finance_2026_analytics/metadata" in result.stdout


def test_fails_when_the_run_fails(host, dagster):
    dagster.statuses = ["STARTED", "FAILURE"]
    result = host.run("--reason", "x", "run", *FAST)
    assert result.returncode == 1
    assert "ended FAILURE" in result.stdout


def test_launch_refusal_exits_2(host, dagster):
    dagster.launch_reply = {"__typename": "InvalidSubsetError", "message": "not in job"}
    result = host.run("--reason", "x", "run", "--job", "j", "--asset", "nope", *FAST)
    assert result.returncode == 2
    assert "launch refused" in result.stderr and "not in job" in result.stderr


def test_time_limit_leaves_the_run_running_and_exits_3(host, dagster):
    dagster.statuses = ["STARTED"]
    result = host.run("--reason", "x", "run", "--timeout-minutes", "0.05", *FAST)
    assert result.returncode == 3
    assert "left running, not cancelled" in result.stdout
    assert not any("terminate" in r["query"].lower() for r in dagster.requests)


def test_refuses_when_the_app_container_is_not_unique(host):
    result = host.run("--reason", "x", "run", STUB_CONTAINERS=f"{APP_CONTAINER}-1,{APP_CONTAINER}-2")
    assert result.returncode == 2 and "expected one running container" in result.stderr


OP_JOB = "warehouse_access_reconcile_job"


def test_plan_of_an_op_job_touches_nothing(host):
    result = host.run("plan", "--job", OP_JOB)
    assert result.returncode == 0, result.stderr
    assert f"job: {OP_JOB}" in result.stdout and "op job: the whole job, no assets" in result.stdout
    assert host.logged() == ""


def test_op_job_launches_whole_without_asset_selection_and_passes_on_success(host, dagster):
    result = host.run("--reason", "access reconcile check", "run", "--job", OP_JOB, *FAST)
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"PASSED: run run-1 of op job {OP_JOB} ended SUCCESS" in result.stdout
    launch = dagster.requests[0]["variables"]["params"]
    assert launch["selector"] == {
        "repositoryLocationName": "orpheus_engine",
        "repositoryName": "__repository__",
        "jobName": OP_JOB,
    }
    # The reason is kept; the job's own serial tag applies because nothing overrides it.
    assert launch["executionMetadata"]["tags"] == [{"key": "orpheus/smoke-reason", "value": "access-reconcile-check"}]
    assert sum(line.startswith("ssh fake-relay ") for line in host.logged().splitlines()) == 1


def test_op_job_fails_when_the_run_fails(host, dagster):
    dagster.statuses = ["STARTED", "FAILURE"]
    result = host.run("--reason", "x", "run", "--job", OP_JOB, *FAST)
    assert result.returncode == 1
    assert "ended FAILURE" in result.stdout


def test_container_refuses_an_unlisted_op_job_and_assets_on_an_op_job(dagster, monkeypatch):
    import base64

    monkeypatch.setattr(smoke, "GRAPHQL_URL", dagster.url)
    for job, assets in (("materialize_all_assets_job", []), (OP_JOB, [["a"]])):
        payload = {"job": job, "assets": assets, "reason": "x", "timeout_seconds": 5, "poll_seconds": 2}
        assert smoke.container_main(base64.b64encode(json.dumps(payload).encode()).decode()) == 2
    assert dagster.requests == []
    assert "assetSelection" not in smoke.launch_params(OP_JOB, [], "x")["selector"]
    assert smoke.launch_params("j", [("a", "b")], "x")["selector"]["assetSelection"] == [{"path": ["a", "b"]}]


def test_allowed_op_jobs_are_real_op_jobs_with_a_serial_tag():
    from orpheus_engine.definitions import defs

    repo = defs.get_repository_def()
    for name in smoke.OP_JOBS:
        job = repo.get_job(name)
        assert not job.asset_layer.selected_asset_keys, name
        assert job.tags.get("orpheus/serial-job") == name
        assert job.tags.get("dagster/max_retries") == "0"


def test_graphql_documents_match_dagsters_schema():
    from dagster_graphql.schema import create_schema
    from graphql import parse, validate

    schema = create_schema().graphql_schema
    for document in (smoke.LAUNCH, smoke.STATUS):
        assert validate(schema, parse(document)) == []


def test_container_program_is_standard_library_only():
    tree = ast.parse(CONTAINER_SOURCE.read_text())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
    assert imported <= set(sys.stdlib_module_names)


_DEFS_SCRIPT = """
import json, shutil
from dagster import AssetKey
import orpheus_engine.defs.dbt.definitions as dbt_defs
from orpheus_engine.definitions import defs
from orpheus_engine import schedules
try:
    graph = defs.resolve_asset_graph()
    frequent = schedules.FREQUENT_SELECTION.resolve(graph)
    keys = [AssetKey(list(p)) for p in json.loads(SMOKE)]
    out = {}
    for key in keys:
        node = graph.get(key)
        out["/".join(key.path)] = {
            "in_frequent": key in frequent,
            # dbt assets declare kinds; the dlt and Sling assets set compute_kind on the op.
            "kinds": sorted(set(node.kinds) | {node.assets_def.op.tags.get("dagster/compute_kind", "")} - {""}),
            "parents": sorted("/".join(k.path) for k in node.parent_keys),
        }
    print(json.dumps(out))
finally:
    shutil.rmtree(getattr(dbt_defs, "DBT_PROFILES_DIR_PATH", "") or "/nonexistent", ignore_errors=True)
"""


def test_smoke_assets_exist_in_the_frequent_job_one_per_engine():
    env = os.environ.copy()
    env["WAREHOUSE_COOLIFY_URL"] = "postgresql://stub:stub@127.0.0.1:5432/stub"
    env.setdefault("HACK_CLUBBERS_LOCATION_SALT", "test-salt-for-dagster-load")
    venv_bin = str(Path(sys.executable).parent)
    env["PATH"] = f"{venv_bin}{os.pathsep}{env.get('PATH', '')}"
    script = f"SMOKE = {json.dumps(json.dumps(smoke.SMOKE_ASSETS))}\n{_DEFS_SCRIPT}"
    result = subprocess.run(
        [sys.executable, "-c", script], cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=180
    )
    assert result.returncode == 0, result.stderr[-4000:]
    found = json.loads(result.stdout.strip().splitlines()[-1])
    assert smoke.SMOKE_JOB == "materialize_frequent_job"
    assert all(info["in_frequent"] for info in found.values()), found
    for key, engine in smoke.SMOKE_ENGINES.items():
        assert engine in found[key]["kinds"], (key, found[key])
    # Each smoke asset's in-job parents are in the subset, so the run needs nothing else.
    selected = set(found)
    assert found["stardance_ahoy_warehouse_mirror"]["parents"] == []
    # Its only upstream is the finance sheets sync, which runs in its own job.
    assert found["finance_2026_analytics/metadata"]["parents"] in ([], ["finance_2026_sheets_sync"])
