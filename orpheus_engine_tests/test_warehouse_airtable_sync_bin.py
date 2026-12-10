"""bin/warehouse-airtable-sync and the program it runs in the app container.

A stub ssh and docker stand in for the warehouse host, and a stub interpreter
stands in for the container's Python: it imports airtable_sync from the uploaded
tree and parses the argv it was given, but never reaches a database or Airtable.
All values are synthetic.
"""

from __future__ import annotations

import ast
import base64
import importlib.machinery
import importlib.util
import io
import json
import os
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
TOOL = REPO_ROOT / "bin" / "warehouse-airtable-sync"
CONTAINER_SOURCE = REPO_ROOT / "bin" / "_warehouse_airtable_sync_container.py"
APP_CONTAINER = "fake-app"

FAKE_SYNC_PAT = "synthetic-airtable-sync-pat-for-tests"
FAKE_PAT = "synthetic-airtable-pat-for-tests"
FAKE_ENTERPRISE_PAT = "synthetic-enterprise-pat-for-tests"
FAKE_ACCOUNT = "entSyntheticAcct1"
FAKE_CONTAINER_URL = "postgres://sync_login:synthetic-container-password@db.example.test/warehouse"
CONTAINER_OWN_PAT = "synthetic-container-own-pat"
SECRETS = (FAKE_SYNC_PAT, FAKE_PAT, FAKE_ENTERPRISE_PAT, "synthetic-container-password", CONTAINER_OWN_PAT)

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
with open(os.environ["STUB_PROGRAM"], "w") as handle:
    handle.write(program)
assert 'APP_ROOT = "/app"' in program
program = program.replace('APP_ROOT = "/app"', "APP_ROOT = " + repr(os.environ["STUB_APP_ROOT"]), 1)
# The container has its own environment: nothing from the caller's shell, plus
# its own Airtable token and a warehouse override that must both be dropped.
env = {{k: v for k, v in os.environ.items() if not k.startswith("AIRTABLE_")}}
env["TMPDIR"] = env["STUB_CONTAINER_TMP"]
env["AIRTABLE_SYNC_WAREHOUSE_URL"] = "postgres://must-not-be-used.example.test/x"
env["AIRTABLE_PERSONAL_ACCESS_TOKEN"] = {own_pat!r}
if env.get("STUB_CONTAINER_URL"):
    env["WAREHOUSE_COOLIFY_URL"] = env["STUB_CONTAINER_URL"]
sys.exit(subprocess.run([sys.executable, "-"], input=program, text=True, env=env).returncode)
"""

# The container's /app/.venv/bin/python: reports what it was given, then exits.
STUB_APP_PYTHON = """#!{python}
import json, os, sys
script, rest = sys.argv[1], sys.argv[2:]
from orpheus_engine.defs.airtable_sync import cli
import orpheus_engine.permission_grants as grants
parsed = cli.build_parser().parse_args(rest)
print(json.dumps({{
    "script": script,
    "rest": rest,
    "command": parsed.command,
    "cwd": os.getcwd(),
    "cli_file": cli.__file__,
    "grants_file": grants.__file__,
    "dagster_loaded": "dagster" in sys.modules,
    "pythonpath": os.environ.get("PYTHONPATH"),
    "unbuffered": os.environ.get("PYTHONUNBUFFERED"),
    "pgappname": os.environ.get("PGAPPNAME"),
    "application_name": os.environ.get("AIRTABLE_SYNC_APPLICATION_NAME"),
    "warehouse_override": "AIRTABLE_SYNC_WAREHOUSE_URL" in os.environ,
    "has_warehouse_url": bool(os.environ.get("WAREHOUSE_COOLIFY_URL")),
    "pat_ok": os.environ.get("AIRTABLE_PERSONAL_ACCESS_TOKEN") == {pat!r},
    "has_pat": "AIRTABLE_PERSONAL_ACCESS_TOKEN" in os.environ,
    "sync_pat_ok": os.environ.get("AIRTABLE_SYNC_PAT") == {sync_pat!r},
    "has_sync_pat": "AIRTABLE_SYNC_PAT" in os.environ,
    "enterprise_ok": os.environ.get("AIRTABLE_ENTERPRISE_PAT") == {ent!r},
    "has_enterprise": "AIRTABLE_ENTERPRISE_PAT" in os.environ,
    "account": os.environ.get("AIRTABLE_ENTERPRISE_ACCOUNT_ID"),
    "stdin": sys.stdin.read(),
}}))
sys.exit(int(os.environ.get("STUB_SYNC_EXIT", "0")))
"""


def _load_tool(name: str, path: Path):
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    try:
        loader.exec_module(module)
    finally:
        sys.path.remove(str(path.parent))
    return module


class Host:
    def __init__(self, root: Path):
        self.root = root
        self.log = root / "stub.log"
        self.program = root / "program.py"
        self.container_tmp = root / "container-tmp"
        self.container_tmp.mkdir()
        self.app_root = root / "app"
        (self.app_root / ".venv" / "bin").mkdir(parents=True)
        stub_bin = root / "stub-bin"
        stub_bin.mkdir()
        self._executable(stub_bin / "ssh", STUB_SSH)
        self._executable(stub_bin / "docker", STUB_DOCKER.format(python=sys.executable, own_pat=CONTAINER_OWN_PAT))
        self._executable(
            self.app_root / ".venv" / "bin" / "python",
            STUB_APP_PYTHON.format(
                python=sys.executable,
                pat=FAKE_PAT,
                sync_pat=FAKE_SYNC_PAT,
                ent=FAKE_ENTERPRISE_PAT,
            ),
        )
        self.dotenv = root / "fake.env"
        self.dotenv.write_text("")
        self.env = {
            "PATH": f"{stub_bin}:{os.environ['PATH']}",
            "HOME": str(root),
            "WAREHOUSE_DOTENV": str(self.dotenv),
            "WAREHOUSE_SSH_RELAY": "ssh fake-relay ssh fake-host",
            "WAREHOUSE_APP_CONTAINER": APP_CONTAINER,
            "STUB_LOG": str(self.log),
            "STUB_PROGRAM": str(self.program),
            "STUB_CONTAINERS": f"{APP_CONTAINER}-20261106,{APP_CONTAINER}-proxy,unrelated",
            "STUB_APP_ROOT": str(self.app_root),
            "STUB_CONTAINER_TMP": str(self.container_tmp),
            "STUB_CONTAINER_URL": FAKE_CONTAINER_URL,
            "AIRTABLE_PERSONAL_ACCESS_TOKEN": FAKE_PAT,
            "AIRTABLE_ENTERPRISE_PAT": FAKE_ENTERPRISE_PAT,
            "AIRTABLE_ENTERPRISE_ACCOUNT_ID": FAKE_ACCOUNT,
        }

    @staticmethod
    def _executable(path: Path, content: str) -> None:
        path.write_text(content)
        path.chmod(0o755)

    def run(self, *args: str, stdin_input: str | None = None, **env) -> subprocess.CompletedProcess:
        merged = {**self.env, **env}
        merged = {k: v for k, v in merged.items() if v is not None}
        return subprocess.run(
            [str(TOOL), *args], env=merged, cwd=self.root, input=stdin_input,
            capture_output=True, text=True, timeout=120,
        )

    def logged(self) -> str:
        return self.log.read_text() if self.log.exists() else ""


@pytest.fixture
def host(tmp_path):
    return Host(tmp_path)


def _report(result: subprocess.CompletedProcess) -> dict:
    return json.loads(result.stdout.strip().splitlines()[-1])


def _assert_no_secrets(host: Host, *texts: str) -> None:
    combined = host.logged() + "".join(texts)
    for secret in SECRETS:
        assert secret not in combined


def test_tool_is_executable():
    assert os.access(TOOL, os.X_OK)


def test_requires_elevated_and_a_reason_before_touching_the_host(host):
    result = host.run("status")
    assert result.returncode == 2 and '--elevated --reason "<why>" status' in result.stderr
    for args in (["--elevated", "status"], ["--elevated", "--reason", " !! ", "status"]):
        result = host.run(*args)
        assert result.returncode == 2 and "--reason is required" in result.stderr
    assert host.logged() == ""


@pytest.mark.parametrize("command", ["daemon", "drop-everything"])
def test_refuses_other_commands(host, command):
    result = host.run("--elevated", "--reason", "x", command)
    assert result.returncode == 2
    assert "--elevated runs only" in result.stderr
    assert "reconcile" in result.stderr and "run-hot" in result.stderr and "run-once" in result.stderr
    assert host.logged() == ""


@pytest.mark.parametrize(
    "flag",
    ["--warehouse-url", "--warehouse-url=postgres://x", "--warehouse", "--token", "--pat=abc",
     "--sync-pat", "--sync-pat=xyz", "--enterprise-pat", "--api-key", "--password",
     "--ssh-relay", "--ssh-relay-cmd=ssh x"],
)
def test_refuses_secret_and_connection_flags_on_argv(host, flag):
    for command in ("sync-catalog", "sync-permissions", "status"):
        result = host.run("--elevated", "--reason", "x", command, flag, "value")
        assert result.returncode == 2, result.stderr
        assert "is not allowed here" in result.stderr
    assert host.logged() == ""


def test_needs_the_tokens_in_the_environment_and_never_prints_them(host):
    result = host.run("--elevated", "--reason", "x", "sync-catalog", AIRTABLE_PERSONAL_ACCESS_TOKEN=None)
    assert result.returncode == 2 and "AIRTABLE_SYNC_PAT or AIRTABLE_PERSONAL_ACCESS_TOKEN" in result.stderr
    result = host.run("--elevated", "--reason", "x", "sync-permissions", AIRTABLE_ENTERPRISE_PAT="")
    assert result.returncode == 2 and "AIRTABLE_SYNC_PAT or AIRTABLE_ENTERPRISE_PAT" in result.stderr
    result = host.run("--elevated", "--reason", "x", "sync-permissions", AIRTABLE_ENTERPRISE_ACCOUNT_ID=None)
    assert result.returncode == 2 and "AIRTABLE_ENTERPRISE_ACCOUNT_ID" in result.stderr
    result = host.run("--elevated", "--reason", "x", "run-hot", AIRTABLE_PERSONAL_ACCESS_TOKEN=None)
    assert result.returncode == 2 and "AIRTABLE_SYNC_PAT or AIRTABLE_PERSONAL_ACCESS_TOKEN" in result.stderr
    _assert_no_secrets(host, result.stdout, result.stderr)
    assert host.logged() == ""


def test_unified_sync_pat_works_for_all_commands(host):
    for cmd, extra_args in (
        ("sync-catalog", []),
        ("sync-permissions", []),
        ("run-hot", []),
        ("run-warm-cold", []),
        ("reconcile", []),
        ("run-once", ["--base-id", "appSynthBase00001"]),
    ):
        res = host.run(
            "--elevated",
            "--reason",
            f"test-{cmd}",
            cmd,
            *extra_args,
            AIRTABLE_SYNC_PAT=FAKE_SYNC_PAT,
            AIRTABLE_PERSONAL_ACCESS_TOKEN=None,
            AIRTABLE_ENTERPRISE_PAT=None,
        )
        assert res.returncode == 0, res.stderr
        rep = _report(res)
        assert rep["command"] == cmd
        assert rep["sync_pat_ok"] is True
        assert rep["dagster_loaded"] is False
    _assert_no_secrets(host, res.stdout, res.stderr)


def test_sync_catalog_runs_the_uploaded_tree_in_the_container(host):
    result = host.run(
        "--elevated", "--reason", "canary: catalog $(touch pwned)",
        "sync-catalog", "--base-id", "appSynthBase00001",
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert not (host.root / "pwned").exists()
    assert "elevated airtable_sync sync-catalog from commit" in result.stderr
    assert "reason: canary:-catalog-touch-pwned" in result.stderr

    report = _report(result)
    work_dir = report["cwd"]
    assert work_dir.startswith(str(host.container_tmp))
    assert report["script"] == os.path.join(work_dir, "scripts", "airtable_sync.py")
    assert report["rest"] == ["--verbose", "sync-catalog", "--base-id", "appSynthBase00001"]
    assert report["command"] == "sync-catalog"
    assert report["cli_file"].startswith(work_dir) and report["grants_file"].startswith(work_dir)
    assert report["dagster_loaded"] is False
    assert report["pythonpath"].split(os.pathsep)[0] == work_dir
    assert report["unbuffered"] == "1"
    assert report["pgappname"] == "elevated-airtable-sync:canary:-catalog-touch-pwned"
    assert report["application_name"] == report["pgappname"]
    # Writes go through the container's own login, never an override.
    assert report["has_warehouse_url"] and not report["warehouse_override"]
    # The caller's PAT replaces the container's own; optional enterprise vars ride along.
    assert report["pat_ok"] and report["enterprise_ok"] and report["account"] == FAKE_ACCOUNT
    assert report["stdin"] == ""

    assert f'"exec", "-i", "{APP_CONTAINER}-20261106", "/app/.venv/bin/python", "-"' in host.logged()
    _assert_no_secrets(host, result.stdout, result.stderr)
    assert list(host.container_tmp.iterdir()) == []


def test_commands_get_only_the_tokens_they_need(host):
    result = host.run("--elevated", "--reason", "check", "status")
    assert result.returncode == 0, result.stderr
    report = _report(result)
    # Even the container's own Airtable token is dropped for keyless commands.
    assert not report["has_pat"] and not report["has_enterprise"] and report["account"] is None

    result = host.run("--elevated", "--reason", "perms", "sync-permissions", "--workspace-id", "wspSynth0001",
                      AIRTABLE_PERSONAL_ACCESS_TOKEN=None)
    assert result.returncode == 0, result.stderr
    report = _report(result)
    assert report["enterprise_ok"] and report["account"] == FAKE_ACCOUNT and not report["has_pat"]
    assert report["rest"] == ["--verbose", "sync-permissions", "--workspace-id", "wspSynth0001"]

    result = host.run("--elevated", "--reason", "catalog", "sync-catalog",
                      AIRTABLE_ENTERPRISE_PAT=None, AIRTABLE_ENTERPRISE_ACCOUNT_ID=None)
    assert result.returncode == 0, result.stderr
    report = _report(result)
    assert report["pat_ok"] and not report["has_enterprise"]
    _assert_no_secrets(host, result.stdout, result.stderr)


def test_apply_approval_forwards_the_spec_on_stdin(host, tmp_path):
    spec_json = json.dumps({"schema_version": 1, "base_id": "appSynthBase00001"})
    res = host.run("--elevated", "--reason", "apply-v1", "apply-approval", "--stdin", stdin_input=spec_json,
                   AIRTABLE_PERSONAL_ACCESS_TOKEN=None, AIRTABLE_ENTERPRISE_PAT=None)
    assert res.returncode == 0, res.stderr
    rep = _report(res)
    assert rep["rest"] == ["--verbose", "apply-approval", "--stdin"] and rep["stdin"] == spec_json
    assert not rep["has_pat"] and not rep["has_enterprise"]

    spec_file = tmp_path / "approval.json"
    spec_file.write_text(spec_json, encoding="utf-8")
    res = host.run("--elevated", "--reason", "apply-file", "apply-approval", "--file", str(spec_file))
    assert res.returncode == 0, res.stderr
    rep = _report(res)
    assert rep["rest"] == ["--verbose", "apply-approval", "--stdin"] and rep["stdin"] == spec_json

    res = host.run("--elevated", "--reason", "pending", "pending-reviews", "--json")
    assert res.returncode == 0 and _report(res)["command"] == "pending-reviews"


def test_passes_the_exit_code_and_cleans_up_on_failure(host):
    result = host.run("--elevated", "--reason", "x", "init-schema", STUB_SYNC_EXIT="3")
    assert result.returncode == 3
    assert list(host.container_tmp.iterdir()) == []


def test_container_without_a_warehouse_url_stops_before_running(host):
    result = host.run("--elevated", "--reason", "x", "status", STUB_CONTAINER_URL="")
    assert result.returncode == 2
    assert "this container has no WAREHOUSE_COOLIFY_URL" in result.stderr
    assert result.stdout == ""
    assert list(host.container_tmp.iterdir()) == []


def test_refuses_when_the_container_is_not_unique(host):
    result = host.run(
        "--elevated", "--reason", "x", "status",
        STUB_CONTAINERS=f"{APP_CONTAINER}-20261106,{APP_CONTAINER}-20261107",
    )
    assert result.returncode == 2 and "expected one running container" in result.stderr


def test_upload_holds_only_the_sync_package_and_its_needs():
    tool = _load_tool("warehouse_airtable_sync_tool", TOOL)
    files = tool.upload_files()
    names = set(files)
    assert {
        "orpheus_engine/__init__.py",
        "orpheus_engine/defs/__init__.py",
        "orpheus_engine/defs/airtable_sync/__init__.py",
        "orpheus_engine/defs/airtable_sync/cli.py",
        "orpheus_engine/defs/airtable_sync/client.py",
        "orpheus_engine/defs/airtable_sync/engine.py",
        "orpheus_engine/permission_grants.py",
        "orpheus_engine/warehouse_catalog.py",
        "scripts/airtable_sync.py",
        "warehouse_catalog.json",
    } <= names
    assert "orpheus_engine/defs/airtable_sync/definitions.py" not in names
    for name in names:
        assert "__pycache__" not in name and not name.endswith(".pyc")
        assert name.startswith(
            ("orpheus_engine/defs/airtable_sync/", "orpheus_engine/", "scripts/airtable_sync", "warehouse_catalog.json")
        )
        assert "orchard" not in name
    for name in ("orpheus_engine/__init__.py", "orpheus_engine/defs/__init__.py"):
        assert files[name] == b""
    with tarfile.open(fileobj=io.BytesIO(base64.b64decode(tool.tree_tar_b64(files)))) as tar:
        assert sorted(tar.getnames()) == sorted(names)
    # Every module the uploaded package imports from orpheus_engine is in the upload.
    for name, data in files.items():
        if not name.endswith(".py"):
            continue
        for node in ast.walk(ast.parse(data.decode())):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("orpheus_engine"):
                module = node.module.replace(".", "/")
                assert f"{module}.py" in names or f"{module}/__init__.py" in names, (name, module)


def test_container_env_drops_overrides_and_container_tokens():
    container = _load_tool("_warehouse_airtable_sync_container", CONTAINER_SOURCE)
    env = container.sync_env(
        {"PYTHONPATH": "/existing", "AIRTABLE_SYNC_WAREHOUSE_URL": "x", "AIRTABLE_ENTERPRISE_PAT": "own", "OTHER": "1"},
        "/work",
        "why",
        {"AIRTABLE_PERSONAL_ACCESS_TOKEN": "t", "UNEXPECTED_VAR": "nope"},
    )
    assert env["PYTHONPATH"] == "/work" + os.pathsep + "/existing"
    assert "AIRTABLE_SYNC_WAREHOUSE_URL" not in env and "AIRTABLE_ENTERPRISE_PAT" not in env
    assert env["AIRTABLE_PERSONAL_ACCESS_TOKEN"] == "t" and "UNEXPECTED_VAR" not in env
    assert env["PGAPPNAME"] == "elevated-airtable-sync:why" and env["OTHER"] == "1"


def test_container_program_is_standard_library_only():
    tree = ast.parse(CONTAINER_SOURCE.read_text())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
    assert imported <= set(sys.stdlib_module_names)
