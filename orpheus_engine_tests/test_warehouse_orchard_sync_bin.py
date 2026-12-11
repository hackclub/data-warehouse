"""bin/warehouse-orchard-sync and the program it runs in the app container.

A stub ssh and docker stand in for the warehouse host, and a stub interpreter
stands in for the container's Python: it imports orchard_sync from the uploaded
tree and parses the argv it was given, but never reaches a database or Orchard.
All values are synthetic.
"""

from __future__ import annotations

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
TOOL = REPO_ROOT / "bin" / "warehouse-orchard-sync"
CONTAINER_SOURCE = REPO_ROOT / "bin" / "_warehouse_orchard_sync_container.py"
APP_CONTAINER = "fake-app"

FAKE_KEY = "synthetic-fernet-key-for-tests"
FAKE_TOKEN = "synthetic-orchard-token-for-tests"
FAKE_API_URL = "https://orchard.example.test"
FAKE_CONTAINER_URL = "postgres://sync_login:synthetic-container-password@db.example.test/warehouse"
SECRETS = (FAKE_KEY, FAKE_TOKEN, "synthetic-container-password")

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
# The container has its own environment: nothing from the caller's shell.
env = {{k: v for k, v in os.environ.items() if not k.startswith("ORCHARD_")}}
env["TMPDIR"] = env["STUB_CONTAINER_TMP"]
env["ORCHARD_SYNC_WAREHOUSE_URL"] = "postgres://must-not-be-used.example.test/x"
if env.get("STUB_CONTAINER_URL"):
    env["WAREHOUSE_COOLIFY_URL"] = env["STUB_CONTAINER_URL"]
sys.exit(subprocess.run([sys.executable, "-"], input=program, text=True, env=env).returncode)
"""

# The container's /app/.venv/bin/python: reports what it was given, then exits.
STUB_APP_PYTHON = """#!{python}
import json, os, sys
script, rest = sys.argv[1], sys.argv[2:]
from orpheus_engine.defs.orchard_sync import cli
parsed = cli.build_parser().parse_args(rest)
print(json.dumps({{
    "script": script,
    "rest": rest,
    "command": parsed.command,
    "cwd": os.getcwd(),
    "cli_file": cli.__file__,
    "catalog": str(cli.DEFAULT_CATALOG_PATH),
    "catalog_exists": cli.DEFAULT_CATALOG_PATH.is_file(),
    "sling_managed": len(cli.load_sling_managed_orchard_schemas()),
    "pinned": len(cli.load_pinned_orchard_schemas()),
    "cutover_imports": bool(__import__("orpheus_engine.defs.orchard_sync.sling_cutover", fromlist=["x"]).plan_all),
    "dagster_loaded": "dagster" in sys.modules,
    "pythonpath": os.environ.get("PYTHONPATH"),
    "unbuffered": os.environ.get("PYTHONUNBUFFERED"),
    "pgappname": os.environ.get("PGAPPNAME"),
    "application_name": os.environ.get("ORCHARD_SYNC_APPLICATION_NAME"),
    "warehouse_override": "ORCHARD_SYNC_WAREHOUSE_URL" in os.environ,
    "has_warehouse_url": bool(os.environ.get("WAREHOUSE_COOLIFY_URL")),
    "key_ok": os.environ.get("ORCHARD_SYNC_ENCRYPTION_KEY") == {key!r},
    "token_ok": os.environ.get("ORCHARD_API_TOKEN") == {token!r},
    "has_key": "ORCHARD_SYNC_ENCRYPTION_KEY" in os.environ,
    "has_token": "ORCHARD_API_TOKEN" in os.environ,
    "api_url": os.environ.get("ORCHARD_API_URL"),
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
        self._executable(stub_bin / "docker", STUB_DOCKER.format(python=sys.executable))
        self._executable(
            self.app_root / ".venv" / "bin" / "python",
            STUB_APP_PYTHON.format(python=sys.executable, key=FAKE_KEY, token=FAKE_TOKEN),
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
            "ORCHARD_SYNC_ENCRYPTION_KEY": FAKE_KEY,
            "ORCHARD_API_TOKEN": FAKE_TOKEN,
        }

    @staticmethod
    def _executable(path: Path, content: str) -> None:
        path.write_text(content)
        path.chmod(0o755)

    def run(self, *args: str, stdin_input: str | None = None, **env) -> subprocess.CompletedProcess:
        merged = {**self.env, **env}
        merged = {k: v for k, v in merged.items() if v is not None}
        return subprocess.run(
            [str(TOOL), *args],
            env=merged,
            cwd=self.root,
            input=stdin_input,
            capture_output=True,
            text=True,
            timeout=120,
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


@pytest.mark.parametrize("command", ["daemon", "generate-key", "drop-everything"])
def test_refuses_other_commands(host, command):
    result = host.run("--elevated", "--reason", "x", command)
    assert result.returncode == 2
    assert (
        "--elevated runs only apply-approval, discover-targets, init-schema, "
        "pending-reviews, run-once, sample-table, sling-cutover, status, sync-catalog, sync-permissions"
    ) in result.stderr
    assert host.logged() == ""


@pytest.mark.parametrize(
    "flag",
    [
        "--encryption-key",
        "--encryption-key=abc",
        "--warehouse-url",
        "--warehouse-url=postgres://x",
        "--warehouse",
        "--orchard-api-url",
        "--orchard-api-token",
        "--ssh-relay",
        "--ssh-relay-cmd=ssh x",
        "--password",
    ],
)
def test_refuses_secret_and_connection_flags_on_argv(host, flag):
    for command in ("discover-targets", "run-once", "sync-permissions"):
        result = host.run("--elevated", "--reason", "x", command, flag, "value")
        assert result.returncode == 2, result.stderr
        assert "is not allowed here" in result.stderr
    assert host.logged() == ""


def test_needs_the_secrets_in_the_environment_and_never_prints_them(host):
    result = host.run("--elevated", "--reason", "x", "discover-targets", ORCHARD_API_TOKEN=None)
    assert result.returncode == 2
    assert "discover-targets needs ORCHARD_API_TOKEN" in result.stderr
    result = host.run("--elevated", "--reason", "x", "run-once", ORCHARD_SYNC_ENCRYPTION_KEY="")
    assert result.returncode == 2 and "run-once needs ORCHARD_SYNC_ENCRYPTION_KEY" in result.stderr
    _assert_no_secrets(host, result.stdout, result.stderr)
    assert host.logged() == ""


def test_discover_targets_runs_the_uploaded_tree_in_the_container(host):
    result = host.run(
        "--elevated", "--reason", "canary: enroll one $(touch pwned)",
        "discover-targets", "--database-id", "00000000-0000-0000-0000-000000000001",
        ORCHARD_API_URL=FAKE_API_URL,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert not (host.root / "pwned").exists()
    assert "elevated orchard_sync discover-targets from commit" in result.stderr
    assert "reason: canary:-enroll-one-touch-pwned" in result.stderr

    report = _report(result)
    work_dir = report["cwd"]
    assert work_dir.startswith(str(host.container_tmp))
    assert report["script"] == os.path.join(work_dir, "scripts", "orchard_sync.py")
    assert report["rest"] == ["--verbose", "discover-targets", "--database-id", "00000000-0000-0000-0000-000000000001"]
    assert report["command"] == "discover-targets"
    # The uploaded package imports on its own and finds the uploaded catalog.
    assert report["cli_file"].startswith(work_dir)
    assert report["catalog"] == os.path.join(work_dir, "warehouse_catalog.json")
    # Every Orchard mirror moved to the native sync under a pinned name.
    assert report["catalog_exists"] and report["sling_managed"] == 0 and report["pinned"] == 44
    assert report["cutover_imports"] is True
    assert report["dagster_loaded"] is False
    assert report["pythonpath"].split(os.pathsep)[0] == work_dir
    assert report["unbuffered"] == "1"
    assert report["pgappname"] == "elevated-orchard-sync:canary:-enroll-one-touch-pwned"
    assert report["application_name"] == report["pgappname"]
    # Writes go through the container's own login, never an override.
    assert report["has_warehouse_url"] and not report["warehouse_override"]
    assert report["key_ok"] and report["token_ok"] and report["api_url"] == FAKE_API_URL
    assert report["stdin"] == ""

    # Only the container name reaches a command line; the secrets travel on stdin.
    assert f'"exec", "-i", "{APP_CONTAINER}-20261106", "/app/.venv/bin/python", "-"' in host.logged()
    _assert_no_secrets(host, result.stdout, result.stderr)
    assert list(host.container_tmp.iterdir()) == []


def test_sling_cutover_runs_keylessly(host):
    """sling-cutover reads and writes only the warehouse: no Orchard token, no key."""
    result = host.run(
        "--elevated", "--reason", "sling cutover dry run",
        "sling-cutover", "--dry-run",
        ORCHARD_API_TOKEN=None, ORCHARD_SYNC_ENCRYPTION_KEY=None,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    report = _report(result)
    assert report["command"] == "sling-cutover"
    assert report["rest"] == ["--verbose", "sling-cutover", "--dry-run"]
    assert not report["has_key"] and not report["has_token"]
    assert report["dagster_loaded"] is False
    _assert_no_secrets(host, result.stdout, result.stderr)


def test_commands_get_only_the_secrets_they_need(host):
    result = host.run("--elevated", "--reason", "check", "status", ORCHARD_API_URL=FAKE_API_URL)
    assert result.returncode == 0, result.stderr
    report = _report(result)
    assert not report["has_key"] and not report["has_token"] and report["api_url"] is None

    result = host.run("--elevated", "--reason", "sync", "run-once", "--force-all")
    assert result.returncode == 0, result.stderr
    report = _report(result)
    assert report["key_ok"] and not report["has_token"]
    assert report["rest"] == ["--verbose", "run-once", "--force-all"]


def test_sync_permissions_runs_keylessly_with_token_only(host):
    result = host.run(
        "--elevated",
        "--reason",
        "refresh orchard grants",
        "sync-permissions",
        "--org-id",
        "00000000-0000-0000-0000-000000000002",
        ORCHARD_SYNC_ENCRYPTION_KEY=None,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    report = _report(result)
    assert report["command"] == "sync-permissions"
    assert report["rest"] == [
        "--verbose",
        "sync-permissions",
        "--org-id",
        "00000000-0000-0000-0000-000000000002",
    ]
    assert report["token_ok"] and report["has_token"]
    assert not report["has_key"]
    assert report["api_url"] is None
    _assert_no_secrets(host, result.stdout, result.stderr)
    assert list(host.container_tmp.iterdir()) == []

    # Optional ORCHARD_API_URL is forwarded when set, still without encryption key.
    result_with_url = host.run(
        "--elevated",
        "--reason",
        "refresh orchard grants",
        "sync-permissions",
        ORCHARD_SYNC_ENCRYPTION_KEY=None,
        ORCHARD_API_URL=FAKE_API_URL,
    )
    assert result_with_url.returncode == 0, result_with_url.stdout + result_with_url.stderr
    report_with_url = _report(result_with_url)
    assert report_with_url["token_ok"] and not report_with_url["has_key"]
    assert report_with_url["api_url"] == FAKE_API_URL
    _assert_no_secrets(host, result_with_url.stdout, result_with_url.stderr)


def test_sync_permissions_fails_closed_without_api_token(host):
    result = host.run(
        "--elevated",
        "--reason",
        "refresh orchard grants",
        "sync-permissions",
        ORCHARD_API_TOKEN=None,
        ORCHARD_SYNC_ENCRYPTION_KEY=None,
    )
    assert result.returncode == 2
    assert "sync-permissions needs ORCHARD_API_TOKEN" in result.stderr
    _assert_no_secrets(host, result.stdout, result.stderr)
    assert host.logged() == ""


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
    tool = _load_tool("warehouse_orchard_sync_tool", TOOL)
    files = tool.upload_files()
    names = set(files)
    assert {
        "orpheus_engine/__init__.py",
        "orpheus_engine/defs/__init__.py",
        "orpheus_engine/defs/secret_columns/__init__.py",
        "orpheus_engine/defs/secret_columns/inventory.py",
        "orpheus_engine/defs/secret_columns/purge.py",
        "orpheus_engine/defs/orchard_sync/cli.py",
        "orpheus_engine/defs/orchard_sync/engine.py",
        "scripts/orchard_sync.py",
        "warehouse_catalog.json",
    } <= names
    # The Dagster wiring needs Dagster and orpheus_engine.schedules; the CLI never imports it.
    assert "orpheus_engine/defs/orchard_sync/definitions.py" not in names
    for name in names:
        assert "__pycache__" not in name and not name.endswith(".pyc")
        assert name.startswith(("orpheus_engine/defs/orchard_sync/", "orpheus_engine/", "scripts/", "warehouse_catalog"))
    for name in ("orpheus_engine/__init__.py", "orpheus_engine/defs/__init__.py"):
        assert files[name] == b""
    with tarfile.open(fileobj=io.BytesIO(base64.b64decode(tool.tree_tar_b64(files)))) as tar:
        assert sorted(tar.getnames()) == sorted(names)
    # Every module the uploaded package imports from orpheus_engine is in the upload.
    for name, data in files.items():
        if not name.endswith(".py"):
            continue
        for line in data.decode().splitlines():
            if line.startswith("from orpheus_engine."):
                module = line.split()[1].replace(".", "/") + ".py"
                assert module in names, (name, module)


def test_container_env_drops_the_warehouse_override_and_keeps_pythonpath():
    container = _load_tool("_warehouse_orchard_sync_container", CONTAINER_SOURCE)
    env = container.sync_env(
        {"PYTHONPATH": "/existing", "ORCHARD_SYNC_WAREHOUSE_URL": "x", "OTHER": "1"},
        "/work",
        "why",
        {"ORCHARD_API_TOKEN": "t", "UNEXPECTED_VAR": "nope"},
    )
    assert env["PYTHONPATH"] == "/work" + os.pathsep + "/existing"
    assert "ORCHARD_SYNC_WAREHOUSE_URL" not in env
    assert env["ORCHARD_API_TOKEN"] == "t" and "UNEXPECTED_VAR" not in env
    assert env["PGAPPNAME"] == "elevated-orchard-sync:why" and env["OTHER"] == "1"


def test_container_program_is_standard_library_only():
    import ast

    tree = ast.parse(CONTAINER_SOURCE.read_text())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imported.add((node.module or "").split(".")[0])
    assert imported <= set(sys.stdlib_module_names)


def test_new_catalog_review_sample_and_approval_commands_in_container(host, tmp_path):
    # sync-catalog needs ORCHARD_API_TOKEN only
    res_cat = host.run(
        "--elevated", "--reason", "catalog-sync",
        "sync-catalog", "--database-id", "00000000-0000-0000-0000-000000000001",
        ORCHARD_SYNC_ENCRYPTION_KEY=None,
    )
    assert res_cat.returncode == 0, res_cat.stderr
    rep_cat = _report(res_cat)
    assert rep_cat["command"] == "sync-catalog"
    assert rep_cat["token_ok"] is True
    assert rep_cat["has_key"] is False

    # pending-reviews is completely keyless
    res_pend = host.run(
        "--elevated", "--reason", "check-pending",
        "pending-reviews", "--json",
        ORCHARD_SYNC_ENCRYPTION_KEY=None,
        ORCHARD_API_TOKEN=None,
    )
    assert res_pend.returncode == 0, res_pend.stderr
    rep_pend = _report(res_pend)
    assert rep_pend["command"] == "pending-reviews"
    assert rep_pend["has_key"] is False
    assert rep_pend["has_token"] is False

    # apply-approval --stdin forwards stdin JSON into the container
    spec_json = json.dumps({"schema_version": 1, "database_id": "db-1"})
    res_app = host.run(
        "--elevated", "--reason", "apply-v1",
        "apply-approval", "--stdin",
        stdin_input=spec_json,
        ORCHARD_SYNC_ENCRYPTION_KEY=None,
        ORCHARD_API_TOKEN=None,
    )
    assert res_app.returncode == 0, res_app.stderr
    rep_app = _report(res_app)
    assert rep_app["command"] == "apply-approval"
    assert rep_app["rest"] == ["--verbose", "apply-approval", "--stdin"]
    assert rep_app["stdin"] == spec_json

    # apply-approval --file reads local file and forwards it over stdin as --stdin
    spec_file = tmp_path / "approval.json"
    spec_file.write_text(spec_json, encoding="utf-8")
    res_file = host.run(
        "--elevated", "--reason", "apply-file",
        "apply-approval", "--file", str(spec_file),
        ORCHARD_SYNC_ENCRYPTION_KEY=None,
        ORCHARD_API_TOKEN=None,
    )
    assert res_file.returncode == 0, res_file.stderr
    rep_file = _report(res_file)
    assert rep_file["command"] == "apply-approval"
    assert rep_file["rest"] == ["--verbose", "apply-approval", "--stdin"]
    assert rep_file["stdin"] == spec_json

    # sample-table forwards --redact-spec-file locally via stdin as '-'
    redact_file = tmp_path / "redact.json"
    redact_file.write_text('{"bio": {"action": "redact_regex", "rules": []}}', encoding="utf-8")
    res_sample = host.run(
        "--elevated", "--reason", "sample-users",
        "sample-table", "--database-id", "db-1", "--schema", "public", "--table", "users",
        "--redact-spec-file", str(redact_file),
    )
    assert res_sample.returncode == 0, res_sample.stderr
    rep_sample = _report(res_sample)
    assert rep_sample["command"] == "sample-table"
    assert rep_sample["key_ok"] is True
    assert "--redact-spec-file" in rep_sample["rest"] and "-" in rep_sample["rest"]
    assert rep_sample["stdin"] == '{"bio": {"action": "redact_regex", "rules": []}}'
