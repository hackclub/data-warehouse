"""The program bin/warehouse-airtable-sync --elevated runs in the app container.

Standard library only. bin/warehouse-airtable-sync sends this file's text to the
container's Python on stdin, with a call to container_main added at the end, so
nothing but the container name appears on a command line. The tokens the caller
supplies travel inside that program text, never in argv, and are never printed.
"""

import base64
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile

APP_ROOT = "/app"

WAREHOUSE_URL_VAR = "WAREHOUSE_COOLIFY_URL"
# The only variables the caller may pass. Anything else in the payload is ignored.
PAYLOAD_ENV_VARS = (
    "AIRTABLE_SYNC_PAT",
    "AIRTABLE_PERSONAL_ACCESS_TOKEN",
    "AIRTABLE_ENTERPRISE_PAT",
    "AIRTABLE_ENTERPRISE_ACCOUNT_ID",
    "AIRTABLE_SYNC_HOT_BASE_IDS",
)
# Removed so the sync always writes as this container's WAREHOUSE_COOLIFY_URL login,
# and uses only the tokens the caller chose to send for this command.
DROPPED_ENV_VARS = ("AIRTABLE_SYNC_WAREHOUSE_URL",) + PAYLOAD_ENV_VARS
SCRIPT = os.path.join("scripts", "airtable_sync.py")


def sync_env(base_env, work_dir, reason, supplied):
    """The environment for the uploaded airtable_sync CLI."""
    env = dict(base_env)
    for name in DROPPED_ENV_VARS:
        env.pop(name, None)
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = work_dir + (os.pathsep + existing if existing else "")
    env["PYTHONUNBUFFERED"] = "1"
    app_name = "elevated-airtable-sync:" + reason
    env["PGAPPNAME"] = app_name
    env["AIRTABLE_SYNC_APPLICATION_NAME"] = app_name
    for name in PAYLOAD_ENV_VARS:
        value = (supplied or {}).get(name)
        if value:
            env[name] = value
    return env


def sync_argv(work_dir, command, args):
    return [
        os.path.join(APP_ROOT, ".venv", "bin", "python"),
        os.path.join(work_dir, SCRIPT),
        "--verbose",
        command,
        *args,
    ]


def container_main(payload_b64, tree_b64):
    payload = json.loads(base64.b64decode(payload_b64))
    if not os.environ.get(WAREHOUSE_URL_VAR):
        print(f"warehouse-airtable-sync: this container has no {WAREHOUSE_URL_VAR}", file=sys.stderr)
        return 2

    work_dir = tempfile.mkdtemp(prefix="warehouse-airtable-sync-")
    try:
        with tarfile.open(fileobj=io.BytesIO(base64.b64decode(tree_b64))) as tar:
            tar.extractall(work_dir, filter="data")
        if not os.path.isfile(os.path.join(work_dir, SCRIPT)):
            print("warehouse-airtable-sync: the upload has no " + SCRIPT, file=sys.stderr)
            return 2
        env = sync_env(os.environ, work_dir, payload["reason"], payload.get("env"))
        argv = sync_argv(work_dir, payload["command"], payload["args"])
        stdin_data = payload.get("stdin_data")
        if stdin_data is not None:
            return subprocess.run(argv, cwd=work_dir, env=env, input=stdin_data, text=True).returncode
        return subprocess.run(argv, cwd=work_dir, env=env, stdin=subprocess.DEVNULL).returncode
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
