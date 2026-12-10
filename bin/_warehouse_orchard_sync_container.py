"""The program bin/warehouse-orchard-sync --elevated runs in the app container.

Standard library only. bin/warehouse-orchard-sync sends this file's text to the
container's Python on stdin, with a call to container_main added at the end, so
nothing but the container name appears on a command line. The secrets the caller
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
PAYLOAD_ENV_VARS = ("ORCHARD_SYNC_ENCRYPTION_KEY", "ORCHARD_API_TOKEN", "ORCHARD_API_URL")
# Removed so the sync always writes as this container's WAREHOUSE_COOLIFY_URL login.
DROPPED_ENV_VARS = ("ORCHARD_SYNC_WAREHOUSE_URL",)
SCRIPT = os.path.join("scripts", "orchard_sync.py")


def sync_env(base_env, work_dir, reason, supplied):
    """The environment for the uploaded orchard_sync CLI."""
    env = dict(base_env)
    for name in DROPPED_ENV_VARS:
        env.pop(name, None)
    existing = env.get("PYTHONPATH")
    env["PYTHONPATH"] = work_dir + (os.pathsep + existing if existing else "")
    env["PYTHONUNBUFFERED"] = "1"
    app_name = "elevated-orchard-sync:" + reason
    env["PGAPPNAME"] = app_name
    env["ORCHARD_SYNC_APPLICATION_NAME"] = app_name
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
        print(
            f"warehouse-orchard-sync: this container has no {WAREHOUSE_URL_VAR}",
            file=sys.stderr,
        )
        return 2

    work_dir = tempfile.mkdtemp(prefix="warehouse-orchard-sync-")
    try:
        with tarfile.open(fileobj=io.BytesIO(base64.b64decode(tree_b64))) as tar:
            tar.extractall(work_dir, filter="data")
        if not os.path.isfile(os.path.join(work_dir, SCRIPT)):
            print("warehouse-orchard-sync: the upload has no " + SCRIPT, file=sys.stderr)
            return 2
        env = sync_env(os.environ, work_dir, payload["reason"], payload.get("env"))
        stdin_data = payload.get("stdin_data")
        if stdin_data is not None:
            return subprocess.run(
                sync_argv(work_dir, payload["command"], payload["args"]),
                cwd=work_dir,
                env=env,
                input=stdin_data,
                text=True,
            ).returncode
        return subprocess.run(
            sync_argv(work_dir, payload["command"], payload["args"]),
            cwd=work_dir,
            env=env,
            stdin=subprocess.DEVNULL,
        ).returncode
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
