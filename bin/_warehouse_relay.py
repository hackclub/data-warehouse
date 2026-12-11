"""Shared by bin/warehouse-admin-psql, bin/warehouse-dbt, bin/warehouse-orchard-sync,
bin/warehouse-airtable-sync and bin/warehouse-smoke.
Standard library only.

Finds settings and reaches the warehouse host over SSH. One SSH session both
picks the running container and runs the command in it (`container_exec_argv`),
so every call costs one connection, not two. The relay and the container names
stay out of this public repo: they come from the environment or the parent
repo's .env (see the private ops runbook).
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

RELAY_VAR = "WAREHOUSE_SSH_RELAY"
POSTGRES_CONTAINER_VAR = "WAREHOUSE_POSTGRES_CONTAINER"
APP_CONTAINER_VAR = "WAREHOUSE_APP_CONTAINER"

REASON_MAX_CHARS = 40
# Optional, so a bare name matches too. Coolify's look like -20261106T042438.
DEPLOY_TIMESTAMP_SUFFIX = r"(-[0-9][0-9T]*)?"


class Refused(Exception):
    """A clear reason not to run; the tools print it and exit 2."""


def _dotenv_candidates() -> list[Path]:
    # WAREHOUSE_DOTENV replaces the lookup entirely, so tests can never reach a
    # real .env by falling through to it.
    override = os.environ.get("WAREHOUSE_DOTENV")
    if override:
        return [Path(override)]
    return [
        REPO_ROOT / ".env",
        Path.home() / "dev" / "hackclub" / "data-warehouse" / ".env",
    ]


def _read_dotenv_value(path: Path, name: str) -> str | None:
    if not path.is_file():
        return None
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line.startswith(f"{name}="):
            continue
        value = line.split("=", 1)[1].strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        return value or None
    return None


def setting(name: str) -> str | None:
    """A value from the environment, otherwise from the first .env that has it."""
    value = os.environ.get(name)
    if value:
        return value
    for path in _dotenv_candidates():
        value = _read_dotenv_value(path, name)
        if value:
            return value
    return None


def required_setting(name: str) -> str:
    value = setting(name)
    if not value:
        raise Refused(f"{name} is not set in the environment or the parent repo's .env")
    return value


def clean_reason(reason: str | None) -> str:
    """Make a reason safe for application_name, where it shows in pg_stat_activity."""
    cleaned = re.sub(r"[^A-Za-z0-9_.:-]+", "-", (reason or "").strip()).strip("-")
    if not cleaned:
        raise Refused("--reason is required: say why this needs elevated access")
    return cleaned[:REASON_MAX_CHARS].rstrip("-")


def relay_argv(remote_argv: list[str]) -> list[str]:
    """Build the local command that runs remote_argv on the warehouse host.

    Every `ssh` in the relay hands its command to one more remote shell, so the
    remote command is quoted once per hop. Each hop then sees exactly one word,
    and nothing in the command can be expanded on the way.
    """
    relay = shlex.split(required_setting(RELAY_VAR))
    hops = relay.count("ssh")
    if hops < 1:
        raise Refused(f"{RELAY_VAR} must be an ssh command")
    remote = " ".join(shlex.quote(word) for word in remote_argv)
    for _ in range(hops - 1):
        remote = shlex.quote(remote)
    return [*relay, remote]


# Coolify's container names: letters, digits, dot, dash and underscore. Anything
# else is refused before it can reach the remote shell or the grep pattern.
CONTAINER_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


def _pick_container_script(setting_name: str, base: str, tool: str) -> str:
    """POSIX sh that prints the one matching running container, or refuses (exit 2).

    Runs on the warehouse host inside the same SSH session as the command, so
    picking the container costs no extra connection.
    """
    pattern = base.replace(".", r"\.") + DEPLOY_TIMESTAMP_SUFFIX
    expected = (
        f"{tool}: expected one running container named {base} or {base}-<timestamp> "
        f"for {setting_name}, found"
    )
    list_failed = f"{tool}: could not list containers on the warehouse host (docker ps failed)"
    q = shlex.quote
    return "\n".join(
        [
            f"names=$(docker ps --format {q('{{.Names}}')}) || {{ printf '%s\\n' {q(list_failed)} >&2; exit 2; }}",
            f"matches=$(printf '%s\\n' \"$names\" | grep -Ex {q(pattern)} || true)",
            "count=$(printf '%s\\n' \"$matches\" | grep -c . || true)",
            'if [ "$count" -ne 1 ]; then',
            "  found=$(printf '%s\\n' \"$matches\" | awk 'NF { printf \"%s%s\", (n++ ? \", \" : \"\"), $0 }')",
            '  if [ -n "$found" ]; then',
            '    hint=": $found. If a deploy is running, wait for it to finish."',
            "  else",
            '    hint=". Check that it is running and that the setting is right."',
            "  fi",
            f"  printf '%s %s%s\\n' {q(expected)} \"$count\" \"$hint\" >&2",
            "  exit 2",
            "fi",
        ]
    )


def container_exec_argv(
    setting_name: str, command: list[str], exec_options: list[str] | None = None
) -> list[str]:
    """One SSH session that picks the container and runs `docker exec -i` in it.

    The remote shell lists running containers, keeps the one named <value> or
    <value>-<deploy timestamp> and `exec`s `docker exec -i [options] <name>
    <command>`, so stdin, stdout, stderr and the exit code are the command's own.

    Only a timestamp counts as a suffix: Coolify runs a <value>-proxy beside a
    database, and that must neither match nor stand in for it when the database is
    down. On zero or several matches (such as in the middle of a deploy) or a
    failed `docker ps`, the remote shell prints why on stderr and exits 2 without
    reading stdin. An SSH failure keeps ssh's own exit code (255) and message.
    """
    base = required_setting(setting_name)
    if not CONTAINER_NAME.fullmatch(base):
        raise Refused(f"{setting_name} is not a container name: {base!r}")
    tool = Path(sys.argv[0]).name or "warehouse"
    exec_words = ["docker", "exec", "-i", *(exec_options or [])]
    script = "\n".join(
        [
            _pick_container_script(setting_name, base, tool),
            "exec "
            + " ".join(shlex.quote(word) for word in exec_words)
            + ' "$matches" '
            + " ".join(shlex.quote(word) for word in command),
        ]
    )
    return relay_argv(["sh", "-c", script])


def fail(message: str) -> int:
    print(f"{Path(sys.argv[0]).name}: {message}", file=sys.stderr)
    return 2
