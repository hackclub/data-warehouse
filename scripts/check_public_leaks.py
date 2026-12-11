#!/usr/bin/env python3
"""Flag likely leaks before they are committed to this public repository.

This repository is public: anything committed to it is published. Run this
before committing so a leak is caught at once, not in review:

    python scripts/check_public_leaks.py              # staged changes (default)
    python scripts/check_public_leaks.py --range origin/main..HEAD
    python scripts/check_public_leaks.py --all        # every tracked file
    python scripts/check_public_leaks.py path/to/file ...

Only the lines a change adds are checked (``--all`` and paths check whole
files). The built-in patterns are generic, so this file reveals nothing
private:

* Tailscale addresses (100.64.0.0/10) and MagicDNS names (*.ts.net)
* well-known credential formats (cloud keys, API tokens, private keys)
* database URLs with a literal password
* absolute home-directory paths
* paths into agent scratch folders, and dated private work folders

Names this file must not publish (private repository names, internal hosts,
internal ports) go in a local, Git-ignored patterns file: one Python regular
expression per line, ``#`` for comments. It is read from
``$PUBLIC_LEAK_PATTERNS_FILE`` or, if that is unset, ``.public-leak-patterns``
at the repository root.

A line that must keep a match (for example, a test fixture) can carry the
marker ``public-leak-check: allow``. Prod row counts and people's names cannot
be matched by a pattern; review those by eye.

Exit status: 0 if nothing is found, 1 if anything is, 2 on usage errors.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LOCAL_PATTERNS_FILE = ".public-leak-patterns"
ALLOW_MARKER = "public-leak-check: allow"

# Lockfiles hold only package URLs and hashes; scanning them adds noise.
SKIP_PATHS = {"uv.lock", "warehouse-mcp/uv.lock"}
SKIP_SUFFIXES = (".png", ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".woff", ".woff2")

# Placeholder passwords that documentation and tests use on purpose.
_PLACEHOLDER_PASSWORDS = (
    r"pass(word)?|pw|secret|changeme|example|x+|\*+|\.\.\.|postgres|test|"
    r"dummy|fake|redacted|<[^>]*>|\{[^}]*\}|\$\{?[A-Za-z_][A-Za-z0-9_]*\}?|%\([^)]*\)s"
)

PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    (
        "Tailscale (CGNAT 100.64.0.0/10) address",
        re.compile(
            r"(?<![\d.])100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])"
            r"\.(?:25[0-5]|2[0-4]\d|1?\d?\d)\.(?:25[0-5]|2[0-4]\d|1?\d?\d)"
            r"(?![\d.]*\d)(?!/\d)"
        ),
    ),
    ("Tailscale MagicDNS hostname", re.compile(r"\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.ts\.net\b", re.I)),
    ("AWS access key ID", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("GitHub token", re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{40,})\b")),
    ("Slack token", re.compile(r"\bxox[abposr]-[A-Za-z0-9-]{10,}")),
    ("Slack webhook URL", re.compile(r"hooks\.slack\.com/services/T[A-Z0-9]+/B[A-Z0-9]+/[A-Za-z0-9]+")),
    ("OpenAI or Anthropic API key", re.compile(r"\bsk-(?:proj-|ant-[a-z0-9]+-)?[A-Za-z0-9_-]{32,}")),
    ("Stripe live key", re.compile(r"\b[rsp]k_live_[A-Za-z0-9]{16,}")),
    ("Google API key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b")),
    ("Airtable personal access token", re.compile(r"\bpat[A-Za-z0-9]{14}\.[a-f0-9]{64}\b")),
    ("Private key block", re.compile(r"-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----")),
    (
        "Database URL with a literal password",
        re.compile(
            r"\b(?:postgres(?:ql)?|mysql|mongodb(?:\+srv)?|redis)(?:\+[a-z0-9]+)?://"
            r"[^:/@\s'\"]+:(?!(?:" + _PLACEHOLDER_PASSWORDS + r")@)[^@\s'\"/]{4,}@"
            r"(?P<host>[^:/?\s'\"]*)",
            re.I,
        ),
    ),
    ("Absolute home-directory path", re.compile(r"(?:/home/|/Users/)(?!runner/)[A-Za-z][A-Za-z0-9._-]*/")),
    ("Path into an agent scratch folder", re.compile(r"\.factory-(?:scratch|evidence)/[A-Za-z0-9_]")),
    ("Dated private work folder", re.compile(r"\bwork/\d{4}-\d{2}-\d{2}-[A-Za-z0-9]")),
]


# Hosts that cannot be real infrastructure: loopback, single-label names,
# reserved documentation names (RFC 2606, RFC 6761) and documentation
# address ranges (RFC 5737). A credential URL pointing at one is a fixture.
_PLACEHOLDER_HOST = re.compile(
    r"^(?:|localhost|0\.0\.0\.0|127(?:\.\d{1,3}){3}|\[?::1\]?|[^.]+|.*\{.*"
    r"|(?:192\.0\.2|198\.51\.100|203\.0\.113)\.\d{1,3}"
    r"|.*\bexample\b.*|.*\.(?:test|invalid|local|localhost|internal))$",
    re.I,
)


def _is_leak(match: re.Match[str]) -> bool:
    host = match.groupdict().get("host")
    return host is None or not _PLACEHOLDER_HOST.match(host)


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    label: str
    text: str

    def __str__(self) -> str:
        return f"{self.path}:{self.line}: {self.label}: {self.text.strip()[:160]}"


def load_local_patterns(path: Path | None = None) -> list[tuple[str, re.Pattern[str]]]:
    """Read private patterns from the Git-ignored local file, if there is one."""
    if path is None:
        configured = os.environ.get("PUBLIC_LEAK_PATTERNS_FILE")
        path = Path(configured) if configured else REPO_ROOT / LOCAL_PATTERNS_FILE
    if not path.is_file():
        return []
    patterns = []
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        # The label never echoes the private pattern itself.
        patterns.append(("Locally configured private pattern", re.compile(line, re.I)))
    return patterns


def scan_lines(
    path: str,
    lines: list[tuple[int, str]],
    patterns: list[tuple[str, re.Pattern[str]]],
) -> list[Finding]:
    if path in SKIP_PATHS or path.lower().endswith(SKIP_SUFFIXES):
        return []
    findings = []
    for number, text in lines:
        if ALLOW_MARKER in text:
            continue
        for label, pattern in patterns:
            if any(_is_leak(m) for m in pattern.finditer(text)):
                findings.append(Finding(path, number, label, text))
    return findings


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=REPO_ROOT, check=True, capture_output=True, text=True, errors="replace"
    ).stdout


_HUNK = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,\d+)? @@")


def added_lines_from_diff(diff: str) -> dict[str, list[tuple[int, str]]]:
    """Map each file in a unified diff (-U0) to the lines it adds."""
    added: dict[str, list[tuple[int, str]]] = {}
    path = None
    number = 0
    for line in diff.splitlines():
        if line.startswith("+++ "):
            target = line[4:]
            path = target[2:] if target.startswith("b/") else None
            continue
        if line.startswith("--- ") or line.startswith("diff "):
            continue
        hunk = _HUNK.match(line)
        if hunk:
            number = int(hunk.group(1))
            continue
        if path is None:
            continue
        if line.startswith("+"):
            added.setdefault(path, []).append((number, line[1:]))
            number += 1
        elif line.startswith(" "):
            number += 1
    return added


def _file_lines(path: str) -> list[tuple[int, str]]:
    full = REPO_ROOT / path
    try:
        text = full.read_text(errors="replace")
    except (OSError, UnicodeDecodeError):
        return []
    if "\0" in text[:8192]:
        return []
    return list(enumerate(text.splitlines(), start=1))


def collect(args: argparse.Namespace) -> dict[str, list[tuple[int, str]]]:
    if args.paths:
        return {p: _file_lines(p) for p in args.paths}
    if args.all:
        tracked = _git("ls-files", "-z").split("\0")
        return {p: _file_lines(p) for p in tracked if p and (REPO_ROOT / p).is_file()}
    if args.range:
        # Every commit in the range, merge commits included (-m), so a leak
        # added and later removed is still reported: it is published either way.
        diff = _git("log", "-m", "-p", "-U0", "--no-color", "--no-renames", "--format=", args.range)
    else:
        diff = _git("diff", "--cached", "-U0", "--no-color", "--no-renames")
    return added_lines_from_diff(diff)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--all", action="store_true", help="scan every tracked file")
    mode.add_argument("--range", help="scan lines added by the commits in a revision range")
    parser.add_argument("paths", nargs="*", help="scan these files")
    args = parser.parse_args(argv)
    if args.paths and (args.all or args.range):
        parser.error("give paths, --all or --range, not more than one")

    patterns = PATTERNS + load_local_patterns()
    findings: list[Finding] = []
    for path, lines in sorted(collect(args).items()):
        findings.extend(scan_lines(path, lines, patterns))

    if findings:
        for finding in findings:
            print(finding)
        print(
            f"\n{len(findings)} possible public-repo leak(s). This repository is public: "
            "remove them, or mark a deliberate fixture line with "
            f"'{ALLOW_MARKER}'. See AGENTS.md.",
            file=sys.stderr,
        )
        return 1
    print("No public-repo leaks found.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
