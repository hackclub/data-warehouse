"""scripts/check_public_leaks.py catches public-repo leaks before review does.

Sample secrets here are assembled at run time, so this file never holds a
string the checker (or any other scanner) would flag.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from scripts import check_public_leaks as leaks

REPO_ROOT = Path(__file__).resolve().parents[1]


def _labels(text: str, patterns=None) -> list[str]:
    findings = leaks.scan_lines("example.py", [(1, text)], patterns or leaks.PATTERNS)
    return [f.label for f in findings]


@pytest.mark.parametrize(
    "text, label",
    [
        ("host = '100." + "101.7.12'", "Tailscale (CGNAT 100.64.0.0/10) address"),
        ("ssh box" + ".tail0000" + ".ts.net", "Tailscale MagicDNS hostname"),
        ("key=" + "AKIA" + "Q" * 16, "AWS access key ID"),
        ("token " + "ghp_" + "a1" * 18, "GitHub token"),
        ("SLACK=" + "xoxb-" + "1234567890-abcdef", "Slack token"),
        ("OPENAI_API_KEY=" + "sk-" + "proj-" + "Ab1" * 12, "OpenAI or Anthropic API key"),
        ("-----BEGIN " + "OPENSSH PRIVATE KEY-----", "Private key block"),
        ("pat" + "A" * 14 + "." + "ab" * 32, "Airtable personal access token"),
        ("postgres://admin:" + "Zq8vLr2x" + "@db.prod-host.com:5432/app", "Database URL with a literal password"),
        ("see /" + "home/" + "someone/project/file", "Absolute home-directory path"),
        ("output in ." + "factory-scratch/run.log", "Path into an agent scratch folder"),
        ("notes in work/" + "2026-01-01-audit/report.md", "Dated private work folder"),
    ],
)
def test_flags_leaks(text, label):
    assert label in _labels(text)


@pytest.mark.parametrize(
    "text",
    [
        # The CGNAT range itself, as sling/assets.py documents it.
        "Tailscale range 100.64.0.0/10",
        "version 100.5.3.2",
        # Fixture credentials on reserved or loopback hosts.
        "postgres://u:s3cret@h/db",
        "postgresql://reader:pw-123x@127.0.0.1:5432/db",
        "postgres://u:abcd1234@db.example.test/wh",
        "postgres://u:abcd1234@pg-rw.ns.svc.cluster.local:5432/app",
        "postgres://u:abcd1234@198.51.100.1:5432/db",
        "postgres://u:${PASSWORD}@db.real-host.com/db",
        "postgres://u:password@db.real-host.com/db",
        # Placeholders and safe paths.
        "/home/runner/work/repo",
        "`.factory-scratch/` stays Git-ignored",
        "orjson is excluded via exclude-dependencies",
    ],
)
def test_ignores_safe_text(text):
    assert _labels(text) == []


def test_allow_marker_skips_a_line():
    line = "key=" + "AKIA" + "Q" * 16 + "  # public-leak-check: allow"
    assert _labels(line) == []


def test_local_patterns_file(tmp_path):
    private = tmp_path / "patterns"
    private.write_text("# comment\n\nsecret-internal-name\n")
    patterns = leaks.load_local_patterns(private)
    assert [label for label, _ in patterns] == ["Locally configured private pattern"]
    assert _labels("deploy to Secret-Internal-Name now", patterns) == ["Locally configured private pattern"]
    assert leaks.load_local_patterns(tmp_path / "missing") == []


def test_local_patterns_file_is_git_ignored():
    result = subprocess.run(
        ["git", "check-ignore", "-q", leaks.LOCAL_PATTERNS_FILE], cwd=REPO_ROOT
    )
    assert result.returncode == 0


def test_added_lines_from_diff_tracks_line_numbers():
    diff = (
        "diff --git a/a.py b/a.py\n"
        "--- a/a.py\n"
        "+++ b/a.py\n"
        "@@ -3,0 +4,2 @@\n"
        "+first\n"
        "+second\n"
        "diff --git a/gone.py b/gone.py\n"
        "--- a/gone.py\n"
        "+++ /dev/null\n"
        "@@ -1 +0,0 @@\n"
        "-removed\n"
    )
    assert leaks.added_lines_from_diff(diff) == {"a.py": [(4, "first"), (5, "second")]}


def _git(cwd, *args):
    subprocess.run(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
    )


@pytest.fixture
def main_and_linked_worktree(tmp_path, monkeypatch):
    monkeypatch.delenv("PUBLIC_LEAK_PATTERNS_FILE", raising=False)
    main = tmp_path / "main"
    main.mkdir()
    _git(main, "init", "-q")
    (main / "README.md").write_text("hello\n")
    _git(main, "add", "README.md")
    _git(main, "commit", "-q", "-m", "init")
    linked = tmp_path / "linked"
    _git(main, "worktree", "add", "-q", str(linked))
    return main, linked


def test_linked_worktree_reads_the_main_checkouts_patterns(main_and_linked_worktree):
    main, linked = main_and_linked_worktree
    (main / leaks.LOCAL_PATTERNS_FILE).write_text("private-ops-name\n")

    assert leaks.main_worktree(linked).resolve() == main.resolve()
    files = leaks.local_pattern_files(linked)
    assert [f.resolve() for f in files] == [(main / leaks.LOCAL_PATTERNS_FILE).resolve()]
    patterns = leaks.load_local_patterns(repo_root=linked)
    assert _labels("see Private-Ops-Name", patterns) == ["Locally configured private pattern"]


def test_pattern_files_are_read_once_and_all_combine(main_and_linked_worktree, tmp_path, monkeypatch):
    main, linked = main_and_linked_worktree
    (main / leaks.LOCAL_PATTERNS_FILE).write_text("from-main\n")

    # In the main checkout, its own file and "the main checkout's" file are one file.
    assert len(leaks.local_pattern_files(main)) == 1

    (linked / leaks.LOCAL_PATTERNS_FILE).write_text("from-linked\n")
    extra = tmp_path / "extra-patterns"
    extra.write_text("from-env\n")
    monkeypatch.setenv("PUBLIC_LEAK_PATTERNS_FILE", str(extra))
    patterns = leaks.load_local_patterns(repo_root=linked)
    assert sorted(p.pattern for _, p in patterns) == ["from-env", "from-linked", "from-main"]


def test_tracked_files_have_no_leaks():
    result = subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "check_public_leaks.py"),
            "--all",
            "--no-local-patterns",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
