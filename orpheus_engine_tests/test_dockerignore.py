"""The root .dockerignore must not hide anything a root-context image copies.

docker_deploy/Dockerfile, warehouse_ops/Dockerfile and dashbored/Dockerfile all
build with the repository root as their context, so the root .dockerignore
applies to each of them. A pattern that hides a copied path breaks that build
(or silently drops a file from it). This test reads every COPY/ADD source in
those Dockerfiles and checks that no tracked file under it is ignored.

The matcher follows Docker's rules: patterns are relative to the context root,
`*` and `?` stay within one path segment, `**` crosses segments, a pattern that
matches a directory ignores everything under it, `!` re-includes, and the last
matching pattern wins.
"""

from __future__ import annotations

import posixpath
import re
import shlex
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
ROOT_CONTEXT_DOCKERFILES = (
    "docker_deploy/Dockerfile",
    "warehouse_ops/Dockerfile",
    "dashbored/Dockerfile",
)


def _pattern_regex(pattern: str) -> re.Pattern[str]:
    out = []
    i = 0
    while i < len(pattern):
        char = pattern[i]
        if pattern.startswith("**/", i):
            out.append("(?:.*/)?")
            i += 3
            continue
        if pattern.startswith("**", i):
            out.append(".*")
            i += 2
            continue
        if char == "*":
            out.append("[^/]*")
        elif char == "?":
            out.append("[^/]")
        elif char == "[":
            end = pattern.find("]", i + 1)
            if end == -1:
                out.append(re.escape(char))
            else:
                body = pattern[i + 1 : end]
                if body.startswith("!"):
                    body = "^" + body[1:]
                out.append("[" + body + "]")
                i = end
        elif char == "\\" and i + 1 < len(pattern):
            out.append(re.escape(pattern[i + 1]))
            i += 1
        else:
            out.append(re.escape(char))
        i += 1
    return re.compile("^" + "".join(out) + "$")


def parse_dockerignore(text: str) -> list[tuple[bool, re.Pattern[str]]]:
    rules = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        include = line.startswith("!")
        if include:
            line = line[1:].strip()
        line = posixpath.normpath(line.lstrip("/"))
        rules.append((include, _pattern_regex(line)))
    return rules


def is_ignored(path: str, rules: list[tuple[bool, re.Pattern[str]]]) -> bool:
    """True if Docker would leave `path` (relative to the context) out."""
    parts = path.split("/")
    candidates = ["/".join(parts[: n + 1]) for n in range(len(parts))]
    ignored = False
    for include, regex in rules:
        if any(regex.match(candidate) for candidate in candidates):
            ignored = not include
    return ignored


def copy_sources(dockerfile: str) -> list[str]:
    """Context paths a Dockerfile copies (COPY/ADD without --from)."""
    text = (REPO_ROOT / dockerfile).read_text()
    text = re.sub(r"\\\n", " ", text)
    sources = []
    for line in text.splitlines():
        words = shlex.split(line.strip(), comments=True) if line.strip() else []
        if not words or words[0].upper() not in ("COPY", "ADD"):
            continue
        args = words[1:]
        if any(arg.startswith("--from") for arg in args):
            continue
        args = [arg for arg in args if not arg.startswith("--")]
        for source in args[:-1]:
            sources.append(posixpath.normpath(source.removeprefix("./").lstrip("/") or "."))
    return sources


def _tracked_files() -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z"], cwd=REPO_ROOT, check=True, capture_output=True, text=True
    ).stdout
    return [path for path in out.split("\0") if path]


def _files_under(source: str, tracked: list[str]) -> list[str]:
    if source == ".":
        return tracked
    return [path for path in tracked if path == source or path.startswith(source + "/")]


@pytest.mark.parametrize("dockerfile", ROOT_CONTEXT_DOCKERFILES)
def test_root_dockerignore_keeps_every_copied_path(dockerfile):
    rules = parse_dockerignore((REPO_ROOT / ".dockerignore").read_text())
    tracked = _tracked_files()
    sources = copy_sources(dockerfile)
    assert sources, f"no COPY sources found in {dockerfile}"
    problems = []
    for source in sources:
        files = _files_under(source, tracked)
        if not files:
            problems.append(f"{source}: no tracked file at this path")
            continue
        hidden = [path for path in files if is_ignored(path, rules)]
        if hidden:
            problems.append(f"{source}: .dockerignore hides {hidden[:5]}")
    assert not problems, f"{dockerfile} copies paths the root .dockerignore excludes: {problems}"


def test_every_root_context_dockerfile_is_listed():
    """A new Dockerfile that builds from the root must be added above."""
    listed = set(ROOT_CONTEXT_DOCKERFILES)
    for path in _tracked_files():
        if Path(path).name != "Dockerfile" or path in listed:
            continue
        text = (REPO_ROOT / path).read_text()
        folder = str(Path(path).parent)
        # Paths named from the repository root (its own folder included)
        # mean the image builds from the root.
        root_relative = [s for s in copy_sources(path) if s == folder or s.startswith(folder + "/")]
        assert not root_relative and f"docker build -f {path} ." not in text, (
            f"{path} builds from the repository root; add it to ROOT_CONTEXT_DOCKERFILES"
        )


def test_dockerignore_keeps_secrets_and_history_out():
    rules = parse_dockerignore((REPO_ROOT / ".dockerignore").read_text())
    for path in (
        ".git/config",
        ".env",
        "dashbored/.env.local",
        ".venv/bin/python",
        ".factory-" + "scratch/notes.md",
        "work/" + "2026-01-01-x/a.md",
        "dashbored/node_modules/pkg/index.js",
        "orpheus_engine_tests/test_x.py",
    ):
        assert is_ignored(path, rules), path


def test_matcher_follows_docker_rules():
    rules = parse_dockerignore("dashbored\n**/*.csv\n!keep/*.csv\n/*pat\n")
    assert is_ignored("dashbored/app/x.py", rules)
    assert is_ignored("a/b/data.csv", rules)
    assert not is_ignored("keep/data.csv", rules)
    assert is_ignored("github-pat", rules)
    assert not is_ignored("orpheus_engine/compat/x.py", rules)
    assert not is_ignored("dashboredx/a", rules)
