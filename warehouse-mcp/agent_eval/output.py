"""Where results go: never anywhere Git would publish them.

Results hold model transcripts and answers, so they stay out of this public
repository. The default is the Git-ignored work/agent-eval/ folder at the repo
root. Any directory inside the repository must be Git-ignored; a directory
outside it is the caller's choice (a private repository, for example).
"""

from __future__ import annotations

import json
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .database import REPO_ROOT

DEFAULT_OUTPUT_ROOT = REPO_ROOT / "work" / "agent-eval"


class UnsafeOutputDir(ValueError):
    pass


def _inside(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def is_git_ignored(path: Path, repo_root: Path = REPO_ROOT) -> bool:
    result = subprocess.run(
        ["git", "-C", str(repo_root), "check-ignore", "-q", "--no-index", str(path)],
        capture_output=True,
        check=False,
    )
    return result.returncode == 0


def check_output_dir(path: Path, repo_root: Path = REPO_ROOT) -> Path:
    """The resolved directory, or UnsafeOutputDir if Git could publish files in it."""
    resolved = path.expanduser().resolve()
    root = repo_root.resolve()
    if _inside(resolved, root):
        probe = resolved / "results.json"
        if not is_git_ignored(probe, root):
            raise UnsafeOutputDir(
                f"{resolved} is inside the repository and not Git-ignored. Results must never "
                f"be committed to this public repository: use {DEFAULT_OUTPUT_ROOT} (ignored) "
                "or a directory outside the repository."
            )
    return resolved


def run_dir(label: str, output_dir: Path | None = None) -> Path:
    """A new directory for one run: <output root>/<UTC time>-<label>."""
    base = check_output_dir(output_dir or DEFAULT_OUTPUT_ROOT)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    safe = re.sub(r"[^A-Za-z0-9_-]+", "-", label).strip("-") or "run"
    path = base / f"{stamp}-{safe}"
    path.mkdir(parents=True, exist_ok=False)
    return path


def write_json(path: Path, doc: dict[str, Any]) -> None:
    check_output_dir(path.parent)
    path.write_text(json.dumps(doc, indent=2, default=str) + "\n")


def write_text(path: Path, text: str) -> None:
    check_output_dir(path.parent)
    path.write_text(text)
