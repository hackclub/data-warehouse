"""The Dagster image installs exactly uv.lock and runs its tools directly.

docker_deploy/Dockerfile once ran an unpinned `uv pip install` after
`uv sync`, which could pull packages the lockfile excludes (orjson, see
test_no_orjson.py). These checks keep the install locked and the startup
script off `uv run`, which would try to sync the environment at startup.
"""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE = (REPO_ROOT / "docker_deploy" / "Dockerfile").read_text()
START_SH = (REPO_ROOT / "scripts" / "start.sh").read_text()


def _instructions(text: str) -> list[str]:
    joined = re.sub(r"\\\n", " ", text)
    return [line.strip() for line in joined.splitlines() if line.strip() and not line.strip().startswith("#")]


def test_dependencies_install_from_the_lockfile_only():
    runs = [line for line in _instructions(DOCKERFILE) if line.upper().startswith("RUN ")]
    assert any("uv sync --frozen --no-dev" in line for line in runs), runs
    for line in runs:
        assert "pip install" not in line, line


def test_uv_image_is_pinned_by_tag_and_digest():
    sources = re.findall(r"COPY --from=(ghcr\.io/astral-sh/uv\S*)", DOCKERFILE)
    assert sources, "docker_deploy/Dockerfile no longer copies uv from its image"
    for source in sources:
        assert re.fullmatch(r"ghcr\.io/astral-sh/uv:\d+\.\d+\.\d+@sha256:[0-9a-f]{64}", source), source


def test_start_script_runs_venv_tools_without_uv_run():
    commands = _instructions(START_SH)
    assert not [line for line in commands if re.search(r"\buv run\b", line)], commands
