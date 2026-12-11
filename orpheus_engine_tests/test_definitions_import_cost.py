"""Loading the Dagster definitions must not import heavy optional libraries.

Every webserver, daemon and run worker start imports orpheus_engine.definitions.
litellm alone added about 2 s to that, though only the AI resource calls it, so
orpheus_engine/defs/ai/resources.py imports it when a completion runs.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

LAZY_MODULES = ("litellm",)


def test_definitions_load_without_importing_lazy_modules():
    script = (
        "import sys, json\n"
        "import orpheus_engine.definitions\n"
        f"print(json.dumps([m for m in {LAZY_MODULES!r} if m in sys.modules]))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert result.returncode == 0, result.stderr[-4000:]
    assert result.stdout.strip().splitlines()[-1] == "[]", (
        "Importing orpheus_engine.definitions pulled in a module that should load "
        f"lazily: {result.stdout.strip()}"
    )


def test_ai_resource_still_reaches_litellm(monkeypatch):
    """The lazy import still hands the call to litellm.completion."""
    import litellm
    from pydantic import BaseModel

    from orpheus_engine.defs.ai.resources import AIResource

    class Answer(BaseModel):
        value: int

    calls = []

    def fake_completion(**kwargs):
        calls.append(kwargs)
        return Answer(value=7)

    monkeypatch.setattr(litellm, "completion", fake_completion)
    result = AIResource().generate_structured_response("2+5?", Answer, model="fake-model")
    assert result == Answer(value=7)
    assert calls[0]["model"] == "fake-model"
    assert calls[0]["response_format"] is Answer
