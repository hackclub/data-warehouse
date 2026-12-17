"""orjson must stay out of the warehouse.

orjson has unpatched code execution and key-cache poisoning flaws (Trail of
Bits, 2026-12-10). dlt serializes every synced row with it, so crafted values
in a source such as Airtable reach it. pyproject.toml installs
meteorjson[orjson], whose import hook serves every `import orjson`. The hook
alone leaves orjson installed, and Trail of Bits notes it can miss imports
that run before it, so orjson is also excluded from the environment.
"""

import importlib
import tomllib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def _lock_packages() -> dict[str, str]:
    lock = tomllib.loads((REPO_ROOT / "uv.lock").read_text())
    return {pkg["name"]: pkg["version"] for pkg in lock["package"]}


def test_pyproject_excludes_orjson_and_requires_meteorjson_shim():
    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())
    assert "orjson" in pyproject["tool"]["uv"]["exclude-dependencies"]
    deps = pyproject["project"]["dependencies"]
    assert any(dep.startswith("meteorjson[orjson]") for dep in deps), deps


def test_lockfile_has_no_orjson():
    packages = _lock_packages()
    assert "orjson" not in packages
    assert "meteorjson" in packages
    assert "meteorjson-orjson" in packages


def test_orjson_imports_resolve_to_meteorjson():
    orjson = importlib.import_module("orjson")
    meteorjson = importlib.import_module("meteorjson")
    assert orjson is meteorjson


def test_dlt_and_dagster_dbt_use_meteorjson():
    from dagster_dbt.core import dbt_cli_invocation
    from dlt.common.json import _orjson

    meteorjson = importlib.import_module("meteorjson")
    assert _orjson.orjson is meteorjson
    # dagster-dbt 0.29.34 dropped its orjson dependency; if a future release
    # re-introduces it, it must still resolve to meteorjson.
    if hasattr(dbt_cli_invocation, "orjson"):
        assert dbt_cli_invocation.orjson is meteorjson
    assert _orjson.dumps({"a": 1, "b": [True, None]}) == '{"a":1,"b":[true,null]}'
    assert _orjson.loads('{"admin": false, "group:x": true}') == {
        "admin": False,
        "group:x": True,
    }
