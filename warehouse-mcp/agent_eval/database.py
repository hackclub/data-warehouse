"""Start a throwaway local Postgres with the fixture loaded.

Uses the repo's ``orpheus_engine_tests/local_postgres.py`` (standard library
only, so this tool's own environment can import it): a cluster on 127.0.0.1
with no Unix socket, stopped and deleted when the context ends. Nothing here
can reach a real warehouse.
"""

from __future__ import annotations

import contextlib
import importlib.util
import sys
import tempfile
from pathlib import Path
from typing import Iterator

import psycopg

from . import fixture

REPO_ROOT = Path(__file__).resolve().parents[2]
_LOCAL_POSTGRES = REPO_ROOT / "orpheus_engine_tests" / "local_postgres.py"


def local_postgres_module():
    """orpheus_engine_tests/local_postgres.py, loaded without its package."""
    name = "agent_eval_local_postgres"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _LOCAL_POSTGRES)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[name] = module  # dataclasses look their module up while executing it
    spec.loader.exec_module(module)
    return module


def available() -> bool:
    return _LOCAL_POSTGRES.exists() and local_postgres_module().available()


@contextlib.contextmanager
def fixture_database() -> Iterator[str]:
    """Yield the read-only login's URL for a fresh cluster with the fixture loaded."""
    local_postgres = local_postgres_module()
    with tempfile.TemporaryDirectory(prefix="agent-eval-pg-") as root:
        # UTC, as in production, so dates and day windows do not depend on the host's zone.
        server = local_postgres.start(Path(root), options="-c TimeZone=UTC")
        try:
            with psycopg.connect(server.dsn(), autocommit=True) as conn:
                fixture.load(conn)
            yield server.dsn(user=fixture.READER_ROLE, password=fixture.READER_PASSWORD)
        finally:
            server.stop()
