"""Shared pytest fixtures for orpheus_engine_tests."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _reset_dagster_definitions_load_context():
    """Clear Dagster's global definitions-load state after each test.

    Tests that evaluate schedules or materialize assets against an ephemeral
    ``dg.instance_for_test()`` can leave ``DefinitionsLoadContext._instance``
    and ``DefsStateStorage``'s ``_active_storages`` contextvar pointing at that
    temporary SQLite directory after it has been deleted, causing later
    ``Definitions(...).resolve_asset_graph()`` calls to fail with
    ``sqlite3.OperationalError: unable to open database file``.
    """
    yield
    try:
        from dagster._core.definitions.definitions_load_context import DefinitionsLoadContext

        DefinitionsLoadContext._instance = None
    except Exception:
        pass
    try:
        from dagster._core.storage.defs_state.base import _active_storages

        _active_storages.set(())
    except Exception:
        pass
