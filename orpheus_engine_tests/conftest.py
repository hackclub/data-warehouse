"""Shared pytest fixtures for orpheus_engine_tests."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _no_always_hot_airtable_bases(request, monkeypatch):
    """Tests use synthetic Airtable bases, so the real always-hot list stays out of them.

    A test that checks ALWAYS_HOT_BASE_IDS itself opts back in with
    ``@pytest.mark.real_always_hot``.
    """
    if request.node.get_closest_marker("real_always_hot") is None:
        from orpheus_engine.defs.airtable_sync import config as airtable_sync_config

        monkeypatch.setattr(airtable_sync_config, "ALWAYS_HOT_BASE_IDS", ())
    yield


def pytest_configure(config):
    config.addinivalue_line("markers", "real_always_hot: keep the real ALWAYS_HOT_BASE_IDS in this test")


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
