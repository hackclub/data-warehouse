"""How pytest-xdist splits the suite across workers (see [tool.pytest.ini_options]).

The suite runs with ``--dist loadgroup``. Every test is put in its module's
group, so a module runs on one worker and its module-scoped fixtures (a
throwaway Postgres, a dbt compile, a 300,000-row load) are built once, as with
``--dist loadfile``.

A test marked ``spread_across_workers`` stays out of its module's group, so
xdist may run it on any worker. Use it only on slow tests that need nothing
from the tests before them: such a test can get its own copy of a
module-scoped fixture on another worker.
"""

from __future__ import annotations

import pytest


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "spread_across_workers: let pytest-xdist run this slow, self-contained test "
        "on any worker instead of with the rest of its module",
    )


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config, items):
    for item in items:
        if item.get_closest_marker("spread_across_workers") or item.get_closest_marker("xdist_group"):
            continue
        item.add_marker(pytest.mark.xdist_group(name=item.nodeid.split("::", 1)[0]))
