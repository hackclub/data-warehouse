"""
A dlt load must go to the dataset the code names, even after its schema was renamed.

dlt keeps ``dataset_name`` in the pipeline state it stores in
``<dataset>._dlt_pipeline_state``. Each load here starts from an empty working
directory and restores that state, and the restore overwrote the dataset name
the code passed. After the Phase 2 rename (``airtable_<base>`` ->
``base_airtable_<base>``, 2026-12-09) every Airtable and Loops load went back to
the old schema name: dlt created the old schema again, loads "succeeded" into
it, and loads whose nested tables were empty failed on
``DELETE FROM "airtable_<base>"."<table>__<field>"`` (relation does not exist).

The Postgres tests run against a throwaway loopback server with fake data and
are skipped when initdb/pg_ctl are not installed.
"""

from __future__ import annotations

import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import dlt
import pytest

from orpheus_engine.defs.dlt import assets as dlt_assets
from orpheus_engine.defs.dlt.assets import (
    DltDatasetMismatch,
    check_loaded_dataset,
    open_warehouse_pipeline,
)
from orpheus_engine.defs.dlt.lock_safe_postgres import LockSafePostgres

# The throwaway server fixture is shared with the lock-safe replace tests.
from orpheus_engine_tests.test_dlt_lock_safe_replace import _connect, _rows, pg_url  # noqa: F401

REPO_ROOT = Path(__file__).resolve().parents[1]

OLD = "airtable_rename_test"
NEW = "base_airtable_rename_test"

# Nested tables like the Airtable link and list fields that failed in production.
V1 = [
    {"id": "rec1", "name": "one", "links": ["recA"], "owners": ["recX", "recY"]},
    {"id": "rec2", "name": "two", "links": [], "owners": ["recZ"]},
]
# No row has a link this time, so dlt does not create projects__links in a new schema.
V2 = [
    {"id": "rec2", "name": "two (edited)", "links": [], "owners": ["recQ"]},
    {"id": "rec3", "name": "three", "links": [], "owners": []},
]


class _Log:
    def __init__(self):
        self.warnings: list[str] = []

    def warning(self, message: str) -> None:
        self.warnings.append(message)


def _dir(tmp_path: Path) -> str:
    return str(tmp_path / f"pipelines_{time.monotonic_ns()}")


def _plain_pipeline(url: str, tmp_path: Path, dataset: str):
    """How the assets built their pipeline before the fix."""
    return dlt.pipeline(
        pipeline_name="rename_test_projects",
        destination=LockSafePostgres(credentials=url),
        dataset_name=dataset,
        pipelines_dir=_dir(tmp_path),
    )


def _run(pipeline, rows):
    return pipeline.run(
        rows,
        table_name="projects",
        write_disposition="replace",
        primary_key="id",
        loader_file_format="insert_values",
    )


def _schemas(cur) -> set[str]:
    return {r[0] for r in _rows(cur, "SELECT nspname FROM pg_namespace WHERE nspname LIKE '%rename_test%'")}


def _rename_like_phase2(url: str) -> None:
    with closing(_connect(url)) as conn, conn.cursor() as cur:
        cur.execute(f"ALTER SCHEMA {OLD} RENAME TO {NEW}")


@pytest.fixture
def renamed(pg_url, tmp_path, monkeypatch):  # noqa: F811 - pytest fixture
    """A dataset loaded under OLD, then renamed to NEW the way Phase 2 did it."""
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {OLD} CASCADE")
        cur.execute(f"DROP SCHEMA IF EXISTS {NEW} CASCADE")
    _run(_plain_pipeline(pg_url, tmp_path, OLD), V1)
    _rename_like_phase2(pg_url)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", pg_url)
    return pg_url


def test_restored_state_used_to_send_the_load_to_the_old_schema(renamed, tmp_path):
    """Control: plain dlt reproduces the production failure."""
    pipeline = _plain_pipeline(renamed, tmp_path, NEW)
    with pytest.raises(Exception) as excinfo:
        _run(pipeline, V2)
    chain = dlt_assets._exception_chain_text(excinfo.value)
    assert f'relation "{OLD}.projects__links" does not exist' in chain
    assert f'DELETE FROM "{OLD}"."projects__links"' in chain
    with closing(_connect(renamed)) as conn, conn.cursor() as cur:
        assert OLD in _schemas(cur)  # dlt made the old schema again


def test_load_after_rename_goes_to_the_new_schema(renamed, tmp_path):
    log = _Log()
    pipeline, stale = open_warehouse_pipeline("rename_test_projects", NEW, _dir(tmp_path), log=log)
    assert stale == OLD
    assert pipeline.dataset_name == NEW
    assert log.warnings and OLD in log.warnings[0]

    info = _run(pipeline, V2)
    check_loaded_dataset(info, NEW)

    with closing(_connect(renamed)) as conn, conn.cursor() as cur:
        assert _schemas(cur) == {NEW}, "the old schema must not come back"
        assert _rows(cur, f"SELECT id, name FROM {NEW}.projects ORDER BY id") == [
            ("rec2", "two (edited)"), ("rec3", "three"),
        ]
        # Every nested table was replaced, including the one with no rows this load.
        assert _rows(cur, f"SELECT count(*) FROM {NEW}.projects__links") == [(0,)]
        assert _rows(cur, f"SELECT value FROM {NEW}.projects__owners") == [("recQ",)]

    # The load stored the new name, so the next run restores it and needs no pin.
    log = _Log()
    pipeline, stale = open_warehouse_pipeline("rename_test_projects", NEW, _dir(tmp_path), log=log)
    assert stale is None and not log.warnings
    check_loaded_dataset(_run(pipeline, V1), NEW)
    with closing(_connect(renamed)) as conn, conn.cursor() as cur:
        assert _schemas(cur) == {NEW}
        assert _rows(cur, f"SELECT count(*) FROM {NEW}.projects__links") == [(1,)]


def test_pin_wins_after_dlt_already_made_the_old_schema_again(renamed, tmp_path):
    """Production shape: after the rename, plain loads (with every nested table non-empty)
    succeeded into a re-made OLD schema and stored newer state there. The pin still
    reads the state in NEW and loads into NEW."""
    v1b = [{"id": "rec1", "name": "one", "links": ["recA"], "owners": ["recX"], "extra": "new col"}]
    for _ in range(2):
        _run(_plain_pipeline(renamed, tmp_path, NEW), v1b)
    with closing(_connect(renamed)) as conn, conn.cursor() as cur:
        assert OLD in _schemas(cur)

    pipeline, stale = open_warehouse_pipeline("rename_test_projects", NEW, _dir(tmp_path), log=_Log())
    assert stale == OLD
    check_loaded_dataset(_run(pipeline, v1b), NEW)
    with closing(_connect(renamed)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT id, extra FROM {NEW}.projects") == [("rec1", "new col")]

    pipeline, stale = open_warehouse_pipeline("rename_test_projects", NEW, _dir(tmp_path), log=_Log())
    assert stale is None
    check_loaded_dataset(_run(pipeline, [{"id": "rec9", "name": "n", "links": [], "owners": []}]), NEW)
    with closing(_connect(renamed)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT count(*) FROM {NEW}.projects__links") == [(0,)]


def test_first_load_needs_no_pin(pg_url, tmp_path, monkeypatch):  # noqa: F811 - pytest fixture
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", pg_url)
    dataset = "base_airtable_fresh_rename_test"
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {dataset} CASCADE")
    pipeline, stale = open_warehouse_pipeline("fresh_rename_test", dataset, _dir(tmp_path))
    assert stale is None
    check_loaded_dataset(_run(pipeline, V1), dataset)


def _empty_dataset(url: str, dataset: str) -> None:
    with closing(_connect(url)) as conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {dataset} CASCADE")


def test_real_empty_load_passes_the_check(pg_url, tmp_path, monkeypatch):  # noqa: F811 - pytest fixture
    """Production shape: an Airtable table that has never had a record.

    The first run stores the pipeline state, so dlt loads one package. From the
    next run on there is nothing to load: no package, and dataset_name is None.
    """
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", pg_url)
    dataset = "base_airtable_never_filled_load_test"
    _empty_dataset(pg_url, dataset)

    first = _run(open_warehouse_pipeline("never_filled_load_test", dataset, _dir(tmp_path))[0], [])
    assert first.loads_ids and first.dataset_name == dataset
    check_loaded_dataset(first, dataset)

    for _ in range(2):
        info = _run(open_warehouse_pipeline("never_filled_load_test", dataset, _dir(tmp_path))[0], [])
        assert info.loads_ids == [] and info.load_packages == []
        assert info.dataset_name is None
        check_loaded_dataset(info, dataset)
        with pytest.raises(DltDatasetMismatch, match="loaded nothing.*'base_airtable_other'"):
            check_loaded_dataset(info, "base_airtable_other")


def test_empty_load_of_a_table_with_rows_still_loads_and_empties_it(pg_url, tmp_path, monkeypatch):  # noqa: F811
    """A table that had rows: the replace load runs (and clears it), so the full check applies."""
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", pg_url)
    dataset = "base_airtable_emptied_load_test"
    _empty_dataset(pg_url, dataset)
    check_loaded_dataset(_run(open_warehouse_pipeline("emptied_load_test", dataset, _dir(tmp_path))[0], V1), dataset)

    for _ in range(2):
        info = _run(open_warehouse_pipeline("emptied_load_test", dataset, _dir(tmp_path))[0], [])
        assert info.loads_ids and info.dataset_name == dataset
        check_loaded_dataset(info, dataset)
        with pytest.raises(DltDatasetMismatch, match="'base_airtable_emptied_load_test', expected"):
            check_loaded_dataset(info, "base_airtable_other")
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f"SELECT count(*) FROM {dataset}.projects") == [(0,)]


def test_empty_load_after_rename_goes_to_the_new_schema(renamed, tmp_path):
    pipeline, stale = open_warehouse_pipeline("rename_test_projects", NEW, _dir(tmp_path), log=_Log())
    assert stale == OLD
    info = _run(pipeline, [])
    check_loaded_dataset(info, NEW)
    with closing(_connect(renamed)) as conn, conn.cursor() as cur:
        assert OLD not in _schemas(cur), "the old schema must not come back"
        assert _rows(cur, f"SELECT count(*) FROM {NEW}.projects") == [(0,)]


# --- No database ---------------------------------------------------------------


def _info(dataset_name, loaded: bool, pipeline_dataset="base_airtable_campfire"):
    """The LoadInfo fields check_loaded_dataset reads, shaped like dlt 1.9 fills them."""
    return SimpleNamespace(
        dataset_name=dataset_name,
        loads_ids=["1765456440.1"] if loaded else [],
        load_packages=[object()] if loaded else [],
        pipeline=SimpleNamespace(dataset_name=pipeline_dataset),
    )


def test_check_loaded_dataset_fails_on_the_wrong_schema():
    check_loaded_dataset(_info("base_loops", True, "base_loops"), "base_loops")
    with pytest.raises(DltDatasetMismatch, match="'loops', expected 'base_loops'"):
        check_loaded_dataset(_info("loops", True, "base_loops"), "base_loops")
    with pytest.raises(DltDatasetMismatch, match="'public', expected 'base_airtable_campfire'"):
        check_loaded_dataset(_info("public", True), "base_airtable_campfire")


def test_check_loaded_dataset_fails_when_data_loaded_without_a_dataset():
    with pytest.raises(DltDatasetMismatch, match="'None', expected 'base_airtable_campfire'"):
        check_loaded_dataset(_info(None, True), "base_airtable_campfire")


def test_check_loaded_dataset_accepts_an_empty_load():
    """Production 2026-12-11: Airtable tables with no records loaded no package,
    and dlt reported dataset_name=None."""
    check_loaded_dataset(_info(None, False), "base_airtable_campfire")


def test_check_loaded_dataset_fails_on_an_empty_load_aimed_at_the_wrong_schema():
    with pytest.raises(DltDatasetMismatch, match="points at dataset 'airtable_campfire'"):
        check_loaded_dataset(_info(None, False, "airtable_campfire"), "base_airtable_campfire")
    with pytest.raises(DltDatasetMismatch, match="points at dataset 'None'"):
        check_loaded_dataset(_info(None, False, None), "base_airtable_campfire")


def test_every_warehouse_dlt_pipeline_is_opened_through_the_pin():
    """A bare dlt.pipeline(...) in sync code would restore a stale dataset name."""
    source = Path(dlt_assets.__file__).read_text()
    assert source.count("dlt.pipeline(") == 1, "only open_warehouse_pipeline may call dlt.pipeline"
    assert source.count("check_loaded_dataset(info, ") == source.count("open_warehouse_pipeline(") - 1
    offenders = [
        str(path.relative_to(REPO_ROOT))
        for path in (REPO_ROOT / "orpheus_engine").rglob("*.py")
        if path != Path(dlt_assets.__file__) and "dlt.pipeline(" in path.read_text()
    ]
    assert not offenders, f"open dlt pipelines with open_warehouse_pipeline: {offenders}"
