"""A column dropped from an Airtable dlt load must stay out of later loads.

Production case: the purge job dropped a credential column from a warehouse
table that a dlt Airtable sync loads with write_disposition="replace". The sync
already leaves the field out of its data, but every load starts from an empty
working directory and restores the schema stored in _dlt_version, which still
lists the column. dlt's insert_values writer then emits that column, and the
load fails with 'column ... does not exist'.

These tests use a local duckdb destination and made-up rows.
"""

import dlt
import pytest

from orpheus_engine.defs.dlt.assets import _prune_dropped_columns_from_stored_schema

PIPELINE = "campfire_to_warehouse_participants"
DATASET = "airtable_campfire"
TABLE = "participants"


def _pipeline(tmp_path, run: str, db_path):
    return dlt.pipeline(
        pipeline_name=PIPELINE,
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path / f"pipelines_{run}"),  # fresh dir per run, as in prod
    )


def _load(pipeline, rows):
    return pipeline.run(
        rows,
        table_name=TABLE,
        write_disposition="replace",
        primary_key="id",
        loader_file_format="insert_values",
    )


def _table_columns(db_path) -> set[str]:
    import duckdb

    with duckdb.connect(str(db_path)) as con:
        return {
            r[0]
            for r in con.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = ? AND table_name = ?",
                [DATASET, TABLE],
            ).fetchall()
        }


def _latest_stored_columns(db_path) -> set[str]:
    import json

    import duckdb

    with duckdb.connect(str(db_path)) as con:
        (schema_json,) = con.execute(
            f"SELECT schema FROM {DATASET}._dlt_version "
            "WHERE schema_name = ? ORDER BY inserted_at DESC, version DESC LIMIT 1",
            [PIPELINE],
        ).fetchone()
    return set(json.loads(schema_json)["tables"][TABLE]["columns"])


@pytest.fixture()
def purged_destination(tmp_path):
    """A destination whose stored schema still lists a column the table lost."""
    import duckdb

    db_path = tmp_path / "warehouse.duckdb"
    _load(
        _pipeline(tmp_path, "before_purge", db_path),
        [
            {"id": "rec1", "name": "Example One", "checkin_token": "placeholder-1"},
            {"id": "rec2", "name": "Example Two", "checkin_token": "placeholder-2"},
        ],
    )
    assert "checkin_token" in _latest_stored_columns(db_path)
    # What warehouse_secret_column_purge_job does to the live table.
    with duckdb.connect(str(db_path)) as con:
        con.execute(f"ALTER TABLE {DATASET}.{TABLE} DROP COLUMN checkin_token")
    assert "checkin_token" not in _table_columns(db_path)
    return db_path


ROWS_WITHOUT_SECRET = [
    {"id": "rec1", "name": "Example One"},
    {"id": "rec3", "name": "Example Three"},
]


def test_load_without_prune_fails_on_the_purged_column(tmp_path, purged_destination):
    # Reproduces the production failure, so the test below proves the fix.
    with pytest.raises(Exception, match="checkin_token"):
        _load(_pipeline(tmp_path, "unpruned", purged_destination), ROWS_WITHOUT_SECRET)


def test_prune_lets_the_load_succeed_and_stores_a_pruned_schema(tmp_path, purged_destination):
    pipeline = _pipeline(tmp_path, "pruned", purged_destination)
    removed = _prune_dropped_columns_from_stored_schema(pipeline, TABLE, ["checkin_token"])
    assert removed == ["checkin_token"]

    _load(pipeline, ROWS_WITHOUT_SECRET)

    assert "checkin_token" not in _table_columns(purged_destination)
    assert "checkin_token" not in _latest_stored_columns(purged_destination)

    # The next run restores the pruned schema, so it loads with nothing to prune.
    later = _pipeline(tmp_path, "later", purged_destination)
    assert _prune_dropped_columns_from_stored_schema(later, TABLE, ["checkin_token"]) == []
    _load(later, ROWS_WITHOUT_SECRET)
    assert "checkin_token" not in _table_columns(purged_destination)


def test_prune_keeps_other_columns_and_rows(tmp_path, purged_destination):
    import duckdb

    pipeline = _pipeline(tmp_path, "pruned", purged_destination)
    _prune_dropped_columns_from_stored_schema(pipeline, TABLE, ["checkin_token", "not_a_column"])
    _load(pipeline, ROWS_WITHOUT_SECRET)
    with duckdb.connect(str(purged_destination)) as con:
        rows = con.execute(f"SELECT id, name FROM {DATASET}.{TABLE} ORDER BY id").fetchall()
    assert rows == [("rec1", "Example One"), ("rec3", "Example Three")]
    assert {"id", "name"} <= _latest_stored_columns(purged_destination)


def test_prune_is_a_no_op_on_a_first_load(tmp_path):
    db_path = tmp_path / "empty.duckdb"
    pipeline = _pipeline(tmp_path, "first", db_path)
    assert _prune_dropped_columns_from_stored_schema(pipeline, TABLE, ["checkin_token"]) == []
    _load(pipeline, ROWS_WITHOUT_SECRET)
    assert "checkin_token" not in _table_columns(db_path)


def test_prune_without_drop_columns_does_not_touch_the_destination(tmp_path):
    class Untouchable:
        def sync_destination(self):  # pragma: no cover - must not be called
            raise AssertionError("synced although nothing is dropped")

    assert _prune_dropped_columns_from_stored_schema(Untouchable(), TABLE, []) == []
