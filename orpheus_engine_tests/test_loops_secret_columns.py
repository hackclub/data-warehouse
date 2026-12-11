"""Loops contact properties holding per-person links stay out of base_loops.audience.

The Loops export names properties in camelCase; dlt stores them snake_cased. The
inventory lists the warehouse names, and the load drops every export column that
normalizes to one of them before it loads. Once the purge job has dropped such a
column from the warehouse, the load also prunes it from the schema dlt restores,
so a replace load neither fails nor brings the column back.

These tests use a local duckdb destination and made-up values.
"""

import polars as pl
import pytest

import dlt
from dlt.common.normalizers.naming.snake_case import NamingConvention

from orpheus_engine.defs.dlt.assets import (
    _prune_dropped_columns_from_stored_schema,
    drop_loops_secret_columns,
    loops_audience_secret_columns,
    sanitize_postgres_column_name,
)
from orpheus_engine.defs.secret_columns.inventory import DLT_LOOPS, SECRET_COLUMNS

PIPELINE = "loops_to_warehouse"
DATASET = "base_loops"
TABLE = "audience"

# How the Loops export names each inventory property.
LOOPS_PROPERTY_NAMES = {
    "summer_camp_magic_link": "summerCampMagicLink",
    "daydream_check_in_link": "daydreamCheckInLink",
    "haven_latest_signup_attend_invite_link": "havenLatestSignupAttendInviteLink",
    "intention_formula": "intentionFormula",
    "fallin_sign_up": "fallinSignUp",
    "fallin_sign_up_link": "fallinSignUpLink",
}

FAKE_LINK = "https://example.invalid/login?token=placeholder"


def test_the_contract_column_is_inventoried_for_the_loops_load():
    loops = {c.column for c in SECRET_COLUMNS if c.sync == DLT_LOOPS}
    assert "summer_camp_magic_link" in loops
    assert set(loops_audience_secret_columns()) == loops
    for column in SECRET_COLUMNS:
        if column.sync == DLT_LOOPS:
            assert (column.schema, column.table) == (DATASET, TABLE), column


def test_every_loops_inventory_column_has_a_known_export_name():
    assert set(LOOPS_PROPERTY_NAMES) == set(loops_audience_secret_columns())
    naming = NamingConvention()
    for warehouse_name, export_name in LOOPS_PROPERTY_NAMES.items():
        assert naming.normalize_identifier(sanitize_postgres_column_name(export_name)) == warehouse_name


@pytest.mark.parametrize("warehouse_name", sorted(LOOPS_PROPERTY_NAMES))
@pytest.mark.parametrize("spelling", ["export", "warehouse", "variant"])
def test_drop_removes_the_column_however_it_is_spelled(warehouse_name, spelling):
    name = {
        "export": LOOPS_PROPERTY_NAMES[warehouse_name],
        "warehouse": warehouse_name,
        "variant": f"{LOOPS_PROPERTY_NAMES[warehouse_name]}__v_text",
    }[spelling]
    df = pl.DataFrame({"email": ["a@example.invalid"], name: [FAKE_LINK]})
    out, dropped = drop_loops_secret_columns(df)
    assert dropped == [name]
    assert out.columns == ["email"]


def test_drop_keeps_look_alike_columns_that_are_not_inventoried():
    keep = [
        "email",
        "flavortownStartUrl",
        "havenLatestSignupAttendOnboardingLink",
        "fabricateReferralLink",
        "summerCampOrderShippedTrackingUrl",
        "summerCampMagicLinkSentAt",
    ]
    df = pl.DataFrame({c: ["x"] for c in keep + ["summerCampMagicLink"]})
    out, dropped = drop_loops_secret_columns(df)
    assert dropped == ["summerCampMagicLink"]
    assert out.columns == keep


def test_drop_is_a_no_op_without_inventory_columns():
    df = pl.DataFrame({"email": ["a@example.invalid"], "firstName": ["Example"]})
    out, dropped = drop_loops_secret_columns(df)
    assert dropped == []
    assert out is df


# --- The load against a destination the purge job has already cleaned ---


def _pipeline(tmp_path, run, db_path):
    return dlt.pipeline(
        pipeline_name=PIPELINE,
        destination=dlt.destinations.duckdb(str(db_path)),
        dataset_name=DATASET,
        pipelines_dir=str(tmp_path / f"pipelines_{run}"),
    )


def _load(pipeline, df: pl.DataFrame):
    return pipeline.run(
        df.iter_rows(named=True),
        table_name=TABLE,
        write_disposition="replace",
        primary_key="email",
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


def _export_frame() -> pl.DataFrame:
    data = {"email": ["a@example.invalid", "b@example.invalid"], "firstName": ["One", "Two"]}
    for export_name in LOOPS_PROPERTY_NAMES.values():
        data[export_name] = [FAKE_LINK, None]
    return pl.DataFrame(data)


def test_load_after_purge_succeeds_and_never_restores_the_columns(tmp_path):
    import duckdb

    db_path = tmp_path / "warehouse.duckdb"
    # Before the fix: the export loaded every property.
    _load(_pipeline(tmp_path, "before", db_path), _export_frame())
    secret = set(loops_audience_secret_columns())
    assert secret <= _table_columns(db_path)

    # What warehouse_secret_column_purge_job does.
    with duckdb.connect(str(db_path)) as con:
        for column in sorted(secret):
            con.execute(f"ALTER TABLE {DATASET}.{TABLE} DROP COLUMN {column}")

    # After the fix: drop from the frame, prune the stored schema, load.
    for run in ("after", "next_day"):
        pipeline = _pipeline(tmp_path, run, db_path)
        _prune_dropped_columns_from_stored_schema(pipeline, TABLE, loops_audience_secret_columns())
        frame, dropped = drop_loops_secret_columns(_export_frame())
        assert len(dropped) == len(LOOPS_PROPERTY_NAMES)
        _load(pipeline, frame)
        columns = _table_columns(db_path)
        assert not secret & columns, run
        assert {"email", "first_name"} <= columns

    with duckdb.connect(str(db_path)) as con:
        rows = con.execute(f"SELECT email, first_name FROM {DATASET}.{TABLE} ORDER BY email").fetchall()
    assert rows == [("a@example.invalid", "One"), ("b@example.invalid", "Two")]
