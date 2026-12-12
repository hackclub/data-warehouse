"""Compile and execute the YSWS true-spend program-id SQL on synthetic PostgreSQL data.

The native Airtable sync keys ysws_programs by record_id; the old loaders'
id column is gone. On 2026-12-12 the singular test
ysws_spend_program_ids_attributed_once still read p.id, so it errored, and dbt
skipped 11 of the 14 hcb_ysws_true_spend_analytics models behind it. This
runs ysws_spend_programs, ysws_unlinked_programs and that test against the
native shape, and checks the test still catches a program attributed to no
root or to two.

Run with uv run --extra dev pytest orpheus_engine_tests/test_ysws_spend_program_ids_sql.py.
No warehouse credentials or production connections are used.
"""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess

import pytest

from orpheus_engine_tests.test_summer_2026_singular_sql import _docker_server, _local_server

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "orpheus_engine_dbt"
MODELS = ("ysws_spend_programs", "ysws_unlinked_programs")
TEST = "ysws_spend_program_ids_attributed_once"

# The relations the SQL reads, in the shapes the warehouse has them. The source
# is the native Airtable sync's table (record_id, not id); dbt refs read the
# derived_* tables (macros/generate_schema_name.sql).
FIXTURE = """
CREATE SCHEMA base_airtable_unified_ysws_projects_db;
CREATE TABLE base_airtable_unified_ysws_projects_db.ysws_programs (
    record_id text PRIMARY KEY, name text, hcb text
);
INSERT INTO base_airtable_unified_ysws_projects_db.ysws_programs VALUES
    ('recAlpha', 'Alpha', 'https://hcb.hackclub.com/alpha'),
    ('recJumpV1', 'Jump V1', 'https://hcb.hackclub.com/jump/transactions'),
    ('recJumpV2', 'Jump V2', 'https://hcb.hackclub.com/jump'),
    ('recGone', 'Gone', 'https://hcb.hackclub.com/gone'),
    ('recMissing', 'Missing', 'https://hcb.hackclub.com/nowhere'),
    ('recNoLink', 'No link', NULL),
    ('recOdd', 'Odd link', 'https://example.invalid/alpha');

CREATE SCHEMA derived_hcb;
CREATE TABLE derived_hcb.orgs (event_id bigint, slug text, is_deleted boolean);
INSERT INTO derived_hcb.orgs VALUES
    (1, 'alpha', false), (2, 'jump', false), (3, 'gone', true), (4, 'ysws-marketing', false);

CREATE SCHEMA derived_hcb_ysws_true_spend;
"""


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    directory = tmp_path_factory.mktemp("dbt")
    with ExitStack() as stack:
        server = stack.enter_context(_local_server(tmp_path_factory))
        if server is None:
            server = stack.enter_context(_docker_server())
        port, sql = server

        sql(FIXTURE)
        (directory / "profiles.yml").write_text(f"""orpheus_engine_dbt:
  target: fixture
  outputs:
    fixture:
      type: postgres
      host: 127.0.0.1
      port: {port}
      user: postgres
      password: fixture
      dbname: postgres
      schema: public
      threads: 1
""")
        result = subprocess.run([
            "dbt", "compile", "--project-dir", str(PROJECT),
            "--profiles-dir", str(directory), "--target-path", str(directory / "target"),
            "--log-path", str(directory / "logs"), "--no-partial-parse",
            "--select", *MODELS, TEST,
        ], env={**os.environ, "HACK_CLUBBERS_LOCATION_SALT": "synthetic-fixture",
                "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}, text=True, capture_output=True)
        assert result.returncode == 0, result.stdout + result.stderr
        manifest = json.loads((directory / "target/manifest.json").read_text())
        compiled = {node["name"]: node["compiled_code"]
                    for node in manifest["nodes"].values()
                    if node["name"] in (*MODELS, TEST) and node.get("compiled_code")}
        assert set(compiled) == {*MODELS, TEST}

        for model in MODELS:
            sql(f"CREATE TABLE derived_hcb_ysws_true_spend.{model} AS {compiled[model]}")
        yield compiled, sql


def _findings(warehouse):
    compiled, sql = warehouse
    rows = sql(f"SELECT program_id || ':' || root_count FROM ({compiled[TEST]}) findings ORDER BY 1")
    return rows.splitlines() if rows else []


def test_spend_programs_key_members_by_airtable_record_id(warehouse):
    _, sql = warehouse
    rows = sql("""
        SELECT root_slug || '=' || array_to_string(member_ids, ',')
        FROM derived_hcb_ysws_true_spend.ysws_spend_programs ORDER BY root_slug
    """).splitlines()
    assert rows == ["alpha=recAlpha", "jump=recJumpV1,recJumpV2", "ysws-marketing="]


def test_unlinked_programs_report_each_gap_by_record_id(warehouse):
    _, sql = warehouse
    rows = sql("""
        SELECT program_id || ':' || gap_type
        FROM derived_hcb_ysws_true_spend.ysws_unlinked_programs ORDER BY program_id
    """).splitlines()
    assert rows == [
        "recGone:org_deleted", "recMissing:org_not_found",
        "recNoLink:no_hcb_link", "recOdd:unparseable_hcb",
    ]


def test_attribution_check_passes_on_the_model_and_catches_drift(warehouse):
    _, sql = warehouse
    # The model's own output attributes every resolvable program exactly once.
    # recGone (deleted org) and recMissing (unknown slug) are not resolvable.
    assert _findings(warehouse) == []

    # A program under two roots double counts hours; one under none vanishes.
    sql("""
        UPDATE derived_hcb_ysws_true_spend.ysws_spend_programs
        SET member_ids = ARRAY['recAlpha'] WHERE root_slug = 'ysws-marketing';
        UPDATE derived_hcb_ysws_true_spend.ysws_spend_programs
        SET member_ids = ARRAY['recJumpV1'] WHERE root_slug = 'jump';
    """)
    assert _findings(warehouse) == ["recAlpha:2", "recJumpV2:0"]
