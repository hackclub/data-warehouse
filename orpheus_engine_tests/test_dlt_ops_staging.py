"""
dlt staging tables live in the hidden ``ops`` schema, one per (dataset, table).

LockSafePostgres used to stage each dataset in its own ``<dataset>_staging``
schema (20 schemas in production). It now stages into
``ops.dlt_stg__<dataset>__<table>``. These tests cover the naming rules
(<= 63 characters, deterministic, no collisions between Airtable bases that
share table names) and, against a throwaway local Postgres, concurrent loads,
the post-swap TRUNCATE, and that staging never drops the shared ``ops`` schema.
"""

from __future__ import annotations

import itertools
import random
import string
import threading
import time
from contextlib import closing

import dlt
import psycopg2
import pytest

from orpheus_engine.defs.dlt import lock_safe_postgres
from orpheus_engine.defs.dlt.lock_safe_postgres import (
    MAX_IDENTIFIER_LENGTH,
    MAX_LIVE_DATASET_NAME_LENGTH,
    OPS_SCHEMA,
    STAGING_TABLE_PREFIX,
    LockSafePostgres,
    staging_table_identifier,
    staging_table_prefix,
    validate_live_dataset_name,
)
from orpheus_engine_tests.test_dlt_lock_safe_replace import (  # noqa: F401 - pytest fixture
    _connect,
    _rows,
    pg_url,
)

# Dataset names the warehouse syncs into (orpheus_engine/defs/dlt/assets.py; Phase 2 names)
# and the Airtable bases in production on 2026-12-09).
PRODUCTION_DATASETS = [
    "base_airtable_athena_award",
    "base_airtable_campfire",
    "base_airtable_campfire_flagship",
    "base_airtable_daydream",
    "base_airtable_daydream_ops",
    "base_airtable_flavortown",
    "base_airtable_genesis",
    "base_airtable_hack_club_videos_db",
    "base_airtable_highway",
    "base_airtable_milkyway",
    "base_airtable_mipmap",
    "base_airtable_neighborhood",
    "base_airtable_shipwrecked",
    "base_airtable_shredder",
    "base_airtable_slack_nps",
    "base_airtable_sleepover",
    "base_airtable_snowglobe",
    "base_airtable_unified_ysws_projects_db",
    "base_airtable_wrangler",
    "base_loops",
]
SHARED_TABLE_NAMES = ["projects", "users", "rsvps", "_dlt_version", "projects__tags"]


# --- Naming (no database) -------------------------------------------------------


def test_short_names_are_readable():
    assert staging_table_identifier("base_airtable_flavortown", "projects") == (
        "dlt_stg__base_airtable_flavortown__projects"
    )
    assert staging_table_identifier("base_loops", "_dlt_version") == "dlt_stg__base_loops___dlt_version"


def _random_table_name(rng: random.Random) -> str:
    alphabet = string.ascii_lowercase + string.digits + "_"
    return rng.choice(string.ascii_lowercase) + "".join(
        rng.choice(alphabet) for _ in range(rng.randint(0, 120))
    )


def test_every_name_fits_postgres_identifier_limit():
    rng = random.Random(20261209)
    for dataset in PRODUCTION_DATASETS + ["a", "x" * MAX_LIVE_DATASET_NAME_LENGTH]:
        for length in range(1, 200):
            name = staging_table_identifier(dataset, "t" * length)
            assert len(name.encode("utf-8")) <= MAX_IDENTIFIER_LENGTH, (dataset, length, name)
            assert name.startswith(staging_table_prefix(dataset))
        for _ in range(200):
            assert len(staging_table_identifier(dataset, _random_table_name(rng))) <= 63


def test_names_are_deterministic():
    long_table = "approved_projects__" + "very_long_nested_child_table_name_" * 3
    first = staging_table_identifier("base_airtable_unified_ysws_projects_db", long_table)
    for _ in range(5):
        assert staging_table_identifier("base_airtable_unified_ysws_projects_db", long_table) == first
    # Pinned so a code change cannot silently rename every staging table.
    assert first == (
        "dlt_stg__base_airtable_unified_ysws_projects_db__a_"
        + first[-12:]
    )
    assert len(first) == MAX_IDENTIFIER_LENGTH


def test_bases_sharing_table_names_never_share_a_staging_table():
    names = {
        (dataset, table): staging_table_identifier(dataset, table)
        for dataset in PRODUCTION_DATASETS
        for table in SHARED_TABLE_NAMES
    }
    assert len(set(names.values())) == len(names)


def test_long_names_that_share_a_prefix_stay_distinct():
    base = "base_airtable_unified_ysws_projects_db"
    tables = [f"approved_projects__{'x' * 40}_{i}" for i in range(500)]
    physical = [staging_table_identifier(base, t) for t in tables]
    assert all(len(p) == MAX_IDENTIFIER_LENGTH for p in physical)
    # Every one is cut to the same 50-character prefix; the hash keeps them apart.
    assert len({p[:50] for p in physical}) == 1
    assert len(set(physical)) == len(tables)


def test_plain_and_hashed_names_cannot_collide():
    """Plain names are at most 62 characters and hashed names exactly 63."""
    rng = random.Random(42)
    plain, hashed = set(), set()
    for dataset in PRODUCTION_DATASETS:
        for _ in range(300):
            table = _random_table_name(rng)
            name = staging_table_identifier(dataset, table)
            full = f"{STAGING_TABLE_PREFIX}{dataset}__{table}"
            if name == full:
                assert len(name) <= MAX_IDENTIFIER_LENGTH - 1
                plain.add(name)
            else:
                assert len(name) == MAX_IDENTIFIER_LENGTH
                hashed.add(name)
    assert plain and hashed
    assert not plain & hashed


def test_many_random_pairs_have_unique_names():
    rng = random.Random(7)
    pairs = set()
    while len(pairs) < 20_000:
        pairs.add((rng.choice(PRODUCTION_DATASETS), _random_table_name(rng)))
    names = [staging_table_identifier(d, t) for d, t in pairs]
    assert len(set(names)) == len(pairs)


@pytest.mark.parametrize(
    "bad",
    ["", "Airtable", "base_airtable__base", "_airtable", "airtable_", "airtable-base", "a b",
     "x" * (MAX_LIVE_DATASET_NAME_LENGTH + 1)],
)
def test_ambiguous_or_too_long_dataset_names_are_refused(bad):
    with pytest.raises(ValueError):
        validate_live_dataset_name(bad)


def test_refusing_double_underscores_prevents_the_obvious_collision():
    # Without the rule, ("a__b", "c") and ("a", "b__c") would both be "dlt_stg__a__b__c".
    with pytest.raises(ValueError):
        staging_table_identifier("a__b", "c")
    assert staging_table_identifier("a", "b__c") == "dlt_stg__a__b__c"


def test_every_production_dataset_is_valid_and_keeps_its_prefix():
    for dataset in PRODUCTION_DATASETS:
        validate_live_dataset_name(dataset)
        prefix = staging_table_prefix(dataset)
        assert len(prefix) <= 50
        # No dataset's prefix is a prefix of another dataset's staging tables.
        for other in PRODUCTION_DATASETS:
            if other != dataset:
                assert not staging_table_identifier(other, "projects").startswith(prefix)


def test_sql_client_maps_only_staging_names(monkeypatch):
    destination = LockSafePostgres(credentials="postgresql://u:p@127.0.0.1:1/db")
    schema = dlt.Schema("base_airtable_flavortown")
    config = destination.configuration(destination.spec(), accept_partial=True)
    config.dataset_name = "base_airtable_flavortown"
    client = lock_safe_postgres.LockSafePostgresClient(schema, config, destination.capabilities())
    sql = client.sql_client
    assert sql.make_qualified_table_name("projects").endswith('"base_airtable_flavortown"."projects"')
    with sql.with_staging_dataset():
        assert sql.make_qualified_table_name("projects").endswith(
            '"ops"."dlt_stg__base_airtable_flavortown__projects"'
        )
        assert sql.fully_qualified_dataset_name().endswith('"ops"')
    live, staging = sql.get_qualified_table_names("users")
    assert live.endswith('"base_airtable_flavortown"."users"')
    assert staging.endswith('"ops"."dlt_stg__base_airtable_flavortown__users"')


# --- Local Postgres ---------------------------------------------------------------


def _load_into(url, tmp_path, dataset, table, rows):
    pipeline = dlt.pipeline(
        pipeline_name=f"ops_{dataset}_{table}_{time.monotonic_ns()}",
        destination=LockSafePostgres(credentials=url),
        dataset_name=dataset,
        pipelines_dir=str(tmp_path / f"pipelines_{dataset}_{time.monotonic_ns()}"),
    )
    pipeline.run(
        rows,
        table_name=table,
        write_disposition="replace",
        primary_key="id",
        loader_file_format="insert_values",
    )
    return pipeline


def _ops_tables(cur):
    return {
        r[0]
        for r in _rows(
            cur,
            "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"WHERE n.nspname = '{OPS_SCHEMA}' AND c.relkind = 'r'",
        )
    }


def test_concurrent_bases_with_the_same_table_names(pg_url, tmp_path):
    """Two Airtable bases with "projects" and "users" tables load at the same time."""
    bases = {
        "base_airtable_base_one": [{"id": f"one{i}", "name": f"one {i}", "tags": ["a"]} for i in range(50)],
        "base_airtable_base_two": [{"id": f"two{i}", "name": f"two {i}", "tags": ["b", "c"]} for i in range(70)],
    }
    errors: list[BaseException] = []

    def run(dataset, rows):
        try:
            for table in ("projects", "users"):
                _load_into(pg_url, tmp_path, dataset, table, rows)
        except BaseException as error:  # noqa: BLE001
            errors.append(error)

    for _round in range(2):
        threads = [threading.Thread(target=run, args=item) for item in bases.items()]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=300)
        assert not errors, errors

    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        for dataset, rows in bases.items():
            prefix = dataset.split("_")[-1]
            for table in ("projects", "users"):
                ids = [r[0] for r in _rows(cur, f"SELECT id FROM {dataset}.{table} ORDER BY id")]
                assert len(ids) == len(rows)
                assert all(i.startswith(prefix) for i in ids), (dataset, table, ids[:3])
            tags = _rows(cur, f"SELECT count(*) FROM {dataset}.projects__tags")[0][0]
            assert tags == sum(len(r["tags"]) for r in rows)
            # No staging schema per dataset any more.
            assert _rows(
                cur, f"SELECT count(*) FROM pg_namespace WHERE nspname = '{dataset}_staging'"
            ) == [(0,)]
        ops = _ops_tables(cur)
        for dataset in bases:
            for table in ("projects", "projects__tags", "users", "users__tags", "_dlt_version"):
                assert staging_table_identifier(dataset, table) in ops
        # Every data staging table was emptied after its swap.
        for name in ops:
            if not name.endswith("___dlt_version"):
                assert _rows(cur, f'SELECT count(*) FROM {OPS_SCHEMA}."{name}"') == [(0,)], name


def test_long_table_name_loads_through_a_hashed_staging_table(pg_url, tmp_path):
    dataset = "base_airtable_unified_ysws_projects_db"
    table = "approved_projects_with_an_extremely_long_descriptive_table_name"
    assert len(f"dlt_stg__{dataset}__{table}") > 63
    rows = [{"id": "rec1", "name": "one"}, {"id": "rec2", "name": "two"}]
    _load_into(pg_url, tmp_path, dataset, table, rows)
    _load_into(pg_url, tmp_path, dataset, table, rows[:1])
    physical = staging_table_identifier(dataset, table)
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        assert _rows(cur, f'SELECT id FROM {dataset}."{table}"') == [("rec1",)]
        assert physical in _ops_tables(cur)
        assert _rows(cur, f'SELECT count(*) FROM {OPS_SCHEMA}."{physical}"') == [(0,)]


def test_failed_post_swap_truncate_does_not_fail_the_load(pg_url, tmp_path, monkeypatch):
    """A reader holding the staging table makes the TRUNCATE time out; the load still succeeds."""
    dataset, table = "base_airtable_truncate_blocked", "projects"
    _load_into(pg_url, tmp_path, dataset, table, [{"id": "rec1"}])
    monkeypatch.setattr(lock_safe_postgres, "SYNC_LOCK_TIMEOUT_MS", 500)
    physical = staging_table_identifier(dataset, table)
    reader = psycopg2.connect(pg_url)
    try:
        with reader.cursor() as cur:
            # ACCESS SHARE on the staging table until rollback.
            cur.execute(f'SELECT count(*) FROM {OPS_SCHEMA}."{physical}"')
            with pytest.raises(Exception):
                # The pre-load TRUNCATE of staging cannot get its lock either,
                # so this load fails before touching the live table...
                _load_into(pg_url, tmp_path, dataset, table, [{"id": "rec2"}])
        reader.rollback()
        with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
            assert _rows(cur, f"SELECT id FROM {dataset}.{table}") == [("rec1",)]

        # ...but when only the post-swap TRUNCATE is blocked, the load succeeds.
        original = lock_safe_postgres.LockSafePostgresClient.truncate_staging_tables

        def blocked_truncate(self):
            with reader.cursor() as cur:
                cur.execute(f'SELECT count(*) FROM {OPS_SCHEMA}."{physical}"')
            try:
                return original(self)
            finally:
                reader.rollback()

        monkeypatch.setattr(
            lock_safe_postgres.LockSafePostgresClient, "truncate_staging_tables", blocked_truncate
        )
        _load_into(pg_url, tmp_path, dataset, table, [{"id": "rec3"}])
        with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
            assert _rows(cur, f"SELECT id FROM {dataset}.{table}") == [("rec3",)]
            # Not emptied this time; the next load's pre-load TRUNCATE clears it.
            assert _rows(cur, f'SELECT count(*) FROM {OPS_SCHEMA}."{physical}"') == [(1,)]
    finally:
        reader.close()


def test_staging_drop_dataset_drops_only_that_datasets_tables(pg_url, tmp_path):
    keep, drop = "base_airtable_keep_me", "base_airtable_drop_me"
    _load_into(pg_url, tmp_path, keep, "projects", [{"id": "k"}])
    pipeline = _load_into(pg_url, tmp_path, drop, "projects", [{"id": "d"}])
    with pipeline.destination_client() as client:
        with client.sql_client.with_staging_dataset():
            client.sql_client.drop_dataset()
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        ops = _ops_tables(cur)
        assert _rows(cur, f"SELECT count(*) FROM pg_namespace WHERE nspname = '{OPS_SCHEMA}'") == [(1,)]
        assert staging_table_identifier(keep, "projects") in ops
        assert not any(name.startswith(staging_table_prefix(drop)) for name in ops)
        # The live dataset is untouched.
        assert _rows(cur, f"SELECT id FROM {drop}.projects") == [("d",)]


def test_create_dataset_tolerates_existing_ops(pg_url, tmp_path):
    pipeline = _load_into(pg_url, tmp_path, "base_airtable_create_twice", "projects", [{"id": "a"}])
    with pipeline.destination_client() as client:
        with client.sql_client.with_staging_dataset():
            assert client.sql_client.has_dataset()
            client.sql_client.create_dataset()  # IF NOT EXISTS: no error
            client.sql_client.create_dataset()


def test_every_staging_table_name_in_ops_is_decodable(pg_url, tmp_path):
    """Plain ops names split back into (dataset, table) at the first '__' after the prefix."""
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        names = _ops_tables(cur)
    assert names
    for name in names:
        assert name.startswith(STAGING_TABLE_PREFIX)
        assert len(name) <= MAX_IDENTIFIER_LENGTH
        if len(name) < MAX_IDENTIFIER_LENGTH:
            dataset, table = name[len(STAGING_TABLE_PREFIX):].split("__", 1)
            assert staging_table_identifier(dataset, table) == name


def test_combinations_of_production_datasets_and_tables_fit():
    for dataset, table in itertools.product(PRODUCTION_DATASETS, SHARED_TABLE_NAMES):
        assert len(staging_table_identifier(dataset, table)) <= MAX_IDENTIFIER_LENGTH
