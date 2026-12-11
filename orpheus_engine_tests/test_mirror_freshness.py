"""Tests for per-asset and per-schema warehouse freshness views and cadence derivation."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import dagster as dg
import psycopg2

from orpheus_engine.defs.freshness.definitions import (
    ASSET_FRESHNESS_VIEW,
    FRESHNESS_VIEW,
    AssetFreshnessSpec,
    build_asset_specs,
    discover_warehouse_extra_specs,
    fetch_latest_materializations,
    resolve_asset_schedule_map,
    write_mirror_freshness,
)
from orpheus_engine_tests.test_warehouse_agent_login import server  # noqa: F401


def test_all_non_dbt_asset_specs_exist_in_dagster_definitions():
    import orpheus_engine.definitions as defs_mod

    all_keys = {
        "/".join(key.path)
        for asset in defs_mod.defs.assets
        for key in (asset.keys if hasattr(asset, "keys") else [asset.key])
    }
    specs = build_asset_specs(defs_mod.defs)
    non_dbt = [s for s in specs if s.sync_type != "dbt"]
    assert len(non_dbt) >= 150

    missing = [spec for spec in non_dbt if spec.asset_key not in all_keys]
    assert not missing, f"Freshness specs reference unknown Dagster assets: {missing}"


def test_every_active_sling_mirror_and_multi_asset_schemas_are_tracked():
    import orpheus_engine.definitions as defs_mod
    import orpheus_engine.defs.sling.definitions as sling_defs_mod

    specs = build_asset_specs(defs_mod.defs)
    tracked_keys = {spec.asset_key for spec in specs}
    by_schema: dict[str, set[str]] = {}
    for spec in specs:
        by_schema.setdefault(spec.schema_name, set()).add(spec.asset_key)

    sling_mirror_keys = {
        asset.key.path[0]
        for asset in sling_defs_mod.defs.assets
        if asset.key.path[0].endswith("_warehouse_mirror")
    }
    assert not (sling_mirror_keys - tracked_keys)

    # Multi-asset schemas must include both fast and slow assets.
    assert "campfire_event_warehouse" in by_schema["base_airtable_campfire"]
    assert "campfire_participants_warehouse" in by_schema["base_airtable_campfire"]
    assert "loops_audience" in by_schema["base_loops"]
    assert "loops_campaign_email_contents" in by_schema["base_loops"]
    assert "loops_campaign_contents_to_warehouse" in by_schema["base_loops"]

    # dbt schemas are covered too: the derived tables and the marts views over them.
    assert "marts_unified" in by_schema
    assert "unified_analytics/events" in by_schema["marts_unified"]
    assert by_schema["derived_unified"] == by_schema["marts_unified"]
    # joe_warehouse_mirror writes to schema base_fraud_joe
    assert "joe_warehouse_mirror" in by_schema["base_fraud_joe"]


def test_derived_cadence_matches_actual_dagster_job_selection():
    """Every tracked Dagster asset's derived schedule must match the job that actually
    materializes it (would have caught hackatime_warehouse_mirror 2h vs 6h)."""
    import orpheus_engine.definitions as defs_mod
    from orpheus_engine import schedules

    asset_graph = defs_mod.defs.resolve_asset_graph()
    selection_by_schedule = {
        "frequent_15min_schedule": schedules.FREQUENT_SELECTION.resolve(
            asset_graph, allow_missing=True
        ),
        "unified_ysws_15min_schedule": schedules.UNIFIED_YSWS_SELECTION.resolve(
            asset_graph, allow_missing=True
        ),
        "hackatime_dau_hourly_schedule": schedules.HACKATIME_DAU_SELECTION.resolve(
            asset_graph, allow_missing=True
        ),
        "project_search_2h_schedule": schedules.PROJECT_SEARCH_SELECTION.resolve(
            asset_graph, allow_missing=True
        ),
        "materialize_all_assets": schedules.materialize_all_assets_job.selection.resolve(
            asset_graph, allow_missing=True
        ),
        "zoom_daily_schedule": schedules.ZOOM_SELECTION.resolve(
            asset_graph, allow_missing=True
        ),
        "airtable_raw_all_bases_6h_schedule": schedules.AIRTABLE_RAW_ALL_BASES_SELECTION.resolve(
            asset_graph, allow_missing=True
        ),
        "dbt_6h_schedule": schedules.DBT_SELECTION.resolve(asset_graph, allow_missing=True),
        "hcb_mirror_15min_schedule": schedules.HCB_MIRROR_SELECTION.resolve(
            asset_graph, allow_missing=True
        ),
    }

    specs = build_asset_specs(defs_mod.defs)
    for spec in specs:
        if spec.sync_type == "dbt":
            continue
        assert spec.schedule_name in selection_by_schedule
        assert spec.dagster_asset_key() in selection_by_schedule[spec.schedule_name], (
            f"{spec.asset_key} claims schedule {spec.schedule_name} but is not in that job's selection"
        )

    schedule_map = resolve_asset_schedule_map(defs_mod.defs)
    # Hackatime mirror resolves into materialize_all_assets (6h/12h), NOT 2h DAU job.
    assert schedule_map["hackatime_warehouse_mirror"] == ("materialize_all_assets", 360, 720)
    # Stardance mirror resolves into frequent 15m job.
    assert schedule_map["stardance_warehouse_mirror"] == ("frequent_15min_schedule", 15, 60)
    # Campfire has mixed-cadence assets: event is 15m, participants is 6h.
    assert schedule_map["campfire_event_warehouse"] == ("frequent_15min_schedule", 15, 60)
    assert schedule_map["campfire_participants_warehouse"] == ("materialize_all_assets", 360, 720)
    # Zoom assets run on the dedicated daily 00:10 UTC schedule (24h cadence, 36h stale window).
    assert schedule_map["zoom_meetings"] == ("zoom_daily_schedule", 1440, 2160)
    assert schedule_map["zoom_daily_usage"] == ("zoom_daily_schedule", 1440, 2160)
    # The raw all-bases Airtable sync has its own 6-hourly job.
    assert schedule_map["airtable_raw_all_bases_sync"] == (
        "airtable_raw_all_bases_6h_schedule", 360, 720
    )
    # dbt models outside the frequent and DAU jobs follow the dbt job.
    assert schedule_map["hcb_ysws_true_spend_analytics/ysws_spend_ledger"] == (
        "dbt_6h_schedule", 360, 720
    )
    # QuickBooks keeps its daily stale window inside the 6-hourly job.
    assert schedule_map["quickbooks_online_sync"] == ("materialize_all_assets", 360, 1440)


def test_raw_hcb_mirror_is_15_minutes_and_stale_after_30_apart_from_its_dbt_models():
    import orpheus_engine.definitions as defs_mod

    schedule_map = resolve_asset_schedule_map(defs_mod.defs)
    assert schedule_map["hcb_warehouse_mirror"] == ("hcb_mirror_15min_schedule", 15, 30)
    # dbt models built on the mirror keep their own cadence and freshness rows.
    for model in (
        "hcb_analytics/ledger",
        "hcb_analytics/hcb_code_enrichment",
        "hcb_ysws_true_spend_analytics/ysws_spend_ledger",
    ):
        assert schedule_map[model] == ("dbt_6h_schedule", 360, 720), model
    assert schedule_map["finance_2026_analytics/monthly_summary"] == (
        "frequent_15min_schedule", 15, 60
    )

    specs = build_asset_specs(defs_mod.defs)
    raw = [s for s in specs if s.schema_name == "base_hcb"]
    assert [(s.asset_key, s.sync_type, s.expected_cadence_minutes, s.stale_after_minutes) for s in raw] == [
        ("hcb_warehouse_mirror", "sling", 15, 30)
    ]
    hcb_dbt = {s.schema_name for s in specs if s.asset_key.startswith("hcb_") and s.sync_type == "dbt"}
    assert hcb_dbt == {"derived_hcb", "derived_hcb_ysws_true_spend", "marts_hcb", "marts_hcb_ysws_true_spend"}


def test_hcb_freshness_counts_successful_materializations_only():
    """Age comes from the last successful materialization: a failed run, or a
    tick that starts no run, leaves last_synced_at where it was."""
    spec = next(
        s for s in build_asset_specs() if s.asset_key == "hcb_warehouse_mirror"
    )
    fail = {"on": False}

    @dg.asset(name="hcb_warehouse_mirror")
    def mirror():
        if fail["on"]:
            raise RuntimeError("source unreachable")
        return None

    with dg.instance_for_test() as instance:
        assert fetch_latest_materializations(instance, [spec]) == {"hcb_warehouse_mirror": None}

        fail["on"] = True
        assert not dg.materialize([mirror], instance=instance, raise_on_error=False).success
        assert fetch_latest_materializations(instance, [spec]) == {"hcb_warehouse_mirror": None}

        fail["on"] = False
        assert dg.materialize([mirror], instance=instance).success
        synced = fetch_latest_materializations(instance, [spec])["hcb_warehouse_mirror"]
        assert synced is not None
        assert datetime.now(timezone.utc) - synced < timedelta(minutes=1)

        fail["on"] = True
        assert not dg.materialize([mirror], instance=instance, raise_on_error=False).success
        assert fetch_latest_materializations(instance, [spec])["hcb_warehouse_mirror"] == synced


def test_freshness_asset_is_in_frequent_schedule_and_not_all_assets():
    import orpheus_engine.definitions as defs_mod
    from orpheus_engine.schedules import FREQUENT_SELECTION, materialize_all_assets_job

    asset_graph = defs_mod.defs.resolve_asset_graph()
    frequent_keys = FREQUENT_SELECTION.resolve(asset_graph, allow_missing=True)
    all_assets_keys = materialize_all_assets_job.selection.resolve(
        asset_graph, allow_missing=True
    )

    key = dg.AssetKey("warehouse_mirror_freshness")
    assert key in frequent_keys
    assert key not in all_assets_keys


def test_fetch_latest_materializations_returns_none_for_unsynced_assets():
    spec = AssetFreshnessSpec(
        schema_name="example",
        asset_key="example_warehouse_mirror",
        sync_type="sling",
        schedule_name="materialize_all_assets",
        expected_cadence_minutes=360,
        stale_after_minutes=720,
    )
    with dg.instance_for_test() as instance:
        result = fetch_latest_materializations(instance, [spec])
    assert result == {"example_warehouse_mirror": None}


def test_hcb_schema_is_stale_after_30_minutes_while_its_dbt_schema_is_judged_alone(server):
    now = datetime.now(timezone.utc)
    hcb = AssetFreshnessSpec("base_hcb", "hcb_warehouse_mirror", "sling", "hcb_mirror_15min_schedule", 15, 30)
    ledger = AssetFreshnessSpec(
        "marts_hcb", "hcb_analytics/ledger", "dbt", "dbt_6h_schedule", 360, 720
    )

    def statuses(mirror_age: timedelta) -> dict[str, str]:
        with server.admin() as conn:
            write_mirror_freshness(
                conn,
                [hcb, ledger],
                {"hcb_warehouse_mirror": now - mirror_age, "hcb_analytics/ledger": now - timedelta(hours=2)},
                recorded_at=now,
            )
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT schema_name, status FROM {FRESHNESS_VIEW} "
                    "WHERE schema_name IN ('base_hcb', 'marts_hcb')"
                )
                return dict(cur.fetchall())

    assert statuses(timedelta(minutes=25)) == {"base_hcb": "fresh", "marts_hcb": "fresh"}
    assert statuses(timedelta(minutes=31)) == {"base_hcb": "stale", "marts_hcb": "fresh"}


def test_worst_of_rollup_untracked_discovery_and_reader_access(server):
    now = datetime.now(timezone.utc)
    specs = [
        # Mixed-cadence schema: fast asset fresh, slow asset stale -> schema MUST be stale
        AssetFreshnessSpec("base_airtable_campfire", "campfire_event_warehouse", "dlt", "frequent_15min_schedule", 15, 60),
        AssetFreshnessSpec("base_airtable_campfire", "campfire_participants_warehouse", "dlt", "materialize_all_assets", 360, 720),
        # Loops: audience fresh, campaign_email_contents stale -> schema MUST be stale
        AssetFreshnessSpec("base_loops", "loops_audience", "dlt", "materialize_all_assets", 360, 720),
        AssetFreshnessSpec("base_loops", "loops_campaign_email_contents", "api", "materialize_all_assets", 360, 720),
        # Healthy schema
        AssetFreshnessSpec("base_stardance", "stardance_warehouse_mirror", "sling", "frequent_15min_schedule", 15, 60),
        # Never synced schema
        AssetFreshnessSpec("canvas", "canvas_warehouse_mirror", "sling", "materialize_all_assets", 360, 720),
    ]
    materializations = {
        "campfire_event_warehouse": now - timedelta(minutes=5),
        "campfire_participants_warehouse": now - timedelta(hours=15),
        "loops_audience": now - timedelta(hours=2),
        "loops_campaign_email_contents": now - timedelta(days=3),
        "stardance_warehouse_mirror": now - timedelta(minutes=10),
        "canvas_warehouse_mirror": None,
    }

    with server.admin() as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS legacy_unmanaged")
            cur.execute("CREATE TABLE IF NOT EXISTS legacy_unmanaged.items (id int)")
        extra_specs, extra_times = discover_warehouse_extra_specs(
            conn, {s.schema_name for s in specs}
        )
        all_specs = specs + extra_specs
        all_times = {**materializations, **extra_times}
        count = write_mirror_freshness(conn, all_specs, all_times, recorded_at=now)
    assert count >= 7

    for role_url in (server.agent_url(), server.mcp_url()):
        conn = psycopg2.connect(role_url)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT schema_name, status, is_stale, asset_count, stale_asset_count, worst_asset_key, untracked_reason "
                    f"FROM {FRESHNESS_VIEW}"
                )
                rollup = {row[0]: row[1:] for row in cur.fetchall()}

                cur.execute(f"SELECT count(*) FROM {ASSET_FRESHNESS_VIEW} WHERE schema_name = 'base_airtable_campfire'")
                campfire_asset_rows = cur.fetchone()[0]
        finally:
            conn.close()

        assert campfire_asset_rows == 2
        assert rollup["base_airtable_campfire"][:5] == ("stale", True, 2, 1, "campfire_participants_warehouse")
        assert rollup["base_loops"][:5] == ("stale", True, 2, 1, "loops_campaign_email_contents")
        assert rollup["base_stardance"][:4] == ("fresh", False, 1, 0)
        assert rollup["canvas"][:4] == ("never_synced", True, 1, 1)
        assert rollup["legacy_unmanaged"][0] == "untracked"
        assert rollup["legacy_unmanaged"][1] is None
        assert rollup["legacy_unmanaged"][5] is not None


def test_flavortown_post_ship_events_uses_full_refresh():
    """Keep the small post_ship_events table on full-refresh so hard deletes propagate."""
    from orpheus_engine.defs.sling.programs.flavortown import flavortown_replication_config

    assert flavortown_replication_config["defaults"]["mode"] == "full-refresh"
    stream_cfg = flavortown_replication_config["streams"].get("public.post_ship_events")
    assert stream_cfg is None or stream_cfg.get("mode") == "full-refresh"


def test_scheduled_cadences_match_cron():
    """The hand-written cadence for each schedule must equal its cron interval."""
    from dagster._utils.schedules import get_smallest_cron_interval

    from orpheus_engine import schedules
    from orpheus_engine.defs.freshness.definitions import _SCHEDULED_JOB_CADENCES

    for sched_attr, cadence_minutes, stale_after_minutes in _SCHEDULED_JOB_CADENCES:
        schedule_def = getattr(schedules, sched_attr)
        interval = get_smallest_cron_interval(
            schedule_def.cron_schedule, schedule_def.execution_timezone
        )
        assert interval == timedelta(minutes=cadence_minutes), sched_attr
        assert stale_after_minutes > cadence_minutes, sched_attr


def test_views_are_rebuilt_only_when_their_ddl_changes(server):
    """A routine run must not take an ACCESS EXCLUSIVE lock on the views."""
    from orpheus_engine.defs.freshness.definitions import _ensure_freshness_views

    spec = AssetFreshnessSpec("base_stardance", "stardance_warehouse_mirror", "sling", "frequent_15min_schedule", 15, 60)
    now = datetime.now(timezone.utc)
    with server.admin() as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS marts_ops CASCADE")
        write_mirror_freshness(conn, [spec], {spec.asset_key: now}, recorded_at=now)
        with conn.cursor() as cur:
            assert _ensure_freshness_views(cur) is False
            # An older definition (different comment) is replaced.
            cur.execute(f"COMMENT ON VIEW {FRESHNESS_VIEW} IS 'old'")
            assert _ensure_freshness_views(cur) is True
            assert _ensure_freshness_views(cur) is False
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'marts_ops' AND table_name = 'mirror_freshness'"
            )
            columns = {row[0] for row in cur.fetchall()}
            cur.execute(f"SELECT status FROM {FRESHNESS_VIEW} WHERE schema_name = 'base_stardance'")
            assert cur.fetchone()[0] == "fresh"
    assert "worst_asset_key" in columns
    assert "asset_key" not in columns


def test_views_explain_themselves_to_sql_readers(server):
    """Agents read freshness through SQL only, so the views carry their own docs."""
    from orpheus_engine.defs.freshness import definitions as fresh

    spec = AssetFreshnessSpec("base_stardance", "stardance_warehouse_mirror", "sling", "frequent_15min_schedule", 15, 60)
    now = datetime.now(timezone.utc)
    with server.admin() as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS marts_ops CASCADE")
        write_mirror_freshness(conn, [spec], {spec.asset_key: now}, recorded_at=now)

    for role_url in (server.agent_url(), server.mcp_url()):
        conn = psycopg2.connect(role_url)
        try:
            with conn.cursor() as cur:
                for view in (ASSET_FRESHNESS_VIEW, FRESHNESS_VIEW):
                    cur.execute("SELECT obj_description(to_regclass(%s), 'pg_class')", (view,))
                    view_comment = cur.fetchone()[0]
                    assert "before trusting recent data" in view_comment
                    assert "deleted at the source" in view_comment
                    assert "(ddl " in view_comment

                    schema, name = view.split(".")
                    cur.execute(
                        "SELECT c.column_name, col_description(to_regclass(%s), c.ordinal_position) "
                        "FROM information_schema.columns c "
                        "WHERE c.table_schema = %s AND c.table_name = %s",
                        (view, schema, name),
                    )
                    column_comments = dict(cur.fetchall())
                    assert column_comments, view
                    missing = [col for col, text in column_comments.items() if not text]
                    assert missing == [], (view, missing)
                    for value in ("fresh", "stale", "never_synced", "paused", "partially_paused", "untracked"):
                        assert value in column_comments["status"]
                    assert "cron" in column_comments["expected_cadence_minutes"]
        finally:
            conn.close()

    # Every documented column exists, so a renamed column cannot leave a stale doc.
    with server.admin() as conn, conn.cursor() as cur:
        for view, docs in fresh.FRESHNESS_COLUMN_DESCRIPTIONS.items():
            schema, name = view.split(".")
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s",
                (schema, name),
            )
            assert set(docs) == {row[0] for row in cur.fetchall()}, view


def test_changing_a_description_changes_the_ddl_hash(monkeypatch):
    from orpheus_engine.defs.freshness import definitions as fresh

    before = fresh._view_ddl_comment(FRESHNESS_VIEW)
    changed = {view: dict(cols) for view, cols in fresh.FRESHNESS_COLUMN_DESCRIPTIONS.items()}
    changed[FRESHNESS_VIEW]["status"] = "reworded"
    monkeypatch.setattr(fresh, "FRESHNESS_COLUMN_DESCRIPTIONS", changed)
    assert fresh._view_ddl_comment(FRESHNESS_VIEW) != before


def test_live_fivetran_freshness_reads_fivetran_synced_not_the_dead_log(server):
    """finance_2026 freshness is MAX(_fivetran_synced); _fivetran_log is never read."""
    from orpheus_engine.defs.freshness.definitions import LIVE_FIVETRAN_SCHEMAS

    assert LIVE_FIVETRAN_SCHEMAS == ("finance_2026",)
    newest = datetime(2026, 12, 9, 5, 1, 15, tzinfo=timezone.utc)
    with server.admin() as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS finance_2026")
            for table, synced in (
                ("hcb_expense_reporting", newest),
                ("major_gifts", newest - timedelta(hours=8)),
                ("monthly_finances", newest - timedelta(days=9)),
            ):
                cur.execute(f"CREATE TABLE IF NOT EXISTS finance_2026.{table} (_row bigint, _fivetran_synced timestamptz)")
                cur.execute(f"INSERT INTO finance_2026.{table} VALUES (1, %s)", (synced,))
            # A paused snapshot with the same column, and a stale log that must be ignored.
            cur.execute("CREATE SCHEMA IF NOT EXISTS base_facebook_pages")
            cur.execute("CREATE TABLE IF NOT EXISTS base_facebook_pages.page (id int, _fivetran_synced timestamptz)")
            cur.execute("CREATE SCHEMA IF NOT EXISTS _fivetran_log")
            cur.execute("CREATE TABLE IF NOT EXISTS _fivetran_log.connection (connection_id text, connection_name text, paused bool)")
            cur.execute("CREATE TABLE IF NOT EXISTS _fivetran_log.log (connection_id text, time_stamp timestamptz, message_event text)")
            cur.execute("INSERT INTO _fivetran_log.connection VALUES ('c1', 'finance_2026.major_gifts', false)")
            cur.execute("INSERT INTO _fivetran_log.log VALUES ('c1', '2026-07-19 22:16:44+00', 'sync_end')")
        specs, times = discover_warehouse_extra_specs(conn, set())
    by_schema = {s.schema_name: s for s in specs}
    finance = by_schema["finance_2026"]
    assert (finance.sync_type, finance.tracking_status, finance.asset_key) == ("fivetran", "tracked", "fivetran/finance_2026")
    assert times["fivetran/finance_2026"] == newest
    assert by_schema["base_facebook_pages"].tracking_status == "untracked"
    assert "Legacy Fivetran snapshot" in by_schema["base_facebook_pages"].untracked_reason
    # The dead log schema is just another untracked schema, not a Fivetran source.
    assert by_schema["_fivetran_log"].sync_type == "untracked"
    assert "fivetran/_fivetran_log" not in times


def test_no_code_reads_the_dead_fivetran_log():
    from pathlib import Path

    root = Path(__file__).resolve().parents[1]
    offenders = []
    for folder in ("orpheus_engine", "orpheus_engine_dbt/models", "warehouse-mcp", "scripts"):
        for path in (root / folder).rglob("*"):
            if path.suffix not in {".py", ".sql", ".yml", ".yaml"} or not path.is_file():
                continue
            for lineno, line in enumerate(path.read_text().splitlines(), 1):
                code = line.split("#", 1)[0] if path.suffix == ".py" else line
                if "_fivetran_log." in code or "source('fivetran_log'" in code:
                    offenders.append(f"{path.relative_to(root)}:{lineno}")
    assert not offenders, offenders


def _native_asset(name, outcome):
    """A stand-in for a native Airtable sync asset; outcome["meta"] is its next metadata."""

    @dg.asset(name=name)
    def native():
        return dg.MaterializeResult(metadata=outcome["meta"])

    return native


def _cycle(bases_scanned, bases_synced):
    return {"status": "ok", "bases_scanned": bases_scanned, "bases_synced": bases_synced}


def test_raw_all_bases_freshness_follows_the_native_airtable_sync_when_it_owns_the_schema(
    monkeypatch,
):
    """Once the Dagster-native Airtable sync owns base_airtable_raw_all_bases, the
    legacy schedule skips every tick, so the legacy asset's own materializations
    stop. Its row then takes the native writer's last full coverage."""
    from orpheus_engine.defs.freshness.definitions import (
        LEGACY_RAW_ALL_BASES_ASSET,
        apply_raw_all_bases_owner,
    )
    from orpheus_engine.schedules import AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR

    spec = next(s for s in build_asset_specs() if s.asset_key == LEGACY_RAW_ALL_BASES_ASSET)
    assert spec.schema_name == "base_airtable_raw_all_bases"
    warm = {"meta": _cycle(40, 40)}
    warm_cold = _native_asset("airtable_warm_cold_sync", warm)

    legacy_time = datetime.now(timezone.utc) - timedelta(hours=13)
    with dg.instance_for_test() as instance:
        # The legacy sync still owns the schema: nothing changes.
        monkeypatch.delenv(AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR, raising=False)
        times = {LEGACY_RAW_ALL_BASES_ASSET: legacy_time}
        assert dg.materialize([warm_cold], instance=instance).success
        assert apply_raw_all_bases_owner(instance, [spec], times) is None
        assert times[LEGACY_RAW_ALL_BASES_ASSET] == legacy_time

        # The native writer owns it; the hot tier is empty, so warm/cold covers it.
        monkeypatch.setenv(AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR, "1")
        assert apply_raw_all_bases_owner(instance, [spec], times)
        synced = times[LEGACY_RAW_ALL_BASES_ASSET]
        assert datetime.now(timezone.utc) - synced < timedelta(minutes=1)

        # Skipped (lock held) and empty warm/cold runs are not syncs.
        warm["meta"] = {"skipped": True, "reason": "lock held"}
        assert dg.materialize([warm_cold], instance=instance).success
        warm["meta"] = _cycle(0, 0)
        assert dg.materialize([warm_cold], instance=instance).success
        times = {LEGACY_RAW_ALL_BASES_ASSET: legacy_time}
        apply_raw_all_bases_owner(instance, [spec], times)
        assert times[LEGACY_RAW_ALL_BASES_ASSET] == synced

    with dg.instance_for_test() as instance:
        # No native sync has done work yet: the legacy time stands.
        times = {LEGACY_RAW_ALL_BASES_ASSET: legacy_time}
        assert apply_raw_all_bases_owner(instance, [spec], times)
        assert times[LEGACY_RAW_ALL_BASES_ASSET] == legacy_time


def test_raw_all_bases_hot_cycles_never_hide_a_stalled_warm_cold_cycle(monkeypatch):
    """Hot cycles run every 15 minutes, warm/cold hourly over every other base.
    Neither an empty hot cycle (status ok, bases_synced 0) nor a real one makes
    the row fresh while warm/cold has not synced."""
    from orpheus_engine.defs.freshness.definitions import (
        LEGACY_RAW_ALL_BASES_ASSET,
        apply_raw_all_bases_owner,
    )
    from orpheus_engine.schedules import AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR

    monkeypatch.setenv(AIRTABLE_SYNC_OWNS_RAW_ALL_BASES_VAR, "1")
    spec = next(s for s in build_asset_specs() if s.asset_key == LEGACY_RAW_ALL_BASES_ASSET)
    hot_meta = {"meta": _cycle(0, 0)}
    hot = _native_asset("airtable_hot_sync", hot_meta)
    reconcile_meta = {"meta": {**_cycle(40, 38), "bases_deferred": 2, "tables_deferred": 3}}
    reconcile = _native_asset("airtable_daily_reconcile", reconcile_meta)
    legacy_time = datetime.now(timezone.utc) - timedelta(hours=13)

    with dg.instance_for_test() as instance:
        # A reconcile whose time budget left bases for the next run did not cover every base.
        assert dg.materialize([reconcile], instance=instance).success
        times = {LEGACY_RAW_ALL_BASES_ASSET: legacy_time}
        apply_raw_all_bases_owner(instance, [spec], times)
        assert times[LEGACY_RAW_ALL_BASES_ASSET] == legacy_time
        reconcile_meta["meta"] = {**_cycle(40, 40), "bases_deferred": 0, "tables_deferred": 0}

        # (a) An empty hot cycle (no hot base) does not count.
        assert dg.materialize([hot], instance=instance).success
        times = {LEGACY_RAW_ALL_BASES_ASSET: legacy_time}
        apply_raw_all_bases_owner(instance, [spec], times)
        assert times[LEGACY_RAW_ALL_BASES_ASSET] == legacy_time

        # (b) A real hot cycle does not count either while warm/cold never synced.
        hot_meta["meta"] = _cycle(2, 2)
        assert dg.materialize([hot], instance=instance).success
        times = {LEGACY_RAW_ALL_BASES_ASSET: legacy_time}
        apply_raw_all_bases_owner(instance, [spec], times)
        assert times[LEGACY_RAW_ALL_BASES_ASSET] == legacy_time

        # The daily reconcile covers every base, so it counts on its own.
        assert dg.materialize([reconcile], instance=instance).success
        times = {LEGACY_RAW_ALL_BASES_ASSET: legacy_time}
        apply_raw_all_bases_owner(instance, [spec], times)
        assert datetime.now(timezone.utc) - times[LEGACY_RAW_ALL_BASES_ASSET] < timedelta(minutes=1)


def test_native_raw_all_bases_coverage_is_the_older_incremental_tier_or_the_reconcile():
    from orpheus_engine.defs.freshness.definitions import (
        NativeSyncHistory,
        native_raw_all_bases_coverage,
    )

    now = datetime.now(timezone.utc)
    recent, stale, older = now - timedelta(minutes=10), now - timedelta(hours=20), now - timedelta(hours=30)
    none = NativeSyncHistory(last_synced=None, tier_has_bases=None)

    def hist(t, has=True):
        return NativeSyncHistory(last_synced=t, tier_has_bases=has)

    # Hot fresh, warm/cold stalled: as old as warm/cold.
    assert native_raw_all_bases_coverage(hist(recent), hist(stale), none) == stale
    # Hot tier has bases but none synced yet: no incremental coverage.
    assert native_raw_all_bases_coverage(hist(None), hist(recent), none) is None
    # Empty hot tier (latest hot cycle scanned nothing): warm/cold alone.
    assert native_raw_all_bases_coverage(hist(older, has=False), hist(recent), none) == recent
    assert native_raw_all_bases_coverage(none, hist(recent), none) == recent
    # A newer daily reconcile covers everything.
    assert native_raw_all_bases_coverage(hist(recent), hist(older), hist(stale)) == stale
    # An older reconcile does not lift a stalled warm/cold above itself.
    assert native_raw_all_bases_coverage(hist(recent), hist(stale), hist(older)) == stale
    assert native_raw_all_bases_coverage(none, none, none) is None


# --- Native per-base Airtable and per-database Orchard schemas ----------------------


def _native_state(**overrides):
    from orpheus_engine.defs.freshness.definitions import (
        AIRTABLE_NATIVE_SYNC_TYPE,
        NativeSchemaState,
    )

    values = {
        "schema_name": "base_airtable_example",
        "sync_type": AIRTABLE_NATIVE_SYNC_TYPE,
        "table_status_counts": {"syncing": 2},
        "last_synced_at": datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc),
        "newest_synced_at": datetime(2026, 1, 1, 12, 5, tzinfo=timezone.utc),
        "consecutive_errors": 0,
        "tier": "warm",
    }
    values.update(overrides)
    return NativeSchemaState(**values)


def test_native_schema_spec_tracks_syncing_tables_and_reports_the_rest():
    from orpheus_engine.defs.freshness.definitions import native_schema_spec

    synced = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    spec, at = native_schema_spec(
        _native_state(
            table_status_counts={"excluded": 3, "syncing": 4, "drift_paused": 1},
            last_synced_at=synced,
        )
    )
    assert (spec.tracking_status, spec.sync_type, spec.asset_key) == (
        "tracked", "airtable_sync", "airtable_sync/base_airtable_example",
    )
    assert at == synced
    assert (spec.schedule_name, spec.expected_cadence_minutes, spec.stale_after_minutes) == (
        "airtable_warm_cold_schedule", 60, 180,
    )
    # Ordered: syncing, the held statuses, excluded.
    assert spec.table_status_counts == (("syncing", 4), ("drift_paused", 1), ("excluded", 3))
    assert spec.sync_note == (
        "Native Airtable base sync, 8 tables: 4 syncing, "
        "1 drift_paused (schema changed, paused until reviewed), 3 excluded."
    )
    assert spec.untracked_reason is None


def test_native_schema_spec_pauses_a_schema_with_no_syncing_table():
    from orpheus_engine.defs.freshness.definitions import (
        ORCHARD_NATIVE_SYNC_TYPE,
        native_schema_spec,
    )

    newest = datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc)
    spec, at = native_schema_spec(
        _native_state(
            schema_name="base_orchard_example",
            sync_type=ORCHARD_NATIVE_SYNC_TYPE,
            table_status_counts={"drift_paused": 1, "pending_initial_review": 2, "excluded": 1},
            last_synced_at=datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc),
            newest_synced_at=newest,
            tier="hot",
        )
    )
    assert spec.tracking_status == "paused"
    # The newest table sync, not the database's last cycle: nothing is copied now.
    assert at == newest
    assert (spec.schedule_name, spec.expected_cadence_minutes, spec.stale_after_minutes) == (
        "orchard_data_sync_sensor", 2, 120,
    )
    assert "1 drift_paused" in spec.sync_note and "2 pending_initial_review" in spec.sync_note
    assert spec.sync_note.startswith("Native Orchard database sync, 4 tables:")

    # Error tables alone pause the schema too.
    spec, _ = native_schema_spec(_native_state(table_status_counts={"error": 1}))
    assert spec.tracking_status == "paused"
    assert "1 error (sync error)" in spec.sync_note


def test_native_schema_spec_untracks_a_schema_whose_tables_are_all_excluded():
    from orpheus_engine.defs.freshness.definitions import native_schema_spec

    for counts in ({"excluded": 5}, {}):
        spec, at = native_schema_spec(_native_state(table_status_counts=counts))
        assert spec.tracking_status == "untracked"
        assert at is None
        assert "no table" in spec.untracked_reason


def test_native_cadence_follows_tier_and_errors_show_in_the_note():
    from orpheus_engine.defs.freshness.definitions import (
        ORCHARD_NATIVE_SYNC_TYPE,
        native_schema_spec,
    )

    hot, _ = native_schema_spec(_native_state(tier="hot"))
    assert (hot.schedule_name, hot.expected_cadence_minutes, hot.stale_after_minutes) == (
        "airtable_hot_sync_sensor", 2, 60,
    )
    for tier, cadence in (("hot", 2), ("warm", 5), ("cold", 30), (None, 30), ("odd", 30)):
        spec, _ = native_schema_spec(
            _native_state(schema_name="base_orchard_x", sync_type=ORCHARD_NATIVE_SYNC_TYPE, tier=tier)
        )
        assert spec.expected_cadence_minutes == cadence, tier
        assert spec.stale_after_minutes > cadence
    failing, _ = native_schema_spec(_native_state(consecutive_errors=3, table_status_counts={"syncing": 1}))
    assert failing.sync_note == "Native Airtable base sync, 1 table: 1 syncing; last 3 sync attempt(s) failed."


def test_native_constants_match_the_syncs():
    """State tables, prefixes, statuses and cadences come from the sync code."""
    from dagster._utils.schedules import get_smallest_cron_interval

    from orpheus_engine.defs.airtable_sync import approvals as airtable_approvals
    from orpheus_engine.defs.airtable_sync import config as airtable_config
    from orpheus_engine.defs.airtable_sync import definitions as airtable_defs
    from orpheus_engine.defs.airtable_sync import engine as airtable_engine
    from orpheus_engine.defs.freshness import definitions as fresh
    from orpheus_engine.defs.orchard_sync import approvals as orchard_approvals
    from orpheus_engine.defs.orchard_sync import config as orchard_config
    from orpheus_engine.defs.orchard_sync import definitions as orchard_defs
    from orpheus_engine.defs.orchard_sync import state as orchard_state

    assert fresh.AIRTABLE_SYNC_STATE_TABLE == airtable_engine.SYNC_STATE_TABLE
    assert fresh.AIRTABLE_SYNC_TABLE_STATUS_TABLE == airtable_approvals.TABLE_STATUS_TABLE
    assert fresh.ORCHARD_SYNC_STATE_TABLE == orchard_state.DB_STATE_TABLE
    assert fresh.ORCHARD_SYNC_TABLE_STATUS_TABLE == orchard_approvals.TABLE_STATUS_TABLE
    assert fresh.AIRTABLE_NATIVE_PREFIX == airtable_engine.AIRTABLE_TARGET_PREFIX
    assert fresh.ORCHARD_NATIVE_PREFIX == orchard_config.ORCHARD_TARGET_PREFIX
    statuses = (fresh.NATIVE_STATUS_SYNCING, *fresh.NATIVE_HELD_STATUSES, fresh.NATIVE_STATUS_EXCLUDED)
    assert set(statuses) == set(airtable_approvals.STATUSES)

    # Airtable: hourly warm/cold schedule; hot sensor every 120 s with a 60 s hot interval.
    warm_cold = airtable_defs.airtable_warm_cold_schedule
    assert warm_cold.name == fresh.AIRTABLE_WARM_COLD_SCHEDULE
    assert get_smallest_cron_interval(warm_cold.cron_schedule, warm_cold.execution_timezone) == timedelta(
        minutes=fresh._AIRTABLE_WARM_COLD_CADENCE_MINUTES
    )
    hot_sensor = airtable_defs.airtable_hot_sync_sensor
    assert hot_sensor.name == fresh.AIRTABLE_HOT_SCHEDULE
    hot_interval_s = max(hot_sensor.minimum_interval_seconds, airtable_config.AirtableSyncSettings.hot_interval_s)
    assert fresh._AIRTABLE_HOT_CADENCE_MINUTES * 60 == hot_interval_s
    assert fresh._AIRTABLE_HOT_STALE_MINUTES > fresh._AIRTABLE_HOT_CADENCE_MINUTES
    assert fresh._AIRTABLE_WARM_COLD_STALE_MINUTES > fresh._AIRTABLE_WARM_COLD_CADENCE_MINUTES

    # Orchard: the sensor's interval or the tier's, whichever is longer.
    orchard_sensor = orchard_defs.orchard_data_sync_sensor
    assert orchard_sensor.name == fresh.ORCHARD_SCHEDULE
    settings = orchard_config.SyncSettings
    for tier, interval_s in (
        ("hot", settings.hot_interval_s),
        ("warm", settings.warm_interval_s),
        ("cold", settings.cold_interval_s),
    ):
        expected = max(interval_s, orchard_sensor.minimum_interval_seconds) // 60
        assert fresh._ORCHARD_TIER_CADENCE_MINUTES[tier] == expected, tier
    # Error backoff is capped at the cold interval, inside the stale window.
    assert fresh._ORCHARD_STALE_MINUTES >= 2 * fresh._ORCHARD_TIER_CADENCE_MINUTES["cold"]


def _create_native_state_tables(conn):
    from orpheus_engine.defs.airtable_sync.approvals import ensure_approvals_schema as airtable_approvals_ddl
    from orpheus_engine.defs.airtable_sync.engine import ensure_sync_state_schema
    from orpheus_engine.defs.orchard_sync.approvals import ensure_approvals_schema as orchard_approvals_ddl
    from orpheus_engine.defs.orchard_sync.state import ensure_orchard_sync_schema

    ensure_sync_state_schema(conn)
    airtable_approvals_ddl(conn)
    ensure_orchard_sync_schema(conn)
    orchard_approvals_ddl(conn)


def _drop_native_state(conn, schemas):
    with conn.cursor() as cur:
        for table in (
            "ops.airtable_sync_state",
            "ops.airtable_sync_table_status",
            "ops.orchard_sync_state",
            "ops.orchard_sync_table_status",
        ):
            cur.execute(f"DELETE FROM {table}")
        for schema in schemas:
            cur.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    conn.commit()


def test_native_schemas_get_real_freshness_and_table_status(server):
    """Synthetic native Airtable and Orchard state, through the real state-table
    DDL, to marts_ops.mirror_freshness as the agents' and query tool's logins read it."""
    now = datetime.now(timezone.utc)
    live = {
        "base_airtable_example_fresh",
        "base_airtable_example_old",
        "base_airtable_example_hot",
        "base_airtable_example_new_table",
        "base_orchard_example_ok",
        "base_orchard_example_paused",
        "base_orchard_example_excluded",
        "base_orchard_example_failing",
        "base_orchard_example_shared",
        "base_orchard_example_mixed",
        "base_orchard_example_pending_only",
    }
    with server.admin() as conn:
        _create_native_state_tables(conn)
        _drop_native_state(conn, live)
        with conn.cursor() as cur:
            for schema in live:
                cur.execute(f'CREATE SCHEMA "{schema}"')
                cur.execute(f'CREATE TABLE "{schema}".example_table (id int)')
            cur.executemany(
                "INSERT INTO ops.airtable_sync_state "
                "(base_id, table_id, last_synced_at, tier, consecutive_errors, target_schema, target_table) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                [
                    ("appA", "tbl1", now - timedelta(minutes=10), "warm", 0, "base_airtable_example_fresh", "t1"),
                    ("appA", "tbl2", now - timedelta(minutes=20), "warm", 0, "base_airtable_example_fresh", "t2"),
                    ("appA", "tbl3", now - timedelta(days=9), "warm", 0, "base_airtable_example_fresh", "t3"),
                    ("appB", "tbl1", now - timedelta(hours=5), "warm", 0, "base_airtable_example_old", "t1"),
                    ("appC", "tbl1", now - timedelta(minutes=90), "hot", 0, "base_airtable_example_hot", "t1"),
                    ("appD", "tbl1", now - timedelta(minutes=5), "warm", 0, "base_airtable_example_new_table", "t1"),
                    ("appD", "tbl2", None, "warm", 0, "base_airtable_example_new_table", None),
                    # Never written to the warehouse: no schema, no row.
                    ("appE", "tbl1", now, "warm", 0, "base_airtable_example_no_schema", "t1"),
                    ("appF", "tbl1", now, "warm", 0, None, None),
                ],
            )
            cur.executemany(
                "INSERT INTO ops.airtable_sync_table_status (base_id, table_id, sync_status) VALUES (%s, %s, %s)",
                [
                    ("appA", "tbl1", "syncing"),
                    ("appA", "tbl2", "syncing"),
                    ("appA", "tbl3", "drift_paused"),  # old, but paused: not part of the syncing age
                    ("appB", "tbl1", "syncing"),
                    ("appC", "tbl1", "syncing"),
                    # appD has no status rows yet: written by the data sync, so syncing.
                ],
            )
            cur.executemany(
                "INSERT INTO ops.orchard_sync_state "
                "(database_id, target_schema, project_id, activity_tier, last_synced_at, consecutive_errors) "
                "VALUES (%s, %s, 'proj', %s, %s, %s)",
                [
                    ("db_ok", "base_orchard_example_ok", "warm", now - timedelta(minutes=4), 0),
                    ("db_paused", "base_orchard_example_paused", "hot", now - timedelta(minutes=1), 0),
                    ("db_excl", "base_orchard_example_excluded", "cold", now - timedelta(minutes=1), 0),
                    ("db_fail", "base_orchard_example_failing", "warm", now - timedelta(hours=3), 4),
                    ("db_shared", "base_orchard_example_shared", "warm", now - timedelta(minutes=2), 0),
                    ("db_mixed", "base_orchard_example_mixed", "warm", now - timedelta(minutes=3), 0),
                    ("db_pend", "base_orchard_example_pending_only", "warm", now - timedelta(minutes=3), 0),
                ],
            )
            cur.executemany(
                "INSERT INTO ops.orchard_sync_table_status "
                "(database_id, target_schema, source_schema, table_name, warehouse_table_name, sync_status, last_synced_at) "
                "VALUES (%s, %s, 'public', %s, %s, %s, %s)",
                [
                    ("db_ok", "base_orchard_example_ok", "a", "a", "syncing", now - timedelta(hours=7)),
                    ("db_ok", "base_orchard_example_ok", "b", "b", "syncing", now - timedelta(minutes=4)),
                    ("db_ok", "base_orchard_example_ok", "c", "c", "pending_initial_review", None),
                    ("db_ok", "base_orchard_example_ok", "d", "d", "excluded", None),
                    ("db_paused", "base_orchard_example_paused", "a", "a", "drift_paused", now - timedelta(days=2)),
                    ("db_paused", "base_orchard_example_paused", "b", "b", "pending_initial_review", None),
                    ("db_excl", "base_orchard_example_excluded", "a", "a", "excluded", None),
                    ("db_fail", "base_orchard_example_failing", "a", "a", "syncing", now - timedelta(hours=3)),
                    ("db_shared", "base_orchard_example_shared", "a", "a", "drift_paused", now - timedelta(days=1)),
                    # Syncing tables are fresh, but two tables stopped updating.
                    ("db_mixed", "base_orchard_example_mixed", "a", "a", "syncing", now - timedelta(minutes=3)),
                    ("db_mixed", "base_orchard_example_mixed", "b", "b", "drift_paused", now - timedelta(days=3)),
                    ("db_mixed", "base_orchard_example_mixed", "c", "c", "error", now - timedelta(days=1)),
                    ("db_mixed", "base_orchard_example_mixed", "d", "d", "pending_initial_review", None),
                    # A new table waiting for review leaves existing data current.
                    ("db_pend", "base_orchard_example_pending_only", "a", "a", "syncing", now - timedelta(minutes=3)),
                    ("db_pend", "base_orchard_example_pending_only", "b", "b", "pending_initial_review", None),
                ],
            )
        conn.commit()

        # A Dagster asset also writes one native schema: the rollup sees both.
        shared_asset = AssetFreshnessSpec(
            "base_orchard_example_shared", "example_shared_asset", "api", "frequent_15min_schedule", 15, 60
        )
        try:
            extra_specs, extra_times = discover_warehouse_extra_specs(conn, {"base_orchard_example_shared"})
            write_mirror_freshness(
                conn,
                [shared_asset, *extra_specs],
                {"example_shared_asset": now - timedelta(minutes=5), **extra_times},
                recorded_at=now,
            )
            native = {s.schema_name: s for s in extra_specs if s.sync_type in ("airtable_sync", "orchard_sync")}
            assert set(native) == live
            # Native schemas are never also reported as untracked schemas.
            assert not [s for s in extra_specs if s.asset_key.startswith("untracked/base_") and s.schema_name in live]

            for role_url in (server.agent_url(), server.mcp_url()):
                reader = psycopg2.connect(role_url)
                try:
                    with reader.cursor() as cur:
                        cur.execute(
                            f"SELECT schema_name, status, is_stale, sync_type, worst_asset_key, "
                            f"table_status_counts, sync_note, last_synced_at, untracked_reason, asset_count, "
                            f"drift_paused_table_count, pending_review_table_count, error_table_count "
                            f"FROM {FRESHNESS_VIEW} WHERE schema_name = ANY(%s)",
                            (sorted(live),),
                        )
                        rows = {r[0]: r[1:] for r in cur.fetchall()}
                        cur.execute(
                            f"SELECT asset_key, status, tracking_status, drift_paused_table_count FROM {ASSET_FRESHNESS_VIEW} "
                            "WHERE schema_name = 'base_orchard_example_shared' ORDER BY asset_key"
                        )
                        shared_assets = cur.fetchall()
                finally:
                    reader.close()

                assert set(rows) == live
                # Syncing tables are fresh but one table is drift_paused: partially paused, stale.
                fresh = rows["base_airtable_example_fresh"]
                assert fresh[:4] == (
                    "partially_paused", True, "airtable_sync", "airtable_sync/base_airtable_example_fresh",
                )
                assert fresh[4] == {"syncing": 2, "drift_paused": 1}
                assert fresh[9:12] == (1, 0, 0)
                assert "1 drift_paused" in fresh[5]
                # Judged by the oldest syncing table, not the paused one.
                assert abs(fresh[6] - (now - timedelta(minutes=20))) < timedelta(seconds=1)

                assert rows["base_airtable_example_old"][:2] == ("stale", True)
                assert rows["base_airtable_example_hot"][:2] == ("stale", True)  # hot: stale after 60 min
                assert rows["base_airtable_example_new_table"][:2] == ("never_synced", True)
                assert rows["base_airtable_example_new_table"][4] == {"syncing": 2}

                ok = rows["base_orchard_example_ok"]
                assert ok[:3] == ("fresh", False, "orchard_sync")
                assert ok[9:12] == (0, 1, 0)
                assert ok[4] == {"syncing": 2, "pending_initial_review": 1, "excluded": 1}
                assert "1 pending_initial_review (new, waiting for first review)" in ok[5]
                # The database's last clean cycle, not the oldest table's last copy.
                assert abs(ok[6] - (now - timedelta(minutes=4))) < timedelta(seconds=1)

                paused = rows["base_orchard_example_paused"]
                assert paused[:2] == ("paused", True)
                assert paused[4] == {"drift_paused": 1, "pending_initial_review": 1}
                assert abs(paused[6] - (now - timedelta(days=2))) < timedelta(seconds=1)

                excluded = rows["base_orchard_example_excluded"]
                assert excluded[:2] == ("untracked", None)
                assert excluded[4] == {"excluded": 1}
                assert "no table" in excluded[7]

                mixed = rows["base_orchard_example_mixed"]
                assert mixed[:3] == ("partially_paused", True, "orchard_sync")
                assert mixed[9:12] == (1, 1, 1)
                assert mixed[4] == {"syncing": 1, "drift_paused": 1, "pending_initial_review": 1, "error": 1}
                assert rows["base_orchard_example_pending_only"][:2] == ("fresh", False)
                assert rows["base_orchard_example_pending_only"][9:12] == (0, 1, 0)
                assert rows["base_orchard_example_paused"][9:12] == (1, 1, 0)
                # Only syncing tables: every held-table count is zero, not NULL.
                assert rows["base_orchard_example_failing"][9:12] == (0, 0, 0)

                failing = rows["base_orchard_example_failing"]
                assert failing[:2] == ("stale", True)
                assert "last 4 sync attempt(s) failed" in failing[5]

                # Fresh asset + paused native writer: the schema is paused, and both count.
                shared = rows["base_orchard_example_shared"]
                assert shared[:2] == ("paused", True)
                assert shared[8] == 2
                assert shared_assets == [
                    ("example_shared_asset", "fresh", "tracked", None),
                    ("orchard_sync/base_orchard_example_shared", "paused", "paused", 1),
                ]
                assert shared[9:12] == (1, 0, 0)
        finally:
            _drop_native_state(conn, live)


def test_a_stale_writer_outranks_a_paused_one(server):
    now = datetime.now(timezone.utc)
    specs = [
        AssetFreshnessSpec("base_orchard_rank", "rank_asset", "api", "frequent_15min_schedule", 15, 60),
        AssetFreshnessSpec(
            "base_orchard_rank", "orchard_sync/base_orchard_rank", "orchard_sync", "orchard_data_sync_sensor",
            5, 120, tracking_status="paused", table_status_counts=(("drift_paused", 1),),
            sync_note="Native Orchard database sync, 1 table: 1 drift_paused.",
        ),
    ]
    with server.admin() as conn:
        write_mirror_freshness(
            conn, specs,
            {"rank_asset": now - timedelta(hours=3), "orchard_sync/base_orchard_rank": now - timedelta(days=1)},
            recorded_at=now,
        )
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT status, worst_asset_key, stale_asset_count, table_status_counts, sync_note "
                f"FROM {FRESHNESS_VIEW} WHERE schema_name = 'base_orchard_rank'"
            )
            status, worst, stale_count, counts, note = cur.fetchone()
    assert (status, worst, stale_count) == ("stale", "rank_asset", 2)
    assert counts == {"drift_paused": 1}
    assert note.startswith("Native Orchard database sync")


def test_existing_freshness_table_gains_the_new_columns(server):
    """A table from before this change is upgraded when the views are rebuilt."""
    from orpheus_engine.defs.freshness.definitions import FRESHNESS_TABLE

    spec = AssetFreshnessSpec("base_stardance", "stardance_warehouse_mirror", "sling", "frequent_15min_schedule", 15, 60)
    now = datetime.now(timezone.utc)
    with server.admin() as conn:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS marts_ops CASCADE")
            cur.execute(f"DROP TABLE IF EXISTS {FRESHNESS_TABLE}")
            cur.execute(
                f"""
                CREATE TABLE {FRESHNESS_TABLE} (
                    schema_name TEXT NOT NULL, asset_key TEXT NOT NULL, sync_type TEXT NOT NULL,
                    schedule_name TEXT NOT NULL, expected_cadence_minutes INTEGER NOT NULL,
                    stale_after_minutes INTEGER NOT NULL, last_synced_at TIMESTAMPTZ,
                    tracking_status TEXT NOT NULL DEFAULT 'tracked', untracked_reason TEXT,
                    recorded_at TIMESTAMPTZ NOT NULL, PRIMARY KEY (schema_name, asset_key)
                )
                """
            )
        conn.commit()
        assert write_mirror_freshness(conn, [spec], {spec.asset_key: now}, recorded_at=now) == 1
        with conn.cursor() as cur:
            cur.execute(f"SELECT status, table_status_counts, sync_note FROM {FRESHNESS_VIEW} WHERE schema_name = 'base_stardance'")
            assert cur.fetchone() == ("fresh", None, None)


def test_has_stopped_tables_counts_drift_paused_and_error_but_not_pending_review():
    from orpheus_engine.defs.freshness.definitions import has_stopped_tables, native_schema_spec

    def spec(counts):
        return native_schema_spec(_native_state(table_status_counts=counts))[0]

    assert has_stopped_tables(spec({"syncing": 3, "drift_paused": 1}))
    assert has_stopped_tables(spec({"syncing": 3, "error": 2}))
    assert not has_stopped_tables(spec({"syncing": 3, "pending_initial_review": 4, "excluded": 1}))
    assert not has_stopped_tables(spec({"syncing": 3}))
    assert not has_stopped_tables(
        AssetFreshnessSpec("base_x", "x_asset", "api", "frequent_15min_schedule", 15, 60)
    )


def test_partially_paused_rollup_with_other_writers(server):
    """partially_paused outranks fresh, but a stale writer still makes the schema stale."""
    now = datetime.now(timezone.utc)
    native = AssetFreshnessSpec(
        "base_orchard_partial", "orchard_sync/base_orchard_partial", "orchard_sync", "orchard_data_sync_sensor",
        5, 120, table_status_counts=(("syncing", 2), ("error", 1)),
        sync_note="Native Orchard database sync, 3 tables: 2 syncing, 1 error (sync error).",
    )

    def schema_row(other_age):
        other = AssetFreshnessSpec("base_orchard_partial", "partial_asset", "api", "frequent_15min_schedule", 15, 60)
        with server.admin() as conn:
            write_mirror_freshness(
                conn, [other, native],
                {"partial_asset": now - other_age, native.asset_key: now - timedelta(minutes=1)},
                recorded_at=now,
            )
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT status, is_stale, worst_asset_key, stale_asset_count, error_table_count, "
                    f"drift_paused_table_count FROM {FRESHNESS_VIEW} WHERE schema_name = 'base_orchard_partial'"
                )
                return cur.fetchone()

    assert schema_row(timedelta(minutes=5)) == (
        "partially_paused", True, "orchard_sync/base_orchard_partial", 1, 1, 0,
    )
    assert schema_row(timedelta(hours=3)) == ("stale", True, "partial_asset", 2, 1, 0)
