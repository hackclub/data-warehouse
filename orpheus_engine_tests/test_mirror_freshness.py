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

    # dbt mart schemas are covered too.
    assert "marts_unified" in by_schema
    assert "unified_analytics/events" in by_schema["marts_unified"]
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
    assert hcb_dbt == {"marts_hcb", "marts_hcb_ysws_true_spend"}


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
                    for value in ("fresh", "stale", "never_synced", "untracked"):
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
