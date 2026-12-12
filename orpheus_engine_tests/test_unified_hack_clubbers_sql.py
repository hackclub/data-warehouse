"""Real-Postgres regression tests for unified_analytics/unified_hack_clubbers.sql and events.sql."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

from orpheus_engine_tests.test_warehouse_agent_login import server  # noqa: F401

UNIFIED_ANALYTICS_DIR = (
    Path(__file__).resolve().parents[1]
    / "orpheus_engine_dbt"
    / "models"
    / "unified_analytics"
)
EVENTS_SQL_PATH = UNIFIED_ANALYTICS_DIR / "events.sql"
EVENT_PRIORITIES_SQL_PATH = UNIFIED_ANALYTICS_DIR / "event_priorities.sql"
HACK_CLUBBERS_SQL_PATH = UNIFIED_ANALYTICS_DIR / "unified_hack_clubbers.sql"


def _strip_dbt_config(sql: str) -> str:
    sql = re.sub(r"\{\{\s*config\(.*?\)\s*\}\}", "", sql, flags=re.DOTALL)
    sql = re.sub(r"\{%.*?%\}", "", sql, flags=re.DOTALL)
    return sql.strip()


def _render_hack_clubbers_sql(salt: str = "test-fuzz-salt") -> str:
    sql = _strip_dbt_config(HACK_CLUBBERS_SQL_PATH.read_text())
    sql = sql.replace("{{ ref('events') }}", "test_ua.events")
    sql = sql.replace("{{ source('loops', 'audience') }}", "test_ua.loops_audience")
    sql = sql.replace(
        "{{ source('unified_ysws', 'approved_projects') }}",
        "test_ua.approved_projects",
    )
    sql = sql.replace("{{ ref('event_priorities') }}", "test_ua.event_priorities")
    sql = sql.replace("{{ location_fuzz_salt }}", salt)
    return sql


def _collect_plan_nodes(node: dict) -> list[dict]:
    nodes = [node]
    for child in node.get("Plans", []):
        nodes.extend(_collect_plan_nodes(child))
    return nodes


def test_unified_analytics_models_use_native_dbt_indexes_not_post_hook():
    """Fixed-name CREATE INDEX IF NOT EXISTS in a table post_hook collides with
    __dbt_backup before dbt drops the backup table, silently dropping the index
    on every alternating run. Native dbt `indexes=[...]` creates unique-named
    indexes on __dbt_tmp before the atomic swap.
    """
    for path in (EVENTS_SQL_PATH, HACK_CLUBBERS_SQL_PATH):
        text = path.read_text()
        assert "CREATE INDEX IF NOT EXISTS" not in text, (
            f"{path.name} must use dbt native `indexes=[...]` config instead of "
            "a fixed-name `post_hook` CREATE INDEX"
        )
        assert "indexes=[" in text, f"{path.name} should declare dbt native `indexes=[...]`"


def test_unified_hack_clubbers_semantics_and_single_pass_plan(server):
    """Verify attribution windows, +tag joins, Loops/YSWS enrichment, NULL
    event_date preservation, and single-pass events scan without self-join.
    """
    priorities_sql = _strip_dbt_config(EVENT_PRIORITIES_SQL_PATH.read_text())
    hack_clubbers_sql = _render_hack_clubbers_sql()

    with server.admin() as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS test_ua CASCADE")
        cur.execute("CREATE SCHEMA test_ua")
        cur.execute(f"CREATE TABLE test_ua.event_priorities AS {priorities_sql}")

        cur.execute(
            """
            CREATE TABLE test_ua.events (
                event_date TIMESTAMPTZ,
                email TEXT,
                event TEXT,
                event_type TEXT,
                source_system TEXT
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE test_ua.loops_audience (
                email TEXT,
                first_name TEXT,
                last_name TEXT,
                subscribed BOOLEAN,
                calculated_gender_best_known TEXT,
                calculated_geocoded_country_name TEXT,
                address_country TEXT,
                calculated_geocoded_country_code TEXT,
                calculated_geocoded_latitude DOUBLE PRECISION,
                calculated_geocoded_longitude DOUBLE PRECISION,
                user_group TEXT,
                updated_at TIMESTAMPTZ
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE test_ua.approved_projects (
                email_trimmed_lowercased TEXT,
                approved_at TIMESTAMPTZ,
                ysws_weighted_project_contribution_per_author DOUBLE PRECISION,
                ysws_weighted_project_contribution DOUBLE PRECISION,
                geocoded_country TEXT,
                country TEXT,
                geocoded_country_code TEXT,
                geocoded_latitude DOUBLE PRECISION,
                geocoded_longitude DOUBLE PRECISION
            )
            """
        )

        # 1) conflict24h@example.invalid: hackatime first, then loops within 24h -> loops wins
        # 2) auth30d+tag@example.invalid: hackClubAuth first, hcb 10 days later -> hcb wins;
        #    also tests +tag join to Loops (two rows: subscribed=false and subscribed=true -> true)
        #    and approved_projects (one approved, one unapproved -> only approved summed).
        # 3) override@example.invalid: loops slackJoinedAt (priority 30 override) vs hcb (priority 20)
        #    within 24h -> hcb wins.
        # 4) loops_only@example.invalid: only in Loops (Hack Clubber) -> no_observed_event.
        # 5) null_date@example.invalid: event with NULL event_date -> preserved with no_observed_event.
        cur.execute(
            """
            INSERT INTO test_ua.events VALUES
                ('2026-06-01T10:00:00Z', 'conflict24h@example.invalid', 'hackatimeActivity', 'hackatime', 'hackatime'),
                ('2026-06-01T18:00:00Z', 'conflict24h@example.invalid', 'programSignup', 'loops', 'loops'),
                ('2026-05-01T00:00:00Z', '  Auth30d+tag@example.invalid ', 'loggedIn - app', 'auth_hq', 'hackClubAuth'),
                ('2026-05-11T00:00:00Z', 'auth30d+tag@example.invalid', 'hcbSeenAt', 'hcb', 'hcb'),
                ('2026-07-01T00:00:00Z', 'override@example.invalid', 'slackJoinedAt', 'loops', 'loops'),
                ('2026-07-01T06:00:00Z', 'override@example.invalid', 'hcbSeenAt', 'hcb', 'hcb'),
                (NULL, 'null_date@example.invalid', 'missingDateEvent', 'loops', 'loops')
            """
        )
        cur.execute(
            """
            INSERT INTO test_ua.loops_audience VALUES
                ('auth30d@example.invalid', 'First', 'User', FALSE, 'non-binary', NULL, NULL, NULL, NULL, NULL, 'Hack Clubber', '2026-05-12T00:00:00Z'),
                ('auth30d+alt@example.invalid', 'Older', 'Row', TRUE, NULL, NULL, NULL, NULL, NULL, NULL, 'Other', '2026-05-01T00:00:00Z'),
                ('loops_only@example.invalid', 'Loops', 'Only', TRUE, NULL, 'Canada', 'CA', 'CA', 43.65, -79.38, 'Hack Clubber', '2026-06-01T00:00:00Z')
            """
        )
        cur.execute(
            """
            INSERT INTO test_ua.approved_projects VALUES
                ('auth30d@example.invalid', '2026-05-15T00:00:00Z', 1.5, 2.0, 'United States', 'US', 'US', 44.38, -73.21),
                ('auth30d+proj@example.invalid', '2026-05-20T00:00:00Z', NULL, 0.5, NULL, NULL, NULL, NULL, NULL),
                ('auth30d@example.invalid', NULL, 9.0, 9.0, NULL, NULL, NULL, NULL, NULL)
            """
        )
        conn.commit()

        cur.execute(hack_clubbers_sql)
        cols = [d.name for d in cur.description]
        rows = {row[cols.index("email")]: dict(zip(cols, row)) for row in cur.fetchall()}

        # Verify plan scans test_ua.events only once (no self-join)
        cur.execute(f"EXPLAIN (FORMAT JSON) {hack_clubbers_sql}")
        plan = cur.fetchone()[0][0]["Plan"]
        event_scans = [
            n
            for n in _collect_plan_nodes(plan)
            if n.get("Relation Name") == "events"
        ]
        assert len(event_scans) == 1, f"Expected single scan of events, got {len(event_scans)}"

    assert set(rows.keys()) == {
        "auth30d+tag@example.invalid",
        "auth30d@example.invalid",
        "conflict24h@example.invalid",
        "loops_only@example.invalid",
        "null_date@example.invalid",
        "override@example.invalid",
    }

    c24 = rows["conflict24h@example.invalid"]
    assert c24["first_meaningful_event"] == "programSignup"
    assert c24["first_meaningful_event_at"] == datetime(2026, 6, 1, 18, 0, tzinfo=timezone.utc)
    assert c24["first_meaningful_event_justification"] == (
        "preferred_loops_source_system_24h_conflict_window"
    )
    assert c24["weighted_projects_count"] == 0.0

    a30 = rows["auth30d+tag@example.invalid"]
    assert a30["first_name"] == "First"
    assert a30["last_name"] == "User"
    assert a30["loops_subscribed"] is True
    assert a30["first_meaningful_event"] == "hcbSeenAt"
    assert a30["first_meaningful_event_justification"] == (
        "preferred_hcb_source_system_auth_30d_window"
    )
    assert a30["country"] == "United States"
    assert a30["country_code"] == "US"
    assert a30["fuzzed_latitude"] is not None
    assert a30["fuzzed_longitude"] is not None
    assert abs(a30["fuzzed_latitude"] - 44.38) < 0.05
    assert abs(a30["fuzzed_longitude"] - (-73.21)) < 0.05
    # The projects' own weights (2.0 + 0.5), not the staff-author share (1.5):
    # ysws_weighted_project_contribution_per_author splits a project among the
    # YSWS staff credited with it, not among its builders.
    assert a30["weighted_projects_count"] == 2.5

    ov = rows["override@example.invalid"]
    assert ov["first_meaningful_event"] == "hcbSeenAt"
    assert ov["first_meaningful_event_justification"] == (
        "preferred_hcb_source_system_24h_conflict_window"
    )

    lo = rows["loops_only@example.invalid"]
    assert lo["first_meaningful_event"] is None
    assert lo["first_meaningful_event_at"] is None
    assert lo["first_meaningful_event_justification"] == "no_observed_event"
    assert lo["country"] == "Canada"
    assert lo["country_code"] == "CA"

    nd = rows["null_date@example.invalid"]
    assert nd["first_meaningful_event"] is None
    assert nd["first_meaningful_event_at"] is None
    assert nd["first_meaningful_event_justification"] == "no_observed_event"
