"""ysws_programs_sign_up_stats reads public_unified_analytics, not the retired public_loops_analytics.

Runs signup_analysis_sql against a throwaway local Postgres with fake people
(skipped when initdb/pg_ctl are not installed).
"""

from __future__ import annotations

from contextlib import closing
from pathlib import Path

import pytest

from orpheus_engine.defs.unified_ysws_db.definitions import signup_analysis_sql
from orpheus_engine_tests.test_dlt_lock_safe_replace import (  # noqa: F401 - pytest fixture
    _connect,
    _rows,
    pg_url,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def unified(pg_url):
    with closing(_connect(pg_url)) as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS marts_unified CASCADE")
        cur.execute("CREATE SCHEMA marts_unified")
        cur.execute(
            "CREATE TABLE marts_unified.events (event_date timestamptz, email text, "
            "event text, event_type text, source_system text, subscribed boolean)"
        )
        cur.execute(
            "CREATE TABLE marts_unified.hack_clubbers (email text, first_meaningful_event text)"
        )
        events = [
            # a: new through Stardance, later did Blueprint
            ("a@example.com", "stardanceSignUpAt", "loops", True),
            ("a@example.com", "blueprintSignUpAt", "loops", True),
            ("a@example.com", "stardanceSignUpAt", "loops", True),  # duplicate event row
            # b: came through Slack, then Stardance
            ("b@example.com", "stardanceSignUpAt", "loops", True),
            # c: unsubscribed -> not counted
            ("c@example.com", "stardanceSignUpAt", "loops", False),
            # d: matching name but not a Loops event -> not counted
            ("d@example.com", "stardanceSignUpAt", "hackClubAuth", True),
        ]
        for email, event, source, subscribed in events:
            cur.execute(
                "INSERT INTO marts_unified.events VALUES (now(), %s, %s, 'loops', %s, %s)",
                (email, event, source, subscribed),
            )
        for email, first in (
            ("a@example.com", "stardanceSignUpAt"),
            ("b@example.com", "slackJoinedAt"),
            ("c@example.com", "stardanceSignUpAt"),
            ("d@example.com", "stardanceSignUpAt"),
        ):
            cur.execute("INSERT INTO marts_unified.hack_clubbers VALUES (%s, %s)", (email, first))
    return pg_url


def test_counts_sign_ups_and_new_to_hack_club(unified):
    with closing(_connect(unified)) as conn, conn.cursor() as cur:
        rows = _rows(cur, signup_analysis_sql(["stardance", "blueprint", "nobody", "o'brien", "stardance"]))
    assert rows == [
        ("blueprint", 1, 0),
        ("nobody", 0, 0),
        ("o'brien", 0, 0),
        ("stardance", 2, 1),
    ]


def test_empty_terms_are_refused():
    with pytest.raises(ValueError):
        signup_analysis_sql([])


def test_no_code_reads_public_loops_analytics():
    offenders = []
    for folder in ("orpheus_engine", "orpheus_engine_dbt", "warehouse-mcp", "scripts", "dashbored"):
        for path in (REPO_ROOT / folder).rglob("*"):
            if not path.is_file() or path.suffix not in {".py", ".sql", ".yml", ".yaml", ".html", ".js"}:
                continue
            if "target" in path.parts:
                continue
            text = path.read_text(errors="ignore")
            if "public_loops_analytics" in text or "loops_analytics/" in text:
                offenders.append(str(path.relative_to(REPO_ROOT)))
    # The Phase 1 landing script drops the schema, so it names it.
    # warehouse-mcp's scoped guard lists every catalog schema without a layer prefix
    # so it can refuse them, this one included.
    allowed = {"scripts/phase1_schema_prep.py", "warehouse-mcp/db.py"}
    offenders = [o for o in offenders if o not in allowed]
    assert not offenders, offenders
    assert not (REPO_ROOT / "orpheus_engine_dbt/models/loops_analytics").exists()
