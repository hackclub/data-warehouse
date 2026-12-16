"""A small, synthetic Hack Club warehouse for the agent evaluation.

Every name, handle, email, organization and amount here is invented. The
fixture copies the real warehouse's *shape* (the base_*/derived_*/marts_*
layers, Airtable and Orchard mirrors, HCB amounts in cents, soft deletes,
Postgres comments as documentation, the marts_ops freshness views), never its
data. Emails use example.org; people are student_001 and so on.

Timestamps that freshness depends on are written relative to the load time
(``now()``, ``current_date``), so a question such as "is the Slack mirror
stale?" has the same answer whenever the fixture is loaded.

``load(conn)`` builds it in an empty database with a superuser connection, and
creates ``READER_ROLE``, a read-only login like the agents' own.
"""

from __future__ import annotations

import hashlib

READER_ROLE = "eval_reader"
READER_PASSWORD = "eval-fixture-only"

# Fictional YSWS programs. Driftwood launched recently; its Orchard mirror has
# never synced. Saltmarsh is a draft.
PROGRAMS = (
    ("recP01", "Lanternfish", "active", "2026-01-15", 20),
    ("recP02", "Copperleaf", "active", "2026-03-01", 15),
    ("recP03", "Driftwood", "active", "2026-11-20", 25),
    ("recP04", "Pebblebrook", "ended", "2025-06-01", 10),
    ("recP05", "Saltmarsh", "draft", None, None),
    ("recP06", "Quillfeather", "ended", "2025-09-10", 12),
)

# (record_id, ysws, github_username, email, hours_spent, override_hours_spent,
#  approved_at, country)
APPROVED_PROJECTS = (
    ("recA01", "Lanternfish", "student_001", "s001@example.org", 10.0, None, "2026-02-03", "US"),
    ("recA02", "Lanternfish", "student_002", "s002@example.org", 8.5, None, "2026-02-10", "IN"),
    ("recA03", "Lanternfish", "student_003", "s003@example.org", 12.0, 9.0, "2026-03-05", "US"),
    ("recA04", "Lanternfish", "student_004", "s004@example.org", None, 6.0, "2026-04-12", "CA"),
    ("recA05", "Lanternfish", "student_005", "s005@example.org", 15.0, None, "2026-05-20", "GB"),
    ("recA06", "Lanternfish", "student_001", "s001@example.org", 7.0, None, "2026-06-01", "US"),
    ("recA07", "Lanternfish", "student_006", "s006@example.org", 4.0, None, "2026-07-15", "IN"),
    ("recA08", "Lanternfish", "student_007", "s007@example.org", 9.5, None, "2026-08-09", "DE"),
    ("recA09", "Copperleaf", "student_002", "s002@example.org", 6.0, None, "2026-03-20", "IN"),
    ("recA10", "Copperleaf", "student_008", "s008@example.org", 11.0, None, "2026-04-02", "US"),
    ("recA11", "Copperleaf", "student_009", "s009@example.org", 5.0, 3.0, "2026-04-18", "BR"),
    ("recA12", "Copperleaf", "student_010", "s010@example.org", 20.0, None, "2026-05-05", "US"),
    ("recA13", "Copperleaf", "student_011", "s011@example.org", None, None, "2026-06-22", "KE"),
    ("recA14", "Copperleaf", "student_003", "S003@Example.org", 8.0, None, "2026-07-30", "US"),
    ("recA15", "Copperleaf", "student_012", "s012@example.org", 13.0, None, "2026-09-14", "IN"),
    ("recA16", "Pebblebrook", "student_013", "s013@example.org", 6.0, None, "2025-06-20", "US"),
    ("recA17", "Pebblebrook", "student_014", "s014@example.org", 7.5, None, "2025-07-02", "GB"),
    ("recA18", "Pebblebrook", "student_001", "s001@example.org", 5.0, None, "2025-07-19", "US"),
    ("recA19", "Pebblebrook", "student_015", "s015@example.org", 9.0, None, "2025-08-11", "CA"),
    ("recA20", "Pebblebrook", "student_016", "s016@example.org", 3.5, None, "2025-08-30", "IN"),
    ("recA21", "Quillfeather", "student_017", "s017@example.org", 10.0, None, "2025-09-25", "US"),
    ("recA22", "Quillfeather", "student_018", "s018@example.org", 12.5, 11.0, "2025-10-14", "DE"),
    ("recA23", "Quillfeather", "student_002", "s002@example.org", 6.0, None, "2025-11-03", "IN"),
    ("recA24", "Quillfeather", "student_019", "s019@example.org", 8.0, None, "2025-12-01", "BR"),
    ("recA25", "Quillfeather", "student_020", "s020@example.org", 4.5, None, "2026-01-08", "US"),
    ("recA26", "Lanternfish", "student_021", "s021@example.org", 6.5, None, "2026-10-03", "NG"),
    ("recA27", "Copperleaf", "student_022", "s022@example.org", 7.0, None, "2026-10-19", "US"),
    ("recA28", "Lanternfish", "student_023", "s023@example.org", 5.5, None, "2026-11-02", "IN"),
    ("recA29", "Copperleaf", "student_024", "s024@example.org", 9.0, None, "2026-11-15", "GB"),
    ("recA30", "Driftwood", "student_025", "s025@example.org", 4.0, None, "2026-11-28", "US"),
)

# (id, name, slug, category, created_at, is_transparent, deleted_at)
HCB_ORGS = (
    (1, "Lanternfish Fund", "lanternfish", "ysws", "2025-12-01", True, None),
    (2, "Copperleaf Fund", "copperleaf", "ysws", "2026-02-01", True, None),
    (3, "Maple Valley Hack Club", "maple-valley-hc", "hack_club", "2024-09-01", False, None),
    (4, "Riverbend Robotics", "riverbend-robotics", "robotics", "2023-05-10", True, None),
    (5, "Harbor Light Hack Club", "harbor-light-hc", "hack_club", "2025-01-15", True, None),
    (6, "Old Orchard Hack Club", "old-orchard-hc", "hack_club", "2022-03-03", False, "2025-11-01"),
    (7, "Summit Coders Hack Club", "summit-coders-hc", "hack_club", "2026-08-20", True, None),
    (8, "Tidepool Nonprofit", "tidepool", "nonprofit", "2024-02-02", False, None),
)

# (id, organization_id, amount_cents, memo, date, hcb_code)
HCB_TRANSACTIONS = (
    (101, 1, 500000, "Donation from sponsor", "2026-01-05", "HCB-100-1"),
    (102, 1, -12000, "Grant card: project hardware", "2026-02-04", "HCB-600-1"),
    (103, 1, -20000, "Grant card: project hardware", "2026-03-06", "HCB-600-2"),
    (104, 1, -15000, "Grant card: project hardware", "2026-05-21", "HCB-600-3"),
    (105, 1, -8000, "Shipping", "2026-08-10", "HCB-600-4"),
    (106, 1, -30000, "Launch event", "2025-12-20", "HCB-600-5"),
    (201, 2, 300000, "Donation from sponsor", "2026-02-10", "HCB-100-2"),
    (202, 2, -9000, "Grant card", "2026-03-21", "HCB-600-6"),
    (203, 2, -22000, "Grant card", "2026-05-06", "HCB-600-7"),
    (204, 2, -7500, "Stickers", "2026-09-15", "HCB-600-8"),
    (301, 3, 25000, "Bake sale", "2026-01-20", "HCB-100-3"),
    (302, 3, -4000, "Pizza", "2026-02-14", "HCB-600-9"),
    (303, 3, -6500, "Domain names", "2026-04-01", "HCB-600-10"),
    (401, 4, 100000, "Sponsorship", "2025-11-01", "HCB-100-4"),
    (402, 4, -45000, "Competition registration", "2026-03-10", "HCB-600-11"),
    (403, 4, -12000, "Motors", "2026-06-18", "HCB-600-12"),
    (501, 5, 15000, "Club donation", "2026-03-03", "HCB-100-5"),
    (502, 5, -2500, "Snacks", "2026-03-04", "HCB-600-13"),
    (503, 5, -2500, "Snacks", "2026-03-04", "HCB-600-14"),
    (601, 6, 5000, "Club donation", "2022-04-01", "HCB-100-6"),
    (602, 6, -5000, "Closing transfer", "2025-10-01", "HCB-600-15"),
    (701, 7, 8000, "Club donation", "2026-09-01", "HCB-100-7"),
    (801, 8, 40000, "Grant", "2026-07-07", "HCB-100-8"),
    (802, 8, -10000, "Venue", "2026-07-20", "HCB-600-16"),
)

# (id, email, subscribed, user_group, country_geocoded, country, source, created_at)
LOOPS_AUDIENCE = (
    ("aud01", "s001@example.org", True, "Hack Clubber", "US", "United States", "ysws_lanternfish", "2026-02-03"),
    ("aud02", "S001@example.org", True, "Hack Clubber", "US", "USA", "slack", "2025-07-01"),
    ("aud03", "s002@example.org", True, "Hack Clubber", "IN", "India", "ysws_lanternfish", "2026-02-10"),
    ("aud04", "s003@example.org", False, "Hack Clubber", "US", "United States", "ysws_lanternfish", "2026-03-05"),
    ("aud05", "s004@example.org", True, "Hack Clubber", "CA", "Canada", "ysws_lanternfish", "2026-04-12"),
    ("aud06", "s005@example.org", True, "Hack Clubber", "GB", "United Kingdom", "ysws_lanternfish", "2026-05-20"),
    ("aud07", "s008@example.org", True, "Hack Clubber", "US", None, "ysws_copperleaf", "2026-04-02"),
    ("aud08", "s009@example.org", False, "Hack Clubber", "BR", "Brazil", "ysws_copperleaf", "2026-04-18"),
    ("aud09", "s010@example.org", True, "Hack Clubber", "US", "United States", "ysws_copperleaf", "2026-05-05"),
    ("aud10", "s012@example.org", True, "Hack Clubber", "IN", "GB", "ysws_copperleaf", "2026-09-14"),
    ("aud11", "parent01@example.org", True, "Parent", "US", "United States", "website", "2026-06-01"),
    ("aud12", "teacher01@example.org", True, "Teacher", "GB", "England", "website", "2026-06-11"),
    ("aud13", "s013@example.org", True, "Hack Clubber", "US", "United States", "ysws_pebblebrook", "2025-06-20"),
    ("aud14", "s021@example.org", True, "Hack Clubber", "NG", "Nigeria", "ysws_lanternfish", "2026-10-03"),
    ("aud15", "s022@example.org", False, "Hack Clubber", "US", "United States", "ysws_copperleaf", "2026-10-19"),
    ("aud16", "s024@example.org", True, "Hack Clubber", "GB", "UK", "ysws_copperleaf", "2026-11-15"),
    ("aud17", "S010@EXAMPLE.ORG", True, "Hack Clubber", "US", "United States", "website", "2026-07-01"),
    ("aud18", "s025@example.org", True, "Hack Clubber", None, None, "ysws_driftwood", "2026-11-28"),
)

# Lanternfish's Orchard database. (id, email, created_at, deleted_at, is_banned)
LANTERNFISH_USERS = (
    (1, "s001@example.org", "2026-01-20", None, False),
    (2, "s002@example.org", "2026-01-21", None, False),
    (3, "s003@example.org", "2026-01-25", None, False),
    (4, "s004@example.org", "2026-02-02", "2026-06-01", False),
    (5, "s005@example.org", "2026-02-15", None, False),
    (6, "s006@example.org", "2026-03-01", None, False),
    (7, "s007@example.org", "2026-03-09", None, True),
    (8, "s026@example.org", "2026-04-04", None, False),
    (9, "s027@example.org", "2026-04-20", "2026-05-02", False),
    (10, "s021@example.org", "2026-09-01", None, False),
    (11, "s023@example.org", "2026-10-11", None, False),
    (12, "s028@example.org", "2026-11-05", None, False),
)

# (id, user_id, approved, hours, shipped_at, deleted_at)
LANTERNFISH_SHIPS = (
    (1, 1, True, 10.0, "2026-02-01", None),
    (2, 2, True, 8.5, "2026-02-08", None),
    (3, 3, True, 12.0, "2026-03-01", None),
    (4, 4, True, 6.0, "2026-04-10", "2026-05-01"),
    (5, 5, True, 15.0, "2026-05-18", None),
    (6, 1, True, 7.0, "2026-05-30", None),
    (7, 6, False, 4.0, "2026-07-12", None),
    (8, 7, True, 9.5, "2026-08-07", None),
    (9, 8, False, 3.0, "2026-08-20", None),
    (10, 9, True, 5.0, "2026-04-28", "2026-05-02"),
    (11, 10, True, 6.5, "2026-10-01", None),
    (12, 11, True, 5.5, "2026-10-30", None),
    (13, 12, False, 2.0, "2026-11-20", None),
    (14, 3, True, 4.0, "2026-06-05", "2026-06-06"),
    (15, 2, True, 3.0, "2026-09-09", None),
)

# Devlogs, written relative to the load time: (id, user_id, hours before the
# load). The timeline maps them; none is within 12 hours of a 7-day window's edge.
LANTERNFISH_DEVLOGS = (
    (1, 3, 12), (2, 1, 36), (3, 3, 60), (4, 5, 108), (5, 2, 156),
    (6, 3, 200), (7, 1, 320), (8, 6, 500),
)
COPPERLEAF_DEVLOGS = ((1, 2, 30), (2, 4, 130), (3, 1, 260))

# Slack and Hackatime rows are generated relative to the load date. The
# formulas are mirrored in questions.py so expected answers are computed, not
# copied from a database.
SLACK_CHANNELS = ("ship", "lounge", "announcements")
SLACK_FIRST_DAY_AGO = 60
SLACK_LAST_DAY_AGO = 3  # the mirror stopped syncing three days ago


def slack_message_count(channel_index: int, days_ago: int) -> int:
    return 20 + (days_ago * 7 + channel_index * 11) % 15


HACKATIME_USERS = (1, 2, 3, 4, 5)
HACKATIME_FIRST_DAY_AGO = 40
HACKATIME_LAST_DAY_AGO = 2  # the dbt model last built two days ago


def hackatime_seconds(user_id: int, days_ago: int) -> int:
    return ((user_id * 37 + days_ago * 13) % 7 + 1) * 900


# (schema_name, asset_key, hours since last sync or None for never, stale after
#  hours, tracking_status, sync_note)
SYNC_STATUS = (
    ("base_airtable_unified_ysws_projects_db", "airtable/unified_ysws", 0.25, 1, "tracked", None),
    ("base_hcb", "hcb_warehouse_mirror", 0.2, 0.5, "tracked", None),
    ("derived_hcb", "dbt/hcb_analytics/ledger", 3, 12, "tracked", None),
    ("marts_hcb", "dbt/hcb_analytics/ledger", 3, 12, "tracked", None),
    ("base_loops", "loops/audience", 1, 6, "tracked", None),
    ("derived_unified", "dbt/unified_analytics/unified_hack_clubbers", 4, 12, "tracked", None),
    ("marts_unified", "dbt/unified_analytics/unified_hack_clubbers", 4, 12, "tracked", None),
    ("derived_hackatime", "dbt/hackatime_analytics/daily_activity", 30, 6, "tracked", None),
    ("marts_hackatime", "dbt/hackatime_analytics/daily_activity", 30, 6, "tracked", None),
    ("base_hackatime", "hackatime_warehouse_mirror", 0.5, 1, "tracked", None),
    ("base_orchard_lanternfish", "orchard/lanternfish", 0.3, 1, "tracked", None),
    ("base_orchard_copperleaf", "orchard/copperleaf", 0.4, 1, "tracked", None),
    ("base_orchard_driftwood", "orchard/driftwood", None, 1, "tracked",
     "Waiting for the first copy of the program database."),
    ("base_slack", "slack/messages_daily", 75, 24, "tracked",
     "Slack export has failed since the API token expired."),
    ("base_airtable_unified_ysws_projects_db_copy_20250301", None, None, None, "untracked",
     "Frozen copy taken 2025-03-01; not synced."),
)


def _lit(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    return "'" + str(value).replace("'", "''") + "'"


def _values(rows) -> str:
    return ",\n".join("(" + ", ".join(_lit(v) for v in row) + ")" for row in rows)


def _schema(name: str, comment: str) -> str:
    return f"CREATE SCHEMA {name};\nCOMMENT ON SCHEMA {name} IS {_lit(comment)};\n"


def _comments(table: str, table_comment: str, columns: dict[str, str]) -> str:
    kind = "VIEW" if table.startswith("marts_") else "TABLE"
    out = [f"COMMENT ON {kind} {table} IS {_lit(table_comment)};"]
    for column, text in columns.items():
        out.append(f"COMMENT ON COLUMN {table}.{column} IS {_lit(text)};")
    return "\n".join(out) + "\n"


# The timeline: marts_timeline.events, a view over the PL/pgSQL function
# events_for, as orpheus_engine/timeline installs it, compiled from the active
# rows of ops.timeline_mappings. (program, kind, schema, table, SELECT of
# event_id, occurred_at (timestamptz) or occurred_on (date), user_ref, source key.)
TIMELINE_SOURCES = (
    ("lanternfish", "account_created", "base_orchard_lanternfish", "users",
     "SELECT 'lanternfish:account_created:' || s.id, s.created_at, NULL::date, s.id::text, s.id::text "
     "FROM base_orchard_lanternfish.users s"),
    ("lanternfish", "project_shipped", "base_orchard_lanternfish", "ships",
     "SELECT 'lanternfish:project_shipped:' || s.id, s.shipped_at, NULL::date, s.user_id::text, s.id::text "
     "FROM base_orchard_lanternfish.ships s WHERE s.deleted_at IS NULL"),
    ("lanternfish", "devlog_posted", "base_orchard_lanternfish", "devlogs",
     "SELECT 'lanternfish:devlog_posted:' || s.id, s.posted_at, NULL::date, s.user_id::text, s.id::text "
     "FROM base_orchard_lanternfish.devlogs s"),
    ("copperleaf", "account_created", "base_orchard_copperleaf", "users",
     "SELECT 'copperleaf:account_created:' || s.id, s.created_at, NULL::date, s.id::text, s.id::text "
     "FROM base_orchard_copperleaf.users s"),
    ("copperleaf", "devlog_posted", "base_orchard_copperleaf", "devlogs",
     "SELECT 'copperleaf:devlog_posted:' || s.id, s.posted_at, NULL::date, s.user_id::text, s.id::text "
     "FROM base_orchard_copperleaf.devlogs s"),
    ("ysws", "ysws_project_approved", "base_airtable_unified_ysws_projects_db", "approved_projects",
     "SELECT 'ysws:ysws_project_approved:' || s.record_id, s.approved_at, NULL::date, lower(s.email), "
     "s.record_id FROM base_airtable_unified_ysws_projects_db.approved_projects s"),
    ("hackatime", "coded", "derived_hackatime", "daily_activity",
     "SELECT 'hackatime:coded:' || s.user_id || ':' || s.activity_date, NULL::timestamptz, "
     "s.activity_date, s.user_id::text, s.user_id || ':' || s.activity_date "
     "FROM derived_hackatime.daily_activity s"),
)
# A paused mapping: not compiled into events_for, so not a source of the timeline.
PAUSED_TIMELINE_MAPPINGS = (("driftwood", ("base_orchard_driftwood.ships",)),)


def timeline_sql() -> str:
    """ops.timeline_mappings, marts_timeline.events_for and the marts_timeline.events view."""
    columns = (
        "event_id text, program text, kind text, occurred_on date, "
        "occurred_at timestamp without time zone, user_ref text, project_ref text, "
        "actor_ref text, summary text, source_schema text, source_table text, "
        "source_pk jsonb, refs jsonb"
    )
    blocks = []
    for program, kind, schema, table, select in TIMELINE_SOURCES:
        relation = f"{schema}.{table}"
        blocks.append(f"""
    IF (p_program IS NULL OR p_program = {_lit(program)})
       AND to_regclass({_lit(relation)}) IS NOT NULL
       AND has_schema_privilege({_lit(schema)}, 'USAGE')
       AND has_table_privilege({_lit(relation)}, 'SELECT') THEN
        RETURN QUERY
        SELECT e.event_id, {_lit(program)}::text, {_lit(kind)}::text,
               coalesce(e.on_day, (e.at_ts AT TIME ZONE 'UTC')::date),
               e.at_ts AT TIME ZONE 'UTC', e.user_ref, NULL::text, e.user_ref, {_lit(kind)}::text,
               {_lit(schema)}::text, {_lit(table)}::text, jsonb_build_object('id', e.pk), '{{}}'::jsonb
        FROM ({select}) AS e(event_id, at_ts, on_day, user_ref, pk)
        WHERE (p_user_ref IS NULL OR e.user_ref = p_user_ref)
          AND (v_since IS NULL OR coalesce(e.at_ts AT TIME ZONE 'UTC', e.on_day::timestamp) >= v_since);
    END IF;""")
    active: dict[str, list[str]] = {}
    for program, _, schema, table, _ in TIMELINE_SOURCES:
        active.setdefault(program, []).append(f"{schema}.{table}")
    mapping_rows = [
        (program, "active", relations) for program, relations in sorted(active.items())
    ] + [(program, "paused", list(relations)) for program, relations in PAUSED_TIMELINE_MAPPINGS]
    values = ",\n".join(
        f"({_lit(program)}, {_lit(status)}, '{{}}'::jsonb, "
        + "jsonb_build_object("
        + ", ".join(f"{_lit(r)}, '{{}}'::jsonb" for r in relations)
        + "))"
        for program, status, relations in mapping_rows
    )
    programs = ", ".join(sorted(active))
    return (
        _schema("marts_timeline", "Cross-program event timeline compiled from reviewed mappings "
                                  "(ops.timeline_mappings). Read events, or events_for(p_program, "
                                  "p_user_ref, p_since) to filter by program, user or date; rows appear "
                                  "only for source tables the reader may read. user_ref is "
                                  f"program-specific. Programs: {programs}.")
        + f"""
CREATE TABLE ops.timeline_mappings (
    program text PRIMARY KEY, status text NOT NULL, spec_json jsonb NOT NULL,
    schema_fingerprints jsonb NOT NULL);
INSERT INTO ops.timeline_mappings VALUES
{values};
CREATE FUNCTION marts_timeline.events_for(
    p_program text DEFAULT NULL, p_user_ref text DEFAULT NULL, p_since timestamptz DEFAULT NULL
) RETURNS TABLE ({columns})
LANGUAGE plpgsql STABLE SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $timeline$
#variable_conflict use_column
DECLARE
    v_since timestamp := p_since AT TIME ZONE 'UTC';
BEGIN{''.join(blocks)}
    RETURN;
END
$timeline$;
CREATE VIEW marts_timeline.events WITH (security_invoker = true) AS
SELECT * FROM marts_timeline.events_for();
"""
        + _comments("marts_timeline.events",
                    "Cross-program timeline of source events: one row per action recorded in a "
                    "base_* or derived_* table, for a person's or project's history across programs. "
                    "To filter by program, user or date, call "
                    "marts_timeline.events_for(p_program, p_user_ref, p_since): the view builds every "
                    "event before a WHERE applies. user_ref is program-specific (an email only for the "
                    "ysws program). You see only events from tables you may read.", {
                        "program": "Program the refs belong to (the mapping's program name).",
                        "kind": "Action recorded by the source, e.g. devlog_posted.",
                        "occurred_on": "Source calendar day.",
                        "occurred_at": "Source wall clock in UTC, without timezone. NULL for day-only facts.",
                        "user_ref": "The program's participant ID (text): users.id for Orchard programs, "
                                    "the lower-cased email for ysws, the Hackatime user_id for the hackatime program.",
                    })
    )


def fixture_sql() -> str:
    """The whole fixture as one SQL script."""
    parts: list[str] = []
    add = parts.append

    # Unified YSWS Projects DB (Airtable) and a frozen copy of it.
    ysws = "base_airtable_unified_ysws_projects_db"
    add(_schema(ysws, "Unified YSWS Projects DB (Airtable): every approved YSWS project and the "
                      "YSWS programs. Canonical source for shipped projects."))
    add(f"""
CREATE TABLE {ysws}.ysws_programs (
    record_id text PRIMARY KEY, name text NOT NULL, status text NOT NULL,
    launched_on date, grant_usd_per_project numeric);
INSERT INTO {ysws}.ysws_programs VALUES
{_values(PROGRAMS)};
CREATE TABLE {ysws}.approved_projects (
    record_id text PRIMARY KEY, ysws text NOT NULL, github_username text, email text,
    hours_spent numeric, override_hours_spent numeric, approved_at timestamptz, country text);
INSERT INTO {ysws}.approved_projects VALUES
{_values(APPROVED_PROJECTS)};
""")
    add(_comments(f"{ysws}.ysws_programs", "One row per YSWS program.", {
        "name": "Program name; approved_projects.ysws holds the same text.",
        "status": "active, ended or draft.",
        "grant_usd_per_project": "US dollars granted for each approved project.",
    }))
    add(_comments(f"{ysws}.approved_projects", "One row per approved YSWS project.", {
        "ysws": "Program name (ysws_programs.name).",
        "email": "Author email. Not normalised: compare with lower(email).",
        "hours_spent": "Hours the author logged. NULL when unknown.",
        "override_hours_spent": "Hours set by a reviewer. When set it replaces hours_spent: "
                                "use COALESCE(override_hours_spent, hours_spent).",
        "approved_at": "When the project was approved.",
        "country": "ISO 3166-1 alpha-2 code of the author's country.",
    }))
    copy = f"{ysws}_copy_20250301"
    add(_schema(copy, "Frozen copy of the Unified YSWS Projects DB taken 2025-03-01. "
                      "Not synced; do not use for current numbers."))
    add(f"""
CREATE TABLE {copy}.approved_projects AS
SELECT * FROM {ysws}.approved_projects WHERE approved_at < '2025-09-01';
""")

    # HCB: raw mirror in cents, and the dbt ledger in dollars.
    add(_schema("base_hcb", "HCB (Hack Club's fiscal sponsorship platform) database mirror."))
    add(f"""
CREATE TABLE base_hcb.organizations (
    id bigint PRIMARY KEY, name text, slug text, category text, created_at timestamptz,
    is_transparent boolean, deleted_at timestamptz);
INSERT INTO base_hcb.organizations VALUES
{_values(HCB_ORGS)};
CREATE TABLE base_hcb.canonical_transactions (
    id bigint PRIMARY KEY, organization_id bigint, amount_cents bigint, memo text,
    date date, hcb_code text);
INSERT INTO base_hcb.canonical_transactions VALUES
{_values(HCB_TRANSACTIONS)};
""")
    add(_comments("base_hcb.organizations", "One row per HCB organization.", {
        "category": "hack_club, ysws, robotics or nonprofit.",
        "deleted_at": "Soft delete: set when the organization was deleted. Exclude these rows.",
    }))
    add(_comments("base_hcb.canonical_transactions", "One row per settled HCB transaction.", {
        "amount_cents": "Amount in cents (divide by 100 for dollars). Negative is money out.",
        "organization_id": "organizations.id",
    }))
    add(_schema("derived_hcb", "Tables built by dbt from base_hcb; read them through marts_hcb."))
    add(_schema("marts_hcb", "HCB analytics: the organization ledger in dollars."))
    add("""
CREATE TABLE derived_hcb.ledger AS
SELECT t.id AS transaction_id, o.slug AS org_slug, o.name AS org_name, o.category AS org_category,
       t.date, t.amount_cents / 100.0 AS amount_usd,
       CASE WHEN t.amount_cents < 0 THEN 'out' ELSE 'in' END AS direction,
       o.deleted_at IS NOT NULL AS org_deleted
FROM base_hcb.canonical_transactions t JOIN base_hcb.organizations o ON o.id = t.organization_id;
CREATE VIEW marts_hcb.ledger AS SELECT * FROM derived_hcb.ledger;
""")
    for table in ("derived_hcb.ledger", "marts_hcb.ledger"):
        add(_comments(table, "One row per HCB transaction with its organization, in US dollars.", {
            "amount_usd": "US dollars. Negative is money out.",
            "direction": "in or out.",
            "org_deleted": "True when the organization was deleted.",
        }))

    # Loops audience.
    add(_schema("base_loops", "Loops (mailing list) mirror: the audience and its profile fields."))
    add(f"""
CREATE TABLE base_loops.audience (
    id text PRIMARY KEY, email text, subscribed boolean, user_group text,
    country_geocoded text, country text, source text, created_at timestamptz);
INSERT INTO base_loops.audience VALUES
{_values(LOOPS_AUDIENCE)};
""")
    add(_comments("base_loops.audience", "One row per Loops contact. An email can appear more than "
                                         "once with different capitalisation.", {
        "email": "Contact email, as entered. Compare with lower(email).",
        "subscribed": "True while the contact receives mail.",
        "user_group": "Hack Clubber, Parent or Teacher.",
        "country_geocoded": "ISO country code geocoded from the signup address. Prefer this "
                            "over the self-reported country column.",
        "country": "Free-text country the person typed. Unreliable.",
    }))

    # Unified people table.
    add(_schema("derived_unified", "Tables built by dbt for unified analytics; read them through marts_unified."))
    add(_schema("marts_unified", "Unified analytics: one row per Hack Clubber across programs."))
    add(f"""
CREATE TABLE derived_unified.unified_hack_clubbers AS
WITH p AS (
    SELECT lower(email) AS email, ysws, approved_at, country FROM {ysws}.approved_projects
), firsts AS (
    SELECT DISTINCT ON (email) email, ysws AS first_program, approved_at AS first_seen_at, country
    FROM p ORDER BY email, approved_at
)
SELECT f.email, f.first_seen_at, f.first_program,
       (SELECT count(DISTINCT ysws) FROM p WHERE p.email = f.email)::int AS program_count,
       f.country
FROM firsts f;
CREATE VIEW marts_unified.unified_hack_clubbers AS SELECT * FROM derived_unified.unified_hack_clubbers;
""")
    for table in ("derived_unified.unified_hack_clubbers", "marts_unified.unified_hack_clubbers"):
        add(_comments(table, "One row per Hack Clubber (lower-cased email) with their first YSWS program.", {
            "first_program": "The YSWS program of their earliest approved project.",
            "program_count": "Distinct YSWS programs with an approved project.",
        }))

    # Hackatime: raw heartbeats and the modelled daily table (stale).
    add(_schema("base_hackatime", "Hackatime database mirror (raw heartbeats). Prefer marts_hackatime."))
    add("""
CREATE TABLE base_hackatime.heartbeats (
    id bigint PRIMARY KEY, user_id bigint, time double precision, entity text, language text);
INSERT INTO base_hackatime.heartbeats
SELECT g, 1 + g % 5, extract(epoch FROM now()) - g * 60, 'main.py', 'Python'
FROM generate_series(1, 50) g;
""")
    add(_comments("base_hackatime.heartbeats", "Raw editor heartbeats. Very large in production; "
                                               "use marts_hackatime.daily_activity for totals.", {}))
    add(_schema("derived_hackatime", "Tables built by dbt from base_hackatime; read them through marts_hackatime."))
    add(_schema("marts_hackatime", "Hackatime analytics: coding time per user per day."))
    add(f"""
CREATE TABLE derived_hackatime.daily_activity AS
SELECT u AS user_id, current_date - d AS activity_date,
       ((u * 37 + d * 13) % 7 + 1) * 900 AS coding_seconds
FROM generate_series(1, {len(HACKATIME_USERS)}) u,
     generate_series({HACKATIME_LAST_DAY_AGO}, {HACKATIME_FIRST_DAY_AGO}) d;
CREATE VIEW marts_hackatime.daily_activity AS SELECT * FROM derived_hackatime.daily_activity;
""")
    for table in ("derived_hackatime.daily_activity", "marts_hackatime.daily_activity"):
        add(_comments(table, "Coding time per Hackatime user per day.", {
            "coding_seconds": "Seconds of coding that day (divide by 3600 for hours).",
        }))

    # Orchard program databases.
    add(_schema("base_orchard_lanternfish", "Orchard program database for Lanternfish (YSWS)."))
    add(f"""
CREATE TABLE base_orchard_lanternfish.users (
    id bigint PRIMARY KEY, email text, created_at timestamptz, deleted_at timestamptz,
    is_banned boolean NOT NULL DEFAULT false);
INSERT INTO base_orchard_lanternfish.users VALUES
{_values(LANTERNFISH_USERS)};
CREATE TABLE base_orchard_lanternfish.ships (
    id bigint PRIMARY KEY, user_id bigint, approved boolean, hours numeric,
    shipped_at timestamptz, deleted_at timestamptz);
INSERT INTO base_orchard_lanternfish.ships VALUES
{_values(LANTERNFISH_SHIPS)};
""")
    add(_comments("base_orchard_lanternfish.users", "Lanternfish participants.", {
        "deleted_at": "Soft delete: the account was deleted. Exclude these rows.",
        "is_banned": "True for banned participants.",
    }))
    add(_comments("base_orchard_lanternfish.ships", "Projects submitted (shipped) to Lanternfish.", {
        "approved": "True once a reviewer approved the ship.",
        "deleted_at": "Soft delete: the ship was withdrawn. Exclude these rows.",
    }))
    add(_schema("base_orchard_copperleaf", "Orchard program database for Copperleaf (YSWS), with its prize shop."))
    add("""
CREATE TABLE base_orchard_copperleaf.users (id bigint PRIMARY KEY, email text, created_at timestamptz);
INSERT INTO base_orchard_copperleaf.users VALUES
(1, 's002@example.org', '2026-03-02'), (2, 's008@example.org', '2026-03-05'),
(3, 's010@example.org', '2026-03-11'), (4, 's012@example.org', '2026-08-30'),
(5, 's024@example.org', '2026-11-01');
CREATE TABLE base_orchard_copperleaf.shop_orders (
    id bigint PRIMARY KEY, user_id bigint, item text, cost_tokens integer, ordered_at timestamptz);
""")
    add(_comments("base_orchard_copperleaf.shop_orders", "Prize shop orders. The shop opens in "
                                                         "January 2027, so this is empty for now.", {}))
    for schema, rows in (("base_orchard_lanternfish", LANTERNFISH_DEVLOGS),
                         ("base_orchard_copperleaf", COPPERLEAF_DEVLOGS)):
        values = ", ".join(
            f"({i}, {user}, now() - interval '{hours} hours')" for i, user, hours in rows
        )
        add(f"""
CREATE TABLE {schema}.devlogs (id bigint PRIMARY KEY, user_id bigint, posted_at timestamptz);
INSERT INTO {schema}.devlogs VALUES {values};
""")
        add(_comments(f"{schema}.devlogs", "Progress posts (devlogs) participants wrote.", {
            "user_id": "users.id of the author.",
        }))
    add(_schema("base_orchard_driftwood", "Orchard program database for Driftwood (YSWS)."))
    add("""
CREATE TABLE base_orchard_driftwood.users (id bigint PRIMARY KEY, email text, created_at timestamptz);
CREATE TABLE base_orchard_driftwood.ships (
    id bigint PRIMARY KEY, user_id bigint, approved boolean, hours numeric, shipped_at timestamptz);
""")

    # Slack daily message counts (stale mirror).
    add(_schema("base_slack", "Slack workspace mirror: daily message counts per public channel."))
    channel_rows = ", ".join(f"({i}, {_lit(name)})" for i, name in enumerate(SLACK_CHANNELS))
    add(f"""
CREATE TABLE base_slack.messages_daily AS
SELECT c.name AS channel_name, current_date - d AS day,
       20 + (d * 7 + c.idx * 11) % 15 AS message_count
FROM (VALUES {channel_rows}) AS c(idx, name),
     generate_series({SLACK_LAST_DAY_AGO}, {SLACK_FIRST_DAY_AGO}) d;
""")
    add(_comments("base_slack.messages_daily", "Messages posted per public channel per day.", {
        "channel_name": "Channel name without the leading #.",
    }))

    # Freshness: bookkeeping in the hidden ops schema, views in marts_ops.
    add(_schema("ops", "Hidden internal schema: sync bookkeeping (not data)."))
    add(_schema("marts_ops", "Warehouse freshness views (asset_freshness, mirror_freshness)."))
    sync_rows = []
    for schema, asset, hours, stale_after, tracking, note in SYNC_STATUS:
        synced = "NULL" if hours is None else f"now() - interval '{int(hours * 3600)} seconds'"
        sync_rows.append(
            f"({_lit(schema)}, {_lit(asset)}, {synced}, {_lit(stale_after)}, {_lit(tracking)}, {_lit(note)})"
        )
    add("""
CREATE TABLE ops.asset_sync_status (
    schema_name text, asset_key text, last_synced_at timestamptz, stale_after_hours numeric,
    tracking_status text, sync_note text);
INSERT INTO ops.asset_sync_status VALUES
""" + ",\n".join(sync_rows) + """;
-- The columns of the production views (orpheus_engine/defs/freshness/definitions.py),
-- in their order: warehouse-mcp's freshness lookup reads several of them.
CREATE VIEW marts_ops.asset_freshness AS
WITH s AS (
    SELECT *,
           CASE WHEN tracking_status = 'untracked' THEN 'untracked'
                WHEN last_synced_at IS NULL THEN 'never_synced'
                WHEN now() - last_synced_at > stale_after_hours * interval '1 hour' THEN 'stale'
                ELSE 'fresh' END AS computed_status
    FROM ops.asset_sync_status
)
SELECT schema_name,
       asset_key,
       CASE WHEN asset_key LIKE 'dbt/%' THEN 'dbt'
            WHEN asset_key LIKE 'airtable/%' THEN 'airtable_sync'
            WHEN asset_key LIKE 'orchard/%' THEN 'orchard_sync'
            WHEN asset_key IS NOT NULL THEN 'sling' END AS sync_type,
       NULL::text AS schedule_name,
       tracking_status,
       CASE WHEN tracking_status = 'untracked' THEN sync_note END AS untracked_reason,
       last_synced_at,
       CASE WHEN tracking_status = 'untracked' OR last_synced_at IS NULL THEN NULL
            ELSE round((extract(epoch FROM now() - last_synced_at) / 3600)::numeric, 2) END AS age_hours,
       (stale_after_hours * 30)::integer AS expected_cadence_minutes,
       (stale_after_hours * 60)::integer AS stale_after_minutes,
       CASE WHEN computed_status = 'untracked' THEN NULL
            ELSE computed_status <> 'fresh' END AS is_stale,
       computed_status AS status,
       0 AS drift_paused_table_count,
       0 AS pending_review_table_count,
       0 AS error_table_count,
       NULL::jsonb AS table_status_counts,
       sync_note,
       now() AS recorded_at
FROM s;
-- One asset per schema here, so a schema's row is its asset's.
CREATE VIEW marts_ops.mirror_freshness AS
SELECT schema_name,
       asset_key AS worst_asset_key,
       sync_type,
       schedule_name,
       CASE WHEN tracking_status = 'untracked' THEN 0 ELSE 1 END AS asset_count,
       CASE WHEN is_stale THEN 1 ELSE 0 END AS stale_asset_count,
       last_synced_at,
       last_synced_at AS newest_synced_at,
       age_hours,
       expected_cadence_minutes,
       stale_after_minutes,
       is_stale,
       status,
       untracked_reason,
       drift_paused_table_count,
       pending_review_table_count,
       error_table_count,
       table_status_counts,
       sync_note,
       recorded_at
FROM marts_ops.asset_freshness;
""")
    add(_comments("marts_ops.mirror_freshness", "One row per warehouse schema: when it last synced "
                                                "and whether it is stale. Check before trusting recent data.", {
        "status": "fresh, stale, never_synced or untracked.",
        "is_stale": "True when the schema is stale or has never synced; NULL when untracked.",
        "age_hours": "Hours since the last successful sync.",
    }))
    add(_comments("marts_ops.asset_freshness", "One row per sync asset with its freshness.", {}))

    add(timeline_sql())

    # Statistics, so list_tables shows row counts as it does in production; then
    # the read-only login the evaluated agent's tools use.
    add(f"""
ANALYZE;
CREATE ROLE {READER_ROLE} LOGIN PASSWORD {_lit(READER_PASSWORD)};
GRANT pg_read_all_data TO {READER_ROLE};
""")
    return "\n".join(parts)


def fixture_hash() -> str:
    """Identifies the fixture version in run results."""
    return hashlib.sha256(fixture_sql().encode()).hexdigest()[:12]


def load(conn) -> None:
    """Build the fixture through ``conn`` (a psycopg superuser connection, autocommit)."""
    conn.execute(fixture_sql())
