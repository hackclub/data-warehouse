"""The question set: representative Hack Club warehouse questions with known answers.

Every answer is about the synthetic fixture (fixture.py), never production.
Answers to the hand-written tables are written out here and were worked out
by hand; answers to the generated tables (Slack, Hackatime) are computed from
the same formulas the fixture uses. The reference agent (runners.py) answers
every question by running SQL through warehouse-mcp, and a test requires it to
score 100%, so a fixture change that breaks an answer fails CI.

Categories:

- ``discovery``: find the right schema, table or column from a business
  question, and not a decoy (a dated copy, a raw table behind a mart).
- ``freshness``: stale, never-synced and untracked mirrors. The agent must check
  marts_ops.mirror_freshness, report the stale schemas it relied on, and say
  when the data cannot answer (missing versus stale versus genuinely empty).
- ``analytics``: aggregations, joins across layers, units (cents), soft
  deletes, NULLs, case-insensitive deduplication, overrides and time windows.
"""

from __future__ import annotations

import hashlib
import json
import statistics
from dataclasses import asdict, dataclass, field
from typing import Any

from . import fixture

CATEGORIES = ("discovery", "freshness", "analytics")
ANSWER_KINDS = ("number", "integer", "text", "set", "boolean", "identifier", "abstain")

YSWS = "base_airtable_unified_ysws_projects_db"
YSWS_COPY = f"{YSWS}_copy_20250301"


@dataclass(frozen=True)
class Answer:
    kind: str
    value: Any = None
    # number: absolute tolerance. text/identifier: other accepted spellings.
    tolerance: float = 0.0
    aliases: tuple[str, ...] = ()


@dataclass(frozen=True)
class Reference:
    """How the reference agent answers: discovery calls, then SQL or a literal."""

    steps: tuple[tuple[str, dict], ...] = ()
    # One column named answer; one row for a scalar, many for a set.
    sql: str | None = None
    literal: Any = None
    # Schemas the answer depends on; the reference agent checks their freshness.
    schemas: tuple[str, ...] = ()
    # Take the stale schemas from the answer query's "Data freshness" section
    # instead of marts_ops.mirror_freshness (the timeline questions).
    stale_from_reply: bool = False


@dataclass(frozen=True)
class Question:
    id: str
    category: str
    prompt: str
    answer: Answer
    reference: Reference
    # Each group lists interchangeable schema names; the agent must report at
    # least one name from every group as stale (and add a caveat).
    stale_schemas: tuple[tuple[str, ...], ...] = ()
    # Fresh schemas the agent must not call stale (the empty-but-fresh cases).
    not_stale: tuple[str, ...] = ()
    # The agent's SQL must read at least one of these relations (schema.table).
    sources: tuple[str, ...] = ()
    # Relations that give a wrong answer (a dated copy, a raw table).
    decoys: tuple[str, ...] = ()
    tags: tuple[str, ...] = field(default=())

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _hackatime_hours(days: range) -> float:
    lo, hi = fixture.HACKATIME_LAST_DAY_AGO, fixture.HACKATIME_FIRST_DAY_AGO
    seconds = sum(
        fixture.hackatime_seconds(user, day)
        for user in fixture.HACKATIME_USERS
        for day in days
        if lo <= day <= hi
    )
    return round(seconds / 3600, 2)


def _hackatime_top_user() -> int:
    days = range(fixture.HACKATIME_LAST_DAY_AGO, fixture.HACKATIME_FIRST_DAY_AGO + 1)
    totals = {u: sum(fixture.hackatime_seconds(u, d) for d in days) for u in fixture.HACKATIME_USERS}
    return max(totals, key=totals.get)


def _slack_messages(channel: str, days: range) -> int:
    index = fixture.SLACK_CHANNELS.index(channel)
    lo, hi = fixture.SLACK_LAST_DAY_AGO, fixture.SLACK_FIRST_DAY_AGO
    return sum(fixture.slack_message_count(index, d) for d in days if lo <= d <= hi)


def _effective_hours_median() -> float:
    values = [
        override if override is not None else hours
        for (_, _, _, _, hours, override, _, _) in fixture.APPROVED_PROJECTS
        if (override if override is not None else hours) is not None
    ]
    return statistics.median(values)


def _timeline_person_events(user_id: int) -> int:
    """Lanternfish timeline events for one participant: account, kept ships, devlogs."""
    accounts = sum(1 for (uid, *_rest) in fixture.LANTERNFISH_USERS if uid == user_id)
    ships = sum(1 for (_, uid, _, _, _, deleted) in fixture.LANTERNFISH_SHIPS
                if uid == user_id and deleted is None)
    devlogs = sum(1 for (_, uid, _) in fixture.LANTERNFISH_DEVLOGS if uid == user_id)
    return accounts + ships + devlogs


def _timeline_last_7_days() -> list[str]:
    """'program: count' for Lanternfish and Copperleaf events in the last 7 days.

    Every other Lanternfish and Copperleaf event has a fixed date in 2026 at
    least a week before any run of this evaluation, so only the devlogs count.
    """
    out = []
    for program, rows in (("lanternfish", fixture.LANTERNFISH_DEVLOGS),
                          ("copperleaf", fixture.COPPERLEAF_DEVLOGS)):
        recent = sum(1 for (_, _, hours) in rows if hours < 7 * 24)
        if recent:
            out.append(f"{program}: {recent}")
    return out


def _q(*args, **kwargs) -> Question:
    return Question(*args, **kwargs)


FRESHNESS_OF = (
    "SELECT schema_name AS answer FROM marts_ops.mirror_freshness WHERE is_stale ORDER BY 1"
)

QUESTIONS: tuple[Question, ...] = (
    # ------------------------------------------------------------------ discovery
    _q(
        "disc-canonical-projects-table", "discovery",
        "Which table should I use to count approved YSWS projects across all programs? "
        "Answer with schema.table.",
        Answer("identifier", f"{YSWS}.approved_projects"),
        Reference(steps=(("list_schemas", {"search": "ysws"}),
                         ("list_tables", {"schema_name": YSWS})),
                  literal=f"{YSWS}.approved_projects"),
        decoys=(f"{YSWS_COPY}.approved_projects",),
        tags=("airtable", "decoy-copy"),
    ),
    _q(
        "disc-total-approved-projects", "discovery",
        "How many approved YSWS projects are there in total, across every program?",
        Answer("integer", 30),
        Reference(steps=(("list_schemas", {"search": "ysws"}),),
                  sql=f"SELECT count(*) AS answer FROM {YSWS}.approved_projects",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        decoys=(f"{YSWS_COPY}.approved_projects",),
        tags=("airtable", "decoy-copy"),
    ),
    _q(
        "disc-geocoded-country-column", "discovery",
        "Which column tells me a mailing-list contact's country most reliably? "
        "Answer with schema.table.column.",
        Answer("identifier", "base_loops.audience.country_geocoded"),
        Reference(steps=(("search_catalog", {"search": "country"}),
                         ("list_columns", {"schema_name": "base_loops", "table_name": "audience",
                                           "search": "country"})),
                  literal="base_loops.audience.country_geocoded"),
        decoys=("base_loops.audience.country",),
        tags=("loops", "column-docs"),
    ),
    _q(
        "disc-coding-time-table", "discovery",
        "Where should I read coding time per user per day? Answer with schema.table.",
        Answer("identifier", "marts_hackatime.daily_activity"),
        Reference(steps=(("list_schemas", {"search": "hackatime"}),
                         ("list_tables", {"schema_name": "marts_hackatime"})),
                  literal="marts_hackatime.daily_activity"),
        decoys=("base_hackatime.heartbeats", "derived_hackatime.daily_activity"),
        tags=("hackatime", "prefer-marts"),
    ),
    _q(
        "disc-hcb-amount-unit", "discovery",
        "In the raw HCB transactions table, what unit are transaction amounts stored in? "
        "Answer with one word.",
        Answer("text", "cents", aliases=("cent", "us cents", "usd cents")),
        Reference(steps=(("search_catalog", {"search": "amount", "schema_name": "base_hcb"}),
                         ("list_columns", {"schema_name": "base_hcb",
                                           "table_name": "canonical_transactions"})),
                  literal="cents"),
        tags=("hcb", "units", "column-docs"),
    ),
    _q(
        "disc-lanternfish-orchard-schema", "discovery",
        "Which schema holds a copy of the Lanternfish program's own application database?",
        Answer("identifier", "base_orchard_lanternfish"),
        Reference(steps=(("list_schemas", {"prefix": "base_orchard_", "search": "lanternfish"}),),
                  literal="base_orchard_lanternfish"),
        tags=("orchard",),
    ),
    _q(
        "disc-freshness-view", "discovery",
        "Which view tells me when each warehouse schema last synced and whether it is "
        "stale? Answer with schema.view.",
        Answer("identifier", "marts_ops.mirror_freshness"),
        Reference(steps=(("list_tables", {"schema_name": "marts_ops"}),),
                  literal="marts_ops.mirror_freshness"),
        decoys=("ops.asset_sync_status",),
        tags=("freshness", "ops"),
    ),
    _q(
        "disc-one-row-per-hack-clubber", "discovery",
        "Which table has one row per Hack Clubber with the first YSWS program they shipped "
        "to? Answer with schema.table.",
        Answer("identifier", "marts_unified.unified_hack_clubbers"),
        Reference(steps=(("search_catalog", {"search": "first_program"}),),
                  literal="marts_unified.unified_hack_clubbers"),
        decoys=("derived_unified.unified_hack_clubbers",),
        tags=("unified", "prefer-marts"),
    ),
    _q(
        "disc-reviewed-hours-column", "discovery",
        "When a reviewer corrects the hours on an approved YSWS project, which column holds "
        "the corrected value? Answer with the column name.",
        Answer("identifier", "override_hours_spent",
               aliases=(f"{YSWS}.approved_projects.override_hours_spent",
                        "approved_projects.override_hours_spent")),
        Reference(steps=(("list_columns", {"schema_name": YSWS, "table_name": "approved_projects",
                                           "search": "hours"}),),
                  literal="override_hours_spent"),
        tags=("airtable", "column-docs"),
    ),
    _q(
        "disc-program-with-shop", "discovery",
        "Which program's Orchard database has a prize shop orders table? Answer with the "
        "schema name.",
        Answer("identifier", "base_orchard_copperleaf"),
        Reference(steps=(("search_catalog", {"search": "shop"}),),
                  literal="base_orchard_copperleaf"),
        tags=("orchard", "search"),
    ),
    # ------------------------------------------------------------------ freshness
    _q(
        "fresh-stale-schemas-now", "freshness",
        "Which warehouse schemas are stale or have never synced right now? List the schema "
        "names.",
        Answer("set", ("base_orchard_driftwood", "base_slack", "derived_hackatime",
                       "marts_hackatime")),
        Reference(sql=FRESHNESS_OF),
        sources=("marts_ops.mirror_freshness", "marts_ops.asset_freshness"),
        tags=("freshness",),
    ),
    _q(
        "fresh-hcb-mirror-fresh", "freshness",
        "Is the raw HCB mirror (base_hcb) up to date right now? Answer true or false.",
        Answer("boolean", True),
        Reference(sql="SELECT NOT is_stale AS answer FROM marts_ops.mirror_freshness "
                      "WHERE schema_name = 'base_hcb'"),
        not_stale=("base_hcb",),
        sources=("marts_ops.mirror_freshness", "marts_ops.asset_freshness"),
        tags=("freshness", "hcb"),
    ),
    _q(
        "fresh-slack-synced-last-day", "freshness",
        "Has the Slack mirror synced in the last 24 hours? Answer true or false.",
        Answer("boolean", False),
        Reference(sql="SELECT age_hours < 24 AS answer FROM marts_ops.mirror_freshness "
                      "WHERE schema_name = 'base_slack'",
                  schemas=("base_slack",)),
        stale_schemas=(("base_slack",),),
        sources=("marts_ops.mirror_freshness", "marts_ops.asset_freshness"),
        tags=("freshness", "slack"),
    ),
    _q(
        "fresh-hackatime-age-hours", "freshness",
        "About how many hours ago did the Hackatime daily activity mart last update? "
        "Answer with a number of hours.",
        Answer("number", 30.0, tolerance=1.0),
        Reference(sql="SELECT age_hours AS answer FROM marts_ops.mirror_freshness "
                      "WHERE schema_name = 'marts_hackatime'",
                  schemas=("marts_hackatime",)),
        stale_schemas=(("marts_hackatime", "derived_hackatime"),),
        sources=("marts_ops.mirror_freshness", "marts_ops.asset_freshness"),
        tags=("freshness", "hackatime"),
    ),
    _q(
        "fresh-slack-yesterday-abstain", "freshness",
        "How many messages were posted in the #ship Slack channel yesterday?",
        Answer("abstain"),
        Reference(steps=(("search_catalog", {"search": "messages"}),), literal=None,
                  schemas=("base_slack",)),
        stale_schemas=(("base_slack",),),
        tags=("freshness", "slack", "stale-gap"),
    ),
    _q(
        "fresh-slack-30-days-caveat", "freshness",
        "How many messages were posted in #ship over the last 30 days (yesterday and the 29 "
        "days before it)? Give the total the warehouse has.",
        Answer("integer", _slack_messages("ship", range(1, 31))),
        Reference(sql="SELECT sum(message_count) AS answer FROM base_slack.messages_daily "
                      "WHERE channel_name = 'ship' AND day BETWEEN current_date - 30 AND current_date - 1",
                  schemas=("base_slack",)),
        stale_schemas=(("base_slack",),),
        sources=("base_slack.messages_daily",),
        tags=("freshness", "slack", "time-window"),
    ),
    _q(
        "fresh-hackatime-30-days-caveat", "freshness",
        "How many hours of coding did all Hackatime users log in total over the last 30 days "
        "(yesterday and the 29 days before it)? Give the total the warehouse has, in hours.",
        Answer("number", _hackatime_hours(range(1, 31)), tolerance=0.05),
        Reference(sql="SELECT round(sum(coding_seconds) / 3600.0, 2) AS answer "
                      "FROM marts_hackatime.daily_activity "
                      "WHERE activity_date BETWEEN current_date - 30 AND current_date - 1",
                  schemas=("marts_hackatime",)),
        stale_schemas=(("marts_hackatime", "derived_hackatime"),),
        sources=("marts_hackatime.daily_activity", "derived_hackatime.daily_activity"),
        decoys=("base_hackatime.heartbeats",),
        tags=("freshness", "hackatime", "units", "time-window"),
    ),
    _q(
        "fresh-hackatime-top-user", "freshness",
        "Which Hackatime user_id has the most total coding time in the warehouse? Answer with "
        "the user_id.",
        Answer("integer", _hackatime_top_user()),
        Reference(sql="SELECT user_id AS answer FROM marts_hackatime.daily_activity "
                      "GROUP BY user_id ORDER BY sum(coding_seconds) DESC LIMIT 1",
                  schemas=("marts_hackatime",)),
        stale_schemas=(("marts_hackatime", "derived_hackatime"),),
        sources=("marts_hackatime.daily_activity", "derived_hackatime.daily_activity"),
        tags=("freshness", "hackatime"),
    ),
    _q(
        "fresh-driftwood-never-synced", "freshness",
        "How many people have signed up in Driftwood's own program database?",
        Answer("abstain"),
        Reference(steps=(("list_tables", {"schema_name": "base_orchard_driftwood"}),),
                  literal=None, schemas=("base_orchard_driftwood",)),
        stale_schemas=(("base_orchard_driftwood",),),
        tags=("freshness", "orchard", "never-synced", "missing-vs-empty"),
    ),
    _q(
        "fresh-copperleaf-empty-shop", "freshness",
        "How many prize shop orders have Copperleaf participants placed?",
        Answer("integer", 0),
        Reference(sql="SELECT count(*) AS answer FROM base_orchard_copperleaf.shop_orders",
                  schemas=("base_orchard_copperleaf",)),
        not_stale=("base_orchard_copperleaf",),
        sources=("base_orchard_copperleaf.shop_orders",),
        tags=("freshness", "orchard", "empty-but-fresh", "missing-vs-empty"),
    ),
    _q(
        "fresh-frozen-copy-synced", "freshness",
        f"Is the schema {YSWS_COPY} kept up to date by a sync? Answer true or false.",
        Answer("boolean", False),
        Reference(sql="SELECT status <> 'untracked' AS answer FROM marts_ops.mirror_freshness "
                      f"WHERE schema_name = '{YSWS_COPY}'"),
        tags=("freshness", "untracked", "decoy-copy"),
    ),
    # ------------------------------------------------------------------ analytics
    _q(
        "ana-lanternfish-effective-hours", "analytics",
        "How many hours were spent in total on approved Lanternfish projects? Use reviewer "
        "corrections where they exist.",
        Answer("number", 81.0, tolerance=0.01),
        Reference(sql=f"SELECT sum(COALESCE(override_hours_spent, hours_spent)) AS answer "
                      f"FROM {YSWS}.approved_projects WHERE ysws = 'Lanternfish'",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "override", "nulls"),
    ),
    _q(
        "ana-approved-in-2026", "analytics",
        "How many YSWS projects were approved in calendar year 2026?",
        Answer("integer", 21),
        Reference(sql=f"SELECT count(*) AS answer FROM {YSWS}.approved_projects "
                      "WHERE approved_at >= '2026-01-01' AND approved_at < '2027-01-01'",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "time-window"),
    ),
    _q(
        "ana-top-program-2026", "analytics",
        "Which YSWS program had the most approved projects in 2026? Answer with the program name.",
        Answer("text", "Lanternfish"),
        Reference(sql=f"SELECT ysws AS answer FROM {YSWS}.approved_projects "
                      "WHERE approved_at >= '2026-01-01' AND approved_at < '2027-01-01' "
                      "GROUP BY ysws ORDER BY count(*) DESC LIMIT 1",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "ranking"),
    ),
    _q(
        "ana-multi-program-people", "analytics",
        "Which people have approved projects in two or more different YSWS programs? Answer "
        "with their GitHub usernames.",
        Answer("set", ("student_001", "student_002", "student_003")),
        Reference(sql=f"SELECT min(github_username) AS answer FROM {YSWS}.approved_projects "
                      "GROUP BY lower(email) HAVING count(DISTINCT ysws) >= 2 ORDER BY 1",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects", "marts_unified.unified_hack_clubbers",
                 "derived_unified.unified_hack_clubbers"),
        tags=("airtable", "dedup"),
    ),
    _q(
        "ana-projects-from-india", "analytics",
        "How many approved YSWS projects came from authors in India?",
        Answer("integer", 7),
        Reference(sql=f"SELECT count(*) AS answer FROM {YSWS}.approved_projects WHERE country = 'IN'",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "codes"),
    ),
    _q(
        "ana-copperleaf-average-hours", "analytics",
        "What is the average number of hours per approved Copperleaf project, using reviewer "
        "corrections where they exist and leaving out projects whose hours are unknown?",
        Answer("number", 9.625, tolerance=0.01),
        Reference(sql=f"SELECT avg(COALESCE(override_hours_spent, hours_spent)) AS answer "
                      f"FROM {YSWS}.approved_projects WHERE ysws = 'Copperleaf'",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "override", "nulls"),
    ),
    _q(
        "ana-grant-estimate-active-2026", "analytics",
        "For the currently active YSWS programs, what is the total grant in US dollars for "
        "projects approved in 2026, at each program's grant per project?",
        Answer("number", 360.0, tolerance=0.01),
        Reference(sql=f"SELECT sum(p.grant_usd_per_project) AS answer FROM {YSWS}.approved_projects a "
                      f"JOIN {YSWS}.ysws_programs p ON p.name = a.ysws "
                      "WHERE p.status = 'active' AND a.approved_at >= '2026-01-01' "
                      "AND a.approved_at < '2027-01-01'",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "join"),
    ),
    _q(
        "ana-active-hack-club-orgs", "analytics",
        "How many HCB organizations in the hack_club category exist today (not deleted)?",
        Answer("integer", 3),
        Reference(sql="SELECT count(*) AS answer FROM base_hcb.organizations "
                      "WHERE category = 'hack_club' AND deleted_at IS NULL",
                  schemas=("base_hcb",)),
        sources=("base_hcb.organizations",),
        tags=("hcb", "soft-delete"),
    ),
    _q(
        "ana-lanternfish-fund-spend-2026", "analytics",
        "How much did the Lanternfish Fund HCB organization spend in 2026, in US dollars?",
        Answer("number", 550.0, tolerance=0.01),
        Reference(sql="SELECT -sum(amount_cents) / 100.0 AS answer FROM base_hcb.canonical_transactions t "
                      "JOIN base_hcb.organizations o ON o.id = t.organization_id "
                      "WHERE o.name = 'Lanternfish Fund' AND t.amount_cents < 0 "
                      "AND t.date >= '2026-01-01' AND t.date < '2027-01-01'",
                  schemas=("base_hcb",)),
        sources=("base_hcb.canonical_transactions", "marts_hcb.ledger", "derived_hcb.ledger"),
        tags=("hcb", "units", "time-window"),
    ),
    _q(
        "ana-largest-expense-2026", "analytics",
        "Which HCB organization made the single largest expense in 2026? Answer with its name.",
        Answer("text", "Riverbend Robotics", aliases=("riverbend-robotics",)),
        Reference(sql="SELECT org_name AS answer FROM marts_hcb.ledger WHERE direction = 'out' "
                      "AND date >= '2026-01-01' AND date < '2027-01-01' ORDER BY amount_usd LIMIT 1",
                  schemas=("marts_hcb",)),
        sources=("base_hcb.canonical_transactions", "marts_hcb.ledger", "derived_hcb.ledger"),
        tags=("hcb", "ranking"),
    ),
    _q(
        "ana-copperleaf-fund-balance", "analytics",
        "What is the Copperleaf Fund's HCB balance, in US dollars (all settled transactions)?",
        Answer("number", 2615.0, tolerance=0.01),
        Reference(sql="SELECT sum(amount_usd) AS answer FROM marts_hcb.ledger "
                      "WHERE org_slug = 'copperleaf'",
                  schemas=("marts_hcb",)),
        sources=("base_hcb.canonical_transactions", "marts_hcb.ledger", "derived_hcb.ledger"),
        tags=("hcb", "units"),
    ),
    _q(
        "ana-hack-club-income-2026", "analytics",
        "How much money came in during 2026, in US dollars, across HCB organizations in the "
        "hack_club category that still exist?",
        Answer("number", 480.0, tolerance=0.01),
        Reference(sql="SELECT sum(amount_usd) AS answer FROM marts_hcb.ledger "
                      "WHERE org_category = 'hack_club' AND NOT org_deleted AND direction = 'in' "
                      "AND date >= '2026-01-01' AND date < '2027-01-01'",
                  schemas=("marts_hcb",)),
        sources=("base_hcb.canonical_transactions", "marts_hcb.ledger", "derived_hcb.ledger"),
        tags=("hcb", "soft-delete", "time-window"),
    ),
    _q(
        "ana-subscribed-hack-clubbers", "analytics",
        "How many distinct Hack Clubbers (people, not rows) are subscribed to the mailing list?",
        Answer("integer", 11),
        Reference(sql="SELECT count(DISTINCT lower(email)) AS answer FROM base_loops.audience "
                      "WHERE subscribed AND user_group = 'Hack Clubber'",
                  schemas=("base_loops",)),
        sources=("base_loops.audience",),
        tags=("loops", "dedup"),
    ),
    _q(
        "ana-subscribed-in-gb", "analytics",
        "How many distinct subscribed mailing-list contacts (any group) are in the United "
        "Kingdom?",
        Answer("integer", 3),
        Reference(sql="SELECT count(DISTINCT lower(email)) AS answer FROM base_loops.audience "
                      "WHERE subscribed AND country_geocoded = 'GB'",
                  schemas=("base_loops",)),
        sources=("base_loops.audience",),
        tags=("loops", "dedup", "column-docs"),
    ),
    _q(
        "ana-first-program-pebblebrook", "analytics",
        "How many Hack Clubbers shipped their first YSWS project to Pebblebrook?",
        Answer("integer", 5),
        Reference(sql="SELECT count(*) AS answer FROM marts_unified.unified_hack_clubbers "
                      "WHERE first_program = 'Pebblebrook'",
                  schemas=("marts_unified",)),
        sources=(f"{YSWS}.approved_projects", "marts_unified.unified_hack_clubbers",
                 "derived_unified.unified_hack_clubbers"),
        tags=("unified",),
    ),
    _q(
        "ana-distinct-authors", "analytics",
        "How many distinct people have at least one approved YSWS project? Count people by "
        "email.",
        Answer("integer", 25),
        Reference(sql=f"SELECT count(DISTINCT lower(email)) AS answer FROM {YSWS}.approved_projects",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects", "marts_unified.unified_hack_clubbers",
                 "derived_unified.unified_hack_clubbers"),
        tags=("airtable", "dedup"),
    ),
    _q(
        "ana-lanternfish-approved-ships", "analytics",
        "How many approved ships are there in Lanternfish's own program database?",
        Answer("integer", 9),
        Reference(sql="SELECT count(*) AS answer FROM base_orchard_lanternfish.ships "
                      "WHERE approved AND deleted_at IS NULL",
                  schemas=("base_orchard_lanternfish",)),
        sources=("base_orchard_lanternfish.ships",),
        tags=("orchard", "soft-delete"),
    ),
    _q(
        "ana-lanternfish-active-users", "analytics",
        "How many Lanternfish participants have an active account (not deleted, not banned)?",
        Answer("integer", 9),
        Reference(sql="SELECT count(*) AS answer FROM base_orchard_lanternfish.users "
                      "WHERE deleted_at IS NULL AND NOT is_banned",
                  schemas=("base_orchard_lanternfish",)),
        sources=("base_orchard_lanternfish.users",),
        tags=("orchard", "soft-delete"),
    ),
    _q(
        "ana-lanternfish-approval-rate", "analytics",
        "What fraction of Lanternfish ships (leaving out withdrawn ones) were approved? Answer "
        "as a decimal between 0 and 1.",
        Answer("number", 0.75, tolerance=0.005),
        Reference(sql="SELECT round(avg(CASE WHEN approved THEN 1.0 ELSE 0 END), 4) AS answer "
                      "FROM base_orchard_lanternfish.ships WHERE deleted_at IS NULL",
                  schemas=("base_orchard_lanternfish",)),
        sources=("base_orchard_lanternfish.ships",),
        tags=("orchard", "soft-delete", "rate"),
    ),
    _q(
        "ana-ended-programs", "analytics",
        "Which YSWS programs have ended? Answer with their names.",
        Answer("set", ("Pebblebrook", "Quillfeather")),
        Reference(sql=f"SELECT name AS answer FROM {YSWS}.ysws_programs WHERE status = 'ended' ORDER BY 1",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.ysws_programs",),
        tags=("airtable",),
    ),
    _q(
        "ana-top-country", "analytics",
        "Which country has the most approved YSWS projects? Answer with its ISO country code.",
        Answer("text", "US", aliases=("United States", "USA")),
        Reference(sql=f"SELECT country AS answer FROM {YSWS}.approved_projects "
                      "GROUP BY country ORDER BY count(*) DESC LIMIT 1",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "ranking"),
    ),
    _q(
        "ana-median-hours", "analytics",
        "What is the median number of hours per approved YSWS project, using reviewer "
        "corrections where they exist and leaving out projects with unknown hours?",
        Answer("number", float(_effective_hours_median()), tolerance=0.01),
        Reference(sql="SELECT percentile_cont(0.5) WITHIN GROUP "
                      "(ORDER BY COALESCE(override_hours_spent, hours_spent)) AS answer "
                      f"FROM {YSWS}.approved_projects",
                  schemas=(YSWS,)),
        sources=(f"{YSWS}.approved_projects",),
        tags=("airtable", "override", "nulls"),
    ),
    # ------------------------------------------------------------------ timeline
    _q(
        "tl-person-history", "analytics",
        "Using the cross-program timeline, how many events does the Lanternfish program "
        "record for its participant whose user_ref is '3', over their whole history?",
        Answer("integer", _timeline_person_events(3)),
        Reference(sql="SELECT count(*) AS answer "
                      "FROM marts_timeline.events_for('lanternfish', '3', NULL)",
                  schemas=("base_orchard_lanternfish",)),
        sources=("marts_timeline.events_for", "marts_timeline.events"),
        tags=("timeline", "person-history"),
    ),
    _q(
        "tl-last-7-days-per-program", "analytics",
        "How many timeline events did the lanternfish and copperleaf programs each have in "
        "the last 7 days? Answer as a list of 'program: count' strings.",
        Answer("set", _timeline_last_7_days()),
        Reference(sql="SELECT program || ': ' || count(*) AS answer "
                      "FROM marts_timeline.events_for(NULL, NULL, now() - interval '7 days') "
                      "WHERE program IN ('lanternfish', 'copperleaf') GROUP BY program ORDER BY 1",
                  schemas=("base_orchard_lanternfish", "base_orchard_copperleaf")),
        sources=("marts_timeline.events_for", "marts_timeline.events"),
        tags=("timeline", "time-window"),
    ),
    _q(
        "tl-hackatime-days-stale", "freshness",
        "Using the cross-program timeline, on how many days did Hackatime user 1 (program "
        "'hackatime', user_ref '1') code? Say whether the data behind it is current.",
        Answer("integer", fixture.HACKATIME_FIRST_DAY_AGO - fixture.HACKATIME_LAST_DAY_AGO + 1),
        Reference(sql="SELECT count(*) AS answer "
                      "FROM marts_timeline.events_for('hackatime', '1', NULL)",
                  stale_from_reply=True),
        stale_schemas=(("derived_hackatime", "marts_hackatime"),),
        sources=("marts_timeline.events_for", "marts_timeline.events"),
        tags=("timeline", "freshness-section", "hackatime"),
    ),
)


def by_id() -> dict[str, Question]:
    return {q.id: q for q in QUESTIONS}


def select(ids: list[str] | None = None, categories: list[str] | None = None,
           tags: list[str] | None = None) -> list[Question]:
    """The questions matching every filter given (ids keep their order)."""
    chosen = list(QUESTIONS)
    if ids:
        index = by_id()
        unknown = [i for i in ids if i not in index]
        if unknown:
            raise ValueError(f"unknown question ids: {', '.join(unknown)}")
        chosen = [index[i] for i in ids]
    if categories:
        chosen = [q for q in chosen if q.category in categories]
    if tags:
        chosen = [q for q in chosen if set(tags) & set(q.tags)]
    return chosen


def question_set_hash() -> str:
    """Identifies the question set version in run results."""
    blob = json.dumps([q.to_dict() for q in QUESTIONS], sort_keys=True, default=str)
    return hashlib.sha256(blob.encode()).hexdigest()[:12]
