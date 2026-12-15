"""Frozen Sling program modules for the reader-provisioning tests.

Fallen and Midnight were Sling mirrors until the native Orchard sync took them
over, and Forge until it moved from Coolify to Orchard (2026-12-15). Their last
replication configs stay here as fixtures: scripts/provision_warehouse_reader.py
still provisions read-only logins for the programs that Sling mirrors, and these
configs cover its awkward cases (a negative select on a mixed-case table, a
schema the reader has no USAGE on, positive allow-lists on incremental streams,
column grants beside table grants) and the connection that strips
sslrootcert=system for Sling.
"""

import sys
import types

from dagster_sling import SlingConnectionResource

from orpheus_engine.defs.sling._helpers import _sling_connection_url

FALLEN_STREAMS = {
    "public.users": {"select": ["-hca_token", "-slack_user_token", "-lapse_token"]},
    "public.projects": {"select": ["-join_token"]},
    "public.project_members": None,
    "public.project_invites": None,
    "public.project_transfers": None,
    "public.journals": None,
    "public.writing_checks": {"select": ["-body"]},
    "public.lapse_timelapses": {"select": ["-playback_url", "-thumbnail_url"]},
    "public.xp_entries": None,
    "public.active_days": None,
    "public.streak_weeks": None,
    "public.streak_adjustments": None,
    "public.time_milestones": None,
    "public.timer_sessions": None,
    "public.huddles": None,
    "public.huddle_sessions": None,
    "public.huddle_events": None,
    "public.huddle_pauses": None,
}


def _incremental(primary_key, update_key, columns):
    return {
        "mode": "incremental",
        "primary_key": [primary_key],
        "update_key": update_key,
        "select": list(columns),
    }


MIDNIGHT_STREAMS = {
    "public.projects": _incremental(
        "project_id",
        "updated_at",
        [
            "project_id", "user_id", "project_type", "created_at",
            "updated_at", "airtable_rec_id", "approved_hours",
            "description", "hours_justification", "now_hackatime_hours",
            "now_hackatime_projects", "playable_url", "project_title",
            "repo_url", "screenshot_url", "is_locked", "is_fraud",
        ],
    ),
    "public.submissions": _incremental(
        "submission_id",
        "updated_at",
        [
            "submission_id", "project_id", "playable_url",
            "screenshot_url", "description", "repo_url", "approved_hours",
            "hours_justification", "approval_status", "reviewed_by",
            "reviewed_at", "created_at", "updated_at",
        ],
    ),
    "public.users": _incremental(
        "user_id",
        "updated_at",
        [
            "user_id", "email", "first_name", "last_name", "birthday",
            "role", "onboard_complete", "onboarded_at", "address_line_1",
            "address_line_2", "city", "state", "country", "zip_code",
            "airtable_rec_id", "created_at", "updated_at",
            "hackatime_account", "raffle_pos", "referral_code",
            "slack_user_id", "is_fraud",
        ],
    ),
    "public.user_sessions": _incremental(
        "id",
        "created_at",
        ["id", "user_id", "is_verified", "verified_at", "expires_at", "created_at"],
    ),
}

# Forge's last Sling config, as of 2026-12-15.
FORGE_STREAMS = {
    "public.active_storage_attachments": None,
    "public.active_storage_blobs": {"select": ["-key", "-metadata"]},
    "public.ahoy_events": None,
    "public.ahoy_visits": {"select": ["-ip", "-visit_token", "-visitor_token", "-latitude", "-longitude"]},
    "public.audit_events": {"select": ["-metadata", "-ip_address"]},
    "public.badges": None,
    "public.coin_adjustments": None,
    "public.collaboration_invites": None,
    "public.contractor_agreements": {"select": ["-signed_ip"]},
    "public.contractor_invoices": {"select": ["-signed_ip"]},
    "public.devlogs": None,
    "public.feature_flags": None,
    "public.guild_states": None,
    "public.kudos": None,
    "public.orders": {"select": ["-hcb_grant_link"]},
    "public.orphaned_lapse_links": None,
    "public.project_collaborators": None,
    "public.project_notes": None,
    "public.project_payouts": None,
    "public.project_views": None,
    "public.projects": None,
    "public.reel_ads": None,
    "public.reel_comments": None,
    "public.reel_images": None,
    "public.reel_kudos": None,
    "public.reel_payout_requests": None,
    "public.reel_views": None,
    "public.reels": None,
    "public.referrals": None,
    "public.review_sessions": None,
    "public.rsvps": None,
    "public.ships": None,
    "public.shop_item_regions": None,
    "public.shop_items": None,
    "public.spork_checks": {"select": ["-screen_errors", "-error_message"]},
    "public.streak_break_notices": None,
    "public.streak_days": None,
    "public.support_tickets": None,
    "public.user_login_days": None,
    "public.user_notes": None,
    "public.users": {"select": ["-address_line1", "-address_line2", "-postal_code", "-phone_number", "-hca_token"]},
}

# The columns Forge's config left out, for the reader-grant checks.
FORGE_EXCLUDED_COLUMNS = {
    stream: [c[1:] for c in options["select"]]
    for stream, options in FORGE_STREAMS.items()
    if options and options.get("select")
}

# program -> (source env var, target schema, streams)
FIXTURE_PROGRAMS = {
    "fallen": ("FALLEN_K8S_URL", "base_orchard_fallen", FALLEN_STREAMS),
    "midnight": ("MIDNIGHT_K8S_URL", "base_orchard_midnight", MIDNIGHT_STREAMS),
    "forge": ("FORGE_COOLIFY_URL", "base_forge", FORGE_STREAMS),
}


def module(program: str) -> types.ModuleType:
    """A fresh frozen module; its connection reads the env var as it is now."""
    env_var, schema, streams = FIXTURE_PROGRAMS[program]
    module = types.ModuleType(f"orpheus_engine.defs.sling.programs.{program}")
    setattr(
        module,
        f"{program}_db_connection",
        SlingConnectionResource(
            name=f"{program.upper()}_DB",
            type="postgres",
            connection_string=_sling_connection_url(env_var),
        ),
    )
    setattr(
        module,
        f"{program}_replication_config",
        {
            "source": f"{program.upper()}_DB",
            "target": "WAREHOUSE_DB",
            "defaults": {
                "mode": "full-refresh",
                "object": f"{schema}.{{stream_table}}",
            },
            # A fresh copy per install, so a test that edits it changes nothing else.
            "streams": {k: (dict(v) if v else v) for k, v in streams.items()},
        },
    )
    return module


def install(monkeypatch) -> None:
    """Make the frozen modules importable under their old module names."""
    for program in FIXTURE_PROGRAMS:
        monkeypatch.setitem(
            sys.modules, f"orpheus_engine.defs.sling.programs.{program}", module(program)
        )
