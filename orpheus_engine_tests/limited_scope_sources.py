"""Source tables for the limited-scope tests, with the production column lists.

The column names and types are those of the production tables the
``ai_education_research`` scope reads (checked against the live catalog), so a
test fails if the scope names a column that does not exist or exposes one it
must not. Every row inserted is made up.
"""

from __future__ import annotations

SOURCE_TABLES: dict[str, str] = {
    "base_hackatime.heartbeats": (
        "id bigint, user_id bigint, branch text, category text, dependencies text, editor text, "
        "entity text, language text, machine text, operating_system text, project text, type "
        "text, user_agent text, line_additions integer, line_deletions integer, lineno integer, "
        "lines integer, cursorpos integer, project_root_count integer, time double precision, "
        "is_write boolean, created_at timestamp without time zone, updated_at timestamp without "
        "time zone, fields_hash text, source_type integer, ip_address character varying, "
        "ysws_program integer, deleted_at timestamp without time zone, raw_data jsonb, "
        "raw_heartbeat_upload_id bigint, _row_hash bytea, _row_hash_at timestamp with time zone, "
        "ja4_id integer, ai_model text, ai_session text, ai_subscription_plan text, "
        "ai_input_tokens bigint, ai_output_tokens bigint, ai_prompt_length integer, "
        "ai_line_changes integer, human_line_changes integer "
    ),
    "base_hackatime.users": (
        "id bigint, slack_uid text, created_at timestamp without time zone, updated_at timestamp "
        "without time zone, deprecated_name text, slack_avatar_url text, uses_slack_status "
        "boolean, slack_scopes text, hackatime_extension_text_type integer, timezone text, "
        "github_uid text, github_avatar_url text, github_username text, slack_username text, "
        "trust_level integer, country_code text, allow_public_stats_lookup boolean, "
        "default_timezone_leaderboard boolean, admin_level integer, username text, hca_id text, "
        "hca_scopes text, slack_synced_at timestamp without time zone, theme integer, "
        "display_name_override text, profile_bio text, profile_github_url text, "
        "profile_twitter_url text, profile_bluesky_url text, profile_linkedin_url text, "
        "profile_discord_url text, profile_website_url text, weekly_summary_email_enabled "
        "boolean, show_goals_in_statusbar boolean, leaderboard_shadowbanned boolean, "
        "leaderboard_shadowban_reason text, leaderboard_shadowbanned_by_id bigint, "
        "leaderboard_shadowban_expires_at timestamp without time zone, _row_hash bytea, "
        "_row_hash_at timestamp with time zone, leaderboard_opt_out boolean, "
        "home_folder_project_warned_at timestamp without time zone "
    ),
    "base_hackatime.email_addresses": (
        "id bigint, email text, user_id bigint, created_at timestamp without time zone, "
        "updated_at timestamp without time zone, source integer, _row_hash bytea, _row_hash_at "
        "timestamp with time zone "
    ),
    "derived_unified.hack_clubbers": (
        "first_name text, last_name text, email text, loops_subscribed boolean, gender_best_known "
        "text, first_meaningful_event text, first_meaningful_event_at timestamp with time zone, "
        "first_meaningful_event_justification text, country text, country_code text, "
        "fuzzed_latitude double precision, fuzzed_longitude double precision, "
        "weighted_projects_count double precision "
    ),
    "base_airtable_unified_ysws_projects_db.approved_projects": (
        "record_id text, _created_time timestamp with time zone, _synced_at timestamp with time "
        "zone, record_id_kodijc text, playable_url text, code_url text, override_hours_spent "
        "double precision, override_hours_spent_justification text, id text, ysws jsonb, "
        "first_name text, last_name text, email text, referral_reason text, "
        "how_did_you_hear_about_this text, what_are_we_doing_well text, how_can_we_improve text, "
        "age_when_approved text, screenshot jsonb, description text, github_username text, "
        "address_line_1 text, address_line_2 text, city text, state_province text, country text, "
        "zip_postal_code text, birthday date, hours_spent double precision, "
        "ysws_weighted_project_contribution double precision, "
        "ysws_weighted_project_author_attribution jsonb, "
        "ysws_weighted_project_author_attribution_count bigint, "
        "ysws_weighted_project_contribution_per_author double precision, approved_at date, "
        "ysws_default_hours_per_grant jsonb, created timestamp with time zone, ysws_name text, "
        "ysws_current_owners jsonb, archive_live_url text, archive_code_url text, "
        "archive_archived_at timestamp with time zone, hack_clubber text, "
        "hack_clubber_geocoded_country jsonb, ysws_spot_checks jsonb, geocoded_country text, "
        "geocoded_country_code text, geocoded_latitude double precision, geocoded_longitude "
        "double precision, geocoded_address_hash text, archive_hash text, project_mentions_links "
        "jsonb, repo_star_count double precision, repo_stats_last_updated_at timestamp with time "
        "zone, repo_language text, repo_exists text, ysws_project_mentions_searches jsonb, "
        "ysws_project_mentions_search_count bigint, ysws_project_mentions_last_search_links_found "
        "jsonb, ysws_project_mentions_estimated_search_cost double precision, "
        "ysws_project_mentions_5_links_on_last_search boolean, "
        "ysws_project_mentions_no_searches_and_20_repo_stars boolean, "
        "ysws_project_mentions_repo_stars_at_last_search double precision, "
        "ysws_project_mentions_last_search_at timestamp with time zone, "
        "ysws_project_mentions_5_repo_stars_since_last_search_and_72_hou boolean, "
        "ysws_project_mentions_project_wants_search boolean, ysws_project_mentions_reddit_upvotes "
        "double precision, ysws_project_mentions_hacker_news_points double precision, "
        "ysws_project_mentions_links_found bigint, ysws_project_mentions_1_search_but_2_searches "
        "boolean, ysws_project_mentions_total_engagement_count double precision, "
        "ysws_project_mentions_search_count_copy bigint, ysws_project_mentions_weighted_points "
        "double precision, ysws_project_mentions_top_link jsonb, state text, county_centralizing "
        "text, email_trimmed_lowercased text, ysws_name_lookup jsonb, ysws_spotchecks jsonb, "
        "was_submitted_last_month double precision, last_updated_at timestamp with time zone, "
        "override_duplicate_justification text, override_age_justification text, "
        "ysws_project_mentions_override_project_search boolean, msw_potential_viral_project "
        "boolean, msw_potential_viral_project_checked_at date, msw_priority_search boolean, "
        "ysws_project_mentions_search_error text, field_85 text, drydock_submission_key text, "
        "submitted_last_week boolean "
    ),
    "base_airtable_unified_ysws_projects_db.ysws_programs": (
        "record_id text, _created_time timestamp with time zone, _synced_at timestamp with time "
        "zone, name text, current_owners jsonb, hcb text, cost_per_hour double precision, "
        "weighted_total double precision, weighted_projects_this_month double precision, "
        "weighted_projects_2025 double precision, weighted_projects_2026 double precision, "
        "unweighted_total double precision, nps_score double precision, nps_response_count double "
        "precision, nps_promoter double precision, nps_detractor double precision, "
        "nps_score_last_30_days double precision, nps_response_count_last_30_days double "
        "precision, nps_promoter_last_30_days double precision, nps_detractor_last_30_days double "
        "precision, nps jsonb, nps_median_estimated_hours double precision, "
        "average_hours_per_grant double precision, airtable_id text, average_weight double "
        "precision, slack_icon jsonb, icon_last_hash text, icon_cdn_link text, "
        "total_spent_from_hcb_fund double precision, need_to_add_postage_cost boolean, "
        "estimated_cost_per_package double precision, estimated_pirate_ship_spend double "
        "precision, total_true_spend double precision, total_sign_ups double precision, "
        "total_sign_ups_new_to_hack_club double precision, sign_up_stats_override_prefix text, "
        "cost_per_sign_up_new_to_hack_club_in_excess_of_5_hr_limit double precision, over_budget "
        "double precision, enable_payouts boolean, weighted_referral_count double precision, "
        "total_fine_amount double precision, start_date date, end_date date, unlisted boolean, "
        "website_url text, review_channel_id text, unweighted_projects_2025 double precision, "
        "weighted_projects_this_past_7_days_rolling double precision, "
        "unweighted_projects_this_month double precision, "
        "unweighted_projects_this_past_7_days_rolling double precision, unweighted_projects_2024 "
        "double precision, weighted_projects_2024 double precision, grants_awarded jsonb, "
        "weighted_projects_jan_2025 double precision, month_override double precision, "
        "avg_per_month double precision, first_grant jsonb, last_grant jsonb, months double "
        "precision, ysws_project_mentions_total_weighted_points double precision, "
        "override_budget_per_hour double precision, budget_per_hour double precision, "
        "prior_payouts double precision, unique_shippers double precision, "
        "nps_needs_more_feedback boolean, total_sign_ups_likely_missing_loops_events boolean, "
        "total_sign_ups_override_confirm_has_loops_events_set boolean, unweighted_projects_2026 "
        "double precision, imported_table text, eliminated_projects jsonb, eliminated_projects_2 "
        "text, referral_bonus_usd double precision, temp_enable_tabulator boolean, "
        "temp_operating_cost double precision, temp_cost_hr double precision, "
        "unweighted_projects_this_past_30_days_rolling double precision, record_created timestamp "
        "with time zone, ysws_true_spend_url text, payout_legacy_amount double precision, "
        "unweighted_projects_last_week double precision "
    ),
}

# Columns that must never be readable through the scope, per source table.
FORBIDDEN_COLUMNS: dict[str, tuple[str, ...]] = {
    "base_hackatime.heartbeats": (
        "entity", "machine", "branch", "user_agent", "ip_address", "ja4_id", "raw_data",
        "fields_hash", "raw_heartbeat_upload_id",
    ),
    "base_hackatime.users": (
        "slack_uid", "github_uid", "username", "slack_username", "hca_id", "hca_scopes",
        "slack_scopes", "admin_level", "deprecated_name", "display_name_override", "profile_bio",
    ),
    "base_hackatime.email_addresses": ("email",),
    "derived_unified.hack_clubbers": ("email", "fuzzed_latitude", "fuzzed_longitude"),
    "base_airtable_unified_ysws_projects_db.approved_projects": (
        "email", "email_trimmed_lowercased", "address_line_1", "address_line_2", "city",
        "zip_postal_code", "county_centralizing", "geocoded_latitude", "geocoded_longitude",
        "geocoded_address_hash", "birthday",
    ),
    "base_airtable_unified_ysws_projects_db.ysws_programs": (
        "hcb", "cost_per_hour", "total_true_spend", "review_channel_id", "current_owners",
    ),
}

# Made-up rows: one person who appears everywhere.
SAMPLE_ROWS_SQL = """
INSERT INTO base_hackatime.users (id, created_at, timezone, country_code, trust_level, slack_uid, username)
VALUES (7, '2025-01-01', 'America/New_York', 'US', 1, 'UFAKE', 'fake-handle');
INSERT INTO base_hackatime.email_addresses (id, email, user_id) VALUES (1, ' Researcher.Subject@Example.org ', 7);
INSERT INTO base_hackatime.heartbeats
    (id, user_id, time, created_at, category, language, entity, machine, ip_address, user_agent,
     ai_model, ai_line_changes, human_line_changes, project)
VALUES
    (100, 7, 1735689600, '2025-01-01', 'ai coding', 'Python', 'workspace/fake_secret_dir/main.py',
     'fake-laptop', '192.0.2.1', 'fake-agent', 'model-x', 12, 3, 'demo'),
    (101, 7, 1735689660, '2025-01-01', 'coding', 'Python', 'workspace/fake_secret_dir/util.PY',
     'fake-laptop', '192.0.2.1', 'fake-agent', NULL, 0, 5, 'demo');
INSERT INTO derived_unified.hack_clubbers
    (first_name, last_name, email, gender_best_known, country, country_code, fuzzed_latitude, fuzzed_longitude)
VALUES ('Test', 'Person', 'researcher.subject@example.org', 'female', 'United States', 'US', 40.1, -73.2);
INSERT INTO base_airtable_unified_ysws_projects_db.approved_projects
    (record_id, first_name, last_name, email, email_trimmed_lowercased, address_line_1, city,
     zip_postal_code, state_province, state, country, birthday, hours_spent, ysws, geocoded_latitude)
VALUES ('recFAKEPROJECT0001', 'Test', 'Person', 'Researcher.Subject@example.org',
        'researcher.subject@example.org', '1 Fake Street', 'Faketown', '00000', 'Vermont', 'VT',
        'United States', '2010-06-15', 12.5, '["recFAKEPROGRAM0001"]', 44.0);
INSERT INTO base_airtable_unified_ysws_projects_db.ysws_programs (record_id, name, hcb, total_true_spend)
VALUES ('recFAKEPROGRAM0001', 'Demo Program', 'fake-org', 1000);
"""


def create_sources_sql() -> str:
    """Schemas, tables and sample rows, for a role that may create schemas."""
    schemas = sorted({name.split(".")[0] for name in SOURCE_TABLES})
    lines = [f"CREATE SCHEMA IF NOT EXISTS {s};" for s in schemas]
    lines += [f"CREATE TABLE {name} ({columns.strip()});" for name, columns in SOURCE_TABLES.items()]
    lines.append(SAMPLE_ROWS_SQL)
    return "\n".join(lines)
