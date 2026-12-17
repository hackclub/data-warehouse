"""The recorded inventory of credential columns in the warehouse.

Every logged-in warehouse-mcp user reads the warehouse as hc_warehouse_mcp, which
has pg_read_all_data (the private ops runbook). So does the
agents' login. A credential copied into the warehouse is therefore readable by
all of them. Each column below gets one treatment:

- EXCLUDE_AT_SOURCE: a live sync copies the table. Its config leaves the column
  out (a Sling `-col`, a positive select list without it, a disabled stream, the
  native Airtable sync's deterministic credential-field filter
  (orpheus_engine/defs/airtable_sync/fields.py), the Loops audience load
  dropping every base_loops.audience column listed here, or the native Orchard
  sync, which leaves out every column listed here for its schema and table
  whatever the table's approval says), and the purge job drops any copy already
  in the warehouse. A full refresh cannot bring it back, because the sync no longer reads
  it. orpheus_engine_tests/test_secret_columns.py checks every config.
- DROP_FROZEN_COPY: nothing syncs the table any more (an ended program's mirror,
  a paused connector's snapshot). The purge job drops the column when the sync
  login owns the table. The Phase 2 cutover gave the paused Fivetran Airtable
  snapshots to the sync login, so the purge drops their columns too; a table
  another login still owns is reported as `not_owned` and needs the admin step
  in the private ops runbook.
- HIDE_ROWS: the sync itself needs the value (the QuickBooks refresh token). The
  table gets row-level security with no policy. Its owner, the sync login,
  still reads and writes it. pg_read_all_data does not bypass row-level security,
  so every other login, hc_warehouse_mcp included, sees no rows.

Columns that only look like secrets (hashes, blind indexes, ciphertext, token
counts, analytics visit ids) are listed by class in
the private ops runbook, with the open questions.

Keep this file free of values, counts and people's names: the repo is public.
"""

from __future__ import annotations

from dataclasses import dataclass

EXCLUDE_AT_SOURCE = "exclude_at_source"
DROP_FROZEN_COPY = "drop_frozen_copy"
HIDE_ROWS = "hide_rows"
TREATMENTS = (EXCLUDE_AT_SOURCE, DROP_FROZEN_COPY, HIDE_ROWS)

# How a live sync excludes the column.
SLING = "sling"
AIRTABLE_SYNC = "airtable_sync"
DLT_LOOPS = "dlt_loops"
ORCHARD_SYNC = "orchard_sync"
SYNCS = (SLING, AIRTABLE_SYNC, DLT_LOOPS, ORCHARD_SYNC)


@dataclass(frozen=True)
class SecretColumn:
    schema: str
    table: str
    column: str
    treatment: str
    kind: str
    sync: str | None = None  # for EXCLUDE_AT_SOURCE: one of SYNCS
    # For AIRTABLE_SYNC: the Airtable field (name, type) the credential filter matches.
    airtable_field: tuple[str, str] | None = None

    @property
    def qualified(self) -> str:
        return f"{self.schema}.{self.table}.{self.column}"


def _sling(schema, table, column, kind):
    return SecretColumn(schema, table, column, EXCLUDE_AT_SOURCE, kind, SLING)


def _orchard(schema, table, column, kind):
    return SecretColumn(schema, table, column, EXCLUDE_AT_SOURCE, kind, ORCHARD_SYNC)


def _airtable(schema, table, column, field_name, field_type, kind):
    """A credential field of an Airtable base; the native sync never writes it."""
    return SecretColumn(schema, table, column, EXCLUDE_AT_SOURCE, kind, AIRTABLE_SYNC, (field_name, field_type))


def _loops(column, kind):
    return SecretColumn("base_loops", "audience", column, EXCLUDE_AT_SOURCE, kind, DLT_LOOPS)


def _frozen(schema, table, column, kind):
    return SecretColumn(schema, table, column, DROP_FROZEN_COPY, kind)


_ARCADE = "base_airtable_arcade"
_HIGH_SEAS = "base_airtable_high_seas"
_JUICE = "base_airtable_juice"
_SCRAPYARD = "base_airtable_scrapyard"

SECRET_COLUMNS: tuple[SecretColumn, ...] = (
    # --- Hackatime (hackatime_warehouse_mirror) ---
    _sling("base_hackatime", "admin_api_keys", "token", "admin API key"),
    _sling("base_hackatime", "api_keys", "token", "API key"),
    _sling("base_hackatime", "email_verification_requests", "token", "email verification token"),
    _sling("base_hackatime", "oauth_access_grants", "token", "OAuth authorization code"),
    _sling("base_hackatime", "oauth_access_tokens", "token", "OAuth access token"),
    _sling("base_hackatime", "oauth_access_tokens", "refresh_token", "OAuth refresh token"),
    _sling("base_hackatime", "oauth_access_tokens", "previous_refresh_token", "OAuth refresh token"),
    _sling("base_hackatime", "oauth_applications", "secret", "OAuth client secret"),
    _sling("base_hackatime", "sign_in_tokens", "token", "sign-in link token"),
    _sling("base_hackatime", "users", "github_access_token", "GitHub OAuth token"),
    _sling("base_hackatime", "users", "hca_access_token", "Hack Club Auth token"),
    _sling("base_hackatime", "users", "slack_access_token", "Slack OAuth token"),
    # --- HCB ---
    _sling("base_hcb", "donations", "stripe_client_secret", "Stripe payment client secret"),
    # --- Program mirrors ---
    _sling("base_beest", "lookout_sessions", "token", "Lookout session token"),
    _sling("base_hackatime_legacy", "users", "api_key", "API key"),
    _sling("base_hackatime_legacy", "users", "password", "password hash"),
    _sling("base_hackatime_legacy", "users", "reset_token", "password reset token"),
    _sling("base_hackatime_legacy", "users", "wakatime_api_key", "WakaTime API key"),
    _sling("base_journey", "users", "identity_vault_access_token", "identity vault token"),
    _sling("base_shipwrecked_the_bay", "Account", "access_token", "OAuth access token"),
    _sling("base_shipwrecked_the_bay", "Account", "id_token", "OIDC ID token"),
    _sling("base_shipwrecked_the_bay", "Account", "refresh_token", "OAuth refresh token"),
    _sling("base_shipwrecked_the_bay", "Session", "sessionToken", "login session token"),
    _sling("base_shipwrecked_the_bay", "User", "identityToken", "identity vault token"),
    _sling("base_shipwrecked_the_bay", "VerificationToken", "token", "sign-in link token"),
    _sling("base_stardance", "lookout_sessions", "token", "Lookout session token"),
    # --- Orchard program databases (native Orchard sync; Sling mirrors, of Orchard or Coolify, until 2026-12) ---
    _orchard("base_orchard_blueprint", "one_time_passwords", "secret", "one-time password"),
    _orchard("base_orchard_blueprint", "users", "hcb_access_token", "HCB OAuth token"),
    _orchard("base_orchard_blueprint", "users", "hcb_refresh_token", "HCB OAuth token"),
    _orchard("base_orchard_blueprint", "users", "identity_vault_access_token", "identity vault token"),
    _orchard("base_orchard_blueprint", "users", "identity_vault_refresh_token", "identity vault token"),
    _orchard("base_orchard_fabricate", "users", "session_token", "login session token"),
    _orchard("base_orchard_fabricate", "users", "slack_user_token", "Slack OAuth token"),
    _orchard("base_orchard_fallout", "collapse_timelapses", "session_token", "timelapse session token"),
    _orchard("base_orchard_fallout", "hcb_connections", "access_token", "HCB OAuth token"),
    _orchard("base_orchard_fallout", "hcb_connections", "refresh_token", "HCB OAuth token"),
    _orchard("base_orchard_fallout", "hcb_donation_requests", "token", "donation link token"),
    _orchard("base_orchard_fallout", "lookout_timelapses", "session_token", "timelapse session token"),
    _orchard("base_orchard_fallout", "pending_collaboration_invites", "token", "invite token"),
    _orchard("base_orchard_fallout", "project_time_audits", "token", "audit link token"),
    _orchard("base_orchard_fallout", "soup_campaign_recipients", "unsubscribe_token", "unsubscribe token"),
    _orchard("base_orchard_fallout", "soup_campaigns", "unsubscribe_token", "unsubscribe token"),
    _orchard("base_orchard_fallout", "users", "device_token", "push notification token"),
    _orchard("base_orchard_fallout", "users", "hca_token", "Hack Club Auth token"),
    _orchard("base_orchard_fallout", "users", "lapse_token", "Lapse token"),
    _orchard("base_orchard_flavortown", "report_review_tokens", "token", "review link token"),
    _orchard("base_orchard_flavortown", "users", "api_key", "API key"),
    _orchard("base_orchard_flavortown", "users", "magic_link_token", "sign-in link token"),
    _orchard("base_orchard_flavortown", "users", "session_token", "login session token"),
    _orchard("base_orchard_forge", "users", "hca_token", "Hack Club Auth token"),
    _orchard("base_orchard_haggle", "rsvp_rsvp", "hackatime_token", "Hackatime API key"),
    _orchard("base_orchard_phantom", "oauth_states", "code_verifier", "OAuth PKCE verifier"),
    _orchard("base_orchard_phantom", "oauth_states", "state", "OAuth state"),
    _orchard("base_orchard_save_point", "users", "hca_access_token", "Hack Club Auth token"),
    _orchard("base_orchard_save_point", "users", "hca_refresh_token", "Hack Club Auth token"),
    _orchard("base_orchard_stasis", "account", "accessToken", "OAuth access token"),
    _orchard("base_orchard_stasis", "account", "refreshToken", "OAuth refresh token"),
    _orchard("base_orchard_stasis", "account", "idToken", "OIDC ID token"),
    _orchard("base_orchard_stasis", "account", "password", "password hash"),
    _orchard("base_orchard_stasis", "session", "token", "login session token"),
    _orchard("base_orchard_stasis", "verification", "value", "verification code"),
    _orchard("base_orchard_summer_of_making", "magic_links", "token", "sign-in link token"),
    _orchard("base_orchard_summer_of_making", "users", "identity_vault_access_token", "identity vault token"),
    _orchard("base_orchard_summer_of_making", "users", "wrapped_share_token", "share link token"),
    _orchard("base_orchard_telescreen_slackbot", "ysws_events", "airtable_pat", "Airtable personal access token"),
    _orchard("base_orchard_telescreen_slackbot", "ysws_events", "outcome_webhook_url", "secret webhook URL"),
    # --- Airtable bases (native airtable_sync; per-base dlt loads and paused
    #     Fivetran snapshots until 2026-12). Table and column are the names the
    #     sync would give them. ---
    _airtable(_ARCADE, "cohorts", "showcase_user_auth_tokens", "Showcase User Auth Tokens", "multipleLookupValues", "login token"),
    _airtable(_ARCADE, "projects", "user_auth_token", "User Auth token", "multipleLookupValues", "login token"),
    _airtable(_ARCADE, "showcase", "creator_auth_token", "Creator Auth Token", "multipleLookupValues", "login token"),
    _airtable(_ARCADE, "users", "auth_token", "Auth Token", "singleLineText", "login token"),
    _airtable(_ARCADE, "users", "login_token", "Login Token", "singleLineText", "login token"),
    _airtable(_ARCADE, "vote", "voter_key", "Voter Key", "multipleLookupValues", "voting key"),
    _airtable("base_airtable_campfire", "participants", "checkin_token", "checkin_token", "singleLineText", "event check-in token"),
    _airtable(_HIGH_SEAS, "people", "magic_auth_token", "magic_auth_token", "singleLineText", "sign-in link token"),
    _airtable(_HIGH_SEAS, "people", "shop_otp", "shop_otp", "singleLineText", "one-time password"),
    _airtable(_HIGH_SEAS, "shop_addresses", "person_shop_otp", "person:shop_otp", "multipleLookupValues", "one-time password"),
    _airtable(_JUICE, "signups", "token", "token", "singleLineText", "login token"),
    _airtable(_JUICE, "ysws_project_submission", "token", "token", "multipleLookupValues", "login token"),
    _airtable("base_airtable_leaders_summit", "attendees", "token", "token", "number", "attendee numeric token"),
    _airtable("base_airtable_milkyway", "otp", "otp", "otp", "number", "one-time password"),
    _airtable("base_airtable_milkyway", "otp", "token", "token", "singleLineText", "login token"),
    _airtable("base_airtable_neighborhood", "invites", "token", "token", "singleLineText", "invite token"),
    _airtable("base_airtable_neighborhood", "neighbors", "token", "token", "singleLineText", "login token"),
    _airtable("base_airtable_neighborhood", "otp", "otp", "OTP", "singleLineText", "one-time password"),
    _airtable(_SCRAPYARD, "events", "api_password", "API Password", "singleLineText", "API password"),
    _airtable("base_airtable_snowglobe", "users", "hackatime_access_token", "hackatime_access_token", "singleLineText", "Hackatime API key"),
    # --- Loops audience (dlt): contact properties holding per-person links ---
    # Names are the warehouse (snake_case) names; the load matches the Loops
    # property names after the same normalization dlt applies.
    _loops("daydream_check_in_link", "event check-in link token"),
    _loops("fallin_sign_up", "sign-up link code"),
    _loops("fallin_sign_up_link", "sign-up link code"),
    _loops("haven_latest_signup_attend_invite_link", "invite link token"),
    _loops("intention_formula", "form link token"),
    _loops("summer_camp_magic_link", "sign-in link token"),
    # --- Moved to Orchard 2026-12-15; the Coolify Sling copies are frozen ---
    _frozen("base_blueprint", "one_time_passwords", "secret", "one-time password"),
    _frozen("base_blueprint", "users", "hcb_access_token", "HCB OAuth token"),
    _frozen("base_blueprint", "users", "hcb_refresh_token", "HCB OAuth token"),
    _frozen("base_blueprint", "users", "identity_vault_access_token", "identity vault token"),
    _frozen("base_summer_of_making_2025", "magic_links", "token", "sign-in link token"),
    _frozen("base_summer_of_making_2025", "users", "identity_vault_access_token", "identity vault token"),
    _frozen("base_summer_of_making_2025", "users", "wrapped_share_token", "share link token"),
    # --- Moved to Orchard / decommissioned 2026-12-17; Coolify Sling copies are frozen ---
    _frozen("base_hcer_public_github_data", "access_tokens", "access_token", "GitHub OAuth token"),
    _frozen("base_stasis", "session", "token", "login session token"),
    _frozen("base_stasis", "verification", "value", "verification code"),
    # --- Ended program, mirror disabled ---
    _frozen("base_fallout", "collapse_timelapses", "session_token", "timelapse session token"),
    _frozen("base_fallout", "hcb_connections", "access_token", "HCB OAuth token"),
    _frozen("base_fallout", "hcb_connections", "refresh_token", "HCB OAuth token"),
    _frozen("base_fallout", "hcb_donation_requests", "token", "donation link token"),
    _frozen("base_fallout", "lookout_timelapses", "session_token", "timelapse session token"),
    _frozen("base_fallout", "pending_collaboration_invites", "token", "invite token"),
    _frozen("base_fallout", "project_time_audits", "token", "audit link token"),
    _frozen("base_fallout", "soup_campaign_recipients", "unsubscribe_token", "unsubscribe token"),
    _frozen("base_fallout", "soup_campaigns", "unsubscribe_token", "unsubscribe token"),
    _frozen("base_fallout", "users", "device_token", "push notification token"),
    _frozen("base_fallout", "users", "hca_token", "Hack Club Auth token"),
    _frozen("base_fallout", "users", "lapse_token", "Lapse token"),
    # --- Needed by its own sync ---
    SecretColumn("private", "quickbooks_oauth", "refresh_token", HIDE_ROWS, "QuickBooks OAuth refresh token"),
    SecretColumn(
        "private",
        "orchard_sync_targets",
        "encrypted_password",
        HIDE_ROWS,
        "Fernet-encrypted Orchard source DB credential",
    ),
)

DROPPED_COLUMNS: tuple[SecretColumn, ...] = tuple(
    c for c in SECRET_COLUMNS if c.treatment in (EXCLUDE_AT_SOURCE, DROP_FROZEN_COPY)
)
HIDDEN_TABLES: tuple[tuple[str, str], ...] = tuple(
    dict.fromkeys((c.schema, c.table) for c in SECRET_COLUMNS if c.treatment == HIDE_ROWS)
)


def excluded_columns(schema: str, table: str) -> list[str]:
    """Inventory columns a live sync must leave out of schema.table."""
    return [
        c.column
        for c in SECRET_COLUMNS
        if c.treatment == EXCLUDE_AT_SOURCE and c.schema == schema and c.table == table
    ]
