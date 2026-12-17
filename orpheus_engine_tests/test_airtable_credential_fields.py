"""The deterministic credential-field filter of the native Airtable sync.

Every warehouse reader can read base_airtable_raw_all_bases and the typed
base_airtable_<base> schemas, so credential fields never reach either. These
cases came with the retired 6-hourly raw all-bases sync, which used the same
rules (they were ported to orpheus_engine/defs/airtable_sync/fields.py).
Field names and values below are made up.
"""

from types import SimpleNamespace

import pytest

from orpheus_engine.defs.airtable_sync import fields as sync

def _f(fid, name, ftype, **options):
    return SimpleNamespace(
        id=fid, name=name, type=ftype, options=SimpleNamespace(**options) if options else None
    )

def _ids(*fields):
    return sync.credential_field_ids({f.id: f for f in fields})

@pytest.mark.parametrize(
    "name",
    [
        "token", "Token", "Auth Token", "Checkin Token", "Hackatime Token",
        "hackatimeAccessToken", "hca_access_token", "refreshToken", "oAuthToken",
        "Auth Token (from User)", "Showcase User Auth Tokens", "OTP", "shop_otp",
        "Password", "Wi-Fi Password", "password_hash", "Temporary Password",
        "Registration Passphrase", "API Key", "Host API Secret", "Secret",
        "Secret Code", "Voter Key", "auth_key", "Login Code", "Login Link",
        "magic_link", "summerCampMagicLink", "Verification Code", "sessionToken",
        "Cookie", "cookie", "Cookies", "Session Cookie", "session_cookie",
        "Set-Cookie", "Response - Set Cookie (Full)", "response_set_cookie_full",
        "Auth Cookie", "User Auth Cookie", "Cookie Header", "Authorization Header",
    ],
)
def test_credential_field_names_are_matched(name):
    assert sync.is_credential_field_name(name)

@pytest.mark.parametrize(
    "name",
    [
        "Name", "Email", "Tokens Earned", "Token Count", "token_usage",
        "Promo Code", "Zip Code", "Key Features", "Secret Shop", "secret_shop_access",
        "Token SHA-256", "hashed_token", "tokenHash", "_encrypted_idv_token",
        "shop_otp_expires_at", "OTPAttempts", "token_type", "Slack Token Scopes",
        "Automation - User clicked magic link via slack",
        "Keyboard", "Monkey", "Passage", "Tokyo",
        "Picture of Cookie Cutter", "Favorite Cookie", "Cookie Recipe",
        "Cookie Count", "Section Header", "Parental Authorization",
    ],
)
def test_non_credential_field_names_are_kept(name):
    assert not sync.is_credential_field_name(name)

@pytest.mark.parametrize("field_type", ["number", "checkbox", "dateTime", "multipleRecordLinks", "email"])
def test_types_that_cannot_hold_a_credential_are_kept(field_type):
    assert not sync.is_credential_field_name("Tokens", field_type)
    assert not sync.is_credential_field_name("Secret", field_type)

@pytest.mark.parametrize("field_type", ["singleLineText", "multilineText", "formula", "multipleLookupValues", "url", None])
def test_text_like_types_are_still_stripped(field_type):
    assert sync.is_credential_field_name("Auth Token", field_type)

def test_formula_and_lookup_fields_use_their_result_type():
    number_formula = SimpleNamespace(
        name="Tokens", type="formula", options=SimpleNamespace(result=SimpleNamespace(type="number"))
    )
    text_lookup = SimpleNamespace(
        name="Auth Token (from User)",
        type="multipleLookupValues",
        options=SimpleNamespace(result={"type": "singleLineText"}),
    )
    no_result = SimpleNamespace(name="token", type="formula", options=SimpleNamespace(result=None))
    plain = SimpleNamespace(name="Login Token", type="singleLineText")
    assert sync._effective_field_type(number_formula) == "number"
    assert sync._effective_field_type(text_lookup) == "singleLineText"
    assert sync._effective_field_type(no_result) == "formula"
    assert sync._effective_field_type(plain) == "singleLineText"
    assert not sync.is_credential_field_name("Tokens", sync._effective_field_type(number_formula))
    assert sync.is_credential_field_name("token", sync._effective_field_type(no_result))

@pytest.mark.parametrize(
    "name",
    [
        "magic_auth_link", "magic_auth_message", "Magic Sign In Link",
        "Login Email Link", "ShipStation Auth", "Auth", "Auth State", "OAuth State",
        "hackatime_keys", "sidekick_hackatime_keys", "Allowed Voter Keys",
        "Airtable Key", "Stream Key", "Host Key", "mc key", "Steam Game Key",
        "Generated API Key", "API Keys", "JWT", "jwt_token", "Brain Wifi Pass",
        "Wi-Fi Pass", "Venue WiFi Passwords", "Generated Password",
        "Password needs reset", "Token-generated", "Client Secrets",
        "Verification Codes", "hca_id_token", "verifyCode", "Webhook",
        "Slack Webhook URL",
    ],
)
def test_previously_missed_credential_names_are_matched(name):
    assert sync.is_credential_field_name(name)
    assert sync.is_credential_field_name(name, "singleLineText")

@pytest.mark.parametrize(
    "name",
    [
        "token_generated_at", "is_generated", "Generated At", "Primary Key",
        "Survey Key", "Submission Key", "Key", "Key Color", "auth_id",
        "Hack Club Auth ID", "Hack Club Auth Email", "Auth Provider",
        "Two-factor auth enabled", "Authed Account", "Author", "Authors",
        "Second Pass", "Pass 1 reviewer", "Bus Pass", "Wi-Fi SSID", "Public Key",
        "Session ID", "Secret Shop", "Secrets of the Game", "oauthScope",
        "Raw Webhook Events",
    ],
)
def test_lookalike_names_are_kept(name):
    assert not sync.is_credential_field_name(name)

def test_password_words_win_over_metadata_words_but_not_over_types():
    assert sync.is_credential_field_name("Generated Password")
    assert sync.is_credential_field_name("Password (generated)", "formula")
    # A checkbox cannot hold the password itself.
    assert not sync.is_credential_field_name("Password needs reset?", "checkbox")

def test_bare_auth_follows_field_type():
    assert sync.is_credential_field_name("Auth", "formula")
    assert sync.is_credential_field_name("Auth", "multilineText")
    assert not sync.is_credential_field_name("Auth", "checkbox")

def test_credential_named_link_field_is_left_out():
    # The case the type exemption missed: a link named "Auth Token" whose values
    # are record ids of a tokens table.
    link = _f("fldLink", "Auth Token", "multipleRecordLinks", linked_table_id="tblTokens")
    plural = _f("fldLinks", "Auth Tokens", "multipleRecordLinks", linked_table_id="tblTokens")
    other = _f("fldUser", "User", "multipleRecordLinks", linked_table_id="tblUsers")
    assert _ids(link, plural, other) == {"fldLink", "fldLinks"}
    # A link named for something else is kept, as is a non-derived number.
    assert not sync.is_credential_field_name("Tokens", "number")
    assert _ids(_f("fldN", "Tokens", "number")) == frozenset()

def test_raw_camel_case_options_are_read_too():
    token = SimpleNamespace(id="fldTok", name="OTP", type="singleLineText", options=None)
    lookup = SimpleNamespace(
        id="fldLk", name="Code (from Person)", type="multipleLookupValues",
        options={"recordLinkFieldId": "fldLink", "fieldIdInLinkedTable": "fldTok"},
    )
    assert sync.credential_field_ids({"fldTok": token, "fldLk": lookup}) == {"fldTok", "fldLk"}


@pytest.mark.parametrize("name", ["OTP", "otp", "TOTP", "2FA", "MFA", "Passcode", "Login OTP", "token", "Token"])
def test_number_fields_named_for_a_one_time_code_are_credentials(name):
    # One-time codes and singular numeric tokens (Milkyway "otp", Leaders Summit "token").
    assert sync.is_credential_field_name(name, "number")


@pytest.mark.parametrize("name", ["OTP Attempts", "otp_expires_at", "Tokens", "Secret", "Score", "OTP sent at"])
def test_other_number_fields_are_kept(name):
    assert not sync.is_credential_field_name(name, "number")
