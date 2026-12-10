from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
from dagster import build_asset_context

from orpheus_engine.defs.airtable_raw_all_bases import definitions as sync


@pytest.mark.parametrize("schema_fails", [False, True])
def test_discovered_names_reach_base_rows(monkeypatch, schema_fails):
    # Synthetic metadata spans two pages; ID-only bases have no name.
    infos = [
        {"id": "app_synthetic_a", "name": "Synthetic Base Alpha"},
        {"id": "app_synthetic_b", "name": "Synthetic Base Beta"},
    ]
    api = Mock()
    responses = [
        Mock(json=Mock(return_value={"bases": infos[:1], "offset": "page_two"})),
        Mock(json=Mock(return_value={"bases": infos[1:]})),
    ]
    api.session.get.side_effect = responses
    bases = {
        info["id"]: SimpleNamespace(
            id=info["id"],
            name=None,
            schema=Mock(return_value=SimpleNamespace(tables=[])),
        )
        for info in infos
    }
    if schema_fails:
        bases[infos[1]["id"]].schema.side_effect = ValueError("synthetic failure")
    api.base.side_effect = bases.__getitem__
    queue = Mock(skipped_records=0)
    monkeypatch.setattr(sync, "get_airtable_api", lambda: api)
    monkeypatch.setattr(sync, "get_db_connection", Mock())
    monkeypatch.setattr(sync, "ensure_schema_and_tables", Mock())
    monkeypatch.setattr(sync, "delete_stale_rows", Mock(return_value=(0, 0)))
    monkeypatch.setattr(sync, "WriteQueue", Mock(return_value=queue))
    monkeypatch.setattr(sync.time, "sleep", Mock())
    # Schema failures should reach the executor's error log without retry delays.
    monkeypatch.setattr(sync, "fetch_with_retry", lambda fn, **kwargs: fn())
    log = Mock()

    with build_asset_context() as context:
        # Keep Dagster's valid execution context while capturing sync log messages.
        monkeypatch.setattr(type(context), "log", property(lambda self: log))
        output = sync.airtable_raw_all_bases_sync(context)

    api.session.get.assert_has_calls(
        [
            call("https://api.airtable.com/v0/meta/bases", params={}),
            call("https://api.airtable.com/v0/meta/bases", params={"offset": "page_two"}),
        ],
        any_order=True,
    )
    expected = infos[:1] if schema_fails else infos
    assert sorted(queue.push_base.call_args_list) == sorted(
        call((info["id"], info["name"], "[]")) for info in expected
    )
    queue.flush_all.assert_called_once_with()
    assert output.metadata["base_errors"].value == int(schema_fails)
    if schema_fails:
        log.warning.assert_any_call(
            "Base Synthetic Base Beta (app_synthetic_b) failed: synthetic failure"
        )


# --- Values Postgres jsonb rejects --------------------------------------------
# One such record used to fail a whole mixed batch and drop other bases' rows.

import glob
import json
import os
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone

import psycopg2

LONE_HIGH_SURROGATE = "\ud83d"


def test_jsonb_safe_drops_nul_and_lone_surrogates():
    cleaned = sync._clean_record_fields(
        {
            "Name": f"a\x00b{LONE_HIGH_SURROGATE}c",
            "Tags": [f"x{LONE_HIGH_SURROGATE}", {"k\x00": "v\x00"}],
            "Emoji": "ok \U0001F600",
            "Count": 3,
        }
    )
    assert cleaned["Name"] == "ab\ufffdc"
    assert cleaned["Tags"] == ["x\ufffd", {"k": "v"}]
    assert cleaned["Emoji"] == "ok \U0001F600"
    assert cleaned["Count"] == 3
    json.dumps(cleaned).encode("utf-8")


def test_literal_backslash_u0000_text_stays_valid_json():
    # The old json.dumps(...).replace("\\u0000", "") cut this text's escape in
    # half and produced invalid JSON.
    text = "path C:\\u0000\\file"
    dumped = json.dumps(sync._clean_record_fields({"f": text}))
    assert json.loads(dumped) == {"f": text}


def _pg_bin_dir():
    initdb = shutil.which("initdb")
    if initdb and shutil.which("pg_ctl"):
        return os.path.dirname(initdb)
    for bindir in sorted(glob.glob("/usr/lib/postgresql/*/bin"), reverse=True):
        if os.path.exists(os.path.join(bindir, "initdb")):
            return bindir
    return None


@pytest.fixture(scope="module")
def pg_socket_dir():
    bindir = _pg_bin_dir()
    if not bindir:
        pytest.skip("initdb/pg_ctl not installed")
    tmp = tempfile.mkdtemp(prefix="at_raw_pg_")
    datadir = os.path.join(tmp, "data")
    subprocess.run(
        [os.path.join(bindir, "initdb"), "-D", datadir, "-U", "postgres", "--auth=trust"],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [
            os.path.join(bindir, "pg_ctl"), "-D", datadir, "-w",
            "-l", os.path.join(tmp, "log"),
            "-o", f"-c listen_addresses='' -k {tmp}",
            "start",
        ],
        check=True,
        capture_output=True,
    )
    try:
        yield tmp
    finally:
        subprocess.run(
            [os.path.join(bindir, "pg_ctl"), "-D", datadir, "-m", "immediate", "stop"],
            capture_output=True,
        )
        shutil.rmtree(tmp, ignore_errors=True)


def test_bad_row_does_not_drop_other_bases_rows(monkeypatch, pg_socket_dir):
    connect = lambda: psycopg2.connect(host=pg_socket_dir, user="postgres", dbname="postgres")
    monkeypatch.setattr(sync, "get_db_connection", connect)
    conn = connect()
    try:
        sync.ensure_schema_and_tables(conn)
    finally:
        conn.close()

    log = Mock()
    queue = sync.WriteQueue(datetime.now(timezone.utc), log)
    good = [("app_other", "tbl_a", f"rec{i}", json.dumps({"n": i})) for i in range(3)]
    cleaned = json.dumps(sync._clean_record_fields({"t": LONE_HIGH_SURROGATE}))
    # A raw lone-surrogate escape, as the old code sent it; jsonb rejects it.
    bad = ("app_bad", "tbl_b", "rec_bad", '{"t": "\\ud83d"}')
    queue.push_records(good[:2] + [bad, ("app_bad", "tbl_b", "rec_ok", cleaned)] + good[2:])
    queue.flush_all()

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT base_id, record_id FROM {sync.SCHEMA_NAME}.records ORDER BY 1, 2")
            stored = cur.fetchall()
    finally:
        conn.close()
    assert stored == [
        ("app_bad", "rec_ok"),
        ("app_other", "rec0"),
        ("app_other", "rec1"),
        ("app_other", "rec2"),
    ]
    assert queue.skipped_records == 1


# --- Credential-named fields --------------------------------------------------
# Every warehouse reader can read airtable_raw_all_bases, so credential fields
# never reach records.fields. Field names and values below are made up.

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


def test_clean_record_fields_strips_credentials_using_schema_types():
    fields = {
        "Name": "Example Person",
        "Auth Token": "placeholder-token-value",
        "Tokens": 12,  # a number field: a currency, not a credential
        "OTP": "000000",
        "Unlisted Password": "placeholder",  # not in the schema: judged by name
    }
    field_types = {"Name": "singleLineText", "Auth Token": "singleLineText", "Tokens": "number", "OTP": "singleLineText"}
    assert sync._clean_record_fields(fields, field_types) == {"Name": "Example Person", "Tokens": 12}
    # Without a schema, names alone decide.
    assert sync._clean_record_fields(fields) == {"Name": "Example Person"}


def test_streamed_rows_never_carry_credential_values():
    pages = [[
        {"id": "rec1", "fields": {"Name": "One", "Login Token": "placeholder-secret-1"}},
        {"id": "rec2", "fields": {"Name": "Two", "Login Token": "placeholder-secret-2", "Score": 3}},
    ]]
    table = Mock(iterate=Mock(return_value=iter(pages)))
    queue = Mock()
    count = sync._stream_table_records(
        table, "app1", "tbl1", queue, {"Name": "singleLineText", "Login Token": "singleLineText", "Score": "number"}
    )
    assert count == 2
    rows = [r for c in queue.push_records.call_args_list for r in c.args[0]]
    assert [json.loads(r[3]) for r in rows] == [{"Name": "One"}, {"Name": "Two", "Score": 3}]
    assert all("placeholder-secret" not in r[3] for r in rows)


def test_process_base_passes_field_types_and_counts_left_out_fields(monkeypatch):
    field = lambda name, ftype: SimpleNamespace(id=f"fld_{name}", name=name, type=ftype)
    table_schema = SimpleNamespace(
        id="tbl1",
        name="Users",
        fields=[field("Name", "singleLineText"), field("Auth Token", "singleLineText"), field("Tokens", "number")],
    )
    pages = [[{"id": "rec1", "fields": {"Name": "One", "Auth Token": "placeholder", "Tokens": 5}}]]
    base = SimpleNamespace(
        id="app1",
        schema=Mock(return_value=SimpleNamespace(tables=[table_schema])),
        table=Mock(return_value=Mock(iterate=Mock(return_value=iter(pages)))),
    )
    monkeypatch.setattr(sync, "fetch_with_retry", lambda fn, **kwargs: fn())
    queue = Mock()
    log = Mock()
    stats = sync.process_base(base, "Synthetic Base", queue, log)
    assert stats["credential_fields"] == 1
    rows = [r for c in queue.push_records.call_args_list for r in c.args[0]]
    assert json.loads(rows[0][3]) == {"Name": "One", "Tokens": 5}
    # The schema row keeps the field, so it stays discoverable.
    schema_json = json.loads(queue.push_base.call_args.args[0][2])
    assert [f["name"] for f in schema_json[0]["fields"]] == ["Name", "Auth Token", "Tokens"]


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



# Names that once slipped through: words between a pair, plurals, service keys,
# bare "auth", JWTs, Wi-Fi passes, and metadata words next to password words.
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


# --- Lookup, rollup, formula and link fields (credential_field_ids) -----------
# A derived or link field is left out when its own name is a credential name,
# whatever its result type, and a lookup, rollup or formula is also left out
# when a field it reads is a credential. Field names and ids are made up.

def _f(fid, name, ftype, **options):
    return SimpleNamespace(
        id=fid, name=name, type=ftype, options=SimpleNamespace(**options) if options else None
    )


def _ids(*fields):
    return sync.credential_field_ids({f.id: f for f in fields})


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


@pytest.mark.parametrize(
    "result_type", ["multipleRecordLinks", "number", "checkbox", "singleLineText", None]
)
@pytest.mark.parametrize("ftype", ["multipleLookupValues", "rollup", "formula"])
def test_derived_field_named_for_a_credential_is_left_out_whatever_its_result(ftype, result_type):
    result = SimpleNamespace(type=result_type) if result_type else None
    field = _f("fldD", "Auth Token", ftype, result=result)
    assert _ids(field) == {"fldD"}


def test_lookup_of_a_credential_field_is_left_out_whatever_its_name():
    token = _f("fldTok", "Token", "singleLineText")
    link = _f("fldLink", "Code Record", "multipleRecordLinks", linked_table_id="tblTokens")
    lookup = _f(
        "fldLk", "Value (from Code Record)", "multipleLookupValues",
        record_link_field_id="fldLink", field_id_in_linked_table="fldTok",
        result=SimpleNamespace(type="singleLineText"),
    )
    assert _ids(token, link, lookup) == {"fldTok", "fldLk"}


def test_rollup_and_formula_inherit_from_the_fields_they_read():
    token = _f("fldTok", "Login Token", "singleLineText")
    link = _f("fldLink", "Person", "multipleRecordLinks", linked_table_id="tblPeople")
    rollup = _f(
        "fldRu", "Joined", "rollup",
        record_link_field_id="fldLink", field_id_in_linked_table="fldTok",
        referenced_field_ids=["fldTok"], result=SimpleNamespace(type="number"),
    )
    formula = _f(
        "fldFx", "Sign-in URL", "formula",
        referenced_field_ids=["fldTok"], result=SimpleNamespace(type="singleLineText"),
    )
    assert _ids(token, link, rollup, formula) == {"fldTok", "fldRu", "fldFx"}


def test_chained_lookups_and_formulas_are_followed():
    secret = _f("fldS", "API Secret", "singleLineText")
    f1 = _f("fldF1", "Combined", "formula", referenced_field_ids=["fldS"])
    lk = _f("fldL", "Combined (from Host)", "multipleLookupValues",
            record_link_field_id="fldLnk", field_id_in_linked_table="fldF1")
    f2 = _f("fldF2", "Display", "formula", referenced_field_ids=["fldL"])
    lnk = _f("fldLnk", "Host", "multipleRecordLinks", linked_table_id="tblHosts")
    assert _ids(secret, f1, lk, f2, lnk) == {"fldS", "fldF1", "fldL", "fldF2"}


def test_lookups_through_a_credential_named_link_of_safe_fields_are_kept():
    # The link "Auth Tokens" is left out, but a lookup of the tokens' Created
    # date through it reads only the date: the link is not a source. (Airtable's
    # default name, "Created (from Auth Tokens)", would match by its own name.)
    created = _f("fldC", "Created", "dateTime")
    link = _f("fldLink", "Auth Tokens", "multipleRecordLinks", linked_table_id="tblTokens")
    lookup = _f("fldLk", "Issued On", "multipleLookupValues",
                record_link_field_id="fldLink", field_id_in_linked_table="fldC",
                result=SimpleNamespace(type="dateTime"))
    rollup = _f("fldRu", "Latest login", "rollup",
                record_link_field_id="fldLink", field_id_in_linked_table="fldC",
                referenced_field_ids=["fldLink", "fldC"])
    assert _ids(created, link, lookup, rollup) == {"fldLink"}
    default_named = _f("fldLk2", "Created (from Auth Tokens)", "multipleLookupValues",
                       record_link_field_id="fldLink", field_id_in_linked_table="fldC")
    assert _ids(created, link, default_named) == {"fldLink", "fldLk2"}


def test_derived_fields_of_safe_sources_keep_their_result_type_rules():
    count = _f("fldN", "Tokens Earned", "number")
    lookup = _f("fldLk", "Tokens Earned (from Users)", "multipleLookupValues",
                field_id_in_linked_table="fldN", result=SimpleNamespace(type="number"))
    formula = _f("fldFx", "Score", "formula", referenced_field_ids=["fldN"])
    # A number field called "Tokens" is not a credential, so a lookup of it is not.
    tokens = _f("fldT", "Tokens", "number")
    lk2 = _f("fldLk2", "Balance (from Users)", "multipleLookupValues", field_id_in_linked_table="fldT")
    assert _ids(count, lookup, formula, tokens, lk2) == frozenset()


def test_reference_cycles_and_missing_sources_do_not_break_matching():
    a = _f("fldA", "A", "formula", referenced_field_ids=["fldB"])
    b = _f("fldB", "B", "formula", referenced_field_ids=["fldA", "fldGone"])
    assert _ids(a, b) == frozenset()
    c = _f("fldC", "C", "formula", referenced_field_ids=["fldD"])
    d = _f("fldD", "D", "formula", referenced_field_ids=["fldC", "fldP"])
    p = _f("fldP", "Password", "singleLineText")
    assert _ids(c, d, p) == {"fldC", "fldD", "fldP"}


def test_raw_camel_case_options_are_read_too():
    token = SimpleNamespace(id="fldTok", name="OTP", type="singleLineText", options=None)
    lookup = SimpleNamespace(
        id="fldLk", name="Code (from Person)", type="multipleLookupValues",
        options={"recordLinkFieldId": "fldLink", "fieldIdInLinkedTable": "fldTok"},
    )
    assert sync.credential_field_ids({"fldTok": token, "fldLk": lookup}) == {"fldTok", "fldLk"}


def test_process_base_leaves_out_link_and_derived_values_and_reports_keys(monkeypatch):
    users = SimpleNamespace(id="tblUsers", name="Users", fields=[
        _f("fldName", "Name", "singleLineText"),
        _f("fldAT", "Auth Tokens", "multipleRecordLinks", linked_table_id="tblTokens"),
        _f("fldLk", "Value (from Auth Tokens)", "multipleLookupValues",
           record_link_field_id="fldAT", field_id_in_linked_table="fldTok",
           result=SimpleNamespace(type="singleLineText")),
        _f("fldCr", "Issued On", "multipleLookupValues",
           record_link_field_id="fldAT", field_id_in_linked_table="fldCreated",
           result=SimpleNamespace(type="dateTime")),
    ])
    tokens = SimpleNamespace(id="tblTokens", name="Tokens", fields=[
        _f("fldTok", "Token", "singleLineText"),
        _f("fldCreated", "Created", "dateTime"),
    ])
    pages = {
        "tblUsers": [[{"id": "rec1", "fields": {
            "Name": "One", "Auth Tokens": ["recAAAAAAAAAAAAAA"],
            "Value (from Auth Tokens)": ["placeholder-secret"], "Issued On": ["2026-01-01"],
        }}]],
        "tblTokens": [[{"id": "rec2", "fields": {"Token": "placeholder-secret", "Created": "2026-01-01"}}]],
    }
    base = SimpleNamespace(
        id="app1",
        schema=Mock(return_value=SimpleNamespace(tables=[users, tokens])),
        table=Mock(side_effect=lambda tid: Mock(iterate=Mock(return_value=iter(pages[tid])))),
    )
    monkeypatch.setattr(sync, "fetch_with_retry", lambda fn, **kwargs: fn())
    monkeypatch.setattr(sync.time, "sleep", Mock())
    queue = Mock()
    stats = sync.process_base(base, "Synthetic Base", queue, Mock())
    rows = [r for c in queue.push_records.call_args_list for r in c.args[0]]
    assert [json.loads(r[3]) for r in rows] == [
        {"Name": "One", "Issued On": ["2026-01-01"]},
        {"Created": "2026-01-01"},
    ]
    assert all("placeholder-secret" not in r[3] for r in rows)
    assert stats["credential_fields"] == 3
    assert stats["left_out_keys"] == [
        ("app1", "tblUsers", ["Auth Tokens", "Value (from Auth Tokens)"]),
        ("app1", "tblTokens", ["Token"]),
    ]


def test_records_with_left_out_keys_counts_without_reading_values(pg_socket_dir):
    connect = lambda: psycopg2.connect(host=pg_socket_dir, user="postgres", dbname="postgres")
    conn = connect()
    try:
        sync.ensure_schema_and_tables(conn)
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE {sync.SCHEMA_NAME}.records")
            cur.executemany(
                f"INSERT INTO {sync.SCHEMA_NAME}.records (base_id, table_id, record_id, fields) "
                "VALUES (%s, %s, %s, %s::jsonb)",
                [
                    ("appA", "tbl1", "rec1", json.dumps({"Name": "x"})),
                    ("appA", "tbl1", "rec2", json.dumps({"Auth Token": ["recX"]})),
                    ("appA", "tbl1", "rec3", json.dumps({"Token": "placeholder"})),
                    ("appA", "tbl2", "rec4", json.dumps({"Auth Token": ["recY"]})),  # not left out there
                    ("appB", "tbl1", "rec5", json.dumps({"Name": "y"})),
                ],
            )
        conn.commit()
        assert sync.records_with_left_out_keys(conn, []) == []
        assert sync.records_with_left_out_keys(
            conn, [("appA", "tbl1", ["Auth Token", "Token"]), ("appB", "tbl1", ["OTP"])]
        ) == [("appA", "tbl1", 2)]
        assert sync.records_with_left_out_keys(conn, [("appB", "tbl1", ["OTP"])]) == []
    finally:
        conn.close()


def test_sync_fails_after_writing_when_a_left_out_key_is_still_stored(monkeypatch):
    api = Mock()
    api.session.get.return_value = Mock(json=Mock(return_value={"bases": [{"id": "app1", "name": "B"}]}))
    api.base.return_value = SimpleNamespace(id="app1")
    queue = Mock(skipped_records=0)
    monkeypatch.setattr(sync, "get_airtable_api", lambda: api)
    monkeypatch.setattr(sync, "get_db_connection", Mock())
    monkeypatch.setattr(sync, "ensure_schema_and_tables", Mock())
    monkeypatch.setattr(sync, "delete_stale_rows", Mock(return_value=(0, 0)))
    monkeypatch.setattr(sync, "WriteQueue", Mock(return_value=queue))
    monkeypatch.setattr(sync, "fetch_with_retry", lambda fn, **kwargs: fn())
    stats = {"tables": 1, "fields": 2, "records": 3, "table_errors": 0, "credential_fields": 1,
             "left_out_keys": [("app1", "tbl1", ["Auth Token"])]}
    monkeypatch.setattr(sync, "process_base", Mock(return_value=stats))

    check = Mock(return_value=[])
    monkeypatch.setattr(sync, "records_with_left_out_keys", check)
    with build_asset_context() as context:
        output = sync.airtable_raw_all_bases_sync(context)
    assert check.call_args.args[1] == [("app1", "tbl1", ["Auth Token"])]
    assert output.metadata["records_with_left_out_keys"].value == 0

    check.return_value = [("app1", "tbl1", 3)]
    with build_asset_context() as context:
        with pytest.raises(sync.Failure) as failure:
            sync.airtable_raw_all_bases_sync(context)
    assert "3 stored records" in failure.value.description
    queue.flush_all.assert_called()


def test_number_or_checkbox_fields_left_out_by_name_do_not_pass_it_on():
    # "Is Token Set" is left out by its own name, but formulas reading the
    # boolean, or a "tokens" count, get no credential from it.
    flag = _f("fldFlag", "Is Token Set", "formula", result=SimpleNamespace(type="checkbox"))
    body = _f("fldBody", "Status Text", "formula", referenced_field_ids=["fldFlag"])
    count = _f("fldCnt", "tokens", "formula", result=SimpleNamespace(type="number"))
    total = _f("fldTot", "Total", "formula", referenced_field_ids=["fldCnt"])
    assert _ids(flag, body, count, total) == {"fldFlag", "fldCnt"}
    # A link named for a credential does pass it on to a formula that reads it.
    link = _f("fldL", "Auth Tokens", "multipleRecordLinks", linked_table_id="tblTokens")
    shown = _f("fldS", "Shown", "formula", referenced_field_ids=["fldL"])
    assert _ids(link, shown) == {"fldL", "fldS"}
