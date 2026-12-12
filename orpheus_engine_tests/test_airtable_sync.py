"""Unit and real-Postgres tests for orpheus_engine.defs.airtable_sync (Phase 1).

Strictly synthetic fixtures (public repo): example.test emails, made-up ids.
"""

from __future__ import annotations

import ast
import copy
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg2
import pytest

from orpheus_engine.defs.airtable_sync import (
    AirtableApiError,
    AirtableApprovalError,
    AirtableClient,
    AirtableSyncSettings,
    BaseInfo,
    CatalogField,
    DualRateLimiter,
    InvalidRedactRule,
    apply_airtable_approval_spec,
    apply_base_catalog_snapshot,
    apply_redact_rules,
    approved_request_field_ids,
    attachment_field_ids,
    classify_table,
    compile_linear,
    compute_table_schema_fingerprint,
    extract_base_id,
    is_sensitive_field_name,
    list_pending_airtable_reviews,
    parse_retry_after,
    record_pat_access_missing,
    redact_secrets,
    resolve_airtable_grants,
    sanitize_attachments,
    sync_airtable_catalog,
    sync_airtable_permissions,
    validate_redact_rule,
)
from orpheus_engine.defs.airtable_sync.approvals import AirtableApproval
from orpheus_engine.defs.orchard_sync.permissions import sync_orchard_permissions
from orpheus_engine.permission_grants import ensure_permission_schema
from orpheus_engine_tests.test_orchard_permissions import FakeOrchardClient, _world
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)

REPO_ROOT = Path(__file__).resolve().parents[1]
FAKE_PAT = "pat" + "A1b2C3d4E5f6G7" + "." + "0123456789abcdef" * 4
BASE = "appSynthBase00001"
BASE2 = "appSynthBase00002"
TBL = "tblSynthTable0001"
TBL2 = "tblSynthTable0002"


# --- Fakes --------------------------------------------------------------------------------

class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0
        self.slept: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


class FakeResponse:
    def __init__(self, status: int, body: Any = None, headers: dict[str, str] | None = None):
        self.status_code = status
        self._body = body if body is not None else {}
        self.headers = headers or {}
        self.text = json.dumps(self._body)
        self.content = self.text.encode()

    def json(self) -> Any:
        return self._body


class FakeSession:
    def __init__(self, responses: list[FakeResponse] | None = None, default: FakeResponse | None = None):
        self.responses = list(responses or [])
        self.default = default or FakeResponse(200, {"ok": True})
        self.calls: list[dict[str, Any]] = []

    def request(self, method, url, params=None, json=None, headers=None, timeout=None):
        self.calls.append({"method": method, "url": url, "params": params, "json": json, "headers": headers})
        return self.responses.pop(0) if self.responses else self.default


def _settings(**kw: Any) -> AirtableSyncSettings:
    base = dict(
        global_rate_per_s=4.0, global_burst=4, per_base_rate_per_s=2.0, per_base_burst=2,
        backoff_base_s=0.5, backoff_max_s=8.0, recovery_successes=3, max_retries=4,
    )
    base.update(kw)
    return AirtableSyncSettings(**base)


def _client(session: FakeSession, clock: FakeClock, **kw: Any) -> AirtableClient:
    settings = _settings(**kw)
    limiter = DualRateLimiter(settings, clock=clock, sleep=clock.sleep)
    import random

    return AirtableClient(FAKE_PAT, settings, session=session, limiter=limiter, sleep=clock.sleep, rng=random.Random(7))


# --- Rate limiter & HTTP ------------------------------------------------------------------

def test_extract_base_id_matches_email_tools_patterns():
    assert extract_base_id(f"/v0/meta/bases/{BASE}/tables") == BASE
    assert extract_base_id(f"/v0/meta/bases/{BASE}") == BASE
    assert extract_base_id(f"/v0/bases/{BASE}/webhooks/achX") == BASE
    assert extract_base_id(f"/v0/{BASE}/{TBL}?fields[]=fldA") == BASE
    assert extract_base_id(f"https://api.airtable.com/v0/{BASE}/{TBL}/listRecords") == BASE
    assert extract_base_id("/v0/meta/bases") is None
    assert extract_base_id("/v0/meta/enterpriseAccounts/entX/users") is None
    assert extract_base_id("/v0/meta/workspaces/wspX") is None


def test_dual_token_bucket_global_and_per_base():
    clock = FakeClock()
    limiter = DualRateLimiter(_settings(), clock=clock, sleep=clock.sleep)
    # Per-base burst is 2: the third request on the same base waits 1/rate = 0.5s.
    assert limiter.acquire(BASE) == 0 and limiter.acquire(BASE) == 0
    assert limiter.acquire(BASE) == pytest.approx(0.5)
    # Each base has its own bucket, but the global bucket (burst 4, 4/s) is shared:
    # four different bases go at once, the fifth waits 1/4 s for a global token.
    fresh_clock = FakeClock()
    shared = DualRateLimiter(_settings(), clock=fresh_clock, sleep=fresh_clock.sleep)
    assert [shared.acquire(f"appSynthMany{i:05d}") for i in range(4)] == [0, 0, 0, 0]
    assert shared.acquire("appSynthMany00004") == pytest.approx(0.25)
    # Requests that name no base (meta/enterprise endpoints) use only the global bucket.
    assert shared.acquire(None) == pytest.approx(0.25)
    # Over a long run the per-base rate holds: 20 requests on one base take ~10s at 2 req/s.
    clock2 = FakeClock()
    lim2 = DualRateLimiter(_settings(global_rate_per_s=50.0, global_burst=50), clock=clock2, sleep=clock2.sleep)
    start = clock2.now
    for _ in range(20):
        lim2.acquire(BASE)
    assert clock2.now - start == pytest.approx((20 - 2) / 2.0)


def test_429_status_honours_retry_after_and_throttles_the_base_adaptively():
    clock = FakeClock()
    session = FakeSession([
        FakeResponse(429, {"errors": [{"error": "RATE_LIMIT_REACHED"}]}, {"Retry-After": "3"}),
        FakeResponse(200, {"records": []}),
    ])
    client = _client(session, clock)
    assert client.request("GET", f"/v0/{BASE}/{TBL}") == {"records": []}
    assert client.stats["retries_429"] == 1 and len(session.calls) == 2
    assert sum(clock.slept) >= 3.0  # waited at least Retry-After
    rate = client.limiter.base_rate(BASE)
    assert 0.5 <= rate <= 1.0
    # Another 429 halves again, never below the floor.
    session.responses = [FakeResponse(429, {}, {}), FakeResponse(429, {}, {}), FakeResponse(200, {})]
    client.request("GET", f"/v0/{BASE}/{TBL}")
    assert client.limiter.base_rate(BASE) == pytest.approx(0.5)
    # Gradual recovery: every `recovery_successes` successes multiply the rate by 1.25.
    for _ in range(3):
        client.request("GET", f"/v0/{BASE}/{TBL}")
    assert client.limiter.base_rate(BASE) == pytest.approx(0.625)
    for _ in range(60):
        client.request("GET", f"/v0/{BASE}/{TBL}")
    assert client.limiter.base_rate(BASE) == pytest.approx(2.0)
    # Other bases were never throttled.
    assert client.limiter.base_rate(BASE2) == pytest.approx(2.0)


def test_429_text_in_an_error_body_does_not_trigger_backoff():
    clock = FakeClock()
    session = FakeSession([
        FakeResponse(422, {"error": {"type": "INVALID_REQUEST", "message": "value 429 is invalid (HTTP 429?)"}}),
    ])
    client = _client(session, clock)
    with pytest.raises(AirtableApiError) as info:
        client.request("GET", f"/v0/{BASE}/{TBL}")
    assert info.value.status_code == 422 and info.value.error_type == "INVALID_REQUEST"
    assert client.stats["retries_429"] == 0 and len(session.calls) == 1
    assert sum(clock.slept) == 0
    assert client.limiter.base_rate(BASE) == pytest.approx(2.0)
    # A 200 whose body mentions 429 is just data.
    session.responses = [FakeResponse(200, {"records": [{"id": "rec429", "fields": {"n": "429"}}]})]
    assert client.request("GET", f"/v0/{BASE}/{TBL}")["records"][0]["id"] == "rec429"
    assert client.stats["retries_429"] == 0


def test_429_retries_exhausted_and_5xx_retry():
    clock = FakeClock()
    session = FakeSession(default=FakeResponse(429, {}, {"Retry-After": "1"}))
    client = _client(session, clock, max_retries=2)
    with pytest.raises(AirtableApiError) as info:
        client.request("GET", "/v0/meta/bases")
    assert info.value.status_code == 429 and len(session.calls) == 3
    session2 = FakeSession([FakeResponse(503, {}), FakeResponse(200, {"bases": []})])
    client2 = _client(session2, FakeClock())
    assert client2.request("GET", "/v0/meta/bases") == {"bases": []}
    assert client2.stats["retries_5xx"] == 1


def test_parse_retry_after_seconds_and_http_date():
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    assert parse_retry_after("30") == 30.0
    assert parse_retry_after("1.5") == 1.5
    assert parse_retry_after("Thu, 10 Dec 2026 12:00:10 GMT", now=now) == pytest.approx(10.0)
    assert parse_retry_after("garbage") is None and parse_retry_after(None) is None
    assert parse_retry_after("-4") == 0.0
    assert parse_retry_after("99999") == 300.0


def test_error_messages_never_carry_the_token():
    session = FakeSession([FakeResponse(403, {"error": {"type": "NOT_AUTHORIZED", "message": f"bad token {FAKE_PAT}"}})])
    client = _client(session, FakeClock())
    with pytest.raises(AirtableApiError) as info:
        client.request("GET", f"/v0/meta/bases/{BASE}/tables")
    assert FAKE_PAT not in str(info.value)
    assert "Authorization" not in repr(client) and FAKE_PAT not in repr(client)
    assert session.calls[0]["headers"]["Authorization"] == f"Bearer {FAKE_PAT}"


def test_list_records_falls_back_to_post_for_long_field_lists():
    session = FakeSession(default=FakeResponse(200, {"records": [], "offset": None}))
    client = _client(session, FakeClock())
    short = [f"fld{i:014d}" for i in range(5)]
    client.list_records_page(BASE, TBL, field_ids=short)
    call = session.calls[-1]
    assert call["method"] == "GET" and call["url"].endswith(f"/v0/{BASE}/{TBL}")
    assert [v for k, v in call["params"] if k == "fields[]"] == short
    assert ("returnFieldsByFieldId", "true") in call["params"]

    many = [f"fld{i:014d}" for i in range(400)]  # ~10 KB of fields[] query string
    method, path, params, body = client.list_records_request(BASE, TBL, field_ids=many, offset="itrX/recY")
    assert (method, path, params) == ("POST", f"/v0/{BASE}/{TBL}/listRecords", None)
    assert body["fields"] == many and body["offset"] == "itrX/recY" and body["returnFieldsByFieldId"] is True
    client.list_records_page(BASE, TBL, field_ids=many)
    call = session.calls[-1]
    assert call["method"] == "POST" and call["url"].endswith("/listRecords") and call["json"]["fields"] == many
    assert client.stats["post_list_records"] == 1
    # The POST counts against the same base bucket.
    assert extract_base_id(f"/v0/{BASE}/{TBL}/listRecords") == BASE


def test_iter_records_follows_offsets():
    session = FakeSession([
        FakeResponse(200, {"records": [{"id": "rec1"}], "offset": "o1"}),
        FakeResponse(200, {"records": [{"id": "rec2"}]}),
    ])
    client = _client(session, FakeClock())
    assert [r["id"] for r in client.iter_records(BASE, TBL)] == ["rec1", "rec2"]
    assert ("offset", "o1") in session.calls[1]["params"]


# --- Attachments ------------------------------------------------------------------------

SCHEMA_FIELDS = [
    {"id": "fldName", "name": "Name", "type": "singleLineText"},
    {"id": "fldFiles", "name": "Files", "type": "multipleAttachments"},
    {"id": "fldLink", "name": "Website", "type": "url"},
    {"id": "fldButton", "name": "Open", "type": "button"},
    {"id": "fldLookupFiles", "name": "Linked files", "type": "multipleLookupValues",
     "options": {"result": {"type": "multipleAttachments"}, "recordLinkFieldId": "fldLinkRec",
                 "fieldIdInLinkedTable": "fldOtherFiles"}},
    {"id": "fldLookupText", "name": "Linked text", "type": "multipleLookupValues",
     "options": {"result": {"type": "singleLineText"}}},
]


def test_attachment_sanitizer_strips_signed_urls_only_on_attachment_fields():
    attachment = {
        "id": "attX", "url": "https://v5.airtableusercontent.example.test/signed", "filename": "a.png",
        "size": 10, "type": "image/png", "width": 2, "height": 3,
        "thumbnails": {"small": {"url": "https://signed.example.test/s", "width": 1, "height": 1}},
    }
    fields = {
        "fldName": "Example",
        "fldFiles": [attachment],
        "fldLink": "https://example.test/page",
        "fldButton": {"label": "Open", "url": "https://example.test/button"},
        "fldLookupFiles": [attachment],
        "fldLookupText": [{"url": "https://example.test/not-an-attachment"}],
    }
    ids = attachment_field_ids(SCHEMA_FIELDS)
    assert ids == {"fldFiles", "fldLookupFiles"}
    out = sanitize_attachments(fields, ids)
    expected = {"id": "attX", "filename": "a.png", "size": 10, "type": "image/png", "width": 2, "height": 3}
    assert out["fldFiles"] == [expected] and out["fldLookupFiles"] == [expected]
    # Generic url keys elsewhere are preserved untouched.
    assert out["fldLink"] == "https://example.test/page"
    assert out["fldButton"] == {"label": "Open", "url": "https://example.test/button"}
    assert out["fldLookupText"] == [{"url": "https://example.test/not-an-attachment"}]
    assert fields["fldFiles"][0]["url"]  # input not mutated


# --- Redaction ----------------------------------------------------------------------------

def test_secret_redaction():
    text = (
        f"Authorization: Bearer {FAKE_PAT} dsn=postgres://sync:s3cr3t-value@db.example.test/wh "
        "password=hunter2&x=1 legacy keyAAAAAAAAAAAAAA"
    )
    out = redact_secrets(text, ("extra-secret",))
    for secret in (FAKE_PAT, "s3cr3t-value", "hunter2", "keyAAAAAAAAAAAAAA"):
        assert secret not in out
    assert "db.example.test" in out
    assert redact_secrets("only extra-secret here", ("extra-secret",)) == "only [REDACTED] here"


def test_redaction_is_linear_time_and_redos_resistant():
    evil = compile_linear("(a+)+$")
    payload = "a" * 200_000 + "!"
    start = time.perf_counter()
    assert evil.search(payload) is None
    rule = validate_redact_rule({"pattern": "(x+x+)+y", "replacement": "-", "flags": "g"})
    assert apply_redact_rules("x" * 100_000, [rule]) == "x" * 100_000
    assert redact_secrets("a" * 200_000 + "password=" + "b" * 50_000)
    assert time.perf_counter() - start < 1.0  # milliseconds in practice; a backtracking engine takes forever


def test_redact_rule_validation_and_application():
    rules = [validate_redact_rule({"pattern": r"\d{3}-(\d{4})", "replacement": r"***-\1", "flags": "g"})]
    assert apply_redact_rules("Call 555-1234 or 555-9999", rules) == "Call ***-1234 or ***-9999"
    assert apply_redact_rules(["a 555-1234", 7], rules) == ["a ***-1234", 7]
    first_only = [{"pattern": "a", "replacement": "b", "flags": ""}]
    assert apply_redact_rules("aaa", first_only) == "baa"
    assert apply_redact_rules("ABC abc", [{"pattern": "abc", "replacement": "-", "flags": "gi"}]) == "- -"
    for bad in (
        {"pattern": "(?<=a)b", "replacement": ""},          # lookaround: RE2 refuses
        {"pattern": r"(a)\1", "replacement": ""},           # backreference: RE2 refuses
        {"pattern": "a", "replacement": r"\2"},             # missing group
        {"pattern": "(?P<x>a)", "replacement": r"\g<y>"},   # missing named group
        {"pattern": "a", "replacement": "", "flags": "gx"},  # unsupported flag
        {"pattern": "a", "replacement": "", "flags": "gg"},  # duplicate flag
        {"pattern": "", "replacement": ""},
        {"pattern": "a"},
        "not-an-object",
    ):
        with pytest.raises(InvalidRedactRule):
            validate_redact_rule(bad)


def test_settings_repr_redacts_tokens_and_dsn():
    settings = AirtableSyncSettings.from_env({
        "AIRTABLE_PERSONAL_ACCESS_TOKEN": FAKE_PAT,
        "AIRTABLE_ENTERPRISE_PAT": "synthetic-enterprise-pat",
        "AIRTABLE_ENTERPRISE_ACCOUNT_ID": "entSynthetic0001",
        "WAREHOUSE_COOLIFY_URL": "postgres://u:synthetic-db-password@h/db",
        "AIRTABLE_SYNC_PER_BASE_RATE_PER_S": "1.5",
    })
    for text in (repr(settings), str(settings), f"{settings}"):
        assert FAKE_PAT not in text and "synthetic-enterprise-pat" not in text
        assert "synthetic-db-password" not in text
        assert "pat=<set>" in text and "entSynthetic0001" in text
    assert settings.per_base_rate_per_s == 1.5
    assert settings.global_rate_per_s == 20.0 and settings.max_get_url_bytes == 6000
    assert settings.reconcile_per_base_rate_per_s == 1.0
    with pytest.raises(ValueError):
        AirtableSyncSettings(per_base_rate_per_s=0)


def test_sensitive_field_names():
    for name in (
        "Password", "API Key", "apiKey", "Slack Token", "Client Secret", "SSN", "Recovery codes",
        "Cookie", "Cookies", "Session Cookie", "Set-Cookie", "Response - Set Cookie (Full)",
        "Auth Cookie", "Cookie Header", "Authorization Header",
    ):
        assert is_sensitive_field_name(name), name
    for name in (
        "Name", "Token count", "Tokens earned", "Keynote", "Email", "Session date", "Passport country",
        "Picture of Cookie Cutter", "Favorite Cookie", "Cookie Recipe", "Cookie Count",
        "Parental Authorization", "Section Header",
    ):
        assert not is_sensitive_field_name(name), name


# --- Drift classification (pure) ------------------------------------------------------------

def _cf(fid: str, name: str, ftype: str, options: dict | None = None, table: str = TBL) -> CatalogField:
    return CatalogField.from_api(table, {"id": fid, "name": name, "type": ftype, "options": options or {}})


def _approval(fields: dict[str, CatalogField], actions: dict[str, str], table_action: str = "include") -> AirtableApproval:
    rules = {
        fid: {"action": actions.get(fid, "include"), "field_name": f.field_name, "field_type": f.field_type,
              "definition_fingerprint": f.definition_fingerprint}
        for fid, f in fields.items()
    }
    return AirtableApproval(
        approval_id="00000000-0000-0000-0000-00000000000a", base_id=BASE, table_id=TBL, version=1,
        base_action="include", table_action=table_action,
        table_schema_fingerprint=compute_table_schema_fingerprint(f.as_raw() for f in fields.values()),
        approved_fields=rules,
    )


def test_classifier_new_fields_and_renames_are_non_disruptive():
    live = {
        "fldA": _cf("fldA", "Name", "singleLineText"),
        "fldB": _cf("fldB", "Score", "number"),
        "fldC": _cf("fldC", "Total", "formula", {"formula": "{fldB}*2", "referencedFieldIds": ["fldB"]}),
        "fldSecret": _cf("fldSecret", "API Key", "singleLineText"),
    }
    approval = _approval(live, {"fldSecret": "exclude"})
    det = classify_table(None, live)
    assert det.sync_status == "syncing"
    assert det.status_reason == "Deterministic credential filter"
    assert det.excluded_fields == ["API Key"]
    assert det.redacted_fields == []

    explicit = classify_table(approval, live)
    assert explicit.sync_status == "syncing"
    assert explicit.status_reason == "Explicit approval + deterministic credential filter"
    assert explicit.excluded_fields == ["API Key"]

    grown = {**live, "fldNew": _cf("fldNew", "Notes", "multilineText")}
    d = classify_table(approval, grown)
    assert d.sync_status == "syncing" and d.pending_new_field_ids == ["fldNew"]
    assert approved_request_field_ids(approval, grown) == ["fldA", "fldB", "fldC"]  # new field not requested

    renamed = {**live, "fldA": _cf("fldA", "Full name", "singleLineText")}
    d = classify_table(approval, renamed)
    assert d.sync_status == "syncing"
    assert d.drift_diff["renamed_fields"] == [{"field_id": "fldA", "before": "Name", "after": "Full name"}]

    to_secret = {**live, "fldA": _cf("fldA", "API Key", "singleLineText")}
    d = classify_table(approval, to_secret)
    assert d.sync_status == "drift_paused" and "credential-like" in d.status_reason

    removed = {k: v for k, v in live.items() if k != "fldA"}
    assert classify_table(approval, removed).sync_status == "syncing"


def test_classifier_type_formula_and_reference_changes_pause():
    live = {
        "fldA": _cf("fldA", "Name", "singleLineText"),
        "fldB": _cf("fldB", "Score", "number"),
        "fldS": _cf("fldS", "Hidden", "singleLineText"),
        "fldC": _cf("fldC", "Total", "formula", {"formula": "{fldB}*2", "referencedFieldIds": ["fldB"]}),
    }
    approval = _approval(live, {"fldS": "exclude"})
    assert classify_table(approval, live).sync_status == "syncing"

    typed = {**live, "fldB": _cf("fldB", "Score", "singleLineText")}
    d = classify_table(approval, typed)
    assert d.sync_status == "drift_paused" and d.drift_diff["type_changed"][0]["field_id"] == "fldB"

    reformulated = {**live, "fldC": _cf("fldC", "Total", "formula", {"formula": "{fldB}*3", "referencedFieldIds": ["fldB"]})}
    assert classify_table(approval, reformulated).sync_status == "drift_paused"

    leaks = {**live, "fldC": _cf("fldC", "Total", "formula", {"formula": "{fldS}", "referencedFieldIds": ["fldS"]})}
    d = classify_table(approval, leaks)
    assert d.sync_status == "drift_paused"
    assert {"fldS"} <= set(d.drift_diff["unapproved_references"][0]["references"])

    # Display-only option changes and changes to excluded fields never pause.
    recolored = {**live, "fldB": _cf("fldB", "Score", "number", {"precision": 2})}
    assert classify_table(approval, recolored).sync_status == "syncing"
    excluded_changed = {**live, "fldS": _cf("fldS", "Hidden", "number")}
    assert classify_table(approval, excluded_changed).sync_status == "syncing"
    assert classify_table(_approval(live, {}, table_action="exclude"), live).sync_status == "excluded"
    assert classify_table(approval, live, base_excluded=True).sync_status == "excluded"


# --- Permission resolution (pure) -----------------------------------------------------------

ACCOUNT_ID = "entSynthAccount01"
WS1 = "wspSynthSpace0001"
WS2 = "wspSynthSpace0002"
BASE3 = "appSynthBase00003"  # a sibling of BASE in WS1
GROUP_OK = "ugpSynthGroup0001"
GROUP_FORBIDDEN = "ugpSynthGroup0002"
GROUP_BASE_ONLY = "ugpSynthGroup0003"  # a base-only group on BASE3, listed on the workspace
GROUP_IFACE = "ugpSynthGroup0004"      # only ever seen on an interface (not in account.groupIds)
IFACE = "pbdSynthIface001"
SHARE_VIEW = "shrSynthView001"


def _ws_collab(user_id: str, email: str, level: str, **kw: Any) -> dict[str, Any]:
    return {"userId": user_id, "email": email, "permissionLevel": level, "createdTime": "2026-01-01T00:00:00.000Z", **kw}


def _airtable_world() -> dict[str, Any]:
    """Synthetic Enterprise data in the current Airtable response shapes.

    Workspaces and bases carry top-level ``individualCollaborators`` /
    ``groupCollaborators`` (``{workspaceCollaborators, baseCollaborators}``) and
    ``inviteLinks`` (``{workspaceInviteLinks, baseInviteLinks}``); on a workspace the
    ``base…`` entries carry a ``baseId``. Interfaces carry flat lists.
    """
    admin = _ws_collab("usrA", "admin@example.test", "owner")
    return {
        "account": {"id": ACCOUNT_ID, "workspaceIds": [WS1, WS2],
                    "userIds": ["usrA", "usrB", "usrC", "usrOff"],
                    "groupIds": [GROUP_OK, GROUP_FORBIDDEN, GROUP_BASE_ONLY]},
        "users": [
            {"id": "usrA", "email": "Admin@Example.test", "state": "provisioned", "isAdmin": True,
             "collaborations": {"workspaceCollaborations": [{"workspaceId": WS1, "permissionLevel": "owner"}],
                                "baseCollaborations": [], "interfaceCollaborations": []}},
            {"id": "usrB", "email": "editor@example.test", "state": "provisioned",
             "collaborations": {"workspaceCollaborations": [{"workspaceId": WS1, "permissionLevel": "read"}],
                                "baseCollaborations": [{"baseId": BASE, "permissionLevel": "edit"}],
                                "interfaceCollaborations": [{"interfaceId": IFACE, "baseId": BASE,
                                                             "permissionLevel": "comment"}]}},
            {"id": "usrC", "email": "reader@example.test", "state": "provisioned",
             "collaborations": {"baseCollaborations": [{"baseId": BASE2, "permissionLevel": "read"}]}},
            {"id": "usrOff", "email": "gone@example.test", "state": "deactivated",
             "collaborations": {"baseCollaborations": [{"baseId": BASE, "permissionLevel": "owner"}]}},
        ],
        "workspaces": {
            WS1: {"id": WS1, "name": "Synthetic Space", "baseIds": [BASE, BASE3],
                  "individualCollaborators": {
                      "workspaceCollaborators": [admin, _ws_collab("usrO2", "owner2@external.example.test", "read")],
                      "baseCollaborators": [_ws_collab("usrBo", "baseonly@external.example.test", "edit",
                                                       baseId=BASE3)],
                  },
                  "groupCollaborators": {
                      "workspaceCollaborators": [{"groupId": GROUP_OK, "name": "Reviewers", "permissionLevel": "comment"}],
                      "baseCollaborators": [{"groupId": GROUP_BASE_ONLY, "name": "Base-only", "baseId": BASE3,
                                             "permissionLevel": "read"}],
                  },
                  "inviteLinks": {
                      "workspaceInviteLinks": [{"id": "invSynthWs001", "type": "multiUse", "permissionLevel": "read"}],
                      "baseInviteLinks": [{"id": "invSynthBaseOnly", "type": "multiUse", "baseId": BASE3,
                                           "permissionLevel": "comment"}],
                  }},
            WS2: {"id": WS2, "name": "Second Space", "baseIds": [BASE2],
                  "individualCollaborators": {"workspaceCollaborators": [], "baseCollaborators": []},
                  "groupCollaborators": {"workspaceCollaborators": [], "baseCollaborators": []},
                  "inviteLinks": {"workspaceInviteLinks": [], "baseInviteLinks": []}},
        },
        "bases": {
            BASE: {"id": BASE, "name": "Synthetic Base", "workspaceId": WS1, "permissionLevel": "owner",
                   "individualCollaborators": {
                       "baseCollaborators": [
                           _ws_collab("usrB", "editor@example.test", "create"),
                           _ws_collab("usrGuest", "guest@external.example.test", "read"),
                           _ws_collab("usrO2", "owner2@external.example.test", "owner"),
                           _ws_collab("usrOff", "gone@example.test", "owner"),  # deactivated in the Enterprise
                       ],
                       "workspaceCollaborators": [admin],
                   },
                   "groupCollaborators": {
                       "baseCollaborators": [{"groupId": GROUP_FORBIDDEN, "name": "Locked group", "permissionLevel": "edit"}],
                       "workspaceCollaborators": [{"groupId": GROUP_OK, "name": "Reviewers", "permissionLevel": "comment"}],
                   },
                   "inviteLinks": {
                       "baseInviteLinks": [{"id": "invSynthBase01", "type": "singleUse",
                                            "invitedEmail": "pending@example.test", "permissionLevel": "edit"}],
                       "workspaceInviteLinks": [{"id": "invSynthWs001", "type": "multiUse", "permissionLevel": "read"}],
                   },
                   "interfaces": {IFACE: {
                       "id": IFACE, "name": "Dashboard", "createdTime": "2026-01-01T00:00:00.000Z",
                       "individualCollaborators": [
                           _ws_collab("usrC", "reader@example.test", "read"),
                           _ws_collab("usrIg", "ifaceguest@external.example.test", "comment"),
                       ],
                       "groupCollaborators": [{"groupId": GROUP_IFACE, "name": "Iface viewers", "permissionLevel": "read"}],
                       "inviteLinks": [{"id": "invSynthIface01", "type": "multiUse", "permissionLevel": "read"}],
                   }}},
            BASE2: {"id": BASE2, "name": "Second Base", "workspaceId": WS2,
                    "individualCollaborators": {"baseCollaborators": [], "workspaceCollaborators": []},
                    "groupCollaborators": {"baseCollaborators": [], "workspaceCollaborators": []},
                    "inviteLinks": {"baseInviteLinks": [], "workspaceInviteLinks": []}, "interfaces": {}},
            BASE3: {"id": BASE3, "name": "Third Base", "workspaceId": WS1,
                    "individualCollaborators": {
                        "baseCollaborators": [_ws_collab("usrBo", "baseonly@external.example.test", "edit")],
                        "workspaceCollaborators": [admin],
                    },
                    "groupCollaborators": {"baseCollaborators": [], "workspaceCollaborators": []},
                    "inviteLinks": {"baseInviteLinks": [], "workspaceInviteLinks": []}, "interfaces": {}},
        },
        "shares": {
            BASE: [
                {"shareId": SHARE_VIEW, "type": "view", "state": "enabled", "viewId": "viwSynthView0001",
                 "isPasswordProtected": False, "restrictedToEnterpriseMembers": True},
                {"shareId": "shrSynthOff0001", "type": "view", "state": "disabled"},
            ],
            BASE2: [{"shareId": "shrSynthBase002", "type": "base", "state": "enabled",
                     "restrictedToEmailDomains": ["example.test"]},
                    {"shareId": "shrSynthBlock01", "type": "blockInstallation", "state": "enabled"}],
        },
        "groups": {
            GROUP_OK: {"id": GROUP_OK, "name": "Reviewers", "members": [
                {"userId": "usrB", "email": "editor@example.test", "role": "member"},
                {"userId": "usrC", "email": "reader@example.test", "role": "manager"},
            ]},
            GROUP_BASE_ONLY: {"id": GROUP_BASE_ONLY, "name": "Base-only", "members": [
                {"userId": "usrBo", "email": "baseonly@external.example.test", "role": "member"},
            ]},
            GROUP_IFACE: {"id": GROUP_IFACE, "name": "Iface viewers", "members": [
                {"userId": "usrB", "email": "editor@example.test", "role": "member"},
            ]},
        },
        "forbidden_groups": {GROUP_FORBIDDEN},
    }


class FakeEnterpriseClient:
    def __init__(self, world: dict[str, Any]):
        self.world = world
        self.calls: list[str] = []

    def get_enterprise_account(self, account_id):
        self.calls.append("account")
        return copy.deepcopy(self.world["account"])

    def get_enterprise_users(self, account_id, user_ids, **_kw):
        ids = set(user_ids)
        return [copy.deepcopy(u) for u in self.world["users"] if u["id"] in ids]

    def get_workspace(self, ws_id):
        return copy.deepcopy(self.world["workspaces"][ws_id])

    def get_base_collaborators(self, base_id):
        if base_id in self.world.get("unreadable_bases", set()):
            raise AirtableApiError(403, "GET", f"/v0/meta/bases/{base_id}", "forbidden", "NOT_AUTHORIZED")
        return copy.deepcopy(self.world["bases"][base_id])

    def list_base_shares(self, base_id):
        status = self.world.get("shares_errors", {}).get(base_id)
        if status:
            raise AirtableApiError(status, "GET", f"/v0/meta/bases/{base_id}/shares", "not found", "NOT_FOUND")
        return copy.deepcopy(self.world["shares"].get(base_id, []))

    def get_group(self, group_id):
        self.calls.append(f"group:{group_id}")
        if group_id in self.world["forbidden_groups"]:
            raise AirtableApiError(403, "GET", f"/v0/meta/groups/{group_id}", "forbidden", "NOT_AUTHORIZED")
        return copy.deepcopy(self.world["groups"][group_id])

    # Catalog-side enterprise discovery uses the same client shape.
    def list_bases(self):
        return []


def _resolve_world(world):
    readable = {k: v for k, v in world["groups"].items()}
    return resolve_airtable_grants(ACCOUNT_ID, world["account"], world["users"], world["workspaces"],
                                   world["bases"], world["shares"], readable)


def test_airtable_role_precedence_and_sources():
    grants, memberships, stats = _resolve_world(_airtable_world())
    g = {(k[0], k[1], k[2]): v for k, v in grants.items()}
    # editor: workspace read cascades to base read, base edit (user collab) and create (base detail) → create wins.
    editor_base = g[("editor@example.test", "base", BASE)]
    assert editor_base.role == "create" and editor_base.grant_source == "base_collaborator"
    assert set(editor_base.details["sources"]) == {
        "base_collaborator:create", "base_collaborator:edit", "workspace_collaborator:read",
    }
    assert g[("editor@example.test", "workspace", WS1)].role == "read"
    assert g[("editor@example.test", "interface", IFACE)].role == "comment"
    # Enterprise admin owns the workspace, cascaded to both its bases; normalized email.
    assert g[("admin@example.test", "enterprise_account", ACCOUNT_ID)].role == "admin"
    assert g[("admin@example.test", "base", BASE)].role == "owner"
    assert g[("admin@example.test", "base", BASE3)].role == "owner"
    # External guest from the base detail, pending invite, invite link, group grants.
    assert g[("guest@external.example.test", "base", BASE)].role == "read"
    assert g[("pending@example.test", "base", BASE)].grant_source == "pending_invite"
    assert g[("invite_link:invSynthWs001", "base", BASE)].role == "read"
    assert g[(f"group:{GROUP_OK}", "workspace", WS1)].role == "comment"
    assert g[(f"group:{GROUP_OK}", "base", BASE)].role == "comment"
    assert g[(f"group:{GROUP_FORBIDDEN}", "base", BASE)].role == "edit"
    # Deactivated users never get grants, even where a base still lists them.
    assert not any(k[0] == "gone@example.test" for k in g)
    assert stats["users_skipped_inactive"] == 1 and stats["collaborators_skipped_inactive"] == 1
    assert {(m.group_id, m.member_id, m.member_role) for m in memberships} == {
        (GROUP_OK, "usrB", "member"), (GROUP_OK, "usrC", "manager"),
        (GROUP_BASE_ONLY, "usrBo", "member"), (GROUP_IFACE, "usrB", "member"),
    }
    assert all(k == (v.principal_email, v.resource_type, v.resource_id) for k, v in grants.items())


def _granted(grants, principal: str) -> set[tuple[str, str]]:
    return {(rt, rid) for (p, rt, rid) in grants if p == principal}


def test_workspace_base_only_collaborators_and_invites_grant_only_their_base():
    world = _airtable_world()
    for bases in (world["bases"], {}):  # the workspace response alone is enough, and never over-grants
        grants, _m, _s = resolve_airtable_grants(ACCOUNT_ID, world["account"], [], world["workspaces"],
                                                 bases, {}, {})
        for principal, role, source in (
            ("baseonly@external.example.test", "edit", "base_collaborator"),
            (f"group:{GROUP_BASE_ONLY}", "read", "group_base_collaborator"),
            ("invite_link:invSynthBaseOnly", "comment", "invite_link"),
        ):
            assert _granted(grants, principal) == {("base", BASE3)}, principal  # not WS1, not sibling BASE
            grant = grants[(principal, "base", BASE3)]
            assert (grant.role, grant.grant_source, grant.org_id) == (role, source, WS1)
        # Workspace-level entries still cascade to the workspace and every base in it.
        assert _granted(grants, "invite_link:invSynthWs001") == {("workspace", WS1), ("base", BASE), ("base", BASE3)}
        assert _granted(grants, f"group:{GROUP_OK}") >= {("workspace", WS1), ("base", BASE), ("base", BASE3)}


def test_deprecated_collaborators_key_is_a_fallback_only():
    ws = {"id": WS1, "name": "Legacy", "baseIds": [BASE, BASE3], "collaborators": {
        "workspaceCollaborators": [_ws_collab("usrA", "admin@example.test", "owner")],
        "baseCollaborators": [_ws_collab("usrBo", "baseonly@external.example.test", "read", baseId=BASE3)],
    }}
    base = {"id": BASE, "name": "Legacy base", "collaborators": {
        "baseCollaborators": [_ws_collab("usrGuest", "guest@external.example.test", "edit")],
        "workspaceCollaborators": [_ws_collab("usrA", "admin@example.test", "owner")],
    }}
    grants, _m, _s = resolve_airtable_grants(ACCOUNT_ID, {}, [], {WS1: ws}, {BASE: base}, {}, {})
    assert _granted(grants, "baseonly@external.example.test") == {("base", BASE3)}
    assert _granted(grants, "admin@example.test") == {("workspace", WS1), ("base", BASE), ("base", BASE3)}
    assert grants[("guest@external.example.test", "base", BASE)].grant_source == "base_collaborator"
    # Top-level keys present: the deprecated key is ignored, not double-counted.
    both = dict(base, individualCollaborators={"baseCollaborators": []})
    grants, _m, _s = resolve_airtable_grants(ACCOUNT_ID, {}, [], {}, {BASE: both}, {}, {})
    assert not _granted(grants, "guest@external.example.test")


def test_interface_collaborators_groups_and_invites_are_interface_grants():
    world = _airtable_world()
    grants, _m, stats = _resolve_world(world)
    assert stats["interfaces_scanned"] == 1
    for principal, role, source in (
        ("reader@example.test", "read", "interface_collaborator"),
        ("ifaceguest@external.example.test", "comment", "interface_collaborator"),
        (f"group:{GROUP_IFACE}", "read", "group_interface_collaborator"),
        ("invite_link:invSynthIface01", "read", "invite_link"),
    ):
        grant = grants[(principal, "interface", IFACE)]
        assert (grant.role, grant.grant_source, grant.details["base_id"]) == (role, source, BASE), principal
    assert _granted(grants, "ifaceguest@external.example.test") == {("interface", IFACE)}
    assert _granted(grants, f"group:{GROUP_IFACE}") == {("interface", IFACE)}
    # Group ids come from account.groupIds and every groupCollaborators list, interfaces included.
    from orpheus_engine.defs.airtable_sync.permissions import _group_ids_seen

    account = dict(world["account"], groupIds=[])
    assert _group_ids_seen(account, world["workspaces"], world["bases"]) == sorted(
        [GROUP_OK, GROUP_FORBIDDEN, GROUP_BASE_ONLY, GROUP_IFACE])


def test_share_links_are_hashed_and_read_only():
    from orpheus_engine.defs.airtable_sync.permissions import share_link_resource_id

    grants, _m, stats = _resolve_world(_airtable_world())
    shares = {k: v for k, v in grants.items() if k[1] == "share_link"}
    assert stats["shares_enabled"] == 3 and len(shares) == 3
    view = shares[("public:share_link", "share_link", share_link_resource_id(SHARE_VIEW))]
    assert view.resource_id.startswith("share:") and len(view.resource_id) == len("share:") + 16
    assert view.details == {
        "base_id": BASE, "share_type": "view", "view_id": "viwSynthView0001", "state": "enabled",
        "is_password_protected": False, "restricted_to_enterprise_members": True,
        "sources": ["share_link:read"],
    }
    assert {g.details["share_type"] for g in shares.values()} == {"view", "base", "blockInstallation"}
    assert {g.role for g in shares.values()} == {"read"}
    for grant in shares.values():
        assert "shr" not in json.dumps([grant.resource_id, grant.resource_name, grant.details_json])
    assert share_link_resource_id(SHARE_VIEW) == share_link_resource_id(SHARE_VIEW)  # stable across runs


# --- Zero personal-tool dependency ------------------------------------------------------------

def test_airtable_sync_has_no_personal_tool_dependency():
    """No personal-tool CLI may be a dependency of the sync, its runner or its tests."""
    forbidden = "p" + "dw"
    shipped = sorted((REPO_ROOT / "orpheus_engine/defs/airtable_sync").glob("*.py")) + [
        REPO_ROOT / "orpheus_engine/permission_grants.py",
        REPO_ROOT / "scripts/airtable_sync.py",
        REPO_ROOT / "bin/warehouse-airtable-sync",
        REPO_ROOT / "bin/_warehouse_airtable_sync_container.py",
    ]
    for path in shipped + [Path(__file__)]:
        text = path.read_text(encoding="utf-8")
        assert forbidden not in text.lower(), path
        for node in ast.walk(ast.parse(text)):
            names: list[str] = []
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                names = [node.module or ""]
            for name in names:
                assert forbidden not in name.lower(), (path, name)
                if path in shipped:
                    assert not name.startswith(("pyairtable", "polars")), (path, name)
                    if path.name != "definitions.py":
                        assert not name.startswith("dagster"), (path, name)


# --- Real Postgres integration -------------------------------------------------------------

def _wh(ephemeral_pg, dbname: str) -> str:  # noqa: F811
    admin = psycopg2.connect(ephemeral_pg["admin_dsn"])
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {dbname}")
        cur.execute(f"CREATE DATABASE {dbname}")
    admin.close()
    return f"postgresql://postgres:{ephemeral_pg['password']}@127.0.0.1:{ephemeral_pg['port']}/{dbname}"


def _q(conn, sql: str, params: tuple = ()) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()
    conn.commit()
    return rows


def _n(conn, sql: str, params: tuple = ()) -> int:
    return int(_q(conn, sql, params)[0][0])


def _tables_v1() -> list[dict[str, Any]]:
    return [
        {"id": TBL, "name": "People", "primaryFieldId": "fldName", "fields": [
            {"id": "fldName", "name": "Name", "type": "singleLineText"},
            {"id": "fldScore", "name": "Score", "type": "number", "options": {"precision": 0}},
            {"id": "fldStatus", "name": "Status", "type": "singleSelect",
             "options": {"choices": [{"id": "selA", "name": "New"}]}},
            {"id": "fldTotal", "name": "Total", "type": "formula",
             "options": {"formula": "{fldScore}*2", "referencedFieldIds": ["fldScore"],
                         "result": {"type": "number"}}},
            {"id": "fldFiles", "name": "Files", "type": "multipleAttachments"},
            {"id": "fldSecret", "name": "API Key", "type": "singleLineText"},
        ]},
        {"id": TBL2, "name": "Synced", "primaryFieldId": "fldS1", "fields": [
            {"id": "fldS1", "name": "Title", "type": "singleLineText"},
            {"id": "fldS2", "name": "Sync source", "type": "externalSyncSource"},
        ]},
    ]


def _field(tables, table_id, field_id):
    for t in tables:
        if t["id"] == table_id:
            for f in t["fields"]:
                if f["id"] == field_id:
                    return f
    raise KeyError(field_id)


def _snap(conn, tables, base=BASE):
    result = apply_base_catalog_snapshot(conn, BaseInfo(base, "Synthetic Base", "create", WS1), tables)
    time.sleep(0.01)  # distinct NOW() per snapshot
    return result


def test_catalog_scd2_history_and_events_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog"))
    tables = _tables_v1()
    r1 = _snap(conn, tables)
    assert r1["status"] == "ok" and r1["tables"] == 2 and r1["fields"] == 8
    counts = dict(_q(conn, "SELECT event_type, COUNT(*) FROM ops.airtable_catalog_events GROUP BY 1"))
    assert counts == {"base_added": 1, "table_added": 2, "field_added": 8}
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_history WHERE valid_to IS NULL") == 8
    assert _q(conn, "SELECT is_synced_table FROM ops.airtable_catalog_tables WHERE table_id = %s", (TBL2,)) == [(True,)]
    fp1 = _q(conn, "SELECT table_schema_fingerprint FROM ops.airtable_catalog_tables WHERE table_id = %s", (TBL,))[0][0]

    # Pass 2: identical snapshot writes nothing.
    events_before = _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_events")
    assert _snap(conn, copy.deepcopy(tables))["events_written"] == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_events") == events_before
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_history") == 8

    # Rename (fingerprint unchanged), type change, formula change, display-only option change, add, remove.
    tables[0]["name"] = "Members"
    _field(tables, TBL, "fldName")["name"] = "Full name"
    _snap(conn, tables)
    fp2 = _q(conn, "SELECT table_schema_fingerprint FROM ops.airtable_catalog_tables WHERE table_id = %s", (TBL,))[0][0]
    assert fp1 == fp2  # names never enter the fingerprint
    _field(tables, TBL, "fldScore")["type"] = "currency"
    _field(tables, TBL, "fldTotal")["options"]["formula"] = "{fldScore}*3"
    _field(tables, TBL, "fldStatus")["options"]["choices"].append({"id": "selB", "name": "Done"})
    tables[0]["fields"].append({"id": "fldNotes", "name": "Notes", "type": "multilineText"})
    tables[1]["fields"] = [f for f in tables[1]["fields"] if f["id"] != "fldS1"]
    _snap(conn, tables)
    counts = dict(_q(conn, "SELECT event_type, COUNT(*) FROM ops.airtable_catalog_events GROUP BY 1"))
    assert counts["field_renamed"] == 1 and counts["table_renamed"] == 1
    assert counts["field_type_changed"] == 1 and counts["field_formula_changed"] == 1
    assert counts["field_added"] == 9 and counts["field_removed"] == 1
    # The choice list change only rewrote the open interval in place.
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_history WHERE field_id = 'fldStatus'") == 1
    assert _q(conn, "SELECT options_json->'choices'->1->>'name' FROM ops.airtable_catalog_history "
                    "WHERE field_id = 'fldStatus' AND valid_to IS NULL") == [("Done",)]
    # Each change closed one interval and opened the next, contiguously.
    for fid, n in (("fldName", 2), ("fldScore", 2), ("fldTotal", 2), ("fldS1", 1)):
        rows = _q(conn, "SELECT valid_from, valid_to, field_name, field_type FROM ops.airtable_catalog_history "
                        "WHERE field_id = %s ORDER BY valid_from", (fid,))
        assert len(rows) == n, fid
        if n == 2:
            assert rows[0][1] == rows[1][0] and rows[1][1] is None
    assert _q(conn, "SELECT field_name FROM ops.airtable_catalog_history WHERE field_id='fldName' ORDER BY valid_from") == [
        ("Name",), ("Full name",)]
    assert _q(conn, "SELECT valid_to IS NOT NULL FROM ops.airtable_catalog_history WHERE field_id='fldS1'") == [(True,)]
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_fields WHERE field_id='fldS1'") == 0
    # Events are append-only: earlier rows are never rewritten.
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_events WHERE event_type='field_added' "
                    "AND after_json->>'field_name' = 'Name'") == 1

    # pat_access_missing: recorded once per transition, for audit-log / Enterprise-only bases.
    run = "00000000-0000-0000-0000-0000000000b1"
    enterprise = {BASE2: {"workspace_id": WS2, "seen_via": ["enterprise_workspace"]},
                  BASE: {"workspace_id": WS1, "seen_via": ["audit_log"]}}
    assert record_pat_access_missing(conn, enterprise, [BASE], sync_run_id=run) == 1
    assert record_pat_access_missing(conn, enterprise, [BASE], sync_run_id=run) == 0
    assert _q(conn, "SELECT pat_accessible, enterprise_seen FROM ops.airtable_catalog_bases WHERE base_id = %s",
              (BASE2,)) == [(False, True)]
    assert _q(conn, "SELECT pat_accessible, enterprise_seen FROM ops.airtable_catalog_bases WHERE base_id = %s",
              (BASE,)) == [(True, True)]
    conn.close()


class FakePatClient:
    def __init__(self, bases: dict[str, list[dict[str, Any]]]):
        self.bases = bases
        self.table_calls: list[str] = []

    def list_bases(self):
        return [{"id": b, "name": f"Base {b[-2:]}", "permissionLevel": "create"} for b in sorted(self.bases)]

    def get_base_tables(self, base_id):
        self.table_calls.append(base_id)
        if self.bases[base_id] is None:
            raise AirtableApiError(403, "GET", f"/v0/meta/bases/{base_id}/tables", "forbidden", "NOT_AUTHORIZED")
        return copy.deepcopy(self.bases[base_id])


def test_catalog_sync_incremental_with_and_without_audit_log_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog_sync"))
    client = FakePatClient({BASE: _tables_v1(), BASE2: [{"id": "tblOnly", "name": "Only", "fields": [
        {"id": "fldOnly", "name": "Only", "type": "singleLineText"}]}]})
    # No base_airtable_audit_logs.events table yet: first run is full and works.
    r1 = sync_airtable_catalog(client, conn)
    assert r1.status == "ok" and r1.bases_introspected == 2 and r1.bases_listed == 2
    time.sleep(0.01)
    # Second run is incremental: nothing new, nothing stale, no audit table → no base re-read.
    client.table_calls.clear()
    r2 = sync_airtable_catalog(client, conn)
    assert r2.status == "ok" and client.table_calls == [] and r2.events_written == 0

    # Audit log appears with a DDL event for BASE2 and a read-only event for a base the PAT cannot see.
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_audit_logs")
        cur.execute("CREATE TABLE base_airtable_audit_logs.events (event_id TEXT PRIMARY KEY, timestamp TIMESTAMPTZ, "
                    "action TEXT, workspace_id TEXT, base_id TEXT)")
        cur.execute("INSERT INTO base_airtable_audit_logs.events VALUES "
                    "('e1', NOW(), 'createField', %s, %s), ('e2', NOW(), 'viewBase', %s, 'appHiddenFromPat1')",
                    (WS2, BASE2, WS2))
    conn.commit()
    time.sleep(0.01)
    client.table_calls.clear()
    r3 = sync_airtable_catalog(client, conn)
    assert client.table_calls == [BASE2]
    assert r3.pat_access_missing == 1
    assert _q(conn, "SELECT event_type FROM ops.airtable_catalog_events WHERE base_id = 'appHiddenFromPat1'") == [
        ("pat_access_missing",)]

    # A base the PAT can list but not read is a per-base error, not a failed run.
    client.bases[BASE2] = None
    r4 = sync_airtable_catalog(client, conn, base_ids=[BASE2])
    assert r4.status == "partial" and r4.base_errors[0]["status_code"] == 403
    assert _q(conn, "SELECT last_error IS NOT NULL FROM ops.airtable_catalog_bases WHERE base_id = %s", (BASE2,)) == [(True,)]

    # A base the PAT stops listing while the audit log still sees it: access lost, not deleted.
    del client.bases[BASE2]
    time.sleep(0.01)
    sync_airtable_catalog(client, conn)
    assert _q(conn, "SELECT event_type FROM ops.airtable_catalog_events WHERE base_id = %s AND event_type IN "
                    "('base_removed', 'pat_access_missing')", (BASE2,)) == [("pat_access_missing",)]
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_history WHERE base_id = %s AND valid_to IS NULL", (BASE2,)) == 1

    # A base no longer listed and not seen anywhere else is removed with its intervals closed.
    base3 = "appSynthBase00003"
    client.bases[base3] = [{"id": "tblThree", "name": "Three", "fields": [
        {"id": "fldThree", "name": "Three", "type": "singleLineText"}]}]
    time.sleep(0.01)
    sync_airtable_catalog(client, conn)
    del client.bases[base3]
    time.sleep(0.01)
    sync_airtable_catalog(client, conn)
    assert _q(conn, "SELECT event_type FROM ops.airtable_catalog_events WHERE base_id = %s ORDER BY event_id",
              (base3,)) == [("base_added",), ("table_added",), ("field_added",), ("base_removed",)]
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_history WHERE base_id = %s AND valid_to IS NULL", (base3,)) == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_fields WHERE base_id = %s", (base3,)) == 0
    statuses = _q(conn, "SELECT status, mode FROM ops.airtable_catalog_sync_runs ORDER BY started_at")
    assert statuses[0] == ("ok", "full") and statuses[1] == ("ok", "incremental") and ("partial", "targeted") in statuses
    conn.close()


def _spec(conn, table_id=TBL, overrides: dict[str, Any] | None = None, **extra) -> dict[str, Any]:
    fp_rows = _q(
        conn,
        "SELECT live_schema_fingerprint FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (BASE, table_id),
    )
    field_rows = _q(
        conn,
        "SELECT field_id FROM ops.airtable_catalog_fields WHERE base_id = %s AND table_id = %s ORDER BY field_id",
        (BASE, table_id),
    )
    fields = {fid: {"action": "include"} for (fid,) in field_rows}
    fields.update(overrides or {})
    spec = {
        "schema_version": 1, "base_id": BASE, "ops_run_ref": "ops-run-synthetic-1", "approved_by": "reviewer@example.test",
        "tables": {table_id: {"table_action": "include", "table_schema_fingerprint": fp_rows[0][0],
                              "fields": fields, "rationale": "synthetic"}},
    }
    spec.update(extra)
    return spec


def _status(conn, table_id=TBL):
    return _q(conn, "SELECT sync_status, pending_new_fields_count, approval_version FROM ops.airtable_sync_table_status "
                    "WHERE base_id = %s AND table_id = %s", (BASE, table_id))[0]


def test_approvals_versioning_and_non_disruptive_drift_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_approvals"))
    tables = _tables_v1()
    _snap(conn, tables)
    # Without an explicit approval override, tables classify immediately via the deterministic credential filter.
    assert _status(conn) == ("syncing", 0, None)
    det_row = _q(
        conn,
        "SELECT sync_status, status_reason, excluded_fields, redacted_fields "
        "FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (BASE, TBL),
    )[0]
    assert det_row == ("syncing", "Deterministic credential filter", ["API Key"], [])
    assert list_pending_airtable_reviews(conn) == []

    # Fail-closed validation for explicit approval overrides.
    good_overrides = {"fldSecret": {"action": "exclude"},
                      "fldName": {"action": "redact_regex",
                                  "rules": [{"pattern": "[a-z]+@[a-z.]+", "replacement": "[email]", "flags": "gi"}]}}
    with pytest.raises(AirtableApprovalError, match="fingerprint mismatch"):
        bad = _spec(conn, overrides=good_overrides)
        bad["tables"][TBL]["table_schema_fingerprint"] = "stale"
        apply_airtable_approval_spec(conn, bad)
    with pytest.raises(AirtableApprovalError, match="missing rules"):
        bad = _spec(conn, overrides=good_overrides)
        del bad["tables"][TBL]["fields"]["fldFiles"]
        apply_airtable_approval_spec(conn, bad)
    with pytest.raises(AirtableApprovalError, match="unknown fields"):
        bad = _spec(conn, overrides={**good_overrides, "fldNope": {"action": "include"}})
        apply_airtable_approval_spec(conn, bad)
    with pytest.raises(AirtableApprovalError, match="looks like a credential"):
        apply_airtable_approval_spec(conn, _spec(conn))
    with pytest.raises(AirtableApprovalError, match="computed field reads"):
        apply_airtable_approval_spec(conn, _spec(conn, overrides={**good_overrides, "fldScore": {"action": "exclude"}}))
    with pytest.raises(AirtableApprovalError, match="RE2 rejected"):
        apply_airtable_approval_spec(conn, _spec(conn, overrides={**good_overrides, "fldName": {
            "action": "redact_regex", "rules": [{"pattern": "(a)\\1", "replacement": ""}]}}))
    with pytest.raises(AirtableApprovalError, match="schema_version"):
        apply_airtable_approval_spec(conn, {**_spec(conn, overrides=good_overrides), "schema_version": 2})
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_approvals") == 0  # nothing partial was written

    result = apply_airtable_approval_spec(conn, _spec(conn, overrides=good_overrides))
    assert result["table_statuses"][TBL] == "syncing"
    assert _status(conn) == ("syncing", 0, 1)
    row = _q(
        conn,
        "SELECT status_reason, excluded_fields, redacted_fields FROM ops.airtable_sync_table_status WHERE table_id = %s",
        (TBL,),
    )
    assert row == [("Explicit approval + deterministic credential filter", ["API Key"], ["Name"])]
    v1 = _q(conn, "SELECT approval_id, approved_fields_json FROM ops.airtable_sync_approvals WHERE version = 1")[0]
    assert v1[1]["fldTotal"]["field_type"] == "formula" and v1[1]["fldTotal"]["definition_fingerprint"]

    # New field: non-disruptive, counted, listed for review.
    tables[0]["fields"].append({"id": "fldNotes", "name": "Notes", "type": "multilineText"})
    _snap(conn, tables)
    assert _status(conn) == ("syncing", 1, 1)
    review = [r for r in list_pending_airtable_reviews(conn) if r["table_id"] == TBL][0]
    assert review["pending_new_fields"] == ["fldNotes"] and review["prior_approved_fields"]["fldSecret"]["action"] == "exclude"
    # Rename: still syncing; recorded in the diff.
    _field(tables, TBL, "fldScore")["name"] = "Points"
    _snap(conn, tables)
    assert _status(conn)[0] == "syncing"
    diff = _q(conn, "SELECT drift_diff_json FROM ops.airtable_sync_table_status WHERE table_id = %s", (TBL,))[0][0]
    assert diff["renamed_fields"] == [{"field_id": "fldScore", "before": "Score", "after": "Points"}]
    # Type change of an approved field: whole table pauses.
    _field(tables, TBL, "fldScore")["type"] = "currency"
    _snap(conn, tables)
    status, _, _ = _status(conn)
    assert status == "drift_paused"
    drift_at = _q(conn, "SELECT drift_detected_at FROM ops.airtable_sync_table_status WHERE table_id = %s", (TBL,))[0][0]
    _snap(conn, tables)  # still paused, drift time unchanged
    assert _q(conn, "SELECT drift_detected_at FROM ops.airtable_sync_table_status WHERE table_id = %s", (TBL,))[0][0] == drift_at

    # Re-approval creates v2; v1 stays byte-for-byte, only is_current flips.
    apply_airtable_approval_spec(conn, _spec(conn, overrides={**good_overrides, "fldNotes": {"action": "include"}}))
    assert _status(conn) == ("syncing", 0, 2)
    rows = _q(conn, "SELECT version, is_current, approval_id, approved_fields_json FROM ops.airtable_sync_approvals "
                    "WHERE table_id = %s ORDER BY version", (TBL,))
    assert [(r[0], r[1]) for r in rows] == [(1, False), (2, True)]
    assert rows[0][2] == v1[0] and rows[0][3] == v1[1]

    # Formula change pauses; excluding the whole base excludes every table.
    _field(tables, TBL, "fldTotal")["options"]["formula"] = "{fldScore}*10"
    _snap(conn, tables)
    assert _status(conn)[0] == "drift_paused"
    apply_airtable_approval_spec(conn, {"schema_version": 1, "base_id": BASE, "ops_run_ref": "r2",
                                        "approved_by": "reviewer@example.test", "base_action": "exclude_base",
                                        "base_rationale": "synthetic"})
    assert {s for (s,) in _q(conn, "SELECT sync_status FROM ops.airtable_sync_table_status")} == {"excluded"}
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_approvals WHERE is_current AND table_id <> '*'") == 0
    conn.close()


_OLD_GRANTS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE ops.permission_grants (
    source_system TEXT NOT NULL, principal_email TEXT NOT NULL, principal_external_id TEXT,
    resource_type TEXT NOT NULL CHECK (resource_type IN ('organization', 'project', 'database')),
    resource_id TEXT NOT NULL, resource_name TEXT, target_schema TEXT, org_id TEXT, org_slug TEXT,
    project_slug TEXT, role TEXT NOT NULL, grant_source TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL, last_seen_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_system, principal_email, resource_type, resource_id));
CREATE TABLE ops.permission_grant_events (
    event_id BIGSERIAL PRIMARY KEY, observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), sync_run_id UUID NOT NULL,
    source_system TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('granted', 'revoked', 'role_changed')),
    principal_email TEXT NOT NULL, principal_external_id TEXT, resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL, resource_name TEXT, target_schema TEXT, org_id TEXT, org_slug TEXT,
    project_slug TEXT, previous_role TEXT, new_role TEXT, previous_grant_source TEXT,
    new_grant_source TEXT, details JSONB NOT NULL DEFAULT '{}'::jsonb);
CREATE TABLE ops.permission_grant_history (
    history_id BIGSERIAL PRIMARY KEY, source_system TEXT NOT NULL, principal_email TEXT NOT NULL,
    principal_external_id TEXT, resource_type TEXT NOT NULL, resource_id TEXT NOT NULL, resource_name TEXT,
    target_schema TEXT, org_id TEXT, org_slug TEXT, project_slug TEXT, role TEXT NOT NULL,
    grant_source TEXT NOT NULL, valid_from TIMESTAMPTZ NOT NULL, valid_to TIMESTAMPTZ,
    grant_sync_run_id UUID NOT NULL, revoke_sync_run_id UUID);
CREATE UNIQUE INDEX permission_grant_history_open_uidx ON ops.permission_grant_history
    (source_system, principal_email, resource_type, resource_id) WHERE valid_to IS NULL;
CREATE TABLE ops.permission_sync_runs (
    sync_run_id UUID PRIMARY KEY, source_system TEXT NOT NULL, org_scope TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), finished_at TIMESTAMPTZ, status TEXT NOT NULL,
    orgs_scanned INTEGER NOT NULL DEFAULT 0, members_scanned INTEGER NOT NULL DEFAULT 0,
    projects_scanned INTEGER NOT NULL DEFAULT 0, databases_scanned INTEGER NOT NULL DEFAULT 0,
    active_grants INTEGER NOT NULL DEFAULT 0, grants_added INTEGER NOT NULL DEFAULT 0,
    grants_revoked INTEGER NOT NULL DEFAULT 0, grants_changed INTEGER NOT NULL DEFAULT 0,
    duration_ms INTEGER NOT NULL DEFAULT 0, error TEXT);
INSERT INTO ops.permission_grants VALUES ('orchard', 'legacy@example.test', NULL, 'project', 'p-legacy',
    'Legacy', NULL, 'org-legacy', 'legacy', 'legacy', 'member', 'project_member', '2026-01-01', '2026-01-01');
"""


def _at_sync(client, conn, **kw):
    report = sync_airtable_permissions(client, conn, ACCOUNT_ID, **kw)
    time.sleep(0.01)
    return report


def test_permissions_multi_source_migration_groups_and_idempotence_real_postgres(ephemeral_pg, caplog):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_permissions"))
    with conn.cursor() as cur:
        cur.execute(_OLD_GRANTS_DDL)
    conn.commit()
    # The old CHECK rejects Airtable resource types until the migration runs.
    with pytest.raises(psycopg2.errors.CheckViolation):
        with conn.cursor() as cur:
            cur.execute("INSERT INTO ops.permission_grants VALUES ('airtable', 'x@example.test', NULL, 'base', 'appX', "
                        "NULL, NULL, NULL, NULL, NULL, 'read', 'base_collaborator', NOW(), NOW())")
    conn.rollback()
    ensure_permission_schema(conn)
    ensure_permission_schema(conn)  # fast path
    checks = _q(conn, "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
                      "WHERE conrelid = 'ops.permission_grants'::regclass AND contype = 'c'")
    assert len(checks) == 1 and checks[0][0] == "permission_grants_resource_type_check" and "share_link" in checks[0][1]
    assert _q(conn, "SELECT role FROM ops.permission_grants WHERE principal_email = 'legacy@example.test'") == [("member",)]

    # Orchard and Airtable share the tables without colliding.
    orchard = FakeOrchardClient(_world())
    o1 = sync_orchard_permissions(orchard, conn, org_id="org-alpha")
    world = _airtable_world()
    client = FakeEnterpriseClient(world)
    with caplog.at_level("WARNING"):
        a1 = _at_sync(client, conn)
    assert a1.status == "ok" and a1.grants_added > 0
    assert a1.stats["groups_forbidden"] == 1 and a1.stats["groups_read"] == 3
    warning = [r.getMessage() for r in caplog.records if "airtable_group_read_forbidden" in r.getMessage()]
    assert warning and json.loads(warning[0])["status_code"] == 403
    orchard_rows = _n(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE source_system = 'orchard'")
    assert orchard_rows == o1.active_grants + 1  # + the legacy row outside the org scope
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE source_system = 'airtable'") == a1.active_grants

    # Role precedence persisted with contributing sources.
    row = _q(conn, "SELECT role, grant_source, details FROM ops.permission_grants WHERE source_system='airtable' "
                   "AND principal_email='editor@example.test' AND resource_type='base' AND resource_id=%s", (BASE,))[0]
    assert row[0] == "create" and row[1] == "base_collaborator" and len(row[2]["sources"]) == 3
    share = _q(conn, "SELECT principal_email, details->>'base_id' FROM ops.permission_grants WHERE resource_type='share_link'")
    assert ("public:share_link", BASE) in share
    _assert_no_raw_share_ids(conn)

    # Groups: one grant per group; members via SCD2 table and the effective view.
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_group_members WHERE valid_to IS NULL") == 4
    eff = _q(conn, "SELECT principal_email, resource_id, role FROM ops.permission_effective_grants "
                   "WHERE via_group_id = %s AND resource_type = 'base' ORDER BY 1, 2", (GROUP_OK,))
    assert eff == [("editor@example.test", BASE, "comment"), ("editor@example.test", BASE3, "comment"),
                   ("reader@example.test", BASE, "comment"), ("reader@example.test", BASE3, "comment")]
    # A base-only group from the workspace's groupCollaborators expands on its one base only.
    eff = _q(conn, "SELECT principal_email, resource_type, resource_id FROM ops.permission_effective_grants "
                   "WHERE via_group_id = %s", (GROUP_BASE_ONLY,))
    assert eff == [("baseonly@external.example.test", "base", BASE3)]
    eff = _q(conn, "SELECT principal_email, resource_type, resource_id, role FROM ops.permission_effective_grants "
                   "WHERE via_group_id = %s", (GROUP_IFACE,))
    assert eff == [("editor@example.test", "interface", IFACE, "read")]

    # Pass 2: nothing changed → zero events, zero history rows, zero membership rows.
    counts = lambda: (  # noqa: E731
        _n(conn, "SELECT COUNT(*) FROM ops.permission_grant_events"),
        _n(conn, "SELECT COUNT(*) FROM ops.permission_grant_history"),
        _n(conn, "SELECT COUNT(*) FROM ops.permission_group_members"),
    )
    before = counts()
    a2 = _at_sync(client, conn)
    assert (a2.grants_added, a2.grants_revoked, a2.grants_changed, a2.metadata_updated) == (0, 0, 0, 0)
    assert counts() == before
    assert a2.stats["group_members"]["memberships_unchanged"] == 4

    # Group membership edit: only the membership table moves; grants untouched.
    world["groups"][GROUP_OK]["members"] = [
        {"userId": "usrB", "email": "editor@example.test", "role": "manager"},
        {"userId": "usrD", "email": "new@example.test", "role": "member"},
    ]
    grant_events_before = _n(conn, "SELECT COUNT(*) FROM ops.permission_grant_events")
    a3 = _at_sync(client, conn)
    assert (a3.grants_added, a3.grants_revoked, a3.grants_changed) == (0, 0, 0)
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_grant_events") == grant_events_before
    gm = a3.stats["group_members"]
    assert (gm["memberships_added"], gm["memberships_removed"], gm["memberships_changed"]) == (1, 1, 1)
    hist = _q(conn, "SELECT member_id, member_role, valid_to IS NULL FROM ops.permission_group_members "
                    "WHERE group_id = %s ORDER BY member_id, valid_from", (GROUP_OK,))
    assert hist == [("usrB", "member", False), ("usrB", "manager", True), ("usrC", "manager", False),
                    ("usrD", "member", True)]
    # The forbidden group's grant is kept; its memberships were never touched.
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE principal_email = %s",
              (f"group:{GROUP_FORBIDDEN}",)) == 1

    # /shares 404 on a readable base: its collaborator grants still refresh, its share links are kept.
    share_rows = _q(conn, "SELECT resource_id, last_seen_at FROM ops.permission_grants WHERE resource_type='share_link' "
                          "AND details->>'base_id' = %s", (BASE,))
    world["shares_errors"] = {BASE: 404}
    world["bases"][BASE]["individualCollaborators"]["baseCollaborators"].append(
        _ws_collab("usrNew", "newguest@external.example.test", "comment"))
    a3b = _at_sync(client, conn)
    assert a3b.stats["bases_shares_unreadable"] == 1 and a3b.grants_revoked == 0 and a3b.grants_added == 1
    assert _q(conn, "SELECT role FROM ops.permission_grants WHERE principal_email = 'newguest@external.example.test' "
                    "AND resource_type = 'base' AND resource_id = %s", (BASE,)) == [("comment",)]
    assert _q(conn, "SELECT resource_id, last_seen_at FROM ops.permission_grants WHERE resource_type='share_link' "
                    "AND details->>'base_id' = %s", (BASE,)) == share_rows  # kept, not re-stamped as seen
    world["shares_errors"] = {}
    world["bases"][BASE]["individualCollaborators"]["baseCollaborators"].pop()

    # Role change + revocation for Airtable never touches Orchard rows.
    world["users"][1]["collaborations"]["baseCollaborations"] = []
    world["bases"][BASE]["individualCollaborators"]["baseCollaborators"] = [
        _ws_collab("usrGuest", "guest@external.example.test", "read"),
        _ws_collab("usrO2", "owner2@external.example.test", "owner")]
    world["shares"][BASE] = []
    a4 = _at_sync(client, conn)
    assert a4.grants_changed >= 1 and a4.grants_revoked >= 1
    assert _q(conn, "SELECT previous_role, new_role FROM ops.permission_grant_events WHERE sync_run_id = %s "
                    "AND principal_email = 'editor@example.test' AND resource_type = 'base'", (a4.sync_run_id,)) == [
        ("create", "read")]
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE resource_type='share_link' "
                    "AND details->>'base_id' = %s", (BASE,)) == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_grant_events WHERE sync_run_id = %s "
                    "AND resource_type = 'share_link' AND event_type = 'revoked'", (a4.sync_run_id,)) == 1
    assert _n(conn, "SELECT COUNT(*) FROM ops.permission_grants WHERE source_system = 'orchard'") == orchard_rows

    # A base whose detail cannot be read keeps its existing grants: no revocation, no
    # downgrade by the workspace role cascaded onto it, and no fake "seen" stamp.
    world["unreadable_bases"] = {BASE}
    base_rows = lambda: _q(conn, "SELECT principal_email, role, grant_source FROM ops.permission_grants "  # noqa: E731
                                 "WHERE source_system='airtable' AND resource_type='base' AND resource_id=%s "
                                 "ORDER BY 1", (BASE,))
    before_rows = base_rows()
    assert ("owner2@external.example.test", "owner", "base_collaborator") in before_rows
    guest_seen = _q(conn, "SELECT last_seen_at FROM ops.permission_grants WHERE principal_email = "
                          "'guest@external.example.test' AND resource_id = %s", (BASE,))
    a5 = _at_sync(client, conn)
    assert a5.stats["bases_unreadable"] == 1
    assert (a5.grants_added, a5.grants_revoked, a5.grants_changed) == (0, 0, 0)
    assert base_rows() == before_rows  # owner2 stays owner (workspace says read)
    assert _q(conn, "SELECT last_seen_at FROM ops.permission_grants WHERE principal_email = "
                    "'guest@external.example.test' AND resource_id = %s", (BASE,)) == guest_seen
    world["unreadable_bases"] = set()

    # Workspace-scoped run only touches that workspace.
    world["workspaces"][WS2]["individualCollaborators"]["workspaceCollaborators"] = [
        _ws_collab("usrC", "reader@example.test", "edit")]
    ws1_rows = _q(conn, "SELECT principal_email, resource_type, resource_id, role FROM ops.permission_grants "
                        "WHERE source_system='airtable' AND org_id = %s ORDER BY 1, 2, 3", (WS1,))
    a6 = _at_sync(client, conn, workspace_ids=[WS2])
    assert a6.status == "ok"
    assert _q(conn, "SELECT principal_email, resource_type, resource_id, role FROM ops.permission_grants "
                    "WHERE source_system='airtable' AND org_id = %s ORDER BY 1, 2, 3", (WS1,)) == ws1_rows
    assert _q(conn, "SELECT role FROM ops.permission_grants WHERE principal_email='reader@example.test' "
                    "AND resource_type='workspace' AND resource_id=%s", (WS2,)) == [("edit",)]
    runs = _q(conn, "SELECT source_system, status, stats IS NOT NULL FROM ops.permission_sync_runs ORDER BY started_at")
    assert ("orchard", "ok", False) in runs and all(r[1] == "ok" for r in runs)
    assert sum(1 for r in runs if r[0] == "airtable" and r[2]) == 7
    _assert_no_raw_share_ids(conn)
    conn.close()


def _assert_no_raw_share_ids(conn) -> None:
    """A raw ``shr…`` share id is a bearer URL: it must not appear in any column of any permission relation."""
    for rel in ("ops.permission_grants", "ops.permission_grant_events", "ops.permission_grant_history",
                "ops.permission_effective_grants", "ops.permission_sync_runs"):
        assert _n(conn, f"SELECT COUNT(*) FROM {rel} t WHERE t::text ILIKE '%%shr%%'") == 0, rel


# --- Pass 1 review hardening ------------------------------------------------------------------

def test_legacy_key_redaction_keeps_ordinary_words():
    for word in ("keyboardShortcuts", "keyboardsAndMice", "keynoteSpeakers"):
        assert redact_secrets(f"field {word} changed") == f"field {word} changed"
    assert redact_secrets("legacy keyAAAAAAAAAAAAAA and keyX1y2Z3w4V5u6T7.") == (
        "legacy key[REDACTED] and key[REDACTED].")
    assert redact_secrets("keyAAAAAAAAAAAAAAA") == "keyAAAAAAAAAAAAAAA"  # 15 chars: not the key shape


def test_builtin_redaction_works_without_re2_but_reviewer_rules_never_fall_back(monkeypatch):
    import builtins

    from orpheus_engine.defs.airtable_sync import redaction

    real_import = builtins.__import__

    def no_re2(name, *args, **kwargs):
        if name == "re2":
            raise ImportError("simulated: google-re2 missing")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_re2)
    redaction._compiled_secret_patterns.cache_clear()
    redaction._compile_linear_cached.cache_clear()
    try:
        text = f"Bearer {FAKE_PAT} password=hunter2 keyAAAAAAAAAAAAAA keyboardShortcuts"
        out = redact_secrets(text)
        assert FAKE_PAT not in out and "hunter2" not in out and "keyAAAAAAAAAAAAAA" not in out
        assert "keyboardShortcuts" in out
        with pytest.raises(redaction.RedactionUnavailable):
            redaction.compile_redact_pattern(r"\d+")
        with pytest.raises(redaction.RedactionUnavailable):
            apply_redact_rules("555", [{"pattern": r"\d", "replacement": "x", "flags": "g"}])
    finally:
        redaction._compiled_secret_patterns.cache_clear()
        redaction._compile_linear_cached.cache_clear()


def test_compile_rejects_non_string_patterns_cleanly():
    from orpheus_engine.defs.airtable_sync.redaction import compile_redact_pattern

    for bad in (["a"], {"a": 1}, None, 7):
        with pytest.raises(ValueError):
            compile_redact_pattern(bad)
    with pytest.raises(ValueError):
        compile_redact_pattern("a", ["i"])
    with pytest.raises(InvalidRedactRule):
        validate_redact_rule({"pattern": ["a"], "replacement": ""})


def test_result_type_change_changes_the_fingerprint_and_pauses():
    opts = {"recordLinkFieldId": "fldLink", "fieldIdInLinkedTable": "fldOther",
            "result": {"type": "singleLineText"}}
    before = _cf("fldLook", "Lookup", "multipleLookupValues", opts)
    after = _cf("fldLook", "Lookup", "multipleLookupValues", dict(opts, result={"type": "multipleAttachments"}))
    assert before.definition_fingerprint != after.definition_fingerprint
    # Display options inside the result never change the definition.
    display = _cf("fldLook", "Lookup", "multipleLookupValues",
                  dict(opts, result={"type": "singleLineText", "options": {"precision": 2}}))
    assert display.definition_fingerprint == before.definition_fingerprint
    approval = _approval({"fldLook": before}, {"fldLook": "include"})
    decision = classify_table(approval, {"fldLook": after}, other_tables={
        "tblOther": ({}, {"fldOther"})})
    assert decision.sync_status == "drift_paused"
    assert decision.drift_diff["definition_changed"] == [{"field_id": "fldLook", "field_type": "multipleLookupValues"}]


def test_reconcile_rate_below_the_throttle_floor_is_never_raised_by_a_429():
    clock = FakeClock()
    settings = _settings(throttle_floor_per_s=0.5)
    limiter = DualRateLimiter(settings, per_base_rate_per_s=0.2, clock=clock, sleep=clock.sleep)
    limiter.record_429(BASE, 0.0)
    assert limiter.base_rate(BASE) == pytest.approx(0.2)
    fast = DualRateLimiter(settings, clock=clock, sleep=clock.sleep)
    for _ in range(4):
        fast.record_429(BASE, 0.0)
    assert fast.base_rate(BASE) == pytest.approx(0.5)


def test_sensitive_rename_pauses_redacted_fields_too():
    f = _cf("fldNote", "Note", "singleLineText")
    approval = _approval({"fldNote": f}, {"fldNote": "redact_regex"})
    renamed = _cf("fldNote", "API Key", "singleLineText")
    decision = classify_table(approval, {"fldNote": renamed})
    assert decision.sync_status == "drift_paused" and decision.drift_diff["sensitive_renames"]


def test_real_audit_log_ddl_action_names():
    from orpheus_engine.defs.airtable_sync.schema_history import DDL_AUDIT_ACTIONS

    for action in ("configureField", "createField", "deleteField", "renameField", "duplicateField",
                   "updatePrimaryField", "createTable", "trashTable", "createSyncSource", "createBase",
                   "applyChangesFromSandbox", "restoreBaseFromSnapshot", "restoreBaseFromTrash"):
        assert action in DDL_AUDIT_ACTIONS, action


def test_approval_redact_regex_on_credential_names_and_fingerprint_types_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_approval_hardening"))
    _snap(conn, _tables_v1())
    rule = {"action": "redact_regex", "rules": [{"pattern": ".+", "replacement": "x", "flags": "g"}]}
    pending_spec = _spec(conn, overrides={"fldSecret": {"action": "exclude"}})
    with pytest.raises(AirtableApprovalError, match="looks like a credential"):
        apply_airtable_approval_spec(conn, _spec(conn, overrides={"fldSecret": rule}))
    applied = apply_airtable_approval_spec(conn, _spec(conn, overrides={
        "fldSecret": {**rule, "allow_sensitive_name": True, "reason": "synthetic: masked in full"}}))
    assert applied["approvals"][0]["redacted_fields"] == ["fldSecret"]
    for bad in (123, ["fp"], {"fp": 1}):
        spec = copy.deepcopy(pending_spec)
        spec["tables"]["tblNotInCatalog1"] = {"table_action": "exclude", "table_schema_fingerprint": bad}
        with pytest.raises(AirtableApprovalError, match="table_schema_fingerprint must be a string"):
            apply_airtable_approval_spec(conn, spec)
    conn.close()


def test_catalog_deleted_bases_targeted_window_locked_bases_and_audit_limit_real_postgres(
    ephemeral_pg, caplog, monkeypatch,  # noqa: F811
):
    from orpheus_engine.defs.airtable_sync import schema_history
    from orpheus_engine.defs.airtable_sync.approvals import airtable_base_lock_key

    dsn = _wh(ephemeral_pg, "at_catalog_hardening")
    conn = psycopg2.connect(dsn)
    one_table = lambda name: [{"id": f"tbl{name}", "name": name, "fields": [  # noqa: E731
        {"id": f"fld{name}", "name": name, "type": "singleLineText"}]}]
    gone, hidden = "appSynthGone0001", "appSynthHidden01"
    client = FakePatClient({BASE: _tables_v1(), gone: one_table("Gone"), hidden: one_table("Hidden")})
    assert sync_airtable_catalog(client, conn).bases_introspected == 3
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_audit_logs")
        cur.execute("CREATE TABLE base_airtable_audit_logs.events (event_id TEXT PRIMARY KEY, timestamp TIMESTAMPTZ, "
                    "action TEXT, workspace_id TEXT, base_id TEXT)")
        cur.execute("INSERT INTO base_airtable_audit_logs.events VALUES "
                    "('e1', NOW() - interval '2 days', 'createField', %s, %s), "
                    "('e2', NOW() - interval '2 days', 'viewBase', %s, %s)", (WS1, gone, WS1, hidden))
    conn.commit()

    # The PAT loses `hidden` while the audit log still sees it: access missing.
    del client.bases[hidden]
    time.sleep(0.01)
    sync_airtable_catalog(client, conn)
    assert _q(conn, "SELECT pat_accessible, removed_at IS NULL FROM ops.airtable_catalog_bases WHERE base_id = %s",
              (hidden,)) == [(False, True)]

    # Both are then trashed. `gone` (PAT-accessible) and `hidden` (already access-missing) are removed,
    # although their deletion events keep them inside the audit window.
    with conn.cursor() as cur:
        cur.execute("INSERT INTO base_airtable_audit_logs.events VALUES "
                    "('e3', NOW(), 'trashBase', %s, %s), ('e4', NOW(), 'deleteBase', %s, %s)",
                    (WS1, gone, WS1, hidden))
    conn.commit()
    del client.bases[gone]
    time.sleep(0.01)
    report = sync_airtable_catalog(client, conn)
    assert report.bases_removed == 2 and report.pat_access_missing == 0
    for base_id in (gone, hidden):
        assert _q(conn, "SELECT event_type FROM ops.airtable_catalog_events WHERE base_id = %s "
                        "ORDER BY event_id DESC LIMIT 1", (base_id,)) == [("base_removed",)]
        assert _q(conn, "SELECT removed_at IS NOT NULL FROM ops.airtable_catalog_bases WHERE base_id = %s",
                  (base_id,)) == [(True,)]
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_history WHERE base_id = %s AND valid_to IS NULL",
              (gone,)) == 0

    # A targeted run never advances the incremental audit window.
    window = schema_history._last_ok_run_started(conn)
    time.sleep(0.01)
    assert sync_airtable_catalog(client, conn, base_ids=[BASE]).status == "ok"
    assert schema_history._last_ok_run_started(conn) == window

    # A real audit-log DDL action name triggers the incremental re-read.
    with conn.cursor() as cur:
        cur.execute("INSERT INTO base_airtable_audit_logs.events VALUES ('e5', NOW(), 'configureField', %s, %s)",
                    (WS1, BASE))
    conn.commit()
    client.table_calls.clear()
    time.sleep(0.01)
    sync_airtable_catalog(client, conn)
    assert client.table_calls == [BASE]

    # A base locked by another writer is skipped, not counted as introspected.
    holder = psycopg2.connect(dsn)
    holder.autocommit = True
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (airtable_base_lock_key(BASE),))
    try:
        locked = sync_airtable_catalog(client, conn, full=True)
    finally:
        holder.close()
    assert locked.bases_skipped_locked == 1 and locked.bases_introspected == 0

    # Hitting the audit-log row limit is logged, never silent.
    monkeypatch.setattr(schema_history, "MAX_AUDIT_BASES", 1)
    with caplog.at_level("WARNING"):
        schema_history.audit_seen_bases(conn)
    assert any("airtable_audit_log_limit_hit" in r.getMessage() for r in caplog.records)
    conn.close()


def test_grants_and_memberships_share_one_lock_and_transaction_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.permission_grants import permission_lock_key

    dsn = _wh(ephemeral_pg, "at_permission_lock")
    conn = psycopg2.connect(dsn)
    world = _airtable_world()
    client = FakeEnterpriseClient(world)
    assert _at_sync(client, conn).status == "ok"
    snapshot = lambda: (  # noqa: E731
        _q(conn, "SELECT principal_email, resource_type, resource_id, role FROM ops.permission_grants ORDER BY 1, 2, 3"),
        _q(conn, "SELECT group_id, member_id, member_role, valid_to IS NULL FROM ops.permission_group_members "
                 "ORDER BY 1, 2, 3"),
    )
    before = snapshot()
    world["groups"][GROUP_OK]["members"] = []
    world["users"][2]["collaborations"]["baseCollaborations"] = []
    holder = psycopg2.connect(dsn)
    holder.autocommit = True
    with holder.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (permission_lock_key("airtable"),))
    try:
        skipped = _at_sync(client, conn)
    finally:
        holder.close()
    assert skipped.status == "skipped_locked" and "group_members" not in skipped.stats
    assert snapshot() == before  # neither grants nor memberships moved
    applied = _at_sync(client, conn)
    assert applied.status == "ok" and applied.grants_revoked >= 1
    assert applied.stats["group_members"]["memberships_removed"] == 2
    conn.close()


# =========================================================================================
# Unified PAT, Deterministic Credential Filter, Single-Fetch Dual-Writer & Reconciliation
# =========================================================================================


def test_unified_sync_pat_resolution_and_fallbacks():
    s1 = AirtableSyncSettings.from_env(
        env={
            "AIRTABLE_SYNC_PAT": "patUnified123456.0123456789abcdef" * 2,
            "AIRTABLE_PERSONAL_ACCESS_TOKEN": "patLegacy123456.0123456789abcdef" * 2,
            "AIRTABLE_ENTERPRISE_PAT": "patEntLegacy123.0123456789abcdef" * 2,
            "AIRTABLE_ENTERPRISE_ACCOUNT_ID": "entSynth01",
        }
    )
    assert s1.require_pat() == "patUnified123456.0123456789abcdef" * 2
    assert s1.require_enterprise() == ("patUnified123456.0123456789abcdef" * 2, "entSynth01")

    # Fallback to legacy tokens when AIRTABLE_SYNC_PAT is unset
    s2 = AirtableSyncSettings.from_env(
        env={
            "AIRTABLE_PERSONAL_ACCESS_TOKEN": "patLegacyOnly",
            "AIRTABLE_ENTERPRISE_PAT": "patEntOnly",
            "AIRTABLE_ENTERPRISE_ACCOUNT_ID": "entSynth02",
        }
    )
    assert s2.require_pat() == "patLegacyOnly"
    assert s2.require_enterprise() == ("patEntOnly", "entSynth02")


def test_deterministic_credential_filter_and_derived_inheritance_on_dicts():
    from orpheus_engine.defs.airtable_sync import credential_field_ids, is_credential_field_name

    assert is_credential_field_name("API Key", "singleLineText") is True
    assert is_credential_field_name("Password", "singleLineText") is True
    assert is_credential_field_name("Tokens Earned", "number") is False
    assert is_credential_field_name("Token Balance", "singleLineText") is False
    assert is_credential_field_name("Auth Token", "singleLineText") is True
    assert is_credential_field_name("Token Expires At", "dateTime") is False

    fields_by_id = {
        "fldName": {"id": "fldName", "name": "Full Name", "type": "singleLineText"},
        "fldKey": {"id": "fldKey", "name": "Stripe API Key", "type": "singleLineText"},
        "fldFormulaCopy": {
            "id": "fldFormulaCopy",
            "name": "Display Copy",
            "type": "formula",
            "options": {"referencedFieldIds": ["fldKey"], "result": {"type": "singleLineText"}},
        },
        "fldLookupCopy": {
            "id": "fldLookupCopy",
            "name": "Linked Value",
            "type": "multipleLookupValues",
            "options": {"recordLinkFieldId": "fldLink", "fieldIdInLinkedTable": "fldKey"},
        },
        "fldSafeFormula": {
            "id": "fldSafeFormula",
            "name": "Greeting",
            "type": "formula",
            "options": {"referencedFieldIds": ["fldName"], "result": {"type": "singleLineText"}},
        },
    }
    cred_ids = credential_field_ids(fields_by_id)
    assert {"fldKey", "fldFormulaCopy", "fldLookupCopy"} <= cred_ids
    assert "fldName" not in cred_ids and "fldSafeFormula" not in cred_ids


def test_resolve_base_schema_names_disambiguates_duplicates_and_truncates():
    from orpheus_engine.defs.airtable_sync import resolve_base_schema_names

    long_name = "A Very Long Program Base Name " * 5
    mapping = resolve_base_schema_names([
        ("appDupBase000001", "Untitled Base"),
        ("appDupBase000002", "Untitled Base"),
        ("appLongBase00003", long_name),
        ("appRawCollide004", "Raw All Bases"),
    ])
    assert mapping["appDupBase000001"] != mapping["appDupBase000002"]
    assert mapping["appDupBase000001"].startswith("base_airtable_untitled_base_")
    assert mapping["appDupBase000002"].startswith("base_airtable_untitled_base_")
    assert mapping["appRawCollide004"] != "base_airtable_raw_all_bases"
    for schema in mapping.values():
        assert len(schema.encode("utf-8")) <= 63


class FakeDualWriteClient:
    """In-memory Airtable API double returning pages + HTTP Date headers + get_record."""

    def __init__(
        self,
        bases: list[dict[str, Any]],
        tables_by_base: dict[str, list[dict[str, Any]]],
        pages_by_table: dict[tuple[str, str], list[tuple[dict[str, Any], datetime | None]]],
        *,
        existing_records: dict[tuple[str, str], set[str]] | None = None,
        get_record_error: AirtableApiError | None = None,
    ):
        self.bases = bases
        self.tables_by_base = tables_by_base
        self.pages_by_table = pages_by_table
        self.existing_records = existing_records if existing_records is not None else {}
        self.get_record_error = get_record_error
        self.list_calls: list[dict[str, Any]] = []
        self.get_record_calls: list[tuple[str, str, str]] = []

    def list_bases(self) -> list[dict[str, Any]]:
        return copy.deepcopy(self.bases)

    def get_base_tables(self, base_id: str) -> list[dict[str, Any]]:
        return copy.deepcopy(self.tables_by_base[base_id])

    def list_records_page_with_meta(
        self,
        base_id: str,
        table_id: str,
        *,
        field_ids=(),
        offset=None,
        filter_by_formula=None,
        **_kw: Any,
    ) -> tuple[dict[str, Any], datetime | None]:
        self.list_calls.append(
            {
                "base_id": base_id,
                "table_id": table_id,
                "field_ids": list(field_ids),
                "offset": offset,
                "filter_by_formula": filter_by_formula,
            }
        )
        pages = self.pages_by_table[(base_id, table_id)]
        idx = 0 if offset is None else int(offset)
        entry = pages[idx]
        if isinstance(entry, Exception):
            raise entry
        return copy.deepcopy(entry[0]), entry[1]

    def get_record(self, base_id: str, table_id: str, record_id: str) -> dict[str, Any]:
        self.get_record_calls.append((base_id, table_id, record_id))
        if self.get_record_error is not None:
            raise self.get_record_error
        if record_id in self.existing_records.get((base_id, table_id), set()):
            return {"id": record_id, "fields": {}}
        raise AirtableApiError(404, "GET", f"/v0/{base_id}/{table_id}/{record_id}", "not found", "NOT_FOUND")


def test_option_c_dual_write_dlt_guard_comments_widening_rename_and_hash_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import (
        ensure_approvals_schema,
        handle_field_rename,
        run_sync_cycle,
    )

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_dual_write"))
    server_t1 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)

    base_custom = "appSynthCustom01"
    # The real Campfire base: warehouse_catalog.json pins it to base_airtable_campfire.
    # That schema still holds a per-base dlt load here, so the sync must stage the
    # base's typed tables in a schema of its own and leave the dlt tables alone.
    base_dlt = "appNV5AaqOvyDryyQ"
    tbl_main = "tblSynthMain0001"
    tbl_dlt = "tblSynthCamp0001"

    fields_v1 = [
        {"id": "fldName", "name": "Name", "type": "singleLineText"},
        {"id": "fldScore", "name": "Score", "type": "number"},
        {"id": "fldSite", "name": "Website", "type": "url"},
        {"id": "fldFiles", "name": "Attachments", "type": "multipleAttachments"},
        {"id": "fldSecret", "name": "API Key", "type": "singleLineText"},
    ]
    rec1 = {
        "id": "rec001",
        "createdTime": "2026-12-01T10:00:00.000Z",
        "fields": {
            "fldName": "Alice\x00",
            "fldScore": 42,
            "fldSite": "https://example.test/keep-me",
            "fldFiles": [
                {
                    "id": "att1",
                    "filename": "doc.pdf",
                    "size": 123,
                    "type": "application/pdf",
                    "url": "https://attachments.example.test/signed-secret",
                    "thumbnails": {"small": {"url": "https://attachments.example.test/thumb"}},
                }
            ],
            "fldSecret": "sk_live_must_never_land",
        },
    }

    client = FakeDualWriteClient(
        bases=[
            {"id": base_custom, "name": "Synthetic Program"},
            {"id": base_dlt, "name": "Campfire"},
        ],
        tables_by_base={
            base_custom: [{"id": tbl_main, "name": "Submissions", "fields": fields_v1}],
            base_dlt: [
                {
                    "id": tbl_dlt,
                    "name": "Events",
                    "fields": [{"id": "fldTitle", "name": "Title", "type": "singleLineText"}],
                }
            ],
        },
        pages_by_table={
            (base_custom, tbl_main): [({"records": [rec1]}, server_t1)],
            (base_dlt, tbl_dlt): [({"records": [{"id": "recD1", "fields": {"fldTitle": "Hackathon"}}]}, server_t1)],
        },
    )

    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_campfire")
        cur.execute("CREATE TABLE base_airtable_campfire._dlt_loads (load_id text)")
        cur.execute("CREATE TABLE base_airtable_campfire.events (id text, title text)")
    conn.commit()

    rep1 = run_sync_cycle(client, conn, mode="incremental")
    assert rep1.status == "ok"
    assert rep1.bases_scanned == 2 and rep1.bases_synced == 2
    assert rep1.bases_skipped_dlt_managed == 0
    assert rep1.rows_fetched == 2
    assert rep1.rows_written_typed == 2  # the dlt-held base stages its typed tables
    assert rep1.rows_written_raw == 2    # BOTH bases wrote to base_airtable_raw_all_bases!

    # Single fetch per table!
    assert len(client.list_calls) == 2
    # Credential field was NOT even requested in fields[]
    custom_call = next(c for c in client.list_calls if c["base_id"] == base_custom)
    assert "fldSecret" not in custom_call["field_ids"]

    # The dlt-held schema is untouched; the base went to base_airtable_campfire_<short id>
    assert _q(
        conn,
        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'base_airtable_campfire' ORDER BY 1",
    ) == [("_dlt_loads",), ("events",)]
    assert _q(
        conn,
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'base_airtable_campfire' AND table_name = 'events' ORDER BY 1",
    ) == [("id",), ("title",)]
    assert _q(conn, "SELECT count(*) FROM base_airtable_campfire_ydryyq.events")[0][0] == 1
    assert _q(
        conn,
        "SELECT DISTINCT target_schema FROM ops.airtable_sync_state WHERE base_id = %s",
        (base_dlt,),
    ) == [("base_airtable_campfire_ydryyq",)]
    # Custom typed schema & table created with comments
    schema_comment = _q(
        conn, "SELECT obj_description(oid, 'pg_namespace') FROM pg_namespace WHERE nspname = 'base_airtable_synthetic_program'"
    )[0][0]
    assert base_custom in schema_comment
    table_comment = _q(
        conn, "SELECT obj_description('base_airtable_synthetic_program.submissions'::regclass, 'pg_class')"
    )[0][0]
    assert tbl_main in table_comment

    # Typed row: NUL stripped, credential absent, website url preserved, attachment signed url stripped
    typed_row = _q(
        conn,
        "SELECT record_id, name, score, website, attachments FROM base_airtable_synthetic_program.submissions",
    )[0]
    assert typed_row[0] == "rec001"
    assert typed_row[1] == "Alice"
    assert typed_row[2] == 42.0
    assert typed_row[3] == "https://example.test/keep-me"
    assert typed_row[4] == [{"id": "att1", "filename": "doc.pdf", "size": 123, "type": "application/pdf"}]
    assert _q(
        conn,
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'base_airtable_synthetic_program' AND column_name = 'api_key'",
    ) == []

    # Raw all bases row: field-name JSONB keys preserved, credential dropped, attachment url stripped, dlt base present!
    raw_custom = _q(
        conn,
        "SELECT fields, fields_hash, _synced_at FROM base_airtable_raw_all_bases.records WHERE record_id = 'rec001'",
    )[0]
    assert raw_custom[0]["Name"] == "Alice"
    assert raw_custom[0]["Website"] == "https://example.test/keep-me"
    assert "API Key" not in raw_custom[0]
    assert "url" not in raw_custom[0]["Attachments"][0]
    assert raw_custom[1] is not None
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE record_id = 'recD1'") == 1

    # Cursor stored as Airtable HTTP Date header minus 5 minutes
    cursor_ts = _q(
        conn, "SELECT last_cursor_ts FROM ops.airtable_sync_state WHERE base_id = %s AND table_id = %s", (base_custom, tbl_main)
    )[0][0]
    assert cursor_ts == datetime(2026, 12, 10, 11, 55, 0, tzinfo=timezone.utc)

    # Re-running with identical data skips unchanged writes in BOTH typed and raw tables (fields_hash & IS DISTINCT FROM)
    server_t2 = datetime(2026, 12, 10, 12, 5, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_custom, tbl_main)] = [({"records": [rec1]}, server_t2)]
    client.list_calls.clear()
    rep2 = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_custom])
    assert rep2.status == "ok"
    assert rep2.rows_fetched == 1
    assert rep2.rows_written_typed == 0
    assert rep2.rows_written_raw == 0
    # Verify incremental formula used the stored cursor (11:55:00Z)
    assert "2026-12-10T11:55:00.000Z" in client.list_calls[0]["filter_by_formula"]

    # Safe type widening: fldScore changes from number -> singleLineText
    fields_v2 = copy.deepcopy(fields_v1)
    fields_v2[1]["type"] = "singleLineText"
    client.tables_by_base[base_custom][0]["fields"] = fields_v2
    rec1_widened = copy.deepcopy(rec1)
    rec1_widened["fields"]["fldScore"] = "forty-two"
    client.pages_by_table[(base_custom, tbl_main)] = [({"records": [rec1_widened]}, server_t2)]
    rep3 = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_custom])
    assert rep3.status == "ok"
    col_type = _q(
        conn,
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_schema = 'base_airtable_synthetic_program' AND table_name = 'submissions' AND column_name = 'score'",
    )[0][0]
    assert col_type == "text"
    assert _q(conn, "SELECT score FROM base_airtable_synthetic_program.submissions WHERE record_id = 'rec001'") == [("forty-two",)]

    # renameField without extra Airtable API calls
    rename_res = handle_field_rename(
        conn,
        base_custom,
        tbl_main,
        "fldName",
        old_name="Name",
        new_name="Applicant Name",
        target_schema="base_airtable_synthetic_program",
        target_table="submissions",
    )
    assert rename_res["renamed_column"] is True
    assert rename_res["raw_rows_updated"] == 1
    assert _q(conn, "SELECT applicant_name FROM base_airtable_synthetic_program.submissions WHERE record_id = 'rec001'") == [("Alice",)]
    raw_after_rename = _q(
        conn, "SELECT fields FROM base_airtable_raw_all_bases.records WHERE record_id = 'rec001'"
    )[0][0]
    assert raw_after_rename["Applicant Name"] == "Alice" and "Name" not in raw_after_rename

    # dual_write_raw_all_bases=False writes only typed table
    rec2 = {"id": "rec002", "fields": {"fldName": "Bob", "fldScore": "99"}}
    fields_v2[0]["name"] = "Applicant Name"
    client.pages_by_table[(base_custom, tbl_main)] = [({"records": [rec2]}, server_t2)]
    rep4 = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_custom], dual_write_raw_all_bases=False)
    assert rep4.status == "ok" and rep4.rows_written_typed == 1 and rep4.rows_written_raw == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE record_id = 'rec002'") == 0

    # Optional non-blocking approval: exclude table skips it; redact_regex applies on top of credential filter
    ensure_approvals_schema(conn)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.airtable_sync_approvals
                (approval_id, base_id, table_id, version, is_current, approved_by, ops_run_ref,
                 base_action, table_action, approved_fields_json)
            VALUES
                ('00000000-0000-0000-0000-000000000099', %s, %s, 1, TRUE, 'rev@example.test', 'ref-1',
                 'include', 'include', %s::jsonb)
            """,
            (
                base_custom,
                tbl_main,
                json.dumps(
                    {
                        "fldName": {
                            "action": "redact_regex",
                            "rules": [{"pattern": r"\d{3}-\d{4}", "replacement": "[PHONE]", "flags": "g"}],
                        }
                    }
                ),
            ),
        )
    conn.commit()
    rec3 = {"id": "rec003", "fields": {"fldName": "Call 555-1234", "fldScore": "10"}}
    client.pages_by_table[(base_custom, tbl_main)] = [({"records": [rec3]}, server_t2)]
    rep5 = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_custom])
    assert rep5.status == "ok"
    assert _q(
        conn, "SELECT applicant_name FROM base_airtable_synthetic_program.submissions WHERE record_id = 'rec003'"
    ) == [("Call [PHONE]",)]
    conn.close()


def test_atomic_cursor_commit_rolls_back_on_mid_pagination_failure_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_atomic_cursor"))
    base_id = "appSynthAtomic01"
    table_id = "tblSynthAtomic01"
    t1 = datetime(2026, 12, 10, 10, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 10, 11, 0, 0, tzinfo=timezone.utc)

    client = FakeDualWriteClient(
        bases=[{"id": base_id, "name": "Atomic Base"}],
        tables_by_base={
            base_id: [
                {
                    "id": table_id,
                    "name": "Items",
                    "fields": [{"id": "fldVal", "name": "Val", "type": "singleLineText"}],
                }
            ]
        },
        pages_by_table={
            (base_id, table_id): [({"records": [{"id": "recA", "fields": {"fldVal": "v1"}}]}, t1)]
        },
    )
    r1 = run_sync_cycle(client, conn, mode="incremental")
    assert r1.status == "ok"
    cursor_before = _q(
        conn, "SELECT last_cursor_ts FROM ops.airtable_sync_state WHERE base_id = %s AND table_id = %s", (base_id, table_id)
    )[0][0]
    assert cursor_before == datetime(2026, 12, 10, 9, 55, 0, tzinfo=timezone.utc)

    # Page 1 succeeds, Page 2 fails with 503 -> BOTH page 1 rows AND cursor advance MUST roll back!
    client.pages_by_table[(base_id, table_id)] = [
        ({"records": [{"id": "recB", "fields": {"fldVal": "v2"}}], "offset": "1"}, t2),
        AirtableApiError(503, "GET", f"/v0/{base_id}/{table_id}", "upstream error"),
    ]
    r2 = run_sync_cycle(client, conn, mode="incremental")
    assert r2.status == "error" and r2.tables_errored == 1
    # recB must NOT have been committed
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_atomic_base.items WHERE record_id = 'recB'") == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE record_id = 'recB'") == 0
    # Cursor must NOT have moved; consecutive_errors incremented
    cursor_after, errs = _q(
        conn,
        "SELECT last_cursor_ts, consecutive_errors FROM ops.airtable_sync_state WHERE base_id = %s AND table_id = %s",
        (base_id, table_id),
    )[0]
    assert cursor_after == cursor_before and errs == 1
    conn.close()


def test_reconcile_grace_period_two_sweep_delete_and_circuit_breaker_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import run_reconcile

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_reconcile"))
    base_id = "appSynthRec00001"
    table_id = "tblSynthRec00001"

    # Seed 25 records at T0
    t0 = datetime(2026, 12, 10, 8, 0, 0, tzinfo=timezone.utc)
    all_recs = [{"id": f"rec{i:03d}", "fields": {"fldVal": f"v{i}"}} for i in range(25)]
    client = FakeDualWriteClient(
        bases=[{"id": base_id, "name": "Reconcile Base"}],
        tables_by_base={
            base_id: [
                {
                    "id": table_id,
                    "name": "Items",
                    "fields": [{"id": "fldVal", "name": "Val", "type": "singleLineText"}],
                }
            ]
        },
        pages_by_table={(base_id, table_id): [({"records": all_recs}, t0)]},
    )
    r0 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t0)
    assert r0.status == "ok" and r0.rows_fetched == 25

    # 1) Grace period (<10 minutes): rec000 missing at T0+5m -> NOT counted as missed, NOT deleted
    t_5m = datetime(2026, 12, 10, 8, 5, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": all_recs[1:]}, t_5m)]
    r_grace = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t_5m)
    assert r_grace.status == "ok" and r_grace.rows_deleted == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_reconcile_base.items") == 25

    # 2) After 10m grace: 1st miss does NOT delete when confirm_deletes_via_api=False
    t_20m = datetime(2026, 12, 10, 8, 20, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": all_recs[1:]}, t_20m)]
    r_miss1 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t_20m)
    assert r_miss1.status == "ok" and r_miss1.rows_deleted == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_reconcile_base.items WHERE record_id = 'rec000'") == 1

    # 3) 2nd consecutive miss deletes rec000 from typed, raw, and presence tables
    t_30m = datetime(2026, 12, 10, 8, 30, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": all_recs[1:]}, t_30m)]
    r_miss2 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t_30m)
    assert r_miss2.status == "ok" and r_miss2.rows_deleted == 1
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_reconcile_base.items WHERE record_id = 'rec000'") == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE record_id = 'rec000'") == 0

    # 4) Circuit breaker: >5% AND >10 rows missing (15 of 24 rows missing, confirmed via 404) -> aborts ALL deletes!
    t_40m = datetime(2026, 12, 10, 8, 40, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": all_recs[16:]}, t_40m)]
    r_cb = run_reconcile(client, conn, confirm_deletes_via_api=True, now_fn=lambda: t_40m)
    assert r_cb.status == "ok"
    assert r_cb.circuit_breakers_tripped == 1
    assert r_cb.rows_deleted == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_reconcile_base.items") == 24
    conn.close()


# =========================================================================================
# Hardening & Edge-Case Tests
# =========================================================================================


def test_cli_run_once_requires_base_id():
    from orpheus_engine.defs.airtable_sync import cli

    parser = cli.build_parser()
    with pytest.raises(SystemExit) as exc:
        parser.parse_args(["run-once"])
    assert exc.value.code == 2

    parsed = parser.parse_args(["run-once", "--base-id", "appSynthOnce0001"])
    assert parsed.command == "run-once"
    assert parsed.base_id == ["appSynthOnce0001"]


def test_reconcile_403_and_5xx_during_404_confirmation_abort_deletes_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import run_reconcile

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_reconcile_err_abort"))
    base_id = "appSynthErrDel01"
    table_id = "tblSynthErrDel01"
    t0 = datetime(2026, 12, 10, 8, 0, 0, tzinfo=timezone.utc)
    recs = [{"id": f"rec{i:03d}", "fields": {"fldVal": f"v{i}"}} for i in range(5)]

    client = FakeDualWriteClient(
        bases=[{"id": base_id, "name": "Err Delete Base"}],
        tables_by_base={
            base_id: [
                {
                    "id": table_id,
                    "name": "Items",
                    "fields": [{"id": "fldVal", "name": "Val", "type": "singleLineText"}],
                }
            ]
        },
        pages_by_table={(base_id, table_id): [({"records": recs}, t0)]},
    )
    assert run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t0).status == "ok"

    # Past 10-minute grace period, rec000 missing; 403 during confirmation aborts deletes
    t1 = datetime(2026, 12, 10, 8, 20, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": recs[1:]}, t1)]
    client.get_record_error = AirtableApiError(403, "GET", f"/v0/{base_id}/{table_id}/rec000", "forbidden", "FORBIDDEN")
    r403 = run_reconcile(client, conn, confirm_deletes_via_api=True, now_fn=lambda: t1)
    assert r403.status == "ok" and r403.rows_deleted == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_err_delete_base.items WHERE record_id = 'rec000'") == 1

    # Reset missed_sweep_count so rec000 is again a 1st-miss candidate; 503 during confirmation aborts deletes
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE ops.airtable_sync_record_presence SET missed_sweep_count = 0 WHERE record_id = 'rec000'"
        )
    conn.commit()
    t2 = datetime(2026, 12, 10, 8, 40, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": recs[1:]}, t2)]
    client.get_record_error = AirtableApiError(503, "GET", f"/v0/{base_id}/{table_id}/rec000", "unavailable")
    r503 = run_reconcile(client, conn, confirm_deletes_via_api=True, now_fn=lambda: t2)
    assert r503.status == "ok" and r503.rows_deleted == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_err_delete_base.items WHERE record_id = 'rec000'") == 1
    conn.close()


def test_gate1_schema_shape_legacy_overwrite_auto_rename_missing_date_and_exclusions_real_postgres(
    ephemeral_pg,  # noqa: F811
):
    from orpheus_engine.defs.airtable_sync import (
        ensure_approvals_schema,
        run_sync_cycle,
    )

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_gate1_core"))
    t1 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    base_id = "appSynthGate1001"
    table_id = "tblSynthGate1001"
    empty_table_id = "tblSynthOnlyCred"

    fields_v1 = [
        {"id": "fldName", "name": "Name", "type": "singleLineText"},
        {"id": "fldNotes", "name": "Notes", "type": "singleLineText"},
        {"id": "fldFiles", "name": "Files", "type": "multipleAttachments"},
    ]
    rec1 = {
        "id": "recG1",
        "fields": {
            "fldName": "Alice",
            "fldNotes": "initial note",
            "fldFiles": [
                {
                    "id": "att1",
                    "filename": "a.png",
                    "size": 10,
                    "type": "image/png",
                    "url": "https://v5.airtableusercontent.com/signed-v1",
                }
            ],
        },
    }

    client = FakeDualWriteClient(
        bases=[{"id": base_id, "name": "Gate One Base"}],
        tables_by_base={
            base_id: [
                {"id": table_id, "name": "Entries", "fields": copy.deepcopy(fields_v1)},
                {
                    "id": empty_table_id,
                    "name": "SecretsOnly",
                    "fields": [{"id": "fldOnlySecret", "name": "API Key", "type": "singleLineText"}],
                },
            ]
        },
        pages_by_table={
            (base_id, table_id): [({"records": [rec1]}, t1)],
            (base_id, empty_table_id): [({"records": [{"id": "recS1", "fields": {"fldOnlySecret": "leak"}}]}, t1)],
        },
    )

    r1 = run_sync_cycle(client, conn, mode="incremental")
    assert r1.status == "ok"

    # 1) 0 included fields table MUST NOT send an unfiltered list_records request!
    assert all(c["table_id"] != empty_table_id for c in client.list_calls)
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE table_id = %s", (empty_table_id,)) == 0

    # 2) base_airtable_raw_all_bases.bases.schema has exact legacy list shape
    raw_schema = _q(conn, "SELECT schema FROM base_airtable_raw_all_bases.bases WHERE base_id = %s", (base_id,))[0][0]
    assert isinstance(raw_schema, list)
    entry_schema = next(t for t in raw_schema if t["table_id"] == table_id)
    assert entry_schema == {
        "table_id": table_id,
        "table_name": "Entries",
        "fields": [
            {"id": "fldName", "name": "Name", "type": "singleLineText"},
            {"id": "fldNotes", "name": "Notes", "type": "singleLineText"},
            {"id": "fldFiles", "name": "Files", "type": "multipleAttachments"},
        ],
    }

    # 3) Legacy 6h writer overwrites `fields` with signed URL WITHOUT updating `fields_hash` -> next sync repairs it!
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE base_airtable_raw_all_bases.records
            SET fields = jsonb_set(fields, '{Files,0,url}', '"https://v5.airtableusercontent.com/reintroduced"'::jsonb)
            WHERE base_id = %s AND table_id = %s AND record_id = 'recG1'
            """,
            (base_id, table_id),
        )
    conn.commit()
    t2 = datetime(2026, 12, 10, 12, 5, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": [rec1]}, t2)]
    r_repair = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_id])
    assert r_repair.status == "ok"
    assert r_repair.rows_written_raw == 1  # repaired even though fields_hash matched!
    repaired_fields = _q(
        conn, "SELECT fields FROM base_airtable_raw_all_bases.records WHERE record_id = 'recG1'"
    )[0][0]
    assert "url" not in repaired_fields["Files"][0]

    # 4) Missing Date header keeps cursor unchanged (never advances with local clock)
    cursor_before = _q(
        conn, "SELECT last_cursor_ts FROM ops.airtable_sync_state WHERE base_id = %s AND table_id = %s", (base_id, table_id)
    )[0][0]
    assert cursor_before == datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": [rec1]}, None)]
    r_nodate = run_sync_cycle(
        client,
        conn,
        mode="incremental",
        base_ids=[base_id],
        now_fn=lambda: datetime(2026, 12, 10, 23, 0, 0, tzinfo=timezone.utc),
    )
    assert r_nodate.status == "ok"
    cursor_after_nodate = _q(
        conn, "SELECT last_cursor_ts FROM ops.airtable_sync_state WHERE base_id = %s AND table_id = %s", (base_id, table_id)
    )[0][0]
    assert cursor_after_nodate == cursor_before

    # 5) Automatic field rename detected & applied during normal sync (no manual handle_field_rename call!)
    #    AND newly excluded credential field (fldNotes renamed to "API Key") dropped from typed table & stripped from raw_all_bases!
    fields_v2 = [
        {"id": "fldName", "name": "Full Name", "type": "singleLineText"},
        {"id": "fldNotes", "name": "API Key", "type": "singleLineText"},
        {"id": "fldFiles", "name": "Files", "type": "multipleAttachments"},
    ]
    client.tables_by_base[base_id][0]["fields"] = fields_v2
    # Return 0 changed records so rename + exclusion must happen purely from metadata during sync!
    t3 = datetime(2026, 12, 10, 12, 10, 0, tzinfo=timezone.utc)
    client.pages_by_table[(base_id, table_id)] = [({"records": []}, t3)]
    r_rename = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_id])
    assert r_rename.status == "ok"

    cols = {
        c
        for (c,) in _q(
            conn,
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'base_airtable_gate_one_base' AND table_name = 'entries'",
        )
    }
    assert "full_name" in cols and "name" not in cols
    assert "notes" not in cols and "api_key" not in cols  # newly excluded credential column dropped!
    assert _q(conn, "SELECT full_name FROM base_airtable_gate_one_base.entries WHERE record_id = 'recG1'") == [("Alice",)]
    raw_after = _q(conn, "SELECT fields FROM base_airtable_raw_all_bases.records WHERE record_id = 'recG1'")[0][0]
    assert raw_after["Full Name"] == "Alice" and "Name" not in raw_after
    assert "Notes" not in raw_after and "API Key" not in raw_after  # stripped from raw_all_bases too!

    # 6) Active approval with table_action='exclude' drops typed table and clears raw_all_bases + presence rows
    ensure_approvals_schema(conn)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.airtable_sync_approvals
                (approval_id, base_id, table_id, version, is_current, approved_by, ops_run_ref,
                 base_action, table_action, approved_fields_json)
            VALUES
                ('00000000-0000-0000-0000-000000000101', %s, %s, 1, TRUE, 'rev@example.test', 'ref-ex',
                 'include', 'exclude', '{}'::jsonb)
            """,
            (base_id, table_id),
        )
    conn.commit()
    r_excl = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_id])
    assert r_excl.status == "ok" and r_excl.tables_excluded == 1
    assert _q(conn, "SELECT to_regclass('base_airtable_gate_one_base.entries')") == [(None,)]
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE base_id = %s AND table_id = %s", (base_id, table_id)) == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_record_presence WHERE base_id = %s AND table_id = %s", (base_id, table_id)) == 0
    conn.close()


def test_gate1_concurrent_hot_and_reconcile_same_base_no_lock_contention_real_postgres(ephemeral_pg):  # noqa: F811
    import threading

    from orpheus_engine.defs.airtable_sync import run_sync_cycle, sync_table

    dsn = _wh(ephemeral_pg, "at_concurrent_tables")
    conn_setup = psycopg2.connect(dsn)
    base_id = "appSynthConc0001"
    tbl_a = "tblSynthConcA001"
    tbl_b = "tblSynthConcB001"
    t1 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)

    table_a = {"id": tbl_a, "name": "Table A", "fields": [{"id": "fldA", "name": "A", "type": "singleLineText"}]}
    table_b = {"id": tbl_b, "name": "Table B", "fields": [{"id": "fldB", "name": "B", "type": "singleLineText"}]}
    client = FakeDualWriteClient(
        bases=[{"id": base_id, "name": "Concurrent Base"}],
        tables_by_base={base_id: [table_a, table_b]},
        pages_by_table={
            (base_id, tbl_a): [({"records": [{"id": "recA1", "fields": {"fldA": "v1"}}]}, t1)],
            (base_id, tbl_b): [({"records": [{"id": "recB1", "fields": {"fldB": "v1"}}]}, t1)],
        },
    )
    # Initial sync creates schema and both tables
    assert run_sync_cycle(client, conn_setup, mode="incremental").status == "ok"
    conn_setup.close()

    # Now hold an active transaction reading/writing Table A while concurrently syncing Table B
    # with an aggressive 500ms lock_timeout — must NOT fail with LockNotAvailable!
    conn_a = psycopg2.connect(dsn, options="-c lock_timeout=500")
    conn_b = psycopg2.connect(dsn, options="-c lock_timeout=500")
    entered_a = threading.Event()
    release_a = threading.Event()
    errors: list[Any] = []

    class SlowTableAClient(FakeDualWriteClient):
        def list_records_page_with_meta(self, bid, tid, **kw):
            if tid == tbl_a:
                entered_a.set()
                release_a.wait(timeout=5.0)
            return super().list_records_page_with_meta(bid, tid, **kw)

    slow_client = SlowTableAClient(
        bases=client.bases,
        tables_by_base=client.tables_by_base,
        pages_by_table={
            (base_id, tbl_a): [({"records": [{"id": "recA2", "fields": {"fldA": "v2"}}]}, t1)],
            (base_id, tbl_b): [({"records": [{"id": "recB2", "fields": {"fldB": "v2"}}]}, t1)],
        },
    )

    def _run_a():
        try:
            res = sync_table(
                slow_client,
                conn_a,
                base_id=base_id,
                base_name="Concurrent Base",
                table_meta=table_a,
                base_credential_ids=frozenset(),
                target_schema="base_airtable_concurrent_base",
                target_table="table_a",
                write_typed=True,
                mode="incremental",
            )
            if res.status != "ok":
                errors.append(res)
        except Exception as exc:
            errors.append(exc)

    th = threading.Thread(target=_run_a)
    th.start()
    assert entered_a.wait(timeout=5.0)
    try:
        res_b = sync_table(
            slow_client,
            conn_b,
            base_id=base_id,
            base_name="Concurrent Base",
            table_meta=table_b,
            base_credential_ids=frozenset(),
            target_schema="base_airtable_concurrent_base",
            target_table="table_b",
            write_typed=True,
            mode="reconcile",
            confirm_deletes_via_api=False,
        )
        assert res_b.status == "ok", res_b
    finally:
        release_a.set()
        th.join(timeout=5.0)
        conn_a.close()
        conn_b.close()

    assert errors == []


def test_gate1_hot_demotion_dlt_duplicate_guard_missing_base_and_per_base_isolation_real_postgres(
    ephemeral_pg, monkeypatch,  # noqa: F811
):
    from orpheus_engine.defs.airtable_sync import (
        engine as sync_engine,
        run_hot_sync,
        run_sync_cycle,
        run_warm_cold_sync,
    )

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_gate1_orchestration"))
    t1 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)

    base_a = "appSynthHotA0001"
    base_b = "appSynthHotB0002"
    base_dlt_1 = "appSynthCamp0001"
    base_dlt_2 = "appSynthCamp0002"
    tbl_a = "tblHotA0001"
    tbl_b = "tblHotB0002"
    tbl_d1 = "tblCamp0001"
    tbl_d2 = "tblCamp0002"

    def _one_tbl(tid: str) -> list[dict[str, Any]]:
        return [{"id": tid, "name": "Rows", "fields": [{"id": "fldV", "name": "V", "type": "singleLineText"}]}]

    client = FakeDualWriteClient(
        bases=[
            {"id": base_a, "name": "Alpha"},
            {"id": base_b, "name": "Beta"},
            {"id": base_dlt_1, "name": "Campfire"},
            {"id": base_dlt_2, "name": "Campfire"},
        ],
        tables_by_base={
            base_a: _one_tbl(tbl_a),
            base_b: _one_tbl(tbl_b),
            base_dlt_1: _one_tbl(tbl_d1),
            base_dlt_2: _one_tbl(tbl_d2),
        },
        pages_by_table={
            (base_a, tbl_a): [({"records": [{"id": "recA1", "fields": {"fldV": "a1"}}]}, t1)],
            (base_b, tbl_b): [({"records": [{"id": "recB1", "fields": {"fldV": "b1"}}]}, t1)],
            (base_dlt_1, tbl_d1): [({"records": [{"id": "recD1", "fields": {"fldV": "d1"}}]}, t1)],
            (base_dlt_2, tbl_d2): [({"records": [{"id": "recD2", "fields": {"fldV": "d2"}}]}, t1)],
        },
    )

    # 1) Two bases both named "Campfire", neither of them the real Campfire base:
    # base_airtable_campfire is pinned to that base (warehouse_catalog.json), so
    # each gets a schema of its own and neither takes the pinned name.
    r_dlt = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_dlt_1, base_dlt_2])
    assert r_dlt.status == "ok"
    assert r_dlt.bases_skipped_dlt_managed == 0
    assert r_dlt.rows_written_typed == 2
    assert r_dlt.rows_written_raw == 2
    campfire_schemas = dict(_q(
        conn,
        "SELECT DISTINCT base_id, target_schema FROM ops.airtable_sync_state WHERE base_id = ANY(%s)",
        ([base_dlt_1, base_dlt_2],),
    ))
    assert len(set(campfire_schemas.values())) == 2
    assert all(v.startswith("base_airtable_campfire_") for v in campfire_schemas.values())
    assert _q(conn, "SELECT 1 FROM pg_namespace WHERE nspname = 'base_airtable_campfire'") == []

    # 2) Pins: AIRTABLE_SYNC_HOT_BASE_IDS pins A and B hot. Unpinning B hands it back to
    #    automatic tiering, which demotes it once idle; pinned A is never demoted.
    from orpheus_engine.defs.airtable_sync import TieringPolicy, apply_auto_tiering

    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", f"{base_a},{base_b}")
    r_hot1 = run_hot_sync(client, conn)
    assert r_hot1.status == "ok" and r_hot1.bases_synced == 2
    tiers_1 = dict(_q(conn, "SELECT base_id, tier FROM ops.airtable_sync_state WHERE base_id = ANY(%s)", ([base_a, base_b],)))
    assert tiers_1 == {base_a: "hot", base_b: "hot"}
    apply_auto_tiering(conn, TieringPolicy(), pinned=[base_a, base_b])

    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", base_a)
    r_hot2 = run_hot_sync(client, conn)
    assert r_hot2.status == "ok" and r_hot2.bases_synced == 2  # B stays hot until tiering demotes it
    later = datetime.now(timezone.utc) + timedelta(hours=3)
    tier_report, _ = apply_auto_tiering(conn, TieringPolicy(), pinned=[base_a], now=later)
    assert tier_report.demoted == [base_b]
    tiers_2 = dict(_q(conn, "SELECT base_id, tier FROM ops.airtable_sync_state WHERE base_id = ANY(%s)", ([base_a, base_b],)))
    assert tiers_2 == {base_a: "hot", base_b: "warm"}

    # Warm/cold pass now picks up demoted base_b (and excludes still-hot base_a)
    r_warm = run_warm_cold_sync(client, conn)
    synced_warm_ids = {b.base_id for b in r_warm.base_results}
    assert base_b in synced_warm_ids and base_a not in synced_warm_ids

    # Ad-hoc `run-hot --base-id base_b` does NOT lock base_b back into tier='hot'
    monkeypatch.delenv("AIRTABLE_SYNC_HOT_BASE_IDS", raising=False)
    r_adhoc = run_hot_sync(client, conn, base_ids=[base_b])
    assert r_adhoc.status == "ok"
    assert _q(conn, "SELECT tier FROM ops.airtable_sync_state WHERE base_id = %s", (base_b,)) == [("warm",)]

    # 3) Explicit unknown/inaccessible --base-id records an error (never silently returns "ok")
    r_missing = run_sync_cycle(client, conn, mode="incremental", base_ids=["appDoesNotExist99"])
    assert r_missing.status == "error"
    assert len(r_missing.errors) == 1 and r_missing.errors[0]["base_id"] == "appDoesNotExist99"

    # 4) Per-base error isolation: failing _upsert_raw_base on base_a does NOT abort base_b!
    real_upsert = sync_engine._upsert_raw_base

    def _boom_on_a(cur, bid, bname, tables, synced_at):
        if bid == base_a:
            raise RuntimeError("simulated metadata upsert failure")
        return real_upsert(cur, bid, bname, tables, synced_at)

    monkeypatch.setattr(sync_engine, "_upsert_raw_base", _boom_on_a)
    r_iso = run_sync_cycle(client, conn, mode="incremental", base_ids=[base_a, base_b])
    assert r_iso.status == "partial_error"
    assert r_iso.bases_synced == 1
    assert any(e["base_id"] == base_a for e in r_iso.errors)
    assert any(b.base_id == base_b and b.status == "ok" for b in r_iso.base_results)
    monkeypatch.setattr(sync_engine, "_upsert_raw_base", real_upsert)

    # 5) With no pins left, automatic tiering demotes the idle base A too.
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", "")
    apply_auto_tiering(conn, TieringPolicy(), pinned=[], now=later + timedelta(hours=3))
    r_empty_hot = run_hot_sync(client, conn)
    assert r_empty_hot.status == "ok" and r_empty_hot.bases_scanned == 0
    tiers_empty = dict(_q(conn, "SELECT base_id, tier FROM ops.airtable_sync_state WHERE base_id = ANY(%s)", ([base_a, base_b],)))
    assert tiers_empty == {base_a: "warm", base_b: "warm"}

    # 6) Mixed accessible + inaccessible hot bases: accessible base syncs cleanly without failing run
    monkeypatch.setenv("AIRTABLE_SYNC_HOT_BASE_IDS", f"{base_a},appInaccessible99")
    r_mixed = run_hot_sync(client, conn)
    assert r_mixed.status == "ok"
    assert r_mixed.bases_synced == 1
    assert r_mixed.errors == []
    conn.close()


def test_unknown_field_ids_dropped_and_colliding_or_swapped_column_names_safe(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import (
        resolve_column_names,
        run_sync_cycle,
    )
    from orpheus_engine.defs.airtable_sync.engine import (
        build_table_filter_plan,
        sanitize_record_once,
    )

    # 1) Unknown field IDs not in schema plan are dropped fail-closed
    plan = build_table_filter_plan(
        [{"id": "fldKnown1", "name": "Title", "type": "singleLineText"}],
        base_credential_ids=frozenset(),
    )
    by_id, by_name = sanitize_record_once(
        {"id": "rec1", "fields": {"fldKnown1": "Hello", "fldUnknownSecret": "leaked-val"}},
        plan,
    )
    assert by_id == {"fldKnown1": "Hello"}
    assert by_name == {"Title": "Hello"}

    # 2) Adding a colliding field preserves existing column name (suffixes only newcomer)
    cols = resolve_column_names(
        [
            {"id": "fldStatus1", "name": "Status"},
            {"id": "fldStatus2", "name": "Status!"},
        ],
        persisted={"fldStatus1": "status"},
    )
    assert cols["fldStatus1"] == "status"
    assert cols["fldStatus2"] != "status" and cols["fldStatus2"].startswith("status_")

    # 3) Simultaneous rename (Foo -> Bar) + new field (Foo) in Postgres 18 succeeds cleanly
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_rename_swap"))
    t1 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 10, 12, 5, 0, tzinfo=timezone.utc)
    bid, tid = "appSwapBase0001", "tblSwapTbl0001"
    client = FakeDualWriteClient(
        bases=[{"id": bid, "name": "Swap Base"}],
        tables_by_base={
            bid: [{"id": tid, "name": "Items", "fields": [{"id": "fldA", "name": "Foo", "type": "singleLineText"}]}]
        },
        pages_by_table={(bid, tid): [({"records": [{"id": "rec1", "fields": {"fldA": "old-a"}}]}, t1)]},
    )
    assert run_sync_cycle(client, conn, mode="incremental").status == "ok"

    # Rename fldA Foo -> Bar AND add new fldC named Foo (ordered before fldA!)
    client.tables_by_base[bid] = [
        {
            "id": tid,
            "name": "Items",
            "fields": [
                {"id": "fldC", "name": "Foo", "type": "singleLineText"},
                {"id": "fldA", "name": "Bar", "type": "singleLineText"},
            ],
        }
    ]
    client.pages_by_table[(bid, tid)] = [
        ({"records": [{"id": "rec1", "fields": {"fldA": "new-a", "fldC": "val-c"}}]}, t2)
    ]
    r2 = run_sync_cycle(client, conn, mode="incremental")
    assert r2.status == "ok", f"expected ok on swap rename, got {r2}"
    rows = _q(conn, "SELECT record_id, bar, foo FROM base_airtable_swap_base.items")
    assert rows == [("rec1", "new-a", "val-c")]
    conn.close()


def test_sync_and_hot_sensor_catalog_queries_against_real_catalog_schema(ephemeral_pg):  # noqa: F811
    """Verify sync_base and _query_catalog_base_status work when ops.airtable_catalog_* tables exist."""
    from orpheus_engine.defs.airtable_sync import ensure_catalog_schema, run_sync_cycle
    from orpheus_engine.defs.airtable_sync.definitions import _query_catalog_base_status

    dsn = _wh(ephemeral_pg, "at_real_catalog_interop")
    conn = psycopg2.connect(dsn)
    ensure_catalog_schema(conn)

    t1 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    bid_ok = "appCatOkBase0001"
    bid_inacc = "appCatNoPat00002"
    tid_ok = "tblCatOk00000001"
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.airtable_catalog_bases
                (base_id, base_name, pat_accessible, first_seen_at, last_seen_at)
            VALUES
                (%s, 'Catalog OK', TRUE, NOW(), NOW()),
                (%s, 'Catalog NoPAT', FALSE, NOW(), NOW())
            """,
            (bid_ok, bid_inacc),
        )
        cur.execute(
            """
            INSERT INTO ops.airtable_catalog_tables
                (base_id, table_id, table_name, table_schema_fingerprint, field_count, first_seen_at, last_seen_at)
            VALUES (%s, %s, 'Items', 'fp-table-1', 1, NOW(), NOW())
            """,
            (bid_ok, tid_ok),
        )
        cur.execute(
            """
            INSERT INTO ops.airtable_catalog_fields
                (base_id, table_id, field_id, field_name, field_type, definition_fingerprint, first_seen_at, last_seen_at)
            VALUES (%s, %s, 'fldCat1', 'Title', 'singleLineText', 'fp-field-1', NOW(), NOW())
            """,
            (bid_ok, tid_ok),
        )
    conn.commit()

    # 1) Sensor catalog status query runs cleanly against real ops.airtable_catalog_* schema
    status = _query_catalog_base_status(dsn, (bid_ok, bid_inacc))
    assert status == {bid_ok: (True, True), bid_inacc: (False, False)}

    # 2) Sync cycle runs cleanly when ops.airtable_catalog_fields exists
    client = FakeDualWriteClient(
        bases=[{"id": bid_ok, "name": "Catalog OK"}],
        tables_by_base={
            bid_ok: [{"id": tid_ok, "name": "Items", "fields": [{"id": "fldCat1", "name": "Title", "type": "singleLineText"}]}]
        },
        pages_by_table={(bid_ok, tid_ok): [({"records": [{"id": "rec1", "fields": {"fldCat1": "Hello"}}]}, t1)]},
    )
    report = run_sync_cycle(client, conn, mode="incremental")
    assert report.status == "ok", f"expected ok with catalog schema present, got {report}"
    assert report.rows_written_typed == 1
    assert report.rows_written_raw == 1

    # 3) Engine-level exclude_base cleans up typed schema, raw_all_bases rows, presence, and resets cursor
    apply_airtable_approval_spec(
        conn,
        {
            "schema_version": 1,
            "base_id": bid_ok,
            "ops_run_ref": "excl-test-1",
            "approved_by": "reviewer@example.test",
            "base_action": "exclude_base",
            "base_rationale": "exclude entire base",
        },
    )
    excl_report = run_sync_cycle(client, conn, mode="incremental")
    assert excl_report.status == "ok", f"expected ok on exclude_base, got {excl_report}"
    assert _q(conn, "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'base_airtable_catalog_ok'") == []
    assert _q(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE base_id = %s", (bid_ok,)) == [(0,)]
    assert _q(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.bases WHERE base_id = %s", (bid_ok,)) == [(0,)]
    assert _q(conn, "SELECT COUNT(*) FROM ops.airtable_sync_record_presence WHERE base_id = %s", (bid_ok,)) == [(0,)]
    assert _q(conn, "SELECT last_cursor_ts, row_count FROM ops.airtable_sync_state WHERE base_id = %s", (bid_ok,)) == [(None, 0)]
    conn.close()


def test_data_sync_field_rename_preserves_catalog_history_and_events(ephemeral_pg):  # noqa: F811
    """Renaming a field during data sync must NOT overwrite ops.airtable_catalog_fields before catalog sync runs."""
    from orpheus_engine.defs.airtable_sync import run_sync_cycle, sync_airtable_catalog

    dsn = _wh(ephemeral_pg, "at_rename_preserves_catalog")
    conn = psycopg2.connect(dsn)
    t1 = datetime(2026, 12, 10, 12, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 10, 12, 5, 0, tzinfo=timezone.utc)
    bid = "appCatRenBase001"
    tid = "tblCatRenTbl0001"

    class _CatalogAndDataClient(FakeDualWriteClient):
        def list_bases(self):
            return list(self.bases)

        def get_base_schema(self, base_id: str) -> dict[str, Any]:
            return {"tables": list(self.tables_by_base.get(base_id, []))}

    client = _CatalogAndDataClient(
        bases=[{"id": bid, "name": "Catalog Rename Base", "permissionLevel": "read"}],
        tables_by_base={
            bid: [
                {
                    "id": tid,
                    "name": "Items",
                    "fields": [{"id": "fldRen1", "name": "Old Label", "type": "singleLineText"}],
                }
            ]
        },
        pages_by_table={(bid, tid): [({"records": [{"id": "rec1", "fields": {"fldRen1": "val1"}}]}, t1)]},
    )

    # 1) Initial catalog sync + initial data sync
    c1 = sync_airtable_catalog(client, conn, full=True)
    assert c1.status == "ok"
    r1 = run_sync_cycle(client, conn, mode="incremental")
    assert r1.status == "ok"

    # 2) Rename field in Airtable; data sync runs BEFORE catalog sync
    client.tables_by_base[bid] = [
        {
            "id": tid,
            "name": "Items",
            "fields": [{"id": "fldRen1", "name": "New Label", "type": "singleLineText"}],
        }
    ]
    client.pages_by_table[(bid, tid)] = [({"records": []}, t2)]
    r2 = run_sync_cycle(client, conn, mode="incremental")
    assert r2.status == "ok"
    # Typed column & raw JSONB key are renamed, while catalog still sees old name until catalog sync runs
    assert _q(conn, "SELECT new_label FROM base_airtable_catalog_rename_base.items") == [("val1",)]
    assert _q(conn, "SELECT fields FROM base_airtable_raw_all_bases.records WHERE base_id = %s", (bid,)) == [({"New Label": "val1"},)]
    assert _q(conn, "SELECT field_name FROM ops.airtable_catalog_fields WHERE base_id = %s AND field_id = 'fldRen1'", (bid,)) == [("Old Label",)]

    # 3) Next catalog sync observes the rename, emits field_renamed event, and rolls over SCD2 history
    c2 = sync_airtable_catalog(client, conn, full=True)
    assert c2.status == "ok"
    events = _q(
        conn,
        "SELECT event_type FROM ops.airtable_catalog_events WHERE base_id = %s AND field_id = 'fldRen1' ORDER BY event_id",
        (bid,),
    )
    assert ("field_renamed",) in events
    history_rows = _q(
        conn,
        "SELECT field_name, valid_to IS NULL FROM ops.airtable_catalog_history WHERE base_id = %s AND field_id = 'fldRen1' ORDER BY valid_from",
        (bid,),
    )
    assert history_rows == [("Old Label", False), ("New Label", True)]
    conn.close()


def test_deterministic_table_status_across_catalog_sync_engine_error_and_exclusions_real_postgres(
    ephemeral_pg,  # noqa: F811
):
    """ops.airtable_sync_table_status reflects deterministic filtering, stays consistent across catalog+engine, preserves errors, and honors exclusions."""
    from orpheus_engine.defs.airtable_sync import (
        STATUS_REASON_DETERMINISTIC,
        load_table_statuses,
        run_sync_cycle,
        sync_airtable_catalog,
    )

    dsn = _wh(ephemeral_pg, "at_status_semantics")
    conn = psycopg2.connect(dsn)
    t1 = datetime(2026, 12, 10, 13, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 10, 13, 5, 0, tzinfo=timezone.utc)
    bid = "appStatusSem0001"
    tid_main = "tblStatusMain001"
    tid_link = "tblStatusLink001"

    tables_payload = [
        {
            "id": tid_main,
            "name": "Members",
            "fields": [
                {"id": "fldName", "name": "Full Name", "type": "singleLineText"},
                {"id": "fldKey", "name": "API Key", "type": "singleLineText"},
                {"id": "fldLink", "name": "Linked Records", "type": "multipleRecordLinks", "options": {"linkedTableId": tid_link}},
            ],
        },
        {
            "id": tid_link,
            "name": "Credentials",
            "fields": [
                {"id": "fldLabel", "name": "Label", "type": "singleLineText"},
                {
                    "id": "fldLookup",
                    "name": "Copied Key",
                    "type": "multipleLookupValues",
                    "options": {"recordLinkFieldId": "fldLinkBack", "fieldIdInLinkedTable": "fldKey"},
                },
            ],
        },
    ]

    class _StatusClient(FakeDualWriteClient):
        fail_table: str | None = None

        def list_bases(self):
            return list(self.bases)

        def get_base_schema(self, base_id: str) -> dict[str, Any]:
            return {"tables": list(self.tables_by_base.get(base_id, []))}

        def list_records_page_with_meta(self, base_id: str, table_id: str, **kwargs):
            if self.fail_table == table_id:
                raise RuntimeError("synthetic upstream timeout")
            return super().list_records_page_with_meta(base_id, table_id, **kwargs)

    client = _StatusClient(
        bases=[{"id": bid, "name": "Status Semantics", "permissionLevel": "read"}],
        tables_by_base={bid: tables_payload},
        pages_by_table={
            (bid, tid_main): [
                ({"records": [{"id": "rec1", "fields": {"fldName": "Ada", "fldKey": "secret-val"}}]}, t1),
            ],
            (bid, tid_link): [
                ({"records": [{"id": "rec2", "fields": {"fldLabel": "Main", "fldLookup": ["secret-val"]}}]}, t1),
            ],
        },
    )

    # 1) Newly cataloged tables immediately classify as syncing via deterministic credential filter (never pending_initial_review),
    # including cross-table lookup inheritance of credential fields.
    c1 = sync_airtable_catalog(client, conn, full=True)
    assert c1.status == "ok"
    rows_after_cat = {
        r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])
    }
    assert rows_after_cat[tid_main]["sync_status"] == "syncing"
    assert rows_after_cat[tid_main]["status_reason"] == STATUS_REASON_DETERMINISTIC
    assert rows_after_cat[tid_main]["excluded_fields"] == ["API Key"]
    assert rows_after_cat[tid_main]["redacted_fields"] == []
    assert rows_after_cat[tid_link]["sync_status"] == "syncing"
    assert rows_after_cat[tid_link]["excluded_fields"] == ["Copied Key"]

    # 2) Data sync updates last_synced_at and keeps consistent status + excluded_fields.
    r1 = run_sync_cycle(client, conn, mode="incremental")
    assert r1.status == "ok"
    rows_after_sync = {r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])}
    assert rows_after_sync[tid_main]["sync_status"] == "syncing"
    assert rows_after_sync[tid_main]["status_reason"] == STATUS_REASON_DETERMINISTIC
    assert rows_after_sync[tid_main]["excluded_fields"] == ["API Key"]
    assert rows_after_sync[tid_main]["last_synced_at"] is not None
    synced_ts = rows_after_sync[tid_main]["last_synced_at"]

    # 3) Re-running catalog sync preserves syncing, excluded_fields, and last_synced_at.
    c2 = sync_airtable_catalog(client, conn, full=True)
    assert c2.status == "ok"
    rows_after_cat2 = {r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])}
    assert rows_after_cat2[tid_main]["sync_status"] == "syncing"
    assert rows_after_cat2[tid_main]["status_reason"] == STATUS_REASON_DETERMINISTIC
    assert rows_after_cat2[tid_main]["excluded_fields"] == ["API Key"]
    assert rows_after_cat2[tid_main]["last_synced_at"] == synced_ts

    # 4) Sync error sets sync_status='error', catalog refresh preserves error, and next clean sync recovers to 'syncing'.
    client.fail_table = tid_main
    r_err = run_sync_cycle(client, conn, mode="incremental")
    assert r_err.status != "ok"
    err_row = {r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])}[tid_main]
    assert err_row["sync_status"] == "error"
    assert "synthetic upstream timeout" in (err_row["status_reason"] or "")

    c3 = sync_airtable_catalog(client, conn, full=True)
    assert c3.status == "ok"
    err_after_cat = {r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])}[tid_main]
    assert err_after_cat["sync_status"] == "error"
    assert err_after_cat["excluded_fields"] == ["API Key"]

    client.fail_table = None
    client.pages_by_table[(bid, tid_main)] = [({"records": []}, t2)]
    client.pages_by_table[(bid, tid_link)] = [({"records": []}, t2)]
    r_ok = run_sync_cycle(client, conn, mode="incremental")
    assert r_ok.status == "ok"
    rec_row = {r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])}[tid_main]
    assert rec_row["sync_status"] == "syncing"
    assert rec_row["status_reason"] == STATUS_REASON_DETERMINISTIC
    assert rec_row["excluded_fields"] == ["API Key"]

    # 5) Explicit table exclude overrides deterministic filter and cleans up typed + raw rows.
    apply_airtable_approval_spec(
        conn,
        {
            "schema_version": 1,
            "base_id": bid,
            "ops_run_ref": "excl-tbl-1",
            "approved_by": "reviewer@example.test",
            "base_action": "include",
            "tables": {tid_link: {"table_action": "exclude", "rationale": "sensitive staging table"}},
        },
    )
    r_excl_tbl = run_sync_cycle(client, conn, mode="incremental")
    assert r_excl_tbl.status == "ok"
    after_tbl_excl = {r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])}
    assert after_tbl_excl[tid_link]["sync_status"] == "excluded"
    assert after_tbl_excl[tid_link]["status_reason"] == "sensitive staging table"
    assert after_tbl_excl[tid_main]["sync_status"] == "syncing"
    assert _q(conn, "SELECT to_regclass('base_airtable_status_semantics.credentials')") == [(None,)]

    # 6) Explicit base exclude overrides everything and cleans up schema + raw records.
    apply_airtable_approval_spec(
        conn,
        {
            "schema_version": 1,
            "base_id": bid,
            "ops_run_ref": "excl-base-1",
            "approved_by": "reviewer@example.test",
            "base_action": "exclude_base",
            "base_rationale": "base excluded",
        },
    )
    r_excl_base = run_sync_cycle(client, conn, mode="incremental")
    assert r_excl_base.status == "ok"
    after_base_excl = {r["table_id"]: r for r in load_table_statuses(conn, base_ids=[bid])}
    assert after_base_excl[tid_main]["sync_status"] == "excluded"
    assert after_base_excl[tid_link]["sync_status"] == "excluded"
    assert _q(conn, "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'base_airtable_status_semantics'") == []
    conn.close()


def test_drift_paused_explicit_approval_is_respected_by_engine_and_preserves_drift_detected_at_real_postgres(
    ephemeral_pg,  # noqa: F811
):
    """When an explicitly approved Airtable table drifts, engine pauses it without overwriting drift_paused or resetting drift_detected_at, while sibling tables keep syncing."""
    from orpheus_engine.defs.airtable_sync import (
        STATUS_REASON_APPROVAL_AND_DETERMINISTIC,
        run_sync_cycle,
        sync_airtable_catalog,
    )

    dsn = _wh(ephemeral_pg, "at_drift_pause_engine")
    conn = psycopg2.connect(dsn)
    t1 = datetime(2026, 12, 10, 14, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 12, 10, 14, 5, 0, tzinfo=timezone.utc)
    bid = "appDriftPause001"
    tid_a = "tblDriftMain0001"
    tid_b = "tblDriftSib00001"

    tables_v1 = [
        {
            "id": tid_a,
            "name": "Scores",
            "fields": [
                {"id": "fldName", "name": "Name", "type": "singleLineText"},
                {"id": "fldScore", "name": "Score", "type": "number"},
            ],
        },
        {
            "id": tid_b,
            "name": "Siblings",
            "fields": [
                {"id": "fldLabel", "name": "Label", "type": "singleLineText"},
            ],
        },
    ]

    class _DriftClient(FakeDualWriteClient):
        def list_bases(self):
            return list(self.bases)

        def get_base_schema(self, base_id: str) -> dict[str, Any]:
            return {"tables": list(self.tables_by_base.get(base_id, []))}

    client = _DriftClient(
        bases=[{"id": bid, "name": "Drift Base", "permissionLevel": "read"}],
        tables_by_base={bid: copy.deepcopy(tables_v1)},
        pages_by_table={
            (bid, tid_a): [({"records": [{"id": "recA1", "fields": {"fldName": "Ada", "fldScore": 10}}]}, t1)],
            (bid, tid_b): [({"records": [{"id": "recB1", "fields": {"fldLabel": "v1"}}]}, t1)],
        },
    )

    # 1) Catalog sync + explicit v1 approval for tid_a
    assert sync_airtable_catalog(client, conn, full=True).status == "ok"
    fp_v1 = _q(
        conn,
        "SELECT live_schema_fingerprint FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (bid, tid_a),
    )[0][0]
    apply_airtable_approval_spec(
        conn,
        {
            "schema_version": 1,
            "base_id": bid,
            "ops_run_ref": "drift-v1",
            "approved_by": "reviewer@example.test",
            "base_action": "include",
            "tables": {
                tid_a: {
                    "table_action": "include",
                    "table_schema_fingerprint": fp_v1,
                    "fields": {
                        "fldName": {"action": "include"},
                        "fldScore": {"action": "include"},
                    },
                }
            },
        },
    )
    r1 = run_sync_cycle(client, conn, mode="incremental")
    assert r1.status == "ok"
    assert _q(conn, "SELECT COUNT(*) FROM base_airtable_drift_base.scores") == [(1,)]

    # 2) Drift tid_a: fldScore changes type number -> currency; add a new row to both tables
    tables_v2 = copy.deepcopy(tables_v1)
    tables_v2[0]["fields"][1]["type"] = "currency"
    client.tables_by_base[bid] = tables_v2
    client.pages_by_table[(bid, tid_a)] = [
        ({"records": [{"id": "recA2", "fields": {"fldName": "Grace", "fldScore": 99}}]}, t2)
    ]
    client.pages_by_table[(bid, tid_b)] = [
        ({"records": [{"id": "recB2", "fields": {"fldLabel": "v2"}}]}, t2)
    ]

    # Catalog sync marks tid_a drift_paused with drift_detected_at = T1
    assert sync_airtable_catalog(client, conn, full=True).status == "ok"
    st_cat1 = _q(
        conn,
        "SELECT sync_status, status_reason, drift_detected_at FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (bid, tid_a),
    )[0]
    assert st_cat1[0] == "drift_paused"
    assert "type changed" in (st_cat1[1] or "")
    drift_at_t1 = st_cat1[2]
    assert drift_at_t1 is not None

    # 3) Engine run MUST pause tid_a (0 new rows written, status stays drift_paused, drift_detected_at unchanged)
    # while sibling tid_b continues syncing normally!
    r2 = run_sync_cycle(client, conn, mode="incremental")
    assert r2.status == "ok"
    by_tid = {t.table_id: t for t in r2.base_results[0].tables}
    assert by_tid[tid_a].status == "drift_paused"
    assert by_tid[tid_b].status == "ok"
    assert _q(conn, "SELECT COUNT(*) FROM base_airtable_drift_base.scores") == [(1,)]
    assert _q(conn, "SELECT COUNT(*) FROM base_airtable_drift_base.siblings") == [(2,)]
    st_after_eng = _q(
        conn,
        "SELECT sync_status, status_reason, drift_detected_at FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (bid, tid_a),
    )[0]
    assert st_after_eng == ("drift_paused", st_cat1[1], drift_at_t1)

    # 4) Subsequent catalog sync MUST preserve the exact same drift_detected_at (no reset/flip-flop!)
    time.sleep(0.02)
    assert sync_airtable_catalog(client, conn, full=True).status == "ok"
    st_cat2 = _q(
        conn,
        "SELECT sync_status, status_reason, drift_detected_at FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (bid, tid_a),
    )[0]
    assert st_cat2 == ("drift_paused", st_cat1[1], drift_at_t1)

    # 5) Re-approving v2 clears drift_paused and lets engine sync recA2 cleanly
    fp_v2 = _q(
        conn,
        "SELECT live_schema_fingerprint FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (bid, tid_a),
    )[0][0]
    apply_airtable_approval_spec(
        conn,
        {
            "schema_version": 1,
            "base_id": bid,
            "ops_run_ref": "drift-v2",
            "approved_by": "reviewer@example.test",
            "base_action": "include",
            "tables": {
                tid_a: {
                    "table_action": "include",
                    "table_schema_fingerprint": fp_v2,
                    "fields": {
                        "fldName": {"action": "include"},
                        "fldScore": {"action": "include"},
                    },
                }
            },
        },
    )
    r3 = run_sync_cycle(client, conn, mode="incremental")
    assert r3.status == "ok"
    assert _q(conn, "SELECT COUNT(*) FROM base_airtable_drift_base.scores") == [(2,)]
    st_resumed = _q(
        conn,
        "SELECT sync_status, status_reason, drift_detected_at, drift_diff_json "
        "FROM ops.airtable_sync_table_status WHERE base_id = %s AND table_id = %s",
        (bid, tid_a),
    )[0]
    assert st_resumed == ("syncing", STATUS_REASON_APPROVAL_AND_DETERMINISTIC, None, None)
    conn.close()


def test_derived_fields_reading_approval_excluded_or_redacted_fields_are_excluded():
    """Formula/lookup/rollup fields reading an approval-excluded or redacted field are transitively excluded unless explicitly redacted."""
    from orpheus_engine.defs.airtable_sync.engine import build_table_filter_plan, sanitize_record_once
    from orpheus_engine.defs.airtable_sync.fields import propagate_approval_exclusions

    t1_fields = [
        {"id": "fldName", "name": "Name", "type": "singleLineText"},
        {"id": "fldAddr", "name": "Home Address", "type": "singleLineText"},
        {"id": "fldNote", "name": "Secret Note", "type": "singleLineText"},
        {
            "id": "fldAddrCopy",
            "name": "Addr Copy",
            "type": "formula",
            "options": {"formula": "{fldAddr}", "referencedFieldIds": ["fldAddr"]},
        },
        {
            "id": "fldNoteLeak",
            "name": "Note Copy",
            "type": "formula",
            "options": {"formula": "{fldNote}", "referencedFieldIds": ["fldNote"]},
        },
        {
            "id": "fldNoteRedactedCopy",
            "name": "Note Redacted Copy",
            "type": "formula",
            "options": {"formula": "{fldNote}", "referencedFieldIds": ["fldNote"]},
        },
        {
            "id": "fldAiAddrSummary",
            "name": "AI Address Summary",
            "type": "aiText",
            "options": {"referencedFieldIds": ["fldAddr"]},
        },
    ]
    t2_fields = [
        {"id": "fldTitle", "name": "Title", "type": "singleLineText"},
        {
            "id": "fldCrossAddr",
            "name": "Cross Addr",
            "type": "multipleLookupValues",
            "options": {"recordLinkFieldId": "fldLink", "fieldIdInLinkedTable": "fldAddr"},
        },
    ]
    redact_rule = [{"pattern": "tok_[a-z0-9]+", "replacement": "[REDACTED]", "flags": "g"}]
    approval = AirtableApproval(
        approval_id="00000000-0000-0000-0000-000000000099",
        base_id=BASE,
        table_id=TBL,
        version=1,
        base_action="include",
        table_action="include",
        table_schema_fingerprint="fp",
        approved_fields={
            "fldName": {"action": "include", "field_name": "Name", "field_type": "singleLineText"},
            "fldAddr": {"action": "exclude", "field_name": "Home Address", "field_type": "singleLineText"},
            "fldNote": {
                "action": "redact_regex",
                "field_name": "Secret Note",
                "field_type": "singleLineText",
                "rules": redact_rule,
            },
            "fldNoteRedactedCopy": {
                "action": "redact_regex",
                "field_name": "Note Redacted Copy",
                "field_type": "formula",
                "rules": redact_rule,
            },
        },
    )

    # Single-table: build_table_filter_plan must drop fldAddr, fldAddrCopy, fldNoteLeak, AND fldAiAddrSummary, while keeping redacted fldNote & fldNoteRedactedCopy!
    plan1 = build_table_filter_plan(t1_fields, frozenset(), approval=approval)
    assert {"fldAddr", "fldAddrCopy", "fldNoteLeak", "fldAiAddrSummary"} <= plan1.excluded_field_ids
    assert "fldName" not in plan1.excluded_field_ids
    assert "fldNote" not in plan1.excluded_field_ids
    assert "fldNoteRedactedCopy" not in plan1.excluded_field_ids

    clean_by_id, clean_by_name = sanitize_record_once(
        {
            "id": "rec1",
            "fields": {
                "fldName": "Ada",
                "fldAddr": "123 Private Ln",
                "fldAddrCopy": "123 Private Ln",
                "fldNote": "see tok_abc123",
                "fldNoteLeak": "see tok_abc123",
                "fldNoteRedactedCopy": "copy tok_abc123",
            },
        },
        plan1,
    )
    assert clean_by_name == {
        "Name": "Ada",
        "Secret Note": "see [REDACTED]",
        "Note Redacted Copy": "copy [REDACTED]",
    }
    assert "123 Private Ln" not in str(clean_by_id)
    assert "tok_abc123" not in str(clean_by_id)

    # Cross-table propagation: Table 2 lookup reading Table 1's excluded fldAddr is also excluded!
    all_fields_by_id = {f["id"]: f for f in t1_fields + t2_fields}
    base_prop = propagate_approval_exclusions(all_fields_by_id, {"fldAddr"}, {"fldNote", "fldNoteRedactedCopy"})
    assert "fldCrossAddr" in base_prop
    plan2 = build_table_filter_plan(
        t2_fields,
        frozenset(),
        approval=None,
        base_fields_by_id=all_fields_by_id,
        base_approval_excluded_ids=base_prop,
    )
    assert "fldCrossAddr" in plan2.excluded_field_ids

    # classify_table reports the exact same excluded_fields (including derived fields!)
    live_cf1 = {f["id"]: CatalogField.from_api(TBL, f) for f in t1_fields}
    dec1 = classify_table(approval, live_cf1)
    assert {"Home Address", "Addr Copy", "Note Copy"} <= set(dec1.excluded_fields)
    assert set(dec1.redacted_fields) == {"Secret Note", "Note Redacted Copy"}


def test_coerce_pg_value_hardening_all_edge_cases():
    """Unit tests for strict ISO-8601 dates/timestamps, numeric safety, formula errors, and NUL stripping."""
    from datetime import date
    from decimal import Decimal

    from orpheus_engine.defs.airtable_sync.engine import coerce_pg_value

    # 1) date: valid ISO-8601 dates & datetimes
    assert coerce_pg_value("2026-05-26", "date") == "2026-05-26"
    assert coerce_pg_value("  2026-05-26  ", "DATE") == "2026-05-26"
    assert coerce_pg_value("2026-05-26T14:30:00.000Z", "date") == "2026-05-26"
    assert coerce_pg_value("2026-05-26 14:30:00+00:00", "date") == "2026-05-26"
    assert coerce_pg_value("2024-02-29", "date") == "2024-02-29"
    assert coerce_pg_value("0001-01-01", "date") == "0001-01-01"
    assert coerce_pg_value("9999-12-31", "date") == "9999-12-31"
    assert coerce_pg_value(date(2026, 5, 26), "date") == "2026-05-26"
    assert coerce_pg_value(datetime(2026, 5, 26, 14, 30, tzinfo=timezone.utc), "date") == "2026-05-26"

    # 1b) date: expanded years, negative years, impossible calendar dates, non-ASCII digits, errors -> None
    for bad_date in (
        "+020007-05-26",
        "+020007-05-26T00:00:00.000Z",
        "-000500-01-01",
        "-2026-05-26",
        "0000-01-01",
        "2026-02-29",
        "2026-04-31",
        "2026-13-01",
        "2026-00-10",
        "2026-5-26",
        "2026-05-260",
        "2026-05-26 garbage",
        "2026-05-26T99:99:99Z",
        "2026-05-26T14:30:00+20:00",
        "not-a-date",
        "",
        "٢٠٢٦-٠٥-٢٦",
        {"error": "#ERROR!"},
        {"specialValue": "NaN"},
        True,
        12345,
    ):
        assert coerce_pg_value(bad_date, "date") is None, f"expected None for date {bad_date!r}"

    # 2) timestamptz / timestamp with time zone / timestamp
    for ts_type in ("timestamptz", "timestamp with time zone", "TIMESTAMPTZ", "timestamp"):
        assert coerce_pg_value("2026-05-26T14:30:00.000Z", ts_type) == "2026-05-26T14:30:00.000Z"
        assert coerce_pg_value("2026-05-26T14:30:00Z", ts_type) == "2026-05-26T14:30:00Z"
        assert coerce_pg_value("2026-05-26 14:30:00-05:00", ts_type) == "2026-05-26 14:30:00-05:00"
        assert coerce_pg_value("2026-05-26T14:30Z", ts_type) == "2026-05-26T14:30Z"
        assert coerce_pg_value("2024-02-29T12:00:00Z", ts_type) == "2024-02-29T12:00:00Z"
        assert coerce_pg_value(datetime(2026, 5, 26, 14, 30, tzinfo=timezone.utc), ts_type) == "2026-05-26T14:30:00+00:00"
        for bad_ts in (
            "+020007-05-26T00:00:00.000Z",
            "-000500-01-01T00:00:00.000Z",
            "0000-01-01T00:00:00Z",
            "2026-02-29T12:00:00Z",
            "2026-05-26T25:00:00Z",
            "2026-05-26T14:30:00+20:00",
            "2026-05-26T14:30:00-16:00",
            "2026-W22-2T12:00:00Z",
            "not-a-timestamp",
            "",
            {"error": "#ERROR!"},
            {"specialValue": "NaN"},
            date(2026, 5, 26),
        ):
            assert coerce_pg_value(bad_ts, ts_type) is None, f"expected None for {ts_type} {bad_ts!r}"

    # 3) Numeric types: bool rejected, NaN/Inf rejected, overflow rejected, formula error dicts rejected
    assert coerce_pg_value(9223372036854775807, "bigint") == 9223372036854775807
    assert coerce_pg_value(-9223372036854775808, "bigint") == -9223372036854775808
    assert coerce_pg_value("9223372036854775807", "bigint") == 9223372036854775807
    assert coerce_pg_value("-9223372036854775808", "bigint") == -9223372036854775808
    assert coerce_pg_value("42.0", "bigint") == 42
    assert coerce_pg_value(2147483647, "integer") == 2147483647
    assert coerce_pg_value(-2147483648, "integer") == -2147483648
    assert coerce_pg_value(2147483648, "integer") is None
    assert coerce_pg_value(-2147483649, "integer") is None
    assert coerce_pg_value(42, "double precision") == 42.0
    assert coerce_pg_value("-12.5", "double precision") == -12.5
    assert coerce_pg_value("12345678901234567890.25", "numeric") == Decimal("12345678901234567890.25")
    assert coerce_pg_value(3.5, "numeric(10,2)") == Decimal("3.5")

    for num_type in ("bigint", "integer", "smallint", "double precision", "numeric"):
        for bad_num in (
            True,
            False,
            float("nan"),
            float("inf"),
            float("-inf"),
            "NaN",
            "Infinity",
            "-Infinity",
            "inf",
            "1e99999999",
            "1_000",
            "not-a-number",
            "",
            {"error": "#ERROR!"},
            {"specialValue": "NaN"},
            [1, 2],
        ):
            assert coerce_pg_value(bad_num, num_type) is None, f"expected None for {num_type} {bad_num!r}"

    for bigint_overflow in (9223372036854775808, -9223372036854775809, 10**30, "9223372036854775808", float(2**63)):
        assert coerce_pg_value(bigint_overflow, "bigint") is None
    assert coerce_pg_value(10**400, "double precision") is None
    assert coerce_pg_value("1e400", "double precision") is None
    assert coerce_pg_value("1e200000", "numeric") is None

    # 4) Formula error dicts in text / text[] / boolean
    for scalar_type in ("text", "text[]", "boolean"):
        assert coerce_pg_value({"error": "#ERROR!"}, scalar_type) is None
        assert coerce_pg_value({"specialValue": "NaN"}, scalar_type) is None
    assert coerce_pg_value(float("nan"), "boolean") is None
    assert coerce_pg_value(float("inf"), "boolean") is None

    # 5) NUL byte (\x00) safety across text, text[], and jsonb (and non-finite float safety in jsonb)
    assert coerce_pg_value("hello\x00world", "text") == "helloworld"
    assert coerce_pg_value(["a\x00", "b\x00c", None, {"error": "#ERROR!"}], "text[]") == ["a", "bc", None, None]
    assert coerce_pg_value("solo\x00tag", "text[]") == ["solotag"]
    jsonb_out = coerce_pg_value(
        {"k\x00": "v\x00", "nested": ["x\x00", {"inner\x00": "y\x00"}], "nan": float("nan"), "inf": float("inf")},
        "jsonb",
    )
    assert "\x00" not in jsonb_out and "\\u0000" not in jsonb_out
    assert json.loads(jsonb_out) == {"k": "v", "nested": ["x", {"inner": "y"}], "nan": None, "inf": None}
    # Literal backslash-u0000 text (not an actual NUL byte) stays valid JSON
    lit_jsonb = coerce_pg_value({"path": "C:\\u0000\\file"}, "jsonb")
    assert json.loads(lit_jsonb) == {"path": "C:\\u0000\\file"}


def test_coercion_hardening_expanded_years_errors_overflow_and_nul_real_postgres(ephemeral_pg):  # noqa: F811
    """End-to-end Postgres 18 sync verifies expanded 6-digit years, formula errors, overflows, and NUL bytes never crash."""
    from datetime import date
    from decimal import Decimal

    from orpheus_engine.defs.airtable_sync import run_sync_cycle
    from orpheus_engine.defs.airtable_sync.engine import _upsert_typed_batch

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_coercion_hardening"))
    t1 = datetime(2026, 12, 10, 15, 0, 0, tzinfo=timezone.utc)
    bid = "appSynthCoerce01"
    tid = "tblSynthCoerce01"

    fields_schema = [
        {"id": "fldName", "name": "Name", "type": "singleLineText"},
        {"id": "fldBday", "name": "Birthday", "type": "date"},
        {"id": "fldWhen", "name": "Scheduled At", "type": "dateTime"},
        {"id": "fldSeq", "name": "Sequence", "type": "autoNumber"},
        {"id": "fldMetric", "name": "Metric", "type": "number"},
        {
            "id": "fldCalcNum",
            "name": "Calc Number",
            "type": "formula",
            "options": {"result": {"type": "number"}},
        },
        {
            "id": "fldCalcDate",
            "name": "Calc Date",
            "type": "formula",
            "options": {"result": {"type": "date"}},
        },
        {
            "id": "fldCalcText",
            "name": "Calc Text",
            "type": "formula",
            "options": {"result": {"type": "singleLineText"}},
        },
        {"id": "fldMeta", "name": "Meta", "type": "multipleSelects"},
    ]

    records = [
        {
            # Reproduces exact live prod bug (+020007-05-26) + expanded timestamptz + bigint overflow + NaN + NULs
            "id": "recEdge1",
            "createdTime": "2026-05-26T10:00:00.000Z",
            "fields": {
                "fldName": "Alpha\x00Name",
                "fldBday": "+020007-05-26",
                "fldWhen": "+020007-05-26T00:00:00.000Z",
                "fldSeq": 10**30,
                "fldMetric": float("nan"),
                "fldCalcNum": {"error": "#ERROR!"},
                "fldCalcDate": {"error": "#ERROR!"},
                "fldCalcText": {"specialValue": "NaN"},
                "fldMeta": ["tag\x00one", {"nested\x00key": "val\x00ue"}],
            },
        },
        {
            # Valid ISO date & timestamptz + valid numbers + Infinity in metric
            "id": "recValid2",
            "createdTime": "2026-05-26T14:30:00.000Z",
            "fields": {
                "fldName": "Beta",
                "fldBday": "2026-05-26",
                "fldWhen": "2026-05-26T14:30:00.000Z",
                "fldSeq": 42,
                "fldMetric": 3.5,
                "fldCalcNum": {"specialValue": "NaN"},
                "fldCalcDate": "2026-05-26T14:30:00.000Z",
                "fldCalcText": "ok\x00text",
                "fldMeta": ["clean"],
            },
        },
        {
            # Negative expanded year, impossible Feb 29, float('inf'), bool in bigint/float, bad createdTime
            "id": "recEdge3",
            "createdTime": "+020007-05-26T00:00:00.000Z",
            "fields": {
                "fldName": "Gamma",
                "fldBday": "-000500-01-01",
                "fldWhen": "2026-02-29T12:00:00.000Z",
                "fldSeq": True,
                "fldMetric": float("inf"),
                "fldCalcNum": True,
                "fldCalcDate": "2026-02-29",
                "fldCalcText": {"error": "#ERROR!"},
                "fldMeta": [{"k": float("nan")}],
            },
        },
    ]

    client = FakeDualWriteClient(
        bases=[{"id": bid, "name": "Coerce\x00Base"}],
        tables_by_base={bid: [{"id": tid, "name": "People\x00Table", "fields": fields_schema}]},
        pages_by_table={(bid, tid): [({"records": records}, t1)]},
    )

    rep = run_sync_cycle(client, conn, mode="incremental")
    assert rep.status == "ok", f"expected ok, got {rep}"
    assert rep.tables_errored == 0
    assert rep.rows_written_typed == 3
    assert rep.rows_written_raw == 3

    typed_rows = {
        r[0]: r[1:]
        for r in _q(
            conn,
            "SELECT record_id, _created_time, name, birthday, scheduled_at, sequence, "
            "metric, calc_number, calc_date, calc_text, meta "
            "FROM base_airtable_coerce_base.people_table ORDER BY record_id",
        )
    }
    # recEdge1: malformed date/timestamptz/overflow/NaN/error -> NULL; NULs stripped cleanly
    assert typed_rows["recEdge1"] == (
        datetime(2026, 5, 26, 10, 0, tzinfo=timezone.utc),
        "AlphaName",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        ["tagone", {"nestedkey": "value"}],
    )
    # recValid2: valid date and timestamptz coerce accurately into real Postgres DATE & TIMESTAMPTZ
    assert typed_rows["recValid2"] == (
        datetime(2026, 5, 26, 14, 30, tzinfo=timezone.utc),
        "Beta",
        date(2026, 5, 26),
        datetime(2026, 5, 26, 14, 30, tzinfo=timezone.utc),
        42,
        3.5,
        None,
        date(2026, 5, 26),
        "oktext",
        ["clean"],
    )
    # recEdge3: bad createdTime, negative year, non-leap Feb 29, bool in numeric, inf -> NULL
    assert typed_rows["recEdge3"] == (
        None,
        "Gamma",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        [{"k": None}],
    )

    # Raw JSONB (base_airtable_raw_all_bases.records.fields) preserves raw malformed date/timestamptz/overflow
    # (NUL-sanitized!) even when typed columns fell back to NULL
    raw_rows = {
        r[0]: r[1]
        for r in _q(
            conn,
            "SELECT record_id, fields FROM base_airtable_raw_all_bases.records WHERE base_id = %s",
            (bid,),
        )
    }
    assert raw_rows["recEdge1"]["Birthday"] == "+020007-05-26"
    assert raw_rows["recEdge1"]["Scheduled At"] == "+020007-05-26T00:00:00.000Z"
    assert raw_rows["recEdge1"]["Sequence"] == 10**30
    assert raw_rows["recEdge1"]["Name"] == "AlphaName"
    assert raw_rows["recEdge1"]["Meta"] == ["tagone", {"nestedkey": "value"}]
    assert raw_rows["recEdge3"]["Birthday"] == "-000500-01-01"
    assert raw_rows["recEdge3"]["Scheduled At"] == "2026-02-29T12:00:00.000Z"

    # Also verify pre-existing text[], integer, and numeric columns insert cleanly via _upsert_typed_batch
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE base_airtable_coerce_base.typed_extras (
                record_id TEXT PRIMARY KEY,
                _created_time TIMESTAMPTZ,
                _synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                tags TEXT[],
                small_n INTEGER,
                exact_n NUMERIC
            )
            """
        )
        col_plan = {
            "fldTags": ("tags", "text[]"),
            "fldSmall": ("small_n", "integer"),
            "fldExact": ("exact_n", "numeric"),
        }
        written = _upsert_typed_batch(
            cur,
            "base_airtable_coerce_base",
            "typed_extras",
            col_plan,
            [
                (
                    "recEx1",
                    "2026-05-26T00:00:00Z",
                    {
                        "fldTags": ["x\x00y", "z\x00", {"error": "#ERROR!"}],
                        "fldSmall": 10**30,
                        "fldExact": "12345.6789",
                    },
                ),
                (
                    "recEx2",
                    None,
                    {
                        "fldTags": [],
                        "fldSmall": True,
                        "fldExact": float("nan"),
                    },
                ),
            ],
            t1,
        )
        assert written == 2
    conn.commit()
    extras = _q(
        conn,
        "SELECT record_id, tags, small_n, exact_n FROM base_airtable_coerce_base.typed_extras ORDER BY record_id",
    )
    assert extras == [
        ("recEx1", ["xy", "z", None], None, Decimal("12345.6789")),
        ("recEx2", [], None, None),
    ]
    conn.close()


# =========================================================================================
# Concurrency & Thread-Safety Tests
# =========================================================================================


def test_airtable_sync_settings_max_workers_validation_and_env():
    assert AirtableSyncSettings().max_workers == 8
    assert AirtableSyncSettings(max_workers=1).max_workers == 1
    assert AirtableSyncSettings(max_workers=32).max_workers == 32

    for bad in (0, -1, 33, True, False):
        with pytest.raises(ValueError, match="max_workers"):
            AirtableSyncSettings(max_workers=bad)  # type: ignore[arg-type]

    from_env = AirtableSyncSettings.from_env(env={"AIRTABLE_SYNC_MAX_WORKERS": "12"})
    assert from_env.max_workers == 12
    assert AirtableSyncSettings.from_env(env={"AIRTABLE_SYNC_MAX_WORKERS": "12"}, max_workers=4).max_workers == 4

    for bad_env in ("0", "-1", "33"):
        with pytest.raises(ValueError, match="max_workers"):
            AirtableSyncSettings.from_env(env={"AIRTABLE_SYNC_MAX_WORKERS": bad_env})


def test_airtable_client_thread_local_sessions_and_thread_safe_stats(monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    import requests

    created: list[Any] = []
    created_lock = threading.Lock()

    class _TrackingSession:
        def __init__(self) -> None:
            self.closed = False
            self.thread_ids: set[int] = set()
            with created_lock:
                created.append(self)

        def request(self, method, url, params=None, json=None, headers=None, timeout=None):
            self.thread_ids.add(threading.get_ident())
            return FakeResponse(200, {"records": []})

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(requests, "Session", _TrackingSession)

    settings = _settings(global_rate_per_s=1000.0, global_burst=1000, per_base_rate_per_s=1000.0, per_base_burst=1000)
    barrier = threading.Barrier(4)
    seen_sessions: dict[int, set[int]] = {}
    seen_lock = threading.Lock()

    with AirtableClient(FAKE_PAT, settings, sleep=lambda _s: None) as client:
        def _worker(worker_idx: int) -> None:
            tid = threading.get_ident()
            barrier.wait(timeout=5)
            local_ids: set[int] = set()
            for req_idx in range(25):
                local_ids.add(id(client.session))
                client.list_records_page(f"appSynthThr{worker_idx:05d}", TBL, field_ids=[f"fld{i:014d}" for i in range(2)])
                if req_idx == 0:
                    # Also exercise POST fallback stat counter concurrently
                    many = [f"fld{i:014d}" for i in range(400)]
                    client.list_records_page(f"appSynthThr{worker_idx:05d}", TBL, field_ids=many)
            with seen_lock:
                seen_sessions[tid] = local_ids

        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_worker, i) for i in range(4)]
            for f in futs:
                f.result()

        # Each of the 4 threads created and reused exactly 1 distinct session
        assert len(created) == 4
        assert len(seen_sessions) == 4
        assert all(len(ids) == 1 for ids in seen_sessions.values())
        assert len({next(iter(ids)) for ids in seen_sessions.values()}) == 4
        assert all(len(s.thread_ids) == 1 for s in created)
        assert client.stats["requests"] == 4 * 26
        assert client.stats["post_list_records"] == 4
        assert not any(s.closed for s in created)

    # Exiting context manager closed ALL thread-local sessions cleanly
    assert all(s.closed for s in created)

    # Injected custom session remains 100% backward-compatible and shared across threads
    injected_closed = []

    class _CustomSession(FakeSession):
        def close(self) -> None:
            injected_closed.append(True)

    custom = _CustomSession(default=FakeResponse(200, {"ok": True}))
    with AirtableClient(FAKE_PAT, settings, session=custom, sleep=lambda _s: None) as c2:
        assert c2.session is custom
        assert c2.request("GET", f"/v0/{BASE}/{TBL}") == {"ok": True}
    assert injected_closed == [True]


def test_run_sync_cycle_concurrent_multi_base_real_postgres(ephemeral_pg):  # noqa: F811
    import threading

    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    dsn = _wh(ephemeral_pg, "at_concurrent_6bases")
    conn = psycopg2.connect(dsn)
    t1 = datetime(2026, 12, 10, 16, 0, 0, tzinfo=timezone.utc)

    bases = [{"id": f"appSynthConc000{i}", "name": f"Conc Base {i}"} for i in range(1, 7)]
    tables_by_base: dict[str, list[dict[str, Any]]] = {}
    pages_by_table: dict[tuple[str, str], list[tuple[dict[str, Any], datetime | None]]] = {}
    for b_idx, b in enumerate(bases, start=1):
        bid = b["id"]
        tables_by_base[bid] = []
        for t_idx in (1, 2):
            tid = f"tblSynthC{b_idx:02d}T{t_idx:02d}"
            tables_by_base[bid].append(
                {
                    "id": tid,
                    "name": f"Items {t_idx}",
                    "fields": [
                        {"id": f"fldName{b_idx}{t_idx}", "name": "Name", "type": "singleLineText"},
                        {"id": f"fldNum{b_idx}{t_idx}", "name": "Count", "type": "number"},
                    ],
                }
            )
            recs = [
                {
                    "id": f"recB{b_idx}T{t_idx}R{r_idx}",
                    "createdTime": "2026-12-10T15:00:00.000Z",
                    "fields": {f"fldName{b_idx}{t_idx}": f"Item-{b_idx}-{t_idx}-{r_idx}", f"fldNum{b_idx}{t_idx}": r_idx},
                }
                for r_idx in range(1, 6)
            ]
            pages_by_table[(bid, tid)] = [({"records": recs}, t1)]

    # Thread-safe double that reverses completion order via staggered delays and tracks peak overlap
    active_lock = threading.Lock()
    active_now = 0
    peak_active = 0

    class _ConcurrentFakeClient(FakeDualWriteClient):
        def get_base_tables(self, base_id: str) -> list[dict[str, Any]]:
            nonlocal active_now, peak_active
            idx = int(base_id[-1])
            with active_lock:
                active_now += 1
                peak_active = max(peak_active, active_now)
            try:
                # Earlier bases sleep slightly longer so later bases finish first
                time.sleep((7 - idx) * 0.015)
                return super().get_base_tables(base_id)
            finally:
                with active_lock:
                    active_now -= 1

        def list_records_page_with_meta(self, base_id: str, table_id: str, **kwargs: Any):
            with active_lock:
                return super().list_records_page_with_meta(base_id, table_id, **kwargs)

    client = _ConcurrentFakeClient(bases=bases, tables_by_base=tables_by_base, pages_by_table=pages_by_table)

    opened_conns: list[Any] = []
    conns_lock = threading.Lock()

    def _make_conn():
        c = psycopg2.connect(dsn)
        with conns_lock:
            opened_conns.append(c)
        return c

    try:
        report = run_sync_cycle(
            client,
            conn,
            mode="incremental",
            max_workers=4,
            conn_factory=_make_conn,
        )
        assert report.status == "ok", f"expected ok, got {report}"
        assert report.bases_scanned == 6
        assert report.bases_synced == 6
        assert report.tables_synced == 12
        assert report.tables_errored == 0
        assert report.errors == []
        assert report.rows_fetched == 60
        assert report.rows_written_typed == 60
        assert report.rows_written_raw == 60

        # Deterministic ordering matches `selected` regardless of worker completion order
        assert [b.base_id for b in report.base_results] == [b["id"] for b in bases]
        assert peak_active >= 2

        # Reusable worker connections: at most max_workers=4 opened, and ALL closed cleanly
        assert 1 <= len(opened_conns) <= 4
        assert all(c.closed != 0 for c in opened_conns)

        # Verify exact rows in typed schemas, raw_all_bases, sync_state, and table_status
        for i in range(1, 7):
            assert _n(conn, f"SELECT COUNT(*) FROM base_airtable_conc_base_{i}.items_1") == 5
            assert _n(conn, f"SELECT COUNT(*) FROM base_airtable_conc_base_{i}.items_2") == 5
        assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.bases") == 6
        assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records") == 60
        assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_state") == 12
        assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_table_status WHERE sync_status = 'syncing'") == 12

        # Sequential fallback when max_workers=1 or conn_factory=None or single base must NOT open worker connections
        opened_before = len(opened_conns)
        r_seq = run_sync_cycle(client, conn, mode="incremental", max_workers=1, conn_factory=_make_conn)
        assert r_seq.status == "ok" and len(opened_conns) == opened_before
        r_single = run_sync_cycle(
            client, conn, mode="incremental", base_ids=[bases[0]["id"]], max_workers=4, conn_factory=_make_conn
        )
        assert r_single.status == "ok" and len(opened_conns) == opened_before
    finally:
        conn.close()


def test_run_sync_cycle_concurrent_per_base_error_isolation_real_postgres(ephemeral_pg):  # noqa: F811
    import threading

    from orpheus_engine.defs.airtable_sync import run_sync_cycle

    dsn = _wh(ephemeral_pg, "at_concurrent_err_iso")
    conn = psycopg2.connect(dsn)
    t1 = datetime(2026, 12, 10, 16, 30, 0, tzinfo=timezone.utc)

    bases = [{"id": f"appSynthErrI000{i}", "name": f"Iso Base {i}"} for i in range(1, 5)]
    failing_bid = bases[1]["id"]
    tables_by_base: dict[str, list[dict[str, Any]]] = {}
    pages_by_table: dict[tuple[str, str], list[tuple[dict[str, Any], datetime | None]]] = {}
    for i, b in enumerate(bases, start=1):
        bid = b["id"]
        tid = f"tblSynthIso000{i}"
        tables_by_base[bid] = [
            {"id": tid, "name": "Records", "fields": [{"id": f"fldN{i}", "name": "Name", "type": "singleLineText"}]}
        ]
        pages_by_table[(bid, tid)] = [
            ({"records": [{"id": f"recIso{i}", "fields": {f"fldN{i}": f"ok-{i}"}}]}, t1)
        ]

    lock = threading.Lock()

    class _FailingOneBaseClient(FakeDualWriteClient):
        def get_base_tables(self, base_id: str) -> list[dict[str, Any]]:
            if base_id == failing_bid:
                raise AirtableApiError(500, "GET", f"/v0/meta/bases/{base_id}/tables", "synthetic upstream boom")
            return super().get_base_tables(base_id)

        def list_records_page_with_meta(self, base_id: str, table_id: str, **kwargs: Any):
            with lock:
                return super().list_records_page_with_meta(base_id, table_id, **kwargs)

    opened_conns: list[Any] = []

    def _make_conn():
        c = psycopg2.connect(dsn)
        with lock:
            opened_conns.append(c)
        return c

    try:
        client = _FailingOneBaseClient(bases=bases, tables_by_base=tables_by_base, pages_by_table=pages_by_table)
        report = run_sync_cycle(
            client,
            conn,
            mode="incremental",
            max_workers=4,
            conn_factory=_make_conn,
        )
        assert report.status == "partial_error"
        assert report.bases_scanned == 4
        assert report.bases_synced == 3
        assert report.rows_written_typed == 3
        assert report.rows_written_raw == 3
        assert [b.base_id for b in report.base_results] == [b["id"] for b in bases]
        assert report.base_results[1].status == "error"
        assert "synthetic upstream boom" in (report.base_results[1].error or "")
        assert len(report.errors) == 1
        assert report.errors[0]["base_id"] == failing_bid
        assert "synthetic upstream boom" in report.errors[0]["error"]

        # The other 3 bases committed cleanly in both typed and raw_all_bases
        for i in (1, 3, 4):
            assert _n(conn, f"SELECT COUNT(*) FROM base_airtable_iso_base_{i}.records") == 1
        assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records") == 3
        assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_state") == 3

        # Zero leaked worker connections
        assert opened_conns and all(c.closed != 0 for c in opened_conns)
    finally:
        conn.close()


def test_cli_wires_max_workers_and_conn_factory(monkeypatch, capsys):
    from orpheus_engine.defs.airtable_sync import cli
    from orpheus_engine.defs.airtable_sync.engine import SyncCycleReport

    parser = cli.build_parser()
    for argv in (
        ["run-once", "--base-id", "appSynth00000001", "--max-workers", "6"],
        ["run-hot", "--max-workers", "5"],
        ["run-warm-cold", "--max-workers", "4"],
        ["reconcile", "--max-workers", "3"],
    ):
        parsed = parser.parse_args(argv)
        assert parsed.max_workers == int(argv[-1])

    monkeypatch.setenv("AIRTABLE_SYNC_PAT", FAKE_PAT)
    monkeypatch.setenv("WAREHOUSE_COOLIFY_URL", "postgres://user:pass@localhost/wh")
    monkeypatch.delenv("AIRTABLE_SYNC_MAX_WORKERS", raising=False)

    created_conns: list[Any] = []

    class _DummyConn:
        def __init__(self) -> None:
            self.closed = False
            created_conns.append(self)

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(cli, "_connect", lambda _args: _DummyConn())

    captured: dict[str, Any] = {}

    def _capture(name: str):
        def _fn(_client, _conn, **kw):
            captured[name] = kw
            # Invoke conn_factory once to verify it opens a connection via _connect
            wconn = kw["conn_factory"]()
            wconn.close()
            return SyncCycleReport(mode=name, status="ok")

        return _fn

    monkeypatch.setattr(cli, "run_sync_cycle", _capture("run_once"))
    monkeypatch.setattr(cli, "run_hot_sync", _capture("run_hot"))
    monkeypatch.setattr(cli, "run_warm_cold_sync", _capture("run_warm_cold"))
    monkeypatch.setattr(cli, "run_reconcile", _capture("reconcile"))

    assert cli.main(["run-once", "--base-id", "appSynth00000001", "--max-workers", "6"]) == 0
    assert captured["run_once"]["max_workers"] == 6
    assert callable(captured["run_once"]["conn_factory"])

    assert cli.main(["run-hot", "--max-workers", "5"]) == 0
    assert captured["run_hot"]["max_workers"] == 5

    assert cli.main(["run-warm-cold"]) == 0
    assert captured["run_warm_cold"]["max_workers"] == 8  # default

    assert cli.main(["reconcile", "--max-workers", "3"]) == 0
    assert captured["reconcile"]["max_workers"] == 3

    # Invalid --max-workers rejected cleanly with exit code 1
    assert cli.main(["run-once", "--base-id", "appSynth00000001", "--max-workers", "0"]) == 1
    assert cli.main(["run-once", "--base-id", "appSynth00000001", "--max-workers", "33"]) == 1
    capsys.readouterr()
    assert all(c.closed for c in created_conns)


def test_http_cookie_and_auth_header_credential_filter_zero_false_positives():
    from orpheus_engine.defs.airtable_sync import credential_field_ids, is_credential_field_name

    excluded_names = (
        "Cookie",
        "cookie",
        "Cookies",
        "Session Cookie",
        "session_cookie",
        "sessionCookie",
        "Session Cookies",
        "Response - Set Cookie (Full)",
        "response_set_cookie_full",
        "Set-Cookie",
        "SetCookie",
        "Auth Cookie",
        "User Auth Cookie",
        "Cookie Header",
        "Request Cookie Header",
        "Authorization Header",
        "Request Authorization Headers",
    )
    for name in excluded_names:
        assert is_credential_field_name(name, "singleLineText") is True, name
        assert is_credential_field_name(name, "multilineText") is True, name

    included_names = (
        ("Picture of Cookie Cutter", "multipleAttachments"),
        ("Picture of Cookie Cutter", "singleLineText"),
        ("Favorite Cookie", "singleLineText"),
        ("Favorite Cookies", "singleLineText"),
        ("Cookie Recipe", "multilineText"),
        ("Cookie Count", "singleLineText"),
        ("Cookie Count", "number"),
        ("Cookies", "number"),
        ("Cookie Consent", "singleLineText"),
        ("Session Cookie Expires At", "dateTime"),
        ("Session Cookie Expires At", "singleLineText"),
        ("Section Header", "singleLineText"),
        ("Parental Authorization", "singleLineText"),
        ("Authorization Status", "singleLineText"),
    )
    for name, ftype in included_names:
        assert is_credential_field_name(name, ftype) is False, (name, ftype)

    live_fields = {
        "fldPath": _cf("fldPath", "Path", "singleLineText"),
        "fldCookie": _cf("fldCookie", "Cookie", "singleLineText"),
        "fldSess": _cf("fldSess", "Session Cookie", "multilineText"),
        "fldSetCookie": _cf("fldSetCookie", "Response - Set Cookie (Full)", "multilineText"),
        "fldSetDash": _cf("fldSetDash", "Set-Cookie", "singleLineText"),
        "fldAuthHdr": _cf("fldAuthHdr", "Authorization Header", "singleLineText"),
        "fldDerived": _cf(
            "fldDerived",
            "Debug Summary",
            "formula",
            {"formula": "{fldSess}", "referencedFieldIds": ["fldSess"], "result": {"type": "singleLineText"}},
        ),
        "fldCutter": _cf("fldCutter", "Picture of Cookie Cutter", "singleLineText"),
        "fldFav": _cf("fldFav", "Favorite Cookie", "singleLineText"),
        "fldRecipe": _cf("fldRecipe", "Cookie Recipe", "multilineText"),
    }
    cred_ids = credential_field_ids(live_fields)
    assert cred_ids == {"fldCookie", "fldSess", "fldSetCookie", "fldSetDash", "fldAuthHdr", "fldDerived"}

    decision = classify_table(None, live_fields)
    assert decision.sync_status == "syncing"
    assert decision.excluded_fields == [
        "Authorization Header",
        "Cookie",
        "Debug Summary",
        "Response - Set Cookie (Full)",
        "Session Cookie",
        "Set-Cookie",
    ]


def test_newly_excluded_http_cookie_columns_dropped_from_typed_and_scrubbed_from_raw(ephemeral_pg):  # noqa: F811
    """Real Postgres 18: re-sync drops newly excluded cookie columns from typed table and scrubs raw JSONB even on 0-row incremental sync."""
    from orpheus_engine.defs.airtable_sync import (
        compute_fields_hash,
        ensure_approvals_schema,
        ensure_raw_all_bases_schema,
        ensure_sync_state_schema,
        run_sync_cycle,
    )

    dsn = _wh(ephemeral_pg, "at_cookie_cleanup")
    conn = psycopg2.connect(dsn)
    t0 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 6, 1, 11, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)

    base_id = "appSynthHttp0001"
    table_id = "tblSynthReq00001"
    target_schema = "base_airtable_synthetic_http_app"
    target_table = "requests"

    table_meta = {
        "id": table_id,
        "name": "Requests",
        "fields": [
            {"id": "fldPath", "name": "Path", "type": "singleLineText"},
            {"id": "fldCutter", "name": "Picture of Cookie Cutter", "type": "singleLineText"},
            {"id": "fldFav", "name": "Favorite Cookie", "type": "singleLineText"},
            {"id": "fldRecipe", "name": "Cookie Recipe", "type": "multilineText"},
            {"id": "fldCookie", "name": "Cookie", "type": "singleLineText"},
            {"id": "fldSessCookie", "name": "Session Cookie", "type": "multilineText"},
            {"id": "fldSetCookie", "name": "Response - Set Cookie (Full)", "type": "multilineText"},
        ],
    }

    try:
        ensure_approvals_schema(conn)
        ensure_sync_state_schema(conn)
        ensure_raw_all_bases_schema(conn)

        # Seed a previously-synced table that had the cookie columns before the filter update.
        initial_raw_fields = {
            "Path": "/api/items",
            "Picture of Cookie Cutter": "star-shaped",
            "Favorite Cookie": "oatmeal",
            "Cookie Recipe": "flour and oats",
            "Cookie": "sid=placeholder-cookie-value",
            "Session Cookie": "session=placeholder-session-value",
            "Response - Set Cookie (Full)": "session=placeholder-set-cookie; HttpOnly",
        }
        initial_hash = compute_fields_hash(initial_raw_fields)
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA {target_schema}")
            cur.execute(
                f"""
                CREATE TABLE {target_schema}.{target_table} (
                    record_id TEXT PRIMARY KEY,
                    _created_time TIMESTAMPTZ,
                    _synced_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    path TEXT,
                    picture_of_cookie_cutter TEXT,
                    favorite_cookie TEXT,
                    cookie_recipe TEXT,
                    cookie TEXT,
                    session_cookie TEXT,
                    response_set_cookie_full TEXT
                )
                """
            )
            for col, fid, fname in (
                ("path", "fldPath", "Path"),
                ("picture_of_cookie_cutter", "fldCutter", "Picture of Cookie Cutter"),
                ("favorite_cookie", "fldFav", "Favorite Cookie"),
                ("cookie_recipe", "fldRecipe", "Cookie Recipe"),
                ("cookie", "fldCookie", "Cookie"),
                ("session_cookie", "fldSessCookie", "Session Cookie"),
                ("response_set_cookie_full", "fldSetCookie", "Response - Set Cookie (Full)"),
            ):
                cur.execute(
                    f"COMMENT ON COLUMN {target_schema}.{target_table}.{col} IS %s",
                    (f"airtable_field_id={fid}; name={fname}",),
                )
            cur.execute(
                f"""
                INSERT INTO {target_schema}.{target_table} (
                    record_id, _created_time, _synced_at,
                    path, picture_of_cookie_cutter, favorite_cookie, cookie_recipe,
                    cookie, session_cookie, response_set_cookie_full
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    "recHttp1", t0, t0,
                    "/api/items", "star-shaped", "oatmeal", "flour and oats",
                    "sid=placeholder-cookie-value",
                    "session=placeholder-session-value",
                    "session=placeholder-set-cookie; HttpOnly",
                ),
            )
            cur.execute(
                """
                INSERT INTO base_airtable_raw_all_bases.records
                    (base_id, table_id, record_id, fields, fields_hash, _synced_at)
                VALUES (%s, %s, %s, %s::jsonb, %s, %s)
                """,
                (base_id, table_id, "recHttp1", json.dumps(initial_raw_fields), initial_hash, t0),
            )
            cur.execute(
                """
                INSERT INTO ops.airtable_sync_state
                    (base_id, table_id, last_cursor_ts, last_synced_at, target_schema, target_table, row_count)
                VALUES (%s, %s, %s, %s, %s, %s, 1)
                """,
                (base_id, table_id, t0, t0, target_schema, target_table),
            )
        conn.commit()

        # 1) Incremental re-sync returning ZERO modified records from Airtable (unchanged fields_hash).
        inc_client = FakeDualWriteClient(
            bases=[{"id": base_id, "name": "Synthetic HTTP App"}],
            tables_by_base={base_id: [table_meta]},
            pages_by_table={(base_id, table_id): [({"records": []}, t1)]},
        )
        inc_report = run_sync_cycle(inc_client, conn, mode="incremental")
        assert inc_report.status == "ok"
        assert inc_report.rows_fetched == 0
        assert len(inc_client.list_calls) == 1
        requested_fids = set(inc_client.list_calls[0]["field_ids"])
        assert requested_fids == {"fldPath", "fldCutter", "fldFav", "fldRecipe"}

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY column_name
                """,
                (target_schema, target_table),
            )
            cols = [r[0] for r in cur.fetchall()]
            assert "cookie" not in cols
            assert "session_cookie" not in cols
            assert "response_set_cookie_full" not in cols
            assert {"path", "picture_of_cookie_cutter", "favorite_cookie", "cookie_recipe"} <= set(cols)

            cur.execute(
                f"SELECT path, picture_of_cookie_cutter, favorite_cookie, cookie_recipe "
                f"FROM {target_schema}.{target_table} WHERE record_id = 'recHttp1'"
            )
            assert cur.fetchone() == ("/api/items", "star-shaped", "oatmeal", "flour and oats")

            cur.execute(
                """
                SELECT fields, fields_hash
                FROM base_airtable_raw_all_bases.records
                WHERE base_id = %s AND table_id = %s AND record_id = 'recHttp1'
                """,
                (base_id, table_id),
            )
            raw_fields, raw_hash = cur.fetchone()
            assert raw_fields == {
                "Path": "/api/items",
                "Picture of Cookie Cutter": "star-shaped",
                "Favorite Cookie": "oatmeal",
                "Cookie Recipe": "flour and oats",
            }
            assert raw_hash is None

            cur.execute(
                """
                SELECT excluded_fields FROM ops.airtable_sync_table_status
                WHERE base_id = %s AND table_id = %s
                """,
                (base_id, table_id),
            )
            assert cur.fetchone()[0] == ["Cookie", "Response - Set Cookie (Full)", "Session Cookie"]

        # 2) Full re-sync with both existing and new records (even if Airtable payload contains cookie keys).
        full_client = FakeDualWriteClient(
            bases=[{"id": base_id, "name": "Synthetic HTTP App"}],
            tables_by_base={base_id: [table_meta]},
            pages_by_table={
                (base_id, table_id): [
                    (
                        {
                            "records": [
                                {
                                    "id": "recHttp1",
                                    "createdTime": t0.isoformat(),
                                    "fields": {
                                        "fldPath": "/api/items",
                                        "fldCutter": "star-shaped",
                                        "fldFav": "oatmeal",
                                        "fldRecipe": "flour and oats",
                                        "fldCookie": "sid=should-never-land",
                                        "fldSessCookie": "session=should-never-land",
                                        "fldSetCookie": "session=should-never-land; HttpOnly",
                                    },
                                },
                                {
                                    "id": "recHttp2",
                                    "createdTime": t2.isoformat(),
                                    "fields": {
                                        "fldPath": "/api/health",
                                        "fldCutter": "heart-shaped",
                                        "fldFav": "chocolate chip",
                                        "fldRecipe": "butter and cocoa",
                                        "fldCookie": "sid=should-never-land-2",
                                        "fldSessCookie": "session=should-never-land-2",
                                    },
                                },
                            ]
                        },
                        t2,
                    )
                ]
            },
        )
        full_report = run_sync_cycle(full_client, conn, mode="full")
        assert full_report.status == "ok"
        assert full_report.rows_fetched == 2

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT record_id, fields, fields_hash
                FROM base_airtable_raw_all_bases.records
                WHERE base_id = %s AND table_id = %s
                ORDER BY record_id
                """,
                (base_id, table_id),
            )
            rows = cur.fetchall()
            assert len(rows) == 2
            for rid, fjson, fhash in rows:
                assert "Cookie" not in fjson
                assert "Session Cookie" not in fjson
                assert "Response - Set Cookie (Full)" not in fjson
                assert fhash == compute_fields_hash(fjson)
            assert rows[1][1]["Favorite Cookie"] == "chocolate chip"
            assert rows[1][1]["Picture of Cookie Cutter"] == "heart-shaped"
    finally:
        conn.close()


def test_reconcile_purges_legacy_raw_rows_deleted_tables_and_vanished_bases(ephemeral_pg):  # noqa: F811
    """Real Postgres 18: after cutover from legacy airtable_raw_all_bases_sync, daily
    reconcile cleans up (a) legacy records deleted before the first new-writer sweep,
    (b) deleted tables (both legacy-only and engine-synced), and (c) vanished/revoked
    bases — all behind 2-sweep / 404 confirmation and circuit-breaker guards.
    """
    from orpheus_engine.defs.airtable_sync import (
        MISSING_OBJECTS_TABLE,
        RECORD_PRESENCE_TABLE,
        SYNC_STATE_TABLE,
        ensure_approvals_schema,
        ensure_raw_all_bases_schema,
        ensure_sync_state_schema,
        run_reconcile,
    )

    dsn = _wh(ephemeral_pg, "at_legacy_cutover_reconcile")
    conn = psycopg2.connect(dsn)
    t_legacy = datetime(2026, 5, 1, 8, 0, tzinfo=timezone.utc)
    t_sweep1 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
    t_sweep2 = datetime(2026, 6, 2, 10, 0, tzinfo=timezone.utc)
    t_sweep3 = datetime(2026, 6, 3, 10, 0, tzinfo=timezone.utc)

    base_live = "appSynthLive0001"
    base_gone_legacy = "appSynthGone0002"
    base_gone_engine = "appSynthGone0003"
    base_reappear = "appSynthReap0004"

    tbl_live = "tblSynthLive0001"
    tbl_gone_legacy = "tblSynthGone0002"
    tbl_gone_engine = "tblSynthGone0003"

    live_table_meta = {
        "id": tbl_live,
        "name": "Projects",
        "fields": [{"id": "fldTitle", "name": "Title", "type": "singleLineText"}],
    }
    reappear_table_meta = {
        "id": "tblSynthReap0001",
        "name": "Notes",
        "fields": [{"id": "fldBody", "name": "Body", "type": "singleLineText"}],
    }

    try:
        ensure_approvals_schema(conn)
        ensure_sync_state_schema(conn)
        ensure_raw_all_bases_schema(conn)

        # Seed legacy raw_all_bases state (zero rows in ops.airtable_sync_record_presence!)
        # mimicking a cutover straight from legacy materialize_airtable_raw_all_bases_job.
        with conn.cursor() as cur:
            # Live base: 1 live record + 2 legacy-deleted records in tbl_live,
            # plus 1 legacy-only table tbl_gone_legacy that was deleted in Airtable.
            cur.execute(
                """
                INSERT INTO base_airtable_raw_all_bases.bases (base_id, base_name, schema, _synced_at)
                VALUES
                    (%s, 'Live App', '[]'::jsonb, %s),
                    (%s, 'Legacy Revoked App', '[]'::jsonb, %s),
                    (%s, 'Engine Revoked App', '[]'::jsonb, %s),
                    (%s, 'Flaky Visibility App', '[]'::jsonb, %s)
                """,
                (
                    base_live, t_legacy,
                    base_gone_legacy, t_legacy,
                    base_gone_engine, t_legacy,
                    base_reappear, t_legacy,
                ),
            )
            cur.execute(
                """
                INSERT INTO base_airtable_raw_all_bases.records
                    (base_id, table_id, record_id, fields, _synced_at)
                VALUES
                    (%s, %s, 'recKeep000000001', '{"Title": "Still here"}'::jsonb, %s),
                    (%s, %s, 'recDelLeg0000001', '{"Title": "Deleted before cutover 1"}'::jsonb, %s),
                    (%s, %s, 'recDelLeg0000002', '{"Title": "Deleted before cutover 2"}'::jsonb, %s),
                    (%s, %s, 'recGoneTbl000001', '{"Old": "From deleted legacy table"}'::jsonb, %s),
                    (%s, %s, 'recGoneEngTbl001', '{"Old": "From deleted engine table"}'::jsonb, %s),
                    (%s, 'tblGoneBaseLeg01', 'recGoneBase00001', '{"X": 1}'::jsonb, %s),
                    (%s, 'tblGoneBaseEng01', 'recGoneBase00002', '{"Y": 2}'::jsonb, %s),
                    (%s, 'tblSynthReap0001', 'recReap000000001', '{"Body": "Keep me"}'::jsonb, %s)
                """,
                (
                    base_live, tbl_live, t_legacy,
                    base_live, tbl_live, t_legacy,
                    base_live, tbl_live, t_legacy,
                    base_live, tbl_gone_legacy, t_legacy,
                    base_live, tbl_gone_engine, t_legacy,
                    base_gone_legacy, t_legacy,
                    base_gone_engine, t_legacy,
                    base_reappear, t_legacy,
                ),
            )

            # Seed an engine-synced table tbl_gone_engine in base_live + typed table to verify DROP TABLE.
            cur.execute("CREATE SCHEMA base_airtable_live_app")
            cur.execute(
                "CREATE TABLE base_airtable_live_app.removed_table (record_id TEXT PRIMARY KEY)"
            )
            cur.execute(
                f"""
                INSERT INTO {SYNC_STATE_TABLE}
                    (base_id, table_id, target_schema, target_table, row_count)
                VALUES (%s, %s, 'base_airtable_live_app', 'removed_table', 1)
                """,
                (base_live, tbl_gone_engine),
            )

            # Seed an engine-synced vanished base with its own typed schema to verify DROP SCHEMA.
            cur.execute("CREATE SCHEMA base_airtable_engine_revoked_app")
            cur.execute(
                "CREATE TABLE base_airtable_engine_revoked_app.items (record_id TEXT PRIMARY KEY)"
            )
            cur.execute(
                f"""
                INSERT INTO {SYNC_STATE_TABLE}
                    (base_id, table_id, target_schema, target_table, row_count)
                VALUES (%s, 'tblGoneBaseEng01', 'base_airtable_engine_revoked_app', 'items', 1)
                """,
                (base_gone_engine,),
            )
        conn.commit()

        # Sweep 1 (confirm_deletes_via_api=False):
        # - Legacy deleted records in tbl_live get seeded into presence and marked missed=1 (not deleted yet).
        # - Deleted tables (tbl_gone_legacy, tbl_gone_engine) get marked missed=1 (not purged yet).
        # - Vanished bases (base_gone_legacy, base_gone_engine, base_reappear) get marked missed=1 (not purged yet).
        client_s1 = FakeDualWriteClient(
            bases=[{"id": base_live, "name": "Live App"}],
            tables_by_base={base_live: [live_table_meta]},
            pages_by_table={
                (base_live, tbl_live): [
                    (
                        {
                            "records": [
                                {
                                    "id": "recKeep000000001",
                                    "createdTime": t_legacy.isoformat(),
                                    "fields": {"fldTitle": "Still here"},
                                }
                            ]
                        },
                        t_sweep1,
                    )
                ]
            },
            existing_records={(base_live, tbl_live): {"recKeep000000001"}},
        )
        rep1 = run_reconcile(
            client_s1, conn, confirm_deletes_via_api=False, now_fn=lambda: t_sweep1
        )
        assert rep1.status == "ok"
        assert rep1.rows_deleted == 0

        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT record_id, missed_sweep_count FROM {RECORD_PRESENCE_TABLE}
                WHERE base_id = %s AND table_id = %s
                ORDER BY record_id
                """,
                (base_live, tbl_live),
            )
            assert cur.fetchall() == [
                ("recDelLeg0000001", 1),
                ("recDelLeg0000002", 1),
                ("recKeep000000001", 0),
            ]
            cur.execute(
                f"""
                SELECT object_type, base_id, table_id, missed_sweep_count
                FROM {MISSING_OBJECTS_TABLE}
                ORDER BY object_type, base_id, table_id
                """
            )
            assert cur.fetchall() == [
                ("base", base_gone_legacy, "", 1),
                ("base", base_gone_engine, "", 1),
                ("base", base_reappear, "", 1),
                ("table", base_live, tbl_gone_legacy, 1),
                ("table", base_live, tbl_gone_engine, 1),
            ]

        # Filtered reconcile (--base-id) must NEVER purge bases missing from the filtered slice!
        rep_filtered = run_reconcile(
            client_s1,
            conn,
            base_ids=[base_live],
            confirm_deletes_via_api=False,
            now_fn=lambda: t_sweep1,
        )
        assert rep_filtered.status == "ok"
        with conn.cursor() as cur:
            # Base-level missing counts must still be 1 (untouched by filtered reconcile).
            cur.execute(
                f"""
                SELECT base_id, missed_sweep_count FROM {MISSING_OBJECTS_TABLE}
                WHERE object_type = 'base' ORDER BY base_id
                """
            )
            assert cur.fetchall() == [
                (base_gone_legacy, 1),
                (base_gone_engine, 1),
                (base_reappear, 1),
            ]

        # Sweep 2: base_reappear comes back (resetting its counter); the remaining
        # legacy-deleted records, vanished tables, and vanished bases hit sweep 2 and purge cleanly!
        client_s2 = FakeDualWriteClient(
            bases=[
                {"id": base_live, "name": "Live App"},
                {"id": base_reappear, "name": "Flaky Visibility App"},
            ],
            tables_by_base={
                base_live: [live_table_meta],
                base_reappear: [reappear_table_meta],
            },
            pages_by_table={
                (base_live, tbl_live): [
                    (
                        {
                            "records": [
                                {
                                    "id": "recKeep000000001",
                                    "createdTime": t_legacy.isoformat(),
                                    "fields": {"fldTitle": "Still here"},
                                }
                            ]
                        },
                        t_sweep2,
                    )
                ],
                (base_reappear, "tblSynthReap0001"): [
                    (
                        {
                            "records": [
                                {
                                    "id": "recReap000000001",
                                    "createdTime": t_legacy.isoformat(),
                                    "fields": {"fldBody": "Keep me"},
                                }
                            ]
                        },
                        t_sweep2,
                    )
                ],
            },
        )
        rep2 = run_reconcile(
            client_s2, conn, confirm_deletes_via_api=False, now_fn=lambda: t_sweep2
        )
        assert rep2.status == "ok"
        # 2 vanished base raw rows deleted in sweep 2 (records & tables in base_live already purged on filtered sweep 2).
        with conn.cursor() as cur:
            cur.execute(
                "SELECT base_id, table_id, record_id FROM base_airtable_raw_all_bases.records ORDER BY base_id, table_id, record_id"
            )
            assert cur.fetchall() == [
                (base_live, tbl_live, "recKeep000000001"),
                (base_reappear, "tblSynthReap0001", "recReap000000001"),
            ]
            cur.execute(
                "SELECT base_id FROM base_airtable_raw_all_bases.bases ORDER BY base_id"
            )
            assert cur.fetchall() == [(base_live,), (base_reappear,)]
            # Deleted typed table and vanished engine base schema were dropped.
            cur.execute("SELECT to_regclass('base_airtable_live_app.removed_table')")
            assert cur.fetchone()[0] is None
            cur.execute(
                "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = 'base_airtable_engine_revoked_app'"
            )
            assert cur.fetchone() is None
            # Missing-object tracking table is clean.
            cur.execute(f"SELECT COUNT(*) FROM {MISSING_OBJECTS_TABLE}")
            assert cur.fetchone()[0] == 0

        # Also verify 404 confirmation deletes a legacy row on sweep 1 immediately.
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO base_airtable_raw_all_bases.records
                    (base_id, table_id, record_id, fields, _synced_at)
                VALUES (%s, %s, 'recLegacy404Del1', '{"Title": "Gone before sweep"}'::jsonb, %s)
                """,
                (base_live, tbl_live, t_legacy),
            )
        conn.commit()

        client_s3 = FakeDualWriteClient(
            bases=[
                {"id": base_live, "name": "Live App"},
                {"id": base_reappear, "name": "Flaky Visibility App"},
            ],
            tables_by_base={
                base_live: [live_table_meta],
                base_reappear: [reappear_table_meta],
            },
            pages_by_table={
                (base_live, tbl_live): [
                    (
                        {
                            "records": [
                                {
                                    "id": "recKeep000000001",
                                    "createdTime": t_legacy.isoformat(),
                                    "fields": {"fldTitle": "Still here"},
                                }
                            ]
                        },
                        t_sweep3,
                    )
                ],
                (base_reappear, "tblSynthReap0001"): [
                    (
                        {
                            "records": [
                                {
                                    "id": "recReap000000001",
                                    "createdTime": t_legacy.isoformat(),
                                    "fields": {"fldBody": "Keep me"},
                                }
                            ]
                        },
                        t_sweep3,
                    )
                ],
            },
            existing_records={
                (base_live, tbl_live): {"recKeep000000001"},
                (base_reappear, "tblSynthReap0001"): {"recReap000000001"},
            },
        )
        rep3 = run_reconcile(
            client_s3, conn, confirm_deletes_via_api=True, now_fn=lambda: t_sweep3
        )
        assert rep3.status == "ok"
        assert rep3.rows_deleted == 1
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT record_id FROM base_airtable_raw_all_bases.records
                WHERE base_id = %s AND table_id = %s
                """,
                (base_live, tbl_live),
            )
            assert cur.fetchall() == [("recKeep000000001",)]
    finally:
        conn.close()


def test_reconcile_missing_base_circuit_breaker_and_dlt_schema_protection(ephemeral_pg):  # noqa: F811
    """Real Postgres 18: missing-base circuit breaker aborts mass purges (>5% & >10 bases),
    and purging a vanished dlt-managed base never drops its dlt-managed typed schema.
    """
    from orpheus_engine.defs.airtable_sync import (
        MISSING_OBJECTS_TABLE,
        SYNC_STATE_TABLE,
        ensure_approvals_schema,
        ensure_raw_all_bases_schema,
        ensure_sync_state_schema,
        run_reconcile,
    )

    dsn = _wh(ephemeral_pg, "at_missing_base_cb")
    conn = psycopg2.connect(dsn)
    t0 = datetime(2026, 6, 1, 10, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 6, 2, 10, 0, tzinfo=timezone.utc)

    base_live = "appSynthLive0001"
    tbl_live = "tblSynthLive0001"
    live_meta = {
        "id": tbl_live,
        "name": "Items",
        "fields": [{"id": "fldName", "name": "Name", "type": "singleLineText"}],
    }

    try:
        ensure_approvals_schema(conn)
        ensure_sync_state_schema(conn)
        ensure_raw_all_bases_schema(conn)

        # 1) Seed 12 vanished bases (>10 and >5% of 13 total) -> circuit breaker must trip!
        with conn.cursor() as cur:
            for idx in range(12):
                cur.execute(
                    "INSERT INTO base_airtable_raw_all_bases.bases (base_id, base_name, schema, _synced_at) VALUES (%s, %s, '[]'::jsonb, %s)",
                    (f"appSynthGone{idx:04d}", f"Gone {idx}", t0),
                )
        conn.commit()

        client = FakeDualWriteClient(
            bases=[{"id": base_live, "name": "Live"}],
            tables_by_base={base_live: [live_meta]},
            pages_by_table={
                (base_live, tbl_live): [
                    ({"records": [{"id": "recLive1", "createdTime": t0.isoformat(), "fields": {"fldName": "ok"}}]}, t0)
                ]
            },
        )
        rep_cb = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t0)
        assert rep_cb.status == "ok"
        assert rep_cb.circuit_breakers_tripped == 1
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM base_airtable_raw_all_bases.bases")
            assert cur.fetchone()[0] == 13  # 12 vanished + 1 live, none purged
            cur.execute(f"SELECT COUNT(*) FROM {MISSING_OBJECTS_TABLE}")
            assert cur.fetchone()[0] == 0

        # 2) Clear the 12 vanished bases and test a single vanished dlt-managed base:
        #    raw_all_bases rows are purged after 2 sweeps, while the dlt-managed schema stays intact.
        with conn.cursor() as cur:
            cur.execute("DELETE FROM base_airtable_raw_all_bases.bases WHERE base_id <> %s", (base_live,))
            cur.execute("CREATE SCHEMA base_airtable_campfire")
            cur.execute("CREATE TABLE base_airtable_campfire.events (id TEXT PRIMARY KEY)")
            # A dlt bookkeeping table marks the schema as still held by a dlt load.
            cur.execute("CREATE TABLE base_airtable_campfire._dlt_loads (load_id TEXT)")
            cur.execute(
                "INSERT INTO base_airtable_raw_all_bases.bases (base_id, base_name, schema, _synced_at) VALUES ('appSynthCamp0001', 'Campfire', '[]'::jsonb, %s)",
                (t0,),
            )
            cur.execute(
                "INSERT INTO base_airtable_raw_all_bases.records (base_id, table_id, record_id, fields, _synced_at) VALUES ('appSynthCamp0001', 'tblCamp1', 'recCamp1', '{}'::jsonb, %s)",
                (t0,),
            )
            cur.execute(
                f"INSERT INTO {SYNC_STATE_TABLE} (base_id, table_id, target_schema, target_table, row_count) VALUES ('appSynthCamp0001', 'tblCamp1', 'base_airtable_campfire', 'events', 1)"
            )
        conn.commit()

        rep_d1 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t0)
        rep_d2 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t1)
        assert rep_d1.status == "ok" and rep_d2.status == "ok"
        assert rep_d2.rows_deleted == 1
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE base_id = 'appSynthCamp0001'")
            assert cur.fetchone()[0] == 0
            cur.execute("SELECT COUNT(*) FROM base_airtable_raw_all_bases.bases WHERE base_id = 'appSynthCamp0001'")
            assert cur.fetchone()[0] == 0
            # dlt-managed schema MUST NOT be dropped!
            cur.execute("SELECT to_regclass('base_airtable_campfire.events')")
            assert cur.fetchone()[0] is not None
    finally:
        conn.close()


# =========================================================================================
# Daily reconcile runtime budget (a full sweep at 8 workers x 1 req/s was cancelled at
# the 4 h max_runtime)
# =========================================================================================


def _budget_bases(n_by_base: dict[str, int], t: datetime) -> FakeDualWriteClient:
    """One single-table base per entry, ``n`` records each, all served in one page."""
    bases, tables, pages = [], {}, {}
    for bid, n in n_by_base.items():
        tid = "tbl" + bid[3:]
        bases.append({"id": bid, "name": f"Budget {bid[-1]}"})
        tables[bid] = [{"id": tid, "name": "Items", "fields": [{"id": "fldVal", "name": "Val", "type": "singleLineText"}]}]
        pages[(bid, tid)] = [({"records": [{"id": f"rec{i:03d}", "fields": {"fldVal": str(i)}} for i in range(n)]}, t)]
    return FakeDualWriteClient(bases=bases, tables_by_base=tables, pages_by_table=pages)


def test_order_bases_for_reconcile_most_overdue_then_largest_first():
    from orpheus_engine.defs.airtable_sync import order_bases_for_reconcile

    now = datetime(2026, 12, 12, 9, 0, tzinfo=timezone.utc)
    day = 86_400
    stats = {
        "appSmallYday0001": (datetime(2026, 12, 11, 9, 5, tzinfo=timezone.utc), 10),
        "appBigYday000001": (datetime(2026, 12, 11, 11, 40, tzinfo=timezone.utc), 400_000),  # later hour, same cycle
        "appDeferred00001": (datetime(2026, 12, 10, 9, 30, tzinfo=timezone.utc), 5),  # left over 2 cycles ago
        "appNeverSwept001": (None, 0),  # base or tables never reconciled
    }
    bases = [{"id": b} for b in ("appSmallYday0001", "appBigYday000001", "appDeferred00001", "appNeverSwept001", "appNewBase000001")]
    ordered = [b["id"] for b in order_bases_for_reconcile(bases, stats, now=now, interval_s=day)]
    assert ordered == [
        "appNeverSwept001",
        "appNewBase000001",  # not in ops.airtable_sync_state yet
        "appDeferred00001",
        "appBigYday000001",
        "appSmallYday0001",
    ]


def test_sweep_budget_soft_and_hard_deadlines_and_stop():
    from orpheus_engine.defs.airtable_sync import SweepBudget

    clock = [100.0]
    budget = SweepBudget(soft_deadline_s=10, hard_deadline_s=20, clock=lambda: clock[0])
    assert budget.may_start() and not budget.must_abort()
    clock[0] = 110.0
    assert not budget.may_start() and not budget.must_abort()
    clock[0] = 120.0
    assert budget.must_abort()
    unbounded = SweepBudget()
    assert unbounded.may_start() and not unbounded.must_abort()
    unbounded.request_stop()
    assert unbounded.stop_requested and not unbounded.may_start() and unbounded.must_abort()
    with pytest.raises(ValueError):
        SweepBudget(soft_deadline_s=30, hard_deadline_s=20)


def test_reconcile_settings_validate_workers_and_deadlines():
    s = AirtableSyncSettings()
    assert (s.reconcile_max_workers, s.reconcile_soft_deadline_s, s.reconcile_hard_deadline_s) == (13, 10_800, 12_600)
    env = AirtableSyncSettings.from_env({"AIRTABLE_SYNC_RECONCILE_MAX_WORKERS": "12", "AIRTABLE_SYNC_RECONCILE_SOFT_DEADLINE_S": "600"})
    assert env.reconcile_max_workers == 12 and env.reconcile_soft_deadline_s == 600
    for bad in ({"reconcile_max_workers": 0}, {"reconcile_max_workers": 33}, {"reconcile_soft_deadline_s": 13_000}):
        with pytest.raises(ValueError):
            AirtableSyncSettings(**bad)


def test_reconcile_soft_deadline_defers_bases_and_next_run_takes_them_first_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import SweepBudget, run_reconcile

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_reconcile_budget_soft"))
    t0 = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
    sizes = {"appBudgetBaseA01": 3, "appBudgetBaseB01": 1, "appBudgetBaseC01": 2}
    client = _budget_bases(sizes, t0)
    r0 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t0)
    assert r0.status == "ok" and r0.bases_synced == 3 and r0.bases_deferred == 0

    # Next day the soft deadline passes while the first (largest) base is being swept.
    t1 = t0 + timedelta(days=1)
    clock = [0.0]
    budget = SweepBudget(soft_deadline_s=10, hard_deadline_s=20, clock=lambda: clock[0])
    real_list = client.list_records_page_with_meta

    def _list_then_advance(*a, **kw):
        out = real_list(*a, **kw)
        clock[0] = 15.0  # past soft, before hard: the in-flight table still finishes
        return out

    client.list_records_page_with_meta = _list_then_advance
    client.list_calls.clear()
    r1 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t1, budget=budget)
    assert r1.status == "ok" and not r1.errors
    assert (r1.bases_synced, r1.bases_deferred, r1.tables_synced) == (1, 2, 1)
    assert [c["base_id"] for c in client.list_calls] == ["appBudgetBaseA01"]
    reconciled = dict(_q(conn, "SELECT base_id, last_reconciled_at FROM ops.airtable_sync_state"))
    assert reconciled == {"appBudgetBaseA01": t1, "appBudgetBaseB01": t0, "appBudgetBaseC01": t0}

    # The run after takes the two deferred bases (two cycles behind) before A, largest first.
    client.list_records_page_with_meta = real_list
    client.list_calls.clear()
    t2 = t0 + timedelta(days=2)
    r2 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t2)
    assert r2.status == "ok" and r2.bases_synced == 3
    assert [c["base_id"] for c in client.list_calls] == ["appBudgetBaseC01", "appBudgetBaseB01", "appBudgetBaseA01"]
    conn.close()


def test_reconcile_hard_deadline_rolls_back_the_table_and_never_counts_a_miss_real_postgres(ephemeral_pg):  # noqa: F811
    """A sweep cut off mid-table commits nothing: rows, cursor, presence marks and
    missed-sweep counts stay as they were, so it can never push a record toward
    the 2-sweep hard delete."""
    from orpheus_engine.defs.airtable_sync import SweepBudget, run_reconcile

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_reconcile_budget_hard"))
    base_id, table_id = "appBudgetHard001", "tblBudgetHard001"
    recs = [{"id": f"rec{i:03d}", "fields": {"fldVal": f"v{i}"}} for i in range(30)]
    t0 = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
    client = FakeDualWriteClient(
        bases=[{"id": base_id, "name": "Budget Hard"}],
        tables_by_base={base_id: [{"id": table_id, "name": "Items", "fields": [{"id": "fldVal", "name": "Val", "type": "singleLineText"}]}]},
        pages_by_table={(base_id, table_id): [({"records": recs[:15], "offset": "1"}, t0), ({"records": recs[15:]}, t0)]},
    )
    assert run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t0).status == "ok"
    state_before = _q(conn, "SELECT last_cursor_ts, last_reconciled_at, row_count FROM ops.airtable_sync_state")

    # rec029 is gone from Airtable; the hard deadline passes after the first page.
    t1 = t0 + timedelta(hours=1)
    client.pages_by_table[(base_id, table_id)] = [({"records": recs[:15], "offset": "1"}, t1), ({"records": recs[15:29]}, t1)]
    clock = [0.0]
    budget = SweepBudget(soft_deadline_s=10, hard_deadline_s=20, clock=lambda: clock[0])
    real_list = client.list_records_page_with_meta

    def _list_then_expire(*a, **kw):
        out = real_list(*a, **kw)
        clock[0] = 25.0
        return out

    client.list_records_page_with_meta = _list_then_expire
    client.list_calls.clear()
    r1 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t1, budget=budget)
    assert r1.status == "ok" and not r1.errors
    assert (r1.tables_deferred, r1.bases_deferred, r1.rows_deleted) == (1, 1, 0)
    assert len(client.list_calls) == 1  # stopped before page 2
    assert _q(conn, "SELECT last_cursor_ts, last_reconciled_at, row_count FROM ops.airtable_sync_state") == state_before
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_record_presence WHERE missed_sweep_count > 0") == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_record_presence WHERE last_seen_sweep_at <> %s", (t0,)) == 0
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_raw_all_bases.records WHERE _synced_at <> %s", (t0,)) == 0
    assert _n(conn, "SELECT consecutive_errors FROM ops.airtable_sync_state") == 0

    # The next full sweep sees rec029 missing for the first time only: no delete yet.
    client.list_records_page_with_meta = real_list
    t2 = t0 + timedelta(days=1)
    client.pages_by_table[(base_id, table_id)] = [({"records": recs[:15], "offset": "1"}, t2), ({"records": recs[15:29]}, t2)]
    r2 = run_reconcile(client, conn, confirm_deletes_via_api=False, now_fn=lambda: t2)
    assert r2.status == "ok" and r2.rows_deleted == 0
    assert _q(conn, "SELECT record_id, missed_sweep_count FROM ops.airtable_sync_record_presence WHERE missed_sweep_count > 0") == [("rec029", 1)]
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_budget_hard.items") == 30
    conn.close()


def test_interrupted_reconcile_cancels_queued_bases_and_stops_in_flight_tables_real_postgres(ephemeral_pg):  # noqa: F811
    """Dagster cancels a run by interrupting the step's main thread. The cycle must not
    keep draining its queue afterwards (a cancelled run kept writing for 40 minutes)."""
    from orpheus_engine.defs.airtable_sync import SweepBudget, run_reconcile

    dsn = _wh(ephemeral_pg, "at_reconcile_interrupt")
    conn = psycopg2.connect(dsn)
    t0 = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
    n_bases = 10
    client = _budget_bases({f"appInterrupt{i:04d}": 2 for i in range(n_bases)}, t0)
    real_list = client.list_records_page_with_meta

    def _slow_list(*a, **kw):
        time.sleep(0.3)
        return real_list(*a, **kw)

    client.list_records_page_with_meta = _slow_list
    budget = SweepBudget()

    class _Cancelled(BaseException):
        pass

    def _cancel_after_first(_res, done, _total):
        raise _Cancelled()

    opened: list[Any] = []

    def _factory():
        c = psycopg2.connect(dsn)
        opened.append(c)
        return c

    with pytest.raises(_Cancelled):
        run_reconcile(
            client, conn, confirm_deletes_via_api=False, now_fn=lambda: t0,
            max_workers=2, conn_factory=_factory, budget=budget, progress_fn=_cancel_after_first,
        )
    assert budget.stop_requested
    started = {c["base_id"] for c in client.list_calls}
    assert len(started) <= 3, started  # 2 in flight + at most one picked up before the stop
    assert all(c.closed for c in opened)
    assert _n(conn, "SELECT COUNT(DISTINCT base_id) FROM ops.airtable_sync_state") <= len(started)
    conn.close()


# =========================================================================================
# 2-hourly due-window reconcile (a once-a-day run spent its 3 h budget on the largest
# bases, deferred the rest to the next day's run and still reported success)
# =========================================================================================

DUE_AFTER_S = 64_800  # 18 h
MAX_AGE_S = 100_800  # 28 h


def _reconcile_due(client, conn, at: datetime, **kw):
    from orpheus_engine.defs.airtable_sync import run_reconcile

    return run_reconcile(
        client, conn, confirm_deletes_via_api=False, now_fn=lambda: at,
        due_after_s=DUE_AFTER_S, max_age_s=MAX_AGE_S, **kw,
    )


def _budget_past_soft_after_first_page(client):
    """A budget whose soft deadline passes during the first page read (that table finishes)."""
    from orpheus_engine.defs.airtable_sync import SweepBudget

    clock = [0.0]
    budget = SweepBudget(soft_deadline_s=10, hard_deadline_s=20, clock=lambda: clock[0])
    real_list = client.list_records_page_with_meta

    def _list_then_advance(*a, **kw):
        out = real_list(*a, **kw)
        clock[0] = 15.0
        return out

    client.list_records_page_with_meta = _list_then_advance
    return budget, real_list


def test_due_window_reconcile_takes_up_deferred_bases_two_hours_later_real_postgres(ephemeral_pg):  # noqa: F811
    from orpheus_engine.defs.airtable_sync import SweepBudget

    conn = psycopg2.connect(_wh(ephemeral_pg, "at_reconcile_due_bases"))
    t0 = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
    client = _budget_bases({"appDueBaseA00001": 3, "appDueBaseB00001": 1, "appDueBaseC00001": 2}, t0)
    r0 = _reconcile_due(client, conn, t0)
    assert (r0.bases_synced, r0.bases_not_due, r0.bases_deferred) == (3, 0, 0)
    assert r0.coverage_checked and r0.tables_overdue == 0 and r0.oldest_reconciled_at == t0

    # Two hours later nothing is due: the run reads no records and ends at once.
    client.list_calls.clear()
    r = _reconcile_due(client, conn, t0 + timedelta(hours=2))
    assert (r.bases_scanned, r.bases_synced, r.bases_not_due) == (0, 0, 3)
    assert client.list_calls == [] and r.tables_overdue == 0

    # Next day the budget runs out during the largest base; two bases are deferred.
    t1 = t0 + timedelta(days=1)
    budget, real_list = _budget_past_soft_after_first_page(client)
    r1 = _reconcile_due(client, conn, t1, budget=budget)
    assert (r1.bases_synced, r1.bases_deferred, r1.bases_not_due) == (1, 2, 0)
    assert r1.coverage_checked and r1.tables_overdue == 0  # deferred, but within the coverage limit

    # The next 2-hourly run sweeps only the two deferred bases, largest first.
    client.list_records_page_with_meta = real_list
    client.list_calls.clear()
    t2 = t1 + timedelta(hours=2)
    r2 = _reconcile_due(client, conn, t2)
    assert (r2.bases_synced, r2.bases_deferred, r2.bases_not_due) == (2, 0, 1)
    assert [c["base_id"] for c in client.list_calls] == ["appDueBaseC00001", "appDueBaseB00001"]
    assert dict(_q(conn, "SELECT base_id, last_reconciled_at FROM ops.airtable_sync_state")) == {
        "appDueBaseA00001": t1, "appDueBaseB00001": t2, "appDueBaseC00001": t2,
    }

    # If the sweeps stop finishing, coverage says so: no table reconciled for over 28 h.
    t3 = t2 + timedelta(hours=30)
    stalled = SweepBudget(soft_deadline_s=0, hard_deadline_s=0)
    r3 = _reconcile_due(client, conn, t3, budget=stalled)
    assert r3.bases_deferred == 3 and r3.bases_synced == 0
    assert (r3.tables_overdue, r3.bases_overdue, r3.oldest_reconciled_at) == (3, 3, t1)
    conn.close()


def test_due_window_skips_fresh_tables_and_keeps_two_sweep_deletes_a_window_apart_real_postgres(ephemeral_pg):  # noqa: F811
    """A base whose budget ran out mid-base is visited again 2 hours later for its
    deferred table only. The table swept the day before is not re-read, so a record
    missing from it is not counted missing twice within hours."""
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_reconcile_due_tables"))
    base_id, t_a, t_b = "appDueTables0001", "tblDueTablesA001", "tblDueTablesB001"
    fields = [{"id": "fldVal", "name": "Val", "type": "singleLineText"}]
    recs_a = [{"id": f"recA{i:02d}", "fields": {"fldVal": f"a{i}"}} for i in range(5)]
    recs_b = [{"id": f"recB{i:02d}", "fields": {"fldVal": f"b{i}"}} for i in range(3)]
    t0 = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
    client = FakeDualWriteClient(
        bases=[{"id": base_id, "name": "Due Tables"}],
        tables_by_base={base_id: [{"id": t_a, "name": "Alpha", "fields": fields}, {"id": t_b, "name": "Beta", "fields": fields}]},
        pages_by_table={(base_id, t_a): [({"records": recs_a}, t0)], (base_id, t_b): [({"records": recs_b}, t0)]},
    )
    assert _reconcile_due(client, conn, t0).bases_synced == 1

    # Next day recA04 is gone. Alpha is swept (first miss); the budget defers Beta.
    t1 = t0 + timedelta(days=1)
    client.pages_by_table[(base_id, t_a)] = [({"records": recs_a[:4]}, t1)]
    client.pages_by_table[(base_id, t_b)] = [({"records": recs_b}, t1)]
    budget, real_list = _budget_past_soft_after_first_page(client)
    r1 = _reconcile_due(client, conn, t1, budget=budget)
    assert (r1.tables_synced, r1.tables_deferred, r1.bases_deferred, r1.rows_deleted) == (1, 1, 1, 0)
    miss = "SELECT missed_sweep_count FROM ops.airtable_sync_record_presence WHERE record_id = 'recA04'"
    assert _n(conn, miss) == 1

    # Two hours later only Beta is read; Alpha is fresh, so recA04 gets no second miss.
    client.list_records_page_with_meta = real_list
    client.list_calls.clear()
    t2 = t1 + timedelta(hours=2)
    r2 = _reconcile_due(client, conn, t2)
    assert (r2.bases_synced, r2.tables_synced, r2.tables_fresh, r2.rows_deleted) == (1, 1, 1, 0)
    assert [c["table_id"] for c in client.list_calls] == [t_b]
    assert _n(conn, miss) == 1
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_due_tables.alpha") == 5

    # Once Alpha is due again (18 h after its sweep) the second miss deletes recA04;
    # Beta, swept 18 h ago at t2, is still fresh and is not read.
    client.list_calls.clear()
    t3 = t1 + timedelta(hours=20)
    r3 = _reconcile_due(client, conn, t3)
    assert (r3.tables_synced, r3.tables_fresh, r3.rows_deleted) == (1, 1, 1)
    assert [c["table_id"] for c in client.list_calls] == [t_a]
    assert _n(conn, "SELECT COUNT(*) FROM base_airtable_due_tables.alpha") == 4
    assert r3.tables_overdue == 0
    conn.close()


def test_due_window_counts_one_missing_base_or_table_miss_per_window_real_postgres(ephemeral_pg):  # noqa: F811
    """Runs every 2 hours must not purge a base or table Airtable stopped listing
    two hours ago: two misses must be a due window apart, as with the daily run."""
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_reconcile_due_missing"))
    t0 = datetime(2026, 12, 10, 9, 0, tzinfo=timezone.utc)
    keep, gone = "appDueKeepBase01", "appDueGoneBase01"
    client = _budget_bases({keep: 2, gone: 2}, t0)
    extra = {"id": "tblDueExtraTbl01", "name": "Extra", "fields": [{"id": "fldVal", "name": "Val", "type": "singleLineText"}]}
    client.tables_by_base[keep].append(extra)
    client.pages_by_table[(keep, extra["id"])] = [({"records": [{"id": "recX1", "fields": {"fldVal": "x"}}]}, t0)]
    assert _reconcile_due(client, conn, t0).bases_synced == 2

    # Next day one base and one table of the other base are gone from Airtable.
    client.bases = [b for b in client.bases if b["id"] != gone]
    client.tables_by_base[keep] = [t for t in client.tables_by_base[keep] if t["id"] != extra["id"]]
    t1 = t0 + timedelta(days=1)
    r1 = _reconcile_due(client, conn, t1)
    assert r1.bases_synced == 1 and r1.rows_deleted == 0
    counts = "SELECT object_type, missed_sweep_count FROM ops.airtable_sync_missing_objects ORDER BY 1"
    assert _q(conn, counts) == [("base", 1), ("table", 1)]
    # Neither is overdue while it waits for its second miss.
    assert r1.tables_overdue == 0

    for hours in (2, 4, 16):
        r = _reconcile_due(client, conn, t1 + timedelta(hours=hours))
        assert r.rows_deleted == 0 and r.tables_overdue == 0, hours
        assert _q(conn, counts) == [("base", 1), ("table", 1)], hours
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_state WHERE base_id = %s", (gone,)) == 1

    # A due window after the first miss, the second one purges both.
    r = _reconcile_due(client, conn, t1 + timedelta(hours=19))
    assert _q(conn, counts) == []
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_state WHERE base_id = %s", (gone,)) == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_sync_state WHERE table_id = %s", (extra["id"],)) == 0
    assert r.tables_overdue == 0
    conn.close()
