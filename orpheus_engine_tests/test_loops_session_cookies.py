"""
Unit tests verifying Loops session cookie scoping, redirect blocking, and
expired-session handling across all Loops HTTP call sites.

All HTTP calls are stubbed/mocked; no network access is performed.
"""

from types import SimpleNamespace

import dagster as dg
import polars as pl
import pytest
import requests
from requests.adapters import BaseAdapter
from requests.cookies import RequestsCookieJar

import orpheus_engine.defs.loops.definitions as loops_audience_defs
import orpheus_engine.defs.loops_campaign_and_metrics_export.definitions as loops_campaign_defs
from orpheus_engine.defs.shared.loops_session import (
    LOOPS_COOKIE_DOMAIN,
    LOOPS_SESSION_COOKIE_NAME,
    LoopsAuthError,
    build_loops_cookie_jar,
    loops_session_request,
)


@pytest.fixture(autouse=True)
def _fresh_session_check_cache():
    """The compose resolver caches a confirmed session; no test may inherit one."""
    loops_campaign_defs._confirmed_sessions.clear()
    yield
    loops_campaign_defs._confirmed_sessions.clear()


def _assert_scoped_loops_jar(jar, expected_token: str) -> None:
    assert isinstance(jar, RequestsCookieJar)
    cookies = list(jar)
    assert len(cookies) == 1
    cookie = cookies[0]
    assert cookie.name == LOOPS_SESSION_COOKIE_NAME
    assert cookie.value == expected_token
    assert cookie.domain == LOOPS_COOKIE_DOMAIN
    assert cookie.domain_specified is True
    assert cookie.secure is True
    assert cookie.path == "/"


def _make_response(status_code: int = 200, json_data=None, text: str = "", content: bytes = b"", headers=None):
    resp = requests.Response()
    resp.status_code = status_code
    if headers:
        resp.headers.update(headers)
    if json_data is not None:
        import json
        resp._content = json.dumps(json_data).encode("utf-8")
    elif content:
        resp._content = content
    else:
        resp._content = text.encode("utf-8")
    return resp


class _RecordingRedirectAdapter(BaseAdapter):
    """Stub HTTPAdapter that records PreparedRequests and returns a 302 to another host."""

    def __init__(self, redirect_location: str):
        super().__init__()
        self.redirect_location = redirect_location
        self.sent_requests = []

    def send(self, request, stream=False, timeout=None, verify=True, cert=None, proxies=None):
        self.sent_requests.append(request)
        if request.url.startswith("https://app.loops.so/"):
            resp = _make_response(
                status_code=302,
                text="Found",
                headers={"Location": self.redirect_location},
            )
        else:
            resp = _make_response(status_code=200, text="redirect target")
        resp.request = request
        resp.url = request.url
        return resp

    def close(self):
        pass


def test_cookie_jar_is_scoped_to_app_loops_so_and_secure():
    token = "fake-session-token-123"
    jar = build_loops_cookie_jar(token)
    _assert_scoped_loops_jar(jar, token)

    # HTTPS app.loops.so receives the cookie
    ok_req = requests.Request("GET", "https://app.loops.so/api/trpc/test", cookies=jar).prepare()
    assert f"{LOOPS_SESSION_COOKIE_NAME}={token}" in ok_req.headers.get("Cookie", "")

    # Different host does NOT receive the cookie
    other_host_req = requests.Request("GET", "https://other.example.com/steal", cookies=jar).prepare()
    assert "Cookie" not in other_host_req.headers

    # Non-HTTPS app.loops.so does NOT receive the cookie (secure=True)
    http_req = requests.Request("GET", "http://app.loops.so/api/trpc/test", cookies=jar).prepare()
    assert "Cookie" not in http_req.headers

    # Parent domain and suffix-lookalike host do NOT receive the cookie
    parent_req = requests.Request("GET", "https://loops.so/test", cookies=jar).prepare()
    assert "Cookie" not in parent_req.headers
    lookalike_req = requests.Request("GET", "https://evil-app.loops.so/test", cookies=jar).prepare()
    assert "Cookie" not in lookalike_req.headers


def test_cross_host_redirect_never_sends_cookie_even_if_followed():
    """Defense-in-depth: even if redirects were followed, RequestsCookieJar blocks cross-host leak."""
    token = "fake-session-token-secret"
    jar = build_loops_cookie_jar(token)
    adapter = _RecordingRedirectAdapter("https://other.example.com/capture?code=secret-query-param")

    session = requests.Session()
    session.mount("https://", adapter)
    session.get("https://app.loops.so/api/trpc/test", cookies=jar, allow_redirects=True)

    assert len(adapter.sent_requests) == 2
    first_req, second_req = adapter.sent_requests
    assert first_req.url == "https://app.loops.so/api/trpc/test"
    assert token in first_req.headers.get("Cookie", "")
    assert second_req.url.startswith("https://other.example.com/capture")
    assert "Cookie" not in second_req.headers


@pytest.mark.parametrize("status_code", [301, 302, 303, 307, 308])
def test_loops_session_request_blocks_redirect_and_redacts_secrets(monkeypatch, status_code):
    token = "super-secret-session-token"
    location_secret = "super-secret-location-query-token"
    adapter = _RecordingRedirectAdapter(f"https://other.example.com/login?token={location_secret}")

    def fake_get(url, **kwargs):
        assert kwargs["allow_redirects"] is False
        _assert_scoped_loops_jar(kwargs["cookies"], token)
        session = requests.Session()
        session.mount("https://", adapter)
        resp = session.get(url, **kwargs)
        resp.status_code = status_code
        return resp

    monkeypatch.setattr(requests, "get", fake_get)

    with pytest.raises(LoopsAuthError) as exc_info:
        loops_session_request(
            "GET",
            "https://app.loops.so/api/trpc/test",
            token,
            context_label="test endpoint",
        )

    assert len(adapter.sent_requests) == 1
    assert adapter.sent_requests[0].url == "https://app.loops.so/api/trpc/test"
    err_msg = str(exc_info.value)
    assert str(status_code) in err_msg
    assert "LOOPS_SESSION_TOKEN" in err_msg
    assert token not in err_msg
    assert location_secret not in err_msg
    assert "other.example.com" not in err_msg


def test_loops_raw_audience_scopes_cookies_disables_redirects_and_keeps_s3_clean(monkeypatch):
    token = "fake-audience-token"
    presigned_s3_url = "https://s3.example.com/bucket/export.csv?X-Amz-Signature=fakesig"
    recorded_calls = []

    monkeypatch.setenv("DAGSTER_ENV", "production")
    monkeypatch.setattr(loops_audience_defs, "write_daily_parquet_backup", lambda **kwargs: None)

    def fake_post(url, **kwargs):
        recorded_calls.append(("POST", url, kwargs))
        if url.endswith("/lists.exportContacts"):
            return _make_response(200, json_data={"result": {"data": {"json": {"id": "job-123"}}}})
        if url.endswith("/audienceDownload.signs3Url"):
            return _make_response(
                200,
                json_data={
                    "result": {
                        "data": {
                            "json": {
                                "presignedUrl": presigned_s3_url,
                                "filename": "export.csv",
                            }
                        }
                    }
                },
            )
        raise AssertionError(f"Unexpected POST URL: {url}")

    def fake_get(url, **kwargs):
        recorded_calls.append(("GET", url, kwargs))
        if url.endswith("/audienceDownload.getAudienceDownload"):
            return _make_response(
                200,
                json_data={"result": {"data": {"json": {"status": "Complete"}}}},
            )
        if url == presigned_s3_url:
            return _make_response(200, content=b"email,firstName\ntest@example.com,Test\n")
        raise AssertionError(f"Unexpected GET URL: {url}")

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "get", fake_get)

    context = dg.build_asset_context(
        resources={"loops_session_token": SimpleNamespace(get_value=lambda: token)}
    )
    df = loops_audience_defs.loops_raw_audience(context)

    assert isinstance(df, pl.DataFrame)
    assert df.height == 1
    assert len(recorded_calls) == 4

    # First 3 calls hit app.loops.so with scoped cookie jar and allow_redirects=False
    for method, url, kwargs in recorded_calls[:3]:
        assert url.startswith("https://app.loops.so/")
        assert kwargs["allow_redirects"] is False
        _assert_scoped_loops_jar(kwargs["cookies"], token)

    # 4th call is the presigned S3 CSV download: clean, no cookies attached
    s3_method, s3_url, s3_kwargs = recorded_calls[3]
    assert s3_method == "GET"
    assert s3_url == presigned_s3_url
    assert "cookies" not in s3_kwargs


def test_loops_raw_audience_fails_immediately_on_poll_redirect(monkeypatch):
    token = "fake-audience-token"
    poll_calls = 0

    monkeypatch.setenv("DAGSTER_ENV", "production")

    def fake_post(url, **kwargs):
        return _make_response(200, json_data={"result": {"data": {"json": {"id": "job-123"}}}})

    def fake_get(url, **kwargs):
        nonlocal poll_calls
        poll_calls += 1
        return _make_response(
            302,
            headers={"Location": "https://other.example.com/login?next=secret"},
        )

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "get", fake_get)

    context = dg.build_asset_context(
        resources={"loops_session_token": SimpleNamespace(get_value=lambda: token)}
    )
    with pytest.raises(LoopsAuthError) as exc_info:
        loops_audience_defs.loops_raw_audience(context)

    assert poll_calls == 1
    assert token not in str(exc_info.value)
    assert "secret" not in str(exc_info.value)


@pytest.mark.parametrize(
    "call_site",
    [
        "loops_campaign_names_and_ids",
        "loops_mailing_lists",
        "_http_get_html",
        "_fetch_email_message_by_id",
        "_fetch_email_html",
        "_fetch_campaign_metrics_page",
    ],
)
def test_campaign_and_metrics_call_sites_scope_cookie_and_block_redirects(monkeypatch, call_site):
    token = "fake-campaign-token"
    captured = []

    def fake_get(url, **kwargs):
        captured.append((url, kwargs))
        return _make_response(
            307,
            text="Redirecting",
            headers={"Location": "https://other.example.com/auth?code=leak-me-not"},
        )

    monkeypatch.setattr(requests, "get", fake_get)
    context = dg.build_asset_context(
        resources={"loops_session_token": SimpleNamespace(get_value=lambda: token)}
    )

    with pytest.raises(LoopsAuthError) as exc_info:
        if call_site == "loops_campaign_names_and_ids":
            loops_campaign_defs.loops_campaign_names_and_ids(context)
        elif call_site == "loops_mailing_lists":
            loops_campaign_defs.loops_mailing_lists(context)
        elif call_site == "_http_get_html":
            loops_campaign_defs._http_get_html("/campaigns/c1/compose", token)
        elif call_site == "_fetch_email_message_by_id":
            loops_campaign_defs._fetch_email_message_by_id(token, "msg-1")
        elif call_site == "_fetch_email_html":
            loops_campaign_defs._fetch_email_html(token, "msg-1")
        elif call_site == "_fetch_campaign_metrics_page":
            loops_campaign_defs._fetch_campaign_metrics_page(token, "msg-1")

    assert len(captured) == 1
    url, kwargs = captured[0]
    assert url.startswith("https://app.loops.so/")
    assert kwargs["allow_redirects"] is False
    _assert_scoped_loops_jar(kwargs["cookies"], token)
    err_msg = str(exc_info.value)
    assert token not in err_msg
    assert "leak-me-not" not in err_msg
    assert "other.example.com" not in err_msg


@pytest.mark.parametrize("status_code", [302, 307, 401, 403])
def test_http_get_html_raises_auth_error_on_expired_cookie(monkeypatch, status_code):
    monkeypatch.setattr(
        requests,
        "get",
        lambda *a, **k: _make_response(status_code=status_code, text="Unauthorized"),
    )

    with pytest.raises(loops_campaign_defs.LoopsAuthError, match="LOOPS_SESSION_TOKEN"):
        loops_campaign_defs._http_get_html("/campaigns/c1/compose", "fake-token")


@pytest.mark.parametrize(
    "allowed_loc,expected_class",
    [
        ("/campaigns/cm1", "campaign_detail"),
        ("/campaigns/cm1/", "campaign_detail"),
        ("https://app.loops.so/campaigns/cm1", "campaign_detail"),
        ("HTTPS://APP.LOOPS.SO/campaigns/cm1", "campaign_detail"),
        ("/campaigns", "campaigns_index"),
    ],
)
def test_compose_allow_listed_redirect_skips_campaign_with_redacted_class(monkeypatch, allowed_loc, expected_class):
    from orpheus_engine.defs.shared.loops_session import LoopsRedirectError

    calls = []

    def fake_get(url, **kwargs):
        calls.append((url, kwargs))
        return _make_response(status_code=307, headers={"Location": allowed_loc})

    monkeypatch.setattr(requests, "get", fake_get)

    with pytest.raises(LoopsRedirectError) as exc:
        loops_session_request(
            "GET",
            "https://app.loops.so/campaigns/cm1/compose",
            "tok",
            context_label="compose_page",
            allowed_redirect_paths={"/campaigns": "campaigns_index", "/campaigns/cm1": "campaign_detail"},
        )
    assert exc.value.path_class == expected_class
    assert allowed_loc not in str(exc.value)
    assert f"class={expected_class}" in str(exc.value)
    assert calls[0][1]["allow_redirects"] is False

    assert loops_campaign_defs._resolve_email_message_id_from_campaign("tok", "cm1") is None


@pytest.mark.parametrize(
    "bad_location",
    [
        "/login",
        "/LOGIN",
        "/sign-in?next=/campaigns/cm1",
        "/?nextUrl=%2Fcampaigns%2Fcm1%2Fcompose",
        "https://app.loops.so/?callbackUrl=%2Fcampaigns",
        "/register",
        "/home",
        "/campaigns/other_id",
        "/campaigns?error=SessionRequired",
        "/campaigns?next=/login",
        "/campaigns#login",
        "/campaigns/cm1?reauth=1",
        "/campaigns/../login",
        "/%6Cogin",
        "/\\evil.example/x",
        "http://app.loops.so/campaigns/cm1",
        "https://evil.example/campaigns/cm1",
        "https://user@app.loops.so/campaigns/cm1",
        "//evil.example/campaigns/cm1",
        "",
        None,
    ],
)
def test_non_allow_listed_compose_redirect_is_fatal_auth_error(monkeypatch, bad_location):
    headers = {"Location": bad_location} if bad_location is not None else {}
    monkeypatch.setattr(requests, "get", lambda *a, **k: _make_response(status_code=307, headers=headers))
    with pytest.raises(LoopsAuthError):
        loops_campaign_defs._resolve_email_message_id_from_campaign("tok", "cm1")


@pytest.mark.parametrize("fn", ["_fetch_email_message_by_id", "_fetch_email_html", "_fetch_campaign_metrics_page"])
@pytest.mark.parametrize("loc", ["/campaigns/cm1", "/campaigns", "/login"])
def test_api_redirects_remain_fatal_even_for_campaign_paths(monkeypatch, fn, loc):
    monkeypatch.setattr(requests, "get", lambda *a, **k: _make_response(status_code=307, headers={"Location": loc}))
    with pytest.raises(LoopsAuthError):
        getattr(loops_campaign_defs, fn)("tok", "cm1")


def test_compose_allow_listed_redirect_logs_redacted_class_without_location(monkeypatch, caplog):
    """Caller logs a single warning with the redacted path class and never the Location header."""
    import logging

    raw_location = "https://app.loops.so/campaigns/cm1"
    monkeypatch.setattr(
        requests,
        "get",
        lambda *a, **k: _make_response(status_code=307, headers={"Location": raw_location}),
    )

    with caplog.at_level(logging.WARNING):
        result = loops_campaign_defs._resolve_email_message_id_from_campaign("tok", "cm1")

    assert result is None
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "class=campaign_detail" in warnings[0]
    assert raw_location not in warnings[0]
    assert "/campaigns/cm1" not in warnings[0]
    assert "tok" not in warnings[0]


def test_loops_campaign_email_contents_succeeds_empty_when_unresolvable_campaigns_due(monkeypatch):
    """Unresolvable campaigns returning a compose page without emailMessageId return SUCCESS with 0 rows."""
    monkeypatch.setattr(loops_campaign_defs.time, "sleep", lambda s: None)
    compose_without_msg_id = (
        '<html><script id="__NEXT_DATA__" type="application/json">'
        '{"props":{"pageProps":{"campaign":{"status":"Draft"}}}}'
        "</script></html>"
    )
    monkeypatch.setattr(
        requests,
        "get",
        lambda *a, **k: _make_response(status_code=200, text=compose_without_msg_id),
    )
    ids = [f"c{i}" for i in range(10)]
    df = pl.DataFrame({
        "id": ids,
        "name": [f"Campaign {i}" for i in range(len(ids))],
        "emoji": [""] * len(ids),
    })

    class Tok:
        def get_value(self):
            return "tok"

    ctx = dg.build_asset_context(resources={"loops_session_token": Tok()})
    out = loops_campaign_defs.loops_campaign_email_contents(ctx, df)
    assert out.height == 0


@pytest.mark.parametrize(
    "loc",
    ["/login", "/?nextUrl=%2Fcampaigns%2Fc1%2Fcompose", "/", "/campaigns?error=SessionRequired", "/campaigns#login"],
)
def test_loops_campaign_email_contents_dead_session_redirect_raises_auth_error(monkeypatch, loc):
    """Dead-session login or non-allow-listed redirect -> fatal LoopsAuthError."""
    monkeypatch.setattr(loops_campaign_defs.time, "sleep", lambda s: None)
    monkeypatch.setattr(requests, "get", lambda *a, **k: _make_response(status_code=307, headers={"Location": loc}))
    df = pl.DataFrame({
        "id": ["c1", "c2"],
        "name": ["n1", "n2"],
        "emoji": ["", ""],
    })

    class Tok:
        def get_value(self):
            return "tok"

    ctx = dg.build_asset_context(resources={"loops_session_token": Tok()})
    with pytest.raises(LoopsAuthError):
        loops_campaign_defs.loops_campaign_email_contents(ctx, df)


# ---------------------------------------------------------------------------
# Redirect classes seen on app.loops.so (2026-12-01, read-only probe):
#   signed out (no or invalid cookie), any page -> 307 "/?nextUrl=<page>"
#   signed in, /compose of a campaign deleted in Loops -> 307 "/"
#   signed in, /compose of a live campaign -> 200
# ---------------------------------------------------------------------------

from orpheus_engine.defs.shared.loops_session import (  # noqa: E402
    is_loops_sign_in_redirect,
    redact_loops_location,
)


@pytest.mark.parametrize(
    "loc,expected",
    [
        ("/?nextUrl=%2Fcampaigns%2Fcm1%2Fcompose", True),
        ("https://app.loops.so/?callbackUrl=%2Fhome", True),
        ("/login", True),
        ("/api/auth/signin?callbackUrl=x", True),
        ("/", False),
        ("https://app.loops.so/", False),
        ("/home", False),
        ("/campaigns/cm1", False),
        ("https://evil.example/?nextUrl=x", False),
        ("", False),
        (None, False),
    ],
)
def test_sign_in_redirect_classification(loc, expected):
    assert is_loops_sign_in_redirect(loc) is expected


def test_redacted_location_keeps_shape_and_drops_values():
    loc = "https://user:pw@app.loops.so/campaigns/cmexampleexampleexample01/compose?nextUrl=%2Fsecret&a=1#frag"
    redacted = redact_loops_location(loc)
    assert redacted == "app.loops.so/campaigns/<id>/compose?a=…&nextUrl=…#…"
    for leaked in ("cmexampleexampleexample01", "%2Fsecret", "pw", "user", "frag"):
        assert leaked not in redacted
    assert redact_loops_location(None) == "<no Location header>"
    assert redact_loops_location("https://evil.example/x") == "<other host>/x"


def test_signed_out_compose_redirect_is_fatal_and_says_sign_in(monkeypatch):
    monkeypatch.setattr(
        requests,
        "get",
        lambda *a, **k: _make_response(
            status_code=307, headers={"Location": "/?nextUrl=%2Fcampaigns%2Fcm1%2Fcompose%3Fsecret%3Dx"}
        ),
    )
    with pytest.raises(LoopsAuthError) as exc:
        loops_campaign_defs._resolve_email_message_id_from_campaign("tok-value", "cm1")
    msg = str(exc.value)
    assert "redirect to sign-in" in msg
    assert "expired or was revoked" in msg
    assert "secret" not in msg and "%2F" not in msg and "tok-value" not in msg


def _route(compose_response, home_response, calls):
    def fake_get(url, **kwargs):
        calls.append(url)
        assert kwargs["allow_redirects"] is False
        if "/compose" in url:
            return compose_response()
        if url == "https://app.loops.so/home":
            return home_response()
        raise AssertionError(f"unexpected URL {url}")

    return fake_get


def test_deleted_campaign_app_root_redirect_is_skipped_after_one_session_check(monkeypatch, caplog):
    import logging

    calls = []
    monkeypatch.setattr(
        requests,
        "get",
        _route(
            lambda: _make_response(status_code=307, headers={"Location": "/"}),
            lambda: _make_response(status_code=200, text="<html>home</html>"),
            calls,
        ),
    )
    with caplog.at_level(logging.WARNING):
        assert loops_campaign_defs._resolve_email_message_id_from_campaign("tok", "cm1") is None
        assert loops_campaign_defs._resolve_email_message_id_from_campaign("tok", "cm2") is None
    # One session check for the run, not one per deleted campaign.
    assert calls.count("https://app.loops.so/home") == 1
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
    assert all("class=app_root" in w and "no longer exists" in w for w in warnings)
    assert all("tok" not in w.replace("Skipping", "") for w in warnings)


@pytest.mark.parametrize(
    "home",
    [
        {"status_code": 307, "headers": {"Location": "/?nextUrl=%2Fhome"}},
        {"status_code": 307, "headers": {"Location": "/"}},
        {"status_code": 401},
    ],
)
def test_app_root_redirect_is_fatal_when_the_session_is_not_signed_in(monkeypatch, home):
    calls = []
    monkeypatch.setattr(
        requests,
        "get",
        _route(
            lambda: _make_response(status_code=307, headers={"Location": "/"}),
            lambda: _make_response(**home),
            calls,
        ),
    )
    with pytest.raises(LoopsAuthError):
        loops_campaign_defs._resolve_email_message_id_from_campaign("tok", "cm1")
    assert not loops_campaign_defs._confirmed_sessions


def test_unexpected_redirect_names_redacted_location_without_blaming_the_token(monkeypatch):
    monkeypatch.setattr(
        requests,
        "get",
        lambda *a, **k: _make_response(
            status_code=307,
            headers={"Location": "/campaigns/cmabcdefghijklmnopqrstuvw/editor?draft=private-value"},
        ),
    )
    with pytest.raises(LoopsAuthError) as exc:
        loops_campaign_defs._fetch_email_message_by_id("tok", "em1")
    msg = str(exc.value)
    assert "unexpected redirect to /campaigns/<id>/editor?draft=…" in msg
    assert "may still be valid" in msg
    assert "private-value" not in msg and "cmabcdefghijklmnopqrstuvw" not in msg


def test_loops_campaign_email_contents_skips_deleted_campaigns(monkeypatch):
    monkeypatch.setattr(loops_campaign_defs.time, "sleep", lambda s: None)
    calls = []
    monkeypatch.setattr(
        requests,
        "get",
        _route(
            lambda: _make_response(status_code=307, headers={"Location": "/"}),
            lambda: _make_response(status_code=200, text="<html>home</html>"),
            calls,
        ),
    )
    df = pl.DataFrame({"id": ["c1", "c2", "c3"], "name": ["n1", "n2", "n3"], "emoji": ["", "", ""]})

    class Tok:
        def get_value(self):
            return "tok"

    ctx = dg.build_asset_context(resources={"loops_session_token": Tok()})
    out = loops_campaign_defs.loops_campaign_email_contents(ctx, df)
    assert out.height == 0
    assert calls.count("https://app.loops.so/home") == 1
