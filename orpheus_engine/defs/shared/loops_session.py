"""Helpers for authenticated requests to app.loops.so using LOOPS_SESSION_TOKEN."""

import re
from typing import Any, Mapping
from urllib.parse import parse_qsl, urlsplit

import requests
from requests.cookies import RequestsCookieJar

LOOPS_SESSION_COOKIE_NAME = "__Secure-next-auth.session-token"
LOOPS_COOKIE_DOMAIN = "app.loops.so"


class LoopsAuthError(RuntimeError):
    """LOOPS_SESSION_TOKEN was rejected or redirected. Every later request will fail too."""


class LoopsRedirectError(RuntimeError):
    """Allow-listed same-origin redirect on a campaign /compose page."""

    def __init__(self, message: str, *, path_class: str):
        super().__init__(message)
        self.path_class = path_class


def _match_allowed_loops_redirect(
    location: str | None,
    allowed_redirect_paths: Mapping[str, str] | None,
) -> str | None:
    """Return the redacted path class iff Location strictly matches an allow-listed
    normalised path on https://app.loops.so (or relative /path) with no query or fragment.
    Rejects traversal, percent-encoding, backslash, userinfo, non-HTTPS, or off-origin host."""
    if not location or not allowed_redirect_paths:
        return None
    raw = location.strip()
    if not raw or raw.startswith("//"):
        return None
    if any(ch in raw for ch in ("\\", "%", ";", "@", "\r", "\n")):
        return None
    parsed = urlsplit(raw)
    if parsed.query or parsed.fragment:
        return None
    if parsed.scheme or parsed.netloc:
        if parsed.scheme.lower() != "https" or parsed.netloc.lower() != LOOPS_COOKIE_DOMAIN:
            return None
    elif not parsed.path.startswith("/"):
        return None
    path = parsed.path or "/"
    if not path.startswith("/"):
        return None
    segments = [seg for seg in path.split("/") if seg != ""]
    if any(seg in (".", "..") for seg in segments):
        return None
    normalised = "/" + "/".join(segments) if segments else "/"
    return allowed_redirect_paths.get(normalised)


# Where app.loops.so sends a request that is not signed in: the app root (or a
# sign-in page) with the page it came from in a nextUrl / callbackUrl query.
# Seen 2026-12-01 for no cookie and for an invalid cookie, on every page tried.
_SIGN_IN_PATHS = frozenset({"/", "/login", "/signin", "/sign-in", "/api/auth/signin"})
_SIGN_IN_QUERY_KEYS = frozenset({"nexturl", "callbackurl", "next", "callback", "redirect"})
_ID_SEGMENT_RE = re.compile(r"^(cm|cl|ck)[a-z0-9]{15,}$|^[0-9a-f-]{16,}$|^[A-Za-z0-9_-]{24,}$")


def redact_loops_location(location: str | None) -> str:
    """Describe a redirect Location without its values.

    Keeps the host (app.loops.so, or "<other host>"), the path with id-like segments replaced by <id>, and the
    query parameter names only, so it can go in logs and error messages.
    """
    if location is None:
        return "<no Location header>"
    raw = location.strip()
    if not raw:
        return "<empty Location header>"
    try:
        parsed = urlsplit(raw)
    except ValueError:
        return "<unparseable Location header>"
    segments = [
        "<id>" if _ID_SEGMENT_RE.match(seg) else seg[:40]
        for seg in parsed.path.split("/")
    ]
    path = "/".join(segments) or "/"
    host = parsed.netloc.rsplit("@", 1)[-1].lower() if parsed.netloc else ""
    if host and host != LOOPS_COOKIE_DOMAIN:
        host = "<other host>"  # never name where an off-origin redirect points
    described = f"{host}{path}" if host else path
    keys = sorted({k for k, _ in parse_qsl(parsed.query, keep_blank_values=True)})
    if keys:
        described += "?" + "&".join(f"{k[:40]}=…" for k in keys)
    if parsed.fragment:
        described += "#…"
    return described


def is_loops_sign_in_redirect(location: str | None) -> bool:
    """True when Location is app.loops.so sending the request to sign in."""
    if not location or not location.strip():
        return False
    try:
        parsed = urlsplit(location.strip())
    except ValueError:
        return False
    if parsed.netloc and parsed.netloc.lower() != LOOPS_COOKIE_DOMAIN:
        return False
    path = parsed.path.rstrip("/").lower() or "/"
    if path in _SIGN_IN_PATHS - {"/"}:
        return True
    query_keys = {k.lower() for k, _ in parse_qsl(parsed.query, keep_blank_values=True)}
    return path in _SIGN_IN_PATHS and bool(query_keys & _SIGN_IN_QUERY_KEYS)


def build_loops_cookie_jar(session_token: str) -> RequestsCookieJar:
    """Build a cookie jar scoping the Loops session cookie strictly to https://app.loops.so/."""
    jar = RequestsCookieJar()
    jar.set(
        LOOPS_SESSION_COOKIE_NAME,
        session_token,
        domain=LOOPS_COOKIE_DOMAIN,
        secure=True,
        path="/",
    )
    return jar


def raise_for_loops_redirect(
    response: requests.Response,
    context_label: str,
    *,
    allowed_redirect_paths: Mapping[str, str] | None = None,
) -> None:
    """Raise on any 3xx; never follow it.

    - A sign-in redirect (see is_loops_sign_in_redirect) raises LoopsAuthError:
      the session token has expired or was revoked. It is checked first, so an
      allow-list can never hide it.
    - An explicitly allow-listed same-origin path raises LoopsRedirectError
      carrying only its path class.
    - Any other redirect raises LoopsAuthError naming the redacted Location.

    Messages carry the redacted Location only (redact_loops_location), never
    its values or the cookie.
    """
    if 300 <= response.status_code < 400:
        location = response.headers.get("Location")
        redacted = redact_loops_location(location)
        if is_loops_sign_in_redirect(location):
            raise LoopsAuthError(
                f"HTTP {response.status_code} redirect to sign-in ({redacted}) for "
                f"{context_label}; LOOPS_SESSION_TOKEN has expired or was revoked "
                "(refusing to follow redirect)"
            )
        path_class = _match_allowed_loops_redirect(location, allowed_redirect_paths)
        if path_class is not None:
            raise LoopsRedirectError(
                f"HTTP {response.status_code} allow-listed redirect (class={path_class}) "
                f"for {context_label} (refusing to follow redirect)",
                path_class=path_class,
            )
        raise LoopsAuthError(
            f"HTTP {response.status_code} unexpected redirect to {redacted} for "
            f"{context_label} (refusing to follow redirect). It is not a sign-in "
            "redirect, so LOOPS_SESSION_TOKEN may still be valid: check whether "
            "Loops changed this page."
        )


def loops_session_request(
    method: str,
    url: str,
    session_token: str,
    *,
    context_label: str,
    timeout: float = 30,
    allowed_redirect_paths: Mapping[str, str] | None = None,
    **kwargs: Any,
) -> requests.Response:
    """Send an authenticated request to app.loops.so with domain-scoped cookies and no redirects."""
    method_lower = method.lower()
    if method_lower not in ("get", "post"):
        raise ValueError(f"Unsupported HTTP method for Loops session request: {method}")
    if "cookies" in kwargs:
        raise ValueError("Do not pass cookies directly; loops_session_request builds a scoped jar.")
    if "allow_redirects" in kwargs:
        raise ValueError("Do not override allow_redirects on Loops session requests.")

    request_fn = getattr(requests, method_lower)
    response = request_fn(
        url,
        cookies=build_loops_cookie_jar(session_token),
        allow_redirects=False,
        timeout=timeout,
        **kwargs,
    )
    raise_for_loops_redirect(
        response,
        context_label,
        allowed_redirect_paths=allowed_redirect_paths,
    )
    return response
