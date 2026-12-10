"""Linear-time secret redaction and approval ``redact_regex`` rules.

Every pattern runs on RE2 (``google-re2``), whose matching time is linear in
the input: a pathological pattern such as ``(a+)+$`` cannot backtrack. RE2
also refuses backreferences and lookaround at compile time, so a reviewer's
``redact_regex`` rule is validated by compiling it here.

``google-re2`` ships manylinux wheels for CPython 3.11 and 3.12 on x86_64 and
aarch64 with RE2 and Abseil bundled, so ``uv sync`` needs no C++ toolchain.
The import is lazy. Reviewer-supplied ``redact_regex`` rules always need RE2
and fail with ``RedactionUnavailable`` without it, never falling back to a
backtracking engine. ``redact_secrets`` runs only the fixed, author-written
``_SECRET_PATTERNS`` below (no nested quantifiers, linear on any engine), so it
falls back to the standard library ``re`` when RE2 is missing: error handling
must never crash on a container built before ``google-re2`` was added.
"""

from __future__ import annotations

import functools
import re
from typing import Any, Iterable, Mapping

ALLOWED_RULE_FLAGS = frozenset({"g", "i", "m", "s"})
REDACTED = "[REDACTED]"
MAX_PATTERN_CHARS = 2000
_RE2_MAX_MEM = 8 << 20


class RedactionUnavailable(RuntimeError):
    """``google-re2`` is not installed in this interpreter."""


class InvalidRedactRule(ValueError):
    """A ``redact_regex`` rule failed validation."""


def _re2() -> Any:
    try:
        import re2  # type: ignore[import-not-found]
    except ImportError as exc:  # pragma: no cover - exercised only without the wheel
        raise RedactionUnavailable(
            "google-re2 is not installed; run `uv sync` (it is a declared dependency)"
        ) from exc
    return re2


def _options(re2: Any, *, case_sensitive: bool = True, dot_nl: bool = False) -> Any:
    opts = re2.Options()
    opts.log_errors = False
    opts.max_mem = _RE2_MAX_MEM
    opts.case_sensitive = case_sensitive
    opts.dot_nl = dot_nl
    # (?m) controls ^/$ under RE2's perl syntax; see compile_linear.
    return opts


def compile_linear(pattern: Any, flags: Any = "") -> Any:
    """Compile ``pattern`` on RE2. ``flags`` is a subset of ``i``, ``m``, ``s`` (``g`` is ignored here).

    Raises ``InvalidRedactRule`` (a ``ValueError``) for a non-string pattern or flags,
    before the cache sees them, so unhashable input fails cleanly.
    """
    if not isinstance(pattern, str) or not pattern:
        raise InvalidRedactRule("pattern must be a non-empty string")
    if not isinstance(flags, str):
        raise InvalidRedactRule("flags must be a string")
    return _compile_linear_cached(pattern, flags)


# The name the approval code and reviewers use for "compile a redact_regex pattern".
compile_redact_pattern = compile_linear


@functools.lru_cache(maxsize=512)
def _compile_linear_cached(pattern: str, flags: str) -> Any:
    if len(pattern) > MAX_PATTERN_CHARS:
        raise InvalidRedactRule(f"pattern is longer than {MAX_PATTERN_CHARS} characters")
    bad = sorted(set(flags) - ALLOWED_RULE_FLAGS)
    if bad:
        raise InvalidRedactRule(f"invalid regex flags {bad!r}; allowed: {sorted(ALLOWED_RULE_FLAGS)}")
    re2 = _re2()
    prefix = "(?m)" if "m" in flags else ""
    try:
        return re2.compile(prefix + pattern, _options(re2, case_sensitive="i" not in flags, dot_nl="s" in flags))
    except re2.error as exc:
        detail = exc.args[0].decode("utf-8", "replace") if exc.args and isinstance(exc.args[0], bytes) else str(exc)
        raise InvalidRedactRule(f"RE2 rejected pattern {pattern!r}: {detail}") from exc


# Credential shapes. Fixed, author-written patterns: no nested quantifiers and
# every open-ended run is bounded by a character that ends it, so each is linear
# on RE2 and on the standard library engine alike. Each keeps a short prefix so
# the redacted text still says what kind of value was there.
_LEGACY_KEY = "legacy_key"
_SECRET_PATTERNS: tuple[tuple[str, str], ...] = (
    # Airtable personal access tokens and OAuth tokens: pat<14>.<64 hex>
    (r"\b(pat)[A-Za-z0-9]{14}\.[A-Fa-f0-9]{64}\b", r"\1" + REDACTED),
    # Legacy Airtable API keys: "key" + exactly 14 alphanumerics as a whole token.
    # Ordinary camelCase words of the same length ("keyboardShortcuts") are kept;
    # see _keep_legacy_key_match.
    (r"\b(key)([A-Za-z0-9]{14})\b", _LEGACY_KEY),
    # Authorization headers.
    (r"(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]{8,}", r"\1" + REDACTED),
    # URL userinfo: scheme://user:password@host
    (r"(?i)\b([a-z][a-z0-9+.-]{0,31}://[^\s:/@]+:)[^\s@/]+(@)", r"\1" + REDACTED + r"\2"),
    # password=… / token: … style pairs.
    (
        r"(?i)\b((?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?token)\s*[=:]\s*)[^\s&,;'\"]+",
        r"\1" + REDACTED,
    ),
)
# A camelCase identifier after "key" ("boardShortcuts"): lower-case words, each
# later word capitalised, no digits. Real legacy keys are random mixed-case
# alphanumerics. Matched with stdlib ``re`` on a fixed 14-character string.
_CAMEL_WORDS = re.compile(r"[a-z]+(?:[A-Z][a-z]+)*")


def _keep_legacy_key_match(tail: str) -> bool:
    return _CAMEL_WORDS.fullmatch(tail) is not None


def _compile_builtin(pattern: str) -> Any:
    """RE2 when installed; otherwise stdlib ``re``, which is safe only for the fixed patterns above."""
    try:
        re2 = _re2()
    except RedactionUnavailable:
        return re.compile(pattern)
    return re2.compile(pattern, _options(re2))


@functools.lru_cache(maxsize=1)
def _compiled_secret_patterns() -> tuple[tuple[Any, str], ...]:
    return tuple((_compile_builtin(p), r) for p, r in _SECRET_PATTERNS)


def _redact_legacy_keys(regex: Any, text: str) -> str:
    parts: list[str] = []
    pos = 0
    for m in regex.finditer(text):
        if _keep_legacy_key_match(m.group(2)):
            continue
        parts.append(text[pos:m.start()])
        parts.append(m.group(1) + REDACTED)
        pos = m.end()
    if not parts:
        return text
    parts.append(text[pos:])
    return "".join(parts)


def redact_secrets(text: Any, extra_secrets: Iterable[str] = (), *, max_chars: int | None = None) -> str:
    """Remove credentials from ``text`` (error messages, URLs, response bodies). Linear time.

    Never raises ``RedactionUnavailable``: without RE2 the fixed built-in patterns
    run on stdlib ``re``.
    """
    out = str(text)
    for secret in extra_secrets:
        if secret:
            out = out.replace(secret, REDACTED)
    for regex, replacement in _compiled_secret_patterns():
        if replacement == _LEGACY_KEY:
            out = _redact_legacy_keys(regex, out)
        else:
            out = regex.sub(replacement, out)
    if max_chars is not None and len(out) > max_chars:
        out = out[:max_chars]
    return out


def _check_group_references(regex: Any, replacement: str) -> None:
    """Every ``\\N`` / ``\\g<name>`` in ``replacement`` must name a group of ``regex``."""
    i = 0
    while i < len(replacement):
        if replacement[i] != "\\" or i + 1 >= len(replacement):
            i += 1
            continue
        nxt = replacement[i + 1]
        if nxt.isdigit():
            j = i + 1
            while j < len(replacement) and replacement[j].isdigit():
                j += 1
            if int(replacement[i + 1:j]) > regex.groups:
                raise InvalidRedactRule(f"replacement refers to missing group {replacement[i:j]!r}")
            i = j
            continue
        if nxt == "g" and replacement[i + 2:i + 3] == "<":
            end = replacement.find(">", i + 3)
            if end < 0:
                raise InvalidRedactRule("replacement has an unterminated \\g<…> reference")
            ref = replacement[i + 3:end]
            known = ref.isdigit() and int(ref) <= regex.groups or ref in regex.groupindex
            if not known:
                raise InvalidRedactRule(f"replacement refers to missing group {ref!r}")
            i = end + 1
            continue
        i += 2


def validate_redact_rule(rule: Any, *, label: str = "rule") -> dict[str, str]:
    """Normalize one ``{"pattern", "replacement", "flags"}`` rule; raises ``InvalidRedactRule``."""
    if not isinstance(rule, Mapping):
        raise InvalidRedactRule(f"{label}: each redact_regex rule must be an object")
    pattern = rule.get("pattern")
    replacement = rule.get("replacement")
    flags = rule.get("flags", "g")
    if not isinstance(replacement, str):
        raise InvalidRedactRule(f"{label}: redact_regex rule requires a string 'replacement'")
    if not isinstance(flags, str):
        raise InvalidRedactRule(f"{label}: redact_regex 'flags' must be a string")
    if len(set(flags)) != len(flags):
        raise InvalidRedactRule(f"{label}: duplicate regex flags in {flags!r}")
    try:
        regex = compile_linear(pattern, flags)
        _check_group_references(regex, replacement)
    except InvalidRedactRule as exc:
        raise InvalidRedactRule(f"{label}: {exc}") from exc
    except Exception as exc:
        raise InvalidRedactRule(f"{label}: invalid replacement {replacement!r}: {exc}") from exc
    return {"pattern": pattern, "replacement": replacement, "flags": flags}


def apply_redact_rules(value: Any, rules: Iterable[Mapping[str, str]]) -> Any:
    """Apply validated rules to a cell value: strings directly, lists element-wise, other values unchanged."""
    if isinstance(value, str):
        out = value
        for rule in rules:
            flags = rule.get("flags", "g")
            regex = compile_linear(rule["pattern"], flags)
            out = regex.sub(rule["replacement"], out, count=0 if "g" in flags else 1)
        return out
    if isinstance(value, list):
        rule_list = list(rules)
        return [apply_redact_rules(v, rule_list) for v in value]
    return value
