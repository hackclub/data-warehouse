"""What an integrity check reports, and how its text is kept safe to store and send.

A :class:`Finding` is one problem: a check name, a subject (a job, a sync
family, a schema), a severity, a one-line summary, a remediation hint and
small JSON-safe details (counts, names, timestamps; never row values). Its
fingerprint is ``check:subject``, so a finding that changes severity or counts
stays the same alert.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Mapping

WARNING = "warning"
CRITICAL = "critical"
SEVERITIES = (WARNING, CRITICAL)
_SEVERITY_RANK = {WARNING: 1, CRITICAL: 2}

# The four detection areas; every check name starts with one of them.
AREA_JOB_FAILURES = "job_failures"
AREA_RECONCILIATION = "reconciliation"
AREA_STALE_MODELS = "stale_models"
AREA_SOURCE_COVERAGE = "source_coverage"
AREAS = (AREA_JOB_FAILURES, AREA_RECONCILIATION, AREA_STALE_MODELS, AREA_SOURCE_COVERAGE)

MAX_ERROR_CHARS = 300
MAX_SAMPLE = 5


def severity_rank(severity: str) -> int:
    return _SEVERITY_RANK[severity]


@dataclass(frozen=True)
class Finding:
    check: str
    subject: str
    severity: str
    summary: str
    remediation: str
    details: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.severity not in SEVERITIES:
            raise ValueError(f"severity must be one of {SEVERITIES}, not {self.severity!r}")
        if self.area not in AREAS:
            raise ValueError(f"check {self.check!r} must start with one of {AREAS}")

    @property
    def area(self) -> str:
        return self.check.split(".", 1)[0]

    @property
    def fingerprint(self) -> str:
        return f"{self.check}:{self.subject}"

    def details_json(self) -> str:
        return json.dumps(self.details, sort_keys=True, default=_json_default)


def _json_default(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


# Credentials can appear in driver and CLI error text; strip them before an error
# is stored or sent anywhere.
_URL_CREDENTIALS = re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://)[^\s/@:]+(:[^\s/@]*)?@")
_KEY_VALUE_SECRET = re.compile(
    r"(?i)\b(password|passwd|pwd|secret|token|api[_-]?key|authorization|bearer)(\s*[=:]\s*|\s+)(\"[^\"]*\"|'[^']*'|\S+)"
)
_LONG_TOKEN = re.compile(r"\b(pat[A-Za-z0-9]{10,}\.[A-Za-z0-9]{20,}|xox[a-z]-[A-Za-z0-9-]{10,}|[A-Za-z0-9_\-]{48,})\b")


def redact(text: str | None, limit: int = MAX_ERROR_CHARS) -> str:
    """Credentials removed, whitespace collapsed, cut to ``limit`` characters."""
    if not text:
        return ""
    out = _URL_CREDENTIALS.sub(r"\1[REDACTED]@", text)
    out = _KEY_VALUE_SECRET.sub(lambda m: f"{m.group(1)}{m.group(2)}[REDACTED]", out)
    out = _LONG_TOKEN.sub("[REDACTED]", out)
    out = " ".join(out.split())
    if len(out) > limit:
        out = out[: limit - 1] + "…"
    return out


# "ValueError: x", "psycopg2.errors.LockNotAvailable: x", "dagster_dbt.errors.DagsterDbtCliRuntimeError: x"
_EXCEPTION_LINE = re.compile(r"^(?:[a-z_][\w]*\.)*[A-Z]\w*: ")
# dbt prints "Database Error in model x (path)" with the database's message on the next line.
_DBT_ERROR_LINE = re.compile(r"^(Database|Compilation|Runtime|Dependency) Error in ")
# Postgres and dbt annotations: context for an error, never the error itself.
_ANNOTATION = re.compile(r"^(CONTEXT|DETAIL|HINT|QUERY|LINE \d+|STATEMENT|WHERE):|^PL/pgSQL |^compiled (code|SQL) at ")
_ANSI = re.compile(r"\x1b\[[0-9;]*m")


def error_headline(message: str | None) -> str:
    """The most useful line of an error, redacted.

    A dbt "<kind> Error in <node>" line with the message under it, else the
    last ``Name: message`` exception line, else the first line. Postgres
    ``CONTEXT``/``DETAIL``/``HINT`` lines are skipped.
    """
    if not message:
        return ""
    lines = [line.strip() for line in _ANSI.sub("", message).splitlines() if line.strip()]
    lines = [line for line in lines if not _ANNOTATION.match(line)]
    if not lines:
        return ""
    for i in range(len(lines) - 1, -1, -1):
        if _DBT_ERROR_LINE.match(lines[i]):
            following = lines[i + 1] if i + 1 < len(lines) else ""
            return redact(f"{lines[i]}: {following}" if following else lines[i])
    for line in reversed(lines):
        if _EXCEPTION_LINE.match(line) or line.startswith("ERROR"):
            return redact(line)
    return redact(lines[0])
