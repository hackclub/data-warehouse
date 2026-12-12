"""Alert state, deduplication, cooldown and notification for integrity findings.

Each finding is one row of ``ops.warehouse_integrity_alerts`` keyed by its
fingerprint (``check:subject``). Every monitor run upserts the findings it
saw and resolves the open alerts it did not see. :func:`plan` decides which
alerts to announce:

- ``new``: first seen, or seen again after its resolution was announced;
- ``escalated``: severity rose from warning to critical;
- ``reminder``: still open and last announced longer ago than its severity's
  cooldown (critical 6 h, warning 24 h);
- ``resolved``: an announced alert that has not been seen for ``reopen_grace``
  (2 h). Waiting out the grace means a check that flickers off for one run and
  back on neither announces a resolution nor announces itself again.

An area whose check errored in a run (``<area>.check_error``) re-checked
nothing, so its alerts are neither resolved nor announced as resolved in that
run; they resolve normally once the area runs again without them.

Announcements go to a Slack incoming webhook when
``WAREHOUSE_INTEGRITY_SLACK_WEBHOOK_URL`` is set; they are always written to the
run log and recorded on the row. The table is in the hidden ``ops`` schema and
holds counts, names and redacted error headlines only.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable, Iterable, Mapping, Sequence

from orpheus_engine.defs.integrity.findings import CRITICAL, WARNING, Finding, severity_rank

ALERTS_TABLE = "ops.warehouse_integrity_alerts"
WEBHOOK_ENV = "WAREHOUSE_INTEGRITY_SLACK_WEBHOOK_URL"
OPS_API_ROLE = "hc_warehouse_ops"  # warehouse_ops.schema.OPS_ROLE

NEW = "new"
ESCALATED = "escalated"
REMINDER = "reminder"
RESOLVED = "resolved"

ALERTS_DDL = f"""
CREATE TABLE IF NOT EXISTS {ALERTS_TABLE} (
    fingerprint TEXT PRIMARY KEY,
    check_name TEXT NOT NULL,
    area TEXT NOT NULL,
    subject TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('warning', 'critical')),
    summary TEXT NOT NULL,
    remediation TEXT NOT NULL,
    details JSONB NOT NULL DEFAULT '{{}}'::jsonb,
    first_seen_at TIMESTAMPTZ NOT NULL,
    last_seen_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ,
    occurrences INTEGER NOT NULL DEFAULT 1,
    last_notified_at TIMESTAMPTZ,
    notified_severity TEXT,
    notify_count INTEGER NOT NULL DEFAULT 0,
    resolution_notified_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS warehouse_integrity_alerts_open_idx
    ON {ALERTS_TABLE} (severity, last_seen_at) WHERE resolved_at IS NULL;
COMMENT ON TABLE {ALERTS_TABLE} IS
    'Warehouse integrity alerts (orpheus_engine/defs/integrity): one row per check and subject. '
    'Open while resolved_at is null. Written by warehouse_integrity_monitor_job.';
-- The Ops API login reads it (GET /api/ops/integrity; warehouse_ops/schema.py
-- lists the same grant for provisioning). Granted here too so the endpoint
-- works from the first run, before anyone re-runs the provisioning.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{OPS_API_ROLE}') THEN
        GRANT SELECT ON {ALERTS_TABLE} TO {OPS_API_ROLE};
    END IF;
END $$;
"""


@dataclass(frozen=True)
class Cooldowns:
    critical: timedelta = timedelta(hours=6)
    warning: timedelta = timedelta(hours=24)
    reopen_grace: timedelta = timedelta(hours=2)

    def for_severity(self, severity: str) -> timedelta:
        return self.critical if severity == CRITICAL else self.warning


DEFAULT_COOLDOWNS = Cooldowns()


@dataclass(frozen=True)
class AlertState:
    fingerprint: str
    severity: str
    first_seen_at: datetime
    resolved_at: datetime | None
    last_notified_at: datetime | None
    notified_severity: str | None
    summary: str = ""
    subject: str = ""
    check_name: str = ""
    resolution_notified_at: datetime | None = None


@dataclass(frozen=True)
class Notification:
    kind: str
    fingerprint: str
    severity: str
    summary: str
    remediation: str = ""
    check_name: str = ""


@dataclass
class Plan:
    upserts: list[Finding] = field(default_factory=list)
    resolve: list[str] = field(default_factory=list)
    notifications: list[Notification] = field(default_factory=list)
    # Alerts not seen this run but left untouched because their area's check errored.
    held: list[str] = field(default_factory=list)


# The check name suffix monitor.evaluate gives an area that could not run.
CHECK_ERROR = "check_error"


def _area_of(state: AlertState) -> str:
    return (state.check_name or state.fingerprint).split(".", 1)[0].split(":", 1)[0]


def plan(
    existing: Mapping[str, AlertState],
    findings: Sequence[Finding],
    *,
    now: datetime,
    cooldowns: Cooldowns = DEFAULT_COOLDOWNS,
) -> Plan:
    out = Plan()
    seen: set[str] = set()
    for finding in findings:
        fp = finding.fingerprint
        if fp in seen:  # two findings with one fingerprint: keep the first
            continue
        seen.add(fp)
        out.upserts.append(finding)
        state = existing.get(fp)
        kind = None
        if state is None or state.last_notified_at is None:
            kind = NEW
        elif state.notified_severity and severity_rank(finding.severity) > severity_rank(state.notified_severity):
            kind = ESCALATED
        elif now - state.last_notified_at >= cooldowns.for_severity(finding.severity):
            kind = REMINDER
        if kind:
            out.notifications.append(
                Notification(kind, fp, finding.severity, finding.summary, finding.remediation, finding.check)
            )
    # An area whose check could not run this time (``<area>.check_error``) did
    # not re-check its alerts: their absence says nothing, so leave them as they
    # are (open stays open, a pending resolution waits) until the area runs.
    unchecked = {f.area for f in findings if f.check == f"{f.area}.{CHECK_ERROR}"}
    for fp, state in existing.items():
        if fp in seen:
            continue
        if _area_of(state) in unchecked:
            # Count only what waits on the area: open alerts and unannounced resolutions.
            if state.resolved_at is None or state.last_notified_at is not None:
                out.held.append(fp)
            continue
        if state.resolved_at is None:
            out.resolve.append(fp)
            continue
        if (
            state.last_notified_at is not None
            and now - state.resolved_at >= cooldowns.reopen_grace
            and (state.resolution_notified_at is None or state.resolution_notified_at < state.resolved_at)
        ):
            out.notifications.append(
                Notification(RESOLVED, fp, state.severity, state.summary or fp, check_name=state.check_name)
            )
    return out


# ---------------------------------------------------------------------------
# Postgres
# ---------------------------------------------------------------------------


def ensure_table(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(ALERTS_DDL)
    conn.commit()


def load_states(conn: Any) -> dict[str, AlertState]:
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT fingerprint, severity, first_seen_at, resolved_at, last_notified_at, notified_severity, "
            f"summary, subject, check_name, resolution_notified_at FROM {ALERTS_TABLE}"
        )
        return {row[0]: AlertState(*row) for row in cur.fetchall()}


def apply(conn: Any, result: Plan, *, now: datetime, notified: Iterable[str] = ()) -> None:
    """Write one run's upserts and resolutions, and mark the alerts announced."""
    notified = set(notified)
    with conn.cursor() as cur:
        for finding in result.upserts:
            cur.execute(
                f"""
                INSERT INTO {ALERTS_TABLE} AS a
                    (fingerprint, check_name, area, subject, severity, summary, remediation, details,
                     first_seen_at, last_seen_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)
                ON CONFLICT (fingerprint) DO UPDATE SET
                    check_name = EXCLUDED.check_name,
                    area = EXCLUDED.area,
                    subject = EXCLUDED.subject,
                    severity = EXCLUDED.severity,
                    summary = EXCLUDED.summary,
                    remediation = EXCLUDED.remediation,
                    details = EXCLUDED.details,
                    last_seen_at = EXCLUDED.last_seen_at,
                    -- A reopened alert whose resolution was announced starts over.
                    first_seen_at = CASE WHEN a.resolved_at IS NOT NULL AND a.last_notified_at IS NULL
                                         THEN EXCLUDED.first_seen_at ELSE a.first_seen_at END,
                    resolved_at = NULL,
                    occurrences = a.occurrences + 1
                """,
                (
                    finding.fingerprint,
                    finding.check,
                    finding.area,
                    finding.subject,
                    finding.severity,
                    finding.summary,
                    finding.remediation,
                    finding.details_json(),
                    now,
                    now,
                ),
            )
        if result.resolve:
            cur.execute(
                f"UPDATE {ALERTS_TABLE} SET resolved_at = %s WHERE fingerprint = ANY(%s) AND resolved_at IS NULL",
                (now, list(result.resolve)),
            )
        for n in result.notifications:
            if n.fingerprint not in notified:
                continue
            if n.kind == RESOLVED:
                cur.execute(
                    f"UPDATE {ALERTS_TABLE} SET last_notified_at = NULL, notified_severity = NULL, "
                    "resolution_notified_at = %s WHERE fingerprint = %s",
                    (now, n.fingerprint),
                )
            else:
                cur.execute(
                    f"UPDATE {ALERTS_TABLE} SET last_notified_at = %s, notified_severity = %s, "
                    "notify_count = notify_count + 1, resolution_notified_at = NULL WHERE fingerprint = %s",
                    (now, n.severity, n.fingerprint),
                )
    conn.commit()


# ---------------------------------------------------------------------------
# Slack
# ---------------------------------------------------------------------------

_ICONS = {NEW: ":rotating_light:", ESCALATED: ":fire:", REMINDER: ":repeat:", RESOLVED: ":white_check_mark:"}
MAX_SLACK_ITEMS = 15


def format_slack(notifications: Sequence[Notification], *, run_id: str | None = None) -> dict:
    """One Slack message for a run's announcements, criticals first."""
    ordered = sorted(
        notifications,
        key=lambda n: (n.kind == RESOLVED, -severity_rank(n.severity), n.fingerprint),
    )
    open_count = sum(1 for n in notifications if n.kind != RESOLVED)
    lines = [f"*Warehouse integrity*: {open_count} alert(s) to act on, {len(notifications) - open_count} resolved"]
    for n in ordered[:MAX_SLACK_ITEMS]:
        label = "resolved" if n.kind == RESOLVED else f"{n.severity} ({n.kind})"
        lines.append(f"{_ICONS.get(n.kind, '')} *{label}* `{n.check_name}` {n.summary}")
        if n.kind != RESOLVED and n.remediation:
            lines.append(f"    _Next:_ {n.remediation}")
    if len(ordered) > MAX_SLACK_ITEMS:
        lines.append(f"…and {len(ordered) - MAX_SLACK_ITEMS} more in ops.warehouse_integrity_alerts.")
    if run_id:
        lines.append(f"Monitor run `{run_id}` in Dagster.")
    return {"text": "\n".join(lines)}


def send_slack(webhook_url: str, payload: dict, post: Callable[..., Any] | None = None) -> None:
    if post is None:
        import requests

        post = requests.post
    response = post(webhook_url, data=json.dumps(payload), headers={"Content-Type": "application/json"}, timeout=15)
    status = getattr(response, "status_code", 200)
    if status >= 300:
        # Never echo the URL: it is the credential.
        raise RuntimeError(f"Slack webhook returned HTTP {status}")


def severity_counts(findings: Iterable[Finding]) -> dict[str, int]:
    counts = {CRITICAL: 0, WARNING: 0}
    for f in findings:
        counts[f.severity] += 1
    return counts
