"""``warehouse_integrity_monitor_job``: production-health checks every 30 minutes.

The job runs the four integrity checks (``monitor.evaluate``), records each
finding in ``ops.warehouse_integrity_alerts`` with dedup and cooldown
(``alerts.plan``), and announces what is new, escalated, due a reminder or
resolved:

- to Slack, when ``WAREHOUSE_INTEGRITY_SLACK_WEBHOOK_URL`` is set;
- in the run log, always;
- by failing the run when a critical alert is announced, so it shows red in
  Dagster even without Slack (the same pattern as
  ``warehouse_reader_grant_drift_job``). The run then passes until the next
  announcement is due, so a red run always means "something new to look at".

It reads Dagster through its own instance and the warehouse through the sync
login, in a read-only session, and only writes its own alerts table. It is
separate from the query-result freshness hints in ``warehouse-mcp``: those
warn an agent reading a stale table; this alerts the people running the
warehouse.
"""


import os
from datetime import datetime, timezone

import dagster as dg
import psycopg2

from orpheus_engine.defs.integrity import alerts
from orpheus_engine.defs.integrity.findings import CRITICAL
from orpheus_engine.defs.integrity.monitor import MONITOR_JOB_NAME, WAREHOUSE_SESSION_OPTIONS, evaluate
from orpheus_engine.schedules import NO_AUTO_RETRY_TAGS

WRITE_SESSION_OPTIONS = "-c lock_timeout=5000 -c statement_timeout=60000"


@dg.op
def check_warehouse_integrity(context: dg.OpExecutionContext) -> None:
    warehouse_url = os.getenv("WAREHOUSE_COOLIFY_URL")
    if not warehouse_url:
        raise dg.Failure(description="WAREHOUSE_COOLIFY_URL is required for the integrity checks.")
    now = datetime.now(timezone.utc)

    read_conn = psycopg2.connect(warehouse_url, connect_timeout=15, options=WAREHOUSE_SESSION_OPTIONS)
    read_conn.autocommit = True
    try:
        result = evaluate(context.instance, read_conn, now=now, log=context.log)
    finally:
        read_conn.close()

    write_conn = psycopg2.connect(warehouse_url, connect_timeout=15, options=WRITE_SESSION_OPTIONS)
    try:
        alerts.ensure_table(write_conn)
        decided = alerts.plan(alerts.load_states(write_conn), result.findings, now=now)
        announced: list[str] = []
        webhook = os.getenv(alerts.WEBHOOK_ENV)
        if decided.notifications:
            for n in decided.notifications:
                log = context.log.error if n.severity == CRITICAL and n.kind != alerts.RESOLVED else context.log.warning
                log(f"[{n.kind}] {n.severity} {n.check_name}: {n.summary}")
            if webhook:
                try:
                    alerts.send_slack(
                        webhook,
                        alerts.format_slack(decided.notifications, run_id=context.run_id),
                    )
                    announced = [n.fingerprint for n in decided.notifications]
                except Exception as exc:  # noqa: BLE001 - leave them due so the next run retries
                    context.log.error(f"Slack notification failed ({type(exc).__name__}); will retry next run.")
            else:
                context.log.warning(
                    f"{alerts.WEBHOOK_ENV} is not set: announcing in this run's log (and by failing the run "
                    "for critical alerts) only."
                )
                announced = [n.fingerprint for n in decided.notifications]
        if decided.held:
            context.log.warning(
                f"Left {len(decided.held)} alert(s) as they were: their area's check could not run this time."
            )
        alerts.apply(write_conn, decided, now=now, notified=announced)
    finally:
        write_conn.close()

    counts = alerts.severity_counts(result.findings)
    context.log.info(
        f"Integrity: {counts[CRITICAL]} critical and {counts['warning']} warning finding(s); "
        f"scanned {result.scanned}; seconds {result.seconds}"
    )
    for finding in result.findings:
        context.log.info(f"{finding.severity} {finding.check} [{finding.subject}]: {finding.summary}")
    context.add_output_metadata(
        {
            "critical": counts[CRITICAL],
            "warning": counts["warning"],
            "announced": len(decided.notifications),
            "resolved": len(decided.resolve),
            "held": len(decided.held),
            **{f"scanned_{k}": v for k, v in result.scanned.items()},
        }
    )

    due_critical = [n for n in decided.notifications if n.severity == CRITICAL and n.kind != alerts.RESOLVED]
    if due_critical:
        lines = "\n".join(f"- {n.check_name}: {n.summary}\n  Next: {n.remediation}" for n in due_critical)
        raise dg.Failure(
            description=(
                f"Warehouse integrity: {len(due_critical)} critical alert(s) announced. "
                f"All open alerts: ops.warehouse_integrity_alerts.\n{lines}"
            )
        )


@dg.job(
    name=MONITOR_JOB_NAME,
    tags={
        "dagster/max_runtime": "900",  # 15 min; each query is bounded by statement_timeout
        "orpheus/serial-job": MONITOR_JOB_NAME,
        # A retry would announce nothing new (the alerts are recorded) and only add noise.
        **NO_AUTO_RETRY_TAGS,
    },
)
def warehouse_integrity_monitor_job():
    check_warehouse_integrity()


# :25 and :55, between the :00/:15/:30/:45 sync ticks.
warehouse_integrity_monitor_schedule = dg.ScheduleDefinition(
    name="warehouse_integrity_monitor_schedule",
    job=warehouse_integrity_monitor_job,
    cron_schedule="25,55 * * * *",
    execution_timezone="America/New_York",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)

defs = dg.Definitions(jobs=[warehouse_integrity_monitor_job], schedules=[warehouse_integrity_monitor_schedule])
