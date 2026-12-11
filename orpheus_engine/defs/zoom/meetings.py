import hashlib
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

import dagster as dg
from psycopg2.extras import execute_values

from orpheus_engine.defs.shared.zoom import ZoomFatalError, ZoomResource
from orpheus_engine.defs.zoom.db import (
    SCHEMA_NAME,
    clean_json,
    ensure_table,
    flush_partial_on_abort,
    get_db_connection,
    upsert_rows,
)


BATCH_SIZE = 500
OVERLAP = timedelta(days=1)
LOOKBACK = timedelta(days=180)


class ZoomMeetingSyncConfig(dg.Config):
    start_date_override: Optional[str] = None


def _resolve_start(context: dg.AssetExecutionContext, config: ZoomMeetingSyncConfig, log) -> datetime:
    if config.start_date_override:
        log.info(f"Using manual start_date override: {config.start_date_override}")
        return datetime.fromisoformat(config.start_date_override).replace(tzinfo=timezone.utc)

    last_event = context.instance.get_latest_materialization_event(context.asset_key)
    if last_event and last_event.asset_materialization:
        md = last_event.asset_materialization.metadata
        if "latest_meeting_end" in md:
            hwm = md["latest_meeting_end"].value
            start = datetime.fromisoformat(hwm) - OVERLAP
            log.info(f"Resuming from {hwm} (with {OVERLAP} overlap: {start.isoformat()})")
            return start

    start = datetime.now(timezone.utc) - LOOKBACK
    log.info(f"No previous materialization — fetching from {start.date()}")
    return start


# ── meetings ──

MEETING_COLUMNS = [
    "uuid", "meeting_id", "host_id", "host_email", "topic", "type",
    "start_time", "end_time", "duration", "total_minutes",
    "participants_count", "source", "raw", "_synced_at",
]


def _meeting_row(m: dict, run_ts: datetime) -> tuple:
    return (
        m.get("uuid"),
        m.get("id"),
        m.get("host_id"),
        m.get("host"),  # email in report endpoint
        m.get("topic"),
        m.get("type"),
        m.get("start_time"),
        m.get("end_time"),
        m.get("duration"),
        m.get("total_minutes"),
        m.get("participants_count"),
        m.get("source"),
        clean_json(m),
        run_ts,
    )


@dg.asset(
    compute_kind="zoom_api",
    group_name="zoom",
    description="All Zoom meetings (discovered via per-user meeting reports)",
)
def zoom_meetings(
    context: dg.AssetExecutionContext,
    config: ZoomMeetingSyncConfig,
    zoom: ZoomResource,
) -> dg.MaterializeResult:
    log = context.log
    run_ts = datetime.now(timezone.utc)
    start = _resolve_start(context, config, log)
    end = datetime.now(timezone.utc)

    conn = get_db_connection()
    try:
        ensure_table(conn, "meetings", """
            uuid                TEXT PRIMARY KEY,
            meeting_id          BIGINT,
            host_id             TEXT,
            host_email          TEXT,
            topic               TEXT,
            type                INTEGER,
            start_time          TIMESTAMPTZ,
            end_time            TIMESTAMPTZ,
            duration            INTEGER,
            total_minutes       INTEGER,
            participants_count  INTEGER,
            source              TEXT,
            raw                 JSONB,
            _synced_at          TIMESTAMPTZ DEFAULT NOW()
        """, [
            f"CREATE INDEX IF NOT EXISTS idx_zoom_mtg_start ON {SCHEMA_NAME}.meetings (start_time)",
            f"CREATE INDEX IF NOT EXISTS idx_zoom_mtg_host ON {SCHEMA_NAME}.meetings (host_id)",
            f"CREATE INDEX IF NOT EXISTS idx_zoom_mtg_id ON {SCHEMA_NAME}.meetings (meeting_id)",
        ])
    finally:
        conn.close()

    user_ids = []
    for user in zoom.fetch_users(log=log):
        user_ids.append(user["id"])
    log.info(f"Fetching meetings for {len(user_ids)} users from {start.date()} to {end.date()}")

    seen: dict[str, tuple] = {}
    total = 0
    latest_end: Optional[str] = None

    def _flush_meetings() -> int:
        if not seen:
            return 0
        batch = list(seen.values())
        seen.clear()
        conn = get_db_connection()
        try:
            upsert_rows(conn, "meetings", MEETING_COLUMNS, batch,
                        "uuid", [c for c in MEETING_COLUMNS if c != "uuid"],
                        "(" + ", ".join(["%s"] * 12 + ["%s::jsonb", "%s"]) + ")")
        finally:
            conn.close()
        return len(batch)

    with flush_partial_on_abort(_flush_meetings, log, "meetings"):
        for i, uid in enumerate(user_ids):
            for meeting in zoom.fetch_user_meetings(user_id=uid, start=start, end=end, log=log):
                row = _meeting_row(meeting, run_ts)
                seen[row[0]] = row
                me = meeting.get("end_time")
                if me and (latest_end is None or me > latest_end):
                    latest_end = me

                if len(seen) >= BATCH_SIZE:
                    total += _flush_meetings()

            if (i + 1) % 20 == 0:
                log.info(f"Processed {i + 1}/{len(user_ids)} users, {total + len(seen)} meetings so far")
    total += _flush_meetings()

    log.info(f"Sync complete: {total} meetings")

    metadata: Dict[str, Any] = {"meetings_synced": dg.MetadataValue.int(total)}
    if latest_end:
        metadata["latest_meeting_end"] = dg.MetadataValue.text(latest_end)
    return dg.MaterializeResult(metadata=metadata)


# ── meeting participants (report) ──

PARTICIPANT_COLUMNS = [
    "participant_id", "meeting_uuid", "user_id", "name", "user_email",
    "join_time", "leave_time", "duration", "registrant_id",
    "failover", "status", "bo_mtg_id", "customer_key",
    "raw", "_synced_at",
]


def _participant_row(p: dict, meeting_uuid: str, run_ts: datetime) -> tuple:
    # Keyed on user_id, NOT the report API's `id`. `id` is the Zoom account id and
    # is empty for anyone not signed in to a Zoom account -- 97.6% of rows in this
    # workspace. That collapsed the key to `{meeting_uuid}::{join_time}`, so any two
    # guests joining in the same second produced one key and the upsert aborted with
    # CardinalityViolation. `user_id` is the per-session participant id: populated on
    # 100% of observed rows, and (meeting_uuid, user_id, join_time) was distinct
    # across every row on hand. join_time stays in the key so rejoins are separate.
    pid = f"{meeting_uuid}:{p.get('user_id', '')}:{p.get('join_time', '')}"
    return (
        pid,
        meeting_uuid,
        p.get("user_id"),
        p.get("name"),
        p.get("user_email"),
        p.get("join_time"),
        p.get("leave_time"),
        p.get("duration"),
        p.get("registrant_id"),
        p.get("failover"),
        p.get("status"),
        p.get("bo_mtg_id"),
        p.get("customer_key"),
        clean_json(p),
        run_ts,
    )


@dg.asset(
    compute_kind="zoom_api",
    group_name="zoom",
    deps=[zoom_meetings],
    description="Zoom meeting participants from report API (join/leave times, breakout room IDs)",
)
def zoom_meeting_participants(
    context: dg.AssetExecutionContext,
    config: ZoomMeetingSyncConfig,
    zoom: ZoomResource,
) -> dg.MaterializeResult:
    log = context.log
    run_ts = datetime.now(timezone.utc)
    start = _resolve_start(context, config, log)

    conn = get_db_connection()
    try:
        ensure_table(conn, "meeting_participants", """
            participant_id  TEXT PRIMARY KEY,
            meeting_uuid    TEXT NOT NULL,
            user_id         TEXT,
            name            TEXT,
            user_email      TEXT,
            join_time       TIMESTAMPTZ,
            leave_time      TIMESTAMPTZ,
            duration        INTEGER,
            registrant_id   TEXT,
            failover        BOOLEAN,
            status          TEXT,
            bo_mtg_id       TEXT,
            customer_key    TEXT,
            raw             JSONB,
            _synced_at      TIMESTAMPTZ DEFAULT NOW()
        """, [
            f"CREATE INDEX IF NOT EXISTS idx_zoom_part_mtg ON {SCHEMA_NAME}.meeting_participants (meeting_uuid)",
            f"CREATE INDEX IF NOT EXISTS idx_zoom_part_email ON {SCHEMA_NAME}.meeting_participants (user_email)",
            f"CREATE INDEX IF NOT EXISTS idx_zoom_part_join ON {SCHEMA_NAME}.meeting_participants (join_time)",
        ])
    finally:
        conn.close()

    meeting_uuids = _get_meeting_uuids_since(start)
    log.info(f"Fetching participants for {len(meeting_uuids)} meetings")

    batch: List[tuple] = []
    total = 0
    errors = 0

    for i, uuid in enumerate(meeting_uuids):
        try:
            for p in zoom.fetch_meeting_participants(meeting_id=uuid, log=log):
                batch.append(_participant_row(p, uuid, run_ts))
        except ZoomFatalError:
            raise
        except Exception as e:
            errors += 1
            if errors <= 5:
                log.warning(f"Failed to fetch participants for {uuid}: {e}")

        if len(batch) >= BATCH_SIZE:
            conn = get_db_connection()
            try:
                upsert_rows(conn, "meeting_participants", PARTICIPANT_COLUMNS, batch,
                            "participant_id", [c for c in PARTICIPANT_COLUMNS if c != "participant_id"],
                            "(" + ", ".join(["%s"] * 13 + ["%s::jsonb", "%s"]) + ")")
            finally:
                conn.close()
            total += len(batch)
            batch = []

        if (i + 1) % 50 == 0:
            log.info(f"Processed {i + 1}/{len(meeting_uuids)} meetings, {total + len(batch)} participants")

    if batch:
        conn = get_db_connection()
        try:
            upsert_rows(conn, "meeting_participants", PARTICIPANT_COLUMNS, batch,
                        "participant_id", [c for c in PARTICIPANT_COLUMNS if c != "participant_id"],
                        "(" + ", ".join(["%s"] * 13 + ["%s::jsonb", "%s"]) + ")")
        finally:
            conn.close()
        total += len(batch)

    log.info(f"Sync complete: {total} participants across {len(meeting_uuids)} meetings ({errors} errors)")

    return dg.MaterializeResult(metadata={
        "participants_synced": dg.MetadataValue.int(total),
        "meetings_processed": dg.MetadataValue.int(len(meeting_uuids)),
        "errors": dg.MetadataValue.int(errors),
    })


# ── meeting participant details (dashboard/metrics) ──

DETAIL_COLUMNS = [
    "detail_id", "meeting_uuid", "user_id", "user_name", "device",
    "client", "ip_address", "internal_ip_addresses",
    "location", "network_type", "data_center", "full_data_center",
    "connection_type", "video_connection_type", "as_connection_type",
    "join_time", "leave_time",
    "pc_name", "domain", "mac_addr", "harddisk_id",
    "version", "microphone", "speaker", "camera",
    "share_application", "share_desktop", "share_whiteboard", "recording",
    "raw", "_synced_at",
]

DETAIL_VALUE_TEMPLATE = (
    "(%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s, %s, %s, %s, "
    "%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s)"
)


def _detail_row(p: dict, meeting_uuid: str, run_ts: datetime) -> tuple:
    # See _participant_row: `id` is empty for guests. The dashboard/metrics endpoints
    # return participant_uuid, which was populated on 100% of observed rows. It
    # repeats within a meeting when someone rejoins, so join_time stays in the key.
    did = f"{meeting_uuid}:{p.get('participant_uuid', '')}:{p.get('join_time', '')}"
    return (
        did,
        meeting_uuid,
        p.get("user_id"),
        p.get("user_name"),
        p.get("device"),
        p.get("client"),
        p.get("ip_address"),
        clean_json(p.get("internal_ip_addresses")),
        p.get("location"),
        p.get("network_type"),
        p.get("data_center"),
        p.get("full_data_center"),
        p.get("connection_type"),
        p.get("video_connection_type"),
        p.get("as_connection_type"),
        p.get("join_time"),
        p.get("leave_time"),
        p.get("pc_name"),
        p.get("domain"),
        p.get("mac_addr"),
        p.get("harddisk_id"),
        p.get("version"),
        p.get("microphone"),
        p.get("speaker"),
        p.get("camera"),
        p.get("share_application"),
        p.get("share_desktop"),
        p.get("share_whiteboard"),
        p.get("recording"),
        clean_json(p),
        run_ts,
    )


@dg.asset(
    compute_kind="zoom_api",
    group_name="zoom",
    deps=[zoom_meetings],
    description="Zoom meeting participant device/network details from dashboard API (MAC, IP, hardware, etc.)",
)
def zoom_meeting_participant_details(
    context: dg.AssetExecutionContext,
    config: ZoomMeetingSyncConfig,
    zoom: ZoomResource,
) -> dg.MaterializeResult:
    log = context.log
    run_ts = datetime.now(timezone.utc)
    start = _resolve_start(context, config, log)

    conn = get_db_connection()
    try:
        ensure_table(conn, "meeting_participant_details", """
            detail_id               TEXT PRIMARY KEY,
            meeting_uuid            TEXT NOT NULL,
            user_id                 TEXT,
            user_name               TEXT,
            device                  TEXT,
            client                  TEXT,
            ip_address              TEXT,
            internal_ip_addresses   JSONB,
            location                TEXT,
            network_type            TEXT,
            data_center             TEXT,
            full_data_center        TEXT,
            connection_type         TEXT,
            video_connection_type   TEXT,
            as_connection_type      TEXT,
            join_time               TIMESTAMPTZ,
            leave_time              TIMESTAMPTZ,
            pc_name                 TEXT,
            domain                  TEXT,
            mac_addr                TEXT,
            harddisk_id             TEXT,
            version                 TEXT,
            microphone              TEXT,
            speaker                 TEXT,
            camera                  TEXT,
            share_application       BOOLEAN,
            share_desktop           BOOLEAN,
            share_whiteboard        BOOLEAN,
            recording               BOOLEAN,
            raw                     JSONB,
            _synced_at              TIMESTAMPTZ DEFAULT NOW()
        """, [
            f"CREATE INDEX IF NOT EXISTS idx_zoom_detail_mtg ON {SCHEMA_NAME}.meeting_participant_details (meeting_uuid)",
            f"CREATE INDEX IF NOT EXISTS idx_zoom_detail_mac ON {SCHEMA_NAME}.meeting_participant_details (mac_addr)",
            f"CREATE INDEX IF NOT EXISTS idx_zoom_detail_ip ON {SCHEMA_NAME}.meeting_participant_details (ip_address)",
        ])
    finally:
        conn.close()

    meeting_uuids = _get_meeting_uuids_since(start)
    log.info(f"Fetching participant details for {len(meeting_uuids)} meetings")

    batch: List[tuple] = []
    total = 0
    errors = 0

    for i, uuid in enumerate(meeting_uuids):
        try:
            for p in zoom.fetch_meeting_participant_details(meeting_id=uuid, log=log):
                batch.append(_detail_row(p, uuid, run_ts))
        except ZoomFatalError:
            raise
        except Exception as e:
            errors += 1
            if errors <= 5:
                log.warning(f"Failed to fetch details for {uuid}: {e}")

        if len(batch) >= BATCH_SIZE:
            conn = get_db_connection()
            try:
                upsert_rows(conn, "meeting_participant_details", DETAIL_COLUMNS, batch,
                            "detail_id", [c for c in DETAIL_COLUMNS if c != "detail_id"],
                            DETAIL_VALUE_TEMPLATE)
            finally:
                conn.close()
            total += len(batch)
            batch = []

        if (i + 1) % 50 == 0:
            log.info(f"Processed {i + 1}/{len(meeting_uuids)} meetings, {total + len(batch)} details")

    if batch:
        conn = get_db_connection()
        try:
            upsert_rows(conn, "meeting_participant_details", DETAIL_COLUMNS, batch,
                        "detail_id", [c for c in DETAIL_COLUMNS if c != "detail_id"],
                        DETAIL_VALUE_TEMPLATE)
        finally:
            conn.close()
        total += len(batch)

    log.info(f"Sync complete: {total} participant details ({errors} errors)")

    return dg.MaterializeResult(metadata={
        "details_synced": dg.MetadataValue.int(total),
        "meetings_processed": dg.MetadataValue.int(len(meeting_uuids)),
        "errors": dg.MetadataValue.int(errors),
    })


# ── meeting participant QoS ──

QOS_COLUMNS = [
    "qos_id", "meeting_uuid", "user_id", "user_name",
    "device", "ip_address", "location", "network_type",
    "data_center", "connection_type", "join_time", "leave_time",
    "qos_data", "raw", "_synced_at",
]


def _qos_row(p: dict, meeting_uuid: str, run_ts: datetime) -> tuple:
    # Same fix as _detail_row -- this is the same metrics payload, so
    # participant_uuid is present and `id` is empty for guests.
    qid = f"{meeting_uuid}:{p.get('participant_uuid', '')}:{p.get('join_time', '')}"
    return (
        qid,
        meeting_uuid,
        p.get("user_id"),
        p.get("user_name"),
        p.get("device"),
        p.get("ip_address"),
        p.get("location"),
        p.get("network_type"),
        p.get("data_center"),
        p.get("connection_type"),
        p.get("join_time"),
        p.get("leave_time"),
        clean_json(p.get("user_qos")),
        clean_json(p),
        run_ts,
    )


QOS_VALUE_TEMPLATE = "(" + ", ".join(["%s"] * 12 + ["%s::jsonb", "%s::jsonb", "%s"]) + ")"

# The QoS endpoint is far slower than the other per-meeting endpoints: about
# 6 seconds per meeting against about 0.25 for participants or details, so a
# full pass over the 180-day window takes far longer than the job limit. The asset used to restart that pass from the oldest meeting on every
# run (it never wrote the `latest_meeting_end` that _resolve_start reads), so
# the 4-hour job limit killed it every day and it never materialized.
#
# Now each meeting is checkpointed once its QoS rows are saved, the newest
# meetings go first, and the loop stops at a time budget that leaves the job
# limit untouched. A backlog drains over several runs; each run materializes.
QOS_SYNC_STATE_SCHEMA_NAME = "ops"
QOS_SYNC_STATE_TABLE_NAME = "zoom_meeting_participant_qos_sync_state"
QOS_SYNC_STATE_TABLE = f"{QOS_SYNC_STATE_SCHEMA_NAME}.{QOS_SYNC_STATE_TABLE_NAME}"

# Must match the dagster/max_runtime tag on materialize_zoom_job in
# schedules.py (a test checks this).
ZOOM_JOB_MAX_RUNTIME_SECONDS = 4 * 60 * 60
# Soft deadline: no new meeting starts later than this before the job limit.
QOS_RUN_SAFETY_MARGIN_SECONDS = 30 * 60
# Hard stop: a meeting still paging this close to the job limit is cut off
# (its rows are kept, it is not checkpointed). The gap between the two lets
# a meeting started just before the soft deadline finish.
QOS_HARD_STOP_MARGIN_SECONDS = 10 * 60
# The asset's own budget from the step start. The soft deadline is the earlier
# of this and the job limit less QOS_RUN_SAFETY_MARGIN_SECONDS.
QOS_DEFAULT_TIME_BUDGET_SECONDS = 3 * 60 * 60
# Write the checkpoint at least this often, so meetings with no QoS rows are
# saved too.
QOS_CHECKPOINT_EVERY_MEETINGS = 25
# A meeting's QoS is only checkpointed once it ended this long before the run.
# Meetings that ended more recently are fetched again next run.
QOS_SETTLE_AFTER = OVERLAP

# Wall clock for the QoS deadline; a module attribute so tests can replace it.
_clock = time.time


class ZoomQosSyncConfig(ZoomMeetingSyncConfig):
    # Seconds this asset may spend fetching; None uses the default budget.
    # The run-level deadline (job max_runtime less a safety margin) still applies.
    time_budget_seconds: Optional[int] = None


def _ensure_qos_sync_state_table(conn) -> None:
    """Create the QoS checkpoint table in ops; seed it from QoS rows already stored.

    Rows reach meeting_participant_qos only after a meeting's pages are all
    fetched, so any meeting that has rows and ended a day before they were
    saved is complete. Seeding saves re-fetching those meetings once.
    """
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {QOS_SYNC_STATE_SCHEMA_NAME}")
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (QOS_SYNC_STATE_TABLE,))
        existed = cur.fetchone()[0]
        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {QOS_SYNC_STATE_TABLE} (
                meeting_uuid    TEXT PRIMARY KEY,
                status          TEXT NOT NULL,
                record_count    INTEGER NOT NULL,
                synced_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        if not existed:
            cur.execute(f"""
                INSERT INTO {QOS_SYNC_STATE_TABLE} (meeting_uuid, status, record_count, synced_at)
                SELECT q.meeting_uuid, 'ok', count(*), max(q._synced_at)
                FROM {SCHEMA_NAME}.meeting_participant_qos q
                JOIN {SCHEMA_NAME}.meetings m ON m.uuid = q.meeting_uuid
                GROUP BY q.meeting_uuid, m.end_time
                HAVING m.end_time IS NOT NULL
                   AND m.end_time < min(q._synced_at) - %s
                ON CONFLICT (meeting_uuid) DO NOTHING
            """, (QOS_SETTLE_AFTER,))
    conn.commit()


def _get_pending_qos_meetings(start: datetime) -> List[tuple]:
    """(uuid, end_time) for meetings since ``start`` with no QoS checkpoint, newest first."""
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT m.uuid, m.end_time FROM {SCHEMA_NAME}.meetings m "
                f"WHERE m.start_time >= %s AND NOT EXISTS ("
                f"SELECT 1 FROM {QOS_SYNC_STATE_TABLE} s WHERE s.meeting_uuid = m.uuid) "
                f"ORDER BY m.start_time DESC",
                (start,),
            )
            return [(row[0], row[1]) for row in cur.fetchall()]
    finally:
        conn.close()


def _save_qos_checkpoints(conn, checkpoints: List[tuple]) -> None:
    if not checkpoints:
        return
    with conn.cursor() as cur:
        execute_values(
            cur,
            f"INSERT INTO {QOS_SYNC_STATE_TABLE} (meeting_uuid, status, record_count, synced_at) "
            f"VALUES %s ON CONFLICT (meeting_uuid) DO UPDATE SET "
            f"status = EXCLUDED.status, record_count = EXCLUDED.record_count, "
            f"synced_at = EXCLUDED.synced_at",
            checkpoints,
        )
    conn.commit()


def _run_start_epoch(context: dg.AssetExecutionContext, log) -> Optional[float]:
    """Epoch seconds the Dagster run started, or None if it cannot be read."""
    try:
        run_record = context.instance.get_run_record_by_id(context.run.run_id)
        return run_record.start_time if run_record else None
    except Exception as e:
        log.warning(f"Could not read run start time, using the asset budget only: {e}")
        return None


def _qos_deadlines(context: dg.AssetExecutionContext, config: ZoomQosSyncConfig,
                   now: float, log) -> tuple[float, float]:
    """(soft, hard) epoch deadlines for the QoS loop.

    soft: no new meeting starts after it. It is the earlier of the asset's own
    budget and the job's max_runtime (from the run start) less a margin.
    hard: a meeting still paging after it is cut off.
    """
    budget = config.time_budget_seconds or QOS_DEFAULT_TIME_BUDGET_SECONDS
    soft = now + budget
    run_start = _run_start_epoch(context, log)
    if run_start:
        soft = min(soft, run_start + ZOOM_JOB_MAX_RUNTIME_SECONDS - QOS_RUN_SAFETY_MARGIN_SECONDS)
    hard = soft + QOS_RUN_SAFETY_MARGIN_SECONDS - QOS_HARD_STOP_MARGIN_SECONDS
    return soft, hard


def _is_settled(end_time, run_ts: datetime) -> bool:
    if end_time is None:
        return False
    if isinstance(end_time, str):
        end_time = datetime.fromisoformat(end_time.replace("Z", "+00:00"))
    if end_time.tzinfo is None:
        end_time = end_time.replace(tzinfo=timezone.utc)
    return end_time < run_ts - QOS_SETTLE_AFTER


def _client_error_status(e: Exception) -> Optional[int]:
    """HTTP status for a 4xx Zoom response (bad or inaccessible meeting), else None."""
    response = getattr(e, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int) and 400 <= status < 500:
        return status
    return None


@dg.asset(
    compute_kind="zoom_api",
    group_name="zoom",
    deps=[zoom_meetings],
    description="Zoom per-participant quality of service metrics (bitrate, latency, jitter, packet loss)",
)
def zoom_meeting_participant_qos(
    context: dg.AssetExecutionContext,
    config: ZoomQosSyncConfig,
    zoom: ZoomResource,
) -> dg.MaterializeResult:
    log = context.log
    run_ts = datetime.now(timezone.utc)
    soft_deadline, hard_deadline = _qos_deadlines(context, config, _clock(), log)
    if config.start_date_override:
        start = datetime.fromisoformat(config.start_date_override).replace(tzinfo=timezone.utc)
        log.info(f"Using manual start_date override: {config.start_date_override}")
    else:
        start = run_ts - LOOKBACK

    conn = get_db_connection()
    try:
        ensure_table(conn, "meeting_participant_qos", """
            qos_id          TEXT PRIMARY KEY,
            meeting_uuid    TEXT NOT NULL,
            user_id         TEXT,
            user_name       TEXT,
            device          TEXT,
            ip_address      TEXT,
            location        TEXT,
            network_type    TEXT,
            data_center     TEXT,
            connection_type TEXT,
            join_time       TIMESTAMPTZ,
            leave_time      TIMESTAMPTZ,
            qos_data        JSONB,
            raw             JSONB,
            _synced_at      TIMESTAMPTZ DEFAULT NOW()
        """, [
            f"CREATE INDEX IF NOT EXISTS idx_zoom_qos_mtg ON {SCHEMA_NAME}.meeting_participant_qos (meeting_uuid)",
        ])
        _ensure_qos_sync_state_table(conn)
    finally:
        conn.close()

    pending = _get_pending_qos_meetings(start)
    log.info(
        f"Fetching QoS for {len(pending)} meetings without a checkpoint since {start.date()}, "
        f"newest first; no new meeting after {datetime.fromtimestamp(soft_deadline, timezone.utc).isoformat()}"
    )

    batch: List[tuple] = []
    checkpoints: List[tuple] = []
    total = 0
    errors = 0
    processed = 0
    checkpointed = 0
    out_of_time = False

    def _flush() -> int:
        nonlocal batch, checkpoints, total, checkpointed
        if not batch and not checkpoints:
            return 0
        rows, marks = batch, checkpoints
        conn = get_db_connection()
        try:
            # Rows first, then checkpoints: a crash between the two only costs
            # a re-fetch, never a checkpoint for rows that were not saved.
            upsert_rows(conn, "meeting_participant_qos", QOS_COLUMNS, rows,
                        "qos_id", [c for c in QOS_COLUMNS if c != "qos_id"],
                        QOS_VALUE_TEMPLATE)
            _save_qos_checkpoints(conn, marks)
        finally:
            conn.close()
        batch, checkpoints = [], []
        total += len(rows)
        checkpointed += len(marks)
        return len(rows)

    with flush_partial_on_abort(_flush, log, "QoS records"):
        for uuid, end_time in pending:
            if _clock() >= soft_deadline:
                out_of_time = True
                break
            meeting_rows: List[tuple] = []
            status: Optional[str] = "ok"
            cut_off = False
            try:
                for p in zoom.fetch_meeting_participant_qos(meeting_id=uuid, log=log):
                    meeting_rows.append(_qos_row(p, uuid, run_ts))
                    if _clock() >= hard_deadline:
                        cut_off = True
                        break
            except ZoomFatalError:
                raise
            except Exception as e:
                errors += 1
                if errors <= 5:
                    log.warning(f"Failed to fetch QoS for {uuid}: {e}")
                # A 4xx (for example "Can not access webinar info") will not
                # change on retry, so checkpoint it. Other errors retry next run.
                http_status = _client_error_status(e)
                status = f"http_{http_status}" if http_status else None

            # Rows from a meeting cut off by the hard stop are kept (upserts
            # are keyed), but the meeting is not checkpointed.
            batch.extend(meeting_rows)
            if cut_off:
                out_of_time = True
                break
            processed += 1
            if status and _is_settled(end_time, run_ts):
                checkpoints.append((uuid, status, len(meeting_rows), run_ts))

            if len(batch) >= BATCH_SIZE or len(checkpoints) >= QOS_CHECKPOINT_EVERY_MEETINGS:
                _flush()

            if processed % 50 == 0:
                log.info(f"Processed {processed}/{len(pending)} meetings, {total + len(batch)} QoS records")
        _flush()

    remaining = len(pending) - processed
    if out_of_time:
        log.info(
            f"Time budget reached after {processed}/{len(pending)} meetings; "
            f"{remaining} remain for the next run"
        )
    log.info(f"Sync complete: {total} QoS records, {checkpointed} meetings checkpointed ({errors} errors)")

    return dg.MaterializeResult(metadata={
        "qos_records_synced": dg.MetadataValue.int(total),
        "meetings_processed": dg.MetadataValue.int(processed),
        "meetings_checkpointed": dg.MetadataValue.int(checkpointed),
        "meetings_pending_at_start": dg.MetadataValue.int(len(pending)),
        "meetings_remaining": dg.MetadataValue.int(remaining),
        "stopped_at_time_budget": dg.MetadataValue.bool(out_of_time),
        "errors": dg.MetadataValue.int(errors),
    })


# ── meeting sharing ──

SHARING_COLUMNS = [
    "sharing_id", "meeting_uuid", "user_id", "user_name", "details", "raw", "_synced_at",
]


def _sharing_row(p: dict, meeting_uuid: str, run_ts: datetime) -> tuple:
    sid = hashlib.sha256(f"{meeting_uuid}:{json.dumps(p, sort_keys=True, default=str)}".encode()).hexdigest()[:24]
    return (
        sid,
        meeting_uuid,
        p.get("id"),
        p.get("user_name"),
        clean_json(p.get("details")),
        clean_json(p),
        run_ts,
    )


@dg.asset(
    compute_kind="zoom_api",
    group_name="zoom",
    deps=[zoom_meetings],
    description="Zoom meeting screen sharing / recording activity per participant",
)
def zoom_meeting_sharing(
    context: dg.AssetExecutionContext,
    config: ZoomMeetingSyncConfig,
    zoom: ZoomResource,
) -> dg.MaterializeResult:
    log = context.log
    run_ts = datetime.now(timezone.utc)
    start = _resolve_start(context, config, log)

    conn = get_db_connection()
    try:
        ensure_table(conn, "meeting_sharing", """
            sharing_id      TEXT PRIMARY KEY,
            meeting_uuid    TEXT NOT NULL,
            user_id         TEXT,
            user_name       TEXT,
            details         JSONB,
            raw             JSONB,
            _synced_at      TIMESTAMPTZ DEFAULT NOW()
        """, [
            f"CREATE INDEX IF NOT EXISTS idx_zoom_sharing_mtg ON {SCHEMA_NAME}.meeting_sharing (meeting_uuid)",
        ])
    finally:
        conn.close()

    meeting_uuids = _get_meeting_uuids_since(start)
    log.info(f"Fetching sharing data for {len(meeting_uuids)} meetings")

    batch: List[tuple] = []
    total = 0
    errors = 0

    for i, uuid in enumerate(meeting_uuids):
        try:
            for p in zoom.fetch_meeting_sharing(meeting_id=uuid, log=log):
                batch.append(_sharing_row(p, uuid, run_ts))
        except ZoomFatalError:
            raise
        except Exception as e:
            errors += 1
            if errors <= 5:
                log.warning(f"Failed to fetch sharing for {uuid}: {e}")

        if len(batch) >= BATCH_SIZE:
            conn = get_db_connection()
            try:
                upsert_rows(conn, "meeting_sharing", SHARING_COLUMNS, batch,
                            "sharing_id", [c for c in SHARING_COLUMNS if c != "sharing_id"],
                            "(%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s)")
            finally:
                conn.close()
            total += len(batch)
            batch = []

    if batch:
        conn = get_db_connection()
        try:
            upsert_rows(conn, "meeting_sharing", SHARING_COLUMNS, batch,
                        "sharing_id", [c for c in SHARING_COLUMNS if c != "sharing_id"],
                        "(%s, %s, %s, %s, %s::jsonb, %s::jsonb, %s)")
        finally:
            conn.close()
        total += len(batch)

    log.info(f"Sync complete: {total} sharing records ({errors} errors)")

    return dg.MaterializeResult(metadata={
        "sharing_records_synced": dg.MetadataValue.int(total),
        "meetings_processed": dg.MetadataValue.int(len(meeting_uuids)),
        "errors": dg.MetadataValue.int(errors),
    })


# ── polls ──

POLL_COLUMNS = [
    "poll_id", "meeting_uuid", "email", "name",
    "question_title", "answer", "raw", "_synced_at",
]


@dg.asset(
    compute_kind="zoom_api",
    group_name="zoom",
    deps=[zoom_meetings],
    description="Zoom meeting poll responses",
)
def zoom_meeting_polls(
    context: dg.AssetExecutionContext,
    config: ZoomMeetingSyncConfig,
    zoom: ZoomResource,
) -> dg.MaterializeResult:
    log = context.log
    run_ts = datetime.now(timezone.utc)
    start = _resolve_start(context, config, log)

    conn = get_db_connection()
    try:
        ensure_table(conn, "meeting_polls", """
            poll_id         TEXT PRIMARY KEY,
            meeting_uuid    TEXT NOT NULL,
            email           TEXT,
            name            TEXT,
            question_title  TEXT,
            answer          TEXT,
            raw             JSONB,
            _synced_at      TIMESTAMPTZ DEFAULT NOW()
        """, [
            f"CREATE INDEX IF NOT EXISTS idx_zoom_polls_mtg ON {SCHEMA_NAME}.meeting_polls (meeting_uuid)",
        ])
    finally:
        conn.close()

    meeting_uuids = _get_meeting_uuids_since(start)
    log.info(f"Fetching polls for {len(meeting_uuids)} meetings")

    batch: List[tuple] = []
    total = 0
    errors = 0

    for i, uuid in enumerate(meeting_uuids):
        try:
            questions = zoom.fetch_meeting_polls(meeting_id=uuid, log=log)
            for q in questions:
                for detail in q.get("question_details", []):
                    # polling_id + date_time distinguish separate launches of the
                    # same poll; without them a relaunch re-hashes to the same key.
                    # Anonymous polls report email="" and name="" for every
                    # respondent, so two anonymous people picking the same option
                    # still tie -- upsert_rows dedupes that (last-write-wins), which
                    # is correct here because the rows are genuinely identical.
                    pid = hashlib.sha256(
                        f"{uuid}:{q.get('email', '')}:{q.get('name', '')}"
                        f":{detail.get('polling_id', '')}:{detail.get('date_time', '')}"
                        f":{detail.get('question', '')}:{detail.get('answer', '')}".encode()
                    ).hexdigest()[:24]
                    batch.append((
                        pid, uuid,
                        q.get("email"), q.get("name"),
                        detail.get("question"), detail.get("answer"),
                        clean_json(q), run_ts,
                    ))
        except ZoomFatalError:
            raise
        except Exception as e:
            errors += 1
            if errors <= 5:
                log.warning(f"Failed to fetch polls for {uuid}: {e}")

        if len(batch) >= BATCH_SIZE:
            conn = get_db_connection()
            try:
                upsert_rows(conn, "meeting_polls", POLL_COLUMNS, batch,
                            "poll_id", [c for c in POLL_COLUMNS if c != "poll_id"],
                            "(%s, %s, %s, %s, %s, %s, %s::jsonb, %s)")
            finally:
                conn.close()
            total += len(batch)
            batch = []

    if batch:
        conn = get_db_connection()
        try:
            upsert_rows(conn, "meeting_polls", POLL_COLUMNS, batch,
                        "poll_id", [c for c in POLL_COLUMNS if c != "poll_id"],
                        "(%s, %s, %s, %s, %s, %s, %s::jsonb, %s)")
        finally:
            conn.close()
        total += len(batch)

    log.info(f"Sync complete: {total} poll responses ({errors} errors)")

    return dg.MaterializeResult(metadata={
        "poll_responses_synced": dg.MetadataValue.int(total),
        "meetings_processed": dg.MetadataValue.int(len(meeting_uuids)),
        "errors": dg.MetadataValue.int(errors),
    })


# ── Q&A ──

QA_COLUMNS = [
    "qa_id", "meeting_uuid", "question", "asker_name", "asker_email",
    "answer", "answerer_name", "raw", "_synced_at",
]


@dg.asset(
    compute_kind="zoom_api",
    group_name="zoom",
    deps=[zoom_meetings],
    description="Zoom meeting Q&A data",
)
def zoom_meeting_qa(
    context: dg.AssetExecutionContext,
    config: ZoomMeetingSyncConfig,
    zoom: ZoomResource,
) -> dg.MaterializeResult:
    log = context.log
    run_ts = datetime.now(timezone.utc)
    start = _resolve_start(context, config, log)

    conn = get_db_connection()
    try:
        ensure_table(conn, "meeting_qa", """
            qa_id           TEXT PRIMARY KEY,
            meeting_uuid    TEXT NOT NULL,
            question        TEXT,
            asker_name      TEXT,
            asker_email     TEXT,
            answer          TEXT,
            answerer_name   TEXT,
            raw             JSONB,
            _synced_at      TIMESTAMPTZ DEFAULT NOW()
        """, [
            f"CREATE INDEX IF NOT EXISTS idx_zoom_qa_mtg ON {SCHEMA_NAME}.meeting_qa (meeting_uuid)",
        ])
    finally:
        conn.close()

    meeting_uuids = _get_meeting_uuids_since(start)
    log.info(f"Fetching Q&A for {len(meeting_uuids)} meetings")

    batch: List[tuple] = []
    total = 0
    errors = 0

    for i, uuid in enumerate(meeting_uuids):
        try:
            questions = zoom.fetch_meeting_qa(meeting_id=uuid, log=log)
            # Payload shape (verified against stored raw):
            #   {name, email, user_id, question_details: [
            #       {question, answer, question_id, create_time, question_status,
            #        answer_details: [{name, email, user_id, content, type, create_time}]}]}
            # The previous parser read q["answer_list"] and q["question"], neither of
            # which exists, so it always took the else-branch: every question/answer
            # column landed NULL and the key collapsed to sha256(uuid::email). Since
            # anonymous askers all report email="anonymous", every anonymous question
            # in a meeting shared one key and the upsert aborted.
            for q in questions:
                asker_name = q.get("name")
                asker_email = q.get("email")
                for detail in q.get("question_details", []):
                    question_id = detail.get("question_id", "")
                    question_text = detail.get("question")
                    answer_details = detail.get("answer_details") or []
                    if answer_details:
                        for a in answer_details:
                            # question_id is a Zoom-assigned UUID; pairing it with the
                            # answerer and their answer timestamp keeps multiple
                            # answers to one question distinct.
                            aid = hashlib.sha256(
                                f"{uuid}:{question_id}:{a.get('user_id', '')}"
                                f":{a.get('create_time', '')}".encode()
                            ).hexdigest()[:24]
                            batch.append((
                                aid, uuid,
                                question_text, asker_name, asker_email,
                                a.get("content"), a.get("name"),
                                clean_json(q), run_ts,
                            ))
                    else:
                        # Unanswered question, or answered live with no answer record.
                        qid = hashlib.sha256(
                            f"{uuid}:{question_id}".encode()
                        ).hexdigest()[:24]
                        batch.append((
                            qid, uuid,
                            question_text, asker_name, asker_email,
                            detail.get("answer"), None,
                            clean_json(q), run_ts,
                        ))
        except ZoomFatalError:
            raise
        except Exception as e:
            errors += 1
            if errors <= 5:
                log.warning(f"Failed to fetch Q&A for {uuid}: {e}")

        if len(batch) >= BATCH_SIZE:
            conn = get_db_connection()
            try:
                upsert_rows(conn, "meeting_qa", QA_COLUMNS, batch,
                            "qa_id", [c for c in QA_COLUMNS if c != "qa_id"],
                            "(%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s)")
            finally:
                conn.close()
            total += len(batch)
            batch = []

    if batch:
        conn = get_db_connection()
        try:
            upsert_rows(conn, "meeting_qa", QA_COLUMNS, batch,
                        "qa_id", [c for c in QA_COLUMNS if c != "qa_id"],
                        "(%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s)")
        finally:
            conn.close()
        total += len(batch)

    log.info(f"Sync complete: {total} Q&A entries ({errors} errors)")

    return dg.MaterializeResult(metadata={
        "qa_entries_synced": dg.MetadataValue.int(total),
        "meetings_processed": dg.MetadataValue.int(len(meeting_uuids)),
        "errors": dg.MetadataValue.int(errors),
    })


# ── shared helper: get meeting UUIDs from warehouse ──

def _get_meeting_uuids_since(start: datetime) -> List[str]:
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT uuid FROM {SCHEMA_NAME}.meetings WHERE start_time >= %s ORDER BY start_time",
                (start,),
            )
            return [row[0] for row in cur.fetchall()]
    finally:
        conn.close()
