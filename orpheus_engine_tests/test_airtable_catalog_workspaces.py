"""``ops.airtable_catalog_bases.workspace_id``: filled from the Enterprise workspace
listing, kept current when a base moves, and compared with the permission records.

Synthetic ids only; real Postgres from ``orpheus_engine_tests/local_postgres.py``.
"""

from __future__ import annotations

import time
from typing import Any

import psycopg2

from orpheus_engine.defs.airtable_sync import (
    apply_base_workspaces,
    ensure_catalog_schema,
    sync_airtable_catalog,
    workspace_agreement_with_permissions,
)
from orpheus_engine.defs.airtable_sync.schema_history import EVENT_TYPE_CHECK
from orpheus_engine.permission_grants import ensure_permission_schema
from orpheus_engine_tests.test_airtable_sync import FakePatClient, _n, _q, _wh
from orpheus_engine_tests.test_orchard_sync import ephemeral_pg  # noqa: F401  (pytest fixture)

WS_A = "wspSynthWorkA001"
WS_B = "wspSynthWorkB001"
WS_Z = "wspSynthWorkZ001"  # sorts after WS_A, so MAX(workspace_id) would pick it
BASE_READ = "appSynthReadable1"
BASE_READ2 = "appSynthReadable2"
BASE_GAP = "appSynthGapBase01"
BASE_AUDIT = "appSynthAuditOnly"
BASE_OUTSIDE = "appSynthOutside01"  # readable, in no Enterprise workspace and no audit event
ACCOUNT = "entSynthAccount1"


def _one_table(tid: str) -> list[dict[str, Any]]:
    return [{"id": tid, "name": "Rows", "fields": [{"id": "fldV", "name": "V", "type": "singleLineText"}]}]


class FakeEnterprise:
    def __init__(self, workspaces: dict[str, list[str]]):
        self.workspaces = workspaces

    def get_enterprise_account(self, _account_id):
        return {"workspaceIds": sorted(self.workspaces)}

    def get_workspace(self, ws_id):
        return {"id": ws_id, "baseIds": list(self.workspaces.get(ws_id, []))}


def _ws(conn) -> dict[str, str | None]:
    return dict(_q(conn, "SELECT base_id, workspace_id FROM ops.airtable_catalog_bases"))


def _sync(client, conn, enterprise):
    report = sync_airtable_catalog(client, conn, enterprise_client=enterprise, enterprise_account_id=ACCOUNT)
    time.sleep(0.01)
    return report


def test_enterprise_listing_fills_and_tracks_moves_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog_ws_moves"))
    client = FakePatClient({BASE_READ: _one_table("tblSynthRead0001"), BASE_OUTSIDE: _one_table("tblSynthOut00001")})

    # Before the change: runs without the Enterprise API leave readable bases with no workspace.
    sync_airtable_catalog(client, conn)
    assert _ws(conn) == {BASE_READ: None, BASE_OUTSIDE: None}

    # Backfill: the listing fills the existing row (no event) and the new readable base
    # is added with its workspace on its base_added event; the unreadable one too.
    client.bases[BASE_READ2] = _one_table("tblSynthRead0002")
    enterprise = FakeEnterprise({WS_A: [BASE_READ, BASE_GAP], WS_B: [BASE_READ2]})
    report = _sync(client, conn, enterprise)
    assert report.status == "ok"
    assert report.workspace_ids_filled == 1 and report.bases_moved == 0
    assert _ws(conn) == {BASE_READ: WS_A, BASE_READ2: WS_B, BASE_GAP: WS_A, BASE_OUTSIDE: None}
    assert _q(conn, "SELECT after_json->>'workspace_id' FROM ops.airtable_catalog_events "
                    "WHERE base_id = %s AND event_type = 'base_added'", (BASE_READ2,)) == [(WS_B,)]
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_events WHERE event_type = 'base_moved'") == 0

    # A readable and an unreadable base move: each gets one base_moved event.
    enterprise.workspaces = {WS_A: [], WS_B: [BASE_READ2, BASE_READ, BASE_GAP]}
    report = _sync(client, conn, enterprise)
    assert report.bases_moved == 2 and report.workspace_ids_filled == 0
    assert _ws(conn) == {BASE_READ: WS_B, BASE_READ2: WS_B, BASE_GAP: WS_B, BASE_OUTSIDE: None}
    moves = _q(conn, "SELECT base_id, before_json->>'workspace_id', after_json->>'workspace_id' "
                     "FROM ops.airtable_catalog_events WHERE event_type = 'base_moved' ORDER BY base_id")
    assert moves == [(BASE_GAP, WS_A, WS_B), (BASE_READ, WS_A, WS_B)]

    # Steady state: nothing to change, no more events.
    report = _sync(client, conn, enterprise)
    assert report.bases_moved == 0 and report.workspace_ids_filled == 0
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_events WHERE event_type = 'base_moved'") == 2

    # A targeted run does not read the Enterprise API and changes no workspace.
    enterprise.workspaces = {WS_A: [BASE_READ], WS_B: [BASE_READ2, BASE_GAP]}
    sync_airtable_catalog(client, conn, enterprise_client=enterprise, enterprise_account_id=ACCOUNT,
                          base_ids=[BASE_READ])
    assert _ws(conn)[BASE_READ] == WS_B
    conn.close()


def test_latest_audit_workspace_and_listing_precedence_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog_ws_audit"))
    client = FakePatClient({BASE_READ: _one_table("tblSynthRead0001")})
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA base_airtable_audit_logs")
        cur.execute("CREATE TABLE base_airtable_audit_logs.events (event_id TEXT PRIMARY KEY, timestamp TIMESTAMPTZ, "
                    "action TEXT, workspace_id TEXT, base_id TEXT)")
        cur.execute(
            "INSERT INTO base_airtable_audit_logs.events VALUES "
            # The audit-only base moved from WS_Z to WS_A: the latest event wins, not MAX().
            "('e1', NOW() - interval '3 days', 'viewBase', %s, %s), "
            "('e2', NOW() - interval '1 day', 'moveBase', %s, %s), "
            "('e3', NOW() - interval '1 hour', 'viewBase', NULL, %s), "
            # The audit log has a stale workspace for a listed base: the listing wins.
            "('e4', NOW() - interval '1 hour', 'viewBase', %s, %s)",
            (WS_Z, BASE_AUDIT, WS_A, BASE_AUDIT, BASE_AUDIT, WS_Z, BASE_READ),
        )
    conn.commit()
    report = _sync(client, conn, FakeEnterprise({WS_A: [BASE_READ]}))
    assert report.status == "ok"
    assert _ws(conn) == {BASE_READ: WS_A, BASE_AUDIT: WS_A}
    conn.close()


def test_apply_base_workspaces_keeps_unknown_bases_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog_ws_apply"))
    ensure_catalog_schema(conn)
    with conn.cursor() as cur:
        cur.execute("INSERT INTO ops.airtable_catalog_bases (base_id, workspace_id, first_seen_at, last_seen_at) "
                    "VALUES (%s, %s, NOW(), NOW()), (%s, NULL, NOW(), NOW())", (BASE_READ, WS_A, BASE_READ2))
    conn.commit()
    run = "00000000-0000-0000-0000-0000000000a1"
    # None and missing bases keep what they have; unknown base ids are ignored.
    out = apply_base_workspaces(conn, {BASE_READ: None, "appSynthNotInCat": WS_B}, sync_run_id=run)
    assert out == {"filled": 0, "moved": 0}
    assert _ws(conn) == {BASE_READ: WS_A, BASE_READ2: None}
    assert apply_base_workspaces(conn, {BASE_READ2: WS_B, BASE_READ: WS_A}, sync_run_id=run) == {"filled": 1, "moved": 0}
    assert _ws(conn) == {BASE_READ: WS_A, BASE_READ2: WS_B}
    conn.close()


def test_event_type_check_is_widened_on_older_tables_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog_ws_migrate"))
    ensure_catalog_schema(conn)
    # Recreate the CHECK as it was before base_moved existed.
    with conn.cursor() as cur:
        cur.execute(f"ALTER TABLE ops.airtable_catalog_events DROP CONSTRAINT {EVENT_TYPE_CHECK}")
        cur.execute(f"ALTER TABLE ops.airtable_catalog_events ADD CONSTRAINT {EVENT_TYPE_CHECK} "
                    "CHECK (event_type IN ('base_added', 'pat_access_missing'))")
        cur.execute("INSERT INTO ops.airtable_catalog_bases (base_id, workspace_id, first_seen_at, last_seen_at) "
                    "VALUES (%s, %s, NOW(), NOW())", (BASE_READ, WS_A))
    conn.commit()
    ensure_catalog_schema(conn)
    run = "00000000-0000-0000-0000-0000000000a2"
    assert apply_base_workspaces(conn, {BASE_READ: WS_B}, sync_run_id=run) == {"filled": 0, "moved": 1}
    assert _n(conn, "SELECT COUNT(*) FROM ops.airtable_catalog_events WHERE event_type = 'base_moved'") == 1
    conn.close()


def _grant(cur, principal: str, base_id: str, org_id: str | None) -> None:
    cur.execute(
        "INSERT INTO ops.permission_grants (source_system, principal_email, resource_type, resource_id, org_id, "
        "role, grant_source, first_seen_at, last_seen_at) VALUES ('airtable', %s, 'base', %s, %s, 'read', "
        "'workspace_collaborator', NOW(), NOW())",
        (principal, base_id, org_id),
    )


def test_workspace_agreement_with_permission_records_real_postgres(ephemeral_pg):  # noqa: F811
    conn = psycopg2.connect(_wh(ephemeral_pg, "at_catalog_ws_agree"))
    ensure_catalog_schema(conn)
    assert workspace_agreement_with_permissions(conn) is None  # no permission tables yet
    ensure_permission_schema(conn)
    client = FakePatClient({BASE_READ: _one_table("tblSynthRead0001"), BASE_READ2: _one_table("tblSynthRead0002")})
    enterprise = FakeEnterprise({WS_A: [BASE_READ, BASE_GAP], WS_B: [BASE_READ2]})
    with conn.cursor() as cur:
        _grant(cur, "one@example.test", BASE_READ, WS_A)
        _grant(cur, "two@example.test", BASE_READ, WS_A)
        _grant(cur, "one@example.test", BASE_READ2, WS_B)
        _grant(cur, "one@example.test", BASE_GAP, WS_A)
        _grant(cur, "one@example.test", "appSynthNotInCat", WS_A)  # not in the catalog: not compared
    conn.commit()
    report = _sync(client, conn, enterprise)
    assert report.workspace_agreement == {
        "compared": 3, "agree": 3, "disagree": 0, "catalog_missing": 0, "permissions_ambiguous": 0,
        "disagreeing_base_ids": [],
    }

    # BASE_READ2 moves; the permission sync has not run since, so it disagrees until it does.
    enterprise.workspaces = {WS_A: [BASE_READ, BASE_GAP, BASE_READ2], WS_B: []}
    report = _sync(client, conn, enterprise)
    assert report.bases_moved == 1
    assert report.workspace_agreement["disagree"] == 1
    assert report.workspace_agreement["disagreeing_base_ids"] == [BASE_READ2]
    with conn.cursor() as cur:
        cur.execute("UPDATE ops.permission_grants SET org_id = %s WHERE resource_id = %s", (WS_A, BASE_READ2))
        # Grants that name two workspaces for one base are counted apart.
        _grant(cur, "two@example.test", BASE_GAP, WS_B)
    conn.commit()
    agreement = workspace_agreement_with_permissions(conn)
    assert (agreement.agree, agreement.disagree, agreement.permissions_ambiguous) == (2, 0, 1)
    conn.close()
