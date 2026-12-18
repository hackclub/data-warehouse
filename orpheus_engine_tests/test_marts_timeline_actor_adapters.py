"""Actor adapters on a throwaway Postgres: Macondo grant creators and Terra resubmitters.

``macondo_project_grants`` gives grant_created the actor of the grant's one
enqueue or reissue audit row, never the ship owner Macondo records when it
cannot map Ari's reviewer. ``terra_review_decisions`` gives a reviewer-less
``system`` ``resubmit`` decision the shipment's maker, and leaves every other
reviewer-less decision NULL. A reader who may read the source but not the
audit log or the shipments still gets every event, with that actor NULL.
Every reader connects as its own login. Only synthetic rows and example.com
addresses.
"""

from __future__ import annotations

from contextlib import closing

import psycopg2
import pytest

from orpheus_engine.timeline import adapters, compiler, manage, spec
from orpheus_engine_tests import local_postgres
from scripts import provision_warehouse_ops_login as provision
from scripts.provision_warehouse_reader import _scram_sha256_verifier
from warehouse_ops.schema import OPS_ROLE, QUERY_ROLE

RUN_REF = "runs/2026-12-17-timeline-actor-adapters-test.md@abc1234"
EVENTS = compiler.VIEW

M1 = "11111111-1111-4111-8111-111111111111"  # Terra maker
M2 = "22222222-2222-4222-8222-222222222222"  # Terra maker without an address
RV = "44444444-4444-4444-8444-444444444444"  # Terra reviewer
S1 = "aaaaaaaa-0000-4000-8000-000000000001"
S2 = "aaaaaaaa-0000-4000-8000-000000000002"
S3 = "aaaaaaaa-0000-4000-8000-000000000003"  # multi-round Telescreen shipment
S4 = "aaaaaaaa-0000-4000-8000-000000000004"  # Telescreen edge-case shipment
S5 = "aaaaaaaa-0000-4000-8000-000000000005"  # Telescreen ambiguous shipment
S9 = "aaaaaaaa-0000-4000-8000-000000000009"  # no shipment row
D = {n: f"dddddddd-0000-4000-8000-0000000000{n:02d}" for n in range(1, 20)}
EV_TERRA = "eeeeeeee-0000-4000-8000-000000000001"
EV_OTHER = "eeeeeeee-0000-4000-8000-000000000002"
P = {n: f"pppppppp-0000-4000-8000-0000000000{n:02d}".replace("p", "b") for n in range(1, 13)}

# Phantom synthetic IDs (UUIDs and Slack IDs, never real people).
PU_DIRECT = "55555555-5555-4555-8555-555555555551"
PU_ERASED = "55555555-5555-4555-8555-555555555552"
PSUB = "bbbbbbbb-0000-4000-8000-000000000001"
PT = {n: f"cccccccc-0000-4000-8000-0000000000{n:02d}" for n in range(1, 15)}

MIRRORS_SQL = f"""
CREATE SCHEMA base_orchard_macondo;
CREATE TABLE base_orchard_macondo.users(id text, email text, created_at timestamp);
CREATE TABLE base_orchard_macondo.ships(id int, user_id text, created_at timestamp);
CREATE TABLE base_orchard_macondo.project_grants(
    id int, project_id int, ship_id int, user_id text, sent_by_user_id text, sent_at timestamp,
    cancelled_by_user_id text, cancelled_at timestamp, created_at timestamp
);
CREATE TABLE base_orchard_macondo.audit_logs(
    id int, actor_id text, action text, entity_type text, entity_id text, created_at timestamp
);
INSERT INTO base_orchard_macondo.users VALUES
    ('maker', 'maker@example.com', '2026-01-01'), ('rev', ' Rev@Example.com ', '2026-01-01'),
    ('admin', 'admin@example.com', '2026-01-01'), ('other', 'other@example.com', '2026-01-01');
INSERT INTO base_orchard_macondo.ships VALUES
    (10, 'maker', '2026-01-02'), (11, 'maker', '2026-01-02');
INSERT INTO base_orchard_macondo.project_grants VALUES
    (1, 100, 10, 'maker', 'admin', '2026-01-05', NULL, NULL, '2026-01-03'),
    (2, 100, 10, 'maker', NULL, NULL, NULL, NULL, '2026-01-03'),
    (3, 100, 10, 'maker', NULL, NULL, NULL, NULL, '2026-01-04'),
    (4, 100, 10, 'maker', NULL, NULL, NULL, NULL, '2026-01-04'),
    (5, 100, 10, 'maker', NULL, NULL, 'admin', '2026-01-06', '2026-01-04'),
    (6, 100, 11, 'other', NULL, NULL, NULL, NULL, '2026-01-04'),
    (7, 100, NULL, 'maker', NULL, NULL, NULL, NULL, '2026-01-04');
INSERT INTO base_orchard_macondo.audit_logs VALUES
    (1, 'rev', 'enqueue_project_grant', 'project_grant', '1', '2026-01-03'),
    (2, 'admin', 'send_project_grant', 'project_grant', '1', '2026-01-05'),
    -- Ari's reviewer mapped to no Macondo user: the audit row names the ship's owner.
    (3, 'maker', 'enqueue_project_grant', 'project_grant', '2', '2026-01-03'),
    (4, 'admin', 'reissue_project_grant', 'project_grant', '3', '2026-01-04'),
    (5, 'rev', 'enqueue_project_grant', 'project_grant', '4', '2026-01-04'),
    (6, 'admin', 'enqueue_project_grant', 'project_grant', '4', '2026-01-04'),
    (7, 'admin', 'cancel_project_grant', 'project_grant', '5', '2026-01-06'),
    (8, 'rev', 'enqueue_project_grant', 'ship', '5', '2026-01-04'),
    -- The recipient differs from the ship's owner, who is still the fallback.
    (9, 'maker', 'enqueue_project_grant', 'project_grant', '6', '2026-01-04'),
    (10, 'rev', 'enqueue_project_grant', 'project_grant', '7', '2026-01-04');

CREATE SCHEMA base_orchard_terra;
CREATE TABLE base_orchard_terra.users(id uuid, email varchar(200), created_at timestamp);
CREATE TABLE base_orchard_terra.ysws_shipments(id uuid, user_id uuid, robert_project_id uuid, submitted_at timestamp);
CREATE TABLE base_orchard_terra.review_decisions(
    id uuid, shipment_id uuid, reviewer_id uuid, queue varchar(40), decision varchar(40),
    source varchar(40), trust_score integer, external_reviewer varchar(200), created_at timestamp
);
INSERT INTO base_orchard_terra.users VALUES
    ('{M1}', 'Maker@Example.com', '2026-01-01'), ('{M2}', NULL, '2026-01-01'),
    ('{RV}', 'reviewer@example.com', '2026-01-01');
INSERT INTO base_orchard_terra.ysws_shipments VALUES
    ('{S1}', '{M1}', '{P[1]}', '2026-01-02'),
    ('{S2}', '{M2}', '{P[2]}', '2026-01-02'),
    ('{S3}', '{M1}', '{P[4]}', '2026-01-02'),
    ('{S4}', '{M1}', '{P[5]}', '2026-01-02'),
    ('{S5}', '{M1}', '{P[11]}', '2026-01-02');
INSERT INTO base_orchard_terra.review_decisions VALUES
    ('{D[1]}', '{S1}', '{RV}', 'review', 'changes', 'terra', NULL, NULL, '2026-01-03 00:00:00'),
    ('{D[2]}', '{S1}', NULL, 'system', 'resubmit', 'terra', NULL, NULL, '2026-01-04 00:00:00'),
    ('{D[3]}', '{S1}', NULL, 'system', 'changes_expired', 'terra', NULL, NULL, '2026-01-05 00:00:00'),
    ('{D[4]}', '{S1}', NULL, 'system', 'resubmit', 'telescreen', NULL, NULL, '2026-01-06 00:00:00'),
    ('{D[5]}', '{S1}', NULL, 'review', 'resubmit', 'terra', NULL, NULL, '2026-01-07 00:00:00'),
    ('{D[6]}', '{S2}', NULL, 'system', 'resubmit', NULL, NULL, NULL, '2026-01-08 00:00:00'),
    ('{D[7]}', '{S9}', NULL, 'system', 'resubmit', 'terra', NULL, NULL, '2026-01-09 00:00:00'),
    -- Telescreen current round: fraud_pass via outcome_at/outcome_by
    ('{D[8]}', '{S1}', NULL, 'fraud', 'fraud_pass', 'telescreen', 9, 'Reviewer One', '2026-01-10 12:00:30'),
    -- Telescreen current round: fraud_fail via reviewed_at/reviewed_by (no outcome_at, NULL external_reviewer)
    ('{D[9]}', '{S2}', NULL, 'fraud', 'fraud_fail', 'telescreen', 1, NULL, '2026-01-11 12:00:15'),
    -- Telescreen historical round :1 after robert_project_id moved to :2
    ('{D[10]}', '{S3}', NULL, 'fraud', 'fraud_pass', 'telescreen', 8, 'Round One', '2026-01-12 12:00:20'),
    -- Telescreen current round :2 on same shipment
    ('{D[11]}', '{S3}', NULL, 'fraud', 'fraud_pass', 'telescreen', 10, 'Round Two', '2026-01-15 12:00:20'),
    -- Later outcome (postdates decision by 1 hour): must stay NULL
    ('{D[12]}', '{S4}', NULL, 'fraud', 'fraud_pass', 'telescreen', 7, 'Later Rev', '2026-01-16 12:00:00'),
    -- Overwritten project row (project reviewed_at/outcome_at no longer matches webhook): must stay NULL
    ('{D[13]}', '{S4}', NULL, 'fraud', 'fraud_pass', 'telescreen', 6, 'Old Rev', '2026-01-17 12:00:10'),
    -- Conflicting reviewed_by vs outcome_by on same timestamp: must stay NULL
    ('{D[14]}', '{S4}', NULL, 'fraud', 'fraud_pass', 'telescreen', 5, 'Conflict Rev', '2026-01-18 12:00:10'),
    -- Mismatched external_reviewer: must stay NULL
    ('{D[15]}', '{S1}', NULL, 'fraud', 'fraud_pass', 'telescreen', 9, 'Wrong Name', '2026-01-10 12:00:30'),
    -- Mismatched trust_score: must stay NULL
    ('{D[16]}', '{S1}', NULL, 'fraud', 'fraud_pass', 'telescreen', 4, 'Reviewer One', '2026-01-10 12:00:30'),
    -- Non-email reviewed_by: must stay NULL
    ('{D[17]}', '{S4}', NULL, 'fraud', 'fraud_fail', 'telescreen', 2, 'Bot', '2026-01-19 12:00:10'),
    -- Ambiguous two matching webhooks with different emails: must stay NULL
    ('{D[18]}', '{S5}', NULL, 'fraud', 'fraud_pass', 'telescreen', 8, 'Dup Name', '2026-01-20 12:00:10'),
    -- Automated system holds: must stay NULL
    ('{D[19]}', '{S1}', NULL, 'system', 'send_admin', 'terra', NULL, NULL, '2026-01-21 00:00:00');

CREATE SCHEMA base_orchard_telescreen_db1;
CREATE TABLE base_orchard_telescreen_db1.ysws_events(id uuid, slug text);
CREATE TABLE base_orchard_telescreen_db1.ysws_projects(
    id uuid, event_id uuid, external_id text,
    reviewed_by text, reviewed_at timestamptz,
    outcome_by text, outcome_at timestamptz
);
CREATE TABLE base_orchard_telescreen_db1.ysws_webhook_deliveries(
    id uuid, event_id uuid, project_id uuid, kind text, status text, payload jsonb
);
INSERT INTO base_orchard_telescreen_db1.ysws_events VALUES
    ('{EV_TERRA}', 'terra'), ('{EV_OTHER}', 'other');
INSERT INTO base_orchard_telescreen_db1.ysws_projects VALUES
    ('{P[1]}', '{EV_TERRA}', '{S1}:1', 'ts-rev@example.com', '2026-01-10 12:00:00+00', ' TS-Rev@Example.com ', '2026-01-10 12:00:05.123456+00'),
    ('{P[2]}', '{EV_TERRA}', '{S2}:1', 'ts-fail@example.com', '2026-01-11 12:00:05.500123+00', NULL, NULL),
    ('{P[3]}', '{EV_TERRA}', '{S3}:1', 'ts-round1@example.com', '2026-01-12 12:00:00+00', 'ts-round1@example.com', '2026-01-12 12:00:02+00'),
    ('{P[4]}', '{EV_TERRA}', '{S3}:2', 'ts-round2@example.com', '2026-01-15 12:00:00+00', 'ts-round2@example.com', '2026-01-15 12:00:02+00'),
    ('{P[5]}', '{EV_TERRA}', '{S4}:1', 'ts-later@example.com', '2026-01-16 13:00:00+00', 'ts-later@example.com', '2026-01-16 13:00:00+00'),
    ('{P[6]}', '{EV_TERRA}', '{S4}:2', 'ts-new@example.com', '2026-01-17 15:00:00+00', 'ts-new@example.com', '2026-01-17 15:00:00+00'),
    ('{P[7]}', '{EV_TERRA}', '{S4}:3', 'ts-a@example.com', '2026-01-18 12:00:00+00', 'ts-b@example.com', '2026-01-18 12:00:00+00'),
    ('{P[8]}', '{EV_TERRA}', '{S4}:4', 'system-bot', '2026-01-19 12:00:00+00', NULL, NULL),
    -- Wrong event slug: must be ignored
    ('{P[9]}', '{EV_OTHER}', '{S4}:5', 'wrong-event@example.com', '2026-01-16 12:00:00+00', 'wrong-event@example.com', '2026-01-16 12:00:00+00'),
    -- Ambiguous two projects matching D[18] with different emails
    ('{P[10]}', '{EV_TERRA}', '{S5}:1', 'dup-a@example.com', '2026-01-20 12:00:00+00', 'dup-a@example.com', '2026-01-20 12:00:00+00'),
    ('{P[11]}', '{EV_TERRA}', '{S5}:2', 'dup-b@example.com', '2026-01-20 12:00:00+00', 'dup-b@example.com', '2026-01-20 12:00:00+00');
INSERT INTO base_orchard_telescreen_db1.ysws_webhook_deliveries VALUES
    ('{P[1]}', '{EV_TERRA}', '{P[1]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":9,"reviewerName":"Reviewer One","reviewedAt":"2026-01-10T12:00:05.123Z"}}}}'::jsonb),
    -- Invalid reviewedAt timestamp must be ignored safely without raising
    ('{P[1]}', '{EV_TERRA}', '{P[1]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":9,"reviewerName":"Reviewer One","reviewedAt":"not-a-timestamp"}}}}'::jsonb),
    ('{P[2]}', '{EV_TERRA}', '{P[2]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"rejected","trustScore":1,"reviewerName":"Fail Rev","reviewedAt":"2026-01-11T12:00:05.500Z"}}}}'::jsonb),
    ('{P[3]}', '{EV_TERRA}', '{P[3]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":8,"reviewerName":"Round One","reviewedAt":"2026-01-12T12:00:02.000Z"}}}}'::jsonb),
    ('{P[4]}', '{EV_TERRA}', '{P[4]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":10,"reviewerName":"Round Two","reviewedAt":"2026-01-15T12:00:02.000Z"}}}}'::jsonb),
    ('{P[5]}', '{EV_TERRA}', '{P[5]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":7,"reviewerName":"Later Rev","reviewedAt":"2026-01-16T13:00:00.000Z"}}}}'::jsonb),
    ('{P[6]}', '{EV_TERRA}', '{P[6]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":6,"reviewerName":"Old Rev","reviewedAt":"2026-01-17T12:00:00.000Z"}}}}'::jsonb),
    ('{P[7]}', '{EV_TERRA}', '{P[7]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":5,"reviewerName":"Conflict Rev","reviewedAt":"2026-01-18T12:00:00.000Z"}}}}'::jsonb),
    ('{P[8]}', '{EV_TERRA}', '{P[8]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"rejected","trustScore":2,"reviewerName":"Bot","reviewedAt":"2026-01-19T12:00:00.000Z"}}}}'::jsonb),
    ('{P[9]}', '{EV_OTHER}', '{P[9]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":7,"reviewerName":"Later Rev","reviewedAt":"2026-01-16T12:00:00.000Z"}}}}'::jsonb),
    ('{P[10]}', '{EV_TERRA}', '{P[10]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":8,"reviewerName":"Dup Name","reviewedAt":"2026-01-20T12:00:00.000Z"}}}}'::jsonb),
    ('{P[11]}', '{EV_TERRA}', '{P[11]}', 'outcome.set', 'delivered',
     '{{"outcome":{{"status":"approved","trustScore":8,"reviewerName":"Dup Name","reviewedAt":"2026-01-20T12:00:00.000Z"}}}}'::jsonb);

CREATE SCHEMA base_orchard_phantom;
CREATE TABLE base_orchard_phantom.users(id uuid, email text, created_at timestamptz);
CREATE TABLE base_orchard_phantom.submission_transitions(
    id uuid, submission_id uuid, to_state text, actor_id uuid, metadata jsonb, created_at timestamptz
);
CREATE SCHEMA base_orchard_ari;
CREATE TABLE base_orchard_ari."OutboundDelivery"(id text, "submissionId" text, event text, status text);
CREATE TABLE base_orchard_ari."Review"(id text, "submissionId" text, decision text, "reviewerId" text);
CREATE TABLE base_orchard_ari."User"(id text, email text, "slackId" text);

INSERT INTO base_orchard_phantom.users VALUES
    ('{PU_DIRECT}', ' Direct@Example.com ', '2026-01-01+00'),
    ('{PU_ERASED}', NULL, '2026-01-01+00');
INSERT INTO base_orchard_ari."User" VALUES
    ('ari-u1', ' Ari.Rev1@Example.com ', 'U000REV1'),
    ('ari-u2', 'ari.rev2@example.com', 'U000REV2'),
    ('ari-u3', '   ', 'U000REV3');
INSERT INTO base_orchard_ari."Review" VALUES
    ('rev-1', 'sub-legacy', 'approved', 'ari-u1'),
    ('rev-2', 'sub-explicit', 'changes', 'ari-u2'),
    ('rev-3', 'sub-rejected', 'rejected', 'ari-u1'),
    ('rev-4', 'sub-anon', 'approved', 'ari-u1'),
    ('rev-5', 'sub-failed-od', 'approved', 'ari-u1'),
    ('rev-6', 'sub-wrong-event', 'approved', 'ari-u1'),
    ('rev-7', 'sub-wrong-sub', 'approved', 'ari-u1'),
    ('rev-8a', 'sub-ambig', 'approved', 'ari-u1'),
    ('rev-8b', 'sub-ambig', 'approved', 'ari-u2'),
    ('rev-9', 'sub-bad-slack', 'approved', 'ari-u1'),
    ('rev-10', 'sub-blank-email', 'approved', 'ari-u3'),
    ('rev-11', 'sub-erased', 'approved', 'ari-u1');
INSERT INTO base_orchard_ari."OutboundDelivery" VALUES
    ('od-legacy', 'sub-legacy', 'review.approved', 'DELIVERED'),
    ('od-explicit', 'sub-explicit', 'review.changes', 'DELIVERED'),
    ('od-rejected', 'sub-rejected', 'review.rejected', 'DELIVERED'),
    ('od-anon', 'sub-anon', 'review.approved', 'DELIVERED'),
    ('od-failed', 'sub-failed-od', 'review.approved', 'FAILED'),
    ('od-wrong-event', 'sub-wrong-event', 'review.rejected', 'DELIVERED'),
    ('od-wrong-sub', 'sub-other', 'review.approved', 'DELIVERED'),
    ('od-ambig', 'sub-ambig', 'review.approved', 'DELIVERED'),
    ('od-bad-slack', 'sub-bad-slack', 'review.approved', 'DELIVERED'),
    ('od-blank-email', 'sub-blank-email', 'review.approved', 'DELIVERED'),
    ('od-erased', 'sub-erased', 'review.approved', 'DELIVERED');
INSERT INTO base_orchard_phantom.submission_transitions VALUES
    -- 1: direct actor_id uses Phantom user email
    ('{PT[1]}', '{PSUB}', 'approved', '{PU_DIRECT}', '{{"ari":{{"id":"sub-legacy","deliveryId":"od-legacy","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-02+00'),
    -- 2: erased Phantom user with actor_id stays NULL (never falls back to Ari)
    ('{PT[2]}', '{PSUB}', 'approved', '{PU_ERASED}', '{{"ari":{{"id":"sub-erased","deliveryId":"od-erased","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-03+00'),
    -- 3: legacy pre-flag row (no anonymous key) resolves via Ari
    ('{PT[3]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-legacy","deliveryId":"od-legacy","automatic":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-04+00'),
    -- 4: explicit anonymous=false changes_requested resolves via Ari
    ('{PT[4]}', '{PSUB}', 'changes_requested', NULL, '{{"ari":{{"id":"sub-explicit","deliveryId":"od-explicit","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV2"}}}}'::jsonb, '2026-01-05+00'),
    -- 5: explicit anonymous=false rejected resolves via Ari
    ('{PT[5]}', '{PSUB}', 'rejected', NULL, '{{"ari":{{"id":"sub-rejected","deliveryId":"od-rejected","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-06+00'),
    -- 6: anonymous=true stays NULL
    ('{PT[6]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-anon","deliveryId":"od-anon","automatic":false,"anonymous":true,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-07+00'),
    -- 7: automatic=true stays NULL
    ('{PT[7]}', '{PSUB}', 'rejected', NULL, '{{"ari":{{"id":"sub-rejected","deliveryId":"od-rejected","automatic":true,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-08+00'),
    -- 8: automatic missing stays NULL
    ('{PT[8]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-legacy","deliveryId":"od-legacy","anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-09+00'),
    -- 9: OutboundDelivery FAILED stays NULL
    ('{PT[9]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-failed-od","deliveryId":"od-failed","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-10+00'),
    -- 10: OutboundDelivery event disagrees with to_state stays NULL
    ('{PT[10]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-wrong-event","deliveryId":"od-wrong-event","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-11+00'),
    -- 11: OutboundDelivery submissionId disagrees with metadata.ari.id stays NULL
    ('{PT[11]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-wrong-sub","deliveryId":"od-wrong-sub","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-12+00'),
    -- 12: multiple matching Ari Reviews (ambiguous) stays NULL
    ('{PT[12]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-ambig","deliveryId":"od-ambig","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV1"}}}}'::jsonb, '2026-01-13+00'),
    -- 13: reviewerSlackId disagrees with Ari User slackId stays NULL
    ('{PT[13]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-bad-slack","deliveryId":"od-bad-slack","automatic":false,"anonymous":false,"reviewerSlackId":"U999DIFF"}}}}'::jsonb, '2026-01-14+00'),
    -- 14: blank Ari User email stays NULL
    ('{PT[14]}', '{PSUB}', 'approved', NULL, '{{"ari":{{"id":"sub-blank-email","deliveryId":"od-blank-email","automatic":false,"anonymous":false,"reviewerSlackId":"U000REV3"}}}}'::jsonb, '2026-01-15+00');

-- A plain source whose fallback column is set on every row: the compiler, not
-- the source, keeps an actor with no participant email at NULL.
CREATE SCHEMA base_orchard_fbdemo;
CREATE TABLE base_orchard_fbdemo.users(id text, email text);
CREATE TABLE base_orchard_fbdemo.items(id text, actor_id text, alt_email text, created_at timestamp);
INSERT INTO base_orchard_fbdemo.users VALUES ('fb-known', 'Known@Example.com'), ('fb-erased', NULL);
INSERT INTO base_orchard_fbdemo.items VALUES
    ('1', 'fb-known', 'alt1@example.com', '2026-01-01'),
    ('2', 'fb-erased', 'alt2@example.com', '2026-01-02'),
    ('3', 'fb-unmirrored', 'alt3@example.com', '2026-01-03'),
    ('4', NULL, ' Alt4@Example.com ', '2026-01-04');
"""

READERS = ("role_all", "role_terra_only", "role_no_lookup", "role_no_users", "role_source_only", "role_none")


def _readers_sql() -> str:
    lines = []
    for role in READERS:
        lines += [f"CREATE ROLE {role} LOGIN",
                  f"GRANT USAGE ON SCHEMA marts_timeline TO {role}",
                  f"GRANT SELECT ON {EVENTS} TO {role}"]
    lines += [
        "GRANT pg_read_all_data TO role_all",
        # Full Terra access, but no Telescreen access.
        "GRANT USAGE ON SCHEMA base_orchard_terra TO role_terra_only",
        "GRANT SELECT ON base_orchard_terra.review_decisions, base_orchard_terra.ysws_shipments, "
        "base_orchard_terra.users TO role_terra_only",
        # The source and the participant table, but not the actor lookup tables.
        "GRANT USAGE ON SCHEMA base_orchard_macondo, base_orchard_terra, base_orchard_phantom "
        "TO role_no_lookup, role_no_users, role_source_only",
        "GRANT USAGE ON SCHEMA base_orchard_ari TO role_no_users",
        "GRANT SELECT ON base_orchard_macondo.project_grants, base_orchard_macondo.users, "
        "base_orchard_macondo.ships, base_orchard_terra.review_decisions, base_orchard_terra.users, "
        "base_orchard_phantom.submission_transitions, base_orchard_phantom.users "
        "TO role_no_lookup",
        # The source and the actor lookup tables, but not the participant table.
        "GRANT SELECT ON base_orchard_macondo.project_grants, base_orchard_macondo.audit_logs, "
        "base_orchard_macondo.ships, base_orchard_terra.review_decisions, "
        "base_orchard_terra.ysws_shipments, base_orchard_phantom.submission_transitions, "
        'base_orchard_ari."OutboundDelivery", base_orchard_ari."Review", base_orchard_ari."User" '
        "TO role_no_users",
        # Only the primary source table: neither participants nor lookup tables.
        "GRANT SELECT ON base_orchard_phantom.submission_transitions TO role_source_only",
    ]
    return ";\n".join(lines) + ";"


class Pg:
    def __init__(self, server):
        self.server = server

    def connect(self, user: str = "postgres"):
        conn = psycopg2.connect(self.server.dsn(user=user))
        conn.autocommit = True
        return conn

    def q(self, sql: str, params=None, user: str = "postgres"):
        with closing(self.connect(user)) as conn, conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall() if cur.description else None
            if user != "postgres":  # readers: a skipped source raises no error and no notice
                assert conn.notices == []
            return rows

    def query_connect(self):
        return self.connect(QUERY_ROLE)


@pytest.fixture(scope="module")
def pg(tmp_path_factory):
    if not local_postgres.available():
        pytest.skip("local PostgreSQL binaries (initdb/pg_ctl) not installed")
    server = local_postgres.start(tmp_path_factory.mktemp("timelineactorpg"))
    try:
        running = Pg(server)
        running.q(MIRRORS_SQL)
        running.q(provision.render_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(provision.render_query_setup_sql(_scram_sha256_verifier("unused-trust-auth")))
        running.q(_readers_sql())
        yield running
    finally:
        server.stop()


def _macondo() -> dict:
    return {
        "spec_version": 2,
        "program": "macondo",
        "participants": {"relation": "base_orchard_macondo.users", "key": "id", "email": "email"},
        "sources": {
            "base_orchard_macondo.project_grants": {
                "adapter": "macondo_project_grants",
                "entities": {"user_ref": "user_id", "project_ref": "project_id", "refs": {"ship_id": "ship_id"}},
                "events": {
                    "grant_created": {"at": "created_at", "actor_ref": "created_by_user_id"},
                    "grant_sent": {"at": "sent_at", "actor_ref": "sent_by_user_id"},
                    "grant_cancelled": {"at": "cancelled_at", "actor_ref": "cancelled_by_user_id"},
                },
            },
        },
    }


def _terra() -> dict:
    return {
        "spec_version": 2,
        "program": "terra",
        "sources": {
            "base_orchard_terra.review_decisions": {
                "adapter": "terra_review_decisions",
                "entities": {"actor_ref": "actor_id", "refs": {"ship_id": "shipment_id"}},
                "events": {"review_decided": {
                    "at": "created_at",
                    "email": "actor_email",
                    "summary": {"outcome": {"column": "decision",
                                            "values": ["changes", "resubmit", "changes_expired",
                                                       "fraud_pass", "fraud_fail", "send_admin"]}},
                }},
            },
        },
    }


def _phantom() -> dict:
    return {
        "spec_version": 2,
        "program": "phantom",
        "participants": {"relation": "base_orchard_phantom.users", "key": "id", "email": "email"},
        "sources": {
            "base_orchard_phantom.submission_transitions": {
                "adapter": "phantom_submission_transitions",
                "entities": {"actor_ref": "actor_id", "refs": {"submission_id": "submission_id"}},
                "events": {"submission_state_changed": {
                    "at": "created_at",
                    "email_fallback": "ari_reviewer_email",
                    "summary": {"outcome": {"column": "to_state",
                                            "values": ["changes_requested", "approved", "rejected"]}},
                }},
            },
        },
    }


def _fbdemo() -> dict:
    return {
        "spec_version": 2,
        "program": "fbdemo",
        "participants": {"relation": "base_orchard_fbdemo.users", "key": "id", "email": "email"},
        "sources": {
            "base_orchard_fbdemo.items": {
                "entities": {"actor_ref": "actor_id"},
                "events": {"item_done": {"at": "created_at", "email_fallback": "alt_email"}},
            },
        },
    }


def _apply(pg: Pg, doc: dict, **kwargs):
    with closing(pg.connect(OPS_ROLE)) as conn:
        return manage.apply(conn, doc, ops_run_ref=RUN_REF, applied_by="test", reason="test",
                            connect_query=pg.query_connect, **kwargs)


@pytest.fixture(scope="module")
def applied(pg):
    results = {
        "macondo": _apply(pg, _macondo()),
        "terra": _apply(pg, _terra()),
        "phantom": _apply(pg, _phantom()),
        "fbdemo": _apply(pg, _fbdemo()),
    }
    assert all(r["applied"] for r in results.values())
    return results


def _rows(pg: Pg, user: str, program: str, kind: str | None = None) -> dict[str, tuple]:
    sql = f"SELECT event_id, actor_ref, email FROM {EVENTS} WHERE program = %s"
    params: list = [program]
    if kind:
        sql += " AND kind = %s"
        params.append(kind)
    return {r[0]: (r[1], r[2]) for r in pg.q(sql, params, user=user)}


def _events_for(pg: Pg, user: str, program: str) -> dict[str, tuple]:
    rows = pg.q("SELECT event_id, actor_ref, email FROM marts_timeline.events_for(%s)", [program], user=user)
    return {r[0]: (r[1], r[2]) for r in rows}


# No database


def test_mappings_plan_and_keep_their_source_tables():
    grants = spec.plan(_macondo()).sources[0]
    decisions = spec.plan(_terra()).sources[0]
    transitions = spec.plan(_phantom()).sources[0]
    assert (grants.schema, grants.table, grants.key) == ("base_orchard_macondo", "project_grants", "id")
    assert (decisions.schema, decisions.table, decisions.key) == ("base_orchard_terra", "review_decisions", "id")
    assert (transitions.schema, transitions.table, transitions.key) == (
        "base_orchard_phantom", "submission_transitions", "id")


def test_email_fallback_validation():
    base = {
        "spec_version": 2,
        "program": "demo",
        "participants": {"relation": "base_demo.users", "key": "id", "email": "email"},
        "sources": {
            "base_demo.items": {
                "entities": {"actor_ref": "actor_id"},
                "events": {"done": {"at": "created_at", "email_fallback": "alt_email"}},
            },
        },
    }
    assert spec.plan(base).sources[0].events[0].email_fallback == "alt_email"

    no_part = {k: v for k, v in base.items() if k != "participants"}
    with pytest.raises(spec.SpecError, match="email_fallback needs a participants actor lookup"):
        spec.plan(no_part)

    with_email = {
        **base,
        "sources": {
            "base_demo.items": {
                "entities": {"actor_ref": "actor_id"},
                "events": {"done": {"at": "created_at", "email": "direct_email", "email_fallback": "alt_email"}},
            },
        },
    }
    with pytest.raises(spec.SpecError, match="cannot be combined"):
        spec.plan(with_email)


def test_adapters_with_a_plain_variant_read_a_subset():
    for name in ("macondo_project_grants", "terra_review_decisions", "phantom_submission_transitions"):
        adapter = adapters.ADAPTERS[name]
        assert adapter.plain_sql and f"{name} AS (" in adapter.plain_sql
        assert set(adapter.plain_requires) < set(adapter.requires)
        for variant in adapter.variants:
            assert f"{name} AS (" in variant.sql
            assert set(variant.requires) <= set(adapter.requires)
    with pytest.raises(ValueError, match="beyond requires"):
        adapters._register(adapters.Adapter(
            name="bad", program="demo", source="base_x.t", sql="", requires={"base_x.t": {"id": ("text",)}},
            plain_sql="", plain_requires={"base_x.u": {"id": ("text",)}}))
    with pytest.raises(ValueError, match="go together"):
        adapters._register(adapters.Adapter(
            name="bad", program="demo", source="base_x.t", sql="", requires={}, plain_sql=""))
    with pytest.raises(ValueError, match="variants require"):
        adapters._register(adapters.Adapter(
            name="bad", program="demo", source="base_x.t", sql="", requires={"base_x.t": {"id": ("text",)}},
            variants=(adapters.AdapterVariant(sql="", requires={"base_x.t": {"id": ("text",)}}),)))
    with pytest.raises(ValueError, match="variant reads"):
        adapters._register(adapters.Adapter(
            name="bad", program="demo", source="base_x.t", sql="", requires={"base_x.t": {"id": ("text",)}},
            plain_sql="", plain_requires={"base_x.t": {"id": ("text",)}},
            variants=(adapters.AdapterVariant(sql="", requires={"base_x.u": {"id": ("text",)}}),)))
    assert "bad" not in adapters.ADAPTERS


def test_actor_lookup_tables_gate_only_the_actor(pg, applied):
    (fps,) = pg.q("SELECT schema_fingerprints FROM ops.timeline_mappings WHERE program = 'macondo'")[0]
    (grants,) = compiler.compile_plan(spec.plan(_macondo()), fps)
    assert all("audit_logs" not in g for g in grants.gates)
    assert any("audit_logs" in g for g in grants.email_gates)
    assert "audit_logs" not in grants.plain and "LATERAL" not in grants.plain
    assert "audit_logs" in grants.query


# Reading the timeline


def test_grant_created_names_the_enqueue_or_reissue_actor(pg, applied):
    assert applied["macondo"]["counts"]["grant_created"]["after_with_email"] == 3
    view = _rows(pg, "role_all", "macondo", "grant_created")
    assert view == {
        "macondo:grant_created:1": ("rev", "rev@example.com"),
        "macondo:grant_created:2": (None, None),  # the ship-owner fallback
        "macondo:grant_created:3": ("admin", "admin@example.com"),  # reissue
        "macondo:grant_created:4": (None, None),  # two candidate rows
        "macondo:grant_created:5": (None, None),  # only a ship-level row
        "macondo:grant_created:6": (None, None),  # the ship's owner, not the recipient
        "macondo:grant_created:7": ("rev", "rev@example.com"),  # no ship to check against
    }
    assert {k: v for k, v in _events_for(pg, "role_all", "macondo").items() if ":grant_created:" in k} == view


def test_other_grant_events_keep_their_own_actor(pg, applied):
    assert _rows(pg, "role_all", "macondo", "grant_sent") == {"macondo:grant_sent:1": ("admin", "admin@example.com")}
    assert _rows(pg, "role_all", "macondo", "grant_cancelled") == {
        "macondo:grant_cancelled:5": ("admin", "admin@example.com")}


def test_terra_review_decisions_resolves_resubmit_and_verified_telescreen(pg, applied):
    view = _rows(pg, "role_all", "terra")
    assert view == {
        f"terra:review_decided:{D[1]}": (RV, "reviewer@example.com"),
        f"terra:review_decided:{D[2]}": (M1, "maker@example.com"),
        f"terra:review_decided:{D[3]}": (None, None),  # automated expiry
        f"terra:review_decided:{D[4]}": (None, None),  # not written by Terra itself
        f"terra:review_decided:{D[5]}": (None, None),  # not the system queue
        f"terra:review_decided:{D[6]}": (M2, None),  # the maker has no address
        f"terra:review_decided:{D[7]}": (None, None),  # no shipment row
        f"terra:review_decided:{D[8]}": (None, "ts-rev@example.com"),  # Telescreen current round fraud_pass
        f"terra:review_decided:{D[9]}": (None, "ts-fail@example.com"),  # Telescreen fraud_fail, NULL ext_rev
        f"terra:review_decided:{D[10]}": (None, "ts-round1@example.com"),  # Telescreen historical round :1
        f"terra:review_decided:{D[11]}": (None, "ts-round2@example.com"),  # Telescreen current round :2
        f"terra:review_decided:{D[12]}": (None, None),  # later outcome postdating decision
        f"terra:review_decided:{D[13]}": (None, None),  # overwritten project timestamp
        f"terra:review_decided:{D[14]}": (None, None),  # conflicting reviewed_by vs outcome_by
        f"terra:review_decided:{D[15]}": (None, None),  # mismatched external_reviewer
        f"terra:review_decided:{D[16]}": (None, None),  # mismatched trust_score
        f"terra:review_decided:{D[17]}": (None, None),  # non-email reviewed_by
        f"terra:review_decided:{D[18]}": (None, None),  # ambiguous two emails
        f"terra:review_decided:{D[19]}": (None, None),  # automated send_admin
    }
    assert _events_for(pg, "role_all", "terra") == view


def test_phantom_ari_reviewer_respects_anonymity_and_delivery(pg, applied):
    assert applied["phantom"]["counts"]["submission_state_changed"]["after_with_email"] == 4
    view = _rows(pg, "role_all", "phantom")
    assert view == {
        f"phantom:submission_state_changed:{PT[1]}": (PU_DIRECT, "direct@example.com"),
        f"phantom:submission_state_changed:{PT[2]}": (PU_ERASED, None),  # erased Phantom user never falls back
        f"phantom:submission_state_changed:{PT[3]}": (None, "ari.rev1@example.com"),  # legacy pre-flag
        f"phantom:submission_state_changed:{PT[4]}": (None, "ari.rev2@example.com"),  # explicit anonymous=false changes
        f"phantom:submission_state_changed:{PT[5]}": (None, "ari.rev1@example.com"),  # explicit anonymous=false rejected
        f"phantom:submission_state_changed:{PT[6]}": (None, None),  # anonymous=true withheld
        f"phantom:submission_state_changed:{PT[7]}": (None, None),  # automatic=true withheld
        f"phantom:submission_state_changed:{PT[8]}": (None, None),  # automatic missing withheld
        f"phantom:submission_state_changed:{PT[9]}": (None, None),  # delivery FAILED
        f"phantom:submission_state_changed:{PT[10]}": (None, None),  # delivery event mismatch
        f"phantom:submission_state_changed:{PT[11]}": (None, None),  # delivery submissionId mismatch
        f"phantom:submission_state_changed:{PT[12]}": (None, None),  # ambiguous Ari reviews
        f"phantom:submission_state_changed:{PT[13]}": (None, None),  # reviewerSlackId mismatch
        f"phantom:submission_state_changed:{PT[14]}": (None, None),  # blank Ari email
    }
    assert _events_for(pg, "role_all", "phantom") == view


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_email_fallback_applies_only_without_an_actor_id(pg, applied, read):
    assert read(pg, "role_all", "fbdemo") == {
        "fbdemo:item_done:1": ("fb-known", "known@example.com"),
        "fbdemo:item_done:2": ("fb-erased", None),  # erased participant never falls back
        "fbdemo:item_done:3": ("fb-unmirrored", None),  # no participant row never falls back
        "fbdemo:item_done:4": (None, "alt4@example.com"),
    }


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_terra_only_reader_keeps_terra_emails_without_telescreen(pg, applied, read):
    decisions = read(pg, "role_terra_only", "terra")
    assert len(decisions) == 19
    assert decisions[f"terra:review_decided:{D[1]}"] == (RV, "reviewer@example.com")
    assert decisions[f"terra:review_decided:{D[2]}"] == (M1, "maker@example.com")
    # Telescreen emails are withheld when Telescreen tables are unreadable.
    for n in (8, 9, 10, 11):
        assert decisions[f"terra:review_decided:{D[n]}"] == (None, None)


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_reader_without_the_lookup_tables_keeps_every_event(pg, applied, read):
    grants = {k: v for k, v in read(pg, "role_no_lookup", "macondo").items()}
    assert grants["macondo:grant_created:1"] == (None, None)
    assert grants["macondo:grant_sent:1"] == ("admin", "admin@example.com")
    assert len(grants) == 9
    decisions = read(pg, "role_no_lookup", "terra")
    assert decisions[f"terra:review_decided:{D[1]}"] == (RV, "reviewer@example.com")
    assert decisions[f"terra:review_decided:{D[2]}"] == (None, None)
    assert decisions[f"terra:review_decided:{D[8]}"] == (None, None)
    assert len(decisions) == 19
    transitions = read(pg, "role_no_lookup", "phantom")
    assert transitions[f"phantom:submission_state_changed:{PT[1]}"] == (PU_DIRECT, "direct@example.com")
    assert transitions[f"phantom:submission_state_changed:{PT[3]}"] == (None, None)
    assert transitions[f"phantom:submission_state_changed:{PT[4]}"] == (None, None)
    assert len(transitions) == 14


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_reader_without_the_participant_table_gets_actors_without_emails(pg, applied, read):
    grants = read(pg, "role_no_users", "macondo")
    assert grants["macondo:grant_created:1"] == ("rev", None)
    assert grants["macondo:grant_created:2"] == (None, None)
    assert len(grants) == 9
    decisions = read(pg, "role_no_users", "terra")
    assert decisions[f"terra:review_decided:{D[1]}"] == (RV, None)
    assert decisions[f"terra:review_decided:{D[2]}"] == (M1, None)
    assert decisions[f"terra:review_decided:{D[8]}"] == (None, None)
    assert len(decisions) == 19
    transitions = read(pg, "role_no_users", "phantom")
    assert transitions[f"phantom:submission_state_changed:{PT[1]}"] == (PU_DIRECT, None)
    assert transitions[f"phantom:submission_state_changed:{PT[3]}"] == (None, "ari.rev1@example.com")
    assert transitions[f"phantom:submission_state_changed:{PT[6]}"] == (None, None)
    assert len(transitions) == 14


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_reader_with_only_source_gets_null_emails_and_every_event(pg, applied, read):
    transitions = read(pg, "role_source_only", "phantom")
    assert len(transitions) == 14
    assert all(email is None for _, email in transitions.values())
    assert transitions[f"phantom:submission_state_changed:{PT[1]}"] == (PU_DIRECT, None)


@pytest.mark.parametrize("read", [_rows, _events_for])
def test_reader_without_the_source_sees_nothing(pg, applied, read):
    assert read(pg, "role_none", "macondo") == {}
    assert read(pg, "role_none", "terra") == {}
    assert read(pg, "role_none", "phantom") == {}


def test_a_changed_audit_log_drops_actors_not_events(pg, applied):
    pg.q("ALTER TABLE base_orchard_macondo.audit_logs RENAME COLUMN actor_id TO actor")
    try:
        grants = _rows(pg, "role_all", "macondo")
        assert len(grants) == 9
        assert grants["macondo:grant_created:1"] == (None, None)
        assert grants["macondo:grant_sent:1"] == ("admin", "admin@example.com")
    finally:
        pg.q("ALTER TABLE base_orchard_macondo.audit_logs RENAME COLUMN actor TO actor_id")


def test_a_changed_ari_table_drops_ari_emails_not_phantom_events(pg, applied):
    pg.q('ALTER TABLE base_orchard_ari."OutboundDelivery" RENAME COLUMN status TO delivery_status')
    try:
        transitions = _rows(pg, "role_all", "phantom")
        assert len(transitions) == 14
        assert transitions[f"phantom:submission_state_changed:{PT[1]}"] == (PU_DIRECT, "direct@example.com")
        assert transitions[f"phantom:submission_state_changed:{PT[3]}"] == (None, None)
        assert transitions[f"phantom:submission_state_changed:{PT[4]}"] == (None, None)
    finally:
        pg.q('ALTER TABLE base_orchard_ari."OutboundDelivery" RENAME COLUMN delivery_status TO status')


def test_a_changed_telescreen_column_drops_only_telescreen_emails(pg, applied):
    pg.q("ALTER TABLE base_orchard_telescreen_db1.ysws_projects RENAME COLUMN outcome_by TO outcome_actor")
    try:
        decisions = _rows(pg, "role_all", "terra")
        assert len(decisions) == 19
        assert decisions[f"terra:review_decided:{D[1]}"] == (RV, "reviewer@example.com")
        assert decisions[f"terra:review_decided:{D[2]}"] == (M1, "maker@example.com")
        assert decisions[f"terra:review_decided:{D[8]}"] == (None, None)
        assert decisions[f"terra:review_decided:{D[10]}"] == (None, None)
    finally:
        pg.q("ALTER TABLE base_orchard_telescreen_db1.ysws_projects RENAME COLUMN outcome_actor TO outcome_by")


def test_changed_terra_lookups_keep_telescreen_emails(pg, applied):
    pg.q("ALTER TABLE base_orchard_terra.users RENAME COLUMN email TO email_address")
    pg.q("ALTER TABLE base_orchard_terra.ysws_shipments RENAME COLUMN user_id TO maker_id")
    try:
        decisions = _rows(pg, "role_all", "terra")
        assert len(decisions) == 19
        assert decisions[f"terra:review_decided:{D[1]}"] == (RV, None)
        assert decisions[f"terra:review_decided:{D[2]}"] == (None, None)
        assert decisions[f"terra:review_decided:{D[8]}"] == (None, "ts-rev@example.com")
        assert decisions[f"terra:review_decided:{D[12]}"] == (None, None)
    finally:
        pg.q("ALTER TABLE base_orchard_terra.ysws_shipments RENAME COLUMN maker_id TO user_id")
        pg.q("ALTER TABLE base_orchard_terra.users RENAME COLUMN email_address TO email")
