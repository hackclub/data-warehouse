-- A fresh installation only. A name collision must abort, never adopt an existing schema.
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL search_path = pg_catalog;
CREATE SCHEMA marts_one_off_timeline_experiment;
COMMENT ON SCHEMA marts_one_off_timeline_experiment IS
  'One-off Macondo timeline experiment. Read events for source-linked project and participant history. Removable, outside dbt.';

-- A string SQL body resolves mirrors at read time. An ordinary view directly over
-- them would block Orchard/Airtable dropping a column or replacing a table.
CREATE FUNCTION marts_one_off_timeline_experiment.source_events()
RETURNS TABLE (
    kind text, source_table text, source_id text, occurred_at timestamp, day_only date,
    user_id text, project_id integer, ship_id integer, order_id integer, detail text
)
LANGUAGE sql STABLE SECURITY INVOKER AS $events$
WITH ships AS (
    SELECT id, created_at, user_id, project_id, ari_submission_id, airtable_record_id
    FROM base_orchard_macondo.ships
), unique_ari_links AS (
    SELECT ari_submission_id, min(id) AS ship_id
    FROM ships WHERE ari_submission_id IS NOT NULL
    GROUP BY ari_submission_id HAVING count(*) = 1
), ari AS (
    SELECT s.id AS ship_id, s.user_id, s.project_id, a.id, a."receivedAt"
    FROM ships s
    JOIN unique_ari_links l ON l.ship_id = s.id
    JOIN base_orchard_ari."Submission" a ON a.id = l.ari_submission_id
), author_links AS (
    -- The submitter and contributor records can point to the same Airtable row.
    SELECT id AS ship_id, user_id, airtable_record_id FROM ships
    UNION
    SELECT ship_id, user_id, airtable_record_id FROM base_orchard_macondo.ship_contributors
), approvals AS (
    SELECT DISTINCT p.record_id, p.approved_at, l.user_id, s.project_id, s.id AS ship_id
    FROM author_links l
    JOIN ships s ON s.id = l.ship_id
    JOIN base_airtable_ysws_macondo.ysws_project_submission t ON t.record_id = l.airtable_record_id
    JOIN base_airtable_unified_ysws_projects_db.approved_projects p
      ON p.record_id = t.automation_ysws_record_id
)
SELECT 'account_created'::text, 'base_orchard_macondo.users'::text, id::text,
       created_at, NULL::date, id::text, NULL::integer, NULL::integer, NULL::integer, NULL::text
FROM base_orchard_macondo.users
UNION ALL
SELECT 'project_created', 'base_orchard_macondo.projects', id::text,
       created_at, NULL, user_id, id, NULL, NULL, NULL
FROM base_orchard_macondo.projects
UNION ALL
SELECT 'coding_day', 'base_orchard_macondo.daily_project_activity', id::text,
       NULL, CASE WHEN day ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                       AND pg_input_is_valid(day, 'date') THEN day::date END,
       user_id, project_id, NULL, NULL, hackatime_seconds::text || ' seconds'
FROM base_orchard_macondo.daily_project_activity
WHERE hackatime_seconds > 0
UNION ALL
SELECT e.kind, 'base_orchard_macondo.journals', j.id::text,
       e.ts, NULL, j.user_id, j.project_id, j.linked_ship, NULL, NULL
FROM base_orchard_macondo.journals j
CROSS JOIN LATERAL (VALUES ('journal_created', j.created_at),
                           ('journal_reviewed', j.reviewed_at),
                           ('journal_archived', j.archived_at)) e(kind, ts)
UNION ALL
SELECT 'ship_submitted', 'base_orchard_macondo.ships', id::text,
       created_at, NULL, user_id, project_id, id, NULL, NULL
FROM ships
UNION ALL
SELECT 'ari_submission_received', 'base_orchard_ari."Submission"', id,
       "receivedAt", NULL, user_id, project_id, ship_id, NULL, NULL
FROM ari
UNION ALL
SELECT 'review_decided', 'base_orchard_ari."Review"', r.id,
       r."createdAt", NULL, a.user_id, a.project_id, a.ship_id, NULL,
       CASE WHEN r.decision IN ('approved','changes','rejected') THEN r.decision END
FROM ari a JOIN base_orchard_ari."Review" r ON r."submissionId" = a.id
UNION ALL
SELECT 'ysws_approved', 'base_airtable_unified_ysws_projects_db.approved_projects',
       record_id, NULL, approved_at, user_id, project_id, ship_id, NULL, NULL
FROM approvals
WHERE record_id IN (SELECT record_id FROM approvals GROUP BY record_id HAVING count(*) = 1)
UNION ALL
SELECT e.kind, 'base_orchard_macondo.project_grants', g.id::text,
       e.ts, NULL, g.user_id, g.project_id, g.ship_id, NULL, NULL
FROM base_orchard_macondo.project_grants g
CROSS JOIN LATERAL (VALUES ('grant_created', g.created_at),
                           ('grant_sent', g.sent_at),
                           ('grant_cancelled', g.cancelled_at)) e(kind, ts)
UNION ALL
SELECT 'order_placed', 'base_orchard_macondo.shop_orders', id::text,
       created_at, NULL, user_id, NULL, NULL, id, NULL
FROM base_orchard_macondo.shop_orders
UNION ALL
SELECT e.kind, 'base_orchard_theseus.letters', l.id::text,
       e.ts, NULL, o.user_id, NULL, NULL, o.id, NULL
FROM base_orchard_theseus.letters l
JOIN base_orchard_macondo.shop_orders o ON o.id::text = split_part(l.idempotency_key, '-', 3)
CROSS JOIN LATERAL (VALUES ('letter_printed', l.printed_at),
                           ('letter_mailed', l.mailed_at),
                           ('letter_received', l.received_at)) e(kind, ts)
WHERE l.idempotency_key ~ '^macondo-order-[0-9]+(-v[0-9]+)?$'
$events$;

CREATE VIEW marts_one_off_timeline_experiment.events WITH (security_invoker = true) AS
SELECT kind || ':' || source_id AS event_id, kind, 'macondo'::text AS program,
       coalesce(day_only, occurred_at::date) AS occurred_on, occurred_at,
       user_id, project_id, ship_id, order_id,
       concat_ws(' ', replace(kind, '_', ' '), detail) AS summary,
       source_table,
       jsonb_build_object(
           CASE WHEN kind = 'ysws_approved' THEN 'record_id' ELSE 'id' END, source_id
       ) AS source_pk
FROM marts_one_off_timeline_experiment.source_events()
WHERE occurred_at IS NOT NULL OR day_only IS NOT NULL;

COMMENT ON VIEW marts_one_off_timeline_experiment.events IS
  'One-off experiment. Macondo participant and project timelines from live mirrors. Filter by user_id or project_id. Sort by occurred_on, occurred_at, event_id. Missing links are unknown.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.event_id IS 'Stable event kind and native row ID. Each kind has one source.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.kind IS 'Action recorded by the source. A review decision is distinct from a Unified YSWS approval.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.program IS 'Program namespace for the local entity IDs.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.occurred_on IS 'Source calendar day, including daily totals and date-only approvals.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.occurred_at IS 'Source wall clock without timezone. NULL for day-only facts. Cross-source offsets are unverified.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.user_id IS 'Macondo participant, not necessarily the actor. For reviews this is the submitter.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.project_id IS 'Macondo project ID when linked directly.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.ship_id IS 'Macondo submission attempt ID. A project can have multiple attempts.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.order_id IS 'Macondo shop order ID. Replacement letters have independent histories.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.summary IS 'Searchable action, with coding seconds or review outcome where available.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.source_table IS 'Qualified source relation. Use with source_pk to check the original record.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.source_pk IS 'Source key as a one-field object. Values are text, including numeric IDs.';

-- Validate all referenced columns even when function-body checks are disabled.
SELECT count(*) AS event_count FROM marts_one_off_timeline_experiment.events;
COMMIT;
