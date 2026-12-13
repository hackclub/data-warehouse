-- Reviewed joins expose only scoped rows and named facts to the compiler.
-- The event kinds, clocks, conditions and entity assignments live in the spec.
WITH ships AS (
    SELECT id, created_at, user_id, project_id, ari_submission_id, airtable_record_id
    FROM base_orchard_macondo.ships
), unique_ari_links AS (
    SELECT ari_submission_id, min(id) AS ship_id
    FROM ships WHERE ari_submission_id IS NOT NULL
    GROUP BY ari_submission_id HAVING count(*) = 1
), ari_submissions AS (
    SELECT s.id AS ship_id, s.user_id, s.project_id, a.id, a."receivedAt"
    FROM ships s
    JOIN unique_ari_links l ON l.ship_id = s.id
    JOIN base_orchard_ari."Submission" a ON a.id = l.ari_submission_id
), author_links AS (
    -- The submitter and contributor records can point to the same Airtable row.
    SELECT id AS ship_id, user_id, airtable_record_id FROM ships
    UNION
    SELECT ship_id, user_id, airtable_record_id FROM base_orchard_macondo.ship_contributors
), approval_links AS (
    SELECT DISTINCT p.record_id, p.approved_at, l.user_id, s.project_id, s.id AS ship_id
    FROM author_links l
    JOIN ships s ON s.id = l.ship_id
    JOIN base_airtable_ysws_macondo.ysws_project_submission t ON t.record_id = l.airtable_record_id
    JOIN base_airtable_unified_ysws_projects_db.approved_projects p
      ON p.record_id = t.automation_ysws_record_id
), ari_reviews AS (
    SELECT r.id, r."createdAt", r.decision, a.user_id, a.project_id, a.ship_id
    FROM ari_submissions a JOIN base_orchard_ari."Review" r ON r."submissionId" = a.id
), ysws_approvals AS (
    SELECT * FROM approval_links
    WHERE record_id IN (
        SELECT record_id FROM approval_links GROUP BY record_id HAVING count(*) = 1
    )
), order_letters AS (
    SELECT l.id, l.printed_at, l.mailed_at, l.received_at, o.user_id, o.id AS order_id
    FROM base_orchard_theseus.letters l
    JOIN base_orchard_macondo.shop_orders o ON o.id::text = split_part(l.idempotency_key, '-', 3)
    WHERE l.idempotency_key ~ '^macondo-order-[0-9]+(-v[0-9]+)?$'
)
