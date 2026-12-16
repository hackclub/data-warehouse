-- Compare marts_timeline's Macondo events with the experiment it replaces.
-- Read-only. Returns no rows when the two agree on every event, with
-- multiplicity, in both directions. Run it as a login that reads every source
-- (the query login or the agents' login), or it compares only what that login sees.
-- The experiment's columns map as: event_id = 'macondo:' || old event_id,
-- user_id = user_ref, project_id = project_ref, ship_id and order_id = refs,
-- actor_id = actor_ref, source_table = source_schema || '.' || quote_ident(source_table).
WITH old AS (
    SELECT event_id, kind, program, occurred_on, occurred_at, user_id, project_id, ship_id,
           order_id, summary, source_table, source_pk, actor_id
    FROM marts_one_off_timeline_experiment.events
), new AS (
    SELECT substr(event_id, length('macondo:') + 1) AS event_id, kind, program, occurred_on,
           occurred_at, user_ref AS user_id, project_ref::integer AS project_id,
           (refs ->> 'ship_id')::integer AS ship_id, (refs ->> 'order_id')::integer AS order_id,
           summary, source_schema || '.' || quote_ident(source_table) AS source_table, source_pk,
           actor_ref AS actor_id
    FROM marts_timeline.events_for('macondo')
)
SELECT 'only_in_experiment' AS side, d.* FROM (TABLE old EXCEPT ALL TABLE new) d
UNION ALL
SELECT 'only_in_marts_timeline' AS side, d.* FROM (TABLE new EXCEPT ALL TABLE old) d
ORDER BY 1, 2
