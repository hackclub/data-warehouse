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
COMMENT ON COLUMN marts_one_off_timeline_experiment.events.actor_id IS 'Macondo user performing the action when explicitly mapped. A grant sender can differ from its recipient.';
