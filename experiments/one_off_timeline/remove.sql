-- RESTRICT protects any unexpected dependents. Remove only these named objects.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP VIEW IF EXISTS marts_one_off_timeline_experiment.events RESTRICT;
DROP FUNCTION IF EXISTS marts_one_off_timeline_experiment.source_events() RESTRICT;
DROP SCHEMA IF EXISTS marts_one_off_timeline_experiment RESTRICT;
COMMIT;
