-- The original pilot has twelve columns. Compare multiplicities in both directions.
DO $compare$ BEGIN
    IF EXISTS (
        WITH old AS (SELECT * FROM marts_one_off_timeline_experiment.events),
        candidate AS (
            SELECT event_id, kind, program, occurred_on, occurred_at, user_id,
                   project_id, ship_id, order_id, summary, source_table, source_pk
            FROM marts_one_off_timeline_experiment.compiled_events()
        )
        (TABLE old EXCEPT ALL TABLE candidate)
        UNION ALL
        (TABLE candidate EXCEPT ALL TABLE old)
    ) THEN RAISE EXCEPTION 'Pilot events differ from candidate'; END IF;
END $compare$;
