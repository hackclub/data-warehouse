CREATE TABLE marts_one_off_timeline_experiment.active_mapping (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    sha256 text NOT NULL,
    definition jsonb NOT NULL
);
COMMENT ON TABLE marts_one_off_timeline_experiment.active_mapping IS 'Reviewed JSON compiled into the live events view. Activate changes with the compiler.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.active_mapping.singleton IS 'Only one definition can be active.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.active_mapping.sha256 IS 'SHA-256 of the canonical JSON input.';
COMMENT ON COLUMN marts_one_off_timeline_experiment.active_mapping.definition IS 'Macondo event rules. Contains no sampled values.';
