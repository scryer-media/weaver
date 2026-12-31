-- An instance may wait for a rule to name it. Nothing else starts it.
ALTER TABLE script_instances DROP CONSTRAINT script_instances_trigger_kind_check;
ALTER TABLE script_instances ADD CONSTRAINT script_instances_trigger_kind_check
    CHECK (trigger_kind IN ('post_processing', 'queue', 'scan', 'schedule', 'feed', 'rule'));
