-- The script runs rules were granted that have not begun, one row per run. A
-- restart starts them again in the order they were granted, which is the order
-- of id. A row goes as its script begins, so no script that began is run
-- again; when the run cannot be made, its job or its script being gone; and
-- with the rule. No more than 68 runs are taken on at once, so the table stays
-- near that many rows. What a restart loses without each column:
--   id           the order the runs were granted in.
--   rule_id      the rule the script is told of.
--   job_id       the job it runs for. It has no foreign key, for jobs are in
--                several tables.
--   instance_id  which script it is. It has no foreign key: one deleted
--                meanwhile is found gone as its turn comes.
--
-- A run that waits is not granted twice. The key finds the runs of a rule that
-- is deleted too.
CREATE TABLE rule_script_runs (
    id          INTEGER PRIMARY KEY NOT NULL,
    rule_id     INTEGER NOT NULL REFERENCES rules(id) ON DELETE CASCADE,
    job_id      INTEGER NOT NULL,
    instance_id TEXT NOT NULL,
    UNIQUE (rule_id, job_id, instance_id)
);
