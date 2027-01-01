-- The rules an operator wrote, the text of each, the jobs that match one and
-- what was done to them.

-- One row per rule, kept until the operator deletes it: no more than 200, a
-- bound the store holds. It is what the operator set, and none of a rule's
-- text. The id of a deleted rule is not given to another. What a restart loses
-- without each column:
--   name                 what the operator calls it.
--   family               what the rule judges.
--   mode                 whether it is off, only records what it matches, or
--                        acts.
--   dry_run_reason       why it was put back to recording only: a save, too
--                        many matches or a restore. NULL when the operator
--                        chose it, or it is in another mode.
--   revision             which of its texts is in force.
--   position             its place among the rules, dense from 0.
--   max_actions_per_run  how much it may do in one run.
--   grace_seconds        how long an output waits before it is applied.
--   confirmed_revision, confirmed_count
--                        the text the operator confirmed and how many matches
--                        they were shown: they would be asked again. NULL
--                        together until they confirm.
--   created_at_ms, updated_at_ms
--                        when it was made, and when its name, limits, text or
--                        mode was last set.
CREATE TABLE rules (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    name                TEXT NOT NULL UNIQUE,
    family              TEXT NOT NULL,
    mode                TEXT NOT NULL,
    dry_run_reason      TEXT,
    revision            INTEGER NOT NULL,
    position            INTEGER NOT NULL UNIQUE,
    max_actions_per_run INTEGER NOT NULL,
    grace_seconds       INTEGER NOT NULL,
    confirmed_revision  INTEGER,
    confirmed_count     INTEGER,
    created_at_ms       INTEGER NOT NULL,
    updated_at_ms       INTEGER NOT NULL
);

-- The text of each revision of a rule, read by its key and by no list. A save
-- prunes the rule's rows to the newest 20 and those an action names; the rest
-- go with the rule. What a restart loses without each column:
--   rego           the rule itself, at most 262144 bytes.
--   source_hash    which text it is, 32 bytes.
--   builder_model  the form the text was made with, at most 65536 bytes and
--                  opaque here: the rule could be edited as text only. NULL
--                  for a rule written as text.
--   created_at_ms  when the revision was saved.
CREATE TABLE rule_sources (
    rule_id       INTEGER NOT NULL REFERENCES rules(id) ON DELETE CASCADE,
    revision      INTEGER NOT NULL,
    rego          TEXT NOT NULL,
    source_hash   BLOB NOT NULL,
    builder_model BLOB,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (rule_id, revision)
);

-- The jobs that match a rule, one row per rule and job. A row goes when the
-- job no longer matches or is removed, when the rule's text is saved, and with
-- the rule. job_id has no foreign key, for jobs are in several tables. What a
-- restart loses without each column:
--   revision        which text of the rule matched.
--   state           whether the job only matches, waits out the grace period,
--                   or was acted on: it would be acted on again.
--   first_match_ms  since when it matches.
--   due_ms          when its wait ends: the wait would begin again. NULL
--                   unless it waits.
--
-- The first index gives the waits that ended, in the order they are read; the
-- second finds the rows of a job shown or removed.
CREATE TABLE rule_candidates (
    rule_id        INTEGER NOT NULL REFERENCES rules(id) ON DELETE CASCADE,
    job_id         INTEGER NOT NULL,
    revision       INTEGER NOT NULL,
    state          TEXT NOT NULL,
    first_match_ms INTEGER NOT NULL,
    due_ms         INTEGER,
    PRIMARY KEY (rule_id, job_id)
);
CREATE INDEX idx_rule_candidates_due
    ON rule_candidates (state, due_ms, rule_id, job_id);
CREATE INDEX idx_rule_candidates_job
    ON rule_candidates (job_id);

-- What rules did, one row per output applied or refused. It grows with every
-- action: rows older than a time are pruned oldest first, a batch at a time,
-- and the rest go with the rule. It is a record, so a restart loses that part
-- of it without each column:
--   revision    which text of the rule acted.
--   job_id      the job acted on, which may be gone.
--   kind        what was done.
--   value_uint  the limit set, in bytes per second.
--   value_text  the tag, or the script's name, at most 256 bytes.
--   result      how it came out.
--   at_ms       when.
--
-- The first two indexes page the actions of a rule and of a job, newest first;
-- the third pages them all and finds the oldest to prune; the fourth finds
-- whether an action names a revision, so its text is kept.
CREATE TABLE rule_actions (
    id         INTEGER PRIMARY KEY NOT NULL,
    rule_id    INTEGER NOT NULL REFERENCES rules(id) ON DELETE CASCADE,
    revision   INTEGER NOT NULL,
    job_id     INTEGER NOT NULL,
    kind       TEXT NOT NULL,
    value_uint INTEGER,
    value_text TEXT,
    result     TEXT NOT NULL,
    at_ms      INTEGER NOT NULL
);
CREATE INDEX idx_rule_actions_rule
    ON rule_actions (rule_id, at_ms, id);
CREATE INDEX idx_rule_actions_job
    ON rule_actions (job_id, at_ms, id);
CREATE INDEX idx_rule_actions_at
    ON rule_actions (at_ms, id);
CREATE INDEX idx_rule_actions_revision
    ON rule_actions (rule_id, revision);
