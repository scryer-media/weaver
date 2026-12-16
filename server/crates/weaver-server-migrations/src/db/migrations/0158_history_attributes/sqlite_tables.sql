-- A finished job's attributes, every one of them, as rows: one per pair at
-- its index in the job's list, duplicates kept, the key exactly as stored.
-- `public` is 1 for a pair the History filters may match, 0 for Weaver's own
-- keys, an archive password and an RSS item's link. `completed_at` is the
-- job's finish time, which the filters order by. Built beside the table it
-- replaces; the last step drops that one and gives this its name.
CREATE TABLE IF NOT EXISTS job_history_attributes_next (
    job_id       INTEGER NOT NULL REFERENCES job_history(job_id) ON DELETE CASCADE,
    position     INTEGER NOT NULL,
    key          TEXT NOT NULL,
    value        TEXT NOT NULL,
    public       INTEGER NOT NULL,
    completed_at INTEGER NOT NULL,
    PRIMARY KEY (job_id, position)
);
