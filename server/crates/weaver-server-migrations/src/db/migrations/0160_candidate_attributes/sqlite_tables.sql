-- The attributes a parked duplicate candidate's job is added with on its
-- promotion, as rows: one per pair at its index in the list, duplicates
-- kept, the key exactly as stored. A list is read by its job id only at
-- promotion, and goes with its candidate. Made before the migration's own
-- step, by the step that moves the lists, so it may already exist.
CREATE TABLE IF NOT EXISTS semantic_duplicate_candidate_attributes (
    job_id   INTEGER NOT NULL REFERENCES semantic_duplicate_candidates(job_id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    key      TEXT NOT NULL,
    value    TEXT NOT NULL,
    PRIMARY KEY (job_id, position)
);
