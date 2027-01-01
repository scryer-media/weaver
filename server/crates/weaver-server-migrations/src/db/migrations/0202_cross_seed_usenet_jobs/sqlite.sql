-- The finished Usenet jobs a cross-seed may be made of, one row each, written
-- in the transaction that records the job as finished, only while the operator
-- has that on. A row goes with the job's row in the history, when the job's
-- files are deleted or moved away, and when the job is downloaded again, so there
-- are never more than the history has jobs.
--
-- What a restart loses without each column:
--   title_key       what an announced release is compared by: a digest of the
--                   letters and digits of the job's name. NULL for a name
--                   that has none.
--   title_key_bare  the same without what the name of its one file ends in;
--                   NULL for a job of more than one, or named otherwise.
--   total_length    how many bytes its listed files are together, which an
--                   item that says its size is compared by.
CREATE TABLE cross_seed_usenet_jobs (
    job_id         INTEGER PRIMARY KEY NOT NULL
                   REFERENCES job_history (job_id) ON DELETE CASCADE,
    title_key      BLOB,
    title_key_bare BLOB,
    total_length   INTEGER NOT NULL
);
CREATE INDEX idx_cross_seed_usenet_jobs_title
    ON cross_seed_usenet_jobs (title_key, job_id);
CREATE INDEX idx_cross_seed_usenet_jobs_title_bare
    ON cross_seed_usenet_jobs (title_key_bare, job_id);
CREATE INDEX idx_cross_seed_usenet_jobs_total
    ON cross_seed_usenet_jobs (total_length);

-- The files such a job delivered whole, gone with its row above. What a
-- restart loses without each column:
--   rel_path  where the file is, under the job's folder.
--   length    how many bytes it had when the job finished: what it is looked
--             up by, and what it must still have.
CREATE TABLE cross_seed_usenet_files (
    job_id     INTEGER NOT NULL
               REFERENCES cross_seed_usenet_jobs (job_id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    rel_path   TEXT NOT NULL,
    length     INTEGER NOT NULL,
    PRIMARY KEY (job_id, file_index)
) WITHOUT ROWID;
CREATE INDEX idx_cross_seed_usenet_files_length
    ON cross_seed_usenet_files (length, job_id, file_index);

-- The categories and the tags whose torrents, and the categories whose
-- finished Usenet jobs, are no source of a cross-seed and are not searched
-- for: one row each, as the operator set them. A row goes with its category or
-- its tag, so there are never more than there are of those. A restart without
-- either column would lose which one the operator left out.
CREATE TABLE cross_seed_excluded_categories (
    category_id INTEGER PRIMARY KEY NOT NULL
                REFERENCES categories (id) ON DELETE CASCADE
);
CREATE TABLE cross_seed_excluded_tags (
    tag TEXT PRIMARY KEY NOT NULL
        REFERENCES tags (name) ON DELETE CASCADE
) WITHOUT ROWID;
