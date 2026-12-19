-- The attributes of a queued job or a torrent leave its row for a table of
-- their own: one row per pair, at its index in the job's list, duplicates
-- kept, the key exactly as stored. A job's rows are read by its id, in
-- position order, and are deleted with the job.
CREATE TABLE job_attributes (
    job_id   INTEGER NOT NULL,
    position INTEGER NOT NULL,
    key      TEXT NOT NULL,
    value    TEXT NOT NULL,
    PRIMARY KEY (job_id, position)
);

-- The jobs holding a key, such as the sealed password an archive opened
-- with.
CREATE INDEX idx_job_attributes_key ON job_attributes(key, job_id);

-- A job's record of the files Weaver wrote under a name other than their
-- full one: each file's name on disk and its full name, in the record's
-- order; positions may have gaps. The job's list has no row at the index
-- the record holds in it.
CREATE TABLE job_full_file_names (
    job_id    INTEGER NOT NULL,
    position  INTEGER NOT NULL,
    name      TEXT NOT NULL,
    full_name TEXT NOT NULL,
    PRIMARY KEY (job_id, position)
);
