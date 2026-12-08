-- Posting jobs: their own class beside downloads and torrents. Times are
-- milliseconds since the Unix epoch. Nothing to backfill.
CREATE TABLE posting_jobs (
    id               INTEGER PRIMARY KEY NOT NULL,
    name             TEXT NOT NULL,
    status           INTEGER NOT NULL,
    created_at       INTEGER NOT NULL,
    started_at       INTEGER,
    settled_at       INTEGER,
    profile_name     TEXT,
    base_dir         TEXT NOT NULL,
    total_bytes      INTEGER NOT NULL DEFAULT 0,
    total_articles   INTEGER NOT NULL DEFAULT 0,
    -- What its staging needs on the intermediate disk, fixed at creation.
    staging_bytes    INTEGER NOT NULL DEFAULT 0,
    -- The folder its staging is in, fixed when it first starts.
    staging_dir      TEXT,
    posted_articles  INTEGER NOT NULL DEFAULT 0,
    failed_tries     INTEGER NOT NULL DEFAULT 0,
    reposts          INTEGER NOT NULL DEFAULT 0,
    elapsed_ms       INTEGER NOT NULL DEFAULT 0,
    error_code       TEXT,
    error_text       TEXT,
    nzb_path         TEXT,
    nzb_len          INTEGER,
    nzb_blake3       BLOB
);
-- The runnable read and the list by status.
CREATE INDEX posting_jobs_status_id ON posting_jobs (status, id);
-- Retention of settled jobs.
CREATE INDEX posting_jobs_settled_at ON posting_jobs (settled_at);
-- The disk-fit pick: the least staging a queued job needs, and the queued
-- jobs that fit.
CREATE INDEX posting_jobs_status_staging ON posting_jobs (status, staging_bytes);

-- A job's plan and progress as the posting engine encodes them, read by
-- the job's id only. Gone once the job settles.
CREATE TABLE posting_job_state (
    job_id          INTEGER PRIMARY KEY NOT NULL,
    format_version  INTEGER NOT NULL,
    state           BLOB NOT NULL
);

-- Saved posting settings by name: sparse JSON with a version field.
CREATE TABLE posting_profiles (
    id        INTEGER PRIMARY KEY NOT NULL,
    name      TEXT NOT NULL UNIQUE,
    settings  TEXT NOT NULL
);
