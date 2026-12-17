-- The posting queue looks at the jobs that never started apart from those
-- that did: a first start stages on the intermediate root's disk, and the
-- pick's room bound is for that disk alone. Only such jobs are in these
-- indexes. The index over every queued job's staging is no longer read.
CREATE INDEX IF NOT EXISTS upload_jobs_new_queue
    ON upload_jobs (kind, status, id)
    WHERE staging_dir IS NULL;
CREATE INDEX IF NOT EXISTS upload_jobs_new_staging
    ON upload_jobs (kind, status, staging_bytes)
    WHERE staging_dir IS NULL;
DROP INDEX IF EXISTS upload_jobs_kind_status_staging;
