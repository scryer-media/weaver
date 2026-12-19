-- The posting queue looks at a job that started before, and is queued
-- again, apart from the jobs that never started: it stages on the disk of
-- the folder it recorded. Only such jobs are in this index.
CREATE INDEX IF NOT EXISTS upload_jobs_started_queue
    ON upload_jobs (kind, status, id)
    WHERE staging_dir IS NOT NULL;
