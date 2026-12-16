-- The step before this one moved every history row's attributes to
-- `job_history_attributes_next`. The old table, which held only the public
-- pairs once each, goes, and the new one takes its name.
DROP TABLE IF EXISTS job_history_attributes;
ALTER TABLE job_history_attributes_next RENAME TO job_history_attributes;
ALTER TABLE job_history_attributes
    RENAME CONSTRAINT job_history_attributes_next_pkey TO job_history_attributes_pkey;
ALTER TABLE job_history_attributes
    RENAME CONSTRAINT job_history_attributes_next_job_id_fkey TO job_history_attributes_job_id_fkey;

-- The History filters: a key and value, or a key alone, newest first. Only
-- public pairs are in them; the filters' SQL says `public = 1` word for word,
-- so the index serves the read.
CREATE INDEX idx_job_history_attributes_key_value_completed_job
    ON job_history_attributes (key, value, completed_at DESC, job_id DESC) WHERE public = 1;
CREATE INDEX idx_job_history_attributes_key_completed_job
    ON job_history_attributes (key, completed_at DESC, job_id DESC) WHERE public = 1;

-- The finished jobs that hold the sealed password an archive opened with,
-- which start-up checks against the database key. The key is the read's own
-- literal, so the read walks only those rows. It replaces the index on the
-- row's JSON, which goes with the column.
CREATE INDEX idx_job_history_attributes_validated_archive_password
    ON job_history_attributes (job_id) WHERE key = '__weaver_validated_archive_password';
DROP INDEX IF EXISTS idx_job_history_validated_archive_password;
ALTER TABLE job_history DROP COLUMN metadata;
