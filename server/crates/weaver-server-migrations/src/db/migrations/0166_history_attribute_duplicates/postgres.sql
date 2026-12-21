-- The History filters match a job once however many times its list holds
-- the pair: a row is passed over when an earlier row of the same job has
-- the same key, or the same key and value. This index answers that with
-- one seek, where the job's rows were walked by position.
CREATE INDEX IF NOT EXISTS idx_job_history_attributes_job_key_position
    ON job_history_attributes (job_id, key, position, value);
