-- The History filter on a key and its value passes a row over when an earlier row
-- of the same job has the same pair. This index answers that with one seek that
-- ends on the value, where the job's rows of the key were walked to one that has
-- it. The filter on a key alone keeps its own index, which has the position
-- straight after the key.
CREATE INDEX IF NOT EXISTS idx_job_history_attributes_job_key_value_position
    ON job_history_attributes (job_id, key, value, position);
