-- A key stored without a scope takes the name the control scope has.
ALTER TABLE api_keys ALTER COLUMN scope SET DEFAULT 'control';

-- The History page's state sort reads the status as it is stored: one word
-- per status, none of them 'paused'.
DROP INDEX IF EXISTS idx_job_history_state_job;
CREATE INDEX idx_job_history_state_job
    ON job_history ((CASE status WHEN 'complete' THEN 0 ELSE 1 END) DESC, job_id DESC);
