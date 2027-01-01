-- A key stored without a scope takes the name the control scope has. SQLite
-- changes a column's default only by building the table again. Nothing
-- references api_keys, and it holds one row per API key. The id sequence is
-- carried over, so the id of a deleted key is not given to a new one.
CREATE TABLE api_keys_v200 (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT NOT NULL,
    key_hash     BLOB NOT NULL UNIQUE,
    scope        TEXT NOT NULL DEFAULT 'control',
    created_at   INTEGER NOT NULL,
    last_used_at INTEGER
);
INSERT INTO api_keys_v200 (id, name, key_hash, scope, created_at, last_used_at)
    SELECT id, name, key_hash, scope, created_at, last_used_at FROM api_keys;
DELETE FROM sqlite_sequence WHERE name = 'api_keys_v200';
INSERT INTO sqlite_sequence (name, seq)
    SELECT 'api_keys_v200', seq FROM sqlite_sequence WHERE name = 'api_keys';
DROP TABLE api_keys;
ALTER TABLE api_keys_v200 RENAME TO api_keys;

-- The History page's state sort reads the status as it is stored: one word
-- per status, none of them 'paused'.
DROP INDEX IF EXISTS idx_job_history_state_job;
CREATE INDEX idx_job_history_state_job
    ON job_history ((CASE status WHEN 'complete' THEN 0 ELSE 1 END) DESC, job_id DESC);
