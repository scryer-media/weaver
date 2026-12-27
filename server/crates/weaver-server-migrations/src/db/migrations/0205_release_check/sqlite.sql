-- What the last release check found, so a restart shows it and asks GitHub
-- only whether it changed. One row, and none means no check has answered.
CREATE TABLE release_check (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    latest_version TEXT CHECK (length(latest_version) BETWEEN 1 AND 128),
    release_url TEXT CHECK (length(release_url) BETWEEN 1 AND 2048),
    published_at_ms BIGINT,
    succeeded_at_ms BIGINT,
    etag TEXT CHECK (length(etag) BETWEEN 1 AND 256)
);

-- It was a JSON value among the settings. The validator is left behind: the
-- next check asks in full and keeps a new one.
INSERT INTO release_check (id, latest_version, release_url, published_at_ms, succeeded_at_ms)
SELECT 1,
       NULLIF(json_extract(value, '$.latest_version'), ''),
       NULLIF(json_extract(value, '$.release_url'), ''),
       json_extract(value, '$.published_at_epoch_ms'),
       json_extract(value, '$.last_successful_check_at_epoch_ms')
  FROM settings
 WHERE key = 'update_check_state' AND json_valid(value);
DELETE FROM settings WHERE key = 'update_check_state';
