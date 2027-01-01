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
       substring(value from '"latest_version":"([^"\\]+)"'),
       substring(value from '"release_url":"([^"\\]+)"'),
       CAST(substring(value from '"published_at_epoch_ms":([0-9]+)') AS BIGINT),
       CAST(substring(value from '"last_successful_check_at_epoch_ms":([0-9]+)') AS BIGINT)
  FROM settings
 WHERE key = 'update_check_state';
DELETE FROM settings WHERE key = 'update_check_state';
