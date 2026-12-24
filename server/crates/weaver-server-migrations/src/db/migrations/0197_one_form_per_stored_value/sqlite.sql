-- A key stored without a scope takes the name the control scope has. SQLite
-- changes a column's default only by building the table again. Nothing
-- references api_keys, and it holds one row per API key. The id sequence is
-- carried over, so the id of a deleted key is not given to a new one.
CREATE TABLE api_keys_v197 (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT NOT NULL,
    key_hash     BLOB NOT NULL UNIQUE,
    scope        TEXT NOT NULL DEFAULT 'control',
    created_at   INTEGER NOT NULL,
    last_used_at INTEGER
);
INSERT INTO api_keys_v197 (id, name, key_hash, scope, created_at, last_used_at)
    SELECT id, name, key_hash, scope, created_at, last_used_at FROM api_keys;
DELETE FROM sqlite_sequence WHERE name = 'api_keys_v197';
INSERT INTO sqlite_sequence (name, seq)
    SELECT 'api_keys_v197', seq FROM sqlite_sequence WHERE name = 'api_keys';
DROP TABLE api_keys;
ALTER TABLE api_keys_v197 RENAME TO api_keys;
