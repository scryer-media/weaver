-- The devices paired with the Android app that runs this server. Each holds a
-- random token; only its SHA-256 is stored. `platform` is a closed code.
--
-- Retention: a row stays until the operator removes the device, and pairing
-- stops at 32 rows. Recovery: without a row its device has to pair again.
-- `last_seen_at` is written at most once in 10 minutes for a device.
CREATE TABLE paired_devices (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    token_hash    BLOB NOT NULL,
    platform      TEXT NOT NULL,
    paired_at     INTEGER NOT NULL,
    last_seen_at  INTEGER NOT NULL
);

CREATE UNIQUE INDEX idx_paired_devices_token ON paired_devices(token_hash);
