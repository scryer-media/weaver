-- One-time codes at password sign-in: the one secret of the one operator, one
-- row. It stays until the operator turns one-time codes off or the login is
-- reset. The secret is sealed with the instance key. A backup carries this
-- table and the two below, so a restored instance signs in as before.
--
-- `confirmed_at` is NULL while enrolment is pending; a pending row never
-- affects sign-in, and the next enrolment replaces it. `last_step` is the time
-- step of the last code accepted: a code of that step or an earlier one is
-- refused. Recovery: without it a restart would accept a used code again.
CREATE TABLE one_time_code (
    id              INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    secret          TEXT NOT NULL,
    algorithm       TEXT NOT NULL,
    digits          INTEGER NOT NULL,
    period_seconds  INTEGER NOT NULL,
    confirmed_at    INTEGER,
    last_step       INTEGER
);

-- The recovery codes that stand in for a one-time code, each accepted once.
-- Only the SHA-256 hash of a code is stored. A used code keeps its row until
-- the codes are made again or one-time codes are turned off; both delete every
-- row, so the table never holds more than one set.
CREATE TABLE one_time_recovery_codes (
    code_hash  BLOB PRIMARY KEY NOT NULL,
    used_at    INTEGER
);

-- The operator's passkeys, each kept until the operator removes it. A login
-- reset leaves them. `rp_id` is the host the passkey was made for and
-- `user_handle` the account id its authenticator holds. `credential` is one
-- opaque value in the format `credential_format` names, of a bounded size: the
-- public key, the signature counter and the backup state, rewritten after each
-- sign-in. No list reads it and nothing is looked up by its contents.
CREATE TABLE passkeys (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    credential_id      BLOB NOT NULL,
    name               TEXT NOT NULL,
    rp_id              TEXT NOT NULL,
    user_handle        BLOB NOT NULL,
    created_at         INTEGER NOT NULL,
    last_used_at       INTEGER,
    credential_format  INTEGER NOT NULL,
    credential         BLOB NOT NULL
);

CREATE UNIQUE INDEX idx_passkeys_credential ON passkeys(credential_id);

-- Whether a host has a passkey, and which ones.
CREATE INDEX idx_passkeys_rp ON passkeys(rp_id, id);
