-- The starter list Weaver was built with is in use on its own, and the rows
-- of i2p_bootstrap_source, i2p_bootstrap_signer and i2p_name are the
-- operator's own list, which adds to it. What was accepted before stays, as
-- that own list. One row, and none means the defaults.
CREATE TABLE i2p_list_settings (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    auto_update INTEGER NOT NULL CHECK (auto_update IN (0,1)),
    built_in_disabled INTEGER NOT NULL CHECK (built_in_disabled IN (0,1))
);

-- The newest signed list fetched since, with the bundle that proves it. It is
-- verified again whenever it is read. One row, read by its key. Its release
-- only ever rises.
CREATE TABLE i2p_signed_list (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    release BIGINT NOT NULL CHECK (release BETWEEN 1 AND 4294967295),
    list BYTEA NOT NULL CHECK (octet_length(list) BETWEEN 1 AND 1048576),
    bundle BYTEA NOT NULL CHECK (octet_length(bundle) BETWEEN 1 AND 65536)
);

-- The highest release seen is now the row above, or the built-in list's.
DELETE FROM settings WHERE key = 'i2p_starter_release';
