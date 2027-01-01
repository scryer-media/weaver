-- What the operator chose for browsing I2P sites through Weaver: one row, and
-- none means it was never turned on. bind is 0 for loopback and 1 for every
-- interface.
--
-- What a restart loses without each column: enabled, port and bind, the
-- operator's choices, so that the listener does not come back as it was;
-- username and password_hash, the login their browsers hold, of which the
-- password cannot be told again. Both are set when browsing is first enabled.
CREATE TABLE i2p_browsing_settings (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    enabled INTEGER NOT NULL CHECK (enabled IN (0,1)),
    port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
    bind INTEGER NOT NULL CHECK (bind IN (0,1)),
    username TEXT CHECK (length(username) BETWEEN 1 AND 64),
    password_hash BYTEA CHECK (octet_length(password_hash) = 32),
    CHECK ((username IS NULL) = (password_hash IS NULL))
);

-- The I2P site names of the last signed address book fetched, each with the
-- hash its .b32.i2p name spells. Replaced whole by the next one and emptied
-- when browsing is disabled, so it grows with the book alone. Without it no
-- name of the book resolves until the book is fetched again.
CREATE TABLE i2p_address_book (
    name TEXT COLLATE "C" PRIMARY KEY NOT NULL CHECK (length(name) BETWEEN 5 AND 255),
    b32 TEXT NOT NULL CHECK (length(b32) = 52)
);

-- The release the rows above are of and when it was fetched, in seconds of
-- UTC. Without it the same book is fetched again and an older one is taken.
CREATE TABLE i2p_address_book_release (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    release BIGINT NOT NULL CHECK (release BETWEEN 1 AND 4294967295),
    fetched_at BIGINT NOT NULL
);
