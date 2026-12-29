-- The icon of each I2P site last shown by Weaver, by the host it was opened at,
-- as the site sent it and unpacked: at most 65536 bytes of an image. kind is 0
-- for PNG, 1 for ICO, 2 for GIF, 3 for JPEG and 4 for WebP. At most 1024 are
-- held: saving one past that takes away the one saved longest ago. That of a
-- favourite the address book does not have goes with the favourite.
--
-- What a restart loses without each column: name, kind and bytes, the icon
-- itself, until the site is opened again. hash, the SHA-256 of bytes, which
-- tells without reading them that the same icon came again. saved_at, when it
-- last changed, in seconds of UTC, which orders what goes first and tells a
-- browser of a new one. No list reads bytes.
CREATE TABLE i2p_site_icons (
    name TEXT COLLATE "C" PRIMARY KEY NOT NULL CHECK (length(name) BETWEEN 5 AND 255),
    kind INTEGER NOT NULL CHECK (kind BETWEEN 0 AND 4),
    bytes BYTEA NOT NULL CHECK (octet_length(bytes) BETWEEN 1 AND 65536),
    hash BYTEA NOT NULL CHECK (octet_length(hash) = 32),
    saved_at BIGINT NOT NULL
);

CREATE INDEX i2p_site_icons_saved_at ON i2p_site_icons (saved_at, name);
