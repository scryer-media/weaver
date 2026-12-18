-- Each accepted name keeps its public I2P address and the validated
-- destination hash needed to load the runtime name table.
ALTER TABLE i2p_name RENAME TO i2p_name_legacy;

CREATE TABLE i2p_name (
    name TEXT COLLATE "C" PRIMARY KEY NOT NULL CHECK (length(name) BETWEEN 1 AND 255),
    destination TEXT NOT NULL CHECK (length(destination) IN (516, 524)),
    target TEXT COLLATE "C" NOT NULL CHECK (length(target) = 44)
);
