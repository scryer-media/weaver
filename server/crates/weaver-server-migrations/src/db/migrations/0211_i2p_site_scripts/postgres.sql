-- Whether each I2P site runs its scripts where Weaver shows it, by the host it
-- is opened at, as the operator chose: scripts is 1 where it does. A host
-- without a row is one the operator is still to be asked about. At most 4096
-- are held: setting one past that takes away the one set longest ago, which is
-- then asked about again.
--
-- What a restart loses without each column: name and scripts, the operator's
-- choice, which nothing else holds. set_at, when it was last made, in seconds
-- of UTC, which orders what goes first.
CREATE TABLE i2p_site_scripts (
    name TEXT COLLATE "C" PRIMARY KEY NOT NULL CHECK (length(name) BETWEEN 5 AND 255),
    scripts INTEGER NOT NULL CHECK (scripts IN (0,1)),
    set_at BIGINT NOT NULL
);

CREATE INDEX i2p_site_scripts_set_at ON i2p_site_scripts (set_at, name);

-- A site whose scripts were turned off keeps them off.
INSERT INTO i2p_site_scripts (name, scripts, set_at)
SELECT name, 0, added_at FROM i2p_site_scripts_off;

DROP TABLE i2p_site_scripts_off;
