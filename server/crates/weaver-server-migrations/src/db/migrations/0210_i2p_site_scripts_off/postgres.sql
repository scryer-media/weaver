-- The I2P sites whose scripts the operator turned off, by the host each is
-- opened at, at most 1024 of them. A host without a row has its scripts on, and
-- one with a row need not be in the address book: a row stays until the operator
-- turns the site's scripts on again.
--
-- What a restart loses without each column: name, the operator's choice, which
-- nothing else holds. added_at, when it was made, in seconds of UTC.
CREATE TABLE i2p_site_scripts_off (
    name TEXT COLLATE "C" PRIMARY KEY NOT NULL CHECK (length(name) BETWEEN 5 AND 255),
    added_at BIGINT NOT NULL
);
