-- The I2P sites the operator marked as favourites, by the name the address book
-- gives each, at most 256 of them. Kept apart from the book, which is replaced
-- whole and emptied when browsing is disabled: a row stays until the operator
-- removes it, and is not listed while the book has no such name.
--
-- What a restart loses without each column: name, the operator's choice, which
-- nothing else holds. added_at, when it was made, in seconds of UTC.
CREATE TABLE i2p_site_favorites (
    name TEXT COLLATE "C" PRIMARY KEY NOT NULL CHECK (length(name) BETWEEN 5 AND 255),
    added_at BIGINT NOT NULL
);
