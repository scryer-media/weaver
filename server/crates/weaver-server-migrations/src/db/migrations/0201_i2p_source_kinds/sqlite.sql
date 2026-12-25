-- An uploaded starter file is stored under its own kind, and a source that
-- is a path on the server leaves. SQLite changes a check only by building
-- the table again. The file's bytes go with their source, so both tables are
-- built beside the old ones, filled, then given their names: a rename
-- carries the reference between them. At most 32 rows and one file.
CREATE TABLE i2p_bootstrap_source_v201 (
    source_id BIGINT PRIMARY KEY NOT NULL CHECK (source_id BETWEEN 0 AND 4294967295),
    position BIGINT UNIQUE NOT NULL CHECK (position BETWEEN 0 AND 31),
    kind TEXT NOT NULL CHECK (kind IN ('https','upload')),
    location TEXT NOT NULL CHECK (length(location) BETWEEN 1 AND 2048),
    -- Who runs the source, as the list declares it. Sources that name one
    -- operator count as one, and a source with none counts as its own.
    operator TEXT CHECK (operator IS NULL OR length(operator) BETWEEN 1 AND 64)
);
INSERT INTO i2p_bootstrap_source_v201 (source_id, position, kind, location, operator)
    SELECT source_id, position, CASE kind WHEN 'file' THEN 'upload' ELSE kind END,
           location, operator
      FROM i2p_bootstrap_source
     WHERE kind <> 'file'
        OR (length(location) = 64 AND location NOT GLOB '*[^0-9a-fA-F]*');

-- A single operator-uploaded SU3 survives restart until its source is replaced.
-- No server-side path is accepted or disclosed. The source holds its SHA-256.
CREATE TABLE i2p_bootstrap_file_v201 (
    source_id BIGINT PRIMARY KEY NOT NULL CHECK (source_id = 0)
        REFERENCES i2p_bootstrap_source_v201(source_id) ON DELETE CASCADE,
    format_version BIGINT NOT NULL CHECK (format_version = 1),
    su3 BLOB NOT NULL CHECK (length(su3) BETWEEN 1 AND 524288)
);
INSERT INTO i2p_bootstrap_file_v201 (source_id, format_version, su3)
    SELECT source_id, format_version, su3 FROM i2p_bootstrap_file
     WHERE source_id IN (SELECT source_id FROM i2p_bootstrap_source_v201);

DROP TABLE i2p_bootstrap_file;
DROP TABLE i2p_bootstrap_source;
ALTER TABLE i2p_bootstrap_source_v201 RENAME TO i2p_bootstrap_source;
ALTER TABLE i2p_bootstrap_file_v201 RENAME TO i2p_bootstrap_file;
