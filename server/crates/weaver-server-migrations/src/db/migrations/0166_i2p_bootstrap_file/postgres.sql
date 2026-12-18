-- A single operator-uploaded SU3 survives restart until its source is replaced.
-- No server-side path is accepted or disclosed. The source holds its SHA-256.
CREATE TABLE i2p_bootstrap_file (
    source_id BIGINT PRIMARY KEY NOT NULL CHECK (source_id = 0)
        REFERENCES i2p_bootstrap_source(source_id) ON DELETE CASCADE,
    format_version BIGINT NOT NULL CHECK (format_version = 1),
    su3 BYTEA NOT NULL CHECK (length(su3) BETWEEN 1 AND 524288)
);
