-- What asked for a cross-seed and what came of it, and the torrent files
-- fetched to make them.
--
-- cross_seed_snatches: one row for each item a source listed that a
-- cross-seed was asked for. The row is written before its .torrent is asked
-- for, so a tracker is never asked twice for one. Rows go 180 days after `at`,
-- and with the feed they are of. What a restart loses without each column:
--   origin, origin_id  whose item it is: a feed's rows go with it.
--   guid_hash          which item it is, as the BLAKE3 of its guid. The guid
--                      is never kept: it can be a link with a passkey in it.
--   state              whether its .torrent was asked for and came: it would
--                      be fetched again.
--   decision           what came of it; NULL until that is known. An item
--                      fetched and not decided is decided from the kept file.
--   info_hash_v1, _v2  which torrent the item is, once its file is read.
--   at                 when it was asked for: when the row goes.
--
-- cross_seed_snatch_metainfo: the .torrent of a row above, sealed with the
-- instance key and bounded as an added .torrent is. Read by its key only.
-- Rows go 30 days after `at`, and with their snatch.
--
-- torrent_cross_seeds.origin_id: which feed asked for a cross-seed; NULL for
-- one no feed did, and once that feed is removed.
CREATE TABLE cross_seed_snatches (
    origin       TEXT NOT NULL,
    origin_id    BIGINT NOT NULL,
    guid_hash    BYTEA NOT NULL,
    state        TEXT NOT NULL,
    decision     TEXT,
    info_hash_v1 BYTEA,
    info_hash_v2 BYTEA,
    at           BIGINT NOT NULL,
    PRIMARY KEY (origin, origin_id, guid_hash)
);
CREATE INDEX idx_cross_seed_snatches_at
    ON cross_seed_snatches (at DESC, origin, origin_id, guid_hash);

CREATE TABLE cross_seed_snatch_metainfo (
    origin    TEXT NOT NULL,
    origin_id BIGINT NOT NULL,
    guid_hash BYTEA NOT NULL,
    metainfo  BYTEA NOT NULL,
    at        BIGINT NOT NULL,
    PRIMARY KEY (origin, origin_id, guid_hash),
    FOREIGN KEY (origin, origin_id, guid_hash)
        REFERENCES cross_seed_snatches (origin, origin_id, guid_hash) ON DELETE CASCADE
);
CREATE INDEX idx_cross_seed_snatch_metainfo_at ON cross_seed_snatch_metainfo (at);

ALTER TABLE torrent_cross_seeds ADD COLUMN origin_id BIGINT;
CREATE INDEX idx_torrent_cross_seeds_origin
    ON torrent_cross_seeds (origin, origin_id);
