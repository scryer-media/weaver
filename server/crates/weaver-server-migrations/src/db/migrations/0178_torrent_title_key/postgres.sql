-- What a torrent's name says it is, as the first 16 bytes of the BLAKE3 of
-- its title and its season, episodes, day or year: what tells whether a
-- release that is announced may be a torrent held here, from its name alone
-- and before its .torrent is asked for. NULL for a name that says nothing and
-- for a torrent stored before the column, until the pass after start-up has
-- come to it. NULL is like no name.
--
-- Written in the statement or transaction that stores the name.
-- `duplicate_backfill_state` holds how far the pass got under
-- `torrent-title-key/v1`. Without the column a restart loses the key of every
-- torrent: the name of each would be read and parsed again to answer the
-- first announce.
ALTER TABLE torrents ADD COLUMN title_key BYTEA;
CREATE INDEX idx_torrents_title_key
    ON torrents (title_key, job_id)
    WHERE completed_at_ms IS NOT NULL;
