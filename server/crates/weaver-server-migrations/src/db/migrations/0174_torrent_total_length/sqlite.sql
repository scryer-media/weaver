-- The bytes of a torrent's files, padding left out: what tells whether an item
-- of a feed may be a torrent held here, from the size the feed says of it and
-- before its .torrent is asked for. NULL while it is not known, which is
-- before a magnet's metainfo arrives and for a metainfo that does not read;
-- such a torrent is of no size.
--
-- Written in the transaction that stores the torrent's metainfo. The pass that
-- fills the file index of torrents stored before it fills this too, and is
-- made once more for it: `duplicate_backfill_state` holds how far it got under
-- `torrent-file-index/v2`. Without the column a restart loses every size: the
-- metainfo is stored sealed, so each would be opened and read again, or every
-- item of a feed fetched from its tracker to learn that nothing here is like
-- it.
ALTER TABLE torrents ADD COLUMN total_length INTEGER;
CREATE INDEX idx_torrents_total_length
    ON torrents (total_length)
    WHERE completed_at_ms IS NOT NULL;
