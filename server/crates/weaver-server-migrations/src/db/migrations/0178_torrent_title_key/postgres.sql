-- What a torrent's name is compared by, as the first 16 bytes of the BLAKE3
-- of its letters and digits: what tells whether a release that is announced
-- may be a torrent held here, from its name alone and before its .torrent is
-- asked for. What the name of a torrent of one file ends in as the file's
-- does is no part of it. NULL for a name with neither, for a magnet stored
-- before the column until its metainfo is known, and for any other torrent
-- stored before it until the pass that indexes its files has come to it.
-- NULL is like no name.
--
-- Written in the statement or transaction that stores the name, and by that
-- pass with the rows of the files. Without the column a restart loses the key
-- of every torrent: the name and the metainfo of each would be read again to
-- answer the first announce.
ALTER TABLE torrents ADD COLUMN title_key BYTEA;
CREATE INDEX idx_torrents_title_key
    ON torrents (title_key, job_id)
    WHERE completed_at_ms IS NOT NULL;
