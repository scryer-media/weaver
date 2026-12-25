-- What a torrent's name is compared by, as the first 16 bytes of the BLAKE3
-- of its letters and digits: what tells whether a release that is announced
-- may be a torrent held here, from its name alone and before its .torrent is
-- asked for. `title_key_bare` is the same of the name of a torrent of one
-- file without what it ends in as the file's does, which an announce may
-- leave out; NULL for any other. Both are NULL for a name with no letter or
-- digit, for a magnet stored before the columns until its metainfo is known,
-- and for any other torrent stored before them until the pass that indexes
-- its files has come to it. NULL is like no name.
--
-- Written in the statement or transaction that stores the name, and by that
-- pass with the rows of the files. Without the columns a restart loses the keys
-- of every torrent: the name and the metainfo of each would be read again to
-- answer the first announce.
ALTER TABLE torrents ADD COLUMN title_key BYTEA;
ALTER TABLE torrents ADD COLUMN title_key_bare BYTEA;
CREATE INDEX idx_torrents_title_key
    ON torrents (title_key, job_id)
    WHERE completed_at_ms IS NOT NULL;
CREATE INDEX idx_torrents_title_key_bare
    ON torrents (title_key_bare, job_id)
    WHERE completed_at_ms IS NOT NULL;
-- The same of those whose download did not end yet: a release announced
-- before the torrent it may be is whole is kept until that one is.
CREATE INDEX idx_torrents_title_key_unfinished
    ON torrents (title_key, job_id)
    WHERE completed_at_ms IS NULL;
CREATE INDEX idx_torrents_title_key_bare_unfinished
    ON torrents (title_key_bare, job_id)
    WHERE completed_at_ms IS NULL;
