-- The torrents whose files were placed as links to another torrent's files, one
-- row each. Written in the transaction that adds the torrent and removed with
-- its row, so it grows only as the torrents do.
--
-- What a restart loses without each column:
--   source_job_id  which torrent the files were linked from; NULL once that
--                  torrent is removed, which leaves this one whole.
--   link_kind      whether the files share their bytes with the source's: the
--                  torrent would be written to again, into the source's files.
--   origin         what asked for the torrent.
--
-- The index finds the rows of a source that is removed, and of one shown with
-- the torrents placed from it.
CREATE TABLE torrent_cross_seeds (
    job_id        INTEGER PRIMARY KEY NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    source_job_id INTEGER REFERENCES torrents(job_id) ON DELETE SET NULL,
    link_kind     TEXT NOT NULL,
    origin        TEXT NOT NULL
);
CREATE INDEX idx_torrent_cross_seeds_source
    ON torrent_cross_seeds (source_job_id);
