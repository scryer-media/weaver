-- A torrent's metainfo and the files unpacking placed beside its own leave
-- its row, each for a table of its own keyed by the torrent: a list of
-- torrents reads their rows and no blob, and a page of placed files is read
-- by its key. Both are pruned with their torrent's row.
--
-- The metainfo exactly as the row held it, sealed (its `enc:b1:` prefix is
-- its format tag). No row while a magnet has none.
CREATE TABLE torrent_metainfo (
    job_id   INTEGER PRIMARY KEY NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    metainfo BLOB NOT NULL
);

-- Each file unpacking placed, relative to the directory the torrent's files
-- are in, at its place in the order they are kept; places may have gaps.
CREATE TABLE torrent_outputs (
    job_id INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    place  INTEGER NOT NULL,
    name   TEXT NOT NULL,
    PRIMARY KEY (job_id, place),
    UNIQUE (job_id, name)
) WITHOUT ROWID;
