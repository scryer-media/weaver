-- The name an operator gave a torrent, shown in place of its metainfo name
-- wherever a person reads one. NULL while it goes by its metainfo name; a
-- name equal to that one is not kept. Metadata arriving for a magnet
-- rewrites `name` and leaves this alone.
ALTER TABLE torrents ADD COLUMN custom_name TEXT;

-- Each file of a torrent an operator renamed, by its index in the torrent,
-- with the path it has under the torrent's folder now, components joined by
-- `/`. A file named as its metainfo names it has no row. Deleted in the
-- transactions that delete the torrent's held paths, and with its row;
-- a retiring torrent keeps them until its removal finishes. A new table,
-- empty until a rename writes it: nothing to backfill.
CREATE TABLE torrent_file_names (
    job_id     INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    name       TEXT NOT NULL,
    PRIMARY KEY (job_id, file_index)
) WITHOUT ROWID;
