-- Which torrents hold a file of a given length, and which hold one of a given
-- v2 root and length: what finds the torrent another torrent's files match
-- without opening any metainfo, which is stored sealed. One row a file, at its
-- index in the metainfo's listing, padding and empty files left out.
--
-- Written in the transaction that stores the torrent's metainfo, and pruned
-- with the torrent's row. Rows of torrents stored before these tables are
-- filled in after start-up, a batch at a time; `duplicate_backfill_state`
-- holds how far that got, under `torrent-file-index/v1`. Without the rows a
-- restart would open and read every stored metainfo to answer either question.
--
-- Each index ends in the key, so a page of one length, or of one root and
-- length, is read in order from the index alone.
CREATE TABLE torrent_file_lengths (
    job_id     INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    length     INTEGER NOT NULL CHECK (length > 0),
    PRIMARY KEY (job_id, file_index)
) WITHOUT ROWID;
CREATE INDEX idx_torrent_file_lengths_length
    ON torrent_file_lengths (length, job_id, file_index);

-- `root` is the file's 32-byte v2 `pieces root`. A torrent with no v2 listing
-- has no row here.
CREATE TABLE torrent_file_roots (
    job_id     INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    root       BLOB NOT NULL CHECK (length(root) = 32),
    length     INTEGER NOT NULL CHECK (length > 0),
    PRIMARY KEY (job_id, file_index)
) WITHOUT ROWID;
CREATE INDEX idx_torrent_file_roots_root
    ON torrent_file_roots (root, length, job_id, file_index);
