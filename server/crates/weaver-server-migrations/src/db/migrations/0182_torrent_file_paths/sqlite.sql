-- Which torrents list the file at a given path: what stops the removal, move or
-- rename of one torrent's file while another torrent lists the same file. One
-- row a file, at its index in the metainfo's listing, padding left out and empty
-- files kept.
--
-- `path_hash` is the first 16 bytes of BLAKE3 over the file's absolute path,
-- its folder as the filesystem spells it, case and Unicode form folded. Two
-- files may share one; a lookup confirms each hit against the torrent itself.
--
-- `file_index` is -1 in the one row of a torrent whose metainfo does not read:
-- its `path_hash` is of the folder its files are in, and it may list any file
-- under it. From 1 << 32 it is a file unpacking placed for a torrent being
-- removed with its files, by its place, so nothing lists that file anew.
--
-- Written in every transaction that stores where a torrent's files are or what
-- they are named, so the rows always equal its layout, and pruned with the
-- torrent's row. Rows of torrents stored before this table are filled in after
-- start-up, a batch at a time; `duplicate_backfill_state` holds how far that
-- got, under `torrent-file-paths/v1`. Without the rows a restart would open and
-- read every stored metainfo to know whether a file is another torrent's too.
CREATE TABLE torrent_file_paths (
    job_id     INTEGER NOT NULL REFERENCES torrents(job_id) ON DELETE CASCADE,
    file_index INTEGER NOT NULL,
    path_hash  BLOB NOT NULL CHECK (length(path_hash) = 16),
    PRIMARY KEY (job_id, file_index)
) WITHOUT ROWID;
CREATE INDEX idx_torrent_file_paths_path
    ON torrent_file_paths (path_hash, job_id);
