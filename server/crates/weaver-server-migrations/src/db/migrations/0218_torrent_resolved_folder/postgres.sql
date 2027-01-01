-- Where a torrent's save folder led when Weaver last wrote or checked there: the
-- folder's own path, every link on the way followed. A start compares it with
-- where the folder leads then, and holds a torrent whose folder leads elsewhere.
-- What a restart loses without the column: that the folder was ever another one,
-- so a folder exchanged while Weaver was stopped would be written to and served
-- from unseen. No query filters or sorts by it.
--
-- A torrent stored before this has none; its first start takes where the folder
-- leads then. A folder that is not there yet, or is on a share, has none.
ALTER TABLE torrents ADD COLUMN resolved_dir TEXT;

-- The same for the folder a finished torrent's files are in, copied as the
-- torrent goes to history and read as one of its files is downloaded. Rows
-- written before this stay NULL and are not checked.
ALTER TABLE job_history ADD COLUMN completed_files_resolved TEXT;
