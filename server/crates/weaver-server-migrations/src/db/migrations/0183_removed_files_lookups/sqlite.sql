-- What a removal with files asks before it deletes: which history entries list
-- a file at one of its paths, and which torrents name one of the folders it
-- would leave empty as a directory of theirs. Neither column was in an index,
-- so each question read its whole table.
--
-- Indexes alone: their rows come and go with `job_history_files` and
-- `torrents`.
CREATE INDEX idx_job_history_files_path ON job_history_files (path);
CREATE INDEX idx_torrents_storage_dir ON torrents (storage_dir);
CREATE INDEX idx_torrents_files_dir ON torrents (files_dir)
    WHERE files_dir IS NOT NULL;
CREATE INDEX idx_torrents_save_path ON torrents (save_path)
    WHERE save_path IS NOT NULL;
CREATE INDEX idx_torrents_move_to ON torrents (move_to)
    WHERE move_to IS NOT NULL;
