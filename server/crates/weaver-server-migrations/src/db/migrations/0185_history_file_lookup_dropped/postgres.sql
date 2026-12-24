-- A removal with files no longer asks which history entries list a file, and
-- nothing else looks a listed file up by its path alone: an entry's files are
-- read by its job, the primary key's first column.
DROP INDEX idx_job_history_files_path;
