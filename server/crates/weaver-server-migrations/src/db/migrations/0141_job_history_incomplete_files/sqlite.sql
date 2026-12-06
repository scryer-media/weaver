-- The files a finished NZB job left in its output that are not whole:
-- damaged, unrepaired, withheld or unchecked, each as a path relative to the
-- job's output folder, under the name it has there. Every other file the
-- folder holds is a completed file. Written with the history row, in place
-- of any earlier list, and deleted with it. The primary key serves every
-- read, which looks up given paths of one job.
CREATE TABLE job_history_incomplete_files (
    job_id INTEGER NOT NULL,
    path   TEXT NOT NULL,
    PRIMARY KEY (job_id, path)
) WITHOUT ROWID;

-- Whether the job's history row came with that list. A partial job without
-- one, finished before the list was kept or archived at start-up from its
-- active row alone, cannot say which of its files are whole.
ALTER TABLE job_history ADD COLUMN incomplete_files_recorded INTEGER NOT NULL DEFAULT 0;

-- The files a torrent's job held whole as it went to history, from the
-- torrent's own file list: the files it wanted and had, in the order the
-- torrent lists them, then what its unpacking placed beside them. Each is a
-- path relative to `job_history.completed_files_root`. Written with the
-- history row, in place of any earlier list, and deleted with it. Pages are
-- read by the primary key.
CREATE TABLE job_history_completed_files (
    job_id  INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    path    TEXT NOT NULL,
    PRIMARY KEY (job_id, ordinal)
) WITHOUT ROWID;

-- The folder a torrent's completed files are listed under; set only when
-- its history row came with that list.
ALTER TABLE job_history ADD COLUMN completed_files_root TEXT;
