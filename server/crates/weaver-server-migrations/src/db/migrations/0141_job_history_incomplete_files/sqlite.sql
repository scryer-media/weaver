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
