-- The files a job put on its SMB share, in path order, `ordinal` counting from
-- 0 and the path relative to the job's folder there. Written with the mark that
-- the job is sent, before its local copy goes.
--
-- Without it a restart could not tell what a sent job delivered: the local copy
-- is gone, and the share is not listed for a page. The page, its count and its
-- bytes read a range of the primary key. The rows leave with the history entry.
CREATE TABLE job_sent_files (
    job_id     INTEGER NOT NULL,
    ordinal    INTEGER NOT NULL,
    rel_path   TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    PRIMARY KEY (job_id, ordinal)
) WITHOUT ROWID;
