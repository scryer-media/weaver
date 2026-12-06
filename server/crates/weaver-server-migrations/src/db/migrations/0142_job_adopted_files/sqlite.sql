-- The files of an NZB job whose articles in hand were streamed from an
-- existing folder on disk as equal slices, not taken at their articles' own
-- offsets. Such a file never takes a real article beside its slices: a
-- restore fetches every one of these files that is not whole again. Written
-- with the job's graph checkpoint, in its transaction, and deleted wherever
-- the checkpoint's rows are. The primary key serves the one read, by job.
CREATE TABLE job_adopted_files (
    job_id     INTEGER NOT NULL,
    file_index INTEGER NOT NULL,
    PRIMARY KEY (job_id, file_index)
) WITHOUT ROWID;
