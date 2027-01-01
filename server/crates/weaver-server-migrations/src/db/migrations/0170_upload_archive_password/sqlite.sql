-- A Usenet upload's 7z archive password. `password_in_nzb` on the job row
-- is null when the archive has no password, 1 when the NZB names it, 0 when
-- it does not; job lists read it with the row. The password itself is kept
-- apart, sealed with the instance key, and read by job id only: when a run
-- starts or resumes, and when an Admin key asks for it. One row a job, which
-- leaves with the job.
ALTER TABLE upload_jobs ADD COLUMN password_in_nzb INTEGER;
CREATE TABLE upload_job_passwords (
    job_id           INTEGER PRIMARY KEY NOT NULL,
    password         TEXT NOT NULL
);
