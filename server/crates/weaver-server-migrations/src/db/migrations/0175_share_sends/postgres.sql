-- Finished jobs sent to an SMB share.
--
-- A category's share destination: the share its finished jobs are sent to
-- and the folder there, both set or both null. Without them a restart would
-- not know the job is to be sent. They leave with the category's row.
ALTER TABLE categories ADD COLUMN share_id BIGINT;
ALTER TABLE categories ADD COLUMN share_folder TEXT;

-- Whether a file sent to the share is read back and compared before its
-- local copy goes.
ALTER TABLE smb_shares ADD COLUMN verify_uploads BOOLEAN NOT NULL DEFAULT TRUE;

-- One row for each job being sent: the folder it claimed on the share, the
-- file in flight and where that file's upload stands. A restart goes on from
-- it. The row leaves in the transaction that takes the job out of the queue,
-- so there are never more rows than queued jobs. `checkpoint` is an opaque
-- value of at most 1 KiB that carries its own version. `sent` says every
-- file is on the share: a restart then finishes the job without reading its
-- local files, which may already be gone.
CREATE TABLE job_share_sends (
    job_id     BIGINT PRIMARY KEY NOT NULL,
    share_id   BIGINT NOT NULL,
    dest_dir   TEXT NOT NULL,
    file_rel   TEXT,
    checkpoint BYTEA,
    sent       BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at BIGINT NOT NULL
);

-- Where a sent job's files are, copied when it completes so the entry reads
-- the same after the share is deleted. Null for a job kept on this machine.
-- They leave with the entry.
ALTER TABLE job_history ADD COLUMN output_share_id BIGINT;
ALTER TABLE job_history ADD COLUMN output_share_host TEXT;
ALTER TABLE job_history ADD COLUMN output_share_name TEXT;
ALTER TABLE job_history ADD COLUMN output_share_path TEXT;
