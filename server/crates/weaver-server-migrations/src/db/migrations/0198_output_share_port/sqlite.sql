-- The port of the server a job was sent to, copied beside its host.
--
-- Without it a restart could tell where a sent job is only from the saved
-- share, which may be changed or deleted since. Null for every entry that was
-- not sent and for those sent before this version. It leaves with the entry.
ALTER TABLE job_history ADD COLUMN output_share_port INTEGER;
