-- Why a job's send to its SMB share failed.
--
-- `failure_code` is the cause as one word of a closed set, and `failure_file`
-- the file it was about, both copied when the job fails. Without the code a
-- restart would have only the entry's text, which is read by its words and
-- not by its cause; without the file it could not name it apart from that
-- text. Null for every entry that did not fail in a send and for those from
-- before this version, which show their text. They leave with the entry.
ALTER TABLE job_history ADD COLUMN failure_code TEXT;
ALTER TABLE job_history ADD COLUMN failure_file TEXT;
