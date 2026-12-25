-- Why a job failed, or what a partial delivery lacks, as one code of a closed
-- set. Null for a job that did not fail. The words beside it stay what the
-- operator reads.
--
-- Without the code a restart would have only the words: whether a failed
-- job's next duplicate is tried, what the SABnzbd and NZBGet clients are told
-- and what the usage figures count it under could then only be guessed from
-- them. The history column takes the place of `failure_kind`, which held the
-- NZBGet clients' own classes. The upgrade step fills the rows written before.
-- No query filters or sorts on either column. The code leaves with its row.
ALTER TABLE job_history RENAME COLUMN failure_kind TO failure_cause;
ALTER TABLE active_jobs ADD COLUMN failure_cause TEXT;
