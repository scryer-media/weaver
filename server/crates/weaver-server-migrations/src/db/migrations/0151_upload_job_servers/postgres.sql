-- The servers an upload job chose to post to, in the order it takes them, as
-- a JSON array of server ids; NULL for a job that posts to every server that
-- may post. Fixed when the job is made. Jobs kept from before chose none;
-- nothing to backfill.
ALTER TABLE upload_jobs ADD COLUMN servers TEXT;
