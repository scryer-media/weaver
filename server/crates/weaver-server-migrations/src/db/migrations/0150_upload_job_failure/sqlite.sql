-- How a failed upload job's run ended, beside its error code: the reason the
-- code was given and, when a part was not delivered or a server refused the
-- job, its last try (the server's host, the stage, the server's last reply,
-- and for a try of an article its Message-ID and its counts of sends and
-- Message-IDs; a try of no article, a refused login, has none of those
-- three). A last try is present when its stage is. Every column is bounded
-- at write. Jobs kept from before have none; nothing to backfill.
ALTER TABLE upload_jobs ADD COLUMN error_reason TEXT;
ALTER TABLE upload_jobs ADD COLUMN failed_server TEXT;
ALTER TABLE upload_jobs ADD COLUMN failed_message_id TEXT;
ALTER TABLE upload_jobs ADD COLUMN failed_stage TEXT;
ALTER TABLE upload_jobs ADD COLUMN failed_reply_code INTEGER;
ALTER TABLE upload_jobs ADD COLUMN failed_reply_text TEXT;
ALTER TABLE upload_jobs ADD COLUMN failed_sends INTEGER;
ALTER TABLE upload_jobs ADD COLUMN failed_message_ids INTEGER;
