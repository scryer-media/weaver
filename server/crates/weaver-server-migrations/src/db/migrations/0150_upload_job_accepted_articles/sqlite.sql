-- The distinct articles of an upload job a server accepted, earlier runs
-- included, as its last run ended. Jobs kept from before read 0 until a run
-- ends again; nothing to backfill.
ALTER TABLE upload_jobs ADD COLUMN accepted_articles INTEGER NOT NULL DEFAULT 0;
