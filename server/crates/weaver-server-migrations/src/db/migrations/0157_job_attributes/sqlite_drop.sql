-- The step before this one moved each queued job's and each torrent's
-- attributes to their own table; neither row keeps them. The index that
-- found a sealed archive password in the queue's JSON goes with it: the
-- key's index on the attribute rows serves that read.
DROP INDEX IF EXISTS idx_active_jobs_validated_archive_password;
ALTER TABLE active_jobs DROP COLUMN metadata;
ALTER TABLE torrents DROP COLUMN metadata;
