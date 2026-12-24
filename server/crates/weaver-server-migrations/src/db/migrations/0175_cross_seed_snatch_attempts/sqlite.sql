-- How often an item's .torrent was asked for, and when it may be again after
-- a request that failed. What a restart loses without each column:
--   attempts         how many requests were made: a tracker that fails them
--                    would be asked without end.
--   next_attempt_at  the wait after a failure: the item would be asked for
--                    again at its first sighting. NULL when no request is owed.
ALTER TABLE cross_seed_snatches ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE cross_seed_snatches ADD COLUMN next_attempt_at INTEGER;
