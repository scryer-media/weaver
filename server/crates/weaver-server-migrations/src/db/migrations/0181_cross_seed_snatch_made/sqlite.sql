-- cross_seed_snatches.made_job_id: the torrent that was added for the item,
-- written with the torrent and with what came of the item, and gone with the
-- item's row. NULL for an item that none was added for. The torrent may be
-- removed since: its number is never given to another. Without the column, a
-- cross-seed found here again could not be told from one that was here before
-- its item was.
ALTER TABLE cross_seed_snatches ADD COLUMN made_job_id INTEGER;
