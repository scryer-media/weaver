-- The step before this one moved each torrent's saved peers and bans to
-- their own tables; the ledger row keeps none of them.
ALTER TABLE torrent_counters DROP COLUMN peers;
ALTER TABLE torrent_counters DROP COLUMN banned_peers;
ALTER TABLE torrent_counters DROP COLUMN found_peers;
