-- A removal of a torrent with its files takes every file it lists, whoever
-- made it: what was on disk before the torrent is read by nothing.
ALTER TABLE torrents DROP COLUMN adopted;
