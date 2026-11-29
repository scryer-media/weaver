-- The step before this one moved each torrent's metainfo and placed files
-- to their own tables; the row keeps neither.
ALTER TABLE torrents DROP COLUMN metainfo;
ALTER TABLE torrents DROP COLUMN outputs;
