-- Whether the operator set the torrent to super-seed. A check that ends
-- short of a seed turns it off.
ALTER TABLE torrents ADD COLUMN super_seeding INTEGER NOT NULL DEFAULT 0;
