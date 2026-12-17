-- Whether the torrent is on I2P: a tracker on I2P put it there, and it stays
-- after that tracker is gone. A torrent kept before reads its mark from its
-- trackers when it is restored.
ALTER TABLE torrents ADD COLUMN i2p BOOLEAN NOT NULL DEFAULT FALSE;
