-- Peer encryption gains a preferred mode, which dials encrypted first;
-- the mode stored as `prefer`, plain first, is now named `allowed`. One
-- statement per table: the global setting is one row by key, and each
-- tracker rule that set the mode is rewritten in place.
UPDATE settings SET value = 'allowed' WHERE key = 'torrent.encryption' AND value = 'prefer';
UPDATE tracker_rules SET encryption = 'allowed' WHERE encryption = 'prefer';
