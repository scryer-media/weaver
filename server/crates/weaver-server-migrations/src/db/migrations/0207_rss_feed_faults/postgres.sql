-- Why no answer came to a feed's last poll: the code of a cause of its route,
-- its address or the connection, so that the cause is known without its text.
-- Null when the last poll was answered, or failed for something else. A failed
-- poll writes it and an answered one clears it, so there is one to a feed. A
-- failure from before has its text alone until the feed is polled again.
--
-- What a restart loses without it: the cause of a failure already shown, until
-- the feed's next poll, which may be a day away.
ALTER TABLE rss_feeds ADD COLUMN last_fault TEXT;
