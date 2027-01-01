-- A failed poll stored before its cause was has its text alone. Its cause is not
-- known, so it takes the code of one that is not. Every failed poll since writes
-- its own code beside its text, and an answered one clears both.
--
-- One statement over the feeds the operator configured.
UPDATE rss_feeds
   SET last_fault = 'unknown'
 WHERE last_fault IS NULL AND last_error IS NOT NULL;
