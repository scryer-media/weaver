-- The step before this one moved each feed's and each rule's attributes to
-- their own tables; neither row keeps them.
ALTER TABLE rss_feeds DROP COLUMN default_metadata;
ALTER TABLE rss_rules DROP COLUMN metadata;
