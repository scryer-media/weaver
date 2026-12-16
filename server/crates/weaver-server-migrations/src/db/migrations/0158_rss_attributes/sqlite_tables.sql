-- The attributes a feed gives the jobs it adds, and those a rule gives
-- them, leave their rows for tables of their own: one row per pair, at its
-- index in the list, duplicates kept, the key exactly as stored. A list is
-- read by its owner's id in position order, and goes with its owner.
CREATE TABLE rss_feed_attributes (
    feed_id  INTEGER NOT NULL REFERENCES rss_feeds(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    key      TEXT NOT NULL,
    value    TEXT NOT NULL,
    PRIMARY KEY (feed_id, position)
);

CREATE TABLE rss_rule_attributes (
    rule_id  INTEGER NOT NULL REFERENCES rss_rules(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    key      TEXT NOT NULL,
    value    TEXT NOT NULL,
    PRIMARY KEY (rule_id, position)
);
