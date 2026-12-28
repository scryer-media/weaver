-- The named secrets a webhook is sent with, so that a secret in use is not
-- deleted and what uses it can be shown. One row for each part of a webhook
-- that links a secret; the text of the address, a header and the body says
-- where in it the value goes. A saved webhook takes its rows' place, and
-- they leave with it: there are no more than its own texts can name.
--
-- What a restart loses without each column: which secret is a webhook's
-- password or signing secret, which is written nowhere else, and for the
-- others what keeps a linked secret from being deleted.
--   slot       address, header, body, password or signing.
--   secret_id  the secret, which is not deleted while a row names it.
CREATE TABLE webhook_secrets (
    webhook_id INTEGER NOT NULL REFERENCES webhooks (id) ON DELETE CASCADE,
    slot       TEXT NOT NULL
        CHECK (slot IN ('address', 'header', 'body', 'password', 'signing')),
    secret_id  TEXT NOT NULL REFERENCES secrets (id) ON DELETE RESTRICT,
    PRIMARY KEY (webhook_id, slot, secret_id)
);
CREATE INDEX webhook_secrets_secret ON webhook_secrets (secret_id);

-- The named secrets a search source's request holds. A saved source takes its
-- rows' place, and they leave with it.
CREATE TABLE search_source_secrets (
    search_source_id INTEGER NOT NULL
        REFERENCES cross_seed_search_sources (id) ON DELETE CASCADE,
    secret_id        TEXT NOT NULL REFERENCES secrets (id) ON DELETE RESTRICT,
    PRIMARY KEY (search_source_id, secret_id)
);
CREATE INDEX search_source_secrets_secret ON search_source_secrets (secret_id);

-- The named secrets an RSS feed is asked with. A saved feed takes its rows'
-- place, and they leave with it: there are no more than its own URL can name,
-- and one besides.
--
-- What a restart loses without each column: which secret is a feed's
-- password, which is written nowhere else, and for its URL what keeps a
-- linked secret from being deleted.
--   slot       url or password.
--   secret_id  the secret, which is not deleted while a row names it.
CREATE TABLE rss_feed_secrets (
    feed_id   INTEGER NOT NULL REFERENCES rss_feeds (id) ON DELETE CASCADE,
    slot      TEXT NOT NULL CHECK (slot IN ('url', 'password')),
    secret_id TEXT NOT NULL REFERENCES secrets (id) ON DELETE RESTRICT,
    PRIMARY KEY (feed_id, slot, secret_id)
);
CREATE INDEX rss_feed_secrets_secret ON rss_feed_secrets (secret_id);
