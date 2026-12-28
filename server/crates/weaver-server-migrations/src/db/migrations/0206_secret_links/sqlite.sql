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

-- The named secrets in a script job's plain inputs, whose text says where each
-- goes. A saved job takes its rows' place, and they leave with it: there are
-- no more than its own inputs can name. A secret that is an input as a whole
-- is linked by the input's own row.
CREATE TABLE script_instance_input_secrets (
    instance_id TEXT NOT NULL REFERENCES script_instances (id) ON DELETE CASCADE,
    secret_id   TEXT NOT NULL REFERENCES secrets (id) ON DELETE RESTRICT,
    PRIMARY KEY (instance_id, secret_id)
);
CREATE INDEX script_instance_input_secrets_secret
    ON script_instance_input_secrets (secret_id);

-- The named secrets in the paths of a DNS server list's servers. A saved list
-- takes its rows' place, and they leave with it: there are no more than its
-- own servers can name.
CREATE TABLE dns_server_list_secrets (
    server_list_id INTEGER NOT NULL
        REFERENCES dns_server_lists (id) ON DELETE CASCADE,
    secret_id      TEXT NOT NULL REFERENCES secrets (id) ON DELETE RESTRICT,
    PRIMARY KEY (server_list_id, secret_id)
);
CREATE INDEX dns_server_list_secrets_secret ON dns_server_list_secrets (secret_id);

-- The named secrets in a setting's text: the IP filter's address alone has
-- any. A saved setting takes its rows' place, and they leave with it: there
-- are no more than its own text can name.
CREATE TABLE setting_secrets (
    setting_key TEXT NOT NULL REFERENCES settings (key) ON DELETE CASCADE,
    secret_id   TEXT NOT NULL REFERENCES secrets (id) ON DELETE RESTRICT,
    PRIMARY KEY (setting_key, secret_id)
);
CREATE INDEX setting_secrets_secret ON setting_secrets (secret_id);
