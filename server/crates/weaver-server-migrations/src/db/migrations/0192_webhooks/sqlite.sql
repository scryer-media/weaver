-- The webhooks an operator saved: where Weaver sends a request when an event
-- they chose is raised. At most 100, each kept until it is removed; what is
-- owed to one and what became of it are in script_event_queue and
-- script_outputs, under its id.
--
-- What a restart loses without each column: it is what the operator entered.
--   name, enabled   what it is called, and whether it is sent anything.
--   method          post, put or get.
--   address         where it is sent, sealed with the instance key: an address
--                   may hold a token anywhere past its host.
--   destination     the scheme, host and port of the address, which is what is
--                   shown wherever the address is not opened.
--   route_kind      whose saved route it leaves on: outbound,
--                   cross_seed_search or rss_feed.
--   route_feed      the feed whose route it is; NULL for another kind. The
--                   feed is not deleted while a row names it.
--   content_type    json, form or text.
--   body_template   the message; NULL sends the default one.
--   username, password  for HTTP Basic, the password sealed; NULL for none.
--   signing_secret  what a message is signed with, sealed; NULL for none.
--   created_at, updated_at  when the operator saved it, in milliseconds.
CREATE TABLE webhooks (
    id             INTEGER PRIMARY KEY NOT NULL,
    name           TEXT NOT NULL,
    enabled        INTEGER NOT NULL,
    method         TEXT NOT NULL,
    address        TEXT NOT NULL,
    destination    TEXT NOT NULL,
    route_kind     TEXT NOT NULL,
    route_feed     INTEGER,
    content_type   TEXT NOT NULL,
    body_template  TEXT,
    username       TEXT,
    password       TEXT,
    signing_secret TEXT,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL
);
CREATE INDEX webhooks_route_feed ON webhooks (route_feed);

-- The headers a webhook adds, in the operator's order. The value is sealed
-- with the instance key.
CREATE TABLE webhook_headers (
    webhook_id INTEGER NOT NULL REFERENCES webhooks (id) ON DELETE CASCADE,
    position   INTEGER NOT NULL,
    name       TEXT NOT NULL,
    value      TEXT NOT NULL,
    PRIMARY KEY (webhook_id, position)
);

-- The events a webhook is sent for, by the name scripts know them by.
CREATE TABLE webhook_events (
    webhook_id INTEGER NOT NULL REFERENCES webhooks (id) ON DELETE CASCADE,
    event      TEXT NOT NULL,
    PRIMARY KEY (webhook_id, event)
);
