-- Weaver as an OAuth 2 authorization server: the apps that registered, the
-- links the operator allowed, and the codes and tokens those links hold. Only
-- SHA-256 hashes of codes and tokens are stored.
--
-- Retention:
--   Revoking a link deletes its grant with its tokens and codes in one
--   statement. So does a second use of a code or of a refresh token, and a
--   refresh with a token past its time.
--   Registering an app, issuing a code and rotating a refresh token each
--   delete up to 10 grants whose unused refresh token has expired.
--   Issuing a code deletes the expired codes.
--   Rotating a refresh token deletes the token rows of that grant whose
--   refresh_expires_at has passed.
--   Registering an app deletes the apps that hold no grant and are older than
--   24 hours, then the oldest without a grant past 100. An app that holds a
--   grant stays. Deleting an app deletes its rows in every table here.

-- A registered app. Recovery: without it a linked app is unknown after a
-- restart and cannot refresh.
CREATE TABLE oauth_clients (
    client_id    TEXT PRIMARY KEY NOT NULL,
    name         TEXT NOT NULL,
    client_uri   TEXT,
    software_id  TEXT,
    created_at   BIGINT NOT NULL
);

-- Which apps without a grant are the oldest.
CREATE INDEX idx_oauth_clients_created ON oauth_clients(created_at, client_id);

-- The addresses an app may be answered at, matched exactly.
CREATE TABLE oauth_client_redirect_uris (
    client_id     TEXT NOT NULL REFERENCES oauth_clients(client_id) ON DELETE CASCADE,
    redirect_uri  TEXT NOT NULL,
    PRIMARY KEY (client_id, redirect_uri)
);

-- One link the operator allowed. `scope` is 'read', 'control' or 'admin'.
CREATE TABLE oauth_grants (
    id            BIGSERIAL PRIMARY KEY,
    client_id     TEXT NOT NULL REFERENCES oauth_clients(client_id) ON DELETE CASCADE,
    redirect_uri  TEXT NOT NULL,
    scope         TEXT NOT NULL,
    created_at    BIGINT NOT NULL,
    last_used_at  BIGINT NOT NULL
);

CREATE INDEX idx_oauth_grants_client ON oauth_grants(client_id);

-- An authorization code. A used one keeps the grant it made until it expires,
-- so a second use can end that grant.
CREATE TABLE oauth_codes (
    code_hash       BYTEA PRIMARY KEY NOT NULL,
    client_id       TEXT NOT NULL REFERENCES oauth_clients(client_id) ON DELETE CASCADE,
    redirect_uri    TEXT NOT NULL,
    scope           TEXT NOT NULL,
    code_challenge  TEXT NOT NULL,
    expires_at      BIGINT NOT NULL,
    consumed_at     BIGINT,
    grant_id        BIGINT REFERENCES oauth_grants(id) ON DELETE CASCADE
);

CREATE INDEX idx_oauth_codes_client ON oauth_codes(client_id);
CREATE INDEX idx_oauth_codes_grant ON oauth_codes(grant_id);
CREATE INDEX idx_oauth_codes_expiry ON oauth_codes(expires_at);

-- An access and refresh token pair. `consumed_at` is when the refresh token
-- was exchanged for the next pair; the row stays until that token would have
-- expired, so a second use can end the grant.
CREATE TABLE oauth_tokens (
    id                  BIGSERIAL PRIMARY KEY,
    grant_id            BIGINT NOT NULL REFERENCES oauth_grants(id) ON DELETE CASCADE,
    refresh_hash        BYTEA NOT NULL,
    access_hash         BYTEA NOT NULL,
    access_expires_at   BIGINT NOT NULL,
    refresh_expires_at  BIGINT NOT NULL,
    created_at          BIGINT NOT NULL,
    consumed_at         BIGINT
);

-- A grant has one unused refresh token at a time.
CREATE UNIQUE INDEX idx_oauth_tokens_live ON oauth_tokens(grant_id) WHERE consumed_at IS NULL;
-- Which grants can no longer be used.
CREATE INDEX idx_oauth_tokens_expiry ON oauth_tokens(refresh_expires_at, grant_id)
    WHERE consumed_at IS NULL;
CREATE INDEX idx_oauth_tokens_grant ON oauth_tokens(grant_id, refresh_expires_at);
CREATE UNIQUE INDEX idx_oauth_tokens_refresh ON oauth_tokens(refresh_hash);
CREATE UNIQUE INDEX idx_oauth_tokens_access ON oauth_tokens(access_hash);
