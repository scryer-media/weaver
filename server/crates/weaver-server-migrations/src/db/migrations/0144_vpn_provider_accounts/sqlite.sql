-- VPN provider accounts the operator linked in Settings > Proxies. A row
-- holds the tunnel settings of the WireGuard configuration pasted when
-- linking (private key included) and, for a provider with a sign-in, the
-- provider's session, both encrypted with the instance key; never a
-- password. A provider without a sign-in has no session. `servers_fetched_at`
-- is when the stored server list last changed and `servers_digest` names
-- that list, so a refresh that finds the same list writes nothing. Kept
-- until the operator unlinks the account.
CREATE TABLE vpn_provider_accounts (
    id                 INTEGER NOT NULL PRIMARY KEY,
    provider           TEXT NOT NULL,
    label              TEXT NOT NULL,
    session            TEXT,
    tunnel             TEXT NOT NULL,
    state              TEXT NOT NULL,
    servers_fetched_at INTEGER,
    servers_digest     TEXT,
    created_at         INTEGER NOT NULL
);

-- The WireGuard servers an account's provider lists, as last fetched, in
-- one shape for every provider. `endpoint` is the entry IPv4 address, or the
-- hostname where the provider gives none. A refresh replaces an account's
-- rows, and unlinking the account deletes them. The picker sorts by
-- country, city and name; the sort index serves that and the country and
-- city filters, and each flag has its own index.
CREATE TABLE vpn_provider_servers (
    account_id   INTEGER NOT NULL,
    endpoint     TEXT NOT NULL,
    entry_ipv4   TEXT,
    entry_ipv6   TEXT,
    hostname     TEXT NOT NULL,
    name         TEXT NOT NULL,
    country_code TEXT NOT NULL,
    country      TEXT NOT NULL,
    region       TEXT NOT NULL,
    city         TEXT NOT NULL,
    isp          TEXT NOT NULL,
    public_key   TEXT NOT NULL,
    port_forward INTEGER NOT NULL,
    free         INTEGER NOT NULL,
    secure_core  INTEGER NOT NULL,
    tor          INTEGER NOT NULL,
    stream       INTEGER NOT NULL,
    owned        INTEGER NOT NULL,
    dedicated    INTEGER NOT NULL,
    PRIMARY KEY (account_id, endpoint)
) WITHOUT ROWID;

CREATE INDEX idx_vpn_provider_servers_sort
    ON vpn_provider_servers (account_id, country, city, name, endpoint);
CREATE INDEX idx_vpn_provider_servers_region
    ON vpn_provider_servers (account_id, region);
CREATE INDEX idx_vpn_provider_servers_isp
    ON vpn_provider_servers (account_id, isp);
CREATE INDEX idx_vpn_provider_servers_port_forward
    ON vpn_provider_servers (account_id, port_forward);
CREATE INDEX idx_vpn_provider_servers_free
    ON vpn_provider_servers (account_id, free);
CREATE INDEX idx_vpn_provider_servers_secure_core
    ON vpn_provider_servers (account_id, secure_core);
CREATE INDEX idx_vpn_provider_servers_tor
    ON vpn_provider_servers (account_id, tor);
CREATE INDEX idx_vpn_provider_servers_stream
    ON vpn_provider_servers (account_id, stream);
CREATE INDEX idx_vpn_provider_servers_owned
    ON vpn_provider_servers (account_id, owned);
CREATE INDEX idx_vpn_provider_servers_dedicated
    ON vpn_provider_servers (account_id, dedicated);

-- The groups a provider puts each server in, such as "P2P". Replaced and
-- deleted with the account's servers.
CREATE TABLE vpn_provider_server_categories (
    account_id INTEGER NOT NULL,
    category   TEXT NOT NULL,
    endpoint   TEXT NOT NULL,
    PRIMARY KEY (account_id, category, endpoint)
) WITHOUT ROWID;

-- The provider server a proxy was made from. Not part of the settings a
-- proxy's revision covers; cleared when the account is unlinked.
ALTER TABLE proxy_profiles ADD COLUMN vpn_account_id BIGINT;
ALTER TABLE proxy_profiles ADD COLUMN vpn_endpoint TEXT;
CREATE INDEX idx_proxy_profiles_vpn_server
    ON proxy_profiles (vpn_account_id, vpn_endpoint);
