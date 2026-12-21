-- The singleton survives restarts until the operator resets the identity.
-- Its encrypted keys bind it to the route, port and published address.
CREATE TABLE i2p_router (
    router_id BIGINT PRIMARY KEY NOT NULL CHECK (router_id = 1),
    route_key BYTEA NOT NULL CHECK (length(route_key) = 32),
    format_version BIGINT NOT NULL CHECK (format_version BETWEEN 1 AND 4294967295),
    sealed_keys BYTEA NOT NULL CHECK (length(sealed_keys) BETWEEN 36 AND 4224),
    listen_port BIGINT NOT NULL CHECK (listen_port BETWEEN 1 AND 65535),
    published_address BYTEA CHECK (length(published_address) IN (6,18)),
    created_at BIGINT NOT NULL CHECK (created_at >= 0),
    last_shutdown_at BIGINT CHECK (last_shutdown_at >= 0)
);

-- Periodic saves retain only changes. The router removes expired and
-- excess rows in date and hash order, including after an unclean stop.
CREATE TABLE i2p_router_info (
    router_hash BYTEA PRIMARY KEY NOT NULL CHECK (length(router_hash) = 32),
    published_at BIGINT NOT NULL CHECK (published_at >= 0),
    format_version BIGINT NOT NULL CHECK (format_version BETWEEN 1 AND 4294967295),
    info BYTEA NOT NULL CHECK (length(info) BETWEEN 1 AND 3072)
);
CREATE INDEX i2p_router_info_age ON i2p_router_info (published_at, router_hash);

CREATE TABLE i2p_router_history (
    router_hash BYTEA PRIMARY KEY NOT NULL CHECK (length(router_hash) = 32),
    last_used_at BIGINT NOT NULL CHECK (last_used_at >= 0),
    format_version BIGINT NOT NULL CHECK (format_version BETWEEN 1 AND 4294967295),
    history BYTEA NOT NULL CHECK (length(history) BETWEEN 1 AND 256)
);
CREATE INDEX i2p_router_history_age ON i2p_router_history (last_used_at, router_hash);

-- Limits, accepted bootstrap material and names persist until replaced
-- or removed by the operator. No sources or signers are trusted by default.
CREATE TABLE i2p_router_settings (
    id BIGINT PRIMARY KEY NOT NULL CHECK (id = 1),
    bandwidth_in_kib BIGINT CHECK (bandwidth_in_kib BETWEEN 5 AND 10000000),
    bandwidth_out_kib BIGINT CHECK (bandwidth_out_kib BETWEEN 5 AND 10000000),
    inherit_inbound INTEGER NOT NULL CHECK (inherit_inbound IN (0,1)),
    inherit_outbound INTEGER NOT NULL CHECK (inherit_outbound IN (0,1)),
    memory_mib BIGINT NOT NULL CHECK (memory_mib BETWEEN 64 AND 4096),
    tcp_max_links BIGINT NOT NULL CHECK (tcp_max_links BETWEEN 8 AND 2000),
    udp_max_links BIGINT NOT NULL CHECK (udp_max_links BETWEEN 8 AND 4000),
    max_addresses BIGINT NOT NULL CHECK (max_addresses BETWEEN 1 AND 64),
    ipv4 INTEGER NOT NULL CHECK (ipv4 IN (0,1)),
    ipv6 INTEGER NOT NULL CHECK (ipv6 IN (0,1)),
    listen_port BIGINT CHECK (listen_port BETWEEN 1024 AND 65535),
    -- Only the operator's address for this route may be published after restart.
    public_route BYTEA CHECK (length(public_route) = 32),
    public_endpoint TEXT CHECK (length(public_endpoint) BETWEEN 3 AND 47 AND
        (public_endpoint IS NULL) = (public_route IS NULL)),
    reachability INTEGER NOT NULL CHECK (reachability IN (0,1,2)),
    relaying INTEGER NOT NULL CHECK (relaying IN (0,1)),
    relay_family BIGINT NOT NULL CHECK (relay_family IN (4,6)),
    relay_share_percent BIGINT NOT NULL CHECK (relay_share_percent BETWEEN 10 AND 90),
    relay_max_tunnels BIGINT NOT NULL CHECK (relay_max_tunnels BETWEEN 0 AND 25000),
    relay_stop_ms BIGINT NOT NULL CHECK (relay_stop_ms BETWEEN 0 AND 600000),
    dns_profile_id BIGINT CHECK (dns_profile_id > 0),
    -- Each flag marks a limit that follows the current machine's plan
    -- instead of the operator's saved value.
    auto_memory INTEGER NOT NULL CHECK (auto_memory IN (0,1)),
    auto_tcp INTEGER NOT NULL CHECK (auto_tcp IN (0,1)),
    auto_udp INTEGER NOT NULL CHECK (auto_udp IN (0,1)),
    auto_addresses INTEGER NOT NULL CHECK (auto_addresses IN (0,1))
);

CREATE TABLE i2p_bootstrap_source (
    source_id BIGINT PRIMARY KEY NOT NULL CHECK (source_id BETWEEN 0 AND 4294967295),
    position BIGINT UNIQUE NOT NULL CHECK (position BETWEEN 0 AND 31),
    kind TEXT NOT NULL CHECK (kind IN ('https','file')),
    location TEXT NOT NULL CHECK (length(location) BETWEEN 1 AND 2048),
    -- Who runs the source, as the list declares it. Sources that name one
    -- operator count as one, and a source with none counts as its own.
    operator TEXT CHECK (operator IS NULL OR length(operator) BETWEEN 1 AND 64)
);

CREATE TABLE i2p_bootstrap_signer (
    signer_id TEXT PRIMARY KEY NOT NULL CHECK (length(signer_id) BETWEEN 1 AND 255),
    certificate BYTEA NOT NULL CHECK (length(certificate) = 512),
    added_at BIGINT NOT NULL CHECK (added_at >= 0)
);

-- A single operator-uploaded SU3 survives restart until its source is replaced.
-- No server-side path is accepted or disclosed. The source holds its SHA-256.
CREATE TABLE i2p_bootstrap_file (
    source_id BIGINT PRIMARY KEY NOT NULL CHECK (source_id = 0)
        REFERENCES i2p_bootstrap_source(source_id) ON DELETE CASCADE,
    format_version BIGINT NOT NULL CHECK (format_version = 1),
    su3 BYTEA NOT NULL CHECK (length(su3) BETWEEN 1 AND 524288)
);

-- Each accepted name keeps its public I2P address and the validated
-- destination hash needed to load the runtime name table. `origin` says
-- whose the entry is: 0 from a list and never edited, 1 from a list and
-- edited by the operator, 2 set by the operator, 3 a listed name the
-- operator removed, which no list brings back and nothing resolves.
CREATE TABLE i2p_name (
    name TEXT COLLATE "C" PRIMARY KEY NOT NULL CHECK (length(name) BETWEEN 1 AND 255),
    destination TEXT NOT NULL CHECK (length(destination) IN (516, 524)),
    target TEXT COLLATE "C" NOT NULL CHECK (length(target) = 44),
    origin SMALLINT NOT NULL CHECK (origin IN (0, 1, 2, 3))
);
