-- The router may bootstrap on the System DNS profile, whose id is 0.
CREATE TABLE i2p_router_settings_next (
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
    public_route BLOB CHECK (length(public_route) = 32),
    public_endpoint TEXT CHECK (length(public_endpoint) BETWEEN 3 AND 47 AND
        (public_endpoint IS NULL) = (public_route IS NULL)),
    reachability INTEGER NOT NULL CHECK (reachability IN (0,1,2)),
    relaying INTEGER NOT NULL CHECK (relaying IN (0,1)),
    relay_family BIGINT NOT NULL CHECK (relay_family IN (4,6)),
    relay_share_percent BIGINT NOT NULL CHECK (relay_share_percent BETWEEN 10 AND 90),
    relay_max_tunnels BIGINT NOT NULL CHECK (relay_max_tunnels BETWEEN 0 AND 25000),
    relay_stop_ms BIGINT NOT NULL CHECK (relay_stop_ms BETWEEN 0 AND 600000),
    dns_profile_id BIGINT CHECK (dns_profile_id >= 0),
    auto_memory INTEGER NOT NULL CHECK (auto_memory IN (0,1)),
    auto_tcp INTEGER NOT NULL CHECK (auto_tcp IN (0,1)),
    auto_udp INTEGER NOT NULL CHECK (auto_udp IN (0,1)),
    auto_addresses INTEGER NOT NULL CHECK (auto_addresses IN (0,1))
);
INSERT INTO i2p_router_settings_next (
    id, bandwidth_in_kib, bandwidth_out_kib, inherit_inbound, inherit_outbound,
    memory_mib, tcp_max_links, udp_max_links, max_addresses, ipv4,
    ipv6, listen_port, public_route, public_endpoint, reachability,
    relaying, relay_family, relay_share_percent, relay_max_tunnels, relay_stop_ms,
    dns_profile_id, auto_memory, auto_tcp, auto_udp, auto_addresses
)
SELECT
    id, bandwidth_in_kib, bandwidth_out_kib, inherit_inbound, inherit_outbound,
    memory_mib, tcp_max_links, udp_max_links, max_addresses, ipv4,
    ipv6, listen_port, public_route, public_endpoint, reachability,
    relaying, relay_family, relay_share_percent, relay_max_tunnels, relay_stop_ms,
    dns_profile_id, auto_memory, auto_tcp, auto_udp, auto_addresses
  FROM i2p_router_settings;
DROP TABLE i2p_router_settings;
ALTER TABLE i2p_router_settings_next RENAME TO i2p_router_settings;

-- Whether the operator has confirmed a route and a DNS profile for the
-- built-in I2P router, which it needs once before it is first enabled. One
-- row, and none means not yet.
CREATE TABLE i2p_first_enable (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    confirmed INTEGER NOT NULL CHECK (confirmed IN (0,1))
);

-- A built-in router that is enabled, or that has run and so has an identity,
-- has its settings already.
INSERT INTO i2p_first_enable (id, confirmed)
SELECT 1, 1
 WHERE EXISTS (SELECT 1 FROM i2p_router)
    OR EXISTS (
        SELECT 1 FROM proxy_profiles
         WHERE config LIKE '%"i2p_mode":"BuiltIn"%'
           AND config LIKE '%"enabled":true%'
    );
