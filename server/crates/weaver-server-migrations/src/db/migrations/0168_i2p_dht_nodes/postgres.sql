-- The nodes a route's I2P DHT table held, so a restart starts with them.
-- One row a node, keyed by the route's session key and the node's id. The
-- node's destination hash is sealed with the instance key, bound to the
-- route, the id and the port: 109 bytes (`enc:b1:`, nonce, 42 bytes of
-- binding and the 32-byte hash, tag). `query_port` is the port the node
-- takes queries on, and `answered_at` when it last answered or asked us,
-- in Unix seconds.
--
-- A save writes only what changed, at most every three hours and once as
-- the node stops. Retention: a save drops the rows of nodes the table let
-- go, rows not heard from for an hour, and the rows past the table's 799 a
-- route, the least recently heard first. A route's rows leave with the
-- route, and when its session runs with no I2P leg. A restart reads a
-- route's rows, newest first, through `idx_i2p_dht_node_heard`.
CREATE TABLE i2p_dht_node (
    route_key TEXT COLLATE "C" NOT NULL CHECK (length(route_key) = 16),
    node_id BYTEA NOT NULL CHECK (length(node_id) = 20),
    sealed_destination BYTEA NOT NULL CHECK (length(sealed_destination) = 109),
    query_port INTEGER NOT NULL CHECK (query_port BETWEEN 1 AND 65534),
    answered_at BIGINT NOT NULL CHECK (answered_at >= 0),
    PRIMARY KEY (route_key, node_id)
);
CREATE INDEX idx_i2p_dht_node_heard ON i2p_dht_node (route_key, answered_at);
