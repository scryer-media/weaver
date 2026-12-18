-- Existing saved limits remain explicit, even if equal to a former default.
-- The four flags distinguish operator choices from the current machine's plan.
ALTER TABLE i2p_router_settings ADD COLUMN auto_memory INTEGER NOT NULL DEFAULT 0 CHECK (auto_memory IN (0,1));
ALTER TABLE i2p_router_settings ADD COLUMN auto_tcp INTEGER NOT NULL DEFAULT 0 CHECK (auto_tcp IN (0,1));
ALTER TABLE i2p_router_settings ADD COLUMN auto_udp INTEGER NOT NULL DEFAULT 0 CHECK (auto_udp IN (0,1));
ALTER TABLE i2p_router_settings ADD COLUMN auto_addresses INTEGER NOT NULL DEFAULT 0 CHECK (auto_addresses IN (0,1));
