-- The router may bootstrap on the System DNS profile, whose id is 0.
ALTER TABLE i2p_router_settings
    DROP CONSTRAINT i2p_router_settings_dns_profile_id_check,
    ADD CONSTRAINT i2p_router_settings_dns_profile_id_check CHECK (dns_profile_id >= 0);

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
