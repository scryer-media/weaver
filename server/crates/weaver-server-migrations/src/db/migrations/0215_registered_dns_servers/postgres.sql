-- The DNS servers that came with the last key registered for a proxy made from
-- a VPN account's server: their addresses, comma separated, ten at most. NULL
-- for a proxy no key was registered for, and for one registered before this
-- column, until its next key. Goes with the proxy's row.
--
-- What a restart loses without it: whether the DNS servers a proxy lists are
-- the ones its server gave or the operator's own. A new key replaces the first
-- and must keep the second.
ALTER TABLE proxy_profiles ADD COLUMN registered_dns_servers TEXT;
