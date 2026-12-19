// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Persisted physical route identity and validation of the saved router settings.

use super::super::{
    Configuration, DnsProfileKind, EgressBinding, I2pMode, NetworkRefusal, NetworkRuntime,
    builtin_dns, router, test_via,
};
use weaver_i2p_router::{Family, RouteKey};

// Persist only physical path identity. Tags, big-endian integers and
// length-delimited interface names are independent of Debug and serde.
pub(in super::super) fn path_key(config: &Configuration, egress: u32, prefix: &[u32]) -> RouteKey {
    use aws_lc_rs::digest::{Context, SHA256};
    let mut hash = Context::new(&SHA256);
    hash.update(b"i2p-v2");
    hash.update(&egress.to_be_bytes());
    match config.egresses.get(&egress).map(|e| &e.binding) {
        None => hash.update(&[0]),
        Some(EgressBinding::System) => hash.update(&[1]),
        Some(EgressBinding::Interface { name }) => {
            hash.update(&[2]);
            hash.update(&(name.len() as u64).to_be_bytes());
            hash.update(name.as_bytes());
        }
        Some(EgressBinding::SourceAddress { address }) => match address {
            std::net::IpAddr::V4(ip) => {
                hash.update(&[4]);
                hash.update(&ip.octets());
            }
            std::net::IpAddr::V6(ip) => {
                hash.update(&[6]);
                hash.update(&ip.octets());
            }
        },
    }
    for id in prefix {
        hash.update(&id.to_be_bytes());
        match config.profiles.get(id) {
            None => hash.update(&[0]),
            Some(profile) => {
                hash.update(&[1]);
                hash.update(&profile.revision.to_be_bytes());
            }
        }
    }
    RouteKey(hash.finish().as_ref().try_into().expect("SHA-256 length"))
}

// A refusal the caller reports by its code.
fn refused(refusal: NetworkRefusal) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidInput, refusal)
}

fn invalid_route() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        "incompatible built-in I2P route",
    )
}
impl NetworkRuntime {
    /// Whether `scope`'s torrent route has a path that ends in an enabled
    /// I2P profile, resolved as the route itself resolves its paths.
    pub fn torrent_route_reaches_i2p(&self, scope: super::super::TorrentScope) -> bool {
        self.torrent_route_ends_in_i2p(scope, |_| true)
    }
    /// Whether `scope`'s torrent route has a path that ends in an enabled
    /// I2P profile on the built-in router, whose leg carries datagrams, as
    /// UDP trackers on I2P need; an external router's leg carries none.
    pub fn torrent_route_carries_i2p_datagrams(&self, scope: super::super::TorrentScope) -> bool {
        self.torrent_route_ends_in_i2p(scope, |mode| mode == I2pMode::BuiltIn)
    }
    // Whether a path of `scope`'s torrent route ends in an enabled I2P
    // profile whose router `mode` takes.
    fn torrent_route_ends_in_i2p(
        &self,
        scope: super::super::TorrentScope,
        mode: impl Fn(I2pMode) -> bool,
    ) -> bool {
        let config = self.configuration.read().expect("network configuration");
        let Some(policy) = config
            .policies
            .get(&super::super::Consumer::Torrent(scope).key())
        else {
            return false;
        };
        test_via::paths(&policy.route(), &config.pools)
            .into_iter()
            .any(|(_, _, ids)| {
                ids.last()
                    .and_then(|last| config.profiles.get(last))
                    .is_some_and(|p| {
                        p.enabled && p.kind == super::super::ProxyKind::I2p && mode(p.i2p_mode)
                    })
            })
    }
    pub fn i2p_route_key(&self) -> std::io::Result<RouteKey> {
        self.i2p_path(None, false)
    }
    fn i2p_path(
        &self,
        endpoint: Option<(std::net::SocketAddr, Option<u16>)>,
        discover: bool,
    ) -> std::io::Result<RouteKey> {
        let config = self.configuration.read().expect("network configuration");
        let mut path = None;
        for policy in config.policies.values() {
            for (_, egress, ids) in test_via::paths(&policy.route(), &config.pools) {
                let Some((last, prefix)) = ids.split_last() else {
                    continue;
                };
                let Some(p) = config.profiles.get(last) else {
                    continue;
                };
                if p.i2p_mode != I2pMode::BuiltIn || !p.enabled {
                    continue;
                }
                if discover
                    && (!prefix.is_empty()
                        || !config.egresses.get(&egress).is_some_and(|e| e.enabled))
                {
                    return Err(invalid_route());
                }
                if let Some((addr, listen_port)) = endpoint {
                    if prefix.is_empty() && listen_port.is_some_and(|port| port != addr.port()) {
                        return Err(invalid_route());
                    }
                    if !router::public_endpoint(addr)
                        || !config.egresses.get(&egress).is_some_and(|e| e.enabled)
                        || prefix
                            .iter()
                            .any(|id| !config.profiles.get(id).is_some_and(|hop| hop.enabled))
                    {
                        return Err(invalid_route());
                    }
                    if let Some(exit) = prefix.last() {
                        let hop = config.profiles.get(exit).ok_or_else(invalid_route)?;
                        if !matches!(hop.port_forwarding(),weaver_tunnel::pipe::PortForwarding::Fixed(port) if port==addr.port())
                            || router::payload(Family::of(&addr), hop.mtu).is_none()
                            || !hop.tunnel_addresses.iter().any(|address| {
                                address
                                    .parse::<weaver_tunnel::IpCidr>()
                                    .is_ok_and(|cidr| cidr.address.is_ipv4() == addr.is_ipv4())
                            })
                        {
                            return Err(invalid_route());
                        }
                    }
                }
                let key = path_key(&config, egress, prefix);
                if path.replace(key).is_some_and(|k| k != key) {
                    return Err(invalid_route());
                }
            }
        }
        path.ok_or_else(invalid_route)
    }
    pub fn validate_i2p_settings(
        &self,
        value: &weaver_server_db::persistence::i2p::Settings,
    ) -> std::io::Result<()> {
        use weaver_server_db::persistence::i2p::Reachability;
        value.validate()?;
        if let Some(dns) = value.dns_profile_id {
            let config = self.configuration.read().expect("network configuration");
            let dns = u32::try_from(dns).map_err(|_| invalid_route())?;
            if !config
                .dns
                .profile(dns)
                .is_some_and(|p| p.selectable_as(DnsProfileKind::ProxyName))
            {
                return Err(invalid_route());
            }
            // The built-in proxies and the router bootstrap through one
            // resolver; the refusal says so by its code.
            if builtin_dns(&config.profiles)
                .map_err(refused)?
                .is_some_and(|id| id != dns)
            {
                return Err(refused(NetworkRefusal::BuiltInRouterPathConflict));
            }
        }
        if let Some(relay) = value.router.relay {
            if value.public_endpoint.is_none() && value.reachability == Reachability::Auto {
                self.i2p_path(None, true)?;
                return Ok(());
            }
            let (key, endpoint) = value.public_endpoint.ok_or_else(invalid_route)?;
            let current = self.i2p_path(Some((endpoint, value.listen_port)), false)?;
            if key != current
                || Family::of(&endpoint) != relay.family
                || value.reachability == Reachability::Firewalled
            {
                return Err(invalid_route());
            }
        }
        Ok(())
    }
}
