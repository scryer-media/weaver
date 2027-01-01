// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Persisted physical route identity and validation of the saved router settings.

use super::super::{
    Configuration, DnsProfileKind, EgressBinding, I2pMode, NetworkRefusal, NetworkRuntime,
    ProxyKind, ProxyProfile, RoutingPolicy, builtin_dns, router, test_via,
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

/// Why I2P router settings were refused, for a caller to decide on by
/// variant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum I2pSettingsRefusal {
    /// A value is outside what the router takes.
    Invalid,
    /// A refusal the caller reports by its code.
    Refused(NetworkRefusal),
    /// The settings do not fit the built-in router's saved route.
    Mismatch(I2pRouteMismatch),
}

impl From<I2pRouteMismatch> for I2pSettingsRefusal {
    fn from(cause: I2pRouteMismatch) -> Self {
        Self::Mismatch(cause)
    }
}

/// Why the saved I2P router settings do not fit the built-in router's
/// saved route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum I2pRouteMismatch {
    /// No saved route ends in an enabled built-in I2P proxy.
    NoPath,
    /// Saved routes end in built-in I2P proxies on different paths.
    PathsDiffer,
    /// Finding the public endpoint needs a direct path on an enabled
    /// egress.
    DiscoveryNeedsDirectPath,
    /// On a direct path, the listen port is not the public endpoint's.
    ListenPortDiffers,
    /// The public endpoint is not a public address with an unprivileged
    /// port.
    EndpointNotPublic,
    /// The path's egress, or a proxy on it, is turned off or gone.
    PathDisabled,
    /// The path's last proxy does not forward the endpoint's port, has no
    /// room for the router's packets at its MTU, or has no tunnel address
    /// of the endpoint's family.
    ExitUnfit,
    /// The router's DNS profile is not one that finds a proxy's address.
    DnsProfileUnfit,
    /// A relay is published with no public endpoint.
    EndpointMissing,
    /// The public endpoint was saved for a path other than the current one.
    EndpointStale,
    /// The public endpoint's family is not the relay's.
    FamilyDiffers,
    /// A relay is not published while the router is firewalled.
    Firewalled,
}

impl std::fmt::Display for I2pRouteMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoPath => "no saved route ends in an enabled built-in I2P proxy",
            Self::PathsDiffer => "built-in I2P proxies end saved routes on different paths",
            Self::DiscoveryNeedsDirectPath => {
                "finding the public endpoint needs a direct path on an enabled egress"
            }
            Self::ListenPortDiffers => "the listen port is not the public endpoint's port",
            Self::EndpointNotPublic => "the public endpoint is not a public address and port",
            Self::PathDisabled => "the built-in I2P path is turned off",
            Self::ExitUnfit => "the built-in I2P path's last proxy cannot carry the endpoint",
            Self::DnsProfileUnfit => "the I2P router's DNS profile cannot find proxy addresses",
            Self::EndpointMissing => "a published relay needs a public endpoint",
            Self::EndpointStale => "the public endpoint was saved for another path",
            Self::FamilyDiffers => "the public endpoint's family is not the relay's",
            Self::Firewalled => "a firewalled router publishes no relay",
        })
    }
}

impl std::error::Error for I2pRouteMismatch {}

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
        config
            .policies
            .get(&super::super::Consumer::Torrent(scope))
            .is_some_and(|policy| {
                Self::ends_in_i2p_in(&config, policy, |p| p.enabled && mode(p.i2p_mode))
            })
    }
    /// Whether a path of `policy` ends in an I2P profile, turned on or not:
    /// what such a route is for, whether or not it can carry anything now.
    pub fn policy_ends_in_i2p(&self, policy: &RoutingPolicy) -> bool {
        let config = self.configuration.read().expect("network configuration");
        Self::ends_in_i2p_in(&config, policy, |_| true)
    }
    // Whether a path of `policy` ends in an I2P profile that `takes` passes,
    // resolved as the route itself resolves its paths.
    fn ends_in_i2p_in(
        config: &Configuration,
        policy: &RoutingPolicy,
        takes: impl Fn(&ProxyProfile) -> bool,
    ) -> bool {
        test_via::paths(&policy.route(), &config.pools)
            .into_iter()
            .any(|(_, _, ids)| {
                ids.last()
                    .and_then(|last| config.profiles.get(last))
                    .is_some_and(|p| p.kind == ProxyKind::I2p && takes(p))
            })
    }
    /// The one path every saved route that ends in an enabled built-in I2P
    /// proxy takes, or why there is not one.
    pub fn i2p_route_key(&self) -> Result<RouteKey, I2pRouteMismatch> {
        let config = self.configuration.read().expect("network configuration");
        Self::i2p_path_in(&config, None, false)
    }
    fn i2p_path(
        &self,
        endpoint: Option<(std::net::SocketAddr, Option<u16>)>,
        discover: bool,
    ) -> Result<RouteKey, I2pRouteMismatch> {
        let config = self.configuration.read().expect("network configuration");
        Self::i2p_path_in(&config, endpoint, discover)
    }
    // The one path every saved route that ends in an enabled built-in I2P
    // proxy takes, checked for discovery or for the public `endpoint`.
    fn i2p_path_in(
        config: &Configuration,
        endpoint: Option<(std::net::SocketAddr, Option<u16>)>,
        discover: bool,
    ) -> Result<RouteKey, I2pRouteMismatch> {
        use I2pRouteMismatch::*;
        let mut path = None;
        for policy in config.saved_policies() {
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
                let egress_on = config.egresses.get(&egress).is_some_and(|e| e.enabled);
                if discover && (!prefix.is_empty() || !egress_on) {
                    return Err(DiscoveryNeedsDirectPath);
                }
                if let Some((addr, listen_port)) = endpoint {
                    if prefix.is_empty() && listen_port.is_some_and(|port| port != addr.port()) {
                        return Err(ListenPortDiffers);
                    }
                    if !router::public_endpoint(addr) {
                        return Err(EndpointNotPublic);
                    }
                    if !egress_on
                        || prefix
                            .iter()
                            .any(|id| !config.profiles.get(id).is_some_and(|hop| hop.enabled))
                    {
                        return Err(PathDisabled);
                    }
                    if let Some(exit) = prefix.last() {
                        let hop = config.profiles.get(exit).ok_or(PathDisabled)?;
                        if !matches!(hop.port_forwarding(),weaver_tunnel::pipe::PortForwarding::Fixed(port) if port==addr.port())
                            || router::payload(Family::of(&addr), hop.mtu).is_none()
                            || !hop.tunnel_addresses.iter().any(|address| {
                                address
                                    .parse::<weaver_tunnel::IpCidr>()
                                    .is_ok_and(|cidr| cidr.address.is_ipv4() == addr.is_ipv4())
                            })
                        {
                            return Err(ExitUnfit);
                        }
                    }
                }
                let key = path_key(config, egress, prefix);
                if path.replace(key).is_some_and(|k| k != key) {
                    return Err(PathsDiffer);
                }
            }
        }
        path.ok_or(NoPath)
    }
    pub fn validate_i2p_settings(
        &self,
        value: &weaver_server_db::persistence::i2p::Settings,
    ) -> Result<(), I2pSettingsRefusal> {
        use weaver_server_db::persistence::i2p::{I2pFault, Reachability};
        value.validate().map_err(|fault| match fault {
            I2pFault::Refused
            | I2pFault::NamesFull
            | I2pFault::RemovedFull
            | I2pFault::Storage
            | I2pFault::Interrupted => I2pSettingsRefusal::Invalid,
        })?;
        if let Some(dns) = value.dns_profile_id {
            let config = self.configuration.read().expect("network configuration");
            let dns = u32::try_from(dns).map_err(|_| I2pRouteMismatch::DnsProfileUnfit)?;
            if !config
                .dns
                .profile(dns)
                .is_some_and(|p| p.selectable_as(DnsProfileKind::ProxyName))
            {
                return Err(I2pRouteMismatch::DnsProfileUnfit.into());
            }
            // The built-in proxies and the router bootstrap through one
            // resolver; the refusal says so by its code.
            if builtin_dns(&config.profiles)
                .map_err(I2pSettingsRefusal::Refused)?
                .is_some_and(|id| id != dns)
            {
                return Err(I2pSettingsRefusal::Refused(
                    NetworkRefusal::BuiltInRouterPathConflict,
                ));
            }
        }
        if let Some(relay) = value.router.relay {
            if value.public_endpoint.is_none() && value.reachability == Reachability::Auto {
                self.i2p_path(None, true)?;
                return Ok(());
            }
            let (key, endpoint) = value
                .public_endpoint
                .ok_or(I2pRouteMismatch::EndpointMissing)?;
            let current = self.i2p_path(Some((endpoint, value.listen_port)), false)?;
            if key != current {
                return Err(I2pRouteMismatch::EndpointStale.into());
            }
            if Family::of(&endpoint) != relay.family {
                return Err(I2pRouteMismatch::FamilyDiffers.into());
            }
            if value.reachability == Reachability::Firewalled {
                return Err(I2pRouteMismatch::Firewalled.into());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::{Configuration, NetworkRuntime};
    use super::{I2pRouteMismatch, path_key};
    use crate::proxies::{
        Consumer, EgressInterface, LegPath, ProxyProfile, RouteLeg, RoutingPolicy, Rung,
        SYSTEM_EGRESS_ID, TorrentScope,
    };
    use std::collections::{HashMap, HashSet};

    // One saved route to a built-in I2P proxy, direct on the System egress.
    fn configuration() -> Configuration {
        let proxy: ProxyProfile = weaver_json::from_value(weaver_json::json!({
            "id": 10, "name": "i2p", "kind": "I2p", "enabled": true,
            "host": "", "port": 0, "tunnel_addresses": [], "mtu": 1500,
            "timeout_seconds": 5, "revision": 1, "i2p_mode": "BuiltIn"
        }))
        .unwrap();
        Configuration {
            consumers: HashSet::new(),
            consumer_labels: Vec::new(),
            egresses: HashMap::from([(SYSTEM_EGRESS_ID, EgressInterface::system())]),
            profiles: HashMap::from([(10, proxy)]),
            pools: HashMap::new(),
            policies: HashMap::from([(
                Consumer::Torrent(TorrentScope::Default),
                RoutingPolicy {
                    legs: vec![RouteLeg {
                        egress_id: SYSTEM_EGRESS_ID,
                        weight: 100,
                        path: LegPath::Ladder {
                            rungs: vec![Rung::Proxy { id: 10 }],
                            direct_fallback: false,
                        },
                    }],
                    ..Default::default()
                },
            )]),
            ownerless: Vec::new(),
            warnings: HashMap::new(),
            before_budget: HashMap::new(),
            webrtc_ports: false,
            socket_ledger: HashMap::new(),
            dns: Default::default(),
        }
    }

    // Each check of the built-in path refuses with its own cause.
    #[test]
    fn a_path_that_does_not_fit_is_refused_by_its_cause() {
        use I2pRouteMismatch::*;
        let config = configuration();
        let path = |endpoint, discover| NetworkRuntime::i2p_path_in(&config, endpoint, discover);
        let public = ([8, 8, 8, 8], 17777).into();
        let key = path_key(&config, SYSTEM_EGRESS_ID, &[]);
        assert_eq!(path(None, false), Ok(key));
        assert_eq!(path(None, true), Ok(key));
        assert_eq!(path(Some((public, Some(17777))), false), Ok(key));
        assert_eq!(
            path(Some((public, Some(17776))), false),
            Err(ListenPortDiffers)
        );
        assert_eq!(
            path(Some((([127, 0, 0, 1], 17777).into(), None)), false),
            Err(EndpointNotPublic)
        );

        let mut off = configuration();
        off.egresses.get_mut(&SYSTEM_EGRESS_ID).unwrap().enabled = false;
        assert_eq!(
            NetworkRuntime::i2p_path_in(&off, None, true),
            Err(DiscoveryNeedsDirectPath)
        );
        assert_eq!(
            NetworkRuntime::i2p_path_in(&off, Some((public, None)), false),
            Err(PathDisabled)
        );

        // A saved route no consumer owns still gives the path it takes.
        let mut ownerless = configuration();
        ownerless.ownerless = ownerless.policies.drain().map(|(_, route)| route).collect();
        assert_eq!(
            NetworkRuntime::i2p_path_in(&ownerless, None, false),
            Ok(key)
        );

        let mut none = configuration();
        none.policies.clear();
        assert_eq!(NetworkRuntime::i2p_path_in(&none, None, false), Err(NoPath));
    }
}
