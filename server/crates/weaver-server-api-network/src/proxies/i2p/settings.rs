// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use graphql_turbo::{Enum, InputObject, MaybeUndefined, SimpleObject};
use std::{net::SocketAddr, time::Duration};
use store::{Reachability, Settings};
use weaver_i2p_router::{Family, RouteKey, relay};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
#[graphql(name = "I2pReachability")]
enum I2pReachability {
    Auto,
    Published,
    Firewalled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Enum)]
#[graphql(name = "I2pRelayFamily")]
enum I2pRelayFamily {
    #[graphql(name = "IPV4")]
    V4,
    #[graphql(name = "IPV6")]
    V6,
}

#[derive(SimpleObject, InputObject)]
#[graphql(name = "I2pRelay", input_name = "I2pRelayInput")]
struct I2pRelay {
    family: I2pRelayFamily,
    #[graphql(default = 80)]
    share_percent: u8,
    #[graphql(default = 1000)]
    max_tunnels: u16,
    #[graphql(default = 600000)]
    stop_after_ms: u32,
}

impl From<relay::Options> for I2pRelay {
    fn from(value: relay::Options) -> Self {
        Self {
            family: match value.family {
                Family::V4 => I2pRelayFamily::V4,
                Family::V6 => I2pRelayFamily::V6,
            },
            share_percent: value.share_percent,
            max_tunnels: value.max_tunnels,
            stop_after_ms: value.stop_after.as_millis() as u32,
        }
    }
}

impl From<I2pRelay> for relay::Options {
    fn from(value: I2pRelay) -> Self {
        Self {
            family: match value.family {
                I2pRelayFamily::V4 => Family::V4,
                I2pRelayFamily::V6 => Family::V6,
            },
            share_percent: value.share_percent,
            max_tunnels: value.max_tunnels,
            stop_after: Duration::from_millis(u64::from(value.stop_after_ms)),
        }
    }
}

#[derive(SimpleObject)]
#[graphql(name = "I2pProfileLimits")]
struct I2pProfileLimits {
    memory_mib: u32,
    tcp_max_links: u16,
    udp_max_links: u16,
    max_addresses: u8,
    workers: u8,
}

#[derive(SimpleObject)]
#[graphql(name = "I2pRouterSettings")]
pub(super) struct I2pRouterSettings {
    profile: I2pProfileLimits,
    max_memory_mib: u32,
    auto_memory: bool,
    auto_tcp: bool,
    auto_udp: bool,
    auto_addresses: bool,
    inherit_inbound: bool,
    inherit_outbound: bool,
    inbound_kib: Option<u32>,
    outbound_kib: Option<u32>,
    memory_mib: u32,
    tcp_max_links: u16,
    udp_max_links: u16,
    max_addresses: u8,
    socket_ceiling: u32,
    #[graphql(name = "ipv4")]
    ipv4: bool,
    #[graphql(name = "ipv6")]
    ipv6: bool,
    listen_port: Option<u16>,
    /// The port the running router has bound. Null while it has none, or
    /// has bound a different one for each address family.
    bound_port: Option<u16>,
    /// Only the endpoint explicitly configured by the operator.
    public_endpoint: Option<String>,
    reachability: I2pReachability,
    relay: Option<I2pRelay>,
    dns_profile_id: Option<i64>,
}

impl I2pRouterSettings {
    pub(super) fn new(
        value: Settings,
        profile: weaver_i2p_router::driver::Settings,
        bound_port: Option<u16>,
    ) -> Self {
        let router = value.router;
        Self {
            profile: I2pProfileLimits {
                memory_mib: profile.memory_mib,
                tcp_max_links: profile.limits.links,
                udp_max_links: profile.udp_links,
                max_addresses: profile.addresses,
                workers: profile.workers,
            },
            max_memory_mib: weaver_i2p_router::budget::MAX_MEMORY_MIB,
            auto_memory: value.automatic.memory,
            auto_tcp: value.automatic.tcp,
            auto_udp: value.automatic.udp,
            auto_addresses: value.automatic.addresses,
            inherit_inbound: value.inherit_inbound,
            inherit_outbound: value.inherit_outbound,
            inbound_kib: router.limits.inbound_kib,
            outbound_kib: router.limits.outbound_kib,
            memory_mib: router.memory_mib,
            tcp_max_links: router.limits.links,
            udp_max_links: router.udp_links,
            max_addresses: router.addresses,
            socket_ceiling: router.socket_ceiling(),
            ipv4: router.ipv4,
            ipv6: router.ipv6,
            listen_port: value.listen_port,
            bound_port,
            public_endpoint: value.public_endpoint.map(|(_, addr)| addr.to_string()),
            reachability: match value.reachability {
                Reachability::Auto => I2pReachability::Auto,
                Reachability::Published => I2pReachability::Published,
                Reachability::Firewalled => I2pReachability::Firewalled,
            },
            relay: router.relay.map(Into::into),
            dns_profile_id: value.dns_profile_id,
        }
    }
}

/// Omitted fields keep their saved values. Disable inheritance to apply
/// the explicit rate for that direction. A null rate means unlimited.
#[derive(InputObject, Default)]
#[graphql(name = "I2pRouterSettingsInput")]
pub(super) struct I2pRouterSettingsInput {
    inherit_inbound: Option<bool>,
    inherit_outbound: Option<bool>,
    inbound_kib: MaybeUndefined<u32>,
    outbound_kib: MaybeUndefined<u32>,
    /// Null restores this limit to the current hardware profile.
    memory_mib: MaybeUndefined<u32>,
    tcp_max_links: MaybeUndefined<u16>,
    udp_max_links: MaybeUndefined<u16>,
    max_addresses: MaybeUndefined<u8>,
    #[graphql(name = "ipv4")]
    ipv4: Option<bool>,
    #[graphql(name = "ipv6")]
    ipv6: Option<bool>,
    /// Null restores automatic port selection.
    listen_port: MaybeUndefined<u16>,
    /// An IP and port, bound to the saved path only on explicit input.
    public_endpoint: MaybeUndefined<String>,
    reachability: Option<I2pReachability>,
    /// Enabling relay permits third-party traffic and publishes the
    /// configured endpoint. Null disables relay.
    relay: MaybeUndefined<I2pRelay>,
    dns_profile_id: MaybeUndefined<i64>,
}

fn edit<T>(field: &mut Option<T>, value: MaybeUndefined<T>) {
    match value {
        MaybeUndefined::Undefined => {}
        MaybeUndefined::Null => *field = None,
        MaybeUndefined::Value(v) => *field = Some(v),
    }
}

fn limit<T>(field: &mut T, automatic: &mut bool, change: MaybeUndefined<T>) {
    match change {
        MaybeUndefined::Undefined => {}
        MaybeUndefined::Null => *automatic = true,
        MaybeUndefined::Value(value) => {
            *field = value;
            *automatic = false;
        }
    }
}

impl I2pRouterSettingsInput {
    pub(super) fn apply(
        self,
        current: Settings,
        route: impl FnOnce() -> std::result::Result<RouteKey, I2pRouteMismatch>,
    ) -> Result<Option<Settings>> {
        let mut saved = current;
        let r = &mut saved.router;
        saved.inherit_inbound = self.inherit_inbound.unwrap_or(saved.inherit_inbound);
        saved.inherit_outbound = self.inherit_outbound.unwrap_or(saved.inherit_outbound);
        edit(&mut r.limits.inbound_kib, self.inbound_kib);
        edit(&mut r.limits.outbound_kib, self.outbound_kib);
        let auto = &mut saved.automatic;
        limit(&mut r.limits.links, &mut auto.tcp, self.tcp_max_links);
        limit(&mut r.memory_mib, &mut auto.memory, self.memory_mib);
        limit(&mut r.udp_links, &mut auto.udp, self.udp_max_links);
        limit(&mut r.addresses, &mut auto.addresses, self.max_addresses);
        r.ipv4 = self.ipv4.unwrap_or(r.ipv4);
        r.ipv6 = self.ipv6.unwrap_or(r.ipv6);
        edit(&mut saved.listen_port, self.listen_port);
        edit(&mut saved.dns_profile_id, self.dns_profile_id);
        if let Some(reachability) = self.reachability {
            saved.reachability = match reachability {
                I2pReachability::Auto => Reachability::Auto,
                I2pReachability::Published => Reachability::Published,
                I2pReachability::Firewalled => Reachability::Firewalled,
            };
        }
        match self.relay {
            MaybeUndefined::Undefined => {}
            MaybeUndefined::Null => r.relay = None,
            MaybeUndefined::Value(options) => r.relay = Some(options.into()),
        }
        match self.public_endpoint {
            MaybeUndefined::Undefined => {}
            MaybeUndefined::Null => saved.public_endpoint = None,
            MaybeUndefined::Value(text) => {
                let addr = text
                    .parse::<SocketAddr>()
                    .map_err(|_| invalid_input("Enter a public IP address and port."))?;
                let key = route().map_err(super::route_mismatch)?;
                saved.public_endpoint = Some((key, addr));
            }
        }
        saved
            .validate()
            .map_err(|_| invalid_input("Invalid I2P limits, endpoint or address families."))?;
        // Include the path binding, even if the endpoint text is unchanged.
        Ok((saved != current).then_some(saved))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_equal_limits_pin_only_the_selected_resources_until_reset() {
        let initial = Settings::default();
        let pinned = I2pRouterSettingsInput {
            memory_mib: MaybeUndefined::Value(initial.router.memory_mib),
            tcp_max_links: MaybeUndefined::Value(41),
            ..Default::default()
        }
        .apply(initial, || panic!())
        .unwrap()
        .unwrap();
        assert!(!pinned.automatic.memory && !pinned.automatic.tcp);
        assert!(pinned.automatic.udp && pinned.automatic.addresses);
        let resumed = I2pRouterSettingsInput {
            memory_mib: MaybeUndefined::Null,
            ..Default::default()
        }
        .apply(pinned, || panic!())
        .unwrap()
        .unwrap();
        assert!(resumed.automatic.memory && !resumed.automatic.tcp);
        assert_eq!(resumed.router.limits.links, 41);
    }

    #[test]
    fn only_an_explicit_endpoint_edit_can_bind_to_another_path() {
        let first = RouteKey([3; 32]);
        let second = RouteKey([5; 32]);
        let addr = "192.0.2.10:4444".parse().unwrap();
        let saved = Settings {
            public_endpoint: Some((first, addr)),
            ..Default::default()
        };
        let unchanged = I2pRouterSettingsInput::default()
            .apply(saved, || panic!())
            .unwrap();
        assert!(unchanged.is_none());
        let set = I2pRouterSettingsInput {
            public_endpoint: MaybeUndefined::Value(addr.to_string()),
            ..Default::default()
        };
        assert_eq!(
            set.apply(saved, || Ok(second))
                .unwrap()
                .unwrap()
                .public_endpoint,
            Some((second, addr))
        );
        let remove = I2pRouterSettingsInput {
            public_endpoint: MaybeUndefined::Null,
            ..Default::default()
        };
        assert_eq!(
            remove
                .apply(saved, || panic!())
                .unwrap()
                .unwrap()
                .public_endpoint,
            None
        );
    }

    #[tokio::test]
    async fn the_bound_port_is_served_beside_the_saved_one() {
        struct Query(Option<u16>);
        #[graphql_turbo::Object]
        impl Query {
            async fn settings(&self) -> I2pRouterSettings {
                let saved = Settings::default();
                I2pRouterSettings::new(saved, saved.router, self.0)
            }
        }
        for bound in [Some(41234), None] {
            let schema = graphql_turbo::Schema::build(
                Query(bound),
                graphql_turbo::EmptyMutation,
                graphql_turbo::EmptySubscription,
            )
            .finish()
            .unwrap();
            let read = schema.execute("{settings {listenPort boundPort}}").await;
            assert!(read.errors.is_empty(), "{:?}", read.errors);
            assert_eq!(
                serde_json::to_value(&read.data).unwrap()["settings"],
                serde_json::json!({"listenPort": null, "boundPort": bound})
            );
        }
    }

    #[test]
    fn repeated_edits_produce_nothing_to_save_or_restart() {
        let edit = || I2pRouterSettingsInput {
            inherit_inbound: Some(false),
            inbound_kib: MaybeUndefined::Value(512),
            outbound_kib: MaybeUndefined::Null,
            listen_port: MaybeUndefined::Null,
            ipv6: Some(true),
            dns_profile_id: MaybeUndefined::Value(9),
            relay: MaybeUndefined::Value(relay::Options::default().into()),
            public_endpoint: MaybeUndefined::Value("8.8.4.4:4444".into()),
            ..Default::default()
        };
        let path = || Ok(RouteKey([5; 32]));
        let changed = edit().apply(Settings::default(), path).unwrap().unwrap();
        assert!(edit().apply(changed, path).unwrap().is_none());
        let disable = I2pRouterSettingsInput {
            relay: MaybeUndefined::Null,
            ..Default::default()
        };
        let updated = disable.apply(changed, || panic!()).unwrap().unwrap();
        assert!(updated.router.relay.is_none());
        assert_eq!(updated.public_endpoint, changed.public_endpoint);
    }

    // The reason a caller decides on, read off the error's extensions.
    fn refusal(error: &graphql_turbo::Error) -> (String, String) {
        let extensions = error.extensions();
        let text = |key| match extensions.get(key) {
            Some(graphql_turbo::Value::String(text)) => text.clone(),
            other => panic!("{key}: {other:?}"),
        };
        (text("code"), text("reason"))
    }

    #[test]
    fn an_endpoint_on_a_path_that_does_not_fit_is_refused_by_its_cause() {
        use I2pRouteMismatch::*;
        let causes = [
            NoPath,
            PathsDiffer,
            DiscoveryNeedsDirectPath,
            ListenPortDiffers,
            EndpointNotPublic,
            PathDisabled,
            ExitUnfit,
            DnsProfileUnfit,
            EndpointMissing,
            EndpointStale,
            FamilyDiffers,
            Firewalled,
        ];
        let mut reasons = std::collections::HashSet::new();
        for cause in causes {
            let input = I2pRouterSettingsInput {
                public_endpoint: MaybeUndefined::Value("8.8.4.4:4444".into()),
                ..Default::default()
            };
            let Err(error) = input.apply(Settings::default(), || Err(cause)) else {
                panic!("{cause:?} was taken");
            };
            let (code, reason) = refusal(&error);
            assert_eq!(code, "INVALID_INPUT");
            assert_eq!(reason, super::super::I2pReason::from(cause).as_str());
            assert!(reasons.insert(reason), "{cause:?} shares its reason");
            // The validator's error carries the same cause to the same reason.
            let carried = weaver_server_core::proxies::I2pSettingsRefusal::Mismatch(cause);
            let decided = refusal(&super::super::rejected(carried)).1;
            assert_eq!(decided, super::super::I2pReason::from(cause).as_str());
        }
    }
}
