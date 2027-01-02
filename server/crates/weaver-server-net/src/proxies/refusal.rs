// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Consumer, EgressQuotaFault, TorrentScope};
use weaver_server_db::persistence::error::Refusal;
pub use weaver_server_db::persistence::refusal_code::NetworkRefusalCode;
use weaver_server_db::persistence::refusal_code::RefusalCode;
use weaver_server_secrets::address::AddressFault;

// Why a networking edit was refused. Each variant is one sentence; `code`
// names the condition and is part of the API, so a client words the refusal
// itself by matching the code. Two variants share a code where the same
// condition is found at two places that word it differently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetworkRefusal {
    // Egress interfaces.
    EgressNameLength,
    EgressSystemImmutable,
    EgressSystemBindingReserved,
    EgressInterfaceNameInvalid,
    EgressInterfaceNameRequired,
    EgressInterfaceBindingUnsupported,
    EgressSourceAddressRequired,
    EgressSourceAddressInvalid,
    EgressSourceAddressNotUnicast,
    EgressSpeedLimitTooLarge,
    EgressQuota(EgressQuotaFault),
    BandwidthLimitTooLarge,
    BandwidthSplitRange,
    EgressGone,
    EgressNotFound,
    EgressSystemUndeletable,
    // Each in-use refusal names the route that holds the item.
    EgressInUse(Consumer),

    // Proxy pools.
    PoolNameLength,
    PoolMemberCount,
    PoolProxyRepeated,
    PoolProxyMissing,
    PoolMemberKindMismatch,
    PoolGone,
    PoolInUse(Consumer),
    PoolEditRepeatsProxy,
    PoolInUseEmpty(Consumer),

    // Routes.
    RouteLegCount,
    RouteLegWeightRange,
    RouteLegWeightSum,
    RouteLadderRungCount,
    RouteChainLength,
    RouteDirectPathFalse,
    RouteAndRoutingBoth,
    RouteEgressMissing,
    RouteEgressDisabled,
    RoutePoolMissing,
    RoutePoolEmpty,
    RouteProxyMissing,
    RoutingProxyMissing,
    RouteProxyRepeated,
    RoutingProxyRepeated,
    RoutingProxyCount,
    RouteChainTransport,
    // An I2P proxy is the last hop of its chain: nothing is carried on it.
    RouteI2pLastHop,
    // Only a torrent, feed or search route reaches an I2P proxy; this one
    // is none, and reaches one.
    RouteI2pTorrentOnly(Consumer),
    // A route that reaches I2P reaches nothing else: no clearnet rung, no
    // direct leg or fallback.
    RouteI2pNotMixed,
    RouteHasAdvancedLegs,
    RouteConsumerGone,
    TorrentRouteExit(TorrentRouteFault),

    // WireGuard sessions across every route.
    WireGuardPathConflict {
        proxy: u32,
        egress: u32,
        paths: Vec<Vec<u32>>,
    },
    WireGuardInstanceLimit {
        required: usize,
        limit: usize,
    },

    // Proxy profiles.
    ProxyNameLength,
    ProxyEndpointInvalid,
    ProxyTimeoutRange,
    // More tunnel addresses than a WireGuard proxy takes.
    ProxyAddressCount,
    // More servers than a DNS setting lists.
    ProxyDnsServerCount,
    ProxyDnsServerInvalid,
    ProxyDnsServersRequired,
    ProxyDnsTlsNameInvalid,
    ProxyDnsUrlInvalid,
    ProxyDnsUrlHostname,
    // A secret its URL links is outside the path.
    ProxyDnsUrlSecretMisplaced,
    // Its URL links a secret that is not there: by this name, unless it went
    // as the list was saved.
    ProxyDnsUrlSecretUnknown {
        name: Option<String>,
    },
    // The secret of this name does not open, or cannot stand in a path.
    ProxyDnsUrlSecretInvalid {
        name: String,
    },
    ProxyDnsPlainAfterEncrypted,
    ProxyDnsServerDuplicate,
    ProxyCredentialTooLarge,
    ProxySshUsernameRequired,
    ProxySshKeyRequired,
    ProxySshPasswordUnsupported,
    ProxySocks5PasswordNeedsUsername,
    ProxySocks5CredentialLength,
    ProxyHttpUsernameColon,
    ProxyHttp3PasswordNeedsUsername,
    ProxyI2pCredentialUnsupported,
    ProxyI2pQuantityRange,
    ProxyI2pLengthRange,
    ProxyI2pVarianceRange,
    ProxyI2pBuiltinUnavailable,
    BuiltInRouterPathConflict,
    // The built-in router is enabled for the first time and the operator has
    // not confirmed its route and DNS profile.
    BuiltInRouterUnconfirmed,
    // What the tunnel engine found wrong with a profile, in its own words:
    // an unusable key, tunnel address, or HTTP/3 authority.
    ProxyTunnel(super::leg_down::Held<weaver_tunnel::TunnelError>),
    ProxyKindImmutable,
    ProxyKindLockedByPool,
    ProxyLimitReached,
    ProxyRevisionChanged,
    ProxyGone,
    ProxyNotFound,
    // What still uses a proxy whose delete was refused: every pool it is a
    // member of, and every route that names it.
    ProxyInPool {
        pools: Vec<u32>,
        routes: Vec<Consumer>,
    },
    ProxyInUse {
        routes: Vec<Consumer>,
    },
    // Taking a deleted proxy out would leave these routes with none.
    ProxyLastOnRoute {
        routes: Vec<Consumer>,
    },
    // The feed cannot go while this webhook is sent on its route.
    FeedRouteInUse {
        webhook: String,
    },
    ProxyHostKeyNotSsh,

    // DNS server lists and DNS profiles. Each in-use refusal names what
    // holds the list or profile.
    DnsListNameLength,
    DnsListNotFound,
    DnsListLimitReached,
    DnsListInUse {
        profiles: Vec<String>,
    },
    DnsProfileNameLength,
    DnsProfileNotFound,
    DnsProfileLimitReached,
    DnsProfileBuiltIn,
    // The stored route keys as they are, a key that cannot be read included,
    // and the proxies whose address it names.
    DnsProfileInUse {
        routes: Vec<String>,
        proxies: Vec<u32>,
    },
    // A route selected a profile that is not a route profile, or a proxy one
    // that is not a proxy name profile; System is either.
    DnsProfileKind {
        expected: super::DnsProfileKind,
    },
    // A proxy name profile has the proxy answer, or its servers asked
    // through a proxy.
    DnsProfileProxyNameInvalid,
    // A save changes what a profile answers for.
    DnsProfileKindImmutable,
    // A new profile names no kind.
    DnsProfileKindRequired,
    DnsProfileListRequired,
    DnsProfileTrustInvalid,
    // The proxy answers, and a leg or rung of these routes has no proxy.
    DnsProfileNeedsProxy {
        routes: Vec<Consumer>,
    },
    // Weaver validates what the proxy answers, which only a WireGuard
    // tunnel's own servers allow, and these routes reach another kind.
    DnsProfileNeedsWireGuard {
        routes: Vec<Consumer>,
    },
    // The proxy answers, and these WireGuard proxies at the end of a rung of
    // these routes list no DNS servers of the tunnel's own.
    DnsProfileNeedsTunnelDns {
        proxies: Vec<u32>,
        routes: Vec<Consumer>,
    },

    // Speed tests.
    SpeedTestAlreadyRunning {
        run: u32,
    },
    SpeedTestQueueBusy,
    SpeedTestUsenetNeedsServer,
    SpeedTestTorrentNeedsTorrentRoute,
    SpeedTestTorrentsOff,
    // A speed test's providers, servers and test torrent are on the
    // clearnet, which a route that reaches I2P never reaches.
    SpeedTestOverI2p,
    SpeedTestLegDownAll,
    SpeedTestQuotaBlocked {
        holder: SpeedTestQuotaHolder,
        id: u32,
        name: String,
    },
    SpeedTestLeaseRefused {
        server: u32,
        name: String,
        reason: weaver_server_base::operations::speed_test::LeaseRefusal,
    },

    // Tests through a drafted route.
    TestNeedsRoute,
    TestTargetRequired,
    TestSubjectInRoute,
    TestPathCount {
        limit: usize,
    },
}

// Why a route is no torrent route: a second leg, or more exits than a route
// may run. Each rung of a torrent route's ladder is an exit, in order, and
// so is its direct fallback when one is saved; a torrent runs on one of
// them at a time. A pool rung is one exit: each torrent stays on one member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TorrentRouteFault {
    Legs,
    Exits,
}

impl TorrentRouteFault {
    pub const fn code(self) -> NetworkRefusalCode {
        match self {
            Self::Legs => NetworkRefusalCode::TorrentRouteLegs,
            Self::Exits => NetworkRefusalCode::TorrentRouteExits,
        }
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::Legs => "a torrent route has one leg",
            Self::Exits => "a torrent route has at most eight exits",
        }
    }

    pub fn validate(route: &super::Route) -> Result<(), Self> {
        use super::LegPath;
        let [leg] = route.legs.as_slice() else {
            return Err(Self::Legs);
        };
        let LegPath::Ladder {
            rungs,
            direct_fallback,
        } = &leg.path
        else {
            return Ok(());
        };
        if rungs.len() + usize::from(*direct_fallback) > super::MAX_ROUTE_LEGS {
            return Err(Self::Exits);
        }
        Ok(())
    }
}

// Whose download quota keeps a speed test from starting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpeedTestQuotaHolder {
    Server,
    Egress,
}

// A DNS over HTTPS URL refused for the secrets it links.
impl From<AddressFault> for NetworkRefusal {
    fn from(fault: AddressFault) -> Self {
        match fault {
            AddressFault::Url => Self::ProxyDnsUrlInvalid,
            AddressFault::Misplaced => Self::ProxyDnsUrlSecretMisplaced,
            AddressFault::Unknown(name) => Self::ProxyDnsUrlSecretUnknown { name: Some(name) },
            AddressFault::Unusable(name) => Self::ProxyDnsUrlSecretInvalid { name },
        }
    }
}

impl NetworkRefusal {
    pub fn code(&self) -> NetworkRefusalCode {
        match self {
            Self::EgressNameLength => NetworkRefusalCode::EgressNameLength,
            Self::EgressSystemImmutable => NetworkRefusalCode::EgressSystemImmutable,
            Self::EgressSystemBindingReserved => NetworkRefusalCode::EgressSystemBindingReserved,
            Self::EgressInterfaceNameInvalid => NetworkRefusalCode::EgressInterfaceNameInvalid,
            Self::EgressInterfaceNameRequired => NetworkRefusalCode::EgressInterfaceNameRequired,
            Self::EgressInterfaceBindingUnsupported => {
                NetworkRefusalCode::EgressInterfaceBindingUnsupported
            }
            Self::EgressSourceAddressRequired => NetworkRefusalCode::EgressSourceAddressRequired,
            Self::EgressSourceAddressInvalid => NetworkRefusalCode::EgressSourceAddressInvalid,
            Self::EgressSourceAddressNotUnicast => {
                NetworkRefusalCode::EgressSourceAddressNotUnicast
            }
            Self::EgressSpeedLimitTooLarge => NetworkRefusalCode::EgressSpeedLimitTooLarge,
            Self::EgressQuota(EgressQuotaFault::LimitTooLarge) => {
                NetworkRefusalCode::EgressQuotaLimitTooLarge
            }
            Self::EgressQuota(EgressQuotaFault::ResetTimeRange) => {
                NetworkRefusalCode::EgressQuotaResetTimeRange
            }
            Self::EgressQuota(EgressQuotaFault::MonthlyResetDayRange) => {
                NetworkRefusalCode::EgressQuotaResetDayRange
            }
            Self::EgressQuota(EgressQuotaFault::SoftAboveHard) => {
                NetworkRefusalCode::EgressQuotaSoftAboveHard
            }
            Self::BandwidthLimitTooLarge => NetworkRefusalCode::BandwidthLimitTooLarge,
            Self::BandwidthSplitRange => NetworkRefusalCode::BandwidthSplitRange,
            Self::EgressGone | Self::EgressNotFound => NetworkRefusalCode::EgressNotFound,
            Self::EgressSystemUndeletable => NetworkRefusalCode::EgressSystemUndeletable,
            Self::EgressInUse(_) => NetworkRefusalCode::EgressInUse,

            Self::PoolNameLength => NetworkRefusalCode::PoolNameLength,
            Self::PoolMemberCount => NetworkRefusalCode::PoolMemberCount,
            Self::PoolProxyRepeated => NetworkRefusalCode::PoolProxyRepeated,
            Self::PoolProxyMissing => NetworkRefusalCode::PoolProxyMissing,
            Self::PoolMemberKindMismatch => NetworkRefusalCode::PoolMemberKindMismatch,
            Self::PoolGone => NetworkRefusalCode::PoolNotFound,
            Self::PoolInUse(_) => NetworkRefusalCode::PoolInUse,
            Self::PoolEditRepeatsProxy => NetworkRefusalCode::PoolEditRepeatsProxy,
            Self::PoolInUseEmpty(_) => NetworkRefusalCode::PoolInUseEmpty,

            Self::RouteLegCount => NetworkRefusalCode::RouteLegCount,
            Self::RouteLegWeightRange => NetworkRefusalCode::RouteLegWeightRange,
            Self::RouteLegWeightSum => NetworkRefusalCode::RouteLegWeightSum,
            Self::RouteLadderRungCount => NetworkRefusalCode::RouteLadderRungCount,
            Self::RouteChainLength => NetworkRefusalCode::RouteChainLength,
            Self::RouteDirectPathFalse => NetworkRefusalCode::RouteDirectPathFalse,
            Self::RouteAndRoutingBoth => NetworkRefusalCode::RouteAndRoutingBoth,
            Self::RouteEgressMissing => NetworkRefusalCode::RouteEgressMissing,
            Self::RouteEgressDisabled => NetworkRefusalCode::RouteEgressDisabled,
            Self::RoutePoolMissing => NetworkRefusalCode::RoutePoolMissing,
            Self::RoutePoolEmpty => NetworkRefusalCode::RoutePoolEmpty,
            Self::RouteProxyMissing | Self::RoutingProxyMissing => {
                NetworkRefusalCode::RouteProxyMissing
            }
            Self::RouteProxyRepeated | Self::RoutingProxyRepeated => {
                NetworkRefusalCode::RouteProxyRepeated
            }
            Self::RoutingProxyCount => NetworkRefusalCode::RouteProxyCount,
            Self::RouteChainTransport => NetworkRefusalCode::RouteChainTransport,
            Self::RouteI2pLastHop => NetworkRefusalCode::RouteI2pLastHop,
            Self::RouteI2pTorrentOnly(_) => NetworkRefusalCode::RouteI2pTorrentOnly,
            Self::RouteI2pNotMixed => NetworkRefusalCode::RouteI2pNotMixed,
            Self::RouteHasAdvancedLegs => NetworkRefusalCode::RouteHasAdvancedLegs,
            Self::RouteConsumerGone => NetworkRefusalCode::RouteConsumerNotFound,
            Self::TorrentRouteExit(fault) => fault.code(),

            Self::WireGuardPathConflict { .. } => NetworkRefusalCode::WireguardProxyPathConflict,
            Self::WireGuardInstanceLimit { .. } => NetworkRefusalCode::WireguardInstanceLimit,

            Self::ProxyNameLength => NetworkRefusalCode::ProxyNameLength,
            Self::ProxyEndpointInvalid => NetworkRefusalCode::ProxyEndpointInvalid,
            Self::ProxyTimeoutRange => NetworkRefusalCode::ProxyTimeoutRange,
            Self::ProxyAddressCount => NetworkRefusalCode::ProxyAddressCount,
            Self::ProxyDnsServerCount => NetworkRefusalCode::ProxyDnsServerCount,
            Self::ProxyDnsServerInvalid => NetworkRefusalCode::ProxyDnsServerInvalid,
            Self::ProxyDnsServersRequired => NetworkRefusalCode::ProxyDnsServersRequired,
            Self::ProxyDnsTlsNameInvalid => NetworkRefusalCode::ProxyDnsTlsNameInvalid,
            Self::ProxyDnsUrlInvalid => NetworkRefusalCode::ProxyDnsUrlInvalid,
            Self::ProxyDnsUrlHostname => NetworkRefusalCode::ProxyDnsUrlHostname,
            Self::ProxyDnsUrlSecretMisplaced => NetworkRefusalCode::ProxyDnsUrlSecretMisplaced,
            Self::ProxyDnsUrlSecretUnknown { .. } => NetworkRefusalCode::ProxyDnsUrlSecretUnknown,
            Self::ProxyDnsUrlSecretInvalid { .. } => NetworkRefusalCode::ProxyDnsUrlSecretInvalid,
            Self::ProxyDnsPlainAfterEncrypted => NetworkRefusalCode::ProxyDnsPlainAfterEncrypted,
            Self::ProxyDnsServerDuplicate => NetworkRefusalCode::ProxyDnsServerDuplicate,
            Self::ProxyCredentialTooLarge => NetworkRefusalCode::ProxyCredentialTooLarge,
            Self::ProxySshUsernameRequired => NetworkRefusalCode::ProxySshUsernameRequired,
            Self::ProxySshKeyRequired => NetworkRefusalCode::ProxySshKeyRequired,
            Self::ProxySshPasswordUnsupported => NetworkRefusalCode::ProxySshPasswordUnsupported,
            Self::ProxySocks5PasswordNeedsUsername => {
                NetworkRefusalCode::ProxySocks5PasswordNeedsUsername
            }
            Self::ProxySocks5CredentialLength => NetworkRefusalCode::ProxySocks5CredentialLength,
            Self::ProxyHttpUsernameColon => NetworkRefusalCode::ProxyHttpUsernameColon,
            Self::ProxyHttp3PasswordNeedsUsername => {
                NetworkRefusalCode::ProxyHttp3PasswordNeedsUsername
            }
            Self::ProxyI2pCredentialUnsupported => {
                NetworkRefusalCode::ProxyI2pCredentialUnsupported
            }
            Self::ProxyI2pQuantityRange => NetworkRefusalCode::ProxyI2pQuantityRange,
            Self::ProxyI2pLengthRange => NetworkRefusalCode::ProxyI2pLengthRange,
            Self::ProxyI2pVarianceRange => NetworkRefusalCode::ProxyI2pVarianceRange,
            Self::ProxyI2pBuiltinUnavailable => NetworkRefusalCode::I2pBuiltinUnavailable,
            Self::BuiltInRouterPathConflict => NetworkRefusalCode::I2pBuiltinPathConflict,
            Self::BuiltInRouterUnconfirmed => NetworkRefusalCode::I2pRouteAndDnsUnconfirmed,
            Self::ProxyTunnel(_) => NetworkRefusalCode::ProxyTunnelConfiguration,
            Self::ProxyKindImmutable => NetworkRefusalCode::ProxyKindImmutable,
            Self::ProxyKindLockedByPool => NetworkRefusalCode::ProxyKindLockedByPool,
            Self::ProxyLimitReached => NetworkRefusalCode::ProxyLimitReached,
            Self::ProxyRevisionChanged => NetworkRefusalCode::ProxyRevisionChanged,
            Self::ProxyGone | Self::ProxyNotFound => NetworkRefusalCode::ProxyNotFound,
            Self::ProxyInPool { .. } => NetworkRefusalCode::ProxyInPool,
            Self::ProxyInUse { .. } => NetworkRefusalCode::ProxyInUse,
            Self::ProxyLastOnRoute { .. } => NetworkRefusalCode::ProxyLastOnRoute,
            Self::FeedRouteInUse { .. } => NetworkRefusalCode::FeedRouteInUse,
            Self::ProxyHostKeyNotSsh => NetworkRefusalCode::ProxyHostKeyNotSsh,

            Self::DnsListNameLength => NetworkRefusalCode::DnsListNameLength,
            Self::DnsListNotFound => NetworkRefusalCode::DnsListNotFound,
            Self::DnsListLimitReached => NetworkRefusalCode::DnsListLimitReached,
            Self::DnsListInUse { .. } => NetworkRefusalCode::DnsListInUse,
            Self::DnsProfileNameLength => NetworkRefusalCode::DnsProfileNameLength,
            Self::DnsProfileNotFound => NetworkRefusalCode::DnsProfileNotFound,
            Self::DnsProfileLimitReached => NetworkRefusalCode::DnsProfileLimitReached,
            Self::DnsProfileBuiltIn => NetworkRefusalCode::DnsProfileBuiltIn,
            Self::DnsProfileInUse { .. } => NetworkRefusalCode::DnsProfileInUse,
            Self::DnsProfileListRequired => NetworkRefusalCode::DnsProfileListRequired,
            Self::DnsProfileTrustInvalid => NetworkRefusalCode::DnsProfileTrustInvalid,
            Self::DnsProfileNeedsProxy { .. } => NetworkRefusalCode::DnsProfileNeedsProxy,
            Self::DnsProfileNeedsWireGuard { .. } => NetworkRefusalCode::DnsProfileNeedsWireguard,
            Self::DnsProfileNeedsTunnelDns { .. } => NetworkRefusalCode::DnsProfileNeedsTunnelDns,
            Self::DnsProfileKind { .. } => NetworkRefusalCode::DnsProfileKind,
            Self::DnsProfileProxyNameInvalid => NetworkRefusalCode::DnsProfileProxyNameInvalid,
            Self::DnsProfileKindImmutable => NetworkRefusalCode::DnsProfileKindImmutable,
            Self::DnsProfileKindRequired => NetworkRefusalCode::DnsProfileKindRequired,

            Self::SpeedTestAlreadyRunning { .. } => NetworkRefusalCode::SpeedTestAlreadyRunning,
            Self::SpeedTestQueueBusy => NetworkRefusalCode::SpeedTestQueueBusy,
            Self::SpeedTestUsenetNeedsServer => NetworkRefusalCode::SpeedTestUsenetNeedsServer,
            Self::SpeedTestTorrentNeedsTorrentRoute => {
                NetworkRefusalCode::SpeedTestTorrentNeedsTorrentRoute
            }
            Self::SpeedTestTorrentsOff => NetworkRefusalCode::SpeedTestTorrentsOff,
            Self::SpeedTestOverI2p => NetworkRefusalCode::SpeedTestOverI2p,
            Self::SpeedTestLegDownAll => NetworkRefusalCode::SpeedTestLegDownAll,
            Self::SpeedTestQuotaBlocked { .. } => NetworkRefusalCode::SpeedTestQuotaBlocked,
            Self::SpeedTestLeaseRefused { .. } => NetworkRefusalCode::SpeedTestLeaseRefused,
            Self::TestNeedsRoute => NetworkRefusalCode::TestNeedsRoute,
            Self::TestTargetRequired => NetworkRefusalCode::TestTargetRequired,
            Self::TestSubjectInRoute => NetworkRefusalCode::TestSubjectInRoute,
            Self::TestPathCount { .. } => NetworkRefusalCode::TestPathCount,
        }
    }

    // The values a sentence names, for a client that words the refusal itself.
    pub fn params(&self) -> weaver_json::Map {
        let value = match self {
            Self::WireGuardPathConflict {
                proxy,
                egress,
                paths,
            } => weaver_json::json!({ "proxyId": proxy, "egressId": egress, "paths": paths }),
            Self::WireGuardInstanceLimit { required, limit } => weaver_json::json!({
                "required": required,
                "limit": limit,
                "instanceMib": super::WIREGUARD_INSTANCE_BYTES / (1024 * 1024),
            }),
            Self::SpeedTestAlreadyRunning { run } => weaver_json::json!({ "runId": run }),
            Self::SpeedTestQuotaBlocked { holder, id, name } => weaver_json::json!({
                "scope": match holder {
                    SpeedTestQuotaHolder::Server => "server",
                    SpeedTestQuotaHolder::Egress => "egress",
                },
                "id": id,
                "name": name,
            }),
            Self::SpeedTestLeaseRefused {
                server,
                name,
                reason,
            } => {
                weaver_json::json!({ "serverId": server, "name": name, "reason": reason.to_string() })
            }
            Self::TestPathCount { limit } => weaver_json::json!({ "limit": limit }),
            Self::ProxyAddressCount => weaver_json::json!({ "limit": super::MAX_TUNNEL_ADDRESSES }),
            Self::ProxyDnsServerCount => weaver_json::json!({ "limit": super::MAX_DNS_SERVERS }),
            Self::EgressInUse(holder)
            | Self::PoolInUse(holder)
            | Self::PoolInUseEmpty(holder)
            | Self::RouteI2pTorrentOnly(holder) => weaver_json::json!({ "consumer": holder.key() }),
            Self::FeedRouteInUse { webhook } => weaver_json::json!({ "webhook": webhook }),
            Self::ProxyI2pQuantityRange => weaver_json::json!({
                "min": super::I2pTunnels::QUANTITY.start(),
                "max": super::I2pTunnels::QUANTITY.end(),
            }),
            Self::ProxyI2pLengthRange => weaver_json::json!({
                "min": super::I2pTunnels::LENGTH.start(),
                "max": super::I2pTunnels::LENGTH.end(),
            }),
            Self::ProxyI2pVarianceRange => weaver_json::json!({
                "min": super::I2pTunnels::VARIANCE.start(),
                "max": super::I2pTunnels::VARIANCE.end(),
            }),
            // `poolId` and `consumer` name the first of each, as before a
            // refusal named them all.
            Self::ProxyInPool { pools, routes } => weaver_json::json!({
                "poolId": pools.first(),
                "pools": pools,
                "routes": keys(routes),
            }),
            Self::ProxyInUse { routes } => weaver_json::json!({
                "consumer": routes.first().map(|route| route.key()),
                "routes": keys(routes),
            }),
            Self::DnsListInUse { profiles } => weaver_json::json!({ "profiles": profiles }),
            Self::ProxyDnsUrlSecretUnknown { name: Some(name) }
            | Self::ProxyDnsUrlSecretInvalid { name } => weaver_json::json!({ "name": name }),
            Self::DnsProfileInUse { routes, proxies } => {
                weaver_json::json!({ "routes": routes, "proxies": proxies })
            }
            Self::DnsProfileKind { expected } => weaver_json::json!({
                "expected": match expected {
                    super::DnsProfileKind::Route => "ROUTE",
                    super::DnsProfileKind::ProxyName => "PROXY_NAME",
                },
            }),
            Self::DnsProfileNeedsProxy { routes }
            | Self::DnsProfileNeedsWireGuard { routes }
            | Self::ProxyLastOnRoute { routes } => {
                weaver_json::json!({ "routes": keys(routes) })
            }
            Self::DnsProfileNeedsTunnelDns { proxies, routes } => weaver_json::json!({
                "proxies": proxies,
                "routes": keys(routes),
            }),
            Self::EgressNameLength
            | Self::EgressSystemImmutable
            | Self::EgressSystemBindingReserved
            | Self::EgressInterfaceNameInvalid
            | Self::EgressInterfaceNameRequired
            | Self::EgressInterfaceBindingUnsupported
            | Self::EgressSourceAddressRequired
            | Self::EgressSourceAddressInvalid
            | Self::EgressSourceAddressNotUnicast
            | Self::EgressSpeedLimitTooLarge
            | Self::EgressQuota(_)
            | Self::BandwidthLimitTooLarge
            | Self::BandwidthSplitRange
            | Self::EgressGone
            | Self::EgressNotFound
            | Self::EgressSystemUndeletable
            | Self::PoolNameLength
            | Self::PoolMemberCount
            | Self::PoolProxyRepeated
            | Self::PoolProxyMissing
            | Self::PoolMemberKindMismatch
            | Self::PoolGone
            | Self::PoolEditRepeatsProxy
            | Self::RouteLegCount
            | Self::RouteLegWeightRange
            | Self::RouteLegWeightSum
            | Self::RouteLadderRungCount
            | Self::RouteChainLength
            | Self::RouteDirectPathFalse
            | Self::RouteAndRoutingBoth
            | Self::RouteEgressMissing
            | Self::RouteEgressDisabled
            | Self::RoutePoolMissing
            | Self::RoutePoolEmpty
            | Self::RouteProxyMissing
            | Self::RoutingProxyMissing
            | Self::RouteProxyRepeated
            | Self::RoutingProxyRepeated
            | Self::RoutingProxyCount
            | Self::RouteChainTransport
            | Self::RouteI2pLastHop
            | Self::RouteI2pNotMixed
            | Self::RouteHasAdvancedLegs
            | Self::RouteConsumerGone
            | Self::TorrentRouteExit(_)
            | Self::ProxyNameLength
            | Self::ProxyEndpointInvalid
            | Self::ProxyTimeoutRange
            | Self::ProxyDnsServerInvalid
            | Self::ProxyDnsServersRequired
            | Self::ProxyDnsTlsNameInvalid
            | Self::ProxyDnsUrlInvalid
            | Self::ProxyDnsUrlHostname
            | Self::ProxyDnsUrlSecretMisplaced
            | Self::ProxyDnsPlainAfterEncrypted
            | Self::ProxyDnsServerDuplicate
            | Self::ProxyCredentialTooLarge
            | Self::ProxySshUsernameRequired
            | Self::ProxySshKeyRequired
            | Self::ProxySshPasswordUnsupported
            | Self::ProxySocks5PasswordNeedsUsername
            | Self::ProxySocks5CredentialLength
            | Self::ProxyHttpUsernameColon
            | Self::ProxyHttp3PasswordNeedsUsername
            | Self::ProxyI2pCredentialUnsupported
            | Self::ProxyI2pBuiltinUnavailable
            | Self::BuiltInRouterPathConflict
            | Self::BuiltInRouterUnconfirmed
            | Self::ProxyTunnel(_)
            | Self::ProxyKindImmutable
            | Self::ProxyKindLockedByPool
            | Self::ProxyLimitReached
            | Self::ProxyRevisionChanged
            | Self::ProxyGone
            | Self::ProxyNotFound
            | Self::ProxyHostKeyNotSsh
            | Self::DnsListNameLength
            | Self::DnsListNotFound
            | Self::DnsListLimitReached
            | Self::DnsProfileNameLength
            | Self::DnsProfileNotFound
            | Self::DnsProfileLimitReached
            | Self::DnsProfileBuiltIn
            | Self::DnsProfileProxyNameInvalid
            | Self::DnsProfileKindImmutable
            | Self::DnsProfileKindRequired
            | Self::DnsProfileListRequired
            | Self::DnsProfileTrustInvalid
            | Self::SpeedTestQueueBusy
            | Self::SpeedTestUsenetNeedsServer
            | Self::SpeedTestTorrentNeedsTorrentRoute
            | Self::SpeedTestTorrentsOff
            | Self::SpeedTestOverI2p
            | Self::SpeedTestLegDownAll
            | Self::TestNeedsRoute
            | Self::TestTargetRequired
            | Self::TestSubjectInRoute
            | Self::ProxyDnsUrlSecretUnknown { name: None } => return weaver_json::Map::new(),
        };
        match value {
            weaver_json::Value::Object(params) => params,
            _ => weaver_json::Map::new(),
        }
    }
}

impl std::fmt::Display for NetworkRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let sentence = match self {
            Self::EgressNameLength => "egress name must contain 1–128 characters",
            Self::EgressSystemImmutable => {
                "the System egress cannot be renamed, rebound, or disabled"
            }
            Self::EgressSystemBindingReserved => "only egress 0 may use the System binding",
            Self::EgressInterfaceNameInvalid => {
                "interface name must be nonempty and contain no NUL"
            }
            Self::EgressInterfaceNameRequired => "interface name is required",
            Self::EgressInterfaceBindingUnsupported => {
                "Interface binding is not supported on Windows; use a source address"
            }
            Self::EgressSourceAddressRequired => "source address is required",
            Self::EgressSourceAddressInvalid => "invalid source address",
            Self::EgressSourceAddressNotUnicast => "source address must be a unicast host address",
            Self::EgressSpeedLimitTooLarge => "egress speed limit is too large",
            Self::EgressQuota(fault) => fault.message(),
            Self::BandwidthLimitTooLarge => "bandwidth limit is too large",
            Self::BandwidthSplitRange => "a bandwidth split gives usenet 1% to 99%",
            Self::EgressGone => "egress no longer exists",
            Self::EgressNotFound => "egress not found",
            Self::EgressSystemUndeletable => "the System egress cannot be deleted",
            Self::EgressInUse(holder) => {
                return write!(f, "egress is used by {}", RouteHolder(*holder));
            }

            Self::PoolNameLength => "pool name must contain 1–128 characters",
            Self::PoolMemberCount => "a pool takes at most sixteen members",
            Self::PoolProxyRepeated => "a proxy cannot appear twice in a pool",
            Self::PoolProxyMissing => "pool references a missing proxy",
            Self::PoolMemberKindMismatch => "all pool members must have the pool's proxy kind",
            Self::PoolGone => "proxy pool no longer exists",
            Self::PoolInUse(holder) => {
                return write!(f, "pool is used by {}", RouteHolder(*holder));
            }
            Self::PoolEditRepeatsProxy => "pool edit would repeat a proxy in an existing ladder",
            Self::PoolInUseEmpty(holder) => {
                return write!(
                    f,
                    "pool is used by {} and needs at least one member",
                    RouteHolder(*holder)
                );
            }

            Self::RouteLegCount => "a route requires between one and eight legs",
            Self::RouteLegWeightRange => "leg weights must be between 1 and 100",
            Self::RouteLegWeightSum => "leg weights must sum to exactly 100",
            Self::RouteLadderRungCount => "a ladder requires between one and eight rungs",
            Self::RouteChainLength => "a chain requires two or three proxies",
            Self::RouteDirectPathFalse => "a direct path must be true",
            Self::RouteAndRoutingBoth => "specify route or routing, not both",
            Self::RouteEgressMissing => "route references a missing egress",
            Self::RouteEgressDisabled => "route references a disabled egress",
            Self::RoutePoolMissing => "route references a missing pool",
            Self::RoutePoolEmpty => "route references a pool with no members",
            Self::RouteProxyMissing => "route references a missing proxy",
            Self::RoutingProxyMissing => "routing policy references a missing proxy",
            Self::RouteProxyRepeated => {
                "a proxy cannot appear twice in a ladder, including pools and chains"
            }
            Self::RoutingProxyRepeated => "a proxy cannot appear twice in a ladder",
            Self::RoutingProxyCount => "a route supports at most eight proxies",
            Self::RouteChainTransport => {
                "WireGuard and HTTP/3 must be the first proxy in a chain, directly above the egress; WireGuard may also sit directly on another WireGuard proxy"
            }
            Self::RouteI2pLastHop => "an I2P proxy is the last hop of a chain",
            Self::RouteI2pNotMixed => {
                "a route that reaches I2P reaches nothing else: every rung ends in I2P and nothing goes direct"
            }
            Self::RouteI2pTorrentOnly(holder) => {
                return write!(
                    f,
                    "only a torrent, feed or search route may reach an I2P proxy, and {} is none",
                    RouteHolder(*holder)
                );
            }
            Self::RouteHasAdvancedLegs => {
                "this route has advanced legs; edit it in Networking instead of replacing its legacy projection"
            }
            Self::RouteConsumerGone => "routing consumer no longer exists",
            Self::TorrentRouteExit(fault) => fault.message(),

            Self::WireGuardPathConflict {
                proxy,
                egress,
                paths,
            } => {
                let paths = paths
                    .iter()
                    .map(|path| {
                        path.iter()
                            .map(|id| format!("proxy {id}"))
                            .collect::<Vec<_>>()
                            .join(" → ")
                    })
                    .collect::<Vec<_>>()
                    .join(" and ");
                return write!(
                    f,
                    "WireGuard proxy {proxy} is used on egress {egress} by two different paths ({paths}); a WireGuard server accepts one connection per key, so a WireGuard proxy may reach the egress by only one path"
                );
            }
            Self::WireGuardInstanceLimit { required, limit } => {
                return write!(
                    f,
                    "routes require {required} WireGuard instances × 516 MiB = {} MiB; this host permits {limit} instances (available memory / 4 / 516 MiB, clamped to 1–8). Pool members count individually.",
                    required * 516
                );
            }

            Self::ProxyNameLength => "proxy name must contain 1–128 characters",
            Self::ProxyEndpointInvalid => "proxy endpoint must have a valid host and port",
            Self::ProxyTimeoutRange => "proxy timeout must be between 1 and 300 seconds",
            Self::ProxyAddressCount => {
                return write!(
                    f,
                    "a WireGuard proxy takes at most {} tunnel addresses",
                    super::MAX_TUNNEL_ADDRESSES
                );
            }
            Self::ProxyDnsServerCount => {
                return write!(
                    f,
                    "a DNS server list holds at most {} servers",
                    super::MAX_DNS_SERVERS
                );
            }
            Self::ProxyDnsServerInvalid => "DNS servers must be IP addresses",
            Self::ProxyDnsServersRequired => "a DNS server list needs at least one server",
            Self::ProxyDnsTlsNameInvalid => "a DNS server's TLS name must be a valid host name",
            Self::ProxyDnsUrlInvalid => {
                "a DNS over HTTPS server needs an https URL with an IP address and a path"
            }
            Self::ProxyDnsUrlHostname => {
                "a DNS over HTTPS server named by a host name also needs its IP address"
            }
            Self::ProxyDnsUrlSecretMisplaced => {
                "a DNS over HTTPS URL can link a secret in its path, and nowhere else"
            }
            Self::ProxyDnsUrlSecretUnknown { .. } => {
                "a DNS over HTTPS URL links a secret that does not exist"
            }
            Self::ProxyDnsUrlSecretInvalid { .. } => {
                "a secret a DNS over HTTPS URL links does not open, or cannot be part of a path"
            }
            Self::ProxyDnsPlainAfterEncrypted => {
                "a plain DNS server cannot follow an encrypted one"
            }
            Self::ProxyDnsServerDuplicate => "a DNS server is listed only once",
            Self::ProxyCredentialTooLarge => "proxy credential is too large",
            Self::ProxySshUsernameRequired => "SSH requires a username",
            Self::ProxySshKeyRequired => "SSH requires an Ed25519 or ML-DSA private key",
            Self::ProxySshPasswordUnsupported => {
                "SSH requires an Ed25519 or ML-DSA private key and takes no password"
            }
            Self::ProxySocks5PasswordNeedsUsername => "SOCKS5 proxy password requires a username",
            Self::ProxySocks5CredentialLength => "SOCKS5 credentials must fit in 255 bytes",
            Self::ProxyHttpUsernameColon => "HTTP proxy username cannot contain a colon",
            Self::ProxyHttp3PasswordNeedsUsername => "HTTP/3 proxy password requires a username",
            Self::ProxyI2pCredentialUnsupported => "an I2P proxy takes no credentials",
            Self::ProxyI2pQuantityRange => "I2P tunnel quantity must be between 1 and 16",
            Self::ProxyI2pLengthRange => "I2P tunnel length must be between 0 and 7",
            Self::ProxyI2pVarianceRange => "I2P tunnel length variance must be between -7 and 7",
            Self::ProxyI2pBuiltinUnavailable => {
                "the built-in I2P router is unavailable on this path"
            }
            Self::BuiltInRouterPathConflict => {
                "built-in I2P proxies must share one egress, proxy chain and bootstrap DNS profile"
            }
            Self::BuiltInRouterUnconfirmed => {
                "choose a route and a DNS profile to enable the built-in I2P router for the first time"
            }
            Self::ProxyTunnel(detail) => return detail.fmt(f),
            Self::ProxyKindImmutable => "create a new profile to change proxy type",
            Self::ProxyKindLockedByPool => {
                "proxy kind cannot change while the proxy belongs to a pool"
            }
            Self::ProxyLimitReached => "at most 128 proxy profiles are supported",
            Self::ProxyRevisionChanged => "proxy revision changed",
            Self::ProxyGone => "proxy no longer exists",
            Self::ProxyNotFound => "proxy not found",
            Self::ProxyInPool { pools, routes } => {
                let mut users: Vec<String> =
                    pools.iter().map(|pool| format!("pool {pool}")).collect();
                if !routes.is_empty() {
                    users.push(RouteHolders(routes).to_string());
                }
                return write!(
                    f,
                    "proxy is used by {}; replace it there or take it out first",
                    users.join(", ")
                );
            }
            Self::ProxyInUse { routes } => {
                return write!(
                    f,
                    "proxy is used by {}; replace it there or take it out first",
                    RouteHolders(routes)
                );
            }
            Self::ProxyLastOnRoute { routes } => {
                return write!(
                    f,
                    "taking the proxy out would leave no proxy for {}; choose one to replace it",
                    RouteHolders(routes)
                );
            }
            Self::FeedRouteInUse { webhook } => {
                return write!(f, "the feed's route is used by webhook {webhook}");
            }
            Self::ProxyHostKeyNotSsh => "only SSH profiles have host-key trust",

            Self::DnsListNameLength => "DNS server list name must contain 1–128 characters",
            Self::DnsListNotFound => "DNS server list not found",
            Self::DnsListLimitReached => {
                return write!(
                    f,
                    "at most {} DNS server lists are supported",
                    super::MAX_DNS_LISTS
                );
            }
            Self::DnsListInUse { profiles } => {
                return write!(
                    f,
                    "DNS server list is used by {}",
                    profiles
                        .iter()
                        .map(|name| format!("DNS profile {name}"))
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            Self::DnsProfileNameLength => "DNS profile name must contain 1–128 characters",
            Self::DnsProfileNotFound => "DNS profile not found",
            Self::DnsProfileLimitReached => {
                return write!(
                    f,
                    "at most {} DNS profiles are supported",
                    super::MAX_DNS_PROFILES
                );
            }
            Self::DnsProfileBuiltIn => "the System DNS profile cannot be changed or deleted",
            Self::DnsProfileInUse { routes, proxies } => {
                let mut users: Vec<String> = Vec::new();
                if routes.is_empty() && proxies.is_empty() {
                    users.push("the built-in I2P router".to_owned());
                }
                if !routes.is_empty() {
                    users.push(StoredRouteHolders(routes).to_string());
                }
                users.extend(proxies.iter().map(|id| format!("proxy {id}")));
                return write!(f, "DNS profile is used by {}", users.join(", "));
            }
            Self::DnsProfileKind {
                expected: super::DnsProfileKind::Route,
            } => "a route selects a route DNS profile or System",
            Self::DnsProfileKind {
                expected: super::DnsProfileKind::ProxyName,
            } => "a proxy selects a proxy name DNS profile or System",
            Self::DnsProfileProxyNameInvalid => {
                "a proxy name DNS profile is answered by the system or by listed servers asked from the egress"
            }
            Self::DnsProfileKindImmutable => {
                "what a DNS profile answers for cannot be changed after it is created"
            }
            Self::DnsProfileKindRequired => {
                "a new DNS profile says whether routes or proxies select it"
            }
            Self::DnsProfileListRequired => {
                "a DNS profile where Weaver answers needs a server list"
            }
            Self::DnsProfileTrustInvalid => {
                "the system takes answers as sent, and the proxy's answers are taken as sent or validated here"
            }
            Self::DnsProfileNeedsProxy { routes } => {
                return write!(
                    f,
                    "the proxy cannot answer for {}, which has a leg or rung with no proxy",
                    RouteHolders(routes)
                );
            }
            Self::DnsProfileNeedsWireGuard { routes } => {
                return write!(
                    f,
                    "only a WireGuard proxy's answers can be validated here, and {} reaches another kind",
                    RouteHolders(routes)
                );
            }
            Self::DnsProfileNeedsTunnelDns { proxies, routes } => {
                let proxies: Vec<String> = proxies.iter().map(|id| format!("proxy {id}")).collect();
                let lists = if proxies.len() == 1 { "lists" } else { "list" };
                return write!(
                    f,
                    "{} {lists} no DNS servers of its tunnel, and {} needs them to answer names",
                    proxies.join(", "),
                    RouteHolders(routes)
                );
            }

            Self::SpeedTestAlreadyRunning { run } => {
                return write!(
                    f,
                    "speed test {run} is still running; cancel it or wait for it to finish"
                );
            }
            Self::SpeedTestQueueBusy => {
                "the previous speed test is still giving the queue back; start again once it has"
            }
            Self::SpeedTestUsenetNeedsServer => {
                "a Usenet speed test runs on a server; a feed can run a bandwidth test only"
            }
            Self::SpeedTestTorrentNeedsTorrentRoute => {
                "a torrent speed test runs on a torrent route"
            }
            Self::SpeedTestTorrentsOff => {
                "torrents are off; turn them on to run a torrent speed test"
            }
            Self::SpeedTestOverI2p => {
                "a speed test reaches clearnet hosts only, and this route reaches I2P"
            }
            Self::SpeedTestLegDownAll => {
                "every leg of the route would be down; leave at least one leg up"
            }
            Self::SpeedTestQuotaBlocked { holder, name, .. } => {
                let holder = match holder {
                    SpeedTestQuotaHolder::Server => "server",
                    SpeedTestQuotaHolder::Egress => "egress",
                };
                return write!(
                    f,
                    "{holder} {name} has used its download quota, and a speed test books its bytes against it"
                );
            }
            Self::SpeedTestLeaseRefused { name, reason, .. } => {
                return write!(f, "server {name} cannot lend its connections: {reason}");
            }

            Self::TestNeedsRoute => "a test goes through a route drafted for it",
            Self::TestTargetRequired => "a test of the route alone needs a host and port to reach",
            Self::TestSubjectInRoute => {
                "the route a proxy is tested through cannot carry that proxy"
            }
            Self::TestPathCount { limit } => {
                return write!(
                    f,
                    "a test tries every path through the route, and at most {limit}; draft a smaller route"
                );
            }
        };
        f.write_str(sentence)
    }
}

impl std::error::Error for NetworkRefusal {}

fn keys(routes: &[Consumer]) -> Vec<String> {
    routes.iter().map(|route| route.key()).collect()
}

// The owner of a route, as a refusal names it.
struct RouteHolder(Consumer);

impl std::fmt::Display for RouteHolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Consumer::Server(id) => write!(f, "server {id}"),
            Consumer::Post(id) => write!(f, "the posting route of server {id}"),
            Consumer::Rss(id) => write!(f, "RSS feed {id}"),
            Consumer::Outbound => f.write_str("the default outbound route"),
            Consumer::SignIn => f.write_str("the sign-in provider route"),
            Consumer::CrossSeedSearch => f.write_str("the cross-seed search route"),
            Consumer::I2pBrowsing => f.write_str("the I2P browsing route"),
            Consumer::Share(id) => write!(f, "SMB share {id}"),
            Consumer::ShareDiscovery => f.write_str("the SMB server search route"),
            Consumer::Torrent(TorrentScope::Default) => f.write_str("the default torrent route"),
            Consumer::Torrent(TorrentScope::Category(id)) => {
                write!(f, "the torrent route of category {id}")
            }
            Consumer::Torrent(TorrentScope::TrackerRule(id)) => {
                write!(f, "the torrent route of tracker rule {id}")
            }
        }
    }
}

// The owners of several routes, as a refusal names them; a drafted route,
// which has no owner yet, as the route.
struct RouteHolders<'a>(&'a [Consumer]);

impl std::fmt::Display for RouteHolders<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.is_empty() {
            return f.write_str("the route");
        }
        for (index, holder) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{}", RouteHolder(*holder))?;
        }
        Ok(())
    }
}

// Stored route keys, each named as its owner when the key can be read, and
// as stored when it cannot.
struct StoredRouteHolders<'a>(&'a [String]);

impl std::fmt::Display for StoredRouteHolders<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, key) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            match Consumer::from_key(key) {
                Some(holder) => write!(f, "{}", RouteHolder(holder))?,
                None => write!(f, "route {key}")?,
            }
        }
        Ok(())
    }
}

// Callers that report a plain string keep `?` working.
impl From<NetworkRefusal> for String {
    fn from(refusal: NetworkRefusal) -> Self {
        refusal.to_string()
    }
}

impl From<&NetworkRefusal> for Refusal {
    fn from(refusal: &NetworkRefusal) -> Self {
        Self {
            code: RefusalCode::Network(refusal.code()),
            reason: None,
            message: refusal.to_string(),
            params: refusal.params(),
        }
    }
}

impl From<NetworkRefusal> for Refusal {
    fn from(refusal: NetworkRefusal) -> Self {
        Self::from(&refusal)
    }
}

impl From<NetworkRefusal> for weaver_server_db::persistence::StateError {
    fn from(refusal: NetworkRefusal) -> Self {
        Self::Refused(refusal.into())
    }
}

// A profile the tunnel engine cannot use is refused in the engine's words.
impl From<weaver_tunnel::TunnelError> for NetworkRefusal {
    fn from(error: weaver_tunnel::TunnelError) -> Self {
        Self::ProxyTunnel(super::leg_down::Held::new(error))
    }
}

#[cfg(test)]
#[path = "refusal_tests.rs"]
mod tests;
