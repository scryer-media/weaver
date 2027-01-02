// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{BTreeMap, BTreeSet};

use super::EgressQuotaFault as Quota;
use super::NetworkRefusal as R;
use super::{Consumer, TorrentScope};
use weaver_server_db::persistence::error::{Refusal, StateError};
use weaver_server_db::persistence::refusal_code::RefusalCode;

// Every refusal with the code and the sentence a client is promised. A code
// is part of the API: renaming one, or rewording a sentence, fails here.
fn table() -> Vec<(R, &'static str, &'static str)> {
    vec![
        (
            R::EgressNameLength,
            "EGRESS_NAME_LENGTH",
            "egress name must contain 1–128 characters",
        ),
        (
            R::EgressSystemImmutable,
            "EGRESS_SYSTEM_IMMUTABLE",
            "the System egress cannot be renamed, rebound, or disabled",
        ),
        (
            R::EgressSystemBindingReserved,
            "EGRESS_SYSTEM_BINDING_RESERVED",
            "only egress 0 may use the System binding",
        ),
        (
            R::EgressInterfaceNameInvalid,
            "EGRESS_INTERFACE_NAME_INVALID",
            "interface name must be nonempty and contain no NUL",
        ),
        (
            R::EgressInterfaceNameRequired,
            "EGRESS_INTERFACE_NAME_REQUIRED",
            "interface name is required",
        ),
        (
            R::EgressInterfaceBindingUnsupported,
            "EGRESS_INTERFACE_BINDING_UNSUPPORTED",
            "Interface binding is not supported on Windows; use a source address",
        ),
        (
            R::EgressSourceAddressRequired,
            "EGRESS_SOURCE_ADDRESS_REQUIRED",
            "source address is required",
        ),
        (
            R::EgressSourceAddressInvalid,
            "EGRESS_SOURCE_ADDRESS_INVALID",
            "invalid source address",
        ),
        (
            R::EgressSourceAddressNotUnicast,
            "EGRESS_SOURCE_ADDRESS_NOT_UNICAST",
            "source address must be a unicast host address",
        ),
        (
            R::EgressSpeedLimitTooLarge,
            "EGRESS_SPEED_LIMIT_TOO_LARGE",
            "egress speed limit is too large",
        ),
        (
            R::EgressQuota(Quota::LimitTooLarge),
            "EGRESS_QUOTA_LIMIT_TOO_LARGE",
            "egress quota limit exceeds database range",
        ),
        (
            R::EgressQuota(Quota::SoftAboveHard),
            "EGRESS_QUOTA_SOFT_ABOVE_HARD",
            "egress upload soft cap must not exceed its hard cap",
        ),
        (
            R::EgressQuota(Quota::ResetTimeRange),
            "EGRESS_QUOTA_RESET_TIME_RANGE",
            "egress quota reset time must be between 0 and 1439",
        ),
        (
            R::EgressQuota(Quota::MonthlyResetDayRange),
            "EGRESS_QUOTA_RESET_DAY_RANGE",
            "egress quota monthly reset day must be between 1 and 31",
        ),
        (R::EgressGone, "EGRESS_NOT_FOUND", "egress no longer exists"),
        (R::EgressNotFound, "EGRESS_NOT_FOUND", "egress not found"),
        (
            R::EgressSystemUndeletable,
            "EGRESS_SYSTEM_UNDELETABLE",
            "the System egress cannot be deleted",
        ),
        (
            R::EgressInUse(Consumer::Torrent(TorrentScope::Category(5))),
            "EGRESS_IN_USE",
            "egress is used by the torrent route of category 5",
        ),
        (
            R::PoolNameLength,
            "POOL_NAME_LENGTH",
            "pool name must contain 1–128 characters",
        ),
        (
            R::PoolMemberCount,
            "POOL_MEMBER_COUNT",
            "a pool takes at most sixteen members",
        ),
        (
            R::PoolProxyRepeated,
            "POOL_PROXY_REPEATED",
            "a proxy cannot appear twice in a pool",
        ),
        (
            R::PoolProxyMissing,
            "POOL_PROXY_MISSING",
            "pool references a missing proxy",
        ),
        (
            R::PoolMemberKindMismatch,
            "POOL_MEMBER_KIND_MISMATCH",
            "all pool members must have the pool's proxy kind",
        ),
        (R::PoolGone, "POOL_NOT_FOUND", "proxy pool no longer exists"),
        (
            R::PoolInUse(Consumer::Rss(4)),
            "POOL_IN_USE",
            "pool is used by RSS feed 4",
        ),
        (
            R::PoolEditRepeatsProxy,
            "POOL_EDIT_REPEATS_PROXY",
            "pool edit would repeat a proxy in an existing ladder",
        ),
        (
            R::PoolInUseEmpty(Consumer::Torrent(TorrentScope::Default)),
            "POOL_IN_USE_EMPTY",
            "pool is used by the default torrent route and needs at least one member",
        ),
        (
            R::RouteLegCount,
            "ROUTE_LEG_COUNT",
            "a route requires between one and eight legs",
        ),
        (
            R::RouteLegWeightRange,
            "ROUTE_LEG_WEIGHT_RANGE",
            "leg weights must be between 1 and 100",
        ),
        (
            R::RouteLegWeightSum,
            "ROUTE_LEG_WEIGHT_SUM",
            "leg weights must sum to exactly 100",
        ),
        (
            R::RouteLadderRungCount,
            "ROUTE_LADDER_RUNG_COUNT",
            "a ladder requires between one and eight rungs",
        ),
        (
            R::RouteChainLength,
            "ROUTE_CHAIN_LENGTH",
            "a chain requires two or three proxies",
        ),
        (
            R::RouteDirectPathFalse,
            "ROUTE_DIRECT_PATH_FALSE",
            "a direct path must be true",
        ),
        (
            R::RouteAndRoutingBoth,
            "ROUTE_AND_ROUTING_BOTH",
            "specify route or routing, not both",
        ),
        (
            R::RouteEgressMissing,
            "ROUTE_EGRESS_MISSING",
            "route references a missing egress",
        ),
        (
            R::RouteEgressDisabled,
            "ROUTE_EGRESS_DISABLED",
            "route references a disabled egress",
        ),
        (
            R::RoutePoolMissing,
            "ROUTE_POOL_MISSING",
            "route references a missing pool",
        ),
        (
            R::RoutePoolEmpty,
            "ROUTE_POOL_EMPTY",
            "route references a pool with no members",
        ),
        (
            R::RouteProxyMissing,
            "ROUTE_PROXY_MISSING",
            "route references a missing proxy",
        ),
        (
            R::RoutingProxyMissing,
            "ROUTE_PROXY_MISSING",
            "routing policy references a missing proxy",
        ),
        (
            R::RouteProxyRepeated,
            "ROUTE_PROXY_REPEATED",
            "a proxy cannot appear twice in a ladder, including pools and chains",
        ),
        (
            R::RoutingProxyRepeated,
            "ROUTE_PROXY_REPEATED",
            "a proxy cannot appear twice in a ladder",
        ),
        (
            R::RoutingProxyCount,
            "ROUTE_PROXY_COUNT",
            "a route supports at most eight proxies",
        ),
        (
            R::RouteChainTransport,
            "ROUTE_CHAIN_TRANSPORT",
            "WireGuard and HTTP/3 must be the first proxy in a chain, directly above the egress; WireGuard may also sit directly on another WireGuard proxy",
        ),
        (
            R::RouteHasAdvancedLegs,
            "ROUTE_HAS_ADVANCED_LEGS",
            "this route has advanced legs; edit it in Networking instead of replacing its legacy projection",
        ),
        (
            R::RouteConsumerGone,
            "ROUTE_CONSUMER_NOT_FOUND",
            "routing consumer no longer exists",
        ),
        (
            R::TorrentRouteExit(super::TorrentRouteFault::Legs),
            "TORRENT_ROUTE_LEGS",
            "a torrent route has one leg",
        ),
        (
            R::TorrentRouteExit(super::TorrentRouteFault::Exits),
            "TORRENT_ROUTE_EXITS",
            "a torrent route has at most eight exits",
        ),
        (
            R::BandwidthLimitTooLarge,
            "BANDWIDTH_LIMIT_TOO_LARGE",
            "bandwidth limit is too large",
        ),
        (
            R::BandwidthSplitRange,
            "BANDWIDTH_SPLIT_RANGE",
            "a bandwidth split gives usenet 1% to 99%",
        ),
        (
            R::WireGuardPathConflict {
                proxy: 2,
                egress: 0,
                paths: vec![vec![1, 2], vec![2]],
            },
            "WIREGUARD_PROXY_PATH_CONFLICT",
            "WireGuard proxy 2 is used on egress 0 by two different paths (proxy 1 → proxy 2 and proxy 2); a WireGuard server accepts one connection per key, so a WireGuard proxy may reach the egress by only one path",
        ),
        (
            R::WireGuardInstanceLimit {
                required: 3,
                limit: 2,
            },
            "WIREGUARD_INSTANCE_LIMIT",
            "routes require 3 WireGuard instances × 516 MiB = 1548 MiB; this host permits 2 instances (available memory / 4 / 516 MiB, clamped to 1–8). Pool members count individually.",
        ),
        (
            R::ProxyNameLength,
            "PROXY_NAME_LENGTH",
            "proxy name must contain 1–128 characters",
        ),
        (
            R::ProxyEndpointInvalid,
            "PROXY_ENDPOINT_INVALID",
            "proxy endpoint must have a valid host and port",
        ),
        (
            R::ProxyTimeoutRange,
            "PROXY_TIMEOUT_RANGE",
            "proxy timeout must be between 1 and 300 seconds",
        ),
        (
            R::ProxyAddressCount,
            "PROXY_ADDRESS_COUNT",
            "a WireGuard proxy takes at most 8 tunnel addresses",
        ),
        (
            R::ProxyDnsServerCount,
            "PROXY_DNS_SERVER_COUNT",
            "a DNS server list holds at most 10 servers",
        ),
        (
            R::ProxyDnsServerInvalid,
            "PROXY_DNS_SERVER_INVALID",
            "DNS servers must be IP addresses",
        ),
        (
            R::ProxyDnsServersRequired,
            "PROXY_DNS_SERVERS_REQUIRED",
            "a DNS server list needs at least one server",
        ),
        (
            R::ProxyDnsTlsNameInvalid,
            "PROXY_DNS_TLS_NAME_INVALID",
            "a DNS server's TLS name must be a valid host name",
        ),
        (
            R::ProxyDnsUrlInvalid,
            "PROXY_DNS_URL_INVALID",
            "a DNS over HTTPS server needs an https URL with an IP address and a path",
        ),
        (
            R::ProxyDnsUrlHostname,
            "PROXY_DNS_URL_HOSTNAME",
            "a DNS over HTTPS server named by a host name also needs its IP address",
        ),
        (
            R::ProxyDnsUrlSecretMisplaced,
            "PROXY_DNS_URL_SECRET_MISPLACED",
            "a DNS over HTTPS URL can link a secret in its path, and nowhere else",
        ),
        (
            R::ProxyDnsUrlSecretUnknown {
                name: Some("Resolver".into()),
            },
            "PROXY_DNS_URL_SECRET_UNKNOWN",
            "a DNS over HTTPS URL links a secret that does not exist",
        ),
        (
            R::ProxyDnsUrlSecretInvalid {
                name: "Resolver".into(),
            },
            "PROXY_DNS_URL_SECRET_INVALID",
            "a secret a DNS over HTTPS URL links does not open, or cannot be part of a path",
        ),
        (
            R::ProxyDnsPlainAfterEncrypted,
            "PROXY_DNS_PLAIN_AFTER_ENCRYPTED",
            "a plain DNS server cannot follow an encrypted one",
        ),
        (
            R::ProxyDnsServerDuplicate,
            "PROXY_DNS_SERVER_DUPLICATE",
            "a DNS server is listed only once",
        ),
        (
            R::DnsListNameLength,
            "DNS_LIST_NAME_LENGTH",
            "DNS server list name must contain 1–128 characters",
        ),
        (
            R::DnsListNotFound,
            "DNS_LIST_NOT_FOUND",
            "DNS server list not found",
        ),
        (
            R::DnsListLimitReached,
            "DNS_LIST_LIMIT_REACHED",
            "at most 128 DNS server lists are supported",
        ),
        (
            R::DnsListInUse {
                profiles: vec!["Quad".into(), "Home".into()],
            },
            "DNS_LIST_IN_USE",
            "DNS server list is used by DNS profile Quad, DNS profile Home",
        ),
        (
            R::DnsProfileNameLength,
            "DNS_PROFILE_NAME_LENGTH",
            "DNS profile name must contain 1–128 characters",
        ),
        (
            R::DnsProfileNotFound,
            "DNS_PROFILE_NOT_FOUND",
            "DNS profile not found",
        ),
        (
            R::DnsProfileLimitReached,
            "DNS_PROFILE_LIMIT_REACHED",
            "at most 128 DNS profiles are supported",
        ),
        (
            R::DnsProfileBuiltIn,
            "DNS_PROFILE_BUILT_IN",
            "the System DNS profile cannot be changed or deleted",
        ),
        (
            R::DnsProfileInUse {
                routes: vec!["server:3".into(), "outbound".into(), "server:x".into()],
                proxies: vec![4],
            },
            "DNS_PROFILE_IN_USE",
            "DNS profile is used by server 3, the default outbound route, route server:x, proxy 4",
        ),
        (
            R::DnsProfileListRequired,
            "DNS_PROFILE_LIST_REQUIRED",
            "a DNS profile where Weaver answers needs a server list",
        ),
        (
            R::DnsProfileTrustInvalid,
            "DNS_PROFILE_TRUST_INVALID",
            "the system takes answers as sent, and the proxy's answers are taken as sent or validated here",
        ),
        (
            R::DnsProfileNeedsProxy {
                routes: vec![Consumer::Rss(2)],
            },
            "DNS_PROFILE_NEEDS_PROXY",
            "the proxy cannot answer for RSS feed 2, which has a leg or rung with no proxy",
        ),
        (
            R::DnsProfileNeedsWireGuard {
                routes: vec![Consumer::Torrent(TorrentScope::Default)],
            },
            "DNS_PROFILE_NEEDS_WIREGUARD",
            "only a WireGuard proxy's answers can be validated here, and the default torrent route reaches another kind",
        ),
        (
            R::DnsProfileNeedsTunnelDns {
                proxies: vec![3, 4],
                routes: vec![Consumer::Server(1)],
            },
            "DNS_PROFILE_NEEDS_TUNNEL_DNS",
            "proxy 3, proxy 4 list no DNS servers of its tunnel, and server 1 needs them to answer names",
        ),
        (
            R::DnsProfileKind {
                expected: crate::proxies::DnsProfileKind::Route,
            },
            "DNS_PROFILE_KIND",
            "a route selects a route DNS profile or System",
        ),
        (
            R::DnsProfileProxyNameInvalid,
            "DNS_PROFILE_PROXY_NAME_INVALID",
            "a proxy name DNS profile is answered by the system or by listed servers asked from the egress",
        ),
        (
            R::DnsProfileKindImmutable,
            "DNS_PROFILE_KIND_IMMUTABLE",
            "what a DNS profile answers for cannot be changed after it is created",
        ),
        (
            R::DnsProfileKindRequired,
            "DNS_PROFILE_KIND_REQUIRED",
            "a new DNS profile says whether routes or proxies select it",
        ),
        (
            R::ProxyCredentialTooLarge,
            "PROXY_CREDENTIAL_TOO_LARGE",
            "proxy credential is too large",
        ),
        (
            R::ProxySshUsernameRequired,
            "PROXY_SSH_USERNAME_REQUIRED",
            "SSH requires a username",
        ),
        (
            R::ProxySshKeyRequired,
            "PROXY_SSH_KEY_REQUIRED",
            "SSH requires an Ed25519 or ML-DSA private key",
        ),
        (
            R::ProxySshPasswordUnsupported,
            "PROXY_SSH_PASSWORD_UNSUPPORTED",
            "SSH requires an Ed25519 or ML-DSA private key and takes no password",
        ),
        (
            R::ProxySocks5PasswordNeedsUsername,
            "PROXY_SOCKS5_PASSWORD_NEEDS_USERNAME",
            "SOCKS5 proxy password requires a username",
        ),
        (
            R::ProxySocks5CredentialLength,
            "PROXY_SOCKS5_CREDENTIAL_LENGTH",
            "SOCKS5 credentials must fit in 255 bytes",
        ),
        (
            R::ProxyHttpUsernameColon,
            "PROXY_HTTP_USERNAME_COLON",
            "HTTP proxy username cannot contain a colon",
        ),
        (
            R::ProxyHttp3PasswordNeedsUsername,
            "PROXY_HTTP3_PASSWORD_NEEDS_USERNAME",
            "HTTP/3 proxy password requires a username",
        ),
        (
            weaver_tunnel::TunnelError::Configuration(
                weaver_tunnel::ConfigFault::SshKeyUnsupported { algorithm: None },
            )
            .into(),
            "PROXY_TUNNEL_CONFIGURATION",
            weaver_tunnel::ED25519_ONLY_PRIVATE_KEY_MESSAGE,
        ),
        (
            R::ProxyKindImmutable,
            "PROXY_KIND_IMMUTABLE",
            "create a new profile to change proxy type",
        ),
        (
            R::ProxyKindLockedByPool,
            "PROXY_KIND_LOCKED_BY_POOL",
            "proxy kind cannot change while the proxy belongs to a pool",
        ),
        (
            R::ProxyLimitReached,
            "PROXY_LIMIT_REACHED",
            "at most 128 proxy profiles are supported",
        ),
        (
            R::ProxyRevisionChanged,
            "PROXY_REVISION_CHANGED",
            "proxy revision changed",
        ),
        (R::ProxyGone, "PROXY_NOT_FOUND", "proxy no longer exists"),
        (R::ProxyNotFound, "PROXY_NOT_FOUND", "proxy not found"),
        (
            R::ProxyInPool {
                pools: vec![2, 5],
                routes: vec![Consumer::Rss(4)],
            },
            "PROXY_IN_POOL",
            "proxy is used by pool 2, pool 5, RSS feed 4; replace it there or take it out first",
        ),
        (
            R::ProxyInUse {
                routes: vec![Consumer::Server(3), Consumer::Outbound],
            },
            "PROXY_IN_USE",
            "proxy is used by server 3, the default outbound route; replace it there or take it out first",
        ),
        (
            R::ProxyLastOnRoute {
                routes: vec![Consumer::Torrent(TorrentScope::Default)],
            },
            "PROXY_LAST_ON_ROUTE",
            "taking the proxy out would leave no proxy for the default torrent route; choose one to replace it",
        ),
        (
            R::FeedRouteInUse {
                webhook: "Chat".into(),
            },
            "FEED_ROUTE_IN_USE",
            "the feed's route is used by webhook Chat",
        ),
        (
            R::ProxyHostKeyNotSsh,
            "PROXY_HOST_KEY_NOT_SSH",
            "only SSH profiles have host-key trust",
        ),
        (
            R::SpeedTestAlreadyRunning { run: 4 },
            "SPEED_TEST_ALREADY_RUNNING",
            "speed test 4 is still running; cancel it or wait for it to finish",
        ),
        (
            R::SpeedTestQueueBusy,
            "SPEED_TEST_QUEUE_BUSY",
            "the previous speed test is still giving the queue back; start again once it has",
        ),
        (
            R::SpeedTestUsenetNeedsServer,
            "SPEED_TEST_USENET_NEEDS_SERVER",
            "a Usenet speed test runs on a server; a feed can run a bandwidth test only",
        ),
        (
            R::SpeedTestTorrentNeedsTorrentRoute,
            "SPEED_TEST_TORRENT_NEEDS_TORRENT_ROUTE",
            "a torrent speed test runs on a torrent route",
        ),
        (
            R::SpeedTestTorrentsOff,
            "SPEED_TEST_TORRENTS_OFF",
            "torrents are off; turn them on to run a torrent speed test",
        ),
        (
            R::SpeedTestOverI2p,
            "SPEED_TEST_OVER_I2P",
            "a speed test reaches clearnet hosts only, and this route reaches I2P",
        ),
        (
            R::SpeedTestLegDownAll,
            "SPEED_TEST_LEG_DOWN_ALL",
            "every leg of the route would be down; leave at least one leg up",
        ),
        (
            R::SpeedTestQuotaBlocked {
                holder: super::SpeedTestQuotaHolder::Egress,
                id: 3,
                name: "Uplink".into(),
            },
            "SPEED_TEST_QUOTA_BLOCKED",
            "egress Uplink has used its download quota, and a speed test books its bytes against it",
        ),
        (
            R::SpeedTestLeaseRefused {
                server: 2,
                name: "Primary".into(),
                reason: weaver_server_base::operations::speed_test::LeaseRefusal::OutOfService,
            },
            "SPEED_TEST_LEASE_REFUSED",
            "server Primary cannot lend its connections: its health tracker has it out of service",
        ),
        (
            R::TestNeedsRoute,
            "TEST_NEEDS_ROUTE",
            "a test goes through a route drafted for it",
        ),
        (
            R::TestTargetRequired,
            "TEST_TARGET_REQUIRED",
            "a test of the route alone needs a host and port to reach",
        ),
        (
            R::TestSubjectInRoute,
            "TEST_SUBJECT_IN_ROUTE",
            "the route a proxy is tested through cannot carry that proxy",
        ),
        (
            R::TestPathCount { limit: 64 },
            "TEST_PATH_COUNT",
            "a test tries every path through the route, and at most 64; draft a smaller route",
        ),
        (
            R::RouteI2pLastHop,
            "ROUTE_I2P_LAST_HOP",
            "an I2P proxy is the last hop of a chain",
        ),
        (
            R::RouteI2pTorrentOnly(Consumer::Server(3)),
            "ROUTE_I2P_TORRENT_ONLY",
            "only a torrent, feed or search route may reach an I2P proxy, and server 3 is none",
        ),
        (
            R::RouteI2pNotMixed,
            "ROUTE_I2P_NOT_MIXED",
            "a route that reaches I2P reaches nothing else: every rung ends in I2P and nothing goes direct",
        ),
        (
            R::ProxyI2pCredentialUnsupported,
            "PROXY_I2P_CREDENTIAL_UNSUPPORTED",
            "an I2P proxy takes no credentials",
        ),
        (
            R::ProxyI2pQuantityRange,
            "PROXY_I2P_QUANTITY_RANGE",
            "I2P tunnel quantity must be between 1 and 16",
        ),
        (
            R::ProxyI2pLengthRange,
            "PROXY_I2P_LENGTH_RANGE",
            "I2P tunnel length must be between 0 and 7",
        ),
        (
            R::ProxyI2pVarianceRange,
            "PROXY_I2P_VARIANCE_RANGE",
            "I2P tunnel length variance must be between -7 and 7",
        ),
        (
            R::ProxyI2pBuiltinUnavailable,
            "I2P_BUILTIN_UNAVAILABLE",
            "the built-in I2P router is unavailable on this path",
        ),
        (
            R::BuiltInRouterPathConflict,
            "I2P_BUILTIN_PATH_CONFLICT",
            "built-in I2P proxies must share one egress, proxy chain and bootstrap DNS profile",
        ),
        (
            R::BuiltInRouterUnconfirmed,
            "I2P_ROUTE_AND_DNS_UNCONFIRMED",
            "choose a route and a DNS profile to enable the built-in I2P router for the first time",
        ),
    ]
}

// Names every variant, so a new one does not compile until it is listed here
// and, by the count below, has its row in the table.
fn slot(refusal: &R) -> usize {
    match refusal {
        R::EgressNameLength => 0,
        R::EgressSystemImmutable => 1,
        R::EgressSystemBindingReserved => 2,
        R::EgressInterfaceNameInvalid => 3,
        R::EgressInterfaceNameRequired => 4,
        R::EgressInterfaceBindingUnsupported => 5,
        R::EgressSourceAddressRequired => 6,
        R::EgressSourceAddressInvalid => 7,
        R::EgressSourceAddressNotUnicast => 8,
        R::EgressSpeedLimitTooLarge => 9,
        R::EgressQuota(Quota::LimitTooLarge) => 10,
        R::EgressQuota(Quota::SoftAboveHard) => 11,
        R::EgressQuota(Quota::ResetTimeRange) => 12,
        R::EgressQuota(Quota::MonthlyResetDayRange) => 13,
        R::EgressGone => 14,
        R::EgressNotFound => 15,
        R::EgressSystemUndeletable => 16,
        R::EgressInUse(_) => 17,
        R::PoolNameLength => 18,
        R::PoolMemberCount => 19,
        R::PoolProxyRepeated => 20,
        R::PoolProxyMissing => 21,
        R::PoolMemberKindMismatch => 22,
        R::PoolGone => 23,
        R::PoolInUse(_) => 24,
        R::PoolEditRepeatsProxy => 25,
        R::PoolInUseEmpty(_) => 26,
        R::RouteLegCount => 27,
        R::RouteLegWeightRange => 28,
        R::RouteLegWeightSum => 29,
        R::RouteLadderRungCount => 30,
        R::RouteChainLength => 31,
        R::RouteDirectPathFalse => 32,
        R::RouteAndRoutingBoth => 33,
        R::RouteEgressMissing => 34,
        R::RouteEgressDisabled => 35,
        R::RoutePoolMissing => 36,
        R::RoutePoolEmpty => 37,
        R::RouteProxyMissing => 38,
        R::RoutingProxyMissing => 39,
        R::RouteProxyRepeated => 40,
        R::RoutingProxyRepeated => 41,
        R::RoutingProxyCount => 42,
        R::RouteChainTransport => 43,
        R::RouteHasAdvancedLegs => 44,
        R::RouteConsumerGone => 45,
        R::WireGuardPathConflict { .. } => 46,
        R::WireGuardInstanceLimit { .. } => 47,
        R::ProxyNameLength => 48,
        R::ProxyEndpointInvalid => 49,
        R::ProxyTimeoutRange => 50,
        R::ProxyAddressCount => 51,
        R::ProxyDnsServerInvalid => 52,
        R::DnsListNameLength => 53,
        R::ProxyCredentialTooLarge => 54,
        R::ProxySshUsernameRequired => 55,
        R::ProxySshKeyRequired => 56,
        R::ProxySshPasswordUnsupported => 57,
        R::ProxySocks5PasswordNeedsUsername => 58,
        R::ProxySocks5CredentialLength => 59,
        R::ProxyHttpUsernameColon => 60,
        R::ProxyHttp3PasswordNeedsUsername => 61,
        R::ProxyTunnel(_) => 62,
        R::ProxyKindImmutable => 63,
        R::ProxyKindLockedByPool => 64,
        R::ProxyLimitReached => 65,
        R::ProxyRevisionChanged => 66,
        R::ProxyGone => 67,
        R::ProxyNotFound => 68,
        R::ProxyInPool { .. } => 69,
        R::ProxyInUse { .. } => 70,
        R::ProxyHostKeyNotSsh => 71,
        R::SpeedTestAlreadyRunning { .. } => 72,
        R::SpeedTestQueueBusy => 73,
        R::SpeedTestUsenetNeedsServer => 74,
        R::SpeedTestLegDownAll => 75,
        R::SpeedTestQuotaBlocked { .. } => 76,
        R::SpeedTestLeaseRefused { .. } => 77,
        R::TestTargetRequired => 78,
        R::TestSubjectInRoute => 79,
        R::TestPathCount { .. } => 80,
        R::TestNeedsRoute => 81,
        R::BandwidthLimitTooLarge => 82,
        R::BandwidthSplitRange => 83,
        R::SpeedTestTorrentNeedsTorrentRoute => 84,
        R::SpeedTestTorrentsOff => 85,
        R::TorrentRouteExit(super::TorrentRouteFault::Legs) => 86,
        R::TorrentRouteExit(super::TorrentRouteFault::Exits) => 87,
        R::ProxyDnsServersRequired => 88,
        R::ProxyDnsTlsNameInvalid => 89,
        R::ProxyDnsUrlInvalid => 90,
        R::ProxyDnsUrlHostname => 91,
        R::ProxyDnsPlainAfterEncrypted => 92,
        R::DnsListNotFound => 93,
        R::ProxyDnsServerDuplicate => 94,
        R::ProxyDnsServerCount => 95,
        R::DnsListLimitReached => 96,
        R::DnsListInUse { .. } => 97,
        R::DnsProfileNameLength => 98,
        R::DnsProfileNotFound => 99,
        R::DnsProfileLimitReached => 100,
        R::DnsProfileBuiltIn => 101,
        R::DnsProfileInUse { .. } => 102,
        R::DnsProfileListRequired => 103,
        R::DnsProfileTrustInvalid => 104,
        R::DnsProfileNeedsProxy { .. } => 105,
        R::DnsProfileNeedsWireGuard { .. } => 106,
        R::DnsProfileNeedsTunnelDns { .. } => 107,
        R::DnsProfileKind { .. } => 108,
        R::DnsProfileProxyNameInvalid => 109,
        R::DnsProfileKindImmutable => 110,
        R::DnsProfileKindRequired => 111,
        R::RouteI2pLastHop => 112,
        R::RouteI2pTorrentOnly(_) => 113,
        R::ProxyI2pCredentialUnsupported => 114,
        R::ProxyI2pQuantityRange => 115,
        R::ProxyI2pLengthRange => 116,
        R::ProxyI2pVarianceRange => 117,
        R::RouteI2pNotMixed => 118,
        R::ProxyI2pBuiltinUnavailable => 119,
        R::BuiltInRouterPathConflict => 120,
        R::SpeedTestOverI2p => 121,
        R::FeedRouteInUse { .. } => 122,
        R::BuiltInRouterUnconfirmed => 123,
        R::ProxyDnsUrlSecretMisplaced => 124,
        R::ProxyDnsUrlSecretUnknown { .. } => 125,
        R::ProxyDnsUrlSecretInvalid { .. } => 126,
        R::ProxyLastOnRoute { .. } => 127,
    }
}
const SLOTS: usize = 128;

#[test]
fn every_refusal_keeps_its_code_and_its_sentence() {
    let table = table();
    let slots: BTreeSet<usize> = table.iter().map(|(refusal, _, _)| slot(refusal)).collect();
    assert_eq!(slots.len(), table.len(), "a refusal has two rows");
    assert_eq!(
        slots,
        (0..SLOTS).collect(),
        "a refusal has no row in the table"
    );
    for (refusal, code, sentence) in table {
        assert_eq!(refusal.code().as_str(), code, "{refusal:?}");
        assert_eq!(refusal.to_string(), sentence, "{refusal:?}");
    }
}

#[test]
fn codes_are_screaming_snake_case_and_shared_only_by_the_same_condition() {
    let mut sentences: BTreeMap<&str, usize> = BTreeMap::new();
    for (_, code, _) in table() {
        assert!(
            !code.is_empty()
                && code.split('_').all(|word| !word.is_empty()
                    && word
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())),
            "{code}"
        );
        *sentences.entry(code).or_default() += 1;
    }
    let shared: Vec<&str> = sentences
        .into_iter()
        .filter(|&(_, count)| count > 1)
        .map(|(code, _)| code)
        .collect();
    assert_eq!(
        shared,
        [
            "EGRESS_NOT_FOUND",
            "PROXY_NOT_FOUND",
            "ROUTE_PROXY_MISSING",
            "ROUTE_PROXY_REPEATED",
        ]
    );
}

#[test]
fn a_refusal_reaches_a_state_error_as_its_plain_sentence_and_code() {
    for (refusal, code, sentence) in table() {
        let error = StateError::from(refusal.clone());
        // Nothing in the sentence reads as a storage fault.
        assert_eq!(error.to_string(), sentence);
        assert!(!sentence.contains("database error") && !sentence.contains("db error"));
        let carried = error.refusal().expect("a refusal");
        assert_eq!(carried.code, RefusalCode::Network(refusal.code()));
        assert_eq!(carried.code.as_str(), code);
        assert_eq!(carried.message, sentence);
        assert_eq!(carried, &Refusal::from(refusal));
    }
    // A storage fault is not a refusal and keeps its own wording.
    let fault = StateError::Database(weaver_server_db::persistence::StoreFault::injected(
        "unknown stored egress binding",
    ));
    assert!(fault.refusal().is_none());
    assert_eq!(
        fault.to_string(),
        "database error: unknown stored egress binding"
    );
}

#[test]
fn only_the_sentences_that_name_values_carry_them() {
    for (refusal, code, _) in table() {
        let written = weaver_json::to_string(&refusal.params()).unwrap();
        let params: serde_json::Value = serde_json::from_str(&written).unwrap();
        // As compact as a plain write of it. Its keys are in the order they
        // were written, which the reader keeps in some builds only.
        assert_eq!(written.len(), params.to_string().len());
        match code {
            "WIREGUARD_PROXY_PATH_CONFLICT" => assert_eq!(
                params,
                serde_json::json!({ "proxyId": 2, "egressId": 0, "paths": [[1, 2], [2]] })
            ),
            "WIREGUARD_INSTANCE_LIMIT" => assert_eq!(
                params,
                serde_json::json!({ "required": 3, "limit": 2, "instanceMib": 516 })
            ),
            "SPEED_TEST_ALREADY_RUNNING" => {
                assert_eq!(params, serde_json::json!({ "runId": 4 }))
            }
            "SPEED_TEST_QUOTA_BLOCKED" => assert_eq!(
                params,
                serde_json::json!({ "scope": "egress", "id": 3, "name": "Uplink" })
            ),
            "SPEED_TEST_LEASE_REFUSED" => assert_eq!(
                params,
                serde_json::json!({
                    "serverId": 2,
                    "name": "Primary",
                    "reasonCode": "OUT_OF_SERVICE",
                    "reason": "its health tracker has it out of service",
                })
            ),
            "TEST_PATH_COUNT" => assert_eq!(params, serde_json::json!({ "limit": 64 })),
            "PROXY_ADDRESS_COUNT" => assert_eq!(params, serde_json::json!({ "limit": 8 })),
            "PROXY_DNS_SERVER_COUNT" => assert_eq!(params, serde_json::json!({ "limit": 10 })),
            "EGRESS_IN_USE" => assert_eq!(
                params,
                serde_json::json!({ "consumer": "torrent:category:5" })
            ),
            "POOL_IN_USE" => assert_eq!(params, serde_json::json!({ "consumer": "rss:4" })),
            "POOL_IN_USE_EMPTY" => {
                assert_eq!(params, serde_json::json!({ "consumer": "torrent:default" }))
            }
            "PROXY_IN_POOL" => assert_eq!(
                params,
                serde_json::json!({ "poolId": 2, "pools": [2, 5], "routes": ["rss:4"] })
            ),
            "PROXY_IN_USE" => assert_eq!(
                params,
                serde_json::json!({ "consumer": "server:3", "routes": ["server:3", "outbound"] })
            ),
            "PROXY_LAST_ON_ROUTE" => {
                assert_eq!(params, serde_json::json!({ "routes": ["torrent:default"] }))
            }
            "FEED_ROUTE_IN_USE" => assert_eq!(params, serde_json::json!({ "webhook": "Chat" })),
            "DNS_LIST_IN_USE" => {
                assert_eq!(params, serde_json::json!({ "profiles": ["Quad", "Home"] }))
            }
            "DNS_PROFILE_IN_USE" => assert_eq!(
                params,
                serde_json::json!({ "routes": ["server:3", "outbound", "server:x"], "proxies": [4] })
            ),
            "DNS_PROFILE_KIND" => assert_eq!(params, serde_json::json!({ "expected": "ROUTE" })),
            "DNS_PROFILE_NEEDS_PROXY" => {
                assert_eq!(params, serde_json::json!({ "routes": ["rss:2"] }))
            }
            "DNS_PROFILE_NEEDS_WIREGUARD" => {
                assert_eq!(params, serde_json::json!({ "routes": ["torrent:default"] }))
            }
            "DNS_PROFILE_NEEDS_TUNNEL_DNS" => assert_eq!(
                params,
                serde_json::json!({ "proxies": [3, 4], "routes": ["server:1"] })
            ),
            "PROXY_DNS_URL_SECRET_UNKNOWN" | "PROXY_DNS_URL_SECRET_INVALID" => {
                assert_eq!(params, serde_json::json!({ "name": "Resolver" }))
            }
            "ROUTE_I2P_TORRENT_ONLY" => {
                assert_eq!(params, serde_json::json!({ "consumer": "server:3" }))
            }
            "PROXY_I2P_QUANTITY_RANGE" => {
                assert_eq!(params, serde_json::json!({ "min": 1, "max": 16 }))
            }
            "PROXY_I2P_LENGTH_RANGE" => {
                assert_eq!(params, serde_json::json!({ "min": 0, "max": 7 }))
            }
            "PROXY_I2P_VARIANCE_RANGE" => {
                assert_eq!(params, serde_json::json!({ "min": -7, "max": 7 }))
            }
            _ => assert_eq!(params, serde_json::json!({}), "{code}"),
        }
    }
}

#[test]
fn validators_refuse_with_the_variant_for_what_is_wrong() {
    use crate::proxies::{EgressBinding, EgressInterface, ProxyPool, RoutingPolicy};
    use std::collections::HashMap;

    let mut egress = EgressInterface::system();
    egress.name = "renamed".into();
    assert_eq!(egress.validate(), Err(R::EgressSystemImmutable));
    let mut egress = EgressInterface {
        id: 4,
        name: "Second".into(),
        binding: EgressBinding::System,
        ..EgressInterface::system()
    };
    assert_eq!(egress.validate(), Err(R::EgressSystemBindingReserved));
    egress.binding = EgressBinding::Interface {
        name: String::new(),
    };
    assert_eq!(egress.validate(), Err(R::EgressInterfaceNameInvalid));
    egress.binding = EgressBinding::SourceAddress {
        address: "0.0.0.0".parse().unwrap(),
    };
    assert_eq!(egress.validate(), Err(R::EgressSourceAddressNotUnicast));
    egress.binding = EgressBinding::SourceAddress {
        address: "192.0.2.1".parse().unwrap(),
    };
    egress.quota.upload_soft_bytes = Some(2);
    egress.quota.upload_hard_bytes = Some(1);
    assert_eq!(egress.validate(), Err(R::EgressQuota(Quota::SoftAboveHard)));
    egress.name = " ".into();
    assert_eq!(egress.validate(), Err(R::EgressNameLength));

    let pool = |member_ids: Vec<u32>| ProxyPool {
        id: 1,
        name: "Region".into(),
        kind: crate::proxies::ProxyKind::Socks5,
        member_ids,
        enabled: true,
    };
    let profiles = HashMap::new();
    assert_eq!(pool(vec![]).validate(&profiles), Ok(()));
    assert_eq!(
        pool((1..=17).collect()).validate(&profiles),
        Err(R::PoolMemberCount)
    );
    assert_eq!(
        pool(vec![1, 2]).validate(&profiles),
        Err(R::PoolProxyMissing)
    );

    let legacy = |proxy_ids: Vec<u32>| RoutingPolicy {
        proxy_ids,
        ..Default::default()
    };
    assert_eq!(legacy(vec![1, 1]).validate(), Err(R::RoutingProxyRepeated));
    assert_eq!(
        legacy((1..=9).collect()).validate(),
        Err(R::RoutingProxyCount)
    );
}
