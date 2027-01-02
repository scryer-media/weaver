// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{
    Context, Enum, InputObject, Object, OneofObject, Result, SimpleObject, Subscription,
};
use std::{sync::Arc, time::Duration};
use weaver_server_api_core::auth::{AdminGuard, ControlGuard, ReadGuard};
use weaver_server_api_core::observability::{refusal_error, spawn_blocking_db};
use weaver_server_api_core::refusal_code::RefusalCode;
use weaver_server_api_shared::bandwidth::save_bandwidth;
use weaver_server_api_shared::routes::selected_policy;
use weaver_server_api_types::proxies::{PathTestCode, ProxyKind};
use weaver_server_api_types::resolve::network::egress_gql;
use weaver_server_api_types::system::types::OperatingSystemGql;
use weaver_server_core::categories::queries::CategoriesQueries;
use weaver_server_core::proxies::ProxiesNetworkPersistenceQueries;
use weaver_server_core::proxies::ProxiesPersistenceQueries;
use weaver_server_core::rss::RssQueries;
use weaver_server_core::servers::queries::ServersQueries;
use weaver_server_core::settings::SettingsSchedulesQueries;
use weaver_server_core::settings::repository::SettingsRepositoryQueries;
use weaver_server_core::shares::SharesPersistenceQueries;
use weaver_server_core::{
    Database,
    proxies::{self as core, NetworkRefusal, ProxyRuntime},
};
use weaver_server_disk::store::{Disk, Location};

use weaver_server_api_types::networking::{
    EgressBindingKind, EgressInterfaceGql, NetworkConsumerKind, NetworkFlow, ProxyPoolGql,
    ResolvedBy, RouteFailover, RouteInput, RouteLegGql,
};

use weaver_server_api_types::resolve::network::flow;

// What a server save asks of its posting route, from the posting pair of
// inputs: either may be given, as `selected_policy` takes the download
// route's, and a null one deletes the saved posting route.
pub(crate) fn selected_posting(
    routing: graphql_turbo::MaybeUndefined<weaver_server_api_types::proxies::RoutingPolicyInput>,
    route: graphql_turbo::MaybeUndefined<RouteInput>,
) -> Result<weaver_server_core::servers::persistence::PostingRouteChange> {
    use graphql_turbo::MaybeUndefined;
    use weaver_server_core::servers::persistence::PostingRouteChange;
    match (routing, route) {
        (MaybeUndefined::Undefined, MaybeUndefined::Undefined) => Ok(PostingRouteChange::Keep),
        (MaybeUndefined::Null, MaybeUndefined::Undefined)
        | (MaybeUndefined::Undefined, MaybeUndefined::Null) => Ok(PostingRouteChange::Clear),
        (MaybeUndefined::Value(routing), MaybeUndefined::Undefined) => {
            Ok(selected_policy(Some(routing), None)?
                .map_or(PostingRouteChange::Keep, PostingRouteChange::Save))
        }
        (MaybeUndefined::Undefined, MaybeUndefined::Value(route)) => {
            Ok(selected_policy(None, Some(route))?
                .map_or(PostingRouteChange::Keep, PostingRouteChange::Save))
        }
        _ => Err(refusal_error(NetworkRefusal::RouteAndRoutingBoth)),
    }
}

#[derive(InputObject)]
pub struct EgressInterfaceInput {
    pub name: String,
    pub binding_kind: EgressBindingKind,
    pub interface_name: Option<String>,
    pub source_address: Option<String>,
    #[graphql(default = true)]
    pub enabled: bool,
    /// Bytes per second; null is no limit.
    pub download_bps: Option<u64>,
    /// Bytes per second; null is no limit.
    pub upload_bps: Option<u64>,
}
impl EgressInterfaceInput {
    fn egress(self, id: u32, quota: core::EgressQuota) -> Result<core::EgressInterface> {
        let binding = match self.binding_kind {
            EgressBindingKind::System => core::EgressBinding::System,
            EgressBindingKind::Interface => {
                if cfg!(windows) {
                    return Err(refusal_error(
                        NetworkRefusal::EgressInterfaceBindingUnsupported,
                    ));
                }
                core::EgressBinding::Interface {
                    name: self.interface_name.ok_or_else(|| {
                        refusal_error(NetworkRefusal::EgressInterfaceNameRequired)
                    })?,
                }
            }
            EgressBindingKind::SourceAddress => core::EgressBinding::SourceAddress {
                address: self
                    .source_address
                    .ok_or_else(|| refusal_error(NetworkRefusal::EgressSourceAddressRequired))?
                    .parse()
                    .map_err(|_| refusal_error(NetworkRefusal::EgressSourceAddressInvalid))?,
            },
        };
        let egress = core::EgressInterface {
            id,
            name: self.name,
            binding,
            enabled: self.enabled,
            download_bps: self.download_bps,
            upload_bps: self.upload_bps,
            quota,
        };
        egress.validate().map_err(refusal_error)?;
        Ok(egress)
    }
}
/// Bytes per second in each direction; null is no limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "Bandwidth")]
pub struct BandwidthGql {
    pub download_bps: Option<u64>,
    pub upload_bps: Option<u64>,
    /// How the download limit is shared between usenet and torrents; null
    /// is no split.
    pub split: Option<BandwidthSplitGql>,
}
impl From<core::Bandwidth> for BandwidthGql {
    fn from(value: core::Bandwidth) -> Self {
        Self {
            download_bps: value.download_bps,
            upload_bps: value.upload_bps,
            split: value.split.map(Into::into),
        }
    }
}
/// Usenet's percentage of the global download limit; torrents get the rest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "BandwidthSplit")]
pub struct BandwidthSplitGql {
    pub usenet_pct: u8,
}
impl From<weaver_server_core::bandwidth::BandwidthSplit> for BandwidthSplitGql {
    fn from(value: weaver_server_core::bandwidth::BandwidthSplit) -> Self {
        Self {
            usenet_pct: value.usenet_pct,
        }
    }
}
#[derive(Clone, Copy, Debug, InputObject)]
pub struct BandwidthSplitInput {
    pub usenet_pct: u8,
}
impl From<BandwidthSplitInput> for weaver_server_core::bandwidth::BandwidthSplit {
    fn from(value: BandwidthSplitInput) -> Self {
        Self {
            usenet_pct: value.usenet_pct,
        }
    }
}
#[derive(Clone, Copy, Debug, InputObject)]
pub struct BandwidthInput {
    /// Left out keeps the limit; null clears it.
    pub download_bps: graphql_turbo::MaybeUndefined<u64>,
    /// Left out keeps the limit; null clears it.
    pub upload_bps: graphql_turbo::MaybeUndefined<u64>,
    /// Left out keeps the split; null clears it.
    pub split: graphql_turbo::MaybeUndefined<BandwidthSplitInput>,
}
impl BandwidthInput {
    fn into_bandwidth(self, stored: core::Bandwidth) -> core::Bandwidth {
        // Each part left out stays as it is stored: a client that knows one
        // limit does not clear the others.
        fn kept<T, S>(given: graphql_turbo::MaybeUndefined<T>, stored: Option<S>) -> Option<S>
        where
            T: Into<S>,
        {
            match given {
                graphql_turbo::MaybeUndefined::Undefined => stored,
                graphql_turbo::MaybeUndefined::Null => None,
                graphql_turbo::MaybeUndefined::Value(value) => Some(value.into()),
            }
        }
        core::Bandwidth {
            download_bps: kept(self.download_bps, stored.download_bps),
            upload_bps: kept(self.upload_bps, stored.upload_bps),
            split: kept(self.split, stored.split),
        }
    }
}

/// The usenet/torrent split as it stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
#[graphql(name = "BandwidthSplitState")]
pub struct BandwidthSplitStateGql {
    /// The operator's split.
    pub stored: Option<BandwidthSplitGql>,
    /// The split in force: a scheduled one over the operator's.
    pub in_force: Option<BandwidthSplitGql>,
    /// No global download limit is in force, so the split does nothing.
    pub needs_download_limit: bool,
    /// The download limit usenet is held to this tick; null is no limit.
    pub usenet_bps: Option<u64>,
    /// The download limit torrents are held to this tick; null is no limit.
    pub torrent_bps: Option<u64>,
}
impl From<weaver_server_core::bandwidth::SplitState> for BandwidthSplitStateGql {
    fn from(value: weaver_server_core::bandwidth::SplitState) -> Self {
        Self {
            stored: value.stored.map(Into::into),
            in_force: value.in_force.map(Into::into),
            needs_download_limit: value.cap.is_none(),
            usenet_bps: value.rates.usenet,
            torrent_bps: value.rates.torrent,
        }
    }
}
pub struct Networking;
#[Object]
impl Networking {
    async fn bandwidth(&self, ctx: &Context<'_>) -> Result<BandwidthGql> {
        let config = ctx.data::<weaver_server_core::settings::SharedConfig>()?;
        Ok(config.read().await.bandwidth.into())
    }
    async fn bandwidth_split(&self, ctx: &Context<'_>) -> Result<BandwidthSplitStateGql> {
        let handle = ctx.data::<weaver_server_core::SchedulerHandle>()?;
        Ok(handle.state().bandwidth_split().into())
    }
}
#[derive(Clone, Debug, InputObject)]
pub struct EgressQuotaInput {
    pub download_bytes: Option<u64>,
    pub upload_soft_bytes: Option<u64>,
    #[graphql(default = 2048)]
    pub upload_trickle_bps: u64,
    pub upload_hard_bytes: Option<u64>,
    #[graphql(default)]
    pub period: weaver_server_api_types::servers::types::ServerDownloadQuotaPeriodGql,
    #[graphql(default = 0)]
    pub reset_time_minutes_local: u16,
    #[graphql(default)]
    pub weekly_reset_weekday: weaver_server_api_types::settings::types::WeekdayGql,
    #[graphql(default = 1)]
    pub monthly_reset_day: u8,
}
impl From<EgressQuotaInput> for core::EgressQuota {
    fn from(value: EgressQuotaInput) -> Self {
        Self {
            download_bytes: value.download_bytes,
            upload_soft_bytes: value.upload_soft_bytes,
            upload_trickle_bps: value.upload_trickle_bps,
            upload_hard_bytes: value.upload_hard_bytes,
            period: value.period.into(),
            reset_time_minutes_local: value.reset_time_minutes_local,
            weekly_reset_weekday: value.weekly_reset_weekday.into(),
            monthly_reset_day: value.monthly_reset_day,
        }
    }
}
#[derive(SimpleObject)]
pub struct DiscoveredNetworkInterface {
    pub name: String,
    pub index: Option<u32>,
    pub up: bool,
    pub addresses: Vec<String>,
}
#[derive(SimpleObject)]
pub struct PlatformNetworking {
    #[graphql(deprecation = "Use operatingSystem.")]
    pub platform: String,
    pub operating_system: OperatingSystemGql,
    pub egress_binding_kinds: Vec<EgressBindingKind>,
    pub source_address_hint: String,
    pub container: bool,
    pub bridge_network_suspected: bool,
    pub max_wireguard_instances: usize,
    pub notes: Vec<String>,
}
#[derive(SimpleObject)]
pub struct EgressTestResult {
    pub success: bool,
    pub message: String,
    pub source_address: Option<String>,
    pub connect_millis: Option<f64>,
    pub proxy_id: Option<u32>,
}
impl From<core::PathTest> for EgressTestResult {
    fn from(test: core::PathTest) -> Self {
        match test.outcome {
            Ok(_) => Self {
                success: true,
                message: "Connection succeeded".into(),
                source_address: test.source_address.map(|s| s.to_string()),
                connect_millis: Some(test.elapsed.as_secs_f64() * 1000.0),
                proxy_id: test.proxy_id,
            },
            Err(fault) => Self {
                success: false,
                message: fault.to_string(),
                source_address: None,
                connect_millis: None,
                proxy_id: test.proxy_id,
            },
        }
    }
}
// What a test through a drafted route stacks on top of it.
#[derive(Clone, Copy, Debug, OneofObject)]
pub enum TestSubjectInput {
    Proxy(u32),
    Pool(u32),
}
#[derive(Clone, Debug, InputObject)]
pub struct TestTargetInput {
    pub host: String,
    pub port: u16,
}
// One path through a drafted route, and the proxy tested on top of it.
#[derive(SimpleObject)]
pub struct PathTestResult {
    pub leg: u32,
    pub egress_id: u32,
    pub carrier_ids: Vec<u32>,
    // The proxy under test, or the member the pool under test picked.
    pub proxy_id: Option<u32>,
    // The pool under test, when it carried the target.
    pub pool_id: Option<u32>,
    pub success: bool,
    pub code: PathTestCode,
    // The outcome in English, for a client with no sentence for its code.
    pub message: String,
    // The values the client's sentence for the code may name.
    pub params: graphql_turbo::Json<weaver_json::Map>,
    pub failing_proxy_id: Option<u32>,
    pub source_address: Option<String>,
    pub connect_millis: f64,
    // How the host the path's final dial named was resolved.
    pub resolution: Option<HostResolution>,
    // The test torrent over the path, when the test asked for it and the
    // path reached its target.
    #[graphql(name = "p2p")]
    pub p2p: Option<P2pTestResult>,
}
// One step of the test torrent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "P2pStep")]
pub enum P2pStep {
    // The torrent, fetched through the path.
    Torrent,
    // An announce to its tracker.
    Announce,
    // Peers dialled and answering the handshake.
    Handshake,
    // One piece downloaded and verified.
    Piece,
    // Peers able to connect in.
    Inbound,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "P2pRungOutcome")]
pub enum P2pRungOutcome {
    Passed,
    Failed,
    // An earlier step failed.
    NotReached,
}
#[derive(SimpleObject)]
#[graphql(name = "P2pRung")]
pub struct P2pRung {
    pub step: P2pStep,
    pub outcome: P2pRungOutcome,
    // What passed, or what stopped it, in the words of whatever did.
    pub message: Option<String>,
}
#[derive(SimpleObject)]
#[graphql(name = "P2pTestResult")]
pub struct P2pTestResult {
    pub rungs: Vec<P2pRung>,
    // The port a gateway mapped to the test session's listener.
    pub mapped_port: Option<u16>,
    // What the test session showed trackers and peers, once it opened.
    pub exposure: Option<weaver_server_api_types::torrents::types::TorrentExposureGql>,
}
impl From<weaver_server_core::speed_test::P2pReport> for P2pTestResult {
    fn from(report: weaver_server_core::speed_test::P2pReport) -> Self {
        use weaver_server_core::speed_test as speed;
        Self {
            rungs: report
                .rungs
                .into_iter()
                .map(|rung| {
                    let (outcome, message) = match rung.outcome {
                        speed::P2pOutcome::Passed(finding) => {
                            (P2pRungOutcome::Passed, Some(finding.to_string()))
                        }
                        speed::P2pOutcome::Failed(cause) => {
                            (P2pRungOutcome::Failed, Some(cause.to_string()))
                        }
                        speed::P2pOutcome::NotReached => (P2pRungOutcome::NotReached, None),
                    };
                    P2pRung {
                        step: match rung.step {
                            speed::P2pStep::Torrent => P2pStep::Torrent,
                            speed::P2pStep::Announce => P2pStep::Announce,
                            speed::P2pStep::Handshake => P2pStep::Handshake,
                            speed::P2pStep::Piece => P2pStep::Piece,
                            speed::P2pStep::Inbound => P2pStep::Inbound,
                        },
                        outcome,
                        message,
                    }
                })
                .collect(),
            mapped_port: report.mapped_port,
            exposure: report.exposure.map(Into::into),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum LookupErrorCode {
    NoSuchName,
    NoAddress,
    TimedOut,
    ServerFailure,
    NoReply,
    // The answer failed DNSSEC validation.
    Bogus,
    // The server returns no DNSSEC records, so nothing could be validated.
    DnssecUnavailable,
    TlsFailed,
    Other,
}
impl From<core::LookupFailure> for LookupErrorCode {
    fn from(value: core::LookupFailure) -> Self {
        match value {
            core::LookupFailure::NoSuchName => Self::NoSuchName,
            core::LookupFailure::NoAddress => Self::NoAddress,
            core::LookupFailure::TimedOut => Self::TimedOut,
            core::LookupFailure::ServerFailure => Self::ServerFailure,
            core::LookupFailure::NoReply => Self::NoReply,
            core::LookupFailure::Bogus => Self::Bogus,
            core::LookupFailure::DnssecUnavailable => Self::DnssecUnavailable,
            core::LookupFailure::TlsFailed => Self::TlsFailed,
            core::LookupFailure::Other => Self::Other,
        }
    }
}
// What a lookup's answer from listed servers was taken as.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum LookupTrust {
    AsSent,
    // Weaver checked its DNSSEC signatures and they held.
    Validated,
    // The zone is not signed, so there was nothing to check.
    Unsigned,
    // Refused, as its DNSSEC signatures failed Weaver's check.
    Bogus,
}
impl From<core::TrustOutcome> for LookupTrust {
    fn from(value: core::TrustOutcome) -> Self {
        match value {
            core::TrustOutcome::AsSent => Self::AsSent,
            core::TrustOutcome::Validated => Self::Validated,
            core::TrustOutcome::Unsigned => Self::Unsigned,
            core::TrustOutcome::Bogus => Self::Bogus,
        }
    }
}
#[derive(SimpleObject)]
pub struct LookupError {
    pub code: LookupErrorCode,
    // The resolver's own words.
    pub detail: String,
}
#[derive(SimpleObject)]
pub struct HostResolution {
    pub host: String,
    pub resolved_by: ResolvedBy,
    // The proxy that resolved it, or that Weaver asked through.
    pub proxy_id: Option<u32>,
    pub dns_servers: Vec<String>,
    // The wire the servers were asked over, when servers were asked.
    pub wire: Option<crate::dns::DnsWire>,
    // The listed server whose answer was used, when one answered.
    pub answered_by: Option<String>,
    // What the servers' answer was taken as, when one came to judge.
    pub trust: Option<LookupTrust>,
    pub addresses: Vec<String>,
    // The answer was held from an earlier lookup.
    pub cached: bool,
    pub connected_address: Option<String>,
    pub error: Option<LookupError>,
}
impl From<core::HostResolution> for HostResolution {
    fn from(value: core::HostResolution) -> Self {
        Self {
            host: value.host,
            resolved_by: value.by.into(),
            proxy_id: value.proxy,
            dns_servers: value.servers.iter().map(ToString::to_string).collect(),
            wire: value.wire.map(Into::into),
            answered_by: value.answered_by.map(|ip| ip.to_string()),
            trust: value.trust.map(Into::into),
            addresses: value.addresses.iter().map(ToString::to_string).collect(),
            cached: value.cached,
            connected_address: value.connected.map(|ip| ip.to_string()),
            error: value.error.map(|error| LookupError {
                code: error.failure.into(),
                detail: error.detail,
            }),
        }
    }
}
impl From<core::PathTest> for PathTestResult {
    fn from(test: core::PathTest) -> Self {
        let (success, code, message, params) = match &test.outcome {
            Ok(pass) => (
                true,
                PathTestCode::from(*pass),
                pass.to_string(),
                weaver_json::Map::new(),
            ),
            Err(fault) => (
                false,
                fault.code().into(),
                fault.to_string(),
                core::fault_params(fault),
            ),
        };
        Self {
            leg: u32::try_from(test.leg).unwrap_or(u32::MAX),
            egress_id: test.egress_id,
            carrier_ids: test.carriers,
            proxy_id: test.proxy_id,
            pool_id: test.pool_id,
            success,
            code,
            message,
            params: graphql_turbo::Json(params),
            failing_proxy_id: test.failing_proxy,
            source_address: test.source_address.map(|s| s.to_string()),
            connect_millis: test.elapsed.as_secs_f64() * 1000.0,
            resolution: test.resolution.map(Into::into),
            p2p: test.p2p.map(Into::into),
        }
    }
}
// A route of one direct leg on an egress, for the tests that name only it.
fn direct_on(egress_id: u32) -> core::Route {
    core::Route {
        legs: vec![core::RouteLeg {
            egress_id,
            weight: 100,
            path: core::LegPath::Direct,
        }],
        failover: core::Failover::default(),
    }
}
async fn test_via(
    runtime: &ProxyRuntime,
    route: &core::Route,
    dns_profile: u32,
    subject: core::TestSubject,
    target: Option<(String, u16)>,
) -> Result<Vec<core::PathTest>> {
    let _guard = runtime.mutations.lock().await;
    let test: std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = std::result::Result<Vec<core::PathTest>, NetworkRefusal>,
                > + Send
                + '_,
        >,
    > = Box::pin(
        runtime
            .network
            .test_via(route, dns_profile, subject, target),
    );
    test.await.map_err(refusal_error)
}
// The test torrent over every path through a route of one torrent leg.
async fn test_via_torrent(
    ctx: &Context<'_>,
    runtime: &ProxyRuntime,
    route: &core::Route,
    dns_profile: u32,
    subject: core::TestSubject,
    target: Option<(String, u16)>,
) -> Result<Vec<core::PathTest>> {
    // A server without torrents runs no test torrent: nothing is fetched,
    // announced or dialled.
    ctx.data::<weaver_server_core::torrents::TorrentAvailability>()?
        .may_test()
        .map_err(refusal_error)?;
    route
        .legs
        .first()
        .ok_or_else(|| weaver_server_api_core::auth::invalid_input("the route has no leg"))?;
    // Tests point the test torrent at a loopback source.
    let source = ctx
        .data_opt::<weaver_server_core::speed_test::TestTorrentSource>()
        .cloned()
        .unwrap_or_default();
    let torrent = ctx
        .data::<weaver_server_core::settings::SharedConfig>()?
        .read()
        .await
        .torrent
        .clone();
    let allow_private_network = runtime.allow_private_network();
    let speed_test = ctx.data::<weaver_server_core::speed_test::SpeedTestService>()?;
    let ip_filter = speed_test.ip_filter(&torrent).await;
    let clock = speed_test.clock();
    let tests = {
        let _guard = runtime.mutations.lock().await;
        let test: std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = std::result::Result<Vec<core::PathTest>, NetworkRefusal>,
                    > + Send
                    + '_,
            >,
        > = Box::pin(runtime.network.test_via_torrent(
            route,
            dns_profile,
            subject,
            target,
            core::P2pTest {
                source,
                torrent,
                ip_filter,
                allow_private_network,
                clock,
            },
        ));
        test.await.map_err(refusal_error)?
    };
    Ok(tests)
}
#[derive(Clone, Debug, InputObject)]
pub struct ProxyPoolInput {
    pub name: String,
    pub kind: ProxyKind,
    pub member_ids: Vec<u32>,
    #[graphql(default = true)]
    pub enabled: bool,
}
impl ProxyPoolInput {
    fn pool(self, id: u32) -> core::ProxyPool {
        core::ProxyPool {
            id,
            name: self.name,
            kind: self.kind.into(),
            member_ids: self.member_ids,
            enabled: self.enabled,
        }
    }
}
#[derive(SimpleObject)]
pub struct NetworkRoute {
    pub consumer: String,
    pub legs: Vec<RouteLegGql>,
    pub failover: RouteFailover,
    /// The DNS profile the route's names follow; 0 is the built-in System
    /// profile.
    pub dns_profile_id: u32,
}
/// The address the internet sees one leg's traffic come from, as the
/// public address service answered through that leg.
#[derive(Clone, PartialEq, SimpleObject)]
#[graphql(name = "LegPublicAddress")]
pub struct LegPublicAddressGql {
    pub address: String,
    /// The proxy the answering path left through, when it left through one.
    pub proxy_id: Option<u32>,
}
// The consumer a public address lookup may run for: a server's or a
// torrent scope's route. RSS feeds and Default outbound are refused.
fn lookup_consumer(key: &str) -> Result<core::Consumer> {
    match core::Consumer::from_key(key) {
        Some(
            consumer @ (core::Consumer::Server(_)
            | core::Consumer::Post(_)
            | core::Consumer::Torrent(_)),
        ) => Ok(consumer),
        Some(_) => Err(graphql_turbo::Error::new(
            "a public address lookup runs only on a server's or a torrent route's leg",
        )),
        None => Err(graphql_turbo::Error::new("unknown routing consumer")),
    }
}

fn runtime(ctx: &Context<'_>) -> Result<Arc<ProxyRuntime>> {
    weaver_server_api_shared::routes::runtime(ctx)
}

#[derive(Default)]
pub struct NetworkingQuery;
#[Object]
impl NetworkingQuery {
    #[graphql(guard = "ReadGuard")]
    async fn networking(&self) -> Networking {
        Networking
    }
    #[graphql(guard = "AdminGuard")]
    async fn egress_interfaces(&self, ctx: &Context<'_>) -> Result<Vec<EgressInterfaceGql>> {
        let runtime = runtime(ctx)?;
        let snapshot = runtime.network.interfaces();
        let db = ctx.data::<Database>()?.clone();
        Ok(
            spawn_blocking_db("network.egresses", move || db.list_egress_interfaces())
                .await?
                .into_iter()
                .map(|e| egress_gql(e, &snapshot, &runtime.network))
                .collect(),
        )
    }
    #[graphql(guard = "AdminGuard")]
    async fn discover_network_interfaces(
        &self,
        ctx: &Context<'_>,
    ) -> Result<Vec<DiscoveredNetworkInterface>> {
        Ok(runtime(ctx)?
            .network
            .interfaces()
            .interfaces
            .into_iter()
            .map(|i| DiscoveredNetworkInterface {
                name: i.name,
                index: i.index,
                up: i.up,
                addresses: i
                    .addresses
                    .into_iter()
                    .filter(|a| a.usable())
                    .map(|a| a.address.to_string())
                    .collect(),
            })
            .collect())
    }
    #[graphql(guard = "AdminGuard")]
    async fn platform_networking(&self, ctx: &Context<'_>) -> Result<PlatformNetworking> {
        let present = async |path| {
            let at = Location::local(path);
            Disk::local().exists(at).await.unwrap_or(false)
        };
        let container = present("/.dockerenv").await || present("/run/.containerenv").await;
        let interfaces = runtime(ctx)?.network.interfaces();
        let visible: Vec<_> = interfaces
            .interfaces
            .iter()
            .filter(|interface| {
                interface
                    .addresses
                    .iter()
                    .any(|address| !address.address.is_loopback())
            })
            .collect();
        let bridge_network_suspected = container
            && matches!(visible.as_slice(), [interface]
            if interface.name == "eth0" && interface.addresses.iter().any(|address|
                matches!(address.address, std::net::IpAddr::V4(ip) if ip.is_private())));
        let mut notes = vec!["Every name a route dials is looked up as its DNS profile says. The built-in System profile uses the system DNS resolver, and selecting an egress does not bind those lookups.".into()];
        if bridge_network_suspected {
            notes.push("Only container interfaces are visible. Use host networking for host-link selection, or attach multiple container networks.".into());
        }
        if cfg!(target_os = "linux") {
            notes.push("Interface binding may require CAP_NET_RAW. Grant only that capability when interface binding is needed; NET_ADMIN is not required. Containers retain it only with WEAVER_RETAIN_NET_RAW=true.".into());
        }
        Ok(PlatformNetworking {platform:std::env::consts::OS.into(),operating_system:weaver_server_core::runtime::environment::current_operating_system().into(),container,bridge_network_suspected,max_wireguard_instances:core::max_wireguard_instances(),notes,egress_binding_kinds:if cfg!(windows){vec![EgressBindingKind::System,EgressBindingKind::SourceAddress]}else{vec![EgressBindingKind::System,EgressBindingKind::Interface,EgressBindingKind::SourceAddress]},source_address_hint:if cfg!(windows){"A source-bound adapter needs a default gateway."}else if cfg!(target_os="linux"){"Linux routes by destination; bind the interface, or add a source policy rule."}else{"A source address does not select a route; use an interface binding or a scoped route."}.into()})
    }
    #[graphql(guard = "AdminGuard")]
    async fn proxy_pools(&self, ctx: &Context<'_>) -> Result<Vec<ProxyPoolGql>> {
        let db = ctx.data::<Database>()?.clone();
        Ok(
            spawn_blocking_db("network.pools", move || db.list_proxy_pools())
                .await?
                .into_iter()
                .map(Into::into)
                .collect(),
        )
    }
    #[graphql(guard = "AdminGuard")]
    async fn network_routes(&self, ctx: &Context<'_>) -> Result<Vec<NetworkRoute>> {
        let db = ctx.data::<Database>()?.clone();
        Ok(
            spawn_blocking_db("network.routes", move || db.list_proxy_routes())
                .await?
                .routes
                .into_iter()
                .map(|(consumer, p)| {
                    let dns_profile_id = p.dns_profile();
                    let r = p.route();
                    NetworkRoute {
                        consumer: consumer.key(),
                        legs: r.legs.into_iter().map(Into::into).collect(),
                        failover: r.failover.into(),
                        dns_profile_id,
                    }
                })
                .collect(),
        )
    }
    #[graphql(guard = "AdminGuard")]
    async fn network_flow(&self, ctx: &Context<'_>) -> Result<NetworkFlow> {
        Ok(flow(runtime(ctx)?.as_ref()))
    }
}

// Puts the routes saved for `consumers` in force, and tells whoever waits for
// one of them. With none, the routes are only loaded again.
pub(crate) async fn routes_saved(
    ctx: &Context<'_>,
    consumers: &std::collections::HashSet<core::Consumer>,
) -> Result<()> {
    weaver_server_api_shared::routes::refresh(ctx).await?;
    if consumers.is_empty() {
        return Ok(());
    }
    // A posting route gives its server a posting route of its own, which only
    // a new pool generation puts in force, as a server save does.
    if consumers
        .iter()
        .any(|consumer| matches!(consumer, core::Consumer::Post(_)))
    {
        let config = ctx.data::<weaver_server_core::settings::SharedConfig>()?;
        let handle = ctx.data::<weaver_server_core::SchedulerHandle>()?;
        weaver_server_core::runtime::rebuild_nntp_from_config(config, handle)
            .await
            .map_err(|error| {
                weaver_server_api_core::auth::graphql_error(
                    RefusalCode::Internal,
                    error.to_string(),
                )
            })?;
    }
    let rss = ctx.data::<weaver_server_core::rss::RssService>()?;
    rss.routes_changed();
    if consumers.contains(&core::Consumer::CrossSeedSearch) {
        rss.search_changed();
    }
    Ok(())
}

#[derive(Default)]
pub struct NetworkingMutation;
#[Object]
impl NetworkingMutation {
    /// Reset an egress quota baseline without clearing lifetime usage.
    #[graphql(guard = "AdminGuard")]
    async fn reset_egress_download_quota_usage(
        &self,
        ctx: &Context<'_>,
        id: u32,
    ) -> Result<EgressInterfaceGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let policy = ctx.data::<Arc<weaver_server_core::servers::transfer_policy::ServerTransferPolicyRegistry>>()?.clone();
        let db = ctx.data::<Database>()?.clone();
        let saved = spawn_blocking_db("network.reset_egress_usage", move || {
            let saved = db
                .list_egress_interfaces()?
                .into_iter()
                .find(|egress| egress.id == id)
                .ok_or(NetworkRefusal::EgressNotFound)?;
            policy.reset_egress_usage(id)?;
            Ok::<_, weaver_server_core::StateError>(saved)
        })
        .await?;
        runtime.network.refresh_health();
        Ok(egress_gql(
            saved,
            &runtime.network.interfaces(),
            &runtime.network,
        ))
    }

    #[graphql(guard = "AdminGuard")]
    async fn create_egress_interface(
        &self,
        ctx: &Context<'_>,
        input: EgressInterfaceInput,
    ) -> Result<EgressInterfaceGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let egress = input.egress(1, Default::default())?;
        let saved = spawn_blocking_db("network.create_egress", move || {
            db.create_egress_interface(&egress)
        })
        .await?;
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        Ok(egress_gql(
            saved,
            &runtime.network.interfaces(),
            &runtime.network,
        ))
    }
    #[graphql(guard = "AdminGuard")]
    async fn update_egress_interface(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: EgressInterfaceInput,
    ) -> Result<EgressInterfaceGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let saved_quota = {
            let db = db.clone();
            spawn_blocking_db("network.update_egress.saved_quota", move || {
                db.list_egress_interfaces()
            })
            .await?
            .into_iter()
            .find(|egress| egress.id == id)
            .map_or_default(|egress| egress.quota)
        };
        let egress = input.egress(id, saved_quota)?;
        let saved = spawn_blocking_db("network.update_egress", move || {
            db.update_egress_interface(&egress)
        })
        .await?;
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        Ok(egress_gql(
            saved,
            &runtime.network.interfaces(),
            &runtime.network,
        ))
    }
    #[graphql(guard = "AdminGuard")]
    async fn set_egress_quota(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: EgressQuotaInput,
    ) -> Result<EgressInterfaceGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let quota = core::EgressQuota::from(input);
        let saved = spawn_blocking_db("network.set_egress_quota", move || {
            let mut egress = db
                .list_egress_interfaces()?
                .into_iter()
                .find(|egress| egress.id == id)
                .ok_or(NetworkRefusal::EgressNotFound)?;
            egress.quota = quota;
            db.update_egress_interface(&egress)
        })
        .await?;
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        Ok(egress_gql(
            saved,
            &runtime.network.interfaces(),
            &runtime.network,
        ))
    }
    #[graphql(guard = "ControlGuard")]
    async fn set_bandwidth(
        &self,
        ctx: &Context<'_>,
        input: BandwidthInput,
    ) -> Result<BandwidthGql> {
        save_bandwidth(ctx, |stored| input.into_bandwidth(stored))
            .await
            .map(Into::into)
    }
    #[graphql(guard = "AdminGuard")]
    async fn delete_egress_interface(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        // Serialize with schedule edits, so an earlier save cannot republish
        // rules for this deleted egress.
        let mut schedules_guard =
            match ctx.data_opt::<weaver_server_core::bandwidth::schedule::SharedSchedules>() {
                Some(schedules) => Some(schedules.write().await),
                None => None,
            };
        {
            let db = db.clone();
            spawn_blocking_db("network.delete_egress", move || {
                db.delete_egress_interface(id)
            })
            .await?;
        }
        // The delete took this egress's rules and speed limits out of what is
        // saved; publish that.
        if let Some(schedules) = schedules_guard.as_mut() {
            **schedules = spawn_blocking_db("network.delete_egress.schedules", move || {
                db.list_schedules()
            })
            .await?;
        }
        drop(schedules_guard);
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        Ok(true)
    }
    #[graphql(guard = "AdminGuard")]
    async fn create_proxy_pool(
        &self,
        ctx: &Context<'_>,
        input: ProxyPoolInput,
    ) -> Result<ProxyPoolGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let pool = input.pool(1);
        let saved =
            spawn_blocking_db("network.create_pool", move || db.create_proxy_pool(&pool)).await?;
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        Ok(saved.into())
    }
    #[graphql(guard = "AdminGuard")]
    async fn update_proxy_pool(
        &self,
        ctx: &Context<'_>,
        id: u32,
        input: ProxyPoolInput,
    ) -> Result<ProxyPoolGql> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let pool = input.pool(id);
        let saved =
            spawn_blocking_db("network.update_pool", move || db.update_proxy_pool(&pool)).await?;
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        Ok(saved.into())
    }
    #[graphql(guard = "AdminGuard")]
    async fn delete_proxy_pool(&self, ctx: &Context<'_>, id: u32) -> Result<bool> {
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        spawn_blocking_db("network.delete_pool", move || db.delete_proxy_pool(id)).await?;
        runtime.reload().await.map_err(|error| {
            weaver_server_api_core::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        Ok(true)
    }
    #[graphql(guard = "AdminGuard")]
    async fn save_network_route(
        &self,
        ctx: &Context<'_>,
        kind: NetworkConsumerKind,
        id: u32,
        input: RouteInput,
    ) -> Result<NetworkRoute> {
        if kind == NetworkConsumerKind::Rss {
            weaver_server_api_shared::rss::require_rss_feeds(ctx)?;
        }
        let runtime = runtime(ctx)?;
        let _guard = runtime.mutations.lock().await;
        let db = ctx.data::<Database>()?.clone();
        let dns_profile_id = input.dns_profile_id;
        let route = input.route()?;
        let consumer = kind.consumer(id);
        let policy = core::RoutingPolicy {
            legs: route.legs.clone(),
            failover: route.failover,
            dns_profile_id,
            ..Default::default()
        };
        let saved = spawn_blocking_db("network.save_route", move || {
            let exists = match consumer {
                core::Consumer::Server(id) | core::Consumer::Post(id) => {
                    db.list_servers()?.iter().any(|server| server.id == id)
                }
                core::Consumer::Rss(id) => db.get_rss_feed(id)?.is_some(),
                core::Consumer::Outbound
                | core::Consumer::SignIn
                | core::Consumer::CrossSeedSearch
                | core::Consumer::Torrent(core::TorrentScope::Default)
                | core::Consumer::ShareDiscovery => true,
                core::Consumer::Torrent(core::TorrentScope::Category(id)) => db
                    .list_categories()?
                    .iter()
                    .any(|category| category.id == id),
                core::Consumer::Torrent(core::TorrentScope::TrackerRule(id)) => {
                    db.tracker_rule_exists(id)?
                }
                core::Consumer::Share(id) => db.share_exists(id)?,
                // Its route is the I2P router's path, never a saved one.
                core::Consumer::I2pBrowsing => false,
            };
            if !exists {
                return Err(NetworkRefusal::RouteConsumerGone.into());
            }
            db.save_proxy_routing_policy(consumer, &policy)?;
            db.proxy_routing_policy(consumer)
        })
        .await?;
        routes_saved(ctx, &[consumer].into()).await?;
        Ok(NetworkRoute {
            consumer: consumer.key(),
            legs: route.legs.into_iter().map(Into::into).collect(),
            failover: route.failover.into(),
            dns_profile_id: saved.dns_profile(),
        })
    }
    // Tests every path through a drafted route, with a proxy or a pool on
    // top of it. A pool carries the target through the member it picks;
    // without a target each member is tried on its own. Nothing is dialled
    // outside the route.
    // With `torrent`, the route is a torrent leg: each path that reaches
    // its target, the test torrent's host when none is given, also runs the
    // test torrent.
    #[graphql(guard = "AdminGuard")]
    async fn test_via(
        &self,
        ctx: &Context<'_>,
        route: RouteInput,
        subject: Option<TestSubjectInput>,
        target: Option<TestTargetInput>,
        #[graphql(default = false)] torrent: bool,
    ) -> Result<Vec<PathTestResult>> {
        let runtime = runtime(ctx)?;
        let dns_profile = route.dns_profile_id.unwrap_or(core::SYSTEM_DNS_PROFILE_ID);
        let route = route.route()?;
        let subject = match subject {
            None => core::TestSubject::Route,
            Some(TestSubjectInput::Proxy(id)) => core::TestSubject::Proxy(id),
            Some(TestSubjectInput::Pool(id)) => core::TestSubject::Pool(id),
        };
        let target = target.map(|target| (target.host, target.port));
        let tests = if torrent {
            test_via_torrent(ctx, &runtime, &route, dns_profile, subject, target).await?
        } else {
            test_via(&runtime, &route, dns_profile, subject, target).await?
        };
        Ok(tests.into_iter().map(Into::into).collect())
    }
    // Asks the one public address service, through leg `position` of the
    // route a server or torrent scope is running, which address the
    // internet sees the leg's traffic come from. Only when asked: nothing
    // calls this on its own. A route that is not running is refused.
    #[graphql(guard = "AdminGuard")]
    async fn leg_public_address(
        &self,
        ctx: &Context<'_>,
        consumer: String,
        position: i32,
    ) -> Result<LegPublicAddressGql> {
        let consumer = lookup_consumer(&consumer)?;
        let position = usize::try_from(position)
            .map_err(|_| graphql_turbo::Error::new("the route has no such leg"))?;
        let runtime = runtime(ctx)?;
        let answer = core::public_address(&runtime, consumer, position)
            .await
            .map_err(|fault| graphql_turbo::Error::new(fault.to_string()))?;
        Ok(LegPublicAddressGql {
            address: answer.address.to_string(),
            proxy_id: answer.proxy_id,
        })
    }
    #[graphql(
        guard = "AdminGuard",
        deprecation = "Use testVia with a direct route on the egress."
    )]
    async fn test_egress_interface(
        &self,
        ctx: &Context<'_>,
        id: u32,
        proxy_id: Option<u32>,
        host: String,
        port: u16,
    ) -> Result<EgressTestResult> {
        let runtime = runtime(ctx)?;
        let subject = proxy_id.map_or(core::TestSubject::Route, core::TestSubject::Proxy);
        test_via(
            &runtime,
            &direct_on(id),
            core::SYSTEM_DNS_PROFILE_ID,
            subject,
            Some((host, port)),
        )
        .await?
        .into_iter()
        .next()
        .map(Into::into)
        .ok_or_else(|| {
            weaver_server_api_core::auth::graphql_error(
                RefusalCode::Internal,
                "the test tried no path",
            )
        })
    }
    #[graphql(
        guard = "AdminGuard",
        deprecation = "Use testVia with a direct route on the egress."
    )]
    async fn test_proxy_pool(
        &self,
        ctx: &Context<'_>,
        id: u32,
        egress_id: u32,
        host: Option<String>,
        port: Option<u16>,
    ) -> Result<Vec<EgressTestResult>> {
        let runtime = runtime(ctx)?;
        let db = ctx.data::<Database>()?.clone();
        let pool = spawn_blocking_db("network.test_pool", move || db.list_proxy_pools())
            .await?
            .into_iter()
            .find(|pool| pool.id == id)
            .ok_or_else(|| weaver_server_api_core::auth::not_found("proxy pool does not exist"))?;
        if matches!(
            pool.kind,
            core::ProxyKind::Socks5 | core::ProxyKind::HttpConnect
        ) && (host.is_none() || port.is_none())
        {
            return Err(weaver_server_api_core::auth::invalid_input(
                "host and port are required for a SOCKS5 or HTTP CONNECT pool test",
            ));
        }
        let target = host.zip(port);
        Ok(test_via(
            &runtime,
            &direct_on(egress_id),
            core::SYSTEM_DNS_PROFILE_ID,
            core::TestSubject::Members(id),
            target,
        )
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
    }
}

#[derive(Default)]
pub struct NetworkingSubscription;
#[Subscription]
impl NetworkingSubscription {
    #[graphql(guard = "AdminGuard")]
    async fn network_flow(
        &self,
        ctx: &Context<'_>,
    ) -> Result<impl tokio_stream::Stream<Item = NetworkFlow> + use<>> {
        let runtime = runtime(ctx)?;
        Ok(async_stream::stream! {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut last: Option<(NetworkFlow, tokio::time::Instant)> = None;
            loop {
                interval.tick().await;
                let next = flow(&runtime);
                let now = tokio::time::Instant::now();
                if let Some((previous, sent_at)) = &last
                    && same_flow(previous, &next)
                    && now.duration_since(*sent_at) < NETWORK_FLOW_HEARTBEAT
                {
                    continue;
                }
                last = Some((next.clone(), now));
                yield next;
            }
        })
    }
}

// The longest a `networkFlow` client waits for a frame while nothing
// changes; it still learns the stream is alive.
const NETWORK_FLOW_HEARTBEAT: Duration = Duration::from_secs(10);

// Whether two flows differ only in when they were sampled.
fn same_flow(a: &NetworkFlow, b: &NetworkFlow) -> bool {
    a.consumers == b.consumers
        && a.legs == b.legs
        && a.pools == b.pools
        && a.egresses == b.egresses
        && a.proxies == b.proxies
        && a.proxy_pools == b.proxy_pools
}

#[cfg(test)]
#[path = "networking_tests.rs"]
mod tests;
