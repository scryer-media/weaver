// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::network_reason::NetworkReason;
use crate::proxies::ProxyKind;
use graphql_turbo::{ComplexObject, Enum, InputObject, OneofObject, Result, SimpleObject};
use weaver_server_api_core::observability::refusal_error;
use weaver_server_core::proxies::{self as core, NetworkRefusal};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Enum)]
pub enum RouteFailover {
    #[default]
    Redistribute,
    Hold,
}
impl From<RouteFailover> for core::Failover {
    fn from(value: RouteFailover) -> Self {
        match value {
            RouteFailover::Redistribute => Self::Redistribute,
            RouteFailover::Hold => Self::Hold,
        }
    }
}
impl From<core::Failover> for RouteFailover {
    fn from(value: core::Failover) -> Self {
        match value {
            core::Failover::Redistribute => Self::Redistribute,
            core::Failover::Hold => Self::Hold,
        }
    }
}

#[derive(Clone, Debug, OneofObject)]
pub enum RouteRungInput {
    Proxy(u32),
    Pool(u32),
    Chain(Vec<u32>),
}
impl From<RouteRungInput> for core::Rung {
    fn from(value: RouteRungInput) -> Self {
        match value {
            RouteRungInput::Proxy(id) => Self::Proxy { id },
            RouteRungInput::Pool(id) => Self::Pool { id },
            RouteRungInput::Chain(ids) => Self::Chain { ids },
        }
    }
}
#[derive(Clone, Debug, InputObject)]
pub struct RouteLadderInput {
    pub rungs: Vec<RouteRungInput>,
    pub direct_fallback: bool,
}
#[derive(Clone, Debug, OneofObject)]
pub enum LegPathInput {
    Direct(bool),
    Ladder(RouteLadderInput),
}
#[derive(Clone, Debug, InputObject)]
pub struct RouteLegInput {
    pub egress_id: u32,
    pub weight: u8,
    pub path: LegPathInput,
}
impl TryFrom<RouteLegInput> for core::RouteLeg {
    type Error = graphql_turbo::Error;
    fn try_from(value: RouteLegInput) -> Result<Self> {
        let path = match value.path {
            LegPathInput::Direct(true) => core::LegPath::Direct,
            LegPathInput::Direct(false) => {
                return Err(refusal_error(NetworkRefusal::RouteDirectPathFalse));
            }
            LegPathInput::Ladder(ladder) => core::LegPath::Ladder {
                rungs: ladder.rungs.into_iter().map(Into::into).collect(),
                direct_fallback: ladder.direct_fallback,
            },
        };
        Ok(Self {
            egress_id: value.egress_id,
            weight: value.weight,
            path,
        })
    }
}
#[derive(Clone, Debug, InputObject)]
pub struct RouteInput {
    pub legs: Vec<RouteLegInput>,
    #[graphql(default)]
    pub failover: RouteFailover,
    /// The DNS profile the route's names follow. Null or absent keeps a
    /// saved route's profile, and is the built-in System profile, 0, for a
    /// new one.
    pub dns_profile_id: Option<u32>,
}
#[derive(Clone, PartialEq, SimpleObject)]
#[graphql(name = "Route")]
pub struct RouteGql {
    pub legs: Vec<RouteLegGql>,
    pub failover: RouteFailover,
    /// The DNS profile the route's names follow; 0 is the built-in System
    /// profile.
    pub dns_profile_id: u32,
}
impl From<core::RoutingPolicy> for RouteGql {
    fn from(policy: core::RoutingPolicy) -> Self {
        let dns_profile_id = policy.dns_profile();
        let route = policy.route();
        Self {
            legs: route.legs.into_iter().map(Into::into).collect(),
            failover: route.failover.into(),
            dns_profile_id,
        }
    }
}
impl RouteInput {
    pub fn route(self) -> Result<core::Route> {
        let route = core::Route {
            legs: self
                .legs
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_>>()?,
            failover: self.failover.into(),
        };
        route.validate_shape().map_err(refusal_error)?;
        Ok(route)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum RungKind {
    Proxy,
    Pool,
    Chain,
}
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "RouteRung")]
pub struct RouteRungGql {
    pub kind: RungKind,
    pub proxy_id: Option<u32>,
    pub pool_id: Option<u32>,
    pub chain_ids: Vec<u32>,
}
impl From<core::Rung> for RouteRungGql {
    fn from(r: core::Rung) -> Self {
        match r {
            core::Rung::Proxy { id } => Self {
                kind: RungKind::Proxy,
                proxy_id: Some(id),
                pool_id: None,
                chain_ids: vec![],
            },
            core::Rung::Pool { id } => Self {
                kind: RungKind::Pool,
                proxy_id: None,
                pool_id: Some(id),
                chain_ids: vec![],
            },
            core::Rung::Chain { ids } => Self {
                kind: RungKind::Chain,
                proxy_id: None,
                pool_id: None,
                chain_ids: ids,
            },
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum LegPathKind {
    Direct,
    Ladder,
}
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "LegPath")]
pub struct LegPathGql {
    pub kind: LegPathKind,
    pub rungs: Vec<RouteRungGql>,
    pub direct_fallback: bool,
}
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "RouteLeg")]
pub struct RouteLegGql {
    pub egress_id: u32,
    pub weight: u8,
    pub path: LegPathGql,
}
impl From<core::RouteLeg> for RouteLegGql {
    fn from(leg: core::RouteLeg) -> Self {
        let path = match leg.path {
            core::LegPath::Direct => LegPathGql {
                kind: LegPathKind::Direct,
                rungs: vec![],
                direct_fallback: false,
            },
            core::LegPath::Ladder {
                rungs,
                direct_fallback,
            } => LegPathGql {
                kind: LegPathKind::Ladder,
                rungs: rungs.into_iter().map(Into::into).collect(),
                direct_fallback,
            },
        };
        Self {
            egress_id: leg.egress_id,
            weight: leg.weight,
            path,
        }
    }
}

// Whether an egress carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "EgressHealth")]
pub enum EgressHealthWord {
    Up,
    Down,
    Unknown,
}

// What one leg of a route is doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "NetworkLegState")]
pub enum LegState {
    Up,
    Down,
    Idle,
    Opening,
    Probing,
    Blocked,
}

// What a pool makes of one of its members.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "NetworkPoolMemberState")]
pub enum PoolMemberState {
    Blocked,
    Disabled,
    Holdoff,
    Suspect,
    Probing,
    Pinned,
    Leader,
    Challenger,
    Failing,
    Unmeasured,
    Healthy,
}

impl From<weaver_nntp::candidate_plan::CandidateState> for PoolMemberState {
    fn from(state: weaver_nntp::candidate_plan::CandidateState) -> Self {
        use weaver_nntp::candidate_plan::CandidateState;
        match state {
            CandidateState::Holdoff => Self::Holdoff,
            CandidateState::Suspect => Self::Suspect,
            CandidateState::Probing => Self::Probing,
            CandidateState::Pinned => Self::Pinned,
            CandidateState::Leader => Self::Leader,
            CandidateState::Challenger => Self::Challenger,
            CandidateState::Failing => Self::Failing,
            CandidateState::Unmeasured => Self::Unmeasured,
            CandidateState::Healthy => Self::Healthy,
        }
    }
}

// What a leg's ladder makes of one of its rungs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "NetworkRungState")]
pub enum RungStateWord {
    Standby,
    Failing,
    Cooldown,
}

impl From<core::RungState> for RungStateWord {
    fn from(state: core::RungState) -> Self {
        match state {
            core::RungState::Standby => Self::Standby,
            core::RungState::Failing => Self::Failing,
            core::RungState::Cooldown => Self::Cooldown,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum EgressBindingKind {
    System,
    Interface,
    SourceAddress,
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "EgressInterface", complex)]
pub struct EgressInterfaceGql {
    pub id: u32,
    pub name: String,
    pub binding_kind: EgressBindingKind,
    pub interface_name: Option<String>,
    pub source_address: Option<String>,
    pub addresses: Vec<String>,
    pub enabled: bool,
    pub download_bps: Option<u64>,
    pub upload_bps: Option<u64>,
    pub quota: EgressQuotaGql,
    /// Null while this Weaver is not tracking usage.
    pub quota_usage: Option<EgressQuotaUsageGql>,
    pub health: EgressHealthWord,
    /// Why the egress is not up, when it is known.
    pub reasons: Vec<NetworkReason>,
}

#[ComplexObject]
impl EgressInterfaceGql {
    /// The egress's reasons as one English text.
    #[graphql(deprecation = "Use reasons.")]
    async fn reason(&self) -> Option<String> {
        NetworkReason::text(&self.reasons)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum QuotaStateGql {
    Normal,
    Trickle,
    Stopped,
}

impl From<weaver_server_core::bandwidth::QuotaState> for QuotaStateGql {
    fn from(value: weaver_server_core::bandwidth::QuotaState) -> Self {
        use weaver_server_core::bandwidth::QuotaState;
        match value {
            QuotaState::Normal => Self::Normal,
            QuotaState::Trickle => Self::Trickle,
            QuotaState::Stopped => Self::Stopped,
        }
    }
}

/// Caps per period; null is no cap, 0 a budget of nothing.
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "EgressQuota")]
pub struct EgressQuotaGql {
    pub download_bytes: Option<u64>,
    pub upload_soft_bytes: Option<u64>,
    pub upload_trickle_bps: u64,
    pub upload_hard_bytes: Option<u64>,
    pub period: crate::servers::types::ServerDownloadQuotaPeriodGql,
    pub reset_time_minutes_local: u16,
    pub weekly_reset_weekday: crate::settings::types::WeekdayGql,
    pub monthly_reset_day: u8,
}

impl From<core::EgressQuota> for EgressQuotaGql {
    fn from(value: core::EgressQuota) -> Self {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, SimpleObject)]
pub struct QuotaDirectionUsage {
    pub used_bytes: u64,
    /// Null when the direction has no cap.
    pub remaining_bytes: Option<u64>,
    pub state: QuotaStateGql,
}

impl From<weaver_server_core::servers::transfer_policy::DirectionUsage> for QuotaDirectionUsage {
    fn from(value: weaver_server_core::servers::transfer_policy::DirectionUsage) -> Self {
        Self {
            used_bytes: value.used_bytes,
            remaining_bytes: value.remaining_bytes,
            state: value.state.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
pub struct EgressQuotaUsageGql {
    pub down: QuotaDirectionUsage,
    pub up: QuotaDirectionUsage,
    /// The tighter of the two directions.
    pub state: QuotaStateGql,
    pub period_start_epoch_ms: Option<f64>,
    pub period_end_epoch_ms: Option<f64>,
    #[graphql(deprecation = "Use timezone.")]
    pub timezone_name: String,
    /// The zone the window is reckoned in.
    pub timezone: crate::servers::types::LocalTimeZone,
}

impl From<weaver_server_core::servers::transfer_policy::EgressQuotaUsage> for EgressQuotaUsageGql {
    fn from(value: weaver_server_core::servers::transfer_policy::EgressQuotaUsage) -> Self {
        Self {
            down: value.download.into(),
            up: value.upload.into(),
            state: value.download.state.max(value.upload.state).into(),
            period_start_epoch_ms: value
                .window_start
                .map(|start| start.as_millisecond() as f64),
            period_end_epoch_ms: value.window_end.map(|end| end.as_millisecond() as f64),
            timezone_name: value.timezone.label(),
            timezone: (&value.timezone).into(),
        }
    }
}

// Who turned a test's host into addresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum ResolvedBy {
    // The host is an address.
    Literal,
    // The operating system's resolver.
    Host,
    // Weaver asked DNS servers from the route's egress.
    Servers,
    // The proxy was handed the name.
    Proxy,
    // Weaver asked DNS servers through the proxy.
    ProxyServers,
}

impl From<core::ResolvedBy> for ResolvedBy {
    fn from(value: core::ResolvedBy) -> Self {
        match value {
            core::ResolvedBy::Literal => Self::Literal,
            core::ResolvedBy::Host => Self::Host,
            core::ResolvedBy::Servers => Self::Servers,
            core::ResolvedBy::Proxy => Self::Proxy,
            core::ResolvedBy::ProxyServers => Self::ProxyServers,
        }
    }
}

#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "ProxyPool")]
pub struct ProxyPoolGql {
    pub id: u32,
    pub name: String,
    pub kind: ProxyKind,
    pub member_ids: Vec<u32>,
    pub enabled: bool,
}

impl From<core::ProxyPool> for ProxyPoolGql {
    fn from(p: core::ProxyPool) -> Self {
        Self {
            id: p.id,
            name: p.name,
            kind: p.kind.into(),
            member_ids: p.member_ids,
            enabled: p.enabled,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum NetworkConsumerKind {
    Server,
    Rss,
    // Default outbound. There is one, so its id is ignored.
    Outbound,
    // Everything asked of the search sources for cross-seeds; closed until
    // a route is saved. There is one, so its id is ignored.
    CrossSeedSearch,
    // The I2P browsing proxy. It takes the built-in I2P router's own path, so
    // no route is saved for it. There is one, so its id is ignored.
    I2pBrowsing,
    // The torrent route every category without its own takes. There is one,
    // so its id is ignored.
    TorrentDefault,
    // One category's torrent route; the id is the category's.
    TorrentCategory,
    // One tracker rule's torrent route; the id is the rule's.
    TorrentTracker,
    // A server's posting route; the id is the server's.
    ServerPosting,
    // The sign-in provider's requests. There is one, so its id is ignored.
    SignIn,
    // A saved SMB share's route; the id is the share's.
    Share,
    // The route of the search for SMB servers. There is one, so its id is
    // ignored.
    ShareDiscovery,
}

impl NetworkConsumerKind {
    pub fn consumer(self, id: u32) -> core::Consumer {
        match self {
            Self::Server => core::Consumer::Server(id),
            Self::ServerPosting => core::Consumer::Post(id),
            Self::Rss => core::Consumer::Rss(id),
            Self::Outbound => core::Consumer::Outbound,
            Self::SignIn => core::Consumer::SignIn,
            Self::CrossSeedSearch => core::Consumer::CrossSeedSearch,
            Self::I2pBrowsing => core::Consumer::I2pBrowsing,
            Self::TorrentDefault => core::Consumer::Torrent(core::TorrentScope::Default),
            Self::TorrentCategory => core::Consumer::Torrent(core::TorrentScope::Category(id)),
            Self::TorrentTracker => core::Consumer::Torrent(core::TorrentScope::TrackerRule(id)),
            Self::Share => core::Consumer::Share(id),
            Self::ShareDiscovery => core::Consumer::ShareDiscovery,
        }
    }
    // The kind and id the schema names a consumer by.
    pub fn of(consumer: core::Consumer) -> (Self, u32) {
        match consumer {
            core::Consumer::Server(id) => (Self::Server, id),
            core::Consumer::Post(id) => (Self::ServerPosting, id),
            core::Consumer::Rss(id) => (Self::Rss, id),
            core::Consumer::Outbound => (Self::Outbound, 0),
            core::Consumer::SignIn => (Self::SignIn, 0),
            core::Consumer::CrossSeedSearch => (Self::CrossSeedSearch, 0),
            core::Consumer::I2pBrowsing => (Self::I2pBrowsing, 0),
            core::Consumer::Torrent(core::TorrentScope::Default) => (Self::TorrentDefault, 0),
            core::Consumer::Torrent(core::TorrentScope::Category(id)) => {
                (Self::TorrentCategory, id)
            }
            core::Consumer::Torrent(core::TorrentScope::TrackerRule(id)) => {
                (Self::TorrentTracker, id)
            }
            core::Consumer::Share(id) => (Self::Share, id),
            core::Consumer::ShareDiscovery => (Self::ShareDiscovery, 0),
        }
    }
}

#[derive(Clone, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct NetworkLegFlow {
    /// The route's consumer, by its `NetworkConsumerFlow.key`.
    pub consumer: String,
    // The consumer that key names, for every decision made on it.
    #[graphql(skip)]
    pub owner: core::Consumer,
    pub position: i32,
    pub egress_id: u32,
    pub weight: u8,
    pub target: u16,
    pub open: u16,
    pub opening: u16,
    pub state: LegState,
    /// Why the leg stands as it does, and what it warns of.
    pub reasons: Vec<NetworkReason>,
    pub path: LegPathGql,
    pub pinned_address: Option<String>,
    pub source_address: Option<String>,
    /// The address the internet sees the leg's traffic come from, where it
    /// is known without asking anyone: on a torrent leg, the address its
    /// trackers see.
    pub public_address: Option<String>,
    pub bytes_per_second: u64,
    pub selected_rung: Option<usize>,
    pub selected_proxy_id: Option<u32>,
    /// Each rung of the leg's ladder, in its order.
    pub rung_states: Vec<RungStateWord>,
    pub failing_hops: Vec<NetworkFailingHop>,
}

#[ComplexObject]
impl NetworkLegFlow {
    /// What the route's consumer is.
    async fn consumer_kind(&self) -> NetworkConsumerKind {
        NetworkConsumerKind::of(self.owner).0
    }

    /// The leg's reasons as one English text.
    #[graphql(deprecation = "Use reasons.")]
    async fn reason(&self) -> Option<String> {
        NetworkReason::text(&self.reasons)
    }
}

/// The first proxy hop on one of a leg's ladder rungs known to be failing.
/// Hops past it on a chain were not reached, so nothing is known of them.
#[derive(Clone, PartialEq, SimpleObject)]
pub struct NetworkFailingHop {
    pub rung: usize,
    pub proxy_id: u32,
    // The failure in English, for a client with no sentence for its code.
    pub reason: String,
    pub code: crate::proxies::ProxyFaultCodeGql,
    // The values the client's sentence for the code may name.
    pub params: graphql_turbo::Json<weaver_json::Map>,
}

#[derive(Clone, PartialEq, SimpleObject)]
pub struct NetworkConsumerFlow {
    pub key: String,
    pub id: u32,
    pub name: String,
    pub kind: NetworkConsumerKind,
    pub cap: u16,
    pub route: RouteGql,
}

#[derive(Clone, PartialEq, SimpleObject)]
pub struct NetworkFlow {
    pub consumers: Vec<NetworkConsumerFlow>,
    pub legs: Vec<NetworkLegFlow>,
    pub pools: Vec<NetworkPoolFlow>,
    pub egresses: Vec<EgressInterfaceGql>,
    pub proxies: Vec<crate::proxies::ProxyProfileGql>,
    pub proxy_pools: Vec<ProxyPoolGql>,
    pub sampled_at: f64,
}

#[derive(Clone, PartialEq, SimpleObject)]
pub struct NetworkPoolFlow {
    pub pool_id: u32,
    pub egress_id: u32,
    pub pinned_member: Option<u32>,
    pub members: Vec<NetworkPoolMemberFlow>,
}

#[derive(Clone, PartialEq, SimpleObject)]
pub struct NetworkPoolMemberFlow {
    pub id: u32,
    pub state: PoolMemberState,
    pub open: u32,
    pub opening: u32,
    pub warmed: bool,
    pub blocked: Option<String>,
    pub handshake_ms: Option<f64>,
    pub connect_ms: Option<f64>,
    // Where the pool's plan dials the member: 0 is the pin. None when the
    // plan does not hold the member.
    pub rank: Option<u32>,
    // The delivery rate the pool judges the member by, per connection.
    pub bytes_per_second: Option<f64>,
    pub samples: u32,
    pub failures: u32,
    // What the member's open connections carry now, all together.
    pub live_bytes_per_second: u64,
}
