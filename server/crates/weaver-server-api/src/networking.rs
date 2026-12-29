// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::refusal_code::RefusalCode;
use crate::{
    auth::{AdminGuard, ControlGuard, ReadGuard},
    observability::{refusal_error, spawn_blocking_db},
    proxies::ProxyKind,
};
use graphql_turbo::{
    Context, Enum, InputObject, Object, OneofObject, Result, SimpleObject, Subscription,
};
use std::{sync::Arc, time::Duration};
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

// Whether an egress carries.
crate::wire_word::wire_words! {
    EgressHealthWord {
        Up => "UP",
        Down => "DOWN",
        Unknown => "UNKNOWN",
    }
}

// What one leg of a route is doing.
crate::wire_word::wire_words! {
    LegState {
        Up => "UP",
        Down => "DOWN",
        Idle => "IDLE",
        Opening => "OPENING",
        Probing => "PROBING",
        Blocked => "BLOCKED",
    }
}

// What a pool makes of one of its members.
crate::wire_word::wire_words! {
    PoolMemberState {
        Blocked => "BLOCKED",
        Disabled => "DISABLED",
        Holdoff => "HOLDOFF",
        Suspect => "SUSPECT",
        Probing => "PROBING",
        Pinned => "PINNED",
        Leader => "LEADER",
        Challenger => "CHALLENGER",
        Failing => "FAILING",
        Unmeasured => "UNMEASURED",
        Healthy => "HEALTHY",
    }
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
crate::wire_word::wire_words! {
    RungStateWord {
        Standby => "STANDBY",
        Failing => "FAILING",
        Cooldown => "COOLDOWN",
    }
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
pub(crate) fn selected_policy(
    routing: Option<crate::proxies::RoutingPolicyInput>,
    route: Option<RouteInput>,
) -> Result<Option<core::RoutingPolicy>> {
    match (routing, route) {
        (Some(_), Some(_)) => Err(refusal_error(NetworkRefusal::RouteAndRoutingBoth)),
        (Some(legacy), None) => Ok(Some(legacy.into())),
        (None, Some(input)) => {
            let dns_profile_id = input.dns_profile_id;
            let route = input.route()?;
            Ok(Some(core::RoutingPolicy {
                legs: route.legs,
                failover: route.failover,
                dns_profile_id,
                ..Default::default()
            }))
        }
        (None, None) => Ok(None),
    }
}
// What a server save asks of its posting route, from the posting pair of
// inputs: either may be given, as `selected_policy` takes the download
// route's, and a null one deletes the saved posting route.
pub(crate) fn selected_posting(
    routing: graphql_turbo::MaybeUndefined<crate::proxies::RoutingPolicyInput>,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
pub enum EgressBindingKind {
    System,
    Interface,
    SourceAddress,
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
#[derive(Clone, Debug, PartialEq, SimpleObject)]
#[graphql(name = "EgressInterface")]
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
    pub reason: Option<String>,
}
fn egress_gql(
    e: core::EgressInterface,
    interfaces: &core::InterfaceSnapshot,
    network: &core::NetworkRuntime,
) -> EgressInterfaceGql {
    let usage = network.egress_quota_usage(e.id);
    let (health, reason) = match interfaces.health(&e, None) {
        core::EgressHealth::Down(reason) => (EgressHealthWord::Down, Some(reason.to_string())),
        _ if usage.as_ref().is_some_and(|usage| usage.blocked) => (
            EgressHealthWord::Down,
            Some(core::LegDown::QuotaReached.to_string()),
        ),
        core::EgressHealth::Up => (EgressHealthWord::Up, None),
        core::EgressHealth::Unknown => (
            EgressHealthWord::Unknown,
            interfaces.error.as_ref().map(ToString::to_string),
        ),
    };
    let quota_usage = network.egress_usage(e.id).map(Into::into);
    let addresses = interfaces
        .interfaces
        .iter()
        .filter(|interface| interface.up)
        .flat_map(|interface| {
            interface.addresses.iter().filter(|address| {
                // Loopback can never be the source of an outbound connection.
                address.usable()
                    && !address.address.is_loopback()
                    && match &e.binding {
                        core::EgressBinding::System => true,
                        core::EgressBinding::Interface { name } => name == &interface.name,
                        core::EgressBinding::SourceAddress { address: source } => {
                            source == &address.address
                        }
                    }
            })
        })
        .map(|address| address.address.to_string())
        .collect();
    let (binding_kind, interface_name, source_address) = match e.binding {
        core::EgressBinding::System => (EgressBindingKind::System, None, None),
        core::EgressBinding::Interface { name } => (EgressBindingKind::Interface, Some(name), None),
        core::EgressBinding::SourceAddress { address } => (
            EgressBindingKind::SourceAddress,
            None,
            Some(address.to_string()),
        ),
    };
    EgressInterfaceGql {
        id: e.id,
        name: e.name,
        binding_kind,
        interface_name,
        source_address,
        addresses,
        enabled: e.enabled,
        download_bps: e.download_bps,
        upload_bps: e.upload_bps,
        quota: e.quota.into(),
        quota_usage,
        health,
        reason,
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

// Saves the global limits `change` makes of the stored ones, and puts them in
// force.
pub(crate) async fn save_bandwidth(
    ctx: &Context<'_>,
    change: impl FnOnce(core::Bandwidth) -> core::Bandwidth,
) -> Result<core::Bandwidth> {
    let handle = ctx.data::<weaver_server_core::SchedulerHandle>()?;
    let config = ctx.data::<weaver_server_core::settings::SharedConfig>()?;
    let db = ctx.data::<Database>()?;
    let _guard = weaver_server_core::settings::service::SETTINGS_MUTATION_GUARD
        .lock()
        .await;
    let bandwidth = change(config.read().await.bandwidth);
    handle
        .save_bandwidth(db, config, bandwidth)
        .await
        .map_err(|error| match error {
            weaver_server_core::SchedulerError::State(error) => {
                crate::observability::state_error(error)
            }
            error => crate::observability::scheduler_error(error),
        })?;
    Ok(bandwidth)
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
    pub weekly_reset_weekday: crate::servers::types::ServerDownloadQuotaWeekdayGql,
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
#[derive(Clone, Debug, InputObject)]
pub struct EgressQuotaInput {
    pub download_bytes: Option<u64>,
    pub upload_soft_bytes: Option<u64>,
    #[graphql(default = 2048)]
    pub upload_trickle_bps: u64,
    pub upload_hard_bytes: Option<u64>,
    #[graphql(default)]
    pub period: crate::servers::types::ServerDownloadQuotaPeriodGql,
    #[graphql(default = 0)]
    pub reset_time_minutes_local: u16,
    #[graphql(default)]
    pub weekly_reset_weekday: crate::servers::types::ServerDownloadQuotaWeekdayGql,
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
    pub timezone_name: String,
}
impl From<weaver_server_core::servers::transfer_policy::EgressQuotaUsage> for EgressQuotaUsageGql {
    fn from(value: weaver_server_core::servers::transfer_policy::EgressQuotaUsage) -> Self {
        Self {
            down: value.download.into(),
            up: value.upload.into(),
            state: value.download.state.max(value.upload.state).into(),
            period_start_epoch_ms: value
                .window_start
                .map(|start| start.timestamp_millis() as f64),
            period_end_epoch_ms: value.window_end.map(|end| end.timestamp_millis() as f64),
            timezone_name: value.timezone,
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
    pub platform: String,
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
    pub code: &'static str,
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
    pub exposure: Option<crate::torrents::types::TorrentExposureGql>,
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
            Ok(pass) => (true, pass.code(), pass.to_string(), weaver_json::Map::new()),
            Err(fault) => (
                false,
                fault.code(),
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
        .ok_or_else(|| crate::auth::invalid_input("the route has no leg"))?;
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
    pub(crate) fn consumer(self, id: u32) -> core::Consumer {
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
    fn of(consumer: core::Consumer) -> (Self, u32) {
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
#[derive(SimpleObject)]
pub struct NetworkRoute {
    pub consumer: String,
    pub legs: Vec<RouteLegGql>,
    pub failover: RouteFailover,
    /// The DNS profile the route's names follow; 0 is the built-in System
    /// profile.
    pub dns_profile_id: u32,
}
#[derive(Clone, PartialEq, SimpleObject)]
pub struct NetworkLegFlow {
    pub consumer: String,
    pub position: i32,
    pub egress_id: u32,
    pub weight: u8,
    pub target: u16,
    pub open: u16,
    pub opening: u16,
    pub state: LegState,
    pub reason: Option<String>,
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
    pub rung_states: Vec<RungStateWord>,
    pub failing_hops: Vec<NetworkFailingHop>,
}
/// The first proxy hop on one of a leg's ladder rungs known to be failing.
/// Hops past it on a chain were not reached, so nothing is known of them.
#[derive(Clone, PartialEq, SimpleObject)]
pub struct NetworkFailingHop {
    pub rung: usize,
    pub proxy_id: u32,
    // The failure in English, for a client with no sentence for its code.
    pub reason: String,
    pub code: &'static str,
    // The values the client's sentence for the code may name.
    pub params: graphql_turbo::Json<weaver_json::Map>,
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
// A leg that is up with nothing open or opening is idle, unless every rung
// of its path fails at a hop: it then has nothing it can carry, and is down
// for its first failing hop. Short of that, a leg a torrent session is
// being built on is opening, as that session's route and torrents read.
fn settle_unused(leg: &mut NetworkLegFlow, sessions_opening: u64) {
    if leg.state != LegState::Up || leg.open != 0 || leg.opening != 0 {
        return;
    }
    let failing = (!leg.rung_states.is_empty() && leg.failing_hops.len() == leg.rung_states.len())
        .then(|| leg.failing_hops.first())
        .flatten();
    match failing {
        Some(hop) => {
            leg.reason = Some(format!("proxy {}: {}", hop.proxy_id, hop.reason));
            leg.state = LegState::Down;
        }
        None if sessions_opening > 0 => leg.state = LegState::Opening,
        None => leg.state = LegState::Idle,
    }
}
// Attach the shared router's status only to a leg using it. A mixed
// ladder or pool with no selected exit may still use an external router.
fn router_health(
    leg: &mut NetworkLegFlow,
    proxies: &std::collections::HashSet<u32>,
    pools: &std::collections::HashSet<u32>,
    state: weaver_i2p_router::driver::State,
    outbound_only: bool,
) {
    use weaver_i2p_router::driver::{Reason, State};
    let built_in = match leg.selected_proxy_id {
        Some(id) => proxies.contains(&id),
        None => {
            !leg.path.direct_fallback
                && !leg.path.rungs.is_empty()
                && leg.path.rungs.iter().all(|rung| match rung.kind {
                    RungKind::Proxy => rung.proxy_id.is_some_and(|id| proxies.contains(&id)),
                    RungKind::Pool => rung.pool_id.is_some_and(|id| pools.contains(&id)),
                    RungKind::Chain => rung.chain_ids.last().is_some_and(|id| proxies.contains(id)),
                })
        }
    };
    if !built_in {
        return;
    }
    let (status, note) = match state {
        State::Off => (LegState::Blocked, "off"),
        State::Idle => (LegState::Idle, "idle"),
        State::Bootstrapping => (LegState::Opening, "bootstrapping"),
        State::Connecting => (LegState::Opening, "connecting"),
        State::Building => (LegState::Opening, "building tunnels"),
        State::Ready => (LegState::Up, "ready"),
        State::Degraded => (LegState::Up, "degraded"),
        State::RouteDown => (LegState::Down, "route down"),
        State::Stopping => (LegState::Blocked, "stopping"),
        State::Blocked(reason) => (
            LegState::Blocked,
            match reason {
                Reason::NeedsSources => "needs a bootstrap source",
                Reason::NeedsDns => "needs a DNS profile for its bootstrap sources",
                Reason::InvalidSources => "invalid bootstrap sources",
                Reason::BootstrapFailed => "bootstrap failed",
                Reason::UnreadableIdentity => "unreadable identity",
                Reason::RandomUnavailable => "random source unavailable",
                Reason::NoTransport => "no usable transport",
                Reason::Storage => "storage unavailable",
                Reason::LocalRecord => "own record cannot be built",
            },
        ),
    };
    if !matches!(leg.state, LegState::Down | LegState::Blocked) && status != LegState::Up {
        leg.state = status;
    }
    let reachability = if outbound_only {
        " (outbound only)"
    } else {
        ""
    };
    let mut report = format!("I2P router {note}{reachability}");
    if let Some(existing) = leg.reason.take() {
        report.push_str(" · ");
        report.push_str(&existing);
    }
    leg.reason = Some(report);
}

// One pool on one egress as its plan and members report it. Members keep
// their id order; `rank` carries where the plan dials each one.
fn pool_flow(
    pool_id: u32,
    egress_id: u32,
    plan: weaver_nntp::candidate_plan::PlanSnapshot<u32>,
    members: Vec<core::PoolMemberStatus>,
) -> NetworkPoolFlow {
    NetworkPoolFlow {
        pool_id,
        egress_id,
        pinned_member: plan.pinned,
        members: members
            .into_iter()
            .map(|m| {
                let evidence = plan.candidates.iter().find(|c| c.candidate == m.id);
                NetworkPoolMemberFlow {
                    id: m.id,
                    state: if m.blocked.is_some() {
                        PoolMemberState::Blocked
                    } else if m.opening > 0 {
                        PoolMemberState::Probing
                    } else {
                        evidence.map_or(PoolMemberState::Unmeasured, |candidate| {
                            candidate.state.into()
                        })
                    },
                    open: m.open,
                    opening: m.opening,
                    warmed: m.warmed,
                    blocked: m.blocked.as_ref().map(ToString::to_string),
                    handshake_ms: m.session_handshake.map(|d| d.as_secs_f64() * 1000.0),
                    connect_ms: evidence
                        .and_then(|c| c.connect_time)
                        .map(|d| d.as_secs_f64() * 1000.0),
                    rank: plan
                        .dial_order
                        .iter()
                        .position(|&candidate| candidate == m.id)
                        .map(|rank| rank as u32),
                    bytes_per_second: evidence.and_then(|c| c.bytes_per_second),
                    samples: evidence.map_or(0, |c| c.samples),
                    failures: evidence.map_or(0, |c| c.failures),
                    live_bytes_per_second: m.bytes_per_second,
                }
            })
            .collect(),
    }
}
pub(crate) fn flow(runtime: &ProxyRuntime) -> NetworkFlow {
    let mut legs = Vec::new();
    for route in runtime.network.live_routes() {
        // A leg whose path cannot be used, a proxy or pool on it gone or
        // disabled, is down for that reason, as its route reads. Read off
        // the legs' lock: a reload takes the configuration before the legs.
        let paths: Vec<_> = route
            .legs
            .read()
            .expect("route legs")
            .iter()
            .map(|leg| leg.definition.path.clone())
            .collect();
        let unusable: Vec<_> = paths
            .iter()
            .map(|path| {
                runtime
                    .network
                    .path_unusable(path)
                    .map(|down| down.to_string())
            })
            .collect();
        let definitions = route.legs.read().expect("route legs");
        for allocation in route.weighted.allocations() {
            let Some(leg) = definitions.get(allocation.position) else {
                continue;
            };
            let rung_states: Vec<RungStateWord> =
                leg.rung_states().into_iter().map(Into::into).collect();
            // A leg counts two failed dials before it cools, but its ladder
            // cools each rung on the first. With no connection open and every
            // rung cooling the leg has no path it may dial until one lapses,
            // so it is down even while its own failure count reads healthy.
            let ladder_cooling = allocation.open == 0
                && allocation.opening == 0
                && !rung_states.is_empty()
                && rung_states
                    .iter()
                    .all(|state| *state == RungStateWord::Cooldown);
            let unusable = unusable
                .get(allocation.position)
                .cloned()
                .flatten()
                .filter(|_| paths.get(allocation.position) == Some(&leg.definition.path));
            let (state, reason) = match allocation.health {
                core::LegHealthState::Up if unusable.is_some() => (LegState::Down, unusable),
                core::LegHealthState::Up if ladder_cooling => (
                    LegState::Down,
                    Some("every rung is cooling down".to_owned()),
                ),
                core::LegHealthState::Up => (LegState::Up, None),
                core::LegHealthState::Probing => (LegState::Probing, None),
                core::LegHealthState::Down(reason) => (LegState::Down, Some(reason.to_string())),
                core::LegHealthState::Blocked(reason) => {
                    (LegState::Blocked, Some(reason.to_string()))
                }
            };
            legs.push(NetworkLegFlow {
                consumer: route.consumer.key(),
                position: allocation.position as i32,
                egress_id: leg.definition.egress_id,
                weight: leg.definition.weight,
                target: allocation.target,
                open: allocation.open,
                opening: allocation.opening,
                state,
                reason: reason.or_else(|| leg.warning.as_ref().map(ToString::to_string)),
                path: RouteLegGql::from(leg.definition.clone()).path,
                pinned_address: leg
                    .address_plan
                    .as_ref()
                    .and_then(|p| p.snapshot().pinned)
                    .map(|p| p.to_string()),
                source_address: allocation.source.map(|source| source.to_string()),
                public_address: None,
                bytes_per_second: allocation.bytes_per_second,
                selected_rung: allocation.path.as_ref().and_then(|path| path.rung),
                selected_proxy_id: allocation
                    .path
                    .as_ref()
                    .and_then(|path| path.proxies.last().copied()),
                rung_states,
                failing_hops: leg
                    .failing_hops()
                    .into_iter()
                    .enumerate()
                    .filter_map(|(rung, hop)| {
                        hop.map(|hop| NetworkFailingHop {
                            rung,
                            proxy_id: hop.proxy,
                            reason: hop.fault.to_string(),
                            code: hop.fault.code(),
                            params: graphql_turbo::Json(core::fault_params(&hop.fault)),
                        })
                    })
                    .collect(),
            });
        }
    }
    // Routes configured for consumers that have not dialed yet, such as an
    // inactive server, are part of the picture too: the operator configured
    // them, and an egress they depend on may already be missing.
    for leg in runtime.network.dormant_legs() {
        let unusable = runtime
            .network
            .path_unusable(&leg.definition.path)
            .map(|down| down.to_string());
        let (state, reason) = match leg.health {
            core::LegHealthState::Up | core::LegHealthState::Probing if unusable.is_some() => {
                (LegState::Down, unusable)
            }
            core::LegHealthState::Up | core::LegHealthState::Probing => (LegState::Up, None),
            core::LegHealthState::Down(reason) => (LegState::Down, Some(reason.to_string())),
            core::LegHealthState::Blocked(reason) => (LegState::Blocked, Some(reason.to_string())),
        };
        legs.push(NetworkLegFlow {
            consumer: leg.consumer.key(),
            position: leg.position as i32,
            egress_id: leg.definition.egress_id,
            weight: leg.definition.weight,
            target: 0,
            open: 0,
            opening: 0,
            state,
            reason,
            path: RouteLegGql::from(leg.definition).path,
            pinned_address: None,
            source_address: None,
            public_address: None,
            bytes_per_second: 0,
            selected_rung: None,
            selected_proxy_id: None,
            rung_states: Vec::new(),
            failing_hops: Vec::new(),
        });
    }
    // A leg torrent sessions run on carries what they hold on it, whether
    // they dial through its route or on sockets of their own. A leg that is
    // up with nothing open or opening is idle, or opening while a session
    // is being built on it.
    let sessions = runtime.network.torrent_traffic();
    for leg in &mut legs {
        let mut sessions_opening = 0;
        if let Some(traffic) = sessions.get(&(leg.consumer.clone(), leg.position as usize)) {
            let (open, opening) = traffic.connections(u64::from(leg.open), u64::from(leg.opening));
            leg.open = u16::try_from(open).unwrap_or(u16::MAX);
            leg.opening = u16::try_from(opening).unwrap_or(u16::MAX);
            leg.bytes_per_second += traffic.bytes_per_second;
            sessions_opening = traffic.sessions_opening;
            leg.public_address = traffic.public_address.map(|address| address.to_string());
        }
        settle_unused(leg, sessions_opening);
    }
    let mut pools: Vec<_> = runtime
        .network
        .pool_status()
        .into_iter()
        .map(|(pool_id, egress_id, plan, members)| pool_flow(pool_id, egress_id, plan, members))
        .collect();
    pools.sort_by_key(|p| (p.pool_id, p.egress_id));
    legs.sort_by_key(|leg| (leg.consumer.clone(), leg.position));
    let (mut egresses, mut profiles, mut definitions) = runtime.network.configuration_snapshot();
    let built_in: std::collections::HashSet<_> = profiles
        .iter()
        .filter(|p| p.enabled && p.i2p_mode == core::I2pMode::BuiltIn)
        .map(|p| p.id)
        .collect();
    if !built_in.is_empty() {
        let shared = definitions
            .iter()
            .filter(|pool| {
                pool.enabled
                    && !pool.member_ids.is_empty()
                    && pool.member_ids.iter().all(|id| built_in.contains(id))
            })
            .map(|pool| pool.id)
            .collect();
        let (state, snapshot) = runtime.network.i2p_diagnostics();
        let outbound_only = snapshot.is_some_and(|details| details.outbound_only);
        for leg in &mut legs {
            router_health(leg, &built_in, &shared, state, outbound_only);
        }
    }
    egresses.sort_by_key(|e| e.id);
    profiles.sort_by_key(|p| p.id);
    definitions.sort_by_key(|p| p.id);
    for pool in &mut pools {
        if let Some(definition) = definitions.iter().find(|p| p.id == pool.pool_id) {
            for id in &definition.member_ids {
                if !pool.members.iter().any(|member| member.id == *id) {
                    pool.members.push(NetworkPoolMemberFlow {
                        id: *id,
                        state: if profiles.iter().any(|p| p.id == *id && p.enabled) {
                            PoolMemberState::Unmeasured
                        } else {
                            PoolMemberState::Disabled
                        },
                        open: 0,
                        opening: 0,
                        warmed: false,
                        blocked: None,
                        handshake_ms: None,
                        connect_ms: None,
                        rank: None,
                        bytes_per_second: None,
                        samples: 0,
                        failures: 0,
                        live_bytes_per_second: 0,
                    });
                }
            }
            pool.members.sort_by_key(|member| member.id);
        }
    }
    let interfaces = runtime.network.interfaces();
    let mut consumers: Vec<_> = runtime
        .network
        .consumer_snapshot()
        .into_iter()
        .map(|(consumer, name, cap, route)| {
            let (kind, id) = NetworkConsumerKind::of(consumer);
            NetworkConsumerFlow {
                key: consumer.key(),
                id,
                name,
                kind,
                cap,
                route: route.into(),
            }
        })
        .collect();
    consumers.sort_by(|a, b| a.key.cmp(&b.key));
    NetworkFlow {
        consumers,
        legs,
        pools,
        egresses: egresses
            .into_iter()
            .map(|e| egress_gql(e, &interfaces, &runtime.network))
            .collect(),
        proxies: profiles.into_iter().map(Into::into).collect(),
        proxy_pools: definitions.into_iter().map(Into::into).collect(),
        sampled_at: chrono::Utc::now().timestamp_millis() as f64 / 1000.0,
    }
}
fn runtime(ctx: &Context<'_>) -> Result<Arc<ProxyRuntime>> {
    crate::proxies::runtime(ctx)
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
        Ok(PlatformNetworking {platform:std::env::consts::OS.into(),container,bridge_network_suspected,max_wireguard_instances:core::max_wireguard_instances(),notes,egress_binding_kinds:if cfg!(windows){vec![EgressBindingKind::System,EgressBindingKind::SourceAddress]}else{vec![EgressBindingKind::System,EgressBindingKind::Interface,EgressBindingKind::SourceAddress]},source_address_hint:if cfg!(windows){"A source-bound adapter needs a default gateway."}else if cfg!(target_os="linux"){"Linux routes by destination; bind the interface, or add a source policy rule."}else{"A source address does not select a route; use an interface binding or a scoped route."}.into()})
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
                .into_iter()
                .map(|(consumer, p)| {
                    let dns_profile_id = p.dns_profile();
                    let r = p.route();
                    NetworkRoute {
                        consumer,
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
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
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
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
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
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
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
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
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
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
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
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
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
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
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
            crate::rss::mutation::require_rss_feeds(ctx)?;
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
        runtime.reload().await.map_err(|error| {
            crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
        })?;
        // A posting route saved here gives its server a posting route of its
        // own, which only a new pool generation puts in force, as a server
        // save does.
        if matches!(consumer, core::Consumer::Post(_)) {
            let config = ctx.data::<weaver_server_core::settings::SharedConfig>()?;
            let handle = ctx.data::<weaver_server_core::SchedulerHandle>()?;
            crate::system::runtime::rebuild_nntp_from_config(config, handle)
                .await
                .map_err(|error| {
                    crate::auth::graphql_error(RefusalCode::Internal, error.to_string())
                })?;
        }
        let rss = ctx.data::<crate::rss::RssService>()?;
        rss.routes_changed();
        if consumer == core::Consumer::CrossSeedSearch {
            rss.search_changed();
        }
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
        .ok_or_else(|| crate::auth::graphql_error(RefusalCode::Internal, "the test tried no path"))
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
            .ok_or_else(|| crate::auth::not_found("proxy pool does not exist"))?;
        if matches!(
            pool.kind,
            core::ProxyKind::Socks5 | core::ProxyKind::HttpConnect
        ) && (host.is_none() || port.is_none())
        {
            return Err(crate::auth::invalid_input(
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
