// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
};

use serde::{Deserialize, Serialize};

use super::weighted::AllocationError;
use super::{NetworkRefusal, ProxyKind, ProxyProfile, RoutingPolicy};

pub const SYSTEM_EGRESS_ID: u32 = 0;
pub const MAX_ROUTE_LEGS: usize = 8;
pub const MAX_LADDER_RUNGS: usize = 8;
pub const WIREGUARD_INSTANCE_BYTES: u64 = 516 * 1024 * 1024;

pub fn wireguard_instance_limit(available_memory: u64) -> usize {
    (available_memory / 4 / WIREGUARD_INSTANCE_BYTES).clamp(1, 8) as usize
}

pub fn max_wireguard_instances() -> usize {
    // Keep the process's admission limit stable across unrelated memory pressure.
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        let memory = weaver_server_disk::runtime::system_probe::detect_memory();
        wireguard_instance_limit(
            memory
                .available_bytes
                .min(memory.cgroup_limit.unwrap_or(u64::MAX)),
        )
    })
}

pub fn wireguard_session_budget() -> std::sync::Arc<tokio::sync::Semaphore> {
    static BUDGET: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>> =
        std::sync::OnceLock::new();
    BUDGET
        .get_or_init(|| std::sync::Arc::new(tokio::sync::Semaphore::new(max_wireguard_instances())))
        .clone()
}

// Every WireGuard session `routes` need, named by its egress and the hops
// up to and including it. A WireGuard hop stacked on another is its own
// session, apart from the same proxy directly on the egress.
pub fn wireguard_sessions(
    routes: &[Route],
    profiles: &HashMap<u32, ProxyProfile>,
    pools: &HashMap<u32, ProxyPool>,
) -> HashSet<(u32, Vec<u32>)> {
    let mut sessions = HashSet::new();
    for route in routes {
        for leg in &route.legs {
            if let LegPath::Ladder { rungs, .. } = &leg.path {
                for rung in rungs {
                    let ids = match rung {
                        Rung::Proxy { id } => std::slice::from_ref(id),
                        Rung::Chain { ids } => ids.as_slice(),
                        Rung::Pool { id } => pools
                            .get(id)
                            .filter(|pool| pool.enabled)
                            .map_or(&[][..], |pool| pool.member_ids.as_slice()),
                    };
                    let chained = matches!(rung, Rung::Chain { .. });
                    for (position, id) in ids.iter().enumerate() {
                        if profiles.get(id).is_some_and(|profile| {
                            profile.enabled && profile.kind == ProxyKind::WireGuard
                        }) {
                            let path = if chained {
                                ids[..=position].to_vec()
                            } else {
                                vec![*id]
                            };
                            sessions.insert((leg.egress_id, path));
                        }
                    }
                }
            }
        }
    }
    sessions
}

pub fn validate_instance_budget(
    routes: &[Route],
    profiles: &HashMap<u32, ProxyProfile>,
    pools: &HashMap<u32, ProxyPool>,
    limit: usize,
) -> Result<(), NetworkRefusal> {
    let required = wireguard_sessions(routes, profiles, pools).len();
    if required > limit {
        return Err(NetworkRefusal::WireGuardInstanceLimit { required, limit });
    }
    Ok(())
}

/// What the operator confirms before the built-in I2P router is enabled for
/// the first time: the path it takes out, and who answers its lookups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct I2pFirstEnable {
    pub egress_id: u32,
    /// The proxies the router is reached through, outermost first. None is
    /// the egress itself.
    pub proxy_ids: Vec<u32>,
    pub dns_profile_id: u32,
}

impl I2pFirstEnable {
    /// The route that takes `router` out on the confirmed path.
    pub fn route(&self, router: u32) -> super::RoutingPolicy {
        only_through(self.egress_id, &self.proxy_ids, router)
    }
}

/// A route on `egress_id` that leaves by `proxy`, reached through `beneath`
/// outermost first, and never by anything else.
pub fn only_through(egress_id: u32, beneath: &[u32], proxy: u32) -> super::RoutingPolicy {
    let rung = if beneath.is_empty() {
        Rung::Proxy { id: proxy }
    } else {
        Rung::Chain {
            ids: beneath.iter().copied().chain([proxy]).collect(),
        }
    };
    super::RoutingPolicy {
        allow_direct: false,
        legs: vec![RouteLeg {
            egress_id,
            weight: 100,
            path: LegPath::Ladder {
                rungs: vec![rung],
                direct_fallback: false,
            },
        }],
        failover: Failover::Hold,
        ..Default::default()
    }
}

/// Bootstrap uses one resolver even if several profiles share the router.
/// No configured route is needed yet when saving a proxy or router settings.
pub fn builtin_dns(profiles: &HashMap<u32, ProxyProfile>) -> Result<Option<u32>, NetworkRefusal> {
    let mut ids = profiles
        .values()
        .filter(|p| p.enabled && p.i2p_mode == super::I2pMode::BuiltIn)
        .map(|p| p.dns_profile_id);
    let first = ids.next();
    if ids.any(|id| Some(id) != first) {
        return Err(NetworkRefusal::BuiltInRouterPathConflict);
    }
    Ok(first)
}

// The identity is unique to this installation. Even two distinct proxies
// may only share it if all links and bootstrap requests take the same path.
pub fn validate_builtin_paths(
    routes: &[Route],
    profiles: &HashMap<u32, ProxyProfile>,
    pools: &HashMap<u32, ProxyPool>,
) -> Result<(), NetworkRefusal> {
    builtin_dns(profiles)?;
    let dns = |id: &u32| {
        profiles
            .get(id)
            .filter(|p| p.kind == ProxyKind::I2p && p.i2p_mode == super::I2pMode::BuiltIn)
            .map(|p| p.dns_profile_id)
    };
    let mut pool_dns = HashMap::new();
    let mut saved = None;
    for leg in routes.iter().flat_map(|r| &r.legs) {
        let LegPath::Ladder { rungs, .. } = &leg.path else {
            continue;
        };
        for rung in rungs {
            let (prefix, profile): (&[u32], _) = match rung {
                Rung::Proxy { id } => (&[], dns(id)),
                Rung::Chain { ids } => {
                    let Some((last, rest)) = ids.split_last() else {
                        continue;
                    };
                    (rest, dns(last))
                }
                Rung::Pool { id } => {
                    let Some(pool) = pools.get(id) else { continue };
                    let profile = pool_dns.entry(*id).or_insert_with(|| {
                        let mut members = pool.member_ids.iter().filter_map(dns);
                        let first = members.next();
                        if members.any(|member| Some(member) != first) {
                            Err(NetworkRefusal::BuiltInRouterPathConflict)
                        } else {
                            Ok(first)
                        }
                    });
                    (&[], profile.clone()?)
                }
            };
            let Some(profile) = profile else { continue };
            let key = (leg.egress_id, prefix, profile);
            if saved.replace(key).is_some_and(|prior| prior != key) {
                return Err(NetworkRefusal::BuiltInRouterPathConflict);
            }
        }
    }
    Ok(())
}

// A WireGuard server keeps one endpoint per peer key, so one profile may
// run only one session per egress: used directly and also stacked on
// another WireGuard proxy, or stacked on two different ones, its two
// sessions would keep taking the endpoint from each other.
pub fn validate_wireguard_paths(
    routes: &[Route],
    profiles: &HashMap<u32, ProxyProfile>,
    pools: &HashMap<u32, ProxyPool>,
) -> Result<(), NetworkRefusal> {
    let mut paths: HashMap<(u32, u32), Vec<Vec<u32>>> = HashMap::new();
    for (egress, path) in wireguard_sessions(routes, profiles, pools) {
        let id = *path.last().expect("a session path names its own hop");
        paths.entry((egress, id)).or_default().push(path);
    }
    let mut conflicts: Vec<_> = paths
        .into_iter()
        .filter(|(_, paths)| paths.len() > 1)
        .collect();
    conflicts.sort();
    if let Some(((egress, proxy), mut paths)) = conflicts.into_iter().next() {
        paths.sort();
        return Err(NetworkRefusal::WireGuardPathConflict {
            proxy,
            egress,
            paths,
        });
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum EgressBinding {
    System,
    Interface { name: String },
    SourceAddress { address: IpAddr },
}

// How an egress binding is stored, beside the value it binds to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EgressBindingKind {
    System,
    Interface,
    SourceAddress,
}

impl EgressBindingKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::Interface => "interface",
            Self::SourceAddress => "sourceAddress",
        }
    }

    // None for a stored word that names no kind.
    pub fn parse(stored: &str) -> Option<Self> {
        match stored {
            "system" => Some(Self::System),
            "interface" => Some(Self::Interface),
            "sourceAddress" => Some(Self::SourceAddress),
            _ => None,
        }
    }
}

// The largest byte count or rate the database can hold.
pub const MAX_STORED_BANDWIDTH: u64 = i64::MAX as u64;

// Uploads past an egress's soft cap fall to this rate unless it names its own.
pub const DEFAULT_UPLOAD_TRICKLE_BPS: u64 = 2_048;

// The global limits, one for the whole instance. `None` is no limit; `Some(0)`
// lets nothing through.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bandwidth {
    pub download_bps: Option<u64>,
    pub upload_bps: Option<u64>,
    // How the download limit is shared between usenet and torrents. It is
    // kept without a download limit, and does nothing until one is set.
    #[serde(default)]
    pub split: Option<crate::bandwidth::limits::BandwidthSplit>,
}

impl Bandwidth {
    pub fn validate(&self) -> Result<(), NetworkRefusal> {
        if [self.download_bps, self.upload_bps]
            .into_iter()
            .flatten()
            .any(|rate| rate > MAX_STORED_BANDWIDTH)
        {
            return Err(NetworkRefusal::BandwidthLimitTooLarge);
        }
        if let Some(split) = self.split {
            split
                .validate()
                .map_err(|_| NetworkRefusal::BandwidthSplitRange)?;
        }
        Ok(())
    }

    pub const fn limit(&self, direction: crate::bandwidth::limits::Direction) -> Option<u64> {
        match direction {
            crate::bandwidth::limits::Direction::Download => self.download_bps,
            crate::bandwidth::limits::Direction::Upload => self.upload_bps,
        }
    }
}

// What is out of bounds in an egress's quota.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EgressQuotaFault {
    LimitTooLarge,
    ResetTimeRange,
    MonthlyResetDayRange,
    SoftAboveHard,
}

impl EgressQuotaFault {
    pub const fn message(self) -> &'static str {
        match self {
            Self::LimitTooLarge => "egress quota limit exceeds database range",
            Self::ResetTimeRange => "egress quota reset time must be between 0 and 1439",
            Self::MonthlyResetDayRange => "egress quota monthly reset day must be between 1 and 31",
            Self::SoftAboveHard => "egress upload soft cap must not exceed its hard cap",
        }
    }
}

// The bytes an egress may carry in each period. A cap of `None` is no cap;
// `Some(0)` is a budget of nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EgressQuota {
    // Raw BODY bytes downloaded, counted across every server routed over
    // the egress. Reaching it stops downloads.
    pub download_bytes: Option<u64>,
    // Past it, uploads trickle.
    pub upload_soft_bytes: Option<u64>,
    pub upload_trickle_bps: u64,
    // Past it, uploads stop.
    pub upload_hard_bytes: Option<u64>,
    pub period: crate::servers::ServerDownloadQuotaPeriod,
    pub reset_time_minutes_local: u16,
    pub weekly_reset_weekday: crate::bandwidth::Weekday,
    pub monthly_reset_day: u8,
}

impl Default for EgressQuota {
    fn default() -> Self {
        Self {
            download_bytes: None,
            upload_soft_bytes: None,
            upload_trickle_bps: DEFAULT_UPLOAD_TRICKLE_BPS,
            upload_hard_bytes: None,
            period: crate::servers::ServerDownloadQuotaPeriod::OneTime,
            reset_time_minutes_local: 0,
            weekly_reset_weekday: crate::bandwidth::Weekday::Mon,
            monthly_reset_day: 1,
        }
    }
}

impl EgressQuota {
    pub fn calendar(&self) -> crate::bandwidth::service::QuotaCalendar {
        crate::bandwidth::service::QuotaCalendar {
            period: self.period,
            reset_time_minutes_local: self.reset_time_minutes_local,
            weekly_reset_weekday: self.weekly_reset_weekday,
            monthly_reset_day: self.monthly_reset_day,
        }
    }

    // Whether either direction is capped, so usage has a period to count in.
    pub fn is_set(&self) -> bool {
        self.download_bytes.is_some()
            || self.upload_soft_bytes.is_some()
            || self.upload_hard_bytes.is_some()
    }

    // Where `used` bytes put `direction`.
    pub fn state(
        &self,
        direction: crate::bandwidth::limits::Direction,
        used: u64,
    ) -> crate::bandwidth::QuotaState {
        match direction {
            crate::bandwidth::limits::Direction::Download => {
                crate::bandwidth::QuotaState::of(used, None, self.download_bytes)
            }
            crate::bandwidth::limits::Direction::Upload => crate::bandwidth::QuotaState::of(
                used,
                self.upload_soft_bytes,
                self.upload_hard_bytes,
            ),
        }
    }

    // The trickle rate `direction` falls to past its soft cap.
    pub const fn trickle_bps(&self, direction: crate::bandwidth::limits::Direction) -> u64 {
        match direction {
            crate::bandwidth::limits::Direction::Download => 0,
            crate::bandwidth::limits::Direction::Upload => self.upload_trickle_bps,
        }
    }

    // The first bound this quota breaks.
    pub fn fault(&self) -> Option<EgressQuotaFault> {
        if [
            self.download_bytes,
            self.upload_soft_bytes,
            self.upload_hard_bytes,
            Some(self.upload_trickle_bps),
        ]
        .into_iter()
        .flatten()
        .any(|bytes| bytes > MAX_STORED_BANDWIDTH)
        {
            return Some(EgressQuotaFault::LimitTooLarge);
        }
        if let (Some(soft), Some(hard)) = (self.upload_soft_bytes, self.upload_hard_bytes)
            && soft > hard
        {
            return Some(EgressQuotaFault::SoftAboveHard);
        }
        if self.reset_time_minutes_local >= 24 * 60 {
            return Some(EgressQuotaFault::ResetTimeRange);
        }
        if !(1..=31).contains(&self.monthly_reset_day) {
            return Some(EgressQuotaFault::MonthlyResetDayRange);
        }
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EgressInterface {
    pub id: u32,
    pub name: String,
    pub binding: EgressBinding,
    pub enabled: bool,
    pub download_bps: Option<u64>,
    pub upload_bps: Option<u64>,
    #[serde(default)]
    pub quota: EgressQuota,
}

impl EgressInterface {
    pub fn system() -> Self {
        Self {
            id: SYSTEM_EGRESS_ID,
            name: "System".into(),
            binding: EgressBinding::System,
            enabled: true,
            download_bps: None,
            upload_bps: None,
            quota: EgressQuota::default(),
        }
    }

    // The egress's own cap on `direction`.
    pub const fn cap(&self, direction: crate::bandwidth::limits::Direction) -> Option<u64> {
        match direction {
            crate::bandwidth::limits::Direction::Download => self.download_bps,
            crate::bandwidth::limits::Direction::Upload => self.upload_bps,
        }
    }

    pub fn validate(&self) -> Result<(), NetworkRefusal> {
        if self.name.trim().is_empty() || self.name.chars().count() > 128 {
            return Err(NetworkRefusal::EgressNameLength);
        }
        if [self.download_bps, self.upload_bps]
            .into_iter()
            .flatten()
            .any(|rate| rate > MAX_STORED_BANDWIDTH)
        {
            return Err(NetworkRefusal::EgressSpeedLimitTooLarge);
        }
        if let Some(fault) = self.quota.fault() {
            return Err(NetworkRefusal::EgressQuota(fault));
        }
        if self.id == SYSTEM_EGRESS_ID {
            if self.binding != EgressBinding::System || self.name != "System" || !self.enabled {
                return Err(NetworkRefusal::EgressSystemImmutable);
            }
        } else if self.binding == EgressBinding::System {
            return Err(NetworkRefusal::EgressSystemBindingReserved);
        }
        match &self.binding {
            EgressBinding::Interface { name } if name.is_empty() || name.contains('\0') => {
                Err(NetworkRefusal::EgressInterfaceNameInvalid)
            }
            EgressBinding::SourceAddress { address }
                if address.is_unspecified() || address.is_multicast() =>
            {
                Err(NetworkRefusal::EgressSourceAddressNotUnicast)
            }
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Failover {
    #[default]
    Redistribute,
    Hold,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Rung {
    Proxy { id: u32 },
    Pool { id: u32 },
    Chain { ids: Vec<u32> },
}

impl Rung {
    fn names_proxy(&self, id: u32) -> bool {
        match self {
            Self::Proxy { id: named } => *named == id,
            Self::Chain { ids } => ids.contains(&id),
            Self::Pool { .. } => false,
        }
    }

    fn names_pool(&self, pools: &HashSet<u32>) -> bool {
        match self {
            Self::Pool { id } => pools.contains(id),
            Self::Proxy { .. } | Self::Chain { .. } => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LegPath {
    Direct,
    Ladder {
        rungs: Vec<Rung>,
        #[serde(rename = "directFallback")]
        direct_fallback: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteLeg {
    pub egress_id: u32,
    pub weight: u8,
    pub path: LegPath,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Route {
    pub legs: Vec<RouteLeg>,
    #[serde(default)]
    pub failover: Failover,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyPool {
    pub id: u32,
    pub name: String,
    pub kind: ProxyKind,
    pub member_ids: Vec<u32>,
    pub enabled: bool,
}

impl ProxyPool {
    pub fn validate(&self, profiles: &HashMap<u32, ProxyProfile>) -> Result<(), NetworkRefusal> {
        if self.name.trim().is_empty() || self.name.chars().count() > 128 {
            return Err(NetworkRefusal::PoolNameLength);
        }
        // A pool may be saved empty and filled later; only a route needs a member.
        if self.member_ids.len() > 16 {
            return Err(NetworkRefusal::PoolMemberCount);
        }
        let mut seen = HashSet::new();
        for id in &self.member_ids {
            if !seen.insert(id) {
                return Err(NetworkRefusal::PoolProxyRepeated);
            }
            let profile = profiles.get(id).ok_or(NetworkRefusal::PoolProxyMissing)?;
            if profile.kind != self.kind {
                return Err(NetworkRefusal::PoolMemberKindMismatch);
            }
        }
        Ok(())
    }
}

// What deleting a proxy does about the routes and pools that still use it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyRemoval {
    // The delete is refused, and names all of them.
    Refused,
    // This proxy takes its place in each.
    Replaced(u32),
    // It is taken out of each. The delete is refused where that would leave a
    // route with no proxy: a route goes direct only when a save says so.
    TakenOut,
}

impl ProxyPool {
    // Puts proxy `with` where `id` is, or only takes `id` out. A proxy that
    // is a member already keeps its place.
    pub fn swap_proxy(&mut self, id: u32, with: Option<u32>) {
        let with = with.filter(|with| !self.member_ids.contains(with));
        self.member_ids = self
            .member_ids
            .iter()
            .filter_map(|&member| if member == id { with } else { Some(member) })
            .collect();
    }
}

impl Route {
    // Whether a rung or a chain names proxy `id`, or a rung one of `pools`.
    pub fn names_any(&self, id: u32, pools: &HashSet<u32>) -> bool {
        self.legs.iter().any(|leg| match &leg.path {
            LegPath::Direct => false,
            LegPath::Ladder { rungs, .. } => rungs
                .iter()
                .any(|rung| rung.names_proxy(id) || rung.names_pool(pools)),
        })
    }

    // Puts proxy `with` on every rung and chain hop `id` is on. A ladder that
    // has `with` on a rung of its own already loses the rung `id` was on.
    // Whether the direct fallback is allowed stays as saved.
    pub fn replace_proxy(&mut self, id: u32, with: u32) {
        for leg in &mut self.legs {
            let LegPath::Ladder { rungs, .. } = &mut leg.path else {
                continue;
            };
            let listed = rungs.contains(&Rung::Proxy { id: with });
            rungs.retain(|rung| !(listed && *rung == Rung::Proxy { id }));
            for rung in rungs {
                match rung {
                    Rung::Proxy { id: named } if *named == id => *named = with,
                    Rung::Chain { ids } => {
                        for hop in ids.iter_mut().filter(|hop| **hop == id) {
                            *hop = with;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    // Takes out every rung that names proxy `id`, a chain through it whole:
    // a chain short of a hop is not the path that was saved. A rung of one of
    // `emptied`, the pools that held no other proxy, goes as well. False, and
    // nothing to save, when that leaves a ladder with no rung.
    pub fn take_out_proxy(&mut self, id: u32, emptied: &HashSet<u32>) -> bool {
        self.legs.iter_mut().all(|leg| {
            let LegPath::Ladder { rungs, .. } = &mut leg.path else {
                return true;
            };
            let before = rungs.len();
            rungs.retain(|rung| !rung.names_proxy(id) && !rung.names_pool(emptied));
            rungs.len() == before || !rungs.is_empty()
        })
    }

    // Old rows, including v1 restores, keep their exact direct-fallback policy.
    pub fn from_legacy(policy: &RoutingPolicy) -> Self {
        let path = if policy.proxy_ids.is_empty() && policy.allow_direct {
            LegPath::Direct
        } else {
            LegPath::Ladder {
                rungs: policy
                    .proxy_ids
                    .iter()
                    .map(|&id| Rung::Proxy { id })
                    .collect(),
                direct_fallback: policy.allow_direct,
            }
        };
        Self {
            legs: vec![RouteLeg {
                egress_id: SYSTEM_EGRESS_ID,
                weight: 100,
                path,
            }],
            failover: Failover::Redistribute,
        }
    }

    // Legacy writes may only round-trip routes without dropping path information.
    pub fn legacy_policy(&self) -> Option<RoutingPolicy> {
        let [leg] = self.legs.as_slice() else {
            return None;
        };
        if leg.egress_id != SYSTEM_EGRESS_ID || leg.weight != 100 {
            return None;
        }
        match &leg.path {
            LegPath::Direct => Some(RoutingPolicy::default()),
            LegPath::Ladder {
                rungs,
                direct_fallback,
            } => Some(RoutingPolicy {
                proxy_ids: rungs
                    .iter()
                    .map(|rung| match rung {
                        Rung::Proxy { id } => Some(*id),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?,
                allow_direct: *direct_fallback,
                ..Default::default()
            }),
        }
    }

    pub fn validate_shape(&self) -> Result<(), NetworkRefusal> {
        if !(1..=MAX_ROUTE_LEGS).contains(&self.legs.len()) {
            return Err(NetworkRefusal::RouteLegCount);
        }
        if self.legs.iter().any(|leg| !(1..=100).contains(&leg.weight)) {
            return Err(NetworkRefusal::RouteLegWeightRange);
        }
        if self
            .legs
            .iter()
            .map(|leg| u16::from(leg.weight))
            .sum::<u16>()
            != 100
        {
            return Err(NetworkRefusal::RouteLegWeightSum);
        }
        for leg in &self.legs {
            if let LegPath::Ladder { rungs, .. } = &leg.path {
                if !(1..=MAX_LADDER_RUNGS).contains(&rungs.len()) {
                    return Err(NetworkRefusal::RouteLadderRungCount);
                }
                for rung in rungs {
                    if let Rung::Chain { ids } = rung
                        && !(2..=3).contains(&ids.len())
                    {
                        return Err(NetworkRefusal::RouteChainLength);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn validate_references(
        &self,
        egresses: &HashMap<u32, EgressInterface>,
        profiles: &HashMap<u32, ProxyProfile>,
        pools: &HashMap<u32, ProxyPool>,
    ) -> Result<(), NetworkRefusal> {
        self.validate_shape()?;
        for leg in &self.legs {
            let egress = egresses
                .get(&leg.egress_id)
                .ok_or(NetworkRefusal::RouteEgressMissing)?;
            if !egress.enabled {
                return Err(NetworkRefusal::RouteEgressDisabled);
            }
            let LegPath::Ladder { rungs, .. } = &leg.path else {
                continue;
            };
            let mut seen = HashSet::new();
            for rung in rungs {
                let ids = match rung {
                    Rung::Proxy { id } => std::slice::from_ref(id),
                    Rung::Pool { id } => {
                        let pool = pools.get(id).ok_or(NetworkRefusal::RoutePoolMissing)?;
                        pool.validate(profiles)?;
                        if pool.member_ids.is_empty() {
                            return Err(NetworkRefusal::RoutePoolEmpty);
                        }
                        &pool.member_ids
                    }
                    Rung::Chain { ids } => ids,
                };
                for (position, id) in ids.iter().enumerate() {
                    let profile = profiles.get(id).ok_or(NetworkRefusal::RouteProxyMissing)?;
                    if !seen.insert(id) {
                        return Err(NetworkRefusal::RouteProxyRepeated);
                    }
                    // An I2P router carries nothing on: its leg ends the chain.
                    if matches!(rung, Rung::Chain { .. })
                        && profile.kind == ProxyKind::I2p
                        && position + 1 != ids.len()
                    {
                        return Err(NetworkRefusal::RouteI2pLastHop);
                    }
                    // A WireGuard hop may sit above another WireGuard hop.
                    // Above anything else, and HTTP/3 above anything, the
                    // chain is refused.
                    let carried = position > 0
                        && profile.kind == ProxyKind::WireGuard
                        && profiles
                            .get(&ids[position - 1])
                            .is_some_and(|beneath| beneath.kind == ProxyKind::WireGuard);
                    if matches!(rung, Rung::Chain { .. })
                        && position > 0
                        && matches!(profile.kind, ProxyKind::WireGuard | ProxyKind::Http3Connect)
                        && !carried
                    {
                        return Err(NetworkRefusal::RouteChainTransport);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn validate_allocation(&self) -> Result<(), NetworkRefusal> {
        if self
            .legacy_policy()
            .is_some_and(|p| p.proxy_ids.is_empty() && !p.allow_direct)
        {
            return Ok(());
        }
        self.validate_shape()
    }

    // Integer largest-remainder allocation; position breaks all ties.
    // HOLD parks a down leg's original allocation, including its rounding share.
    pub fn targets(&self, cap: u16, healthy: &[bool]) -> Result<Vec<u16>, AllocationError> {
        self.validate_allocation()?;
        if healthy.len() != self.legs.len() {
            return Err(AllocationError::HealthCount);
        }
        let eligible = |i: usize| self.failover == Failover::Hold || healthy[i];
        let denominator: u32 = self
            .legs
            .iter()
            .enumerate()
            .filter(|(i, _)| eligible(*i))
            .map(|(_, leg)| u32::from(leg.weight))
            .sum();
        let mut targets = vec![0; self.legs.len()];
        if denominator == 0 {
            return Ok(targets);
        }
        let mut remainders = Vec::with_capacity(self.legs.len());
        for (i, leg) in self.legs.iter().enumerate().filter(|(i, _)| eligible(*i)) {
            let product = u32::from(cap) * u32::from(leg.weight);
            targets[i] = (product / denominator) as u16;
            remainders.push((i, product % denominator));
        }
        remainders.sort_by_key(|&(i, remainder)| (std::cmp::Reverse(remainder), i));
        let assigned: u16 = targets.iter().sum();
        for &(i, _) in remainders.iter().take(usize::from(cap - assigned)) {
            targets[i] += 1;
        }
        for (i, target) in targets.iter_mut().enumerate() {
            if !healthy[i] {
                *target = 0;
            }
        }
        Ok(targets)
    }
}

#[cfg(test)]
#[path = "network_tests.rs"]
mod tests;
