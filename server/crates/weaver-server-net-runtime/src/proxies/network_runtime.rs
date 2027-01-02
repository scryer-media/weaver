// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#[path = "network_embedded.rs"]
mod embedded;
pub use embedded::{I2pRouteMismatch, I2pSettingsRefusal};
#[cfg(feature = "test-support")]
pub mod i2p_fixture {
    pub use weaver_i2p_router::{
        RouterStore, SourceId, UnixSeconds,
        driver::{IssueReason, Reason, State},
    };
}
#[path = "network_router.rs"]
pub mod router;

use crate::proxies::ProxiesDnsPersistenceQueries;
use crate::proxies::ProxiesNetworkPersistenceQueries;
use crate::proxies::ProxiesPersistenceQueries;
use crate::servers::queries::ServersQueries;
use crate::settings::service::POSTING_ENABLED_KEY;
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use weaver_nntp::route_dialer::{AddressPlanned, RouteDialer};
use weaver_server_base::runtime::hardware_profile::{I2pAllowance, I2pMemory};
use weaver_server_settings::settings::model::PostingConfig;
use weaver_server_settings::settings::queries::SettingsQueries;
use weaver_tunnel::endpoint_names::EndpointNames;
use weaver_tunnel::{
    Http3TunnelProvider, SshTunnelProvider, TunnelProvider, WireGuardTunnelProvider,
    egress::SocketEgress,
    i2p::{I2pSessionOptions, I2pTunnelProvider, SamBridge, TunnelShape},
    pipe::{
        DialError, DialPath, Dialed, Dialer, DnsChoice, Egress, Fallback, InnerTransport, Names,
        NamesRefused, NamesSlot, Naming, Revocable, SessionHop, SessionSockets, SocketBudget,
        Target, TransportHop,
    },
    transport::{TransportKind, TransportProxy},
};

use super::*;
use crate::database::NetDb;

// A diagnostic switch for a development instance. With it set to a folder,
// each WireGuard proxy writes the headers of the packets inside its tunnel to
// `tunnel-<proxy id>.pcap` there, replacing the file each time the tunnel
// comes up. The file holds no TCP payload, so no tracker passkey, and it does
// hold the address of every peer and server the tunnel reaches. Nothing is
// written unless the operator sets it.
const TUNNEL_CAPTURE_DIR_ENV: &str = "WEAVER_DEV_TUNNEL_CAPTURE_DIR";

fn tunnel_capture_path(dir: Option<&std::ffi::OsStr>, proxy: u32) -> Option<std::path::PathBuf> {
    let dir = dir.filter(|dir| !dir.is_empty())?;
    Some(std::path::Path::new(dir).join(format!("tunnel-{proxy}.pcap")))
}

#[path = "network_fetch.rs"]
pub mod fetch;
pub use fetch::FetchAttempt;
pub(crate) use fetch::OpenFault;
#[path = "network_draft.rs"]
pub mod draft;
pub use draft::DraftNetworkRoute;
#[path = "network_torrent.rs"]
pub mod torrent;
pub use torrent::{
    EgressLimitChanges, LegTenancy, LegTenant, SessionOpening, SessionTraffic, TorrentLeg, pool_of,
};
#[cfg(any(test, feature = "test-support"))]
pub use torrent::{TorrentProvider, member_names};
#[path = "network_browsing.rs"]
pub mod browsing;
pub use browsing::{BrowsingBindFault, BrowsingListener, BrowsingUnrouted, I2pBrowsingState};
#[path = "network_test_via.rs"]
pub mod test_via;
pub use test_via::{
    DnsProbed, DnsServerProbe, DnsServerTest, HostResolution, LookupError, LookupFailure,
    MAX_TEST_PATHS, PathTest, ProbeLeg, ResolvedBy, TestSubject, TorrentProbe, TrustOutcome,
};

// How long a listed DNS server is given to accept a connection. The lookup
// as a whole stays inside the dial or resolve that asked for it.
const DNS_SERVER_DIAL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct Configuration {
    pub consumers: HashSet<Consumer>,
    pub consumer_labels: Vec<(Consumer, String, u16)>,
    pub egresses: HashMap<u32, EgressInterface>,
    pub profiles: HashMap<u32, ProxyProfile>,
    pub pools: HashMap<u32, ProxyPool>,
    pub policies: HashMap<Consumer, RoutingPolicy>,
    // The saved routes no consumer owns. Nothing dials one, but its paths
    // still count where every saved route's do.
    pub ownerless: Vec<RoutingPolicy>,
    pub warnings: HashMap<(Consumer, usize), LegWarnings>,
    // Preserve unrelated DNS and egress warnings when the socket allowance changes.
    before_budget: HashMap<(Consumer, usize), Option<LegWarnings>>,
    webrtc_ports: bool,
    // How the routes share each WireGuard session's bytes.
    pub socket_ledger: HashMap<SessionPath, TunnelSockets>,
    // The saved DNS server lists and profiles.
    pub dns: Arc<StoredDns>,
}
impl Configuration {
    fn load(db: &NetDb) -> Result<Self, ReloadError> {
        let saved = db.list_proxy_routes()?;
        if !saved.ownerless.is_empty() {
            tracing::warn!(
                routes = saved.ownerless.len(),
                "saved routes name no known consumer; none of them is dialled"
            );
        }
        let mut configuration = Self {
            warnings: HashMap::new(),
            before_budget: HashMap::new(),
            webrtc_ports: false,
            socket_ledger: HashMap::new(),
            consumer_labels: ProxyRuntime::consumer_labels(db)?,
            consumers: ProxyRuntime::load_consumers(db)?,
            egresses: db
                .list_egress_interfaces()?
                .into_iter()
                .map(|e| (e.id, e))
                .collect(),
            profiles: db
                .list_proxy_profiles()?
                .into_iter()
                .map(|p| (p.id, p))
                .collect(),
            pools: db
                .list_proxy_pools()?
                .into_iter()
                .map(|p| (p.id, p))
                .collect(),
            policies: saved.routes.into_iter().collect(),
            ownerless: saved.ownerless,
            dns: Arc::new(db.load_dns()?),
        };
        configuration.route_browsing(browsing::wanted(db)?);
        let servers: Vec<_> = db
            .list_servers()?
            .into_iter()
            .filter(|server| server.active)
            .collect();
        let connections: HashMap<u32, u16> = servers
            .iter()
            .map(|server| (server.id, server.connections))
            .collect();
        // A posting route charges its tunnel only while it can post: posting
        // is on and its server allows it. Off, it holds no socket.
        let posting_enabled = PostingConfig::saved(
            SettingsQueries::get_setting(&**db, POSTING_ENABLED_KEY)?
                .and_then(|value| value.parse::<bool>().ok())
                .unwrap_or(false),
        )
        .enabled;
        let posting: HashSet<u32> = servers
            .iter()
            .filter(|server| posting_enabled && server.posting_allowed)
            .map(|server| server.id)
            .collect();
        configuration.socket_ledger =
            configuration.ledger_where(&connections, |id| posting.contains(&id));
        let mut missing = Vec::new();
        for (consumer, policy) in &configuration.policies {
            // A route whose DNS profile cannot be used resolves nothing, and
            // each of its legs says why.
            let dns = match configuration.dns_choice(policy.dns_profile()) {
                DnsChoice::Refused(reason) => Some(reason),
                _ => None,
            };
            for (position, leg) in policy.legs.iter().enumerate() {
                if !configuration.egresses.contains_key(&leg.egress_id) {
                    missing.push((
                        (*consumer, position),
                        LegWarning::RestoredEgressMissing(leg.egress_id),
                    ));
                }
                if let Some(reason) = &dns {
                    missing.push((
                        (*consumer, position),
                        LegWarning::DnsUnusable(reason.clone()),
                    ));
                }
            }
        }
        for (slot, warning) in missing {
            configuration.warn(slot, warning);
        }
        configuration.warn_over_budget();
        Ok(configuration)
    }
    // Every saved route, those no consumer owns after the rest.
    fn saved_policies(&self) -> impl Iterator<Item = &RoutingPolicy> {
        self.policies.values().chain(&self.ownerless)
    }
    // Profile `id`, refused as a route's save refuses it unless a route may
    // name by it.
    pub(super) fn route_profile(&self, id: u32) -> Result<super::DnsProfile, NetworkRefusal> {
        let profile = self
            .dns
            .profile(id)
            .ok_or(NetworkRefusal::DnsProfileNotFound)?;
        profile.select_as(super::DnsProfileKind::Route)?;
        Ok(profile)
    }
    // The DNS profile `consumer`'s route names.
    fn dns_profile_of(&self, consumer: Consumer) -> u32 {
        self.policies
            .get(&consumer)
            .map_or(super::SYSTEM_DNS_PROFILE_ID, RoutingPolicy::dns_profile)
    }
    // The DNS profile a torrent leg on egress `egress_id` and `path` names
    // its session's own lookups by: that of the first torrent route with an
    // exit on it by consumer key, System when none stored is on it.
    fn torrent_leg_profile(&self, egress_id: u32, path: &LegPath) -> u32 {
        self.policies
            .iter()
            .filter(|(consumer, _)| matches!(consumer, Consumer::Torrent(_)))
            .filter(|(consumer, policy)| {
                consumer
                    .exits(&policy.route())
                    .legs
                    .iter()
                    .any(|leg| leg.egress_id == egress_id && leg.path == *path)
            })
            .min_by_key(|(consumer, _)| consumer.key())
            .map_or(super::SYSTEM_DNS_PROFILE_ID, |(_, policy)| {
                policy.dns_profile()
            })
    }
    // Who answers the names a route on DNS profile `id` dials. A profile
    // that is gone, or whose server list cannot be read, answers nothing.
    fn dns_choice(&self, id: u32) -> DnsChoice {
        self.dns
            .choice(id)
            .unwrap_or_else(|| DnsChoice::Refused(NamesRefused::ProfileMissing(id)))
    }
    // Hand route health the routes of every consumer that still exists.
    fn configure_health(&self, health: &RouteHealth) {
        health.configure(
            &self.egresses,
            &self.profiles,
            &self.pools,
            self.policies
                .iter()
                .filter(|(consumer, _)| self.consumers.contains(consumer))
                .map(|(_, policy)| policy.route()),
        );
    }
    // Add `warning` to the leg's, after any it already carries.
    fn warn(&mut self, slot: (Consumer, usize), warning: LegWarning) {
        match self.warnings.entry(slot) {
            Entry::Occupied(mut held) => held.get_mut().add(warning),
            Entry::Vacant(none) => {
                none.insert(warning.into());
            }
        }
    }
    // The WireGuard sessions under each leg of a ladder, in order within it.
    fn leg_sessions(&self) -> Vec<((Consumer, usize), SessionPath)> {
        let mut sessions = Vec::new();
        for (consumer, policy) in &self.policies {
            for (position, leg) in policy.route().legs.iter().enumerate() {
                let LegPath::Ladder { rungs, .. } = &leg.path else {
                    continue;
                };
                let mut paths: Vec<SessionPath> = rungs
                    .iter()
                    .flat_map(|rung| rung_carriers(rung, &self.profiles, &self.pools))
                    .map(|path| (leg.egress_id, path))
                    .collect();
                paths.sort();
                paths.dedup();
                sessions.extend(paths.into_iter().map(|path| ((*consumer, position), path)));
            }
        }
        sessions
    }
    // A leg over a tunnel its usenet servers ask more of than it holds, as
    // a hardware profile with larger usenet buffers or a torrent route added
    // to a full tunnel leaves one, says so with the totals and what usenet
    // is held to.
    pub fn warn_over_budget(&mut self) {
        for (slot, prior) in self.before_budget.drain() {
            match prior {
                Some(warnings) => {
                    self.warnings.insert(slot, warnings);
                }
                None => {
                    self.warnings.remove(&slot);
                }
            }
        }
        let mut over = Vec::new();
        for (slot, path) in self.leg_sessions() {
            let Some(tunnel) = self.socket_ledger.get(&path).filter(|t| t.over_budget()) else {
                continue;
            };
            over.push((slot, LegWarning::OverBudget(tunnel.over_budget_warning())));
        }
        for (slot, warning) in over {
            self.before_budget
                .entry(slot)
                .or_insert_with(|| self.warnings.get(&slot).cloned());
            self.warn(slot, warning);
        }
    }

    fn set_webrtc_ports(&mut self, enabled: bool) {
        if self.webrtc_ports != enabled {
            self.webrtc_ports = enabled;
            for tunnel in self.socket_ledger.values_mut() {
                tunnel.webrtc = enabled;
            }
            self.warn_over_budget();
        }
    }
    pub fn ledger(&self, connections: &HashMap<u32, u16>) -> HashMap<SessionPath, TunnelSockets> {
        self.ledger_where(connections, |_| true)
    }
    // The ledger with server `id`'s posting route charged only where
    // `posts(id)` holds.
    fn ledger_where(
        &self,
        connections: &HashMap<u32, u16>,
        posts: impl Fn(u32) -> bool,
    ) -> HashMap<SessionPath, TunnelSockets> {
        let routes: Vec<_> = self
            .policies
            .iter()
            .map(|(consumer, policy)| (*consumer, policy.route()))
            .filter(|(consumer, _)| match consumer {
                Consumer::Post(id) => posts(*id),
                _ => true,
            })
            .collect();
        let mut ledger = socket_ledger(&routes, &self.profiles, &self.pools, connections);
        for tunnel in ledger.values_mut() {
            tunnel.webrtc = self.webrtc_ports;
        }
        ledger
    }
    // The bytes a WireGuard session holds its sockets to. A session no
    // route counts on, such as one a probe opens, keeps the reserve and
    // divides the rest by the split.
    fn socket_budget(&self, path: &SessionPath) -> SocketBudget {
        self.socket_ledger
            .get(path)
            .cloned()
            .unwrap_or_else(|| {
                let proxy = path.1.last().copied().unwrap_or_default();
                TunnelSockets::new(path.0, proxy, tunnel_mtu(&self.profiles, proxy))
            })
            .budget()
    }
    // The torrent sessions over each WireGuard session, by their route keys:
    // those of every torrent leg whose rungs carry it, keyed as
    // `torrents::sessions::leg_key` and `member_key` key them.
    fn torrent_routes(&self) -> HashMap<SessionPath, Vec<TorrentRouteKey>> {
        let mut routes: HashMap<SessionPath, Vec<TorrentRouteKey>> = HashMap::new();
        for (consumer, policy) in &self.policies {
            if !matches!(consumer, Consumer::Torrent(_)) {
                continue;
            }
            // A session runs on each exit of the route.
            for leg in &consumer.exits(&policy.route()).legs {
                let LegPath::Ladder { rungs, .. } = &leg.path else {
                    continue;
                };
                let (egress, binding) = self
                    .egresses
                    .get(&leg.egress_id)
                    .map_or((leg.egress_id, EgressBinding::System), |egress| {
                        (egress.id, egress.binding.clone())
                    });
                for rung in rungs {
                    let pooled = matches!(rung, Rung::Pool { .. });
                    for path in rung_carriers(rung, &self.profiles, &self.pools) {
                        let route = if pooled {
                            let member = *path.last().expect("a session has a proxy");
                            TorrentRouteKey::member(egress, &binding, member)
                        } else {
                            TorrentRouteKey::of(egress, &binding, &leg.path)
                        };
                        let held = routes.entry((leg.egress_id, path)).or_default();
                        if !held.contains(&route) {
                            held.push(route);
                        }
                    }
                }
            }
        }
        routes
    }
    // The health a leg's egress contributes before any dial evidence. A
    // missing egress is Down under the warning recorded for that leg, so
    // the flow names which egress vanished instead of a generic removal.
    //
    // An egress whose download quota is used up is Down too, so routes move
    // their connections to the legs that can still download.
    fn egress_health(
        &self,
        consumer: Consumer,
        position: usize,
        egress_id: u32,
        snapshot: &InterfaceSnapshot,
        quota_blocked: &HashSet<u32>,
    ) -> EgressHealth {
        match self.egresses.get(&egress_id) {
            Some(egress) => match snapshot.health(egress, None) {
                EgressHealth::Down(reason) => EgressHealth::Down(reason),
                _ if quota_blocked.contains(&egress_id) => {
                    EgressHealth::Down(LegDown::QuotaReached)
                }
                health => health,
            },
            None => EgressHealth::Down(self.missing_egress(consumer, position, egress_id)),
        }
    }
    // The slot of the saved leg that live leg `position` of `consumer`'s
    // route runs: its own, but a torrent route's every exit runs its one
    // saved leg.
    fn saved_slot(consumer: Consumer, position: usize) -> (Consumer, usize) {
        let position = match consumer {
            Consumer::Torrent(_) => 0,
            Consumer::Server(_)
            | Consumer::Post(_)
            | Consumer::Rss(_)
            | Consumer::Outbound
            | Consumer::SignIn
            | Consumer::CrossSeedSearch
            | Consumer::I2pBrowsing
            | Consumer::Share(_)
            | Consumer::ShareDiscovery => position,
        };
        (consumer, position)
    }
    // The warnings of the saved leg live leg `position` of `consumer`'s
    // route runs.
    fn leg_warning(&self, consumer: Consumer, position: usize) -> Option<&LegWarnings> {
        self.warnings.get(&Self::saved_slot(consumer, position))
    }
    fn missing_egress(&self, consumer: Consumer, position: usize, egress_id: u32) -> LegDown {
        LegDown::EgressMissing {
            egress_id,
            warning: self.leg_warning(consumer, position).cloned(),
        }
    }
}

// A leg of a configured route whose consumer has not asked for a dialer,
// such as an inactive server. It carries no connections, but the route the
// operator configured and the health of its egress are still facts the
// flow reports.
pub struct DormantLeg {
    pub consumer: Consumer,
    pub position: usize,
    pub definition: RouteLeg,
    pub health: LegHealthState,
}

#[derive(Clone)]
pub struct LiveLeg {
    pub definition: RouteLeg,
    pub warning: Option<LegWarnings>,
    pub stage: Arc<Revocable>,
    pub address_plan: Option<Arc<AddressPlanned>>,
    ladder: Option<Arc<Fallback>>,
    signature: LegSignature,
}
// What a leg was built of. Two legs of one signature dial alike.
#[derive(Clone, PartialEq, Eq, Hash)]
enum LegSignature {
    MissingEgress(u32),
    Built {
        egress_id: u32,
        binding: SocketEgress,
        path: LegPath,
        // Each proxy it names, with the revision saved of it.
        proxies: Vec<(u32, Option<u64>)>,
        // Each pool it names, and whether it is enabled.
        pools: Vec<(u32, bool)>,
        // The built-in I2P router's epoch, for a leg that dials through it.
        built_in: Option<u64>,
    },
}

impl LiveLeg {
    // Ride `other`'s stage, which dials the same leg.
    fn share(&mut self, other: &LiveLeg) {
        self.stage = other.stage.clone();
        self.address_plan = other.address_plan.clone();
        self.ladder = other.ladder.clone();
    }
    pub fn rung_states(&self) -> Vec<weaver_tunnel::pipe::RungState> {
        self.ladder
            .as_ref()
            .map_or_else(Vec::new, |ladder| ladder.rung_states())
    }
    // For each rung, the first proxy hop on it known to be failing.
    pub fn failing_hops(&self) -> Vec<Option<weaver_tunnel::pipe::FailingHop>> {
        self.ladder
            .as_ref()
            .map_or_else(Vec::new, |ladder| ladder.failing_hops())
    }
}
pub struct LiveNetworkRoute {
    pub consumer: Consumer,
    pub weighted: Arc<Weighted>,
    pub legs: RwLock<Vec<LiveLeg>>,
    cap: std::sync::atomic::AtomicU16,
    timeout: Duration,
}

type StagedPoolMembers = HashMap<PoolKey, Vec<(u32, Arc<dyn Dialer>)>>;
/// Whose streams an I2P session carries. Each has a destination of its own,
/// so a site cannot tie what one tenant asks of it to another's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SessionTenant {
    /// Torrent peers and trackers.
    Torrents,
    /// Feeds and searches, which share one between themselves.
    Fetch,
    /// The browsing proxy.
    Browsing,
}

impl SessionTenant {
    /// The tenant `consumer`'s streams belong to.
    pub fn of(consumer: Consumer) -> Self {
        match consumer {
            Consumer::I2pBrowsing => Self::Browsing,
            Consumer::Rss(_) | Consumer::CrossSeedSearch => Self::Fetch,
            Consumer::Torrent(_)
            | Consumer::Server(_)
            | Consumer::Post(_)
            | Consumer::Outbound
            | Consumer::SignIn
            | Consumer::Share(_)
            | Consumer::ShareDiscovery => Self::Torrents,
        }
    }
    // The tenant a session on a proxy of `kind` is kept by: only an I2P
    // session has a destination to keep apart, so every other is shared.
    fn on(self, kind: ProxyKind) -> Self {
        match kind {
            ProxyKind::I2p => self,
            ProxyKind::Socks5
            | ProxyKind::HttpConnect
            | ProxyKind::Ssh
            | ProxyKind::WireGuard
            | ProxyKind::Http3Connect => Self::Torrents,
        }
    }
}

// What one hop's session is kept by: the egress and the proxies it is built
// on, each with its revision. Two hops with equal keys share a session.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SessionKey {
    pub egress: u32,
    pub binding: SocketEgress,
    // The hop's own proxy last. A proxy with no saved profile has no revision.
    pub proxies: Vec<(u32, Option<u64>)>,
    // The run of the built-in router the session belongs to, when the hop is
    // that router's.
    pub built_in_epoch: Option<u64>,
    // Whose streams it carries, when the hop is an I2P router's.
    pub tenant: SessionTenant,
}
// A WireGuard session's path, its bytes, and the task that answers its
// asks to give bytes back, ended with the entry.
pub(super) type SessionSocketMap =
    Arc<Mutex<HashMap<SessionKey, (SessionPath, Arc<SessionSockets>, GiveBackTask)>>>;
// What a running pool is kept by. Its members are sessions, so an I2P pool
// runs once for each tenant that dials it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PoolKey {
    pub pool: u32,
    pub egress: u32,
    pub tenant: SessionTenant,
}

impl PoolKey {
    pub fn torrents(pool: u32, egress: u32) -> Self {
        Self {
            pool,
            egress,
            tenant: SessionTenant::Torrents,
        }
    }
    // The pool `pool` on `egress` that `tenant` dials.
    fn of(config: &Configuration, pool: u32, egress: u32, tenant: SessionTenant) -> Self {
        Self {
            pool,
            egress,
            tenant: config
                .pools
                .get(&pool)
                .map_or(SessionTenant::Torrents, |saved| tenant.on(saved.kind)),
        }
    }
}
pub(super) type RunningPools = Arc<Mutex<HashMap<PoolKey, Arc<PoolStage>>>>;

// Who dials with a slot of names.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum NamesOwner {
    // A route's own legs, and a torrent route's own lookups.
    Route(Consumer),
    // A torrent leg, by its path.
    TorrentLeg(LegPath),
    // A proxy's hop, which looks its own address up. The slot holds the names
    // of the DNS profile the proxy selects, never a route's.
    Proxy(u32),
    // The built-in I2P router. A shared generation can outlive the first
    // proxy that opened it.
    I2pBootstrap,
    // A route test's paths.
    RouteTest,
    // A test of a DNS server.
    DnsServerTest,
}

// The names of one DNS profile on one egress, and the setting they answer
// for. They hold that setting's answers and DNSSEC state.
#[derive(Clone)]
struct NamedEgress {
    choice: DnsChoice,
    binding: EgressBinding,
    names: Names,
}

// The names every route dials with, kept across reloads: a save that leaves
// a profile and its egress alone keeps what was answered, and one that
// changes either puts fresh names in the slots, which every leg and session
// built on them reads at its next dial. Nothing is rebuilt for it.
#[derive(Default)]
pub struct RouteNames {
    // By DNS profile and egress.
    named: HashMap<(u32, u32), NamedEgress>,
    // The slot the legs of a route on an egress dial with, by owner and
    // egress. A route's own legs are owned by the route. A torrent leg is
    // shared by every torrent route on it, whatever its profile, and is
    // owned by its path: it names as the first of those routes by key does.
    // Each torrent route's own lookups name by a slot the route owns.
    pub slots: HashMap<(NamesOwner, u32), Arc<NamesSlot>>,
}
pub(super) type SharedRouteNames = Arc<Mutex<RouteNames>>;

impl RouteNames {
    // The names of profile `profile` on `egress` as `config` sets them: the
    // ones held when the setting and the egress's binding are unchanged,
    // otherwise fresh ones, which hold no answer.
    fn names(&mut self, config: &Configuration, profile: u32, egress: &EgressInterface) -> Names {
        let choice = config.dns_choice(profile);
        match self.named.get(&(profile, egress.id)) {
            Some(held) if held.choice == choice && held.binding == egress.binding => {
                held.names.clone()
            }
            _ => {
                let carrier: Arc<dyn Dialer> = Arc::new(NetworkRuntime::socket_egress(
                    egress,
                    DNS_SERVER_DIAL_TIMEOUT,
                ));
                let names = Names::new(choice.clone(), Some(carrier));
                self.named.insert(
                    (profile, egress.id),
                    NamedEgress {
                        choice,
                        binding: egress.binding.clone(),
                        names: names.clone(),
                    },
                );
                names
            }
        }
    }
    // The owner of the slot `consumer`'s leg on `path` dials with.
    fn owner(consumer: Consumer, path: &LegPath) -> NamesOwner {
        if consumer.shares_legs() {
            NamesOwner::TorrentLeg(path.clone())
        } else {
            NamesOwner::Route(consumer)
        }
    }
    // Puts in every slot still held the names `config` gives it, and lets go
    // of what nothing holds. Names that did not change stay as they are.
    fn refresh(&mut self, config: &Configuration, bootstrap_dns: Option<u32>) {
        self.slots.retain(|_, slot| Arc::strong_count(slot) > 1);
        let slots: Vec<_> = self
            .slots
            .iter()
            .map(|((owner, egress), slot)| (owner.clone(), *egress, slot.clone()))
            .collect();
        let mut used = HashSet::new();
        for (owner, egress, slot) in slots {
            let Some(egress) = config.egresses.get(&egress) else {
                continue;
            };
            let profile = match owner {
                NamesOwner::Route(consumer) => config.dns_profile_of(consumer),
                NamesOwner::TorrentLeg(path) => config.torrent_leg_profile(egress.id, &path),
                // A proxy that is gone leaves its slot as it is: nothing
                // builds a hop on it again.
                NamesOwner::Proxy(id) => match config.profiles.get(&id) {
                    Some(proxy) => proxy.dns_profile_id,
                    None => continue,
                },
                NamesOwner::I2pBootstrap => match bootstrap_dns {
                    Some(profile) => profile,
                    None => continue,
                },
                NamesOwner::RouteTest | NamesOwner::DnsServerTest => super::SYSTEM_DNS_PROFILE_ID,
            };
            used.insert((profile, egress.id));
            slot.set(self.names(config, profile, egress));
        }
        self.named.retain(|key, _| used.contains(key));
    }
}

type TorrentRouteKey = crate::torrents::sessions::RouteKey;
use weaver_server_net::proxies::give_back::{GiveBackClasses, Owed, TunnelGiveBack};

// Who answers a WireGuard session's asks to give bytes back: the job
// classes, seated once the scheduler is up, and the torrent sessions over
// each WireGuard session as the configuration in force routes them.
#[derive(Default)]
pub struct GiveBacks {
    classes: std::sync::OnceLock<Arc<dyn GiveBackClasses>>,
    torrent_routes: Mutex<HashMap<SessionPath, Vec<TorrentRouteKey>>>,
}

impl GiveBacks {
    // Wake the class on `side` of the session at `path`, whose bytes are
    // `sockets`, to give back what it owes there.
    fn ask(&self, path: &SessionPath, sockets: &Arc<SessionSockets>, side: usize) {
        let Some(classes) = self.classes.get().filter(|classes| classes.seated(side)) else {
            return;
        };
        let torrent_routes = self
            .torrent_routes
            .lock()
            .expect("give-back routes")
            .get(path)
            .cloned()
            .unwrap_or_default();
        let owed = Arc::downgrade(sockets);
        let dry = Arc::downgrade(sockets);
        let class_of = weaver_tunnel::pipe::SIDE_CLASSES[side];
        classes.give_back(
            side,
            TunnelGiveBack {
                egress: path.0,
                hops: path.1.clone(),
                torrent_routes,
                owed: Owed::new(
                    move || owed.upgrade().map_or(0, |sockets| sockets.owed(class_of)),
                    move || {
                        if let Some(sockets) = dry.upgrade() {
                            sockets.dry(class_of);
                        }
                    },
                ),
            },
        );
    }
}

// Waits on a WireGuard session's wakes to give bytes back and hands each to
// the class it names. A wake, not a poll: it runs only when the session
// wakes a side. Aborted when its session's entry goes.
pub struct GiveBackTask(tokio::task::JoinHandle<()>);

impl Drop for GiveBackTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl GiveBackTask {
    pub fn spawn(
        handle: &tokio::runtime::Handle,
        sockets: &Arc<SessionSockets>,
        path: SessionPath,
        give_backs: Arc<GiveBacks>,
    ) -> Self {
        let asked = sockets.give_back_asked();
        let sockets = Arc::downgrade(sockets);
        Self(handle.spawn(async move {
            let Some(asked) = asked else {
                return;
            };
            loop {
                let notified = asked.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let Some(sockets) = sockets.upgrade() else {
                    return;
                };
                let woken = sockets.woken();
                for (side, woken) in woken.into_iter().enumerate() {
                    if woken {
                        give_backs.ask(&path, &sockets, side);
                    }
                }
                drop(sockets);
                notified.await;
            }
        }))
    }
}

pub struct NetworkRuntime {
    embedded: embedded::Registry,
    router_sockets: RouterSocketLedger,
    search_sockets: super::socket_ledger::SearchSocketLedger,
    pub egress_controls: Arc<weaver_nntp::transfer::ServerTransferRegistry>,
    // The long-lived download policies. With one, the egress controls are
    // its egress registry, so counters outlive this runtime's rebuilds and
    // every egress quota is enforced.
    quota_policy: Option<Arc<crate::servers::transfer_policy::ServerTransferPolicyRegistry>>,
    #[cfg(any(test, feature = "test-support"))]
    fixture_providers: Mutex<HashMap<u32, Arc<dyn TunnelProvider>>>,
    db: NetDb,
    handle: tokio::runtime::Handle,
    pub configuration: RwLock<Configuration>,
    pub sessions: Mutex<HashMap<SessionKey, Arc<dyn Dialer>>>,
    // Each WireGuard session's socket shares, by session key. Shared with
    // the staging runtime so a reload re-budgets the sessions it kept.
    pub session_sockets: SessionSocketMap,
    // Live sessions a probe runtime may use but does not own. A probe of a
    // saved profile shares the session already holding its WireGuard permit
    // instead of competing with it for the budget, and never shuts it down.
    borrowed_sessions: HashMap<SessionKey, Arc<dyn Dialer>>,
    // Shared with the torrent legs that hold a pool member, which look a
    // member up again in whichever pool on their egress still has it.
    pub pools: RunningPools,
    routes: Mutex<HashMap<Consumer, Arc<LiveNetworkRoute>>>,
    interfaces: Arc<InterfaceMonitor>,
    compiling: bool,
    pool_updates: Mutex<StagedPoolMembers>,
    poll: Mutex<Option<tokio::task::JoinHandle<()>>>,
    quota_watch: Mutex<Option<tokio::task::JoinHandle<()>>>,
    // Who answers the WireGuard sessions' asks to give bytes back. Shared
    // with the staging runtime.
    pub give_backs: Arc<GiveBacks>,
    // What the last health publish was computed from. The periodic tick
    // republishes only when one of these moved; an idle daemon otherwise
    // recomputes nothing.
    health_inputs: Mutex<Option<(InterfaceSnapshot, HashSet<u32>)>>,
    // The torrents sessions run on the legs, each counted on its leg while
    // its tenancy lives.
    torrent_legs: Mutex<Vec<std::sync::Weak<torrent::LegTenancy>>>,
    // What the saved routes' egresses and hops last showed of their health.
    // A probe of a draft has none: its hops are no saved route's.
    route_health: Option<Arc<RouteHealth>>,
    // A probe runtime's: its WireGuard sessions are probes, which ask
    // through a live session that holds their identity instead of bringing
    // up a second tunnel with the same keys.
    probing: bool,
    // Counts the reloads that took a saved configuration, so whoever waits
    // on a route to come up tries it again at once.
    reloads: tokio::sync::watch::Sender<u64>,
    // The names the routes dial with. Shared with the staging runtime, which
    // adds the slots of new legs; a reload's commit refreshes them all.
    pub route_names: SharedRouteNames,
}

impl NetworkRuntime {
    pub fn new(
        db: impl Into<NetDb>,
        handle: tokio::runtime::Handle,
    ) -> Result<Arc<Self>, ReloadError> {
        Self::with_quota_policy(db, handle, None)
    }
    pub fn with_quota_policy(
        db: impl Into<NetDb>,
        handle: tokio::runtime::Handle,
        quota_policy: Option<Arc<crate::servers::transfer_policy::ServerTransferPolicyRegistry>>,
    ) -> Result<Arc<Self>, ReloadError> {
        Self::with_limits(db.into(), handle, quota_policy, I2pAllowance::default())
    }
    pub(super) fn with_limits(
        db: NetDb,
        handle: tokio::runtime::Handle,
        quota_policy: Option<Arc<crate::servers::transfer_policy::ServerTransferPolicyRegistry>>,
        allowance: I2pAllowance,
    ) -> Result<Arc<Self>, ReloadError> {
        let configuration = Configuration::load(&db)?;
        let memory = configuration.router_memory(&db)?;
        let route_health = RouteHealth::new();
        configuration.configure_health(&route_health);
        let interfaces = Arc::new(InterfaceMonitor::start(
            Arc::new(SystemInterfaceSource),
            &handle,
        ));
        let egress_controls = match &quota_policy {
            Some(policy) => {
                policy.reconfigure_egresses(
                    &configuration.egresses.values().cloned().collect::<Vec<_>>(),
                )?;
                let controls = policy.egress_transfer_registry();
                // Posting's uploads are held to and charged on the egresses'
                // policy; the registry keeps the first one it is given.
                controls.set_upload_policy(
                    crate::servers::posting_upload::PostingUploadPolicy::new(policy),
                );
                controls
            }
            None => {
                let controls = Arc::new(weaver_nntp::transfer::ServerTransferRegistry::with_scope(
                    weaver_nntp::transfer::TransferScope::Egress,
                ));
                configure_egress_rates(&controls, &configuration);
                controls
            }
        };
        let quota_changes = quota_policy.as_ref().map(|policy| {
            (
                policy.subscribe_changes(),
                policy.subscribe_capacity_changes(),
            )
        });
        let runtime = Arc::new(Self {
            embedded: Default::default(),
            router_sockets: Default::default(),
            search_sockets: Default::default(),
            egress_controls,
            quota_policy,
            #[cfg(any(test, feature = "test-support"))]
            fixture_providers: Mutex::new(HashMap::new()),
            db,
            handle: handle.clone(),
            configuration: RwLock::new(configuration),
            sessions: Mutex::new(HashMap::new()),
            session_sockets: Arc::default(),
            borrowed_sessions: HashMap::new(),
            pools: Arc::default(),
            routes: Mutex::new(HashMap::new()),
            interfaces,
            compiling: false,
            pool_updates: Mutex::new(HashMap::new()),
            poll: Mutex::new(None),
            quota_watch: Mutex::new(None),
            give_backs: Arc::default(),
            health_inputs: Mutex::new(None),
            torrent_legs: Mutex::default(),
            route_health: Some(route_health),
            probing: false,
            reloads: tokio::sync::watch::Sender::new(0),
            route_names: Arc::default(),
        });
        runtime.set_i2p_memory(memory, Some(allowance));
        runtime.embedded.watch(&runtime);
        let weak = Arc::downgrade(&runtime);
        *runtime.poll.lock().expect("network health task") = Some(handle.spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                let Some(runtime) = weak.upgrade() else {
                    break;
                };
                runtime.refresh_health_if_changed();
                runtime.retire_unused_sessions().await;
            }
        }));
        if let Some((policy_changes, capacity_changes)) = quota_changes {
            let task = handle.spawn(Self::follow_quota_state(
                Arc::downgrade(&runtime),
                policy_changes,
                capacity_changes,
            ));
            *runtime.quota_watch.lock().expect("network quota task") = Some(task);
        }
        Ok(runtime)
    }
    // Seat the job classes that answer the WireGuard sessions' asks to give
    // bytes back. The first seated stays.
    pub fn attach_classes(&self, classes: Arc<dyn GiveBackClasses>) {
        let _ = self.give_backs.classes.set(classes);
    }
    // Re-publish leg health whenever an egress runs out of quota or gets
    // quota back, so routes move off it or back onto it straight away.
    async fn follow_quota_state(
        runtime: std::sync::Weak<Self>,
        mut policy_changes: tokio::sync::watch::Receiver<u64>,
        mut capacity_changes: tokio::sync::watch::Receiver<u64>,
    ) {
        let mut published = HashSet::new();
        loop {
            {
                let Some(runtime) = runtime.upgrade() else {
                    break;
                };
                let blocked = runtime.quota_blocked_egresses();
                if blocked != published {
                    runtime.refresh_health();
                    if published.difference(&blocked).next().is_some() {
                        runtime.embedded.changed();
                    }
                    published = blocked;
                }
            }
            tokio::select! {
                changed = policy_changes.changed() => if changed.is_err() { break },
                changed = capacity_changes.changed() => if changed.is_err() { break },
            }
        }
    }
    // Egresses whose download quota turns work away.
    pub fn quota_blocked_egresses(&self) -> HashSet<u32> {
        self.egress_controls
            .snapshots()
            .into_iter()
            .filter(|snapshot| snapshot.quota_blocked)
            .map(|snapshot| snapshot.stable_server_id.0)
            .collect()
    }
    // Whether `consumer`'s route still gives connections to a leg on an
    // egress whose download quota has room. A route that gives none cannot
    // dial anything until a quota resets.
    pub fn has_leg_in_quota(&self, consumer: Consumer) -> bool {
        let quota_blocked = self.quota_blocked_egresses();
        let (route, cap) = self.saved_route(consumer);
        route_has_leg_in_quota(&route, cap, &quota_blocked)
    }
    // The egress out of quota that keeps `consumer`'s route from dialling,
    // the lowest id first. None while the route still gives connections to a
    // leg that has quota.
    pub fn quota_blocking_egress(&self, consumer: Consumer) -> Option<u32> {
        let quota_blocked = self.quota_blocked_egresses();
        if quota_blocked.is_empty() {
            return None;
        }
        let (route, cap) = self.saved_route(consumer);
        if route_has_leg_in_quota(&route, cap, &quota_blocked) {
            return None;
        }
        route
            .legs
            .iter()
            .map(|leg| leg.egress_id)
            .filter(|egress_id| quota_blocked.contains(egress_id))
            .min()
    }
    // The route `consumer` is configured for, and the connection cap of its
    // live route when it has one.
    fn saved_route(&self, consumer: Consumer) -> (Route, Option<u16>) {
        let config = self.configuration.read().expect("network configuration");
        let route = config
            .policies
            .get(&consumer)
            .cloned()
            .unwrap_or_else(|| RoutingPolicy::unsaved(consumer))
            .route();
        let cap = self
            .routes
            .lock()
            .expect("network routes")
            .get(&consumer)
            .map(|live| live.cap.load(std::sync::atomic::Ordering::Acquire));
        (route, cap)
    }
    // The live download-quota usage of one egress, when this runtime
    // enforces download policies.
    pub fn egress_quota_usage(
        &self,
        egress_id: u32,
    ) -> Option<crate::servers::transfer_policy::ServerDownloadQuotaSnapshot> {
        self.quota_policy.as_ref()?.egress_snapshot(egress_id)
    }
    // An egress's usage in both directions, when this runtime enforces
    // download policies.
    pub fn egress_usage(
        &self,
        egress_id: u32,
    ) -> Option<crate::servers::transfer_policy::EgressQuotaUsage> {
        self.quota_policy.as_ref()?.egress_usage(egress_id)
    }
    pub fn interfaces(&self) -> InterfaceSnapshot {
        self.interfaces.snapshot()
    }
    // The host sockets the search for SMB servers holds.
    pub fn search_sockets(&self) -> super::socket_ledger::SearchSocketLedger {
        self.search_sockets.clone()
    }
    /// Rings as the host's interfaces change as multicast sees them.
    pub fn interface_changes(&self) -> tokio::sync::watch::Receiver<MulticastInterfaces> {
        self.interfaces.changes()
    }
    // The saved routes' health, which tells of each route that goes down.
    pub fn route_health(&self) -> Option<Arc<RouteHealth>> {
        self.route_health.clone()
    }
    pub fn egress_configuration(&self, id: u32) -> Option<EgressInterface> {
        self.configuration
            .read()
            .expect("network configuration")
            .egresses
            .get(&id)
            .cloned()
    }
    /// Who resolves a destination's name `consumer`'s route dials through
    /// proxy `id` as the last hop, or straight out of its egress with none,
    /// when the proxy is configured.
    pub fn resolved_by(&self, consumer: Consumer, id: Option<u32>) -> Option<ResolvedBy> {
        let config = self.configuration.read().expect("network configuration");
        let exit = match id {
            Some(id) => Some(config.profiles.get(&id)?),
            None => None,
        };
        let profile = config.dns.profile(config.dns_profile_of(consumer))?;
        profile.resolved_by(
            exit.map(|proxy| proxy.kind),
            exit.is_some_and(|proxy| !proxy.dns_servers.is_empty()),
        )
    }
    /// The DNS profile `consumer`'s route names.
    pub fn dns_profile_of(&self, consumer: Consumer) -> u32 {
        self.configuration
            .read()
            .expect("network configuration")
            .dns_profile_of(consumer)
    }
    /// Egress `id` alone, with no proxy above it: what a direct leg of
    /// `consumer`'s route dials out of with its own sockets, looking names up
    /// the way the route's DNS profile says.
    pub fn egress_dialer(
        &self,
        consumer: Consumer,
        id: u32,
        timeout: Duration,
    ) -> Result<Arc<dyn Dialer>, RouteError> {
        let config = self.configuration.read().expect("network configuration");
        let bottom = Self::bottom(&config, id, timeout)?;
        let names = self.leg_names(&config, consumer, id, &LegPath::Direct, None);
        Ok(Arc::new(Revocable::named(bottom, names)))
    }
    // The slot `consumer`'s leg on egress `egress_id` and `path` dials with:
    // the names of the route's DNS profile there, or of `profile` when one is
    // given. A torrent leg names as its owner route does.
    fn leg_names(
        &self,
        config: &Configuration,
        consumer: Consumer,
        egress_id: u32,
        path: &LegPath,
        profile: Option<u32>,
    ) -> Arc<NamesSlot> {
        let profile = profile.unwrap_or_else(|| {
            if consumer.shares_legs() {
                config.torrent_leg_profile(egress_id, path)
            } else {
                config.dns_profile_of(consumer)
            }
        });
        self.names_slot(
            config,
            RouteNames::owner(consumer, path),
            profile,
            egress_id,
        )
    }
    /// The slot a torrent route's own lookups on egress `egress_id` name
    /// by: its trackers' and web seeds'. It holds the names of the route's
    /// DNS profile there, and a save puts the new ones in it.
    pub fn torrent_names(&self, scope: TorrentScope, egress_id: u32) -> Arc<NamesSlot> {
        let config = self.configuration.read().expect("network configuration");
        let consumer = Consumer::Torrent(scope);
        let profile = config.dns_profile_of(consumer);
        self.names_slot(&config, NamesOwner::Route(consumer), profile, egress_id)
    }
    // The slot `owner`'s dials on egress `egress_id` use, holding the names
    // of DNS profile `profile` there.
    fn names_slot(
        &self,
        config: &Configuration,
        owner: NamesOwner,
        profile: u32,
        egress_id: u32,
    ) -> Arc<NamesSlot> {
        let mut held = self.route_names.lock().expect("route names");
        let Some(egress) = config.egresses.get(&egress_id) else {
            return Arc::new(NamesSlot::new(Names::new(
                DnsChoice::Refused(NamesRefused::EgressMissing(egress_id)),
                None,
            )));
        };
        let names = held.names(config, profile, egress);
        let key = (owner, egress_id);
        match held.slots.get(&key) {
            Some(slot) => {
                // A reload's commit puts the new names in every slot at once.
                if !self.compiling {
                    slot.set(names);
                }
                slot.clone()
            }
            None => {
                let slot = Arc::new(NamesSlot::new(names));
                held.slots.insert(key, slot.clone());
                slot
            }
        }
    }
    pub fn configuration_snapshot(
        &self,
    ) -> (Vec<EgressInterface>, Vec<ProxyProfile>, Vec<ProxyPool>) {
        let config = self.configuration.read().expect("network configuration");
        (
            config.egresses.values().cloned().collect(),
            config.profiles.values().cloned().collect(),
            config.pools.values().cloned().collect(),
        )
    }
    pub fn consumer_snapshot(&self) -> Vec<(Consumer, String, u16, RoutingPolicy)> {
        let config = self.configuration.read().expect("network configuration");
        config
            .consumer_labels
            .iter()
            .map(|(consumer, name, cap)| {
                (
                    *consumer,
                    name.clone(),
                    *cap,
                    config
                        .policies
                        .get(consumer)
                        .cloned()
                        .unwrap_or_else(|| RoutingPolicy::unsaved(*consumer)),
                )
            })
            .collect()
    }
    pub fn live_routes(&self) -> Vec<Arc<LiveNetworkRoute>> {
        self.routes
            .lock()
            .expect("network routes")
            .values()
            .cloned()
            .collect()
    }
    // Legs of every configured route without a live counterpart.
    pub fn dormant_legs(&self) -> Vec<DormantLeg> {
        let snapshot = self.interfaces();
        let quota_blocked = self.quota_blocked_egresses();
        let config = self.configuration.read().expect("network configuration");
        let routes = self.routes.lock().expect("network routes");
        let mut legs = Vec::new();
        for (consumer, _, _) in &config.consumer_labels {
            if routes.contains_key(consumer) {
                continue;
            }
            let definition = config
                .policies
                .get(consumer)
                .cloned()
                .unwrap_or_else(|| RoutingPolicy::unsaved(*consumer))
                .route();
            for (position, leg) in definition.legs.into_iter().enumerate() {
                let health = LegHealthState::of_egress(config.egress_health(
                    *consumer,
                    position,
                    leg.egress_id,
                    &snapshot,
                    &quota_blocked,
                ));
                legs.push(DormantLeg {
                    consumer: *consumer,
                    position,
                    definition: leg,
                    health,
                });
            }
        }
        legs
    }
    // Each WireGuard path, the bytes its sessions hold now (their overhead
    // included) and their limits, summed: one atomic read each. Two sessions
    // on one path, as an edited profile's old and new while the old drains,
    // are one path's figures, never two series of the same labels.
    pub fn tunnel_bytes(&self) -> Vec<(SessionPath, u64, u64)> {
        let mut paths: std::collections::BTreeMap<SessionPath, (u64, u64)> =
            std::collections::BTreeMap::new();
        for (path, sockets, _) in self
            .session_sockets
            .lock()
            .expect("session sockets")
            .values()
        {
            let limit = sockets.limit();
            if limit == 0 {
                continue;
            }
            let summed = paths.entry(path.clone()).or_default();
            summed.0 += sockets.reserved();
            summed.1 += limit;
        }
        paths
            .into_iter()
            .map(|(path, (reserved, limit))| (path, reserved, limit))
            .collect()
    }
    pub fn pool_status(
        &self,
    ) -> Vec<(
        u32,
        u32,
        weaver_nntp::candidate_plan::PlanSnapshot<u32>,
        Vec<PoolMemberStatus>,
    )> {
        let mut stages: Vec<_> = self
            .pools
            .lock()
            .expect("network pools")
            .iter()
            .map(|(key, stage)| (*key, stage.clone()))
            .collect();
        stages.sort_by_key(|(key, _)| (key.pool, key.egress, key.tenant));
        // A pool several tenants run is one pool to whoever reads this: the
        // first tenant's plan, with what every tenant's members carry.
        let mut rows: Vec<(
            u32,
            u32,
            weaver_nntp::candidate_plan::PlanSnapshot<u32>,
            Vec<_>,
        )> = Vec::with_capacity(stages.len());
        for (key, stage) in stages {
            let (plan, members) = stage.snapshot();
            match rows.last_mut() {
                Some((pool, egress, held, carried))
                    if (*pool, *egress) == (key.pool, key.egress) =>
                {
                    held.races_won += plan.races_won;
                    held.races_failed += plan.races_failed;
                    for member in members {
                        match carried
                            .iter_mut()
                            .find(|held: &&mut PoolMemberStatus| held.id == member.id)
                        {
                            Some(held) => held.add(member),
                            None => carried.push(member),
                        }
                    }
                }
                _ => rows.push((key.pool, key.egress, plan, members)),
            }
        }
        rows
    }
    // [`refresh_health`](Self::refresh_health) only when the interfaces or
    // the quota-blocked set moved since the last publish. Configuration
    // changes publish through the reload path, which always refreshes.
    pub fn refresh_health_if_changed(&self) {
        let snapshot = self.interfaces();
        let quota_blocked = self.quota_blocked_egresses();
        let unchanged = self
            .health_inputs
            .lock()
            .expect("network health inputs")
            .as_ref()
            .is_some_and(|(last_snapshot, last_blocked)| {
                *last_snapshot == snapshot && *last_blocked == quota_blocked
            });
        if !unchanged {
            self.refresh_health_from(snapshot, quota_blocked);
        }
    }

    // Publish every live leg's egress health, quota included.
    pub fn refresh_health(&self) {
        self.refresh_health_from(self.interfaces(), self.quota_blocked_egresses());
    }

    pub fn refresh_health_from(&self, snapshot: InterfaceSnapshot, quota_blocked: HashSet<u32>) {
        *self.health_inputs.lock().expect("network health inputs") =
            Some((snapshot.clone(), quota_blocked.clone()));
        let config = self.configuration.read().expect("network configuration");
        // An egress out of quota is not down here: its quota events say so.
        if let Some(health) = &self.route_health {
            for egress in config.egresses.values() {
                health.egress(egress.id, &snapshot.health(egress, None));
            }
        }
        for route in self.routes.lock().expect("network routes").values() {
            for (position, leg) in route.legs.read().expect("route legs").iter().enumerate() {
                let health = config.egress_health(
                    route.consumer,
                    position,
                    leg.definition.egress_id,
                    &snapshot,
                    &quota_blocked,
                );
                route.weighted.set_egress_health(position, health);
            }
        }
    }
    // Egress `id` as a route dials out of it. It names what it dials by the
    // DNS profile of the route dialling.
    pub fn bottom(
        config: &Configuration,
        id: u32,
        timeout: Duration,
    ) -> Result<Arc<Egress>, RouteError> {
        let egress = config.egresses.get(&id).ok_or(MissingPart::Egress)?;
        Ok(Arc::new(Self::socket_egress(egress, timeout)))
    }
    // The saved egress's sockets, naming what they dial by the DNS profile
    // of the route dialling, and nothing outside one.
    fn socket_egress(egress: &EgressInterface, timeout: Duration) -> Egress {
        let binding = match &egress.binding {
            EgressBinding::System => SocketEgress::System,
            EgressBinding::Interface { name } => SocketEgress::Interface(name.clone()),
            EgressBinding::SourceAddress { address } => SocketEgress::SourceAddress(*address),
        };
        #[expect(
            clippy::disallowed_methods,
            reason = "the runtime builds a route's egress from the saved egress"
        )]
        let socket = Egress::new(egress.id, binding, timeout);
        socket.with_naming(Naming::Refused(NamesRefused::Unscoped))
    }
    // Proxy `id` above `inner`, for a route on DNS profile `dns`. A session
    // it opens names its own endpoint, when it looks one up, by the names of
    // the route dialling it, and from its own tasks by that profile's names,
    // which a reload swaps in place. `tenant` is whose streams it carries.
    pub fn hop(
        &self,
        config: &Configuration,
        id: u32,
        inner: Arc<dyn Dialer>,
        bottom: Arc<Egress>,
        prefix: &[u32],
        tenant: SessionTenant,
    ) -> Result<Arc<dyn Dialer>, RouteError> {
        let profile = config.profiles.get(&id).ok_or(MissingPart::Proxy)?;
        if !profile.enabled {
            return Ok(Arc::new(Unavailable(weaver_tunnel::Skip::ProxyDisabled(
                id,
            ))));
        }
        profile.check_i2p_mode().map_err(RouteError::Refused)?;
        // A canonical hop has the profile's timeout, independent of its first
        // consumer, and names what it dials by the route dialling.
        #[expect(
            clippy::disallowed_methods,
            reason = "a hop's egress is the leg's, with the profile's timeout"
        )]
        let socket = Egress::new(bottom.id(), bottom.binding().clone(), profile.timeout());
        let bottom = Arc::new(socket.with_naming(Naming::Refused(NamesRefused::Unscoped)));
        let inner: Arc<dyn Dialer> = if prefix.is_empty() {
            bottom.clone()
        } else {
            inner
        };
        let mut ids = prefix.to_vec();
        ids.push(id);
        // A session is rebuilt when any hop up to it changes. Adding a
        // tunnel above it leaves the carrier's configuration and key alone.
        let revisions: Vec<_> = ids
            .iter()
            .map(|id| (*id, config.profiles.get(id).map(|p| p.revision)))
            .collect();
        // Standalone hops also fence the epoch read with session retirement.
        let mut sessions = self.sessions.lock().expect("network sessions");
        let key = SessionKey {
            egress: bottom.id(),
            binding: bottom.binding().clone(),
            proxies: revisions,
            built_in_epoch: (profile.i2p_mode == I2pMode::BuiltIn).then(|| {
                self.embedded
                    .epoch
                    .load(std::sync::atomic::Ordering::Acquire)
            }),
            tenant: tenant.on(profile.kind),
        };
        if let Some(stage) = sessions
            .get(&key)
            .or_else(|| self.borrowed_sessions.get(&key))
        {
            return Ok(stage.clone());
        }
        let observer = Arc::new(super::runtime::Observer {
            db: self.db.clone(),
            id,
            revision: profile.revision,
        });
        // One session serves every route that rides it. Its own address is
        // looked up with the DNS profile the proxy selects, from a slot of
        // its own that a save swaps in place, so pointing the proxy at
        // another profile or editing that profile rebuilds nothing.
        let names = self.names_slot(
            config,
            if profile.i2p_mode == I2pMode::BuiltIn {
                NamesOwner::I2pBootstrap
            } else {
                NamesOwner::Proxy(id)
            },
            profile.dns_profile_id,
            bottom.id(),
        );
        let mut transport = None;
        let mut resolver = None;
        // The hop tells the saved route's health how its dials go, as one
        // hop of its proxy: the same proxy alone and atop a chain are two.
        let failure = || match &self.route_health {
            Some(health) => weaver_tunnel::pipe::HopFailure::watched(health.watcher(
                bottom.id(),
                prefix,
                id,
                profile.revision,
            )),
            None => Default::default(),
        };
        let stage: Arc<dyn Dialer> = match profile.kind {
            ProxyKind::Socks5 | ProxyKind::HttpConnect => Arc::new(TransportHop::new(
                id,
                TransportProxy {
                    kind: if profile.kind == ProxyKind::Socks5 {
                        TransportKind::Socks5
                    } else {
                        TransportKind::HttpConnect
                    },
                    host: profile.host.clone(),
                    port: profile.port,
                    username: profile.secrets.username.clone(),
                    password: profile.secrets.password.clone(),
                },
                inner,
                profile.timeout(),
                Naming::Refused(NamesRefused::Unscoped),
                names.clone(),
                failure(),
            )),
            ProxyKind::Ssh | ProxyKind::I2p | ProxyKind::WireGuard | ProxyKind::Http3Connect => {
                let provider: Arc<dyn TunnelProvider> = match profile.kind {
                    ProxyKind::Ssh => {
                        let input = Arc::new(InnerTransport {
                            inner: inner.clone(),
                            proxy: id,
                            connected: Mutex::new(None),
                            names: names.clone(),
                        });
                        transport = Some(input.clone());
                        Arc::new(
                            SshTunnelProvider::new(profile.ssh_spec(), observer)
                                .with_transport(input),
                        )
                    }
                    ProxyKind::I2p if profile.i2p_mode == I2pMode::BuiltIn => {
                        let options =
                            i2p_session_options(profile.i2p_tunnels().unwrap_or_default())?;
                        let path = embedded::path_key(config, bottom.id(), prefix);
                        self.embedded.provider(
                            embedded::Route {
                                db: self.db.clone(),
                                key: path,
                                session: key.clone(),
                                inner: inner.clone(),
                                names: names.clone(),
                                dns: profile.dns_profile_id.into(),
                                underlay: router::Underlay::for_path(
                                    &bottom,
                                    prefix,
                                    &config.profiles,
                                    self.router_sockets.clone(),
                                ),
                                egress: bottom.id(),
                                rates: Mutex::new(embedded::Route::egress_rates(
                                    config,
                                    bottom.id(),
                                )),
                            },
                            options,
                            self.probing,
                        )?
                    }
                    ProxyKind::I2p => {
                        let input = Arc::new(InnerTransport {
                            inner: inner.clone(),
                            proxy: id,
                            connected: Mutex::new(None),
                            names: names.clone(),
                        });
                        transport = Some(input.clone());
                        Arc::new(I2pTunnelProvider::new(
                            SamBridge {
                                host: profile.host.clone(),
                                port: profile.port,
                            },
                            i2p_session_options(profile.i2p_tunnels().unwrap_or_default())?,
                            input,
                        ))
                    }
                    ProxyKind::WireGuard => {
                        // The carrier's capacity stays at its configured MTU.
                        // The provider sizes a carried tunnel to fit after
                        // resolving its endpoint through that carrier.
                        let spec = profile.wireguard_spec().map_err(RouteError::settings)?;
                        let provider = WireGuardTunnelProvider::new(spec, observer);
                        let provider = match tunnel_capture_path(
                            std::env::var_os(TUNNEL_CAPTURE_DIR_ENV).as_deref(),
                            id,
                        ) {
                            Some(path) => provider.with_packet_capture(path),
                            None => provider,
                        };
                        let provider = match prefix.last() {
                            None => provider
                                .with_udp_factory(bottom.clone())
                                .with_endpoint_resolver(Arc::new(EndpointNames(
                                    bottom.clone(),
                                    names.clone(),
                                ))),
                            // A WireGuard tunnel rides only on another
                            // WireGuard tunnel.
                            Some(beneath) => {
                                if config.profiles.get(beneath).map(|p| p.kind)
                                    != Some(ProxyKind::WireGuard)
                                {
                                    return Err(RouteError::Invalid(HopInvalid::WireGuardBeneath));
                                }
                                let Some(carrier) = inner.clone().carrier_datagrams() else {
                                    return Ok(Arc::new(Unavailable(
                                        weaver_tunnel::Skip::CannotCarry {
                                            beneath: *beneath,
                                            proxy: id,
                                            carrier: weaver_tunnel::pipe::NoCarrier::of(
                                                inner.as_ref(),
                                            ),
                                        },
                                    )));
                                };
                                // Its endpoint is asked through the tunnel
                                // beneath, with the proxy's own names.
                                provider.with_datagram_transport(Arc::new(
                                    weaver_tunnel::endpoint_names::EndpointDatagrams(
                                        carrier,
                                        names.clone(),
                                    ),
                                ))
                            }
                        };
                        let provider = Arc::new(provider);
                        resolver = Some(provider.clone());
                        provider
                    }
                    ProxyKind::Http3Connect => {
                        if !prefix.is_empty() {
                            return Err(RouteError::Invalid(HopInvalid::Http3NotFirst));
                        }
                        Arc::new(
                            Http3TunnelProvider::new(
                                profile.http3_spec().map_err(RouteError::settings)?,
                            )
                            .map_err(|e| RouteError::Fault(RouteFault::Http3(Held::new(e))))?
                            .with_udp_factory(bottom.clone())
                            .with_endpoint_resolver(Arc::new(EndpointNames(
                                bottom.clone(),
                                names.clone(),
                            ))),
                        )
                    }
                    ProxyKind::Socks5 | ProxyKind::HttpConnect => unreachable!(),
                };
                #[cfg(any(test, feature = "test-support"))]
                let provider = self
                    .fixture_providers
                    .lock()
                    .expect("fixture providers")
                    .get(&id)
                    .cloned()
                    .unwrap_or(provider);
                let sockets = if profile.kind == ProxyKind::WireGuard {
                    let path = (bottom.id(), ids.clone());
                    let sockets = Arc::new(SessionSockets::new(
                        config.socket_budget(&path),
                        Arc::new(super::SplitDivider::InForce),
                    ));
                    let task = GiveBackTask::spawn(
                        &self.handle,
                        &sockets,
                        path.clone(),
                        self.give_backs.clone(),
                    );
                    self.session_sockets
                        .lock()
                        .expect("session sockets")
                        .insert(key.clone(), (path, sockets.clone(), task));
                    sockets
                } else {
                    Default::default()
                };
                Arc::new(SessionHop {
                    capacity: if profile.kind == ProxyKind::WireGuard {
                        let capacity =
                            weaver_tunnel::pipe::SessionCapacity::new(wireguard_session_budget());
                        if self.probing {
                            capacity.probing()
                        } else {
                            capacity
                        }
                    } else {
                        Default::default()
                    },
                    sockets,
                    activity: Default::default(),
                    id,
                    provider,
                    inner,
                    transport,
                    path: DialPath {
                        egress: bottom.id(),
                        proxies: prefix.to_vec(),
                        ..Default::default()
                    },
                    endpoint: profile
                        .host
                        .parse()
                        .ok()
                        .map(|ip| std::net::SocketAddr::new(ip, profile.port)),
                    timeout: profile.timeout(),
                    // An I2P router is handed every name it is asked for,
                    // and only I2P names.
                    naming: if profile.kind == ProxyKind::I2p {
                        Naming::I2pOnly
                    } else {
                        Naming::Refused(NamesRefused::Unscoped)
                    },
                    tunnel_dns: profile.tunnel_dns(),
                    resolver,
                    forwarding: profile.port_forwarding(),
                    failure: failure(),
                })
            }
        };
        sessions.insert(key, stage.clone());
        Ok(stage)
    }
    // Pool `id` on `bottom`'s egress, marked as one a consumer dials whole when `whole` is: only such a pool
    // opens its members ahead of a dial.
    fn pool(
        &self,
        config: &Configuration,
        id: u32,
        bottom: Arc<Egress>,
        whole: bool,
        tenant: SessionTenant,
    ) -> Result<Arc<dyn Dialer>, RouteError> {
        let pool = config.pools.get(&id).ok_or(MissingPart::Pool)?;
        let key = PoolKey::of(config, id, bottom.id(), tenant);
        if !pool.enabled {
            if let Some(stage) = self.pools.lock().expect("network pools").get(&key) {
                if self.compiling {
                    self.pool_updates
                        .lock()
                        .expect("staged pools")
                        .insert(key, Vec::new());
                } else {
                    stage.set_members(Vec::new());
                }
            }
            return Ok(Arc::new(Unavailable(weaver_tunnel::Skip::PoolDisabled(id))));
        }
        let members = pool
            .member_ids
            .iter()
            .filter(|id| config.profiles.get(id).is_some_and(|p| p.enabled))
            .map(|id| {
                Ok((
                    *id,
                    self.hop(config, *id, bottom.clone(), bottom.clone(), &[], tenant)?,
                ))
            })
            .collect::<Result<Vec<_>, RouteError>>()?;
        let mut pools = self.pools.lock().expect("network pools");
        let stage = if let Some(stage) = pools.get(&key) {
            if whole {
                stage.serve_whole();
            }
            if self.compiling {
                self.pool_updates
                    .lock()
                    .expect("staged pools")
                    .insert(key, members);
            } else {
                let revision = stage.revision();
                stage.set_members(members);
                if stage.revision() != revision || stage.unwarmed() {
                    stage.prewarm();
                }
            }
            stage.clone()
        } else {
            let stage = PoolStage::new(id, members, self.handle.clone());
            if whole {
                stage.serve_whole();
            }
            pools.insert(key, stage.clone());
            if !self.compiling {
                stage.prewarm();
            }
            stage
        };
        Ok(stage)
    }
    // Leg `position` of `consumer`'s route, naming what it dials by DNS
    // profile `profile` when one is given, else as its route does.
    fn leg(
        &self,
        config: &Configuration,
        consumer: Consumer,
        position: usize,
        leg: &RouteLeg,
        timeout: Duration,
        profile: Option<u32>,
    ) -> Result<LiveLeg, RouteError> {
        if !config.egresses.contains_key(&leg.egress_id) {
            let warning = config
                .leg_warning(consumer, position)
                .cloned()
                .unwrap_or_else(|| LegWarning::EgressMissing(leg.egress_id).into());
            return Ok(LiveLeg {
                definition: leg.clone(),
                warning: Some(warning),
                stage: Arc::new(Revocable::new(Arc::new(Unavailable(
                    weaver_tunnel::Skip::EgressMissing(leg.egress_id),
                )))),
                address_plan: None,
                ladder: None,
                signature: LegSignature::MissingEgress(leg.egress_id),
            });
        }
        let tenant = SessionTenant::of(consumer);
        let bottom = Self::bottom(config, leg.egress_id, timeout)?;
        let names = self.leg_names(config, consumer, leg.egress_id, &leg.path, profile);
        let mut address_plan = None;
        let mut ladder = None;
        let mut versions = Vec::new();
        let mut pool_versions = Vec::new();
        let stage: Arc<dyn Dialer> = match &leg.path {
            LegPath::Direct => {
                if matches!(consumer, Consumer::Server(_) | Consumer::Post(_)) {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "a server's direct leg is its route"
                    )]
                    let plan = Arc::new(AddressPlanned::new(
                        format!("{} leg {}", consumer.key(), position),
                        bottom.clone(),
                    ));
                    address_plan = Some(plan.clone());
                    plan
                } else {
                    bottom.clone()
                }
            }
            LegPath::Ladder {
                rungs,
                direct_fallback,
            } => {
                let mut stages = Vec::<Arc<dyn Dialer>>::new();
                for rung in rungs {
                    stages.push(match rung {
                        Rung::Proxy { id } => {
                            versions.push((*id, config.profiles.get(id).map(|p| p.revision)));
                            self.hop(config, *id, bottom.clone(), bottom.clone(), &[], tenant)?
                        }
                        Rung::Pool { id } => {
                            let pool = config.pools.get(id).ok_or(MissingPart::Pool)?;
                            // An edit to the pool's members reaches, through
                            // the pool's stage, only the members it touches,
                            // so it keeps the leg: every other member keeps
                            // its sessions and connections, and a block the
                            // leg holds is lifted on reload once a member is
                            // unblocked.
                            pool_versions.push((pool.id, pool.enabled));
                            // A torrent session holds one member of it;
                            // every other consumer dials the pool whole.
                            let whole = !matches!(consumer, Consumer::Torrent(_));
                            self.pool(config, *id, bottom.clone(), whole, tenant)?
                        }
                        Rung::Chain { ids } => {
                            let mut stage: Arc<dyn Dialer> = bottom.clone();
                            for (index, id) in ids.iter().enumerate() {
                                versions.push((*id, config.profiles.get(id).map(|p| p.revision)));
                                stage = self.hop(
                                    config,
                                    *id,
                                    stage,
                                    bottom.clone(),
                                    &ids[..index],
                                    tenant,
                                )?;
                            }
                            stage
                        }
                    });
                }
                if *direct_fallback {
                    stages.push(bottom.clone());
                }
                let fallback = Arc::new(Fallback::with_rung_cooldown(
                    stages,
                    weaver_nntp::plan_timing::timing().rung_cooldown,
                ));
                ladder = Some(fallback.clone());
                fallback
            }
        };
        let built_in = versions.iter().any(|(id, _)| {
            config
                .profiles
                .get(id)
                .is_some_and(|p| p.i2p_mode == I2pMode::BuiltIn)
        }) || pool_versions.iter().any(|(id, _)| {
            config
                .pools
                .get(id)
                .is_some_and(|p| p.kind == ProxyKind::I2p)
        });
        let signature = LegSignature::Built {
            egress_id: leg.egress_id,
            binding: bottom.binding().clone(),
            path: leg.path.clone(),
            proxies: versions,
            pools: pool_versions,
            built_in: built_in.then(|| {
                self.embedded
                    .epoch
                    .load(std::sync::atomic::Ordering::Acquire)
            }),
        };
        // A DNS change rebuilds no leg: the leg reads its names from the slot
        // at each dial, and a torrent leg is shared whatever its routes'
        // profiles.
        Ok(LiveLeg {
            definition: leg.clone(),
            warning: config.leg_warning(consumer, position).cloned(),
            stage: Arc::new(Revocable::named(stage, names)),
            address_plan,
            ladder,
            signature,
        })
    }
    pub fn route(
        &self,
        consumer: Consumer,
        cap: u16,
        timeout: Duration,
    ) -> Result<Arc<LiveNetworkRoute>, RouteError> {
        let config = self.configuration.read().expect("network configuration");
        let mut routes = self.routes.lock().expect("network routes");
        if !config.consumers.contains(&consumer) {
            return Err(RouteError::ConsumerGone);
        }
        let saved = config
            .policies
            .get(&consumer)
            .cloned()
            .unwrap_or_else(|| RoutingPolicy::unsaved(consumer))
            .route();
        // A route its consumer may not run on gives no path at all.
        consumer.validate_route(&saved)?;
        // A torrent route runs a leg of its own for each of its exits.
        let definition = consumer.exits(&saved);
        if let Some(route) = routes.get(&consumer) {
            route.weighted.reweight(definition, cap)?;
            route.cap.store(cap, std::sync::atomic::Ordering::Release);
            return Ok(route.clone());
        }
        let mut legs = definition
            .legs
            .iter()
            .enumerate()
            .map(|(position, leg)| self.leg(&config, consumer, position, leg, timeout, None))
            .collect::<Result<Vec<_>, _>>()?;
        if consumer.shares_legs() {
            let live: Vec<_> = routes.values().cloned().collect();
            for leg in &mut legs {
                if let Some(shared) = shared_leg(&live, &leg.signature) {
                    leg.share(&shared);
                }
            }
        }
        let weighted = Weighted::new(
            definition,
            legs.iter()
                .map(|leg| leg.stage.clone() as Arc<dyn Dialer>)
                .collect(),
            cap,
            &self.handle,
        )?;
        let snapshot = self.interfaces();
        let quota_blocked = self.quota_blocked_egresses();
        for (position, leg) in legs.iter().enumerate() {
            weighted.set_egress_health(
                position,
                config.egress_health(
                    consumer,
                    position,
                    leg.definition.egress_id,
                    &snapshot,
                    &quota_blocked,
                ),
            );
        }
        let route = Arc::new(LiveNetworkRoute {
            consumer,
            weighted,
            legs: RwLock::new(legs),
            cap: std::sync::atomic::AtomicU16::new(cap),
            timeout,
        });
        routes.insert(consumer, route.clone());
        Ok(route)
    }
    pub fn nntp_dialer(
        &self,
        id: u32,
        cap: u16,
        timeout: Duration,
    ) -> Result<Arc<RouteDialer>, RouteError> {
        let route = self.route(Consumer::Server(id), cap, timeout)?;
        let plan = route
            .legs
            .read()
            .expect("network route legs")
            .iter()
            .find_map(|leg| leg.address_plan.as_ref().map(|plan| plan.plan.clone()));
        Ok(Arc::new(RouteDialer {
            inner: route.weighted.clone(),
            plan,
            egress_controls: self.egress_controls.clone(),
            runtime: self.handle.clone(),
            server: id,
            direction: Default::default(),
        }))
    }
    // Server `id`'s posting route, when one is saved: its connections
    // upload. Without one the server posts on its download route, and this
    // is `None`.
    pub fn nntp_post_dialer(
        &self,
        id: u32,
        cap: u16,
        timeout: Duration,
    ) -> Result<Option<Arc<RouteDialer>>, RouteError> {
        let saved = self
            .configuration
            .read()
            .expect("network configuration")
            .policies
            .contains_key(&Consumer::Post(id));
        if !saved {
            return Ok(None);
        }
        let route = self.route(Consumer::Post(id), cap, timeout)?;
        let plan = route
            .legs
            .read()
            .expect("network route legs")
            .iter()
            .find_map(|leg| leg.address_plan.as_ref().map(|plan| plan.plan.clone()));
        Ok(Some(Arc::new(RouteDialer {
            inner: route.weighted.clone(),
            plan,
            egress_controls: self.egress_controls.clone(),
            runtime: self.handle.clone(),
            server: id,
            direction: weaver_tunnel::pipe::NntpDirection::Upload,
        })))
    }
    pub async fn reload(&self) -> Result<(), ReloadError> {
        use std::sync::atomic::Ordering;
        // A pass that began before a router cutover cannot acknowledge
        // it, even if the new graph was installed during this read.
        let epoch = self.embedded.epoch.load(Ordering::Acquire);
        let revision = *self.reloads.borrow();
        let db = self.db.clone();
        let policy = self.quota_policy.clone();
        let (next, memory) = tokio::task::spawn_blocking(move || {
            let next = Configuration::load(&db)?;
            let memory = next.router_memory(&db)?;
            if let Some(policy) = policy {
                policy
                    .reconfigure_egresses(&next.egresses.values().cloned().collect::<Vec<_>>())?;
            }
            Ok::<_, ReloadError>((next, memory))
        })
        .await??;
        self.apply_configuration(next)?;
        self.retire_unused_sessions().await;
        self.refresh_health();
        self.embedded
            .applied_epoch
            .fetch_max(epoch, Ordering::Release);
        self.reloads.send_modify(|current| {
            // A pin may have been applied live after this pass read its
            // rows. Never overwrite it with the earlier memory choice.
            if *current == revision || memory == I2pMemory::Disabled {
                self.set_i2p_memory(memory, None);
            }
            *current += 1;
        });
        Ok(())
    }
    /// Rings when a saved configuration is loaded or an equal-sized
    /// router memory choice is applied in place.
    pub fn reloads(&self) -> tokio::sync::watch::Receiver<u64> {
        self.reloads.subscribe()
    }
    /// Whether proxy `profile` carries a usenet server's route as loaded: a
    /// leg of it names the proxy, a chain through it, or a pool it is a
    /// member of.
    pub fn feeds_servers(&self, profile: u32) -> bool {
        let config = self.configuration.read().expect("network configuration");
        let names = |rung: &Rung| match rung {
            Rung::Proxy { id } => *id == profile,
            Rung::Chain { ids } => ids.contains(&profile),
            Rung::Pool { id } => config
                .pools
                .get(id)
                .is_some_and(|pool| pool.member_ids.contains(&profile)),
        };
        config
            .consumer_labels
            .iter()
            .filter(|(consumer, ..)| matches!(consumer, Consumer::Server(_) | Consumer::Post(_)))
            .filter_map(|(consumer, ..)| config.policies.get(consumer))
            .any(|policy| {
                policy.route().legs.iter().any(|leg| match &leg.path {
                    LegPath::Direct => false,
                    LegPath::Ladder { rungs, .. } => rungs.iter().any(names),
                })
            })
    }
    // Adds `egress` to the configuration as loaded, for tests in other crates
    // that need an egress the database does not hold.
    #[cfg(any(test, feature = "test-support"))]
    pub fn insert_egress_for_tests(&self, egress: EgressInterface) -> Result<(), ReloadError> {
        let mut config = self.configuration.read().unwrap().clone();
        config.egresses.insert(egress.id, egress);
        self.apply_configuration(config)
    }
    /// Refit live tunnels in place. A change in port allowance never
    /// revokes a route or opens a new session.
    pub fn reserve_webrtc_ports(&self, enabled: bool) {
        let mut config = self.configuration.write().expect("network configuration");
        if config.webrtc_ports == enabled {
            return;
        }
        config.set_webrtc_ports(enabled);
        self.rebudget_sessions(&config);
        for route in self.live_routes() {
            for (position, leg) in route
                .legs
                .write()
                .expect("route legs")
                .iter_mut()
                .enumerate()
            {
                leg.warning = config.leg_warning(route.consumer, position).cloned();
            }
        }
    }

    pub fn apply_configuration(&self, mut next: Configuration) -> Result<(), ReloadError> {
        let bootstrap_dns = builtin_dns(&next.profiles)?;
        // Route lookups must see configuration and compiled paths from the same reload.
        let mut configuration = self.configuration.write().expect("network configuration");
        next.set_webrtc_ports(configuration.webrtc_ports);
        let mut staging = Self {
            embedded: self.embedded.clone(),
            router_sockets: self.router_sockets.clone(),
            search_sockets: self.search_sockets.clone(),
            db: self.db.clone(),
            handle: self.handle.clone(),
            configuration: RwLock::new(next.clone()),
            sessions: Mutex::new(self.sessions.lock().expect("network sessions").clone()),
            session_sockets: self.session_sockets.clone(),
            borrowed_sessions: HashMap::new(),
            pools: Arc::new(Mutex::new(
                self.pools.lock().expect("network pools").clone(),
            )),
            routes: Mutex::new(HashMap::new()),
            interfaces: self.interfaces.clone(),
            compiling: true,
            pool_updates: Mutex::new(HashMap::new()),
            poll: Mutex::new(None),
            quota_watch: Mutex::new(None),
            give_backs: self.give_backs.clone(),
            health_inputs: Mutex::new(None),
            torrent_legs: Mutex::default(),
            route_health: self.route_health.clone(),
            probing: self.probing,
            reloads: tokio::sync::watch::Sender::new(0),
            route_names: self.route_names.clone(),
            egress_controls: self.egress_controls.clone(),
            quota_policy: None,
            #[cfg(any(test, feature = "test-support"))]
            fixture_providers: Mutex::new(
                self.fixture_providers
                    .lock()
                    .expect("fixture providers")
                    .clone(),
            ),
        };
        let mut updates = Vec::new();
        let mut removed = Vec::new();
        let mut routes = self.live_routes();
        routes.sort_by_key(|route| route.consumer.key());
        // Legs a sharing consumer took up this reload, by signature.
        let mut shared: HashMap<LegSignature, LiveLeg> = HashMap::new();
        for route in routes {
            let saved = next
                .policies
                .get(&route.consumer)
                .cloned()
                .unwrap_or_else(|| RoutingPolicy::unsaved(route.consumer))
                .route();
            if !next.consumers.contains(&route.consumer)
                || route.consumer.validate_route(&saved).is_err()
            {
                removed.push(route);
                continue;
            }
            let definition = route.consumer.exits(&saved);
            let mut fresh = definition
                .legs
                .iter()
                .enumerate()
                .map(|(position, leg)| {
                    staging.leg(&next, route.consumer, position, leg, route.timeout, None)
                })
                .collect::<Result<Vec<_>, _>>()?;
            {
                let old = route.legs.read().expect("route legs");
                for (position, new) in fresh.iter_mut().enumerate() {
                    // A torrent route's exit keeps its leg wherever it sits
                    // now on the route, as an edit adds or moves rungs.
                    let prior = if route.consumer.shares_legs() {
                        old.iter().find(|prior| prior.signature == new.signature)
                    } else {
                        old.get(position)
                            .filter(|prior| prior.signature == new.signature)
                    };
                    if let Some(prior) = prior {
                        new.share(prior);
                    }
                }
            }
            if route.consumer.shares_legs() {
                for new in &mut fresh {
                    match shared.get(&new.signature) {
                        Some(leg) => new.share(leg),
                        None => {
                            shared.insert(new.signature.clone(), new.clone());
                        }
                    }
                }
            }
            let allocation = Weighted::prepare_update(
                definition,
                fresh
                    .iter()
                    .map(|leg| leg.stage.clone() as Arc<dyn Dialer>)
                    .collect(),
                route.cap.load(std::sync::atomic::Ordering::Acquire),
            )?;
            updates.push((route, fresh, allocation));
        }
        // Everything below commits already validated objects; preparation above never
        // changes live membership, allocations, sessions, or revocation state.
        if !self.probing {
            self.embedded.reconcile(
                &next,
                staging.sessions.get_mut().expect("staged sessions"),
                &self.handle,
            );
        }
        let prior_revisions: HashMap<PoolKey, u64> = self
            .pools
            .lock()
            .expect("network pools")
            .iter()
            .map(|(key, stage)| (*key, stage.revision()))
            .collect();
        *self.sessions.lock().expect("network sessions") =
            std::mem::take(staging.sessions.get_mut().expect("staged sessions"));
        self.rebudget_sessions(&next);
        *self.pools.lock().expect("network pools") =
            std::mem::take(&mut *staging.pools.lock().expect("staged pools"));
        // Pools whose members this reload changed.
        let mut changed_pools = HashSet::new();
        for (key, members) in std::mem::take(staging.pool_updates.get_mut().expect("staged pools"))
        {
            let pool = self.pools.lock().expect("network pools")[&key].clone();
            let revision = pool.revision();
            pool.set_members(members);
            if pool.revision() != revision {
                changed_pools.insert(key);
            }
        }
        let snapshot = self.interfaces();
        let quota_blocked = self.quota_blocked_egresses();
        // A stage goes once no route holds it.
        let mut retired: Vec<Arc<Revocable>> = Vec::new();
        let mut held: Vec<Arc<Revocable>> = Vec::new();
        for (route, fresh, allocation) in updates {
            let mut old = route.legs.write().expect("route legs");
            route.weighted.apply_update(allocation);
            for (position, leg) in fresh.iter().enumerate() {
                route.weighted.set_egress_health(
                    position,
                    next.egress_health(
                        route.consumer,
                        position,
                        leg.definition.egress_id,
                        &snapshot,
                        &quota_blocked,
                    ),
                );
            }
            // A pool leg is blocked only when every member of its pool was.
            // A member edit kept the leg, so its block goes once the pool
            // holds a member that is not blocked.
            for (position, leg) in fresh.iter().enumerate() {
                let unblocked = pool_keys(&next, route.consumer, &leg.definition).any(|key| {
                    changed_pools.contains(&key)
                        && self
                            .pools
                            .lock()
                            .expect("network pools")
                            .get(&key)
                            .is_some_and(|pool| !pool.all_blocked())
                });
                if unblocked {
                    let stage: Arc<dyn Dialer> = leg.stage.clone();
                    route.weighted.unblock(position, &stage);
                }
            }
            retired.extend(old.iter().map(|leg| leg.stage.clone()));
            held.extend(fresh.iter().map(|leg| leg.stage.clone()));
            *old = fresh;
        }
        for route in removed {
            retired.extend(
                route
                    .legs
                    .read()
                    .expect("route legs")
                    .iter()
                    .map(|leg| leg.stage.clone()),
            );
            self.routes
                .lock()
                .expect("network routes")
                .remove(&route.consumer);
        }
        for stage in retired {
            if !held.iter().any(|kept| Arc::ptr_eq(kept, &stage)) {
                stage.revoke();
            }
        }
        // The policy registry already applied rates and quotas on reload.
        if self.quota_policy.is_none() {
            configure_egress_rates(&self.egress_controls, &next);
        }
        // A pool cache owns its member sessions. Drop unused plans before
        // pruning sessions so deleted routes do not retain tunnel buffers.
        let retired_pools = {
            let mut pools = self.pools.lock().expect("network pools");
            let keys: Vec<_> = pools
                .iter()
                .filter(|(_, stage)| Arc::strong_count(stage) == 1)
                .map(|(key, _)| *key)
                .collect();
            keys.into_iter()
                .filter_map(|key| pools.remove(&key))
                .collect::<Vec<_>>()
        };
        for pool in retired_pools {
            pool.set_members(Vec::new());
        }
        if let Some(health) = &self.route_health {
            next.configure_health(health);
        }
        // Every leg kept, and every session on it, names by its route's DNS
        // profile as saved now. A profile, list or route change only swaps
        // the names in the slots; what was answered under a setting that
        // changed goes with the names it was held in.
        self.route_names
            .lock()
            .expect("route names")
            .refresh(&next, bootstrap_dns);
        *configuration = next;
        if !self.probing {
            self.embedded.changed();
        }
        // Only new or re-membered pools warm up, and a pool first dialled
        // whole; an unchanged idle member must not handshake again on every
        // reload. A pool only torrent sessions hold members of warms none.
        for (key, pool) in self.pools.lock().expect("network pools").iter() {
            if prior_revisions.get(key) != Some(&pool.revision()) || pool.unwarmed() {
                pool.prewarm();
            }
        }
        Ok(())
    }
    // Hold every live WireGuard session to the bytes `config` gives it,
    // forget the sessions no longer live, and route their asks to give
    // bytes back to the torrent sessions `config` runs over each.
    fn rebudget_sessions(&self, config: &Configuration) {
        *self
            .give_backs
            .torrent_routes
            .lock()
            .expect("give-back routes") = config.torrent_routes();
        let sessions = self.sessions.lock().expect("network sessions");
        let mut shares = self.session_sockets.lock().expect("session sockets");
        shares.retain(|key, _| sessions.contains_key(key));
        for (path, sockets, _) in shares.values() {
            sockets.set_budget(config.socket_budget(path));
        }
    }
    pub async fn retire_unused_sessions(&self) {
        loop {
            let candidates: Vec<_> = self
                .sessions
                .lock()
                .expect("network sessions")
                .iter()
                .filter(|(_, stage)| Arc::strong_count(stage) == 1)
                .map(|(key, stage)| (key.clone(), stage.clone()))
                .collect();
            let mut removed = false;
            for (key, stage) in candidates {
                if !stage.retire_idle().await {
                    continue;
                }
                let mut sessions = self.sessions.lock().expect("network sessions");
                if sessions
                    .get(&key)
                    .is_some_and(|current| Arc::ptr_eq(current, &stage))
                    && Arc::strong_count(&stage) == 2
                {
                    sessions.remove(&key);
                    removed = true;
                }
            }
            if !removed {
                break;
            }
        }
        let sessions = self.sessions.lock().expect("network sessions");
        self.session_sockets
            .lock()
            .expect("session sockets")
            .retain(|key, _| sessions.contains_key(key));
    }
    pub async fn shutdown(&self) {
        if let Some(task) = self.poll.lock().expect("network health task").take() {
            task.abort();
        }
        if let Some(task) = self.quota_watch.lock().expect("network quota task").take() {
            task.abort();
        }
        if !self.probing {
            // A clean stop needs the old route until relay drain and the
            // final checkpoint finish. Route edits still revoke immediately.
            self.embedded.shutdown_runtime().await;
        }
        for route in self.live_routes() {
            for leg in route.legs.read().expect("route legs").iter() {
                leg.stage.revoke();
            }
        }
        let pools: Vec<_> = self
            .pools
            .lock()
            .expect("network pools")
            .values()
            .cloned()
            .collect();
        for pool in pools {
            pool.shutdown().await;
        }
        let sessions: Vec<_> = self
            .sessions
            .lock()
            .expect("network sessions")
            .values()
            .cloned()
            .collect();
        for session in sessions {
            session.shutdown().await;
        }
    }
}
impl Drop for NetworkRuntime {
    fn drop(&mut self) {
        if !self.compiling && !self.probing {
            self.embedded.unwatch();
        }
        if let Some(task) = self.poll.get_mut().expect("network health task").take() {
            task.abort();
        }
        if let Some(task) = self
            .quota_watch
            .get_mut()
            .expect("network quota task")
            .take()
        {
            task.abort();
        }
    }
}

// Download rates alone, for a runtime without download policies.
// The leg with `signature` that a sharing consumer's live route dials.
fn shared_leg(routes: &[Arc<LiveNetworkRoute>], signature: &LegSignature) -> Option<LiveLeg> {
    routes
        .iter()
        .filter(|route| route.consumer.shares_legs())
        .find_map(|route| {
            route
                .legs
                .read()
                .expect("route legs")
                .iter()
                .find(|leg| leg.signature == *signature)
                .cloned()
        })
}
// The running pools `leg` of `consumer`'s route dials through.
fn pool_keys<'a>(
    config: &'a Configuration,
    consumer: Consumer,
    leg: &'a RouteLeg,
) -> impl Iterator<Item = PoolKey> + 'a {
    let rungs = match &leg.path {
        LegPath::Ladder { rungs, .. } => rungs.as_slice(),
        LegPath::Direct => &[],
    };
    rungs.iter().filter_map(move |rung| match rung {
        Rung::Pool { id } => Some(PoolKey::of(
            config,
            *id,
            leg.egress_id,
            SessionTenant::of(consumer),
        )),
        _ => None,
    })
}

fn configure_egress_rates(
    controls: &weaver_nntp::transfer::ServerTransferRegistry,
    configuration: &Configuration,
) {
    for egress in configuration.egresses.values() {
        controls.configure(
            weaver_nntp::transfer::StableServerId(egress.id),
            crate::servers::transfer_policy::rate_config(egress.download_bps, None),
        );
    }
}

// A leg counts only while its egress has quota left and the route still
// allocates it connections. HOLD keeps an out-of-quota leg's share parked
// instead of handing it on, so with a small cap the legs that have quota
// can be left with none. Without a live route there is no cap to allocate,
// and any leg with quota counts.
pub fn route_has_leg_in_quota(
    route: &Route,
    cap: Option<u16>,
    quota_blocked: &HashSet<u32>,
) -> bool {
    let in_quota: Vec<bool> = route
        .legs
        .iter()
        .map(|leg| !quota_blocked.contains(&leg.egress_id))
        .collect();
    let Some(cap) = cap else {
        return in_quota.contains(&true);
    };
    match route.targets(cap, &in_quota) {
        Ok(targets) => targets
            .iter()
            .zip(&in_quota)
            .any(|(target, in_quota)| *in_quota && *target > 0),
        Err(_) => in_quota.contains(&true),
    }
}

#[cfg(any(test, feature = "test-support"))]
impl NetworkRuntime {
    pub fn install_fixture(&self, id: u32, provider: Arc<dyn TunnelProvider>) {
        assert!(self.sessions.lock().unwrap().is_empty());
        self.fixture_providers.lock().unwrap().insert(id, provider);
    }
}

// The tunnels an I2P proxy's session asks its router for.
fn i2p_session_options(tunnels: I2pTunnels) -> Result<I2pSessionOptions, RouteError> {
    let shape = |quantity: u8, length: u8, variance: i8| {
        TunnelShape::new(quantity.into(), length.into(), variance.into())
            .map_err(RouteError::settings)
    };
    Ok(I2pSessionOptions {
        inbound: shape(
            tunnels.inbound_quantity,
            tunnels.inbound_length,
            tunnels.inbound_length_variance,
        )?,
        outbound: shape(
            tunnels.outbound_quantity,
            tunnels.outbound_length,
            tunnels.outbound_length_variance,
        )?,
    })
}

struct Unavailable(weaver_tunnel::Skip);
#[async_trait::async_trait]
impl Dialer for Unavailable {
    // Every dial fails: no leg is reached.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn prepare(&self) -> Result<(), DialError> {
        Err(DialError::Skipped(self.0.clone()))
    }
    async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
        Err(DialError::Skipped(self.0.clone()))
    }
    fn budget(&self) -> Duration {
        Duration::ZERO
    }
    fn describe(&self) -> String {
        self.0.to_string()
    }
    fn unavailable(&self) -> Option<&weaver_tunnel::Skip> {
        Some(&self.0)
    }
}

#[cfg(test)]
mod tunnel_capture_tests {
    use super::tunnel_capture_path;
    use std::ffi::OsStr;
    use std::path::PathBuf;

    #[test]
    fn a_tunnel_is_captured_only_when_the_folder_is_named() {
        assert_eq!(tunnel_capture_path(None, 3), None);
        assert_eq!(tunnel_capture_path(Some(OsStr::new("")), 3), None);
        assert_eq!(
            tunnel_capture_path(Some(OsStr::new("/captures")), 3),
            Some(PathBuf::from("/captures/tunnel-3.pcap"))
        );
    }
}
