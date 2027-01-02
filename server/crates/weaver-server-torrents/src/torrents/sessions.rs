// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One torrent session per distinct route. Categories whose torrents resolve
//! to the same leg share its session; a session lives while its leg is up and
//! holds closed while it is down.

use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use crate::torrents::metrics::SessionSeries;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use weaver_server_disk::store::{Disk, Location};
pub use weaver_torrent::IpRanges;
use weaver_torrent::SessionLimits;
use weaver_torrent::dht::DhtPersistenceConfig;
use weaver_torrent::network::{KernelSockets, Resolver};
use weaver_torrent::upnp::PortMapEvents;
pub use weaver_torrent::upnp::{
    PortMapped, PortmapProtocol, PortmapTransport, Refused as MappingRefused, Unmapped,
};
use weaver_torrent::{
    ConnectionOptions, DhtSessionConfig, HttpClients, Identity, IpFilter, ListenFailed,
    ListenerMode, ListenerOptions, PeerConnectionOptions, Session, SessionOptions, SharedLimits,
    SocketFactory,
};
use weaver_tunnel::pipe::{Dialer, NamesSlot};
use weaver_tunnel::send_buffer::{PeerSends, set_torrent_send_bytes};

use crate::torrents::i2p_dht_nodes::{self, SqlI2pDhtNodes};
use crate::torrents::leg_fault::{BlocklistFetchFault, LegFault};
use crate::torrents::service::fault::StateFault;
use weaver_server_secrets::{LinkFault, PostProcessingSecretsQueries};
use weaver_torrent::I2pDhtNodeStore;

use crate::StateError;
use crate::bandwidth::ClassRates;
use crate::persistence::Database;
use crate::proxies::{
    Consumer, EgressLimitChanges, FetchOptions, LegTenancy, MulticastInterfaces, NetworkRuntime,
    ProxyRuntime, ResolvedBy, RoutingPolicy, SessionOpening, TorrentLeg, TorrentScope, pool_of,
    routed_fetch,
};
#[cfg(test)]
use crate::proxies::{EgressBinding, LegPath, SYSTEM_EGRESS_ID};
#[cfg(test)]
use crate::settings::TorrentLimit;
use crate::settings::{BlocklistSource, TorrentConfig, TorrentEncryption};
use crate::torrents::identity::IDENTITY;
use crate::torrents::naming::{LegNaming, NoNaming, ScopeNaming, TorrentNames};
use crate::torrents::net::{
    Exposure, LegKind, LegNames, LegSockets, PeerTunnels, Shape, tracker_client,
};
use crate::torrents::rate::SessionRates;
#[cfg(test)]
use weaver_server_pipeline::torrents::sessions::connections_within;
pub use weaver_server_pipeline::torrents::sessions::{
    LISTEN_PORTS, RouteDetail, RouteFailure, RouteKey, SharedFault, TorrentRouteReason, leg_key,
    leg_kind, leg_unavailable, member_key, names_on, random_port, session_limits,
};
use weaver_server_pipeline::torrents::sessions::{leg_egress, refused_key};

/// The most sessions that run at once.
pub const MAX_SESSIONS: usize = 8;

/// How long a peer may send nothing before it is dropped. A seed that
/// unchokes and then sends only the odd HAVE is still a seed.
pub const PEER_TIMEOUT: Duration = Duration::from_secs(120);

const SLOTS_KEY: &str = "torrent.session_slots";
const CHOSEN_SSL_PORT_KEY: &str = "torrent.chosen_ssl_port";

mod placement;
pub(crate) use placement::Placements;
pub use placement::RouteTopology;

/// A torrent scope's route as it stands: its exits in order, and the one
/// this plan stands on. A torrent route is one leg; each rung of its ladder
/// is an exit, and so is its direct fallback when it has one. A torrent runs
/// on one exit at a time, and leaves it only when it fails. An exit whose
/// one rung is a pool runs a session on each member, and each torrent on one
/// of them: the exit lists its members, and the plan a torrent runs on is its
/// member's. A route a torrent may not run on is down, for the refusal.
#[derive(Clone, Debug)]
pub struct RoutePlan {
    topology: Arc<RouteTopology>,
    /// The position of the exit this plan stands on: its leg's position on
    /// the scope's live route.
    pub exit: usize,
    pub kind: LegKind,
    pub key: RouteKey,
    /// Why the exit is down, when it is: on a pool exit, while no member is
    /// up. A route's own plan is down only while every exit is.
    pub down: Option<RouteFailure>,
    /// Who resolves the names its sessions look up: the host's DNS on a
    /// direct exit, the exit proxy's naming on a ladder, none when the exit
    /// names no proxy that is configured.
    pub names: Option<ResolvedBy>,
    /// The member this plan's session runs on, on a member's plan.
    pub member: Option<u32>,
}

/// One exit of a torrent route: the session it runs, why it carries nothing
/// now when it does not, who resolves its names, and on a pool exit the
/// members that may carry a session, in the pool's order.
#[derive(Clone, Debug)]
pub struct ExitPlan {
    pub position: usize,
    pub kind: LegKind,
    pub key: RouteKey,
    pub down: Option<RouteFailure>,
    pub names: Option<ResolvedBy>,
    pub members: Vec<MemberPlan>,
}

/// A pool member a route's torrents may run on: its own session's key, why
/// it carries nothing now when it does not, and who resolves its names.
#[derive(Clone, Debug)]
pub struct MemberPlan {
    pub id: u32,
    pub key: RouteKey,
    pub down: Option<RouteFailure>,
    pub names: Option<ResolvedBy>,
}

impl RoutePlan {
    /// The plan of a route of `exits`, standing on its first exit that is
    /// up, or on its first exit, down for its reason, when none is.
    pub fn new(
        scope: TorrentScope,
        policy: RoutingPolicy,
        egress_id: u32,
        exits: Vec<ExitPlan>,
    ) -> Self {
        assert!(!exits.is_empty(), "a torrent route has an exit");
        let topology = Arc::new(RouteTopology::new(scope, policy, egress_id, exits));
        let exit = &topology.exits[topology.first_up.unwrap_or(0)];
        Self {
            exit: exit.position,
            kind: exit.kind.clone(),
            key: exit.key.clone(),
            down: exit.down.clone(),
            names: exit.names,
            member: None,
            topology,
        }
    }

    /// The members of the pool of the exit this plan stands on; none when
    /// that exit is no pool.
    pub fn members(&self) -> &[MemberPlan] {
        &self.exits[self.exit].members
    }

    /// The plan a torrent on the session of `current` and pinned to pool
    /// member `pinned` runs on, and the member it is pinned to from here.
    ///
    /// It stays on its exit while that exit is up; one on none, or whose
    /// exit failed, goes to the first exit that is up, and with none up
    /// holds on its exit, or on the first when it is on none of the route's.
    /// It never moves back to an exit above its own on its own. On a pool
    /// exit it stays on its member while that member is up; one with none,
    /// or whose member failed while another is up, goes to the up member
    /// with the fewest torrents by `load`, the lowest id of those, and with
    /// none up holds on its member. A pin to a member of another of the
    /// route's pools is kept while it runs on an exit with none; a pin to no
    /// member of the route is dropped.
    pub fn place(
        &self,
        current: Option<&RouteKey>,
        pinned: Option<u32>,
        load: impl Fn(&RouteKey) -> usize,
    ) -> (RoutePlan, Option<u32>) {
        let (at, member, pin) = self.stand(current, pinned, |at| {
            // A one-off placement reads current loads. Members are in id
            // order, so the first idle member wins every tie.
            let mut best = None;
            for &i in &self.pools[at].up {
                let count = load(&self.exits[at].members[i].key);
                if best.is_none_or(|(min, _)| count < min) {
                    best = Some((count, i));
                }
                if count == 0 {
                    break;
                }
            }
            best.map(|(_, i)| i)
        });
        (self.on(at, member), pin)
    }

    // Where `place` puts a torrent: the exit's place in `exits`, its member
    // on a pool exit, and the member it is pinned to from here.
    fn stand(
        &self,
        current: Option<&RouteKey>,
        pinned: Option<u32>,
        least_loaded: impl FnOnce(usize) -> Option<usize>,
    ) -> (usize, Option<&MemberPlan>, Option<u32>) {
        let on = current.and_then(|key| self.by_key.get(key).copied());
        let at = on
            .filter(|at| self.exits[*at].down.is_none())
            .or(self.first_up)
            .or(on)
            .unwrap_or(0);
        let exit = &self.exits[at];
        if exit.members.is_empty() {
            let kept = pinned.filter(|id| self.ids.contains(id));
            return (at, None, kept);
        }
        let pool = &self.pools[at];
        let pinned = pinned
            .and_then(|id| pool.by_id.get(&id))
            .or_else(|| current.and_then(|key| pool.by_key.get(key)))
            .map(|&i| &exit.members[i]);
        let member = pinned
            .filter(|member| member.down.is_none())
            .or_else(|| least_loaded(at).map(|i| &exit.members[i]))
            .or(pinned);
        (at, member, member.map(|member| member.id))
    }

    // The plan of the exit at `at`, or of `member`'s session on it.
    fn on(&self, at: usize, member: Option<&MemberPlan>) -> RoutePlan {
        let exit = &self.exits[at];
        RoutePlan {
            exit: exit.position,
            kind: exit.kind.clone(),
            key: member.map_or(&exit.key, |member| &member.key).clone(),
            down: member.map_or(&exit.down, |member| &member.down).clone(),
            names: member.map_or(exit.names, |member| member.names),
            member: member.map(|member| member.id),
            topology: Arc::clone(&self.topology),
        }
    }

    /// Who resolves the names of a torrent on the session of `current` and
    /// pinned to pool member `pinned`, as on the exit `place` puts it on: its
    /// member's naming on a pool exit, the exit's otherwise.
    pub fn names_for(&self, current: Option<&RouteKey>, pinned: Option<u32>) -> Option<ResolvedBy> {
        let (at, member, _) = self.stand(current, pinned, |at| self.pools[at].up.first().copied());
        member.map_or(self.exits[at].names, |member| member.names)
    }

    /// The sessions the route runs, one per exit in order, a pool exit's
    /// one per member: each one's key, why it carries nothing now when it
    /// does not, and who resolves its names.
    pub fn sessions(&self) -> Vec<(RouteKey, Option<RouteFailure>, Option<ResolvedBy>)> {
        self.exits
            .iter()
            .flat_map(|exit| {
                if exit.members.is_empty() {
                    vec![(exit.key.clone(), exit.down.clone(), exit.names)]
                } else {
                    exit.members
                        .iter()
                        .map(|member| (member.key.clone(), member.down.clone(), member.names))
                        .collect()
                }
            })
            .collect()
    }

    /// The keys of every session the route runs: on each exit its members'
    /// on a pool exit, else its own.
    pub fn keys(&self) -> impl Iterator<Item = &RouteKey> {
        self.exits.iter().flat_map(|exit| {
            let own = exit.members.is_empty().then_some(&exit.key);
            own.into_iter()
                .chain(exit.members.iter().map(|member| &member.key))
        })
    }
}

/// A leg made ready for a session.
pub struct OpenLeg {
    pub kind: LegKind,
    pub shape: Shape,
    /// Every socket the session opens: the kernel's on an own-socket leg's
    /// device, else the leg's dialer's.
    pub factory: Arc<dyn SocketFactory>,
    /// Every name the session looks up, on whichever leg: the leg's
    /// dialer's naming, which records each lookup as every other dial does.
    pub names: Arc<dyn Resolver>,
    /// The session's HTTP clients, for its trackers and web seeds.
    pub http: Arc<dyn HttpClients>,
    /// The route's leg the factory dials through, kept while the session
    /// lives.
    pub leg: Option<Arc<TorrentLeg>>,
    /// How each torrent on the session names: by its own route's profile.
    pub naming: Arc<LegNaming>,
    /// The path each of the session's live TCP peer connections rides, on a
    /// leg whose sockets are its dialer's.
    pub tunnels: Option<Arc<PeerTunnels>>,
    /// What the session's TCP peer sockets got of the send buffer they asked
    /// for, and what their writes waited on.
    pub sends: Arc<PeerSends>,
}

impl OpenLeg {
    /// A leg of `kind` over `dialer`, as every session's leg is opened. A
    /// session on an own-socket leg opens the kernel's sockets on the leg's
    /// device and looks its names up through `dialer`; on any other leg its
    /// sockets and names come from `dialer` too, and a ladder's HTTP rides
    /// `bridge`.
    pub fn on(
        kind: LegKind,
        dialer: Arc<dyn Dialer>,
        bridge: Option<crate::proxies::PathBridge>,
        leg: Option<Arc<TorrentLeg>>,
    ) -> Result<Self, LegFault> {
        let (factory, tunnels, sends): (Arc<dyn SocketFactory>, _, _) = if kind.own_sockets() {
            let kernel = KernelSockets::new(kind.bind_device())
                .map_err(|error| LegFault::Kernel(error.into()))?;
            let sends = Arc::<PeerSends>::default();
            (Arc::new(kernel.counting(Arc::clone(&sends))), None, sends)
        } else {
            let stage = leg.as_ref().map(|leg| Arc::clone(&leg.stage));
            let sockets = LegSockets::on_stage(Arc::clone(&dialer), &kind, stage);
            let tunnels = sockets.tunnels();
            let sends = sockets.sends();
            (Arc::new(sockets), Some(tunnels), sends)
        };
        // A leg's web seed transfers ride its own seed bridge, started the
        // first time a web seed is asked. The clients hold the leg weakly, so
        // its drop revokes both bridges without waiting on them; a web seed
        // asked after it fails as a revoked route does.
        let seeds = leg.as_ref().map(|leg| {
            let leg = Arc::downgrade(leg);
            Arc::new(move || {
                leg.upgrade()
                    .ok_or(LegFault::Revoked)?
                    .seed_bridge()
                    .map_err(LegFault::Route)
            }) as crate::torrents::net::SeedBridge
        });
        let http = tracker_client(&kind, Arc::clone(&dialer), bridge, seeds)?;
        let names: Arc<dyn Resolver> = Arc::new(LegNames(Arc::clone(&dialer)));
        Ok(Self {
            shape: kind.shape(Some(&dialer)),
            factory,
            naming: Arc::new(LegNaming::new(
                kind.clone(),
                Arc::clone(&dialer),
                leg.clone(),
                Arc::clone(&names),
                Arc::clone(&http),
            )),
            http,
            names,
            kind,
            leg,
            tunnels,
            sends,
        })
    }
}

/// Where routes come from.
#[async_trait::async_trait]
pub trait Routes: Send + Sync {
    /// Set aside extra WebRTC ports where routes use a shared tunnel.
    fn reserve_webrtc_ports(&self, _enabled: bool) {}
    fn plan(&self, scope: TorrentScope) -> RoutePlan;
    /// Why `plan`'s leg may carry nothing now, when it may not: its egress
    /// is down, gone, or out of quota. A route plans down for the same.
    fn leg_down(&self, plan: &RoutePlan) -> Option<RouteFailure>;
    /// Open `plan`'s leg for a session of at most `peers` peers.
    async fn open(&self, plan: &RoutePlan, peers: usize) -> Result<OpenLeg, LegFault>;
    /// `plan`'s scope runs on a member session another scope opened: start
    /// the scope's own route, so the session lives on in its pool after the
    /// opener's route leaves the member.
    fn join(&self, _plan: &RoutePlan, _peers: usize) {}
    /// `plan`'s leg holds a session being built, for as long as what is
    /// returned lives: the leg reads as opening meanwhile. Nothing to hold
    /// by default.
    fn opening(&self, _plan: &RoutePlan) -> Option<Arc<LegTenancy>> {
        None
    }
    /// The slot the lookups of `plan`'s torrents name by on its leg; none
    /// when they name as the leg does.
    fn scope_names(&self, _plan: &RoutePlan) -> Option<Arc<NamesSlot>> {
        None
    }
    /// The blocklist at `url`, which every route's session shares.
    async fn fetch_blocklist(&self, url: &reqwest::Url) -> Result<IpRanges, BlocklistFetchFault>;
    /// What egress `egress_id` lets its sessions move at now: its own caps
    /// under its quota state. No limit by default.
    fn egress_rates(&self, _egress_id: u32) -> ClassRates {
        ClassRates::default()
    }
    /// What rings as an egress's caps or quota state may change; none when
    /// no egress limits torrents.
    fn egress_limit_changes(&self) -> Option<EgressLimitChanges> {
        None
    }
    /// The other user of each egress's upload allowance, posting; none
    /// when nothing else uploads.
    fn upload_partner(&self) -> Option<Arc<dyn crate::bandwidth::upload::UploadPartner>> {
        None
    }
    /// What rings as the host's interfaces change as multicast sees them;
    /// none when nothing watches them.
    fn interface_changes(&self) -> Option<tokio::sync::watch::Receiver<MulticastInterfaces>> {
        None
    }
    /// What rings as the routes take a saved configuration again; none when
    /// nothing reloads them.
    fn reloads(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }
}

/// Routes as the network runtime resolves them.
pub struct NetworkRoutes {
    proxies: Arc<ProxyRuntime>,
    timeout: Duration,
}

impl NetworkRoutes {
    pub fn new(proxies: Arc<ProxyRuntime>, timeout: Duration) -> Self {
        Self { proxies, timeout }
    }

    fn network(&self) -> &NetworkRuntime {
        &self.proxies.network
    }

    // The exits of `consumer`'s valid torrent route, in order, on egress
    // `egress_id`. An exit is down while its egress is, while its path can
    // carry nothing as saved, and on a pool while no member is up. A proxy
    // or chain exit whose hops fail now reads down too, but only while
    // another exit is up: a route of one exit never moves for it, and with
    // every exit failing the torrents stay where they are.
    fn exits(
        &self,
        consumer: Consumer,
        route: &crate::proxies::Route,
        egress_id: u32,
    ) -> Vec<ExitPlan> {
        let network = self.network();
        let unavailable = route
            .legs
            .first()
            .and_then(|leg| leg_unavailable(network, leg.egress_id));
        let exits = consumer.exits(route);
        let mut failing = Vec::with_capacity(exits.legs.len());
        let mut planned: Vec<ExitPlan> = exits
            .legs
            .iter()
            .enumerate()
            .map(|(position, leg)| {
                let mut members = Vec::new();
                let down = match pool_of(&leg.path) {
                    // A path whose every proxy is disabled or gone holds its
                    // exit down: a session on it would carry nothing.
                    None => unavailable
                        .clone()
                        .or_else(|| network.path_unusable(&leg.path).map(RouteFailure::leg_down)),
                    Some(pool) => {
                        let mut members_down = network.pool_members_down(pool, egress_id);
                        members = network
                            .pool_members(pool)
                            .into_iter()
                            .map(|id| MemberPlan {
                                id,
                                key: member_key(network, leg.egress_id, id),
                                down: unavailable.clone().or_else(|| {
                                    members_down.remove(&id).map(RouteFailure::leg_down)
                                }),
                                names: network.resolved_by(consumer, Some(id)),
                            })
                            .collect();
                        // Down while no member is up: for the first member's
                        // reason, or for the pool having none.
                        members.iter().all(|member| member.down.is_some()).then(|| {
                            members
                                .first()
                                .and_then(|member| member.down.clone())
                                .unwrap_or_else(|| {
                                    RouteFailure::leg_down(crate::proxies::LegDown::PoolEmpty(pool))
                                })
                        })
                    }
                };
                failing.push(match &leg.path {
                    crate::proxies::LegPath::Ladder { rungs, .. } => match rungs.as_slice() {
                        [rung] => network.rung_failing(egress_id, rung),
                        _ => None,
                    },
                    crate::proxies::LegPath::Direct => None,
                });
                ExitPlan {
                    position,
                    kind: leg_kind(network, leg.egress_id, &leg.path),
                    key: leg_key(network, leg.egress_id, &leg.path),
                    down,
                    names: names_on(network, consumer, &leg.path),
                    members,
                }
            })
            .collect();
        // A failing exit cannot itself be the healthy alternative. One
        // answer therefore applies to every failing exit on this route.
        let alternative = planned
            .iter()
            .zip(&failing)
            .any(|(exit, failing)| exit.down.is_none() && failing.is_none());
        if alternative {
            for (exit, failure) in planned.iter_mut().zip(failing) {
                if exit.down.is_none() {
                    exit.down = failure.map(RouteFailure::leg_down);
                }
            }
        }
        planned
    }
}

#[async_trait::async_trait]
impl Routes for NetworkRoutes {
    fn reserve_webrtc_ports(&self, enabled: bool) {
        self.network().reserve_webrtc_ports(enabled);
    }

    fn plan(&self, scope: TorrentScope) -> RoutePlan {
        // The runtime holds every saved policy, loaded when it is built and
        // again on every reload after a save.
        let consumer = Consumer::Torrent(scope);
        let policy = self.proxies.policy(consumer);
        let route = policy.route();
        let leg = route.legs.first().expect("a policy's route has a leg");
        let network = self.network();
        let egress = leg_egress(network, leg.egress_id);
        let egress_id = egress.as_ref().map_or(leg.egress_id, |egress| egress.id);
        let exits = match crate::proxies::TorrentRouteFault::validate(&route) {
            Err(fault) => vec![ExitPlan {
                position: 0,
                kind: leg_kind(network, leg.egress_id, &leg.path),
                key: refused_key(&route),
                down: Some(TorrentRouteReason::RouteBroken(fault).into()),
                names: names_on(network, consumer, &leg.path),
                members: Vec::new(),
            }],
            Ok(()) => self.exits(consumer, &route, egress_id),
        };
        RoutePlan::new(scope, policy, egress_id, exits)
    }

    fn scope_names(&self, plan: &RoutePlan) -> Option<Arc<NamesSlot>> {
        Some(self.network().torrent_names(plan.scope, plan.egress_id))
    }

    // A pool member's session may be another scope's too: whether its
    // member carries anything is its leg's to say, not one scope's pool.
    fn leg_down(&self, plan: &RoutePlan) -> Option<RouteFailure> {
        leg_unavailable(self.network(), plan.egress_id)
    }

    async fn open(&self, plan: &RoutePlan, peers: usize) -> Result<OpenLeg, LegFault> {
        if plan.kind.own_sockets() {
            let egress = self
                .network()
                .egress_dialer(Consumer::Torrent(plan.scope), plan.egress_id, self.timeout)
                .map_err(LegFault::Route)?;
            return OpenLeg::on(plan.kind.clone(), egress, None, None);
        }
        let peers = u16::try_from(peers).unwrap_or(u16::MAX);
        let leg = match plan.member {
            Some(member) => self.network().torrent_member_leg(
                plan.scope,
                plan.exit,
                member,
                peers,
                self.timeout,
            ),
            None => self
                .network()
                .torrent_leg(plan.scope, plan.exit, peers, self.timeout),
        }
        .map_err(LegFault::Route)?;
        // A leg that reaches I2P carries its HTTP on its I2P, so it starts
        // no bridge.
        let bridge = match plan.kind {
            LegKind::Ladder if leg.i2p().is_none() => Some(leg.bridge().map_err(LegFault::Route)?),
            LegKind::Ladder
            | LegKind::System
            | LegKind::Interface(_)
            | LegKind::SourceAddress(_) => None,
        };
        OpenLeg::on(plan.kind.clone(), leg.dialer(), bridge, Some(leg))
    }

    fn join(&self, plan: &RoutePlan, peers: usize) {
        let peers = u16::try_from(peers).unwrap_or(u16::MAX);
        if let Err(error) = self
            .network()
            .start_torrent_route(plan.scope, peers, self.timeout)
        {
            tracing::debug!(
                route = plan.key.as_str(),
                %error,
                "a joining scope's route did not start"
            );
        }
    }

    fn opening(&self, plan: &RoutePlan) -> Option<Arc<LegTenancy>> {
        Some(self.network().tenant_torrent(
            Consumer::Torrent(plan.scope),
            plan.exit,
            SessionOpening,
        ))
    }

    fn egress_rates(&self, egress_id: u32) -> ClassRates {
        self.network().torrent_egress_rates(egress_id)
    }

    fn egress_limit_changes(&self) -> Option<EgressLimitChanges> {
        self.network().egress_limit_changes()
    }

    fn upload_partner(&self) -> Option<Arc<dyn crate::bandwidth::upload::UploadPartner>> {
        self.network().upload_partner()
    }

    fn interface_changes(&self) -> Option<tokio::sync::watch::Receiver<MulticastInterfaces>> {
        Some(self.network().interface_changes())
    }

    fn reloads(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.network().reloads())
    }

    // Fetched once for every route, so on Default outbound, which carries
    // what Weaver fetches that no one consumer does; bounded like a fetched
    // torrent. No torrent's traffic, so Weaver names itself.
    async fn fetch_blocklist(&self, url: &reqwest::Url) -> Result<IpRanges, BlocklistFetchFault> {
        let options = FetchOptions {
            label: "blocklist",
            timeout: Duration::from_secs(60),
            redirects: 10,
            user_agent: IDENTITY.user_agent(),
            https_only: false,
            allow_private_network: self.proxies.allow_private_network(),
        };
        let response = routed_fetch(
            &self.proxies,
            Consumer::Outbound,
            url,
            &options,
            |request, _, _| request,
        )
        .await
        .map_err(BlocklistFetchFault::Fetch)?;
        if !response.status().is_success() {
            return Err(BlocklistFetchFault::Status(response.status()));
        }
        let limit =
            weaver_server_base::security::RuntimeSecurityConfig::from_env_or_default_for_tests()
                .nzb_decompressed_limit_bytes;
        let body = crate::proxies::read_body(response, limit)
            .await
            .map_err(BlocklistFetchFault::Body)?;
        IpRanges::create_from_stream(&mut std::io::Cursor::new(body))
            .await
            .map_err(|error| BlocklistFetchFault::List(error.into()))
    }
}

/// What every session shares while the process runs. The rest of what a
/// session opens with is the torrent settings', read as they stand.
#[derive(Clone, Debug)]
pub struct SessionEnv {
    /// Each session keeps its state in a directory of its own under here,
    /// unless the settings name another.
    pub root: PathBuf,
}

impl SessionEnv {
    /// The sessions of a server, under its data directory.
    pub fn of(config: &crate::settings::Config) -> Self {
        Self {
            root: PathBuf::from(&config.data_dir).join("torrents"),
        }
    }

    /// Where the sessions keep their state under `torrent`.
    fn root_of(&self, torrent: &TorrentConfig) -> PathBuf {
        torrent
            .session_dir
            .clone()
            .unwrap_or_else(|| self.root.clone())
    }
}

/// What a session on a leg of `shape` takes from the settings when it opens
/// and cannot take while open: where it keeps its state, the port it binds,
/// the port it announces, whether it maps its port, the transports it
/// listens on and dials with, and the peer sources it runs. Settings that
/// now give another re-open it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Opening {
    shape: Shape,
    root: PathBuf,
    base_port: Option<u16>,
    announce_port: Option<u16>,
    upnp: bool,
    // TCP and uTP as `transports` gives them for the leg: a protocol the
    // leg cannot carry changes nothing.
    tcp: bool,
    utp: bool,
    // The peer sources the global switches leave the session: its DHT
    // node, local service discovery and peer exchange, each as the leg can
    // carry it.
    dht: bool,
    // None while WebRTC is off. An empty value enables WebRTC without STUN.
    webrtc_stun: Option<String>,
    lsd: bool,
    pex: bool,
}

/// The external port a session on a leg of `shape`, listening on `port`
/// under `torrent`, asks a gateway to map, when it maps at all: its own
/// listen port, whatever announce port is set (libtorrent
/// `session_impl::map_port`, session_impl.cpp:2375-2390).
fn maps(torrent: &TorrentConfig, shape: Shape, port: u16) -> Option<u16> {
    (shape.listen && shape.upnp && torrent.upnp).then_some(port)
}

impl Opening {
    fn of(env: &SessionEnv, torrent: &TorrentConfig, shape: Shape) -> Self {
        let (_, tcp, utp) = transports(torrent, shape);
        Self {
            tcp,
            utp,
            shape,
            root: env.root_of(torrent),
            base_port: (shape.listen || shape.dht).then_some(torrent.base_port),
            announce_port: torrent.announce_port.filter(|_| shape.listen),
            upnp: shape.listen && shape.upnp && torrent.upnp,
            dht: runs_dht(torrent, shape),
            webrtc_stun: torrent.webrtc.then(|| torrent.stun_server.clone()),
            lsd: torrent.lsd && runs_local_discovery(shape),
            pex: torrent.pex,
        }
    }
}

/// Every address of the host, as one IP: IPv6's when it can be bound, else
/// IPv4's.
pub fn unspecified(binds: impl Fn(IpAddr) -> bool) -> IpAddr {
    let v6 = IpAddr::V6(Ipv6Addr::UNSPECIFIED);
    if binds(v6) {
        v6
    } else {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    }
}

fn binds(ip: IpAddr) -> bool {
    TcpListener::bind(SocketAddr::new(ip, 0)).is_ok()
}

/// How the session treats peer encryption.
fn apply_encryption(options: &mut SessionOptions, policy: TorrentEncryption) {
    options.encryption = encryption_policy(policy);
}

/// The engine's policy for `policy`, a session's or a torrent's.
pub(crate) const fn encryption_policy(
    policy: TorrentEncryption,
) -> weaver_torrent::EncryptionPolicy {
    match policy {
        TorrentEncryption::Allowed => weaver_torrent::EncryptionPolicy::Allow,
        TorrentEncryption::Preferred => weaver_torrent::EncryptionPolicy::Prefer,
        TorrentEncryption::Require => weaver_torrent::EncryptionPolicy::Require,
        TorrentEncryption::Disabled => weaver_torrent::EncryptionPolicy::Disabled,
    }
}

/// How a session on a leg of `shape` takes and reaches peers under the
/// global transports of `torrent`: the transports it turns on that the leg
/// carries, as libtorrent's `enable_incoming_*` and `enable_outgoing_*` pair
/// them, and the listener for those when the leg listens. A transport the
/// global setting turns off is not listened on, and its torrents do not dial
/// it. A session left with neither fails to build, and its route holds
/// closed.
fn transports(torrent: &TorrentConfig, shape: Shape) -> (Option<ListenerMode>, bool, bool) {
    let tcp = torrent.transports.tcp;
    let utp = torrent.transports.utp && shape.utp;
    let mode = match (tcp, utp) {
        (true, true) => Some(ListenerMode::TcpAndUtp),
        (false, true) => Some(ListenerMode::UtpOnly),
        (true, false) => Some(ListenerMode::TcpOnly),
        (false, false) => None,
    };
    (mode.filter(|_| shape.listen), tcp, utp)
}

/// The peer transports a session uses, as its opening line names them: TCP
/// when its settings ask for it, uTP when it holds a uTP socket.
fn transport_names(tcp: bool, utp: bool) -> &'static str {
    match (tcp, utp) {
        (true, true) => "tcp+utp",
        (true, false) => "tcp",
        (false, true) => "utp",
        (false, false) => "none",
    }
}

/// The options of a session on `leg`, listening on `port` when it listens,
/// under the torrent settings `torrent` and the IP filter made of them, that
/// names itself as `opener`'s client where it names a client for all its
/// torrents: its DHT node and its gateway mappings.
pub fn session_options(
    leg: &OpenLeg,
    port: u16,
    dir: &Path,
    peers: usize,
    torrent: &TorrentConfig,
    ip_filter: IpFilter,
    opener: &Identity,
) -> SessionOptions {
    let shape = leg.shape;
    let listen_ip = leg.kind.listen_ip().unwrap_or_else(|| unspecified(binds));
    let (mode, _, _) = transports(torrent, shape);
    let limits = session_limits(torrent);
    let mut options = SessionOptions {
        // A stream-only leg still returns a placeholder UDP tracker socket.
        // A successful bind there says nothing about WebRTC availability.
        webrtc: torrent.webrtc,
        webrtc_datagrams: shape.datagrams,
        stun_server: torrent.stun_server.clone(),
        dht: runs_dht(torrent, shape).then(|| DhtSessionConfig {
            bootstrap_addrs: Some(torrent.dht_bootstrap_nodes()),
            port: Some(port),
            persistence: Some(DhtPersistenceConfig {
                dump_interval: None,
                config_filename: dir.join("dht.json"),
            }),
        }),
        bind_device_name: leg.kind.bind_device().map(str::to_owned),
        disable_trackers: false,
        fastresume: false,
        persistence: None,
        identity: Some(opener.same_client()),
        listen: mode.map(|mode| ListenerOptions {
            mode,
            listen_addr: SocketAddr::new(listen_ip, port),
            enable_upnp_port_forwarding: shape.upnp && torrent.upnp,
            announce_port: torrent.announce_port,
            ..ListenerOptions::default()
        }),
        // Peers are dialed by the session's own sockets or by the leg's
        // factory, never by a proxy URL of the session's. A tracker rule may
        // dial a transport the global setting turns off, so the session
        // keeps a dialer for each the leg carries; each dial's order alone
        // says which it uses. A uTP socket the global setting does not
        // listen on is bound by the first dial that takes uTP, so a session
        // no rule dials uTP from sends no datagram.
        connect: Some(ConnectionOptions {
            enable_tcp: true,
            enable_utp: Some(shape.utp),
            utp_on_demand: !torrent.transports.utp,
            peer_opts: Some(PeerConnectionOptions {
                read_write_timeout: Some(PEER_TIMEOUT),
                ..PeerConnectionOptions::default()
            }),
        }),
        peer_limit: Some(peers.max(1)),
        connections_limit: limits.connections_limit,
        unchoke_slots_limit: limits.unchoke_slots_limit,
        connection_speed: limits.connection_speed,
        dial_orders: torrent.transports.dial_orders(),
        allow_multiple_connections_per_ip: torrent.allow_multiple_connections_per_ip,
        tracker_stopped_timeout: Some(Duration::from_secs(
            torrent.stop_tracker_timeout_secs.into(),
        )),
        ip_filter,
        disable_local_service_discovery: !(torrent.lsd && runs_local_discovery(shape)),
        disable_pex: !torrent.pex,
        resolver: Some(Arc::clone(&leg.names)),
        http_client: Some(leg.http.clone()),
        ..SessionOptions::new(Arc::clone(&leg.factory))
    };
    apply_encryption(&mut options, torrent.encryption);
    options
}

/// Whether a session on a leg of `shape` runs a DHT node under `torrent`:
/// only while the global switch is on (libtorrent `enable_dht`) and the leg
/// carries one.
pub(crate) const fn runs_dht(torrent: &TorrentConfig, shape: Shape) -> bool {
    torrent.dht && shape.dht
}

/// Whether a session on a leg of `shape` can run local service discovery:
/// only one whose sockets are its own. Its groups are on the local network,
/// which a proxy or a tunnel does not reach.
pub(crate) const fn runs_local_discovery(shape: Shape) -> bool {
    shape.own_sockets
}

/// A session whose local service discovery can join its groups again.
pub(crate) trait LocalDiscovery: Send + Sync + 'static {
    fn rejoin_local_discovery(&self) -> anyhow::Result<()>;
}

impl LocalDiscovery for Session {
    fn rejoin_local_discovery(&self) -> anyhow::Result<()> {
        Session::rejoin_local_discovery(self)
    }
}

/// Joins local service discovery's groups again on the interfaces up now,
/// for each of the `open` sessions, by route and leg shape, that runs it;
/// the others are left alone. The joins run together off the async
/// threads. One that fails is logged, and that session keeps the groups it
/// joined before.
pub(crate) async fn rejoin_local_discovery<S: LocalDiscovery>(
    open: Vec<(RouteKey, Shape, Arc<S>)>,
) {
    let rejoining: Vec<_> = open
        .into_iter()
        .filter(|(_, shape, _)| runs_local_discovery(*shape))
        .map(|(key, _, session)| (key, session))
        .collect();
    if rejoining.is_empty() {
        return;
    }
    let joined = tokio::task::spawn_blocking(move || {
        for (key, session) in rejoining {
            match session.rejoin_local_discovery() {
                Ok(()) => tracing::debug!(
                    route = key.as_str(),
                    "local service discovery joined again on the interfaces up now"
                ),
                Err(error) => tracing::warn!(
                    route = key.as_str(),
                    error = format!("{error:#}"),
                    "local service discovery could not join again; it keeps the interfaces it had"
                ),
            }
        }
    })
    .await;
    if let Err(error) = joined {
        tracing::warn!(%error, "local service discovery's rejoin did not finish");
    }
}

/// Runs `run` once for each time `changes` rings, until its sender goes:
/// every change that rang since the last run is taken by the next one.
pub(crate) async fn each_change<T, F, Run>(mut changes: tokio::sync::watch::Receiver<T>, mut run: F)
where
    F: FnMut() -> Run,
    Run: std::future::Future<Output = ()>,
{
    while changes.changed().await.is_ok() {
        changes.borrow_and_update();
        run().await;
    }
}

/// Why a session could not be had.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    #[error("at most {MAX_SESSIONS} torrent routes can be in use at once")]
    Cap,
    #[error("route down: {}", .0.message())]
    RouteDown(RouteFailure),
    #[error("{}", .0.message())]
    Build(RouteFailure),
}

/// Why a session whose leg was revoked under it holds closed.
const REVOKED: RouteFailure = RouteFailure {
    reason: TorrentRouteReason::LegRevoked,
    detail: None,
};

enum Slot {
    Open {
        session: Arc<Session>,
        leg: Option<Arc<TorrentLeg>>,
        // How each torrent on the session names.
        naming: Arc<LegNaming>,
        port: u16,
        // The external port its session asks a gateway to map, when it maps.
        maps: Option<u16>,
        // The route plan it opened under, whose leg it runs on.
        plan: RoutePlan,
        mappings: PortMappings,
        opening: Box<Opening>,
        // The path each of its live TCP peer connections rides.
        tunnels: Option<Arc<PeerTunnels>>,
        // What its TCP peer sockets were granted and waited on.
        sends: Arc<PeerSends>,
    },
    // `failed` when it holds closed because its session could not be built.
    Held {
        reason: RouteFailure,
        kind: LegKind,
        failed: bool,
    },
    // Its session is being built, off the slots' lock: `done` closes once
    // that build ends, whether it opened or not. `last` is why the route
    // held closed before, which a build that fails for the same says once;
    // `failed` when that was a build that failed, which the route reads as
    // until this build says otherwise.
    Opening {
        kind: LegKind,
        done: tokio::sync::watch::Receiver<()>,
        last: Option<RouteFailure>,
        failed: bool,
    },
}

// Why a build ended unfinished: its leg was revoked under it, with why
// when its pool member went from under it.
fn abandoned(detail: Option<crate::proxies::LegDown>) -> RouteFailure {
    detail.map_or(REVOKED, |detail| {
        RouteFailure::with_detail(TorrentRouteReason::LegRevoked, RouteDetail::Down(detail))
    })
}

/// Why a route whose session is being built has none yet.
pub(crate) const OPENING: RouteFailure = RouteFailure {
    reason: TorrentRouteReason::Opening,
    detail: None,
};

impl Slot {
    // Whether the slot's session is being built now: a build whose opener
    // went away before it ended left the slot to the next one.
    fn building(&self) -> bool {
        matches!(self, Self::Opening { done, .. } if done.has_changed().is_ok())
    }

    // The slot's session, while it runs.
    fn running(&self) -> Option<&Arc<Session>> {
        match self {
            Self::Open { session, .. } if self.held().is_none() => Some(session),
            _ => None,
        }
    }

    // The kind of leg the slot's route runs on.
    fn kind(&self) -> &LegKind {
        match self {
            Self::Open { plan, .. } => &plan.kind,
            Self::Held { kind, .. } | Self::Opening { kind, .. } => kind,
        }
    }

    // Why the slot's session does not run, when it does not: it is being
    // built, it is held closed, the leg it opened on has been revoked under
    // it, or the pool member that leg holds went from under it or is
    // blocked.
    fn held(&self) -> Option<RouteFailure> {
        match self {
            Self::Held { reason, .. } => Some(reason.clone()),
            // A route opening again after its session could not be built
            // reads as that cause until the build ends: a tunnel that cannot
            // come up keeps the reason it gave, not a turn as opening.
            Self::Opening {
                last: Some(last),
                failed: true,
                ..
            } => Some(last.clone()),
            Self::Opening { .. } if self.building() => Some(OPENING),
            Self::Opening { last, .. } => Some(
                last.clone()
                    .unwrap_or_else(|| TorrentRouteReason::NotAskedToOpen.into()),
            ),
            Self::Open { leg: Some(leg), .. } => match leg.member_down() {
                Some(reason) if leg.stage.is_revoked() => Some(RouteFailure::with_detail(
                    TorrentRouteReason::LegRevoked,
                    RouteDetail::Down(reason),
                )),
                Some(reason) => Some(RouteFailure::leg_down(reason)),
                None => leg.stage.is_revoked().then_some(REVOKED),
            },
            Self::Open { .. } => None,
        }
    }
}

/// The last report of each of a session's port mappings, one for each
/// mapper, protocol and listen port, kept as the mappers make them.
#[derive(Clone)]
struct PortMappings(Arc<tokio::sync::watch::Sender<Vec<PortMapped>>>);

impl Default for PortMappings {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::watch::Sender::new(Vec::new())))
    }
}

impl PortMappings {
    fn record(&self, event: PortMapped) {
        self.0.send_modify(|mappings| {
            match mappings.iter_mut().find(|mapping| {
                mapping.transport == event.transport
                    && mapping.protocol == event.protocol
                    && mapping.local_port == event.local_port
            }) {
                Some(mapping) => *mapping = event,
                None => mappings.push(event),
            }
        });
    }

    fn get(&self) -> Vec<PortMapped> {
        self.0.borrow().clone()
    }

    // Where a session sends its mappers' reports: each is kept as it
    // arrives, until the session lets go of the sender.
    fn follow(&self) -> PortMapEvents {
        let (events, mut reports) = tokio::sync::mpsc::unbounded_channel();
        let mappings = self.clone();
        tokio::spawn(async move {
            while let Some(event) = reports.recv().await {
                mappings.record(event);
            }
        });
        events
    }
}

/// The address trackers see one open session at, read as its exposure
/// reads it, without the sessions' lock.
#[derive(Clone)]
pub struct TrackerAddress {
    session: Weak<Session>,
    mappings: PortMappings,
}

impl TrackerAddress {
    /// The address now, once one is known; none once the session is gone.
    pub fn get(&self) -> Option<IpAddr> {
        let session = self.session.upgrade()?;
        Exposure::address_of(&session, &self.mappings.0.borrow())
    }
}

/// A session as consumers read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionView {
    pub key: RouteKey,
    pub kind: LegKind,
    /// The listen port, while open.
    pub port: Option<u16>,
    /// The address the session listens on, while open and listening: TCP's,
    /// and uTP's when `utp`.
    pub listen: Option<SocketAddr>,
    pub utp: bool,
    /// The last report of each of its port mappings.
    pub mappings: Vec<PortMapped>,
    /// Its address as the internet sees it, of each family it knows one for.
    pub external: Vec<IpAddr>,
    /// What it shows trackers and peers, while open.
    pub exposure: Option<Exposure>,
    /// Why it holds closed.
    pub held: Option<RouteFailure>,
}

/// The live sessions, by route.
pub struct Sessions {
    routes: Arc<dyn Routes>,
    env: SessionEnv,
    db: Database,
    slots: Arc<tokio::sync::Mutex<BTreeMap<RouteKey, Slot>>>,
    // Updated under the slots lock. An action publishing metrics reads
    // only these samples, never waiting for a route to open.
    samples: Mutex<BTreeMap<RouteKey, SessionSeries>>,
    // Read and written under the slots' lock.
    on: AtomicBool,
    // The torrent settings, and the open sessions that take them as they
    // change.
    config: Arc<Mutex<Configured>>,
    // Held while the blocklist the settings name is loaded, once for every
    // session.
    loading: Arc<tokio::sync::Mutex<()>>,
    // The last settings given whose IP filter the open sessions hold, or
    // whose blocklist did not load, by count.
    applied: Arc<tokio::sync::watch::Sender<u64>>,
    // Held while the stored port slots are read and written.
    port_slots: Arc<Mutex<()>>,
    // The routes whose I2P DHT tables were last swept: the sweep runs again
    // only when they change.
    i2p_dht_swept: Mutex<Option<BTreeSet<RouteKey>>>,
    // The torrents' download rate, laid over every open session.
    rates: SessionRates,
    // The sessions closing off the open path, each until it has stopped.
    closing: Closing,
    // Wakes the follower of the routes when the leg under an open session
    // is revoked.
    revoked: Arc<tokio::sync::Notify>,
    // Told by every session, by the torrent's hash, as an announce table
    // or a metadata fetch's phase changes.
    trackers_changed: weaver_torrent::TrackersChanged,
    // Counts the times the egresses' limits were put in force.
    egress_limits_applied: tokio::sync::watch::Sender<u64>,
    // The connection budget and check turns every session shares, made
    // with the first session: the process has one descriptor limit and
    // one disk however many routes it runs.
    shared_limits: std::sync::OnceLock<SharedLimits>,
    pub(super) webrtc_plan: Option<weaver_server_base::runtime::memory_plan::WebRtcPlan>,
}

impl Sessions {
    pub fn new(routes: Arc<dyn Routes>, env: SessionEnv, db: Database) -> Self {
        let rates = SessionRates::with_partner(routes.upload_partner());
        Self {
            routes,
            env,
            db,
            slots: Arc::default(),
            samples: Mutex::default(),
            on: AtomicBool::new(true),
            config: Arc::default(),
            loading: Arc::default(),
            applied: Arc::new(tokio::sync::watch::Sender::new(0)),
            port_slots: Arc::default(),
            i2p_dht_swept: Mutex::default(),
            rates,
            closing: Closing::default(),
            revoked: Arc::default(),
            trackers_changed: weaver_torrent::TrackersChanged::default(),
            egress_limits_applied: tokio::sync::watch::Sender::new(0),
            shared_limits: std::sync::OnceLock::new(),
            webrtc_plan: None,
        }
    }

    /// Resolves once the leg under an open session has been revoked since
    /// last asked: that session is `outdated` until its route opens again.
    pub async fn revoked(&self) {
        self.revoked.notified().await;
    }

    /// The hashes of the torrents whose announce table on an open session,
    /// or whose metadata fetch's phase on one, changed since last asked,
    /// once there is one.
    pub async fn trackers_changed(&self) -> std::collections::HashSet<weaver_torrent::core::Id20> {
        self.trackers_changed.changed().await
    }

    // Once `leg` is revoked under `session`, or the pool member it holds
    // goes from under it, the session may send no more, and the follower
    // wakes; unless the session stops first.
    fn watch(&self, key: &RouteKey, leg: &TorrentLeg, session: &Arc<Session>) {
        let (key, gone) = (key.clone(), leg.gone());
        let stopped = session.cancellation_token().clone();
        let session = Arc::downgrade(session);
        let revoked = Arc::clone(&self.revoked);
        tokio::spawn(async move {
            tokio::select! {
                detail = gone => {
                    let reason = abandoned(detail);
                    tracing::info!(
                        route = key.as_str(),
                        reason = %reason.message(),
                        "a route's leg was revoked under its open session"
                    );
                    if let Some(session) = session.upgrade() {
                        withhold(&key, &session, &reason);
                    }
                    revoked.notify_one();
                }
                () = stopped.cancelled() => {}
            }
        });
    }

    /// The torrents' download rate across the open sessions.
    pub fn rates(&self) -> &SessionRates {
        &self.rates
    }

    /// Put in force what each egress an open session runs on allows now.
    /// Run whenever an egress's caps or quota state may have changed: the
    /// open sessions take it live, with no restart.
    pub fn apply_egress_limits(&self) {
        self.rates
            .set_egresses(|egress_id| self.routes.egress_rates(egress_id));
        self.egress_limits_applied
            .send_modify(|applied| *applied = applied.wrapping_add(1));
    }

    /// Counts the times the egresses' limits were put in force.
    pub fn egress_limits_applied(&self) -> tokio::sync::watch::Receiver<u64> {
        self.egress_limits_applied.subscribe()
    }

    /// The torrent settings. The open sessions take the limits, the
    /// encryption, connections per address (libtorrent
    /// `allow_multiple_connections_per_ip`, read afresh at each judgment)
    /// and the IP filter at once (libtorrent `session_impl::set_ip_filter`),
    /// the filter once the blocklist it names has loaded; a blocklist that
    /// does not load holds them closed. The transports, the peer sources
    /// (DHT, local discovery, peer exchange), the DHT's bootstrap nodes and
    /// the stopped announce timeout are a session's from when it opens, so
    /// each takes them when its route next opens. The TCP send buffer is
    /// asked for by each peer socket dialed and each listener opened from now
    /// on. A session whose ports,
    /// port mapping, directory, transports or peer sources they change is
    /// `outdated` until it opens again.
    pub fn set_config(&self, config: TorrentConfig) {
        let mut configured = self.configured();
        // After initial configuration the intake switch can turn off
        // while existing sessions still run through a wind-down.
        let active = config.enabled || (configured.given != 0 && self.on());
        self.routes.reserve_webrtc_ports(active && config.webrtc);
        set_torrent_send_bytes(config.tcp_send_buffer_bytes);
        configured.torrent = config;
        configured.given += 1;
        let given = configured.given;
        if configured.lay_over() {
            drop(configured);
            self.applied
                .send_modify(|applied| *applied = given.max(*applied));
            return;
        }
        drop(configured);
        tokio::spawn(refilter(
            Arc::clone(&self.routes),
            Arc::clone(&self.config),
            Arc::clone(&self.slots),
            Arc::clone(&self.loading),
            Arc::clone(&self.applied),
            self.closing.clone(),
            self.db.clone(),
            given,
        ));
    }

    /// Settles once the open sessions hold the IP filter of the settings
    /// last given, or are held closed as its blocklist did not load.
    pub async fn settled(&self) {
        let given = self.configured().given;
        let mut applied = self.applied.subscribe();
        let _ = applied.wait_for(|applied| *applied >= given).await;
    }

    pub fn config(&self) -> TorrentConfig {
        self.configured().torrent.clone()
    }

    fn configured(&self) -> std::sync::MutexGuard<'_, Configured> {
        lock(&self.config)
    }

    // The IP filter `torrent` asks for, its blocklist loaded when it names
    // another than the one loaded; a list that does not load fails the
    // session.
    pub(crate) async fn ip_filter(
        &self,
        torrent: &TorrentConfig,
    ) -> Result<IpFilter, BlocklistFault> {
        let _loading = self.loading.lock().await;
        load_blocklist(&*self.routes, &self.db, &self.config, torrent).await?;
        lock(&self.config)
            .filter_of(torrent)
            .ok_or(BlocklistFault::NotLoaded)
    }

    // The first route's SSL port, the settings' or the one chosen for them,
    // read or chosen off the async threads.
    async fn ssl_base_port(&self, configured: Option<u16>) -> Result<u16, StateFault> {
        if let Some(port) = configured {
            return Ok(port);
        }
        let (db, table) = (self.db.clone(), Arc::clone(&self.port_slots));
        tokio::task::spawn_blocking(move || {
            let _table = table.lock().unwrap_or_else(PoisonError::into_inner);
            chosen_ssl_port(&db)
        })
        .await?
        .map_err(StateFault::from)
    }

    // The route's port slot, read or taken off the async threads.
    async fn port_slot(&self, key: &RouteKey) -> Result<u16, StateFault> {
        let (db, key, table) = (self.db.clone(), key.clone(), Arc::clone(&self.port_slots));
        tokio::task::spawn_blocking(move || {
            let _table = table.lock().unwrap_or_else(PoisonError::into_inner);
            port_slot(&db, &key)
        })
        .await?
        .map_err(StateFault::from)
    }

    /// Give back the port slot of every route not in `existing`: a route
    /// keeps its port while it exists, open or idle.
    pub async fn forget_routes(&self, existing: BTreeSet<RouteKey>) {
        let (db, table) = (self.db.clone(), Arc::clone(&self.port_slots));
        let kept = existing.clone();
        let released = tokio::task::spawn_blocking(move || {
            let _table = table.lock().unwrap_or_else(PoisonError::into_inner);
            release_slots(&db, gone_routes(&kept))
        })
        .await;
        match released {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(error = %error, "could not release torrent port slots");
            }
            Err(error) => {
                tracing::warn!(error = %error, "could not release torrent port slots");
            }
        }
        self.forget_i2p_dht_routes(existing).await;
    }

    // Drops the I2P DHT tables of routes not in `existing`, once per change
    // of the routes. A failed sweep is tried again on the next call.
    async fn forget_i2p_dht_routes(&self, existing: BTreeSet<RouteKey>) {
        let swept = || {
            self.i2p_dht_swept
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        };
        if swept().as_ref() == Some(&existing) {
            return;
        }
        match i2p_dht_nodes::forget_routes(&self.db, &existing).await {
            Ok(()) => *swept() = Some(existing),
            Err(error) => {
                tracing::warn!(error = %error, "could not drop gone routes' I2P DHT nodes");
            }
        }
    }

    // The kept I2P DHT table of a route whose leg carries I2P. A route that
    // opens without it drops its table: its nodes were learned over I2P.
    async fn i2p_dht_nodes(
        &self,
        leg: &OpenLeg,
        route: &RouteKey,
    ) -> Option<Arc<dyn I2pDhtNodeStore>> {
        if leg.factory.i2p().is_none() {
            if let Err(error) = i2p_dht_nodes::forget_route(&self.db, route).await {
                tracing::warn!(error = %error, "could not drop a route's I2P DHT nodes");
            }
            return None;
        }
        match SqlI2pDhtNodes::new(&self.db, route.clone()) {
            Ok(store) => Some(Arc::new(store)),
            Err(reason) => {
                tracing::info!(?reason, "a route's I2P DHT nodes are not kept");
                None
            }
        }
    }

    /// Whether sessions may open.
    pub fn on(&self) -> bool {
        self.on.load(Ordering::Acquire)
    }

    /// Why no route may open, while none may: torrents are off.
    pub fn off(&self) -> Option<RouteFailure> {
        (!self.on()).then(|| TorrentRouteReason::TorrentsDisabled.into())
    }

    /// Let sessions open, or close every one and open none until turned on.
    pub async fn turn(&self, on: bool) {
        {
            let mut slots = self.slots.lock().await;
            self.on.store(on, Ordering::Release);
            if on {
                // A saved wind-down can resume while intake is disabled.
                let configured = self.configured();
                self.routes.reserve_webrtc_ports(configured.torrent.webrtc);
                return;
            }
            self.close_all(std::mem::take(&mut *slots));
        }
        self.closing.all_stopped().await;
        let _configured = self.configured();
        if !self.on() {
            self.routes.reserve_webrtc_ports(false);
        }
    }

    // Close every session of `slots` off the open path: each stops with no
    // lock held, as its trackers hear `stopped`, and holds its ports until
    // it has.
    fn close_all(&self, slots: BTreeMap<RouteKey, Slot>) {
        self.samples().clear();
        self.configured().open.clear();
        for (key, slot) in slots {
            if let Slot::Open {
                session, leg, maps, ..
            } = slot
            {
                let ports = held_ports(&session, maps);
                let moved = moved_off(leg.as_deref());
                self.closing.stop(&key, session, leg, ports, moved);
            }
        }
    }

    pub fn routes(&self) -> &Arc<dyn Routes> {
        &self.routes
    }

    /// Whether `plan`'s route carries DHT. None does while the global switch
    /// is off; else its open session says, and a route with none open yet
    /// has no dialer to ask, so a ladder leg says no.
    pub async fn carries_dht(&self, plan: &RoutePlan) -> bool {
        if !self.config().dht {
            return false;
        }
        match self
            .slots
            .lock()
            .await
            .get(&plan.key)
            .and_then(Slot::running)
        {
            Some(session) => session.get_dht().is_some(),
            None => plan.kind.shape(None).dht,
        }
    }

    /// Whether `session` runs a DHT a torrent may use now: a session opened
    /// before the global switch was turned off keeps its node until its
    /// route opens again, and no torrent finds peers on it meanwhile.
    pub fn runs_dht(&self, session: &Session) -> bool {
        self.config().dht && session.get_dht().is_some()
    }

    /// The open session of `plan`'s route while it runs, taken at once: none
    /// while the route is opening, held or not asked to open, and nothing is
    /// built for it.
    pub async fn running_session(&self, plan: &RoutePlan) -> Option<Arc<Session>> {
        let running = self
            .slots
            .lock()
            .await
            .get(&plan.key)
            .and_then(Slot::running)
            .cloned()?;
        self.joined(plan);
        Some(running)
    }

    /// How a torrent of `plan`'s scope names on `session`: by its route's
    /// profile, through the session's leg. A session no longer open as
    /// `plan`'s route, or a naming that cannot be built, looks nothing up.
    pub async fn scope_naming(&self, plan: &RoutePlan, session: &Arc<Session>) -> ScopeNaming {
        let naming = match self.slots.lock().await.get(&plan.key) {
            Some(Slot::Open {
                session: open,
                naming,
                ..
            }) if Arc::ptr_eq(open, session) => Arc::clone(naming),
            _ => return ScopeNaming::refused(NoNaming::SessionGone),
        };
        naming
            .of(plan.scope, self.routes.scope_names(plan))
            .unwrap_or_else(|error| {
                tracing::warn!(route = plan.key.as_str(), %error, "a torrent route's naming could not be built");
                ScopeNaming::refused(NoNaming::NotBuilt)
            })
    }

    /// Where the address trackers see `session` at is read, while it is open
    /// as `plan`'s route: none for a session no longer open as it.
    pub async fn tracker_address(
        &self,
        plan: &RoutePlan,
        session: &Arc<Session>,
    ) -> Option<TrackerAddress> {
        match self.slots.lock().await.get(&plan.key) {
            Some(Slot::Open {
                session: open,
                mappings,
                ..
            }) if Arc::ptr_eq(open, session) => Some(TrackerAddress {
                session: Arc::downgrade(session),
                mappings: mappings.clone(),
            }),
            _ => None,
        }
    }

    /// A torrent's naming on `session` as `plan`'s scope names.
    pub async fn torrent_names(
        &self,
        plan: &RoutePlan,
        session: &Arc<Session>,
    ) -> Arc<TorrentNames> {
        TorrentNames::new(self.scope_naming(plan, session).await)
    }

    /// The open session of `plan`'s route, built when it is not open yet. A
    /// route that is down holds closed. A session built here names itself as
    /// the client of `opener`, the torrent that opens it, wherever it names a
    /// client for all its torrents; it keeps that client while it is open.
    pub async fn session(
        &self,
        plan: &RoutePlan,
        opener: &Identity,
    ) -> Result<Arc<Session>, SessionError> {
        if let Some(session) = self.running_session(plan).await {
            return Ok(session);
        }
        // The slot is marked as opening and the lock let go while the
        // session is built: a build waits on its leg, which may take as long
        // as a tunnel's handshake, and no reader of the sessions waits on
        // that. An opener that finds the route opening waits for that build
        // and takes what it left: its session, or why it could not be built,
        // which a second build at once would only say again.
        let mut waited = false;
        let (building, last) = loop {
            let mut slots = self.slots.lock().await;
            if let Some(off) = self.off() {
                return Err(SessionError::RouteDown(off));
            }
            if let Some(session) = slots.get(&plan.key).and_then(Slot::running) {
                self.joined(plan);
                return Ok(Arc::clone(session));
            }
            if waited
                && let Some(Slot::Held {
                    reason,
                    failed: true,
                    ..
                }) = slots.get(&plan.key)
            {
                return Err(SessionError::Build(reason.clone()));
            }
            if let Some(Slot::Opening { done, .. }) = slots.get(&plan.key)
                && done.has_changed().is_ok()
            {
                let mut done = done.clone();
                drop(slots);
                let _ = done.changed().await;
                waited = true;
                continue;
            }
            if !slots.contains_key(&plan.key) && slots.len() >= MAX_SESSIONS {
                return Err(SessionError::Cap);
            }
            // A session whose leg was revoked under it stops before its route
            // opens again.
            let (last, failed) = match slots.remove(&plan.key) {
                Some(Slot::Open {
                    session, leg, maps, ..
                }) => {
                    self.closing.close(&plan.key, session, leg, maps);
                    (None, false)
                }
                Some(Slot::Held { reason, failed, .. }) => (Some(reason), failed),
                Some(Slot::Opening { last, failed, .. }) => (last, failed),
                None => (None, false),
            };
            if let Some(reason) = &plan.down {
                slots.insert(
                    plan.key.clone(),
                    Slot::Held {
                        reason: reason.clone(),
                        kind: plan.kind.clone(),
                        failed: false,
                    },
                );
                return Err(SessionError::RouteDown(reason.clone()));
            }
            let (building, done) = tokio::sync::watch::channel(());
            slots.insert(
                plan.key.clone(),
                Slot::Opening {
                    kind: plan.kind.clone(),
                    done,
                    last: last.clone(),
                    failed,
                },
            );
            break (building, last);
        };
        // The peer limit is each torrent's, whatever else is open.
        let peers = self.config().max_peers_total as usize;
        let mappings = PortMappings::default();
        let held_open = self.routes.opening(plan);
        // On the heap: a build holds its options and every step of opening a
        // route, and each caller that may open one would hold all of it. A
        // route's session is built once, never for a torrent that finds it
        // open.
        let built = Box::pin(self.build(plan, opener, peers, &mappings)).await;
        drop(held_open);
        let mut slots = self.slots.lock().await;
        // The slot may have changed while the session was built: torrents
        // turned off, the route held or dropped. What stands now wins, and
        // a session built for a slot no longer this build's stops unused.
        let ours = matches!(
            slots.get(&plan.key),
            Some(Slot::Opening { done, .. }) if done.same_channel(&building.subscribe())
        );
        if !ours {
            let now = self
                .off()
                .or_else(|| slots.get(&plan.key).and_then(Slot::held));
            if let Ok((session, leg, _, maps, _, _, _, _)) = built {
                self.closing.close(&plan.key, session, leg, maps);
            }
            return Err(SessionError::RouteDown(now.unwrap_or(REVOKED)));
        }
        match built {
            Ok((session, leg, port, maps, opening, naming, tunnels, sends)) => {
                self.rates.add(
                    &session,
                    plan.egress_id,
                    self.routes.egress_rates(plan.egress_id),
                );
                self.configured().add(&plan.key, &session);
                // A replacement never inherits the previous session's counters.
                self.samples().remove(&plan.key);
                if let Some(leg) = &leg {
                    self.watch(&plan.key, leg, &session);
                }
                // The port it announces to trackers, 0 for none, and the
                // address it takes peers in on, or none when it takes none,
                // and the transports it takes and reaches peers over.
                let listen = session.listen_addr().map(|addr| addr.to_string());
                tracing::info!(
                    route = plan.key.as_str(),
                    port,
                    announced_port = session.announce_port().unwrap_or(0),
                    listens = listen.as_deref().unwrap_or("no"),
                    transports = transport_names(opening.tcp, session.uses_utp()),
                    "a route's session opened"
                );
                slots.insert(
                    plan.key.clone(),
                    Slot::Open {
                        session: Arc::clone(&session),
                        leg,
                        naming,
                        port,
                        maps,
                        plan: plan.clone(),
                        mappings,
                        opening: Box::new(opening),
                        tunnels,
                        sends,
                    },
                );
                Ok(session)
            }
            // A build its leg was revoked under failed for nothing of the
            // route's own: the route opens again at once on its path as it
            // stands, and reads as opening while it does.
            Err(error) if error.reason == TorrentRouteReason::LegRevoked => {
                slots.insert(
                    plan.key.clone(),
                    Slot::Held {
                        reason: error.clone(),
                        kind: plan.kind.clone(),
                        failed: false,
                    },
                );
                Err(SessionError::RouteDown(error))
            }
            Err(error) => {
                // Logged once for each failure that differs from the one
                // the route was held for before: a route retried for the
                // same cause says nothing more.
                if last.as_ref() != Some(&error) {
                    tracing::warn!(
                        route = plan.key.as_str(),
                        reason = %error.message(),
                        "a route's session could not be opened"
                    );
                }
                slots.insert(
                    plan.key.clone(),
                    Slot::Held {
                        reason: error.clone(),
                        kind: plan.kind.clone(),
                        failed: true,
                    },
                );
                Err(SessionError::Build(error))
            }
        }
    }

    // A member session handed to `plan`'s scope, which may not be the scope
    // that opened it: the scope's own route starts, if it has not, so the
    // session outlives the opener's route while this scope's pool holds the
    // member.
    fn joined(&self, plan: &RoutePlan) {
        if plan.member.is_some() {
            self.routes
                .join(plan, self.config().max_peers_total as usize);
        }
    }

    async fn build(
        &self,
        plan: &RoutePlan,
        opener: &Identity,
        peers: usize,
        mappings: &PortMappings,
    ) -> Result<
        (
            Arc<Session>,
            Option<Arc<TorrentLeg>>,
            u16,
            Option<u16>,
            Opening,
            Arc<LegNaming>,
            Option<Arc<PeerTunnels>>,
            Arc<PeerSends>,
        ),
        RouteFailure,
    > {
        let torrent = self.config();
        let dir = self.env.root_of(&torrent).join(plan.key.as_str());
        Disk::local()
            .create_dir_all(Location::local(&dir))
            .await
            .map_err(|error| {
                RouteFailure::with_detail(
                    TorrentRouteReason::StateDirectoryFailed,
                    RouteDetail::StateDirectory(Arc::new(error.into())),
                )
            })?;
        // A session closing because its route's path changed lets its leg
        // go before this one's leg dials.
        self.closing.moved_released(plan).await;
        let leg = self.routes.open(plan, peers).await.map_err(|fault| {
            RouteFailure::with_detail(
                TorrentRouteReason::LegOpenFailed,
                RouteDetail::Leg(Arc::new(fault)),
            )
        })?;
        // Only a session that binds ports of the host takes a port slot. One
        // whose sockets are all a tunnel's binds its ports there, on the
        // first slot's, and leaves the host's to the routes that bind them.
        let on_host = leg.kind.binds_host_ports();
        let slot = if on_host {
            self.port_slot(&plan.key).await.map_err(|fault| {
                RouteFailure::with_detail(
                    TorrentRouteReason::SessionStateUnreadable,
                    RouteDetail::StoredPorts(Arc::new(fault)),
                )
            })?
        } else {
            0
        };
        let port = slot_port(&torrent, slot)
            .ok_or_else(|| RouteFailure::from(TorrentRouteReason::ListenPortUnavailable))?;
        let opening = Opening::of(&self.env, &torrent, leg.shape);
        // TCP off over a leg that carries no uTP has no way to a peer.
        if !opening.tcp && !opening.utp {
            return Err(TorrentRouteReason::UtpUnavailable.into());
        }
        let ip_filter = self.ip_filter(&torrent).await.map_err(|fault| {
            RouteFailure::with_detail(
                TorrentRouteReason::BlocklistFailed,
                RouteDetail::Blocklist(Arc::new(fault)),
            )
        })?;
        let ssl_port = if torrent.ssl_enabled {
            let base = self
                .ssl_base_port(torrent.ssl_port)
                .await
                .map_err(|fault| {
                    RouteFailure::with_detail(
                        TorrentRouteReason::SessionStateUnreadable,
                        RouteDetail::StoredPorts(Arc::new(fault)),
                    )
                })?;
            let port = base
                .checked_add(slot)
                .ok_or_else(|| RouteFailure::from(TorrentRouteReason::ListenPortUnavailable))?;
            Some(port)
        } else {
            None
        };
        // A session that closed off the open path may still hold one of the
        // ports this one takes, or still have a gateway's mapping of the
        // external port this one maps to remove: only then does it wait, for
        // that session.
        let maps = maps(&torrent, leg.shape, port);
        let on_host_ports = [Some(port), ssl_port].into_iter().filter(|_| on_host);
        self.closing
            .released(plan, on_host_ports.chain([maps]).flatten())
            .await;
        // Nor does it read the route's DHT table before the last session
        // on the route has written it.
        self.closing.table_released(plan).await;
        let mut options = session_options(&leg, port, &dir, peers, &torrent, ip_filter, opener);
        options.i2p_dht_nodes = self.i2p_dht_nodes(&leg, &plan.key).await;
        options.port_map_events = Some(mappings.follow());
        options.trackers_changed = Some(self.trackers_changed.clone());
        options.shared_limits = Some(
            self.shared_limits
                .get_or_init(|| {
                    let shared = SharedLimits::new(
                        session_limits(&torrent),
                        options.connections_slack,
                        options.concurrent_init_limit.unwrap_or(1),
                    );
                    match self.webrtc_plan {
                        Some(plan) => shared.with_webrtc_budget(
                            plan.packets,
                            plan.window,
                            plan.handshakes,
                            plan.signalling,
                        ),
                        None => shared,
                    }
                })
                .clone(),
        );
        // SSL torrents' peers come to a port of the route's own beside its
        // peer port.
        if let Some(listen) = options.listen.as_mut() {
            listen.ssl_listen_port = ssl_port;
        }
        // A build waits on its leg, which may take as long as a tunnel's
        // handshake. A leg revoked meanwhile, its path changed by a save or
        // its pool member gone, ends the build at once: the route opens again
        // on its path as it stands, not once the old one has timed out.
        let built = Session::new_with_opts(dir.join("output"), options);
        let built = match leg.leg.as_ref().map(|leg| leg.gone()) {
            Some(gone) => tokio::select! {
                built = built => built,
                detail = gone => return Err(abandoned(detail)),
            },
            None => built.await,
        };
        match built {
            Ok(session) => {
                if let Some(leg) = &leg.leg {
                    leg.opened(true);
                }
                Ok((
                    session,
                    leg.leg,
                    port,
                    maps,
                    opening,
                    leg.naming,
                    leg.tunnels,
                    leg.sends,
                ))
            }
            // A session that could not open on a leg whose path has a
            // failing hop could not open for that hop: a tunnel that never
            // came up fails the listen, the first thing the session opens
            // on its leg, and the hop's own fault says why. It counts
            // against the pool member the leg holds.
            Err(_) if let Some(hop) = leg.leg.as_ref().and_then(|leg| leg.failing_hop()) => {
                if let Some(leg) = &leg.leg {
                    leg.opened(false);
                }
                Err(RouteFailure::with_detail(
                    TorrentRouteReason::LegOpenFailed,
                    RouteDetail::Hop(hop),
                ))
            }
            Err(error) => {
                let reason = if error.downcast_ref::<ListenFailed>().is_some() {
                    TorrentRouteReason::ListenPortBindFailed
                } else {
                    TorrentRouteReason::SessionBuildFailed
                };
                Err(RouteFailure::with_detail(
                    reason,
                    RouteDetail::Session(Arc::from(
                        Box::<dyn std::error::Error + Send + Sync>::from(error),
                    )),
                ))
            }
        }
    }

    /// The routes whose open session would open otherwise now: its leg was
    /// revoked under it, or the settings as they stand would bind or
    /// announce another port, map it or not, or keep its state elsewhere.
    /// Each opens again once it is dropped.
    /// A session whose leg may not send, revoked, down or out of quota, may
    /// send no more from here on, even before the watch on its leg wakes:
    /// nothing taken off it after this sends its trackers `stopped`.
    pub async fn outdated(&self) -> BTreeSet<RouteKey> {
        let torrent = self.config();
        let slots = self.slots.lock().await;
        slots
            .iter()
            .filter_map(|(key, slot)| {
                let Slot::Open {
                    session, opening, ..
                } = slot
                else {
                    return None;
                };
                if let Some(reason) = self.silenced(slot) {
                    withhold(key, session, &reason);
                }
                (slot.held().is_some()
                    || **opening != Opening::of(&self.env, &torrent, opening.shape))
                .then(|| key.clone())
            })
            .collect()
    }

    // Why `slot`'s session may send nothing more, when it may not: its leg
    // was revoked under it, or is down or out of quota now.
    fn silenced(&self, slot: &Slot) -> Option<RouteFailure> {
        match slot {
            Slot::Open { plan, .. } => slot.held().or_else(|| self.routes.leg_down(plan)),
            Slot::Held { .. } | Slot::Opening { .. } => slot.held(),
        }
    }

    /// The session each route runs now: a torrent attached to another has
    /// lost it, and moves to this one.
    pub async fn running(&self) -> BTreeMap<RouteKey, Arc<Session>> {
        let slots = self.slots.lock().await;
        slots
            .iter()
            .filter_map(|(key, slot)| Some((key.clone(), Arc::clone(slot.running()?))))
            .collect()
    }

    /// The session the route `key` runs now, if it runs one. Nothing is
    /// built or asked to open for it.
    pub async fn running_on(&self, key: &RouteKey) -> Option<Arc<Session>> {
        self.slots
            .lock()
            .await
            .get(key)
            .and_then(Slot::running)
            .cloned()
    }

    /// Every running session with the paths its live TCP peer connections
    /// ride, on a leg whose sockets are its dialer's.
    pub async fn running_on_tunnels(&self) -> BTreeMap<RouteKey, (Arc<Session>, Arc<PeerTunnels>)> {
        let slots = self.slots.lock().await;
        slots
            .iter()
            .filter_map(|(key, slot)| {
                let session = slot.running()?;
                let Slot::Open {
                    tunnels: Some(tunnels),
                    ..
                } = slot
                else {
                    return None;
                };
                Some((key.clone(), (Arc::clone(session), Arc::clone(tunnels))))
            })
            .collect()
    }

    /// Joins local service discovery's groups again on every running
    /// session that runs it, on the interfaces up now.
    pub async fn rejoin_local_discovery(&self) {
        let open: Vec<_> = {
            let slots = self.slots.lock().await;
            slots
                .iter()
                .filter_map(|(key, slot)| {
                    let session = slot.running()?;
                    let Slot::Open { opening, .. } = slot else {
                        return None;
                    };
                    Some((key.clone(), opening.shape, Arc::clone(session)))
                })
                .collect()
        };
        rejoin_local_discovery(open).await;
    }

    /// Starts the IPv6 DHT of every running session whose route now has an
    /// IPv6 address that gives a DHT node, and stops it where the route has
    /// none left (see `Session::follow_ipv6_route`). The routes are asked
    /// off the async threads.
    pub async fn follow_ipv6_routes(&self) {
        let open: Vec<_> = self.running().await.into_iter().collect();
        if open.is_empty() {
            return;
        }
        let asked = tokio::task::spawn_blocking(move || {
            for (key, session) in open {
                match session.follow_ipv6_route() {
                    Some(weaver_torrent::Ipv6RouteChange::Started) => tracing::info!(
                        route = key.as_str(),
                        "the route has an IPv6 address that gives a DHT node: its IPv6 DHT runs"
                    ),
                    Some(weaver_torrent::Ipv6RouteChange::Stopped) => tracing::info!(
                        route = key.as_str(),
                        "the route has no IPv6 address that gives a DHT node: its IPv6 DHT stops"
                    ),
                    None => {}
                }
            }
        })
        .await;
        if let Err(error) = asked {
            tracing::warn!(%error, "the IPv6 DHT check did not finish");
        }
    }

    /// Joins local service discovery again, and starts or stops the IPv6
    /// DHT as its route's addresses change, each time `changes` rings, until its sender
    /// goes. Changes that ring while a run goes on are taken by one more,
    /// on the interfaces up then.
    pub async fn follow_interfaces(
        &self,
        changes: tokio::sync::watch::Receiver<MulticastInterfaces>,
    ) {
        each_change(changes, || async {
            self.rejoin_local_discovery().await;
            self.follow_ipv6_routes().await;
        })
        .await;
    }

    /// Close `key`'s session and hold it closed for `reason`, its route
    /// down: its trackers hear no `stopped` from it.
    pub async fn hold(&self, key: &RouteKey, reason: RouteFailure) {
        let mut slots = self.slots.lock().await;
        let Some(slot) = slots.remove(key) else {
            return;
        };
        let kind = match slot {
            Slot::Open {
                session,
                leg,
                maps,
                plan,
                ..
            } => {
                withhold(key, &session, &reason);
                self.closing.close(key, session, leg, maps);
                plan.kind
            }
            Slot::Held { kind, .. } | Slot::Opening { kind, .. } => kind,
        };
        slots.insert(
            key.clone(),
            Slot::Held {
                reason,
                kind,
                failed: false,
            },
        );
    }

    /// Drop `key`'s session, open or held. The route keeps its port slot,
    /// and may open again at once: the session stops off the open path.
    pub async fn drop_route(&self, key: &RouteKey) {
        let mut slots = self.slots.lock().await;
        self.samples().remove(key);
        self.configured().open.remove(key);
        if let Some(Slot::Open {
            session, leg, maps, ..
        }) = slots.remove(key)
        {
            self.closing.close(key, session, leg, maps);
        }
    }

    pub async fn view(&self, key: &RouteKey) -> Option<SessionView> {
        let slots = self.slots.lock().await;
        slots.get(key).map(|slot| view(key, slot))
    }

    pub async fn views(&self) -> Vec<SessionView> {
        let slots = self.slots.lock().await;
        slots.iter().map(|(key, slot)| view(key, slot)).collect()
    }

    fn samples(&self) -> std::sync::MutexGuard<'_, BTreeMap<RouteKey, SessionSeries>> {
        self.samples.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn series(&self) -> Vec<SessionSeries> {
        self.samples().values().cloned().collect()
    }

    // Sample just the route being joined, once per opening or transition
    // from held. Reusing a running session leaves the tick's sample intact.
    pub(crate) async fn read_attached(&self, key: &RouteKey) {
        let slots = self.slots.lock().await;
        if let Some(slot) = slots.get(key) {
            let running = slot.running().is_some();
            if self
                .samples()
                .get(key)
                .is_some_and(|row| row.open == running)
            {
                return;
            }
            let row = Self::sample(key, slot);
            self.samples().insert(key.clone(), row);
        }
    }

    fn sample(key: &RouteKey, slot: &Slot) -> SessionSeries {
        match (slot, slot.held()) {
            (
                Slot::Open {
                    session,
                    port,
                    sends,
                    ..
                },
                None,
            ) => SessionSeries {
                peer_sends: sends.totals(),
                ..SessionSeries::open(key.as_str(), session, *port)
            },
            _ => SessionSeries::held(key.as_str()),
        }
    }

    /// Each route's session as the exporter reads it: from its counters
    /// while it runs, and as held while it does not. Kept under
    /// the sessions' lock, so of two readings the later kept is the later
    /// taken.
    pub(crate) async fn refresh_series(&self) {
        let slots = self.slots.lock().await;
        let sessions = slots
            .iter()
            .map(|(key, slot)| (key.clone(), Self::sample(key, slot)))
            .collect();
        *self.samples() = sessions;
    }

    pub async fn stop_all(&self) {
        self.close_all(std::mem::take(&mut *self.slots.lock().await));
        self.closing.all_stopped().await;
    }
}

fn lock(config: &Mutex<Configured>) -> std::sync::MutexGuard<'_, Configured> {
    config.lock().unwrap_or_else(PoisonError::into_inner)
}

// The torrent settings, and the sessions open under them.
#[derive(Default)]
struct Configured {
    torrent: TorrentConfig,
    open: BTreeMap<RouteKey, Weak<Session>>,
    // Settings given, counted.
    given: u64,
    // The blocklist last loaded, and where from.
    loaded: Option<(BlocklistSource, Arc<IpRanges>)>,
    // The addresses last blocked, and the blocklist and banned entries they
    // were made of: settings that change neither keep the one list, so the
    // sessions are not filtered again.
    blocked: Option<Blocked>,
}

// The blocklist and banned entries a blocked list was made of, and the list.
type Blocked = (Option<Arc<IpRanges>>, Vec<String>, Arc<IpRanges>);

impl Configured {
    // `session` opened, under settings that may have changed while it did.
    fn add(&mut self, key: &RouteKey, session: &Arc<Session>) {
        let torrent = self.torrent.clone();
        let filter = self.filter_of(&torrent);
        if Self::apply(session, &torrent, session_limits(&torrent), filter.as_ref()) {
            self.open.insert(key.clone(), Arc::downgrade(session));
        }
    }

    fn apply(
        session: &Session,
        torrent: &TorrentConfig,
        limits: SessionLimits,
        filter: Option<&IpFilter>,
    ) -> bool {
        if session.cancellation_token().is_cancelled() {
            return false;
        }
        if session.limits() != limits {
            session.set_limits(limits);
        }
        session.set_encryption(encryption_policy(torrent.encryption));
        session.set_allow_multiple_connections_per_ip(torrent.allow_multiple_connections_per_ip);
        session.set_dial_orders(torrent.transports.dial_orders());
        if let Some(filter) = filter {
            session.set_ip_filter(filter.clone());
        }
        true
    }

    // The IP filter `torrent` asks for: the blocklist it names with its
    // banned addresses added (qBittorrent `SessionImpl::processBannedIPs`),
    // once that blocklist is the one loaded.
    fn filter_of(&mut self, torrent: &TorrentConfig) -> Option<IpFilter> {
        let list = match torrent.blocklist_source() {
            None => None,
            Some(source) => match &self.loaded {
                Some((from, list)) if *from == source => Some(Arc::clone(list)),
                _ => return None,
            },
        };
        let blocked = match &self.blocked {
            Some((of, banned, blocked))
                if *banned == torrent.banned_ips
                    && match (of, &list) {
                        (Some(of), Some(list)) => Arc::ptr_eq(of, list),
                        (of, list) => of.is_none() && list.is_none(),
                    } =>
            {
                Arc::clone(blocked)
            }
            _ => {
                let blocked = blocked_by(torrent, list.as_ref());
                self.blocked = Some((list, torrent.banned_ips.clone(), Arc::clone(&blocked)));
                blocked
            }
        };
        Some(filter_over(torrent, blocked))
    }

    // Every open session holds to the settings' limits, encryption,
    // connections per address and dial order and, once the blocklist they name is loaded,
    // to their IP filter; whether it is.
    fn lay_over(&mut self) -> bool {
        let torrent = self.torrent.clone();
        let filter = self.filter_of(&torrent);
        let limits = session_limits(&torrent);
        self.open.retain(|_, session| {
            session
                .upgrade()
                .is_some_and(|session| Self::apply(&session, &torrent, limits, filter.as_ref()))
        });
        filter.is_some()
    }
}

// The addresses `torrent` blocks: `list`, the blocklist it names, with its
// banned addresses added.
fn blocked_by(torrent: &TorrentConfig, list: Option<&Arc<IpRanges>>) -> Arc<IpRanges> {
    let bans = IpRanges::of_inclusive(torrent.banned_ranges());
    match list {
        Some(list) if torrent.banned_ips.is_empty() => Arc::clone(list),
        Some(list) => Arc::new(IpRanges::union([&**list, &bans])),
        None => Arc::new(bans),
    }
}

fn filter_over(torrent: &TorrentConfig, blocked: Arc<IpRanges>) -> IpFilter {
    IpFilter {
        blocked,
        no_privileged_ports: torrent.block_privileged_ports,
        trackers: torrent.filter_trackers,
    }
}

/// The IP filter `torrent` asks for while it names no blocklist; none while
/// it names one, which only the sessions' loader loads.
pub fn unlisted_filter(torrent: &TorrentConfig) -> Option<IpFilter> {
    torrent
        .blocklist_source()
        .is_none()
        .then(|| filter_over(torrent, blocked_by(torrent, None)))
}

/// Why the blocklist the settings name is not in force.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BlocklistFault {
    /// Its URL gave none, as the route's fetch says it.
    #[error("the blocklist did not load: {0}")]
    Fetch(BlocklistFetchFault),
    /// Its file does not read.
    #[error("the blocklist did not load: {0:#}")]
    File(super::service::fault::Shared<anyhow::Error>),
    /// A named secret its URL links cannot be put there.
    #[error("the blocklist did not load: {0}")]
    Secret(LinkFault),
    /// The secrets its URL links were not read.
    #[error("the blocklist did not load: {0}")]
    State(StateFault),
    /// The settings name another than the one loaded.
    #[error("the blocklist did not load")]
    NotLoaded,
    /// No torrent client runs to load it.
    #[error("the blocklist did not load: the torrent client is not running")]
    NoClient,
}

// The URL a stored address that links secrets stands for, with what they hold
// now. It holds them: it is only asked, and is not kept, shown or logged.
async fn linked_url(db: &Database, address: &str) -> Result<reqwest::Url, BlocklistFault> {
    let ids = weaver_server_secrets::address::ids(address);
    let db = db.clone();
    let values = tokio::task::spawn_blocking(move || db.secret_values(&ids))
        .await
        .map_err(|error| BlocklistFault::State(error.into()))?
        .map_err(|error| BlocklistFault::State(error.into()))?;
    let filled =
        weaver_server_secrets::address::filled(address, &values).map_err(BlocklistFault::Secret)?;
    reqwest::Url::parse(&filled).map_err(|_| BlocklistFault::Secret(LinkFault::Unusable))
}

// Load the blocklist `torrent` names into `config`, unless it is the one
// loaded. Called under the loading lock.
async fn load_blocklist(
    routes: &dyn Routes,
    db: &Database,
    config: &Mutex<Configured>,
    torrent: &TorrentConfig,
) -> Result<(), BlocklistFault> {
    let Some(source) = torrent.blocklist_source() else {
        return Ok(());
    };
    if lock(config)
        .loaded
        .as_ref()
        .is_some_and(|(from, _)| *from == source)
    {
        return Ok(());
    }
    let list = match &source {
        BlocklistSource::Http(url) => routes
            .fetch_blocklist(url)
            .await
            .map_err(BlocklistFault::Fetch),
        BlocklistSource::Linked(address) => routes
            .fetch_blocklist(&linked_url(db, address).await?)
            .await
            .map_err(BlocklistFault::Fetch),
        BlocklistSource::File(path) => IpRanges::load_from_file(path)
            .await
            .map_err(|error| BlocklistFault::File(error.into())),
    }?;
    lock(config).loaded = Some((source, Arc::new(list)));
    Ok(())
}

// Settings `given` name a blocklist not loaded: load it, then lay the filter
// of the settings as they stand over the open sessions. A list that does not
// load holds them closed, as it would fail them opening, unless newer
// settings have been given since.
#[allow(clippy::too_many_arguments)]
async fn refilter(
    routes: Arc<dyn Routes>,
    config: Arc<Mutex<Configured>>,
    slots: Arc<tokio::sync::Mutex<BTreeMap<RouteKey, Slot>>>,
    loading: Arc<tokio::sync::Mutex<()>>,
    applied: Arc<tokio::sync::watch::Sender<u64>>,
    closing: Closing,
    db: Database,
    given: u64,
) {
    let loaded = {
        let _loading = loading.lock().await;
        let torrent = lock(&config).torrent.clone();
        load_blocklist(&*routes, &db, &config, &torrent).await
    };
    match loaded {
        Ok(()) => {
            lock(&config).lay_over();
        }
        Err(fault) if lock(&config).given == given => {
            let fault: SharedFault = Arc::new(fault);
            let mut slots = slots.lock().await;
            let open: Vec<RouteKey> = slots
                .iter()
                .filter(|(_, slot)| matches!(slot, Slot::Open { .. }))
                .map(|(key, _)| key.clone())
                .collect();
            for key in open {
                if let Some(Slot::Open {
                    session,
                    leg,
                    maps,
                    plan,
                    ..
                }) = slots.remove(&key)
                {
                    closing.close(&key, session, leg, maps);
                    let reason = RouteFailure::with_detail(
                        TorrentRouteReason::BlocklistFailed,
                        RouteDetail::Blocklist(Arc::clone(&fault)),
                    );
                    slots.insert(
                        key,
                        Slot::Held {
                            reason,
                            kind: plan.kind,
                            failed: false,
                        },
                    );
                }
            }
        }
        Err(_) => {}
    }
    applied.send_modify(|applied| *applied = given.max(*applied));
}

fn view(key: &RouteKey, slot: &Slot) -> SessionView {
    match (slot, slot.held()) {
        (
            Slot::Open {
                session,
                port,
                mappings,
                plan,
                opening,
                ..
            },
            None,
        ) => {
            let mappings = mappings.get();
            SessionView {
                key: key.clone(),
                kind: slot.kind().clone(),
                port: Some(*port),
                listen: session.listen_addr(),
                utp: session.listens_utp(),
                exposure: Some(Exposure::of(session, opening.shape, plan.names, &mappings)),
                mappings,
                external: session.external_ips(),
                held: None,
            }
        }
        (_, held) => SessionView {
            key: key.clone(),
            kind: slot.kind().clone(),
            port: None,
            listen: None,
            utp: false,
            mappings: Vec::new(),
            external: Vec::new(),
            exposure: None,
            held,
        },
    }
}

// The session may send no more: its leg was revoked under it, or its route
// is down. From here on its trackers hear no `stopped` from it, whatever
// stops it or takes a torrent off it.
fn withhold(key: &RouteKey, session: &Session, reason: &RouteFailure) {
    tracing::info!(
        route = key.as_str(),
        reason = ?reason.reason,
        detail = ?reason.detail.as_ref().map(ToString::to_string),
        "a route's session sends its trackers no stopped announce"
    );
    session.withhold_stopped();
}

// Stop a session; its leg's bridge stops with the leg. The leg's stage is
// the route's, and stays. The session's own steps log as it takes them.
async fn close(key: &RouteKey, session: Arc<Session>, leg: Option<Arc<TorrentLeg>>) {
    tracing::info!(route = key.as_str(), "stopping a route's session");
    session.stop().await;
    drop(session);
    drop(leg);
    tracing::info!(route = key.as_str(), "a route's session stopped");
}

/// The sessions stopping off the open path: a route opens again while its
/// last session's trackers hear `stopped` and its port mappings are removed.
/// Each holds its listen ports until it has stopped.
#[derive(Clone, Default)]
struct Closing(Arc<Mutex<Stops>>);

// Several generations of a route may be draining their trackers together.
// Index only the resources each one still holds.
#[derive(Default)]
struct Stops {
    serial: u64,
    active: BTreeMap<u64, Stopping>,
    ports: BTreeSet<(u16, u64)>,
    tables: BTreeSet<(RouteKey, u64)>,
    moved: BTreeSet<u64>,
    // Openers waiting for the same set of revoked legs share a signal.
    barriers: BTreeMap<u64, tokio::sync::watch::Sender<bool>>,
}

impl Stops {
    fn insert(&mut self, stopping: Stopping) -> u64 {
        self.serial += 1;
        let id = self.serial;
        for port in &stopping.ports {
            self.ports.insert((*port, id));
        }
        self.tables.insert((stopping.route.clone(), id));
        if stopping.moved {
            self.moved.insert(id);
        }
        self.active.insert(id, stopping);
        id
    }

    fn moved_barrier(&mut self) -> Option<(RouteKey, tokio::sync::watch::Receiver<bool>)> {
        let last = *self.moved.last()?;
        let signal = self
            .barriers
            .entry(last)
            .or_insert_with(|| tokio::sync::watch::channel(false).0);
        Some((self.active[&last].route.clone(), signal.subscribe()))
    }

    fn finished(&mut self, id: u64) {
        let Some(stopping) = self.active.remove(&id) else {
            return;
        };
        self.tables.remove(&(stopping.route, id));
        for port in stopping.ports {
            self.ports.remove(&(port, id));
        }
        if self.moved.remove(&id) {
            // A waiter only depends on legs present when it arrived.
            while let Some((&last, _)) = self.barriers.first_key_value() {
                if self.moved.first().is_some_and(|first| *first <= last) {
                    break;
                }
                if let Some((_, signal)) = self.barriers.pop_first() {
                    signal.send_replace(true);
                }
            }
        }
    }

    fn holding(&self, ports: &[u16]) -> Vec<(RouteKey, tokio::sync::watch::Receiver<bool>)> {
        let ids: BTreeSet<_> = ports
            .iter()
            .flat_map(|&port| self.ports.range((port, 0)..=(port, u64::MAX)))
            .map(|&(_, id)| id)
            .collect();
        ids.into_iter()
            .map(|id| {
                let entry = &self.active[&id];
                (entry.route.clone(), entry.stopped.clone())
            })
            .collect()
    }
}

// Also release the indexes if the runtime drops a close task.
struct ClosingTask(Closing, u64);

impl Drop for ClosingTask {
    fn drop(&mut self) {
        self.0.lock().finished(self.1);
    }
}

// The ports `session` listens on, and the external port whose mapping it
// removes as it stops, `maps`: a gateway knows a mapping by that port alone.
fn held_ports(session: &Session, maps: Option<u16>) -> Vec<u16> {
    [session.listen_addr(), session.ssl_listen_addr()]
        .into_iter()
        .flatten()
        .map(|addr| addr.port())
        .chain(maps)
        .collect()
}

struct Stopping {
    route: RouteKey,
    ports: Vec<u16>,
    // Its leg was revoked: the route's path changed under it, and a session
    // opening now opens on the path as it stands.
    moved: bool,
    stopped: tokio::sync::watch::Receiver<bool>,
    // Its swarm has stopped: its DHT has written the route's table for the
    // last time.
    swarm: tokio::sync::watch::Receiver<bool>,
}

// Whether a session on `leg` closes because its route's path changed under
// it: the route revokes a leg as the leg changes.
fn moved_off(leg: Option<&TorrentLeg>) -> bool {
    leg.is_some_and(|leg| leg.stage.is_revoked())
}

impl Closing {
    // Stop `session`, which maps `maps` when it maps, in the background.
    fn close(
        &self,
        key: &RouteKey,
        session: Arc<Session>,
        leg: Option<Arc<TorrentLeg>>,
        maps: Option<u16>,
    ) {
        let ports = held_ports(&session, maps);
        let moved = moved_off(leg.as_deref());
        tracing::info!(
            route = key.as_str(),
            ?ports,
            moved,
            "a route's session closes off the open path; the route may open again at once"
        );
        self.stop(key, session, leg, ports, moved);
    }

    // Stop `session`, which holds `ports`, in the background: each of them
    // is held until it has stopped. `moved` when its leg was revoked.
    fn stop(
        &self,
        key: &RouteKey,
        session: Arc<Session>,
        leg: Option<Arc<TorrentLeg>>,
        ports: Vec<u16>,
        moved: bool,
    ) {
        let (stopped, waiting) = tokio::sync::watch::channel(false);
        let (swarm_stopped, swarm) = tokio::sync::watch::channel(false);
        let id = self.lock().insert(Stopping {
            route: key.clone(),
            ports,
            moved,
            stopped: waiting,
            swarm,
        });
        let task = ClosingTask(self.clone(), id);
        let closing = self.clone();
        let key = key.clone();
        let table = (key.clone(), id);
        let swarm = session.swarm_stopped();
        tokio::spawn(async move {
            tokio::join!(close(&key, session, leg), async move {
                swarm.await;
                closing.lock().tables.remove(&table);
                swarm_stopped.send_replace(true);
            });
            drop(task);
            stopped.send_replace(true);
        });
    }

    // Resolves once no session stopping holds any of `ports`.
    async fn released(&self, plan: &RoutePlan, ports: impl Iterator<Item = u16>) {
        let ports: Vec<u16> = ports.filter(|port| *port != 0).collect();
        let holding = self.lock().holding(&ports);
        for (holder, mut stopped) in holding {
            tracing::info!(
                route = plan.key.as_str(),
                holder = holder.as_str(),
                ?ports,
                "a route's session waits on a stopping session to release its port"
            );
            let _ = stopped.wait_for(|stopped| *stopped).await;
            tracing::info!(
                route = plan.key.as_str(),
                holder = holder.as_str(),
                "the stopping session released the port"
            );
        }
    }

    // Resolves once no session whose route's path changed under it is still
    // stopping: its peer streams, listeners and sockets are closed, and its
    // leg let go. Until then the old path's tunnels are in use, and a tunnel
    // the new path brings up with the same key would take the server's
    // session for that key from under them, or wait on it.
    async fn moved_released(&self, plan: &RoutePlan) {
        let barrier = self.lock().moved_barrier();
        if let Some((holder, mut stopped)) = barrier {
            tracing::info!(
                route = plan.key.as_str(),
                holder = holder.as_str(),
                "a route's session waits on a session whose path changed to let its leg go"
            );
            let _ = stopped.wait_for(|stopped| *stopped).await;
        }
    }

    // Resolves once no session of `plan`'s route that is still stopping
    // keeps its swarm: its DHT has written the route's table, which a
    // session opening on the route reads, for the last time. A session that
    // shares none of its ports opens beside it otherwise, reads the table as
    // it stood before that last write, and races it with its own. Only the
    // swarm is waited on, not the trackers' `stopped`, so the route still
    // opens again at once.
    async fn table_released(&self, plan: &RoutePlan) {
        let holding: Vec<_> = {
            let stops = self.lock();
            stops
                .tables
                .range((plan.key.clone(), 0)..=(plan.key.clone(), u64::MAX))
                .map(|(_, id)| stops.active[id].swarm.clone())
                .collect()
        };
        for mut swarm in holding {
            if *swarm.borrow() {
                continue;
            }
            tracing::info!(
                route = plan.key.as_str(),
                "a route's session waits on its stopping session to write its DHT table"
            );
            let _ = swarm.wait_for(|stopped| *stopped).await;
        }
    }

    // Resolves once every session stopping has stopped.
    async fn all_stopped(&self) {
        let waiting: Vec<_> = self
            .lock()
            .active
            .values()
            .map(|stopping| stopping.stopped.clone())
            .collect();
        for mut stopped in waiting {
            let _ = stopped.wait_for(|stopped| *stopped).await;
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Stops> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn load_slots(db: &Database) -> Result<BTreeMap<String, u16>, StateError> {
    Ok(db
        .get_setting(SLOTS_KEY)?
        .and_then(|value| weaver_json::from_str(&value).ok())
        .unwrap_or_default())
}

fn save_slots(db: &Database, slots: &BTreeMap<String, u16>) -> Result<(), StateError> {
    let value =
        weaver_json::to_string(slots).map_err(|error| StateError::Database(error.into()))?;
    db.set_setting(SLOTS_KEY, &value)
}

/// The port a route on port slot `slot` listens on under `torrent`, while
/// one is left.
pub fn slot_port(torrent: &TorrentConfig, slot: u16) -> Option<u16> {
    torrent.base_port.checked_add(slot)
}

/// The port the route's session listens on under `torrent`: its slot's, or
/// the first slot's while it has none.
pub fn listen_port(
    db: &Database,
    torrent: &TorrentConfig,
    key: &RouteKey,
) -> Result<Option<u16>, StateError> {
    let slot = load_slots(db)?.get(key.as_str()).copied().unwrap_or(0);
    Ok(slot_port(torrent, slot))
}

/// The route's port slot, kept across restarts: the lowest free one the
/// first time the route opens.
pub fn port_slot(db: &Database, key: &RouteKey) -> Result<u16, StateError> {
    let mut slots = load_slots(db)?;
    if let Some(slot) = slots.get(key.as_str()) {
        return Ok(*slot);
    }
    let taken: std::collections::HashSet<u16> = slots.values().copied().collect();
    let slot = (0u16..)
        .find(|slot| !taken.contains(slot))
        .expect("fewer slots than ports");
    slots.insert(key.as_str().to_owned(), slot);
    save_slots(db, &slots)?;
    Ok(slot)
}

const SSL_PORTS: std::ops::Range<u16> = 30_000..50_000;

/// The SSL port chosen while the settings name none: at random the first
/// time, from [`SSL_PORTS`], then kept, so peers find it again.
pub fn chosen_ssl_port(db: &Database) -> Result<u16, StateError> {
    if let Some(port) = db
        .get_setting(CHOSEN_SSL_PORT_KEY)?
        .and_then(|value| value.parse().ok())
    {
        return Ok(port);
    }
    let port = random_port(SSL_PORTS)?;
    db.set_setting(CHOSEN_SSL_PORT_KEY, &port.to_string())?;
    Ok(port)
}

// Whether a saved slot's route is gone: not one of `existing`, looked up
// in a set built once.
fn gone_routes(existing: &BTreeSet<RouteKey>) -> impl Fn(&str) -> bool + '_ {
    let kept: std::collections::HashSet<&str> = existing.iter().map(RouteKey::as_str).collect();
    move |key| !kept.contains(key)
}

// Free the slots of the routes `gone` names.
fn release_slots(db: &Database, gone: impl Fn(&str) -> bool) -> Result<(), StateError> {
    let mut slots = load_slots(db)?;
    let before = slots.len();
    slots.retain(|key, _| !gone(key));
    if slots.len() != before {
        save_slots(db, &slots)?;
    }
    Ok(())
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod fakes;
#[cfg(test)]
pub(crate) mod tests;
