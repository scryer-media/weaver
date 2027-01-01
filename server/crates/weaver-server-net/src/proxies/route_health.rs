// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Whether each configured route was last seen up, and the routes that went
// down or came back. A route is an egress bound to an interface or a source
// address, a proxy on an egress, or a pool on an egress. An egress turns as
// the interface check finds it; a proxy turns as its hops' dials go; a pool
// is up while any of its members is up, and down once every member is down.
//
// A proxy used on an egress only as a pool member tells nothing of its own:
// its pool does. A chain is not a route of its own: each of its proxies
// tells as itself. A proxy reached by more than one hop, such as alone and
// at the top of a chain, is up while any of its hops works, and down once
// every one is failing.
//
// While an egress is down, nothing on it tells, and every proxy and pool on
// it starts again as never seen up. Once it is back, each proxy on it is
// seen as its hops last said, but a hop that failed while the egress was
// down says nothing until it turns again: its failure may be the egress's.
//
// A route goes down only after it was seen up. Once one is told down, no
// other down is told for it until `QUIET_PERIOD` has passed: a down inside
// it waits, and is told when the period ends if the route is still down. A
// route told down is told up when it is seen up again. A route the operator
// disabled, deleted or edited is forgotten, and starts again as never seen.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, mpsc};

use weaver_server_base::clock::{Clock, SystemClock};
use weaver_tunnel::pipe::HopWatcher;

use super::{
    EgressBinding, EgressHealth, EgressInterface, LegDown, LegPath, ProxyFault, ProxyKind,
    ProxyPool, ProxyProfile, Route, Rung,
};

// How long after a route is told down before another down is told for it.
pub const QUIET_PERIOD: Duration = Duration::from_secs(5 * 60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteKind {
    Interface,
    SourceAddress,
    HttpConnect,
    Http3Connect,
    Socks5,
    Ssh,
    WireGuard,
    I2p,
    Pool,
}
impl RouteKind {
    pub const ALL: [Self; 9] = [
        Self::Interface,
        Self::SourceAddress,
        Self::HttpConnect,
        Self::Http3Connect,
        Self::Socks5,
        Self::Ssh,
        Self::WireGuard,
        Self::I2p,
        Self::Pool,
    ];

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == value)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Interface => "interface",
            Self::SourceAddress => "source_address",
            Self::HttpConnect => "http_connect",
            Self::Http3Connect => "http3_connect",
            Self::Socks5 => "socks5",
            Self::Ssh => "ssh",
            Self::WireGuard => "wireguard",
            Self::I2p => "i2p",
            Self::Pool => "pool",
        }
    }
    fn of_proxy(kind: ProxyKind) -> Self {
        match kind {
            ProxyKind::HttpConnect => Self::HttpConnect,
            ProxyKind::Http3Connect => Self::Http3Connect,
            ProxyKind::Socks5 => Self::Socks5,
            ProxyKind::Ssh => Self::Ssh,
            ProxyKind::WireGuard => Self::WireGuard,
            ProxyKind::I2p => Self::I2p,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteChange {
    Down,
    Up,
}

// A route that went down or came back. A proxy's or a pool's route names
// the egress it is dialled from. A route that came back has no reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteEvent {
    pub change: RouteChange,
    pub egress_id: u32,
    pub kind: RouteKind,
    pub name: String,
    pub reason: Option<LegDown>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RouteKey {
    Egress(u32),
    Proxy { egress: u32, proxy: u32 },
    Pool { egress: u32, pool: u32 },
}
impl RouteKey {
    fn egress(self) -> u32 {
        match self {
            Self::Egress(egress) | Self::Proxy { egress, .. } | Self::Pool { egress, .. } => egress,
        }
    }
}

// One hop of a proxy: the proxy on an egress, above the proxies beneath it.
// The chain ends with the proxy itself.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct HopKey {
    egress: u32,
    chain: Vec<u32>,
}
impl HopKey {
    fn proxy(&self) -> u32 {
        *self.chain.last().expect("a hop names its proxy")
    }
}

#[derive(Default)]
struct Seen {
    // Whether the route was last seen up. None: never seen.
    up: Option<bool>,
    // What was last told of it.
    told: Option<RouteChange>,
    // When it was last told down.
    down_at: Option<Instant>,
    // A down held by the quiet period.
    waiting: Option<RouteEvent>,
}

struct Failure {
    // When the hop last said it, and what it said.
    at: Instant,
    said: ProxyFault,
    // When the hop began to fail, having worked or said nothing, and whether
    // it worked right until then. Saying it again changes neither.
    since: Instant,
    worked: bool,
}

// A proxy with a hop whose key goes unanswered and none that works.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FailingProxy {
    // When its last hop to begin failing did.
    pub since: Instant,
    // Whether that hop worked right until then.
    pub worked: bool,
}

#[derive(Default)]
struct State {
    egresses: HashMap<u32, EgressInterface>,
    profiles: HashMap<u32, ProxyProfile>,
    pools: HashMap<u32, ProxyPool>,
    // Each egress and proxy used other than as a pool member.
    alone: HashSet<(u32, u32)>,
    // Each egress and enabled pool used on it.
    pooled: HashSet<(u32, u32)>,
    seen: HashMap<RouteKey, Seen>,
    // Whether each hop last said it works. A hop that has said nothing, or
    // that failed while its egress was down, has no entry.
    hops: HashMap<HopKey, bool>,
    // Each hop the saved routes dial through.
    paths: HashSet<HopKey>,
    // Each hop whose last word is a failure.
    failed: HashMap<HopKey, Failure>,
    listeners: Vec<mpsc::UnboundedSender<RouteEvent>>,
}

fn tell(listeners: &mut Vec<mpsc::UnboundedSender<RouteEvent>>, event: RouteEvent) {
    listeners.retain(|listener| listener.send(event.clone()).is_ok());
}

impl State {
    // Whether what `hop` last said is its own: its egress is not down, and
    // no hop beneath it is failing.
    fn clear_beneath(&self, hop: &HopKey) -> bool {
        !self.egress_down(hop.egress)
            && !(1..hop.chain.len()).any(|end| {
                self.failed.contains_key(&HopKey {
                    egress: hop.egress,
                    chain: hop.chain[..end].to_vec(),
                })
            })
    }
    // Each proxy with a hop whose key goes unanswered, and none that works
    // on a path that is clear and that a saved route uses.
    fn proxies_failing(&self) -> HashMap<u32, FailingProxy> {
        let mut failing: HashMap<u32, FailingProxy> = HashMap::new();
        for (hop, failure) in &self.failed {
            if !failure.said.key_unanswered() || !self.clear_beneath(hop) {
                continue;
            }
            let last = FailingProxy {
                since: failure.since,
                worked: failure.worked,
            };
            let seen = failing.entry(hop.proxy()).or_insert(last);
            if seen.since < last.since {
                *seen = last;
            }
        }
        if !failing.is_empty() {
            for (hop, works) in &self.hops {
                if *works && self.paths.contains(hop) && self.clear_beneath(hop) {
                    failing.remove(&hop.proxy());
                }
            }
        }
        failing
    }
    // Whether `proxies_failing` names a proxy it did not in `before`, or a
    // later failure of one it did.
    fn fails_anew(&self, before: &HashMap<u32, FailingProxy>) -> bool {
        self.proxies_failing().iter().any(|(proxy, failing)| {
            before
                .get(proxy)
                .is_none_or(|before| before.since < failing.since)
        })
    }
    fn egress(&self, id: u32) -> Option<&EgressInterface> {
        self.egresses.get(&id).filter(|egress| egress.enabled)
    }
    fn egress_down(&self, id: u32) -> bool {
        self.seen
            .get(&RouteKey::Egress(id))
            .is_some_and(|seen| seen.up == Some(false))
    }
    // Record `key` as `event` found it, and tell what turned. Returns true
    // when a down now waits for the quiet period to end.
    fn turn(&mut self, key: RouteKey, event: RouteEvent, now: Instant) -> bool {
        let up = event.change == RouteChange::Up;
        let seen = self.seen.entry(key).or_default();
        let before = seen.up.replace(up);
        if up {
            seen.waiting = None;
            if seen.told == Some(RouteChange::Down) {
                seen.told = Some(RouteChange::Up);
                tell(&mut self.listeners, event);
            }
            return false;
        }
        if before != Some(true) || seen.told == Some(RouteChange::Down) {
            return false;
        }
        if seen.down_at.is_some_and(|at| now < at + QUIET_PERIOD) {
            seen.waiting = Some(event);
            return true;
        }
        seen.told = Some(RouteChange::Down);
        seen.down_at = Some(now);
        tell(&mut self.listeners, event);
        false
    }
    // Whether proxy `proxy` on egress `egress` tells as itself: anywhere but
    // only inside the pools used there.
    fn tells_alone(&self, egress: u32, proxy: u32) -> bool {
        self.alone.contains(&(egress, proxy))
            || !self.pooled.iter().any(|&(on, pool)| {
                on == egress
                    && self
                        .pools
                        .get(&pool)
                        .is_some_and(|pool| pool.member_ids.contains(&proxy))
            })
    }
    // The enabled members of `pool`.
    fn members<'a>(&'a self, pool: &'a ProxyPool) -> impl Iterator<Item = u32> + 'a {
        pool.member_ids
            .iter()
            .copied()
            .filter(|id| self.profiles.get(id).is_some_and(|profile| profile.enabled))
    }
    // Each pool used on `egress` with `proxy` in it, as its members are now:
    // up while any member is up, down once every member is down.
    fn turn_pools(
        &mut self,
        egress: u32,
        proxy: u32,
        fault: Option<LegDown>,
        now: Instant,
    ) -> bool {
        let mut turns = Vec::new();
        for &(on, id) in &self.pooled {
            let Some(pool) = self.pools.get(&id) else {
                continue;
            };
            if on != egress || !pool.member_ids.contains(&proxy) {
                continue;
            }
            let ups: Vec<_> = self
                .members(pool)
                .map(|member| {
                    self.seen
                        .get(&RouteKey::Proxy {
                            egress,
                            proxy: member,
                        })
                        .and_then(|seen| seen.up)
                })
                .collect();
            let change = if ups.contains(&Some(true)) {
                RouteChange::Up
            } else if !ups.is_empty() && ups.iter().all(|up| *up == Some(false)) {
                RouteChange::Down
            } else {
                continue;
            };
            let reason = match change {
                RouteChange::Down => fault.clone(),
                RouteChange::Up => None,
            };
            turns.push((
                RouteKey::Pool { egress, pool: id },
                RouteEvent {
                    change,
                    egress_id: egress,
                    kind: RouteKind::Pool,
                    name: pool.name.clone(),
                    reason,
                },
            ));
        }
        let mut waits = false;
        for (key, event) in turns {
            waits |= self.turn(key, event, now);
        }
        waits
    }
    // What the hops of proxy `proxy` on `egress` last said: up while any
    // works, down once every one that said is failing, None while none has.
    fn hops_say(&self, egress: u32, proxy: u32) -> Option<bool> {
        let mut said = None;
        for (hop, works) in &self.hops {
            if hop.egress == egress && hop.proxy() == proxy {
                if *works {
                    return Some(true);
                }
                said = Some(false);
            }
        }
        said
    }
    // Proxy `proxy` on `egress` as its hops now say, and each pool with it
    // in, telling what turned. A down gives `fault` as its reason. Returns
    // true when a down now waits for the quiet period to end.
    fn turn_proxy(
        &mut self,
        egress: u32,
        proxy: u32,
        fault: Option<&ProxyFault>,
        now: Instant,
    ) -> bool {
        let Some(up) = self.hops_say(egress, proxy) else {
            return false;
        };
        let Some(profile) = self.profiles.get(&proxy) else {
            return false;
        };
        let (kind, name) = (RouteKind::of_proxy(profile.kind), profile.name.clone());
        let fault = fault.filter(|_| !up);
        let event = RouteEvent {
            change: if up {
                RouteChange::Up
            } else {
                RouteChange::Down
            },
            egress_id: egress,
            kind,
            name: name.clone(),
            reason: fault.cloned().map(LegDown::ProxyFailing),
        };
        let key = RouteKey::Proxy { egress, proxy };
        let mut waits = false;
        if self.tells_alone(egress, proxy) {
            waits |= self.turn(key, event, now);
        } else {
            self.seen.entry(key).or_default().up = Some(up);
        }
        let reason = fault.map(|fault| LegDown::PoolFailing {
            member: name,
            fault: fault.clone(),
        });
        waits |= self.turn_pools(egress, proxy, reason, now);
        waits
    }
}

// The same route as far as its health goes: an edit to anything else, such
// as a rate, a quota or a name, keeps what was seen of it.
fn same_egress(before: Option<&EgressInterface>, after: Option<&EgressInterface>) -> bool {
    match (before, after) {
        (Some(before), Some(after)) => {
            before.enabled && after.enabled && before.binding == after.binding
        }
        _ => false,
    }
}
fn same_profile(before: Option<&ProxyProfile>, after: Option<&ProxyProfile>) -> bool {
    match (before, after) {
        (Some(before), Some(after)) => {
            before.enabled && after.enabled && before.revision == after.revision
        }
        _ => false,
    }
}
fn same_pool(before: Option<&ProxyPool>, after: Option<&ProxyPool>) -> bool {
    match (before, after) {
        (Some(before), Some(after)) => {
            before.enabled && after.enabled && before.member_ids == after.member_ids
        }
        _ => false,
    }
}

pub struct RouteHealth {
    state: Mutex<State>,
    clock: Arc<dyn Clock>,
    // Woken when a down starts to wait, so the follower can sleep to it.
    rearm: Arc<Notify>,
    // Woken when `proxies_failing` names another proxy, or a later failure
    // of one.
    failing: Arc<Notify>,
}
impl RouteHealth {
    pub fn new() -> Arc<Self> {
        Self::with_clock(Arc::new(SystemClock))
    }
    pub fn with_clock(clock: Arc<dyn Clock>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::default(),
            clock,
            rearm: Arc::default(),
            failing: Arc::default(),
        })
    }
    // Each route that goes down or comes back from here on. Ends once this
    // is dropped.
    pub fn subscribe(&self) -> mpsc::UnboundedReceiver<RouteEvent> {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.state
            .lock()
            .expect("route health")
            .listeners
            .push(sender);
        receiver
    }
    // Woken each time a down starts to wait for the quiet period.
    pub fn rearmed(&self) -> Arc<Notify> {
        self.rearm.clone()
    }
    // When the first waiting down is due, if one waits.
    pub fn due(&self) -> Option<Instant> {
        self.state
            .lock()
            .expect("route health")
            .seen
            .values()
            .filter(|seen| seen.waiting.is_some())
            .filter_map(|seen| seen.down_at)
            .map(|at| at + QUIET_PERIOD)
            .min()
    }
    // Tell each waiting down whose quiet period has ended, if its route is
    // still down.
    pub fn settle(&self) {
        let now = self.clock.now();
        let mut state = self.state.lock().expect("route health");
        let State {
            seen, listeners, ..
        } = &mut *state;
        for seen in seen.values_mut() {
            if !seen.down_at.is_some_and(|at| at + QUIET_PERIOD <= now) {
                continue;
            }
            let Some(event) = seen.waiting.take() else {
                continue;
            };
            if seen.up == Some(false) && seen.told != Some(RouteChange::Down) {
                seen.told = Some(RouteChange::Down);
                seen.down_at = Some(now);
                tell(listeners, event);
            }
        }
    }
    // Take the configured egresses, proxies, pools and the saved routes
    // that use them, forgetting what was seen of each route the change
    // disabled, deleted or edited, and what each hop said on a path no
    // saved route uses any more.
    pub fn configure(
        &self,
        egresses: &HashMap<u32, EgressInterface>,
        profiles: &HashMap<u32, ProxyProfile>,
        pools: &HashMap<u32, ProxyPool>,
        routes: impl IntoIterator<Item = Route>,
    ) {
        let mut alone = HashSet::new();
        let mut pooled = HashSet::new();
        let mut paths = HashSet::new();
        for leg in routes.into_iter().flat_map(|route| route.legs) {
            let LegPath::Ladder { rungs, .. } = leg.path else {
                continue;
            };
            let hop = |chain: &[u32]| HopKey {
                egress: leg.egress_id,
                chain: chain.to_vec(),
            };
            for rung in &rungs {
                match rung {
                    Rung::Proxy { id } => {
                        paths.insert(hop(&[*id]));
                        alone.insert((leg.egress_id, *id));
                    }
                    Rung::Chain { ids } => {
                        paths.extend((1..=ids.len()).map(|end| hop(&ids[..end])));
                        alone.extend(ids.iter().map(|id| (leg.egress_id, *id)));
                    }
                    Rung::Pool { id } => {
                        if let Some(pool) = pools.get(id).filter(|pool| pool.enabled) {
                            paths.extend(pool.member_ids.iter().map(|id| hop(&[*id])));
                            pooled.insert((leg.egress_id, *id));
                        }
                    }
                }
            }
        }
        let mut state = self.state.lock().expect("route health");
        let before = state.proxies_failing();
        let State {
            egresses: before_egresses,
            profiles: before_profiles,
            pools: before_pools,
            seen,
            hops,
            failed,
            ..
        } = &mut *state;
        // A hop goes with an edit to its egress or to any proxy of its chain,
        // and with the last route through it.
        let kept = |hop: &HopKey| {
            paths.contains(hop)
                && same_egress(before_egresses.get(&hop.egress), egresses.get(&hop.egress))
                && hop
                    .chain
                    .iter()
                    .all(|id| same_profile(before_profiles.get(id), profiles.get(id)))
        };
        hops.retain(|hop, _| kept(hop));
        failed.retain(|hop, _| kept(hop));
        seen.retain(|key, _| {
            let egress = key.egress();
            same_egress(before_egresses.get(&egress), egresses.get(&egress))
                && match *key {
                    RouteKey::Egress(_) => true,
                    RouteKey::Proxy { proxy, .. } => {
                        same_profile(before_profiles.get(&proxy), profiles.get(&proxy))
                    }
                    RouteKey::Pool { pool, .. } => {
                        same_pool(before_pools.get(&pool), pools.get(&pool))
                    }
                }
        });
        state.egresses = egresses.clone();
        state.profiles = profiles.clone();
        state.pools = pools.clone();
        state.alone = alone;
        state.pooled = pooled;
        state.paths = paths;
        // A hop that went may have hidden another.
        let told = state.fails_anew(&before);
        drop(state);
        if told {
            self.failing.notify_one();
        }
    }
    // Egress `id` as the interface check found it. An egress on the
    // system's own routing is always up, and one whose health is unknown
    // keeps what was last seen. An egress going down takes every proxy and
    // pool on it back to never seen; back up, each proxy on it is seen as
    // its hops last said.
    pub fn egress(&self, id: u32, health: &EgressHealth) {
        let now = self.clock.now();
        let mut state = self.state.lock().expect("route health");
        let Some(egress) = state.egress(id) else {
            return;
        };
        let kind = match egress.binding {
            EgressBinding::System => return,
            EgressBinding::Interface { .. } => RouteKind::Interface,
            EgressBinding::SourceAddress { .. } => RouteKind::SourceAddress,
        };
        let (change, reason) = match health {
            EgressHealth::Up => (RouteChange::Up, None),
            EgressHealth::Down(reason) => (RouteChange::Down, Some(reason.clone())),
            EgressHealth::Unknown => return,
        };
        let event = RouteEvent {
            change,
            egress_id: id,
            kind,
            name: egress.name.clone(),
            reason,
        };
        let was_down = state.egress_down(id);
        let before = state.proxies_failing();
        if change == RouteChange::Down && !was_down {
            for (key, seen) in &mut state.seen {
                if !matches!(key, RouteKey::Egress(_)) && key.egress() == id {
                    seen.up = None;
                    seen.waiting = None;
                }
            }
        }
        let mut waits = state.turn(RouteKey::Egress(id), event, now);
        if change == RouteChange::Up && was_down {
            let mut proxies: Vec<_> = state
                .hops
                .keys()
                .filter(|hop| hop.egress == id)
                .map(HopKey::proxy)
                .collect();
            proxies.sort_unstable();
            proxies.dedup();
            for proxy in proxies {
                waits |= state.turn_proxy(id, proxy, None, now);
            }
        }
        // Back up, it shows what failed on it; down, it hides what worked on
        // it, and so shows what fails on another.
        let shown = state.fails_anew(&before);
        drop(state);
        if waits {
            self.rearm.notify_one();
        }
        if shown {
            self.failing.notify_one();
        }
    }
    // Hop `hop`, built from its proxy's `revision`, works, or fails with
    // `fault`. A hop built from another revision, or for a proxy or egress
    // no longer enabled, says nothing; nor does a fault that is the
    // egress's own. While the egress is down the hop's word is kept, not
    // told, and a failure then says nothing: it may be the egress's.
    fn proxy(&self, hop: &HopKey, revision: u64, fault: Option<&ProxyFault>) {
        if fault.is_some_and(ProxyFault::is_egress_own) {
            return;
        }
        let now = self.clock.now();
        let mut state = self.state.lock().expect("route health");
        let (egress, proxy) = (hop.egress, hop.proxy());
        if state.egress(egress).is_none()
            || !state
                .profiles
                .get(&proxy)
                .is_some_and(|profile| profile.enabled && profile.revision == revision)
        {
            return;
        }
        if state.egress_down(egress) {
            match fault {
                None => state.hops.insert(hop.clone(), true),
                Some(_) => state.hops.remove(hop),
            };
            state.failed.remove(hop);
            return;
        }
        let failing = state.proxies_failing();
        let before = state.hops.insert(hop.clone(), fault.is_none());
        match fault {
            Some(fault) => {
                let (since, worked) = match state.failed.get(hop) {
                    Some(failure) => (failure.since, failure.worked),
                    None => (now, before == Some(true)),
                };
                state.failed.insert(
                    hop.clone(),
                    Failure {
                        at: now,
                        said: fault.clone(),
                        since,
                        worked,
                    },
                );
            }
            None => {
                state.failed.remove(hop);
            }
        }
        // A failure said again is no news, and neither is one more success.
        let told = state.fails_anew(&failing);
        let waits = state.turn_proxy(egress, proxy, fault, now);
        drop(state);
        if waits {
            self.rearm.notify_one();
        }
        if told {
            self.failing.notify_one();
        }
    }
    // Why any of `hops` on egress `egress` is failing now, the first one's
    // reason, when one is. Each hop is its chain of proxies nearest the
    // egress first, ending with its own, as `watcher` keys it. A hop fails
    // now when its last word is a failure said within `within`; one that
    // said nothing, or whose failure is older, does not. One look at the
    // state for them all, and nothing written.
    pub fn hops_failing(
        &self,
        egress: u32,
        hops: &[&[u32]],
        within: Duration,
    ) -> Option<ProxyFault> {
        let now = self.clock.now();
        let state = self.state.lock().expect("route health");
        hops.iter().find_map(|chain| {
            state
                .failed
                .get(&HopKey {
                    egress,
                    chain: chain.to_vec(),
                })
                .filter(|failure| now.saturating_duration_since(failure.at) < within)
                .map(|failure| failure.said.clone())
        })
    }
    // Woken each time `proxies_failing` names another proxy or a later
    // failure of one, for the one follower that mends them. A failure said
    // again wakes nothing, nor does one another key would not mend.
    pub fn failing_told(&self) -> Arc<Notify> {
        self.failing.clone()
    }
    // Each proxy with a hop whose last word is that its key went unanswered,
    // and none that works. A hop above one that fails itself does not count
    // either way, nor does one on an egress that is down: what fails may be
    // what is beneath it, and what worked cannot be dialled. Nor does one
    // that works on a path no saved route uses.
    pub fn proxies_failing(&self) -> HashMap<u32, FailingProxy> {
        self.state.lock().expect("route health").proxies_failing()
    }
    // What a hop for proxy `proxy` at `revision` on egress `egress` tells,
    // above the proxies `beneath` it, nearest the egress first.
    pub fn watcher(
        self: &Arc<Self>,
        egress: u32,
        beneath: &[u32],
        proxy: u32,
        revision: u64,
    ) -> Arc<dyn HopWatcher> {
        let mut chain = beneath.to_vec();
        chain.push(proxy);
        Arc::new(ProxyWatcher {
            health: Arc::downgrade(self),
            hop: HopKey { egress, chain },
            revision,
        })
    }
}

struct ProxyWatcher {
    health: Weak<RouteHealth>,
    hop: HopKey,
    revision: u64,
}
impl HopWatcher for ProxyWatcher {
    fn working(&self) {
        if let Some(health) = self.health.upgrade() {
            health.proxy(&self.hop, self.revision, None);
        }
    }
    fn failing(&self, fault: &ProxyFault) {
        if let Some(health) = self.health.upgrade() {
            health.proxy(&self.hop, self.revision, Some(fault));
        }
    }
}

// Hand `raise` each route `health` tells of, and tell the downs that waited
// out the quiet period when it ends. Ends once `health` is dropped.
pub fn follow_routes(
    health: &Arc<RouteHealth>,
    mut raise: impl FnMut(&RouteEvent) + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let mut events = health.subscribe();
    let rearmed = health.rearmed();
    let health = Arc::downgrade(health);
    tokio::spawn(async move {
        loop {
            let due = match health.upgrade() {
                Some(health) => health.due(),
                None => return,
            };
            let wait = async {
                match due {
                    Some(due) => tokio::time::sleep_until(due.into()).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                event = events.recv() => {
                    let Some(event) = event else {
                        return;
                    };
                    raise(&event);
                }
                () = rearmed.notified() => {}
                () = wait => {
                    if let Some(health) = health.upgrade() {
                        health.settle();
                    }
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "route_health_tests.rs"]
mod tests;
