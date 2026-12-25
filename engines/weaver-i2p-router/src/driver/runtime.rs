// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Futures for sockets, handshakes and record checks are polled by one
//! owner. Dropping the owner retires the route before any queued work can
//! escape onto a replacement generation.
mod discovery;
mod dispatch;
mod events;
mod lifecycle;
mod links;
mod network;
mod owners;
mod paths;
#[cfg(test)]
mod tests;
use super::*;
use crate::{
    Family, UnixSeconds,
    address::{
        self,
        transport::{Requests, Transport as Address},
    },
    budget::{Charge, Class},
    directory::{Verified, lookup},
    relay::Priority,
    tunnels::{self, Owner, Transport, TunnelId},
    udp,
};
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use links::{Event, Links, Port};
use paths::Paths;
use std::{
    collections::{HashMap, VecDeque},
    future::{pending, poll_fn},
};
use tokio::sync::oneshot;
use weaver_i2p_proto::{
    frame::Block,
    i2np::{Header, Message, MessageType},
};

struct Update {
    settings: Settings,
    done: oneshot::Sender<()>,
}

impl Update {
    fn applied(self, owner: &mut Router, status: &watch::Sender<Diagnostics>) {
        // Idle and blocked routers have no periodic report. Publish the
        // effective settings before acknowledging the update in every state.
        if owner.settings != Some(self.settings) {
            owner.settings = Some(self.settings);
            status.send_modify(|report| report.settings = self.settings);
        }
        let _ = self.done.send(());
    }
}

pub use lifecycle::Control;

fn random(env: &mut impl Env) -> u32 {
    let mut b = [0; 4];
    env.fill(&mut b);
    u32::from_be_bytes(b)
}

async fn wait(now: Instant, at: Option<Instant>) {
    match at {
        Some(t) => tokio::time::sleep(t.saturating_duration_since(now)).await,
        None => pending().await,
    }
}

/// Debit each authenticated message, path batch, relay send and outer event.
/// The cursor stays in the current iterator across a cooperative yield.
struct Turn {
    until: Instant,
    left: usize,
}

impl Turn {
    fn new(now: Instant) -> Self {
        Self {
            until: now + Duration::from_millis(2),
            left: 64,
        }
    }
    async fn spend(&mut self, env: &impl Env, n: usize) {
        if self.left < n || env.now() >= self.until {
            tokio::task::yield_now().await;
            *self = Self::new(env.now());
        }
        self.left = self.left.saturating_sub(n);
    }
}

type Hubs = [Option<network::Network>; 2];

// Records read back from the store at once, at most.
const LOADS: usize = 16;

type Load = crate::BoxFuture<'static, Option<(crate::directory::Slot, crate::directory::Verified)>>;

struct StateLoop {
    opening: FuturesUnordered<network::Opening>,
    // Records the directory let go of, being read back.
    loads: FuturesUnordered<Load>,
    bind_at: [Option<Instant>; 2],
    turn: Turn,
    last_timer: Option<Instant>,
    publication: Option<
        crate::BoxFuture<'static, std::result::Result<recovery::Publication, recovery::Error>>,
    >,
    signed: Option<recovery::Publication>,
    links: Links,
    owners: owners::Owners,
    lookups: HashMap<RouterHash, (lookup::Direct, Instant, crate::events::LookupKind)>,
    wanted: VecDeque<RouterHash>,
    explore: Instant,
    // Exploratory targets whose nearest floodfills are being dialled, each
    // with the time it goes to the nearest linked floodfill instead.
    exploring: Vec<(RouterHash, Instant)>,
    // A link came up since those targets were last asked.
    relinked: bool,
    // The next referral fetch while serving demand.
    fetch: Instant,
    // Since the last answered direct lookup: when the first lookup after it
    // went unanswered, and how many have.
    unanswered: Option<(Instant, u32)>,
    seeding: bool,
    idle: Option<Instant>,
    report: Instant,
}

const REDUCE_PATHS: Duration = Duration::from_secs(4 * 60);
const CLOSE_PATHS: Duration = Duration::from_secs(21 * 60);

/// Keep the retry timer and the saved-route bind alive across unrelated
/// events. Revocation and shutdown drop the whole future.
fn rebind_listener<F: Future<Output = ()> + Send + 'static>(
    tcp: Arc<Tcp>,
    mut wait_retry: impl FnMut(Duration) -> F + Send + 'static,
) -> crate::BoxFuture<'static, Arc<dyn crate::Listener>> {
    Box::pin(async move {
        let mut delay = Duration::from_secs(1);
        loop {
            wait_retry(delay).await;
            if let Ok(incoming) = tcp.listen().await {
                return Arc::from(incoming.listener);
            }
            delay = (delay * 2).min(Duration::from_secs(30));
        }
    })
}

impl StateLoop {
    fn publication_network<'a>(
        &mut self,
        active: &mut Active<'_>,
        hubs: &'a mut [Option<network::Network>; 2],
        now: Instant,
    ) -> Option<&'a mut network::Network> {
        let family = active.owner.settings?.relay?.family;
        let net = hubs[usize::from(family == Family::V6)].as_mut();
        let reachable = active.listener.is_some() && net.as_ref().is_some_and(|n| n.reachable(now));
        if !reachable {
            self.publication = None;
            self.signed = None;
            if active.reachable {
                active.tcp.refresh(active.hidden.clone());
                if let Some(net) = net {
                    net.hub.refresh(active.hidden.clone());
                }
            }
            active.reachable = false;
            active.relay.set_reachable(false, now);
            return None;
        }
        if !active.reachable {
            active.relay.set_reachable(true, now);
            active.reachable = true;
        }
        net
    }

    fn new(now: Instant) -> Self {
        Self {
            links: Links::default(),
            opening: FuturesUnordered::new(),
            loads: FuturesUnordered::new(),
            bind_at: [Some(now); 2],
            turn: Turn::new(now),
            last_timer: None,
            publication: None,
            signed: None,
            owners: owners::Owners::new(now),
            lookups: HashMap::new(),
            wanted: VecDeque::new(),
            explore: now,
            exploring: Vec::new(),
            relinked: false,
            fetch: now,
            unanswered: None,
            seeding: false,
            idle: Some(now),
            report: now,
        }
    }
    fn timer(&self, due: Option<Instant>) -> Option<Instant> {
        match (self.idle, self.last_timer) {
            (Some(_), Some(last)) => due.map(|at| at.max(last + Duration::from_secs(1))),
            _ => due,
        }
    }
    fn resume_demand(&mut self, now: Instant, current: usize) {
        if self.idle.take().is_some() {
            if current < discovery::MIN_ROUTERS {
                self.explore = self.explore.min(now + Duration::from_secs(3));
            }
            self.fetch = now;
            if let Some(router) = self.owners.get_mut(&Owner::Router) {
                router.refresh(now);
            }
        }
    }
    fn parked(&self, known: usize) -> bool {
        self.idle.is_some()
            && known == 0
            && self.lookups.is_empty()
            && self.owners.get(&Owner::Router).is_some_and(Paths::empty)
    }
    fn path_deadline(&self, known: usize, now: Instant) -> Option<Instant> {
        // There is nothing to select or probe until a bootstrap, record
        // or address event arrives. Seed backoff, saves and route changes
        // have independent wakeups.
        if self.parked(known) {
            return self.idle.map(|start| start + CLOSE_PATHS);
        }
        let transition = self.idle.map(|start| {
            if now < start + REDUCE_PATHS {
                start + REDUCE_PATHS
            } else {
                start + CLOSE_PATHS
            }
        });
        self.owners
            .deadline()
            .into_iter()
            .chain(self.owners.get(&Owner::Router).map(Paths::deadline))
            .chain([self.explore])
            .chain(self.exploring.iter().map(|&(_, by)| by).min())
            .chain((self.idle.is_none() && !self.wanted.is_empty()).then_some(self.fetch))
            .chain(transition)
            .min()
    }
}

impl Active<'_> {
    #[cfg(test)]
    pub(crate) fn next_maintenance(&self) -> Option<Instant> {
        self.maintenance_deadline(true)
    }

    fn maintenance_deadline(&self, include_save: bool) -> Option<Instant> {
        if check(&self.caps, self.generation).is_err() || self.relay.stopped() {
            return None;
        }
        [
            self.tunnels.next_expiry(),
            self.relay.next_deadline(),
            self.endpoints.next_release(),
            self.tcp.admission_deadline(),
            (!self.relay.draining()).then_some(self.retry.at).flatten(),
            include_save.then(|| self.run.next_save()),
            (!self.reachable).then_some(self.hidden_at),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Signs the hidden record again once it is due, and hands it to the
    /// transports while the router is hidden. It is awaited before the
    /// turn dials, so no handshake carries a record past its age.
    async fn refresh_hidden(
        &mut self,
        env: &impl Env,
        hubs: &mut [Option<network::Network>; 2],
        now: Instant,
    ) {
        if self.reachable || now < self.hidden_at {
            return;
        }
        self.hidden_at = now + super::HIDDEN_RETRY;
        let Ok(signing) = self.run.hidden(env) else {
            return;
        };
        let Ok(signed) = signing.await else {
            return;
        };
        self.hidden_at = now + super::HIDDEN_REFRESH;
        self.hidden = signed.clone();
        self.tcp.refresh(signed.clone());
        for net in hubs.iter_mut().flatten() {
            net.hub.refresh(signed.clone());
        }
    }

    /// What a turn does first: the hidden record's signing, when due.
    #[cfg(test)]
    pub(crate) async fn turn_signs_hidden(&mut self, env: &impl Env, now: Instant) {
        self.refresh_hidden(env, &mut [None, None], now).await;
    }

    pub(crate) fn timer_woke(&mut self) {
        self.progress.wakeups = self.progress.wakeups.saturating_add(1);
    }

    /// Rotate at most one dirty batch. Its writer runs independently of the
    /// socket loop. While a batch is pending, no save timer is armed.
    pub(crate) fn service_maintenance(
        &mut self,
        env: &impl Env,
        now: Instant,
        stopping: bool,
        save: &mut Option<recovery::Save>,
        changed: impl FnMut(Owner),
    ) -> bool {
        let include_save = !stopping && save.is_none();
        if self
            .maintenance_deadline(include_save)
            .is_none_or(|at| at > now)
        {
            return false;
        }
        self.tunnels.expire_observed(now, changed, |inbound| {
            env.emit(&crate::events::Event::Tunnel(
                crate::events::Tunnel::Expired {
                    direction: if inbound {
                        crate::events::Direction::Inbound
                    } else {
                        crate::events::Direction::Outbound
                    },
                },
            ))
        });
        self.relay.tick(&mut self.tunnels, now);
        self.endpoints.release(now);
        self.tcp.expire_admission(now);
        if include_save && now >= self.run.next_save() {
            *save = self
                .run
                .start_save(&mut self.directory, env)
                .unwrap_or_default();
        }
        true
    }

    fn apply_limits(
        &mut self,
        update: Update,
        now: Instant,
        state: Option<&mut StateLoop>,
        status: &watch::Sender<Diagnostics>,
    ) {
        let settings = update.settings;
        // Every clone of the budget shares its pools, so each class moves
        // at once. Validated settings always lay out.
        if self.owner.budget.set_ceiling(settings.memory_mib).is_ok()
            && let Ok(routers) = settings.routers(&self.owner.budget)
        {
            self.directory.set_limit(routers);
        }
        self.tcp
            .shared
            .input
            .apply(now, settings.limits.inbound_kib);
        self.tcp
            .shared
            .output
            .apply(now, settings.limits.outbound_kib);
        if let Some(policy) = settings.relay {
            let tier = Some(policy.tier(settings.limits));
            let changed = self.tier != tier;
            if changed && let Some(state) = state {
                state.signed = None;
                state.publication = None;
            }
            self.tier = tier;
            self.relay.apply(now, policy, settings.limits, changed);
        }
        update.applied(self.owner, status);
    }

    // Accepted sources and signers are immutable for this generation.
    // Editing either replaces the generation through the server registry.
    async fn blocked(
        &mut self,
        requests: Requests,
        save: Option<recovery::Save>,
        mut stop: watch::Receiver<bool>,
        status: &watch::Sender<Diagnostics>,
        mut changes: tokio::sync::mpsc::Receiver<Update>,
    ) -> Result<()> {
        // No address can open until a replacement generation starts. Fence
        // existing handles and release queued commands before waiting on I/O.
        self.addresses.take();
        drop(requests);
        self.listener = None;
        self.incoming_udp = None;
        self.tcp.shared.route.retire();
        if let Some(batch) = save {
            batch.drain(&mut self.run, &mut self.directory).await;
        }
        self.progress.blocked = Some(Reason::NeedsSources);
        self.retry.at = None;
        status.send_replace(self.diagnostics(Owner::Router));
        let mut caps = self.caps.clone();
        loop {
            check(&self.caps, self.generation)?;
            tokio::select! {
                _ = stop.changed() => return Ok(()),
                // No live sockets. Any subsequent start reads saved limits.
                Some(update) = changes.recv() => update.applied(self.owner, status),
                _ = caps.changed() => {}
            }
        }
    }

    #[cfg(test)]
    pub(crate) async fn drive<E: Env + Clone + Sync>(
        &mut self,
        env: &mut E,
        requests: Requests,
        signers: Vec<Signer>,
        stop: watch::Receiver<bool>,
        status: &watch::Sender<Diagnostics>,
    ) -> Result<()> {
        let (_updates, changes) = tokio::sync::mpsc::channel(1);
        self.drive_with_updates(env, requests, signers, stop, status, changes)
            .await
    }

    async fn drive_with_updates<E: Env + Clone + Sync>(
        &mut self,
        env: &mut E,
        requests: Requests,
        signers: Vec<Signer>,
        stop: watch::Receiver<bool>,
        status: &watch::Sender<Diagnostics>,
        changes: tokio::sync::mpsc::Receiver<Update>,
    ) -> Result<()> {
        let mut save = None;
        let result = self
            .run_until_stop(env, requests, signers, (stop, changes), status, &mut save)
            .await;
        // Socket futures are gone. Join even on a route error so a pending
        // write cannot outlive this generation's exclusive server permit.
        if let Some(batch) = save {
            batch.drain(&mut self.run, &mut self.directory).await;
        }
        result
    }

    fn bind_due(&mut self, state: &mut StateLoop, hubs: &mut Hubs, now: Instant) {
        for (i, family) in [Family::V4, Family::V6].into_iter().enumerate() {
            if !state.bind_at[i].is_some_and(|at| at <= now) {
                continue;
            }
            state.bind_at[i] = None;
            match network::Network::open(self, family, now) {
                Ok(Some(mut job)) => match futures::FutureExt::now_or_never(&mut job) {
                    Some((_, Some(net))) => hubs[i] = Some(net),
                    Some((_, None)) => state.bind_at[i] = Some(now + Duration::from_secs(5)),
                    None => state.opening.push(job),
                },
                Ok(None) => {}
                // A family that cannot open tries again later, whatever the cause.
                Err(
                    Error::Settings
                    | Error::Budget(_)
                    | Error::Storage(_)
                    | Error::Bootstrap(_)
                    | Error::Directory(_)
                    | Error::Tunnels(_)
                    | Error::Link(_)
                    | Error::Datagram(_)
                    | Error::Reachability(_)
                    | Error::Relay(_)
                    | Error::Route
                    | Error::Unknown
                    | Error::Clock
                    | Error::Random,
                ) => state.bind_at[i] = Some(now + Duration::from_secs(5)),
            }
        }
    }
    fn service_network(
        &mut self,
        state: &mut StateLoop,
        hubs: &mut Hubs,
        env: &mut (impl Env + Clone),
        now: Instant,
        ms: u64,
    ) {
        for net in hubs.iter_mut().flatten() {
            if net.deadline().is_some_and(|at| at <= now) {
                let _ = net.tick(self, env);
            }
        }
        if let Some(net) = state.publication_network(self, hubs, now) {
            if let Some(record) = state.signed.take()
                && self.reachable
                && self.run.install_publication(&record).is_ok()
            {
                self.tcp.refresh(record.signed.clone());
                net.hub.refresh(record.signed);
                if let Ok(peers) =
                    self.directory
                        .closest(self.tcp.hash().as_bytes(), UnixSeconds(ms / 1000), 3)
                {
                    let _ = self.relay.publish_compressed(env, record.gzip, &peers);
                }
            }
            if self.relay.publication_due(now) {
                self.relay.retry_publication(now);
                if self.reachable
                    && state.publication.is_none()
                    && let Some(tier) = self.tier
                {
                    state.publication = self.run.publication(env, tier).ok();
                }
            }
        }
    }
    async fn drain_relay(
        &mut self,
        state: &mut StateLoop,
        env: &mut impl Env,
        now: Instant,
        dial: &mut Vec<RouterHash>,
    ) {
        if let Some((_, peer)) = self.relay.next(now) {
            dial.push(peer)
        }
        for _ in 0..32 {
            let Some((priority, peer)) = self.relay.next_lane(now, |priority, h| {
                state
                    .links
                    .ports
                    .get(&h)
                    .is_some_and(|p| p.available(priority))
            }) else {
                break;
            };
            let mut port = state.links.ports[&peer].for_class(priority);
            state.turn.spend(env, 1).await;
            if !self
                .relay
                .send_lane(env, &mut port, Some(priority))
                .unwrap_or(false)
            {
                break;
            }
        }
    }

    async fn run_until_stop<E: Env + Clone + Sync>(
        &mut self,
        env: &mut E,
        requests: Requests,
        signers: Vec<Signer>,
        (stop, changes): (watch::Receiver<bool>, tokio::sync::mpsc::Receiver<Update>),
        status: &watch::Sender<Diagnostics>,
        save: &mut Option<recovery::Save>,
    ) -> Result<()> {
        let signers = Arc::new(signers);
        let mut state = StateLoop::new(env.now());
        let no_sources = self.owner.settings.is_some() && self.owner.port.sources().is_empty();
        if no_sources && self.needs_seed() {
            return self
                .blocked(requests, save.take(), stop, status, changes)
                .await;
        }
        let mut input = events::Inputs {
            requests,
            status: status.clone(),
            caps: self.caps.clone(),
            stop,
            changes,
            hubs: [None, None],
            stopping: false,
            rebinding: None,
        };
        loop {
            let stopping = input.stopping;
            state.turn.spend(env, 1).await;
            check(&self.caps, self.generation)?;
            if env.random_failed() {
                return Err(Error::Random);
            }
            let now = env.now();
            let ms = tcp::wall(env)?;
            if !stopping {
                self.bind_due(&mut state, &mut input.hubs, now);
            }
            self.service_maintenance(env, now, stopping, save, |owner| {
                state.owners.changed(owner)
            });
            if stopping && self.relay.stopped() {
                return Ok(());
            }
            if !stopping {
                self.refresh_hidden(env, &mut input.hubs, now).await;
            }
            let mut dial = Vec::new();
            if !stopping {
                let idle_for = if self.tier.is_none()
                    && state.owners.len() == 1
                    && !self.owner.net.discovering_endpoint()
                {
                    let idle = now.saturating_duration_since(*state.idle.get_or_insert(now));
                    if idle >= CLOSE_PATHS {
                        if let Some(paths) = state.owners.get_mut(&Owner::Router) {
                            paths.remove(&mut self.tunnels, now)
                        }
                        input.hubs = [None, None];
                        drop(state);
                        status.send_replace(Diagnostics {
                            state: State::Idle,
                            tcp_links: 0,
                            udp_links: 0,
                            ..self.diagnostics(Owner::Router)
                        });
                        let Some(addr) = self.idle_request(env, &mut input, save).await? else {
                            return Ok(());
                        };
                        state = StateLoop::new(env.now());
                        state
                            .owners
                            .open(addr, env.now(), &mut self.progress.addresses);
                        continue;
                    }
                    Some(idle)
                } else {
                    state.resume_demand(now, self.current());
                    None
                };
                self.directory.age(ms);
                let stalled = !no_sources && state.directory_stalled(now);
                if self.seed_due(now, stalled) && !state.seeding {
                    if no_sources {
                        drop(state);
                        input.hubs = [None, None];
                        return self
                            .blocked(
                                input.requests,
                                save.take(),
                                input.stop,
                                status,
                                input.changes,
                            )
                            .await;
                    }
                    state.seed(self, env, ms, &signers)
                }
                if !state.parked(self.known()) {
                    state.explore(self, env, &mut dial)?;
                    state
                        .owners
                        .service(
                            self,
                            &mut state.links,
                            env,
                            &mut dial,
                            idle_for,
                            &mut state.turn,
                        )
                        .await?;
                }
                self.service_network(&mut state, &mut input.hubs, env, now, ms);
            }

            self.drain_relay(&mut state, env, now, &mut dial).await;
            state.dial(self, env, &mut input.hubs, dial);
            if !stopping {
                for (slot, hash) in self.directory.take_wanted(LOADS - state.loads.len()) {
                    state
                        .loads
                        .push(Box::pin(self.run.load_router(slot, hash, ms)));
                }
            }
            let retry = state.links.drain(env, &mut input.hubs, &mut state.turn);
            if state.report <= now {
                let mut report = self.diagnostics(Owner::Router);
                if !stopping && state.owners.published() {
                    report.state = State::Ready
                }
                // The datagram hubs belong to this loop, not to the report.
                report.transports.ssu2 =
                    report.state != State::RouteDown && input.hubs.iter().any(Option::is_some);
                let drained = self.counts.drained_bytes();
                let counts = crate::driver::deltas::Counts::of(&report, drained);
                self.progress.deltas.report(env, now, &counts);
                status.send_replace(report);
                state.report = now + Duration::from_secs(1);
            }
            self.next_event(env, &mut input, &mut state, save, retry)
                .await?;
        }
    }
}
