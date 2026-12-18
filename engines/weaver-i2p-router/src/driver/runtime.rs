// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Futures for sockets, handshakes and record checks are polled by one
//! owner. Dropping the owner retires the route before any queued work can
//! escape onto a replacement generation.
mod links;
mod network;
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

pub struct Control {
    handle: address::RouterHandle,
    diagnostics: watch::Receiver<Diagnostics>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
}

impl Control {
    pub fn is_finished(&self) -> bool {
        self.task.is_finished() || self.diagnostics.has_changed().is_err()
    }

    pub fn handle(&self) -> &address::RouterHandle {
        &self.handle
    }
    pub fn diagnostics(&self) -> watch::Receiver<Diagnostics> {
        self.diagnostics.clone()
    }
    pub async fn shutdown(self) -> Result<()> {
        self.stop.send_replace(true);
        self.task.await.map_err(|_| Error::Route)?
    }
}

impl Configured {
    /// Call on first demand. Each environment clone must draw fresh
    /// independent entropy and share the same monotonic timeline.
    pub async fn serve<E: Env + Clone + Sync>(
        mut self,
        mut env: E,
        signers: Vec<Signer>,
    ) -> Result<Control> {
        let (ready, started) = oneshot::channel();
        let (stop, stopping) = watch::channel(false);
        let task = tokio::spawn(async move {
            let demand = Demand {
                downloading: 1,
                ..Demand::default()
            };
            let mut active = self
                .activate(&mut env, demand, false)
                .await?
                .ok_or(Error::Settings)?;
            if active.known() < MIN_KNOWN && active.owner.port.sources().is_empty() {
                active.progress.blocked = Some(Reason::NeedsSources);
            }
            let count = active.owner.settings.unwrap_or_default().addresses;
            let (handle, requests) = active
                .addresses(count.into())
                .map_err(|_| Error::Settings)?;
            let (status, diagnostics) = watch::channel(active.diagnostics(Owner::Router));
            if ready.send((handle, diagnostics)).is_err() {
                return Ok(());
            }
            let result = active
                .drive(&mut env, requests, signers, stopping, &status)
                .await;
            if let Err(error) = &result {
                status.send_modify(|s| s.state = State::failure(error));
            }
            result?;
            if !matches!(active.shutdown(&env).await?, Shutdown::Stopped) {
                return Err(Error::Route);
            }
            status.send_modify(|s| s.state = State::Off);
            Ok(())
        });
        let Ok((handle, diagnostics)) = started.await else {
            task.await.map_err(|_| Error::Route)??;
            return Err(Error::Route);
        };
        Ok(Control {
            handle,
            diagnostics,
            stop,
            task,
        })
    }
}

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

struct StateLoop {
    opening: FuturesUnordered<network::Opening>,
    bind_at: [Option<Instant>; 2],
    turn: Turn,
    last_timer: Option<Instant>,
    publication: Option<
        crate::BoxFuture<'static, std::result::Result<recovery::Publication, recovery::Error>>,
    >,
    signed: Option<recovery::Publication>,
    links: Links,
    owners: HashMap<Owner, Paths>,
    lookups: HashMap<RouterHash, (lookup::Direct, Instant)>,
    wanted: VecDeque<RouterHash>,
    explore: Instant,
    seeding: bool,
    idle: Option<Instant>,
    report: Instant,
}

const REDUCE_PATHS: Duration = Duration::from_secs(4 * 60);
const CLOSE_PATHS: Duration = Duration::from_secs(21 * 60);

impl StateLoop {
    fn new(now: Instant) -> Self {
        Self {
            links: Links::default(),
            opening: FuturesUnordered::new(),
            bind_at: [Some(now); 2],
            turn: Turn::new(now),
            last_timer: None,
            publication: None,
            signed: None,
            owners: HashMap::from([(Owner::Router, Paths::new(None, now))]),
            lookups: HashMap::new(),
            wanted: VecDeque::new(),
            explore: now,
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
    fn resume_demand(&mut self, now: Instant, known: usize) {
        if self.idle.take().is_some() {
            if known < MIN_KNOWN || !self.wanted.is_empty() {
                self.explore = self.explore.min(now + Duration::from_secs(3));
            }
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
            .values()
            .map(Paths::deadline)
            .chain([self.explore])
            .chain(transition)
            .min()
    }
    fn connected(&mut self, a: &mut Active<'_>, peer: RouterHash, env: &impl Env) -> Result<()> {
        let now = env.now();
        if let Some(start) = self.links.connecting.remove(&peer) {
            let rtt = now
                .saturating_duration_since(start)
                .as_millis()
                .min(u32::MAX as u128);
            a.run.observe(
                &a.directory,
                peer,
                UnixSeconds(tcp::wall(env)? / 1000),
                Some(rtt as u32),
            )?;
        }
        self.links.attempts.remove(&peer);
        for paths in self.owners.values_mut() {
            paths.wake(now)
        }
        Ok(())
    }
    fn want(&mut self, peer: RouterHash) {
        if self.wanted.len() < 64
            && !self.wanted.contains(&peer)
            && !self.lookups.contains_key(&peer)
        {
            self.wanted.push_back(peer)
        }
    }
    fn explore(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        dial: &mut Vec<RouterHash>,
    ) -> Result<()> {
        let now = env.now();
        if self.explore > now {
            return Ok(());
        }
        let ms = tcp::wall(env)?;
        self.lookups.retain(|_, (request, expires)| {
            if *expires > now {
                return true;
            }
            let _ = a.directory.cancel_lookup(request);
            false
        });
        // A sparse directory is urgent only while serving demand. Keep
        // idle exploration on the normal cadence even below the target.
        let urgent = self.idle.is_none() && (a.known() < MIN_KNOWN || !self.wanted.is_empty());
        self.explore = now + Duration::from_secs(if urgent { 3 } else { 45 });
        if self.lookups.len() >= 16 || a.known() == 0 {
            return Ok(());
        }
        let target = self.wanted.pop_front().unwrap_or_else(|| {
            let mut hash = [0; 32];
            env.fill(&mut hash);
            RouterHash::new(hash)
        });
        let local = a.hash();
        let peers = a
            .directory
            .closest(target.as_bytes(), UnixSeconds(ms / 1000), 8)
            .unwrap_or_default();
        for hash in peers {
            if self.links.banned(hash, now) {
                continue;
            }
            let Some(mut port) = self.links.ports.get(&hash).cloned() else {
                dial.push(hash);
                continue;
            };
            let peer = lookup::Peer {
                hash,
                generation: a.generation,
            };
            if let Ok(request) =
                a.directory
                    .queue_on(peer, local, target, random(env), ms, |wire| {
                        port.enqueue(env, wire).map_err(|_| directory::Error::Full)
                    })
            {
                self.lookups
                    .insert(target, (request, now + Duration::from_secs(20)));
                return Ok(());
            }
        }
        self.want(target);
        Ok(())
    }
    fn build(
        &mut self,
        a: &mut Active<'_>,
        env: &impl Env,
        port: &Port,
        msg: &Message<'_>,
        gateway: bool,
    ) {
        if self.links.builds < 16
            && let Ok(job) = a.relay.prepare(env, &mut a.tunnels, port, msg, gateway)
        {
            self.links.builds += 1;
            self.links
                .jobs
                .push(Box::pin(async move { Event::Build(job.await.ok()) }));
        } else {
            a.tcp.shared.metrics.discard(msg.payload.len());
        }
    }

    fn forward(&mut self, a: &mut Active<'_>, env: &mut impl Env, port: &Port, msg: &Message<'_>) {
        if let Ok(builds) = a.relay.forward_data(env, port, msg) {
            for wire in builds {
                if let Ok(nested) = Message::parse(Header::Short, &wire, 4352) {
                    self.build(a, env, port, &nested, true);
                }
            }
        }
    }

    fn receive(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        port: &Port,
        wire: &[u8],
    ) -> Result<()> {
        let Ok(msg) = Message::parse(Header::Short, wire, 65535) else {
            return Ok(());
        };
        let ms = tcp::wall(env)?;
        if weaver_i2p_proto::i2np::expired(msg.expiration_ms, ms) {
            return Ok(());
        }
        match msg.kind {
            // Plan 190 §4.7. Directory contents, even a negative answer,
            // must never be observable through a peer's lookup.
            MessageType::DatabaseLookup => {}
            MessageType::DatabaseStore | MessageType::DatabaseSearchReply => {
                let Some(key) = msg.payload.first_chunk::<32>() else {
                    return Ok(());
                };
                let target = RouterHash::new(*key);
                let peer = lookup::Peer {
                    hash: port.peer(),
                    generation: a.generation,
                };
                if let Some((request, _)) = self.lookups.get_mut(&target)
                    && let Ok(reply) = request.reply(peer, a.hash(), wire, ms)
                {
                    let workers = a.owner.workers.clone();
                    self.links.jobs.push(Box::pin(async move {
                        Event::Lookup(target, reply.verify(&workers).await.ok())
                    }));
                }
            }
            MessageType::Garlic => self.build(a, env, port, &msg, true),
            MessageType::ShortTunnelBuild => {
                if matches!(
                    a.tunnels.finish(env, port, None, &msg),
                    Err(tunnels::Error::Unknown)
                ) {
                    self.build(a, env, port, &msg, false);
                }
            }
            MessageType::TunnelData => {
                let Ok(mut body) = <[u8; 1028]>::try_from(msg.payload) else {
                    return Ok(());
                };
                let mut items = Vec::new();
                let received = a.tunnels.receive(env, port, &mut body, |owner, id, item| {
                    if let Ok(charge) = a
                        .owner
                        .budget
                        .charge(Class::Links, item.payload.len() + 128)
                        && let Ok(bytes) = item.encode(Header::Standard, 65535)
                    {
                        items.push((owner, id, bytes, charge))
                    } else {
                        a.tcp.shared.metrics.discard(item.payload.len());
                    }
                });
                if matches!(received, Err(tunnels::Error::Unknown)) {
                    self.forward(a, env, port, &msg);
                }
                for (owner, id, bytes, _charge) in items {
                    let Ok(item) = Message::parse(Header::Standard, &bytes, 65535) else {
                        continue;
                    };
                    if let Some(paths) = self.owners.get_mut(&owner)
                        && paths.received(id, &item, env.now())
                    {
                        continue;
                    }
                    if matches!(
                        a.tunnels.finish(env, port, Some(id), &item),
                        Err(tunnels::Error::Unknown)
                    ) && let Some(addr) =
                        self.owners.get_mut(&owner).and_then(|s| s.address.as_mut())
                    {
                        let _ = addr.receive(env, owner, id, item);
                    }
                }
            }
            MessageType::TunnelGateway => {
                self.forward(a, env, port, &msg);
            }
            MessageType::DeliveryStatus => {
                let _ = a.relay.acknowledge(env, port, &msg);
            }
            _ => {}
        }
        Ok(())
    }

    async fn event<E: Env + Clone + Sync>(
        &mut self,
        a: &mut Active<'_>,
        env: &mut E,
        event: Event,
    ) -> Result<()> {
        let ms = tcp::wall(env)?;
        match event {
            Event::Open(target, result) => {
                if target.is_none() {
                    self.links.inbound -= 1
                }
                match *result {
                    Ok(link) => {
                        self.connected(a, link.peer(), env)?;
                        let _ = self.links.install(a, link, env.clone());
                    }
                    Err(err) => {
                        if let Some(peer) = target {
                            self.links.connecting.remove(&peer);
                            if !matches!(
                                err,
                                tcp::Error::Busy | tcp::Error::Budget(_) | tcp::Error::Worker
                            ) {
                                self.links.failed(peer, env.now());
                                a.run
                                    .observe(&a.directory, peer, UnixSeconds(ms / 1000), None)?;
                            }
                        }
                    }
                }
            }
            Event::Closed(hash) => {
                self.links.closed(hash, None);
            }
            Event::Read(peer, socket, items) => {
                if let Some(port) = self.links.ports.get(&peer).cloned() {
                    for item in items {
                        self.turn.spend(env, 1).await;
                        check(&a.caps, a.generation)?;
                        match item {
                            links::Input::Data(wire, _credit) => {
                                self.receive(a, env, &port, &wire)?
                            }
                            links::Input::Record(wire, _credit) => {
                                self.links.verify(a, peer, wire, ms)
                            }
                        }
                    }
                    self.links.resume(socket, env.clone());
                }
            }
            Event::Build(checked) => {
                self.links.builds -= 1;
                if let Some(checked) = checked {
                    let _ = a.relay.finish(env, &mut a.tunnels, *checked);
                }
            }
            Event::Verified(ri) => {
                self.links.checks -= 1;
                if let Some(ri) = ri {
                    let _ = a.directory.direct(ri);
                }
            }
            Event::Lookup(target, result) => {
                let Some((request, _)) = self.lookups.remove(&target) else {
                    return Ok(());
                };
                match result
                    .and_then(|reply| a.directory.finish_lookup(reply, a.generation, ms).ok())
                {
                    Some(lookup::Outcome::Referrals(peers)) => {
                        for hash in peers {
                            if hash != a.hash() && !a.directory.contains(&hash) {
                                self.want(hash)
                            }
                        }
                    }
                    None => {
                        let _ = a.directory.cancel_lookup(&request);
                    }
                    _ => {}
                }
            }
            Event::Seed(result) => {
                self.seeding = false;
                if a.import_seed(env, result).is_err() {
                    check(&a.caps, a.generation)?;
                    if a.retry.at.is_none() {
                        a.retry.failed(env.now())
                    }
                    if a.known() > 0 {
                        a.progress.blocked = None
                    }
                }
            }
        }
        Ok(())
    }

    fn seed(&mut self, a: &mut Active<'_>, now_ms: u64, signers: &Arc<Vec<Signer>>) {
        self.seeding = true;
        a.retry.at = None;
        let signers = signers.clone();
        let net = a.owner.net.clone();
        let port = a.owner.port.clone();
        let workers = a.owner.workers.clone();
        let budget = a.owner.budget.clone();
        self.links.jobs.push(Box::pin(async move {
            Event::Seed(
                bootstrap::fetch(
                    net.as_ref(),
                    port.as_ref(),
                    &signers,
                    &workers,
                    &budget,
                    now_ms,
                )
                .await,
            )
        }))
    }

    fn dial<E: Env + Sync + Clone>(
        &mut self,
        a: &Active<'_>,
        env: &mut E,
        hubs: &mut [Option<network::Network>; 2],
        wanted: Vec<RouterHash>,
    ) {
        let now = env.now();
        self.links
            .connecting
            .retain(|_, t| now.saturating_duration_since(*t) < Duration::from_secs(35));
        let fallback = std::mem::take(&mut self.links.fallback);
        'peers: for (peer, tcp_only) in fallback
            .into_iter()
            .map(|p| (p, true))
            .chain(wanted.into_iter().map(|p| (p, false)))
        {
            if self.links.connecting.len() >= 12 {
                break;
            }
            if peer == a.hash()
                || self.links.ports.contains_key(&peer)
                || self.links.banned(peer, now)
                || self.links.connecting.contains_key(&peer)
            {
                continue;
            }
            let Some(ri) = a.directory.get(&peer) else {
                self.want(peer);
                continue;
            };
            self.links.connecting.insert(peer, now);
            if !tcp_only {
                for net in hubs.iter_mut().flatten() {
                    if let Ok(id) = net.hub.start_connect(env, ri, None) {
                        self.links.pending.insert((net.hub.family(), id), peer);
                        continue 'peers;
                    }
                    if net.introduce(a, env, ri, self) {
                        continue 'peers;
                    }
                }
            }
            let tcp = a.tcp.clone();
            let wire = ri.wire().clone();
            let entropy = Entropy::draw(env);
            let clock = env.clone();
            self.links.jobs.push(Box::pin(async move {
                Event::Open(
                    Some(peer),
                    Box::new(tcp.connect(&clock, wire, entropy).await),
                )
            }));
        }
    }
}

impl Active<'_> {
    // Accepted sources and signers are immutable for this generation.
    // Editing either replaces the generation through the server registry.
    async fn blocked(
        &mut self,
        mut stop: watch::Receiver<bool>,
        status: &watch::Sender<Diagnostics>,
    ) -> Result<()> {
        self.listener = None;
        self.incoming_udp = None;
        self.tcp.shared.route.retire();
        self.progress.blocked = Some(Reason::NeedsSources);
        self.retry.at = None;
        status.send_replace(self.diagnostics(Owner::Router));
        let mut caps = self.caps.clone();
        loop {
            check(&self.caps, self.generation)?;
            tokio::select! {
                _ = stop.changed() => return Ok(()),
                _ = caps.changed() => {}
            }
        }
    }

    pub(crate) async fn drive<E: Env + Clone + Sync>(
        &mut self,
        env: &mut E,
        mut requests: Requests,
        signers: Vec<Signer>,
        mut stop: watch::Receiver<bool>,
        status: &watch::Sender<Diagnostics>,
    ) -> Result<()> {
        let signers = Arc::new(signers);
        let mut state = StateLoop::new(env.now());
        let mut caps = self.caps.clone();
        let no_sources = self.owner.settings.is_some() && self.owner.port.sources().is_empty();
        if no_sources && self.known() < MIN_KNOWN {
            return self.blocked(stop, status).await;
        }
        let mut hubs = [None, None];
        let mut stopping = false;
        let mut save: Option<recovery::Save> = None;
        let mut accept_at = env.now();
        let inbound_limit = self.tcp.opening_limit;
        loop {
            state.turn.spend(env, 1).await;
            check(&self.caps, self.generation)?;
            let now = env.now();
            let ms = tcp::wall(env)?;
            if !stopping {
                for (i, family) in [Family::V4, Family::V6].into_iter().enumerate() {
                    if !state.bind_at[i].is_some_and(|at| at <= now) {
                        continue;
                    }
                    state.bind_at[i] = None;
                    match network::Network::open(self, family, now) {
                        Ok(Some(mut job)) => match futures::FutureExt::now_or_never(&mut job) {
                            Some((_, Some(net))) => hubs[i] = Some(net),
                            Some((_, None)) => {
                                state.bind_at[i] = Some(now + Duration::from_secs(5))
                            }
                            None => state.opening.push(job),
                        },
                        Ok(None) => {}
                        Err(_) => state.bind_at[i] = Some(now + Duration::from_secs(5)),
                    }
                }
            }
            let maintenance = self
                .maintenance_deadline(save.is_none())
                .is_some_and(|at| at <= now);
            if maintenance {
                self.tunnels.expire(now);
                self.relay.tick(&mut self.tunnels, now);
            }
            if stopping && self.relay.stopped() {
                if let Some(batch) = save.take() {
                    batch.drain(&mut self.run, &mut self.directory).await;
                }
                return Ok(());
            }
            if !stopping && save.is_none() && now >= self.run.next_save() {
                save = self
                    .run
                    .start_save(&mut self.directory, env)
                    .unwrap_or_default();
            }
            let mut dial = Vec::new();
            if !stopping {
                state.owners.retain(|_, paths| {
                    let keep = !paths.address.as_ref().is_some_and(Address::is_closed);
                    if !keep {
                        paths.remove(&mut self.tunnels)
                    }
                    keep
                });
                let idle_for = if self.tier.is_none() && state.owners.len() == 1 {
                    let idle = now.saturating_duration_since(*state.idle.get_or_insert(now));
                    if idle >= CLOSE_PATHS {
                        for paths in state.owners.values_mut() {
                            paths.remove(&mut self.tunnels)
                        }
                        drop(hubs);
                        drop(state);
                        status.send_modify(|s| {
                            s.state = State::Idle;
                            s.tcp_links = 0;
                            s.udp_links = 0
                        });
                        let addr = loop {
                            tokio::select! {
                                _=caps.changed()=>check(&self.caps, self.generation)?,
                                _=stop.changed()=>{
                                    if let Some(batch) = save.take() {
                                        batch.drain(&mut self.run, &mut self.directory).await;
                                    }
                                    return Ok(())
                                },
                                _=async {save.as_mut().unwrap().finish(&mut self.run, &mut self.directory).await},if save.is_some()=>save=None,
                                open=requests.next(env.clone())=>match open {
                                    Ok(addr)=>break addr,
                                    Err(address::Error::Down)=>return Err(Error::Route),
                                    Err(_)=>{}
                                },
                            }
                        };
                        state = StateLoop::new(env.now());
                        state
                            .owners
                            .insert(addr.owner(), Paths::new(Some(addr), env.now()));
                        hubs = [None, None];
                        continue;
                    }
                    Some(idle)
                } else {
                    state.resume_demand(now, self.known());
                    None
                };
                if self.known() < MIN_KNOWN
                    && !state.seeding
                    && self.retry.at.is_none_or(|at| at <= now)
                {
                    if no_sources {
                        drop(state);
                        drop(hubs);
                        if let Some(batch) = save.take() {
                            batch.drain(&mut self.run, &mut self.directory).await;
                        }
                        return self.blocked(stop, status).await;
                    }
                    state.seed(self, ms, &signers)
                } else if self.known() >= MIN_KNOWN {
                    self.retry.at = None;
                    self.progress.blocked = None
                }
                if !state.parked(self.known()) {
                    state.explore(self, env, &mut dial)?;
                    let exploratory = state
                        .owners
                        .get(&Owner::Router)
                        .and_then(Paths::exploratory);
                    for paths in state.owners.values_mut() {
                        state.turn.spend(env, 4).await;
                        if maintenance || paths.needs_update(&self.tunnels, now, idle_for) {
                            paths.update(
                                self,
                                &state.links,
                                env,
                                &mut dial,
                                idle_for,
                                exploratory,
                            )?;
                        }
                        paths.output(self, &state.links, env, &mut dial);
                    }
                }
                for net in hubs.iter_mut().flatten() {
                    if net.deadline().is_some_and(|at| at <= now) {
                        let _ = net.tick(self, env);
                    }
                }
                if let Some(relay) = self.owner.settings.and_then(|s| s.relay)
                    && let Some(net) = hubs
                        .iter_mut()
                        .flatten()
                        .find(|n| n.hub.family() == relay.family)
                {
                    if self.reachable && !net.reachable(now) {
                        self.tcp.refresh(self.hidden.clone());
                        net.hub.refresh(self.hidden.clone());
                    }
                    self.reachable = net.reachable(now);
                    if let Some(record) = state.signed.take()
                        && self.reachable
                        && self.run.install_publication(&record).is_ok()
                    {
                        self.tcp.refresh(record.signed.clone());
                        net.hub.refresh(record.signed);
                        if let Ok(peers) = self.directory.closest(
                            self.tcp.hash().as_bytes(),
                            UnixSeconds(ms / 1000),
                            3,
                        ) {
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
            state.dial(self, env, &mut hubs, dial);
            let retry = state.links.drain(env, &mut hubs, &mut state.turn);
            if state.report <= now {
                let mut report = self.diagnostics(Owner::Router);
                if !stopping
                    && state
                        .owners
                        .values()
                        .any(|p| p.address.as_ref().is_some_and(Address::is_published))
                {
                    report.state = State::Ready
                }
                status.send_replace(report);
                state.report = now + Duration::from_secs(1);
            }
            let mut deadline = self.maintenance_deadline(save.is_none() && !stopping);
            if !stopping {
                deadline = deadline
                    .into_iter()
                    .chain(state.path_deadline(self.known(), now))
                    .chain(state.bind_at.into_iter().flatten())
                    .chain(hubs.iter().flatten().filter_map(network::Network::deadline))
                    .min();
            }
            if !stopping {
                deadline = state.timer(deadline);
            }
            let deadline = deadline.into_iter().chain(retry).min();
            let [v4, v6] = &mut hubs;
            let listener = self.listener.clone();
            if listener.is_some() {
                accept_at = accept_at.max(self.tcp.next_accept(now));
            }
            tokio::select! {
                Some((family,net))=state.opening.next(),if !state.opening.is_empty() && !stopping=>{
                    let i=usize::from(family==Family::V6);
                    if net.is_none(){state.bind_at[i]=Some(env.now()+Duration::from_secs(5));}
                    hubs[i]=net;
                }
                result = async {state.publication.as_mut().unwrap().await}, if state.publication.is_some() && !stopping => {
                    state.publication = None;
                    state.signed = result.ok();
                }
                _=async {save.as_mut().unwrap().finish(&mut self.run, &mut self.directory).await},if save.is_some()=>save=None,
                _=caps.changed()=>{check(&self.caps,self.generation)?;}
                _=stop.changed(),if !stopping=>{
                    stopping=true;
                    state.owners.clear();
                    self.retry.at=None;
                    self.begin_stop(env);
                }
                result=async{
                    if accept_at > now {wait(env.now(), Some(accept_at)).await;}
                    listener.unwrap().accept().await
                },if self.listener.is_some()&&!stopping&&state.links.inbound<inbound_limit=>{
                    match result {
                        Ok((stream,addr))=>state.links.accept(self.tcp.clone(),stream,addr,env.clone()),
                        Err(_)=>accept_at=env.now()+Duration::from_secs(1),
                    }
                }
                open=requests.next(env.clone()),if !stopping=>match open {
                    Ok(addr)=>{state.owners.insert(addr.owner(),Paths::new(Some(addr),env.now()));}
                    Err(address::Error::Down)=>return Err(Error::Route),
                    Err(_)=>{}
                },
                _=poll_fn(|cx|{
                    let mut ready=std::task::Poll::Pending;
                    for paths in state.owners.values_mut(){if paths.poll(cx).is_ready(){ready=std::task::Poll::Ready(())}}
                    ready
                }),if !stopping=>{}
                Some(event)=state.links.jobs.next(),if !state.links.jobs.is_empty()=>state.event(self,env,event).await?,
                event=network::next(v4,env.clone())=>{v4.as_mut().unwrap().handle(self,&mut state,env,event).await;}
                event=network::next(v6,env.clone())=>{v6.as_mut().unwrap().handle(self,&mut state,env,event).await;}
                _=wait(now,deadline)=>{
                    state.last_timer = Some(env.now());
                    self.progress.wakeups = self.progress.wakeups.saturating_add(1);
                }
            }
        }
    }
}
