// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use udp::reachability::{Action, Controller, Peer, RelayTarget, Session, Status};
use weaver_i2p_proto::ssu2::packet;

pub(super) type Opening = crate::BoxFuture<'static, (Family, Option<Network>)>;
const DEFERRED: usize = 16;
const DISCONNECTED: usize = 4000;

#[derive(Default)]
struct Reply {
    actions: Vec<Action>,
    record: Option<Verified>,
    compressed: Option<(Bytes, Vec<u8>)>,
    session: Option<u64>,
}

pub(super) struct Completed(Controller, Reply);
pub(super) enum Next {
    Incoming(udp::Event),
    Done(Box<Completed>),
}

pub(super) struct Network {
    introduction: Option<RouterHash>,
    pub hub: udp::Hub,
    family: Family,
    limit: udp::Limit,
    controller: Option<Controller>,
    work: Option<crate::BoxFuture<'static, Result<Box<Completed>>>>,
    deferred: VecDeque<(udp::Event, Charge)>,
    disconnected: Vec<RouterHash>,
    _pending: Charge,
    next_test: Instant,
    resume: Option<Instant>,
    via: Option<u64>,
    verified_until: Option<Instant>,
}
pub(super) async fn next(net: &mut Option<Network>, mut env: impl Env) -> Result<Next> {
    let Some(net) = net else {
        return pending().await;
    };
    if let Some(at) = net.resume {
        wait(env.now(), Some(at)).await;
        net.resume = None;
    }
    if let Some(job) = net.work.as_mut() {
        tokio::select! {
            done=job=>{net.work=None;Ok(Next::Done(done?))}
            event=net.hub.next(&mut env)=>Ok(Next::Incoming(event?))
        }
    } else if let Some((event, _)) = net.deferred.pop_front() {
        Ok(Next::Incoming(event))
    } else {
        Ok(Next::Incoming(net.hub.next(&mut env).await?))
    }
}
impl Network {
    pub async fn handle<E: Env + Clone + Sync>(
        slot: &mut Option<Self>,
        a: &mut Active<'_>,
        state: &mut StateLoop,
        env: &mut E,
        event: Result<Next>,
    ) {
        let Some(net) = slot.as_mut() else { return };
        match event {
            Ok(event) => {
                let _ = net.event(a, state, env, event).await;
            }
            Err(Error::Datagram(udp::Error::Socket | udp::Error::Send)) => {
                // Never carry sessions, queued ciphertext or reachability
                // evidence across a socket replacement.
                let family = net.family;
                net.cancel_introduction(&mut state.links);
                state.links.retire_family(family);
                *slot = None;
                state.bind_at[usize::from(family == Family::V6)] =
                    Some(env.now() + Duration::from_secs(5));
            }
            // Every other cause gets the same soft reset.
            Err(
                Error::Datagram(
                    udp::Error::Route(_)
                    | udp::Error::Address
                    | udp::Error::Endpoint(_)
                    | udp::Error::Packet
                    | udp::Error::Full
                    | udp::Error::Handshake
                    | udp::Error::Negotiation(_)
                    | udp::Error::Data(_)
                    | udp::Error::Closed(_)
                    | udp::Error::Expired
                    | udp::Error::Idle
                    | udp::Error::Replaced
                    | udp::Error::Worker
                    | udp::Error::Shutdown
                    | udp::Error::Budget(_),
                )
                | Error::Settings
                | Error::Budget(_)
                | Error::Storage(_)
                | Error::Bootstrap(_)
                | Error::Directory(_)
                | Error::Tunnels(_)
                | Error::Link(_)
                | Error::Reachability(_)
                | Error::Relay(_)
                | Error::Route
                | Error::Unknown
                | Error::Clock
                | Error::Random,
            ) => {
                if net.controller.is_none() && net.work.is_none() {
                    net.cancel_introduction(&mut state.links);
                    net.verified_until = None;
                    net.disconnected.clear();
                    net.controller = a.reachability(net.family).ok();
                }
                // Only the route watch can retire the whole generation.
                net.resume = Some(env.now() + Duration::from_secs(1));
            }
        }
    }

    fn cancel_introduction(&mut self, links: &mut Links) {
        if let Some(peer) = self.introduction.take()
            && links
                .connecting
                .remove(&peer)
                .is_some_and(|dial| !dial.last)
        {
            links
                .fallback
                .push_back((peer, crate::directory::Transport::Ntcp2));
        }
    }

    pub fn open(a: &mut Active<'_>, family: Family, now: Instant) -> Result<Option<Opening>> {
        let caps = a.caps.borrow().family(family).cloned();
        let Some(limit) = caps
            .as_ref()
            .and_then(|c| c.udp_payload_max)
            .and_then(|p| udp::Limit::route(family, p))
        else {
            return Ok(None);
        };
        let settings = a.owner.settings.unwrap_or_default();
        let tcp = a.tcp.clone();
        let keys = a.run.udp_keys()?;
        let hidden = a.hidden.clone();
        let controller = Some(a.reachability(family)?);
        let bound = a.incoming_udp.take_if(|h| h.family() == family);
        Ok(Some(Box::pin(async move {
            let hub = match bound {
                Some(hub) => Some(hub),
                None => udp::Hub::open(&tcp, family, settings.udp_links, hidden, keys)
                    .await
                    .ok()
                    .flatten(),
            };
            let Some(mut hub) = hub else {
                return (family, None);
            };
            // Disconnect notifications must still fit while the controller
            // is on a worker and the packet pool is exhausted. Both backing
            // allocations remain after draining a turn.
            let bytes = DISCONNECTED.next_power_of_two() * size_of::<RouterHash>()
                + DEFERRED * size_of::<(udp::Event, Charge)>();
            let Ok(pending) = tcp.shared.budget.charge(Class::Links, bytes) else {
                return (family, None);
            };
            hub.allow_incoming(settings.relay.is_some_and(|r| r.family == family));
            hub.allow_probes(true);
            (
                family,
                Some(Self {
                    introduction: None,
                    hub,
                    controller,
                    limit,
                    family,
                    next_test: now,
                    resume: None,
                    via: None,
                    verified_until: None,
                    work: None,
                    deferred: VecDeque::new(),
                    disconnected: Vec::new(),
                    _pending: pending,
                }),
            )
        })))
    }
    fn session(&self, dir: &Directory, id: u64) -> Option<Session> {
        let link = self.hub.link(id).ok()?;
        let ri = dir.get(&link.peer())?;
        let peer = Peer::from_verified(ri, self.limit, None).ok()?;
        Some(Session {
            peer,
            remote: link.remote(),
        })
    }
    pub fn deadline(&self) -> Option<Instant> {
        let ctl = self.controller.as_ref()?;
        ctl.next_deadline()
            .into_iter()
            .chain(self.via.map(|_| self.next_test))
            .chain(self.verified_until)
            .min()
    }
    pub fn reachable(&self, now: Instant) -> bool {
        self.verified_until.is_some_and(|at| now < at)
    }
    pub fn tick(&mut self, a: &Active<'_>, env: &mut (impl Env + Clone)) -> Result<()> {
        if self.controller.is_none() {
            return Ok(());
        }
        check(&a.caps, a.generation)?;
        let mut test = None;
        if !self.reachable(env.now()) {
            self.verified_until = None
        }
        if self.next_test <= env.now()
            && let Some(id) = self.via
        {
            self.next_test = env.now() + Duration::from_secs(180);
            if let Some(session) = self.session(&a.directory, id)
                && let Some(observed) = self.hub.link(id).ok().and_then(udp::Link::observed)
            {
                let saved = a
                    .caps
                    .borrow()
                    .family(self.family)
                    .and_then(|f| f.inbound)
                    .map(|e| e.0);
                let mismatch = saved.is_some_and(|endpoint| endpoint != observed);
                if mismatch {
                    self.verified_until = None;
                }
                test = Some((id, session, observed, a.directory.sequence()));
            } else {
                self.via = None
            }
        }
        let mut clock = env.clone();
        self.control(a, move |ctl, generation| {
            let mut reply = Reply {
                actions: ctl.tick(&mut clock, generation).unwrap_or_default(),
                ..Reply::default()
            };
            if let Some((id, session, observed, since)) = test {
                reply.session = Some(id);
                if let Ok(actions) =
                    ctl.begin_test(&mut clock, generation, session, observed, since)
                {
                    reply.actions.extend(actions);
                }
                if ctl.introducers(clock.now()).count() < 3
                    && let Ok(action) = ctl.request_tag(&clock, generation, session)
                {
                    reply.actions.push(action);
                }
            }
            reply
        });
        Ok(())
    }
    fn dispatch(&mut self, a: &mut Active<'_>, env: &mut impl Env, reply: Reply) -> Result<()> {
        check(&a.caps, a.generation)?;
        if let Some(id) = reply.session {
            self.hub.link(id)?;
        }
        if let Some(ri) = reply.record {
            let _ = a.directory.direct(ri);
        }
        if let Some(status) = self.hub.dispatch_prepared(
            env,
            a.generation,
            &a.directory,
            reply.actions.into_iter(),
            reply.compressed.as_ref(),
        )? && status != Status::Reachable
        {
            self.verified_until = None;
        }
        if let Some(endpoint) = self
            .controller
            .as_mut()
            .and_then(Controller::take_confirmed)
        {
            let saved = a
                .caps
                .borrow()
                .family(self.family)
                .and_then(|family| family.inbound);
            if saved.is_none_or(|(addr, _)| addr != endpoint) {
                self.hub.address_changed();
            }
            self.verified_until = saved
                .filter(|(addr, _)| *addr == endpoint)
                .map(|_| env.now() + Duration::from_secs(360));
            a.owner.net.verified_endpoint(endpoint);
        }
        Ok(())
    }

    pub fn introduce(
        &mut self,
        a: &Active<'_>,
        env: &mut (impl Env + Clone),
        remote: &Verified,
        state: &mut StateLoop,
    ) -> bool {
        let Ok(ms) = tcp::wall(env) else { return false };
        let Ok(targets) = RelayTarget::advertised(remote, self.limit, (ms / 1000) as u32) else {
            return false;
        };
        let mut missing = None;
        let mut candidates = Vec::new();
        for target in targets {
            let Some(id) = self.hub.id(target.via.router) else {
                let via = target.via.router;
                if via != a.hash() && !state.links.banned(via, env.now()) {
                    if !a.directory.contains(&via) {
                        state.want(via)
                    } else if !state.links.connecting.contains_key(&via) {
                        missing.get_or_insert(via);
                    }
                }
                continue;
            };
            let Some(session) = self.session(&a.directory, id) else {
                continue;
            };
            let Some(observed) = self.hub.link(id).ok().and_then(udp::Link::observed) else {
                continue;
            };
            candidates.push((id, session, target, observed));
        }
        if self.controller.is_some() && !candidates.is_empty() {
            let mut clock = env.clone();
            let hash = remote.hash();
            self.introduction = Some(hash);
            self.control(a, move |ctl, generation| {
                let mut reply = Reply::default();
                for (id, session, target, observed) in candidates {
                    if let Ok(actions) =
                        ctl.begin_relay(&mut clock, generation, session, target, observed)
                    {
                        reply.session = Some(id);
                        reply.actions = actions;
                        break;
                    }
                }
                reply
            });
            return true;
        }
        // Make one direct SSU2 introduction link at a time. An
        // introducer's own referral list is never followed recursively.
        if state.links.connecting.len() < 12
            && let Some(via) = missing
            && let Some(record) = a.directory.get(&via)
            && let Ok(id) = self.hub.start_connect(env, record, None)
        {
            state.links.dialing(
                via,
                links::Dial {
                    since: env.now(),
                    last: false,
                    fallback: false,
                },
                crate::directory::Transport::Ssu2,
                env,
            );
            state.links.pending.insert((self.family, id), via);
        }
        false
    }
    pub async fn event<E: Env + Clone + Sync>(
        &mut self,
        a: &mut Active<'_>,
        state: &mut StateLoop,
        env: &mut E,
        event: Next,
    ) -> Result<()> {
        let event = match event {
            Next::Done(done) => {
                let Completed(mut ctl, reply) = *done;
                for hash in self.disconnected.drain(..) {
                    ctl.disconnect(hash)
                }
                if ctl.status() != Status::Reachable {
                    self.verified_until = None;
                }
                self.controller = Some(ctl);
                let target = self.introduction.take();
                let empty = reply.actions.is_empty();
                let result = self.dispatch(a, env, reply);
                if let Some(hash) = target
                    && (empty || result.is_err())
                    && state.links.dial_failed(
                        hash,
                        crate::directory::Transport::Ssu2,
                        crate::events::LinkError::Introduction,
                        env,
                    )
                {
                    state.links.failed(&a.owner.budget, hash, env.now());
                }
                return result;
            }
            Next::Incoming(event) => event,
        };
        // Reachability work defers only control payloads and probes.
        let deferred = match &event {
            udp::Event::Control { payload, .. } => Some(payload.len()),
            udp::Event::Probe { wire, .. } => Some(wire.len()),
            udp::Event::Writable { .. }
            | udp::Event::Connected { .. }
            | udp::Event::Messages { .. }
            | udp::Event::Ended { .. } => None,
        };
        if self.work.is_some()
            && let Some(len) = deferred
        {
            if self.deferred.len() < DEFERRED
                && let Ok(charge) = a.owner.budget.charge(Class::Links, 2048)
            {
                self.deferred.push_back((event, charge));
            } else {
                self.hub.discard(len);
            }
            return Ok(());
        }
        let family = self.family;
        match event {
            udp::Event::Writable { id } => state.links.writable((family, id)),
            udp::Event::Connected { id, inbound } => {
                let hash = self.hub.link(id)?.peer();
                if let Some(ri) = inbound {
                    let _ = a.directory.direct(ri);
                }
                if let Err(error) = state.links.install_udp(a, family, id, hash) {
                    self.hub.reject(env, id);
                    return Err(error);
                }
                if state.links.pending.remove(&(family, id)).is_some() {
                    a.directory
                        .link_worked(&hash, crate::directory::Transport::Ssu2);
                    state
                        .links
                        .dial_worked(&hash, crate::directory::Transport::Ssu2, env);
                }
                state.connected(hash, env);
                if self.hub.link(id)?.observed().is_some() {
                    self.via = Some(id)
                }
            }
            udp::Event::Ended { id, reason } => {
                let reason = crate::events::LinkError::of_udp(&reason);
                if let Some(peer) = state.links.pending.remove(&(family, id))
                    && state
                        .links
                        .dial_failed(peer, crate::directory::Transport::Ssu2, reason, env)
                {
                    state.links.failed(&a.owner.budget, peer, env.now());
                }
                if let Some(peer) = state.links.ended(family, id) {
                    env.emit(&crate::events::Event::Link(crate::events::Link::Ended {
                        transport: crate::directory::Transport::Ssu2,
                        reason,
                    }));
                    if let Some(ctl) = &mut self.controller {
                        ctl.disconnect(peer)
                    } else if self.disconnected.len() < DISCONNECTED {
                        self.disconnected.push(peer)
                    }
                }
                if self.via == Some(id) {
                    self.via = None
                }
            }
            udp::Event::Messages { id, batch } => {
                if let Some(port) = state.links.udp_port((family, id)) {
                    for input in batch {
                        state.turn.spend(env, 1).await;
                        check(&a.caps, a.generation)?;
                        state.receive(a, env, &port, &input.bytes, None)?
                    }
                }
            }
            udp::Event::Probe { from, wire } => {
                let mut clock = env.clone();
                self.control(a, move |c, g| Reply {
                    actions: c
                        .probe(&mut clock, g, from, &mut wire.to_vec())
                        .unwrap_or_default(),
                    ..Reply::default()
                });
            }
            udp::Event::Control { id, payload } => {
                let Some(session) = self.session(&a.directory, id) else {
                    return Ok(());
                };
                let local = self.hub.link(id)?.observed();
                let wire = a
                    .directory
                    .get(&session.peer.hash)
                    .ok_or(Error::Unknown)?
                    .wire()
                    .clone();
                let mut clock = env.clone();
                let mut others = HashMap::new();
                let mut helper = None;
                for block in packet::blocks(&payload).unwrap_or_default() {
                    let hash = match block {
                        packet::Block::RelayIntro { initiator, .. } => Some(initiator),
                        packet::Block::PeerTest(p)
                            if p.message == packet::PeerTestMessage::Request =>
                        {
                            helper = state.links.other(family, id, random(env));
                            helper
                        }
                        packet::Block::PeerTest(p) => p.router,
                        _ => None,
                    };
                    if let Some(hash) = hash
                        && let Some(ri) = a.directory.get(&hash)
                        && let Ok(mut peer) = Peer::from_verified(ri, self.limit, None)
                    {
                        peer.admitted = a.directory.admitted(&hash);
                        others.insert(hash, peer);
                    }
                }
                let limit = self.limit;
                let ms = tcp::wall(env)?;
                self.control(a, move |c, g| {
                    let mut actions = Vec::new();
                    let blocks = packet::blocks(&payload).unwrap_or_default();
                    let record = blocks
                        .iter()
                        .copied()
                        .find(|block| matches!(block, packet::Block::RouterInfo { .. }))
                        .and_then(|block| udp::forwarded(block, ms).ok());
                    let mut filter = RecordFilter::new(session.peer.hash, record.as_ref(), &blocks);
                    if filter.named
                        && let Some(ri) = record.as_ref()
                        && let Ok(mut peer) = Peer::from_verified(ri, limit, None)
                    {
                        // A copy in the packet keeps the admission of the
                        // directory's copy, if there was one.
                        peer.admitted = others.get(&ri.hash()).and_then(|p| p.admitted);
                        others.insert(ri.hash(), peer);
                    }
                    for block in blocks {
                        let other = match block {
                            packet::Block::RelayIntro { initiator, .. } => others.get(&initiator),
                            packet::Block::PeerTest(p)
                                if p.message == packet::PeerTestMessage::Request =>
                            {
                                helper.and_then(|h| others.get(&h))
                            }
                            packet::Block::PeerTest(p) => p.router.and_then(|h| others.get(&h)),
                            _ => None,
                        }
                        .copied();
                        let result = c.session(&mut clock, g, session, block, other, local);
                        filter.accepted(c.take_vouched());
                        if let Ok(reply) = result {
                            if actions.len() + reply.len() > Action::MAX_BATCH {
                                return Reply::default();
                            }
                            actions.extend(reply)
                        }
                    }
                    let record = filter.admit(record);
                    Reply {
                        compressed: Action::prepare_record(&actions, wire),
                        actions,
                        record,
                        session: Some(id),
                    }
                });
            }
        }
        Ok(())
    }
    fn control(
        &mut self,
        a: &Active<'_>,
        op: impl FnOnce(&mut Controller, Generation) -> Reply + Send + 'static,
    ) {
        let Some(mut c) = self.controller.take() else {
            return;
        };
        let generation = a.generation;
        let tcp = a.tcp.clone();
        self.work = Some(Box::pin(async move {
            let route = &tcp.shared.route;
            Ok(route
                .guard_job(tcp.workers.run_wait(generation, 32768, move || {
                    let reply = op(&mut c, generation);
                    Box::new(Completed(c, reply))
                }))
                .await?)
        }));
    }
}

/// Which RouterInfo in a peer-test or relay packet may enter the directory:
/// the sender's own, or the third party a block of the same packet names
/// and the controller accepted. Any other record is dropped.
pub(super) struct RecordFilter {
    own: RouterHash,
    record: Option<RouterHash>,
    named: bool,
    vouched: bool,
}

impl RecordFilter {
    pub(super) fn new(
        own: RouterHash,
        record: Option<&Verified>,
        blocks: &[packet::Block<'_>],
    ) -> Self {
        let record = record.map(Verified::hash);
        let named = record.is_some_and(|hash| {
            blocks.iter().any(|block| match *block {
                packet::Block::PeerTest(p) => p.router == Some(hash),
                packet::Block::RelayIntro { initiator, .. } => initiator == hash,
                _ => false,
            })
        });
        Self {
            own,
            record,
            named,
            vouched: false,
        }
    }

    /// After each block: the router the controller just accepted, if any.
    pub(super) fn accepted(&mut self, vouched: Option<RouterHash>) {
        self.vouched |= self.named && vouched.is_some() && vouched == self.record;
    }

    pub(super) fn admit(self, record: Option<Verified>) -> Option<Verified> {
        record.filter(|ri| ri.hash() == self.own || self.vouched)
    }
}
