// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use udp::reachability::{Action, Controller, Peer, RelayTarget, Session, Status};
use weaver_i2p_proto::ssu2::packet;

type Completed = (Controller, Vec<Action>, Option<Verified>);
pub(super) enum Next {
    Incoming(udp::Event),
    Done(Box<Completed>),
}

pub(super) struct Network {
    pub hub: udp::Hub,
    family: Family,
    limit: udp::Limit,
    controller: Option<Controller>,
    work: Option<crate::BoxFuture<'static, Result<Box<Completed>>>>,
    deferred: VecDeque<(udp::Event, Charge)>,
    disconnected: Vec<RouterHash>,
    next_test: Instant,
    via: Option<u64>,
    verified_until: Option<Instant>,
}
pub(super) async fn next(net: &mut Option<Network>, mut env: impl Env) -> Result<Next> {
    let Some(net) = net else {
        return pending().await;
    };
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
    pub async fn open(a: &mut Active<'_>, family: Family, now: Instant) -> Result<Option<Self>> {
        let caps = a.caps.borrow().family(family).cloned();
        let Some(limit) = caps
            .as_ref()
            .and_then(|c| c.udp_payload_max)
            .and_then(|p| udp::Limit::route(family, p))
        else {
            return Ok(None);
        };
        let count = a.owner.settings.unwrap_or_default().udp_links;
        let mut hub = if a
            .incoming_udp
            .as_ref()
            .is_some_and(|h| h.family() == family)
        {
            a.incoming_udp.take().unwrap()
        } else {
            let Some(hub) = a.udp(family, count).await? else {
                return Ok(None);
            };
            hub
        };
        hub.allow_probes(true);
        let controller = Some(a.reachability(family)?);
        Ok(Some(Self {
            hub,
            controller,
            limit,
            family,
            next_test: now,
            via: None,
            verified_until: None,
            work: None,
            deferred: VecDeque::new(),
            disconnected: Vec::new(),
        }))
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
    pub async fn tick(&mut self, a: &Active<'_>, env: &mut impl Env) -> Result<()> {
        let Some(mut ctl) = self.controller.take() else {
            return Ok(());
        };
        let mut actions = ctl.tick(env, a.generation).unwrap_or_default();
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
                if saved.is_some_and(|endpoint| endpoint != observed) {
                    self.verified_until = None;
                } else if let Ok(test) = ctl.begin_test(env, a.generation, session, observed) {
                    actions.extend(test)
                }
                if ctl.introducers(env.now()).count() < 3
                    && let Ok(action) = ctl.request_tag(env, a.generation, session)
                {
                    actions.push(action)
                }
            } else {
                self.via = None
            }
        }
        if ctl.status() != Status::Reachable {
            self.verified_until = None;
        }
        self.controller = Some(ctl);
        self.dispatch(a, env, actions).await
    }
    async fn dispatch(
        &mut self,
        a: &Active<'_>,
        env: &mut impl Env,
        actions: Vec<Action>,
    ) -> Result<()> {
        if !actions.is_empty()
            && let Some(status) = self
                .hub
                .dispatch(env, a.generation, &a.directory, actions)
                .await?
        {
            self.verified_until =
                (status == Status::Reachable).then(|| env.now() + Duration::from_secs(360));
        }
        Ok(())
    }

    pub async fn introduce(
        &mut self,
        a: &Active<'_>,
        env: &mut impl Env,
        remote: &Verified,
        state: &mut StateLoop,
    ) -> bool {
        let Ok(ms) = tcp::wall(env) else { return false };
        let Ok(targets) = RelayTarget::advertised(remote, self.limit, (ms / 1000) as u32) else {
            return false;
        };
        let mut missing = None;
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
            if let Some(ctl) = &mut self.controller
                && let Ok(actions) = ctl.begin_relay(env, a.generation, session, target, observed)
                && self.dispatch(a, env, actions).await.is_ok()
            {
                return true;
            }
        }
        // Make one direct SSU2 introduction link at a time. An
        // introducer's own referral list is never followed recursively.
        if state.links.connecting.len() < 12
            && let Some(via) = missing
            && let Some(record) = a.directory.get(&via)
            && let Ok(id) = self.hub.connect(env, record, None).await
        {
            state.links.connecting.insert(via, env.now());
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
                let (mut ctl, actions, record) = *done;
                for hash in self.disconnected.drain(..) {
                    ctl.disconnect(hash)
                }
                if let Some(ri) = record {
                    let _ = a.directory.direct(ri);
                }
                if ctl.status() != Status::Reachable {
                    self.verified_until = None;
                }
                self.controller = Some(ctl);
                return self.dispatch(a, env, actions).await;
            }
            Next::Incoming(event) => event,
        };
        if self.work.is_some()
            && matches!(event, udp::Event::Control { .. } | udp::Event::Probe { .. })
        {
            if self.deferred.len() < 16
                && let Ok(charge) = a.owner.budget.charge(Class::Links, 2048)
            {
                self.deferred.push_back((event, charge));
            }
            return Ok(());
        }
        let family = self.family;
        match event {
            udp::Event::Connected { id, inbound } => {
                let hash = self.hub.link(id)?.peer();
                if let Some(ri) = inbound {
                    let _ = a.directory.direct(ri);
                }
                state.links.pending.remove(&(family, id));
                state.connected(a, hash, env)?;
                state.links.install_udp(a, family, id, hash)?;
                if self.hub.link(id)?.observed().is_some() {
                    self.via = Some(id)
                }
            }
            udp::Event::Ended { id, .. } => {
                if let Some(peer) = state.links.pending.remove(&(family, id)) {
                    state.links.connecting.remove(&peer);
                    state.links.fallback.push_back(peer);
                }
                if let Some(peer) = state.links.active_udp.remove(&(family, id)) {
                    if state
                        .links
                        .ports
                        .get(&peer)
                        .is_some_and(|p| p.udp == Some((family, id)))
                    {
                        state.links.ports.remove(&peer);
                    }
                    if let Some(ctl) = &mut self.controller {
                        ctl.disconnect(peer)
                    } else if self.disconnected.len() < 4000 {
                        self.disconnected.push(peer)
                    }
                }
                if self.via == Some(id) {
                    self.via = None
                }
            }
            udp::Event::Messages { id, batch } => {
                let peer = self.hub.link(id)?.peer();
                if let Some(port) = state.links.ports.get(&peer).cloned() {
                    for input in batch {
                        state.receive(a, env, &port, &input.bytes).await?
                    }
                }
            }
            udp::Event::Probe { from, wire } => {
                let mut clock = env.clone();
                self.control(a, move |c, g| {
                    (
                        c.probe(&mut clock, g, from, &mut wire.to_vec())
                            .unwrap_or_default(),
                        None,
                    )
                });
            }
            udp::Event::Control { id, payload } => {
                let Some(session) = self.session(&a.directory, id) else {
                    return Ok(());
                };
                let local = self.hub.link(id)?.observed();
                let mut clock = env.clone();
                let mut others = HashMap::new();
                for block in packet::blocks(&payload).unwrap_or_default() {
                    let hash = match block {
                        packet::Block::RelayIntro { initiator, .. } => Some(initiator),
                        packet::Block::PeerTest(p) if p.message == 1 => {
                            state.links.active_udp.iter().find_map(|(&(f, i), &hash)| {
                                (f == family && i != id).then_some(hash)
                            })
                        }
                        packet::Block::PeerTest(p) => p.router,
                        _ => None,
                    };
                    if let Some(hash) = hash
                        && let Some(ri) = a.directory.get(&hash)
                        && let Ok(peer) = Peer::from_verified(ri, self.limit, None)
                    {
                        others.insert(hash, peer);
                    }
                }
                let limit = self.limit;
                let ms = tcp::wall(env)?;
                self.control(a, move |c, g| {
                    let mut actions = Vec::new();
                    let record = packet::blocks(&payload)
                        .unwrap_or_default()
                        .into_iter()
                        .find(|block| matches!(block, packet::Block::RouterInfo { .. }))
                        .and_then(|block| udp::forwarded(block, ms).ok())
                        .filter(|ri| {
                            packet::blocks(&payload)
                                .unwrap_or_default()
                                .into_iter()
                                .any(|block| match block {
                                    packet::Block::PeerTest(p) => p.router == Some(ri.hash()),
                                    packet::Block::RelayIntro { initiator, .. } => {
                                        initiator == ri.hash()
                                    }
                                    _ => false,
                                })
                        });
                    if let Some(ri) = record.as_ref()
                        && let Ok(peer) = Peer::from_verified(ri, limit, None)
                    {
                        others.insert(ri.hash(), peer);
                    }
                    for block in packet::blocks(&payload).unwrap_or_default() {
                        let other = match block {
                            packet::Block::RelayIntro { initiator, .. } => others.get(&initiator),
                            packet::Block::PeerTest(p) if p.message == 1 => others.values().next(),
                            packet::Block::PeerTest(p) => p.router.and_then(|h| others.get(&h)),
                            _ => None,
                        }
                        .copied();
                        if let Ok(reply) = c.session(&mut clock, g, session, block, other, local) {
                            actions.extend(reply)
                        }
                    }
                    (actions, record)
                });
            }
        }
        Ok(())
    }
    fn control(
        &mut self,
        a: &Active<'_>,
        op: impl FnOnce(&mut Controller, Generation) -> (Vec<Action>, Option<Verified>) + Send + 'static,
    ) {
        let Some(mut c) = self.controller.take() else {
            return;
        };
        let generation = a.generation;
        let tcp = a.tcp.clone();
        self.work = Some(Box::pin(async move {
            let done = tcp
                .workers
                .run_wait(generation, 32768, move || {
                    let (actions, record) = op(&mut c, generation);
                    Ok(Box::new((c, actions, record)))
                })
                .await?;
            Ok(tcp.shared.route.take(done)?)
        }));
    }
}
