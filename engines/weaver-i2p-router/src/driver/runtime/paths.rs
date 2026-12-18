// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use address::transport::Outgoing;
use std::task::{Context, Poll};
mod probes;

const RENEW: Duration = Duration::from_secs(90);
struct Build {
    id: TunnelId,
    inbound: bool,
    started: Instant,
    first: RouterHash,
}
struct Selection {
    hops: Vec<RouterHash>,
    inbound: bool,
    expires: Instant,
}
pub(super) struct Paths {
    pub address: Option<Address>,
    owner: Owner,
    live: [Vec<TunnelId>; 2],
    builds: Vec<Build>,
    selected: Option<Selection>,
    due: Instant,
    dirty: bool,
    queued: Option<Outgoing>,
    retry: Option<Instant>,
    probes: probes::Probes,
}
impl Paths {
    pub fn new(address: Option<Address>, now: Instant) -> Self {
        Self {
            owner: address.as_ref().map_or(Owner::Router, Address::owner),
            address,
            live: Default::default(),
            builds: Vec::new(),
            selected: None,
            due: now,
            dirty: false,
            queued: None,
            retry: None,
            probes: probes::Probes::new(now),
        }
    }
    pub fn empty(&self) -> bool {
        self.builds.is_empty() && self.live.iter().all(Vec::is_empty)
    }
    pub fn refresh(&mut self, now: Instant) {
        self.due = now;
    }
    pub fn exploratory(&self) -> Option<TunnelId> {
        self.live[0].last()?;
        self.live[1].last().copied()
    }
    pub fn remove(&mut self, pool: &mut tunnels::Pool) {
        for id in self
            .live
            .iter()
            .flatten()
            .copied()
            .chain(self.builds.iter().map(|b| b.id))
        {
            pool.remove(id)
        }
    }
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(address) = self.address.as_mut() else {
            return Poll::Pending;
        };
        if self.dirty
            || self.queued.is_some()
            || self.live.iter().any(Vec::is_empty)
            || self.retry.is_some()
        {
            return address.poll_pump(cx);
        }
        address.poll_ready(cx)
    }
    pub fn deadline(&self) -> Instant {
        self.address
            .as_ref()
            .and_then(Address::deadline)
            .into_iter()
            .chain(self.retry)
            .chain(self.queued.as_ref().and_then(Outgoing::deadline))
            .fold(self.due.min(self.probes.deadline()), Instant::min)
    }
    pub fn needs_update(
        &self,
        pool: &tunnels::Pool,
        now: Instant,
        idle_for: Option<Duration>,
    ) -> bool {
        self.due <= now
            || (idle_for >= Some(REDUCE_PATHS) && self.live.iter().any(|paths| paths.len() > 1))
            || self.probes.deadline() <= now
            || self.builds.iter().any(|build| !pool.pending(build.id))
    }
    pub fn wake(&mut self, now: Instant) {
        if self.selected.is_some() {
            self.due = now
        }
    }
    pub fn update(
        &mut self,
        a: &mut Active<'_>,
        links: &Links,
        env: &mut impl Env,
        requests: &mut Vec<RouterHash>,
        idle_for: Option<Duration>,
        exploratory: Option<TunnelId>,
    ) -> Result<()> {
        let now = env.now();
        // An unusable directory must not keep the idle driver selecting
        // paths every two seconds. Demand and link arrivals wake it early.
        let retry = Duration::from_secs(if idle_for.is_some() { 15 } else { 2 });
        let seconds = UnixSeconds(tcp::wall(env)? / 1000);
        let options = self.address.as_ref().map_or_else(
            || {
                let shape = address::Shape {
                    quantity: if idle_for >= Some(REDUCE_PATHS) { 1 } else { 2 },
                    length: 2,
                    variance: 0,
                };
                address::Options {
                    inbound: shape,
                    outbound: shape,
                }
            },
            Address::options,
        );
        let shapes = [options.inbound, options.outbound];
        let mut i = 0;
        while i < self.builds.len() {
            if a.tunnels.pending(self.builds[i].id) {
                i += 1;
                continue;
            }
            let b = self.builds.swap_remove(i);
            let success = a.tunnels.details(b.id, self.owner, b.inbound, now).is_ok();
            let elapsed = now
                .saturating_duration_since(b.started)
                .as_millis()
                .min(u32::MAX as u128) as u32;
            a.run
                .observe(&a.directory, b.first, seconds, success.then_some(elapsed))?;
            if success {
                self.live[usize::from(!b.inbound)].push(b.id);
                self.dirty = true;
                self.due = now;
            } else {
                self.due = now + retry
            }
        }
        if self
            .probes
            .update(self.owner, &self.live, &mut a.tunnels, links, env, requests)
        {
            self.due = now;
        }
        let mut renew = now + Duration::from_secs(510);
        let mut needs = [false; 2];
        for (i, ids) in self.live.iter_mut().enumerate() {
            let inbound = i == 0;
            let before = ids.len();
            let mut current = 0;
            ids.retain(|&id| {
                let Ok((_, until, _)) = a.tunnels.details(id, self.owner, inbound, now) else {
                    return false;
                };
                if until > now + RENEW {
                    current += 1;
                    renew = renew.min(until - RENEW)
                }
                true
            });
            let n = usize::from(shapes[i].quantity);
            if ids.len() > n {
                for old in ids.drain(..ids.len() - n) {
                    a.tunnels.remove(old)
                }
                self.dirty = true;
            }
            self.dirty |= ids.len() != before;
            needs[i] = current + self.builds.iter().filter(|p| p.inbound == inbound).count() < n;
        }
        if self.dirty && self.live.iter().all(|ids| !ids.is_empty()) {
            if let Some(addr) = &mut self.address {
                self.dirty = addr
                    .attach(&a.tunnels, env, &self.live[0], &self.live[1])
                    .is_err();
            } else {
                self.dirty = false
            }
        }
        if self.due > now {
            return Ok(());
        }
        self.due = now + retry;
        let inbound = needs[0]
            && (self.live[0].is_empty() || !needs[1] || self.live[0].len() <= self.live[1].len());
        if !(inbound || needs[1] && !self.live[0].is_empty()) || self.builds.len() >= 3 {
            self.due = if self.dirty && self.live.iter().all(|ids| !ids.is_empty()) {
                renew.min(now + Duration::from_secs(1))
            } else {
                renew
            };
            return Ok(());
        }
        use tunnels::BuildRoute;
        // Build the first address inbound over an exploratory outbound.
        // A missing carrier never authorizes a direct address build.
        let (route, opposite) = if inbound {
            let own = self.live[1].last().copied().map(|id| (self.owner, id));
            if let Some((scope, id)) = own.or_else(|| exploratory.map(|id| (Owner::Router, id))) {
                let Ok(hops) = a.tunnels.participants(id, scope, false, now) else {
                    return Ok(());
                };
                (BuildRoute::Inbound(id), hops)
            } else if self.owner == Owner::Router
                && self.live[0].is_empty()
                && self.builds.is_empty()
            {
                (BuildRoute::Bootstrap, &[][..])
            } else {
                return Ok(());
            }
        } else {
            let id = *self.live[0].last().unwrap();
            let hops = a.tunnels.participants(id, self.owner, true, now)?;
            (BuildRoute::Outbound(id), hops)
        };
        if self.selected.as_ref().is_some_and(|p| {
            p.expires <= now
                || p.inbound != inbound
                || p.hops.first() == opposite.first()
                || (inbound
                    && p.hops.len() == 1
                    && !opposite.is_empty()
                    && !links.ports.contains_key(&p.hops[0]))
                || p.hops.iter().any(|&h| links.banned(h, now))
        }) {
            self.selected = None;
        }
        if self.selected.is_none() {
            let shape = shapes[usize::from(!inbound)];
            let delta = shape.variance.unsigned_abs();
            let min = if shape.variance < 0 {
                shape.length.saturating_sub(delta).max(1)
            } else {
                shape.length
            };
            let count = min + ((random(env) % u32::from(shape.length + delta - min + 1)) as u8);
            let candidates = if inbound && count == 1 && !opposite.is_empty() {
                tunnels::select::one_hop_inbound(
                    &a.directory,
                    a.hash(),
                    env,
                    links
                        .ports
                        .keys()
                        .take(128)
                        .copied()
                        .filter(|h| !links.banned(*h, now)),
                    opposite,
                )
            } else {
                tunnels::select::choose_avoiding(
                    &a.directory,
                    a.hash(),
                    count.into(),
                    env,
                    &a.owner.budget,
                    |h| a.run.profile(&h, seconds),
                    opposite,
                )
            };
            let Ok(peers) = candidates else {
                return Ok(());
            };
            if peers.iter().any(|p| links.banned(p.hash(), now)) {
                return Ok(());
            }
            self.selected = Some(Selection {
                hops: peers.iter().map(|p| p.hash()).collect(),
                inbound,
                expires: now + Duration::from_secs(30),
            });
        }
        let pick = self.selected.as_ref().unwrap();
        let first = pick.hops[0];
        let last = *pick.hops.last().unwrap();
        let next = if inbound {
            opposite.first().copied().unwrap_or(first)
        } else {
            first
        };
        if !links.ports.contains_key(&next) {
            requests.push(next)
        }
        if inbound && last != first && !links.ports.contains_key(&last) {
            requests.push(last);
            return Ok(());
        }
        let Some(mut link) = links.ports.get(&next).cloned() else {
            return Ok(());
        };
        let selection = self.selected.take().unwrap();
        let Some(peers) = selection
            .hops
            .iter()
            .map(|h| a.directory.get(h))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(());
        };
        if let Ok(id) = a
            .tunnels
            .build_routed(env, self.owner, &peers, route, &mut link)
        {
            self.builds.push(Build {
                id,
                inbound,
                first,
                started: now,
            });
            self.due = now + Duration::from_millis(250);
        }
        Ok(())
    }

    pub fn output(
        &mut self,
        a: &mut Active<'_>,
        links: &Links,
        env: &mut impl Env,
        requests: &mut Vec<RouterHash>,
    ) {
        let Some(addr) = self.address.as_mut() else {
            return;
        };
        let now = env.now();
        let _ = addr.expire(now);
        if self
            .queued
            .as_ref()
            .is_some_and(|packet| !packet.current(addr, now))
        {
            a.tunnels.discard_output();
            self.queued = None;
            self.retry = None;
        }
        if self.dirty || self.live.iter().any(Vec::is_empty) {
            // Keep the charged message until a replacement path is attached
            // or the message expires. Path maintenance supplies the wakeup.
            self.retry = None;
            return;
        }
        if self.retry.is_some_and(|at| at > now) {
            return;
        }
        self.retry = None;
        // poll_ready keeps the next item on the address after this turn.
        for _ in 0..4 {
            let mut packet = match self.queued.take() {
                Some(p) => p,
                None => match addr.try_next(&a.tunnels, &mut a.directory, env) {
                    Ok(Some(p)) => p,
                    Ok(None) => return,
                    Err(_) => {
                        self.retry = Some(now + Duration::from_millis(250));
                        return;
                    }
                },
            };
            if !packet.current(addr, now)
                || packet
                    .route(addr, &a.tunnels, now, |peer| {
                        links
                            .ports
                            .get(&peer)
                            .is_some_and(|p| p.available(Priority::Own))
                    })
                    .is_err()
            {
                a.tunnels.discard_output();
                continue;
            }
            let first = packet.first_hop();
            let Some(link) = links.ports.get(&first) else {
                requests.push(first);
                self.queued = Some(packet);
                self.retry = Some(now + Duration::from_secs(1));
                return;
            };
            let Ok(mut packets) = packet.packets(&a.tunnels, now) else {
                a.tunnels.discard_output();
                continue;
            };
            if link.batch(env, &mut packets).is_err() {
                self.queued = Some(packet);
                self.retry = Some(now + Duration::from_millis(50));
                return;
            }
            self.probes.flow(packet.via());
        }
    }
}
