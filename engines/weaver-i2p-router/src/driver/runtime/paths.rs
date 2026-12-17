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
        if self.queued.is_some() || self.live.iter().any(Vec::is_empty) || self.retry.is_some() {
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
            .fold(self.due.min(self.probes.deadline()), Instant::min)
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
        quiet: bool,
    ) -> Result<()> {
        let now = env.now();
        let seconds = UnixSeconds(tcp::wall(env)? / 1000);
        let options = self.address.as_ref().map_or_else(
            || {
                let shape = address::Shape {
                    quantity: if quiet { 1 } else { 2 },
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
                self.due = now + Duration::from_secs(2)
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
        self.due = now + Duration::from_secs(2);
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
        if self.selected.as_ref().is_some_and(|p| {
            p.expires <= now || p.inbound != inbound || p.hops.iter().any(|&h| links.banned(h, now))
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
            let Ok(peers) = tunnels::select::choose(
                &a.directory,
                a.hash(),
                count.into(),
                env,
                &a.owner.budget,
                |h| a.run.profile(&h, seconds),
            ) else {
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
        if !links.ports.contains_key(&first) {
            requests.push(first)
        }
        if inbound && !links.ports.contains_key(&last) {
            requests.push(last);
            return Ok(());
        }
        let Some(mut link) = links.ports.get(&first).cloned() else {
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
        let via = if inbound {
            None
        } else {
            self.live[0].last().copied()
        };
        if let Ok(id) = a.tunnels.build(env, self.owner, &peers, via, &mut link) {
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
        if self.live.iter().any(Vec::is_empty) {
            self.retry = None;
            self.queued = None;
            return;
        }
        if self.retry.is_some_and(|at| at > now) {
            return;
        }
        self.retry = None;
        for _ in 0..4 {
            let packet = match self.queued.take() {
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
            let first = packet.first_hop();
            let Some(link) = links.ports.get(&first) else {
                if packet.packets(&a.tunnels, now).is_ok() {
                    requests.push(first);
                    self.queued = Some(packet);
                    self.retry = Some(now + Duration::from_secs(1));
                }
                return;
            };
            let Ok(mut packets) = packet.packets(&a.tunnels, now) else {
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
