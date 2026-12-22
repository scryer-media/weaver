// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::driver::metrics::DropReason;
use address::transport::Outgoing;
use std::task::{Context, Poll};
mod deferred;
mod probes;

const RENEW: Duration = Duration::from_secs(90);
/// Builds that may hold a slot at once, and the first inbound builds sent
/// side by side.
const SLOTS: usize = 3;
/// How long an unanswered build holds its slot, as Java's request timeout
/// (`BuildRequestor.java:76`). Its reply is taken until the pool's own
/// limit, so an owner has at most six rounds of `SLOTS` pending.
const HOLD: Duration = Duration::from_secs(5);
/// How long a chosen path waits for the links its build needs. The dials
/// it started run on.
const LINK_WAIT: Duration = Duration::from_secs(3);
/// Sample only this address's traffic, separately by direction. Builds
/// in one renewal burst share a sample but get independent wire options.
struct Demand {
    since: Instant,
    received: u64,
    per_tunnel: [u32; 2],
}

impl Demand {
    fn new(now: Instant) -> Self {
        Self {
            since: now,
            received: 0,
            per_tunnel: [0; 2],
        }
    }

    fn sample(&mut self, now: Instant, received: u64, inbound: usize, busiest: u64) {
        let elapsed = now.saturating_duration_since(self.since).as_nanos().max(1);
        // A stream stays on one outbound tunnel. Dividing its traffic
        // by idle paths would lower its grant on every renewal. Inbound
        // traffic is authenticated at the address, across all its leases.
        let rate = |bytes: u64, count: usize| {
            let total = u128::from(bytes) * 1_000_000_000 / elapsed;
            (total / count.max(1) as u128).min(u128::from(u32::MAX)) as u32
        };
        self.per_tunnel = [
            rate(received.saturating_sub(self.received), inbound),
            rate(busiest, 1),
        ];
        self.since = now;
        self.received = received;
    }
}

/// Whether a pending build keeps others from starting.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Slot {
    Held,
    /// Unanswered for `HOLD`, and already counted as a failure.
    Released,
}

struct Build {
    id: TunnelId,
    inbound: bool,
    started: Instant,
    slot: Slot,
    hops: Vec<RouterHash>,
    refused: Option<recovery::Replies>,
    near: crate::events::Near,
}

/// The hop next to us: the last of an inbound path, else the first.
fn next_to_us(hops: &[RouterHash], inbound: bool) -> Option<RouterHash> {
    if inbound { hops.last() } else { hops.first() }.copied()
}

impl Build {
    /// A built tunnel credits every hop. An authenticated refusal says
    /// what each hop replied: each that refused is debited one failure,
    /// each that agreed is credited, as i2pd and Java count them. Silence
    /// could be any hop, so each is debited an equal share of one failure.
    /// `ms` is how long the reply, or the wait for it, took.
    fn outcomes(&self, built: bool, ms: u32) -> Vec<(RouterHash, recovery::Outcome)> {
        use recovery::Outcome;
        match (built, self.refused) {
            (true, _) => self
                .hops
                .iter()
                .map(|&hop| (hop, Outcome::Built { ms }))
                .collect(),
            (false, Some(replies)) => replies
                .iter()
                .map(|(hop, refused)| match refused {
                    Some(_) => (hop, Outcome::Refused),
                    None => (hop, Outcome::Agreed { ms }),
                })
                .collect(),
            (false, None) => {
                let Some(hops) = u8::try_from(self.hops.len())
                    .ok()
                    .and_then(std::num::NonZeroU8::new)
                else {
                    return Vec::new();
                };
                self.hops
                    .iter()
                    .map(|&hop| (hop, Outcome::Silent { hops }))
                    .collect()
            }
        }
    }

    /// What the build came to, as an event.
    fn event(&self, built: bool, ms: u32, pool: crate::events::Pool) -> crate::events::Event {
        let result = if built {
            crate::events::Built::Built
        } else if let Some(replies) = self.refused {
            // The first refusal in path order.
            replies
                .refusals()
                .filter_map(|(hop, class)| {
                    let at = self.hops.iter().position(|h| *h == hop)?;
                    Some((at, class))
                })
                .min_by_key(|&(at, _)| at)
                .map_or(crate::events::Built::Unanswered, |(at, class)| {
                    crate::events::Built::Refused {
                        at: u8::try_from(at + 1).unwrap_or(u8::MAX),
                        class,
                    }
                })
        } else {
            crate::events::Built::Unanswered
        };
        crate::events::Event::Build(crate::events::Build {
            direction: if self.inbound {
                crate::events::Direction::Inbound
            } else {
                crate::events::Direction::Outbound
            },
            pool,
            hops: u8::try_from(self.hops.len()).unwrap_or(u8::MAX),
            near: self.near,
            ms,
            result,
        })
    }

    fn declined(&self, built: bool) -> impl Iterator<Item = (RouterHash, recovery::Decline)> {
        self.refused
            .filter(|_| !built)
            .into_iter()
            .flat_map(recovery::Replies::refusals)
    }
}
/// Takes tunnels that failed their tests out of the pool's live set, so
/// the next lease set leaves them out. An inbound one keeps receiving
/// until its own expiry, as a surplus tunnel drains: its relays hold it
/// that long anyway, and a sender may still hold the previous lease set.
/// `drain` keeps it receiving and says whether it could; the rest are
/// removed. Returns whether the live set changed.
fn retire<C>(
    live: &mut [Vec<TunnelId>; 2],
    failed: &[TunnelId],
    context: &mut C,
    mut drain: impl FnMut(&mut C, TunnelId) -> bool,
    mut remove: impl FnMut(&mut C, TunnelId),
    mut ended: impl FnMut(crate::events::Direction, bool),
) -> bool {
    let mut changed = false;
    for &id in failed {
        let inbound = live[0].contains(&id);
        for ids in live.iter_mut() {
            let before = ids.len();
            ids.retain(|&x| x != id);
            changed |= ids.len() != before;
        }
        let draining = inbound && drain(context, id);
        if !draining {
            remove(context, id);
        }
        ended(direction(inbound), draining);
    }
    changed
}

fn direction(inbound: bool) -> crate::events::Direction {
    if inbound {
        crate::events::Direction::Inbound
    } else {
        crate::events::Direction::Outbound
    }
}

fn removed(
    direction: crate::events::Direction,
    reason: crate::events::Removal,
    draining: bool,
) -> crate::events::Event {
    crate::events::Event::Tunnel(crate::events::Tunnel::Removed {
        direction,
        reason,
        draining,
    })
}

struct Selection {
    hops: Vec<RouterHash>,
    inbound: bool,
    expires: Instant,
    /// The hop next to us had no link when it was chosen.
    dialled: bool,
}
pub(super) struct Paths {
    pub address: Option<Address>,
    owner: Owner,
    live: [Vec<TunnelId>; 2],
    demand: Demand,
    builds: Vec<Build>,
    failures: u8,
    /// Chosen paths waiting for links: one, or up to `SLOTS` first inbound.
    selected: Vec<Selection>,
    due: Instant,
    dirty: bool,
    deferred: deferred::Deferred<Outgoing>,
    retry: Option<Instant>,
    probes: probes::Probes,
}
impl Paths {
    pub fn new(address: Option<Address>, now: Instant) -> Self {
        Self {
            owner: address.as_ref().map_or(Owner::Router, Address::owner),
            address,
            live: Default::default(),
            demand: Demand::new(now),
            builds: Vec::new(),
            failures: 0,
            selected: Vec::new(),
            due: now,
            dirty: false,
            deferred: Default::default(),
            retry: None,
            probes: probes::Probes::new(now),
        }
    }
    pub fn empty(&self) -> bool {
        self.builds.is_empty() && self.live.iter().all(Vec::is_empty)
    }
    pub fn refused(&mut self, id: TunnelId, replies: recovery::Replies) {
        if let Some(build) = self.builds.iter_mut().find(|b| b.id == id)
            && replies.iter().all(|(hop, _)| build.hops.contains(&hop))
        {
            build.refused = Some(replies);
        }
    }

    fn failed_build(&mut self, retry: Duration) -> Duration {
        // Allow a fresh path promptly. Sustained refusals across all
        // candidates should not produce a new build every two seconds.
        self.failures = self.failures.saturating_add(1);
        retry.max(Duration::from_secs(2 << (self.failures / 3).min(4)))
    }
    /// Frees the slots of builds unanswered for `HOLD`. The first `SLOTS`
    /// failures in a row are followed at once, later ones after the
    /// ordinary backoff.
    fn release_slots(&mut self, now: Instant, retry: Duration) {
        for i in 0..self.builds.len() {
            let build = &mut self.builds[i];
            if build.slot == Slot::Released || build.started + HOLD > now {
                continue;
            }
            build.slot = Slot::Released;
            self.demand.per_tunnel[usize::from(!build.inbound)] = 0;
            let wait = self.failed_build(retry);
            self.due = if usize::from(self.failures) <= SLOTS {
                now
            } else {
                now + wait
            };
        }
    }
    fn held(&self) -> impl Iterator<Item = &Build> {
        self.builds.iter().filter(|b| b.slot == Slot::Held)
    }
    pub fn refresh(&mut self, now: Instant) {
        self.due = now;
    }
    pub fn exploratory(&self) -> Option<TunnelId> {
        self.live[0].last()?;
        self.live[1].last().copied()
    }
    pub fn remove(&mut self, pool: &mut tunnels::Pool, now: Instant) {
        if let Some(addr) = &mut self.address {
            addr.close_draining(pool, now);
        }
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
            || self.deferred.full()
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
            .chain(if self.dirty || self.live.iter().any(Vec::is_empty) {
                self.deferred.expiry(Outgoing::deadline)
            } else {
                self.deferred.deadline()
            })
            .fold(self.due.min(self.probes.deadline()), Instant::min)
    }
    pub fn can_reduce(&self) -> bool {
        self.live.iter().any(|paths| paths.len() > 1)
    }
    pub fn needs_update(
        &self,
        pool: &tunnels::Pool,
        now: Instant,
        idle_for: Option<Duration>,
    ) -> bool {
        self.due <= now
            || (idle_for >= Some(REDUCE_PATHS) && self.can_reduce())
            || self.probes.deadline() <= now
            || self.builds.iter().any(|build| !pool.pending(build.id))
    }
    pub fn waiting(&self) -> impl Iterator<Item = RouterHash> + '_ {
        self.deferred.peers()
    }
    pub fn wake(&mut self, peer: RouterHash, now: Instant) {
        self.deferred.connected(peer, now);
        if !self.selected.is_empty() {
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
        a.directory.end_leaves(now);
        if let Some(address) = &self.address
            && let Some(busiest) = self.probes.outbound_sample(now)
        {
            self.demand
                .sample(now, address.received_bytes(), self.live[0].len(), busiest);
        }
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
            env.emit(&b.event(
                success,
                elapsed,
                if self.owner == Owner::Router {
                    crate::events::Pool::Exploratory
                } else {
                    crate::events::Pool::Client
                },
            ));
            for (hop, outcome) in b.outcomes(success, elapsed) {
                a.run.observe(&mut a.directory, hop, seconds, outcome)?;
            }
            for (hop, class) in b.declined(success) {
                a.progress.refusals.add(class);
                if a.run.decline(&mut a.directory, &hop, now, class)? {
                    a.progress.leaves = a.progress.leaves.saturating_add(1);
                }
            }
            if success {
                self.failures = 0;
                self.live[usize::from(!b.inbound)].push(b.id);
                self.dirty = true;
                self.due = now;
            } else if b.slot == Slot::Held {
                // A concurrent success on the opposite path may reset
                // backoff, but cannot make this minimum feasible again.
                self.demand.per_tunnel[usize::from(!b.inbound)] = 0;
                self.due = now + self.failed_build(retry)
            }
        }
        self.release_slots(now, retry);
        let failed =
            self.probes
                .update(self.owner, &self.live, &mut a.tunnels, links, env, requests);
        if !failed.is_empty() {
            self.due = now;
        }
        self.dirty |= retire(
            &mut self.live,
            &failed,
            &mut (&mut self.address, &mut a.tunnels),
            |(address, tunnels), id| {
                address
                    .as_mut()
                    .is_some_and(|addr| addr.drain_inbound(tunnels, id, now))
            },
            |(_, tunnels), id| tunnels.remove(id),
            |direction, draining| {
                env.emit(&removed(
                    direction,
                    crate::events::Removal::TestFailed,
                    draining,
                ))
            },
        );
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
                // Replies can arrive out of order. Retire the earliest
                // expiry, regardless of the order the builds finished.
                ids.sort_by_key(|&id| {
                    a.tunnels
                        .details(id, self.owner, inbound, now)
                        .ok()
                        .map(|v| v.1)
                });
                for old in ids.drain(..ids.len() - n) {
                    self.probes.detach(old);
                    let draining = inbound
                        && self
                            .address
                            .as_mut()
                            .is_some_and(|addr| addr.drain_inbound(&a.tunnels, old, now));
                    env.emit(&removed(
                        direction(inbound),
                        crate::events::Removal::Surplus,
                        draining,
                    ));
                    if !draining {
                        a.tunnels.remove(old)
                    }
                }
                self.dirty = true;
            }
            self.dirty |= ids.len() != before;
            let first = inbound && self.owner == Owner::Router && ids.is_empty();
            let held = self
                .builds
                .iter()
                .filter(|b| b.slot == Slot::Held && b.inbound == inbound)
                .count();
            needs[i] = current + held < if first { SLOTS } else { n };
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
        if !(inbound || needs[1] && !self.live[0].is_empty()) || self.held().count() >= SLOTS {
            let due = if self.dirty && self.live.iter().all(|ids| !ids.is_empty()) {
                renew.min(now + Duration::from_secs(1))
            } else {
                renew
            };
            self.due = self
                .held()
                .map(|b| b.started + HOLD)
                .fold(due, Instant::min);
            return Ok(());
        }
        use tunnels::{BuildRoute, select::LinkedFirst};
        // Build the first address inbound over an exploratory outbound.
        // A missing carrier never authorizes a direct address build.
        let (route, opposite) = if inbound {
            let own = self.live[1].last().copied().map(|id| (self.owner, id));
            if let Some((scope, id)) = own.or_else(|| exploratory.map(|id| (Owner::Router, id))) {
                let Ok(hops) = a.tunnels.participants(id, scope, false, now) else {
                    return Ok(());
                };
                (BuildRoute::Inbound(id), hops)
            } else if self.owner == Owner::Router && self.live[0].is_empty() {
                (BuildRoute::Bootstrap, &[][..])
            } else {
                return Ok(());
            }
        } else {
            let id = *self.live[0].last().unwrap();
            let hops = a.tunnels.participants(id, self.owner, true, now)?;
            (BuildRoute::Outbound(id), hops)
        };
        self.selected.retain(|p| {
            !(p.expires <= now
                || p.inbound != inbound
                || p.hops.first() == opposite.first()
                || (inbound
                    && p.hops.len() == 1
                    && !opposite.is_empty()
                    && !links.ports.contains_key(&p.hops[0]))
                || p.hops.iter().any(|&h| links.banned(h, now)))
        });
        // The router's own first tunnel this way: every address waits for it.
        let leading = self.owner == Owner::Router && self.live[usize::from(!inbound)].is_empty();
        let room = if leading && inbound {
            SLOTS - self.held().count()
        } else {
            1
        };
        self.selected.truncate(room);
        let picked = 'pick: {
            if self.selected.len() >= room {
                break 'pick None;
            }
            let shape = shapes[usize::from(!inbound)];
            let delta = shape.variance.unsigned_abs();
            let min = if shape.variance < 0 {
                shape.length.saturating_sub(delta).max(1)
            } else {
                shape.length
            };
            let count = min + ((random(env) % u32::from(shape.length + delta - min + 1)) as u8);
            let live = &self.live[usize::from(!inbound)];
            let slots = live.len() + self.builds.len() + self.selected.len();
            let Ok(_scratch) = a.owner.budget.charge(Class::Control, 128 + slots * 96) else {
                break 'pick None;
            };
            // First builds side by side do not share the hop next to us.
            let taken: Vec<RouterHash> = self
                .held()
                .filter(|b| leading && b.inbound == inbound)
                .filter_map(|b| next_to_us(&b.hops, inbound))
                .chain(
                    self.selected
                        .iter()
                        .filter_map(|p| next_to_us(&p.hops, inbound)),
                )
                .collect();
            let mut occupied = std::collections::HashSet::with_capacity(slots);
            for &id in live {
                if let Ok((gateway, _, _)) = a.tunnels.details(id, self.owner, inbound, now) {
                    occupied.insert(gateway.router);
                }
            }
            occupied.extend(
                self.builds
                    .iter()
                    .filter(|b| b.inbound == inbound)
                    .filter_map(|b| b.hops.first().copied()),
            );
            let avoid = tunnels::select::Avoid {
                opposite,
                occupied: &occupied,
                cooling: |h| {
                    links.banned(h, now) || links.overdue(&h, LINK_WAIT, now) || taken.contains(&h)
                },
                direction: if inbound {
                    tunnels::select::Direction::Inbound
                } else {
                    tunnels::select::Direction::Outbound
                },
                client: self.owner != Owner::Router,
                fixed: None,
                gateway: None,
            };
            let sample = links.ports.sample(env);
            let candidates = if inbound && count == 1 && !opposite.is_empty() {
                tunnels::select::one_hop_inbound(
                    &a.directory,
                    a.hash(),
                    env,
                    sample.iter().copied().filter(|h| !links.banned(*h, now)),
                    &avoid,
                    |h| a.directory.standing(&h, seconds, now).declined,
                )
            } else {
                tunnels::select::choose_near(
                    &a.directory,
                    a.hash(),
                    count.into(),
                    env,
                    &a.owner.budget,
                    |h| a.directory.standing(&h, seconds, now),
                    (
                        avoid,
                        tunnels::select::Linked {
                            held: links.ports.len(),
                            hashes: sample.iter().copied(),
                            usable: |h| {
                                !links.banned(h, now)
                                    && !taken.contains(&h)
                                    && !a.directory.standing(&h, seconds, now).declined
                            },
                            first: if matches!(route, BuildRoute::Bootstrap) {
                                LinkedFirst::BothEnds
                            } else if leading {
                                LinkedFirst::Near
                            } else {
                                LinkedFirst::AboveCount
                            },
                        },
                    ),
                )
            };
            let Ok(peers) = candidates else {
                a.progress.selection_misses = a.progress.selection_misses.saturating_add(1);
                break 'pick None;
            };
            let hops: Vec<_> = peers.iter().map(|p| p.hash()).collect();
            Some(Selection {
                dialled: next_to_us(&hops, inbound).is_some_and(|h| !links.ports.contains_key(&h)),
                hops,
                inbound,
                expires: now + LINK_WAIT,
            })
        };
        if picked.is_some() && self.selected.len() + 1 < room {
            self.due = now + Duration::from_millis(250);
        }
        self.selected.extend(picked);
        self.due = self
            .selected
            .iter()
            .map(|p| p.expires)
            .fold(self.due, Instant::min);
        // The first path whose links are up is built. The others ask again
        // for the ones they miss.
        let mut ready = None;
        for (i, pick) in self.selected.iter().enumerate() {
            let first = pick.hops[0];
            let next = if inbound {
                opposite.first().copied().unwrap_or(first)
            } else {
                first
            };
            let last = next_to_us(&pick.hops, inbound).unwrap_or(first);
            let link = links.ports.get(&next);
            if link.is_none() {
                requests.push(next)
            }
            let reached = !inbound || last == first || links.ports.contains_key(&last);
            if !reached {
                requests.push(last)
            }
            if ready.is_none() && reached {
                ready = link.map(|link| (i, link.clone()));
            }
        }
        let Some((ready, mut link)) = ready else {
            return Ok(());
        };
        let selection = self.selected.remove(ready);
        let Some(peers) = selection
            .hops
            .iter()
            .map(|h| a.directory.get(h))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(());
        };
        // Retry without a minimum after refusal or timeout. A congested
        // pool must still be able to replace its failing tunnels.
        let direction = usize::from(!inbound);
        let demand = if self.failures == 0 && !self.live[direction].is_empty() {
            self.demand.per_tunnel[direction]
        } else {
            0
        };
        if let Ok(id) = a
            .tunnels
            .build_routed(env, self.owner, &peers, route, &mut link, demand)
        {
            let near = next_to_us(&selection.hops, inbound).and_then(|h| links.ports.get(&h));
            let near = match near {
                _ if selection.dialled => crate::events::Near::Dialled,
                Some(port) if port.udp.is_some() => {
                    crate::events::Near::Linked(crate::events::Transport::Ssu2)
                }
                Some(_) => crate::events::Near::Linked(crate::events::Transport::Ntcp2),
                None => crate::events::Near::Dialled,
            };
            self.builds.push(Build {
                id,
                inbound,
                hops: selection.hops,
                refused: None,
                started: now,
                slot: Slot::Held,
                near,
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
        let was_blocked = self.deferred.peers().any(|h| self.deferred.blocked(h));
        self.dispatch(a, links, env, requests);
        if (was_blocked || self.deferred.peers().any(|h| self.deferred.blocked(h)))
            && let Some(addr) = self.address.as_ref()
        {
            let now = env.now();
            addr.offer_paths(|id| {
                a.tunnels
                    .details(id, self.owner, false, now)
                    .is_ok_and(|(first, ..)| !self.deferred.blocked(first.router))
            });
        }
    }

    fn dispatch(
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
        if self.dirty || self.live.iter().any(Vec::is_empty) {
            self.deferred.retain(&addr.budget, |packet| {
                if packet.current(addr, now) {
                    return true;
                }
                packet.discarded(addr);
                a.tunnels.discard_output(DropReason::StalePath);
                false
            });
            self.retry = None;
            return;
        }
        if self.retry.is_some_and(|at| at <= now) {
            self.retry = None;
        }
        for _ in 0..4 {
            let (prior, mut packet) = match self.deferred.next(&addr.budget, now) {
                Some((peer, p)) => (Some(peer), p),
                None if self.retry.is_some() => return,
                None => match addr.try_next(&a.tunnels, &mut a.directory, env) {
                    Ok(Some(p)) => (None, p),
                    Ok(None) => return,
                    // Any failure to take a packet waits one short retry.
                    Err(
                        address::Error::Down
                        | address::Error::Closed
                        | address::Error::Settings
                        | address::Error::Busy
                        | address::Error::Sessions
                        | address::Error::Records
                        | address::Error::Unreachable
                        | address::Error::Open(_)
                        | address::Error::Listener(_)
                        | address::Error::Random
                        | address::Error::Name(_),
                    ) => {
                        self.retry = Some(now + Duration::from_millis(250));
                        return;
                    }
                },
            };
            let unsent = if !packet.current(addr, now) {
                Some(DropReason::StalePath)
            } else {
                packet
                    .route(addr, &a.tunnels, now, |peer| {
                        links
                            .ports
                            .get(&peer)
                            .is_some_and(|p| p.available(Priority::Own))
                    })
                    .is_err()
                    .then_some(DropReason::NoRoute)
            };
            if let Some(reason) = unsent {
                packet.discarded(addr);
                a.tunnels.discard_output(reason);
                continue;
            }
            let first = packet.first_hop();
            if prior != Some(first) {
                // The pump can already have a batch sealed when a lane
                // fills. Return its reservations for local replanning
                // without starting a wire timer or displacing another hop.
                match self.deferred.append(&addr.budget, first, packet) {
                    Ok(Some(next)) => packet = next,
                    Ok(None) => continue,
                    Err(refused) => {
                        refused.discarded(addr);
                        a.tunnels.discard_output(DropReason::LaneFull);
                        continue;
                    }
                }
            }
            let Some(link) = links.ports.get(&first) else {
                requests.push(first);
                if let Err(refused) =
                    self.deferred
                        .retry(&addr.budget, first, packet, now + Duration::from_secs(1))
                {
                    refused.discarded(addr);
                    a.tunnels.discard_output(DropReason::NoLink);
                }
                continue;
            };
            // The packets borrow the lane; the borrow ends before a retry
            // can take the lane back.
            let sent = {
                let Ok(mut packets) = packet.packets(&a.tunnels, now) else {
                    packet.discarded(addr);
                    a.tunnels.discard_output(DropReason::SealFailed);
                    continue;
                };
                let sent = link.batch(env, &mut packets).is_ok();
                if sent {
                    // A failed batch rolls back its prefix. Count it only on
                    // success, at the same boundary as the Streaming receipt.
                    self.probes
                        .flow(packet.via(), packet.stream_cells(&packets));
                }
                sent
            };
            if !sent {
                if let Err(refused) = self.deferred.retry(
                    &addr.budget,
                    first,
                    packet,
                    now + Duration::from_millis(50),
                ) {
                    refused.discarded(addr);
                    a.tunnels.discard_output(DropReason::SendFailed);
                }
                continue;
            }
            packet.sent(env.now());
        }
    }
}

#[test]
fn renewal_demand_is_per_direction_and_decays_on_idle_samples() {
    let now = Instant::now();
    let mut demand = Demand::new(now);
    demand.sample(now + Duration::from_secs(40), 1_600_000, 2, 120_000);
    assert_eq!(demand.per_tunnel, [20_000, 3000]);
    demand.sample(now + Duration::from_secs(80), 1_600_000, 2, 0);
    assert_eq!(demand.per_tunnel, [0, 0]);
}

#[test]
fn repeated_build_failures_back_off_without_accelerating_idle_or_overflowing() {
    let mut paths = Paths::new(None, Instant::now());
    let retry = Duration::from_secs(2);
    for expected in [2, 2, 4, 4, 4, 8, 8, 8, 16, 16, 16, 32] {
        assert_eq!(paths.failed_build(retry).as_secs(), expected);
    }
    for _ in 0..300 {
        assert_eq!(paths.failed_build(retry).as_secs(), 32);
    }
    paths.failures = 0;
    assert_eq!(paths.failed_build(Duration::from_secs(15)).as_secs(), 15);
}

#[test]
fn a_build_credits_every_hop_a_refusal_one_hop_and_silence_a_share_of_each() {
    use recovery::Outcome;
    let [a, b, c] = [1, 2, 3].map(|n| RouterHash::new([n; 32]));
    let mut build = Build {
        id: TunnelId::fixture(1),
        inbound: true,
        started: Instant::now(),
        slot: Slot::Held,
        hops: vec![a, b, c],
        refused: None,
        near: crate::events::Near::Dialled,
    };
    use recovery::Decline::{Bandwidth, Critical};
    let built = Outcome::Built { ms: 40 };
    assert_eq!(
        build.outcomes(true, 40),
        [(a, built), (b, built), (c, built)]
    );
    let silent = Outcome::Silent {
        hops: std::num::NonZeroU8::new(3).unwrap(),
    };
    assert_eq!(
        build.outcomes(false, 40),
        [(a, silent), (b, silent), (c, silent)]
    );
    assert_eq!(build.declined(false).count(), 0);
    // Hops 1 and 3 refuse with different classes; hop 2 agreed.
    let codes = {
        use weaver_i2p_proto::build::{Code, Replies};
        Replies::from_codes(&[Code::Bandwidth, Code::Agree, Code::Critical])
    };
    build.refused = Some(recovery::Replies::of(&build.hops, &codes));
    let agreed = Outcome::Agreed { ms: 40 };
    assert_eq!(
        build.outcomes(false, 40),
        [(a, Outcome::Refused), (b, agreed), (c, Outcome::Refused)]
    );
    assert_eq!(
        build.declined(false).collect::<Vec<_>>(),
        [(a, Bandwidth), (c, Critical)]
    );
    assert_eq!(build.declined(true).count(), 0);
    // A built tunnel credits every hop, even after a stale refusal.
    assert_eq!(
        build.outcomes(true, 40),
        [(a, built), (b, built), (c, built)]
    );
}

#[test]
fn a_failed_inbound_tunnel_leaves_the_live_set_and_drains_while_an_outbound_one_is_removed() {
    let [i1, i2, o1, o2] = [1, 2, 3, 4].map(TunnelId::fixture);
    let mut live = [vec![i1, i2], vec![o1, o2]];
    let mut seen = (Vec::new(), Vec::new());
    assert!(retire(
        &mut live,
        &[i1, o1],
        &mut seen,
        |(drained, _), id| {
            drained.push(id);
            true
        },
        |(_, removed), id| removed.push(id),
        |_, _| {},
    ));
    // The next lease set is built from the live set alone.
    assert!(live == [vec![i2], vec![o2]]);
    assert!(seen == (vec![i1], vec![o1]));
    // With no room to drain, or no address, it is removed.
    let mut removed = Vec::new();
    assert!(retire(
        &mut live,
        &[i2],
        &mut removed,
        |_, _| false,
        |removed, id| removed.push(id),
        |_, _| {},
    ));
    assert!(removed == [i2]);
}
