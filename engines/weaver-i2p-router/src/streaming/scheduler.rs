// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Park data on the resource it needs. Control packets can still run and
//! an overdue repair never arms a zero-delay timer while it is parked.

use super::*;
use crate::tunnels::TunnelId;
use weaver_i2p_proto::lease::Lease;

const LOOKUP_RETRY: Duration = Duration::from_secs(30);

struct Lookup {
    retry: Instant,
    streams: HashSet<u32>,
    _charge: Charge,
}

/// A destination's lookup entry and request, with bucket slack, charged
/// while its streams wait on it.
pub(super) const LOOKUP_BYTES: usize =
    2 * (size_of::<(DestHash, Lookup)>() + 1 + size_of::<DestHash>());

pub(super) struct Scheduler {
    budget: Budget,
    pub(super) receipts: dispatch::Receipts,
    // An ID cannot be reused while old completions can still arrive.
    // The number of entries is bounded by the channel's permits.
    outstanding: HashMap<u32, usize>,
    full: pipe::Order,
    local: HashSet<u32>,
    remote: HashMap<DestHash, Lookup>,
    requests: BTreeSet<DestHash>,
    // Time streams were held by each limit, until each change of limit,
    // and streams that took a path or lost their last one, since the
    // last report.
    pub(super) held: [Duration; limits::Limit::COUNT],
    pub(super) paths: [u32; 2],
}

fn hold(held: &mut [Duration; limits::Limit::COUNT], span: Option<(limits::Limit, Duration)>) {
    if let Some((limit, spent)) = span {
        held[limit as usize] += spent;
    }
}

impl Streams {
    pub(super) fn drain_receipts(&mut self) {
        while let Some(done) = self.scheduler.receipts.pop() {
            let count = self.scheduler.outstanding.get_mut(&done.id).unwrap();
            *count -= 1;
            if *count == 0 {
                self.scheduler.outstanding.remove(&done.id);
                super::shrink::trim(&mut self.scheduler.outstanding);
            }
            if let Some(flow) = self.flows.get_mut(&done.id)
                && flow.tx.complete(done.seq, done.sent)
            {
                self.ready.push(done.id);
            }
        }
    }

    pub(crate) fn paths_changed(&mut self) {
        for id in self.scheduler.local.drain() {
            self.ready.push(id);
        }
    }

    // Only a new attachment generation can retire a tunnel. Pressure
    // updates change the offer without walking sleepers or losing debt.
    // Wakes only the streams on tunnels that left the set.
    pub(crate) fn attached(&mut self, local: &[TunnelId]) {
        self.pacing.retain(local);
        let live: HashSet<TunnelId> = local.iter().copied().collect();
        for id in self.pacing.off(&live) {
            if self.flows[&id].lane.reserved.is_some() {
                self.ready.push(id);
            }
        }
    }

    pub(crate) fn leases_changed(&mut self, peer: DestHash) {
        // Only this destination's reservations need to recheck their
        // gateway. A surviving lease keeps its original booking.
        if let Some(ids) = self.per_peer.get(&peer).map(|peer| &peer.ids) {
            for &id in ids {
                if self.flows[&id].lane.reserved.is_some() {
                    self.ready.push(id);
                }
            }
        }
        self.scheduler.requests.remove(&peer);
        if let Some(lookup) = self.scheduler.remote.remove(&peer) {
            for id in lookup.streams {
                self.ready.push(id);
            }
        }
    }

    pub(crate) fn take_lookup(&mut self) -> Option<DestHash> {
        self.scheduler.requests.pop_first()
    }
}

/// The far half of a destination's paths.
pub(crate) enum Remote<'a> {
    Leases(&'a [Lease]),
    /// Its garlic session is being opened. Paced data waits, with no lookup,
    /// until `leases_changed`.
    Opening,
}

pub(super) struct Routes<'a> {
    pub local: &'a [TunnelId],
    pub grants: &'a [(TunnelId, u64)],
    pub remote: &'a [Lease],
    /// The leases are withheld while the peer's session is being opened.
    pub opening: bool,
    pub wall: u32,
}

pub(super) enum Decision {
    Wait(Option<Instant>),
    Repeat(Outbound, Option<Dispatch>, bool),
    Fresh(Prepared, Option<Dispatch>),
}

impl Scheduler {
    pub(super) fn new(budget: Budget) -> Self {
        Self {
            budget,
            receipts: dispatch::Receipts::new(),
            outstanding: HashMap::new(),
            full: pipe::Order::default(),
            local: HashSet::new(),
            remote: HashMap::new(),
            requests: BTreeSet::new(),
            held: [Duration::ZERO; limits::Limit::COUNT],
            paths: [0; 2],
        }
    }

    #[cfg(test)]
    pub(super) fn room(&self) -> usize {
        self.outstanding.capacity()
            + self.full.room()
            + self.local.capacity()
            + self.remote.capacity()
    }

    /// Destinations with a lookup their streams wait on.
    #[cfg(test)]
    pub(super) fn lookups(&self) -> usize {
        self.remote.len()
    }

    pub(super) fn pending(&self, id: u32) -> bool {
        self.outstanding.contains_key(&id)
    }

    pub(super) fn remove(&mut self, id: u32, peer: DestHash) {
        self.full.remove(id);
        self.remove_path_wait(id, peer);
    }

    fn remove_path_wait(&mut self, id: u32, peer: DestHash) {
        if self.local.remove(&id) {
            super::shrink::trim(&mut self.local);
        }
        if let Some(wait) = self.remote.get_mut(&peer)
            && wait.streams.remove(&id)
        {
            if wait.streams.is_empty() {
                self.remote.remove(&peer);
                self.requests.remove(&peer);
                super::shrink::trim(&mut self.remote);
            } else {
                super::shrink::trim(&mut wait.streams);
            }
        }
    }

    // Only resume a waiter when there is room, and never wake the whole
    // queue for a single completion. This task is the sole producer.
    pub(super) fn next(&mut self, ready: &Ready) -> Option<u32> {
        if !self.full.is_empty() && self.receipts.available() {
            return self.full.pop();
        }
        ready.pop()
    }

    /// Wait for an outbound tunnel, or for the destination's session or
    /// leases. A lookup the budget refuses is not made, and the stream
    /// stays open.
    fn park(
        &mut self,
        flow: &Flow,
        routes: &Routes<'_>,
        now: Instant,
    ) -> std::result::Result<Option<Instant>, crate::budget::Error> {
        if routes.local.is_empty() {
            self.remove(flow.id, flow.peer);
            self.local.insert(flow.id);
            return Ok(None);
        }
        self.full.remove(flow.id);
        self.local.remove(&flow.id);
        let lookup = match self.remote.entry(flow.peer) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(Lookup {
                retry: now,
                streams: HashSet::new(),
                _charge: self.budget.charge(Class::Streams, LOOKUP_BYTES)?,
            }),
        };
        lookup.streams.insert(flow.id);
        if routes.opening {
            return Ok(None);
        }
        if now >= lookup.retry {
            self.requests.insert(flow.peer);
            lookup.retry = now + LOOKUP_RETRY;
        }
        Ok(Some(lookup.retry))
    }

    fn admit(
        &mut self,
        flow: &mut Flow,
        pacing: &mut pacing::Pacing,
        routes: Routes<'_>,
        now: Instant,
        bytes: usize,
        repair: Option<window::Repair>,
    ) -> std::result::Result<(Path, dispatch::Permit), Option<Instant>> {
        let active = flow.lane.path;
        let old = active.or(flow.lane.parked);
        // A timeout of a packet sent wholly on the current path is the
        // evidence that moves an unanswered stream to the next path.
        let flight = if repair
            .is_some_and(|r| r.cause == window::Cause::Timeout && r.losses(&flow.tx) == [true; 2])
        {
            pacing::Flight::TimedOut
        } else if flow.tx.empty() {
            pacing::Flight::Drained
        } else {
            pacing::Flight::Open
        };
        let cause = pacing.route(&mut flow.lane, flow.peer, &routes, flight, flow.id, now);
        match (active, flow.lane.path) {
            (None, Some(_)) => self.paths[0] = self.paths[0].saturating_add(1),
            (Some(_), None) => self.paths[1] = self.paths[1].saturating_add(1),
            (None, None) | (Some(_), Some(_)) => {}
        }
        let Some(path) = flow.lane.path else {
            hold(&mut self.held, flow.limit(limits::Limit::Path, now));
            return Err(match self.park(flow, &routes, now) {
                Ok(wake) => wake,
                // The stream asks again once memory may have returned.
                Err(crate::budget::Error::Exhausted(_) | crate::budget::Error::InvalidLimit) => {
                    Some(now + TABLE_RETRY)
                }
            });
        };
        self.remove_path_wait(flow.id, flow.peer);
        let local = old.is_none_or(|p| p.via != path.via);
        let remote = old.is_none_or(|p| {
            p.lease.gateway != path.lease.gateway || p.lease.tunnel != path.lease.tunnel
        });
        if local || remote {
            flow.tx.change_path(local, remote);
            if let Some(cause) = cause {
                use crate::events::PathHalf;
                let half = match (local, remote) {
                    (true, true) => PathHalf::Both,
                    (true, false) => PathHalf::Local,
                    (false, _) => PathHalf::Remote,
                };
                flow.moved = Some((half, cause));
            }
        }
        // A temporary pause releases the active meter, even when the
        // replacement has the same identity and keeps its loss evidence.
        if (active.is_none() || local)
            && let Some(&(_, rate)) = routes.grants.iter().find(|(id, _)| *id == path.via)
        {
            pacing.limit(path.via, rate);
        }
        // An ACK can wake a flow ahead of its existing booking.
        if flow.lane.reserved.is_some_and(|at| at > now) {
            self.full.remove(flow.id);
            let held = flow.lane.held.unwrap_or(limits::Limit::Tied);
            hold(&mut self.held, flow.limit(held, now));
            return Err(flow.lane.reserved);
        }
        let Some(permit) = self.receipts.reserve() else {
            hold(&mut self.held, flow.limit(limits::Limit::Receipts, now));
            // Unrelated control traffic can wake a parked flow. Keep its
            // original position until a receipt slot actually opens.
            self.full.push(flow.id);
            return Err(None);
        };
        // A tail probe is sent to draw an ACK; it is no evidence of loss.
        let loss = repair.and_then(|r| match r.cause {
            window::Cause::Timeout | window::Cause::Lost => Some(r.losses(&flow.tx)),
            window::Cause::TailProbe => None,
        });
        if !pacing.reserve(&mut flow.lane, now, bytes, loss) {
            let held = flow.lane.held.unwrap_or(limits::Limit::Tied);
            hold(&mut self.held, flow.limit(held, now));
            return Err(flow.lane.reserved);
        }
        Ok((path, permit))
    }

    pub(super) fn decide<'a>(
        &mut self,
        flow: &mut Flow,
        pacing: &mut pacing::Pacing,
        routes: &impl Fn(DestHash) -> Option<Routes<'a>>,
        now: Instant,
        ready: &Ready,
    ) -> Result<Decision> {
        let room = pacing.window(
            &mut flow.lane,
            now,
            flow.tx.flight(),
            flow.tx.smoothed(),
            flow.tx.probe_wait(),
        );
        let wake = room
            .wake
            .filter(|_| flow.queued_data_size(now).is_some())
            .map(|at| (at, room.blackout));
        flow.tx.set_cap(room.cap, wake);
        if room.silent != flow.silent {
            flow.silent = room.silent;
            flow.silence_changed = !flow.silence_changed;
        }
        let decision = self.choose(flow, pacing, routes, now, ready);
        let sent = match &decision {
            Ok(Decision::Repeat(_, Some(_), _)) => true,
            Ok(Decision::Fresh(packet, Some(_))) => packet.kind.is_data(),
            Ok(Decision::Repeat(_, None, _) | Decision::Fresh(_, None) | Decision::Wait(_))
            // An error sends nothing, whatever its cause.
            | Err(
                Error::Packet(_)
                | Error::Budget(_)
                | Error::Full
                | Error::Held
                | Error::Ended
                | Error::Worker
                | Error::Closed
                | Error::Listening
                | Error::Unknown
                | Error::Peer
                | Error::Sequence
                | Error::Timeout
                | Error::Clock,
            ) => false,
        };
        if sent {
            hold(&mut self.held, flow.limit(limits::Limit::Sending, now));
        }
        if let Some(limits) = &mut flow.limits {
            limits.track(flow.lane.path.map(|p| [p.via.get().get(), p.lease.tunnel]));
            match &decision {
                Ok(Decision::Repeat(_, Some(_), repair)) => limits.sent(now, *repair),
                Ok(Decision::Fresh(packet, Some(_))) if packet.kind.is_data() => {
                    limits.sent(now, false)
                }
                // Nothing left on a path: an error sends nothing, whatever its cause.
                Ok(Decision::Fresh(_, _) | Decision::Repeat(_, None, _) | Decision::Wait(_))
                | Err(
                    Error::Packet(_)
                    | Error::Budget(_)
                    | Error::Full
                    | Error::Held
                    | Error::Ended
                    | Error::Worker
                    | Error::Closed
                    | Error::Listening
                    | Error::Unknown
                    | Error::Peer
                    | Error::Sequence
                    | Error::Timeout
                    | Error::Clock,
                ) => {}
            }
            if limits.due(now) {
                let meters = pacing.limits_view(&flow.lane);
                limits.report(now, flow.tx.limits_view(now), meters, false);
            }
        }
        decision
    }

    fn choose<'a>(
        &mut self,
        flow: &mut Flow,
        pacing: &mut pacing::Pacing,
        routes: &impl Fn(DestHash) -> Option<Routes<'a>>,
        now: Instant,
        ready: &Ready,
    ) -> Result<Decision> {
        flow.refresh_receive(now);
        flow.tx.detect_due(now);
        let retry = flow.tx.retry_pending(now);
        let mut repair = flow.tx.repair(now);
        // A tail probe carries fresh data when there is room for it.
        let probe = repair.is_some_and(|r| r.cause == window::Cause::TailProbe)
            && flow.tx.room(now)
            && flow.queued_data_size(now).is_some();
        if probe {
            repair = None;
        }
        // A standalone ACK or opening SYN takes precedence over fresh
        // data. Leave any existing booking intact and spend no new grant.
        if retry.is_none()
            && repair.is_none()
            && (flow.tx.next == 0 || flow.standalone_ack(now))
            && let Some(packet) = flow.prepare(now, false)?
        {
            return Ok(Decision::Fresh(packet, None));
        }
        let size = retry
            .as_ref()
            .map(|(_, msg)| msg.data.len())
            .or_else(|| repair.map(|r| r.bytes))
            .or_else(|| {
                let held = if flow.remote == 0 {
                    limits::Limit::Opening
                } else if !flow.tx.room(now) {
                    flow.tx.held(now)
                } else {
                    let size = flow.queued_data_size(now);
                    if size.is_none() {
                        hold(&mut self.held, flow.limit(limits::Limit::App, now));
                        pacing.app_limited(&flow.lane);
                    }
                    return size;
                };
                hold(&mut self.held, flow.limit(held, now));
                None
            });
        #[cfg(test)]
        let mut candidates = None;
        let slot = if let Some(bytes) = size
            && let Some(routes) = routes(flow.peer)
        {
            #[cfg(test)]
            {
                candidates = Some((routes.remote, routes.wall));
            }
            match self.admit(flow, pacing, routes, now, bytes, repair) {
                Ok(slot) => Some(slot),
                Err(at) => {
                    return Ok(match flow.prepare(now, false)? {
                        Some(packet) => Decision::Fresh(packet, None),
                        None => Decision::Wait(flow.due(at)),
                    });
                }
            }
        } else {
            if size.is_some() {
                hold(&mut self.held, flow.limit(limits::Limit::Path, now));
            }
            self.remove(flow.id, flow.peer);
            flow.lane.reserved = None;
            None
        };
        let id = flow.id;
        let dispatch = |seq, flow: &mut Flow, repair: bool| {
            slot.map(|(path, permit)| {
                *self.outstanding.entry(id).or_default() += 1;
                let cancelled = if repair {
                    flow.tx.cancel_flag(seq)
                } else {
                    flow.retired.clone()
                };
                Dispatch::new(
                    path,
                    id,
                    seq,
                    permit,
                    ready.notify.clone(),
                    cancelled,
                    #[cfg(test)]
                    if repair {
                        dispatch::Sample::repair(size.unwrap())
                    } else {
                        let (leases, wall) = candidates.unwrap();
                        dispatch::Sample::Fresh {
                            choices: dispatch::live_choices(leases, wall),
                            probe,
                        }
                    },
                )
            })
        };
        if let Some((seq, msg)) = retry {
            flow.tx.requeue(seq);
            flow.lane.reserved = None;
            let token = dispatch(seq, flow, false);
            if token.is_none() {
                flow.tx.complete(seq, Some(now));
            }
            return Ok(Decision::Repeat(msg, token, false));
        }
        if !probe && let Some((seq, msg)) = flow.tx.retransmit_pending(now)? {
            flow.lane.reserved = None;
            let token = dispatch(seq, flow, true);
            if token.is_none() {
                flow.tx.complete(seq, Some(now));
            }
            return Ok(Decision::Repeat(msg, token, true));
        }
        let Some(packet) = flow.prepare(now, size.is_some())? else {
            return Ok(Decision::Wait(flow.due(flow.tx.deadline(now))));
        };
        let token = if packet.kind.is_data() {
            if probe {
                flow.tx.probed(now);
            }
            flow.lane.reserved = None;
            dispatch(packet.packet.seq, flow, false)
        } else {
            None
        };
        Ok(Decision::Fresh(packet, token))
    }
}
