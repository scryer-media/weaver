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
}

pub(super) struct Scheduler {
    pub(super) receipts: dispatch::Receipts,
    // An ID cannot be reused while old completions can still arrive.
    // The number of entries is bounded by the channel's permits.
    outstanding: HashMap<u32, usize>,
    full: pipe::Order,
    local: HashSet<u32>,
    remote: HashMap<DestHash, Lookup>,
    requests: BTreeSet<DestHash>,
}

impl Streams {
    pub(super) fn drain_receipts(&mut self) {
        while let Some(done) = self.scheduler.receipts.pop() {
            let count = self.scheduler.outstanding.get_mut(&done.id).unwrap();
            *count -= 1;
            if *count == 0 {
                self.scheduler.outstanding.remove(&done.id);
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

    pub(crate) fn leases_changed(&mut self, peer: DestHash) {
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

pub(super) struct Routes<'a> {
    pub local: &'a [TunnelId],
    pub remote: &'a [Lease],
    pub wall: u32,
}

pub(super) enum Decision {
    Wait(Option<Instant>),
    Repeat(Outbound, Option<Dispatch>, bool),
    Fresh(Prepared, Option<Dispatch>),
}

impl Scheduler {
    pub(super) fn new() -> Self {
        Self {
            receipts: dispatch::Receipts::new(),
            outstanding: HashMap::new(),
            full: pipe::Order::default(),
            local: HashSet::new(),
            remote: HashMap::new(),
            requests: BTreeSet::new(),
        }
    }

    pub(super) fn pending(&self, id: u32) -> bool {
        self.outstanding.contains_key(&id)
    }

    pub(super) fn remove(&mut self, id: u32, peer: DestHash) {
        self.full.remove(id);
        self.remove_path_wait(id, peer);
    }

    fn remove_path_wait(&mut self, id: u32, peer: DestHash) {
        self.local.remove(&id);
        if let Some(wait) = self.remote.get_mut(&peer)
            && wait.streams.remove(&id)
            && wait.streams.is_empty()
        {
            self.remote.remove(&peer);
            self.requests.remove(&peer);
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

    fn park(&mut self, flow: &Flow, local: &[TunnelId], now: Instant) -> Option<Instant> {
        if local.is_empty() {
            self.remove(flow.id, flow.peer);
            self.local.insert(flow.id);
            return None;
        }
        self.full.remove(flow.id);
        self.local.remove(&flow.id);
        let lookup = self.remote.entry(flow.peer).or_insert_with(|| Lookup {
            retry: now,
            streams: HashSet::new(),
        });
        lookup.streams.insert(flow.id);
        if now >= lookup.retry {
            self.requests.insert(flow.peer);
            lookup.retry = now + LOOKUP_RETRY;
        }
        Some(lookup.retry)
    }

    fn admit(
        &mut self,
        flow: &mut Flow,
        pacing: &mut pacing::Pacing,
        routes: Routes<'_>,
        now: Instant,
        bytes: usize,
        repair: Option<(Instant, bool)>,
    ) -> std::result::Result<(Path, dispatch::Permit), Option<Instant>> {
        let old = flow.lane.path;
        pacing.select(
            &mut flow.lane,
            routes.local,
            routes.remote,
            routes.wall,
            flow.id,
            now,
        );
        let Some(path) = flow.lane.path else {
            return Err(self.park(flow, routes.local, now));
        };
        self.remove_path_wait(flow.id, flow.peer);
        if old.is_none_or(|p| {
            p.via != path.via
                || p.lease.gateway != path.lease.gateway
                || p.lease.tunnel != path.lease.tunnel
        }) {
            flow.tx.path_start = flow.tx.next;
        }
        // An ACK can wake a flow ahead of its existing booking.
        if flow.lane.reserved.is_some_and(|at| at > now) {
            self.full.remove(flow.id);
            return Err(flow.lane.reserved);
        }
        let Some(permit) = self.receipts.reserve() else {
            // Unrelated control traffic can wake a parked flow. Keep its
            // original position until a receipt slot actually opens.
            self.full.push(flow.id);
            return Err(None);
        };
        if !pacing.admit(&mut flow.lane, now, bytes, repair) {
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
        let retry = flow.tx.retry_pending(now);
        let mut repair = flow.tx.repair(now);
        let probe = matches!(repair, Some((_, _, false)))
            && flow.lane.coalesce_until.is_some_and(|at| now < at)
            && flow.tx.can_probe(now)
            && !flow.rx.has_gaps()
            && flow.queued_data_size().is_some();
        if probe {
            repair = None;
        }
        let size = retry
            .as_ref()
            .map(|(_, msg)| msg.data.len())
            .or_else(|| repair.map(|(bytes, ..)| bytes))
            .or_else(|| {
                if flow.remote == 0 || !flow.tx.room(now) {
                    return None;
                }
                flow.queued_data_size()
            });
        let slot = if let Some(bytes) = size
            && let Some(routes) = routes(flow.peer)
        {
            match self.admit(
                flow,
                pacing,
                routes,
                now,
                bytes,
                repair.map(|(_, sent, gap)| (sent, gap)),
            ) {
                Ok(slot) => Some(slot),
                Err(at) => {
                    return Ok(match flow.prepare(now, false)? {
                        Some(packet) => Decision::Fresh(packet, None),
                        None => Decision::Wait(flow.due(at)),
                    });
                }
            }
        } else {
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
                Dispatch::new(path, id, seq, permit, ready.notify.clone(), cancelled)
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
        let token = if matches!(packet.kind, Kind::Data) {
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
