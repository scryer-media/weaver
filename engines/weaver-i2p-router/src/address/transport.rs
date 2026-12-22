// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bind the application task to the owner's tunnels. Directory lookups
//! carry one-use reply keys. Their tags are local to this address and
//! replies must return on the selected inbound tunnel.

use super::{
    pump::{Input, Out, Port, Pump},
    sessions::draw,
    spent::Spent,
    *,
};
use crate::{
    Env, RouterHash, UnixSeconds,
    budget::Storage,
    directory::Directory,
    tunnels::{Incoming, Owner, Packets, Pool, TunnelId},
    worker::Workers,
};
#[cfg(test)]
use std::future::poll_fn;
use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType, expired},
    lease::{self, Lease},
    session::Missed,
    tunnel::Delivery,
};
use zeroize::Zeroizing;

mod resolve;
use resolve::{Completion, Resolver};
mod misses;
mod search;
#[cfg(test)]
mod tests;

pub struct Requests {
    pub(crate) counts: Arc<crate::driver::metrics::AddressBytes>,
    handle: RouterHandle,
    opens: mpsc::Receiver<Open>,
    workers: Arc<Workers>,
    starting: Option<Pin<Box<dyn Future<Output = Result<Transport>> + Send>>>,
}

impl Requests {
    pub(crate) fn bind(
        budget: Budget,
        caps: watch::Receiver<Capabilities>,
        generation: Generation,
        limit: usize,
        workers: Arc<Workers>,
        running: watch::Receiver<()>,
    ) -> Result<(RouterHandle, Self)> {
        let (mut handle, opens) = RouterHandle::bind(budget, caps, generation, limit)?;
        handle.route.running = Some(running);
        Ok((
            handle.clone(),
            Self {
                counts: Arc::default(),
                handle,
                opens,
                workers,
                starting: None,
            },
        ))
    }

    /// Each destination gets an independent source of randomness and a
    /// clock on the router's timeline.
    pub async fn next<E: Env + Sync>(&mut self, env: E) -> Result<Transport> {
        // A driver select may cancel next while the key-generation job
        // waits for capacity. Keep the job, request and permit together.
        if self.starting.is_none() {
            let open = tokio::select! {
                biased;
                _=self.handle.route.revoked()=>return Err(Error::Down),
                value=self.opens.recv()=>value.ok_or(Error::Down)?,
            };
            self.starting = Some(Box::pin(Self::start(
                open,
                env,
                self.handle.clone(),
                self.workers.clone(),
                self.counts.clone(),
            )));
        }
        let result = tokio::select! {
            biased;
            _=self.handle.route.revoked()=>Err(Error::Down),
            result=self.starting.as_mut().unwrap()=>result,
        };
        self.starting = None;
        result
    }

    async fn start<E: Env + Sync>(
        open: Open,
        env: E,
        handle: RouterHandle,
        workers: Arc<Workers>,
        counts: Arc<crate::driver::metrics::AddressBytes>,
    ) -> Result<Transport> {
        let options = open.options;
        let (pump, port) = Pump::start(open, env, &handle, workers.clone(), counts.clone()).await?;
        Ok(Transport {
            counts,
            port,
            options,
            route: handle.route,
            budget: handle.budget,
            pump: Some(Box::pin(pump.run())),
            inbound: Vec::new(),
            draining: Vec::new(),
            outbound: Vec::new(),
            workers,
            resolver: Resolver::default(),
            parallel: VecDeque::new(),
            batches: HashMap::new(),
            serial: 0,
            lookups: HashMap::new(),
            lookup_deadlines: BTreeSet::new(),
            query_deadlines: BTreeSet::new(),
            fill: VecDeque::new(),
            rtt: Rtt::default(),
            heard: Vec::new(),
            misses: misses::Misses::default(),
            spent: Spent::default(),
            paths_until: None,
            published: None,
            acknowledged: false,
            verify: None,
            last_publish: None,
            held: None,
            queued: None,
            retries: VecDeque::new(),
            ready: VecDeque::new(),
            prefer_fresh: false,
            events: crate::events::Outbox::default(),
            offer: Storage::default(),
        })
    }
}

const PARALLEL: usize = 3;
const ATTEMPT: Duration = Duration::from_secs(10);
const RETRY: Duration = Duration::from_secs(1);
const LOOKUP_TIMEOUT: Duration = weaver_i2p_proto::session::LOOKUP_BOUND;
/// How long the reply tag of a query that ended is still known: the
/// longest any query's answer is waited for. It holds no key. An address
/// keeps at most `MAX_ASKED` for each lookup it may have out at once.
const LATE_ANSWER: Duration = LOOKUP_TIMEOUT;
/// The most floodfills one lookup asks: i2pd asks 7
/// (`MAX_NUM_FLOODFILLS_PER_REQUEST`), Java 5 or more.
const MAX_ASKED: usize = 8;
/// A query lapses after the reply path's measured round trip with a
/// margin, within these. Before any answer was timed it lapses after the
/// floor: Java's default per-floodfill time (`SINGLE_SEARCH_TIME`, 3 s),
/// above i2pd's 1.2 s plus 250 ms per hop of two 3-hop tunnels (2.7 s).
const QUERY_FLOOR: Duration = Duration::from_secs(3);
const QUERY_CAP: Duration = Duration::from_secs(10);
// The verification asks a floodfill that was not sent the record, which
// holds it only once a floodfill that was has flooded it. Java asks such a
// floodfill 18 to 27 s after the store (FloodfillVerifyStoreJob
// START_DELAY, START_DELAY_RAND); i2pd asks after 5 to 8 s, but asks the
// nearest floodfill, the one it stored to (Destination.cpp
// HandlePublishVerificationTimer, RequestLeaseSet). Then every 100 s.
const VERIFY_AFTER: Duration = Duration::from_secs(18);
const VERIFY_JITTER_MS: u32 = 9000;
const VERIFY_EVERY: Duration = Duration::from_secs(100);
// A floodfill that does not answer in time is passed over for another, up
// to this many asked, before the record goes out again
// (FloodfillVerifyStoreJob MAX_PEERS_TO_TRY).
const VERIFY_TRIES: usize = 4;
// At or above i2pd's 20 s minimum; three publishes in 90 s stay inside
// Java's flood throttle of three per key in 90 s.
const PUBLISH_INTERVAL: Duration = Duration::from_secs(30);

struct Attempt {
    item: Out,
    tried: Vec<RouterHash>,
    referrals: Vec<RouterHash>,
    /// When it was asked for, and when it ends.
    began: Instant,
    until: Instant,
    answers: Answers,
    /// A lookup that ended with this cause and still has to tell the pump.
    ended: Option<Unreached>,
    /// Why a store goes out; lookups ignore it.
    trigger: crate::events::Trigger,
}

/// What the floodfills asked for one lookup said, for its failure cause.
#[derive(Clone, Copy, Default)]
struct Answers {
    sent: bool,
    not_found: bool,
    // A record no floodfill can improve on: it ends the lookup.
    refused: Option<Refusal>,
    // A record one floodfill sent that failed verification.
    rejected: Option<Refusal>,
}

impl Answers {
    /// How the floodfills asked missed, or none when none was asked.
    fn missed(self) -> Option<Missed> {
        match (self.refused.or(self.rejected), self.not_found, self.sent) {
            (Some(refusal), _, _) => Some(Missed::Refused(refusal)),
            (None, true, _) => Some(Missed::NotFound),
            (None, false, true) => Some(Missed::NoReply),
            (None, false, false) => None,
        }
    }

    fn cause(self) -> Unreached {
        self.missed().map_or(Unreached::NoTunnels, Missed::cause)
    }
}

impl Attempt {
    fn new(item: Out, now: Instant) -> Self {
        Self {
            item,
            tried: Vec::new(),
            referrals: Vec::new(),
            began: now,
            until: now + LOOKUP_TIMEOUT,
            answers: Answers::default(),
            ended: None,
            trigger: crate::events::Trigger::Paths,
        }
    }
}

struct Query {
    key: Option<Zeroizing<[u8; 32]>>,
    inbound: TunnelId,
    target: DestHash,
    router: RouterHash,
    serial: u64,
    /// When it went out, until its first answer times it.
    sent: Option<Instant>,
    /// When it lapses, while it is in flight.
    until: Instant,
}

/// One lookup's queries. Up to PARALLEL are in flight; each is replaced as
/// soon as it answers or lapses.
struct Batch {
    /// Queries in flight.
    tags: Vec<[u8; 8]>,
    /// Queries that lapsed unanswered: their answers count until the
    /// lookup ends, as i2pd's and Java's do.
    lapsed: Vec<[u8; 8]>,
    /// When the lookup next needs a turn: a retry, or its end.
    wake: Instant,
    /// Whether it waits in `fill` for its next queries.
    filling: bool,
    attempt: Attempt,
    tally: Tally,
    _charge: Charge,
}

/// What a lookup met on its way, for its event when it ends.
#[derive(Clone, Copy, Default)]
struct Tally {
    referred: u8,
    lapsed: u8,
    late: u8,
}

/// The smoothed round trip of this address's lookup replies, as a TCP
/// retransmission timer keeps it (RFC 6298): a query lapses after
/// `srtt + 4 * rttvar`, within QUERY_FLOOR and QUERY_CAP.
#[derive(Clone, Copy, Default)]
struct Rtt {
    srtt: Option<Duration>,
    rttvar: Duration,
}

impl Rtt {
    fn sample(&mut self, rtt: Duration) {
        match self.srtt {
            None => {
                self.srtt = Some(rtt);
                self.rttvar = rtt / 2;
            }
            Some(srtt) => {
                let delta = srtt.abs_diff(rtt);
                self.rttvar = (self.rttvar * 3 + delta) / 4;
                self.srtt = Some((srtt * 7 + rtt) / 8);
            }
        }
    }

    fn timeout(&self) -> Duration {
        self.srtt
            .map_or(QUERY_FLOOR, |srtt| srtt + self.rttvar * 4)
            .clamp(QUERY_FLOOR, QUERY_CAP)
    }
}

struct Publication {
    tokens: Vec<(u32, TunnelId)>,
    sent: Instant,
    until: Instant,
    attempt: Attempt,
    // Drawn with the stores: the acknowledgement path has no randomness.
    jitter: Duration,
}

/// An acknowledged record, looked up later on a floodfill that was not
/// sent it. Only the exact signed record counts as held.
struct Verify {
    revision: u64,
    /// When the store it verifies went out.
    sent: Instant,
    record: Bytes,
    stored: Vec<RouterHash>,
    /// Floodfills asked that did not answer in time.
    unanswered: Vec<RouterHash>,
    at: Instant,
    query: Option<VerifyQuery>,
}

struct VerifyQuery {
    tag: [u8; 8],
    key: Zeroizing<[u8; 32]>,
    inbound: TunnelId,
    router: RouterHash,
    until: Instant,
}

enum Pending {
    Lookup([u8; 8]),
    Store(u32),
    Verify([u8; 8]),
    Probe(RouterHash, u64),
    Stream(Instant),
}

/// Overflow from the current authenticated TCP frame only. Pause that
/// socket's reads while allowing its writer and the other links to run.
#[derive(Default)]
pub(crate) struct Backlog {
    packets: VecDeque<(mpsc::Sender<Input>, Input)>,
    slots: Option<Charge>,
}

impl Backlog {
    const SLOT_BYTES: usize = size_of::<(mpsc::Sender<Input>, Input)>();

    pub(crate) fn is_empty(&self) -> bool {
        self.packets.is_empty()
    }

    // The slots the queue holds, and is charged for, once it holds `len`
    // packets: doubling from four, up to PENDING.
    fn slots_for(len: usize) -> usize {
        len.next_power_of_two().clamp(4, PENDING)
    }

    fn push(&mut self, budget: &Budget, sender: &mpsc::Sender<Input>, input: Input) -> Result<()> {
        if self.packets.len() >= PENDING {
            return Err(Error::Busy);
        }
        // An interrupted drain retains every allocated slot even when
        // only the last payload is still waiting for its address, so the
        // charge follows the slots, which grow as packets arrive.
        let want = Self::slots_for(self.packets.len() + 1);
        let held = self.slots.as_ref().map_or(0, Charge::bytes);
        if want * Self::SLOT_BYTES > held {
            let more = budget
                .charge(Class::Reassembly, want * Self::SLOT_BYTES - held)
                .map_err(|_| Error::Busy)?;
            match &mut self.slots {
                Some(slots) => slots.merge(more).map_err(|_| Error::Busy)?,
                None => self.slots = Some(more),
            }
            self.packets.reserve_exact(want - self.packets.len());
        }
        self.packets.push_back((sender.clone(), input));
        Ok(())
    }

    pub(crate) async fn drain(&mut self) {
        while let Some((sender, _)) = self.packets.front() {
            // Cancellation can interrupt the wait, never the transfer.
            let slot = sender.clone().reserve_owned().await;
            if let Some((_, input)) = self.packets.pop_front()
                && let Ok(slot) = slot
            {
                slot.send(input);
            }
        }
        *self = Self::default();
    }
}

use crate::events::LeaseSet;

fn lease_event(event: LeaseSet) -> crate::events::Event {
    crate::events::Event::Lease(event)
}

fn millis(elapsed: Duration) -> u32 {
    u32::try_from(elapsed.as_millis()).unwrap_or(u32::MAX)
}

pub struct Transport {
    counts: Arc<crate::driver::metrics::AddressBytes>,
    port: Port,
    options: Options,
    route: Route,
    pub(crate) budget: Budget,
    pump: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    inbound: Vec<TunnelId>,
    draining: Vec<(TunnelId, Instant)>,
    outbound: Vec<TunnelId>,
    lookups: HashMap<[u8; 8], Query>,
    batches: HashMap<DestHash, Batch>,
    lookup_deadlines: BTreeSet<(Instant, DestHash)>,
    query_deadlines: BTreeSet<(Instant, [u8; 8])>,
    /// Lookups that may send queries now.
    fill: VecDeque<DestHash>,
    rtt: Rtt,
    /// Floodfills that let a query lapse (true) or answered one (false),
    /// for the directory at the next turn.
    heard: Vec<(RouterHash, bool)>,
    misses: misses::Misses,
    /// Reply tags of queries that ended, whose answers may still come.
    spent: Spent<Instant>,
    workers: Arc<Workers>,
    resolver: Resolver,
    serial: u64,
    parallel: VecDeque<Outgoing>,
    paths_until: Option<Instant>,
    published: Option<Publication>,
    acknowledged: bool,
    verify: Option<Verify>,
    // When the latest fresh revision was first sent, and a newer one
    // waiting for PUBLISH_INTERVAL to pass.
    last_publish: Option<Instant>,
    held: Option<Out>,
    queued: Option<Out>,
    retries: VecDeque<(Instant, Attempt)>,
    ready: VecDeque<Attempt>,
    prefer_fresh: bool,
    events: crate::events::Outbox,
    // What the published offer and the path lists above hold.
    offer: Storage,
}

pub struct Outgoing {
    receipt: Option<crate::streaming::Receipt>,
    pending: Pending,
    via: TunnelId,
    owner: Owner,
    first: RouterHash,
    delivery: Delivery,
    wire: crate::tunnels::Standard,
    _charge: Charge,
}

impl Outgoing {
    pub(crate) fn stream_cells(&self, packets: &Packets<'_>) -> u8 {
        if matches!(self.pending, Pending::Stream(_)) {
            packets.queued_cells()
        } else {
            0
        }
    }

    /// A successful, complete batch on the chosen link is the transmission
    /// boundary. Dropping the packet earlier returns it for local replanning.
    pub fn sent(self, at: Instant) {
        if let Some(receipt) = self.receipt {
            #[cfg(test)]
            if let Delivery::Tunnel { gateway, id } = self.delivery {
                receipt.observe(self.via, gateway, id);
            }
            receipt.sent(at);
        }
    }

    pub(crate) fn discarded(&self, addr: &Transport) {
        let counter = match self.pending {
            Pending::Stream(_) => &addr.counts.streams,
            Pending::Lookup(_) | Pending::Store(_) | Pending::Verify(_) | Pending::Probe(..) => {
                &addr.counts.directory
            }
        };
        counter.discarded(self.wire.len());
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        // Directory work already has a deadline on the address.
        match self.pending {
            Pending::Stream(until) => Some(until),
            _ => None,
        }
    }

    pub(crate) fn current(&self, addr: &Transport, now: Instant) -> bool {
        self.owner == addr.owner()
            && addr.outstanding(&self.pending, now)
            && self
                .receipt
                .as_ref()
                .is_none_or(|d| !d.cancelled() && addr.outbound.contains(&self.via))
    }

    /// Only unpaced messages can move. Probes refer to specific tunnel
    /// IDs and stream reservations belong to the selected pair of paths.
    pub(crate) fn route(
        &mut self,
        addr: &Transport,
        pool: &Pool,
        now: Instant,
        available: impl Fn(RouterHash) -> bool,
    ) -> Result<()> {
        if self.owner != addr.owner() {
            return Err(Error::Unreachable);
        }
        if self.receipt.is_some() || matches!(self.pending, Pending::Probe(..)) {
            let (gateway, _, _) = pool
                .details(self.via, self.owner, false, now)
                .map_err(|_| Error::Unreachable)?;
            self.first = gateway.router;
            return Ok(());
        }
        let mut fallback = None;
        for id in std::iter::once(self.via).chain(addr.outbound.iter().copied()) {
            let Ok((gateway, _, _)) = pool.details(id, self.owner, false, now) else {
                continue;
            };
            fallback.get_or_insert((id, gateway.router));
            if available(gateway.router) {
                fallback = Some((id, gateway.router));
                break;
            }
        }
        (self.via, self.first) = fallback.ok_or(Error::Unreachable)?;
        Ok(())
    }

    pub(crate) fn via(&self) -> TunnelId {
        self.via
    }
    pub fn first_hop(&self) -> RouterHash {
        self.first
    }
    pub fn packets<'a>(&'a self, pool: &'a Pool, now: Instant) -> Result<Packets<'a>> {
        pool.standard_packets(self.owner, self.via, now, self.delivery, &self.wire)
            .map_err(|_| Error::Unreachable)
    }
}

fn seconds(env: &impl Env) -> Result<u32> {
    env.wall_seconds().ok_or(Error::Down)
}

#[cfg(test)]
use std::time::UNIX_EPOCH;

// The live tunnel `seed` picks, or for the `turn`th resend the one that
// many places after it, so a resend tries each tunnel before any twice.
fn choose(
    ids: &[TunnelId],
    seed: u32,
    turn: u8,
    live: impl Fn(TunnelId) -> bool,
) -> Result<TunnelId> {
    let index = ((u64::from(seed) * ids.len() as u64) >> 32) as usize;
    let index = (index + usize::from(turn)) % ids.len().max(1);
    ids[index..]
        .iter()
        .chain(&ids[..index])
        .copied()
        .find(|&id| live(id))
        .ok_or(Error::Unreachable)
}

impl Shape {
    fn includes(self, hops: usize) -> bool {
        let base = i16::from(self.length);
        let extra = i16::from(self.variance).abs();
        let lo = if self.variance < 0 {
            base - extra
        } else {
            base
        };
        (lo.max(1)..=base + extra).contains(&(hops as i16))
    }
}

impl Transport {
    pub fn owner(&self) -> Owner {
        Owner::Address(self.port.owner)
    }
    pub fn options(&self) -> Options {
        self.options
    }

    pub(crate) fn received_bytes(&self) -> u64 {
        self.port.received_bytes()
    }

    pub fn is_closed(&self) -> bool {
        self.pump.is_none() || self.port.input.is_closed() || self.route.check().is_err()
    }

    /// Drive this address on the owning router task, even before paths
    /// are available. Only a terminated pump is ready.
    pub fn poll_pump(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(pump) = &mut self.pump {
            std::task::ready!(pump.as_mut().poll(cx));
            self.pump = None;
        }
        Poll::Ready(())
    }

    #[cfg(test)]
    pub async fn closed(&mut self) {
        poll_fn(|cx| self.poll_pump(cx)).await
    }

    /// Change only the scheduler's offer. Sealed packets retain their original
    /// reservations and the actual tunnel set remains valid for control traffic.
    pub(crate) fn offer_paths(&self, available: impl Fn(TunnelId) -> bool) {
        let paths = self.outbound.iter().copied().filter(|&id| available(id));
        self.port.outbound.send_if_modified(|old| {
            if paths.clone().eq(old.ids.iter().copied()) {
                return false;
            }
            Arc::make_mut(old).ids = paths.collect();
            true
        });
    }

    /// As if the floodfill acknowledged a store of a lease set whose
    /// paths last until `until`.
    #[cfg(test)]
    pub(crate) fn acknowledge(&mut self, until: Instant) {
        self.acknowledged = true;
        self.paths_until = Some(until);
    }

    pub fn is_published(&self) -> bool {
        self.acknowledged && self.paths_until.is_some() && !self.is_closed()
    }

    /// Peers may keep using a signed lease until its stated expiry. Keep
    /// one prior generation for delivery only, never for a fresh lookup.
    pub(crate) fn drain_inbound(&mut self, pool: &Pool, id: TunnelId, now: Instant) -> bool {
        let Ok((_, until, _)) = pool.details(id, self.owner(), true, now) else {
            return false;
        };
        self.draining.retain(|&(_, end)| end > now);
        if !self.inbound.contains(&id)
            || self.draining.len() >= usize::from(self.options.inbound.quantity)
        {
            return false;
        }
        self.draining.push((id, until));
        true
    }

    pub(crate) fn close_draining(&mut self, pool: &mut Pool, now: Instant) {
        let owner = self.owner();
        for (id, until) in self.draining.drain(..) {
            if pool
                .details(id, owner, true, now)
                .is_ok_and(|(_, end, _)| end == until)
            {
                pool.remove(id);
            }
        }
    }

    /// Install the available paths together. A malformed or cross-owner
    /// path never replaces a working set, even during renewal.
    pub fn attach(
        &mut self,
        pool: &Pool,
        env: &impl Env,
        inbound: &[TunnelId],
        outbound: &[TunnelId],
    ) -> Result<()> {
        self.route.check()?;
        let now = env.now();
        let wall = seconds(env)?;
        let mut seen = HashSet::new();
        let mut leases = Vec::new();
        let mut grants = Vec::new();
        let mut live_until = None;
        for (ids, shape, receiving) in [
            (inbound, self.options.inbound, true),
            (outbound, self.options.outbound, false),
        ] {
            if ids.is_empty() || ids.len() > usize::from(shape.quantity) {
                return Err(Error::Settings);
            }
            let mut latest = now;
            for &id in ids {
                let (gateway, until, hops) = pool
                    .details(id, self.owner(), receiving, now)
                    .map_err(|_| Error::Unreachable)?;
                latest = latest.max(until);
                if !shape.includes(hops) || !seen.insert(id) {
                    return Err(Error::Settings);
                }
                if receiving {
                    let expires = wall
                        .checked_add((until - now).as_secs() as u32)
                        .ok_or(Error::Down)?;
                    leases.push(Lease {
                        gateway: gateway.router,
                        tunnel: gateway.tunnel.get().get(),
                        expires,
                    });
                } else if let Some(rate) = pool
                    .bandwidth(id, self.owner(), false, now)
                    .map_err(|_| Error::Unreachable)?
                {
                    grants.push((id, rate));
                }
            }
            live_until = Some(live_until.map_or(latest, |at: Instant| at.min(latest)));
        }
        // The offer and the lists kept here are charged before they
        // replace the working set; without the bytes the set stays.
        let held = pump::offer_bytes(outbound.len(), grants.len())
            + (inbound.len() + outbound.len()) * size_of::<TunnelId>();
        self.offer
            .settle(&self.budget, Class::Control, held)
            .map_err(|_| Error::Busy)?;
        let renew = self.inbound != inbound;
        if renew {
            self.port.renew(leases)?;
        }
        self.paths_until = live_until;
        self.port.outbound.send_replace(Arc::new(pump::Offer {
            attached: Arc::from(outbound),
            ids: outbound.to_vec(),
            grants,
        }));
        self.outbound = outbound.to_vec();
        if !renew {
            return Ok(());
        }
        self.inbound = inbound.to_vec();
        self.published = None;
        self.acknowledged = false;
        if let Some(query) = self.verify.take().and_then(|v| v.query) {
            self.spend(query.tag, now);
        }
        self.ready.retain(|a| !matches!(a.item, Out::Store(..)));
        self.retries
            .retain(|(_, a)| !matches!(a.item, Out::Store(..)));
        for tag in self.resolver.retain_paths(&seen) {
            self.spend(tag, now);
        }
        // A query whose reply tunnel is gone can never be answered: it is
        // dropped, and its lookup asks another floodfill in its place.
        let dead: Vec<[u8; 8]> = (self.lookups.iter())
            .filter(|(_, q)| !seen.contains(&q.inbound))
            .map(|(tag, _)| *tag)
            .collect();
        for tag in dead {
            let query = self.lookups.remove(&tag).unwrap();
            self.query_deadlines.remove(&(query.until, tag));
            self.spend(tag, now);
            let batch = self.batches.get_mut(&query.target).unwrap();
            batch.tags.retain(|t| *t != tag);
            batch.lapsed.retain(|t| *t != tag);
            self.refill(query.target);
        }
        Ok(())
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.lookup_deadlines
            .first()
            .map(|p| p.0)
            .into_iter()
            .chain(self.query_deadlines.first().map(|p| p.0))
            .chain(self.misses.deadline())
            .chain(self.spent.deadline())
            .chain(self.paths_until)
            .chain(self.published.as_ref().map(|p| p.until))
            .chain(self.resolver.deadline())
            .chain(self.retries.front().map(|p| p.0))
            .chain(
                self.verify
                    .as_ref()
                    .map(|v| v.query.as_ref().map_or(v.at, |q| q.until)),
            )
            .chain(
                self.held
                    .as_ref()
                    .and(self.last_publish)
                    .map(|at| at + PUBLISH_INTERVAL),
            )
            .min()
    }

    pub fn expire(&mut self, now: Instant) -> Result<()> {
        self.route.check()?;
        while self.retries.front().is_some_and(|p| p.0 <= now) {
            self.ready.push_back(self.retries.pop_front().unwrap().1);
        }
        for tag in self.resolver.expire(now) {
            self.spend(tag, now);
        }
        self.misses.expire(now);
        self.spent.expire(&self.budget, now);
        if self.published.as_ref().is_some_and(|p| p.until <= now) {
            self.counts
                .lease(crate::driver::metrics::LeaseEvent::PublishUnconfirmed, 1);
            self.events.emit(lease_event(LeaseSet::Unconfirmed));
            let mut attempt = self.published.take().unwrap().attempt;
            attempt.trigger = crate::events::Trigger::Unconfirmed;
            self.ready.push_back(attempt);
        }
        if self
            .verify
            .as_ref()
            .and_then(|v| v.query.as_ref())
            .is_some_and(|q| q.until <= now)
        {
            self.verify_lapsed(now);
        }
        if self.held.is_some()
            && self
                .last_publish
                .is_none_or(|at| at + PUBLISH_INTERVAL <= now)
        {
            let item = self.held.take().unwrap();
            if matches!(item, Out::Store(revision, _) if revision == self.port.revision()) {
                self.last_publish = Some(now);
                self.ready.push_back(Attempt::new(item, now));
            }
        }
        while let Some(&(until, tag)) = self.query_deadlines.first() {
            if until > now {
                break;
            }
            self.query_deadlines.pop_first();
            self.lapse(tag);
        }
        while let Some(&(wake, target)) = self.lookup_deadlines.first() {
            if wake > now {
                break;
            }
            self.lookup_deadlines.pop_first();
            self.refill(target);
        }
        if self.paths_until.is_some_and(|at| at <= now) {
            self.paths_until = None;
        }
        Ok(())
    }

    /// A select may poll several addresses before committing to a send.
    /// Keep any dequeued item owned by this transport until try_next.
    pub fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.poll_pump(cx).is_ready()
            || self.resolver.poll(cx)
            || !self.parallel.is_empty()
            || !self.fill.is_empty()
            || self.queued.is_some()
            || !self.ready.is_empty()
            || self.is_closed()
        {
            return Poll::Ready(());
        }
        self.queued = std::task::ready!(self.port.out.poll_recv(cx));
        Poll::Ready(())
    }

    #[cfg(test)]
    pub async fn next(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
    ) -> Result<Outgoing> {
        loop {
            let wait = self
                .deadline()
                .map(|at| at.saturating_duration_since(env.now()));
            let route = self.route.clone();
            tokio::select! {
                biased;
                _=route.revoked()=>return Err(Error::Down),
                _=async {
                    match wait {
                        Some(delay) => tokio::time::sleep(delay).await,
                        None => std::future::pending().await,
                    }
                }=>self.expire(env.now())?,
                _=poll_fn(|cx| self.poll_ready(cx))=>{},
            }
            if let Some(packet) = self.try_next(pool, dir, env)? {
                return Ok(packet);
            }
        }
    }

    // Alternate due retries and fresh output. A pump waiting for space
    // cannot consume the input slot needed by a failed lookup completion.
    fn next_attempt(&mut self, now: Instant) -> Result<Option<Attempt>> {
        if !self.prefer_fresh
            && let Some(attempt) = self.ready.pop_front()
        {
            self.prefer_fresh = true;
            return Ok(Some(attempt));
        }
        let item = match self.queued.take() {
            Some(item) => item,
            None => match self.port.out.try_recv() {
                Ok(item) => item,
                Err(mpsc::error::TryRecvError::Empty) => return Ok(self.ready.pop_front()),
                Err(mpsc::error::TryRecvError::Disconnected) => return Err(Error::Down),
            },
        };
        self.prefer_fresh = false;
        // Discard a signature superseded while waiting on output capacity.
        if let Out::Store(revision, record) = &item {
            if *revision != self.port.revision() || record.is_none() {
                return Ok(None);
            }
            // The newest revision replaces one still waiting. The first
            // publish of a destination is not delayed.
            if self
                .last_publish
                .is_some_and(|at| now < at + PUBLISH_INTERVAL)
            {
                self.held = Some(item);
                return Ok(None);
            }
            self.held = None;
            self.last_publish = Some(now);
        }
        Ok(Some(Attempt::new(item, now)))
    }

    pub fn try_next(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
    ) -> Result<Option<Outgoing>> {
        // Events from timers that ran since the last call.
        self.events.flush(env);
        let next = self.try_next_one(pool, dir, env);
        self.events.flush(env);
        next
    }

    fn try_next_one(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
    ) -> Result<Option<Outgoing>> {
        if self.is_closed() {
            return Err(Error::Down);
        }
        let now = env.now();
        let owner = self.owner();
        dir.prune_silence(now);
        for (hash, silent) in self.heard.drain(..) {
            if silent {
                dir.silent(hash, now);
            } else {
                dir.heard(&hash);
            }
        }
        self.complete(env)?;
        while let Some(packet) = self.parallel.pop_front() {
            if packet.current(self, now) {
                return Ok(Some(packet));
            }
            packet.discarded(self);
        }
        if let Some(packet) = self.probe(pool, dir, env)? {
            return Ok(Some(packet));
        }
        if let Some(packet) = self.verify_next(pool, dir, env)? {
            return Ok(Some(packet));
        }
        while let Some(target) = self.fill.pop_front() {
            if let Some(packet) = self.top_up(pool, dir, env, target)? {
                return Ok(Some(packet));
            }
        }
        let Some(mut attempt) = self.next_attempt(now)? else {
            return Ok(None);
        };
        let usable = |id| pool.details(id, owner, false, now).is_ok();
        if let Out::Packet(packet, charge) = attempt.item {
            let selected = packet
                .via
                .filter(|id| self.outbound.contains(id) && usable(*id));
            let via = if let Some(receipt) = &packet.receipt {
                let Some(via) = selected.filter(|_| !receipt.cancelled()) else {
                    self.counts.streams.discarded(packet.wire.len());
                    return Ok(None);
                };
                via
            } else {
                let seed = u32::from_be_bytes(*packet.peer.as_bytes().first_chunk().unwrap());
                let Some(via) =
                    selected.or_else(|| choose(&self.outbound, seed, packet.turn, usable).ok())
                else {
                    self.queued = Some(Out::Packet(packet, charge));
                    return Err(Error::Unreachable);
                };
                via
            };
            let (gateway, _, _) = pool
                .details(via, owner, false, now)
                .map_err(|_| Error::Unreachable)?;
            let delivery = Delivery::Tunnel {
                gateway: packet.gateway.gateway,
                id: packet.gateway.tunnel,
            };
            self.counts.streams.queued(packet.wire.len());
            let lease = u64::from(packet.gateway.expires) * 1000;
            let expiry = packet.wire.message().expiration_ms.min(lease);
            let wall = crate::tcp::wall(env).unwrap_or(u64::MAX);
            let until = now + Duration::from_millis(expiry.saturating_sub(wall));
            return Ok(Some(Outgoing {
                receipt: packet.receipt,
                pending: Pending::Stream(until),
                via,
                owner,
                first: gateway.router,
                delivery,
                wire: packet.wire,
                _charge: charge,
            }));
        }
        // Queue and memory pressure must not strand a coalesced lookup.
        // Retain a failed completion too, until the pump can receive it.
        if let Out::Lookup(target) = attempt.item {
            if let Some(cause) = attempt.ended {
                return self.give_up(attempt, cause, now);
            }
            if let Some(missed) = self.misses.cached(&target, now) {
                self.counts
                    .lease(crate::driver::metrics::LeaseEvent::CachedMiss, 1);
                let end = crate::events::LookupEnd::Cached(missed);
                self.lookup_ended(&attempt, Tally::default(), end, now);
                return self.give_up(attempt, Unreached::Recently(missed), now);
            }
            return self.start(pool, dir, env, attempt, target);
        }
        match self.prepare(pool, dir, env, &mut attempt) {
            Ok(packet) => Ok(Some(packet)),
            Err(Error::Open(cause)) => self.give_up(attempt, cause, now),
            Err(error) => {
                self.retries.push_back((now + RETRY, attempt));
                // A retryable attempt owns its timer. Reporting that error
                // to the driver would also stall every other stream.
                match error {
                    Error::Busy | Error::Unreachable => Ok(None),
                    _ => Err(error),
                }
            }
        }
    }

    fn give_up(
        &mut self,
        attempt: Attempt,
        cause: Unreached,
        now: Instant,
    ) -> Result<Option<Outgoing>> {
        let Out::Lookup(peer) = attempt.item else {
            unreachable!("only a lookup gives up")
        };
        match self
            .port
            .input
            .try_send(Input::Lookup(peer, Err(Error::Open(cause))))
        {
            Ok(()) => self
                .counts
                .lease(crate::driver::metrics::LeaseEvent::LookupFailed, 1),
            Err(mpsc::error::TrySendError::Full(_)) => {
                let mut attempt = attempt;
                attempt.ended = Some(cause);
                self.retries.push_back((now + RETRY, attempt));
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return Err(Error::Down),
        }
        Ok(None)
    }

    /// Dispatch only after the tunnel endpoint has authenticated and
    /// reassembled a message and supplied the actual owner and inbound id.
    #[cfg(test)]
    pub fn receive(
        &mut self,
        env: &impl Env,
        owner: Owner,
        id: TunnelId,
        msg: Message<'_>,
    ) -> Result<()> {
        self.receive_packet(env, owner, id, msg, None, None)
            .map_err(Error::from)
    }

    pub(crate) fn receive_packet(
        &mut self,
        env: &impl Env,
        owner: Owner,
        id: TunnelId,
        msg: Message<'_>,
        incoming: Option<Incoming<'_>>,
        backlog: Option<&mut Backlog>,
    ) -> std::result::Result<(), Dropped> {
        let result = self.receive_one(env, owner, id, msg, incoming, backlog);
        self.events.flush(env);
        result
    }

    fn receive_one(
        &mut self,
        env: &impl Env,
        owner: Owner,
        id: TunnelId,
        msg: Message<'_>,
        incoming: Option<Incoming<'_>>,
        backlog: Option<&mut Backlog>,
    ) -> std::result::Result<(), Dropped> {
        self.route.check().because(Discard::Stopped)?;
        if self.owner() != owner {
            return Err(Dropped::new(Discard::NotForUs));
        }
        if !(self.inbound.contains(&id)
            || (msg.kind == MessageType::Garlic
                && self
                    .draining
                    .iter()
                    .any(|&(old, end)| old == id && env.now() < end)))
        {
            return Err(Dropped::new(Discard::EndedTunnel));
        }
        if !self.inbound.contains(&id) {
            self.counts
                .drained(msg.payload.len() + Header::Standard.size());
        }
        let now = seconds(env).because(Discard::Stopped)?;
        if expired(msg.expiration_ms, u64::from(now) * 1000) {
            return Err(Dropped::new(Discard::Expired));
        }
        if msg.kind == MessageType::DeliveryStatus {
            let published = self.published.as_ref().because(Discard::Reply)?;
            if published.until <= env.now()
                || msg.payload.len() != 12
                || !published.tokens.iter().any(|(token, path)| {
                    id == *path && msg.payload.starts_with(&token.to_be_bytes())
                })
            {
                return Err(Dropped::new(Discard::Reply));
            }
            let publication = self.published.take().unwrap();
            self.acknowledged = true;
            if let Out::Store(revision, Some(record)) = publication.attempt.item {
                self.events.emit(lease_event(LeaseSet::Confirmed {
                    ms: millis(env.now().saturating_duration_since(publication.sent)),
                }));
                self.verify = Some(Verify {
                    revision,
                    sent: publication.sent,
                    record,
                    stored: publication.attempt.tried,
                    unanswered: Vec::new(),
                    at: env.now() + VERIFY_AFTER + publication.jitter,
                    query: None,
                });
            }
            self.counts
                .lease(crate::driver::metrics::LeaseEvent::PublishConfirmed, 1);
            self.counts
                .directory
                .received(msg.payload.len() + Header::Standard.size());
            return Ok(());
        }
        if msg.kind != MessageType::Garlic {
            return Err(Dropped::new(Discard::Unexpected));
        }
        let tag: [u8; 8] = msg
            .payload
            .get(4..12)
            .because(Discard::Malformed)?
            .try_into()
            .unwrap();
        if self
            .verify
            .as_ref()
            .and_then(|v| v.query.as_ref())
            .is_some_and(|q| q.tag == tag)
        {
            return self
                .verify_reply(env, id, tag, msg, now)
                .because(Discard::Reply);
        }
        if self.resolver.claims(&tag) {
            self.resolver
                .receive(
                    (&self.workers, &self.budget),
                    (self.port.owner, self.route.generation, id),
                    tag,
                    msg,
                    env.now(),
                    u64::from(now) * 1000,
                )
                .because(Discard::Reply)?;
            self.counts
                .directory
                .received(msg.payload.len() + Header::Standard.size());
            return Ok(());
        }
        if let Some(query) = self.lookups.get(&tag) {
            if id != query.inbound {
                return Err(Dropped::new(Discard::Reply));
            }
            let key = query.key.as_deref().because(Discard::Reply)?;
            let decoded = lease::open_reply(&msg, key, &tag, now)
                .map_err(Error::from)
                .because(Discard::Reply)?;
            let inner = Message::parse(Header::Standard, &decoded, 9216)
                .map_err(|_| Dropped::new(Discard::Reply))?;
            if !inner.payload.starts_with(query.target.as_bytes()) {
                return Err(Dropped::new(Discard::Reply));
            }
            match inner.kind {
                MessageType::DatabaseSearchReply => {
                    let n = usize::from(*inner.payload.get(32).because(Discard::Reply)?);
                    if inner.payload.len() != 65 + n * 32
                        || !inner.payload.ends_with(query.router.as_bytes())
                    {
                        return Err(Dropped::new(Discard::Reply));
                    }
                    let hints: Vec<_> = inner.payload[33..33 + n * 32]
                        .as_chunks::<32>()
                        .0
                        .iter()
                        .take(8)
                        .map(|h| RouterHash::new(*h))
                        .collect();
                    self.counts
                        .lease(crate::driver::metrics::LeaseEvent::NotFound, 1);
                    let target = query.target;
                    self.batches
                        .get_mut(&target)
                        .unwrap()
                        .attempt
                        .answers
                        .not_found = true;
                    self.negative(tag, &hints, env.now());
                }
                MessageType::DatabaseStore => {
                    let record = inner.payload.get(37..).because(Discard::Reply)?;
                    if record.len() > lease::MAX_BYTES || inner.payload[33..37] != [0; 4] {
                        return Err(Dropped::new(Discard::Reply));
                    }
                    // A lease set this router cannot use answers the lookup:
                    // the floodfills hold it, and the others hold the same.
                    let kind = inner.payload[32] & 15;
                    if kind != 3 {
                        self.refused(
                            tag,
                            Some(Refusal::Format(super::LeaseSetType::of(kind))),
                            env.now(),
                        );
                        self.counts
                            .directory
                            .received(msg.payload.len() + Header::Standard.size());
                        return Ok(());
                    }
                    self.resolver
                        .validate(
                            (
                                &self.workers,
                                self.route.generation,
                                &self.budget,
                                &self.port.input,
                            ),
                            query,
                            tag,
                            record,
                            now,
                        )
                        .because(Discard::Reply)?;
                    self.lookups.get_mut(&tag).unwrap().key = None;
                    self.answered(tag, env.now());
                }
                _ => return Err(Dropped::new(Discard::Reply)),
            }
            self.counts
                .directory
                .received(msg.payload.len() + Header::Standard.size());
            return Ok(());
        }
        // The query is over: no session holds its tag, so the pump, which
        // would take it for garlic it cannot read, is not given it.
        if self.spent.holds(&tag) {
            return Err(Dropped::new(Discard::LateAnswer));
        }
        let (wire, charge) = if let Some(raw) = incoming {
            raw.retain(&self.budget)
                .map_err(|_| Dropped::new(Discard::Busy))?
        } else {
            let charge = self
                .budget
                .charge(Class::Reassembly, msg.payload.len() + 16)
                .map_err(|_| Dropped::new(Discard::Busy))?;
            let wire = crate::tunnels::Standard::encode(msg)
                .map_err(|_| Dropped::new(Discard::Malformed))?;
            (wire, charge)
        };
        let input = Input::Packet(wire, charge);
        let sender = &self.port.input;
        if let Some(queue) = backlog {
            if !queue.is_empty() {
                queue
                    .push(&self.budget, sender, input)
                    .because(Discard::Busy)?;
            } else {
                match sender.try_send(input) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(input)) => queue
                        .push(&self.budget, sender, input)
                        .because(Discard::Busy)?,
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        return Err(Dropped::of(Error::Down, Discard::Stopped));
                    }
                }
            }
        } else {
            sender
                .try_send(input)
                .map_err(admission)
                .because(Discard::Busy)?;
        }
        Ok(())
    }
}
