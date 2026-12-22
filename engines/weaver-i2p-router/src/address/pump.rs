// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Each destination is polled by the router. The driver exchanges signed
//! records and encrypted messages with it. No byte streams cross between
//! destinations. A closed driver or generation change drops all streams.

use super::{
    datagrams::{self, Outgoing, Ports},
    records::{Keys, Validated},
    sessions::{Crypto, Delivery, OPENING_RESEND},
    *,
};
use crate::{
    Env,
    budget::{Room, Shrink, Storage, ordered_bytes, table_bytes},
    events::{DatagramLoss, DialEnd},
    streaming::{Dispatch, Outbound, Remote, Streams},
    tunnels::TunnelId,
    worker::Workers,
};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use weaver_i2p_proto::{
    lease::Lease,
    session::{Caller, Origin},
    streaming::Local,
};

#[cfg(test)]
mod tests;

pub(super) enum Out {
    Lookup(DestHash),
    Store(u64, Option<Bytes>),
    Packet(Delivery, Charge),
}

pub(super) enum Input {
    Lookup(DestHash, Result<Box<Validated>>),
    Packet(crate::tunnels::Standard, Charge),
}

// The transport must install paths even while a full output queue
// prevents the pump from reading packets. Only the latest set matters.
#[derive(Clone)]
enum LeaseState {
    Idle,
    Renew(u64, Vec<Lease>),
}

// A pressure update can hide a path without changing its authenticated
// grant. Publish both together so the first packet observes the limit.
#[derive(Clone, Default)]
pub(super) struct Offer {
    pub attached: Arc<[TunnelId]>,
    pub ids: Vec<TunnelId>,
    pub grants: Vec<(TunnelId, u64)>,
}

pub(super) struct Port {
    pub owner: DestHash,
    // The driver can still own queued output after the pump has exited.
    _charge: Arc<Charge>,
    pub outbound: watch::Sender<Arc<Offer>>,
    received_cells: Arc<AtomicU64>,
    leases: watch::Sender<LeaseState>,
    revision: u64,
    pub input: mpsc::Sender<Input>,
    pub out: mpsc::Receiver<Out>,
    #[cfg(any(test, feature = "test-support"))]
    pub listening: watch::Receiver<bool>,
}

impl Port {
    pub(super) fn received_bytes(&self) -> u64 {
        self.received_cells.load(Relaxed).saturating_mul(1024)
    }

    pub(super) fn renew(&mut self, leases: Vec<Lease>) -> Result<()> {
        let revision = self.revision.checked_add(1).ok_or(Error::Down)?;
        self.leases
            .send(LeaseState::Renew(revision, leases))
            .map_err(|_| Error::Down)?;
        self.revision = revision;
        Ok(())
    }

    pub(super) fn revision(&self) -> u64 {
        self.revision
    }
}

type Segment = (Outbound, Option<Dispatch>);

/// One block of the listener's channel, charged to Streams.
pub(crate) const HANDED_BLOCK: usize = mailbox_block::<(DestHash, Opened)>();
// The emptied blocks a tokio channel keeps past its tail for reuse; it
// frees the rest.
const SPARE_BLOCKS: usize = 3;

/// The listener the pump hands accepted streams to.
struct Handoff {
    tx: mpsc::UnboundedSender<(DestHash, Opened)>,
    handed: Arc<Handed>,
    /// The blocks the channel may hold, `HANDED_BLOCK` each in `charge`.
    blocks: usize,
    charge: crate::budget::Storage,
    /// Set when a stream's place was refused: rings the pump when Streams
    /// bytes return.
    refused: Option<crate::budget::Released>,
}

/// Accepted streams waiting for the listener.
trait Backlog {
    fn waiting(&self) -> bool;
    fn take(&mut self) -> Option<(DestHash, Opened)>;
}

impl Backlog for Streams {
    fn waiting(&self) -> bool {
        self.awaiting_accept()
    }

    fn take(&mut self) -> Option<(DestHash, Opened)> {
        self.accept()
    }
}

impl Handoff {
    /// Charges the block the channel is made with.
    fn new(
        tx: mpsc::UnboundedSender<(DestHash, Opened)>,
        handed: Arc<Handed>,
        budget: &Budget,
    ) -> std::result::Result<Self, crate::budget::Error> {
        let mut out = Self {
            tx,
            handed,
            blocks: 0,
            charge: Default::default(),
            refused: None,
        };
        out.settle(budget, 0)?;
        Ok(out)
    }

    // The blocks the channel may hold with `out` streams in it: the ones
    // they span, at most one more than they fill, and the emptied ones it
    // held before, kept up to `SPARE_BLOCKS` past its tail.
    fn blocks(&self, out: usize) -> usize {
        let span = 1 + out.div_ceil(MAILBOX_SLOTS);
        self.blocks.max(span).min(span + SPARE_BLOCKS)
    }

    fn settle(
        &mut self,
        budget: &Budget,
        out: usize,
    ) -> std::result::Result<(), crate::budget::Error> {
        let blocks = self.blocks(out);
        self.charge
            .settle(budget, Class::Streams, blocks * HANDED_BLOCK)?;
        self.blocks = blocks;
        Ok(())
    }

    /// Hands waiting streams over while fewer than `share` are out and each
    /// one's place is charged, then gives back what the listener took.
    fn run(&mut self, budget: &Budget, share: usize, backlog: &mut impl Backlog) {
        self.refused = None;
        while backlog.waiting() && self.handed.may_hand(share) {
            let out = self.handed.count() + 1;
            if self.settle(budget, out).is_err() {
                // A release before the wait is made is found by the retry.
                let released = budget.released(Class::Streams);
                if self.settle(budget, out).is_err() {
                    self.refused = Some(released);
                    break;
                }
            }
            let Some(peer) = backlog.take() else {
                break;
            };
            self.handed.hand();
            if self.tx.send(peer).is_err() {
                self.handed.taken();
                break;
            }
        }
        // No more blocks than the last charge: never refused.
        let _ = self.settle(budget, self.handed.count());
        // The listener rings when its takes reach the count that frees a
        // block; one that got there first is settled here.
        loop {
            let at = self.give_back_at();
            self.handed.give_back_at(at);
            match at {
                Some(at) if self.handed.count() <= at => {
                    let _ = self.settle(budget, self.handed.count());
                }
                _ => break,
            }
        }
    }

    // The most streams out at which fewer blocks are charged: emptied ones
    // past `SPARE_BLOCKS`, which the channel frees.
    fn give_back_at(&self) -> Option<usize> {
        let keep = 1 + SPARE_BLOCKS;
        (self.blocks > keep).then(|| MAILBOX_SLOTS * (self.blocks - keep - 1))
    }
}
type Segments = std::vec::IntoIter<Segment>;
const CRYPTO_SCRATCH: usize = crate::budget::WORKER_SCRATCH;
// What starting an address holds on its worker beyond what the session
// and stream tables charge: its new destination, built and then copied.
const START_SCRATCH: usize = 2 * weaver_i2p_proto::lease::DESTINATION_BYTES;
// What the pump holds from its start: the blocks of both mailboxes and the
// empty offer. A sealed packet waiting for Links, the offers the transport
// publishes and the driver's per-hop FIFO slots are charged as they are
// held. Wire bytes have their own charges.
pub(super) const PUMP_BYTES: usize = MAILBOX_BLOCKS
    * (mailbox_block::<Input>() + mailbox_block::<Out>())
    + 2 * size_of::<usize>()
    + size_of::<Offer>();

// The slots in one block of a tokio mailbox.
const MAILBOX_SLOTS: usize = if usize::BITS == 64 { 32 } else { 16 };

// The blocks a mailbox of `PENDING` places holds once it has wrapped:
// tokio makes the first with the channel and the second at the 33rd
// message, and reuses both from then on. Both are charged from the start:
// no sender or receiver sees when the second is made.
pub(super) const MAILBOX_BLOCKS: usize = 1 + PENDING.div_ceil(MAILBOX_SLOTS);

// One block of a tokio mailbox: its header and its slots.
pub(super) const fn mailbox_block<T>() -> usize {
    4 * size_of::<usize>() + MAILBOX_SLOTS * size_of::<T>()
}

/// What a published offer holds: the shared offer, its attached list,
/// its ids and its grants.
pub(super) const fn offer_bytes(ids: usize, grants: usize) -> usize {
    4 * size_of::<usize>()
        + size_of::<Offer>()
        + 2 * ids * size_of::<TunnelId>()
        + grants * size_of::<(TunnelId, u64)>()
}

struct Sealed {
    ready: Vec<Out>,
    blocked: Option<Delivery>,
    tail: Segments,
}

#[derive(Default)]
struct Refresh {
    reply: bool,
    items: Vec<Outbound>,
    datagrams: Vec<Outgoing>,
}

/// Traffic for a peer whose opening is unanswered, oldest first.
#[derive(Default)]
struct Held {
    items: VecDeque<Waiting>,
    datagrams: VecDeque<(Outgoing, Charge)>,
}

struct Waiting {
    // Past this second it is dropped: a stream has sent its packet again.
    until: u32,
    item: Outbound,
    _charge: Charge,
}

// What one held packet or datagram holds beyond its payload: its place, with
// a queue's growth, and its peer's entry with the table's.
const HELD_BYTES: usize = 2
    * (size_of::<Waiting>() + size_of::<(Outgoing, Charge)>() + size_of::<(DestHash, Held)>())
    + 32;

/// What one pending dial holds: its row, deadline and wait entries, the
/// caller's two answer channels and its watch in the closed set.
pub(crate) const DIAL_BYTES: usize = (size_of::<u64>() + size_of::<Dial>()) * 8 / 7
    + size_of::<(Instant, u64)>()
    + 24
    + size_of::<u64>()
    + 2 * 64
    + size_of::<Result<Opened>>()
    + 128;

// A destination being looked up: the dials and the deferred traffic that
// wait for its lease set, and whether its lookup has gone out. An entry
// whose lookup has not gone out holds at least one live dial and its turn.
#[derive(Default)]
struct Looking {
    dials: BTreeSet<u64>,
    refresh: Option<Refresh>,
    sent: bool,
    turn: Option<(Caller, u64)>,
}

/// Destinations waiting for a free lookup, served round robin across the
/// callers that asked for them, each caller's in arrival order. A turn is
/// keyed by the dial that queued it, so it leaves when that destination's
/// last dial ends. Push, pop and remove are O(log n).
#[derive(Default)]
struct Turns {
    // Each caller's peers by the id of the dial that queued them, which is
    // the order they were asked for. A caller has an entry, possibly
    // emptied by removals, exactly while it is in `order`.
    queues: HashMap<Caller, BTreeMap<u64, DestHash>>,
    // Callers with an entry, in the order they take their next turn.
    order: VecDeque<Caller>,
    room: Room,
    queued: usize,
}

impl Turns {
    fn push(&mut self, caller: Caller, key: u64, peer: DestHash) {
        let queue = match self.queues.entry(caller) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                self.order.push_back(caller);
                entry.insert(BTreeMap::new())
            }
        };
        queue.insert(key, peer);
        self.queued += 1;
        self.room.grown(&self.queues);
    }

    /// The next caller's oldest peer, so each caller with lookups waiting
    /// takes one turn in the window before any takes a second.
    fn pop(&mut self) -> Option<DestHash> {
        while let Some(caller) = self.order.pop_front() {
            let queue = self.queues.get_mut(&caller)?;
            let Some((_, peer)) = queue.pop_first() else {
                self.queues.remove(&caller);
                self.shrink();
                continue;
            };
            self.queued -= 1;
            if queue.is_empty() {
                self.queues.remove(&caller);
                self.shrink();
            } else {
                self.order.push_back(caller);
            }
            return Some(peer);
        }
        None
    }

    // Takes back the turn `key` of `caller`; its caller keeps its place in
    // the order, and an emptied queue goes at its next turn.
    fn remove(&mut self, (caller, key): (Caller, u64)) {
        if let Some(queue) = self.queues.get_mut(&caller)
            && queue.remove(&key).is_some()
        {
            self.queued -= 1;
        }
    }

    // Heap bytes held, with room for one more caller and turn when `adds`.
    fn bytes(&self, adds: bool) -> usize {
        let (room, order) = if adds {
            let order = self.order.capacity();
            let grown = if self.order.len() < order {
                order
            } else {
                (order * 2).max(4)
            };
            (self.room.after_insert(&self.queues), grown)
        } else {
            (self.room.held(), self.order.capacity())
        };
        let queues = self.queues.len() + usize::from(adds);
        table_bytes::<(Caller, BTreeMap<u64, DestHash>)>(room)
            + queues * ordered_bytes::<(u64, DestHash)>(1)
            + ordered_bytes::<(u64, DestHash)>(self.queued + usize::from(adds))
            + order * size_of::<Caller>()
    }

    // Tables give memory back once at most a quarter of them is in use.
    fn shrink(&mut self) {
        self.room.shrink(&mut self.queues);
        if self.order.is_empty() || self.order.capacity() > 4 * self.order.len().max(4) {
            self.order.shrink_to(self.order.len() * 2);
        }
    }
}

// Resolves with the dial's id once its caller has gone.
struct Gone {
    id: u64,
    caller: oneshot::Receiver<()>,
}

impl Future for Gone {
    type Output = u64;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u64> {
        let id = self.id;
        Pin::new(&mut self.caller).poll(cx).map(|_| id)
    }
}

pub(super) struct Pump<E> {
    route: Route,
    counts: Arc<crate::driver::metrics::AddressBytes>,
    received_cells: Arc<AtomicU64>,
    workers: Arc<Workers>,
    env: Option<E>,
    // Transfer ownership on each worker handoff without copying the
    // session indices and key material through the job and reply queues.
    crypto: Option<Box<Crypto>>,
    streams: Streams,
    ports: Ports,
    // Signs Datagram2 sends. Streams keep their own.
    signer: Arc<Local>,
    #[cfg(any(test, feature = "test-support"))]
    loopback: bool,
    outbound: watch::Receiver<Arc<Offer>>,
    attached: Arc<[TunnelId]>,
    endpoint: Endpoint,
    incoming: Option<Handoff>,
    listening: watch::Sender<bool>,
    // Every limit below is read from the address's share when work is
    // admitted, so a share that shrinks only refuses new work.
    budget: Budget,
    // Pending dials by id, each in the deadline order until answered.
    dials: HashMap<u64, Dial>,
    next_dial: u64,
    deadlines: BTreeSet<(Instant, u64)>,
    // Dials whose callers may leave; each fires once.
    gone: FuturesUnordered<Gone>,
    by_stream: HashMap<u32, u64>,
    looking: HashMap<DestHash, Looking>,
    turns: Turns,
    // The room `looking` holds, the dials its entries hold, and the Control
    // bytes held for both tables and the turns.
    looking_room: Room,
    looking_dials: usize,
    lookup_tables: Storage,
    lookups: usize,
    // Packets and datagrams waiting for a lease set or a session.
    deferred: usize,
    deferred_datagrams: usize,
    held: HashMap<DestHash, Held>,
    leases: watch::Receiver<LeaseState>,
    renewal: Option<Instant>,
    reply: Option<oneshot::Sender<Result<Bytes>>>,
    output: mpsc::Sender<Out>,
    input: mpsc::Receiver<Input>,
    buffered: VecDeque<Input>,
    _charge: Arc<Charge>,
}

struct Dial {
    peer: DestHash,
    until: Instant,
    port: u16,
    // What the SYN carries.
    first: Bytes,
    reply: oneshot::Sender<Result<Opened>>,
    // The open stream, once its SYN is out.
    stream: Option<(u32, Opened)>,
    _charge: Charge,
}

fn seconds(env: &impl Env) -> Result<u32> {
    env.wall_seconds().ok_or(Error::Down)
}

#[cfg(test)]
use std::time::UNIX_EPOCH;

async fn timer(deadline: Option<Instant>, now: Instant) {
    match deadline {
        Some(at) => tokio::time::sleep(at.saturating_duration_since(now)).await,
        None => std::future::pending().await,
    }
}

impl<E: Env + Sync> Pump<E> {
    pub(super) async fn start(
        open: Open,
        mut env: E,
        handle: &RouterHandle,
        workers: Arc<Workers>,
        counts: Arc<crate::driver::metrics::AddressBytes>,
    ) -> Result<(Self, Port)> {
        handle.route.check()?;
        let generation = handle.route.generation;
        let budget = handle.budget.clone();
        let Ok(charge) = budget.charge(Class::Control, PUMP_BYTES) else {
            let _ = open.reply.send(Err(Error::Busy));
            return Err(Error::Busy);
        };
        let work = workers.clone();
        let mut owner = open.endpoint.owner.clone();
        let job = workers.run_wait(generation, START_SCRATCH, move || {
            // The address claims its share before the stream table is
            // sized from it.
            let crypto = Crypto::new(Keys::generate(&mut env)?, budget.clone())?;
            let keys = &crypto.keys;
            let streams = Streams::new(
                keys.destination.clone(),
                keys.signing.clone(),
                budget.clone(),
                work,
                generation,
            )
            .map_err(|_| Error::Busy)?;
            let signer =
                Local::new(keys.destination.clone(), &keys.signing).map_err(|_| Error::Busy)?;
            Ok::<_, Error>((env, crypto, streams, signer))
        });
        let result = tokio::select! {
            _=owner.changed()=>return Err(Error::Unreachable),
            result=job=>result.map_err(|_| Error::Down)?.value,
        };
        let (env, crypto, mut streams, signer) = match result {
            Ok(ready) => ready,
            Err(error) => {
                let _ = open.reply.send(Err(error));
                return Err(error);
            }
        };
        streams.count_into(counts.clone());
        handle.route.check()?;
        let (input, rx) = mpsc::channel(PENDING);
        let (output, out) = mpsc::channel(PENDING);
        let (leases, updates) = watch::channel(LeaseState::Idle);
        let (paths, outbound) = watch::channel(Arc::new(Offer::default()));
        let received_cells = Arc::new(AtomicU64::new(0));
        let (listening, _status) = watch::channel(false);
        let owner = crypto.keys.hash;
        let charge = Arc::new(charge);
        Ok((
            Self {
                route: handle.route.clone(),
                counts,
                received_cells: received_cells.clone(),
                workers,
                env: Some(env),
                crypto: Some(Box::new(crypto)),
                streams,
                ports: Ports::default(),
                signer: Arc::new(signer),
                #[cfg(any(test, feature = "test-support"))]
                loopback: false,
                outbound,
                attached: Arc::default(),
                endpoint: open.endpoint,
                incoming: None,
                listening,
                budget: handle.budget.clone(),
                dials: HashMap::new(),
                next_dial: 0,
                deadlines: BTreeSet::new(),
                gone: FuturesUnordered::new(),
                by_stream: HashMap::new(),
                looking: HashMap::new(),
                turns: Turns::default(),
                looking_room: Room::default(),
                looking_dials: 0,
                lookup_tables: Storage::default(),
                lookups: 0,
                deferred: 0,
                deferred_datagrams: 0,
                held: HashMap::new(),
                leases: updates,
                renewal: None,
                reply: Some(open.reply),
                output,
                input: rx,
                buffered: VecDeque::new(),
                _charge: charge.clone(),
            },
            Port {
                owner,
                _charge: charge,
                outbound: paths,
                received_cells,
                leases,
                revision: 0,
                input,
                out,
                #[cfg(any(test, feature = "test-support"))]
                listening: _status,
            },
        ))
    }

    async fn work<T: Send + 'static>(
        &mut self,
        job: impl FnOnce(&mut Crypto, &mut E, u32) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut env = self.env.take().ok_or(Error::Down)?;
        let mut crypto = self.crypto.take().ok_or(Error::Down)?;
        let done = self
            .workers
            .run_wait(self.route.generation, CRYPTO_SCRATCH, move || {
                // A lease may expire while waiting for a worker.
                let result = seconds(&env).and_then(|now| job(&mut crypto, &mut env, now));
                crypto.events.flush(&env);
                (env, crypto, result)
            })
            .await
            .map_err(|_| Error::Down)?;
        self.route.check()?;
        let (env, crypto, result) = done.value;
        self.env = Some(env);
        self.crypto = Some(crypto);
        result
    }

    // Send the SYN of dial `id` to `destination`.
    fn dial(&mut self, destination: Bytes, id: u64) {
        let Some(dial) = self.dials.get_mut(&id) else {
            return;
        };
        if dial.reply.is_closed() {
            self.end(id);
            return;
        }
        match self.streams.open_with(
            self.env.as_mut().unwrap(),
            destination,
            0,
            dial.port,
            dial.first.clone(),
        ) {
            Ok((stream, opened)) => {
                dial.stream = Some((stream, opened));
                self.by_stream.insert(stream, id);
            }
            Err(_) => self.answer(id, DialEnd::Refused, Err(Error::Busy)),
        }
    }

    // Take dial `id` out of every index. Its stream, if any, is the
    // caller's to keep or to reset.
    fn take(&mut self, id: u64) -> Option<Dial> {
        let dial = self.dials.remove(&id)?;
        self.deadlines.remove(&(dial.until, id));
        if let Some(crypto) = self.crypto.as_mut() {
            crypto.release(dial.peer);
        }
        if let Some((stream, _)) = &dial.stream {
            self.by_stream.remove(stream);
        }
        self.stop_waiting(dial.peer, id);
        Some(dial)
    }

    // Takes dial `id` out of its destination's wait. A lookup not yet sent
    // goes with its last dial, turn and all; one already out stays for its
    // answer.
    fn stop_waiting(&mut self, peer: DestHash, id: u64) {
        let Some(looking) = self.looking.get_mut(&peer) else {
            return;
        };
        if !looking.dials.remove(&id) {
            return;
        }
        self.looking_dials -= 1;
        if looking.dials.is_empty() && !looking.sent {
            if let Some(turn) = looking.turn {
                self.turns.remove(turn);
            }
            self.looking.remove(&peer);
        }
        self.give_back_lookups();
    }

    // Heap bytes the waiting lookups hold: the destination table at its
    // room, each destination's dial set, and the turns. With `adding`, room
    // for `peer`'s entry when it is new, and for one more dial on it, which
    // queues a turn on a new entry.
    fn lookup_bytes(&self, adding: Option<(DestHash, bool)>) -> usize {
        let (new, dial) = adding.map_or((false, false), |(peer, dial)| {
            (!self.looking.contains_key(&peer), dial)
        });
        let room = if new {
            self.looking_room.after_insert(&self.looking)
        } else {
            self.looking_room.held()
        };
        let entries = self.looking.len() + usize::from(new);
        table_bytes::<(DestHash, Looking)>(room)
            + entries * ordered_bytes::<u64>(1)
            + ordered_bytes::<u64>(self.looking_dials + usize::from(dial))
            + self.turns.bytes(new && dial)
    }

    // Charges what `adding` adds before it is added.
    fn room_to_wait(&mut self, peer: DestHash, dial: bool) -> bool {
        let want = self.lookup_bytes(Some((peer, dial)));
        want <= self.lookup_tables.bytes()
            || self
                .lookup_tables
                .settle(&self.budget, Class::Control, want)
                .is_ok()
    }

    fn give_back_lookups(&mut self) {
        self.looking_room.shrink(&mut self.looking);
        let want = self.lookup_bytes(None);
        if want < self.lookup_tables.bytes() {
            let _ = self
                .lookup_tables
                .settle(&self.budget, Class::Control, want);
        }
    }

    fn answer(&mut self, id: u64, end: DialEnd, result: Result<Opened>) {
        if let Some(dial) = self.take(id) {
            self.streams.dialled(end);
            let _ = dial.reply.send(result);
        }
    }

    // Free dial `id` without an answer, resetting a stream whose SYN went
    // out, rather than wait for DIAL_TIMEOUT.
    fn end(&mut self, id: u64) {
        let Some(dial) = self.take(id) else {
            return;
        };
        self.streams.dialled(DialEnd::Left);
        if let Some((stream, _)) = dial.stream {
            self.streams.abandon(stream);
        }
    }

    fn wake(&self) -> Option<Instant> {
        self.deadlines.first().map(|&(at, _)| at)
    }

    // Answer every dial whose deadline has passed, in deadline order.
    fn expire_dials(&mut self, now: Instant) {
        while let Some(&(at, id)) = self.deadlines.first()
            && at <= now
        {
            let Some(dial) = self.take(id) else {
                continue;
            };
            let (end, cause) = match dial.stream {
                Some((stream, _)) => {
                    self.streams.abandon(stream);
                    (DialEnd::Unanswered, Unreached::Unanswered)
                }
                None => (DialEnd::NoReply, Unreached::NoReply),
            };
            self.streams.dialled(end);
            let _ = dial.reply.send(Err(Error::Open(cause)));
        }
    }

    fn poll_gone(gone: &mut FuturesUnordered<Gone>, cx: &mut Context<'_>) -> Poll<u64> {
        match gone.poll_next_unpin(cx) {
            Poll::Ready(Some(id)) => Poll::Ready(id),
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }

    // Send queued lookups while the window has room.
    async fn send_lookups(&mut self) -> Result<()> {
        while self.lookups < self.budget.lookups_per_address()
            && let Some(peer) = self.turns.pop()
        {
            let Some(looking) = self.looking.get_mut(&peer).filter(|l| !l.sent) else {
                continue;
            };
            looking.turn = None;
            looking.sent = true;
            self.lookups += 1;
            self.output
                .send(Out::Lookup(peer))
                .await
                .map_err(|_| Error::Down)?;
        }
        self.give_back_lookups();
        Ok(())
    }

    fn finish(&mut self) {
        // A peer's sessions are pinned while it has a live stream. The
        // changes wait in the streams while a worker holds the sessions.
        if let Some(crypto) = self.crypto.as_mut() {
            while let Some((peer, liveness)) = self.streams.peer_changes() {
                match liveness {
                    crate::streaming::Liveness::First => crypto.pin(peer),
                    crate::streaming::Liveness::Last => crypto.unpin(peer),
                }
            }
        }
        while let Some(id) = self.streams.completed() {
            if let Some(dial) = self.by_stream.get(&id).copied().and_then(|d| self.take(d))
                && let Some((_, stream)) = dial.stream
            {
                if !self.streams.is_established(id).unwrap_or(false) {
                    self.streams.dialled(DialEnd::Unanswered);
                    let _ = dial.reply.send(Err(Error::Open(Unreached::Unanswered)));
                } else if let Err(Ok(stream)) = dial.reply.send(Ok(stream)) {
                    // The caller left before the answer: never keep the
                    // peer's stream open with no reader.
                    self.streams.dialled(DialEnd::Left);
                    drop(stream);
                    self.streams.abandon(id);
                } else {
                    self.streams.dialled(DialEnd::Opened);
                }
            }
        }
        if let Some(out) = &mut self.incoming {
            // Half the live share, read at each turn: a share that shrinks
            // hands fewer over and takes back none.
            let share = self.streams.limit().div_ceil(2);
            out.run(&self.budget, share, &mut self.streams);
        }
    }

    fn close_listener(&mut self) {
        self.streams.close_listener();
        self.incoming = None;
        self.listening.send_replace(false);
    }

    async fn command(&mut self, cmd: Command, now: u32) -> Result<()> {
        match cmd {
            Command::Listen {
                incoming,
                handed,
                reply,
            } => {
                if self.incoming.as_ref().is_some_and(|out| out.tx.is_closed()) {
                    self.close_listener()
                }
                // The channel's first block is charged before the streams
                // listen, so a refused charge leaves no listener behind.
                let result = Handoff::new(incoming, handed, &self.budget)
                    .map_err(|_| Error::Busy)
                    .and_then(|out| {
                        self.streams
                            .listen(0)
                            .map(|()| out)
                            .map_err(|_| Error::Listener(ListenerCause::ListenFailed))
                    });
                match result {
                    Ok(out) => {
                        self.incoming = Some(out);
                        self.listening.send_replace(true);
                        let _ = reply.send(Ok(self.streams.ready()));
                    }
                    Err(error) => {
                        let _ = reply.send(Err(error));
                    }
                }
            }
            Command::Connect {
                peer,
                port,
                caller,
                first,
                reply,
                gone,
            } => {
                if reply.is_closed() {
                    return Ok(());
                }
                // A full table refuses new dials; the pending ones go on.
                let charge = (self.dials.len() < self.budget.dials_per_address())
                    .then(|| self.budget.charge(Class::Control, DIAL_BYTES).ok())
                    .flatten();
                let Some(charge) = charge else {
                    self.streams.dialled(DialEnd::Full);
                    let _ = reply.send(Err(Error::Busy));
                    return Ok(());
                };
                // The peer's sessions are promised room to grow while the
                // dial and its stream live; with none left, it is refused.
                if let Err(error) = self.crypto.as_mut().unwrap().promise(peer) {
                    self.streams.dialled(DialEnd::Sessions);
                    let _ = reply.send(Err(error));
                    return Ok(());
                }
                let until = self.env.as_ref().unwrap().now() + DIAL_TIMEOUT;
                let id = self.next_dial;
                self.next_dial += 1;
                self.dials.insert(
                    id,
                    Dial {
                        peer,
                        port,
                        first,
                        reply,
                        until,
                        stream: None,
                        _charge: charge,
                    },
                );
                self.deadlines.insert((until, id));
                self.gone.push(Gone { id, caller: gone });
                if let Some(record) = self.crypto.as_mut().unwrap().cache.get(peer, now) {
                    let dest = record.destination.clone();
                    self.crypto.as_mut().unwrap().cache.protect(peer);
                    self.dial(dest, id);
                } else {
                    // Charged first: a refused charge leaves the tables as
                    // they were.
                    if !self.room_to_wait(peer, true) {
                        self.answer(id, DialEnd::Full, Err(Error::Busy));
                        return Ok(());
                    }
                    let looking = self.looking.entry(peer).or_default();
                    if looking.dials.is_empty() && looking.refresh.is_none() {
                        self.turns.push(caller, id, peer);
                        looking.turn = Some((caller, id));
                    }
                    looking.dials.insert(id);
                    self.looking_dials += 1;
                    self.looking_room.grown(&self.looking);
                    self.send_lookups().await?;
                }
            }
            Command::BindDatagrams {
                port,
                takes,
                incoming,
                reply,
            } => {
                let crypto = self.crypto.as_mut().unwrap();
                let _ = reply.send(self.ports.bind(port, takes, incoming, &mut crypto.events));
            }
            Command::SendDatagram(item) => {
                let crypto = self.crypto.as_mut().unwrap();
                if self.ports.sends_from(item.from_port, &mut crypto.events) {
                    self.send_datagram(item).await?;
                } else {
                    self.ports.lost(DatagramLoss::Unbound);
                }
                self.report_datagrams();
            }
        }
        Ok(())
    }

    fn report_datagrams(&mut self) {
        let now = self.env.as_ref().unwrap().now();
        let crypto = self.crypto.as_mut().unwrap();
        self.ports.report(now, &mut crypto.events);
    }

    // Like an unpaced stream packet, a datagram to a destination without
    // a lease set waits for one lookup; it is never resent.
    async fn send_datagram(&mut self, item: Outgoing) -> Result<()> {
        let peer = item.peer;
        let now = seconds(self.env.as_ref().unwrap())?;
        if self.crypto.as_mut().unwrap().cache.get(peer, now).is_none() {
            if self.deferred_datagrams < self.budget.datagrams_per_address()
                && self.request_refresh(peer).await?
            {
                let looking = self.looking.get_mut(&peer).unwrap();
                looking.refresh.get_or_insert_default().datagrams.push(item);
                self.deferred_datagrams += 1;
            } else {
                self.ports.lost(DatagramLoss::Busy);
            }
            return Ok(());
        }
        if self.crypto.as_ref().unwrap().awaits_answer(&peer, now) {
            if self.deferred_datagrams < self.budget.datagrams_per_address()
                && let Ok(charge) = self.budget.charge(Class::Control, HELD_BYTES)
            {
                let held = self.held.entry(peer).or_default();
                held.datagrams.push_back((item, charge));
                self.deferred_datagrams += 1;
            } else {
                self.ports.lost(DatagramLoss::Busy);
            }
            return Ok(());
        }
        let signer = self.signer.clone();
        let result = self
            .work(move |crypto, env, now| {
                let data = item.seal(&signer).map_err(|_| Error::Settings)?;
                crypto.send_turn(env, peer, Some(&data), now, 0)
            })
            .await;
        match result {
            Ok(packet) => {
                self.ports.sent();
                self.enqueue(packet).await
            }
            Err(Error::Down) => Err(Error::Down),
            Err(_) => {
                self.ports.lost(DatagramLoss::Unreachable);
                Ok(())
            }
        }
    }

    // Holds a packet for `peer` until its opening is answered or another may
    // go. One past the bound is dropped as lost: its stream sends it again.
    fn hold(&mut self, peer: DestHash, item: Outbound, now: u32) {
        if self.deferred < self.budget.dials_per_address()
            && let Ok(charge) = self.budget.charge(Class::Control, HELD_BYTES)
        {
            let until = now.saturating_add(OPENING_RESEND);
            let held = self.held.entry(peer).or_default();
            held.items.push_back(Waiting {
                until,
                item,
                _charge: charge,
            });
            self.deferred += 1;
        }
    }

    // Sends what waited for each peer whose opening was answered. Where one
    // went unanswered, the first item held starts the next and the packets
    // left wait for that. Datagrams left are lost: none is resent, so none
    // waits past the opening it was held behind.
    async fn resume(&mut self) -> Result<()> {
        loop {
            let now = seconds(self.env.as_ref().unwrap())?;
            let Some(peer) = self.crypto.as_mut().unwrap().resumed(now) else {
                return Ok(());
            };
            self.streams.leases_changed(peer);
            self.release_held(peer).await?;
        }
    }

    async fn release_held(&mut self, peer: DestHash) -> Result<()> {
        let mut lost = false;
        loop {
            let now = seconds(self.env.as_ref().unwrap())?;
            let Some(held) = self.held.get_mut(&peer) else {
                break;
            };
            if self.crypto.as_ref().unwrap().awaits_answer(&peer, now) {
                for _ in held.datagrams.drain(..) {
                    self.deferred_datagrams -= 1;
                    self.ports.lost(DatagramLoss::Unreachable);
                    lost = true;
                }
                if held.items.is_empty() {
                    self.held.remove(&peer);
                    self.held.shrink();
                }
                break;
            }
            if let Some(Waiting { until, item, .. }) = held.items.pop_front() {
                self.deferred -= 1;
                if until >= now {
                    self.transmit(peer, Some(item)).await?;
                }
            } else if let Some((item, _charge)) = held.datagrams.pop_front() {
                self.deferred_datagrams -= 1;
                lost = true;
                self.send_datagram(item).await?;
            } else {
                self.held.remove(&peer);
                self.held.shrink();
            }
        }
        if lost {
            self.report_datagrams();
        }
        Ok(())
    }

    // The output batch can observe a new attachment before the idle
    // watch branch runs. Apply retirements before admitting any packet.
    fn observe_paths(&mut self, notified: bool) -> Arc<Offer> {
        let offer = self.outbound.borrow_and_update();
        if notified || offer.has_changed() {
            if !Arc::ptr_eq(&self.attached, &offer.attached) {
                self.streams.attached(&offer.attached);
                self.attached = offer.attached.clone();
            }
            self.streams.paths_changed();
        }
        offer.clone()
    }

    async fn next_stream(&mut self) -> Result<Option<Segment>> {
        let outbound = self.observe_paths(false);
        let crypto = self.crypto.as_ref().unwrap();
        let env = self.env.as_ref().unwrap();
        #[cfg(any(test, feature = "test-support"))]
        if self.loopback {
            return self
                .streams
                .output(env)
                .await
                .map(|item| item.map(|item| (item, None)))
                .map_err(|_| Error::Busy);
        }
        let now = seconds(env)?;
        self.streams
            .output_on(
                env,
                |n| self.counts.stream_resend(n),
                &outbound.ids,
                &outbound.grants,
                now,
                |peer| {
                    if crypto.awaits_answer(&peer, now) {
                        Remote::Opening
                    } else {
                        Remote::Leases(crypto.cache.leases(peer))
                    }
                },
            )
            .await
            .map_err(|_| Error::Busy)
    }

    // Traffic for `peer` may wait for its lease set: true once its lookup
    // is out. Unpaced traffic is never queued behind the lookup window.
    async fn request_refresh(&mut self, peer: DestHash) -> Result<bool> {
        if let Some(looking) = self.looking.get_mut(&peer) {
            if !looking.sent {
                if self.lookups >= self.budget.lookups_per_address() {
                    return Ok(false);
                }
                // Its dials wait in the queue; send it now instead.
                if let Some(turn) = looking.turn.take() {
                    self.turns.remove(turn);
                }
                looking.sent = true;
                self.lookups += 1;
                self.output
                    .send(Out::Lookup(peer))
                    .await
                    .map_err(|_| Error::Down)?;
            }
            self.looking
                .get_mut(&peer)
                .unwrap()
                .refresh
                .get_or_insert_default();
            return Ok(true);
        }
        if self.lookups >= self.budget.lookups_per_address() {
            return Ok(false);
        }
        if !self.room_to_wait(peer, false) {
            return Ok(false);
        }
        self.output
            .send(Out::Lookup(peer))
            .await
            .map_err(|_| Error::Down)?;
        self.lookups += 1;
        self.looking.insert(
            peer,
            Looking {
                refresh: Some(Refresh::default()),
                sent: true,
                ..Looking::default()
            },
        );
        self.looking_room.grown(&self.looking);
        Ok(true)
    }

    async fn transmit(&mut self, peer: DestHash, data: Option<Outbound>) -> Result<()> {
        self.transmit_on(peer, data, None).await
    }

    async fn transmit_on(
        &mut self,
        peer: DestHash,
        data: Option<Outbound>,
        dispatch: Option<Dispatch>,
    ) -> Result<()> {
        let now = seconds(self.env.as_ref().unwrap())?;
        if self.crypto.as_mut().unwrap().cache.get(peer, now).is_none() {
            // Dropping a paced dispatch returns it to its stream for a new
            // path. Only unpaced control traffic can wait here for a lease.
            if !self.request_refresh(peer).await? || dispatch.is_some() {
                return Ok(());
            }
            let refresh = self
                .looking
                .get_mut(&peer)
                .unwrap()
                .refresh
                .get_or_insert_default();
            match data {
                Some(item) if self.deferred < self.budget.dials_per_address() => {
                    refresh.items.push(item);
                    self.deferred += 1;
                }
                None => refresh.reply = true,
                _ => {}
            }
            return Ok(());
        }
        if self.crypto.as_ref().unwrap().awaits_answer(&peer, now) {
            // A paced packet returns to its stream, which waits with it. The
            // opening carried our lease set, so an empty reply has no use.
            if let (Some(item), None) = (data, dispatch) {
                self.hold(peer, item, now);
            }
            return Ok(());
        }
        if Self::unoffered(dispatch.as_ref(), &self.outbound.borrow(), &self.counts) {
            return Ok(());
        }
        let result = self
            .work(move |crypto, env, now| Self::seal(crypto, env, now, peer, data, dispatch))
            .await;
        match result {
            Ok(packet) => self.enqueue(packet).await,
            Err(Error::Down) => Err(Error::Down),
            Err(_) => Ok(()), // Stream retransmission handles dropped packets.
        }
    }

    // A paced packet whose path the driver no longer offers is held before
    // sealing, so it spends no tag; dropping its dispatch returns it to its
    // stream for a new path. A lane that fills after the offer still
    // refuses it at the driver, counted there.
    fn unoffered(
        dispatch: Option<&Dispatch>,
        offer: &Offer,
        counts: &crate::driver::metrics::AddressBytes,
    ) -> bool {
        let Some(token) = dispatch else {
            return false;
        };
        if offer.ids.contains(&token.path.via) {
            return false;
        }
        counts.held_unoffered();
        true
    }

    fn seal(
        crypto: &mut Crypto,
        env: &mut E,
        now: u32,
        peer: DestHash,
        data: Option<Outbound>,
        dispatch: Option<Dispatch>,
    ) -> Result<Delivery> {
        if let Some(token) = &dispatch
            && (token.cancelled()
                || token.path.lease.expires <= now
                || !crypto.cache.leases(peer).contains(&token.path.lease))
        {
            return Err(Error::Unreachable);
        }
        // A paced packet carries its path. An unpaced resend moves on to
        // the next lease and tunnel.
        let turn = match (&dispatch, &data) {
            (None, Some(item)) => item.turn,
            _ => 0,
        };
        let mut packet = crypto.send_turn(
            env,
            peer,
            data.as_ref().map(|item| item.data.as_ref()),
            now,
            turn,
        )?;
        if let Some(token) = dispatch {
            packet.via = Some(token.path.via);
            packet.gateway = token.path.lease;
            packet.receipt = Some(token.receipt);
        }
        Ok(packet)
    }

    async fn enqueue(&mut self, packet: Delivery) -> Result<()> {
        let budget = &self.crypto.as_ref().unwrap().budget;
        let len = packet.wire.len();
        let charge = match budget.address_packet(len) {
            Ok(charge) => charge,
            Err(_) => {
                // A sealed packet waits for Links bytes under a Control
                // charge of its own size. Without one it is dropped as
                // lost: stream retransmission resends it.
                let Ok(_held) = budget.charge(Class::Control, len) else {
                    return Ok(());
                };
                budget
                    .wait_address_packet(len)
                    .await
                    .map_err(|_| Error::Busy)?
            }
        };
        self.output
            .send(Out::Packet(packet, charge))
            .await
            .map_err(|_| Error::Down)
    }

    // Amortize worker handoffs across already-admitted messages. Never wait
    // for another message to fill the batch or bypass the stream pacer.
    async fn send_turn(&mut self) -> Result<bool> {
        use futures::FutureExt;
        let first = self.next_stream().await?;
        self.finish();
        let Some(first) = first else { return Ok(false) };
        let limit = self.output.capacity().clamp(1, 8);
        let mut items = Vec::with_capacity(limit);
        items.push(first);
        let mut more = true;
        while items.len() < limit {
            // A pending signature or budget wait leaves the stream ready.
            let Some(next) = self.next_stream().now_or_never() else {
                break;
            };
            self.finish();
            let Some(item) = next? else {
                more = false;
                break;
            };
            items.push(item);
        }
        self.send_batch(items).await?;
        Ok(more)
    }

    fn seal_prefix(
        crypto: &mut Crypto,
        env: &mut E,
        now: u32,
        mut tail: Segments,
        inline: bool,
        offer: &Offer,
        counts: &crate::driver::metrics::AddressBytes,
    ) -> Result<Sealed> {
        let mut ready = Vec::with_capacity(tail.len());
        let mut blocked = None;
        while let Some((item, _)) = tail.as_slice().first() {
            // Check every segment. Even two adjacent messages to the same
            // destination may straddle a ratchet boundary.
            if inline {
                if !crypto.can_seal_inline(item.peer, now) {
                    break;
                }
            } else if crypto.cache.get(item.peer, now).is_none()
                || crypto.awaits_answer(&item.peer, now)
            {
                break;
            }
            let (item, path) = tail.next().unwrap();
            if Self::unoffered(path.as_ref(), offer, counts) {
                continue;
            }
            let packet = match Self::seal(crypto, env, now, item.peer, Some(item), path) {
                Ok(packet) => packet,
                Err(Error::Down) => return Err(Error::Down),
                Err(_) => continue,
            };
            let Ok(charge) = crypto.budget.address_packet(packet.wire.len()) else {
                blocked = Some(packet);
                break;
            };
            ready.push(Out::Packet(packet, charge));
        }
        Ok(Sealed {
            ready,
            blocked,
            tail,
        })
    }

    async fn publish_batch(&mut self, batch: Sealed) -> Result<Segments> {
        for out in batch.ready {
            self.output.send(out).await.map_err(|_| Error::Down)?;
        }
        // Publish charged packets before waiting for space.
        if let Some(packet) = batch.blocked {
            self.enqueue(packet).await?;
        }
        Ok(batch.tail)
    }

    async fn send_batch(&mut self, items: Vec<Segment>) -> Result<()> {
        // At most eight segments per batch, so a linear dedup is bounded.
        let mut peers = Vec::with_capacity(items.len());
        for (item, _) in &items {
            if !peers.contains(&item.peer) {
                peers.push(item.peer);
            }
        }
        self.send_segments(items).await?;
        let now = seconds(self.env.as_ref().unwrap())?;
        for peer in peers {
            self.renew(peer, now).await?;
        }
        Ok(())
    }

    // Only a destination being sent to is looked up ahead of its last
    // lease's end, so an idle one costs nothing.
    async fn renew(&mut self, peer: DestHash, now: u32) -> Result<()> {
        let (lookup, kept) = self.crypto.as_mut().unwrap().cache.renew(peer, now);
        if kept {
            self.streams.leases_changed(peer);
        }
        if lookup {
            self.request_refresh(peer).await?;
        }
        Ok(())
    }

    async fn send_segments(&mut self, items: Vec<Segment>) -> Result<()> {
        let mut rest = items.into_iter();
        let crypto = self.crypto.as_mut().unwrap();
        if let Ok(scratch) = crypto.budget.charge(Class::Control, CRYPTO_SCRATCH) {
            let env = self.env.as_mut().unwrap();
            let now = seconds(env)?;
            let len = rest.len();
            let offer = self.outbound.borrow().clone();
            let batch = Self::seal_prefix(crypto, env, now, rest, true, &offer, &self.counts);
            crypto.events.flush(env);
            let batch = batch?;
            drop(scratch);
            let advanced = batch.tail.len() < len;
            rest = self.publish_batch(batch).await?;
            if advanced {
                // Return to the owner after at most one bounded pump batch.
                tokio::task::yield_now().await;
            }
        }
        if rest.len() > 1 {
            let offer = self.outbound.borrow().clone();
            let counts = self.counts.clone();
            let batch = self
                .work(move |crypto, env, now| {
                    Self::seal_prefix(crypto, env, now, rest, false, &offer, &counts)
                })
                .await?;
            rest = self.publish_batch(batch).await?;
        }
        // A missed lease or session takes the normal waiting path in
        // original order.
        for (item, path) in rest {
            self.transmit_on(item.peer, Some(item), path).await?;
        }
        Ok(())
    }

    async fn apply_leases(&mut self) -> Result<()> {
        let state = self.leases.borrow_and_update().clone();
        self.renewal = None;
        match state {
            LeaseState::Idle => {}
            LeaseState::Renew(revision, leases) => {
                let requested = self.env.as_ref().unwrap().now();
                let result = self
                    .work(move |crypto, _, now| {
                        Ok(crypto.publish(&leases, now).map(|()| crypto.local.clone()))
                    })
                    .await?;
                if matches!(result, Err(Error::Busy)) {
                    // Retry the latest watch value when the signing clock
                    // catches up, even if several sets arrived in the meantime.
                    self.renewal = Some(requested + Duration::from_secs(1));
                } else if !self.leases.has_changed().map_err(|_| Error::Down)? {
                    let signed = result.is_ok();
                    // Never substitute the previous signed record on failure.
                    self.output
                        .send(Out::Store(revision, result.ok()))
                        .await
                        .map_err(|_| Error::Down)?;
                    if signed {
                        self.opened()?;
                    }
                }
            }
        }
        Ok(())
    }

    /// The open is answered once a lease set exists and its first signed
    /// store has gone to the transport, as Java's client returns once it
    /// has signed and handed over its first lease set
    /// (`I2PSessionImpl.connect`) and i2pd's destination is ready once it
    /// holds one (`LeaseSetDestination::IsReady`). Neither waits for a
    /// floodfill to acknowledge the store.
    fn opened(&mut self) -> Result<()> {
        let Some(reply) = self.reply.take() else {
            return Ok(());
        };
        let crypto = self.crypto.as_ref().unwrap();
        if crypto.local.is_empty() {
            return Err(Error::Down);
        }
        reply
            .send(Ok(crypto.keys.destination.clone()))
            .map_err(|_| Error::Down)
    }

    async fn event(&mut self, event: Input) -> Result<()> {
        match event {
            Input::Lookup(peer, wire) => {
                if !self.looking.get(&peer).is_some_and(|l| l.sent) {
                    return Ok(());
                }
                let looking = self.looking.remove(&peer).unwrap();
                self.looking_dials -= looking.dials.len();
                self.give_back_lookups();
                self.lookups -= 1;
                self.send_lookups().await?;
                let dials = looking.dials;
                let deferred = looking.refresh;
                if let Some(refresh) = &deferred {
                    self.deferred -= refresh.items.len();
                    self.deferred_datagrams -= refresh.datagrams.len();
                }
                let now = seconds(self.env.as_ref().unwrap())?;
                let result = wire.and_then(|record| {
                    let crypto = self.crypto.as_mut().unwrap();
                    crypto.cache.accept(&crypto.budget, peer, *record, now)
                });
                if matches!(result, Err(Error::Down)) {
                    return Err(Error::Down);
                }
                if result.is_ok() {
                    let crypto = self.crypto.as_mut().unwrap();
                    crypto.events.emit(crate::events::Event::Lease(
                        crate::events::LeaseSet::PeerUpdated {
                            source: crate::events::LeaseSource::Lookup,
                        },
                    ));
                    crypto.events.flush(self.env.as_ref().unwrap());
                    self.streams.leases_changed(peer);
                    if let Some(refresh) = deferred {
                        if refresh.reply && refresh.items.is_empty() {
                            self.transmit(peer, None).await?;
                        }
                        for item in refresh.items {
                            self.transmit(peer, Some(item)).await?;
                        }
                        for item in refresh.datagrams {
                            self.send_datagram(item).await?;
                        }
                        self.report_datagrams();
                    }
                } else if let Some(refresh) = deferred
                    && !refresh.datagrams.is_empty()
                {
                    for _ in &refresh.datagrams {
                        self.ports.lost(DatagramLoss::Unreachable);
                    }
                    self.report_datagrams();
                }
                for id in dials {
                    match &result {
                        Ok(dest) => self.dial(dest.clone(), id),
                        Err(e) => self.answer(id, DialEnd::Lease, Err(*e)),
                    }
                }
            }
            Input::Packet(wire, charge) => {
                // Drain only the ready prefix. Keep the original charge for
                // every input and stop at a control or session reply boundary.
                let mut queue = std::mem::take(&mut self.buffered);
                queue.push_front(Input::Packet(wire, charge));
                while queue.len() < 8 && matches!(queue.back(), Some(Input::Packet(..))) {
                    let Ok(event) = self.input.try_recv() else {
                        break;
                    };
                    queue.push_back(event);
                }
                let (frames, tail) = self
                    .work(move |crypto, _, now| {
                        let mut frames = Vec::with_capacity(queue.len());
                        while let Some(Input::Packet(wire, _)) = queue.front() {
                            let bytes = wire.len();
                            // Keep large or multi-clove decodes on their own
                            // pass within the usual worker scratch allowance.
                            if !frames.is_empty() && bytes > 4096 {
                                break;
                            }
                            let Some(Input::Packet(wire, charge)) = queue.pop_front() else {
                                unreachable!()
                            };
                            let mut received = match crypto.receive(wire.message(), now) {
                                Ok(received) => received,
                                Err(dropped) => {
                                    frames.push((bytes, Err(dropped)));
                                    if dropped.error == Error::Down {
                                        break;
                                    }
                                    continue;
                                }
                            };
                            // In the usual single-clove case, authenticate and
                            // decompress on this worker pass. A signed close or
                            // reset may still require the previous stream key.
                            let datagrams = datagrams::split(received.peer, &mut received.data);
                            let decoded = match (received.peer, received.data.as_slice()) {
                                (Origin::Known(peer), [data]) => {
                                    crate::streaming::Decoded::standalone(
                                        data,
                                        peer,
                                        crypto.keys.hash,
                                        now,
                                    )
                                }
                                _ => None,
                            };
                            if decoded.is_some() {
                                received.data.clear();
                            }
                            let stop = received.reply || decoded.is_none() || bytes > 4096;
                            frames.push((bytes, Ok((received, decoded, datagrams, charge))));
                            if stop {
                                break;
                            }
                        }
                        Ok((frames, queue))
                    })
                    .await?;
                self.buffered = tail;
                for (bytes, result) in frames {
                    let (received, decoded, datagrams, charge) = match result {
                        Ok(item) => item,
                        Err(dropped) => {
                            self.counts.unclassified.discarded(dropped.reason, bytes);
                            if dropped.error == Error::Down {
                                return Err(dropped.error);
                            }
                            continue;
                        }
                    };
                    self.counts.streams.received(bytes);
                    // Estimate inbound demand only after authentication,
                    // including the padding of the final tunnel cell.
                    let cells = bytes.div_ceil(weaver_i2p_proto::tunnel::MAX_FRAGMENTS_BYTES);
                    self.received_cells.fetch_add(cells as u64, Relaxed);
                    // Streams need a sender to answer: garlic that named
                    // none carries datagrams only.
                    if let Origin::Known(peer) = received.peer {
                        if received.learned {
                            self.streams.leases_changed(peer);
                        }
                        if let Some(frame) = decoded {
                            let _ = self
                                .streams
                                .decoded(self.env.as_mut().unwrap(), peer, frame);
                        }
                        for data in received.data {
                            let _ = self
                                .streams
                                .input(self.env.as_mut().unwrap(), peer, data)
                                .await;
                        }
                    }
                    if !datagrams.is_empty() {
                        let crypto = self.crypto.as_mut().unwrap();
                        for item in datagrams {
                            match item {
                                datagrams::Inbound::Datagram(opened) => {
                                    self.ports
                                        .deliver(opened, &crypto.budget, &mut crypto.events)
                                }
                                datagrams::Inbound::Lost(loss) => self.ports.lost(loss),
                            }
                        }
                        self.report_datagrams();
                    }
                    drop(charge);
                    self.finish();
                    if let (true, Origin::Known(from)) = (received.reply, received.peer) {
                        if let Some((item, path)) = self.next_stream().await? {
                            let (peer, matched) = (item.peer, item.peer == from);
                            self.transmit_on(peer, Some(item), path).await?;
                            let now = seconds(self.env.as_ref().unwrap())?;
                            self.renew(peer, now).await?;
                            if matched {
                                return Ok(());
                            }
                        }
                        self.transmit(from, None).await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn drive(&mut self) -> Result<()> {
        let ready = self.streams.ready();
        loop {
            self.route.check()?;
            let instant = self.env.as_ref().unwrap().now();
            let renewal_due = match self.renewal {
                Some(at) => at <= instant,
                None => self.leases.has_changed().map_err(|_| Error::Down)?,
            };
            if renewal_due {
                self.apply_leases().await?;
                continue;
            }
            self.expire_dials(instant);
            self.finish();
            self.resume().await?;
            if self.send_turn().await? {
                ready.notify_one();
            }
            // Do this outside the opportunistic, cancellable batch poll.
            while let Some(peer) = self.streams.take_lookup() {
                self.request_refresh(peer).await?;
            }
            let env = self.env.as_ref().unwrap();
            let now = seconds(env)?;
            let instant = env.now();
            let crypto = self.crypto.as_mut().unwrap();
            crypto.expire(now);
            crypto.events.flush(env);
            if let Some(peer) = crypto.due_update(now) {
                self.transmit(peer, None).await?;
                continue;
            }
            let deadline = crypto
                .deadline()
                .and_then(|at| {
                    instant.checked_add(Duration::from_secs(u64::from(at.saturating_sub(now))))
                })
                .into_iter()
                .chain(self.streams.next_deadline())
                .chain(self.renewal)
                .chain(self.wake())
                .min();
            let refused = self.incoming.as_mut().and_then(|out| out.refused.take());
            tokio::select! {
                changed=self.leases.changed(), if self.renewal.is_none()=>{
                    changed.map_err(|_| Error::Down)?;
                    self.apply_leases().await?;
                },
                event=async {
                    match self.buffered.pop_front() {
                        Some(event) => Some(event),
                        None => self.input.recv().await,
                    }
                }=>self.event(event.ok_or(Error::Down)?).await?,
                cmd=self.endpoint.commands.recv()=>self.command(cmd.ok_or(Error::Down)?,now).await?,
                changed=self.outbound.changed()=>{
                    changed.map_err(|_| Error::Down)?;
                    self.observe_paths(true);
                },
                _=ready.notified()=>{},
                _=async{match refused{Some(released)=>released.await,None=>std::future::pending().await}}=>{},
                id=std::future::poll_fn(|cx| Self::poll_gone(&mut self.gone, cx)), if !self.gone.is_empty()=>self.end(id),
                _=timer(deadline,instant)=>{},
                _=async{if let Some(out)=&self.incoming{out.tx.closed().await}else{std::future::pending().await}}=>self.close_listener(),
            }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn run_loopback(mut self) {
        self.loopback = true;
        self.run().await;
    }

    pub(super) async fn run(mut self) {
        let route = self.route.clone();
        let output = self.output.clone();
        let mut owner = self.endpoint.owner.clone();
        tokio::select! {biased;_=route.revoked()=>{},_=owner.changed()=>{},_=output.closed()=>{},_=self.drive()=>{}}
        self.streams.revoke();
    }
}
