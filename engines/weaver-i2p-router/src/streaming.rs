// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Streaming for one destination and route generation. The address driver
//! supplies authenticated session input, drains output and arms the next
//! deadline. Application reads and writes wake it without a per-stream task.

use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    io::ErrorKind,
    sync::Arc,
    time::{Duration, Instant, UNIX_EPOCH},
};

use bytes::Bytes;
use tokio::sync::Notify;
use weaver_i2p_proto::session::FirstBytes;
use weaver_i2p_proto::streaming::{self as wire, Local, MTU, Packet, Verifier};
use zeroize::Zeroizing;

use crate::{
    DestHash, Env, Generation,
    budget::{Budget, Charge, Class},
    driver::metrics::{AddressBytes, StreamEvent},
    worker::Workers,
};

mod dispatch;
mod flow;
pub mod limits;
mod output;
mod pacing;
mod pipe;
mod scheduler;
mod shrink;
mod tally;
#[cfg(test)]
pub(crate) use tally::EVERY as REPORT_EVERY;
#[cfg(test)]
mod tests;
mod window;

use crate::events::{DialEnd, OpenFailure, StreamEnd};
pub(crate) use dispatch::{Dispatch, Receipt};
#[cfg(test)]
pub(crate) use dispatch::{measure_paths, measure_resends, observed_paths, observed_resends};
use flow::{Kind, Prepared};
pub(crate) use pacing::{LEASE_LEAD, Path};
use pipe::{Mail, Ready};
pub use pipe::{Opened, ReadMark};
pub(crate) use scheduler::Remote;
use window::{Receive, Reserve, SendWindow};

const ACK_DELAY: Duration = Duration::from_millis(50);
const BACKLOG_AGE: Duration = Duration::from_secs(10);
/// Pending resets, and listener handoffs, per sixteen streams of the
/// limit, and never fewer than 16.
const PER_SIXTEEN: usize = 16;
// One bounded set of deferred packets plus one pump output batch. Held
// while the address has a stream or a reset to send: an ACK or reset must
// go out without waiting for memory that the peer's next ACK would free.
const TRANSIENT_SLOTS: usize = crate::address::PENDING + 8;
const ACK_BYTES: usize = 1280;
// What checking a signed packet with its stream's key holds on its worker:
// its NACK list (a count byte's worth), its payload (at most an MTU) and
// the signature arithmetic.
const VERIFY_SCRATCH: usize =
    u8::MAX as usize * size_of::<u32>() + MTU + weaver_i2p_proto::signature::DSA_SCRATCH;
const SIGNED_BYTES: usize = 1024;
// What the reservation keeps once the SYN is acknowledged: the FIN (115
// bytes) and its allocation headers.
pub(crate) const FIN_BYTES: usize = 256;
// A stream's own state: its flow and the cells it shares with its handle
// (retirement flag, progress marker), with their allocation headers.
const FLOW_BYTES: usize = size_of::<Flow>() + 256;
// A stream's entries in the address's indexes, with bucket and growth
// slack: the flow map, its destination's list, the open, incoming,
// backlog and timer indexes, the ready, full and dispatch queues, the
// local-path set, its destination's lookup and its tunnel's set.
const INDEX_BYTES: usize = 2
    * (size_of::<(u32, Box<Flow>)>()
        + 1
        + size_of::<u32>()
        + size_of::<u32>()
        + 1
        + size_of::<((DestHash, u32), u32)>()
        + 1
        + size_of::<(Instant, u32)>()
        + 2 * size_of::<Option<(Instant, u32, u32)>>()
        + size_of::<u32>()
        + 2 * (size_of::<(u32, [Option<u32>; 2])>() + 1)
        + size_of::<(u32, usize)>()
        + 1
        + 3 * (size_of::<u32>() + 1));
// A destination's entries, with bucket slack: its stream list, its held
// count and the shared counter, a pending change, and its pacing entry.
// Its lookup and its kept leases' meters are charged while they are held.
const PEER_BYTES: usize = 2
    * (size_of::<(DestHash, Peer)>()
        + 1
        + size_of::<(DestHash, Arc<std::sync::atomic::AtomicUsize>)>()
        + 1
        + size_of::<std::sync::atomic::AtomicUsize>()
        + 16
        + size_of::<(DestHash, Option<Liveness>)>()
        + 1
        + size_of::<DestHash>())
    + pacing::PEER_ENTRY_BYTES;
/// Streams bytes an idle stream holds when it is its destination's only
/// stream: its flow, indexes, mailbox and lease meter, and the
/// destination's entries. What it buffers, and its slot tables while it
/// has packets in them, are charged as they are held.
pub(crate) const IDLE_STREAM_BYTES: usize =
    FLOW_BYTES + INDEX_BYTES + pipe::MAIL_BYTES + pacing::LEASE_METER_BYTES + PEER_BYTES;
// A queued reset and its charge, with growth slack.
const REPLY_BYTES: usize = 2 * size_of::<(Reply, Option<Charge>)>();
/// How long a stream whose slot table or lookup the budget refused waits
/// to ask again.
const TABLE_RETRY: Duration = Duration::from_millis(250);

/// Resets that may wait to be sent, and incoming streams handed to a
/// listener at once, for a stream limit.
pub(crate) fn per_limit(limit: usize) -> usize {
    (limit / PER_SIXTEEN).max(PER_SIXTEEN)
}
const PER_PEER: usize = 32;
const IDLE: Duration = Duration::from_secs(10 * 60);

/// The refusal an open meets at the address's stream limit: the budget's,
/// for the share of it the limit stands for.
fn at_limit() -> Error {
    Error::Budget(crate::budget::Error::Exhausted(Class::Streams))
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Packet(#[from] wire::Error),
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error("stream limit reached")]
    Full,
    #[error("out-of-order hold reached")]
    Held,
    #[error("packet after the peer's CLOSE")]
    Ended,
    #[error("stream verification unavailable")]
    Worker,
    #[error("destination closed")]
    Closed,
    #[error("listener already open")]
    Listening,
    #[error("unknown stream")]
    Unknown,
    #[error("stream peer mismatch")]
    Peer,
    #[error("invalid stream sequence")]
    Sequence,
    #[error("stream retransmissions exhausted")]
    Timeout,
    #[error("invalid clock")]
    Clock,
}

type Result<T> = std::result::Result<T, Error>;

/// Payload of an I2NP Data message, including its four-byte length.
#[derive(Clone)]
pub struct Outbound {
    pub peer: DestHash,
    pub data: Bytes,
    /// Resends of this packet so far. An unpaced packet (an opening SYN)
    /// takes the next of the peer's leases and of our outbound tunnels
    /// on each, so no path is tried twice while an untried one remains.
    pub(crate) turn: u8,
    _charge: Arc<Charge>,
}

/// A packet verified while decrypting its garlic message. Signatures that
/// need a previously negotiated key take the normal path.
pub(crate) struct Decoded {
    received: wire::Received,
    from: u16,
    to: u16,
}

impl Decoded {
    pub(crate) fn standalone(
        data: &[u8],
        peer: DestHash,
        local: DestHash,
        now: u32,
    ) -> Option<Self> {
        let frame = wire::decode(data).ok()?;
        let (from, to) = (frame.from_port, frame.to_port);
        let received = frame.verify(peer, local, None, u64::from(now)).ok()?;
        Some(Self { received, from, to })
    }
}

// What the decoding job leaves: the packet verified, or the frame that
// takes the stream's stored key.
// `Continue` is the packet verified; `Break` is the frame that waits for
// the key.
type Checked = std::ops::ControlFlow<wire::Frame, std::result::Result<wire::Received, wire::Error>>;

struct Flow {
    id: u32,
    peer: DestHash,
    remote: u32,
    from: u16,
    to: u16,
    verifier: Verifier,
    mail: Arc<Mail>,
    retired: Arc<std::sync::atomic::AtomicBool>,
    tx: SendWindow,
    lane: pacing::Lane,
    // Position in its destination's entry of `Streams::per_peer`.
    peer_slot: usize,
    rx: Receive,
    ack: Option<Instant>,
    unacked: u8,
    gap_repeats: u8,
    next_ack_request: Option<Instant>,
    choked: bool,
    // Packets still to state the unchoke, and when the next one goes
    // alone if nothing else does.
    unchokes: u8,
    resume_at: Option<Instant>,
    // When the last standalone ACK left.
    acked_at: Option<Instant>,
    // Moves the tunnel and lease the stream's unpaced packets take, the
    // last duplicate that could move it, and why it last moved, until
    // reported.
    ack_turn: u8,
    dup_mark: Option<u32>,
    ack_moved: Option<crate::events::AckMove>,
    timer: Option<u32>,
    backlog: Option<(Instant, u32)>,
    linger: Option<Instant>,
    idle: Instant,
    // The peer sent data since this stream last asked it for an ACK.
    probe_owed: bool,
    // When our first SYN went out, until the peer answers.
    syn_at: Option<Instant>,
    // When to ask again for the slot table the budget refused.
    table_retry: Option<Instant>,
    // What holds the next send, and since when.
    held: Option<(limits::Limit, Instant)>,
    // The only distinct signed packets are the SYN (at most 540 bytes
    // with our 391-byte destination, and the first bytes beside it) and FIN
    // (115). Reserve both in case a queued SYN retransmission outlives its
    // ACK. Retries share bytes.
    signed: Arc<Charge>,
    // What our SYN carries, at most `FirstBytes::MAX`: held until the SYN
    // is sent, then only in the SYN the window keeps, so a retransmission
    // carries it again and it is delivered once.
    first: Bytes,
    limits: Option<Box<limits::Limits>>,
    // Payload bytes first sent; the receive side counts its own.
    sent_bytes: u64,
    // The last delay option we sent was a choke.
    choke_said: bool,
    // A path move and a change of silence on the path, until reported.
    moved: Option<(crate::events::PathHalf, crate::events::MoveCause)>,
    silent: bool,
    silence_changed: bool,
    _charge: Charge,
}

/// A destination's live streams on this address, by their position, and
/// what is charged for them: its entries and lease meters.
struct Peer {
    ids: Vec<u32>,
    charge: Charge,
}

struct Reply {
    peer: DestHash,
    from: u16,
    to: u16,
    remote: u32,
    // Our stream ID, 0 for a refused SYN. A peer that never heard from
    // us finds its stream by this when `remote` is 0, as Java and i2pd do.
    local: u32,
    cause: crate::events::ResetCause,
}

/// A remote destination gaining its first live stream on this address, or
/// losing its last.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Liveness {
    First,
    Last,
}

/// Changes of [`Liveness`] not yet taken, at most one per destination: a
/// change undone before it is taken (a `First` then its `Last`) cancels,
/// so the queue holds no more entries than destinations that changed
/// since the last drain.
#[derive(Default)]
struct PeerChanges {
    order: VecDeque<DestHash>,
    // `None` marks a change cancelled while its place in `order` remains.
    pending: HashMap<DestHash, Option<Liveness>>,
}

impl PeerChanges {
    fn push(&mut self, peer: DestHash, change: Liveness) {
        match self.pending.get_mut(&peer) {
            Some(slot @ Some(_)) => *slot = None,
            Some(slot @ None) => *slot = Some(change),
            None => {
                self.pending.insert(peer, Some(change));
                self.order.push_back(peer);
            }
        }
    }

    fn pop(&mut self) -> Option<(DestHash, Liveness)> {
        let mut found = None;
        while let Some(peer) = self.order.pop_front() {
            if let Some(Some(change)) = self.pending.remove(&peer) {
                found = Some((peer, change));
                break;
            }
        }
        shrink::trim(&mut self.order);
        shrink::trim(&mut self.pending);
        found
    }
}

pub struct Streams {
    local: Arc<Local>,
    budget: Budget,
    workers: Arc<Workers>,
    generation: Generation,
    // A ceiling below the share, for tests that fill the table.
    #[cfg(test)]
    cap: Option<usize>,
    listener: Option<u16>,
    // Retired flows release their charge even when the map retains its buckets.
    flows: HashMap<u32, Box<Flow>>,
    per_peer: HashMap<DestHash, Peer>,
    peer_changes: PeerChanges,
    // Bytes each destination's streams hold ahead of their holes.
    held: HashMap<DestHash, Arc<std::sync::atomic::AtomicUsize>>,
    unreported: HashSet<u32>,
    completed: VecDeque<u32>,
    incoming: HashMap<(DestHash, u32), u32>,
    backlog: BTreeSet<(Instant, u32)>,
    timers: crate::timers::Timers<Instant, u32>,
    ready: Arc<Ready>,
    // The first `PER_SIXTEEN` are within the address's own charge.
    rejects: VecDeque<(Reply, Option<Charge>)>,
    scheduler: scheduler::Scheduler,
    pacing: pacing::Pacing,
    // Both held while the address has a stream; `transient` also while a
    // reset waits.
    reserve: Arc<Reserve>,
    transient: Option<Arc<Charge>>,
    revoked: bool,
    counts: Arc<AddressBytes>,
    tally: tally::Tally,
    // The clock of the address's last turn, where a stream that closes
    // outside one ends the span of its last limit.
    turn: Option<Instant>,
    _charge: Charge,
}

// `Streams` while a stream joins: drops by giving back the slots
// `hold_slots` charged if no stream holds them.
struct Slots<'a>(&'a mut Streams);

impl std::ops::Deref for Slots<'_> {
    type Target = Streams;

    fn deref(&self) -> &Streams {
        self.0
    }
}

impl std::ops::DerefMut for Slots<'_> {
    fn deref_mut(&mut self) -> &mut Streams {
        self.0
    }
}

impl Drop for Slots<'_> {
    fn drop(&mut self) {
        self.0.release_slots();
    }
}

impl Streams {
    pub fn new(
        local: Bytes,
        signing_seed: Zeroizing<[u8; 32]>,
        budget: Budget,
        workers: Arc<Workers>,
        generation: Generation,
    ) -> Result<Self> {
        // The address's own state and frame scratch, its kept tunnel
        // estimates and its first pending resets. Each stream and
        // destination charges its own entries as it joins.
        let charge = budget.charge(
            Class::Control,
            8192 + wire::MAX_PACKET * 2 + pacing::TUNNEL_METER_BYTES + PER_SIXTEEN * REPLY_BYTES,
        )?;
        let (scheduler, pacing) = (
            scheduler::Scheduler::new(budget.clone()),
            pacing::Pacing::new(budget.clone()),
        );
        Ok(Self {
            local: Arc::new(Local::new(local, &signing_seed)?),
            budget,
            workers,
            generation,
            #[cfg(test)]
            cap: None,
            listener: None,
            flows: HashMap::new(),
            per_peer: HashMap::new(),
            peer_changes: PeerChanges::default(),
            held: HashMap::new(),
            unreported: HashSet::new(),
            completed: VecDeque::new(),
            incoming: HashMap::new(),
            backlog: BTreeSet::new(),
            timers: crate::timers::Timers::lazy(),
            ready: Arc::default(),
            rejects: VecDeque::new(),
            scheduler,
            pacing,
            reserve: Arc::default(),
            transient: None,
            revoked: false,
            counts: Arc::default(),
            tally: tally::Tally::default(),
            turn: None,
            _charge: charge,
        })
    }

    /// Entries the address's tables can hold without growing.
    #[cfg(test)]
    pub(crate) fn room(&self) -> usize {
        self.flows.capacity()
            + self.per_peer.capacity()
            + self.held.capacity()
            + self.unreported.capacity()
            + self.completed.capacity()
            + self.incoming.capacity()
            + self.rejects.capacity()
            + self.peer_changes.order.capacity()
            + self.peer_changes.pending.capacity()
            + self.timers.len()
            + self.ready.room()
            + self.scheduler.room()
            + self.pacing.room()
    }

    /// Count stream events into the address's totals.
    pub(crate) fn count_into(&mut self, counts: Arc<AddressBytes>) {
        self.counts = counts;
    }

    pub fn ready(&self) -> Arc<Notify> {
        self.ready.notify.clone()
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.timers.first().map(|(at, _)| at)
    }

    fn active(&self) -> Result<()> {
        if self.revoked {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    pub fn listen(&mut self, port: u16) -> Result<()> {
        self.active()?;
        if self.listener.is_some() {
            return Err(Error::Listening);
        }
        self.listener = Some(port);
        Ok(())
    }

    pub fn close_listener(&mut self) {
        self.listener = None;
        while let Some((_, id)) = self.backlog.pop_first() {
            self.reject(id, crate::events::ResetCause::ListenerClosed);
        }
    }

    pub(crate) fn awaiting_accept(&self) -> bool {
        !self.backlog.is_empty()
    }

    /// The dialler is gone. Free the stream, and reset the peer once it
    /// may have heard of it: after our SYN went out, or once it answered.
    pub(crate) fn abandon(&mut self, id: u32) {
        let Some(flow) = self.flows.get(&id) else {
            return;
        };
        let sent = flow.tx.next > 0;
        if flow.remote == 0 {
            self.counts.stream(if sent {
                StreamEvent::AbandonedAfterSyn
            } else {
                StreamEvent::AbandonedBeforeSyn
            });
        }
        if sent {
            self.reject(id, crate::events::ResetCause::Abandoned);
        } else {
            self.remove(id, StreamEnd::Aborted);
        }
    }

    pub fn accept(&mut self) -> Option<(DestHash, Opened)> {
        let (_, id) = self.backlog.pop_first()?;
        let flow = self.flows.get_mut(&id)?;
        flow.backlog = None;
        self.ready.push(id);
        Some((flow.peer, flow.mail.open()))
    }

    #[cfg(test)]
    pub fn open(
        &mut self,
        env: &mut impl Env,
        peer: Bytes,
        from_port: u16,
        to_port: u16,
    ) -> Result<(u32, Opened)> {
        self.open_with(env, peer, from_port, to_port, Bytes::new())
    }

    /// As [`Self::open`], with `first` in the SYN: at most
    /// [`FirstBytes::MAX`] bytes, delivered to the peer before anything the
    /// stream is given to send.
    pub fn open_with(
        &mut self,
        env: &mut impl Env,
        peer: Bytes,
        from_port: u16,
        to_port: u16,
        first: Bytes,
    ) -> Result<(u32, Opened)> {
        debug_assert!(first.len() <= FirstBytes::MAX);
        self.active()?;
        if self.unreported.len() >= self.limit() {
            return Err(at_limit());
        }
        let verifier = Verifier::destination(&peer)?;
        let mut this = self.hold_slots()?;
        let mut flow = this.allocate(env, verifier, from_port, to_port)?;
        flow.first = first;
        this.join(&mut flow)?;
        let id = flow.id;
        let handle = flow.mail.open();
        this.unreported.insert(id);
        this.flows.insert(id, Box::new(flow));
        this.ready.push(id);
        Ok((id, handle))
    }

    /// The streams this address may hold now: its share of the Streams
    /// class, read at each admission, so another address joining shrinks
    /// the room for new streams and tears down none.
    pub(crate) fn limit(&self) -> usize {
        let share = self.budget.streams_per_address();
        #[cfg(test)]
        if let Some(cap) = self.cap {
            return share.min(cap);
        }
        share
    }

    /// Count a dial the address's pump ended; it goes with the stream
    /// counts.
    pub(crate) fn dialled(&mut self, end: DialEnd) {
        self.tally.dialled(end);
    }

    /// Send the counts that moved, at most once per report interval.
    fn report(&mut self, env: &impl Env) {
        self.tally.held(&mut self.scheduler.held);
        self.tally.paths(&mut self.scheduler.paths);
        self.tally.report(env);
    }

    /// Enter `flow` in its destination's list, charging the destination's
    /// entries for its first stream and a lease meter for each of its
    /// first `pacing::LEASES`.
    fn join(&mut self, flow: &mut Flow) -> Result<()> {
        let meter = |budget: &Budget| budget.charge(Class::Streams, pacing::LEASE_METER_BYTES);
        let entry = match self.per_peer.entry(flow.peer) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                let peer = entry.into_mut();
                if peer.ids.len() < pacing::LEASES {
                    peer.charge.merge(meter(&self.budget)?)?;
                }
                peer
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let mut charge = self.budget.charge(Class::Streams, PEER_BYTES)?;
                charge.merge(meter(&self.budget)?)?;
                self.peer_changes.push(flow.peer, Liveness::First);
                entry.insert(Peer {
                    ids: Vec::new(),
                    charge,
                })
            }
        };
        flow.peer_slot = entry.ids.len();
        entry.ids.push(flow.id);
        self.held
            .entry(flow.peer)
            .or_insert_with(|| flow.rx.peer_held().clone());
        Ok(())
    }

    /// The next destination that gained its first live stream or lost its
    /// last, in order. O(1) amortised.
    pub fn peer_changes(&mut self) -> Option<(DestHash, Liveness)> {
        self.peer_changes.pop()
    }

    /// Each outgoing open reserves a completion slot until the driver
    /// consumes the result. Query is_established for the current outcome.
    pub fn completed(&mut self) -> Option<u32> {
        let id = self.completed.pop_front()?;
        self.unreported.remove(&id);
        shrink::trim(&mut self.completed);
        shrink::trim(&mut self.unreported);
        Some(id)
    }

    pub fn is_established(&self, id: u32) -> Result<bool> {
        self.active()?;
        Ok(self.flows.get(&id).ok_or(Error::Unknown)?.remote != 0)
    }

    #[cfg(test)]
    pub(crate) fn stream_count(&self) -> usize {
        self.flows.len()
    }

    fn allocate(&self, env: &mut impl Env, verifier: Verifier, from: u16, to: u16) -> Result<Flow> {
        if self.flows.len() >= self.limit() {
            return Err(at_limit());
        }
        if self
            .per_peer
            .get(&verifier.hash())
            .map_or(0, |peer| peer.ids.len())
            >= PER_PEER
        {
            return Err(Error::Full);
        }
        let id = (0..16)
            .find_map(|_| {
                let mut bytes = [0; 4];
                env.fill(&mut bytes);
                let id = u32::from_be_bytes(bytes);
                (id != 0
                    && !self.flows.contains_key(&id)
                    && !self.unreported.contains(&id)
                    && !self.scheduler.pending(id))
                .then_some(id)
            })
            .ok_or(Error::Full)?;
        let limits = limits::Limits::new(env.now());
        let charge = self.budget.charge(
            Class::Streams,
            FLOW_BYTES
                + INDEX_BYTES
                + limits
                    .as_ref()
                    .map_or(0, |_| size_of::<limits::Limits>() + 64),
        )?;
        let mail = Mail::new(id, self.budget.clone(), self.ready.clone())?;
        let held = self.held.get(&verifier.hash()).cloned().unwrap_or_default();
        Ok(Flow {
            id,
            peer: verifier.hash(),
            remote: 0,
            from,
            to,
            verifier,
            mail,
            retired: Arc::default(),
            tx: SendWindow::new(),
            lane: pacing::Lane::new(id),
            peer_slot: 0,
            rx: Receive::new(&self.budget, self.reserve.clone(), held),
            ack: None,
            unacked: 0,
            gap_repeats: 0,
            next_ack_request: None,
            timer: None,
            backlog: None,
            linger: None,
            idle: env.now() + IDLE,
            probe_owed: false,
            syn_at: None,
            table_retry: None,
            held: None,
            choked: false,
            unchokes: 0,
            resume_at: None,
            acked_at: None,
            ack_turn: 0,
            dup_mark: None,
            ack_moved: None,
            signed: Arc::new(self.budget.charge(Class::Control, SIGNED_BYTES)?),
            first: Bytes::new(),
            limits,
            sent_bytes: 0,
            choke_said: false,
            moved: None,
            silent: false,
            silence_changed: false,
            _charge: charge,
        })
    }

    /// Input is scoped by the ratchet session. A stream ID alone is never
    /// enough to inject data, acknowledge bytes or close a connection.
    pub async fn input(&mut self, env: &mut impl Env, peer: DestHash, data: Bytes) -> Result<()> {
        self.active()?;
        if data.len() > wire::MAX_DATA {
            return Err(wire::Error::Size.into());
        }
        let local = self.local.hash();
        let seconds = env
            .wall()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Clock)?
            .as_secs();
        // ACK processing must still release outstanding sends when all
        // stream bytes are committed. Only retained data uses that pool.
        // One job decodes and verifies within the decoding scratch; the
        // stream's stored key, found by the decoded IDs, is needed only
        // by a signed packet without a key of its own, verified in a
        // second job.
        let (from, to, send, remote, checked) = self
            .workers
            .run_wait(self.generation, 96 * 1024, move || {
                let frame = wire::decode(&data)?;
                let ids = (frame.from_port, frame.to_port);
                let (send, remote) = (frame.send_id(), frame.receive_id());
                let checked = if frame.needs_key() {
                    Checked::Break(frame)
                } else {
                    // Without a stored key `verify` skips only its owner
                    // check, which `identify` makes: the stream's key is
                    // its peer's.
                    Checked::Continue(frame.verify(peer, local, None, seconds))
                };
                Ok::<_, wire::Error>((ids.0, ids.1, send, remote, checked))
            })
            .await
            .map_err(|_| Error::Worker)?
            .value?;
        let known = self
            .identify(peer, send, remote, from, to)?
            .map(|id| self.flows[&id].verifier.clone());
        let received = match checked {
            Checked::Continue(received) => received?,
            Checked::Break(frame) => {
                self.workers
                    .run_wait(self.generation, VERIFY_SCRATCH, move || {
                        frame.verify(peer, local, known.as_ref(), seconds)
                    })
                    .await
                    .map_err(|_| Error::Worker)?
                    .value?
            }
        };
        self.decoded(env, peer, Decoded { received, from, to })
    }

    fn identify(
        &self,
        peer: DestHash,
        send: u32,
        remote: u32,
        from: u16,
        to: u16,
    ) -> Result<Option<u32>> {
        let id = match send {
            0 => self.incoming.get(&(peer, remote)).copied(),
            id => Some(id),
        };
        if let Some(id) = id {
            let flow = self.flows.get(&id).ok_or(Error::Unknown)?;
            if flow.peer != peer
                || flow.from != to
                || flow.to != from
                || (flow.remote != 0 && flow.remote != remote && remote != 0)
            {
                return Err(Error::Peer);
            }
        }
        Ok(id)
    }

    pub(crate) fn decoded(
        &mut self,
        env: &mut impl Env,
        peer: DestHash,
        decoded: Decoded,
    ) -> Result<()> {
        let out = self.take(env, peer, decoded);
        self.report(env);
        out
    }

    fn take(&mut self, env: &mut impl Env, peer: DestHash, decoded: Decoded) -> Result<()> {
        self.active()?;
        self.drain_receipts();
        let Decoded { received, from, to } = decoded;
        let span = window::span_for(received.resend_delay);
        let packet = received.packet;
        let remote = packet.receive_id;
        let id = self.identify(peer, packet.send_id, remote, from, to)?;
        let now = env.now();
        self.turn = Some(now);
        if let Some(id) = id {
            if packet.reset {
                self.counts.stream(StreamEvent::ResetReceived);
                self.tally.reset_received();
                self.remove(id, StreamEnd::Reset);
                return Ok(());
            }
            let flow = self.flows.get_mut(&id).unwrap();
            // An opening stream takes the peer's SYN, or its signed CLOSE
            // numbered 0 when it sent nothing first. The proto layer has
            // verified that CLOSE against the destination we dialled.
            let closed_first = packet.close && packet.seq == 0;
            if remote == 0 || (flow.remote == 0 && !packet.syn && !closed_first) {
                return Err(Error::Peer);
            }
            let opening = flow.remote == 0;
            if opening {
                if flow.tx.next == 0 {
                    return Err(Error::Sequence);
                }
                if packet.syn {
                    flow.tx.span = span;
                }
                match received.signer {
                    Some(signer) => flow.verifier = signer,
                    None if closed_first => {}
                    None => return Err(Error::Peer),
                }
            }
            let before = flow.tx.delivered;
            let migrated = flow.tx.migrated_acks;
            let undone = flow.tx.undone;
            if let Some(limits) = &mut flow.limits {
                limits.heard();
            }
            let received = flow.input(packet, now, &self.budget);
            // Once the SYN is acknowledged only the FIN may need signing.
            if flow.tx.syn_acked()
                && flow.signed.bytes() > FIN_BYTES
                && let Some(signed) = Arc::get_mut(&mut flow.signed)
                && let Ok(fin) = signed.take(FIN_BYTES)
            {
                flow.signed = Arc::new(fin);
            }
            if flow.tx.undone != undone {
                self.counts.stream(StreamEvent::TimeoutUndone);
            }
            flow.report(&mut self.tally);
            // An established stream can process the peer's ACK even if
            // another waiter claims the freed bytes before rx does.
            if received.is_ok()
                || (!opening
                    && matches!(received, Err(Error::Budget(_) | Error::Held | Error::Ended)))
            {
                if flow.tx.delivered != before {
                    if let Some(limits) = &mut flow.limits {
                        limits.advanced();
                    }
                    self.pacing.feedback(
                        &mut flow.lane,
                        now,
                        pacing::Delivery {
                            bytes: flow.tx.delivered - before,
                            newest: flow.tx.newest_acked,
                            rtt: flow.tx.rtt_sample,
                        },
                    );
                } else if flow.tx.migrated_acks != migrated {
                    self.pacing.migrated_progress(&mut flow.lane, now);
                }
                self.ready.push(id);
            }
            received?;
            flow.idle = now + IDLE;
            if opening {
                self.counts.stream(StreamEvent::Answered);
                if closed_first {
                    self.counts.stream(StreamEvent::ClosedAtZero);
                }
                if let Some(at) = flow.syn_at.take() {
                    let wait = now.saturating_duration_since(at);
                    self.counts.answered_after(wait);
                }
                self.completed.push_back(id);
            }
        } else {
            if !packet.syn {
                return Err(Error::Unknown);
            }
            let limit = self.limit();
            if self.listener.is_none_or(|port| port != 0 && port != to)
                || self.flows.len() >= limit
                || self.incoming.len() >= limit.div_ceil(2)
                || self.per_peer.get(&peer).map_or(0, |peer| peer.ids.len()) >= PER_PEER / 2
            {
                self.counts.stream(StreamEvent::IncomingRefused);
                self.queue_reset(Reply {
                    peer,
                    from: to,
                    to: from,
                    remote,
                    local: 0,
                    cause: crate::events::ResetCause::Refused,
                });
                return Ok(());
            }
            let signer = received.signer.ok_or(Error::Peer)?;
            let mut this = self.hold_slots()?;
            let mut flow = this.allocate(env, signer, to, from)?;
            flow.tx.span = span;
            flow.input(packet, now, &this.budget)?;
            this.join(&mut flow)?;
            let id = flow.id;
            flow.backlog = Some((now, id));
            this.counts.stream(StreamEvent::IncomingAccepted);
            this.backlog.insert((now, id));
            this.incoming.insert((peer, remote), id);
            this.flows.insert(id, Box::new(flow));
            this.ready.push(id);
        }
        Ok(())
    }

    // Charges the transient slots and the reserve when the address's first
    // stream joins. The guard gives them back when it drops unless a stream
    // was inserted through it, so a join that fails partway holds nothing.
    fn hold_slots(&mut self) -> Result<Slots<'_>> {
        let mut slots = Slots(self);
        slots.hold_transient()?;
        if slots.reserve.is_empty() {
            slots.reserve = Arc::new(Reserve::new(&slots.budget)?);
        }
        Ok(slots)
    }

    fn hold_transient(&mut self) -> Result<()> {
        if self.transient.is_none() {
            self.transient = Some(Arc::new(
                self.budget
                    .charge(Class::Control, TRANSIENT_SLOTS * ACK_BYTES)?,
            ));
        }
        Ok(())
    }

    // Gives the reserve back once the last stream left, and the transient
    // slots once no reset waits either. Packets still out keep their slot's
    // bytes until they are sent.
    fn release_slots(&mut self) {
        if self.flows.is_empty() {
            self.reserve = Arc::default();
            if self.rejects.is_empty() {
                self.transient = None;
            }
        }
    }

    fn queue_reset(&mut self, reply: Reply) {
        let charge = match self.rejects.len() {
            n if n < PER_SIXTEEN => None,
            n if n < per_limit(self.limit()) => {
                match self.budget.charge(Class::Control, REPLY_BYTES) {
                    Ok(charge) => Some(charge),
                    Err(_) => return,
                }
            }
            _ => return,
        };
        // A reset that cannot be sent is not queued.
        if self.hold_transient().is_err() {
            return;
        }
        self.rejects.push_back((reply, charge));
        self.ready.notify.notify_one();
    }

    fn reject(&mut self, id: u32, cause: crate::events::ResetCause) {
        if let Some(flow) = self.flows.get(&id) {
            self.queue_reset(Reply {
                peer: flow.peer,
                from: flow.from,
                to: flow.to,
                remote: flow.remote,
                local: id,
                cause,
            });
        }
        self.remove(id, StreamEnd::Aborted);
    }

    fn remove(&mut self, id: u32, end: StreamEnd) {
        if let Some(mut flow) = self.flows.remove(&id) {
            if flow.remote == 0 {
                self.tally.open_failed(match end {
                    StreamEnd::Reset => OpenFailure::Reset,
                    StreamEnd::TimedOut | StreamEnd::Idle => OpenFailure::TimedOut,
                    StreamEnd::Invalid => OpenFailure::Invalid,
                    StreamEnd::Closed | StreamEnd::Aborted => OpenFailure::Abandoned,
                });
            } else {
                self.tally
                    .closed(end, flow.sent_bytes + flow.rx.taken, flow.tx.smoothed());
            }
            let error = match end {
                StreamEnd::Closed => None,
                StreamEnd::Reset => Some(ErrorKind::ConnectionReset),
                StreamEnd::Aborted => Some(ErrorKind::ConnectionAborted),
                StreamEnd::Idle | StreamEnd::TimedOut => Some(ErrorKind::TimedOut),
                StreamEnd::Invalid => Some(ErrorKind::InvalidData),
            };
            if let (Some((limit, since)), Some(turn)) = (flow.held, self.turn) {
                self.scheduler.held[limit as usize] += turn.saturating_duration_since(since);
            }
            self.scheduler.remove(id, flow.peer);
            self.pacing.release(&mut flow.lane);
            if self.flows.is_empty() {
                self.pacing.idle();
            }
            let entry = self.per_peer.get_mut(&flow.peer).unwrap();
            debug_assert_eq!(entry.ids[flow.peer_slot], id);
            if entry.ids.len() <= pacing::LEASES {
                drop(entry.charge.take(pacing::LEASE_METER_BYTES));
            }
            entry.ids.swap_remove(flow.peer_slot);
            shrink::trim(&mut entry.ids);
            if let Some(&moved) = entry.ids.get(flow.peer_slot) {
                self.flows.get_mut(&moved).unwrap().peer_slot = flow.peer_slot;
            }
            if entry.ids.is_empty() {
                self.per_peer.remove(&flow.peer);
                self.held.remove(&flow.peer);
                self.peer_changes.push(flow.peer, Liveness::Last);
            }
            if flow.remote == 0 {
                self.completed.push_back(id);
                self.ready.notify.notify_one();
            }
            self.timers.release(flow.timer);
            if self.flows.is_empty() {
                self.timers.reset();
            }
            if let Some(key) = flow.backlog {
                self.backlog.remove(&key);
            }
            if self.incoming.get(&(flow.peer, flow.remote)) == Some(&id) {
                self.incoming.remove(&(flow.peer, flow.remote));
            }
            flow.mail.retire(error);
            shrink::trim(&mut self.flows);
            shrink::trim(&mut self.per_peer);
            shrink::trim(&mut self.held);
            shrink::trim(&mut self.incoming);
            self.release_slots();
        }
    }

    /// Called by the owning address before its route generation changes.
    pub fn revoke(&mut self) {
        self.revoked = true;
        self.listener = None;
        self.rejects.clear();
        self.pacing = pacing::Pacing::new(self.budget.clone());
        self.reserve = Arc::default();
        self.transient = None;
        for (_, flow) in self.flows.drain() {
            self.scheduler.remove(flow.id, flow.peer);
            self.timers.release(flow.timer);
            if flow.remote == 0 {
                self.completed.push_back(flow.id);
            }
            flow.mail.retire(Some(ErrorKind::ConnectionAborted));
        }
        self.timers.reset();
        self.backlog.clear();
        self.incoming.clear();
        for (peer, _) in self.per_peer.drain() {
            self.peer_changes.push(peer, Liveness::Last);
        }
        self.ready.notify.notify_one();
    }
}

impl Drop for Streams {
    fn drop(&mut self) {
        self.revoke();
    }
}
