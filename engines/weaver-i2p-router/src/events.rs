// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the router did, as one closed set of typed events handed to the
//! host through [`Env::emit`](crate::Env::emit). An event names no router,
//! destination or tunnel: at most a direction, a transport, a position, a
//! count or a duration. Paths that run per packet emit nothing; they count.

pub use crate::{
    RouteFault,
    budget::Class,
    driver::IssueReason,
    driver::metrics::{Discard, FirstFragment, Ssu2Discard},
    recovery::Decline,
};
pub use weaver_i2p_proto::{
    session::{LeaseSetType, Missed, Refusal as LeaseRefusal},
    termination::Termination,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Reseed(Reseed),
    Link(Link),
    NetDb(NetDb),
    Build(Build),
    Garlic(Garlic),
    Inbound(Inbound),
    Lease(LeaseSet),
    Tunnel(Tunnel),
    Budget(Budget),
    Stream(Stream),
    Datagram(Datagram),
}

/// Events held by a part of the router that has no env at hand, until its
/// owner hands them to [`Env::emit`](crate::Env::emit). It keeps at most
/// [`Outbox::LIMIT`]; past that it drops the newest, so an owner that
/// never flushes costs a fixed few hundred bytes.
#[derive(Default)]
pub(crate) struct Outbox(Vec<Event>);

impl Outbox {
    pub(crate) const LIMIT: usize = 64;

    pub(crate) fn emit(&mut self, event: Event) {
        if self.0.len() < Self::LIMIT {
            self.0.push(event)
        }
    }

    #[cfg(test)]
    pub(crate) fn take(&mut self) -> Vec<Event> {
        std::mem::take(&mut self.0)
    }

    pub(crate) fn flush(&mut self, env: &impl crate::Env) {
        for event in self.0.drain(..) {
            env.emit(&event)
        }
    }
}

// ---- reseed --------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reseed {
    /// One source failed in a pass. `position` is its one-based place in
    /// the accepted list.
    SourceFailed { position: u8, reason: IssueReason },
    /// A pass ended.
    Finished {
        outcome: Pass,
        /// Sources fetched, whatever their outcome.
        tried: u16,
        /// Sources that added at least one record.
        productive: u16,
        /// Records added or changed.
        imported: u32,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pass {
    Imported,
    /// Too few sources gave records.
    Failed,
}

// ---- links ---------------------------------------------------------------

/// The transport of a link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Transport {
    Ntcp2,
    Ssu2,
}

impl Transport {
    pub(crate) fn other(self) -> Self {
        match self {
            Self::Ntcp2 => Self::Ssu2,
            Self::Ssu2 => Self::Ntcp2,
        }
    }
}

/// Whether a dial was the first to a router or the one made after the
/// other transport failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Attempt {
    First,
    Fallback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Link {
    /// A dial started.
    Dialing {
        transport: Transport,
        attempt: Attempt,
    },
    /// A dial ended. `ms` runs from its start.
    Dialed {
        transport: Transport,
        attempt: Attempt,
        ms: u32,
        result: Dial,
    },
    /// A link that was up ended.
    Ended {
        transport: Transport,
        reason: LinkError,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dial {
    Linked,
    Failed(LinkError),
}

/// Why a dial failed or a link ended, for either transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LinkError {
    /// The route beneath the router is down or changed, or refused the
    /// socket.
    Route(RouteFault),
    /// No usable address.
    Address,
    /// The link admission limit was reached.
    Busy,
    /// Verification work was unavailable.
    Worker,
    /// A memory budget refused.
    Budget,
    /// The handshake ran out of time.
    Expired,
    /// The peer closed without a reason.
    Closed,
    /// The socket failed.
    Io,
    /// NTCP2: the router limits were invalid.
    Limits,
    /// NTCP2: the peer's record or signature was invalid.
    Signature,
    /// NTCP2: the peer was not the router dialled.
    Identity,
    /// NTCP2: the peer is on another network.
    Network,
    /// NTCP2: the clock or the record's date was out of range.
    Date,
    /// NTCP2: a handshake was replayed.
    Replay,
    /// NTCP2: data arrived before the handshake ended.
    EarlyData,
    /// NTCP2: the handshake failed.
    Handshake,
    /// NTCP2: a frame was invalid.
    Frame,
    /// SSU2: a datagram send failed.
    Send,
    /// SSU2: a datagram was invalid.
    Packet,
    /// SSU2: link capacity was exhausted.
    Full,
    /// SSU2: negotiation failed.
    Negotiation,
    /// SSU2: the data phase failed.
    Data,
    /// SSU2: no socket could start the dial.
    Unstarted,
    /// SSU2: no introducer relayed the dial.
    Introduction,
    /// The peer sent a Termination.
    Terminated(Termination),
    /// No traffic for the idle limit.
    Idle,
    /// An authenticated link from the same router replaced it.
    Replaced,
    /// The router stopped.
    Shutdown,
}

impl LinkError {
    pub(crate) fn of_tcp(error: &crate::tcp::Error) -> Self {
        use crate::tcp::Error;
        match error {
            Error::Limits => Self::Limits,
            Error::Route(fault) => Self::Route(*fault),
            Error::Address => Self::Address,
            Error::Signature => Self::Signature,
            Error::Identity => Self::Identity,
            Error::Network => Self::Network,
            Error::Date => Self::Date,
            Error::Replay => Self::Replay,
            Error::EarlyData => Self::EarlyData,
            Error::Busy => Self::Busy,
            Error::Worker => Self::Worker,
            Error::Closed => Self::Closed,
            Error::Expired => Self::Expired,
            Error::Io(_) => Self::Io,
            Error::Budget(_) => Self::Budget,
            Error::Handshake(_) => Self::Handshake,
            Error::Frame(_) => Self::Frame,
        }
    }

    pub(crate) fn of_udp(error: &crate::udp::Error) -> Self {
        use crate::udp::Error;
        match error {
            Error::Socket => Self::Io,
            Error::Send => Self::Send,
            Error::Route(fault) => Self::Route(*fault),
            Error::Address | Error::Endpoint(_) => Self::Address,
            Error::Packet => Self::Packet,
            Error::Full => Self::Full,
            Error::Handshake => Self::Handshake,
            Error::Negotiation(_) => Self::Negotiation,
            Error::Data(_) => Self::Data,
            Error::Closed(reason) => Self::Terminated(*reason),
            Error::Expired => Self::Expired,
            Error::Idle => Self::Idle,
            Error::Replaced => Self::Replaced,
            Error::Worker => Self::Worker,
            Error::Shutdown => Self::Shutdown,
            Error::Budget(_) => Self::Budget,
        }
    }
}

// ---- netDb ---------------------------------------------------------------

/// What a lookup asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LookupKind {
    /// A router record named by a referral.
    Router,
    /// A random key, for the routers near it.
    Exploratory,
}

/// Where a router record came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RecordSource {
    /// Sent to us over a link.
    Direct,
    /// The answer to one of our lookups.
    Lookup,
    /// A reseed file.
    Reseed,
}

/// Why a router record was not taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Refusal {
    /// Malformed or badly signed.
    Record,
    /// Another network's.
    Network,
    /// Outside the freshness window.
    Date,
    /// The directory is full.
    Full,
    /// A memory budget refused.
    Budget,
    /// No request was waiting for it.
    Unsolicited,
    /// Verification work was unavailable, or the route changed.
    Unavailable,
}

impl Refusal {
    pub(crate) fn of(error: &crate::directory::Error) -> Self {
        use crate::directory::Error;
        match error {
            Error::Record | Error::Link(_) => Self::Record,
            Error::Network => Self::Network,
            Error::Date => Self::Date,
            Error::Full | Error::Selection => Self::Full,
            Error::Budget(_) => Self::Budget,
            Error::Unsolicited => Self::Unsolicited,
            Error::Route | Error::Worker => Self::Unavailable,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetDb {
    /// A lookup was sent to a floodfill.
    LookupSent { kind: LookupKind },
    /// A lookup ended. `ms` runs from its send.
    LookupEnded {
        kind: LookupKind,
        ms: u32,
        result: Lookup,
    },
    /// A router record arrived.
    Record {
        source: RecordSource,
        result: Admission,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    /// The record came back.
    Found,
    /// The floodfill named other floodfills instead.
    Referred,
    /// The answer was unusable.
    Refused(Refusal),
    /// No answer in time.
    TimedOut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// A new or newer record.
    Added,
    /// A record no newer than the one held.
    Unchanged,
    Refused(Refusal),
}

// ---- tunnel builds -------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Direction {
    Inbound,
    Outbound,
}

/// Which pool a tunnel serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Pool {
    /// The router's own: lookups, tests and building.
    Exploratory,
    /// A destination's.
    Client,
}

/// The hop next to us, the one our build request leaves on or arrives
/// from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Near {
    /// Already linked when the build was sent, on this transport.
    Linked(Transport),
    /// Dialled for the build.
    Dialled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Build {
    pub direction: Direction,
    pub pool: Pool,
    pub hops: u8,
    pub near: Near,
    /// From send to reply, or to giving up.
    pub ms: u32,
    pub result: Built,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Built {
    Built,
    /// The first hop, in path order from 1, that refused, and its class.
    Refused {
        at: u8,
        class: Decline,
    },
    /// No reply in time.
    Unanswered,
}

// ---- garlic sessions ----------------------------------------------------

/// Which end began a session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Local,
    Remote,
}

/// How far a session had come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionPhase {
    /// Our new-session message is out, unanswered.
    Opening,
    /// A peer's new-session message is held, not yet answered.
    Answering,
    Active,
}

/// Why a session to a peer with a live stream was replaced before its
/// inactivity limit: what showed that one end can no longer read the
/// other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stall {
    /// Nothing opened on it while our messages went out unanswered.
    Unanswered,
    /// Nothing opened on it, and garlic no session could open reached the
    /// address since it last read: the peer's tags may lie past our window.
    Unreadable,
}

/// The life of one end-to-end session. A message the router could not
/// open is counted, not emitted: its causes arrive in
/// [`Inbound::Discarded`] as `NoSession`, `LaterReply`,
/// `SessionFailed` and `Replayed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Garlic {
    /// A handshake began: our new-session message went out, or a peer's
    /// opened.
    Opened { by: Side },
    /// The handshake finished. `ms` runs from its first message to the
    /// session's first key, at the router's one-second clock.
    Established { by: Side, ms: u32 },
    /// A send on a session silent past its inactivity limit opened a new
    /// session instead.
    Restarted,
    /// A send to a peer with a live stream found its session stalled and
    /// opened a new session early.
    Stalled { cause: Stall },
    /// A session's timer ran out.
    Expired { phase: SessionPhase },
    /// A session could not go on: it ran out of tags or key ids, or a
    /// new tag collided with another session's, which ends it.
    Exhausted,
    /// The peer ended the session.
    Terminated,
    /// A session was ended to make room for another.
    Displaced,
    /// A session's key step waits for memory: the message went out on its
    /// current keys.
    StepDeferred,
}

// ---- inbound data: bounded-rate deltas --------------------------------------

/// What arrived since the last report, sent at most once per report
/// interval and only for counts that moved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Inbound {
    /// Stream messages delivered to addresses.
    Delivered { bytes: u64 },
    Discarded {
        reason: Discard,
        messages: u32,
        bytes: u64,
    },
    /// Partial tunnel messages that expired, by first fragment.
    FragmentExpired { first: FirstFragment, count: u32 },
    /// Partial SSU2 messages, or fragments to send, dropped.
    Ssu2Dropped { reason: Ssu2Discard, count: u32 },
    /// Bytes that arrived on inbound tunnels kept only to drain after
    /// their replacement.
    Drained { bytes: u64 },
}

// ---- lease sets -------------------------------------------------------------

/// Why our lease set went out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    /// A new set of inbound tunnels, or the destination's first.
    Paths,
    /// The previous store was not acknowledged.
    Unconfirmed,
    /// A verification lookup did not find it.
    VerifyFailed,
}

/// Why a verification lookup of our lease set failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VerifyMiss {
    /// The floodfill answered that it holds no such lease set.
    NotFound,
    /// None of the floodfills asked answered in its time.
    Unanswered,
    /// The floodfill sent a lease set other than the one stored.
    Different,
}

/// Where a peer's lease set came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseSource {
    /// Carried in the peer's own garlic.
    Garlic,
    /// A floodfill answered our lookup.
    Lookup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseSet {
    Published {
        trigger: Trigger,
    },
    /// A floodfill acknowledged the store, `ms` after it went out.
    Confirmed {
        ms: u32,
    },
    Unconfirmed,
    /// A floodfill not sent the store returned it, `ms` after the store
    /// went out.
    Verified {
        ms: u32,
    },
    VerifyFailed {
        cause: VerifyMiss,
    },
    /// A peer's lease set was learned or replaced.
    PeerUpdated {
        source: LeaseSource,
    },
    /// A lookup of a peer's lease set ended.
    Lookup(LeaseLookup),
}

/// How a lookup of a peer's lease set ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookupEnd {
    Found,
    /// It ended without a usable lease set, for this cause.
    Missed(Missed),
    /// No tunnel was there to send it through.
    NoTunnels,
    /// It was not sent: lookups for the peer missed three times within two
    /// minutes, the last for this cause.
    Cached(Missed),
}

/// One lookup of a peer's lease set, from its request to its end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseLookup {
    pub end: LookupEnd,
    /// From the request to the end.
    pub ms: u32,
    /// Floodfills asked.
    pub asked: u8,
    /// Floodfills among them that another floodfill named.
    pub referred: u8,
    /// Queries that lapsed unanswered; each ranks its floodfill after the
    /// others for a while.
    pub lapsed: u8,
    /// Answers that came after their query lapsed, and were used.
    pub late: u8,
}

// ---- tunnel life ------------------------------------------------------------

/// Why a built tunnel left service before its end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Removal {
    /// It failed its tests.
    TestFailed,
    /// A newer tunnel replaced it.
    Surplus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tunnel {
    /// A test came back over a pair of tunnels.
    TestPassed,
    /// A tunnel's test went unanswered once; a second miss fails it.
    TestMissed { direction: Direction },
    /// A tunnel was taken out of service. An inbound one may go on
    /// receiving until its stated end; `draining` says so.
    Removed {
        direction: Direction,
        reason: Removal,
        draining: bool,
    },
    /// A built tunnel reached its end.
    Expired { direction: Direction },
}

// ---- memory budget ----------------------------------------------------------

/// Refusals since the last report, sent like [`Inbound`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Budget {
    /// A class refused a charge after a report interval with none.
    Exhausted {
        class: Class,
    },
    Refused {
        class: Class,
        count: u32,
    },
}

// ---- streams ----------------------------------------------------------------

/// Why a stream we opened never got an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenFailure {
    /// Our SYN ran out of repeats.
    TimedOut,
    /// The peer reset it.
    Reset,
    /// The dialler gave it up.
    Abandoned,
    /// The peer's answer was not one the stream can take.
    Invalid,
}

/// How a dial the address took ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DialEnd {
    /// The stream opened and went to the caller.
    Opened,
    /// The address's dial table was full.
    Full,
    /// No room was left to promise the peer's sessions.
    Sessions,
    /// The peer's lease set could not be had; its lookup says why.
    Lease,
    /// The address's stream table refused the open.
    Refused,
    /// The deadline passed before the SYN went out.
    NoReply,
    /// The SYN went out and no answer opened the stream.
    Unanswered,
    /// The caller left before the answer.
    Left,
}

/// Why we reset a stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetCause {
    /// A peer's open found no listener on its port, or no room.
    Refused,
    /// The local end gave up a stream the peer had heard of.
    Abandoned,
    /// A peer's open waited too long to be accepted.
    Unaccepted,
    /// The listener closed with the stream waiting to be accepted.
    ListenerClosed,
}

/// How a stream ended. A route change ends every stream of the address
/// at once and is not reported per stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamEnd {
    /// Both sides closed it.
    Closed,
    /// The peer reset it.
    Reset,
    /// The local end gave it up.
    Aborted,
    /// Nothing moved on it past its idle limit.
    Idle,
    /// A packet ran out of repeats.
    TimedOut,
    /// The peer sent what the stream cannot take.
    Invalid,
}

/// Which rule found packets lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LossRule {
    /// A later packet was acknowledged a round trip and the reordering
    /// window ago.
    Time,
    /// The same, shown by the answer to a tail probe.
    Tail,
}

/// Which half of a stream's path changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathHalf {
    /// The outbound tunnel.
    Local,
    /// The peer's lease.
    Remote,
    Both,
}

/// Why a stream left its path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MoveCause {
    /// A timeout with no answer since the path was taken.
    Timeout,
    /// Repairs without delivery for a while.
    Stalled,
    /// Between flights, to an idle path beside a shared one.
    Spread,
    /// The tunnel or the lease left, or the lease is near its end.
    Gone,
}

/// Which resend of what a stream acknowledged moved its ACKs to the next
/// tunnel and lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckMove {
    /// The peer resent the last packet in order.
    Last,
    /// The peer resent a packet at or below the one it resent before.
    Earlier,
}

/// What a stream's sender met, apart from how it ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamSignal {
    /// We asked the peer to stop sending, as our buffer filled.
    ChokeSent,
    /// The peer asked us to stop sending.
    ChokeReceived,
    /// The retransmission timer fired.
    Timeout,
    /// The last packet went again to draw an ACK.
    TailProbe,
    /// The path went silent and admits only probes.
    BlackoutEntered,
    /// A silent path answered again.
    BlackoutLeft,
    /// A packet returned to its stream unsealed, as its path was withdrawn.
    PathWithdrawn,
}

/// What held a stream's next send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendLimit {
    /// The application had queued nothing.
    App,
    /// The peer had not answered the SYN.
    Opening,
    /// The peer choked the stream.
    Choke,
    /// The path controller's cap on bytes in flight.
    Window,
    /// The peer accepted no sequence further past its lowest missing one.
    Ring,
    /// No usable outbound tunnel or lease.
    Path,
    /// The dispatch queue to the tunnel layer was full.
    Receipts,
    /// The outbound tunnel's meter.
    Local,
    /// The remote lease's meter.
    Lease,
    /// Both meters at once.
    Tied,
    /// A silent path admitted only its next probe.
    Probe,
    /// A packet was admitted, until the next limit.
    Sending,
}

/// A stream taking a path, or losing its last one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathChange {
    /// A stream with no path took a tunnel and a lease.
    Chosen,
    /// A stream lost its path and found no other.
    Left,
}

/// Upper bounds, in bytes both ways, of the size buckets closed streams
/// are counted in. The last bucket is open.
pub const STREAM_SIZE_BOUNDS_BYTES: [u64; 8] = [
    1 << 10,
    16 << 10,
    256 << 10,
    1 << 20,
    16 << 20,
    256 << 20,
    1 << 30,
    16 << 30,
];

/// Upper bounds, in milliseconds, of the buckets closed streams' smoothed
/// round trips are counted in. The last bucket is open.
pub const ROUND_TRIP_BOUNDS_MS: [u32; 11] = [
    50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 20_000, 30_000, 60_000,
];

/// The streams of one address, counted, not sent per stream: each count
/// is sent at most once per report interval, and only while it moves. A
/// report holds at most one event per label set, and goes straight to the
/// environment, past the event outbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stream {
    /// `count` streams ended this way, moving `bytes` of data both ways
    /// between them.
    Closed {
        end: StreamEnd,
        count: u32,
        bytes: u64,
    },
    /// `count` closed streams moved up to the bound at `bucket` of
    /// [`STREAM_SIZE_BOUNDS_BYTES`], or past the last.
    Sized {
        bucket: u8,
        count: u32,
    },
    /// `count` closed streams had a smoothed round trip up to the bound at
    /// `bucket` of [`ROUND_TRIP_BOUNDS_MS`], or past the last, summing
    /// `sum_ms`.
    RoundTrip {
        bucket: u8,
        count: u32,
        sum_ms: u64,
    },
    OpenFailed {
        cause: OpenFailure,
        count: u32,
    },
    /// `count` dials ended this way.
    Dialled {
        end: DialEnd,
        count: u32,
    },
    ResetSent {
        cause: ResetCause,
        count: u32,
    },
    ResetReceived {
        count: u32,
    },
    Signal {
        signal: StreamSignal,
        count: u32,
    },
    /// ACKs or timers found packets lost `count` times, `packets` in all.
    Lost {
        rule: LossRule,
        count: u32,
        packets: u64,
    },
    PathMoved {
        half: PathHalf,
        cause: MoveCause,
        count: u32,
    },
    /// Resends of what streams had acknowledged moved their ACKs to the
    /// next tunnel and lease `count` times.
    AckMoved {
        cause: AckMove,
        count: u32,
    },
    /// Streams were held by `limit` for `ms` between them, counted until
    /// each change of limit.
    Held {
        limit: SendLimit,
        ms: u64,
    },
    Path {
        change: PathChange,
        count: u32,
    },
}

// ---- datagrams ---------------------------------------------------------------

/// Why a datagram was not sent or not delivered to its port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DatagramLoss {
    /// A kind the port it was sent to does not take. No port takes
    /// Datagram2 or Datagram3.
    Unexpected,
    /// The payload did not open, or a Datagram1 was misshapen.
    Malformed,
    /// A Datagram1 whose signature does not verify.
    Forged,
    /// A Datagram1 from a signature type other than Ed25519 or DSA.
    Signer,
    /// A Datagram1 signed by a destination other than the one whose session
    /// carried it: a copy another destination sent on.
    Relayed,
    /// No port is bound where it was sent.
    Unbound,
    /// The port's queue was full.
    Full,
    /// The memory budget refused it.
    Budget,
    /// No lease set, or no session or path to the destination.
    Unreachable,
    /// Too many sends were already waiting for lease sets.
    Busy,
}

/// Datagram ports and what moved through them. Datagrams are counted, not
/// sent as events: each count is sent at most once per report interval,
/// and only while datagrams move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Datagram {
    Bound,
    Unbound,
    Moved { sent: u32, received: u32 },
    Dropped { loss: DatagramLoss, count: u32 },
}

// ---- label sets ----------------------------------------------------------

/// A closed set of label values. `VALUES` lists every value once, in id
/// order, so a host can size a counter array by `VALUES.len()` and index
/// it by `id`. Values that carry a number the host does not label (an
/// unnamed termination code, the cause behind a cached miss) share one id.
pub trait Label: Copy + Sized + 'static {
    const VALUES: &'static [Self];
    fn id(self) -> usize;
}

macro_rules! fieldless {
    ($($ty:ty => [$($value:ident),+ $(,)?];)+) => {$(
        impl Label for $ty {
            const VALUES: &'static [Self] = &[$(<$ty>::$value),+];
            fn id(self) -> usize {
                self as usize
            }
        }
    )+};
}

fieldless! {
    Transport => [Ntcp2, Ssu2];
    Attempt => [First, Fallback];
    LookupKind => [Router, Exploratory];
    RecordSource => [Direct, Lookup, Reseed];
    Refusal => [Record, Network, Date, Full, Budget, Unsolicited, Unavailable];
    Direction => [Inbound, Outbound];
    Pool => [Exploratory, Client];
    Pass => [Imported, Failed];
    Side => [Local, Remote];
    SessionPhase => [Opening, Answering, Active];
    Stall => [Unanswered, Unreadable];
    Trigger => [Paths, Unconfirmed, VerifyFailed];
    VerifyMiss => [NotFound, Unanswered, Different];
    LeaseSource => [Garlic, Lookup];
    Removal => [TestFailed, Surplus];
    Class => [Control, Links, Streams, Sessions, Reassembly, Directory, Relay];
    RouteFault => [
        Down,
        Refused,
        Ledger,
        Capacity,
        NoPath,
        Egress,
        Proxy,
        ProxyRefused,
        PeerRefused,
        PeerUnreachable,
        TimedOut,
        InUse,
        Inbound,
        Unbound,
    ];
    Discard => [
        Malformed, Expired, UnknownTunnel, EndedTunnel, NotForUs, NoSession, LateAnswer,
        LaterReply, SessionFailed, Replayed, UnknownSender, LeaseSet, Unexpected, Reply, Build,
        Busy, Stopped,
    ];
    FirstFragment => [
        Missing, Garlic, Data, DeliveryStatus, DatabaseStore, DatabaseLookup,
        DatabaseSearchReply, TunnelBuild, TunnelData, TunnelGateway, Other,
    ];
    Ssu2Discard => [
        Expired, Displaced, Memory, Invalid, SendShed, SendExpired, RetryExpired, RetriesExhausted,
    ];
    OpenFailure => [TimedOut, Reset, Abandoned, Invalid];
    DialEnd => [Opened, Full, Sessions, Lease, Refused, NoReply, Unanswered, Left];
    ResetCause => [Refused, Abandoned, Unaccepted, ListenerClosed];
    StreamEnd => [Closed, Reset, Aborted, Idle, TimedOut, Invalid];
    LossRule => [Time, Tail];
    PathHalf => [Local, Remote, Both];
    MoveCause => [Timeout, Stalled, Spread, Gone];
    AckMove => [Last, Earlier];
    StreamSignal => [
        ChokeSent, ChokeReceived, Timeout, TailProbe, BlackoutEntered, BlackoutLeft, PathWithdrawn,
    ];
    SendLimit => [App, Opening, Choke, Window, Ring, Path, Receipts, Local, Lease, Tied, Probe, Sending];
    PathChange => [Chosen, Left];
    DatagramLoss => [
        Unexpected, Malformed, Forged, Signer, Relayed, Unbound, Full, Budget, Unreachable, Busy,
    ];
    Decline => [Probabilistic, Transient, Bandwidth, Critical];
    IssueReason => [
        UnknownSource, RouteDown, Name, NoSuchName, NoAddress, LookupTimedOut, NotValidated,
        AddressRefused, AddressFamily, Connect, Certificate, Status, Redirected, TooLarge, Read,
        Expired, Stale, WrongSigner, InvalidEnvelope, InvalidArchive, Limit, Empty, Duplicate,
    ];
}

impl Label for Termination {
    const VALUES: &'static [Self] = &[
        Self::Normal,
        Self::Received,
        Self::Idle,
        Self::Shutdown,
        Self::DataAead,
        Self::Options,
        Self::SignatureType,
        Self::ClockSkew,
        Self::Padding,
        Self::Framing,
        Self::Payload,
        Self::Request,
        Self::Created,
        Self::Confirmed,
        Self::Timeout,
        Self::RecordSignature,
        Self::StaticKey,
        Self::Banned,
        Self::Token,
        Self::Limits,
        Self::Version,
        Self::Network,
        Self::Replaced,
        Self::Unknown(0),
    ];
    fn id(self) -> usize {
        match self {
            Self::Normal => 0,
            Self::Received => 1,
            Self::Idle => 2,
            Self::Shutdown => 3,
            Self::DataAead => 4,
            Self::Options => 5,
            Self::SignatureType => 6,
            Self::ClockSkew => 7,
            Self::Padding => 8,
            Self::Framing => 9,
            Self::Payload => 10,
            Self::Request => 11,
            Self::Created => 12,
            Self::Confirmed => 13,
            Self::Timeout => 14,
            Self::RecordSignature => 15,
            Self::StaticKey => 16,
            Self::Banned => 17,
            Self::Token => 18,
            Self::Limits => 19,
            Self::Version => 20,
            Self::Network => 21,
            Self::Replaced => 22,
            Self::Unknown(_) => 23,
        }
    }
}

/// The route causes, then the link errors other than a route cause or a
/// received termination, in id order.
const ROUTE_FAULTS: usize = RouteFault::VALUES.len();
const LINK_ERRORS: usize = 26;
const TERMINATIONS: usize = Termination::VALUES.len();

impl Label for LinkError {
    const VALUES: &'static [Self] = &{
        let mut out = [Self::Idle; ROUTE_FAULTS + LINK_ERRORS + TERMINATIONS];
        let mut r = 0;
        while r < ROUTE_FAULTS {
            out[r] = Self::Route(RouteFault::VALUES[r]);
            r += 1;
        }
        let plain = [
            Self::Address,
            Self::Busy,
            Self::Worker,
            Self::Budget,
            Self::Expired,
            Self::Closed,
            Self::Io,
            Self::Limits,
            Self::Signature,
            Self::Identity,
            Self::Network,
            Self::Date,
            Self::Replay,
            Self::EarlyData,
            Self::Handshake,
            Self::Frame,
            Self::Send,
            Self::Packet,
            Self::Full,
            Self::Negotiation,
            Self::Data,
            Self::Unstarted,
            Self::Introduction,
            Self::Idle,
            Self::Replaced,
            Self::Shutdown,
        ];
        let mut i = 0;
        while i < LINK_ERRORS {
            out[ROUTE_FAULTS + i] = plain[i];
            i += 1;
        }
        let mut t = 0;
        while t < TERMINATIONS {
            out[ROUTE_FAULTS + LINK_ERRORS + t] = Self::Terminated(Termination::VALUES[t]);
            t += 1;
        }
        out
    };
    fn id(self) -> usize {
        match self {
            Self::Route(fault) => fault.id(),
            Self::Address => ROUTE_FAULTS,
            Self::Busy => ROUTE_FAULTS + 1,
            Self::Worker => ROUTE_FAULTS + 2,
            Self::Budget => ROUTE_FAULTS + 3,
            Self::Expired => ROUTE_FAULTS + 4,
            Self::Closed => ROUTE_FAULTS + 5,
            Self::Io => ROUTE_FAULTS + 6,
            Self::Limits => ROUTE_FAULTS + 7,
            Self::Signature => ROUTE_FAULTS + 8,
            Self::Identity => ROUTE_FAULTS + 9,
            Self::Network => ROUTE_FAULTS + 10,
            Self::Date => ROUTE_FAULTS + 11,
            Self::Replay => ROUTE_FAULTS + 12,
            Self::EarlyData => ROUTE_FAULTS + 13,
            Self::Handshake => ROUTE_FAULTS + 14,
            Self::Frame => ROUTE_FAULTS + 15,
            Self::Send => ROUTE_FAULTS + 16,
            Self::Packet => ROUTE_FAULTS + 17,
            Self::Full => ROUTE_FAULTS + 18,
            Self::Negotiation => ROUTE_FAULTS + 19,
            Self::Data => ROUTE_FAULTS + 20,
            Self::Unstarted => ROUTE_FAULTS + 21,
            Self::Introduction => ROUTE_FAULTS + 22,
            Self::Idle => ROUTE_FAULTS + 23,
            Self::Replaced => ROUTE_FAULTS + 24,
            Self::Shutdown => ROUTE_FAULTS + 25,
            Self::Terminated(reason) => ROUTE_FAULTS + LINK_ERRORS + reason.id(),
        }
    }
}

impl Label for Near {
    const VALUES: &'static [Self] = &[
        Self::Linked(Transport::Ntcp2),
        Self::Linked(Transport::Ssu2),
        Self::Dialled,
    ];
    fn id(self) -> usize {
        match self {
            Self::Linked(transport) => transport.id(),
            Self::Dialled => Transport::VALUES.len(),
        }
    }
}

/// Each miss a lookup ends with, in id order.
const MISSES: [Missed; 10] = [
    Missed::NotFound,
    Missed::NoReply,
    Missed::Refused(LeaseRefusal::Keys),
    Missed::Refused(LeaseRefusal::Invalid),
    Missed::Refused(LeaseRefusal::Expired),
    Missed::Refused(LeaseRefusal::Format(LeaseSetType::Original)),
    Missed::Refused(LeaseRefusal::Format(LeaseSetType::LeaseSet2)),
    Missed::Refused(LeaseRefusal::Format(LeaseSetType::Encrypted)),
    Missed::Refused(LeaseRefusal::Format(LeaseSetType::Meta)),
    Missed::Refused(LeaseRefusal::Format(LeaseSetType::Unknown(0))),
];

fn missed_id(missed: Missed) -> usize {
    match missed {
        Missed::NotFound => 0,
        Missed::NoReply => 1,
        Missed::Refused(LeaseRefusal::Keys) => 2,
        Missed::Refused(LeaseRefusal::Invalid) => 3,
        Missed::Refused(LeaseRefusal::Expired) => 4,
        Missed::Refused(LeaseRefusal::Format(kind)) => match kind {
            LeaseSetType::Original => 5,
            LeaseSetType::LeaseSet2 => 6,
            LeaseSetType::Encrypted => 7,
            LeaseSetType::Meta => 8,
            LeaseSetType::Unknown(_) => 9,
        },
    }
}

/// A cached miss is one value whatever its cause.
impl Label for LookupEnd {
    const VALUES: &'static [Self] = &{
        let mut out = [Self::Found; MISSES.len() + 3];
        let mut i = 0;
        while i < MISSES.len() {
            out[1 + i] = Self::Missed(MISSES[i]);
            i += 1;
        }
        out[MISSES.len() + 1] = Self::NoTunnels;
        out[MISSES.len() + 2] = Self::Cached(Missed::NotFound);
        out
    };
    fn id(self) -> usize {
        match self {
            Self::Found => 0,
            Self::Missed(missed) => 1 + missed_id(missed),
            Self::NoTunnels => MISSES.len() + 1,
            Self::Cached(_) => MISSES.len() + 2,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dense<T: Label + std::fmt::Debug>() {
        for (i, value) in T::VALUES.iter().enumerate() {
            assert_eq!(value.id(), i, "{value:?}");
        }
    }

    #[test]
    fn every_label_set_lists_each_value_once_at_its_id() {
        dense::<Transport>();
        dense::<Attempt>();
        dense::<LookupKind>();
        dense::<RecordSource>();
        dense::<Refusal>();
        dense::<Direction>();
        dense::<Pool>();
        dense::<Pass>();
        dense::<Decline>();
        dense::<IssueReason>();
        dense::<Termination>();
        dense::<LinkError>();
        dense::<Near>();
        dense::<Side>();
        dense::<SessionPhase>();
        dense::<Stall>();
        dense::<Trigger>();
        dense::<LeaseSource>();
        dense::<Removal>();
        dense::<Class>();
        dense::<Discard>();
        dense::<FirstFragment>();
        dense::<Ssu2Discard>();
        dense::<OpenFailure>();
        dense::<DialEnd>();
        dense::<ResetCause>();
        dense::<StreamEnd>();
        dense::<LossRule>();
        dense::<PathHalf>();
        dense::<MoveCause>();
        dense::<AckMove>();
        dense::<StreamSignal>();
        dense::<SendLimit>();
        dense::<PathChange>();
        dense::<DatagramLoss>();
        dense::<LookupEnd>();
        for (i, missed) in MISSES.iter().enumerate() {
            assert_eq!(missed_id(*missed), i);
        }
        assert_eq!(
            LookupEnd::Cached(Missed::NoReply).id(),
            LookupEnd::Cached(Missed::NotFound).id()
        );
        assert_eq!(Discard::VALUES, &Discard::ALL);
        assert_eq!(FirstFragment::VALUES, &FirstFragment::ALL);
        assert_eq!(Ssu2Discard::VALUES, &Ssu2Discard::ALL);
        assert_eq!(Class::VALUES, &Class::ALL);
        assert_eq!(Termination::Unknown(200).id(), Termination::Unknown(0).id());
    }
}
