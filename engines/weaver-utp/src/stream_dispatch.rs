// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// Lifted from librqbit-utp 0.7.0 (Apache-2.0), Copyright (c) the librqbit authors.
// Modified by the Weaver authors, 2026-11-14.

#[cfg(test)]
mod tests;

use std::{
    collections::VecDeque,
    future::Future,
    io::IoSlice,
    net::SocketAddr,
    num::NonZeroUsize,
    pin::Pin,
    sync::{Arc, atomic::Ordering},
    task::Poll,
    time::Duration,
};

use tokio::time::{Instant, Sleep};
use tokio_util::sync::CancellationToken;
use tracing::{Level, debug, debug_span, event, trace, trace_span};

use crate::{
    DatagramSend, Error,
    congestion::{
        DelaySample,
        ledbat::{Ledbat, idle_timeouts},
    },
    constants::{
        ACK_DELAY, FAST_RESENDS_PER_ACK, LOSS_PROBE_MIN_TIMEOUT, MAX_UDP_PAYLOAD,
        RECOVERY_TRACING_LOG_LEVEL, RTTE_TRACING_LOG_LEVEL, SACK_DUP_THRESH, SEQUENCE_HALF_SPACE,
        SYNACK_RESEND_INTERNAL, UTP_HEADER, calc_pipe_expiry,
    },
    delay::DelayTracker,
    ingress::{Event as IngressEvent, Receiver as IngressReceiver, Stop},
    mtu::{SegmentSizes, SegmentSizesConfig, packet_mtu},
    pacer::Pacer,
    raw::{
        Type, UtpHeader,
        selective_ack::{SACK_EXTENSION_HEADER, SACK_MAX_BYTES},
    },
    recovery::Recovery,
    rtte::RttEstimator,
    seq_nr::SeqNr,
    socket::{RetirementGuard, SocketState, ValidatedSocketOpts},
    spawn_utils::task_with_cancel,
    stats::Counter,
    stream::UtpStream,
    stream_rx::{AssemblerAddRemoveResult, UserRx},
    stream_tx::{UserTx, UtpStreamWriteHalf},
    stream_tx_segments::{ExpiredProbe, OnAckResult, SegmentForSending, Segments},
    traits::{Transport, UtpEnvironment},
    utils::update_optional_waker,
};

// After a timer expiry rewound the send point to the head, the packets
// sent before the expiry and not yet resent lie past it. A SACK walk resends
// one of them on its evidence as libtorrent does (v2.0.15
// utp_stream.cpp:1235, 1269, 1352-1355, 3550-3551): lost, at or after the
// fast-resend mark, and the packet the go-back would send next, so the
// go-back's point moves past it with the send and does not send it again.
// Any other packet there ends the walk and waits for the go-back.
fn stops_short_of_go_back(
    seg: &SegmentForSending<'_>,
    last_sent_seq_nr: SeqNr,
    fast_resend_seq_nr: SeqNr,
) -> bool {
    seg.seq_nr().is_after(last_sent_seq_nr)
        && !(seg.is_lost() && seg.seq_nr().is_at_or_after(fast_resend_seq_nr))
}

// A probe that is resent is a probe no more: libtorrent sends don't-fragment
// only on a probe's first send (v2.0.15 utp_stream.cpp:1810-1812), never on a
// resend (:2045-2046), so the resend may arrive fragmented and its delivery
// proves no size. Lost from the head, behind packets that arrived, it was
// too large, and the ceiling falls below it (:1975-1984); lost behind the
// head it may be congestion, and the ceiling stays. Either way its loss
// cuts no window (:1346-1349). Returns whether it was a probe.
fn give_up_resent_probe(
    seg: &mut SegmentForSending<'_>,
    head: Option<SeqNr>,
    segment_sizes: &mut SegmentSizes,
) -> bool {
    if !seg.is_mtu_probe() {
        return false;
    }
    let size = seg.give_up_probe();
    if Some(seg.seq_nr()) == head {
        segment_sizes.on_probe_failed(size);
    }
    true
}

// Why a timer was armed or turned off, for the trace.
#[derive(Clone, Copy, Debug)]
enum TimerReason {
    AckSent,
    TailSent,
    DataSent,
    ReplyOwed,
    BackedOff,
    RtoNothingToSend,
    TailProbeDue,
    WindowBelowSegment,
    AckNothingToSend,
    DelayedAck,
    BufferAtFirstSize,
    Idle,
    NothingToSend,
    DataToSend,
    MtuProbe,
    AckReceived,
    AllAcknowledged,
    TxEmpty,
    NewDataAcknowledged,
    RemoteHeard,
    FinConfirmedHandshake,
    NothingOwed,
    RemoteAdvanced,
    NoTail,
    TimerFirst,
    TailOutstanding,
    PastSynAck,
    SynAckResent,
    StreamAbandoned,
    Initial,
}

impl TimerReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::AckSent => "ACK sent",
            Self::TailSent => "new tail sent",
            Self::DataSent => "data sent",
            Self::ReplyOwed => "expecting reply on ST_DATA",
            Self::BackedOff => "backed off",
            Self::RtoNothingToSend => "RTO expired, but nothing to send",
            Self::TailProbeDue => "tail probe due",
            Self::WindowBelowSegment => "cwnd < mss && sent > 0",
            Self::AckNothingToSend => "delayed ACK expired but nothing to send",
            Self::DelayedAck => "delayed ACK",
            Self::BufferAtFirstSize => "the send buffer is at its first size",
            Self::Idle => "idle",
            Self::NothingToSend => "nothing to send",
            Self::DataToSend => "data to send",
            Self::MtuProbe => "MTU probe is not real RTO",
            Self::AckReceived => "ACK received",
            Self::AllAcknowledged => "all data acknowledged",
            Self::TxEmpty => "TX is empty",
            Self::NewDataAcknowledged => "new data acknowledged",
            Self::RemoteHeard => "remote heard",
            Self::FinConfirmedHandshake => "handshake confirmed by FIN",
            Self::NothingOwed => "the remote owes nothing",
            Self::RemoteAdvanced => "remote advanced",
            Self::NoTail => "no tail to probe",
            Self::TimerFirst => "the timer comes first",
            Self::TailOutstanding => "tail outstanding",
            Self::PastSynAck => "past SYN-ACK",
            Self::SynAckResent => "retransmitted SYN-ACK",
            Self::StreamAbandoned => "both reader and writer are dead",
            Self::Initial => "initial",
        }
    }
}

// What an ACK was put off for, for the trace.
#[derive(Clone, Copy, Debug)]
enum DeferReason {
    PayloadRefused,
    Duplicate,
    Data,
    Fin,
}

impl DeferReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::PayloadRefused => "inbox payload refused",
            Self::Duplicate => "duplicate ST_DATA",
            Self::Data => "ST_DATA received",
            Self::Fin => "ST_FIN received",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VirtualSocketState {
    SynReceived,
    SynAckSent { count: usize },

    Established,

    // The remote sent EOF; our writer remains open.
    CloseWait { remote_fin: SeqNr },

    // We sent FIN, not yet ACKed
    FinWait1 { our_fin: SeqNr },

    // Our fin was ACKed
    FinWait2,

    // Both sides closed, we are waiting for final ACK.
    // After this we just kill the socket.
    LastAck { our_fin: SeqNr, remote_fin: SeqNr },

    // We are fully done, no more packets to be sent or received.
    Closed,
}

impl VirtualSocketState {
    fn is_closed(&self, wait_for_last_ack: bool) -> bool {
        match self {
            VirtualSocketState::Closed => true,
            VirtualSocketState::LastAck { .. } => !wait_for_last_ack,
            VirtualSocketState::SynReceived
            | VirtualSocketState::SynAckSent { .. }
            | VirtualSocketState::Established
            | VirtualSocketState::CloseWait { .. }
            | VirtualSocketState::FinWait1 { .. }
            | VirtualSocketState::FinWait2 => false,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            VirtualSocketState::SynReceived => "syn-received",
            VirtualSocketState::SynAckSent { .. } => "syn-ack-sent",
            VirtualSocketState::Established => "established",
            VirtualSocketState::CloseWait { .. } => "close-wait",
            VirtualSocketState::FinWait1 { .. } => "fin-wait-1",
            VirtualSocketState::FinWait2 => "fin-wait-2",
            VirtualSocketState::LastAck { .. } => "last-ack",
            VirtualSocketState::Closed => "closed",
        }
    }

    fn transition_to_fin_wait_1(&mut self, our_fin: SeqNr) -> bool {
        match *self {
            VirtualSocketState::Established
            | VirtualSocketState::SynReceived
            | VirtualSocketState::SynAckSent { .. } => {
                trace!("state {} -> fin-wait-1", self.name());
                *self = VirtualSocketState::FinWait1 { our_fin }
            }
            VirtualSocketState::CloseWait { remote_fin } => {
                trace!("state close-wait -> last-ack");
                *self = VirtualSocketState::LastAck {
                    our_fin,
                    remote_fin,
                }
            }
            VirtualSocketState::FinWait1 { .. }
            | VirtualSocketState::FinWait2
            | VirtualSocketState::LastAck { .. }
            | VirtualSocketState::Closed => return false,
        };
        true
    }

    // True if we are not sending any more data.
    fn is_local_fin_or_later(&self) -> bool {
        match self {
            VirtualSocketState::SynReceived
            | VirtualSocketState::SynAckSent { .. }
            | VirtualSocketState::Established
            | VirtualSocketState::CloseWait { .. } => false,
            VirtualSocketState::Closed
            | VirtualSocketState::FinWait1 { .. }
            | VirtualSocketState::FinWait2
            | VirtualSocketState::LastAck { .. } => true,
        }
    }

    fn our_fin_if_unacked(&self) -> Option<SeqNr> {
        match *self {
            VirtualSocketState::FinWait1 { our_fin }
            | VirtualSocketState::LastAck { our_fin, .. } => Some(our_fin),
            _ => None,
        }
    }

    fn is_remote_fin_or_later(&self) -> bool {
        matches!(
            self,
            VirtualSocketState::CloseWait { .. }
                | VirtualSocketState::LastAck { .. }
                | VirtualSocketState::Closed
        )
    }
}

// An equivalent of a TCP socket for uTP.
struct VirtualSocket<T, Env> {
    state: VirtualSocketState,
    socket: Arc<SocketState<T, Env>>,
    transport: Option<Arc<T>>,
    sender: Option<Box<dyn DatagramSend>>,
    socket_created: Instant,
    socket_opts: ValidatedSocketOpts,

    remote: SocketAddr,
    conn_id_send: SeqNr,

    // Triggers delay-based operations
    timers: Timers,

    // One-way delay both ways, and the gap reported back in every header.
    delay: DelayTracker,
    last_remote_window: u32,

    // The seq_nr to use in outgoing packets. It gets incremented AFTER the
    // following cases:
    // 1. Initial SYN is sent.
    // 2. ST_DATA is sent
    // ST_FIN takes this seq_nr without advancing it, so every ST_STATE after
    // our FIN carries the FIN's seq_nr.
    seq_nr: SeqNr,

    // How many consecutive RTO retransmissions happened.
    rto_retransmissions: usize,

    // No segment before this one is resent by recovery again: each packet is
    // fast-resent at most once, and the head the retransmission timer
    // resends is not fast-resent after it (libtorrent v2.0.15
    // utp_stream.cpp m_fast_resend_seq_nr: 1235, 1355, 2815-2827 and
    // 3550-3551). The
    // timer path alone may send a packet again after that, and gives up
    // once `num_resends` sends of it count (`counted_sends`).
    fast_resend_seq_nr: SeqNr,
    // Resends on loss evidence the packets received last allow:
    // `FAST_RESENDS_PER_ACK` for each, or for a reordering wait that ran
    // out. It lasts only the pass that granted it. What is left lost waits
    // for the next ACK, which spaces the resends at the rate the peer's
    // packets arrive.
    fast_resend_budget: usize,
    // The budget came from a reordering wait that ran out with no ACK to
    // grant one, or outlived the pass of the ACK that granted it.
    // libtorrent resends only on an ACK, so those resends are no fast
    // resends and ask the window (utp_stream.cpp v2.0.15:1990-1997).
    budget_from_timer: bool,
    // The socket refused a resend that budget was spent on; the budget
    // stays for that resend, and later ACKs add to it.
    resend_refused: bool,
    // The last send pass walked the resends with the budget, and neither
    // the socket nor the pacer held one back: the budget is spent. A pass
    // that stopped short keeps it for the pass that sends.
    budget_spent: bool,
    // Where the stream is in its socket's writable wakes.
    send_gate: crate::socket::SendGate,
    // Data packets queued for the socket's I/O task, until their sends.
    departing: Departing,

    // The remote has sent a packet other than its SYN: it is there, not a
    // spoofed address. A stream that is not fails on its first timeout.
    confirmed: bool,
    // When the remote's last valid packet arrived.
    last_remote_packet: Instant,
    // Sends of our FIN.
    fin_sends: usize,
    // Since when nothing of ours has been in flight, the window decaying
    // once per timeout that passes so.
    idle_since: Option<Instant>,

    // This is used to rewind state back for retransmission.
    // All packets after this number will get resent (ST_DATA, ST_FIN).
    last_sent_seq_nr: SeqNr,
    // The highest seq_nr we ever sent, kept through a rewind: an ACK past
    // it acks nothing we sent.
    highest_sent_seq_nr: SeqNr,
    // The packet resent as this flight's tail-loss probe, until it is
    // acknowledged. One probe per flight.
    tail_probe_seq_nr: Option<SeqNr>,
    // How the stream ended, for the line logged when it is dropped: a
    // stream still open when its socket shuts down has neither.
    closed: bool,
    close_error: Option<crate::Error>,
    // What this stream sent, logged when it is dropped.
    totals: SendTotals,

    // Last remote sequence number that we fully processed.
    last_consumed_remote_seq_nr: SeqNr,

    // Last ACK that we sent out. This is different from "last_consumed_remote_seq_nr" because we don't ACK
    // every packet. This must be <= last_consumed_remote_seq_nr.
    last_sent_ack_nr: SeqNr,

    last_sent_window: u32,

    // The remote's FIN gave a close reason and it was counted.
    remote_close_reason_counted: bool,

    // A DATA or FIN packet arrived that no packet sent since acknowledges.
    // Like libtorrent's deferred ACK (v2.0.15 utp_stream.cpp:1430-1438), it
    // goes out once the socket's receive loop drained what it read, or
    // with the next packet sent, or at the delayed-ACK timer.
    ack_deferred: bool,
    // The receive loop drained with an ACK deferred: send it now.
    ack_due: bool,
    // Packets taken past a hole since the last ACK left.
    reordered_unacked: u8,
    // An ACK went for the packets counted there and more are still owed:
    // the next that leaves the cumulative ACK where it was is a repeat.
    ack_repeating: bool,

    // Incoming queue. The main UDP socket writes here, and we need to consume these
    // as fast as possible.
    rx: IngressReceiver,
    user_rx: UserRx,

    // The user ppayload that we haven't yet segmented into uTP messages.
    // This is what "UtpStream::poll_write" writes to.
    user_tx: Arc<UserTx>,
    // Unacked segments. Ready to send or retransmit.
    user_tx_segments: Segments,

    segment_sizes: SegmentSizes,

    rtte: RttEstimator,
    congestion_controller: Ledbat,
    // When the data the window allows goes out.
    pacer: Pacer,

    recovery: Recovery,

    this_poll: ThisPoll,

    env: Env,

    drop_guard: RetirementGuard,
    parent_span: Option<tracing::Span>,
}

// One stream's sending, counted over its life.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SendTotals {
    // Data packets put on the wire, first sends and every resend.
    pub(crate) packets_sent: u64,
    // Resends of packets the SACKs or duplicate ACKs showed lost.
    pub(crate) fast_resends: u64,
    // Resends of the tail to draw an ACK.
    pub(crate) tail_probes: u64,
    // Times the retransmission timer ran out with data or our FIN
    // unacknowledged, counted once per arming.
    pub(crate) timer_expiries: u64,
}

// Why the retransmission timer ran out, read from the stream when it did.
// The head is the oldest packet not delivered.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ExpiryCause {
    // The peer advertised less room than the head needs.
    PeerWindowClosed,
    // The head was resent before, and that resend is unanswered too; with
    // how many packets sent after that resend arrived, three meaning three
    // or more.
    ResendLost(u8),
    // Nothing sent after the head arrived: the flight's tail is lost. A
    // probe went and is unanswered.
    TailProbeLost,
    // Tail lost, no probe sent, for the first reason here that holds.
    TailNoProbeUnconfirmed,
    TailNoProbeTimerResending,
    TailNoProbeRecovering,
    TailNoProbeRewound,
    TailNoProbeTailIsMtuProbe,
    TailNoProbeNoRttSample,
    TailNoProbeTimerFirst,
    // The head's first send is lost and only one, two or three packets
    // sent after it arrived: too few for the more than three the SACK rule
    // needs.
    OneLaterArrived,
    TwoLaterArrived,
    ThreeLaterArrived,
    // Four or more later packets arrived; the head is lost and unsent,
    // or, when they were not counted since, not yet lost.
    LostNotResent,
    FourLaterArrivedNotLost,
    // Nothing of the head is known; our FIN is what is out.
    Fin,
}

// Updated on every poll
struct ThisPoll {
    // Set here once per poll for consistent reproducible calculations.
    now: Instant,

    // Temp buffer used for writing messages to socket, so that we dno't alloc and zero
    // it every time.
    tmp_buf: Vec<u8>,

    // Set if the transport can't send anything this poll.
    transport_pending: bool,

    restart: bool,

    // Ingress stopped at a drain mark; the pass runs again for the next read.
    drained: bool,

    // A valid packet from the remote was processed since the timer last
    // restarted on one.
    heard_remote: bool,

    // A segment never sent that the host refused as too large this poll.
    refused_unsent: Option<SeqNr>,

    unsegmented_data: usize,
}

#[derive(Default)]
struct ProcessIncomingMessageResult {
    on_ack_result: OnAckResult,
}

impl ProcessIncomingMessageResult {
    pub(crate) fn update(&mut self, other: &ProcessIncomingMessageResult) {
        self.on_ack_result.update(&other.on_ack_result);
    }
}

// We can't make these methods as it borrows a bunch of fields, and this whole
// section is run while user_tx_segments.iter_mut() is already borrowed.
macro_rules! on_packet_sent {
    ($self:expr, $header:expr) => {{
        // Each packet sent can act as ACK so update related state.
        $self.last_sent_ack_nr = $header.ack_nr;
        $self.last_sent_window = $header.wnd_size;
        $self.ack_deferred = false;
        $self.ack_due = false;
        $self.timers.ack_delay_timer.turn_off(TimerReason::AckSent);
    }};
}

// This macro exists to prevent borrow checker errors as the code inside uses a bunch of
// fields on "self" but the caller also uses a bunch of fields on self.
macro_rules! send_data {
    ($self:expr, $cx:expr, $header:expr, $segment_iter_item:expr) => {{
        // A closure so that we can use "?" inside the block.
        let mut tmp_closure = || {
            $header.set_type(Type::Data);
            $header.seq_nr = $segment_iter_item.seq_nr();
            $header.timestamp_microseconds =
                ($self.env.now() - $self.socket_created).as_micros() as u32;
            $header.timestamp_difference_microseconds = $self.delay.reply_us();

            // A live probe must arrive whole to prove its size; a probe given
            // up on as too large may be fragmented, so it still arrives, on
            // every resend (utp_stream.cpp v2.0.15:1810-1812, 2045-2046).
            // Ordinary data takes the plain send.
            let fragmenting = if $segment_iter_item.is_mtu_probe() {
                Some(crate::traits::Fragmenting::Never)
            } else if $segment_iter_item.size_given_up() {
                Some(crate::traits::Fragmenting::Allowed)
            } else {
                None
            };

            // While packets are held past a hole, a data packet reports
            // them as an ACK does, a resend as they are held now
            // (utp_stream.cpp v2.0.15:1536-1548, 1729-1736, 2026-2040).
            // The SACK goes in what the payload leaves of the size an
            // ordinary packet may have, so the packet grows past no proven
            // size; a probe, sized to the byte, carries none.
            let held = $self.user_rx.selective_ack();
            let sack = held.and_then(|sack| {
                if fragmenting.is_some() {
                    return None;
                }
                let room = usize::from($self.segment_sizes.mss())
                    .checked_sub($segment_iter_item.payload_size() + SACK_EXTENSION_HEADER)?;
                sack.truncated(room)
            });
            // A hole this packet could not report, or reported only in
            // part with its SACK cut to the room left, still owes its ACK.
            // So does a hole with no more than SACK_DUP_THRESH packets held
            // past it, though this packet reports it: a sender counts
            // neither a data packet nor so short a SACK toward a resend
            // (libtorrent v2.0.15 utp_stream.cpp:2723-2728, ST_STATE only;
            // :1306-1320), so only the ACKs owed for the packets taken out
            // of order tell it, and a data packet does not pay them.
            let duplicates_owed = {
                let past_hole = $self.user_rx.assembler_packets();
                $self.reordered_unacked > 0
                    && past_hole > 0
                    && past_hole <= SACK_DUP_THRESH as usize
            };
            let sack_cut = held.is_some_and(|held| {
                sack.is_none_or(|sack| sack.len() < held.len())
            });
            let sack_unsent = sack_cut || duplicates_owed;
            // The long buffer is zeroed only for a packet with a SACK.
            let mut bare = [0u8; UTP_HEADER as usize];
            let mut with_sack;
            let h: &mut [u8] = if sack.is_some() {
                with_sack = [0u8; UTP_HEADER as usize + SACK_EXTENSION_HEADER + SACK_MAX_BYTES];
                &mut with_sack
            } else {
                &mut bare
            };
            $header.extensions.selective_ack = sack;
            let hlen = $header.serialize(h)?;
            $header.extensions.selective_ack = None;

            // Sent from the ring in place; the writer waits on the lock only
            // for the length of one send.
            let refused = {
                let g = $self.user_tx.ring.lock();
                let offset = $segment_iter_item.payload_offset();
                let plen = $segment_iter_item.payload_size();
                let (first, second) = g.as_slices();
                let [first, second] =
                    crate::utils::prepare_2_ioslices(first, second, offset, plen)?;
                let bufs = [
                    IoSlice::new(&h[..hlen]),
                    IoSlice::new(first),
                    IoSlice::new(second),
                ];
                match $self.socket.try_poll_send_to_vectored(
                    $self.transport.as_deref().ok_or(Error::DispatcherDead)?,
                    $self.sender.as_deref_mut(),
                    &mut $self.send_gate,
                    $cx,
                    &bufs,
                    crate::socket::Destination {
                        addr: $self.remote,
                        fragmenting,
                    },
                ) {
                    Ok(pending) => {
                        $self.this_poll.transport_pending = pending;
                        None
                    }
                    Err(source) if crate::is_message_size_error(&source) => Some(source),
                    Err(source) => return Err(Error::Send(source.into())),
                }
            };

            // The host refused the packet as larger than its path carries
            // now. No segment that large is cut again. One never sent goes
            // back to be cut again smaller, with every unsent segment
            // after it. One sent before cannot be cut again: the peer may
            // hold it under its sequence number. That send counts as one
            // the path dropped, and the packet waits for its resend as a
            // lost one does.
            let accepted = refused.is_none();
            if let Some(source) = refused {
                // The size refused is the whole packet's past its header,
                // a SACK included.
                let payload_size =
                    $segment_iter_item.payload_size() + hlen - UTP_HEADER as usize;
                debug!(
                    seq_nr = %$segment_iter_item.seq_nr(),
                    payload_size,
                    sends = $segment_iter_item.send_count(),
                    "the host refused a packet as too large: {source:#}"
                );
                $self.segment_sizes.on_send_too_large(payload_size);
                if $segment_iter_item.send_count() == 0 {
                    $self.this_poll.refused_unsent = Some($segment_iter_item.seq_nr());
                    return Err(Error::Send(source.into()));
                }
            }

            if $self.this_poll.transport_pending {
                return Ok(false);
            }

            // This time better be as precise as possible as we are using it to
            // calculate recovery pipe (estimate of how many packets are in transit).
            $segment_iter_item.on_sent($self.env.now(), &$self.socket.stats);
            $self.totals.packets_sent += 1;
            if accepted {
                $self.socket.stats.data_packets_sent.increment(1);
                if let Some(sack) = &sack {
                    $self.socket.stats.data_packets_with_sack.increment(1);
                    $self
                        .socket
                        .stats
                        .sack_bytes_sent
                        .increment(sack.as_bytes().len() as u64);
                }
            }
            if sack_unsent {
                $self.last_sent_ack_nr = $header.ack_nr;
                $self.last_sent_window = $header.wnd_size;
            } else {
                on_packet_sent!($self, $header);
                $self.reordered_unacked = 0;
                $self.ack_repeating = false;
            }

            if $segment_iter_item.seq_nr().is_after($self.last_sent_seq_nr) {
                $self.last_sent_seq_nr = $segment_iter_item.seq_nr();
                $self.seq_nr = $segment_iter_item.seq_nr() + 1;
            }
            if $self.last_sent_seq_nr.is_after($self.highest_sent_seq_nr) {
                $self.highest_sent_seq_nr = $self.last_sent_seq_nr;
                // A new tail: its probe waits from now.
                $self.timers.tail_probe.turn_off(TimerReason::TailSent);
            }

            // Data sent: start the timer if it is not running.
            let timer_idle = $self.timers.retransmit.poll_at().is_none();
            $self.timers.retransmit.arm(
                $self.this_poll.now,
                $self.rtte.retransmission_timeout(),
                false,
                TimerReason::DataSent,
            );
            if $self.send_gate.take_data_queued() {
                let timer = $self
                    .timers
                    .retransmit
                    .poll_at()
                    .filter(|_| timer_idle)
                    .map(|expires_at| (expires_at, $self.rtte.retransmission_timeout()));
                $self.departing.queued(
                    $segment_iter_item.seq_nr(),
                    $segment_iter_item.send_count(),
                    timer,
                );
            }

            $self.timers.remote_inactivity_timer.arm(
                $self.this_poll.now,
                $self.socket_opts.remote_inactivity_timeout,
                false,
                TimerReason::ReplyOwed,
            );
            Ok(true)
        };
        tmp_closure()
    }};
}

impl<T: Transport, Env: UtpEnvironment> VirtualSocket<T, Env> {
    async fn run_forever(self) -> crate::Result<()> {
        self.await
    }

    fn timestamp_microseconds(&self) -> u32 {
        (self.this_poll.now - self.socket_created).as_micros() as u32
    }

    /// Create a stub header for a new outgoing message.
    pub(crate) fn outgoing_header(&self) -> UtpHeader {
        UtpHeader {
            connection_id: self.conn_id_send,
            timestamp_microseconds: self.timestamp_microseconds(),
            timestamp_difference_microseconds: self.delay.reply_us(),
            seq_nr: self.seq_nr,
            ack_nr: self.last_consumed_remote_seq_nr,
            wnd_size: self.rx_window(),
            ..Default::default()
        }
    }

    fn rx_window(&self) -> u32 {
        self.user_rx
            .remaining_rx_window()
            .try_into()
            .unwrap_or(u32::MAX)
    }

    fn send_tx_queue(&mut self, cx: &mut std::task::Context<'_>) -> crate::Result<()> {
        match self.send_tx_queue_inner(cx) {
            Err(Error::Send(source)) if crate::is_message_size_error(&source) => {
                let Some(seq_nr) = self.this_poll.refused_unsent.take() else {
                    return Err(Error::Send(source));
                };
                // A refused probe goes with the segments cut after it, none
                // of them sent yet; any other refused segment never sent is
                // the first of the unsent ones, all at the back. They are
                // cut again at the lowered size.
                if self.user_tx_segments.pop_mtu_probe(seq_nr) {
                    debug!("popped too large MTU probe, will retry");
                    self.segment_sizes.disarm_cooldown();
                } else {
                    let dropped = self.user_tx_segments.drop_unsent();
                    debug!(
                        %seq_nr,
                        dropped,
                        segment_sizes = ?self.segment_sizes.log_debug(),
                        "unsent segments go back to be cut smaller"
                    );
                }
                self.this_poll.restart = true;
                Ok(())
            }
            result => result,
        }
    }

    fn send_tx_queue_inner(&mut self, cx: &mut std::task::Context<'_>) -> crate::Result<()> {
        // No reason to send anything, we'll get polled next time.
        if self.this_poll.transport_pending {
            return Ok(());
        }

        let mut header = self.outgoing_header();

        // Each timeout that passed with nothing in flight decays the window,
        // as libtorrent's timer does while a direction is idle
        // (utp_stream.cpp:3461-3468). The pacer below fills to the decayed
        // window, so the first pass after idle sends no more than half of
        // it.
        if !self.user_tx_segments.is_empty()
            && let Some(since) = self.idle_since.take()
        {
            let rto = self
                .rtte
                .retransmission_timeout()
                .max(Duration::from_millis(1));
            let periods = self
                .this_poll
                .now
                .saturating_duration_since(since)
                .as_nanos()
                / rto.as_nanos();
            for _ in 0..periods.min(IDLE_DECAYS_MAX) {
                self.congestion_controller.on_idle_timeout();
            }
        }

        self.pacer.refill(
            self.this_poll.now,
            self.congestion_controller
                .window()
                .min(self.last_remote_window as usize),
            self.rtte.roundtrip_time(),
            usize::from(self.segment_sizes.mss()),
            self.congestion_controller.is_slow_start(),
        );
        // The payload of the packet the pacer held back, if one was.
        let mut paced = None;
        let acked_seq_nr = self.user_tx_segments.acked_seq_nr();

        // Retransmit timer expired, rewind state backwards.
        if self.timers.retransmit.expired(self.this_poll.now) && !self.timer_awaits_departure() {
            trace!("retransmit timer expired");
            self.socket.stats.rto_timeouts_count.increment(1);

            let only_packet_outstanding = self.user_tx_segments.sole_outstanding_is_mtu_probe()
                && !(self.fin_sends > 0 && self.state.our_fin_if_unacked().is_some());
            #[cfg(test)]
            let cause = self.expiry_cause();
            // A timeout forgets the probe out, wherever it is: libtorrent
            // clears m_mtu_seq at every timeout (v2.0.15 utp_stream.cpp:3498)
            // and resends it, as all else, with no don't-fragment flag
            // (:2045-2046). The ceiling falls below it when it was all that
            // was out (:3412-3421), and, unlike libtorrent, when it is the
            // oldest packet out: the packets before it arrived and it did
            // not, the evidence the duplicate-ACK resend acts on
            // (:1975-1984). libtorrent's head check cannot fire once the
            // timeout cleared the probe, so a peer sending no SACK, with
            // fewer than three packets behind each probe, would lose every
            // probe to the timer and never stop probing.
            if let Some((size, is_head)) = self.user_tx_segments.forget_mtu_probe()
                && (only_packet_outstanding || is_head)
            {
                self.segment_sizes.on_probe_failed(size);
            }
            let seg = self.user_tx_segments.iter_mut_for_sending(None).next();
            if let Some(mut seg) = seg {
                if self.timers.retransmit.report_expiry() {
                    self.socket.stats.timeouts.increment(1);
                    self.totals.timer_expiries += 1;
                    #[cfg(test)]
                    self.socket.expiry_causes.lock().push(cause);
                }
                // A stream that dies on a packet larger than any it saw
                // delivered leaves later streams probing no higher.
                let mss = usize::from(self.segment_sizes.mss());
                let is_ipv4 = self.remote.is_ipv4();
                let restrict = |socket: &SocketState<T, Env>, payload: usize| {
                    if payload > mss {
                        socket.restrict_mtu(packet_mtu(payload, is_ipv4));
                    }
                };
                // Only a lone probe can attribute the timeout solely to its size.
                let sole_probe = only_packet_outstanding;
                if !sole_probe {
                    let timeouts = self.rtte.timeouts() as usize + 1;
                    if timeouts > self.socket_opts.num_resends || !self.confirmed {
                        debug!(timeouts, confirmed = self.confirmed, "timed out");
                        self.socket.stats.streams_given_up.increment(1);
                        restrict(&self.socket, seg.payload_size());
                        return Err(Error::TimedOut);
                    }
                }
                if seg.counted_sends() >= self.socket_opts.num_resends {
                    self.socket.stats.max_retransmissions_reached.increment(1);
                    self.socket.stats.streams_given_up.increment(1);
                    let (seq_nr, sends, evidence_resends) =
                        (seg.seq_nr(), seg.send_count(), seg.evidence_resends());
                    restrict(&self.socket, seg.payload_size());
                    debug!(
                        %seq_nr,
                        sends,
                        evidence_resends,
                        rto = ?self.rtte.retransmission_timeout(),
                        cwnd = self.congestion_controller.window(),
                        in_flight = self.user_tx_segments.walk_flight_size_to(self.highest_sent_seq_nr),
                        peer_window = self.last_remote_window,
                        since_peer_packet = ?self
                            .this_poll
                            .now
                            .saturating_duration_since(self.last_remote_packet),
                        "giving up: retransmissions exhausted"
                    );
                    return Err(Error::MaxRetransmissionsReached);
                }
                let lost_flight = seg.flight_when_sent();
                if send_data!(self, cx, header, seg)? {
                    seg.on_sent_into(seg.payload_size());
                    if self.fast_resend_seq_nr == seg.seq_nr() {
                        self.fast_resend_seq_nr += 1;
                    }
                    trace!(
                        %header.seq_nr,
                        %header.ack_nr,
                        payload_size = seg.payload_size(),
                        "RTO expired: sent ST_DATA"
                    );
                    self.pacer.charge(seg.payload_size());

                    // A lone probe can fail because it is too large. Other
                    // outstanding packets make this a congestion timeout.
                    if !sole_probe {
                        self.congestion_controller.on_retransmission_timeout(
                            self.this_poll.now,
                            self.highest_sent_seq_nr + 1,
                        );
                        self.pacer.on_loss(
                            self.this_poll.now,
                            lost_flight,
                            acked_seq_nr,
                            self.highest_sent_seq_nr,
                        );
                        self.rtte.on_rto_timeout();
                        self.recovery
                            .on_rto_timeout(self.last_sent_seq_nr, &self.socket.stats);
                    }

                    // Restart the timer.
                    self.timers.retransmit.arm(
                        self.this_poll.now,
                        self.rtte.retransmission_timeout(),
                        true,
                        TimerReason::BackedOff,
                    );

                    // Rewind back last sent seq_nr so that normal sending resumes.
                    // Resend all outstanding data from here.
                    // If we don't do this, then all subsequent lost packets will trigger an RTO.
                    self.last_sent_seq_nr = seg.seq_nr();
                    // Increase the counter so that we don't send anything past it until it gets ACKed.
                    self.rto_retransmissions += 1;
                } else {
                    // Tried again on the socket's writable wake: the
                    // expiry is counted, the send is not.
                    return Ok(());
                }
            } else {
                // There's no data to send. Maybe we need to resend FIN? Check.
                match self.state.our_fin_if_unacked() {
                    Some(our_fin_seq_nr) if self.last_sent_seq_nr == our_fin_seq_nr => {
                        if self.timers.retransmit.report_expiry() {
                            self.socket.stats.timeouts.increment(1);
                            self.totals.timer_expiries += 1;
                            #[cfg(test)]
                            self.socket.expiry_causes.lock().push(ExpiryCause::Fin);
                        }
                        let timeouts = self.rtte.timeouts() as usize + 1;
                        if timeouts > self.socket_opts.num_resends
                            || self.fin_sends >= self.socket_opts.fin_resends
                        {
                            debug!(timeouts, self.fin_sends, "FIN unacknowledged, giving up");
                            self.socket.stats.streams_given_up.increment(1);
                            return Err(Error::FinUnacknowledged);
                        }
                        trace!("RTO: rewinding self.last_sent_seq_nr to retransmit FIN");
                        self.last_sent_seq_nr -= 1;
                        if self.maybe_send_fin(cx)? {
                            // Nothing but the FIN is out: the window decays.
                            self.congestion_controller.on_idle_timeout();
                            self.rtte.on_rto_timeout();
                            self.recovery
                                .on_rto_timeout(self.last_sent_seq_nr, &self.socket.stats);
                            self.timers.retransmit.arm(
                                self.this_poll.now,
                                self.rtte.retransmission_timeout(),
                                true,
                                TimerReason::BackedOff,
                            );
                        }
                    }
                    _ => {
                        trace!("retransmit timer expired, but nothing to send");
                        self.timers
                            .retransmit
                            .turn_off(TimerReason::RtoNothingToSend);
                    }
                }
            }
        }

        // We are in RTO retransmission mode, don't send anything.
        if self.rto_retransmissions > 0 {
            trace!(
                rto_retransmissions = self.rto_retransmissions,
                "not sending anything while in RTO processing"
            );
            return Ok(());
        }

        if self.user_tx_segments.is_empty() {
            return Ok(());
        }

        // Nothing acknowledged for two round trips after the last send: one
        // packet goes so the ACK it draws shows what was lost (RFC 8985
        // section 7.3). It is the next new packet when one waits and the
        // peer has room for it, whatever the congestion window says, else
        // the highest one out again. The probe is no judgement of loss: the
        // window and the count toward giving up stay as they are.
        if self.timers.tail_probe.expired(self.this_poll.now) {
            if self.tail_probe_due() {
                let in_flight = self
                    .user_tx_segments
                    .calc_flight_size(self.last_sent_seq_nr);
                let room = (self.last_remote_window as usize).saturating_sub(in_flight);
                let new_data = self
                    .user_tx_segments
                    .next_unsent_data(self.highest_sent_seq_nr)
                    .is_some_and(|payload| payload <= room);
                let probe = if new_data {
                    Some(self.highest_sent_seq_nr + 1)
                } else {
                    self.user_tx_segments
                        .highest_outstanding_data(self.highest_sent_seq_nr)
                };
                if let Some(tail) = probe
                    && let Some(mut seg) = self
                        .user_tx_segments
                        .iter_mut_for_sending(Some(tail))
                        .next()
                {
                    if !send_data!(self, cx, header, seg)? {
                        return Ok(());
                    }
                    seg.on_sent_into(if new_data {
                        in_flight + seg.payload_size()
                    } else {
                        in_flight
                    });
                    if !new_data {
                        seg.on_resent_as_probe();
                        #[cfg(test)]
                        self.socket.probe_resends.fetch_add(1, Ordering::Relaxed);
                    }
                    self.totals.tail_probes += 1;
                    self.pacer.charge(seg.payload_size());
                    self.tail_probe_seq_nr = Some(tail);
                    trace!(%header.seq_nr, payload_size = seg.payload_size(), "tail probe: sent ST_DATA");
                }
            }
            self.timers.tail_probe.turn_off(TimerReason::TailProbeDue);
        }

        let mut in_recovery = false;

        // In recovery, resend what the SACKs show lost, as far as the
        // recovery window and the pacer allow. Every hole a SACK reaches is
        // a candidate, not only those before the point recovery began at:
        // libtorrent resends from each SACK (utp_stream.cpp:1235-1355). A
        // packet resent once waits for evidence of its own, SACKs of packets
        // sent after the resend, before it counts lost again; libtorrent
        // leaves that to the retransmission timer.
        // A packet known lost and not yet resent goes before anything sent
        // after it: while one waits for the next ACK's resends, nothing else
        // is sent.
        let mut lost_left = false;
        if let Some(rec) = self.recovery.recovering_mut() {
            in_recovery = true;
            let sack_depth = self.user_tx_segments.sack_depth();
            let highest_sent_seq_nr = self.highest_sent_seq_nr;
            let fast_resend_seq_nr = self.fast_resend_seq_nr;
            let head = self.user_tx_segments.first_seq_nr();
            let mut it = self
                .user_tx_segments
                .iter_mut_for_sending(None)
                .take(sack_depth + 1)
                .take_while(|seg| seg.seq_nr().is_at_or_before(highest_sent_seq_nr))
                .filter(|seg| seg.send_count() > 0);

            let mut cwnd = rec.cwnd();
            let mut sent = 0;
            let mss = self.segment_sizes.mss() as usize;
            let mut force_head = rec.total_retransmitted_segments() == 0;
            // A resend on SACK evidence does not ask the window, only the
            // per-ACK budget bounds it (libtorrent v2.0.15
            // utp_stream.cpp:1990-1997: the window is checked only when the
            // resend is not a fast resend). A budget the reordering wait
            // granted with no ACK asks it.
            while self.fast_resend_budget > 0
                && (!self.budget_from_timer || force_head || cwnd > mss)
            {
                let mut seg = match it.next() {
                    Some(seg) => seg,
                    None => break,
                };
                if stops_short_of_go_back(&seg, self.last_sent_seq_nr, self.fast_resend_seq_nr) {
                    break;
                }

                // The first packet recovery resends is the oldest, lost or
                // not, as the duplicates that began recovery point at it,
                // unless it was resent already (libtorrent v2.0.15
                // utp_stream.cpp:2814-2827).
                let forced = std::mem::take(&mut force_head)
                    && seg.seq_nr().is_at_or_after(fast_resend_seq_nr);
                if !forced {
                    if !seg.is_lost() {
                        continue;
                    }
                    if !self.pacer.allows(seg.payload_size()) {
                        paced = Some(seg.payload_size());
                        break;
                    }
                }

                let was_probe = give_up_resent_probe(&mut seg, head, &mut self.segment_sizes);
                let lost_flight = seg.flight_when_sent();
                if send_data!(self, cx, header, seg)? {
                    seg.on_sent_into(rec.pipe_estimate.pipe + seg.payload_size());
                    event!(
                        RECOVERY_TRACING_LOG_LEVEL,
                        %header.seq_nr,
                        %header.ack_nr,
                        payload_size = seg.payload_size(),
                        pipe = rec.pipe_estimate.pipe,
                        cwnd,
                        is_lost = seg.is_lost(),
                        is_expired = seg.is_expired(),
                        "RECOVERY: sent ST_DATA"
                    );
                    // Each loss may cut the window, once per window of
                    // packets and cut timer (libtorrent v2.0.15
                    // utp_stream.cpp:1346-1349, 2833 and 2116-2121).
                    if !was_probe {
                        self.congestion_controller.on_enter_recovery(
                            self.this_poll.now,
                            seg.seq_nr(),
                            self.highest_sent_seq_nr + 1,
                        );
                        self.pacer.on_loss(
                            self.this_poll.now,
                            lost_flight,
                            acked_seq_nr,
                            self.highest_sent_seq_nr,
                        );
                    }
                    seg.on_resent_as_lost();
                    if seg.seq_nr().is_after(rec.high_rxt) {
                        rec.high_rxt = seg.seq_nr();
                    }
                    if seg.seq_nr().is_at_or_after(self.fast_resend_seq_nr) {
                        self.fast_resend_seq_nr = seg.seq_nr() + 1;
                    }
                    rec.increment_total_transmitted_segments();
                    self.socket
                        .stats
                        .recovery_retransmitted_segments_count
                        .increment(1);
                    self.totals.fast_resends += 1;
                    self.fast_resend_budget -= 1;
                    rec.pipe_estimate.pipe += seg.payload_size();
                    cwnd = cwnd.saturating_sub(seg.payload_size());
                    self.pacer.charge(seg.payload_size());
                    sent += 1;
                } else {
                    self.resend_refused = true;
                    return Ok(());
                }
            }
            if self.fast_resend_budget == 0 {
                let go_back_at = self.last_sent_seq_nr;
                lost_left = it
                    .take_while(|seg| seg.seq_nr().is_at_or_before(go_back_at))
                    .any(|seg| seg.is_lost());
            }
            if let Some(at) = paced.and_then(|payload| self.pacer.ready_at(payload)) {
                self.timers.pace.set(at);
            }

            event!(
                RECOVERY_TRACING_LOG_LEVEL,
                ?sent,
                pipe = rec.pipe_estimate.pipe,
                remaining_cwnd = cwnd,
                "recovery sending"
            );

            if cwnd < mss {
                match rec.pipe_estimate.recalc_timer {
                    Some(t) => {
                        self.timers.recovery_pipe_expiry.set(t);
                    }
                    None if sent > 0 => {
                        self.timers.recovery_pipe_expiry.arm(
                            self.this_poll.now,
                            calc_pipe_expiry(self.rtte.roundtrip_time()),
                            true,
                            TimerReason::WindowBelowSegment,
                        );
                    }
                    _ => {}
                }
            }

            // Retransmit FIN if needed.
            if let Some(our_fin) = self.state.our_fin_if_unacked()
                && rec.high_rxt == our_fin - 1
            {
                // Rewind last_sent_seq_nr to re-send FIN
                self.last_sent_seq_nr = our_fin - 1;
                rec.high_rxt = our_fin;
                rec.increment_total_transmitted_segments();
                self.socket
                    .stats
                    .recovery_retransmitted_segments_count
                    .increment(1);
                // No reason to do anything further.
                return Ok(());
            }
        }

        // Waiting, after a timer expiry, for the ACK to pass the point
        // recovery had reached, no new recovery begins and the window stays
        // the timer's (RFC 6675 section 5.1). The SACKs still say what is
        // lost: a packet whose newest send the loss rule marks lost, by SACKs
        // of packets sent after that send or by the reordering wait, is
        // resent on that evidence, oldest first. Each send clears the mark,
        // so a packet goes once per round of evidence about its newest send.
        // The oldest packet goes whatever the pacer says, as recovery's first
        // resend does: nothing behind it reaches the peer's reader until it
        // arrives.
        if let Some(reorder_at) = self.recovery.waiting_reorder_at_mut() {
            if reorder_at.is_some_and(|at| at <= self.this_poll.now) {
                *reorder_at = self
                    .user_tx_segments
                    .calc_pipe(
                        self.user_tx_segments.acked_seq_nr(),
                        self.last_sent_seq_nr,
                        self.highest_sent_seq_nr,
                        self.rtte.roundtrip_time(),
                        self.this_poll.now,
                    )
                    .reorder_at;
                // With no ACK's budget, the wait that ran out grants one,
                // and those resends ask the window as in recovery: libtorrent
                // lets a resend that is no fast resend past a full window
                // only when nothing is in flight (utp_stream.cpp
                // v2.0.15:1990-1997).
                if self.fast_resend_budget == 0 {
                    self.fast_resend_budget = FAST_RESENDS_PER_ACK;
                    self.budget_from_timer = true;
                }
            }
            // Every packet up to the go-back point counts in flight, those
            // resent here among them.
            let in_flight = self
                .user_tx_segments
                .calc_flight_size(self.last_sent_seq_nr);
            let window = self
                .congestion_controller
                .window()
                .min(self.last_remote_window as usize);
            let sack_depth = self.user_tx_segments.sack_depth();
            let highest_sent_seq_nr = self.highest_sent_seq_nr;
            let head = self.user_tx_segments.first_seq_nr();
            let mut oldest = true;
            let mut it = self
                .user_tx_segments
                .iter_mut_for_sending(None)
                .take(sack_depth + 1)
                .take_while(|seg| seg.seq_nr().is_at_or_before(highest_sent_seq_nr))
                .filter(|seg| seg.send_count() > 0);
            while self.fast_resend_budget > 0
                && let Some(mut seg) = it.next()
            {
                let is_oldest = std::mem::take(&mut oldest);
                if stops_short_of_go_back(&seg, self.last_sent_seq_nr, self.fast_resend_seq_nr) {
                    break;
                }
                if !seg.is_lost() {
                    continue;
                }
                if self.budget_from_timer
                    && in_flight > 0
                    && seg.payload_size() > window.saturating_sub(in_flight)
                {
                    break;
                }
                if !is_oldest && !self.pacer.allows(seg.payload_size()) {
                    paced = Some(seg.payload_size());
                    break;
                }
                let was_probe = give_up_resent_probe(&mut seg, head, &mut self.segment_sizes);
                let lost_flight = seg.flight_when_sent();
                if !send_data!(self, cx, header, seg)? {
                    self.resend_refused = true;
                    return Ok(());
                }
                seg.on_sent_into(in_flight);
                event!(
                    RECOVERY_TRACING_LOG_LEVEL,
                    %header.seq_nr,
                    payload_size = seg.payload_size(),
                    "resent on evidence after a timer expiry"
                );
                // A packet sent after the expiry and lost is a new loss;
                // one sent before it is counted already (the loss gate).
                if !was_probe {
                    self.congestion_controller.on_enter_recovery(
                        self.this_poll.now,
                        seg.seq_nr(),
                        self.highest_sent_seq_nr + 1,
                    );
                    self.pacer.on_loss(
                        self.this_poll.now,
                        lost_flight,
                        acked_seq_nr,
                        self.highest_sent_seq_nr,
                    );
                }
                seg.on_resent_as_lost();
                if seg.seq_nr().is_at_or_after(self.fast_resend_seq_nr) {
                    self.fast_resend_seq_nr = seg.seq_nr() + 1;
                }
                self.socket
                    .stats
                    .recovery_retransmitted_segments_count
                    .increment(1);
                self.totals.fast_resends += 1;
                self.fast_resend_budget -= 1;
                self.pacer.charge(seg.payload_size());
            }
            if self.fast_resend_budget == 0 {
                let go_back_at = self.last_sent_seq_nr;
                lost_left = it
                    .take_while(|seg| seg.seq_nr().is_at_or_before(go_back_at))
                    .any(|seg| seg.is_lost());
            }
        }
        self.resend_refused = false;
        self.budget_spent = paced.is_none();

        // The peer's advertised window bounds every byte sent and not yet
        // acknowledged, those presumed lost included: the peer must still
        // find room for each hole when its resend arrives. libtorrent drops
        // even the next packet in order when it does not fit
        // (utp_stream.cpp:2384-2389) and checks its own sends against all
        // bytes in flight (1568-1570). In recovery the pipe, which leaves
        // out lost and long-outstanding packets, bounds only the congestion
        // window.
        let in_flight = self
            .user_tx_segments
            .calc_flight_size(self.last_sent_seq_nr);
        let peer_room = (self.last_remote_window as usize).saturating_sub(in_flight);
        // The pacer's ceiling bounds both.
        self.pacer
            .advance_round(self.this_poll.now, acked_seq_nr, self.highest_sent_seq_nr);
        let ceiling = self.pacer.flight_ceiling();
        let peer_bound = ceiling.min(self.last_remote_window as usize);
        let mut remaining_cwnd = match self.recovery.remaining_cwnd(peer_bound) {
            Some(recovery_room) => recovery_room.min(peer_room),
            None => self
                .congestion_controller
                .window()
                .min(peer_bound)
                .saturating_sub(in_flight),
        };
        if lost_left {
            remaining_cwnd = 0;
        }

        let mut sent_count = 0;
        let mut flight = self.recovery.pipe().unwrap_or(in_flight);
        let flight_before = flight;

        // Send the stuff we haven't sent yet, up to sender's window.
        for mut item in self
            .user_tx_segments
            .iter_mut_for_sending(Some(self.last_sent_seq_nr + 1))
        {
            if remaining_cwnd < item.payload_size() {
                if flight + item.payload_size() > ceiling && !lost_left {
                    self.pacer.on_ceiling_held();
                }
                self.socket.stats.send_window_exhausted.increment(1);
                weaver_log_throttle::trace_throttled!(
                    every = std::time::Duration::from_millis(100),
                    "remote recv window exhausted"
                );
                break;
            }
            if !self.pacer.allows(item.payload_size()) {
                paced = Some(item.payload_size());
                break;
            }

            let go_back = item.send_count() > 0;
            match send_data!(self, cx, header, item) {
                Ok(true) => {
                    // The timer's go-back walks the fast-resend mark along, so
                    // a SACK does not send the same packet again (libtorrent
                    // v1.2.20 utp_stream.cpp:1800-1802).
                    if go_back && self.fast_resend_seq_nr == item.seq_nr() {
                        self.fast_resend_seq_nr += 1;
                    }
                    trace!(
                        %header.seq_nr,
                        %header.ack_nr,
                        payload_size = item.payload_size(),
                        remaining_cwnd,
                        "sent ST_DATA"
                    );
                    remaining_cwnd -= item.payload_size();
                    flight += item.payload_size();
                    item.on_sent_into(flight);
                    self.pacer.charge(item.payload_size());
                    sent_count += 1;
                }
                // Transport was pending, need to retry
                Ok(false) => {
                    break;
                }
                Err(e) => return Err(e),
            }
        }
        self.recovery.on_new_data_sent(flight - flight_before);
        if let Some(at) = paced.and_then(|payload| self.pacer.ready_at(payload)) {
            self.timers.pace.set(at);
        }

        if sent_count == 0 {
            trace!(remaining_cwnd, "did not send anything");
        } else if in_recovery {
            self.socket
                .stats
                .recovery_transmitted_new_segments_count
                .increment(sent_count);
            event!(
                RECOVERY_TRACING_LOG_LEVEL,
                sent_count,
                remaining_cwnd = remaining_cwnd,
                "sent in recovery"
            );
        } else {
            trace!(remaining_cwnd, "remaining recv_wnd after sending");
        }

        Ok(())
    }

    fn maybe_send_ack(&mut self, cx: &mut std::task::Context<'_>) -> crate::Result<bool> {
        if self.ack_due {
            return self.send_due_ack(cx);
        }
        if self.should_send_window_update() {
            let sent = self.send_ack(cx)?;
            if sent {
                self.socket.stats.window_update_acks.increment(1);
            }
            return Ok(sent);
        }
        if self.timers.ack_delay_timer.expired(self.this_poll.now) {
            if self.ack_deferred {
                trace!("delayed ack expired, sending ACK");
                let moves_ack = self.last_consumed_remote_seq_nr != self.last_sent_ack_nr;
                let sent = self.send_ack(cx)?;
                if sent {
                    self.socket.stats.delayed_acks.increment(1);
                    // The duplicates owed for packets past a hole follow
                    // a delayed ACK as they follow one sent at a drain.
                    if !moves_ack {
                        self.reordered_unacked = self.reordered_unacked.saturating_sub(1);
                    }
                    if self.duplicate_acks_owed() > 0 {
                        self.ack_repeating = true;
                        self.send_due_ack(cx)?;
                    } else {
                        self.reordered_unacked = 0;
                    }
                }
                return Ok(sent);
            } else {
                self.timers
                    .ack_delay_timer
                    .turn_off(TimerReason::AckNothingToSend);
            }
        } else if self.ack_deferred {
            self.timers.ack_delay_timer.arm(
                self.this_poll.now,
                ACK_DELAY,
                false,
                TimerReason::DelayedAck,
            );
        }
        Ok(false)
    }

    // A datagram the socket's I/O task sent for the stream failed. One the
    // host refused as too large went again without don't-fragment; the
    // segments cut from now are smaller, as for a refusal of the stream's
    // own send. A failure for good ends the stream as its own send would.
    fn on_send_fault(&mut self) -> crate::Result<()> {
        match self.rx.take_send_fault() {
            None => Ok(()),
            Some(crate::ingress::SendFault::TooLarge(payload_size)) => {
                debug!(
                    payload_size,
                    "the host refused a queued packet as too large"
                );
                self.segment_sizes.on_send_too_large(payload_size);
                Ok(())
            }
            Some(crate::ingress::SendFault::Failed(source)) => Err(Error::Send(source.into())),
        }
    }

    fn on_packet_sent(&mut self, header: &UtpHeader) {
        on_packet_sent!(self, header)
    }

    // The data packets queued for the socket's I/O task, or taken by the
    // stream's own sender to send later, that have left since: each send
    // is timed from when it left, as libtorrent times a
    // packet from its send (v2.0.15 utp_stream.cpp:1792, 2223), and a
    // retransmission timer one of them started runs from that send
    // (utp_stream.cpp:1866-1868). Constant work for each packet.
    fn take_departures(&mut self) {
        self.send_gate.take_departures(&mut self.departing.taken);
        while let Some(at) = self.departing.taken.pop_front() {
            let Some((seq_nr, sends)) = self.departing.awaiting.pop_front() else {
                self.departing.taken.clear();
                break;
            };
            self.departing.resolved += 1;
            if let Some(at) = at {
                self.user_tx_segments.set_departure(seq_nr, sends, at);
            }
            let resolved = self.departing.resolved;
            if let Some(timer) = self.departing.timer.take_if(|t| t.index == resolved)
                && let Some(at) = at
                && self.timers.retransmit.poll_at() == Some(timer.expires_at)
            {
                self.timers.retransmit.set(at + timer.delay);
            }
        }
    }

    // The retransmission timer ran out, but the packet whose send started
    // it still waits for the socket's I/O task: it has not been sent, so
    // its time has not started. The timer waits another timeout and is
    // moved to run from the send once that is known.
    fn timer_awaits_departure(&mut self) -> bool {
        let Some(timer) = self.departing.timer.as_mut() else {
            return false;
        };
        if self.timers.retransmit.poll_at() != Some(timer.expires_at) {
            self.departing.timer = None;
            return false;
        }
        timer.expires_at = self.this_poll.now + timer.delay;
        self.timers.retransmit.set(timer.expires_at);
        true
    }

    fn send_control_packet(
        &mut self,
        cx: &mut std::task::Context<'_>,
        header: &UtpHeader,
    ) -> crate::Result<bool> {
        if self.this_poll.transport_pending {
            return Ok(false);
        }

        trace!(
            seq_nr = %header.seq_nr,
            ack_nr = %header.ack_nr,
            wnd_size = %header.wnd_size,
            type = ?header.get_type(),
            "sending"
        );

        let len = header.serialize(&mut self.this_poll.tmp_buf)?;

        self.this_poll.transport_pending = self
            .socket
            .try_poll_send_to(
                self.transport.as_deref().ok_or(Error::DispatcherDead)?,
                self.sender.as_deref_mut(),
                &mut self.send_gate,
                cx,
                &self.this_poll.tmp_buf[..len],
                self.remote,
            )
            .map_err(|source| Error::Send(source.into()))?;

        let sent = !self.this_poll.transport_pending;

        if sent {
            self.socket.stats.sent_control_packets.increment(1);
            self.on_packet_sent(header);
        } else {
            self.socket.stats.unsent_control_packets.increment(1);
        }

        Ok(sent)
    }

    fn send_ack(&mut self, cx: &mut std::task::Context<'_>) -> crate::Result<bool> {
        let mut header = self.outgoing_header();
        header.extensions.selective_ack = self.user_rx.selective_ack();
        let sent = self.send_control_packet(cx, &header)?;
        if sent {
            self.socket.stats.ack_packets_sent.increment(1);
            if let Some(sack) = &header.extensions.selective_ack {
                self.socket.stats.acks_with_sack.increment(1);
                self.socket
                    .stats
                    .sack_bytes_sent
                    .increment(sack.as_bytes().len() as u64);
            }
        }
        Ok(sent)
    }

    // Sends the ACK owed when the receive loop drained: libtorrent's
    // send_deferred_ack (v2.0.15 utp_stream.cpp:252-258).
    //
    // A sender resends a lost packet early on a SACK naming more than
    // SACK_DUP_THRESH packets past it, or on that many ACKs repeating the
    // cumulative ACK (libtorrent v2.0.15 utp_stream.cpp:1297-1320,
    // :2723-2728, :2814). While the SACK names no more than the threshold,
    // one ACK for several packets taken past the hole would count as one
    // duplicate, and a hole near the end of a burst would wait for the
    // timer. So each such packet gets its ACK then, as TCP answers every
    // out-of-order segment (RFC 5681 4.2): the first carries the SACK and
    // the rest repeat it.
    //
    // The sender counts an ACK as a duplicate only when it leaves the
    // cumulative ACK where it was (libtorrent v2.0.15
    // utp_stream.cpp:2723-2728). When the read also took packets in order,
    // the first ACK moves it and counts for nothing, so the duplicates all
    // follow it.
    fn send_due_ack(&mut self, cx: &mut std::task::Context<'_>) -> crate::Result<bool> {
        let duplicates = self.duplicate_acks_owed();
        let mut moves_ack = self.last_consumed_remote_seq_nr != self.last_sent_ack_nr;
        let mut left = if moves_ack {
            duplicates + 1
        } else {
            duplicates.max(1)
        };
        let mut sent = false;
        while left > 0 {
            if !self.send_ack(cx)? {
                // The socket took no more: what is left stays owed, and
                // goes when it is writable again, counted as the repeats
                // they are.
                self.ack_due = true;
                return Ok(sent);
            }
            let moved = std::mem::take(&mut moves_ack);
            if self.ack_repeating && !moved {
                self.socket.stats.duplicate_acks_sent.increment(1);
            } else {
                self.socket.stats.immediate_acks.increment(1);
            }
            if !moved {
                self.reordered_unacked = self.reordered_unacked.saturating_sub(1);
            }
            self.ack_repeating = true;
            sent = true;
            left -= 1;
        }
        self.reordered_unacked = 0;
        self.ack_repeating = false;
        Ok(sent)
    }

    // The duplicate ACKs the packets taken past a hole are owed. A data
    // packet sent meanwhile leaves the count as it is.
    fn duplicate_acks_owed(&self) -> u8 {
        let held = self.user_rx.assembler_packets();
        if held > SACK_DUP_THRESH as usize {
            return 0;
        }
        self.reordered_unacked.min(held as u8)
    }

    fn maybe_send_fin(&mut self, cx: &mut std::task::Context<'_>) -> crate::Result<bool> {
        if self.this_poll.transport_pending {
            return Ok(false);
        }

        let seq_nr = match self.state.our_fin_if_unacked() {
            Some(seq_nr) => seq_nr,
            None => return Ok(false),
        };

        // Only send fin after all the outstanding data was sent.
        if seq_nr != self.last_sent_seq_nr + 1 {
            return Ok(false);
        }

        let mut fin = self.outgoing_header();
        fin.set_type(Type::Fin);
        fin.seq_nr = seq_nr;
        if self.send_control_packet(cx, &fin)? {
            self.fin_sends += 1;
            self.timers.retransmit.arm(
                self.this_poll.now,
                self.rtte.retransmission_timeout(),
                false,
                TimerReason::DataSent,
            );
            self.last_sent_seq_nr = seq_nr;
            if seq_nr.is_after(self.highest_sent_seq_nr) {
                self.highest_sent_seq_nr = seq_nr;
            }
            return Ok(true);
        }
        Ok(false)
    }

    // Nothing waits or is in flight, and the send buffer holds `held` bytes
    // of memory. What it grew by goes back once the largest window it could
    // have carried has decayed, a timeout at a time, to one that the size a
    // stream starts with serves: a buffer grows to twice its window.
    fn return_idle_send_buffer(&mut self, held: usize) {
        let opts = self.socket.opts();
        let initial = opts.vsock_tx_bufsize_bytes_initial;
        let timer = &mut self.timers.idle_send_buffer;
        if held <= initial.get() {
            timer.turn_off(TimerReason::BufferAtFirstSize);
        } else if timer.expired(self.this_poll.now) {
            timer.turn_off(TimerReason::Idle);
            self.user_tx.shrink_empty(initial);
        } else if timer.poll_at().is_none() {
            let timeouts = idle_timeouts(opts.vsock_tx_bufsize_bytes_max.get(), initial.get() / 2);
            let delay = self.rtte.retransmission_timeout() * timeouts;
            timer.arm(self.this_poll.now, delay, false, TimerReason::NothingToSend);
        }
    }

    fn split_tx_queue_into_segments(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> crate::Result<()> {
        let tx_len = {
            let mut g = self.user_tx.locked.write();
            let c = self.user_tx.ring.lock();
            let tx_len = c.len();

            if tx_len == 0 {
                update_optional_waker(&mut g.dispatcher_waker, cx);
                let held = c.capacity();
                drop(g);
                drop(c);
                self.return_idle_send_buffer(held);
                return Ok(());
            }
            self.timers
                .idle_send_buffer
                .turn_off(TimerReason::DataToSend);

            // Grow the send buffer if it's approaching limits.
            // The 0.9 value found empirically.
            //
            // The buffer holds what is in flight as well as what waits, and
            // the window grows only while the flight fills it, so a buffer
            // no larger than the window would pin the window where the
            // buffer stopped. It grows to a window in flight and a window
            // waiting, in one step. The next write that does not fit grows
            // it as far: a stream that resumes with a buffer at its first
            // size gets back what its last window took.
            let grow_limit = self
                .congestion_controller
                .window()
                .min(self.last_remote_window as usize)
                .saturating_mul(2)
                .min(self.socket.opts().vsock_tx_bufsize_bytes_max.get());
            let cap = c.capacity();
            let full_ratio = tx_len as f64 / cap as f64;
            g.allowed = grow_limit;
            drop(g);
            drop(c);

            if cap < grow_limit && full_ratio > 0.9 {
                let new_cap = self.user_tx.grow(grow_limit);
                if let Some(new_cap) = new_cap {
                    tracing::debug!(new_cap, tx_len, grow_limit, "grew send buffer");
                    let w = self.user_tx.locked.write().writer_waker.take();
                    if let Some(w) = w {
                        w.wake();
                    }
                }
            }

            tx_len
        };

        if matches!(
            self.state,
            VirtualSocketState::LastAck { .. } | VirtualSocketState::Closed
        ) {
            trace!(?self.state, "both directions are closing, not segmenting further");
            return Ok(());
        }

        match self.user_tx_segments.expire_mtu_probe(
            self.timers.retransmit.expired(self.this_poll.now)
                && self.user_tx_segments.sole_outstanding_is_mtu_probe()
                && !(self.fin_sends > 0 && self.state.our_fin_if_unacked().is_some()),
        ) {
            ExpiredProbe::Expired {
                rewind_to,
                payload_size,
            } => {
                debug!(payload_size, ?self.last_sent_seq_nr, ?rewind_to, "MTU probe expired");
                if self.timers.retransmit.report_expiry() {
                    self.socket.stats.timeouts.increment(1);
                }
                // In case the retransmit timer expired, this is not "real" expiry, but expiry due to us sending
                // too large segment. So ignore the retransmit timer, pretend it didn't fire.
                self.timers.retransmit.turn_off(TimerReason::MtuProbe);
                self.rto_retransmissions = 0;

                // The probe goes again whole, under its own sequence
                // number, as ordinary data: the ceiling below lowers the
                // segments cut after it, not the probe.
                if self.last_sent_seq_nr.is_after(rewind_to) {
                    self.last_sent_seq_nr = rewind_to;
                }
                self.segment_sizes.on_probe_failed(payload_size);
            }
            // While the probe is unanswered, what is written behind it goes
            // out in packets of the proven size, as libtorrent sends no
            // second probe while one is out and cuts the rest at
            // m_mtu_floor (v2.0.15 utp_stream.cpp:1497-1506, 1528-1532).
            ExpiredProbe::NotExpired => trace!("MTU probe out: cutting at the proven size"),
            ExpiredProbe::Empty => {}
        }
        let mut probe_out = self.user_tx_segments.has_live_mtu_probe();

        let segmented_len = self.user_tx_segments.total_len_bytes();

        if tx_len < segmented_len {
            return Err(Error::BugInBufferComputations {
                user_tx_buflen: try_shrink_or_neg!(tx_len),
                segmented_len: try_shrink_or_neg!(segmented_len),
            });
        }

        let mut remaining = tx_len - segmented_len;

        let mut remote_window_remaining = self.last_remote_window as usize;

        trace!(
            remote_window_remaining,
            congestion_controller_window = self.congestion_controller.window(),
            remaining,
            self.last_remote_window
        );

        // A probe is cut only while the congestion window holds more than
        // three packets of the proven size, header included, so packets
        // that are no probes go around it and its loss tells of its size,
        // not of congestion (libtorrent v2.0.15 utp_stream.cpp:1522-1530,
        // `(m_cwnd >> 16) > m_mtu_floor * 3`). The window does not change
        // while this pass cuts.
        let min_ss = self.segment_sizes.mss();
        let probe_room = self.congestion_controller.cwnd_bytes()
            > 3 * usize::from(min_ss.saturating_add(UTP_HEADER));
        // While packets are held past a hole, a segment is cut short by the
        // SACK its packet will carry, as libtorrent takes the SACK out of
        // the packet's payload (v2.0.15 utp_stream.cpp:1536-1560), unless
        // that would leave less than half a packet of payload.
        let sack_reserve = self
            .user_rx
            .selective_ack()
            .map(|sack| sack.as_bytes().len() + SACK_EXTENSION_HEADER)
            .filter(|reserve| *reserve <= usize::from(min_ss) / 2)
            .unwrap_or(0);
        // While a probe is due and the window is too small for it, no more
        // is cut than may be in flight, so the probe is cut once the window
        // has grown, not after everything written. While a probe is out, no
        // more is cut than may be in flight either, so only the packets sent
        // before its answer take the proven size: libtorrent sizes each
        // packet as it sends it (v2.0.15 utp_stream.cpp:1528-1532). Segments
        // a SACK reported delivered are out of the network and do not count.
        // A stream with no probe due or out cuts as far ahead as before.
        let mut hold = (!probe_room || probe_out).then(|| {
            (
                self.congestion_controller.window(),
                self.user_tx_segments.undelivered_bytes(),
            )
        });

        // Whether the loop stopped for want of written data.
        let mut starved = remaining == 0;
        while remaining > 0 && remote_window_remaining > 0 {
            if let Some((window, undelivered)) = hold
                && (probe_out || self.segment_sizes.probe_due())
                && undelivered >= window
            {
                trace!(
                    window,
                    probe_out, "probe due or out: segmenting no further than the window"
                );
                starved = false;
                break;
            }
            let ss = if probe_room && !probe_out {
                self.segment_sizes.next_segment_size()
            } else {
                min_ss
            };
            let ss = if ss > min_ss {
                usize::from(ss)
            } else {
                usize::from(ss) - sack_reserve
            };
            let max_payload_size = ss.min(remote_window_remaining);
            let payload_size = max_payload_size.min(remaining);

            // Run Nagle algorithm to prevent sending too many small segments.
            {
                let can_send_full_payload = payload_size == max_payload_size;
                let data_in_flight = !self.user_tx_segments.is_empty();

                if self.socket_opts.nagle && !can_send_full_payload && data_in_flight {
                    trace!(max_payload_size, "nagle: buffering more data");
                    starved = true;
                    break;
                }
            }

            let is_mtu_probe = payload_size > min_ss as usize;

            if !self.user_tx_segments.enqueue(payload_size, is_mtu_probe) {
                break;
            }
            self.segment_sizes.on_segmented(is_mtu_probe);
            if let Some((_, undelivered)) = hold.as_mut() {
                *undelivered += payload_size;
            }
            remaining -= payload_size;
            remote_window_remaining -= payload_size;
            starved = remaining == 0;
            trace!(bytes = payload_size, "segmented");

            if is_mtu_probe {
                trace!(payload_size, "MTU probe cut, the rest at the proven size");
                probe_out = true;
                hold.get_or_insert((
                    self.congestion_controller.window(),
                    self.user_tx_segments.undelivered_bytes(),
                ));
            }
        }

        trace!(
            remaining,
            remote_window_remaining,
            user_tx_segments_segments = self.user_tx_segments.total_len_packets(),
            user_tx_segments_bytes = self.user_tx_segments.total_len_bytes(),
            segment_sizes = ?self.segment_sizes.log_debug(),
            "split_tx_queue_into_segments finished",
        );

        self.this_poll.unsegmented_data = remaining;

        // Everything written is segmented: the next write wakes the stream,
        // so what the writer adds goes out without waiting for an ACK. A
        // send buffer smaller than the flight is otherwise refilled once per
        // ACK, and never seen full enough to grow.
        if starved {
            update_optional_waker(&mut self.user_tx.locked.write().dispatcher_waker, cx);
        }

        Ok(())
    }

    /// Before dying, ensure cleanup and notifications are done.
    fn just_before_death(&mut self, cx: &mut std::task::Context<'_>, error: Option<&crate::Error>) {
        if let Some(err) = error {
            trace!("just_before_death: {err:#}");
        } else {
            trace!("just_before_death: no error");
        }
        self.closed = true;
        self.close_error = error.cloned();

        if let Some(e) = error {
            self.user_rx.enqueue_error(e.clone());
        }

        // This will close the reader.
        self.user_rx.mark_vsock_closed();

        // This will close the writer.
        self.user_tx.mark_vsock_closed();

        // A stream that fails tells the remote with a reset, so the remote
        // ends its side now instead of retransmitting into its own timeout.
        // A reset the remote sent needs no answer, and a remote that went
        // quiet after our FIN, acknowledged or not, is the ordinary end of a
        // close: libtorrent sends nothing then (v2.1.2 utp_stream.cpp:3495).
        let closing = self.state.is_local_fin_or_later();
        if error.is_some_and(|error| match error {
            Error::StResetReceived | Error::FinUnacknowledged => false,
            Error::RemoteInactiveForTooLong => !closing,
            Error::ErrorSendingSyn(_)
            | Error::SynCutShort
            | Error::ConnectionIdsExhausted
            | Error::TaskCancelled
            | Error::Recv(_)
            | Error::Send(_)
            | Error::BugTooSmallBuffer { .. }
            | Error::BugInBufferComputations { .. }
            | Error::BugTruncateFront { .. }
            | Error::BugAssemblerMissingSlot(_)
            | Error::BugCantEnqueue
            | Error::BugRecvInClosed
            | Error::BugUnexpectedPacketInSynReceived
            | Error::BugUnreachable
            | Error::BugInvalidMessageExpectedStDataOrFin
            | Error::BugOffsetBeyondBufferBounds
            | Error::BugRequestedLengthExceedsBufferBounds
            | Error::ZeroPayloadStData
            | Error::SerializeTooSmallBuffer
            | Error::ValidateLinkMtuExceedsU16
            | Error::ValidateMtuTooLow { .. }
            | Error::MaxRetransmissionsReached
            | Error::MaxSynAckRetransmissionsReached
            | Error::TimedOut
            | Error::ConnectTimedOut
            | Error::ConnectRefused
            | Error::DispatcherDead
            | Error::SocketClosed
            | Error::SocketDied
            | Error::WriteAfterShutdown
            | Error::WriterDropped
            | Error::BugEmptyPayload
            | Error::ShutdownWithoutRuntime
            | Error::ShutdownOwnerGone
            | Error::Register(_) => true,
        }) {
            let mut reset = self.outgoing_header();
            reset.set_type(Type::Reset);
            if let Err(e) = self.send_control_packet(cx, &reset) {
                trace!("error sending ST_RESET: {e:#}")
            }
        }
    }

    fn state_is_closed(&self) -> bool {
        self.state.is_closed(self.socket_opts.wait_for_last_ack)
    }

    fn process_all_incoming_messages(
        &mut self,
        cx: &mut std::task::Context<'_>,
        remaining: &mut usize,
    ) -> crate::Result<()> {
        let mut result = ProcessIncomingMessageResult::default();
        let mut processed: usize = 0;

        while *remaining > 0 {
            let Poll::Ready(msg) = self.rx.poll_next(cx) else {
                break;
            };
            let msg = match msg {
                Ok(msg) => {
                    *remaining -= 1;
                    msg
                }
                Err(Stop::DrainMark) => {
                    // The packets of one read are taken; the ACK they owe
                    // goes after this pass's sends, which may carry it.
                    if self.ack_deferred && !self.socket_opts_benchmark_delayed_acks() {
                        if self.rx.has_packets_queued() {
                            self.socket
                                .stats
                                .drain_marks_with_packets_queued
                                .increment(1);
                        }
                        self.ack_due = true;
                        self.this_poll.drained = true;
                        break;
                    }
                    continue;
                }
                Err(Stop::Closed) => {
                    // This could happen only when we were removed from socket.streams(), of if socket dispatcher is dead.
                    // This should not have happened!
                    // But if it did, we won't be able to receive any more messages.
                    // We need to send FIN in this case, but we can't wait for its ACK to arrive back, cause we can't
                    // receive any messages!

                    trace!("can't receive messages anymore. Transitioning to Closed");
                    self.transition_to_fin_wait_1();
                    self.maybe_send_fin(cx)?;
                    log_if_changed!(Level::DEBUG, "state", self, |s| s.state, |s| s.state =
                        VirtualSocketState::Closed);
                    return Ok(());
                }
            };
            result.update(&self.process_incoming_message(cx, msg)?);
            processed += 1;
            if self.state_is_closed() {
                // No later drain reaches a closed stream: the ACK it owes,
                // such as for the remote's FIN, goes in this pass.
                self.ack_due |= self.ack_deferred;
                break;
            }
            if self.this_poll.transport_pending {
                break;
            }
        }

        if result.on_ack_result.acked_segments_count > 0
            || result.on_ack_result.newly_sacked_segment_count > 0
        {
            // Exit RTO mode.
            self.rto_retransmissions = 0;

            // The watermark never falls behind the first unacknowledged
            // packet (libtorrent v2.0.15 utp_stream.cpp:2750-2751).
            let snd_una = self.user_tx_segments.next_seq_nr()
                - self.user_tx_segments.total_len_packets() as u16;
            if self.fast_resend_seq_nr.is_before(snd_una) {
                self.fast_resend_seq_nr = snd_una;
            }
            // The flight moved: a tail probe waits from now, and a probe
            // acknowledged ends its flight's.
            self.timers.tail_probe.turn_off(TimerReason::AckReceived);
            if self
                .tail_probe_seq_nr
                .is_some_and(|probe| probe.is_before(snd_una))
            {
                self.tail_probe_seq_nr = None;
            }

            // Reset retransmit timer.
            if self.user_tx_segments.is_empty() && self.state.our_fin_if_unacked().is_none() {
                // If all outstanding data ACKed, turn off the timer.
                self.timers
                    .retransmit
                    .turn_off(TimerReason::AllAcknowledged);
                self.idle_since = Some(self.this_poll.now);

                self.timers
                    .remote_inactivity_timer
                    .turn_off(TimerReason::TxEmpty);
            } else {
                // When an ACK is received that acknowledges new data, restart the
                // retransmission timer.
                self.timers.retransmit.arm(
                    self.this_poll.now,
                    self.rtte.retransmission_timeout(),
                    true,
                    TimerReason::NewDataAcknowledged,
                );

                self.restart_remote_inactivity_timer();
            }
        }

        if result.on_ack_result.acked_segments_count > 0 {
            // Cleanup user side of TX queue, remove the ACKed bytes from the front of it,
            // and notify the writer.
            {
                let mut g = self.user_tx.locked.write();
                self.user_tx
                    .truncate_front(result.on_ack_result.acked_bytes)?;

                let waker = g.writer_waker.take();

                // Waking under lock may slow things down.
                drop(g);

                if let Some(w) = waker {
                    w.wake();
                }
            }

            trace!(?result.on_ack_result, "removed ACKed tx messages");
        }

        // Any valid packet from the remote ends the run of timeouts and
        // restarts the timer, after its ACKs are taken: libtorrent v2.0.15
        // utp_stream.cpp:2807-2810. The timer runs from when the stream
        // takes the packet, as the restart on new data acknowledged does;
        // only the RTT sample uses the packet's receive time. While the
        // remote is heard, the head is resent on its loss evidence, not on
        // the timer.
        if std::mem::take(&mut self.this_poll.heard_remote)
            && self.timers.retransmit.poll_at().is_some()
        {
            self.timers.retransmit.arm(
                self.this_poll.now,
                self.rtte.retransmission_timeout(),
                true,
                TimerReason::RemoteHeard,
            );
        }

        let budget_spent = std::mem::take(&mut self.budget_spent);
        if processed > 0 {
            let grant = processed.saturating_mul(FAST_RESENDS_PER_ACK);
            self.budget_from_timer = false;
            self.fast_resend_budget = if self.resend_refused {
                self.fast_resend_budget.saturating_add(grant)
            } else {
                grant
            };
        } else if budget_spent {
            // The ACKs' budget ends with the pass that spent it: libtorrent
            // fast-resends only while it handles an ACK (utp_stream.cpp
            // v2.0.15:1340-1355, 2814-2833). A resend the socket refused, or
            // the pacer held back, keeps its budget until it goes; libtorrent
            // has no pacer and sends it with the ACK.
            self.fast_resend_budget = 0;
            self.budget_from_timer = false;
        } else if self.fast_resend_budget > 0 {
            // Kept past its ACK's pass, the budget's resends ask the window,
            // as libtorrent's resends that are no fast resends do
            // (:1990-1997).
            self.budget_from_timer = true;
        }
        if let Some(rec) = self.recovery.recovering_mut() {
            // A resend outrun by later deliveries may have waited long
            // enough to count lost, with no ACK to count it: the pipe is
            // counted again on every pass. The wait that ran out grants a
            // budget, and those resends ask the window, as libtorrent's
            // resends that are no fast resends do (:1990-1997).
            if processed == 0
                && self.fast_resend_budget == 0
                && rec
                    .pipe_estimate
                    .reorder_at
                    .is_some_and(|at| at <= self.this_poll.now)
            {
                self.fast_resend_budget = FAST_RESENDS_PER_ACK;
                self.budget_from_timer = true;
            }
            rec.pipe_estimate = self.user_tx_segments.calc_pipe(
                rec.high_rxt,
                self.last_sent_seq_nr,
                self.highest_sent_seq_nr,
                self.rtte.roundtrip_time(),
                self.this_poll.now,
            );
        } else if processed > 0
            && let Some(reorder_at) = self.recovery.waiting_reorder_at_mut()
        {
            // Waiting for the recovery point, the SACKs still mark what is
            // lost; the pipe itself is not used.
            *reorder_at = self
                .user_tx_segments
                .calc_pipe(
                    self.user_tx_segments.acked_seq_nr(),
                    self.last_sent_seq_nr,
                    self.highest_sent_seq_nr,
                    self.rtte.roundtrip_time(),
                    self.this_poll.now,
                )
                .reorder_at;
        }

        Ok(())
    }

    fn socket_opts_benchmark_delayed_acks(&self) -> bool {
        #[cfg(test)]
        {
            self.socket_opts.benchmark_delayed_acks
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    fn process_incoming_message(
        &mut self,
        cx: &mut std::task::Context<'_>,
        event: IngressEvent,
    ) -> crate::Result<ProcessIncomingMessageResult> {
        let payload_dropped = event.payload_dropped;
        let msg = event.message;
        let span = trace_span!("msg",
            seq_nr=%msg.header.seq_nr,
            ack_nr=%msg.header.ack_nr,
            len=msg.payload().len(),
            msgtype=?msg.header.get_type()
        );
        let _span_g = span.enter();

        trace!("processing message");

        // Process state changes and invalid packets.
        use Type::*;
        use VirtualSocketState::*;
        let hdr = &msg.header;

        let previously_seen_remote_fin = self.state.is_remote_fin_or_later();

        // Anchor the admitted interval to its oldest duplicate ACK. Neither
        // a future ACK nor an ambiguous half-space value belongs to it.
        let oldest_ack = self.user_tx_segments.acked_seq_nr() - 3;
        let ack_span = self.highest_sent_seq_nr.forward_distance_from(oldest_ack);
        if hdr.htype != Syn
            && (ack_span >= SEQUENCE_HALF_SPACE
                || hdr.ack_nr.forward_distance_from(oldest_ack) > ack_span)
        {
            trace!("dropping packet, its ack is outside the sent interval");
            self.socket.stats.invalid_packets.increment(1);
            return Ok(Default::default());
        }

        let max_packets_reorder =
            crate::stream_rx::reorder_capacity(self.socket_opts.vsock_rx_bufsize).get();
        let receive_delta = hdr
            .seq_nr
            .signed_offset_from(self.last_consumed_remote_seq_nr);
        if self.state != SynReceived
            && receive_delta.is_none_or(|offset| offset > max_packets_reorder as isize)
        {
            trace!("dropping packet, its sequence is past the receive reorder window");
            self.socket.stats.redundant_packets.increment(1);
            return Ok(Default::default());
        }

        match (self.state, hdr.get_type()) {
            // From real world packets: if ST_RESET acks our FIN, it's ok
            (LastAck { our_fin, .. }, Reset) if hdr.ack_nr == our_fin => {
                self.state = Closed;
                return Ok(Default::default());
            }
            (_, Reset) => {
                self.state = Closed;
                return Err(Error::StResetReceived);
            }
            (_, Syn) => {
                trace!("unexpected ST_SYN, ignoring");
                self.socket.stats.invalid_packets.increment(1);
                return Ok(Default::default());
            }
            (Closed, _) => {
                return Err(Error::BugRecvInClosed);
            }
            (SynReceived, _) => return Err(Error::BugUnexpectedPacketInSynReceived),
            (SynAckSent { .. }, Data | State) => {
                if hdr.ack_nr != self.seq_nr - 1 {
                    trace!("dropping packet, we expected a different ack_nr");
                    self.socket.stats.invalid_packets.increment(1);
                    return Ok(Default::default());
                }

                trace!("state: syn-ack-sent -> established");
                self.restart_remote_inactivity_timer();
                self.state = Established;
            }
            (SynAckSent { .. }, Fin) => {
                if hdr.ack_nr != self.seq_nr - 1
                    || hdr.seq_nr != self.last_consumed_remote_seq_nr + 1
                {
                    trace!("dropping FIN, its handshake acknowledgement or sequence is invalid");
                    self.socket.stats.invalid_packets.increment(1);
                    return Ok(Default::default());
                }
                trace!("state: syn-ack-sent -> close-wait");
                self.timers
                    .syn_ack_resend
                    .turn_off(TimerReason::FinConfirmedHandshake);
                self.restart_remote_inactivity_timer();
                self.state = CloseWait {
                    remote_fin: hdr.seq_nr,
                };
            }

            (Established, Data | State) => {}

            // Fin received in an expected state, but its sequence number is wrong
            (Established | FinWait1 { .. } | FinWait2, Fin)
                if hdr.seq_nr != self.last_consumed_remote_seq_nr + 1 =>
            {
                trace!(
                    hdr=%hdr.short_repr(),
                    "dropping FIN, expected seq_nr to be {}",
                    self.last_consumed_remote_seq_nr + 1
                );
                self.socket.stats.invalid_packets.increment(1);
                return Ok(Default::default());
            }

            (Established, Fin) => {
                trace!("state: established -> close-wait");
                self.state = CloseWait {
                    remote_fin: hdr.seq_nr,
                }
            }

            (FinWait1 { our_fin }, Fin) if hdr.ack_nr == our_fin => {
                trace!("state: fin-wait-1 -> closed");
                self.state = Closed;
            }
            (FinWait1 { our_fin }, Fin) => {
                trace!("state: fin-wait-1 -> last-ack");
                self.state = LastAck {
                    our_fin,
                    remote_fin: hdr.seq_nr,
                }
            }

            (FinWait1 { our_fin }, Data | State) if hdr.ack_nr == our_fin => {
                trace!("state: fin-wait-1 -> fin-wait-2");
                self.restart_remote_inactivity_timer();
                self.state = FinWait2;
            }
            (FinWait1 { .. }, Data | State) => {}
            (FinWait2, Fin) => {
                trace!("state: fin-wait-2 -> closed");
                self.restart_remote_inactivity_timer();
                self.state = Closed;
            }
            (FinWait2, Data | State) => {}

            (LastAck { our_fin, .. }, _) if hdr.ack_nr == our_fin => {
                trace!("state: last-ack -> closed");
                self.restart_remote_inactivity_timer();
                self.state = Closed;
            }

            (CloseWait { remote_fin } | LastAck { remote_fin, .. }, _)
                if hdr.seq_nr.is_after(remote_fin) =>
            {
                if hdr.htype == Data {
                    trace!(hdr=%hdr.short_repr(), ?remote_fin, "received higher seq nr than remote FIN, dropping packet");
                    self.socket.stats.invalid_packets.increment(1);
                    return Ok(Default::default());
                } else {
                    // We COULD drop this packet, but turns out it happens very often in the wild.
                    trace!(hdr=%hdr.short_repr(), ?remote_fin, "received higher seq nr than remote FIN, ignoring this");
                }
            }

            (CloseWait { .. } | LastAck { .. }, _) => {}
        }

        // A packet past every check: the remote is there.
        self.confirmed = true;
        self.last_remote_packet = self.this_poll.now;
        self.rtte.on_valid_packet();
        self.this_poll.heard_remote = true;

        // An ACK may report a packet whose send was recorded since the
        // poll began; it is timed from that send.
        self.take_departures();
        if let Some(sack) = &msg.header.extensions.selective_ack {
            self.socket.stats.sacks_received.increment(1);
            self.socket
                .stats
                .sack_bits_received
                .increment(sack.as_bitslice().count_ones() as u64);
        }
        let in_flight_before = self
            .user_tx_segments
            .calc_flight_size(self.last_sent_seq_nr);
        let result = ProcessIncomingMessageResult {
            on_ack_result: self
                .user_tx_segments
                .remove_up_to_ack(msg.received, &msg.header),
        };
        let mss_before = self.segment_sizes.mss();
        self.segment_sizes
            .on_payload_delivered(result.on_ack_result.max_acked_payload_size);
        // A proven larger size reaches the segments cut at the old one and
        // not yet sent: they go back to be cut again, as libtorrent sizes
        // each packet when it sends it (v2.0.15 utp_stream.cpp:1532, 1559).
        if self.segment_sizes.mss() > mss_before {
            let dropped = self.user_tx_segments.drop_unsent();
            trace!(
                dropped,
                mss = self.segment_sizes.mss(),
                "unsent segments go back to be cut larger"
            );
        }
        self.congestion_controller
            .set_mss(self.segment_sizes.mss() as usize);

        // Update RTT and RTO if not in recovery. In recovery we get very delayed info
        // for packets beyond sack depth.
        if let (false, Some(rtt)) = (self.recovery.is_recovering(), result.on_ack_result.new_rtt) {
            log_every_ms_if_changed!(
                500,
                RTTE_TRACING_LOG_LEVEL,
                "rtte:sample",
                self,
                |s| s.rtte,
                |s| s.rtte.sample(rtt)
            );
        }
        self.congestion_controller
            .set_remote_window(msg.header.wnd_size as usize);
        let sampled = self.delay.on_packet(
            msg.received,
            (msg.received - self.socket_created).as_micros() as u32,
            msg.header.timestamp_microseconds,
            msg.header.timestamp_difference_microseconds,
        );
        let acked_bytes =
            result.on_ack_result.acked_bytes + result.on_ack_result.newly_sacked_byte_count;
        if let Some(rtt) = result.on_ack_result.new_rtt {
            self.congestion_controller.on_round_trip(rtt);
        }
        if sampled.is_some() && acked_bytes > 0 && in_flight_before > 0 {
            let in_flight_after = self
                .user_tx_segments
                .calc_flight_size(self.last_sent_seq_nr);
            let segment = usize::from(self.segment_sizes.probe_size());
            let ceiling = self.pacer.flight_ceiling();
            self.congestion_controller.on_delay_sample(
                DelaySample {
                    delay: self.delay.controller_delay(result.on_ack_result.new_rtt),
                    acked_bytes,
                    in_flight_before,
                    in_flight_after,
                    segment,
                    flight_bound_held: ceiling < self.congestion_controller.window()
                        && in_flight_after + acked_bytes + segment > ceiling,
                },
                &self.socket.stats,
            );
        }
        self.socket.stats.max_congestion_window_bytes.fetch_max(
            self.congestion_controller.cwnd_bytes() as u64,
            Ordering::Relaxed,
        );
        self.last_remote_window = msg.header.wnd_size;

        self.congestion_controller
            .advance_loss_gate(self.user_tx_segments.acked_seq_nr());
        self.congestion_controller.on_acknowledged(
            self.user_tx_segments.acked_seq_nr(),
            self.highest_sent_seq_nr + 1,
        );
        self.recovery.on_ack(
            &msg.header,
            &result.on_ack_result,
            &mut self.user_tx_segments,
            &mut self.congestion_controller,
            crate::recovery::AckContext {
                last_sent_seq_nr: self.last_sent_seq_nr,
                next_seq_nr: self.highest_sent_seq_nr + 1,
                now: self.this_poll.now,
                rtt: self.rtte.roundtrip_time(),
                stats: &self.socket.stats,
            },
        );

        if msg.header.get_type() == Data {
            self.socket.stats.data_packets_received.increment(1);
        }
        if payload_dropped {
            self.defer_ack(DeferReason::PayloadRefused);
            return Ok(result);
        }

        let Some(receive_delta) = receive_delta else {
            return Ok(result);
        };
        let offset = receive_delta - 1;

        match msg.header.get_type() {
            Data => {
                if offset < 0 {
                    trace!(
                        %self.last_consumed_remote_seq_nr,
                        "ignoring message, we already processed it. There might be packet loss, resending ACK."
                    );
                    self.defer_ack(DeferReason::Duplicate);
                    self.socket.stats.redundant_packets.increment(1);
                    self.socket
                        .stats
                        .incoming_already_acked_data_packets
                        .increment(1);
                    return Ok(result);
                }

                trace!(payload_size = msg.payload().len(), "received ST_DATA");
                trace!(
                    offset,
                    %self.last_consumed_remote_seq_nr,
                    "adding ST_DATA message to assember"
                );

                let assembler_was_empty = self.user_rx.assembler_empty();
                let hdr = msg.header;

                match self.user_rx.add_remove(cx, msg, offset as usize)? {
                    AssemblerAddRemoveResult::Consumed {
                        sequence_numbers,
                        bytes,
                    } => {
                        if sequence_numbers > 0 {
                            trace!(sequence_numbers, "consumed messages");
                            self.socket
                                .stats
                                .consumed_data_seq_nrs
                                .increment(sequence_numbers as u64);
                            self.socket.stats.consumed_bytes.increment(bytes as u64);
                        } else {
                            self.socket.stats.out_of_order_packets.increment(1);
                            self.reordered_unacked = self.reordered_unacked.saturating_add(1);
                            weaver_log_throttle::debug_throttled!(every = std::time::Duration::from_millis(500), header=%hdr.short_repr(), offset, ?self.last_consumed_remote_seq_nr, "out of order");
                        }

                        self.on_remote_data();
                        self.last_consumed_remote_seq_nr += sequence_numbers as u16;
                    }
                    AssemblerAddRemoveResult::Unavailable => {
                        weaver_log_throttle::debug_throttled!(every = std::time::Duration::from_millis(500), header=%hdr.short_repr(), offset,
                            ?self.last_consumed_remote_seq_nr, "cannot reassemble message, ignoring it");
                    }
                    AssemblerAddRemoveResult::AlreadyPresent => {
                        weaver_log_throttle::debug_throttled!(every = std::time::Duration::from_millis(500), header=%hdr.short_repr(), offset,
                            ?self.last_consumed_remote_seq_nr, "already present in assembler");
                    }
                }

                // Every DATA packet, in order or not, defers its ACK to
                // the drain of the receive loop; the ACK then carries the
                // SACK of what arrived out of order (libtorrent v2.0.15
                // utp_stream.cpp:3004-3034, 3197).
                trace!(
                    out_of_order = !self.user_rx.assembler_empty() || !assembler_was_empty,
                    "deferring ACK"
                );
                self.defer_ack(DeferReason::Data);
            }
            State => {}
            Reset => return Err(Error::StResetReceived),
            Fin => {
                if let Some(close_reason) = msg.header.extensions.close_reason {
                    debug!("remote closed with {close_reason:?}");
                    // A FIN is resent until it is acknowledged: the stream
                    // counts under the first reason it was given.
                    if !self.remote_close_reason_counted {
                        self.remote_close_reason_counted = true;
                        self.socket.stats.remote_close_reasons[close_reason.bucket()].increment(1);
                    }
                }

                // libtorrent v2.0.15 utp_stream.cpp:2892.
                self.defer_ack(DeferReason::Fin);

                if !previously_seen_remote_fin && offset >= 0 {
                    self.last_consumed_remote_seq_nr = hdr.seq_nr;
                    self.user_rx.add_remove(cx, msg, offset as usize)?;
                }
            }
            Syn => {
                trace!("ignoring unexpected ST_SYN packet: {:?}", msg.header);
            }
        }
        Ok(result)
    }

    fn should_send_window_update(&self) -> bool {
        if self.state.is_remote_fin_or_later() {
            return false;
        }
        // A remote sends only whole packets into the window we last
        // advertised, so announce a window that closed, opened from zero, or
        // grew by a packet since it was too small for a packet of any size.
        // Above that, the remote can send, and the ACKs its packets draw
        // carry the window, as libtorrent's do: it sends nothing when its
        // reader frees buffer (utp_stream.cpp v2.0.15:599-731).
        let current = self.rx_window();
        let mss = u32::from(self.segment_sizes.mss());
        let changed = (current == 0) ^ (self.last_sent_window == 0)
            || (self.last_sent_window < MAX_UDP_PAYLOAD
                && current.saturating_sub(self.last_sent_window) >= mss);
        if changed {
            trace!(
                self.last_sent_window,
                current = self.rx_window(),
                "need to send a window update"
            );
            return true;
        }
        false
    }

    fn defer_ack(&mut self, reason: DeferReason) {
        trace!(reason = reason.as_str(), "deferring ACK");
        self.ack_deferred = true;
    }

    // Data shows the remote alive. It has a time to keep only while it owes
    // an ACK: silence after the last data is a remote with nothing to say,
    // and libtorrent v2.0.15 counts no timeout then (utp_stream.cpp:3403).
    fn on_remote_data(&mut self) {
        if self.user_tx_segments.is_empty() && !self.state.is_local_fin_or_later() {
            self.timers
                .remote_inactivity_timer
                .turn_off(TimerReason::NothingOwed);
        } else {
            self.restart_remote_inactivity_timer();
        }
    }

    fn restart_remote_inactivity_timer(&mut self) {
        self.timers.remote_inactivity_timer.arm(
            self.this_poll.now,
            self.socket_opts.remote_inactivity_timeout,
            true,
            TimerReason::RemoteAdvanced,
        );
    }

    // When do we need to poll next time based on timers expiring
    // Whether a loss probe may go: data is outstanding, no probe went out
    // for this flight, neither recovery nor the retransmission timer is
    // resending, and every packet queued for the socket's I/O task is known
    // to have left.
    fn tail_probe_due(&self) -> bool {
        self.departing.awaiting.is_empty() && self.tail_probe_due_once_sent()
    }

    // The same, whether or not packets still wait for the socket's I/O
    // task.
    fn tail_probe_due_once_sent(&self) -> bool {
        self.confirmed
            && self.rto_retransmissions == 0
            && self.tail_probe_seq_nr.is_none()
            && !self.recovery.is_recovering()
            && self.last_sent_seq_nr == self.highest_sent_seq_nr
            && self.user_tx_segments.any_outstanding()
            && (self.new_data_waits()
                || self
                    .user_tx_segments
                    .highest_outstanding_data(self.highest_sent_seq_nr)
                    .is_some())
    }

    // Whether the next packet to send is cut and never sent.
    fn new_data_waits(&self) -> bool {
        self.user_tx_segments
            .next_unsent_data(self.highest_sent_seq_nr)
            .is_some()
    }

    #[cfg(test)]
    fn expiry_cause(&self) -> ExpiryCause {
        let Some(head) = self.user_tx_segments.head_for_tests() else {
            return ExpiryCause::Fin;
        };
        if (self.last_remote_window as usize) < head.payload_size {
            return ExpiryCause::PeerWindowClosed;
        }
        if head.sends - head.probe_resends >= 2 {
            return ExpiryCause::ResendLost(head.delivered_sent_later.min(3) as u8);
        }
        match head.delivered_after {
            0 => {}
            1 => return ExpiryCause::OneLaterArrived,
            2 => return ExpiryCause::TwoLaterArrived,
            3 => return ExpiryCause::ThreeLaterArrived,
            _ if head.is_lost => return ExpiryCause::LostNotResent,
            _ => return ExpiryCause::FourLaterArrivedNotLost,
        }
        if self.tail_probe_seq_nr.is_some() {
            return ExpiryCause::TailProbeLost;
        }
        if !self.confirmed {
            ExpiryCause::TailNoProbeUnconfirmed
        } else if self.rto_retransmissions > 0 {
            ExpiryCause::TailNoProbeTimerResending
        } else if self.recovery.is_recovering() {
            ExpiryCause::TailNoProbeRecovering
        } else if self.last_sent_seq_nr != self.highest_sent_seq_nr {
            ExpiryCause::TailNoProbeRewound
        } else if !self.tail_probe_due_once_sent() {
            // Nothing after the head arrived, so the tail is out: it is an
            // MTU probe, with nothing new behind it.
            ExpiryCause::TailNoProbeTailIsMtuProbe
        } else if !self.rtte.has_sample() {
            ExpiryCause::TailNoProbeNoRttSample
        } else {
            ExpiryCause::TailNoProbeTimerFirst
        }
    }

    // Two measured round trips after the last new packet went out or the
    // last ACK came, never under the floor, unless the retransmission timer
    // comes first (RFC 8985 section 7.2: 200 ms more when one packet is out,
    // which a receiver may ACK late). While new data waits, the ACKs that
    // make room for it wake the stream, not the sends, so the wait runs from
    // the pass that queued the last one.
    fn update_tail_probe_timer(&mut self) {
        let departed = self.departing.awaiting.is_empty() || self.new_data_waits();
        if !self.rtte.has_sample() || !departed || !self.tail_probe_due_once_sent() {
            self.timers.tail_probe.turn_off(TimerReason::NoTail);
            return;
        }
        if self.timers.tail_probe.poll_at().is_some() {
            return;
        }
        let one_out = self.user_tx_segments.acked_seq_nr() + 1 == self.highest_sent_seq_nr;
        let wait = (self.rtte.roundtrip_time() * 2).max(LOSS_PROBE_MIN_TIMEOUT)
            + if one_out {
                TAIL_PROBE_LATE_ACK
            } else {
                Duration::ZERO
            };
        if self
            .timers
            .retransmit
            .poll_at()
            .is_some_and(|rto| rto <= self.this_poll.now + wait)
        {
            self.timers.tail_probe.turn_off(TimerReason::TimerFirst);
            return;
        }
        self.timers.tail_probe.arm(
            self.this_poll.now,
            wait,
            false,
            TimerReason::TailOutstanding,
        );
    }

    fn next_timer_to_poll(&mut self) -> Option<Instant> {
        // A send the transport refused goes on its writable wake, which
        // reaches every stream it refused; a timer already due waits for it
        // too, not for the clock.
        let blocked = self.this_poll.transport_pending;
        let now = self.this_poll.now;

        // Wait for the earliest of our timers to fire.
        [
            self.timers.ack_delay_timer.poll_at(),
            self.timers.retransmit.poll_at(),
            self.timers.remote_inactivity_timer.poll_at(),
            self.timers.recovery_pipe_expiry.take().poll_at(), // take() disarms it on every call
            self.timers.syn_ack_resend.poll_at(),
            self.timers.pace.take().poll_at(), // armed again by each pass the pacer stops
            self.timers.tail_probe.poll_at(),
            self.timers.idle_send_buffer.poll_at(),
            // Only ahead: a pass that returns before recovery sends leaves
            // it as it was, and the next ACK or timer counts it.
            self.recovery
                .reorder_at()
                .filter(|at| *at > self.this_poll.now),
        ]
        .into_iter()
        .flatten()
        .filter(|at| !blocked || *at > now)
        .min()
    }

    /// If this is an incoming connection, send back an ACK.
    fn maybe_send_syn_ack(&mut self, cx: &mut std::task::Context<'_>) -> crate::Result<()> {
        let sent_count = match self.state {
            VirtualSocketState::SynReceived => 0,
            VirtualSocketState::SynAckSent { count }
                if self.timers.syn_ack_resend.expired(self.this_poll.now) =>
            {
                count
            }
            VirtualSocketState::SynAckSent { .. } => {
                // Timer hasn't expired yet.
                return Ok(());
            }
            VirtualSocketState::Established
            | VirtualSocketState::CloseWait { .. }
            | VirtualSocketState::FinWait1 { .. }
            | VirtualSocketState::FinWait2
            | VirtualSocketState::LastAck { .. }
            | VirtualSocketState::Closed => {
                self.timers.syn_ack_resend.turn_off(TimerReason::PastSynAck);
                return Ok(());
            }
        };
        if sent_count >= self.socket_opts.syn_resends {
            return Err(Error::MaxSynAckRetransmissionsReached);
        }
        if self.send_ack(cx)? {
            self.state = VirtualSocketState::SynAckSent {
                count: sent_count + 1,
            };

            if sent_count > 0 {
                self.socket.stats.synack_retransmissions.increment(1);
            }
            // After the last, the remote has the connect timeout to answer.
            let wait = if sent_count + 1 >= self.socket_opts.syn_resends {
                self.socket_opts.connect_timeout
            } else {
                SYNACK_RESEND_INTERNAL
            };
            self.timers.syn_ack_resend.arm(
                self.this_poll.now,
                wait,
                true,
                TimerReason::SynAckResent,
            );
        }
        Ok(())
    }

    fn transition_to_fin_wait_1(&mut self) {
        log_if_changed!(Level::DEBUG, "state", self, |s| s.state, |s| {
            s.state.transition_to_fin_wait_1(s.seq_nr);
        });
    }

    /// Once nothing holds the stream, the data it never sent goes, and the
    /// FIN follows what is already in flight. libtorrent v2.0.15
    /// utp_stream.cpp:955-993: destroy() closes, which sends the FIN now
    /// unless a packet waits to go (938-952), then clears the write buffer;
    /// packets already sent stay to be acknowledged or time out.
    fn drop_unsent_data(&mut self) {
        let dropped = self.user_tx_segments.drop_unsent();
        let unsegmented = self.this_poll.unsegmented_data;
        self.user_tx
            .keep_front(self.user_tx_segments.total_len_bytes());
        self.this_poll.unsegmented_data = 0;
        if dropped > 0 || unsegmented > 0 {
            debug!(dropped, unsegmented, "stream released: unsent data dropped");
        }
        self.seq_nr = self.user_tx_segments.next_seq_nr();
    }

    fn unsent_data_exists(&mut self) -> bool {
        // either unsegmented data exists, or unsent data exists or both
        self.this_poll.unsegmented_data > 0
            || self
                .user_tx_segments
                .iter_mut_for_sending(None)
                .any(|s| s.send_count() == 0)
    }

    /// Arms the timer for the earliest timer-driven poll. Every return of
    /// Pending calls this, a send the transport could not take included.
    fn arm_next_poll(&mut self, cx: &mut std::task::Context<'_>) {
        // A flight's tail still with the socket's I/O task: its send wakes
        // the stream, so the tail-loss probe runs from that send. One wake
        // for each batch of departures, and none while more data follows,
        // whose ACKs wake the stream anyway; the retransmission timer is
        // moved to the send on the next poll whatever wakes it.
        if !self.departing.awaiting.is_empty()
            && !self.new_data_waits()
            && self.tail_probe_due_once_sent()
        {
            self.send_gate.wake_on_departure(cx.waker());
        }
        if let Some(instant) = self.next_timer_to_poll() {
            let duration = instant - self.this_poll.now;
            trace!(?duration, "will repoll in");
            if !self.timers.arm_in(cx, duration) {
                trace!(deadline = ?duration, "failed arming poll timer, waking to repoll");
                cx.waker().wake_by_ref();
            }
        }
    }

    fn poll(&mut self, cx: &mut std::task::Context<'_>) -> Poll<crate::Result<()>> {
        const INGRESS_BATCH: usize = 64;
        let mut ingress_remaining = INGRESS_BATCH;

        macro_rules! bail_if_err {
            ($e:expr) => {
                match $e {
                    Ok(()) => {
                        if self.this_poll.restart {
                            continue;
                        }
                    }
                    Err(e) => {
                        self.just_before_death(cx, Some(&e));
                        return Poll::Ready(Err(e));
                    }
                }
            };
        }

        macro_rules! pending_if_cannot_send {
            ($e:expr) => {{
                bail_if_err!($e);
                if self.this_poll.transport_pending {
                    self.arm_next_poll(cx);
                    return Poll::Pending;
                }
                if self.this_poll.restart {
                    continue;
                }
            }};
        }

        self.this_poll.restart = true;

        // Restart can be set by functions within.
        while self.this_poll.restart {
            if ingress_remaining == 0 {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.this_poll.transport_pending = false;
            self.this_poll.now = self.env.now();
            self.this_poll.restart = false;

            bail_if_err!(self.on_send_fault());
            self.take_departures();

            // If this is an incoming connection, send back an ACK.
            pending_if_cannot_send!(self.maybe_send_syn_ack(cx));

            // An ACK owed at the last drain goes before the next packets
            // are taken, as libtorrent sends a deferred ACK first when the
            // socket is writable again (v2.0.15 utp_stream.cpp:1089-1102).
            if self.ack_due {
                pending_if_cannot_send!(self.send_due_ack(cx).map(|_| ()));
            }

            // Read incoming stream.
            pending_if_cannot_send!(self.process_all_incoming_messages(cx, &mut ingress_remaining));

            // Flow control: flush as many in-order messages to user RX as possible.
            bail_if_err!(self.user_rx.flush(cx).map(|_| ()));

            if self
                .timers
                .remote_inactivity_timer
                .expired(self.this_poll.now)
            {
                self.socket.stats.inactivity_timeouts.increment(1);
                let err = Error::RemoteInactiveForTooLong;
                trace!(state=?self.state, "remote was inactive for too long");
                self.just_before_death(cx, Some(&err));
                return Poll::Ready(Err(err));
            }

            bail_if_err!(self.split_tx_queue_into_segments(cx));

            // (Re)send tx queue.
            pending_if_cannot_send!(self.send_tx_queue(cx));

            let released = self.user_rx.is_reader_dropped() && self.user_tx.is_writer_dropped();
            if released && !self.state.is_local_fin_or_later() {
                self.drop_unsent_data();
            }
            if (released || self.user_tx.is_writer_shutdown())
                && !self.unsent_data_exists()
                && !self.state.is_local_fin_or_later()
            {
                debug!("consumer closed and no data to send, shutting down");
                self.transition_to_fin_wait_1();
            }

            // (Re)send a pending FIN if needed.
            pending_if_cannot_send!(self.maybe_send_fin(cx).map(|_| ()));

            // Send an ACK if nothing sent yet and sending an ACK is necessary.
            pending_if_cannot_send!(self.maybe_send_ack(cx).map(|_| ()));

            // Quit normally if both sides sent FIN and ACKed each other.
            if self.state_is_closed() {
                self.just_before_death(cx, None);
                return Poll::Ready(Ok(()));
            }

            // Once our FIN is acknowledged, give the remote a last chance to
            // send its own, or die. Until then the FIN's timer and its count
            // of sends end the stream: the remote may still resend data whose
            // ACK was lost, and would fail with nobody here to acknowledge it.
            if self.state.is_local_fin_or_later() && self.state.our_fin_if_unacked().is_none() {
                const SHUTDOWN_FINAL_CHANCE_DELAY: Duration = Duration::from_secs(1);
                self.timers.remote_inactivity_timer.arm(
                    self.this_poll.now,
                    SHUTDOWN_FINAL_CHANCE_DELAY,
                    false,
                    TimerReason::StreamAbandoned,
                );
            }

            if std::mem::take(&mut self.this_poll.drained) && self.rx.poll_ready(cx) {
                // The pass stopped at a drain mark; take the next read.
                self.this_poll.restart = true;
                continue;
            }

            if !self.state.is_remote_fin_or_later() {
                self.user_rx.wake_on_read_below(self.last_sent_window, cx);
            }
            self.update_tail_probe_timer();
            self.arm_next_poll(cx);

            if ingress_remaining == 0 {
                cx.waker().wake_by_ref();
            }
            return Poll::Pending;
        }

        Poll::Ready(Err(Error::BugUnreachable))
    }
}

impl<T, E> Drop for VirtualSocket<T, E> {
    fn drop(&mut self) {
        // Every stream ends here, also one still open when its socket shuts
        // down.
        let totals = self.totals;
        debug!(
            packets_sent = totals.packets_sent,
            fast_resends = totals.fast_resends,
            tail_probes = totals.tail_probes,
            timer_expiries = totals.timer_expiries,
            open = !self.closed,
            error = self.close_error.as_ref().map(tracing::field::display),
            "stream closed"
        );
        self.socket.stats.live_virtual_sockets.decrement(1);
        self.user_tx.mark_vsock_closed();
        self.user_rx.mark_vsock_closed();
    }
}

// See field descriptions / meanings in struct VirtualSocket
pub struct StreamArgs {
    conn_id_send: SeqNr,
    // The id the remote sends with: the stream's key at its socket.
    conn_id_recv: SeqNr,
    last_remote_timestamp: u32,
    last_remote_received: Instant,

    seq_nr: SeqNr,
    last_sent_seq_nr: SeqNr,
    last_consumed_remote_seq_nr: SeqNr,
    last_sent_ack_nr: SeqNr,

    rtt: Option<Duration>,
    remote_window: u32,

    state: VirtualSocketState,
    parent_span: Option<tracing::Span>,
}

impl StreamArgs {
    /// The connection id the stream sends with: the remote's receive id.
    pub(crate) fn conn_id_send(&self) -> SeqNr {
        self.conn_id_send
    }

    pub fn new_outgoing(
        remote_ack: &UtpHeader,
        syn_sent_ts: Instant,
        ack_received_ts: Instant,
    ) -> Self {
        let conn_id = remote_ack.connection_id;
        Self {
            conn_id_send: conn_id + 1,
            conn_id_recv: conn_id,
            last_remote_timestamp: remote_ack.timestamp_microseconds,
            last_remote_received: ack_received_ts,
            remote_window: remote_ack.wnd_size,

            // The next ST_DATA must be +1 from initial SYN.
            seq_nr: remote_ack.ack_nr + 1,
            last_sent_seq_nr: remote_ack.ack_nr,

            // On connect, the client sends a number that represents the next ST_DATA number.
            // Pretend that we saw the non-existing previous one.
            last_sent_ack_nr: remote_ack.seq_nr - 1,
            last_consumed_remote_seq_nr: remote_ack.seq_nr - 1,

            rtt: ack_received_ts.checked_duration_since(syn_sent_ts),

            state: VirtualSocketState::Established,

            parent_span: None,
        }
    }

    pub fn new_incoming(next_seq_nr: SeqNr, remote_syn: &UtpHeader, received: Instant) -> Self {
        Self {
            conn_id_send: remote_syn.connection_id,
            conn_id_recv: remote_syn.connection_id + 1,
            last_remote_timestamp: remote_syn.timestamp_microseconds,
            last_remote_received: received,
            remote_window: 0, // remote_syn.wnd_size should be 0 anyway. We can't send anything first.

            seq_nr: next_seq_nr,
            last_sent_seq_nr: next_seq_nr - 1,
            // The connecting client will send the next ST_DATA packet with seq_nr + 1.
            last_consumed_remote_seq_nr: remote_syn.seq_nr,
            last_sent_ack_nr: remote_syn.seq_nr,

            // For RTTE
            rtt: None,

            state: VirtualSocketState::SynReceived,
            parent_span: None,
        }
    }

    pub fn with_parent_span(mut self, parent_span: tracing::Span) -> Self {
        self.parent_span = Some(parent_span);
        self
    }
}

pub(crate) struct UtpStreamStarter<T, E> {
    stream: UtpStream,
    vsock: VirtualSocket<T, E>,
    cancellation_token: CancellationToken,
}

impl<T: Transport, E: UtpEnvironment> UtpStreamStarter<T, E> {
    pub fn start(self) -> crate::Result<UtpStream> {
        let Self {
            mut stream,
            mut vsock,
            cancellation_token,
        } = self;

        let parent = vsock.parent_span.as_ref().and_then(|s| s.id());
        let span = debug_span!(parent: parent, "utp_stream", remote=?vsock.remote);
        let runtime = vsock
            .socket
            .runtime
            .upgrade()
            .ok_or(Error::DispatcherDead)?;
        let home = runtime.register_stream(move |transport| {
            vsock.sender = transport.sender();
            vsock.transport = Some(transport);
            task_with_cancel(span, cancellation_token, vsock.run_forever())
        })?;
        stream.set_home(home);
        Ok(stream)
    }

    #[cfg(test)]
    pub fn new(
        socket: &Arc<crate::UtpSocket<T, E>>,
        remote: SocketAddr,
        rx: IngressReceiver,
        args: StreamArgs,
    ) -> UtpStreamStarter<T, E> {
        Self::new_shared(&socket.state, remote, rx, args)
    }

    #[cfg(test)]
    pub(crate) fn new_shared(
        socket: &Arc<SocketState<T, E>>,
        remote: SocketAddr,
        rx: IngressReceiver,
        args: StreamArgs,
    ) -> Self {
        let (_, guard) = socket.retirements.registration();
        Self::new_registered(socket, remote, rx, args, guard)
    }

    pub(crate) fn new_registered(
        socket: &Arc<SocketState<T, E>>,
        remote: SocketAddr,
        rx: IngressReceiver,
        args: StreamArgs,
        guard: RetirementGuard,
    ) -> Self {
        let StreamArgs {
            conn_id_send,
            conn_id_recv,
            last_remote_timestamp,
            last_remote_received,
            seq_nr,
            last_sent_seq_nr,
            last_consumed_remote_seq_nr,
            last_sent_ack_nr,
            rtt,
            remote_window,
            parent_span,
            state,
        } = args;

        let ss = SegmentSizes::new(SegmentSizesConfig {
            is_ipv4: remote.is_ipv4(),
            link_mtu: socket.probe_link_mtu(),
            ..Default::default()
        });

        let (user_rx, read_half) = UserRx::build(
            socket.opts().vsock_rx_bufsize,
            NonZeroUsize::new(ss.mss() as usize).unwrap(),
        );

        let user_tx = UserTx::new(
            socket.opts().vsock_tx_bufsize_bytes_initial,
            socket.opts().vsock_tx_bufsize_bytes_max,
        );
        let write_half = UtpStreamWriteHalf::new(user_tx.clone());

        let env = socket.env.copy();
        let now = env.now();
        // The gap on the packet that opened the stream, taken as it arrived.
        let reply_us = match last_remote_timestamp {
            0 => 0,
            sent => ((last_remote_received - socket.created).as_micros() as u32).wrapping_sub(sent),
        };

        let cancellation_token = socket.cancellation_token.child_token();

        let vsock = VirtualSocket {
            state,
            segment_sizes: ss,
            env,
            socket_opts: socket.opts().clone(),
            congestion_controller: {
                let mut ctrl = Ledbat::new(ss.mss() as usize, socket.opts().ledbat);
                ctrl.set_remote_window(remote_window as usize);
                socket
                    .stats
                    .max_congestion_window_bytes
                    .fetch_max(ctrl.cwnd_bytes() as u64, Ordering::Relaxed);
                ctrl
            },

            socket_created: socket.created,
            remote,
            conn_id_send,
            timers: Timers {
                retransmit: Timer::default(),
                sleep: Box::pin(tokio::time::sleep(Duration::from_secs(0))),
                ack_delay_timer: Timer::default(),
                recovery_pipe_expiry: Timer::default(),
                syn_ack_resend: Timer::default(),
                pace: Timer::default(),
                tail_probe: Timer::default(),
                idle_send_buffer: Timer::default(),
                remote_inactivity_timer: {
                    let mut timer = Timer::default();
                    if matches!(
                        state,
                        VirtualSocketState::SynReceived | VirtualSocketState::SynAckSent { .. }
                    ) {
                        timer.arm(
                            now,
                            socket.opts().remote_inactivity_timeout,
                            true,
                            TimerReason::Initial,
                        );
                    }
                    timer
                },
            },
            delay: DelayTracker::new(last_remote_received, reply_us),
            last_remote_window: remote_window,
            seq_nr,
            last_sent_seq_nr,
            highest_sent_seq_nr: last_sent_seq_nr,
            tail_probe_seq_nr: None,
            closed: false,
            close_error: None,
            totals: SendTotals::default(),
            last_consumed_remote_seq_nr,
            last_sent_ack_nr,
            rto_retransmissions: 0,
            fast_resend_seq_nr: seq_nr,
            fast_resend_budget: 0,
            budget_from_timer: false,
            resend_refused: false,
            budget_spent: false,
            send_gate: crate::socket::SendGate::for_stream(conn_id_recv.0),
            departing: Departing::default(),
            confirmed: !matches!(
                state,
                VirtualSocketState::SynReceived | VirtualSocketState::SynAckSent { .. }
            ),
            last_remote_packet: last_remote_received,
            fin_sends: 0,
            idle_since: None,
            ack_deferred: false,
            remote_close_reason_counted: false,
            ack_due: false,
            reordered_unacked: 0,
            ack_repeating: false,
            rx,
            user_tx_segments: Segments::new(seq_nr),
            user_tx,
            rtte: {
                let mut rtte = RttEstimator::new(socket.opts().min_timeout);
                if !matches!(
                    state,
                    VirtualSocketState::SynReceived | VirtualSocketState::SynAckSent { .. }
                ) {
                    rtte.confirm();
                }
                if let Some(rtt) = rtt {
                    rtte.sample(rtt);
                }
                rtte
            },
            this_poll: ThisPoll {
                now,
                tmp_buf: vec![0u8; (ss.max_ss() + UTP_HEADER) as usize],
                transport_pending: false,
                restart: false,
                drained: false,
                heard_remote: false,
                refused_unsent: None,
                unsegmented_data: 0,
            },
            parent_span,
            drop_guard: guard,
            user_rx,
            last_sent_window: if matches!(state, VirtualSocketState::Established) {
                // Pretend we sent the window so that it doesn't trigger a window update packet
                // without any data sent.
                socket.opts().vsock_rx_bufsize.get() as u32
            } else {
                0
            },

            socket: socket.clone(),
            transport: None,
            sender: None,
            recovery: Recovery::default(),
            pacer: Pacer::default(),
        };

        socket.stats.live_virtual_sockets.increment(1);

        let stream = UtpStream::new(read_half, write_half, vsock.remote);
        UtpStreamStarter {
            stream,
            vsock,
            cancellation_token,
        }
    }

    pub fn disarm(mut self) {
        self.vsock.drop_guard.disarm();
    }
}

const TIMER_RETRANSMIT: u8 = 0;
const TIMER_INACTIVITY: u8 = 1;
const TIMER_ACK_DELAY: u8 = 2;
const TIMER_RECOVERY_PIPE: u8 = 3;
// Decays past this many leave the window at its floor whatever it was.
const IDLE_DECAYS_MAX: u128 = 64;

const TIMER_SYN_ACK_RESEND: u8 = 4;
const TIMER_PACE: u8 = 5;
const TIMER_TAIL_PROBE: u8 = 6;
const TIMER_IDLE_SEND_BUFFER: u8 = 7;
// What a loss probe waits more with one packet out: RFC 8985 section 7.2.
const TAIL_PROBE_LATE_ACK: Duration = Duration::from_millis(200);

#[derive(Default, Debug, Clone, Copy, PartialEq)]
enum Timer<const NAME: u8> {
    #[default]
    Idle,
    Armed {
        expires_at: Instant,
        expiry_reported: bool,
    },
}

impl<const NAME: u8> Timer<NAME> {
    const fn name(&self) -> &'static str {
        match NAME {
            TIMER_RETRANSMIT => "retransmit",
            TIMER_INACTIVITY => "inactivity",
            TIMER_ACK_DELAY => "ack delay",
            TIMER_RECOVERY_PIPE => "recovery pipe",
            TIMER_SYN_ACK_RESEND => "syn ack resend",
            TIMER_PACE => "pace",
            TIMER_TAIL_PROBE => "tail probe",
            TIMER_IDLE_SEND_BUFFER => "idle send buffer",
            _ => "unknown",
        }
    }

    fn expired(&self, now: Instant) -> bool {
        match self {
            Timer::Idle => false,
            Timer::Armed { expires_at, .. } => *expires_at <= now,
        }
    }

    fn report_expiry(&mut self) -> bool {
        match self {
            Timer::Armed {
                expiry_reported, ..
            } => !std::mem::replace(expiry_reported, true),
            Timer::Idle => false,
        }
    }

    fn take(&mut self) -> Self {
        let v = *self;
        *self = Timer::Idle;
        v
    }

    fn poll_at(&self) -> Option<Instant> {
        match *self {
            Timer::Idle => None,
            Timer::Armed { expires_at, .. } => Some(expires_at),
        }
    }

    fn turn_off(&mut self, reason: TimerReason) {
        if !matches!(self, Timer::Idle) {
            trace!(
                reason = reason.as_str(),
                "turning off {} timer",
                self.name()
            )
        }
        *self = Timer::Idle
    }

    fn set(&mut self, expires_at: Instant) {
        *self = Timer::Armed {
            expires_at,
            expiry_reported: false,
        }
    }

    fn arm(&mut self, now: Instant, delay: Duration, restart: bool, reason: TimerReason) {
        *self = match *self {
            Timer::Idle => {
                trace!(
                    ?delay,
                    reason = reason.as_str(),
                    "arming {} timer",
                    self.name()
                );
                Timer::Armed {
                    expires_at: now + delay,
                    expiry_reported: false,
                }
            }
            Timer::Armed { .. } if restart => {
                trace!(
                    ?delay,
                    reason = reason.as_str(),
                    "arming {} timer",
                    self.name()
                );
                Timer::Armed {
                    expires_at: now + delay,
                    expiry_reported: false,
                }
            }
            Timer::Armed {
                expires_at,
                expiry_reported,
            } => {
                let new_expires = now + delay;
                if new_expires < expires_at {
                    trace!(
                        reason = reason.as_str(),
                        "rearming {} timer, expires in {:?}",
                        self.name(),
                        new_expires - now
                    );
                }
                Timer::Armed {
                    expires_at: expires_at.min(new_expires),
                    expiry_reported: expiry_reported && new_expires >= expires_at,
                }
            }
        };
    }
}

// Data packets the stream queued for its socket's I/O task, until the
// stream learns when each was sent.
#[derive(Default)]
struct Departing {
    // Sequence number and send count of each, in the order queued.
    awaiting: VecDeque<(SeqNr, usize)>,
    // Scratch the departures are taken into.
    taken: VecDeque<Option<Instant>>,
    // Packets ever queued, and ever matched to a departure.
    queued: u64,
    resolved: u64,
    // The retransmission timer was idle when a queued packet was sent: it
    // runs from that packet's send.
    timer: Option<DepartureTimer>,
}

struct DepartureTimer {
    // The packet's place among those ever queued, counted from 1.
    index: u64,
    expires_at: Instant,
    delay: Duration,
}

impl Departing {
    fn queued(&mut self, seq_nr: SeqNr, sends: usize, timer: Option<(Instant, Duration)>) {
        self.queued += 1;
        self.awaiting.push_back((seq_nr, sends));
        if let Some((expires_at, delay)) = timer {
            self.timer = Some(DepartureTimer {
                index: self.queued,
                expires_at,
                delay,
            });
        }
    }
}

struct Timers {
    sleep: Pin<Box<Sleep>>,
    remote_inactivity_timer: Timer<TIMER_INACTIVITY>,
    recovery_pipe_expiry: Timer<TIMER_RECOVERY_PIPE>,
    retransmit: Timer<TIMER_RETRANSMIT>,
    ack_delay_timer: Timer<TIMER_ACK_DELAY>,
    syn_ack_resend: Timer<TIMER_SYN_ACK_RESEND>,
    // Data waits on the pacer until then.
    pace: Timer<TIMER_PACE>,
    // The flight's tail is resent then, if still unacknowledged.
    tail_probe: Timer<TIMER_TAIL_PROBE>,
    // An empty send buffer goes back to its first size then.
    idle_send_buffer: Timer<TIMER_IDLE_SEND_BUFFER>,
}

impl Timers {
    /// Schedule the timer to re-poll the dispatcher at provided deadline.
    ///
    /// Returns true if the waker was registered (i.e. it's ok to return Poll::Pending).
    fn arm_in(&mut self, cx: &mut std::task::Context<'_>, duration: Duration) -> bool {
        let deadline = Instant::now() + duration;
        let mut sl = self.sleep.as_mut();
        sl.as_mut().reset(deadline);
        sl.as_mut().poll(cx) == Poll::Pending
    }
}

// The main dispatch loop for the virtual socket is here.
impl<T: Transport, Env: UtpEnvironment> std::future::Future for VirtualSocket<T, Env> {
    type Output = crate::Result<()>;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        self.get_mut().poll(cx)
    }
}
