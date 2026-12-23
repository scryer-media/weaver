// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SCTP over authenticated DTLS (RFC 8261), limited to a single reliable,
//! ordered binary data channel. The caller owns time, entropy, the path,
//! DTLS authentication, and the memory grants. No transports live here.

mod channel;
mod pace;
mod receive;
mod send;
#[cfg(test)]
mod tests;
mod wire;

use bytes::Bytes;
use channel::{Action, Channel};
use receive::Receiver;
use send::Sender;
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};
use wire::*;

/// SCTP plaintext bytes, including the common header and any padding.
pub const MTU: usize = 1152;
// 1408 + 37 DTLS + 8 UDP + 40 IPv6 = 1493 bytes. A caller that
// supplies only the base buffer continues sending at the base size.
pub(crate) const PROBE_MTU: usize = 1408;
const MIN_GRANT: usize = 64 * 1024;
const MAX_WINDOW: usize = 1024 * 1024;
const MAX_PIECES: usize = 4096;
const MAX_RESETS: usize = 10;

/// Transport queue capacity in bytes and the cost outside each SCTP packet.
#[derive(Clone, Copy)]
pub(crate) struct DatagramQueue {
    pub capacity: usize,
    pub overhead: usize,
}

pub struct Config {
    pub offerer: bool,
    pub dtls_client: bool,
    pub local_port: u16,
    pub remote_port: u16,
    /// SDP maximum, with zero indicating no peer-imposed limit.
    pub max_message_size: usize,
    /// Fresh per association. Used for the verification tag, initial TSN
    /// and an opaque cookie bound to this authenticated peer.
    pub entropy: [u8; 24],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    InvalidConfig,
    Timeout,
    Retransmissions,
    Channel,
    Text,
    Protocol,
    PeerAbort,
    PeerUserAbort,
    Shutdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Opening,
    Open,
    Closing,
    Closed(Reason),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Tsn(u32);

impl Tsn {
    fn next(self) -> Self {
        self.plus(1)
    }
    fn prev(self) -> Self {
        Self(self.0.wrapping_sub(1))
    }
    fn plus(self, n: usize) -> Self {
        Self(self.0.wrapping_add(n as u32))
    }
    fn offset(self, base: Self) -> usize {
        self.0.wrapping_sub(base.0) as usize
    }
    fn after(self, other: Self) -> bool {
        (self.0.wrapping_sub(other.0) as i32) > 0
    }
}

struct Control {
    kind: u8,
    body: Vec<u8>,
}

impl Control {
    fn send(&self, header: Header, out: &mut [u8]) -> usize {
        out[16..16 + self.body.len()].copy_from_slice(&self.body);
        header.finish(out, self.kind, 0, self.body.len())
    }
}

struct Flight {
    control: Control,
    deadline: Option<Instant>,
    tries: u8,
}

impl Flight {
    fn new(kind: u8, body: Vec<u8>) -> Self {
        Self {
            control: Control { kind, body },
            deadline: None,
            tries: 0,
        }
    }

    fn transmit(&mut self, now: Instant, header: Header, out: &mut [u8]) -> usize {
        let wait = (1u64 << self.tries).min(10);
        self.tries += 1;
        self.deadline = Some(now + Duration::from_secs(wait));
        self.control.send(header, out)
    }
}

// A rolling limit also bounds the storage retained for requests a peer
// sends faster than the caller drains the association.
#[derive(Default)]
struct Limit(VecDeque<Instant>);

impl Limit {
    fn take(&mut self, now: Instant, limit: usize, period: Duration) -> Result<(), Instant> {
        while self.0.front().is_some_and(|end| *end <= now) {
            self.0.pop_front();
        }
        if self.0.len() >= limit {
            return Err(self.0[0]);
        }
        self.0.push_back(now + period);
        Ok(())
    }
}

pub struct Association {
    header: Header,
    tag: u32,
    cookie: [u8; 16],
    sent_init: bool,
    issued_cookie: bool,
    peer_first: Option<Tsn>,
    #[cfg(test)]
    first_window: usize,
    streams: u16,
    resets: bool,
    established: bool,
    channel: Channel,
    tx: Sender,
    rx: Receiver,
    // The packet ceiling of the last send, for a SACK set aside until the
    // next one.
    limit: usize,
    state: State,
    expires: Option<Instant>,
    flight: Option<Flight>,
    replies: VecDeque<Control>,
    reply_limit: Limit,
    throttled: Option<Instant>,
    reset_limit: Limit,
    reset_sequence: Tsn,
    peer_sequence: Tsn,
    last_reset: Option<Tsn>,
    pending_reset: Option<(Tsn, Tsn, bool)>,
    resetting: Option<u16>,
    refused: VecDeque<u16>,
    reset_done: bool,
    peer_shutdown: bool,
    final_packet: Option<(u8, Reason)>,
    // The error cause an ABORT carries, when the failure names one.
    abort_cause: Option<[u8; 8]>,
}

/// Whether an SCTP packet bundles a DATA chunk. A malformed chunk length
/// counts as DATA, so the packet stays within the route limit.
pub(crate) fn carries_data(packet: &[u8]) -> bool {
    let mut at = 12;
    while let Some(chunk) = packet.get(at..at + 4) {
        let len = usize::from(u16::from_be_bytes([chunk[2], chunk[3]]));
        if chunk[0] == DATA || len < 4 {
            return true;
        }
        at += (len + 3) & !3;
    }
    false
}

impl Association {
    /// The window the peer stated in its INIT or INIT ACK.
    #[cfg(test)]
    pub(crate) fn first_peer_window(&self) -> usize {
        self.first_window
    }

    #[cfg(test)]
    pub(crate) fn echo_cookie(&mut self, cookie: Vec<u8>) {
        self.flight = Some(Flight::new(COOKIE_ECHO, cookie));
    }

    #[cfg(test)]
    pub(crate) fn queue_storage(&self) -> (usize, usize, usize) {
        let (payload, descriptors) = self.tx.storage();
        (self.rx.allocated(), payload, descriptors)
    }

    pub fn new(config: Config, now: Instant) -> Result<Self, Reason> {
        let Config {
            local_port,
            remote_port,
            offerer,
            dtls_client,
            entropy,
            max_message_size,
        } = config;
        if local_port == 0 || remote_port == 0 {
            return Err(Reason::InvalidConfig);
        }
        let tag = u32_at(&entropy, 0).max(1);
        let first = Tsn(u32_at(&entropy, 4));
        let mut cookie = [0; 16];
        cookie.copy_from_slice(&entropy[8..]);
        let header = Header {
            source: local_port,
            destination: remote_port,
            tag: 0,
            zero: false,
        };
        Ok(Self {
            header,
            tag,
            cookie,
            sent_init: false,
            issued_cookie: false,
            peer_first: None,
            #[cfg(test)]
            first_window: 0,
            streams: STREAMS,
            resets: false,
            established: false,
            channel: Channel::new(offerer, dtls_client),
            tx: Sender::new(first, max_message_size),
            rx: Receiver::new(),
            limit: MTU,
            state: State::Opening,
            expires: Some(now + Duration::from_secs(30)),
            flight: None,
            replies: VecDeque::new(),
            reply_limit: Limit::default(),
            throttled: None,
            reset_limit: Limit::default(),
            reset_sequence: first,
            peer_sequence: Tsn(0),
            last_reset: None,
            pending_reset: None,
            resetting: None,
            refused: VecDeque::new(),
            reset_done: false,
            peer_shutdown: false,
            final_packet: None,
            abort_cause: None,
        })
    }

    pub fn state(&self) -> State {
        self.state
    }

    /// Retain each outstanding chunk but forget the old path's packet size.
    pub fn path_changed(&mut self) {
        self.tx.new_path();
    }

    /// Returns the grants still charged. An advertised receive window and
    /// accepted writes remain reserved until they have been consumed.
    pub fn grant(&mut self, receive: usize, send: usize) -> (usize, usize) {
        (self.rx.grant(receive), self.tx.grant(send))
    }

    pub(crate) fn readable(&self) -> bool {
        self.channel.open && self.rx.readable()
    }

    pub fn read(&mut self) -> Option<Bytes> {
        if !self.channel.open {
            return None;
        }
        self.rx.read()
    }

    /// Receive and transmit grants for which additional room is useful.
    pub fn window_pressure(&self) -> (bool, bool) {
        (self.rx.full(), self.tx.full())
    }

    pub(crate) fn write_room(&self) -> usize {
        self.tx.write_room()
    }

    /// The return value is the suffix that could not be queued.
    pub fn write(&mut self, bytes: Bytes) -> Option<Bytes> {
        if self.state != State::Open {
            return Some(bytes);
        }
        self.tx.write(bytes)
    }

    /// Queue one empty binary message when the channel and grant allow it.
    /// A zero-length stream write remains a no-op.
    pub fn write_empty_message(&mut self) -> bool {
        self.state == State::Open && self.tx.write_empty_message()
    }

    pub fn deadline(&self) -> Option<Instant> {
        if matches!(self.state, State::Closed(_)) {
            return None;
        }
        [
            self.expires,
            self.flight.as_ref().and_then(|f| f.deadline),
            self.tx.wake(),
            self.throttled,
            self.rx.deadline,
        ]
        .into_iter()
        .flatten()
        .min()
    }

    pub fn timeout(&mut self, now: Instant) {
        if matches!(self.state, State::Closed(_)) {
            return;
        }
        if self.expires.is_some_and(|end| end <= now) {
            self.fail(Reason::Timeout);
            return;
        }
        if let Some(f) = &mut self.flight
            && f.deadline.is_some_and(|d| d <= now)
        {
            if f.tries >= 6 {
                self.fail(Reason::Retransmissions);
                return;
            }
            f.deadline = None;
        }
        if let Err(reason) = self.tx.timeout(now) {
            self.fail(reason);
        }
    }

    pub fn close(&mut self, now: Instant) {
        if matches!(self.state, State::Closing | State::Closed(_)) {
            return;
        }
        self.state = State::Closing;
        self.expires = Some(now + Duration::from_secs(2));
        if !self.established {
            self.fail(Reason::Shutdown);
        }
    }

    fn fail(&mut self, reason: Reason) {
        if self.header.tag == 0 || matches!(reason, Reason::PeerAbort | Reason::PeerUserAbort) {
            self.state = State::Closed(reason);
        } else {
            self.state = State::Closing;
            self.final_packet = Some((ABORT, reason));
        }
    }

    fn reply(&mut self, kind: u8, body: &[u8]) {
        if self.replies.len() < 8 && body.len() <= MTU - 16 {
            self.replies.push_back(Control {
                kind,
                body: body.to_vec(),
            });
        }
    }

    fn error(&mut self, cause: u16, raw: &[u8]) {
        if raw.len() > MTU - 20 || self.replies.len() >= 8 {
            return;
        }
        let mut body = cause.to_be_bytes().to_vec();
        body.extend(((raw.len() + 4) as u16).to_be_bytes());
        body.extend(raw);
        self.reply(ERROR, &body);
    }

    fn awaiting_cookie_ack(&self) -> bool {
        !self.established
            && self
                .flight
                .as_ref()
                .is_some_and(|f| f.control.kind == COOKIE_ECHO && f.tries > 0)
    }

    /// Accept only a single decrypted, authenticated application record.
    /// Invalid packets, addresses and verification tags elicit no response.
    pub fn receive(&mut self, packet: &mut [u8], now: Instant) {
        // The opaque cookie is valid only in this association. A queued
        // COOKIE ECHO cannot extend setup by racing the caller's timer.
        if self.state == State::Opening && self.expires.is_some_and(|end| now >= end) {
            self.fail(Reason::Timeout);
            return;
        }
        if matches!(self.state, State::Closed(_))
            || self.final_packet.is_some()
            || !self.header.accepts(packet, self.tag, self.sent_init)
        {
            return;
        }
        self.rx.hold_due(now, self.limit, self.header);
        let mut rest = &packet[12..];
        while let Some((raw, next)) = take(rest) {
            let result = match Chunk::parse(raw) {
                Chunk::Init(i) => self.on_init(i, false),
                Chunk::InitAck(i) => self.on_init(i, true),
                Chunk::CookieEcho(cookie) => {
                    if !self.issued_cookie || cookie != self.cookie {
                        return;
                    }
                    self.reply(COOKIE_ACK, &[]);
                    self.establish()
                }
                Chunk::StaleCookie => {
                    // RFC 9260 §5.2.6 option 2. Leave a simultaneous
                    // open that has already completed undisturbed.
                    if self.awaiting_cookie_ack() {
                        self.state = State::Closed(Reason::Timeout);
                        return;
                    }
                    Ok(())
                }
                Chunk::CookieAck => {
                    if !self.established && !self.awaiting_cookie_ack() {
                        return;
                    }
                    self.establish()
                }
                Chunk::Abort { user_initiated } => Err(if user_initiated {
                    Reason::PeerUserAbort
                } else {
                    Reason::PeerAbort
                }),
                _ if !self.established => return,
                Chunk::Data(data) => self.data(data, now),
                Chunk::Sack(sack) => self.tx.sack(sack, now),
                Chunk::Heartbeat(info) => {
                    self.reply(HEARTBEAT_ACK, info);
                    Ok(())
                }
                Chunk::Shutdown(tsn) => {
                    self.close(now);
                    self.peer_shutdown = true;
                    self.tx.sack(
                        Sack {
                            cumulative: tsn,
                            window: self.tx.window,
                            gaps: &[],
                            duplicates: &[],
                        },
                        now,
                    )
                }
                Chunk::ShutdownAck => {
                    if self
                        .flight
                        .as_ref()
                        .is_some_and(|f| matches!(f.control.kind, SHUTDOWN | SHUTDOWN_ACK))
                    {
                        self.final_packet = Some((SHUTDOWN_COMPLETE, Reason::Shutdown));
                    }
                    return;
                }
                Chunk::ShutdownComplete => {
                    if self
                        .flight
                        .as_ref()
                        .is_some_and(|f| f.control.kind == SHUTDOWN_ACK)
                    {
                        self.state = State::Closed(Reason::Shutdown);
                    }
                    return;
                }
                Chunk::ReConfig(params) => self.reconfigure(params, now),
                Chunk::Forward(tsn, streams) => self.forward(tsn, streams, now),
                Chunk::Unknown(bytes) => {
                    if bytes[0] & 0x40 != 0 {
                        self.error(6, bytes);
                    }
                    if bytes[0] & 0x80 == 0 {
                        return;
                    }
                    Ok(())
                }
                Chunk::Ignore => Ok(()),
            };
            if let Err(reason) = result {
                self.fail(reason);
                return;
            }
            rest = next;
        }
    }

    fn on_init(&mut self, init: Init<'_>, ack: bool) -> Result<(), Reason> {
        if ack && (!self.sent_init || self.established) {
            return Ok(());
        }
        // No SCTP restart within a DTLS association. Crossed starts use
        // the same local tag, TSN, and cookie in both directions.
        if let Some(first) = self.peer_first {
            if self.header.tag != init.tag || first != init.first {
                return Ok(());
            }
        } else {
            self.peer_first = Some(init.first);
            self.header.tag = init.tag;
            self.rx.cumulative = init.first.prev();
            self.peer_sequence = init.first;
            self.tx.window = init.window.min(MAX_WINDOW);
            #[cfg(test)]
            {
                self.first_window = init.window;
            }
            self.header.zero = init.zero;
            self.resets = init.resets;
            self.streams = STREAMS.min(init.receives).min(init.sends);
        }
        if ack {
            // One Unrecognized Parameters cause carries every reported one.
            let raw = unrecognized(init.unrecognized(), MTU - 20, false);
            if !raw.is_empty() {
                self.error(8, &raw);
            }
            if let Some(cookie) = init.cookie
                && self.flight.as_ref().is_some_and(|f| f.control.kind == INIT)
            {
                self.flight = Some(Flight::new(COOKIE_ECHO, cookie.to_vec()));
            }
        } else if self.replies.len() < 8 && !self.established {
            self.issued_cookie = true;
            let body = init_body(
                self.tag,
                self.tx.first,
                self.rx.advertise(),
                STREAMS.min(init.receives),
                Some(&self.cookie),
                Some(init),
            );
            self.reply(INIT_ACK, &body);
        }
        Ok(())
    }

    fn establish(&mut self) -> Result<(), Reason> {
        if self.established {
            return Ok(());
        }
        self.established = true;
        self.flight = None;
        if let Some(sid) = self.channel.sid {
            if sid >= self.streams {
                return Err(Reason::Channel);
            }
            self.tx.sid = sid;
            self.tx.channel(channel::OPEN);
        }
        Ok(())
    }

    fn data(&mut self, data: Data<'_>, now: Instant) -> Result<(), Reason> {
        if data.bytes.is_empty() {
            // RFC 9260 section 6.2: No User Data, naming the TSN.
            let mut cause = [0, 9, 0, 8, 0, 0, 0, 0];
            cause[4..].copy_from_slice(&data.tsn.0.to_be_bytes());
            self.abort_cause = Some(cause);
            return Err(Reason::Protocol);
        }
        if self.rx.accept(data, now, self.tx.round_trip()) {
            self.deliver(data, now)?;
            self.drain(now)?;
        }
        // RFC 9260 §9.2: DATA may already be in flight when we send
        // SHUTDOWN. Refresh its cumulative TSN and restart T2 on transmit.
        // The receiver still sends a separate SACK for gaps or duplicates.
        if let Some(flight) = &mut self.flight
            && flight.control.kind == SHUTDOWN
        {
            put32(&mut flight.control.body, 0, self.rx.cumulative.0);
            flight.tries = 0;
            flight.deadline = None;
        }
        Ok(())
    }

    fn drain(&mut self, now: Instant) -> Result<(), Reason> {
        while let Some(piece) = self.rx.next() {
            self.deliver(piece.data(self.rx.cumulative), now)?;
        }
        if let Some((seq, last, ours)) = self.pending_reset
            && !last.after(self.rx.cumulative)
        {
            self.pending_reset = None;
            self.finish_reset(seq, ours, now);
        }
        Ok(())
    }

    fn deliver(&mut self, data: Data<'_>, now: Instant) -> Result<(), Reason> {
        if data.sid >= self.streams {
            self.error(1, &[data.sid.to_be_bytes(), [0, 0]].concat());
            return Ok(());
        }
        // Keep refusing a stream until its reset exchange has completed.
        if self.resetting == Some(data.sid) && self.channel.sid != Some(data.sid)
            || self.refused.contains(&data.sid)
        {
            return Ok(());
        }
        match self.channel.receive(data)? {
            Action::Wait => {}
            Action::Deliver => self.rx.deliver(data.bytes),
            action @ (Action::Accept | Action::Opened) => {
                if self.state == State::Opening {
                    self.state = State::Open;
                    self.expires = None;
                    if matches!(action, Action::Accept) {
                        self.tx.sid = data.sid;
                        self.tx.channel(channel::ACK);
                    }
                }
            }
            // Resetting our sole channel closes the byte stream. Drain
            // outstanding writes before issuing its outgoing reset.
            Action::Reset(sid) if self.channel.sid == Some(sid) => self.close(now),
            Action::Reset(sid) => self.start_reset(sid, now)?,
        }
        Ok(())
    }

    fn forward(&mut self, tsn: Tsn, streams: &[u8], now: Instant) -> Result<(), Reason> {
        // A peer can abandon a refused stream. It cannot introduce a hole
        // into the reliable byte stream by skipping one of its messages.
        if tsn.after(self.rx.cumulative)
            && (streams.is_empty()
                || !streams.as_chunks::<4>().0.iter().all(|s| {
                    let sid = u16_at(s, 0);
                    Some(sid) != self.channel.sid
                        && (self.resetting == Some(sid) || self.refused.contains(&sid))
                }))
        {
            return Err(Reason::Protocol);
        }
        self.rx.acknowledge(now);
        while tsn.after(self.rx.cumulative) {
            // DATA fragments cannot interleave. Even a refused stream in
            // the list cannot account for a hole inside a reliable message.
            let piece = if self.channel.fragmented() {
                self.rx.next().ok_or(Reason::Protocol)?
            } else if let Some(piece) = self.rx.forward(tsn) {
                piece
            } else {
                break;
            };
            self.deliver(piece.data(self.rx.cumulative), now)?;
        }
        self.drain(now)
    }

    // RFC 6525. Exactly one local request is outstanding. Sequence numbers
    // are independent of DATA after starting at each endpoint's initial TSN.
    fn start_reset(&mut self, sid: u16, now: Instant) -> Result<(), Reason> {
        if !self.resets {
            return Err(Reason::Channel);
        }
        if self.resetting.is_some() {
            // RFC 6525 serializes local requests. Retain distinct refusals
            // up to the reset budget instead of silently forgetting them.
            if self.refused.len() >= MAX_RESETS - 1 {
                return Err(Reason::Channel);
            }
            self.refused.push_back(sid);
            return Ok(());
        }
        if self.flight.is_some() {
            return Ok(());
        }
        if self
            .reset_limit
            .take(now, MAX_RESETS, Duration::from_secs(60))
            .is_err()
        {
            return Err(Reason::Channel);
        }
        let mut body = vec![0, 13, 0, 18];
        body.extend(self.reset_sequence.0.to_be_bytes());
        body.extend(self.peer_sequence.prev().0.to_be_bytes());
        body.extend(self.tx.last.0.to_be_bytes());
        body.extend(sid.to_be_bytes());
        self.resetting = Some(sid);
        self.flight = Some(Flight::new(RE_CONFIG, body));
        Ok(())
    }

    fn response(&mut self, seq: Tsn, result: u32) {
        let mut body = [0, 16, 0, 12, 0, 0, 0, 0, 0, 0, 0, 0];
        put32(&mut body, 4, seq.0);
        put32(&mut body, 8, result);
        self.reply(RE_CONFIG, &body);
    }

    fn finish_reset(&mut self, seq: Tsn, ours: bool, now: Instant) {
        self.response(seq, 1);
        self.last_reset = Some(seq);
        self.peer_sequence = seq.next();
        if ours {
            self.close(now);
        }
    }

    fn reconfigure(&mut self, mut params: &[u8], now: Instant) -> Result<(), Reason> {
        if !self.resets {
            return Ok(());
        }
        for _ in 0..2 {
            let Some((p, next)) = take(params) else {
                break;
            };
            if p.len() < 8 {
                break;
            }
            let seq = Tsn(u32_at(p, 4));
            match u16_at(p, 0) {
                13 if p.len() >= 16 && p.len().is_multiple_of(2) => {
                    if self.last_reset == Some(seq) {
                        self.response(seq, 1);
                    } else if seq != self.peer_sequence {
                        self.response(seq, 5);
                    } else if self.pending_reset.is_some() {
                        self.response(seq, 6);
                    } else if self
                        .reset_limit
                        .take(now, MAX_RESETS, Duration::from_secs(60))
                        .is_err()
                    {
                        return Err(Reason::Channel);
                    } else {
                        let last = Tsn(u32_at(p, 12));
                        let ours = p.len() == 16
                            || p[16..]
                                .as_chunks::<2>()
                                .0
                                .iter()
                                .any(|b| Some(u16_at(b, 0)) == self.channel.sid);
                        if last.after(self.rx.cumulative) {
                            self.pending_reset = Some((seq, last, ours));
                            self.response(seq, 6);
                        } else {
                            self.finish_reset(seq, ours, now);
                        }
                    }
                }
                16 if matches!(p.len(), 12 | 20)
                    && self.resetting.is_some()
                    && seq == self.reset_sequence =>
                {
                    match u32_at(p, 8) {
                        0 | 1 => {
                            self.reset_done = self.resetting.take() == self.channel.sid
                                && self.channel.sid.is_some();
                            self.flight = None;
                            self.reset_sequence = self.reset_sequence.next();
                            if self.state != State::Closing
                                && let Some(sid) = self.refused.pop_front()
                            {
                                self.start_reset(sid, now)?;
                            }
                        }
                        6 => {}
                        _ => return Err(Reason::Channel),
                    }
                }
                // Incoming-stream resets and dynamic stream allocation are
                // unnecessary for a single channel. Refuse them explicitly.
                14 | 15 | 17 | 18 => {
                    if seq == self.peer_sequence {
                        self.peer_sequence = seq.next();
                    }
                    self.response(seq, 2);
                }
                _ => {}
            }
            params = next;
        }
        Ok(())
    }

    fn closing(&mut self, now: Instant) {
        if self.state != State::Closing || !self.tx.empty() {
            return;
        }
        if self.peer_shutdown {
            if !self
                .flight
                .as_ref()
                .is_some_and(|f| f.control.kind == SHUTDOWN_ACK)
            {
                self.resetting = None;
                self.refused.clear();
                self.flight = Some(Flight::new(SHUTDOWN_ACK, Vec::new()));
            }
        } else if self.flight.is_none() {
            if self.resets
                && !self.reset_done
                && let Some(sid) = self.channel.sid
            {
                if let Err(reason) = self.start_reset(sid, now) {
                    self.fail(reason);
                }
            } else {
                self.flight = Some(Flight::new(
                    SHUTDOWN,
                    self.rx.cumulative.0.to_be_bytes().to_vec(),
                ));
            }
        }
    }

    pub(crate) fn retransmissions(&self) -> u64 {
        self.tx.retransmissions
    }

    /// Write one plaintext packet. Drain until None after input, a timeout,
    /// a grant change or an application read/write. Use at least MTU bytes.
    pub fn transmit(&mut self, out: &mut [u8], now: Instant) -> Option<usize> {
        self.transmit_bounded(out, now, out.len(), crate::WEBRTC_QUEUE)
    }

    /// The scratch buffer still fits any control chunk. The route ceiling
    /// limits how many bytes go into a DATA packet or SACK.
    pub(crate) fn transmit_bounded(
        &mut self,
        out: &mut [u8],
        now: Instant,
        limit: usize,
        queue: DatagramQueue,
    ) -> Option<usize> {
        let limit = limit.min(out.len()) & !3;
        if out.len() < MTU || limit < 32 || matches!(self.state, State::Closed(_)) {
            return None;
        }
        self.limit = limit.min(MTU);
        if self.state == State::Closing && self.final_packet.is_none() {
            self.closing(now);
        }
        if let Some((kind, reason)) = self.final_packet.take() {
            self.state = State::Closed(reason);
            let cause = self.abort_cause.take().filter(|_| kind == ABORT);
            if let Some(cause) = cause {
                out[16..24].copy_from_slice(&cause);
            }
            return Some(
                self.header
                    .finish(out, kind, 0, cause.map_or(0, |c| c.len())),
            );
        }
        if !self.sent_init {
            self.sent_init = true;
            let body = init_body(
                self.tag,
                self.tx.first,
                self.rx.advertise(),
                STREAMS,
                None,
                None,
            );
            self.flight = Some(Flight::new(INIT, body));
        }
        if let Some(f) = &mut self.flight
            && f.deadline.is_none()
        {
            if f.tries > 0 {
                self.tx.retransmissions = self.tx.retransmissions.saturating_add(1);
            }
            return Some(f.transmit(now, self.header, out));
        }
        if let Some(reply) = self.replies.front() {
            let limited = matches!(reply.kind, HEARTBEAT_ACK | ERROR | RE_CONFIG);
            if limited && let Err(next) = self.reply_limit.take(now, 50, Duration::from_secs(1)) {
                self.throttled = Some(next);
            } else {
                self.throttled = None;
                let reply = self.replies.pop_front().expect("front exists");
                return Some(reply.send(self.header, out));
            }
        }
        // Delayed acknowledgements have a separate packet and timer rule.
        if let Some(ack) = self.rx.held_ack() {
            out[..ack.len()].copy_from_slice(&ack);
            return Some(ack.len());
        }
        if self.rx.due(now) {
            return Some(self.rx.sack(&mut out[..limit.min(MTU)], self.header));
        }
        if !self.established {
            return None;
        }
        self.tx.transmit(out, self.header, now, limit, queue)
    }
}
