// SPDX-License-Identifier: GPL-3.0-or-later
//! DTLS 1.2 for a WebRTC data channel. The caller supplies an ICE-validated
//! path and clock, gates every transmission on consent, and drives deadlines.

mod handshake;
mod hello;
mod identity;
mod record;
mod wire;

#[cfg(test)]
mod tests;

use std::time::{Duration, Instant};

use handshake::{Flight, Handshake};
pub use identity::Identity;
use record::{ALERT, APPLICATION, CCS, HANDSHAKE, Keys, PlainCounter, Record};
pub use record::{HEADROOM, OVERHEAD};
use wire::{CLIENT_HELLO, FINISHED, Reader, SERVER_DONE, VERIFY_REQUEST};

const INITIAL_RTO: Duration = Duration::from_secs(1);
const HANDSHAKE_LIMIT: Duration = Duration::from_secs(30);
const MAX_PACKETS: u16 = 256;
/// Upper bound for one outbound UDP payload, including DTLS framing.
pub const MAX_DATAGRAM: usize = 1500;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    Client,
    Server,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Budget,
    Certificate,
    Conflict,
    Crypto,
    Date,
    Fingerprint,
    Finished,
    Length,
    MissingEms,
    Negotiation,
    PeerAlert,
    Signature,
    Spent,
    Timeout,
    Unexpected,
}

impl Error {
    /// The fatal alert description sent for this failure. None for a failure
    /// that leaves nothing to tell the peer: its own alert, a silent peer, a
    /// spent packet budget or spent sequence numbers.
    fn alert(self) -> Option<u8> {
        match self {
            Self::Unexpected => Some(10),
            Self::Negotiation | Self::Finished => Some(40),
            Self::Certificate | Self::Fingerprint | Self::Signature => Some(42),
            Self::Conflict => Some(47),
            Self::Length => Some(50),
            Self::MissingEms => Some(71),
            Self::Crypto | Self::Date => Some(80),
            Self::Budget | Self::PeerAlert | Self::Spent | Self::Timeout => None,
        }
    }
}

impl From<aws_lc_rs::error::Unspecified> for Error {
    fn from(_: aws_lc_rs::error::Unspecified) -> Self {
        Self::Crypto
    }
}

enum State {
    Connecting(Box<Handshake>),
    Connected(Box<Keys>),
    Closing(Box<Keys>),
    Closed,
}

pub struct Dtls {
    state: State,
    plain: PlainCounter,
    flight: Flight,
    expires: Instant,
    retry: Option<Instant>,
    rto: Duration,
    packets: u16,
    pub(crate) retransmissions: u64,
    // The one fatal alert datagram owed after a failure. Never retransmitted.
    alert: Option<Vec<u8>>,
    // Peer handshake messages below this sequence belong to flights our
    // current flight answers. One arriving again means ours was lost.
    answered: u16,
    // A repeated peer message resends our flight at most once per period.
    repeat_after: Option<Instant>,
}

impl Dtls {
    /// Supply a fresh, unpredictable random for this connection. The peer
    /// fingerprint is taken from the accepted SDP, never from DTLS itself.
    pub fn new(
        role: Role,
        identity: &Identity,
        fingerprint: [u8; 32],
        now: Instant,
        random: [u8; 32],
    ) -> Result<Self, Error> {
        let mut flight = Flight::default();
        let hs = Handshake::new(role, identity.clone(), fingerprint, random, &mut flight);
        let mut dtls = Self {
            state: State::Connecting(Box::new(hs)),
            plain: PlainCounter::default(),
            flight,
            expires: now.checked_add(HANDSHAKE_LIMIT).ok_or(Error::Date)?,
            retry: None,
            rto: INITIAL_RTO,
            packets: 0,
            retransmissions: 0,
            alert: None,
            answered: 0,
            repeat_after: None,
        };
        if role == Role::Client {
            dtls.arm(now);
        }
        Ok(dtls)
    }

    pub fn is_connected(&self) -> bool {
        matches!(self.state, State::Connected(_))
    }

    pub fn is_closed(&self) -> bool {
        matches!(self.state, State::Closed)
    }

    pub(crate) fn is_closing(&self) -> bool {
        matches!(self.state, State::Closing(_))
    }

    /// Finish the current message and start orderly shutdown when true.
    pub fn needs_rotation(&self) -> bool {
        matches!(&self.state, State::Connected(keys) if keys.needs_rotation())
    }

    pub fn deadline(&self) -> Option<Instant> {
        if matches!(self.state, State::Connecting(_)) {
            Some(self.retry.unwrap_or(self.expires).min(self.expires))
        } else {
            None
        }
    }

    fn arm(&mut self, now: Instant) {
        self.retry = now.checked_add(self.rto);
    }

    /// ICE can take longer than the first RTO. Start the first ClientHello
    /// timer when a path becomes usable, keeping the absolute setup limit.
    pub(crate) fn path_ready(&mut self, now: Instant) {
        if self.packets == 0 && self.retry.is_some() {
            self.arm(now);
        }
    }

    pub fn timeout(&mut self, now: Instant) -> Result<(), Error> {
        if !matches!(self.state, State::Connecting(_)) {
            return Ok(());
        }
        if now >= self.expires {
            return self.fail(Error::Timeout);
        }
        if self.retry.is_some_and(|deadline| deadline <= now) {
            self.flight.rewind();
            self.rto = (self.rto * 2).min(HANDSHAKE_LIMIT);
            self.arm(now);
        }
        Ok(())
    }

    fn fail<T>(&mut self, error: Error) -> Result<T, Error> {
        self.alert = error
            .alert()
            .and_then(|description| self.fatal(description));
        self.state = State::Closed;
        self.flight.clear();
        Err(error)
    }

    // One fatal alert under the epoch this side writes in: sealed once its
    // ChangeCipherSpec has left, plaintext before.
    fn fatal(&mut self, description: u8) -> Option<Vec<u8>> {
        let body = [2, description];
        let changed = self
            .flight
            .records
            .iter()
            .position(|(kind, _)| *kind == CCS)
            .is_some_and(|at| self.flight.sent.0 > at);
        let keys = match &mut self.state {
            State::Connected(keys) | State::Closing(keys) => Some(&mut **keys),
            State::Connecting(hs) if changed => hs.pending_keys(),
            _ => None,
        };
        let mut out = Vec::new();
        match keys {
            Some(keys) => {
                out.resize(HEADROOM, 0);
                out.extend_from_slice(&body);
                keys.seal(ALERT, &mut out).ok()?;
            }
            None => self.plain.write(&mut out, ALERT, &body).ok()?,
        }
        Some(out)
    }

    /// The fatal alert owed after a failure, once.
    pub(crate) fn take_alert(&mut self) -> Option<Vec<u8>> {
        self.alert.take()
    }

    /// A record the peer must refuse once connected: an authenticated
    /// handshake message.
    #[cfg(test)]
    pub(crate) fn seal_unexpected(&mut self) -> Vec<u8> {
        let State::Connected(keys) = &mut self.state else {
            panic!("not connected")
        };
        let mut packet = vec![0; HEADROOM];
        packet.extend([0; 12]);
        keys.seal(HANDSHAKE, &mut packet).unwrap();
        packet
    }

    /// Queue close_notify. Drain transmit until it returns false.
    pub fn close(&mut self) {
        self.flight.clear();
        self.state = match std::mem::replace(&mut self.state, State::Closed) {
            State::Connected(keys) | State::Closing(keys) => State::Closing(keys),
            State::Connecting(_) | State::Closed => State::Closed,
        };
    }

    /// Write one pending handshake record or closing alert. A flight retains
    /// the plaintext for retransmission, never the original encrypted record.
    pub fn transmit(&mut self, out: &mut Vec<u8>) -> Result<bool, Error> {
        self.transmit_bounded(out, MAX_DATAGRAM)
    }

    pub(crate) fn transmit_bounded(
        &mut self,
        out: &mut Vec<u8>,
        limit: usize,
    ) -> Result<bool, Error> {
        out.clear();
        // The smallest supported path carries an encrypted Finished in full.
        if limit < OVERHEAD + 24 {
            return Err(Error::Length);
        }
        if let Some(alert) = self.alert.take() {
            *out = alert;
            return Ok(true);
        }
        if let State::Closing(keys) = &mut self.state {
            out.resize(HEADROOM, 0);
            out.extend_from_slice(&[1, 0]);
            let result = keys.seal(ALERT, out);
            self.state = State::Closed;
            return result.map(|()| true);
        }
        let Some((kind, body)) = self.flight.records.get(self.flight.cursor) else {
            return Ok(false);
        };
        if self.packets >= MAX_PACKETS {
            return self.fail(Error::Budget);
        }
        self.packets += 1;
        let previous = (self.flight.cursor, self.flight.offset);
        if *kind == HANDSHAKE && body.first() == Some(&FINISHED) {
            let keys = match &mut self.state {
                State::Connecting(hs) => hs.pending_keys().ok_or(Error::Unexpected)?,
                State::Connected(keys) => keys,
                _ => return Err(Error::Unexpected),
            };
            out.resize(HEADROOM, 0);
            out.extend_from_slice(body);
            if let Err(e) = keys.seal(HANDSHAKE, out) {
                return self.fail(e);
            }
        } else if *kind == HANDSHAKE && (self.flight.offset != 0 || 13 + body.len() > limit) {
            self.flight.offset = self.plain.fragment(out, body, self.flight.offset, limit)?;
        } else {
            self.plain.write(out, *kind, body)?;
        }
        if self.flight.offset == 0 {
            self.flight.cursor += 1;
        }
        if previous < self.flight.sent {
            self.retransmissions = self.retransmissions.saturating_add(1);
        }
        self.flight.sent = self
            .flight
            .sent
            .max((self.flight.cursor, self.flight.offset));
        Ok(true)
    }

    /// The first HEADROOM bytes are reserved. Encrypt the remaining SCTP
    /// datagram in place and append its tag. Drain transmit first.
    pub fn seal(&mut self, packet: &mut Vec<u8>) -> Result<(), Error> {
        let tag = self.seal_payload(packet)?;
        packet.extend_from_slice(tag.as_ref());
        Ok(())
    }

    /// Like seal, with tail space for the tag already included in the slice.
    pub(crate) fn seal_datagram(&mut self, packet: &mut [u8]) -> Result<(), Error> {
        let n = packet
            .len()
            .checked_sub(OVERHEAD - HEADROOM)
            .ok_or(Error::Length)?;
        let (payload, tag) = packet.split_at_mut(n);
        tag.copy_from_slice(self.seal_payload(payload)?.as_ref());
        Ok(())
    }

    fn seal_payload(&mut self, packet: &mut [u8]) -> Result<aws_lc_rs::aead::Tag, Error> {
        let State::Connected(keys) = &mut self.state else {
            return Err(Error::Unexpected);
        };
        if self.flight.cursor < self.flight.records.len() {
            return Err(Error::Unexpected);
        }
        // The sender and receiver share the datagram bound. Reject before
        // encrypting so a caller can split the payload without spending a nonce.
        if packet.len() > MAX_DATAGRAM - (OVERHEAD - HEADROOM) {
            return Err(Error::Length);
        }
        match keys.seal_record(APPLICATION, packet) {
            Err(Error::Spent) => self.fail(Error::Spent),
            result => result,
        }
    }

    /// A UDP datagram may carry several records. Deliver only authenticated
    /// plaintext, borrowed from this packet for the duration of the callback.
    pub fn receive(
        &mut self,
        packet: &mut [u8],
        now: Instant,
        deliver: impl FnMut(&mut [u8]),
    ) -> Result<(), Error> {
        self.receive_packet(packet, now, deliver).map(|_| ())
    }

    /// A bundled datagram counts as dropped only if every record was ignored.
    pub(crate) fn receive_packet(
        &mut self,
        mut packet: &mut [u8],
        now: Instant,
        mut deliver: impl FnMut(&mut [u8]),
    ) -> Result<bool, Error> {
        if matches!(self.state, State::Connecting(_)) {
            if now >= self.expires {
                return self.fail(Error::Timeout);
            }
            if self.packets >= MAX_PACKETS {
                return self.fail(Error::Budget);
            }
            self.packets += 1;
        }
        if packet.len() > MAX_DATAGRAM {
            return Ok(false);
        }
        let mut accepted = false;
        while let Some((record, tail)) = Record::take(packet) {
            match self.receive_one(record, now, &mut deliver) {
                Ok(processed) => accepted |= processed,
                Err(e) => return self.fail(e),
            }
            packet = tail;
        }
        Ok(accepted)
    }

    fn receive_one(
        &mut self,
        record: Record<'_>,
        now: Instant,
        deliver: &mut impl FnMut(&mut [u8]),
    ) -> Result<bool, Error> {
        let kind = record.kind;
        let protected = record.protected();
        let hs = match &mut self.state {
            State::Closed | State::Closing(_) => return Ok(false),
            State::Connected(keys) => {
                let Some(bytes) = keys.open(record)? else {
                    return Ok(false);
                };
                match kind {
                    // Only retire the final flight after it has left the
                    // server. SCTP recovers any data that overtook it.
                    APPLICATION if self.flight.cursor < self.flight.records.len() => {
                        return Ok(false);
                    }
                    APPLICATION => {
                        self.flight.clear();
                        deliver(bytes);
                    }
                    ALERT if bytes == [1, 0] => self.close(),
                    ALERT => return Err(Error::PeerAlert),
                    HANDSHAKE if bytes.first() == Some(&FINISHED) => {
                        // The server's last flight may have been lost. Repeat
                        // only for an authenticated retransmission, never on
                        // an unauthenticated copy of an earlier handshake.
                        self.flight.rewind();
                    }
                    _ => return Err(Error::Unexpected),
                }
                return Ok(true);
            }
            State::Connecting(hs) => hs,
        };
        let bytes = if protected {
            if !hs.changed {
                return Ok(false);
            }
            let Some(keys) = hs.pending_keys() else {
                return Ok(false);
            };
            let Some(bytes) = keys.open(record)? else {
                return Ok(false);
            };
            bytes
        } else {
            record.body
        };
        match kind {
            CCS if !protected && bytes == [1] => hs.changed = true,
            ALERT if protected => return Err(Error::PeerAlert),
            HANDSHAKE if bytes.is_empty() => return Ok(false),
            HANDSHAKE => {
                let mut input = Reader(bytes);
                while !input.0.is_empty() {
                    if let Err(error) = hs.fragments.insert(&mut input, protected) {
                        // Epoch zero has no record authentication. Discard a
                        // bad fragment without abandoning the current flight.
                        // The enclosing datagram has spent its packet credit.
                        return if protected { Err(error) } else { Ok(false) };
                    }
                    // RFC 6347 section 4.2.4: the peer repeating a flight that
                    // ours answers lost ours. Resend it once, with fresh record
                    // numbers, and not again within the retransmission period.
                    if hs
                        .fragments
                        .repeated
                        .take()
                        .is_some_and(|seq| seq < self.answered)
                        && !self.flight.records.is_empty()
                        && self.flight.cursor == self.flight.records.len()
                        && self.repeat_after.is_none_or(|at| now >= at)
                    {
                        self.flight.rewind();
                        self.repeat_after = now.checked_add(self.rto);
                    }
                    while let Some((kind, seq, body)) = hs.fragments.pop() {
                        if let Some(keys) = hs.advance(&mut self.flight, kind, seq, &body)? {
                            input.end()?;
                            self.state = State::Connected(Box::new(keys));
                            self.retry = None;
                            return Ok(true);
                        }
                        if matches!(kind, CLIENT_HELLO | VERIFY_REQUEST | SERVER_DONE) {
                            self.rto = INITIAL_RTO;
                            self.retry = now.checked_add(INITIAL_RTO);
                            self.answered = seq + 1;
                        }
                    }
                }
            }
            // Ignore data overtaking Finished. SCTP retransmits it.
            APPLICATION => return Ok(false),
            // A plaintext alert or unsupported record cannot end negotiation.
            _ if !protected => return Ok(false),
            _ => return Err(Error::Unexpected),
        }
        Ok(true)
    }
}
