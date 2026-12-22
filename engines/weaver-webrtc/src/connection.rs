// SPDX-License-Identifier: GPL-3.0-or-later
//! One WebTorrent peer. The driver supplies time, entropy, checked addresses,
//! and one budget shared across all sessions. Drain transmit after each input.

#[cfg(test)]
mod tests;

use aws_lc_rs::hmac;
use bytes::Bytes;
use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use zeroize::Zeroize;

use crate::{
    budget::{Budget, Class, Grant},
    dtls::{self, Dtls, Identity, Role},
    ice::{Binding, Ice, IceProgress, SentOffer},
    sctp::{self, Association},
    sdp::{self, Allowed, Description},
};

const MIN_GRANT: usize = 64 << 10;
const MAX_RECEIVE: usize = 2 << 20;
const MAX_SEND: usize = 1 << 20;
const SETUP_TIME: Duration = Duration::from_secs(30);
/// A setup that has heard no authenticated STUN message from the remote
/// by then ends as a setup timeout.
const SILENT_SETUP_TIME: Duration = Duration::from_secs(10);
const MAX_REPLIES: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    Budget,
    Consent,
    SetupTimeout,
    Role,
    LocalIdentity,
    LinkMtu,
    Dtls(dtls::Error),
    Sctp(sctp::Reason),
    PeerClosed,
    Shutdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Checking,
    Securing,
    Opening,
    Open,
    Closing,
    Closed(Reason),
}

pub struct Setup<'a> {
    pub identity: &'a Identity,
    /// A fresh, unpredictable seed used by this connection alone.
    pub entropy: [u8; 32],
    pub now: Instant,
    pub budget: Arc<Budget>,
}

impl Drop for Setup<'_> {
    fn drop(&mut self) {
        self.entropy.zeroize();
    }
}

struct SetupKey(hmac::Key);

impl SetupKey {
    fn new(setup: &Setup<'_>) -> Self {
        #[cfg(test)]
        let _probe = crate::budget::work::measure(|w| &mut w.setup_key);
        Self(hmac::Key::new(hmac::HMAC_SHA256, &setup.entropy))
    }

    fn derive<const N: usize>(&self, label: &[u8]) -> [u8; N] {
        let mut output = [0; N];
        output.copy_from_slice(&hmac::sign(&self.0, label).as_ref()[..N]);
        output
    }
}

struct Grants {
    receive: Grant,
    send: Grant,
    handshake: Option<Grant>,
    targets: (usize, usize),
    headroom: usize,
    opened: bool,
}

impl Grants {
    // Leave room for an entire wave of concurrent setups. Each handshake
    // needs the same 64 KiB minimum from both window classes.
    fn headroom(budget: &Budget) -> usize {
        budget
            .maximum(Class::Handshake)
            .min(budget.maximum(Class::Receive).saturating_sub(MIN_GRANT))
    }

    fn new(budget: &Arc<Budget>) -> Result<Self, Reason> {
        let reserve = |class| budget.reserve(class, MIN_GRANT).ok_or(Reason::Budget);
        Ok(Self {
            receive: reserve(Class::Receive)?,
            send: reserve(Class::Send)?,
            handshake: Some(reserve(Class::Handshake)?),
            targets: (MIN_GRANT, MIN_GRANT),
            headroom: Self::headroom(budget),
            opened: false,
        })
    }

    /// Size the receive window before the first INIT or INIT ACK states it.
    ///
    /// RFC 9260 sections 3.3.2 and 3.3.3 define a_rwnd there as buffer space
    /// this side has reserved for the association, and it SHOULD NOT shrink
    /// afterwards. Peers take it as their first ssthresh, so a small value
    /// ends their slow start at once.
    ///
    /// An idle peer can hold that promise for as long as it stays connected.
    /// First windows therefore come out of the last quarter of the pool.
    /// The rest stays for minimum grants, setups and windows in use, and a
    /// later peer starts from the minimum and grows as it reads.
    fn open(&mut self, association: &mut Association) {
        if std::mem::replace(&mut self.opened, true) {
            return;
        }
        let kept = (self.receive.maximum() / 4 * 3).max(self.headroom);
        let room = self.receive.amount() + self.receive.available().saturating_sub(kept);
        let target = 1 << room.clamp(MIN_GRANT, MAX_RECEIVE).ilog2();
        if target > self.receive.amount() && self.receive.grow_with_headroom(target, kept) {
            self.targets.0 = target;
            self.apply(association);
        }
    }

    fn set(
        &mut self,
        association: &mut Association,
        receive: usize,
        send: usize,
    ) -> (usize, usize) {
        let request = |grant: &mut Grant, target: usize| {
            if target > grant.amount() && !grant.grow_with_headroom(target, self.headroom) {
                grant.amount()
            } else {
                target
            }
        };
        self.targets = (
            request(&mut self.receive, receive.clamp(MIN_GRANT, MAX_RECEIVE)),
            request(&mut self.send, send.clamp(MIN_GRANT, MAX_SEND)),
        );
        self.apply(association)
    }

    fn apply(&mut self, association: &mut Association) -> (usize, usize) {
        let (receive, send) = association.grant(self.targets.0, self.targets.1);
        // SCTP retains the old charge while a window promise or write survives.
        self.receive.shrink(receive);
        self.send.shrink(send);
        (receive, send)
    }

    fn adjust(&mut self, association: &mut Association) {
        let (rx, tx) = association.window_pressure();
        // New setups can spend the reserved headroom. Stop replenishing
        // optional credit on the affected side until the reserve recovers.
        if self.targets.0 > MIN_GRANT && self.receive.available() < self.headroom {
            self.targets.0 = MIN_GRANT;
        }
        if self.targets.1 > MIN_GRANT && self.send.available() < self.headroom {
            self.targets.1 = MIN_GRANT;
        }
        let (receive, send) = self.targets;
        // An idle peer can hold a receive promise indefinitely. Waiting for
        // that promise to drain must not stall growth in the other direction.
        let shrink_rx = receive < self.receive.amount();
        let shrink_tx = send < self.send.amount();
        let grow_rx = rx && !shrink_rx && receive < MAX_RECEIVE;
        let grow_tx = tx && !shrink_tx && send < MAX_SEND;
        if grow_rx || grow_tx {
            self.set(
                association,
                if grow_rx { receive * 2 } else { receive },
                if grow_tx { send * 2 } else { send },
            );
        } else if shrink_rx || shrink_tx {
            self.apply(association);
        }
    }
}

struct Reply {
    to: Allowed,
    packet: Vec<u8>,
    _grant: Grant,
}

struct Live {
    ice: Ice,
    dtls: Dtls,
    association: Association,
    budget: Arc<Budget>,
    grants: Grants,
    replies: VecDeque<Reply>,
    path: Option<Allowed>,
    datagram_limit: usize,
    now: Instant,
    expires: Instant,
    silent_expires: Instant,
    alert: Option<Reason>,
}

enum Peer {
    Live(Box<Live>),
    Draining {
        reason: Reason,
        bytes: VecDeque<Bytes>,
        receive: Grant,
    },
    TimedOut(IceProgress),
    Closed(Reason),
}

/// Monotonic totals for this connection, retained after transport shutdown.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Counters {
    /// Inbound datagrams discarded without accepting any record or message.
    pub dropped_packets: u64,
    /// Repeated ICE checks, DTLS flight records and SCTP packets actually sent.
    pub retransmissions: u64,
    /// Changes from one usable remote address to another, including port moves.
    pub address_changes: u64,
    /// In-order stream bytes from the remote that a read returned, or that
    /// wait to be read after an orderly close.
    pub stream_received: u64,
}

// The third field is the fatal DTLS alert owed after a failure, and its path.
pub struct Connection(Peer, Counters, Option<(Allowed, Vec<u8>)>);

impl Connection {
    pub fn answer(
        offer: Description,
        addresses: &[Allowed],
        setup: Setup<'_>,
        permit: impl Fn(SocketAddr) -> bool,
    ) -> Result<(Self, Description), Reason> {
        let key = SetupKey::new(&setup);
        let answer = Description::local(
            key.derive(b"ice credentials"),
            setup.identity.fingerprint(),
            Some(&offer),
            addresses,
        );
        let peer = Self::new(
            SentOffer::new(answer.clone()),
            offer,
            false,
            setup,
            key,
            permit,
        )?;
        Ok((peer, answer))
    }

    pub fn offered(
        sent: SentOffer,
        answer: Description,
        setup: Setup<'_>,
        permit: impl Fn(SocketAddr) -> bool,
    ) -> Result<Self, Reason> {
        let key = SetupKey::new(&setup);
        Self::new(sent, answer, true, setup, key, permit)
    }

    fn new(
        sent: SentOffer,
        remote: Description,
        offerer: bool,
        setup: Setup<'_>,
        key: SetupKey,
        permit: impl Fn(SocketAddr) -> bool,
    ) -> Result<Self, Reason> {
        if sent.description.fingerprint != setup.identity.fingerprint() {
            return Err(Reason::LocalIdentity);
        }
        let (offer, answer) = if offerer {
            (sent.description.setup, remote.setup)
        } else {
            (remote.setup, sent.description.setup)
        };
        if answer == sdp::Setup::ActPass || offer == answer {
            return Err(Reason::Role);
        }
        let client = (answer == sdp::Setup::Passive) == offerer;
        let role = if client { Role::Client } else { Role::Server };
        let grants = Grants::new(&setup.budget)?;
        let now = setup.now;
        let expires = now.checked_add(SETUP_TIME).ok_or(Reason::SetupTimeout)?;
        let silent_expires = now + SILENT_SETUP_TIME;
        let dtls = Dtls::new(
            role,
            setup.identity,
            remote.fingerprint,
            now,
            key.derive(b"dtls hello"),
        )
        .map_err(Reason::Dtls)?;
        let mut association = Association::new(
            sctp::Config {
                offerer,
                dtls_client: client,
                local_port: sent.description.port,
                remote_port: remote.port,
                max_message_size: remote.max_message_size,
                entropy: key.derive(b"sctp association"),
            },
            now,
        )
        .map_err(Reason::Sctp)?;
        association.grant(MIN_GRANT, MIN_GRANT);
        let ice = Ice::new(
            sent,
            remote,
            offerer,
            key.derive(b"ice transactions"),
            now,
            setup.budget.clone(),
            permit,
        );
        Ok(Self(
            Peer::Live(Box::new(Live {
                ice,
                dtls,
                association,
                budget: setup.budget.clone(),
                grants,
                replies: VecDeque::new(),
                path: None,
                datagram_limit: dtls::MAX_DATAGRAM,
                now,
                expires,
                silent_expires,
                alert: None,
            })),
            Counters::default(),
            None,
        ))
    }

    /// Set the socket's IP packet ceiling before the first check. Reserve
    /// both UDP and the larger IP header across ICE address changes.
    pub fn set_link_mtu(&mut self, link_mtu: Option<u16>) {
        let limit = link_mtu.map_or(dtls::MAX_DATAGRAM, |mtu| {
            usize::from(mtu).saturating_sub(48)
        });
        if limit < dtls::OVERHEAD + 32 {
            self.finish(Reason::LinkMtu);
        } else if let Peer::Live(peer) = &mut self.0 {
            peer.datagram_limit = limit.min(dtls::MAX_DATAGRAM);
        }
    }

    pub fn counters(&self) -> Counters {
        let mut totals = self.1;
        if let Peer::Live(peer) = &self.0 {
            totals.retransmissions = peer
                .ice
                .retransmissions
                .saturating_add(peer.dtls.retransmissions)
                .saturating_add(peer.association.retransmissions());
        }
        totals
    }

    pub fn state(&self) -> State {
        match &self.0 {
            Peer::Closed(reason) | Peer::Draining { reason, .. } => State::Closed(*reason),
            Peer::TimedOut(_) => State::Closed(Reason::SetupTimeout),
            Peer::Live(peer) => peer.state(),
        }
    }

    /// Only the ICE milestone survives a setup timeout, without addresses
    /// or credentials from the retired ICE agent.
    pub fn timeout_ice(&self) -> Option<IceProgress> {
        match self.0 {
            Peer::TimedOut(progress) => Some(progress),
            _ => None,
        }
    }

    /// Includes unselected pairs that still need their socket reservation.
    pub fn has_candidate(&self, addr: SocketAddr) -> bool {
        matches!(&self.0, Peer::Live(peer) if peer.ice.has_candidate(addr))
    }

    pub fn remote(&self) -> Option<SocketAddr> {
        let Peer::Live(peer) = &self.0 else {
            return None;
        };
        peer.ice.selected(peer.now).map(Allowed::addr)
    }

    /// Call when handing the link to peer admission. Later migrations may
    /// change the port but never the IP attached to that peer's handle.
    pub fn admitted(&mut self) {
        if let Peer::Live(peer) = &mut self.0
            && peer.state() == State::Open
        {
            peer.ice.admitted();
        }
    }

    pub fn grant(&mut self, receive: usize, send: usize) -> (usize, usize) {
        match &mut self.0 {
            Peer::Live(peer) => peer.grants.set(&mut peer.association, receive, send),
            Peer::Draining { receive, .. } => (receive.amount(), 0),
            Peer::Closed(_) | Peer::TimedOut(_) => (0, 0),
        }
    }

    /// Bytes that a single stream write can enqueue immediately.
    pub fn write_room(&self) -> usize {
        match &self.0 {
            Peer::Live(peer) if peer.state() == State::Open => peer.association.write_room(),
            _ => 0,
        }
    }

    /// Whether a pending read can return stream data or EOF.
    pub fn read_ready(&self) -> bool {
        match &self.0 {
            Peer::Live(peer) => {
                peer.grants.handshake.is_none()
                    && peer.association.readable()
                    && matches!(peer.state(), State::Open | State::Closing)
            }
            Peer::Draining { .. } | Peer::Closed(_) | Peer::TimedOut(_) => true,
        }
    }

    /// After orderly EOF, drain the bytes that SCTP already acknowledged.
    pub fn read(&mut self) -> Option<Bytes> {
        if let Peer::Draining { reason, bytes, .. } = &mut self.0 {
            let data = bytes.pop_front();
            if bytes.is_empty() {
                self.0 = Peer::Closed(*reason);
            }
            return data;
        }
        let Peer::Live(peer) = &mut self.0 else {
            return None;
        };
        if peer.grants.handshake.is_some() || !matches!(peer.state(), State::Open | State::Closing)
        {
            return None;
        }
        let bytes = peer.association.read()?;
        peer.grants.adjust(&mut peer.association);
        self.1.stream_received = self.1.stream_received.saturating_add(bytes.len() as u64);
        Some(bytes)
    }

    pub fn write(&mut self, bytes: Bytes) -> Option<Bytes> {
        let Peer::Live(peer) = &mut self.0 else {
            return Some(bytes);
        };
        if peer.state() != State::Open {
            return Some(bytes);
        }
        let suffix = peer.association.write(bytes);
        peer.grants.adjust(&mut peer.association);
        suffix
    }

    fn finish(&mut self, reason: Reason) {
        self.1 = self.counters();
        let Peer::Live(mut peer) = std::mem::replace(&mut self.0, Peer::Closed(reason)) else {
            return;
        };
        if let Some(alert) = peer.dtls.take_alert()
            && let Some(path) = peer.ice.path(peer.now)
            && alert.len() <= peer.datagram_limit
        {
            self.2 = Some((path, alert));
        }
        if reason == Reason::SetupTimeout {
            self.0 = Peer::TimedOut(peer.ice.progress);
            return;
        }
        if peer.grants.handshake.is_some()
            || !matches!(reason, Reason::Shutdown | Reason::PeerClosed)
        {
            return;
        }
        // Release the transport, keys and send grant immediately. Transfer
        // only complete, in-order bytes and their existing reservation.
        let bytes: VecDeque<_> = std::iter::from_fn(|| peer.association.read()).collect();
        let held = bytes.iter().map(|b| b.len() as u64).sum::<u64>();
        self.1.stream_received = self.1.stream_received.saturating_add(held);
        if !bytes.is_empty() {
            self.0 = Peer::Draining {
                reason,
                bytes,
                receive: peer.grants.receive,
            };
        }
    }

    fn drive<T: Default>(
        &mut self,
        now: Instant,
        action: impl FnOnce(&mut Live) -> Result<T, Reason>,
    ) -> T {
        let Peer::Live(peer) = &mut self.0 else {
            return T::default();
        };
        match peer.before(now).and_then(|()| action(peer)) {
            Err(reason) => {
                self.finish(reason);
                T::default()
            }
            Ok(result) => {
                let old = peer.path;
                let status = peer.after();
                if old.is_some() && peer.path.is_some() && old != peer.path {
                    self.1.address_changes = self.1.address_changes.saturating_add(1);
                }
                if let Err(reason) = status {
                    self.finish(reason);
                }
                result
            }
        }
    }

    pub fn receive(&mut self, packet: &mut [u8], from: Allowed, now: Instant) {
        if matches!(self.0, Peer::Live(_)) && !self.drive(now, |peer| peer.receive(packet, from)) {
            self.1.dropped_packets = self.1.dropped_packets.saturating_add(1);
        }
    }

    /// Connectivity checks alone spend global pacing credit.
    pub fn check(&mut self, out: &mut Vec<u8>, now: Instant) -> Option<Allowed> {
        self.drive(now, |peer| {
            if peer.alert.is_some() {
                return Ok(None);
            }
            let target = peer.ice.check(out, now);
            peer.check_length(out, target)
        })
    }

    pub fn transmit(&mut self, out: &mut Vec<u8>, now: Instant) -> Option<Allowed> {
        if let Some((address, alert)) = self.2.take() {
            *out = alert;
            return Some(address);
        }
        out.resize(dtls::MAX_DATAGRAM, 0);
        let packet = out.first_chunk_mut().expect("one complete datagram");
        let result = self.drive(now, |peer| peer.transmit(packet));
        out.truncate(result.map_or(0, |(_, size)| size));
        result.map(|(address, _)| address)
    }

    /// One paced connectivity check or transport packet. Reuse initialized
    /// storage across calls, sending only the returned prefix.
    pub fn poll_datagram(
        &mut self,
        packet: &mut [u8; dtls::MAX_DATAGRAM],
        now: Instant,
    ) -> Option<(Allowed, usize)> {
        if let Some((address, alert)) = self.2.take() {
            packet[..alert.len()].copy_from_slice(&alert);
            return Some((address, alert.len()));
        }
        let mut check = Vec::new();
        if let Some(address) = self.check(&mut check, now) {
            packet[..check.len()].copy_from_slice(&check);
            return Some((address, check.len()));
        }
        self.drive(now, |peer| peer.transmit(packet))
    }

    pub fn deadline(&self) -> Option<Instant> {
        let Peer::Live(peer) = &self.0 else {
            return None;
        };
        let mut next = peer.ice.deadline(peer.now);
        if peer.grants.handshake.is_some() {
            let expires = peer.setup_expires();
            next = Some(next.map_or(expires, |at| at.min(expires)));
        }
        if peer.path.is_some() {
            let transport = if peer.dtls.is_connected() {
                peer.association.deadline()
            } else {
                peer.dtls.deadline()
            };
            next = next.into_iter().chain(transport).min();
        }
        next
    }

    pub fn timeout(&mut self, now: Instant) {
        self.drive(now, |peer| {
            if peer.dtls.is_connected() {
                peer.association.timeout(now);
                peer.grants.adjust(&mut peer.association);
            } else if peer.path.is_some() {
                peer.dtls.timeout(now).map_err(Reason::Dtls)?;
            }
            Ok(())
        });
    }

    pub fn close(&mut self, now: Instant) {
        self.drive(now, |peer| {
            if !peer.dtls.is_connected() && peer.alert.is_none() {
                return Err(Reason::Shutdown);
            }
            peer.association.close(now);
            Ok(())
        });
    }
}

impl Live {
    fn check_length(
        &self,
        packet: &[u8],
        target: Option<Allowed>,
    ) -> Result<Option<Allowed>, Reason> {
        if target.is_some() && packet.len() > self.datagram_limit {
            return Err(Reason::LinkMtu);
        }
        Ok(target)
    }

    /// When the setup ends unless it opens first: sooner while nothing
    /// authenticated has come from the remote.
    fn setup_expires(&self) -> Instant {
        if self.ice.progress == IceProgress::NoBinding {
            self.silent_expires.min(self.expires)
        } else {
            self.expires
        }
    }

    fn state(&self) -> State {
        if self.alert.is_some() {
            return State::Closing;
        }
        if self.path.is_none() {
            return State::Checking;
        }
        if !self.dtls.is_connected() {
            return State::Securing;
        }
        match self.association.state() {
            sctp::State::Open if self.ice.selected(self.now).is_some() => State::Open,
            sctp::State::Open | sctp::State::Opening => State::Opening,
            sctp::State::Closing | sctp::State::Closed(_) => State::Closing,
        }
    }

    fn before(&mut self, now: Instant) -> Result<(), Reason> {
        self.now = now;
        if self.grants.handshake.is_some() && now >= self.setup_expires() {
            return Err(Reason::SetupTimeout);
        }
        self.ice.timeout(now);
        if self.ice.closed() {
            return Err(Reason::Consent);
        }
        // A transport turn may precede the scheduled timer callback. Never
        // emit queued user data after the SCTP shutdown grace period.
        if self.association.state() == sctp::State::Closing {
            self.association.timeout(now);
        }
        Ok(())
    }

    fn after(&mut self) -> Result<(), Reason> {
        if self.ice.closed() {
            return Err(Reason::Consent);
        }
        let path = self.ice.path(self.now);
        if self.path.is_none() && path.is_some() {
            self.dtls.path_ready(self.now);
        } else if self.path.is_some() && self.path != path {
            self.association.path_changed();
        }
        self.path = path;
        if self.dtls.is_closed() {
            return Err(self.alert.unwrap_or(Reason::PeerClosed));
        }
        if self.dtls.needs_rotation() {
            self.association.close(self.now);
        }
        if self.alert.is_none()
            && let sctp::State::Closed(reason) = self.association.state()
        {
            self.alert = Some(match reason {
                sctp::Reason::Shutdown => Reason::Shutdown,
                other => Reason::Sctp(other),
            });
            self.dtls.close();
        }
        if self.grants.handshake.is_some() && self.state() == State::Open {
            self.grants.handshake = None;
        }
        Ok(())
    }

    fn receive(&mut self, packet: &mut [u8], from: Allowed) -> Result<bool, Reason> {
        if packet.is_empty() || packet.len() > dtls::MAX_DATAGRAM || self.alert.is_some() {
            return Ok(false);
        }
        match packet[0] {
            0 | 1 => {
                let mut reply = Vec::new();
                match self.ice.receive_binding(packet, from, self.now, &mut reply) {
                    Binding::Dropped => return Ok(false),
                    Binding::Handled => return Ok(true),
                    Binding::Reply => {}
                }
                if self.replies.len() < MAX_REPLIES
                    && let Some(grant) = self.budget.reserve(Class::Packet, reply.capacity())
                {
                    self.replies.push_back(Reply {
                        to: from,
                        packet: reply,
                        _grant: grant,
                    });
                    return Ok(true);
                }
                Ok(false)
            }
            20..=26 if self.ice.accepts(from, self.now) => {
                let accepted = self
                    .dtls
                    .receive_packet(packet, self.now, |data| {
                        self.grants.open(&mut self.association);
                        self.association.receive(data, self.now)
                    })
                    .map_err(Reason::Dtls)?;
                // Finished and close_notify may arrive in the same datagram.
                if self.dtls.is_closing() {
                    self.alert = Some(Reason::PeerClosed);
                }
                self.grants.adjust(&mut self.association);
                Ok(accepted)
            }
            _ => Ok(false),
        }
    }

    fn stun(&mut self, out: &mut Vec<u8>) -> Option<Allowed> {
        if let Some(reply) = self.replies.pop_front() {
            *out = reply.packet;
            return Some(reply.to);
        }
        self.ice.consent(out, self.now)
    }

    fn control(
        &self,
        packet: &mut [u8; dtls::MAX_DATAGRAM],
        address: Allowed,
        data: &[u8],
    ) -> Result<Option<(Allowed, usize)>, Reason> {
        self.check_length(data, Some(address))?;
        packet[..data.len()].copy_from_slice(data);
        Ok(Some((address, data.len())))
    }

    fn transmit(
        &mut self,
        packet: &mut [u8; dtls::MAX_DATAGRAM],
    ) -> Result<Option<(Allowed, usize)>, Reason> {
        // Only control traffic needs a growable writer. SCTP writes straight
        // into the caller's storage, including the final DTLS tag.
        let mut out = Vec::new();
        let closing = self.association.state() == sctp::State::Closing;
        if !closing
            && self.alert.is_none()
            && let Some(address) = self.stun(&mut out)
        {
            return self.control(packet, address, &out);
        }
        let Some(path) = self.ice.path(self.now) else {
            return Ok(None);
        };
        if self
            .dtls
            .transmit_bounded(&mut out, self.datagram_limit)
            .map_err(Reason::Dtls)?
        {
            return self.control(packet, path, &out);
        }
        if !self.dtls.is_connected() {
            return Ok(None);
        }
        self.grants.open(&mut self.association);
        let Some(n) = self.association.transmit_bounded(
            &mut packet[dtls::HEADROOM..dtls::HEADROOM + sctp::PROBE_MTU],
            self.now,
            self.datagram_limit - dtls::OVERHEAD,
            crate::WEBRTC_QUEUE,
        ) else {
            out.clear();
            // During shutdown prioritize the final SCTP packets over queued
            // binding replies, while still servicing ICE between flights.
            if closing && let Some(address) = self.stun(&mut out) {
                return self.control(packet, address, &out);
            }
            return Ok(None);
        };
        let end = dtls::OVERHEAD + n;
        // DATA is sized to the route limit. A control-only packet carries
        // peer-sized fields, such as the peer's cookie, that the route limit
        // cannot shape, so only the datagram cap bounds it.
        if end > dtls::MAX_DATAGRAM
            || (end > self.datagram_limit
                && sctp::carries_data(&packet[dtls::HEADROOM..dtls::HEADROOM + n]))
        {
            return Err(Reason::LinkMtu);
        }
        self.dtls
            .seal_datagram(&mut packet[..end])
            .map_err(Reason::Dtls)?;
        Ok(Some((path, end)))
    }
}
