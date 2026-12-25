// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Datagram ports on a destination, for a UDP tracker client (proposal
//! 160) and the DHT. A port sends Datagram1 (17), raw (18), Datagram2 (19)
//! or Datagram3 (20), and takes the kinds it was bound for, raw or
//! Datagram1: a tracker answers every request raw, to the port the request
//! came from; a DHT node takes queries as Datagram1 on one port and
//! answers raw on the next, as it sends its own replies and announces raw
//! (i2psnark `KRPC.sendMessage`, i2pd `SendRawDatagramTo`). Every kind is
//! framed alike, the payload in one stored gzip block with the ports and
//! protocol in its header. A Datagram1 is verified against the
//! destination it carries, which must be the one whose session carried
//! it. As in
//! i2psnark's `UDPTrackerClient`, which registers its reply port for raw
//! datagrams alone and sends connects as Datagram2 and the rest as
//! Datagram3, and as i2pd's `DatagramDestination`, which hands a datagram
//! to the receiver bound to its to-port for its kind.

use super::{AddressHandle, Command, Error, ListenerCause, Result, admission};
use crate::{
    DestHash,
    budget::{Budget, Charge, Class},
    events::{Datagram as Event, DatagramLoss, Event as RouterEvent, Label, Outbox},
};
use bytes::{Buf, Bytes};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use weaver_i2p_proto::{
    datagram::{self, Datagram1, Datagram2, Datagram3, Kind},
    session::{DatagramKind, DatagramKinds, Origin},
    streaming::Local,
};

/// Ports one destination binds at once.
pub const PORTS: usize = 4;
/// The largest payload sent. Proposal 160 asks for datagrams under 4 KB;
/// a scrape of 74 torrents is 1.5 KB.
pub const MAX_PAYLOAD: usize = 4096;
/// The kinds a port sends.
pub const SENDS: DatagramKinds = DatagramKinds::NONE
    .with(DatagramKind::Raw)
    .with(DatagramKind::Datagram1)
    .with(DatagramKind::Datagram2)
    .with(DatagramKind::Datagram3);
/// The kinds a port can be bound to take.
pub const RECEIVES: DatagramKinds = DatagramKinds::NONE
    .with(DatagramKind::Raw)
    .with(DatagramKind::Datagram1);
const EVERY: Duration = Duration::from_secs(10);

/// How a datagram names its sender to the destination it goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sender {
    /// Raw: the payload alone, naming no sender.
    Raw,
    /// Datagram1: our whole destination, signed over the payload alone.
    Repliable,
    /// Datagram2: our whole destination, signed for that destination only.
    Signed,
    /// Datagram3: our hash, unsigned.
    Hashed,
}

impl Sender {
    const fn kind(self) -> Kind {
        match self {
            Self::Raw => Kind::Raw,
            Self::Repliable => Kind::Datagram1,
            Self::Signed => Kind::Datagram2,
            Self::Hashed => Kind::Datagram3,
        }
    }
}

/// A datagram received on a port. `peer` is the destination whose garlic
/// session carried it, or none for a raw one whose session named no
/// sender; for a Datagram1, its verified signer.
pub struct Received {
    pub kind: DatagramKind,
    pub peer: Origin,
    pub from_port: u16,
    pub payload: Bytes,
    _charge: Charge,
}

/// A bound datagram port. Dropping it unbinds the port. One owner reads
/// it while others send from it.
pub struct DatagramPort {
    owner: AddressHandle,
    port: u16,
    budget: Budget,
    incoming: tokio::sync::Mutex<mpsc::Receiver<Received>>,
}

/// A send waiting for the pump, its payload charged.
pub(crate) struct Outgoing {
    pub peer: DestHash,
    pub from_port: u16,
    pub to_port: u16,
    pub sender: Sender,
    pub payload: Bytes,
    _charge: Charge,
}

impl Outgoing {
    #[cfg(test)]
    pub(super) fn new(
        peer: DestHash,
        (from_port, to_port): (u16, u16),
        sender: Sender,
        payload: &[u8],
        charge: Charge,
    ) -> Self {
        Self {
            peer,
            from_port,
            to_port,
            sender,
            payload: Bytes::copy_from_slice(payload),
            _charge: charge,
        }
    }

    /// The Data payload: the datagram, signed when asked, in its envelope.
    /// A raw one is the payload as it was given.
    pub(super) fn seal(&self, local: &Local) -> std::result::Result<Bytes, datagram::Error> {
        let signed;
        let body = match self.sender {
            Sender::Raw => &self.payload[..],
            Sender::Repliable => {
                signed = Datagram1::encode(local, &self.payload)?;
                &signed[..]
            }
            Sender::Signed => {
                signed = Datagram2::encode(local, self.peer, None, &self.payload)?;
                &signed[..]
            }
            Sender::Hashed => {
                signed = Datagram3::encode(local.hash(), None, &self.payload)?;
                &signed[..]
            }
        };
        datagram::wrap(self.sender.kind(), self.from_port, self.to_port, body)
    }
}

impl AddressHandle {
    /// Binds `port` for datagrams of the kinds in `takes`; it receives no
    /// other kind. Port 0 is refused: a tracker answers to the port a
    /// request came from. So is a set that is empty or holds a kind
    /// outside [`RECEIVES`].
    pub async fn bind_datagrams(&self, port: u16, takes: DatagramKinds) -> Result<DatagramPort> {
        self.check()?;
        if port == 0 || takes.is_empty() || takes.beyond(RECEIVES).is_some() {
            return Err(Error::Settings);
        }
        let (reply, rx) = tokio::sync::oneshot::channel();
        // A port holds what its owner has not read up to the address's
        // datagram share, read again at each delivery.
        let (incoming, received) = mpsc::channel(self.budget.datagrams_per_address());
        self.tx
            .try_send(Command::BindDatagrams {
                port,
                takes,
                incoming,
                reply,
            })
            .map_err(admission)?;
        self.receive(rx).await?;
        Ok(DatagramPort {
            owner: self.clone(),
            port,
            budget: self.budget.clone(),
            incoming: tokio::sync::Mutex::new(received),
        })
    }
}

impl DatagramPort {
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Queues one datagram to `to_port` on `peer`. A datagram is not
    /// resent: one the router cannot deliver is counted and dropped.
    pub fn send(&self, peer: DestHash, to_port: u16, sender: Sender, payload: &[u8]) -> Result<()> {
        self.owner.check()?;
        if to_port == 0 || payload.len() > MAX_PAYLOAD {
            return Err(Error::Settings);
        }
        let charge = self
            .budget
            .charge(Class::Streams, payload.len())
            .map_err(|_| Error::Busy)?;
        self.owner
            .tx
            .try_send(Command::SendDatagram(Outgoing {
                peer,
                from_port: self.port,
                to_port,
                sender,
                payload: Bytes::copy_from_slice(payload),
                _charge: charge,
            }))
            .map_err(admission)
    }

    pub async fn recv(&self) -> Result<Received> {
        let mut incoming = self.incoming.lock().await;
        // A datagram taken as the address closes is handed over: nothing is
        // sent for it, as `send` checks the address. The next call meets
        // the close first and says Down.
        tokio::select! {
            biased;
            _=self.owner.closed()=>Err(Error::Down),
            item=incoming.recv()=>item.ok_or(Error::Down),
        }
    }
}

/// What a datagram clove held, opened on a worker.
pub(super) enum Inbound {
    Datagram(Opened),
    Lost(DatagramLoss),
}

/// A raw datagram or a verified Datagram1, for the port it was sent to.
pub(super) struct Opened {
    kind: Kind,
    from: Origin,
    from_port: u16,
    to_port: u16,
    /// The decompressed body, held whole: a Datagram1's destination and
    /// signature stay before its payload, unread.
    body: Bytes,
    payload_at: usize,
}

impl Opened {
    fn raw(envelope: datagram::Envelope, carrier: Origin) -> Self {
        Self {
            kind: envelope.kind,
            from: carrier,
            from_port: envelope.from_port,
            to_port: envelope.to_port,
            body: envelope.body.into(),
            payload_at: 0,
        }
    }

    /// Verify a Datagram1 against `carrier`, whose session brought it, or
    /// against the destination it carries when no session named one.
    fn datagram1(
        envelope: datagram::Envelope,
        carrier: Origin,
    ) -> std::result::Result<Self, DatagramLoss> {
        let read = match carrier {
            Origin::Known(carrier) => Datagram1::verify_from(&envelope.body, carrier),
            Origin::Unnamed => Datagram1::verify(&envelope.body),
        }
        .map_err(loss)?;
        let payload_at = envelope.body.len() - read.payload.len();
        let from = Origin::Known(read.from_hash);
        Ok(Self {
            payload_at,
            ..Self::raw(envelope, from)
        })
    }
}

// Why a datagram that came whole was not opened.
const fn loss(error: datagram::Error) -> DatagramLoss {
    use datagram::Error;
    match error {
        Error::Size
        | Error::Gzip
        | Error::Protocol
        | Error::Version
        | Error::Options
        | Error::Offline
        | Error::Destination => DatagramLoss::Malformed,
        Error::SignatureType => DatagramLoss::Signer,
        Error::Signature => DatagramLoss::Forged,
        Error::Sender => DatagramLoss::Relayed,
    }
}

/// Takes the datagram cloves out of `data`, leaving the rest in order.
/// A raw datagram and a Datagram1 are decompressed; a Datagram1 is
/// verified, one signature, and must be signed by `carrier`, the
/// destination whose session carried it.
pub(super) fn split(carrier: Origin, data: &mut Vec<Bytes>) -> Vec<Inbound> {
    let mut found = Vec::new();
    data.retain(|clove| {
        let item = match clove.get(13).copied().and_then(Kind::from_protocol) {
            Some(Kind::Raw) => match datagram::unwrap(clove) {
                Ok(envelope) => Inbound::Datagram(Opened::raw(envelope, carrier)),
                Err(_) => Inbound::Lost(DatagramLoss::Malformed),
            },
            Some(Kind::Datagram1) => {
                match datagram::unwrap(clove).map(|envelope| Opened::datagram1(envelope, carrier)) {
                    Ok(Ok(opened)) => Inbound::Datagram(opened),
                    Ok(Err(loss)) => Inbound::Lost(loss),
                    Err(_) => Inbound::Lost(DatagramLoss::Malformed),
                }
            }
            Some(Kind::Datagram2 | Kind::Datagram3) => Inbound::Lost(DatagramLoss::Unexpected),
            None => return true,
        };
        found.push(item);
        false
    });
    found
}

struct Bound {
    port: u16,
    takes: DatagramKinds,
    incoming: mpsc::Sender<Received>,
}

/// The pump's ports and the counts not yet reported.
#[derive(Default)]
pub(super) struct Ports {
    bound: Vec<Bound>,
    sent: u32,
    received: u32,
    lost: [u32; DatagramLoss::VALUES.len()],
    due: Option<Instant>,
}

impl Ports {
    // A port whose owner dropped it is unbound when next seen.
    fn prune(&mut self, events: &mut Outbox) {
        let before = self.bound.len();
        self.bound.retain(|bound| !bound.incoming.is_closed());
        for _ in self.bound.len()..before {
            events.emit(RouterEvent::Datagram(Event::Unbound));
        }
    }

    pub(super) fn bind(
        &mut self,
        port: u16,
        takes: DatagramKinds,
        incoming: mpsc::Sender<Received>,
        events: &mut Outbox,
    ) -> Result<()> {
        self.prune(events);
        if self.bound.iter().any(|bound| bound.port == port) {
            return Err(Error::Listener(ListenerCause::PortTaken));
        }
        if self.bound.len() >= PORTS {
            return Err(Error::Busy);
        }
        self.bound.push(Bound {
            port,
            takes,
            incoming,
        });
        events.emit(RouterEvent::Datagram(Event::Bound));
        Ok(())
    }

    /// Whether `port` is still bound, for a send from it.
    pub(super) fn sends_from(&mut self, port: u16, events: &mut Outbox) -> bool {
        self.prune(events);
        self.bound.iter().any(|bound| bound.port == port)
    }

    pub(super) fn sent(&mut self) {
        self.sent = self.sent.saturating_add(1);
    }

    pub(super) fn lost(&mut self, loss: DatagramLoss) {
        let count = &mut self.lost[loss.id()];
        *count = count.saturating_add(1);
    }

    /// Hands a datagram to the port it was sent to, if that port takes its
    /// kind, from the sender `split` named. The whole body is charged while
    /// it waits to be read.
    pub(super) fn deliver(&mut self, opened: Opened, budget: &Budget, events: &mut Outbox) {
        let Some(at) = self
            .bound
            .iter()
            .position(|bound| bound.port == opened.to_port)
        else {
            return self.lost(DatagramLoss::Unbound);
        };
        if self.bound[at].incoming.is_closed() {
            self.bound.swap_remove(at);
            events.emit(RouterEvent::Datagram(Event::Unbound));
            return self.lost(DatagramLoss::Unbound);
        }
        let kind = opened.kind.seam();
        if !self.bound[at].takes.has(kind) {
            return self.lost(DatagramLoss::Unexpected);
        }
        let incoming = &self.bound[at].incoming;
        if incoming.max_capacity() - incoming.capacity() >= budget.datagrams_per_address() {
            return self.lost(DatagramLoss::Full);
        }
        let Ok(charge) = budget.charge(Class::Streams, opened.body.len()) else {
            return self.lost(DatagramLoss::Budget);
        };
        let mut payload = opened.body;
        payload.advance(opened.payload_at);
        let item = Received {
            kind,
            peer: opened.from,
            from_port: opened.from_port,
            payload,
            _charge: charge,
        };
        match self.bound[at].incoming.try_send(item) {
            Ok(()) => self.received = self.received.saturating_add(1),
            Err(_) => self.lost(DatagramLoss::Full),
        }
    }

    /// Sends the counts that moved, at most once per [`EVERY`]. Nothing
    /// moved, nothing is sent and the interval does not start.
    pub(super) fn report(&mut self, now: Instant, events: &mut Outbox) {
        let moved = self.sent > 0 || self.received > 0 || self.lost.iter().any(|&n| n > 0);
        if !moved || self.due.is_some_and(|at| now < at) {
            return;
        }
        self.due = Some(now + EVERY);
        if self.sent > 0 || self.received > 0 {
            events.emit(RouterEvent::Datagram(Event::Moved {
                sent: std::mem::take(&mut self.sent),
                received: std::mem::take(&mut self.received),
            }));
        }
        for (&loss, count) in DatagramLoss::VALUES.iter().zip(&mut self.lost) {
            if *count > 0 {
                events.emit(RouterEvent::Datagram(Event::Dropped {
                    loss,
                    count: std::mem::take(count),
                }));
            }
        }
    }

    #[cfg(test)]
    pub(super) fn bound(&self) -> usize {
        self.bound.len()
    }

    #[cfg(test)]
    pub(super) fn unreported(&self, loss: DatagramLoss) -> u32 {
        self.lost[loss.id()]
    }
}

#[cfg(test)]
mod tests;
