// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::relay::data::replay::{Keyed, Refused};
use bytes::Bytes;
use std::borrow::Cow;
use tunnel::{FOLLOW_HEADER, Fragment, MAX_FRAGMENTS_BYTES};

/// Dispatch borrows single fragments. Only an asynchronous consumer needs
/// to keep them. Joined packets already own both storage and capacity.
pub(crate) struct Incoming<'a> {
    wire: &'a [u8],
    owned: Option<(&'a Bytes, Charge)>,
    msg: Message<'a>,
}

impl<'a> Incoming<'a> {
    fn single(wire: &'a [u8]) -> Result<Self> {
        let msg = Message::parse(Header::Standard, wire, 65535).map_err(|_| Error::Message)?;
        Ok(Self {
            wire,
            owned: None,
            msg,
        })
    }

    pub(crate) fn joined(wire: &'a Bytes, charge: Charge) -> Result<Self> {
        Ok(Self {
            owned: Some((wire, charge)),
            ..Self::single(wire)?
        })
    }

    pub(crate) fn retain(self, budget: &Budget) -> Result<(Standard, Charge)> {
        let (wire, charge) = match self.owned {
            None => {
                let charge = budget.charge(Class::Reassembly, self.wire.len())?;
                (Bytes::copy_from_slice(self.wire), charge)
            }
            Some((wire, charge)) => (wire.clone(), charge),
        };
        Ok((Standard::from_message(wire, self.msg), charge))
    }
}

/// Immutable standard I2NP frame. Only a successful checksum verification
/// or local encoding can bind these fields to the retained bytes.
pub(crate) struct Standard {
    wire: Bytes,
    kind: MessageType,
    id: u32,
    expiry: u64,
}

impl std::ops::Deref for Standard {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.wire
    }
}

/// The most fragments one message is split into.
pub(crate) const MAX_FRAGMENTS: usize = 64;
/// One tunnel message's wire, as it is sealed for a link.
pub(crate) const FRAME_BYTES: usize = Header::Short.size() + 1028;
/// The Links bytes one sealed tunnel message holds queued on a link: its
/// wire, the queue's slack, and the larger encoded copy, SSU2's.
pub(crate) const QUEUED_FRAME_BYTES: usize =
    FRAME_BYTES + 128 + crate::udp::data::send_bytes(FRAME_BYTES);

impl Standard {
    fn from_message(wire: Bytes, msg: Message<'_>) -> Self {
        Self {
            wire,
            kind: msg.kind,
            id: msg.id,
            expiry: msg.expiration_ms,
        }
    }

    pub(crate) fn parse(wire: Bytes) -> Result<Self> {
        let msg = Message::parse(Header::Standard, &wire, 65535).map_err(|_| Error::Message)?;
        let (kind, id, expiry) = (msg.kind, msg.id, msg.expiration_ms);
        Ok(Self {
            wire,
            kind,
            id,
            expiry,
        })
    }

    pub(crate) fn encode(msg: Message<'_>) -> Result<Self> {
        let wire = msg
            .encode(Header::Standard, 65535)
            .map_err(|_| Error::Message)?;
        Ok(Self::from_message(wire.into(), msg))
    }

    pub(crate) fn garlic(mut wire: Vec<u8>, id: u32, expiry: u64) -> Result<Self> {
        let kind = MessageType::Garlic;
        Message::finish(Header::Standard, kind, id, expiry, &mut wire, 65535)
            .map_err(|_| Error::Message)?;
        Ok(Self {
            wire: wire.into(),
            kind,
            id,
            expiry,
        })
    }

    pub(crate) fn message(&self) -> Message<'_> {
        Message {
            kind: self.kind,
            id: self.id,
            expiration_ms: self.expiry,
            payload: &self.wire[Header::Standard.size()..],
        }
    }
}

/// A cursor over one borrowed message. The cursor only advances once the
/// encrypted frame is admitted to the link, so backpressure loses no bytes.
pub struct Packets<'a> {
    pool: &'a Pool,
    path: &'a Path,
    wire: &'a [u8],
    delivery: Delivery,
    id: u32,
    number: u8,
}

impl Pool {
    pub fn packets<'a>(
        &'a self,
        owner: Owner,
        id: TunnelId,
        now: Instant,
        delivery: Delivery,
        wire: &'a [u8],
    ) -> Result<Packets<'a>> {
        let path = self.path(id, owner, false, now)?;
        let msg = Message::parse(Header::Standard, wire, 65535).map_err(|_| Error::Message)?;
        self.cursor(path, delivery, wire, msg.id)
    }

    pub(crate) fn standard_packets<'a>(
        &'a self,
        owner: Owner,
        id: TunnelId,
        now: Instant,
        delivery: Delivery,
        wire: &'a Standard,
    ) -> Result<Packets<'a>> {
        let path = self.path(id, owner, false, now)?;
        self.cursor(path, delivery, wire, wire.id)
    }

    fn cursor<'a>(
        &'a self,
        path: &'a Path,
        delivery: Delivery,
        wire: &'a [u8],
        id: u32,
    ) -> Result<Packets<'a>> {
        let first = MAX_FRAGMENTS_BYTES - delivery.header_len(true);
        if wire.len() > first + (MAX_FRAGMENTS - 1) * (MAX_FRAGMENTS_BYTES - FOLLOW_HEADER) {
            return Err(Error::TooLong);
        }
        if id == 0 && wire.len() > MAX_FRAGMENTS_BYTES - delivery.header_len(false) {
            return Err(Error::Message);
        }
        Ok(Packets {
            pool: self,
            path,
            wire,
            delivery,
            id,
            number: 0,
        })
    }

    /// Data from the authenticated final hop. Only local delivery survives.
    /// The owner and inbound tunnel travel with the message to its consumer.
    /// `replay` is the filter of this router's own inbound endpoints.
    #[cfg(test)]
    pub(crate) fn receive(
        &mut self,
        env: &impl Env,
        replay: Keyed<'_>,
        link: &impl Transport,
        packet: &mut [u8; 1028],
        mut deliver: impl FnMut(Owner, TunnelId, Message<'_>),
    ) -> Result<()> {
        self.receive_with(env, replay, link, packet, |_, owner, id, item, _| {
            deliver(owner, id, item)
        })
    }

    pub(crate) fn receive_with(
        &mut self,
        env: &impl Env,
        mut replay: Keyed<'_>,
        link: &impl Transport,
        packet: &mut [u8; 1028],
        mut deliver: impl FnMut(&mut Self, Owner, TunnelId, Message<'_>, Incoming<'_>),
    ) -> Result<()> {
        if link.generation() != self.generation {
            return Err(Error::Scope);
        }
        let (id, body) = packet.split_first_chunk_mut::<4>().unwrap();
        let id = TunnelId(NonZeroU32::new(u32::from_be_bytes(*id)).ok_or(Error::Unknown)?);
        let inbound = self.stats.inbound;
        let path = self.active.get_mut(&id).ok_or(Error::Unknown)?;
        if !path.inbound || path.hops.last() != Some(&link.peer()) {
            return Err(Error::Scope);
        }
        let now = env.now();
        if path.until <= now {
            return Err(Error::Expired);
        }
        let ms = wall(env)?;
        let body: &mut [u8; 1024] = body.try_into().unwrap();
        // A repeated packet is dropped before any layer is undone, keyed
        // as a relayed one is: the IV with the first block, in any of our
        // tunnels. Past the filter's capacity, or this tunnel's share of
        // it, a new packet is delivered, not recorded.
        match replay.packet(now, body, &mut path.recorded, inbound) {
            Err(Refused::Replay) => return Err(Error::Replay),
            Err(Refused::Random) => return Err(Error::Random),
            Ok(()) | Err(Refused::Full) => {}
        }
        for layer in &path.layers {
            layer.decrypt(body)?
        }
        let (owner, slot) = (path.owner, path.slot);
        for fragment in tunnel::parse(body)? {
            let Some(item) = self
                .fragments
                .assemble(&self.budget, id, slot, now, fragment)?
            else {
                continue;
            };
            let joined;
            let incoming = match (item.wire, item.charge) {
                (Cow::Borrowed(wire), None) => Incoming::single(wire)?,
                (Cow::Owned(wire), Some(charge)) => {
                    joined = Bytes::from(wire);
                    Incoming::joined(&joined, charge)?
                }
                _ => return Err(Error::Fragment),
            };
            let msg = incoming.msg;
            if weaver_i2p_proto::i2np::expired(msg.expiration_ms, ms) {
                return Err(Error::Stale);
            }
            deliver(self, owner, id, msg, incoming);
        }
        Ok(())
    }
}

impl Packets<'_> {
    /// A failed batch rolls back its prefix. Only a complete batch counts.
    pub(crate) fn queued_cells(&self) -> u8 {
        if self.is_empty() { self.number } else { 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.wire.is_empty()
    }

    pub fn queue_next(&mut self, env: &mut impl Env, link: &mut impl Transport) -> Result<()> {
        if link.generation() != self.pool.generation || link.peer() != self.path.gateway.router {
            return Err(Error::Scope);
        }
        if self.path.until <= env.now() {
            return Err(Error::Expired);
        }
        if self.is_empty() {
            return Err(Error::Message);
        }
        let fragment = if self.number == 0 {
            let fragmented =
                self.wire.len() + self.delivery.header_len(false) > MAX_FRAGMENTS_BYTES;
            let n = self
                .wire
                .len()
                .min(MAX_FRAGMENTS_BYTES - self.delivery.header_len(fragmented));
            Fragment::First {
                delivery: self.delivery,
                id: fragmented.then_some(self.id),
                data: &self.wire[..n],
            }
        } else {
            let n = self.wire.len().min(MAX_FRAGMENTS_BYTES - FOLLOW_HEADER);
            Fragment::Follow {
                id: self.id,
                number: self.number,
                last: n == self.wire.len(),
                data: &self.wire[..n],
            }
        };
        const SIZE: usize = FRAME_BYTES;
        let _charge = self.pool.budget.charge(Class::Links, SIZE)?;
        let mut wire = vec![0u8; SIZE];
        let packet = &mut wire[Header::Short.size()..];
        let (id, body) = packet.split_first_chunk_mut::<4>().unwrap();
        id.copy_from_slice(&self.path.gateway.tunnel.0.get().to_be_bytes());
        let body: &mut [u8; 1024] = body.try_into().unwrap();
        let candidate = tunnel::pack_with_id(&[fragment], body, |b| env.fill(b))?;
        let message_id = match NonZeroU32::new(candidate) {
            Some(id) => id,
            None => random(env, |_| true)?,
        };
        for layer in &self.path.layers {
            layer.decrypt(body)?
        }
        Message::finish(
            Header::Short,
            MessageType::TunnelData,
            message_id.get(),
            wall(env)?.checked_add(60_000).ok_or(Error::Clock)?,
            &mut wire,
            SIZE,
        )
        .map_err(|_| Error::Message)?;
        link.enqueue(env, wire)?;
        let used = match fragment {
            Fragment::First { data, .. } | Fragment::Follow { data, .. } => data.len(),
        };
        self.wire = &self.wire[used..];
        self.number += 1;
        Ok(())
    }
}
