// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use tunnel::{FOLLOW_HEADER, Fragment, MAX_FRAGMENTS_BYTES};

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
        let first = MAX_FRAGMENTS_BYTES - delivery.header_len(true);
        if wire.len() > first + 63 * (MAX_FRAGMENTS_BYTES - FOLLOW_HEADER) {
            return Err(Error::TooLong);
        }
        if msg.id == 0 && wire.len() > MAX_FRAGMENTS_BYTES - delivery.header_len(false) {
            return Err(Error::Message);
        }
        Ok(Packets {
            pool: self,
            path,
            wire,
            delivery,
            id: msg.id,
            number: 0,
        })
    }

    /// Data from the authenticated final hop. Only local delivery survives.
    /// The owner and inbound tunnel travel with the message to its consumer.
    pub fn receive(
        &mut self,
        env: &impl Env,
        link: &impl Transport,
        packet: &mut [u8; 1028],
        mut deliver: impl FnMut(Owner, TunnelId, Message<'_>),
    ) -> Result<()> {
        if link.generation() != self.generation {
            return Err(Error::Scope);
        }
        let (id, body) = packet.split_first_chunk_mut::<4>().unwrap();
        let id = TunnelId(NonZeroU32::new(u32::from_be_bytes(*id)).ok_or(Error::Unknown)?);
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
        for layer in &path.layers {
            layer.decrypt(body)?
        }
        for fragment in tunnel::parse(body)? {
            let mut valid = true;
            self.fragments.accept(
                &self.budget,
                id,
                now,
                fragment,
                &mut |wire| match Message::parse(Header::Standard, wire, 65535) {
                    Ok(msg) if !weaver_i2p_proto::i2np::expired(msg.expiration_ms, ms) => {
                        deliver(path.owner, id, msg)
                    }
                    _ => valid = false,
                },
            )?;
            if !valid {
                return Err(Error::Message);
            }
        }
        Ok(())
    }
}

impl Packets<'_> {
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
        let mut packet = [0u8; 1028];
        let (id, body) = packet.split_first_chunk_mut::<4>().unwrap();
        id.copy_from_slice(&self.path.gateway.tunnel.0.get().to_be_bytes());
        let body: &mut [u8; 1024] = body.try_into().unwrap();
        tunnel::pack(&[fragment], body, |b| env.fill(b))?;
        for layer in &self.path.layers {
            layer.decrypt(body)?
        }
        let message = Message {
            kind: MessageType::TunnelData,
            id: random(env, |_| true)?.get(),
            expiration_ms: wall(env)?.checked_add(60_000).ok_or(Error::Clock)?,
            payload: &packet,
        };
        let _charge = self.pool.budget.charge(Class::Links, 1037)?;
        let wire = message
            .encode(Header::Short, 1037)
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
