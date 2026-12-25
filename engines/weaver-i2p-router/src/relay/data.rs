// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Transit tunnel traffic only. Admission, authenticated previous-hop
//! checks, generation and lifetime checks precede this layer. The caller
//! queues the resulting short-header messages exclusively as relay traffic.

mod fragments;
pub(crate) mod replay;
#[cfg(test)]
mod tests;

use crate::{
    Env, RouterHash,
    budget::{Budget, Charge, Class},
    tcp,
};
use bytes::Bytes;
use std::time::Instant;
use weaver_i2p_proto::{
    build::{self, participate::Role},
    i2np::{self, Header, Message, MessageType},
    tunnel::{self, Delivery, FOLLOW_HEADER, Fragment, MAX_FRAGMENTS_BYTES},
};

const MAX_STANDARD: usize = MAX_FRAGMENTS_BYTES - 7 + 63 * (MAX_FRAGMENTS_BYTES - FOLLOW_HEADER);
const MAX_LIFETIME_MS: u64 = 180_000;
const ZERO: RouterHash = RouterHash::new([0; 32]);

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("replayed transit traffic")]
    Replay,
    #[error("invalid transit delivery")]
    Delivery,
    #[error("invalid transit message")]
    Message,
    #[error("expired transit message")]
    Expired,
    #[error("invalid transit fragment")]
    Fragment,
    #[error("transit buffer full")]
    Full,
    #[error("random source unavailable")]
    Random,
    #[error(transparent)]
    Codec(#[from] tunnel::Error),
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
}

type Result<T> = std::result::Result<T, Error>;

pub(super) struct Hop {
    pub(super) receive_id: u32,
    pub(super) role: Role,
    pub(super) next: RouterHash,
    pub(super) send_id: u32,
    layer: tunnel::Layer,
}

impl Hop {
    pub(super) fn new(
        receive_id: u32,
        role: Role,
        next: RouterHash,
        send_id: u32,
        layer: build::Layer,
    ) -> Result<Self> {
        if receive_id == 0 || (!matches!(role, Role::Endpoint) && (send_id == 0 || next == ZERO)) {
            return Err(Error::Delivery);
        }
        Ok(Self {
            receive_id,
            role,
            next,
            send_id,
            layer: tunnel::Layer::new(&layer.layer_key, &layer.iv_key)?,
        })
    }
}

pub(super) struct Forward {
    pub(super) to: RouterHash,
    pub(super) wire: Bytes,
}

struct Owned {
    bytes: Vec<u8>,
    _permit: Charge,
}

impl AsRef<[u8]> for Owned {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Forward {
    fn encode(budget: &Budget, to: RouterHash, message: Message<'_>) -> Result<Self> {
        let size = Header::Short.size() + message.payload.len();
        // Covers the backing storage, Bytes owner and batch entry, including
        // spare capacity in the bounded vector returned to the relay queue.
        let permit = budget.charge(Class::Relay, size + 256)?;
        let bytes = message
            .encode(Header::Short, size)
            .map_err(|_| Error::Message)?;
        Ok(Self {
            to,
            wire: Bytes::from_owner(Owned {
                bytes,
                _permit: permit,
            }),
        })
    }
}

pub(super) struct Data {
    budget: Budget,
    local: RouterHash,
    fragments: fragments::Table,
    replay: replay::Filter,
}

impl Data {
    pub(super) fn new(
        budget: Budget,
        local: RouterHash,
        bytes_per_second: Option<u64>,
    ) -> Result<Self> {
        Ok(Self {
            fragments: fragments::Table::default(),
            replay: replay::Filter::new(&budget, bytes_per_second)?,
            budget,
            local,
        })
    }

    /// Takes the share the relay now serves. The replay filter admits at
    /// its rate from here on.
    pub(super) fn apply(&mut self, now: Instant, bytes_per_second: Option<u64>) {
        self.replay.apply(now, bytes_per_second);
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        [self.fragments.next_deadline(), self.replay.next_release()]
            .into_iter()
            .flatten()
            .min()
    }

    pub(super) fn expire(&mut self, now: Instant) -> usize {
        self.replay.release(now);
        self.fragments.expire(now)
    }

    pub(super) fn remove(&mut self, receive_id: u32) -> usize {
        self.fragments.remove(receive_id)
    }

    pub(super) fn take_evictions(&mut self) -> u64 {
        std::mem::take(&mut self.fragments.evictions)
    }

    pub(super) fn process_limited(
        &mut self,
        env: &mut impl Env,
        hop: &Hop,
        message: &Message<'_>,
        limit: &mut super::Bucket,
    ) -> Result<Vec<Forward>> {
        let ms = tcp::wall(env).map_err(|_| Error::Expired)?;
        fresh(message, ms)?;
        let (id, rest) = message
            .payload
            .split_first_chunk::<4>()
            .ok_or(Error::Message)?;
        if u32::from_be_bytes(*id) != hop.receive_id
            || (!matches!(hop.role, Role::Endpoint) && hop.next == self.local)
        {
            return Err(Error::Delivery);
        }
        match (&hop.role, message.kind) {
            (Role::Gateway, MessageType::TunnelGateway) => {
                let (len, wire) = rest.split_first_chunk::<2>().ok_or(Error::Message)?;
                if usize::from(u16::from_be_bytes(*len)) != wire.len() {
                    return Err(Error::Message);
                }
                self.gateway(env, hop, wire, ms, limit)
            }
            (Role::Participant | Role::Endpoint, MessageType::TunnelData) => {
                let mut body: [u8; 1024] = rest.try_into().map_err(|_| Error::Message)?;
                self.replay.packet(env, &body)?;
                // The creator applied the inverse transform. Even at the
                // outbound endpoint the forward hop operation is encryption.
                hop.layer.encrypt(&mut body)?;
                if matches!(hop.role, Role::Endpoint) {
                    self.endpoint(env, hop.receive_id, &body, ms)
                } else {
                    Ok(vec![self.forward_data(env, hop, &body, ms)?])
                }
            }
            // Each role takes one tunnel message type; any other is misdelivered.
            (Role::Gateway | Role::Participant | Role::Endpoint, _) => Err(Error::Delivery),
        }
    }

    fn forward_data(
        &self,
        env: &mut impl Env,
        hop: &Hop,
        body: &[u8; 1024],
        ms: u64,
    ) -> Result<Forward> {
        let mut payload = [0; 1028];
        payload[..4].copy_from_slice(&hop.send_id.to_be_bytes());
        payload[4..].copy_from_slice(body);
        Forward::encode(
            &self.budget,
            hop.next,
            outer(env, MessageType::TunnelData, ms, &payload)?,
        )
    }

    fn gateway(
        &mut self,
        env: &mut impl Env,
        hop: &Hop,
        wire: &[u8],
        ms: u64,
        limit: &mut super::Bucket,
    ) -> Result<Vec<Forward>> {
        let id = standard(wire, ms)?.id;
        let delivery = Delivery::Local;
        let split = wire.len() > MAX_FRAGMENTS_BYTES - delivery.header_len(false);
        let (head, rest) = wire.split_at(
            wire.len()
                .min(MAX_FRAGMENTS_BYTES - delivery.header_len(split)),
        );
        let pieces = rest.chunks(MAX_FRAGMENTS_BYTES - FOLLOW_HEADER);
        let count = pieces.len();
        if !limit.admit_gateway(env.now(), 1 + count) {
            return Err(Error::Full);
        }
        self.replay.message(env, hop.receive_id, wire)?;
        let first = Fragment::First {
            delivery,
            id: split.then_some(id),
            data: head,
        };
        let tails = pieces.enumerate().map(|(i, data)| Fragment::Follow {
            id,
            number: (i + 1) as u8,
            last: i + 1 == count,
            data,
        });
        let mut result = Vec::with_capacity(1 + count);
        for fragment in std::iter::once(first).chain(tails) {
            let mut body = [0; 1024];
            tunnel::pack(&[fragment], &mut body, |b| env.fill(b))?;
            hop.layer.encrypt(&mut body)?;
            result.push(self.forward_data(env, hop, &body, ms)?);
        }
        Ok(result)
    }

    fn endpoint(
        &mut self,
        env: &mut impl Env,
        receive_id: u32,
        body: &[u8; 1024],
        ms: u64,
    ) -> Result<Vec<Forward>> {
        let mut result = Vec::new();
        for fragment in tunnel::parse(body)? {
            if let Fragment::First { delivery, .. } = fragment {
                let refused = match delivery {
                    Delivery::Router(hash) => hash == ZERO,
                    Delivery::Local => false,
                    Delivery::Tunnel { gateway, id } => {
                        gateway == ZERO || (gateway == self.local && id == receive_id)
                    }
                };
                if refused {
                    return Err(Error::Delivery);
                }
            }
            let joined;
            let (delivery, wire) = match fragment {
                Fragment::First {
                    delivery,
                    id: None,
                    data,
                } => (delivery, data),
                Fragment::First { id: Some(_), .. } | Fragment::Follow { .. } => {
                    let Some(complete) =
                        self.fragments
                            .accept(&self.budget, receive_id, env.now(), fragment)?
                    else {
                        continue;
                    };
                    joined = complete;
                    (joined.0, joined.1.as_ref())
                }
            };
            let message = standard(wire, ms)?;
            // An outbound endpoint can itself be selected as the next
            // inbound gateway. Only the build dispatcher may consume this.
            if (matches!(delivery, Delivery::Local) || delivery == Delivery::Router(self.local))
                && !matches!(
                    message.kind,
                    MessageType::ShortTunnelBuild
                        | MessageType::VariableTunnelBuild
                        | MessageType::TunnelBuild
                        | MessageType::Garlic
                )
            {
                return Err(Error::Delivery);
            }
            self.replay.message(env, receive_id, wire)?;
            result.push(match delivery {
                Delivery::Router(to) => Forward::encode(&self.budget, to, message)?,
                Delivery::Tunnel { gateway, id } => {
                    // A local gateway is handed back to the relay table once.
                    // The inner message cannot start another tunnel dispatch.
                    let size = 6 + wire.len();
                    let _permit = self.budget.charge(Class::Relay, size)?;
                    let mut payload = Vec::with_capacity(size);
                    payload.extend_from_slice(&id.to_be_bytes());
                    payload.extend_from_slice(&(wire.len() as u16).to_be_bytes());
                    payload.extend_from_slice(wire);
                    Forward::encode(
                        &self.budget,
                        gateway,
                        outer(env, MessageType::TunnelGateway, ms, &payload)?,
                    )?
                }
                Delivery::Local => Forward::encode(&self.budget, self.local, message)?,
            });
        }
        Ok(result)
    }
}

fn standard<'a>(wire: &'a [u8], ms: u64) -> Result<Message<'a>> {
    let message =
        Message::parse(Header::Standard, wire, MAX_STANDARD).map_err(|_| Error::Message)?;
    fresh(&message, ms)?;
    if matches!(
        message.kind,
        MessageType::TunnelGateway | MessageType::TunnelData
    ) {
        return Err(Error::Delivery);
    }
    Ok(message)
}

fn fresh(message: &Message<'_>, ms: u64) -> Result<()> {
    if i2np::expired(message.expiration_ms, ms)
        || message.expiration_ms.saturating_sub(ms) > MAX_LIFETIME_MS
    {
        return Err(Error::Expired);
    }
    Ok(())
}

fn outer<'a>(
    env: &mut impl Env,
    kind: MessageType,
    ms: u64,
    payload: &'a [u8],
) -> Result<Message<'a>> {
    let mut id = [0; 4];
    env.fill(&mut id);
    Ok(Message {
        kind,
        id: u32::from_be_bytes(id).max(1),
        expiration_ms: ms.checked_add(60_000).ok_or(Error::Expired)?,
        payload,
    })
}
