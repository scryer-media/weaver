// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One hop of an ECIES tunnel build. The caller checks the previous hop,
//! reserves replay and transit capacity, and forwards the result. Both
//! accepting and refusing consume the request and hide our slot.

mod options;
mod records;
pub use options::Bandwidth;
use records::{Layout, Onion};

use super::{
    ChaChaPoly, Error, Garlic, Layer, MAX, Message, MessageType, NOISE_N, Pending, RouterHash,
    SymmetricState, WIDTH, X25519, derive,
};
use crate::i2np::Header;
use crate::ratchet::payload::{Block, decode};
use aws_lc_rs::digest::{SHA256, digest};
use zeroize::Zeroizing;

const MINUTE: u64 = 60_000;
const MAX_WRAPPED: usize = MAX * records::LONG + 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Gateway,
    Participant,
    Endpoint,
}

/// Authenticated routing fields are available before a policy decision.
/// Only a successful acceptance yields the tunnel encryption keys.
pub struct Request {
    role: Role,
    receive_id: u32,
    next_id: u32,
    next: RouterHash,
    reply_id: u32,
    supported: bool,
    bandwidth: Bandwidth,
    deadline: u64,
    pending: Pending,
    onion: Onion,
    payload: Vec<u8>,
}

pub struct Forward {
    pub role: Role,
    pub receive_id: u32,
    pub next: RouterHash,
    pub next_id: u32,
    /// When present, deliver the resulting message via this tunnel on
    /// next. A local reply gateway can take the reply directly.
    pub tunnel: Option<u32>,
    pub layer: Option<Layer>,
    pub kind: MessageType,
    pub id: u32,
    pub payload: Vec<u8>,
}

impl Request {
    /// Accept types 21, 23 or 25 directly or one local build clove in
    /// a Noise N envelope. The latter is only valid for a gateway.
    pub fn open(
        message: &Message<'_>,
        local: RouterHash,
        secret: &X25519,
        now_ms: u64,
    ) -> Result<Self, Error> {
        if message.expiration_ms <= now_ms {
            return Err(Error::Expired);
        }
        if message.kind != MessageType::Garlic {
            return Self::record(message, local, secret, now_ms);
        }
        let wire = message.payload;
        if !(52..=MAX_WRAPPED).contains(&wire.len())
            || wire[..4] != ((wire.len() - 4) as u32).to_be_bytes()
        {
            return Err(Error::InvalidPath);
        }
        let (_, plain) = decrypt(&wire[4..], secret)?;
        let blocks = decode(&plain).map_err(|_| Error::InvalidPath)?;
        let (date, inner) = match blocks.as_slice() {
            [Block::DateTime(date), Block::Clove(inner)]
            | [
                Block::DateTime(date),
                Block::Clove(inner),
                Block::Padding(_),
            ] => (u64::from(*date) * 1000, inner),
            _ => return Err(Error::InvalidPath),
        };
        if date.saturating_sub(now_ms) > 2 * MINUTE || now_ms.saturating_sub(date) > 5 * MINUTE {
            return Err(Error::Expired);
        }
        let mut request = Self::record(inner, local, secret, now_ms)?;
        if request.role != Role::Gateway {
            return Err(Error::InvalidPath);
        }
        request.deadline = request.deadline.min(message.expiration_ms);
        Ok(request)
    }

    fn record(
        message: &Message<'_>,
        local: RouterHash,
        secret: &X25519,
        now_ms: u64,
    ) -> Result<Self, Error> {
        if message.expiration_ms <= now_ms {
            return Err(Error::Expired);
        }
        let (layout, records) = Layout::parse(message)?;
        let mut matches = records
            .chunks_exact(layout.width())
            .enumerate()
            .filter(|(_, record)| record[..16] == local.as_bytes()[..16]);
        let (slot, record) = matches.next().ok_or(Error::InvalidPath)?;
        if matches.next().is_some() {
            return Err(Error::InvalidPath);
        }
        let (state, plain) = decrypt(&record[16..], secret)?;
        let (body, rest) = plain.split_first_chunk::<40>().ok_or(Error::InvalidPath)?;
        let explicit_len = if matches!(layout, Layout::Short) {
            0
        } else {
            112
        };
        let (keys, tail) = rest
            .split_at_checked(explicit_len)
            .ok_or(Error::InvalidPath)?;
        let (fields, options) = tail.split_first_chunk::<16>().ok_or(Error::InvalidPath)?;
        if !matches!(layout, Layout::Short) && fields[3] != 0 {
            return Err(Error::InvalidPath);
        }
        let role = match fields[..3] {
            [0, 0, 0] => Role::Participant,
            [0x80, 0, 0] => Role::Gateway,
            [0x40, 0, 0] => Role::Endpoint,
            _ => return Err(Error::InvalidPath),
        };
        let receive_id = word(body)?;
        let next_id = word(&body[4..])?;
        let next = RouterHash::new(*body[8..].first_chunk().ok_or(Error::InvalidPath)?);
        if receive_id == 0
            || next_id == 0
            || next.as_bytes() == &[0; 32]
            || (role != Role::Endpoint && next == local)
            || word(&fields[8..])? != 600
        {
            return Err(Error::InvalidPath);
        }
        // The encrypted time is in whole minutes. Java permits eight
        // minutes of age and five of positive skew, both inclusive.
        let created = u64::from(word(&fields[4..])?);
        let deadline = message.expiration_ms.min((created + 9) * MINUTE);
        if now_ms >= deadline || created > now_ms / MINUTE + 5 {
            return Err(Error::Expired);
        }
        let bandwidth = Bandwidth::parse(options, role)?;
        let (pending, mut onion) = layout.keys(&state, slot as u8, role == Role::Endpoint, keys)?;
        if next == local && matches!(onion, Onion::Short(_)) {
            onion = Onion::Short(None);
        }
        Ok(Self {
            role,
            receive_id,
            next_id,
            next,
            reply_id: word(&fields[12..])?,
            supported: fields[3] == 0,
            bandwidth,
            deadline,
            pending,
            onion,
            payload: message.payload.to_vec(),
        })
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn receive_id(&self) -> u32 {
        self.receive_id
    }

    pub fn next(&self) -> RouterHash {
        self.next
    }

    pub fn next_id(&self) -> u32 {
        self.next_id
    }

    pub fn reply_id(&self) -> u32 {
        self.reply_id
    }

    pub fn supported(&self) -> bool {
        self.supported
    }

    pub fn bandwidth(&self) -> Bandwidth {
        self.bandwidth
    }

    /// Cache this opaque value for at least 14 minutes across accepted
    /// and refused builds. Neither slot nor I2NP ID affects the key.
    pub fn duplicate_key(&self) -> [u8; 32] {
        let mut key = [0; 32];
        key.copy_from_slice(digest(&SHA256, &self.pending.reply_key[..]).as_ref());
        key
    }

    /// Code 0 requests acceptance, 30 refuses. Supply fresh random padding.
    /// Without a capacity estimate, refuse a required bandwidth minimum.
    pub fn respond(self, code: u8, padding: &[u8; 199], now_ms: u64) -> Result<Forward, Error> {
        self.respond_with_bandwidth(code, padding, now_ms, 0)
    }

    pub fn respond_with_bandwidth(
        mut self,
        code: u8,
        padding: &[u8; 199],
        now_ms: u64,
        available_kbps: u32,
    ) -> Result<Forward, Error> {
        if now_ms >= self.deadline {
            return Err(Error::Expired);
        }
        if !matches!(code, 0 | 30) {
            return Err(Error::InvalidReply);
        }
        let accept =
            code == 0 && self.supported && self.bandwidth.minimum.unwrap_or(0) <= available_kbps;
        let mut reply = Zeroizing::new(Vec::with_capacity(self.onion.width()));
        reply.extend_from_slice(&[0, 0]);
        if accept && let Some(offer) = self.bandwidth.offer(available_kbps).filter(|&v| v > 0) {
            let value = offer.to_string();
            reply[1] = (value.len() + 5) as u8;
            reply.extend_from_slice(&[1, b'b', b'=', value.len() as u8]);
            reply.extend_from_slice(value.as_bytes());
            reply.push(b';');
        }
        self.onion.seal(
            &self.pending,
            &mut self.payload,
            &mut reply,
            padding,
            accept,
        )?;
        let endpoint = self.role == Role::Endpoint;
        let (kind, id, payload) = if let Onion::Short(Some(garlic)) = self.onion {
            let wire = wrap(garlic, self.reply_id, &self.payload, now_ms)?;
            // The outer ID must not expose the protected reply ID.
            let outer = word(digest(&SHA256, padding).as_ref())?;
            (MessageType::Garlic, outer, wire)
        } else {
            (self.onion.route(endpoint), self.reply_id, self.payload)
        };
        Ok(Forward {
            role: self.role,
            receive_id: self.receive_id,
            next: self.next,
            next_id: self.next_id,
            tunnel: endpoint.then_some(self.next_id),
            layer: accept.then_some(self.pending.layer),
            kind,
            id,
            payload,
        })
    }
}

fn word(bytes: &[u8]) -> Result<u32, Error> {
    Ok(u32::from_be_bytes(
        *bytes.first_chunk().ok_or(Error::InvalidPath)?,
    ))
}

fn decrypt(wire: &[u8], secret: &X25519) -> Result<(SymmetricState, Zeroizing<Vec<u8>>), Error> {
    let (public, ciphertext) = wire.split_first_chunk::<32>().ok_or(Error::InvalidPath)?;
    if public[31] & 128 != 0 || public == &[0; 32] || ciphertext.len() < 16 {
        return Err(Error::InvalidPath);
    }
    let recipient = secret.public_key()?;
    if public == &recipient {
        return Err(Error::InvalidPath);
    }
    let mut state = SymmetricState::new(NOISE_N);
    state.mix_hash(&recipient);
    state.mix_hash(public);
    state.mix_key(&secret.agree(public)?[..])?;
    let mut plain = Zeroizing::new(ciphertext.to_vec());
    state.decrypt_and_hash(&mut plain)?;
    Ok((state, plain))
}

fn wrap(garlic: Garlic, id: u32, payload: &[u8], now_ms: u64) -> Result<Vec<u8>, Error> {
    let message = Message {
        kind: MessageType::OutboundTunnelBuildReply,
        id,
        expiration_ms: now_ms.checked_add(60_000).ok_or(Error::Expired)?,
        payload,
    };
    let short = message.encode(Header::Short, Header::Short.size() + 1 + MAX * WIDTH)?;
    let mut data = Zeroizing::new(Vec::with_capacity(short.len() + 20));
    data.push(11);
    data.extend_from_slice(&((short.len() + 1) as u16).to_be_bytes());
    data.push(0);
    data.extend_from_slice(&short);
    ChaChaPoly::new(&garlic.key)?.seal([0; 12], &garlic.tag[..], &mut data)?;
    let mut wire = Vec::with_capacity(12 + data.len());
    wire.extend_from_slice(&((8 + data.len()) as u32).to_be_bytes());
    wire.extend_from_slice(&garlic.tag[..]);
    wire.extend_from_slice(&data);
    Ok(wire)
}

#[cfg(test)]
mod tests;
