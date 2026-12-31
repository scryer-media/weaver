// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::garlic::Lookup;
use super::{Error, LeaseSet, MAX_BYTES, Reader, TYPE};
use crate::i2np::{Header, Message, MessageType};
use crate::{DestHash, RouterHash};
use zeroize::{Zeroize, Zeroizing};

const STORE_LIMIT: usize = 16 + 73 + MAX_BYTES;
const MAX_EXCLUDED: usize = 512;
pub(super) const LOOKUP_LIMIT: usize = 16 + 112 + MAX_EXCLUDED * 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reply {
    pub token: u32,
    pub gateway: RouterHash,
    pub tunnel: u32,
}

/// A publication requests confirmation through an inbound tunnel. A record
/// delivered directly to a peer as a clove carries no reply instructions.
pub fn store(
    wire: &[u8],
    reply: Option<Reply>,
    id: u32,
    expiration_ms: u64,
) -> Result<Vec<u8>, Error> {
    let record = LeaseSet::parse(wire)?;
    let mut body = Vec::with_capacity(wire.len() + if reply.is_some() { 73 } else { 37 });
    body.extend_from_slice(record.hash().as_bytes());
    body.push(TYPE);
    if let Some(reply) = reply {
        if record.unpublished {
            return Err(Error::Unpublished);
        }
        if reply.token == 0 || reply.tunnel == 0 {
            return Err(Error::Reply);
        }
        body.extend_from_slice(&reply.token.to_be_bytes());
        body.extend_from_slice(&reply.tunnel.to_be_bytes());
        body.extend_from_slice(reply.gateway.as_bytes());
    } else {
        body.extend_from_slice(&[0; 4]);
    }
    body.extend_from_slice(wire);
    Message {
        kind: MessageType::DatabaseStore,
        id,
        expiration_ms,
        payload: &body,
    }
    .encode(Header::Standard, STORE_LIMIT)
    .map_err(|_| Error::Message)
}

/// Bind the store key to the serialized destination before verifying the record.
pub fn decode_store<'a>(msg: &Message<'a>) -> Result<LeaseSet<'a>, Error> {
    if msg.kind != MessageType::DatabaseStore {
        return Err(Error::Message);
    }
    let mut input = Reader(msg.payload);
    let hash = DestHash::new(*input.fixed()?);
    if input.byte()? & 0x0f != TYPE {
        return Err(Error::Message);
    }
    if input.word()? != 0 {
        input.take(36)?;
    }
    let record = LeaseSet::parse(input.0)?;
    if record.hash() != hash {
        return Err(Error::WrongHash);
    }
    Ok(record)
}

pub struct LookupReply {
    pub gateway: RouterHash,
    pub tunnel: u32,
    pub key: [u8; 32],
    pub tag: [u8; 8],
}

impl Drop for LookupReply {
    fn drop(&mut self) {
        self.key.zeroize();
        self.tag.zeroize();
    }
}

/// Standard I2NP message containing the one-time reply secret. Keep the
/// returned plaintext in a zeroizing buffer until it is wrapped for a floodfill.
pub fn lookup(
    target: DestHash,
    reply: LookupReply,
    excluded: &[RouterHash],
    id: u32,
    expiration_ms: u64,
) -> Result<Vec<u8>, Error> {
    if excluded.len() > MAX_EXCLUDED {
        return Err(Error::Size);
    }
    if reply.tunnel == 0 {
        return Err(Error::Reply);
    }
    let mut body = Zeroizing::new(Vec::with_capacity(112 + excluded.len() * 32));
    body.extend_from_slice(target.as_bytes());
    body.extend_from_slice(reply.gateway.as_bytes());
    body.push(Lookup::LeaseSet.flag());
    body.extend_from_slice(&reply.tunnel.to_be_bytes());
    body.extend_from_slice(&(excluded.len() as u16).to_be_bytes());
    for hash in excluded {
        body.extend_from_slice(hash.as_bytes());
    }
    body.extend_from_slice(&reply.key);
    body.push(1);
    body.extend_from_slice(&reply.tag);
    Message {
        kind: MessageType::DatabaseLookup,
        id,
        expiration_ms,
        payload: &body,
    }
    .encode(Header::Standard, LOOKUP_LIMIT)
    .map_err(|_| Error::Message)
}
