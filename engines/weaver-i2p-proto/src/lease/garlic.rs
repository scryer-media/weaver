// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One-way floodfill encryption and one-time lookup replies. These messages
//! never establish reusable sessions or accept forwarding instructions.

use super::{Error, Reader, SKEW, database, decode_store};
use crate::i2np::{Header, Message, MessageType};
use crate::noise::{ChaChaPoly, CryptoError, SymmetricState, X25519};
use zeroize::Zeroizing;

const NOISE_N: &[u8] = b"Noise_N_25519_ChaChaPoly_SHA256";
const DATETIME: u8 = 0;
const CLOVE: u8 = 11;
const PADDING: u8 = 254;
const MAX_PADDING: usize = 255;
// Accommodate even a full search reply (255 hashes) plus framing and padding.
const REPLY_LIMIT: usize = 9 * 1024;

/// The lookups that may be sealed to a floodfill. Each asks for its
/// answer through a tunnel, encrypted under one ECIES key and tag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup {
    LeaseSet,
    RouterInfo,
}

impl Lookup {
    // Tunnel delivery (0x01), the record type, and an ECIES reply (0x10).
    pub const fn flag(self) -> u8 {
        match self {
            Self::LeaseSet => 0x15,
            Self::RouterInfo => 0x19,
        }
    }

    fn of(flag: u8) -> Option<Self> {
        [Self::LeaseSet, Self::RouterInfo]
            .into_iter()
            .find(|kind| kind.flag() == flag)
    }
}

impl From<CryptoError> for Error {
    fn from(_: CryptoError) -> Self {
        Self::Crypto
    }
}

/// Seal a standard lookup or publication to the floodfill's router key.
/// Use a fresh ephemeral secret for every call, including retransmissions.
pub fn wrap(
    inner: &[u8],
    router_key: &[u8; 32],
    ephemeral: &[u8; 32],
    now: u32,
    id: u32,
    expiration_ms: u64,
    padding: &[u8],
) -> Result<Vec<u8>, Error> {
    if padding.len() > MAX_PADDING {
        return Err(Error::Size);
    }
    let limit = database::LOOKUP_LIMIT;
    let message = Message::parse(Header::Standard, inner, limit).map_err(|_| Error::Message)?;
    match message.kind {
        MessageType::DatabaseStore => {
            if decode_store(&message)?.unpublished {
                return Err(Error::Unpublished);
            }
        }
        MessageType::DatabaseLookup
            if message
                .payload
                .get(64)
                .copied()
                .and_then(Lookup::of)
                .is_some() => {}
        _ => return Err(Error::Message),
    }
    let short = Zeroizing::new(
        message
            .encode(Header::Short, limit)
            .map_err(|_| Error::Message)?,
    );
    let mut blocks = Zeroizing::new(Vec::with_capacity(
        7 + 4 + short.len() + 3 + padding.len() + 16,
    ));
    blocks.extend_from_slice(&[DATETIME, 0, 4]);
    blocks.extend_from_slice(&now.to_be_bytes());
    blocks.push(CLOVE);
    blocks.extend_from_slice(&((short.len() + 1) as u16).to_be_bytes());
    blocks.push(0); // Deliver locally at the floodfill.
    blocks.extend_from_slice(&short);
    blocks.extend_from_slice(&[PADDING, 0, padding.len() as u8]);
    blocks.extend_from_slice(padding);

    let sender = X25519::new(ephemeral)?;
    let public = sender.public_key()?;
    let mut state = SymmetricState::new(NOISE_N);
    state.mix_hash(router_key);
    state.mix_hash(&public);
    state.mix_key(&sender.agree(router_key)?[..])?;
    state.encrypt_and_hash(&mut blocks)?;

    let mut body = Vec::with_capacity(4 + 32 + blocks.len());
    body.extend_from_slice(&((32 + blocks.len()) as u32).to_be_bytes());
    body.extend_from_slice(&public);
    body.extend_from_slice(&blocks);
    Message {
        kind: MessageType::Garlic,
        id,
        expiration_ms,
        payload: &body,
    }
    .encode(Header::Standard, limit + MAX_PADDING + 128)
    .map_err(|_| Error::Message)
}

/// Authenticate a single locally delivered reply using a pending lookup's
/// one-time key and tag. Consume the pair after success. The caller still
/// matches the search key and verifies any returned record's signature.
pub fn open_reply(
    msg: &Message<'_>,
    key: &[u8; 32],
    tag: &[u8; 8],
    now: u32,
) -> Result<Vec<u8>, Error> {
    if msg.kind != MessageType::Garlic || msg.payload.len() > REPLY_LIMIT {
        return Err(Error::Message);
    }
    let now_ms = u64::from(now) * 1000;
    if crate::i2np::expired(msg.expiration_ms, now_ms) {
        return Err(Error::Expired);
    }
    let mut input = Reader(msg.payload);
    if input.integer()? as usize != input.0.len() || input.array::<8>()? != tag {
        return Err(Error::Reply);
    }
    let mut blocks = Zeroizing::new(input.0.to_vec());
    ChaChaPoly::new(key)?.open([0; 12], tag, &mut blocks)?;

    let (date, clove) = crate::ratchet::payload::single_local(&blocks).map_err(|_| Error::Reply)?;
    if date.is_some_and(|sent| sent.abs_diff(now) > SKEW) {
        return Err(Error::Time);
    }
    if !matches!(
        clove.kind,
        MessageType::DatabaseStore | MessageType::DatabaseSearchReply | MessageType::DeliveryStatus
    ) {
        return Err(Error::Reply);
    }
    if crate::i2np::expired(clove.expiration_ms, now_ms) {
        return Err(Error::Expired);
    }
    clove
        .encode(Header::Standard, REPLY_LIMIT)
        .map_err(|_| Error::Message)
}
