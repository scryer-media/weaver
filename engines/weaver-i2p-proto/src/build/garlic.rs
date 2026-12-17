// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Single-clove garlic messages for the two build directions only. These
//! neither establish a ratchet nor grant remote garlic delivery instructions.

use super::{Error, Garlic, MAX, WIDTH, encrypt};
use crate::i2np::{Header, Message, MessageType};
use crate::noise::ChaChaPoly;
use zeroize::Zeroizing;

const SHORT_MAX: usize = Header::Short.size() + 1 + MAX * WIDTH;
// The largest unpadded reply uses 1786 bytes. Leave room for over 2 KiB
// of padding without accepting a whole arbitrary-size garlic payload.
const GARLIC_MAX: usize = 4096;

/// Encrypt a type 25 request for the inbound gateway before sending via an
/// existing outbound tunnel. Returns a type 11 payload, including its length.
/// Use an independent fresh ephemeral secret and erase it after this call.
pub fn wrap_inbound(
    message: &Message<'_>,
    gateway_key: &[u8; 32],
    ephemeral: &[u8; 32],
    now_secs: u64,
) -> Result<Vec<u8>, Error> {
    if message.kind != MessageType::ShortTunnelBuild {
        return Err(Error::InvalidPath);
    }
    if crate::i2np::expired(message.expiration_ms, now_secs.saturating_mul(1000)) {
        return Err(Error::Expired);
    }
    let date = u32::try_from(now_secs).map_err(|_| Error::InvalidPath)?;
    let short = message
        .encode(Header::Short, SHORT_MAX)
        .map_err(|_| Error::InvalidPath)?;
    let mut body = Zeroizing::new(Vec::with_capacity(11 + short.len() + 16));
    body.extend_from_slice(&[0, 0, 4]);
    body.extend_from_slice(&date.to_be_bytes());
    body.push(11);
    body.extend_from_slice(&((1 + short.len()) as u16).to_be_bytes());
    body.push(0); // local delivery
    body.extend_from_slice(&short);
    let (public, _) = encrypt(gateway_key, ephemeral, &mut body)?;
    let mut payload = Vec::with_capacity(36 + body.len());
    payload.extend_from_slice(&((32 + body.len()) as u32).to_be_bytes());
    payload.extend_from_slice(&public);
    payload.extend_from_slice(&body);
    Ok(payload)
}

impl Garlic {
    pub(super) fn open(&self, wire: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
        if !(28..=GARLIC_MAX).contains(&wire.len()) {
            return Err(Error::InvalidReply);
        }
        if wire[..4] != ((wire.len() - 4) as u32).to_be_bytes() || wire[4..12] != *self.tag {
            return Err(Error::InvalidReply);
        }
        let mut data = Zeroizing::new(wire[12..].to_vec());
        ChaChaPoly::new(&self.key)?.open([0; 12], &self.tag[..], &mut data)?;
        Ok(data)
    }
}

/// Permit an optional DateTime, one local I2NP clove, then optional padding.
/// Request identity and both I2NP expirations are checked by the caller.
pub(super) fn clove(data: &[u8]) -> Result<Message<'_>, Error> {
    let (_, message) =
        crate::ratchet::payload::single_local(data).map_err(|_| Error::InvalidReply)?;
    if message.payload.len() > SHORT_MAX - Header::Short.size() {
        return Err(Error::InvalidReply);
    }
    Ok(message)
}
