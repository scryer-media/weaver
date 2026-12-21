// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! ECIES record families share Noise N. The 528-byte record carries
//! explicit layer keys and uses a separate AES key to mask other slots.

use super::{
    Error, Garlic, Layer, MAX, Message, MessageType, Pending, SymmetricState, WIDTH, derive,
};
use crate::build::{Key, key, mask, nonce};
use crate::cipher::Aes256;
use crate::noise::{ChaChaPoly, hkdf_sha256};
use zeroize::Zeroizing;

pub(super) const LONG: usize = 528;

#[derive(Clone, Copy)]
pub(super) enum Layout {
    Short,
    Variable,
    Fixed,
}

impl Layout {
    pub(super) fn parse<'a>(message: &Message<'a>) -> Result<(Self, &'a [u8]), Error> {
        let layout = match message.kind {
            MessageType::ShortTunnelBuild => Self::Short,
            MessageType::VariableTunnelBuild => Self::Variable,
            MessageType::TunnelBuild => Self::Fixed,
            _ => return Err(Error::InvalidPath),
        };
        let (count, records) = if matches!(layout, Self::Fixed) {
            (MAX, message.payload)
        } else {
            let (count, records) = message.payload.split_first().ok_or(Error::InvalidPath)?;
            (usize::from(*count), records)
        };
        if !(1..=MAX).contains(&count) || records.len() != count * layout.width() {
            return Err(Error::InvalidPath);
        }
        Ok((layout, records))
    }

    pub(super) fn width(self) -> usize {
        match self {
            Self::Short => WIDTH,
            Self::Variable | Self::Fixed => LONG,
        }
    }

    pub(super) fn keys(
        self,
        state: &SymmetricState,
        slot: u8,
        endpoint: bool,
        explicit: &[u8],
    ) -> Result<(Pending, Onion), Error> {
        if matches!(self, Self::Short) {
            let (pending, garlic) = derive(state, slot, endpoint)?;
            return Ok((pending, Onion::Short(garlic)));
        }
        let keys: &[u8; 112] = explicit.try_into().map_err(|_| Error::InvalidPath)?;
        let aes = Mask {
            key: key(&keys[64..96]),
            iv: Zeroizing::new(*keys.last_chunk().ok_or(Error::InvalidPath)?),
        };
        if *aes.key == [0; 32] {
            return Err(Error::InvalidPath);
        }
        let pending = Pending {
            slot,
            // The long record uses CK directly with nonce zero.
            reply_key: key(state.ratchet_root()),
            ad: *state.handshake_hash(),
            layer: Layer {
                layer_key: key(&keys[..32]),
                iv_key: key(&keys[32..64]),
            },
        };
        Ok((
            pending,
            if matches!(self, Self::Fixed) {
                Onion::Fixed(aes)
            } else {
                Onion::Variable(aes)
            },
        ))
    }
}

pub(super) struct Mask {
    key: Key,
    iv: Zeroizing<[u8; 16]>,
}

pub(super) enum Onion {
    Short(Option<Garlic>),
    Variable(Mask),
    Fixed(Mask),
}

impl Onion {
    pub(super) fn width(&self) -> usize {
        match self {
            Self::Short(_) => WIDTH,
            Self::Variable(_) | Self::Fixed(_) => LONG,
        }
    }

    pub(super) fn route(&self, endpoint: bool) -> MessageType {
        match (self, endpoint) {
            (Self::Short(_), false) => MessageType::ShortTunnelBuild,
            (Self::Short(_), true) => MessageType::OutboundTunnelBuildReply,
            (Self::Variable(_), false) => MessageType::VariableTunnelBuild,
            (Self::Variable(_), true) => MessageType::VariableTunnelBuildReply,
            (Self::Fixed(_), false) => MessageType::TunnelBuild,
            (Self::Fixed(_), true) => MessageType::TunnelBuildReply,
        }
    }

    pub(super) fn seal(
        &self,
        hop: &Pending,
        payload: &mut [u8],
        reply: &mut Vec<u8>,
        padding: &[u8; 199],
        accepted: bool,
    ) -> Result<(), Error> {
        let remaining = self.width() - 17 - reply.len();
        let iv = match self {
            Self::Short(_) => {
                reply.extend_from_slice(&padding[..remaining]);
                nonce(hop.slot)
            }
            Self::Variable(_) | Self::Fixed(_) => {
                // Expand the caller's fresh randomness to the larger reply
                // size without repeating any part of the short padding.
                let bytes = hkdf_sha256::<509>(&hop.ad, padding, b"ECIES build reply padding")?;
                reply.extend_from_slice(&bytes[..remaining]);
                [0; 12]
            }
        };
        reply.push(if accepted { 0 } else { 30 });
        ChaChaPoly::new(&hop.reply_key)?.seal(iv, &hop.ad, reply)?;
        let aes = match self {
            Self::Short(_) => None,
            Self::Variable(m) | Self::Fixed(m) => Some((Aes256::cbc(&m.key)?, &*m.iv)),
        };
        let start = usize::from(!matches!(self, Self::Fixed(_)));
        for (i, record) in payload[start..].chunks_exact_mut(self.width()).enumerate() {
            if i == usize::from(hop.slot) {
                record.copy_from_slice(reply);
            } else if let Some((key, iv)) = &aes {
                // Each neighboring record starts CBC with the original IV.
                key.encrypt(Some(**iv), record)?;
            } else {
                mask(record, i as u8, std::slice::from_ref(hop))?;
            }
        }
        Ok(())
    }
}
