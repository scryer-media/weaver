// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SSU2 packet framing. Session state, replay windows, packet number allocation
//! and the path MTU belong to the transport. All received fields except the
//! routing hint are exposed only after data-phase authentication.

mod block;
mod control;
mod probe;

pub use block::{Block, ack_ranges, blocks, encode};
pub use control::{
    PeerTest, PeerTestCode, PeerTestMessage, RelayCode, RelayRequest, RelayResponse,
};
pub use probe::{open_probe, seal_probe};

use crate::cipher::chacha20;
use aws_lc_rs::aead::{Aad, CHACHA20_POLY1305, LessSafeKey, Nonce, UnboundKey};
use flate2::{Compression, write::GzEncoder};
use std::io::Write;
use zeroize::{Zeroize, Zeroizing};

/// Absolute datagram bound, including the protected header and authentication tag.
pub const MAX_PACKET: usize = 1500;
/// Also fits the reassembled SessionConfirmed payload.
pub const MAX_PAYLOAD: usize = 4096;
pub const MAX_BLOCKS: usize = 128;
const DATA: u8 = 6;
const SHORT: usize = 16;
const TAG: usize = 16;
pub(crate) const SAMPLE: usize = 24;
const MAX_DATA: usize = MAX_PACKET - SHORT - TAG;

/// Compress one validated record on a worker. The fixed output budget
/// leaves space for the short I2NP DatabaseStore envelope if necessary.
pub fn gzip_record(record: &[u8]) -> Result<Vec<u8>, Error> {
    if !(1..=crate::ROUTER_INFO_MAX).contains(&record.len()) {
        return Err(Error::Size);
    }
    let capped = Capped {
        out: Vec::new(),
        limit: MAX_PAYLOAD - 48,
    };
    let mut encoder = GzEncoder::new(capped, Compression::fast());
    encoder.write_all(record).map_err(|_| Error::Size)?;
    let mut output = encoder.finish().map_err(|_| Error::Size)?.out;
    output.shrink_to_fit();
    Ok(output)
}

// Grows with what is written, up to `limit`; past it, a write takes what
// fits and then nothing, as a full slice does.
struct Capped {
    out: Vec<u8>,
    limit: usize,
}

impl Write for Capped {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let room = self.limit - self.out.len();
        let taken = &bytes[..bytes.len().min(room)];
        self.out.extend_from_slice(taken);
        Ok(taken.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Error {
    Size,
    Header,
    Crypto,
    Block,
    Order,
    Ack,
    Address,
    Signature,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Header {
    Short,
    Long,
    /// The 32-byte long header plus the Noise ephemeral public key.
    Handshake,
}

impl Header {
    pub const fn size(self) -> usize {
        match self {
            Self::Short => SHORT,
            Self::Long => 32,
            Self::Handshake => 64,
        }
    }
}

pub(super) fn short_header(dest: u64, number: u32, kind: u8, flags: u8) -> [u8; SHORT] {
    let mut out = [0; SHORT];
    out[..8].copy_from_slice(&dest.to_be_bytes());
    out[8..12].copy_from_slice(&number.to_be_bytes());
    out[12] = kind;
    out[13] = flags;
    out
}

/// The caller may select a negotiated hybrid version in byte 13.
pub(super) fn long_header(
    dest: u64,
    number: u32,
    kind: u8,
    network: u8,
    source: u64,
    token: u64,
) -> [u8; 32] {
    let mut out = [0; 32];
    out[..SHORT].copy_from_slice(&short_header(dest, number, kind, 2));
    out[14] = network;
    out[16..24].copy_from_slice(&source.to_be_bytes());
    out[24..].copy_from_slice(&token.to_be_bytes());
    out
}

/// The two samples must be completely outside the protected header. The
/// extension uses a separate stream starting at counter one with a zero IV.
pub fn mask(
    packet: &mut [u8],
    header: Header,
    key1: &[u8; 32],
    key2: &[u8; 32],
) -> Result<(), Error> {
    if !(header.size() + SAMPLE..=MAX_PACKET).contains(&packet.len()) {
        return Err(Error::Size);
    }
    let (prefix, samples) = packet.split_at_mut(packet.len() - SAMPLE);
    chacha20(key1, samples.first_chunk().unwrap(), 1, &mut prefix[..8])
        .map_err(|_| Error::Crypto)?;
    chacha20(
        key2,
        samples.last_chunk().unwrap(),
        1,
        &mut prefix[8..SHORT],
    )
    .map_err(|_| Error::Crypto)?;
    chacha20(key2, &[0; 12], 1, &mut prefix[SHORT..header.size()]).map_err(|_| Error::Crypto)
}

/// An unauthenticated hint for selecting an existing session. Never use it to
/// change a peer address or advance the replay window.
pub fn destination(packet: &[u8], intro: &[u8; 32]) -> Result<u64, Error> {
    if !(SHORT + SAMPLE..=MAX_PACKET).contains(&packet.len()) {
        return Err(Error::Size);
    }
    let mut id = *packet.first_chunk().unwrap();
    let sample = packet[packet.len() - SAMPLE..].first_chunk().unwrap();
    chacha20(intro, sample, 1, &mut id).map_err(|_| Error::Crypto)?;
    Ok(u64::from_be_bytes(id))
}

/// One direction of an established session. Each sealed packet requires a
/// fresh packet number, even when retransmitting earlier message fragments.
pub struct Data {
    intro: Zeroizing<[u8; 32]>,
    header: Zeroizing<[u8; 32]>,
    cipher: LessSafeKey,
}

pub struct Opened<'a> {
    pub dest: u64,
    pub number: u32,
    pub immediate: bool,
    pub payload: &'a [u8],
    pub blocks: Vec<Block<'a>>,
}

fn nonce(number: u32) -> Nonce {
    let mut bytes = [0; 12];
    bytes[4..8].copy_from_slice(&number.to_le_bytes());
    Nonce::assume_unique_for_key(bytes)
}

impl Data {
    pub fn new(intro: &[u8; 32], header: &[u8; 32], payload: &[u8; 32]) -> Result<Self, Error> {
        let key = UnboundKey::new(&CHACHA20_POLY1305, payload).map_err(|_| Error::Crypto)?;
        Ok(Self {
            intro: Zeroizing::new(*intro),
            header: Zeroizing::new(*header),
            cipher: LessSafeKey::new(key),
        })
    }

    pub fn seal(
        &self,
        dest: u64,
        number: u32,
        immediate: bool,
        blocks: &[Block<'_>],
    ) -> Result<Vec<u8>, Error> {
        let len = block::size(blocks, MAX_DATA)?;
        let mut packet = Vec::with_capacity(SHORT + len.max(10) + TAG);
        packet.extend_from_slice(&short_header(dest, number, DATA, u8::from(immediate)));
        block::write(blocks, &mut packet)?;
        self.finish(number, packet, blocks.last())
    }

    pub fn seal_payload(
        &self,
        dest: u64,
        number: u32,
        immediate: bool,
        payload: &[u8],
    ) -> Result<Vec<u8>, Error> {
        if payload.len() > MAX_DATA {
            return Err(Error::Size);
        }
        let parsed = blocks(payload)?;
        let mut packet = Vec::with_capacity(SHORT + payload.len().max(10) + TAG);
        packet.extend_from_slice(&short_header(dest, number, DATA, u8::from(immediate)));
        packet.extend_from_slice(payload);
        self.finish(number, packet, parsed.last())
    }

    fn finish(
        &self,
        number: u32,
        mut packet: Vec<u8>,
        last: Option<&Block<'_>>,
    ) -> Result<Vec<u8>, Error> {
        // The two 12-byte header samples include the 16-byte AEAD tag.
        // Extend existing padding rather than appending a second padding block.
        if packet.len() < SHORT + 8 {
            let missing = SHORT + 8 - packet.len();
            if let Some(Block::Padding(data)) = last {
                let offset = packet.len() - data.len() - 2;
                packet[offset..offset + 2]
                    .copy_from_slice(&((data.len() + missing) as u16).to_be_bytes());
                packet.resize(SHORT + 8, 0);
            } else {
                let extra = missing.saturating_sub(3);
                packet.extend_from_slice(&[254, 0, extra as u8]);
                packet.resize(packet.len() + extra, 0);
            }
        }
        self.protect(number, packet, Header::Short)
    }

    fn protect(&self, number: u32, mut packet: Vec<u8>, form: Header) -> Result<Vec<u8>, Error> {
        let (header, payload) = packet.split_at_mut(form.size());
        let tag = self
            .cipher
            .seal_in_place_separate_tag(nonce(number), Aad::from(&*header), payload)
            .map_err(|_| Error::Crypto)?;
        packet.extend_from_slice(tag.as_ref());
        mask(&mut packet, form, &self.intro, &self.header)?;
        Ok(packet)
    }

    /// Consumes the wire image in place. The caller must check the returned
    /// destination and replay state before processing any authenticated block.
    pub fn open<'a>(&self, packet: &'a mut [u8]) -> Result<Opened<'a>, Error> {
        mask(packet, Header::Short, &self.intro, &self.header)?;
        let (header, body) = packet.split_at_mut(SHORT);
        if header[12] != DATA {
            return Err(Error::Header);
        }
        self.open_body(header, body)
    }

    fn open_body<'a>(&self, header: &[u8], body: &'a mut [u8]) -> Result<Opened<'a>, Error> {
        let number = u32::from_be_bytes(header[8..12].try_into().unwrap());
        let len = body.len() - TAG;
        if self
            .cipher
            .open_in_place(nonce(number), Aad::from(header), body)
            .is_err()
        {
            body.zeroize();
            return Err(Error::Crypto);
        }
        let payload = &body[..len];
        Ok(Opened {
            dest: u64::from_be_bytes(*header.first_chunk().unwrap()),
            number,
            immediate: header.len() == SHORT && header[13] & 1 != 0,
            payload,
            blocks: blocks(payload)?,
        })
    }
}

#[cfg(test)]
mod tests;
