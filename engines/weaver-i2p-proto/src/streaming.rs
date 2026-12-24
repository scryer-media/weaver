// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Streaming packets carried in the payload of an I2NP Data message.
//! The two ports occupy gzip's timestamp field and the protocol its OS
//! byte. All other streaming integers are big endian.

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use bytes::Bytes;
use flate2::{Crc, bufread::GzDecoder};
use std::io::Read;

use crate::{
    DestHash,
    record::{Destination, SigningKey},
};

#[cfg(test)]
mod tests;

/// Java's maximum uncompressed packet, including options and payload.
pub const MAX_PACKET: usize = 4096;
pub const MAX_DATA: usize = MAX_PACKET + 128;
pub const MTU: usize = 1812;
const HEADER: usize = 22;
// Gzip header, one stored DEFLATE block header, CRC and original length.
const GZIP_OVERHEAD: usize = 10 + 5 + 8;
/// Gzip's extra flags byte, written as Java and i2pd write it. Readers on
/// all three ignore it.
pub(crate) const GZIP_XFL: u8 = 2;

/// Encoded I2NP Data payload length for an ordinary Streaming segment,
/// including the length prefix. Only the optional delay accompanies data.
pub fn data_size(payload: usize, delay: bool) -> usize {
    payload + HEADER + usize::from(delay) * size_of::<u16>() + GZIP_OVERHEAD + size_of::<u32>()
}

const SYN: u16 = 1;
const CLOSE: u16 = 2;
const RESET: u16 = 4;
const SIGNED: u16 = 8;
const FROM: u16 = 32;
const DELAY: u16 = 64;
const MAX_SIZE: u16 = 128;
const ECHO: u16 = 512;
const NO_ACK: u16 = 1024;
const OFFLINE: u16 = 2048;

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Error {
    Size,
    Gzip,
    Protocol,
    Flags,
    Options,
    Signature,
    Peer,
    Ack,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid streaming packet ({self:?})")
    }
}

impl std::error::Error for Error {}

type Result<T> = std::result::Result<T, Error>;

/// Bound compressed input before allocating and require exactly one member.
/// A fixed output slice plus a one-byte probe checks both expansion and CRC.
pub fn decode(data: &[u8]) -> Result<Frame> {
    if !(4 + 18..=MAX_DATA).contains(&data.len()) || integer(&data[..4]) as usize != data.len() - 4
    {
        return Err(Error::Size);
    }
    if data[13] != 6 {
        return Err(Error::Protocol);
    }
    if data[4..8] != [31, 139, 8, 0] {
        return Err(Error::Gzip);
    }
    let mut reader = GzDecoder::new(&data[4..]);
    let mut out = [0; MAX_PACKET + 1];
    let mut len = 0;
    while len <= MAX_PACKET {
        let n = reader.read(&mut out[len..]).map_err(|_| Error::Gzip)?;
        if n == 0 {
            break;
        }
        len += n;
    }
    if !(HEADER..=MAX_PACKET).contains(&len) || !reader.into_inner().is_empty() {
        return Err(Error::Size);
    }
    Ok(Frame {
        from_port: short(&data[8..10]),
        to_port: short(&data[10..12]),
        wire: out[..len].to_vec(),
    })
}

fn short(bytes: &[u8]) -> u16 {
    u16::from_be_bytes(bytes.try_into().expect("two bytes"))
}

fn integer(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("four bytes"))
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    input.split_off(..n).ok_or(Error::Options)
}

pub struct Frame {
    pub from_port: u16,
    pub to_port: u16,
    wire: Vec<u8>,
}

#[derive(Clone)]
pub struct Verifier {
    owner: DestHash,
    key: Key,
    expires: Option<u64>,
}

#[derive(Clone)]
enum Key {
    Ed([u8; 32]),
    Dsa([u8; 128]),
}

impl Verifier {
    pub fn destination(wire: &[u8]) -> Result<Self> {
        let dest = Destination::parse(wire, MAX_PACKET).map_err(|_| Error::Peer)?;
        let key = match dest.signing_key() {
            SigningKey::Ed25519(key) => Key::Ed(*key),
            SigningKey::Dsa(key) => Key::Dsa(*key),
        };
        Ok(Self {
            owner: dest.hash(),
            key,
            expires: None,
        })
    }

    pub fn hash(&self) -> DestHash {
        self.owner
    }

    fn verify(&self, data: &[u8], signature: &[u8]) -> Result<()> {
        let key = match &self.key {
            Key::Ed(k) => SigningKey::Ed25519(k),
            Key::Dsa(k) => SigningKey::Dsa(k),
        };
        key.verify(data, signature).map_err(|_| Error::Signature)
    }

    fn offline(&mut self, options: &mut &[u8]) -> Result<()> {
        let len = match self.key {
            Key::Ed(_) => 64,
            Key::Dsa(_) => 40,
        };
        let grant = take(options, 38)?;
        if short(&grant[4..6]) != 7 {
            return Err(Error::Options);
        }
        self.verify(grant, take(options, len)?)?;
        self.expires = Some(integer(&grant[..4]).into());
        self.key = Key::Ed(*grant.last_chunk().unwrap());
        Ok(())
    }
}

pub struct Received {
    pub packet: Packet,
    pub signer: Option<Verifier>,
    /// The sender's resend delay byte, in seconds. Receivers ignore it as
    /// a timer, but its value on a SYN names the sender's initial timeout.
    pub resend_delay: u8,
}

impl Frame {
    /// For tentative stream lookup only. Authenticate before acting on IDs.
    pub fn send_id(&self) -> u32 {
        integer(&self.wire[..4])
    }

    pub fn receive_id(&self) -> u32 {
        integer(&self.wire[4..8])
    }

    /// Whether verifying takes the stream's stored key: a signed packet
    /// with no key of its own, a CLOSE or RESET. A header too short to
    /// say needs none; verifying it fails on its own.
    pub fn needs_key(&self) -> bool {
        let Some(&count) = self.wire.get(16) else {
            return false;
        };
        let header = HEADER + 4 * usize::from(count);
        let Some(head) = self.wire.get(..header) else {
            return false;
        };
        let flags = short(&head[header - 4..header - 2]);
        flags & SIGNED != 0 && flags & FROM == 0
    }

    /// Bind to the session peer, the local recipient and, after SYN, the
    /// stream's verified key. Only a fresh, signed SYN may supply a key.
    pub fn verify(
        mut self,
        peer: DestHash,
        local: DestHash,
        known: Option<&Verifier>,
        now_secs: u64,
    ) -> Result<Received> {
        let send_id = self.send_id();
        let receive_id = self.receive_id();
        let wire = &self.wire;
        let seq = integer(&wire[8..12]);
        let ack = integer(&wire[12..16]);
        let count = wire[16] as usize;
        let header = HEADER + 4 * count;
        let head = wire.get(..header).ok_or(Error::Size)?;
        let flags = short(&head[header - 4..header - 2]);
        let resend_delay = head[header - 5];
        let syn = flags & SYN != 0;
        let close = flags & CLOSE != 0;
        let reset = flags & RESET != 0;
        let signed = flags & SIGNED != 0;
        if flags & (0xf000 | ECHO) != 0
            || ((syn || close || reset) && !signed)
            || (syn && (seq != 0 || receive_id == 0 || flags & FROM == 0))
            || (reset && (syn || close))
            || (flags & OFFLINE != 0 && flags & FROM == 0)
            || (flags & FROM != 0 && !signed)
        {
            return Err(Error::Flags);
        }
        let mut nacks = Vec::new();
        if syn {
            if send_id == 0 {
                if count != 0 && &head[17..17 + 4 * count] != local.as_bytes() {
                    return Err(Error::Peer);
                }
            } else if count != 0 {
                return Err(Error::Ack);
            }
        } else {
            for value in head[17..17 + count * 4].as_chunks::<4>().0 {
                let n = integer(value);
                // The ACK may end on a packet it names missing.
                if n > ack || nacks.last().is_some_and(|last| *last >= n) {
                    return Err(Error::Ack);
                }
                nacks.push(n);
            }
        }

        let end = header + usize::from(short(&head[header - 2..]));
        let mut options = wire.get(header..end).ok_or(Error::Options)?;
        let delay = if flags & DELAY != 0 {
            Some(short(take(&mut options, 2)?))
        } else {
            None
        };
        let mut signer = if flags & FROM != 0 {
            let len = 387 + usize::from(short(options.get(385..387).ok_or(Error::Options)?));
            let key = Verifier::destination(take(&mut options, len)?)?;
            if key.owner != peer {
                return Err(Error::Peer);
            }
            Some(key)
        } else {
            None
        };
        let mtu = if flags & MAX_SIZE != 0 {
            let size = short(take(&mut options, 2)?);
            if size == 0 {
                return Err(Error::Options);
            }
            Some(size)
        } else {
            None
        };
        if flags & OFFLINE != 0 {
            signer.as_mut().ok_or(Error::Peer)?.offline(&mut options)?;
        }
        if wire.len() - end > MTU {
            return Err(Error::Size);
        }
        if known.is_some_and(|v| v.owner != peer) {
            return Err(Error::Peer);
        }
        if signed {
            let verifier = signer.as_ref().or(known).ok_or(Error::Peer)?;
            if verifier.expires.is_some_and(|time| time <= now_secs) || options.len() > 64 {
                return Err(Error::Signature);
            }
            let mut signature = [0; 64];
            let len = options.len();
            signature[..len].copy_from_slice(options);
            self.wire[end - len..end].fill(0);
            verifier.verify(&self.wire, &signature[..len])?;
        } else if !options.is_empty() {
            return Err(Error::Options);
        }
        // Sequence 0 without SYN is an ACK, or the signed CLOSE of a peer
        // that sent nothing before it (i2pd's first packet). Never data.
        if seq == 0 && !syn && !reset && end != self.wire.len() {
            return Err(Error::Flags);
        }
        Ok(Received {
            packet: Packet {
                send_id,
                receive_id,
                seq,
                ack: (flags & NO_ACK == 0 && (!syn || send_id != 0)).then_some(ack),
                nacks: Nacks::Listed(nacks),
                delay,
                mtu,
                syn,
                close,
                reset,
                payload: Bytes::copy_from_slice(&self.wire[end..]),
            },
            signer,
            resend_delay,
        })
    }
}

#[derive(Default)]
pub struct Packet {
    pub send_id: u32,
    pub receive_id: u32,
    pub seq: u32,
    pub ack: Option<u32>,
    pub nacks: Nacks,
    pub delay: Option<u16>,
    pub mtu: Option<u16>,
    pub syn: bool,
    pub close: bool,
    pub reset: bool,
    pub payload: Bytes,
}

/// The most sequences a [`Holes`] spans.
pub const HOLE_SPAN: usize = 1536;
const HOLE_WORDS: usize = HOLE_SPAN / 64;

/// The sequences a packet names missing, ascending, at most 255 of them
/// to be encoded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Nacks {
    /// One by one, as a peer's packet lists them.
    Listed(Vec<u32>),
    /// Read from a receive window as the packet is encoded. Boxed, so a
    /// packet that names none carries no room for them.
    Holes(Box<Holes>),
}

impl Default for Nacks {
    fn default() -> Self {
        Self::Listed(Vec::new())
    }
}

impl Nacks {
    pub fn len(&self) -> usize {
        match self {
            Self::Listed(list) => list.len(),
            Self::Holes(holes) => holes.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn iter(&self) -> NackIter<'_> {
        match self {
            Self::Listed(list) => NackIter::Listed(list.iter()),
            Self::Holes(holes) => NackIter::Holes {
                holes,
                word: 0,
                bits: holes.missing(0),
            },
        }
    }
}

/// The missing sequences of a span: `from + i` for each `i < len` whose
/// bit is clear. Bit `i` is bit `i % 64` of word `i / 64`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Holes {
    from: u32,
    len: u16,
    bits: [u64; HOLE_WORDS],
}

impl Holes {
    /// The span of `len` sequences from `from`, at most [`HOLE_SPAN`];
    /// bits at or past `len` are ignored.
    pub fn new(from: u32, len: usize, bits: [u64; HOLE_WORDS]) -> Self {
        Self {
            from,
            len: len.min(HOLE_SPAN) as u16,
            bits,
        }
    }

    pub fn len(&self) -> usize {
        (0..HOLE_WORDS)
            .map(|word| self.missing(word).count_ones() as usize)
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // Word `word`'s missing sequences as set bits, none past `len`.
    fn missing(&self, word: usize) -> u64 {
        let start = word * 64;
        let len = usize::from(self.len);
        if word >= HOLE_WORDS || start >= len {
            return 0;
        }
        let missing = !self.bits[word];
        if len - start < 64 {
            missing & ((1u64 << (len - start)) - 1)
        } else {
            missing
        }
    }
}

/// The sequences of [`Nacks`], ascending.
pub enum NackIter<'a> {
    Listed(std::slice::Iter<'a, u32>),
    Holes {
        holes: &'a Holes,
        word: usize,
        bits: u64,
    },
}

impl Iterator for NackIter<'_> {
    type Item = u32;

    fn next(&mut self) -> Option<u32> {
        match self {
            Self::Listed(list) => list.next().copied(),
            Self::Holes { holes, word, bits } => loop {
                if *bits != 0 {
                    let bit = bits.trailing_zeros();
                    *bits &= *bits - 1;
                    return Some(holes.from + (*word * 64) as u32 + bit);
                }
                if *word + 1 >= HOLE_WORDS {
                    return None;
                }
                *word += 1;
                *bits = holes.missing(*word);
            },
        }
    }
}

/// The signing key is parsed once per destination and never leaves it.
pub struct Local {
    destination: Bytes,
    hash: DestHash,
    key: Ed25519KeyPair,
}

impl Local {
    pub fn new(destination: Bytes, seed: &[u8; 32]) -> Result<Self> {
        let dest = Destination::parse(&destination, MAX_PACKET).map_err(|_| Error::Peer)?;
        let key = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| Error::Signature)?;
        if !matches!(dest.signing_key(), SigningKey::Ed25519(k) if k == key.public_key().as_ref()) {
            return Err(Error::Peer);
        }
        let hash = dest.hash();
        Ok(Self {
            destination,
            hash,
            key,
        })
    }

    pub fn hash(&self) -> DestHash {
        self.hash
    }

    pub fn destination(&self) -> &[u8] {
        &self.destination
    }

    pub(crate) fn sign(&self, message: &[u8]) -> Option<[u8; 64]> {
        let signature = self.key.try_sign(message).ok()?;
        signature.as_ref().try_into().ok()
    }

    /// One stored DEFLATE block keeps torrent data byte-for-byte and
    /// avoids compression CPU and scratch space on every write.
    pub fn encode(&self, p: &Packet, peer: DestHash, from: u16, to: u16, rto: u8) -> Result<Bytes> {
        if p.payload.len() > MTU || p.nacks.len() > 255 || (p.syn && !p.nacks.is_empty()) {
            return Err(Error::Size);
        }
        let mut packet = Vec::with_capacity(HEADER + p.payload.len() + 1024);
        for n in [p.send_id, p.receive_id, p.seq, p.ack.unwrap_or(0)] {
            packet.extend(n.to_be_bytes());
        }
        if p.syn && p.send_id == 0 {
            packet.push(8);
            packet.extend(peer.as_bytes());
        } else {
            packet.push(p.nacks.len() as u8);
            for n in p.nacks.iter() {
                packet.extend(n.to_be_bytes());
            }
        }
        packet.push(rto);
        let mut flags = 0;
        if p.syn {
            flags |= SYN | FROM;
        }
        if p.close {
            flags |= CLOSE;
        }
        if p.reset {
            flags |= RESET;
        }
        if p.ack.is_none() {
            flags |= NO_ACK;
        }
        if p.delay.is_some() {
            flags |= DELAY;
        }
        if p.mtu.is_some() {
            flags |= MAX_SIZE;
        }
        if p.syn || p.close || p.reset {
            flags |= SIGNED;
        }
        packet.extend(flags.to_be_bytes());
        let pos = packet.len();
        packet.extend([0, 0]);
        if let Some(delay) = p.delay {
            packet.extend(delay.to_be_bytes());
        }
        if p.syn {
            packet.extend(&self.destination);
        }
        if let Some(mtu) = p.mtu {
            packet.extend(mtu.to_be_bytes());
        }
        if flags & SIGNED != 0 {
            packet.extend([0; 64]);
        }
        let end = packet.len();
        packet[pos..pos + 2].copy_from_slice(&((end - pos - 2) as u16).to_be_bytes());
        packet.extend(&p.payload);
        if packet.len() > MAX_PACKET {
            return Err(Error::Size);
        }
        if flags & SIGNED != 0 {
            let signature = self.key.try_sign(&packet).map_err(|_| Error::Signature)?;
            packet[end - 64..end].copy_from_slice(signature.as_ref());
        }
        let mut crc = Crc::new();
        crc.update(&packet);
        let n = packet.len() as u16;
        let gzip_len = GZIP_OVERHEAD + packet.len();
        let mut data = Vec::with_capacity(size_of::<u32>() + gzip_len);
        data.extend((gzip_len as u32).to_be_bytes());
        data.extend([31, 139, 8, 0]);
        data.extend(from.to_be_bytes());
        data.extend(to.to_be_bytes());
        data.extend([GZIP_XFL, 6, 1]);
        data.extend(n.to_le_bytes());
        data.extend((!n).to_le_bytes());
        data.extend(packet);
        data.extend(crc.sum().to_le_bytes());
        data.extend(u32::from(n).to_le_bytes());
        Ok(data.into())
    }
}
