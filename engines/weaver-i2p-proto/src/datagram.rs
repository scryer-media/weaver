// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P datagrams carried in the payload of an I2NP Data message: Datagram1
//! (17), raw (18), Datagram2 (19) and Datagram3 (20). As for streaming, the
//! two ports occupy gzip's timestamp field and the protocol its OS byte;
//! every kind is framed so, Datagram1 too (Java `I2PSessionMuxedImpl`
//! compresses each protocol's payload alike, i2pd `CreateDataMessage` too).
//!
//! Datagram1 signs its payload alone: any destination it reaches can send
//! the same bytes on to another, still verifying. Datagram2 signs the
//! recipient's hash, which is not sent, so a copy cannot be replayed to
//! another destination. Datagram3 is not signed: its sender hash is only
//! what the sender claims, until the garlic session that carried it says
//! otherwise.

use bytes::Bytes;
use flate2::{Crc, bufread::GzDecoder};
use std::io::Read;

use crate::{
    DestHash,
    record::{self, Destination, Mapping, SigningKey},
    streaming::{GZIP_XFL, Local},
};
use aws_lc_rs::digest::{SHA256, digest};

#[cfg(test)]
mod tests;

/// The largest datagram read or written, its header included, before
/// compression. A tracker reply of 500 peers fits.
pub const MAX_BODY: usize = 16 * 1024;
/// The largest Data payload read, its length prefix included. Deflate can
/// grow incompressible input by a few bytes per block.
pub const MAX_DATA: usize = 4 + GZIP_OVERHEAD + MAX_BODY + 128;
// Gzip header, one stored DEFLATE block header, CRC and original length.
const GZIP_OVERHEAD: usize = 10 + 5 + 8;
const GZIP_MAGIC: [u8; 4] = [31, 139, 8, 0];

const VERSION_MASK: u8 = 0x0f;
const OPTIONS: u8 = 0x10;
const OFFLINE: u8 = 0x20;
const DATAGRAM2: u8 = 2;
const DATAGRAM3: u8 = 3;
const HASH: usize = 32;
const FLAGS: usize = 2;
// Keys and a null certificate.
const DESTINATION_MIN: usize = 387;
const DATAGRAM2_MIN: usize = DESTINATION_MIN + FLAGS + 40;
const DATAGRAM3_MIN: usize = HASH + FLAGS;
// A destination and the shortest signature, DSA's (Java
// `I2PDatagramDissector.MIN_DGRAM_SIZE`).
const DATAGRAM1_MIN: usize = DESTINATION_MIN + 40;
const ED25519_SIGNATURE: usize = 64;

/// What an I2CP protocol number says a Data payload holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Datagram1,
    Raw,
    Datagram2,
    Datagram3,
}

impl Kind {
    pub const fn protocol(self) -> u8 {
        match self {
            Self::Datagram1 => 17,
            Self::Raw => 18,
            Self::Datagram2 => 19,
            Self::Datagram3 => 20,
        }
    }

    /// Streaming (6) and every other number are not datagrams this crate
    /// reads.
    pub const fn from_protocol(protocol: u8) -> Option<Self> {
        match protocol {
            17 => Some(Self::Datagram1),
            18 => Some(Self::Raw),
            19 => Some(Self::Datagram2),
            20 => Some(Self::Datagram3),
            _ => None,
        }
    }

    /// The seam's name for this kind.
    pub const fn seam(self) -> crate::session::DatagramKind {
        use crate::session::DatagramKind;
        match self {
            Self::Datagram1 => DatagramKind::Datagram1,
            Self::Raw => DatagramKind::Raw,
            Self::Datagram2 => DatagramKind::Datagram2,
            Self::Datagram3 => DatagramKind::Datagram3,
        }
    }

    /// The kind a Data payload says it holds, read before anything is
    /// decompressed.
    pub fn of(data: &[u8]) -> Option<Self> {
        data.get(13).copied().and_then(Self::from_protocol)
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Error {
    Size,
    Gzip,
    Protocol,
    Version,
    Options,
    Offline,
    Destination,
    SignatureType,
    Signature,
    /// A Datagram1 signed by a destination other than the one whose
    /// session carried it.
    Sender,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid datagram ({self:?})")
    }
}

impl std::error::Error for Error {}

type Result<T> = std::result::Result<T, Error>;

/// The flags of a Datagram2 or Datagram3. The high byte and the bits above
/// these are reserved: Java and i2pd ignore them, and Datagram2's signature
/// covers them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flags {
    pub options: bool,
    /// Datagram2 only.
    pub offline: bool,
}

impl Flags {
    fn read(wire: &[u8], version: u8) -> Result<Self> {
        let low = wire[1];
        if low & VERSION_MASK != version {
            return Err(Error::Version);
        }
        Ok(Self {
            options: low & OPTIONS != 0,
            offline: version == DATAGRAM2 && low & OFFLINE != 0,
        })
    }

    fn wire(self, version: u8) -> [u8; 2] {
        let mut low = version;
        if self.options {
            low |= OPTIONS;
        }
        if self.offline {
            low |= OFFLINE;
        }
        [0, low]
    }
}

/// A Data payload opened: its kind, ports and decompressed datagram.
pub struct Envelope {
    pub kind: Kind,
    pub from_port: u16,
    pub to_port: u16,
    pub body: Vec<u8>,
}

// The body is never written: a repliable datagram opens with its sender's
// destination, and a tracker or DHT reply names peers.
impl std::fmt::Debug for Envelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Envelope")
            .field("kind", &self.kind)
            .field("from_port", &self.from_port)
            .field("to_port", &self.to_port)
            .field("body_len", &self.body.len())
            .finish()
    }
}

fn short(bytes: &[u8]) -> u16 {
    u16::from_be_bytes(bytes.try_into().expect("two bytes"))
}

/// Bound the compressed input and the size its trailer declares, then require
/// exactly that many bytes from one gzip member. The body grows as output
/// arrives, never past `MAX_BODY + 1`; the trailer only bounds the read.
pub fn unwrap(data: &[u8]) -> Result<Envelope> {
    if !(4 + 18..=MAX_DATA).contains(&data.len())
        || u32::from_be_bytes(data[..4].try_into().expect("four bytes")) as usize != data.len() - 4
    {
        return Err(Error::Size);
    }
    if data[4..8] != GZIP_MAGIC {
        return Err(Error::Gzip);
    }
    let kind = Kind::of(data).ok_or(Error::Protocol)?;
    let size = u32::from_le_bytes(*data.last_chunk().expect("four bytes")) as usize;
    if size > MAX_BODY {
        return Err(Error::Size);
    }
    let mut body = Vec::new();
    let mut reader = GzDecoder::new(&data[4..]);
    reader
        .by_ref()
        .take(size as u64 + 1)
        .read_to_end(&mut body)
        .map_err(|_| Error::Gzip)?;
    if body.len() != size || !reader.into_inner().is_empty() {
        return Err(Error::Gzip);
    }
    Ok(Envelope {
        kind,
        from_port: short(&data[8..10]),
        to_port: short(&data[10..12]),
        body,
    })
}

/// One stored DEFLATE block, as for streaming: no compression CPU or
/// scratch space on any send.
pub fn wrap(kind: Kind, from_port: u16, to_port: u16, body: &[u8]) -> Result<Bytes> {
    if body.len() > MAX_BODY {
        return Err(Error::Size);
    }
    let mut crc = Crc::new();
    crc.update(body);
    let n = body.len() as u16;
    let gzip_len = GZIP_OVERHEAD + body.len();
    let mut data = Vec::with_capacity(size_of::<u32>() + gzip_len);
    data.extend((gzip_len as u32).to_be_bytes());
    data.extend(GZIP_MAGIC);
    data.extend(from_port.to_be_bytes());
    data.extend(to_port.to_be_bytes());
    data.extend([GZIP_XFL, kind.protocol(), 1]);
    data.extend(n.to_le_bytes());
    data.extend((!n).to_le_bytes());
    data.extend(body);
    data.extend(crc.sum().to_le_bytes());
    data.extend(u32::from(n).to_le_bytes());
    Ok(data.into())
}

fn read_options<'a>(input: &mut &'a [u8], present: bool) -> Result<Option<Mapping<'a>>> {
    if !present {
        return Ok(None);
    }
    let len = input.split_off(..2).ok_or(Error::Options)?;
    let pairs = input
        .split_off(..usize::from(short(len)))
        .ok_or(Error::Options)?;
    Mapping::parse(pairs).map(Some).map_err(|_| Error::Options)
}

// Java writes no options field for an empty mapping.
fn sent_options(options: Option<Mapping<'_>>) -> Option<&[u8]> {
    options.map(|m| m.wire()).filter(|wire| !wire.is_empty())
}

fn write_options(out: &mut Vec<u8>, options: Option<&[u8]>) {
    if let Some(pairs) = options {
        out.extend((pairs.len() as u16).to_be_bytes());
        out.extend(pairs);
    }
}

/// A datagram that names its sender by hash and proves nothing about it.
pub struct Datagram3<'a> {
    /// Claimed, not authenticated.
    pub from: DestHash,
    pub flags: Flags,
    pub options: Option<Mapping<'a>>,
    pub payload: &'a [u8],
}

impl<'a> Datagram3<'a> {
    pub fn decode(body: &'a [u8]) -> Result<Self> {
        if !(DATAGRAM3_MIN..=MAX_BODY).contains(&body.len()) {
            return Err(Error::Size);
        }
        let (from, rest) = body.split_at(HASH);
        let (flags, mut input) = rest.split_at(FLAGS);
        let flags = Flags::read(flags, DATAGRAM3)?;
        let options = read_options(&mut input, flags.options)?;
        Ok(Self {
            from: DestHash::new(from.try_into().expect("hash length")),
            flags,
            options,
            payload: input,
        })
    }

    pub fn encode(from: DestHash, options: Option<Mapping<'_>>, payload: &[u8]) -> Result<Vec<u8>> {
        let options = sent_options(options);
        let size = DATAGRAM3_MIN + options.map_or(0, |o| 2 + o.len()) + payload.len();
        if size > MAX_BODY {
            return Err(Error::Size);
        }
        let flags = Flags {
            options: options.is_some(),
            offline: false,
        };
        let mut out = Vec::with_capacity(size);
        out.extend(from.as_bytes());
        out.extend(flags.wire(DATAGRAM3));
        write_options(&mut out, options);
        out.extend(payload);
        Ok(out)
    }
}

#[derive(Clone, Copy)]
enum Key {
    Ed([u8; 32]),
    Dsa([u8; 128]),
}

impl Key {
    fn signature_len(&self) -> usize {
        match self {
            Self::Ed(_) => 64,
            Self::Dsa(_) => 40,
        }
    }

    fn verify(&self, message: &[u8], signature: &[u8]) -> Result<()> {
        match self {
            Self::Ed(key) => SigningKey::Ed25519(key),
            Self::Dsa(key) => SigningKey::Dsa(key),
        }
        .verify(message, signature)
        .map_err(|_| Error::Signature)
    }
}

/// Run `f` over the signed region: the recipient's hash, written over the
/// last 32 bytes of the sender's destination, then everything from the
/// flags on. Those 32 bytes are restored before returning.
fn with_target<T>(
    body: &mut [u8],
    flags_at: usize,
    target: DestHash,
    f: impl FnOnce(&[u8]) -> T,
) -> T {
    let start = flags_at - HASH;
    let saved: [u8; HASH] = body[start..flags_at].try_into().expect("hash length");
    body[start..flags_at].copy_from_slice(target.as_bytes());
    let out = f(&body[start..]);
    body[start..flags_at].copy_from_slice(&saved);
    out
}

/// A datagram signed by its sender's destination for one recipient.
pub struct Datagram2<'a> {
    /// The sender's whole destination, verified.
    pub from: &'a [u8],
    pub from_hash: DestHash,
    pub flags: Flags,
    pub options: Option<Mapping<'a>>,
    pub payload: &'a [u8],
}

impl<'a> Datagram2<'a> {
    /// Verify `body` as sent to `target`, this destination's own hash.
    /// Ed25519 and DSA senders are verified, every other signature type
    /// is refused, and so is an offline signature, which no tracker
    /// client sends. `body` is written while verifying and restored.
    pub fn verify(body: &'a mut [u8], target: DestHash) -> Result<Self> {
        if !(DATAGRAM2_MIN..=MAX_BODY).contains(&body.len()) {
            return Err(Error::Size);
        }
        let at = DESTINATION_MIN + usize::from(short(&body[385..387]));
        if at + FLAGS > body.len() {
            return Err(Error::Size);
        }
        let (key, from_hash) = {
            let dest = Destination::parse(&body[..at], at).map_err(|e| match e {
                record::Error::SigningType => Error::SignatureType,
                _ => Error::Destination,
            })?;
            let key = match dest.signing_key() {
                SigningKey::Ed25519(key) => Key::Ed(*key),
                SigningKey::Dsa(key) => Key::Dsa(*key),
            };
            (key, dest.hash())
        };
        let flags = Flags::read(&body[at..at + FLAGS], DATAGRAM2)?;
        if flags.offline {
            return Err(Error::Offline);
        }
        let signature_len = key.signature_len();
        let payload_at = {
            let mut input = &body[at + FLAGS..];
            read_options(&mut input, flags.options)?;
            if input.len() < signature_len {
                return Err(Error::Size);
            }
            body.len() - input.len()
        };
        let signed = body.len() - signature_len;
        with_target(body, at, target, |region| {
            let (message, signature) = region.split_at(region.len() - signature_len);
            key.verify(message, signature)
        })?;
        let body: &'a [u8] = body;
        let mut options = &body[at + FLAGS..payload_at];
        Ok(Self {
            from: &body[..at],
            from_hash,
            flags,
            options: read_options(&mut options, flags.options)?,
            payload: &body[payload_at..signed],
        })
    }

    /// Sign `payload` from `local` for `target` alone.
    pub fn encode(
        local: &Local,
        target: DestHash,
        options: Option<Mapping<'_>>,
        payload: &[u8],
    ) -> Result<Vec<u8>> {
        let options = sent_options(options);
        let from = local.destination();
        let size = from.len() + FLAGS + options.map_or(0, |o| 2 + o.len()) + payload.len() + 64;
        if size > MAX_BODY {
            return Err(Error::Size);
        }
        let flags = Flags {
            options: options.is_some(),
            offline: false,
        };
        let mut out = Vec::with_capacity(size);
        out.extend(from);
        let at = out.len();
        out.extend(flags.wire(DATAGRAM2));
        write_options(&mut out, options);
        out.extend(payload);
        let signature = with_target(&mut out, at, target, |region| local.sign(region))
            .ok_or(Error::Signature)?;
        out.extend(signature);
        Ok(out)
    }
}

/// A datagram signed by its sender's destination, for any recipient: the
/// destination, its signature, then the payload. For a DSA-SHA1 sender the
/// signature is of the payload's SHA-256, for any other of the payload
/// itself (Java `I2PDatagramMaker`, i2pd `DatagramDestination`). Nothing
/// in it names the recipient or a time, so it proves who wrote the
/// payload, not that this copy came from them.
pub struct Datagram1<'a> {
    /// The sender's whole destination, verified.
    pub from: &'a [u8],
    pub from_hash: DestHash,
    pub payload: &'a [u8],
}

impl<'a> Datagram1<'a> {
    /// Verify `body` against the destination it carries. Ed25519 and DSA
    /// senders are verified and every other signature type refused, as for
    /// Datagram2. One signature check; a DSA sender adds one SHA-256 of
    /// the payload. Nothing is allocated.
    pub fn verify(body: &'a [u8]) -> Result<Self> {
        Self::checked(body, None)
    }

    /// As [`Self::verify`], and refuse a signer other than `carrier`, the
    /// destination whose garlic session brought it, before its signature
    /// is checked: a copy another destination sends on is refused, as
    /// i2pd refuses one whose signer's lease set does not hold the
    /// session's key.
    pub fn verify_from(body: &'a [u8], carrier: DestHash) -> Result<Self> {
        Self::checked(body, Some(carrier))
    }

    fn checked(body: &'a [u8], carrier: Option<DestHash>) -> Result<Self> {
        if !(DATAGRAM1_MIN..=MAX_BODY).contains(&body.len()) {
            return Err(Error::Size);
        }
        let at = DESTINATION_MIN + usize::from(short(&body[385..387]));
        if at > body.len() {
            return Err(Error::Size);
        }
        let dest = Destination::parse(&body[..at], at).map_err(|e| match e {
            record::Error::SigningType => Error::SignatureType,
            _ => Error::Destination,
        })?;
        let key = dest.signing_key();
        let payload_at = at
            + match key {
                SigningKey::Ed25519(_) => ED25519_SIGNATURE,
                SigningKey::Dsa(_) => 40,
            };
        if payload_at > body.len() {
            return Err(Error::Size);
        }
        let from_hash = dest.hash();
        if carrier.is_some_and(|carrier| carrier != from_hash) {
            return Err(Error::Sender);
        }
        let (signature, payload) = (&body[at..payload_at], &body[payload_at..]);
        match key {
            SigningKey::Ed25519(_) => key.verify(payload, signature),
            SigningKey::Dsa(_) => key.verify(digest(&SHA256, payload).as_ref(), signature),
        }
        .map_err(|_| Error::Signature)?;
        Ok(Self {
            from: &body[..at],
            from_hash,
            payload,
        })
    }

    /// Sign `payload` from `local`. Weaver's destinations are Ed25519: a
    /// DSA signature is verified, never made.
    pub fn encode(local: &Local, payload: &[u8]) -> Result<Vec<u8>> {
        let from = local.destination();
        let size = from.len() + ED25519_SIGNATURE + payload.len();
        if size > MAX_BODY {
            return Err(Error::Size);
        }
        let signature = local.sign(payload).ok_or(Error::Signature)?;
        let mut out = Vec::with_capacity(size);
        out.extend(from);
        out.extend(signature);
        out.extend(payload);
        Ok(out)
    }
}
