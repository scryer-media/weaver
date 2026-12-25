// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Clear LeaseSet2 records. Structural decoding borrows the wire image.
//! Only a verified record exposes encryption keys and live inbound tunnels.
//! Times here and in Lease2 are unsigned Unix seconds.

mod database;
mod garlic;
mod local;

pub use database::{LookupReply, Reply, decode_store, lookup, store};
pub use garlic::{Lookup, open_reply, wrap};
pub use local::{DESTINATION_BYTES, Local, destination};

use crate::noise::MlKem;
use crate::record::{Destination, SigningKey};
use crate::{DestHash, RouterHash};

/// i2pd's maximum serialized LeaseSet size.
pub const MAX_BYTES: usize = 4096;
const MAX_LEASES: usize = 16;
const MAX_KEYS: u8 = 8;
const LEASE_BYTES: usize = 40;
const TYPE: u8 = 3;
const SKEW: u32 = 60;
const MAX_LIFETIME: u32 = 12 * 60;
const OFFLINE: u16 = 1;
const UNPUBLISHED: u16 = 2;
const BLINDED: u16 = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Size,
    Truncated,
    TrailingData,
    Destination,
    Flags,
    Options,
    Keys,
    Leases,
    Expired,
    Time,
    Signature,
    Message,
    WrongHash,
    Reply,
    Unpublished,
    Crypto,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Lease {
    pub gateway: RouterHash,
    pub tunnel: u32,
    pub expires: u32,
}

/// Every supported type carries a static X25519 key. A hybrid handshake
/// exchanges its ML-KEM encapsulation key in the session itself.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Key {
    pub kem: Option<MlKem>,
    pub public: [u8; 32],
}

impl Key {
    fn code(self) -> u16 {
        match self.kem {
            None => 4,
            Some(MlKem::MlKem512) => 5,
            Some(MlKem::MlKem768) => 6,
            Some(MlKem::MlKem1024) => 7,
        }
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        self.0.split_off(..n).ok_or(Error::Truncated)
    }

    fn array<const N: usize>(&mut self) -> Result<&'a [u8; N], Error> {
        self.take(N)?.try_into().map_err(|_| Error::Truncated)
    }

    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.array::<1>()?[0])
    }

    fn short(&mut self) -> Result<u16, Error> {
        Ok(u16::from_be_bytes(*self.array()?))
    }

    fn integer(&mut self) -> Result<u32, Error> {
        Ok(u32::from_be_bytes(*self.array()?))
    }

    fn section(&mut self) -> Result<&'a [u8], Error> {
        let size = self.short()?;
        self.take(usize::from(size))
    }

    fn options(&mut self) -> Result<(), Error> {
        let mut options = Reader(self.section()?);
        let mut previous = None;
        while !options.0.is_empty() {
            let len = options.byte()?;
            let name = options.take(usize::from(len))?;
            if previous.is_some_and(|prev| prev >= name) || options.byte()? != b'=' {
                return Err(Error::Options);
            }
            previous = Some(name);
            let len = options.byte()?;
            options.take(usize::from(len))?;
            if options.byte()? != b';' {
                return Err(Error::Options);
            }
        }
        Ok(())
    }

    fn keys(&mut self) -> Result<([Option<Key>; 4], Key), Error> {
        let count = self.byte()?;
        if !(1..=MAX_KEYS).contains(&count) {
            return Err(Error::Keys);
        }
        let mut keys = [None; 4];
        let mut seen = 0_u8;
        let mut next = 0;
        for _ in 0..count {
            let code = self.short()?;
            let bytes = self.section()?;
            let kem = match code {
                4 => None,
                5 => Some(MlKem::MlKem512),
                6 => Some(MlKem::MlKem768),
                7 => Some(MlKem::MlKem1024),
                0 if bytes.len() != 256 => return Err(Error::Keys),
                _ if bytes.is_empty() => return Err(Error::Keys),
                _ => continue,
            };
            let public = bytes.try_into().map_err(|_| Error::Keys)?;
            if public == [0; 32] || seen & (1 << code) != 0 {
                return Err(Error::Keys);
            }
            seen |= 1 << code;
            keys[next] = Some(Key { kem, public });
            next += 1;
        }
        // Prefer hybrid, preserving the peer's order between hybrid options.
        let preferred = keys
            .iter()
            .flatten()
            .find(|k| k.kem.is_some())
            .copied()
            .or(keys[0])
            .ok_or(Error::Keys)?;
        Ok((keys, preferred))
    }
}

fn signature_size(key: SigningKey<'_>) -> usize {
    match key {
        SigningKey::Ed25519(_) => 64,
        SigningKey::Dsa(_) => 40,
    }
}

struct Delegation<'a> {
    key: SigningKey<'a>,
    expires: u32,
    signed: &'a [u8],
    signature: &'a [u8],
}

impl<'a> Delegation<'a> {
    fn read(input: &mut Reader<'a>, primary: SigningKey<'_>) -> Result<Self, Error> {
        let start = input.0;
        let expires = input.integer()?;
        let key = match input.short()? {
            0 => SigningKey::Dsa(input.array()?),
            7 => SigningKey::Ed25519(input.array()?),
            _ => return Err(Error::Signature),
        };
        let signed = &start[..start.len() - input.0.len()];
        let signature = input.take(signature_size(primary))?;
        Ok(Self {
            key,
            expires,
            signed,
            signature,
        })
    }
}

pub struct LeaseSet<'a> {
    wire: &'a [u8],
    identity: &'a [u8],
    primary: SigningKey<'a>,
    hash: DestHash,
    published: u32,
    expires: u32,
    latest_end: u32,
    unpublished: bool,
    delegation: Option<Delegation<'a>>,
    keys: [Option<Key>; 4],
    preferred: Key,
    leases: &'a [u8],
    signature: &'a [u8],
}

fn entries(bytes: &[u8]) -> impl Iterator<Item = Lease> {
    bytes
        .as_chunks::<LEASE_BYTES>()
        .0
        .iter()
        .map(|entry| Lease {
            gateway: RouterHash::new(*entry.first_chunk().unwrap()),
            tunnel: u32::from_be_bytes(entry[32..36].try_into().unwrap()),
            expires: u32::from_be_bytes(*entry.last_chunk().unwrap()),
        })
}

impl<'a> LeaseSet<'a> {
    pub fn parse(wire: &'a [u8]) -> Result<Self, Error> {
        if wire.len() > MAX_BYTES {
            return Err(Error::Size);
        }
        let mut input = Reader(wire);
        input.take(385)?;
        input.section()?;
        let identity = &wire[..wire.len() - input.0.len()];
        let destination =
            Destination::parse(identity, MAX_BYTES).map_err(|_| Error::Destination)?;
        let primary = destination.signing_key();
        let published = input.integer()?;
        let delta = u32::from(input.short()?);
        let declared = published.checked_add(delta).ok_or(Error::Time)?;
        let flags = input.short()?;
        if flags & !(OFFLINE | UNPUBLISHED | BLINDED) != 0 {
            return Err(Error::Flags);
        }
        let delegation = if flags & OFFLINE != 0 {
            Some(Delegation::read(&mut input, primary)?)
        } else {
            None
        };
        input.options()?;
        let (keys, preferred) = input.keys()?;
        let count = usize::from(input.byte()?);
        if !(1..=MAX_LEASES).contains(&count) {
            return Err(Error::Leases);
        }
        let leases = input.take(count * LEASE_BYTES)?;
        let mut last = 0;
        for lease in entries(leases) {
            if lease.tunnel == 0 {
                return Err(Error::Leases);
            }
            last = last.max(lease.expires);
        }
        let signer = delegation.as_ref().map_or(primary, |d| d.key);
        let signature = input.take(signature_size(signer))?;
        if !input.0.is_empty() {
            return Err(Error::TrailingData);
        }
        Ok(Self {
            wire,
            identity,
            primary,
            hash: destination.hash(),
            published,
            expires: declared
                .min(last)
                .min(delegation.as_ref().map_or(u32::MAX, |d| d.expires)),
            latest_end: declared.max(last),
            // Some implementations set only the blinded publication flag.
            unpublished: flags & (UNPUBLISHED | BLINDED) != 0,
            delegation,
            keys,
            preferred,
            leases,
            signature,
        })
    }

    /// For matching a pending lookup before signature verification.
    pub fn hash(&self) -> DestHash {
        self.hash
    }

    pub fn verify(self, now: u32) -> Result<Verified<'a>, Error> {
        if self.expires <= now || self.expires <= self.published {
            return Err(Error::Expired);
        }
        if self.published > now.saturating_add(SKEW)
            || self.published < now.saturating_sub(MAX_LIFETIME)
            || self.latest_end > now.saturating_add(MAX_LIFETIME)
        {
            return Err(Error::Time);
        }
        let signer = if let Some(d) = &self.delegation {
            self.primary
                .verify(d.signed, d.signature)
                .map_err(|_| Error::Signature)?;
            d.key
        } else {
            self.primary
        };
        let end = self.wire.len() - self.signature.len();
        let mut signed = Vec::with_capacity(1 + end);
        signed.push(TYPE);
        signed.extend_from_slice(&self.wire[..end]);
        signer
            .verify(&signed, self.signature)
            .map_err(|_| Error::Signature)?;
        Ok(Verified { record: self, now })
    }
}

pub struct Verified<'a> {
    record: LeaseSet<'a>,
    now: u32,
}

impl<'a> Verified<'a> {
    pub fn wire(&self) -> &'a [u8] {
        self.record.wire
    }
    pub fn hash(&self) -> DestHash {
        self.record.hash
    }
    pub fn destination(&self) -> &'a [u8] {
        self.record.identity
    }
    pub fn published(&self) -> u32 {
        self.record.published
    }
    pub fn expires(&self) -> u32 {
        self.record.expires
    }
    pub fn unpublished(&self) -> bool {
        self.record.unpublished
    }
    pub fn preferred(&self) -> Key {
        self.record.preferred
    }
    pub fn keys(&self) -> impl Iterator<Item = Key> + '_ {
        self.record.keys.iter().flatten().copied()
    }
    /// Live at verification time. A cached record must also be checked
    /// against its effective expiry and the current time before each send.
    pub fn leases(&self) -> impl Iterator<Item = Lease> + use<'a> {
        let now = self.now;
        entries(self.record.leases).filter(move |entry| entry.expires > now)
    }
}

#[cfg(test)]
mod tests;
