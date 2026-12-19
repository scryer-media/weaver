// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Borrowed, size-checked identities and signed router records.
//! Structural decoding is separate from expensive signature verification.

mod encode;
pub use encode::{LocalAddress, LocalRouterInfo};

use crate::{DestHash, ROUTER_INFO_MAX, RouterHash, signature};
use aws_lc_rs::digest::{SHA256, digest};

const KEYS: usize = 384;
const KEY_CERTIFICATE: u8 = 5;
const ED25519: u16 = 7;
const X25519: u16 = 4;
const ADDRESS_MAX: u8 = 16;

/// Permit up to two minutes of clock difference on signed router records.
pub fn too_new(published_ms: u64, now_ms: u64) -> bool {
    published_ms > now_ms.saturating_add(120_000)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    TooLong,
    TooManyAddresses,
    Truncated,
    TrailingData,
    Certificate,
    SigningType,
    EncryptionType,
    Mapping,
    Address,
    PeerCount,
    Signature,
}

#[derive(Clone, Copy)]
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        self.0.split_off(..len).ok_or(Error::Truncated)
    }
    fn fixed<const N: usize>(&mut self) -> Result<&'a [u8; N], Error> {
        self.take(N)?.try_into().map_err(|_| Error::Truncated)
    }
    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.fixed::<1>()?[0])
    }
    fn short(&mut self) -> Result<u16, Error> {
        Ok(u16::from_be_bytes(*self.fixed()?))
    }
    fn string(&mut self) -> Result<&'a [u8], Error> {
        let len = self.byte()?;
        self.take(len.into())
    }
    fn end(self) -> Result<(), Error> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::TrailingData)
        }
    }
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    digest(&SHA256, bytes)
        .as_ref()
        .try_into()
        .expect("SHA-256 output size")
}

#[derive(Clone, Copy)]
pub enum SigningKey<'a> {
    Ed25519(&'a [u8; 32]),
    Dsa(&'a [u8; 128]),
}

impl SigningKey<'_> {
    pub fn verify(&self, message: &[u8], sig: &[u8]) -> Result<(), Error> {
        match self {
            Self::Ed25519(key) => {
                signature::ed25519(key, message, sig.try_into().map_err(|_| Error::Signature)?)
            }
            Self::Dsa(key) => {
                signature::dsa_sha1(key, message, sig.try_into().map_err(|_| Error::Signature)?)
            }
        }
        .map_err(|_| Error::Signature)
    }
}

struct Identity<'a> {
    wire: &'a [u8],
    signing: SigningKey<'a>,
    encryption: u16,
}

impl<'a> Identity<'a> {
    fn read(input: &mut Reader<'a>) -> Result<Self, Error> {
        let start = input.0;
        let keys = input.fixed::<KEYS>()?;
        let kind = input.byte()?;
        let len = input.short()?;
        let (sig, encryption) = match (kind, len) {
            (0, 0) => (0, 0),
            (KEY_CERTIFICATE, 4) => (input.short()?, input.short()?),
            _ => return Err(Error::Certificate),
        };
        // KeysAndCert pads between the two keys. Signing keys end at byte 384.
        let signing = match sig {
            ED25519 => SigningKey::Ed25519(keys.last_chunk().unwrap()),
            0 => SigningKey::Dsa(keys.last_chunk().unwrap()),
            _ => return Err(Error::SigningType),
        };
        let wire = &start[..start.len() - input.0.len()];
        Ok(Self {
            wire,
            signing,
            encryption,
        })
    }
}

/// The encryption slot in a destination is unused. Its LeaseSet2 determines
/// which encryption methods can actually be used to reach the destination.
pub struct Destination<'a>(Identity<'a>);

impl<'a> Destination<'a> {
    pub fn parse(wire: &'a [u8], limit: usize) -> Result<Self, Error> {
        if wire.len() > limit {
            return Err(Error::TooLong);
        }
        let mut input = Reader(wire);
        let id = Identity::read(&mut input)?;
        input.end()?;
        Ok(Self(id))
    }

    pub fn hash(&self) -> DestHash {
        DestHash::new(sha256(self.0.wire))
    }
    pub fn signing_key(&self) -> SigningKey<'a> {
        self.0.signing
    }
}

#[derive(Clone, Copy)]
pub struct Mapping<'a>(&'a [u8]);

impl<'a> Mapping<'a> {
    fn pair(input: &mut Reader<'a>) -> Result<(&'a [u8], &'a [u8]), Error> {
        let key = input.string()?;
        if input.byte()? != b'=' {
            return Err(Error::Mapping);
        }
        let value = input.string()?;
        if input.byte()? != b';' {
            return Err(Error::Mapping);
        }
        Ok((key, value))
    }

    fn read(input: &mut Reader<'a>) -> Result<Self, Error> {
        let len = input.short()?;
        Self::parse(input.take(len.into())?)
    }

    pub(crate) fn parse(bytes: &'a [u8]) -> Result<Self, Error> {
        let mut pairs = Reader(bytes);
        let mut previous = None;
        while !pairs.0.is_empty() {
            let (key, _) = Self::pair(&mut pairs)?;
            if previous.is_some_and(|prev| prev >= key) {
                return Err(Error::Mapping);
            }
            previous = Some(key);
        }
        Ok(Self(bytes))
    }

    /// The pairs as they appear on the wire, without the length prefix.
    pub(crate) fn wire(&self) -> &'a [u8] {
        self.0
    }

    pub fn iter(&self) -> impl Iterator<Item = (&'a [u8], &'a [u8])> + use<'a> {
        let mut pairs = Reader(self.0);
        std::iter::from_fn(move || Self::pair(&mut pairs).ok())
    }
    pub fn get(&self, key: &[u8]) -> Option<&'a [u8]> {
        self.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
    }
}

pub struct Address<'a> {
    pub cost: u8,
    pub transport: &'a [u8],
    pub options: Mapping<'a>,
}

impl<'a> Address<'a> {
    /// An invalid field can disqualify one address only after its complete
    /// extent is known. Truncated envelopes still invalidate the record.
    fn read(input: &mut Reader<'a>) -> Result<Option<Self>, Error> {
        let cost = input.byte()?;
        let expiration = input.fixed::<8>()?;
        let transport = input.string()?;
        let len = input.short()?;
        let raw = input.take(len.into())?;
        if *expiration != [0; 8] || transport.is_empty() {
            return Ok(None);
        }
        Ok(Mapping::parse(raw).ok().map(|options| Self {
            cost,
            transport,
            options,
        }))
    }
}

/// Checked layout only. Nothing from here is an admissible route or peer.
pub struct RouterInfo<'a> {
    identity: &'a [u8],
    signing: &'a [u8; 32],
    published_ms: u64,
    addresses: &'a [u8],
    options: Mapping<'a>,
    wire: &'a [u8],
    signature: &'a [u8; 64],
}

impl<'a> RouterInfo<'a> {
    pub fn parse(wire: &'a [u8], limit: usize) -> Result<Self, Error> {
        if wire.len() > limit.min(ROUTER_INFO_MAX) {
            return Err(Error::TooLong);
        }
        let mut input = Reader(wire);
        let id = Identity::read(&mut input)?;
        if id.encryption != X25519 {
            return Err(Error::EncryptionType);
        }
        let SigningKey::Ed25519(signing) = id.signing else {
            return Err(Error::SigningType);
        };
        let published_ms = u64::from_be_bytes(*input.fixed()?);
        let count = input.byte()?;
        if count > ADDRESS_MAX {
            return Err(Error::TooManyAddresses);
        }
        let start = input.0;
        for _ in 0..count {
            Address::read(&mut input)?;
        }
        let addresses = &start[..start.len() - input.0.len()];
        if input.byte()? != 0 {
            return Err(Error::PeerCount);
        }
        let options = Mapping::read(&mut input)?;
        let signature = input.fixed()?;
        input.end()?;
        Ok(Self {
            identity: id.wire,
            signing,
            published_ms,
            addresses,
            options,
            wire,
            signature,
        })
    }

    /// For checking the DatabaseStore key before signature verification.
    pub(crate) fn hash(&self) -> RouterHash {
        RouterHash::new(sha256(self.identity))
    }

    /// Run on a verification worker. Freshness, network, transport key and
    /// socket admission checks are required independently by the consumer.
    pub fn verify(self) -> Result<VerifiedRouterInfo<'a>, Error> {
        let signed = &self.wire[..self.wire.len() - self.signature.len()];
        signature::ed25519(self.signing, signed, self.signature).map_err(|_| Error::Signature)?;
        Ok(VerifiedRouterInfo(self))
    }
}

pub struct VerifiedRouterInfo<'a>(RouterInfo<'a>);

/// Keep the exact authenticated bytes, detached from the incoming buffer.
/// Only the enforcing parser can construct or mutate this proof.
#[derive(Clone)]
pub struct SignedRecord(bytes::Bytes);

impl SignedRecord {
    pub fn wire(&self) -> &bytes::Bytes {
        &self.0
    }

    pub fn view(&self) -> VerifiedRouterInfo<'_> {
        VerifiedRouterInfo(
            RouterInfo::parse(&self.0, ROUTER_INFO_MAX).expect("immutable verified record"),
        )
    }
}

impl<'a> VerifiedRouterInfo<'a> {
    pub fn retain(&self) -> SignedRecord {
        SignedRecord(bytes::Bytes::copy_from_slice(self.wire()))
    }

    pub fn wire(&self) -> &'a [u8] {
        self.0.wire
    }
    pub fn hash(&self) -> RouterHash {
        self.0.hash()
    }
    pub fn encryption_key(&self) -> &'a [u8; 32] {
        self.0.identity.first_chunk().unwrap()
    }
    pub fn published_ms(&self) -> u64 {
        self.0.published_ms
    }
    pub fn options(&self) -> Mapping<'a> {
        self.0.options
    }
    pub fn addresses(&self) -> impl Iterator<Item = Address<'a>> + use<'a> {
        let mut addresses = Reader(self.0.addresses);
        std::iter::from_fn(move || Address::read(&mut addresses).ok()).flatten()
    }
}

#[test]
fn skip_only_bad_addresses_with_a_known_end_inside_the_signed_record() {
    let mut buf = [0; ROUTER_INFO_MAX];
    let mut wire = LocalRouterInfo {
        encryption_key: &[5; 32],
        padding: &[6; 32],
        published_ms: 12,
        addresses: &[
            LocalAddress {
                cost: 1,
                transport: b"SSU2",
                options: &[(b"bad", b"x")],
            },
            LocalAddress {
                cost: 2,
                transport: b"NTCP2",
                options: &[(b"v", b"2")],
            },
        ],
        options: &[(b"netId", b"77")],
    }
    .sign(&[7; 32], &mut buf)
    .unwrap()
    .to_vec();
    let offset = wire.windows(4).position(|v| v == b"bad=").unwrap();
    wire[offset + 3] = b'?';
    let parse = |data: &[u8]| {
        RouterInfo::parse(data, ROUTER_INFO_MAX)
            .and_then(RouterInfo::verify)
            .map(|ri| ri.addresses().map(|a| a.cost).collect::<Vec<_>>())
    };
    assert!(matches!(parse(&wire), Err(Error::Signature)));
    let (body, sig) = wire.split_last_chunk_mut::<64>().unwrap();
    let key = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
    sig.copy_from_slice(key.try_sign(body).unwrap().as_ref());
    assert_eq!(parse(&wire).unwrap(), [2]);
    wire[offset - 3..offset - 1].copy_from_slice(&u16::MAX.to_be_bytes());
    assert!(matches!(parse(&wire), Err(Error::Truncated)));
}
