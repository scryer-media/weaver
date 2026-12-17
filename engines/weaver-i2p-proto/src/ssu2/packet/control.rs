// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Signed introduction and peer-test data. A relay forwards the same signed
//! fields under another block type. Transport context supplies the hashes
//! absent from the wire and enforces freshness and endpoint policy.

use super::Error;
use crate::{RouterHash, signature};
use aws_lc_rs::signature::Ed25519KeyPair;
use std::net::{IpAddr, SocketAddr};

pub(super) fn address_len(addr: SocketAddr) -> usize {
    if addr.is_ipv4() { 6 } else { 18 }
}

pub(super) fn put_address(out: &mut Vec<u8>, addr: SocketAddr) {
    out.extend_from_slice(&addr.port().to_be_bytes());
    match addr.ip() {
        IpAddr::V4(ip) => out.extend_from_slice(&ip.octets()),
        IpAddr::V6(ip) => out.extend_from_slice(&ip.octets()),
    }
}

pub(super) fn address(bytes: &[u8]) -> Result<SocketAddr, Error> {
    let ip = match bytes.len() {
        6 => IpAddr::from(*bytes.last_chunk::<4>().unwrap()),
        18 => IpAddr::from(*bytes.last_chunk::<16>().unwrap()),
        _ => return Err(Error::Address),
    };
    let port = u16::from_be_bytes(*bytes.first_chunk().unwrap());
    Ok(SocketAddr::new(ip, port))
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        self.0
            .split_off(..N)
            .and_then(|s| s.try_into().ok())
            .ok_or(Error::Block)
    }

    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.fixed::<1>()?[0])
    }

    fn word(&mut self) -> Result<u32, Error> {
        Ok(u32::from_be_bytes(self.fixed()?))
    }

    fn version(&mut self) -> Result<u8, Error> {
        let version = self.byte()?;
        if !(2..=4).contains(&version) {
            return Err(Error::Block);
        }
        Ok(version)
    }

    fn endpoint(&mut self) -> Result<Option<SocketAddr>, Error> {
        let size = usize::from(self.byte()?);
        if size == 0 {
            return Ok(None);
        }
        address(self.0.split_off(..size).ok_or(Error::Address)?).map(Some)
    }

    fn end(self) -> Result<(), Error> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::Block)
        }
    }
}

fn put_endpoint(out: &mut Vec<u8>, addr: SocketAddr) {
    out.push(address_len(addr) as u8);
    put_address(out, addr);
}

fn transcript(domain: &[u8; 16], introducer: RouterHash, other: Option<RouterHash>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(112);
    bytes.extend_from_slice(domain);
    bytes.extend_from_slice(introducer.as_bytes());
    if let Some(hash) = other {
        bytes.extend_from_slice(hash.as_bytes());
    }
    bytes
}

fn sign(seed: &[u8; 32], bytes: &[u8]) -> Result<[u8; 64], Error> {
    let key = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| Error::Signature)?;
    let signature = key.try_sign(bytes).map_err(|_| Error::Signature)?;
    signature.as_ref().try_into().map_err(|_| Error::Signature)
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct RelayRequest {
    pub nonce: u32,
    pub tag: u32,
    pub timestamp: u32,
    pub version: u8,
    pub address: SocketAddr,
    pub signature: [u8; 64],
}

impl RelayRequest {
    pub(super) fn len(&self) -> usize {
        14 + address_len(self.address) + 64
    }

    pub(super) fn parse(bytes: &[u8]) -> Result<Self, Error> {
        let mut input = Reader(bytes);
        let request = Self {
            nonce: input.word()?,
            tag: input.word()?,
            timestamp: input.word()?,
            version: input.version()?,
            address: input.endpoint()?.ok_or(Error::Address)?,
            signature: input.fixed()?,
        };
        input.end()?;
        Ok(request)
    }

    fn signed(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.nonce.to_be_bytes());
        out.extend_from_slice(&self.tag.to_be_bytes());
        out.extend_from_slice(&self.timestamp.to_be_bytes());
        out.push(self.version);
        put_endpoint(out, self.address);
    }

    pub(super) fn write(&self, out: &mut Vec<u8>) {
        self.signed(out);
        out.extend_from_slice(&self.signature);
    }

    fn bytes(&self, introducer: RouterHash, target: RouterHash) -> Vec<u8> {
        let mut bytes = transcript(b"RelayRequestData", introducer, Some(target));
        self.signed(&mut bytes);
        bytes
    }

    pub fn sign(
        mut self,
        seed: &[u8; 32],
        introducer: RouterHash,
        target: RouterHash,
    ) -> Result<Self, Error> {
        self.signature = sign(seed, &self.bytes(introducer, target))?;
        Ok(self)
    }

    pub fn verify(
        &self,
        public: &[u8; 32],
        introducer: RouterHash,
        target: RouterHash,
    ) -> Result<(), Error> {
        signature::ed25519(public, &self.bytes(introducer, target), &self.signature)
            .map_err(|_| Error::Signature)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct RelayResponse {
    pub code: u8,
    pub nonce: u32,
    pub timestamp: u32,
    pub version: u8,
    pub address: Option<SocketAddr>,
    pub signature: [u8; 64],
    pub token: Option<u64>,
}

impl RelayResponse {
    pub(super) fn len(&self) -> usize {
        12 + self.address.map_or(0, address_len) + 64 + if self.token.is_some() { 8 } else { 0 }
    }

    pub(super) fn parse(bytes: &[u8]) -> Result<Self, Error> {
        let mut input = Reader(bytes);
        if input.byte()? != 0 {
            return Err(Error::Block);
        }
        let code = input.byte()?;
        let nonce = input.word()?;
        let timestamp = input.word()?;
        let version = input.version()?;
        let address = input.endpoint()?;
        let signature = input.fixed()?;
        let token = if code == 0 {
            if address.is_none() {
                return Err(Error::Address);
            }
            Some(u64::from_be_bytes(input.fixed()?))
        } else {
            None
        };
        input.end()?;
        Ok(Self {
            code,
            nonce,
            timestamp,
            version,
            address,
            signature,
            token,
        })
    }

    fn signed(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.nonce.to_be_bytes());
        out.extend_from_slice(&self.timestamp.to_be_bytes());
        out.push(self.version);
        match self.address {
            Some(addr) => put_endpoint(out, addr),
            None => out.push(0),
        }
    }

    pub(super) fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&[0, self.code]);
        self.signed(out);
        out.extend_from_slice(&self.signature);
        if let Some(token) = self.token {
            out.extend_from_slice(&token.to_be_bytes());
        }
    }

    fn bytes(&self, introducer: RouterHash) -> Vec<u8> {
        let mut bytes = transcript(b"RelayAgreementOK", introducer, None);
        self.signed(&mut bytes);
        bytes
    }

    pub fn sign(mut self, seed: &[u8; 32], introducer: RouterHash) -> Result<Self, Error> {
        self.signature = sign(seed, &self.bytes(introducer))?;
        Ok(self)
    }

    /// Verify with the introducer's public key for codes 1..=63 and the
    /// target's for all other responses. The token is outside the signature.
    pub fn verify(&self, public: &[u8; 32], introducer: RouterHash) -> Result<(), Error> {
        signature::ed25519(public, &self.bytes(introducer), &self.signature)
            .map_err(|_| Error::Signature)
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct PeerTest {
    pub message: u8,
    pub code: u8,
    pub router: Option<RouterHash>,
    pub nonce: u32,
    pub timestamp: u32,
    pub address: SocketAddr,
    pub signature: Option<[u8; 64]>,
}

impl PeerTest {
    pub(super) fn len(&self) -> usize {
        13 + self.router.map_or(0, |_| 32)
            + address_len(self.address)
            + self.signature.map_or(0, |_| 64)
    }

    pub(super) fn parse(bytes: &[u8]) -> Result<Self, Error> {
        let mut input = Reader(bytes);
        let message = input.byte()?;
        let code = input.byte()?;
        if !(1..=7).contains(&message)
            || (code != 0 && !matches!(message, 3 | 4))
            || input.byte()? != 0
        {
            return Err(Error::Block);
        }
        let router = if matches!(message, 2 | 4) {
            Some(RouterHash::new(input.fixed()?))
        } else {
            None
        };
        if input.byte()? != 2 {
            return Err(Error::Block);
        }
        let nonce = input.word()?;
        let timestamp = input.word()?;
        let address = input.endpoint()?.ok_or(Error::Address)?;
        let signature = if message >= 5 && input.0.is_empty() {
            None
        } else {
            Some(input.fixed()?)
        };
        input.end()?;
        Ok(Self {
            message,
            code,
            router,
            nonce,
            timestamp,
            address,
            signature,
        })
    }

    fn signed(&self, out: &mut Vec<u8>) {
        out.push(2);
        out.extend_from_slice(&self.nonce.to_be_bytes());
        out.extend_from_slice(&self.timestamp.to_be_bytes());
        put_endpoint(out, self.address);
    }

    pub(super) fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&[self.message, self.code, 0]);
        if let Some(router) = self.router {
            out.extend_from_slice(router.as_bytes());
        }
        self.signed(out);
        if let Some(signature) = &self.signature {
            out.extend_from_slice(signature);
        }
    }

    fn bytes(
        &self,
        introducer: RouterHash,
        initiator: Option<RouterHash>,
    ) -> Result<Vec<u8>, Error> {
        // Requests are forwarded as messages 2 and 6. Responses (including
        // those reused in out-of-session probes) bind the initiator as well.
        if matches!(self.message, 3 | 4 | 5 | 7) != initiator.is_some() {
            return Err(Error::Signature);
        }
        let mut bytes = transcript(b"PeerTestValidate", introducer, initiator);
        self.signed(&mut bytes);
        Ok(bytes)
    }

    pub fn sign(
        mut self,
        seed: &[u8; 32],
        introducer: RouterHash,
        initiator: Option<RouterHash>,
    ) -> Result<Self, Error> {
        self.signature = Some(sign(seed, &self.bytes(introducer, initiator)?)?);
        Ok(self)
    }

    pub fn verify(
        &self,
        public: &[u8; 32],
        introducer: RouterHash,
        initiator: Option<RouterHash>,
    ) -> Result<(), Error> {
        let sig = self.signature.as_ref().ok_or(Error::Signature)?;
        signature::ed25519(public, &self.bytes(introducer, initiator)?, sig)
            .map_err(|_| Error::Signature)
    }
}
