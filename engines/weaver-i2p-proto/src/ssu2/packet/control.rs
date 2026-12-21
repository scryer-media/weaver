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

/// A Relay Response block's code. 1 to 63 come from the introducer (Bob),
/// 64 to 127 from the target (Charlie); i2pd's `SSU2RelayResponseCode`
/// names the ones it sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RelayCode {
    Accept,
    BobUnspecified,
    BobBanned,
    BobLimit,
    BobSignature,
    BobRelayTagNotFound,
    CharlieUnspecified,
    CharlieUnsupportedAddress,
    CharlieLimit,
    CharlieSignature,
    CharlieAliceConnected,
    CharlieAliceBanned,
    CharlieAliceUnknown,
    Unknown(u8),
}

impl RelayCode {
    pub fn from_wire(code: u8) -> Self {
        match code {
            0 => Self::Accept,
            1 => Self::BobUnspecified,
            2 => Self::BobBanned,
            3 => Self::BobLimit,
            4 => Self::BobSignature,
            5 => Self::BobRelayTagNotFound,
            64 => Self::CharlieUnspecified,
            65 => Self::CharlieUnsupportedAddress,
            66 => Self::CharlieLimit,
            67 => Self::CharlieSignature,
            68 => Self::CharlieAliceConnected,
            69 => Self::CharlieAliceBanned,
            70 => Self::CharlieAliceUnknown,
            other => Self::Unknown(other),
        }
    }

    pub fn wire(self) -> u8 {
        match self {
            Self::Accept => 0,
            Self::BobUnspecified => 1,
            Self::BobBanned => 2,
            Self::BobLimit => 3,
            Self::BobSignature => 4,
            Self::BobRelayTagNotFound => 5,
            Self::CharlieUnspecified => 64,
            Self::CharlieUnsupportedAddress => 65,
            Self::CharlieLimit => 66,
            Self::CharlieSignature => 67,
            Self::CharlieAliceConnected => 68,
            Self::CharlieAliceBanned => 69,
            Self::CharlieAliceUnknown => 70,
            Self::Unknown(code) => code,
        }
    }

    /// The introducer refused, so the introducer signed the response.
    pub fn from_introducer(self) -> bool {
        (1..=63).contains(&self.wire())
    }
}

/// A Peer Test block's message number, 1 to 7, named for who sends it to
/// whom. Alice tests her address, Bob introduces, Charlie answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeerTestMessage {
    /// 1: Alice asks Bob, in session.
    Request,
    /// 2: Bob passes Alice's request to Charlie, in session.
    Forward,
    /// 3: Charlie answers Bob, in session.
    CharlieAnswer,
    /// 4: Bob passes the answer, or his own refusal, to Alice.
    Answer,
    /// 5: Charlie's first packet to Alice, out of session.
    Probe,
    /// 6: Alice's reply to Charlie, out of session.
    ProbeReply,
    /// 7: Charlie's last packet to Alice, out of session.
    ProbeResult,
}

impl PeerTestMessage {
    /// `None` for a number the spec does not define.
    pub fn from_wire(message: u8) -> Option<Self> {
        Some(match message {
            1 => Self::Request,
            2 => Self::Forward,
            3 => Self::CharlieAnswer,
            4 => Self::Answer,
            5 => Self::Probe,
            6 => Self::ProbeReply,
            7 => Self::ProbeResult,
            _ => return None,
        })
    }

    pub fn wire(self) -> u8 {
        match self {
            Self::Request => 1,
            Self::Forward => 2,
            Self::CharlieAnswer => 3,
            Self::Answer => 4,
            Self::Probe => 5,
            Self::ProbeReply => 6,
            Self::ProbeResult => 7,
        }
    }

    /// Sent out of session, to or from Charlie (5 to 7).
    pub fn out_of_session(self) -> bool {
        match self {
            Self::Probe | Self::ProbeReply | Self::ProbeResult => true,
            Self::Request | Self::Forward | Self::CharlieAnswer | Self::Answer => false,
        }
    }
}

/// A Peer Test block's code. 1 to 63 come from Bob, 64 to 127 from
/// Charlie, as i2pd's `SSU2PeerTestCode` names them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PeerTestCode {
    Accept,
    BobUnspecified,
    BobNoCharlie,
    BobLimit,
    BobSignature,
    /// 5: the spec's "Bob reject, unsupported address"; i2pd does not name it.
    BobUnsupportedAddress,
    CharlieUnspecified,
    CharlieUnsupportedAddress,
    CharlieLimit,
    CharlieSignature,
    CharlieAliceConnected,
    CharlieAliceBanned,
    CharlieAliceUnknown,
    Unspecified,
    Unknown(u8),
}

impl PeerTestCode {
    pub fn from_wire(code: u8) -> Self {
        match code {
            0 => Self::Accept,
            1 => Self::BobUnspecified,
            2 => Self::BobNoCharlie,
            3 => Self::BobLimit,
            4 => Self::BobSignature,
            5 => Self::BobUnsupportedAddress,
            64 => Self::CharlieUnspecified,
            65 => Self::CharlieUnsupportedAddress,
            66 => Self::CharlieLimit,
            67 => Self::CharlieSignature,
            68 => Self::CharlieAliceConnected,
            69 => Self::CharlieAliceBanned,
            70 => Self::CharlieAliceUnknown,
            128 => Self::Unspecified,
            other => Self::Unknown(other),
        }
    }

    pub fn wire(self) -> u8 {
        match self {
            Self::Accept => 0,
            Self::BobUnspecified => 1,
            Self::BobNoCharlie => 2,
            Self::BobLimit => 3,
            Self::BobSignature => 4,
            Self::BobUnsupportedAddress => 5,
            Self::CharlieUnspecified => 64,
            Self::CharlieUnsupportedAddress => 65,
            Self::CharlieLimit => 66,
            Self::CharlieSignature => 67,
            Self::CharlieAliceConnected => 68,
            Self::CharlieAliceBanned => 69,
            Self::CharlieAliceUnknown => 70,
            Self::Unspecified => 128,
            Self::Unknown(code) => code,
        }
    }

    /// Bob refused the test himself.
    pub fn from_bob(self) -> bool {
        (1..=63).contains(&self.wire())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct RelayResponse {
    pub code: RelayCode,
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
        let code = RelayCode::from_wire(input.byte()?);
        let nonce = input.word()?;
        let timestamp = input.word()?;
        let version = input.version()?;
        let address = input.endpoint()?;
        let signature = input.fixed()?;
        let token = if code == RelayCode::Accept {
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
        out.extend_from_slice(&[0, self.code.wire()]);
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
    pub message: PeerTestMessage,
    pub code: PeerTestCode,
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
        let message = PeerTestMessage::from_wire(input.byte()?).ok_or(Error::Block)?;
        let code = PeerTestCode::from_wire(input.byte()?);
        let answer = match message {
            PeerTestMessage::CharlieAnswer | PeerTestMessage::Answer => true,
            PeerTestMessage::Request
            | PeerTestMessage::Forward
            | PeerTestMessage::Probe
            | PeerTestMessage::ProbeReply
            | PeerTestMessage::ProbeResult => false,
        };
        if (code != PeerTestCode::Accept && !answer) || input.byte()? != 0 {
            return Err(Error::Block);
        }
        let router = if matches!(message, PeerTestMessage::Forward | PeerTestMessage::Answer) {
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
        let signature = if message.out_of_session() && input.0.is_empty() {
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
        out.extend_from_slice(&[self.message.wire(), self.code.wire(), 0]);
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
        let binds = match self.message {
            PeerTestMessage::Request | PeerTestMessage::Forward | PeerTestMessage::ProbeReply => {
                false
            }
            PeerTestMessage::CharlieAnswer
            | PeerTestMessage::Answer
            | PeerTestMessage::Probe
            | PeerTestMessage::ProbeResult => true,
        };
        if binds != initiator.is_some() {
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
