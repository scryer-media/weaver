// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SSU2 XK handshakes. The caller owns source-address checks, token and
//! replay caches, timeouts and byte-identical retransmissions. Numbers in
//! long headers are fresh random u32 values supplied by the caller.

use super::packet::{self, Block, Header, MAX_PACKET};
use crate::noise::{ChaChaPoly, CryptoError, MlKem, MlKemKey, SymmetricState, X25519, hkdf_sha256};
use zeroize::Zeroizing;

mod confirmed;
mod initial;
pub use confirmed::{Confirmed, Confirming};
pub use initial::{Initial, offered_token, read_retry, token_request};

#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, Error>;
type Key = Zeroizing<[u8; 32]>;

const REQUEST: u8 = 0;
const CREATED: u8 = 1;
const CONFIRMED: u8 = 2;
const RETRY: u8 = 9;
const TOKEN: u8 = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Length,
    Version,
    Network,
    Header,
    Token,
    Payload,
    ClockSkew,
    Fragment,
    Rejected(crate::termination::Termination),
    Key,
    Crypto,
    Complete,
}

impl From<CryptoError> for Error {
    fn from(_: CryptoError) -> Self {
        Self::Crypto
    }
}

impl From<packet::Error> for Error {
    fn from(_: packet::Error) -> Self {
        Self::Payload
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SSU2 handshake failed ({self:?})")
    }
}

impl std::error::Error for Error {}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Ids {
    /// The connection ID in packets addressed to us.
    pub local: u64,
    pub remote: u64,
}

#[derive(Clone, Copy)]
pub struct Target {
    /// Hash, introduction key and SSU2 static key of the responder.
    pub hash: [u8; 32],
    pub intro: [u8; 32],
    pub static_key: [u8; 32],
    pub network: u8,
    /// Outbound suite or inbound maximum. 2 = XK, 3 = ML-KEM-512,
    /// 4 = ML-KEM-768. SSU2 does not define a 1024 suite.
    pub version: u8,
}

impl Target {
    fn kem(&self) -> Result<Option<(MlKem, usize, usize)>> {
        match self.version {
            2 => Ok(None),
            3 => Ok(Some((MlKem::MlKem512, 800, 768))),
            4 => Ok(Some((MlKem::MlKem768, 1184, 1088))),
            _ => Err(Error::Version),
        }
    }

    fn start(&self) -> Result<SymmetricState> {
        let name: &[u8] = match self.version {
            2 => b"Noise_XKchaobfse+hs1+hs2+hs3_25519_ChaChaPoly_SHA256",
            3 => b"Noise_XKhfschaobfse+hs1+hs2+hs3_25519+MLKEM512_ChaChaPoly_SHA256",
            4 => b"Noise_XKhfschaobfse+hs1+hs2+hs3_25519+MLKEM768_ChaChaPoly_SHA256",
            _ => return Err(Error::Version),
        };
        public(&self.static_key)?;
        let mut state = SymmetricState::new(name);
        state.mix_hash(&self.static_key);
        if self.version > 2 {
            state.mix_hash(&self.hash);
        }
        Ok(state)
    }

    fn overhead(&self, kind: u8) -> Result<usize> {
        match kind {
            REQUEST => Ok(80 + self.kem()?.map_or(0, |(_, n, _)| n + 16)),
            CREATED => Ok(80 + self.kem()?.map_or(0, |(_, _, n)| n + 16)),
            TOKEN | RETRY => Ok(48),
            _ => Err(Error::Header),
        }
    }

    fn header(&self, ids: Ids, number: u32, kind: u8, token: u64) -> Result<[u8; 32]> {
        self.kem()?;
        if ids.local == ids.remote {
            return Err(Error::Header);
        }
        let mut header =
            packet::long_header(ids.remote, number, kind, self.network, ids.local, token);
        header[13] = self.version;
        Ok(header)
    }
}

fn public(key: &[u8; 32]) -> Result<()> {
    if key[31] & 0x80 != 0 || key == &[0; 32] {
        return Err(Error::Key);
    }
    Ok(())
}

fn incoming(target: &Target, wire: &[u8], kind: u8) -> Result<(Ids, u64)> {
    if wire.len() < target.overhead(kind)? + 8 || wire.len() > MAX_PACKET {
        return Err(Error::Length);
    }
    if wire[12] != kind || wire[15] != 0 {
        return Err(Error::Header);
    }
    if wire[13] != target.version {
        return Err(Error::Version);
    }
    if wire[14] != target.network {
        return Err(Error::Network);
    }
    let ids = Ids {
        local: u64::from_be_bytes(*wire.first_chunk().ok_or(Error::Length)?),
        remote: u64::from_be_bytes(*wire[16..].first_chunk().ok_or(Error::Length)?),
    };
    if ids.local == ids.remote {
        return Err(Error::Header);
    }
    let token = u64::from_be_bytes(*wire[24..].first_chunk().ok_or(Error::Length)?);
    if token != 0 && matches!(kind, TOKEN | CREATED) {
        return Err(Error::Token);
    }
    Ok((ids, token))
}

fn unmask(wire: &[u8], form: Header, target: &Target, second: &[u8; 32]) -> Result<Vec<u8>> {
    if !(form.size() + 24..=MAX_PACKET).contains(&wire.len()) {
        return Err(Error::Length);
    }
    let mut packet = wire.to_vec();
    packet::mask(&mut packet, form, &target.intro, second)?;
    Ok(packet)
}

fn validate(kind: u8, bytes: &[u8], now: Option<u64>) -> Result<()> {
    if bytes.len() < 8 {
        return Err(Error::Length);
    }
    let blocks = packet::blocks(bytes)?;
    if kind == CONFIRMED
        && !matches!(
            blocks.first(),
            Some(Block::RouterInfo {
                flags: 0..=3,
                fragment: 1,
                ..
            })
        )
    {
        return Err(Error::Payload);
    }
    let mut address = false;
    let mut dated = false;
    for (i, block) in blocks.iter().enumerate() {
        match block {
            Block::Unknown { .. } => {}
            Block::DateTime(time) if !dated && kind != CONFIRMED => {
                if now.is_some_and(|now| now.abs_diff(u64::from(*time)) > 120) {
                    return Err(Error::ClockSkew);
                }
                dated = true;
            }
            Block::Padding(_) if i + 1 == blocks.len() => {}
            Block::Options(_) if kind != TOKEN => {}
            Block::Address(_) if matches!(kind, RETRY | CREATED) && !address => address = true,
            Block::RelayTagRequest if kind == REQUEST => {}
            Block::RelayTag(_) if kind == CREATED => {}
            Block::NewToken { .. } | Block::FirstPacket(_)
                if matches!(kind, CREATED | CONFIRMED) => {}
            Block::Termination { reason, .. } if matches!(kind, RETRY | CREATED) => {
                return Err(Error::Rejected(*reason));
            }
            Block::RouterInfo { .. } if kind == CONFIRMED && i == 0 => {}
            Block::RelayRequest(_)
            | Block::PeerTest(_)
            | Block::I2np(_)
            | Block::First(_)
            | Block::Follow { .. }
                if kind == CONFIRMED => {}
            _ => return Err(Error::Payload),
        }
    }
    if (kind != CONFIRMED && !dated) || (matches!(kind, RETRY | CREATED) && !address) {
        return Err(Error::Payload);
    }
    Ok(())
}

/// Data header key 1 is always the receiver's introduction key. These
/// header keys are the independently derived second header keys.
pub struct Secrets {
    pub send_key: Key,
    pub recv_key: Key,
    pub send_header: Key,
    pub recv_header: Key,
}

impl Secrets {
    fn derive(state: SymmetricState, initiator: bool) -> Result<Self> {
        fn direction(seed: &[u8]) -> Result<(Key, Key)> {
            let pair = hkdf_sha256::<64>(seed, &[], b"HKDFSSU2DataKeys")?;
            let mut key = Zeroizing::new([0; 32]);
            let mut header = Zeroizing::new([0; 32]);
            key.copy_from_slice(&pair[..32]);
            header.copy_from_slice(&pair[32..]);
            Ok((key, header))
        }
        let split = state.split()?;
        let (first, second) = split.split_at(32);
        let (outgoing, incoming) = if initiator {
            (first, second)
        } else {
            (second, first)
        };
        let (send_key, send_header) = direction(outgoing)?;
        let (recv_key, recv_header) = direction(incoming)?;
        Ok(Self {
            send_key,
            send_header,
            recv_key,
            recv_header,
        })
    }
}

fn mix(state: &mut SymmetricState, header: &[u8], ephemeral: &[u8; 32], shared: Key) -> Result<()> {
    state.mix_hash(header);
    state.mix_hash(ephemeral);
    state.mix_key(&shared[..])?;
    Ok(())
}

fn append(state: &mut SymmetricState, wire: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    let mut section = Zeroizing::new(Vec::with_capacity(bytes.len() + 16));
    section.extend_from_slice(bytes);
    state.encrypt_and_hash(&mut section)?;
    wire.extend_from_slice(&section);
    Ok(())
}

fn decrypt(state: &mut SymmetricState, wire: &mut &[u8], size: usize) -> Result<Vec<u8>> {
    let (section, remaining) = wire.split_at_checked(size).ok_or(Error::Length)?;
    let mut bytes = section.to_vec();
    state.decrypt_and_hash(&mut bytes)?;
    *wire = remaining;
    Ok(bytes)
}

pub struct Initiator {
    state: SymmetricState,
    ids: Ids,
    target: Target,
    secret: X25519,
    kem: Option<MlKemKey>,
}

pub struct Created {
    state: SymmetricState,
    ids: Ids,
    intro: [u8; 32],
    ephemeral: [u8; 32],
}

pub struct Responder {
    state: SymmetricState,
    ids: Ids,
    target: Target,
    ephemeral: [u8; 32],
    kem: Option<(MlKem, Vec<u8>)>,
}

impl Initiator {
    /// Use a fresh X25519 secret for every new attempt. A zero token
    /// solicits a Retry without authorizing responder-side key agreement.
    pub fn request(
        target: &Target,
        ids: Ids,
        number: u32,
        token: u64,
        ephemeral: &[u8; 32],
        payload: &[u8],
    ) -> Result<(Self, Vec<u8>)> {
        let overhead = target.overhead(REQUEST)?;
        if payload.len() > MAX_PACKET - overhead {
            return Err(Error::Length);
        }
        validate(REQUEST, payload, None)?;
        let header = target.header(ids, number, REQUEST, token)?;
        let mut state = target.start()?;
        let secret = X25519::new(ephemeral)?;
        let x = secret.public_key()?;
        mix(&mut state, &header, &x, secret.agree(&target.static_key)?)?;
        let mut wire = Vec::with_capacity(overhead + payload.len());
        wire.extend_from_slice(&header);
        wire.extend_from_slice(&x);
        let kem = if let Some((suite, _, _)) = target.kem()? {
            let key = suite.generate()?;
            append(&mut state, &mut wire, key.public_key()?.as_ref())?;
            Some(key)
        } else {
            None
        };
        append(&mut state, &mut wire, payload)?;
        packet::mask(&mut wire, Header::Handshake, &target.intro, &target.intro)?;
        Ok((
            Self {
                state,
                ids,
                target: *target,
                secret,
                kem,
            },
            wire,
        ))
    }

    /// `Ok(None)` when `wire` does not authenticate as this handshake's
    /// SessionCreated. The initiator is left unchanged, so it can still
    /// take the genuine one. An error follows only an authenticated
    /// SessionCreated whose payload is refused.
    pub fn created(&self, wire: &[u8], now: u64) -> Result<Option<(Created, Vec<u8>)>> {
        let Ok((state, ids, y, payload)) = self.open_created(wire) else {
            return Ok(None);
        };
        validate(CREATED, &payload, Some(now))?;
        Ok(Some((
            Created {
                state,
                ids,
                intro: self.target.intro,
                ephemeral: y,
            },
            payload,
        )))
    }

    // Every step works on a copy of the transcript. `mix` replaces the
    // cipher and nonce first, so the copy needs only the chaining key and
    // hash, and the stored state stays as it was after SessionRequest.
    fn open_created(&self, wire: &[u8]) -> Result<(SymmetricState, Ids, [u8; 32], Vec<u8>)> {
        let header_key = self.state.ssu2_header(b"SessCreateHeader")?;
        let wire = unmask(wire, Header::Handshake, &self.target, &header_key)?;
        let (ids, _) = incoming(&self.target, &wire, CREATED)?;
        if ids != self.ids {
            return Err(Error::Header);
        }
        let y = *wire[32..].first_chunk().ok_or(Error::Length)?;
        public(&y)?;
        let mut state = self.state.ratchet_reply();
        mix(&mut state, &wire[..32], &y, self.secret.agree(&y)?)?;
        let mut rest = &wire[64..];
        if let Some(key) = &self.kem {
            let (_, _, size) = self.target.kem()?.ok_or(Error::Version)?;
            let ciphertext = decrypt(&mut state, &mut rest, size + 16)?;
            state.mix_key(key.decapsulate(&ciphertext)?.as_ref())?;
        }
        let n = rest.len();
        let payload = decrypt(&mut state, &mut rest, n)?;
        Ok((state, ids, y, payload))
    }
}

impl Responder {
    pub fn created(
        mut self,
        number: u32,
        ephemeral: &[u8; 32],
        payload: &[u8],
    ) -> Result<(Confirming, Vec<u8>)> {
        let overhead = self.target.overhead(CREATED)?;
        if payload.len() > MAX_PACKET - overhead {
            return Err(Error::Length);
        }
        validate(CREATED, payload, None)?;
        let header_key = self.state.ssu2_header(b"SessCreateHeader")?;
        let header = self.target.header(self.ids, number, CREATED, 0)?;
        let secret = X25519::new(ephemeral)?;
        let y = secret.public_key()?;
        mix(&mut self.state, &header, &y, secret.agree(&self.ephemeral)?)?;
        let mut wire = Vec::with_capacity(overhead + payload.len());
        wire.extend_from_slice(&header);
        wire.extend_from_slice(&y);
        if let Some((suite, peer)) = self.kem {
            let (ciphertext, shared) = suite.encapsulate(&peer)?;
            append(&mut self.state, &mut wire, ciphertext.as_ref())?;
            self.state.mix_key(shared.as_ref())?;
        }
        append(&mut self.state, &mut wire, payload)?;
        packet::mask(
            &mut wire,
            Header::Handshake,
            &self.target.intro,
            &header_key,
        )?;
        let confirm = Confirming::new(self.state, self.ids, self.target.intro, secret)?;
        Ok((confirm, wire))
    }
}
