// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Token handling and the pre-DH admission boundary.

use super::*;

fn nonce(header: &[u8]) -> [u8; 12] {
    let mut n = [0; 12];
    for (dst, src) in n[4..8].iter_mut().zip(header[8..12].iter().rev()) {
        *dst = *src;
    }
    n
}

fn control(
    target: &Target,
    ids: Ids,
    number: u32,
    kind: u8,
    token: u64,
    payload: &[u8],
) -> Result<Vec<u8>> {
    if payload.len() > MAX_PACKET - 48 {
        return Err(Error::Length);
    }
    match validate(kind, payload, None) {
        Err(Error::Rejected(_)) if kind == RETRY && token == 0 => {}
        Ok(()) if kind == RETRY && token == 0 => return Err(Error::Token),
        result => result?,
    }
    let header = target.header(ids, number, kind, token)?;
    let mut wire = Vec::with_capacity(48 + payload.len());
    let mut data = Zeroizing::new(Vec::with_capacity(payload.len() + 16));
    data.extend_from_slice(payload);
    ChaChaPoly::new(&target.intro)?.seal(nonce(&header), &header, &mut data)?;
    wire.extend_from_slice(&header);
    wire.extend_from_slice(&data);
    packet::mask(&mut wire, Header::Long, &target.intro, &target.intro)?;
    Ok(wire)
}

fn open(target: &Target, wire: &[u8]) -> Result<Vec<u8>> {
    let (header, body) = wire.split_at_checked(32).ok_or(Error::Length)?;
    let mut payload = body.to_vec();
    ChaChaPoly::new(&target.intro)?.open(nonce(header), header, &mut payload)?;
    Ok(payload)
}

pub fn token_request(target: &Target, ids: Ids, number: u32, payload: &[u8]) -> Result<Vec<u8>> {
    control(target, ids, number, TOKEN, 0, payload)
}

pub fn read_retry(target: &Target, ids: Ids, wire: &[u8], now: u64) -> Result<(u64, Vec<u8>)> {
    let wire = unmask(wire, Header::Long, target, &target.intro)?;
    let (received, token) = incoming(target, &wire, RETRY)?;
    if received != ids {
        return Err(Error::Header);
    }
    let payload = open(target, &wire)?;
    validate(RETRY, &payload, Some(now))?;
    if token == 0 {
        return Err(Error::Token);
    }
    Ok((token, payload))
}

/// The connection IDs and the nonzero token a Session Request offers,
/// read from its long header alone: nothing is decrypted past the header
/// and nothing is allocated. The IDs are those `Initial::ids` reads.
/// Untrusted, for choosing which allowance a datagram spends before it
/// is parsed.
pub fn offered_token(wire: &[u8], target: &Target) -> Option<(Ids, u64)> {
    const LONG: usize = Header::Long.size();
    if !(LONG + packet::SAMPLE..=MAX_PACKET).contains(&wire.len()) {
        return None;
    }
    // The masks read only the header and the trailing sample.
    let mut head = [0; LONG + packet::SAMPLE];
    head[..LONG].copy_from_slice(&wire[..LONG]);
    head[LONG..].copy_from_slice(&wire[wire.len() - packet::SAMPLE..]);
    packet::mask(&mut head, Header::Long, &target.intro, &target.intro).ok()?;
    let request = head[12] == REQUEST
        && (2..=target.version).contains(&head[13])
        && head[14] == target.network
        && head[15] == 0;
    let ids = Ids {
        local: u64::from_be_bytes(*head.first_chunk()?),
        remote: u64::from_be_bytes(*head[16..].first_chunk()?),
    };
    let token = u64::from_be_bytes(*head[24..].first_chunk()?);
    (request && token != 0).then_some((ids, token))
}

/// Untrusted header fields, suitable for token lookup and replay checks.
/// Never send a Retry for type 10 until token_request() has succeeded.
pub struct Initial {
    target: Target,
    ids: Ids,
    token: u64,
    ephemeral: Option<[u8; 32]>,
    wire: Vec<u8>,
}

impl Initial {
    /// Reject unsupported suites and impossible lengths before expensive
    /// key agreement, KEM allocation or challenge issuance.
    pub fn parse(wire: &[u8], target: &Target) -> Result<Self> {
        target.kem()?;
        let mut packet = unmask(wire, Header::Long, target, &target.intro)?;
        let version = packet[13];
        if !(2..=target.version).contains(&version) {
            return Err(Error::Version);
        }
        let target = Target { version, ..*target };
        let kind = packet[12];
        if !matches!(kind, REQUEST | TOKEN) {
            return Err(Error::Header);
        }
        let (ids, token) = incoming(&target, &packet, kind)?;
        let ephemeral = if kind == REQUEST {
            // The first 32 bytes use the same masks for both header forms.
            // A Request also protects X with the following 32 stream bytes.
            packet = unmask(wire, Header::Handshake, &target, &target.intro)?;
            let x = *packet[32..].first_chunk().ok_or(Error::Length)?;
            public(&x)?;
            Some(x)
        } else {
            packet = open(&target, &packet)?;
            validate(TOKEN, &packet, None)?;
            None
        };
        Ok(Self {
            target,
            ids,
            token,
            ephemeral,
            wire: packet,
        })
    }

    pub fn ids(&self) -> Ids {
        self.ids
    }
    pub fn version(&self) -> u8 {
        self.target.version
    }
    pub fn token(&self) -> u64 {
        self.token
    }
    pub fn ephemeral(&self) -> Option<[u8; 32]> {
        self.ephemeral
    }

    pub fn token_request(&self, now: u64) -> Result<Vec<u8>> {
        if self.ephemeral.is_some() {
            return Err(Error::Header);
        }
        validate(TOKEN, &self.wire, Some(now))?;
        Ok(self.wire.clone())
    }

    /// A token of zero is reserved for a terminating Retry.
    pub fn retry(&self, number: u32, token: u64, payload: &[u8]) -> Result<Vec<u8>> {
        control(&self.target, self.ids, number, RETRY, token, payload)
    }

    /// Supply the non-expired token for this source IP and port, never
    /// the untrusted token read out of the packet itself.
    pub fn accept(
        self,
        local: &X25519,
        expected_token: u64,
        now: u64,
    ) -> Result<(Responder, Vec<u8>)> {
        let x = self.ephemeral.ok_or(Error::Header)?;
        if expected_token == 0 || expected_token != self.token {
            return Err(Error::Token);
        }
        if local.public_key()? != self.target.static_key {
            return Err(Error::Key);
        }
        let mut state = self.target.start()?;
        mix(&mut state, &self.wire[..32], &x, local.agree(&x)?)?;
        let mut rest = &self.wire[64..];
        let kem = if let Some((suite, size, _)) = self.target.kem()? {
            let public = decrypt(&mut state, &mut rest, size + 16)?;
            Some((suite, public))
        } else {
            None
        };
        let n = rest.len();
        let payload = decrypt(&mut state, &mut rest, n)?;
        validate(REQUEST, &payload, Some(now))?;
        Ok((
            Responder {
                state,
                ids: self.ids,
                target: self.target,
                ephemeral: x,
                kem,
            },
            payload,
        ))
    }
}
