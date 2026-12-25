// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SessionConfirmed is one authenticated Noise message. Only its outer
//! short header is repeated and protected separately for each fragment.

use super::*;
use packet::MAX_PAYLOAD;

const FRAGMENTS: usize = 15;
const STATIC: usize = 48;
const OVERHEAD: usize = STATIC + 16;

impl Created {
    /// Encrypt the complete RouterInfo block once and then fragment it.
    /// max_datagram is the available UDP payload after IP and UDP headers.
    pub fn confirm(
        mut self,
        local: &X25519,
        payload: &[u8],
        max_datagram: usize,
    ) -> Result<(Secrets, Vec<Vec<u8>>)> {
        if payload.len() > MAX_PAYLOAD || max_datagram < 40 {
            return Err(Error::Length);
        }
        validate(CONFIRMED, payload, None)?;
        let capacity = max_datagram.min(MAX_PACKET) - 16;
        let total = payload.len() + OVERHEAD;
        let count = total.div_ceil(capacity);
        if count > FRAGMENTS || total < count * 24 {
            return Err(Error::Length);
        }
        let header = packet::short_header(self.ids.remote, 0, CONFIRMED, count as u8);
        let second = self.state.ssu2_header(b"SessionConfirmed")?;
        self.state.mix_hash(&header);
        let mut body = Vec::with_capacity(total);
        append(&mut self.state, &mut body, &local.public_key()?)?;
        self.state.mix_key(&local.agree(&self.ephemeral)?[..])?;
        append(&mut self.state, &mut body, payload)?;

        let mut datagrams = Vec::with_capacity(count);
        let mut remaining = body.as_slice();
        for i in 0..count {
            // Every header mask needs 24 bytes from its own fragment.
            let size = capacity.min(remaining.len() - (count - i - 1) * 24);
            let (chunk, rest) = remaining.split_at(size);
            let mut wire = Vec::with_capacity(16 + size);
            wire.extend_from_slice(&header);
            wire[13] |= (i as u8) << 4;
            wire.extend_from_slice(chunk);
            packet::mask(&mut wire, Header::Short, &self.intro, &second)?;
            datagrams.push(wire);
            remaining = rest;
        }
        Ok((Secrets::derive(self.state, true)?, datagrams))
    }
}

/// The router must verify the RouterInfo and its binding to peer_static,
/// source address and network before using these data phase keys.
pub struct Confirmed {
    pub secrets: Secrets,
    pub peer_static: [u8; 32],
    pub payload: Vec<u8>,
}

pub struct Confirming {
    state: Option<(SymmetricState, X25519)>,
    ids: Ids,
    intro: [u8; 32],
    second: Key,
    count: usize,
    size: usize,
    header: [u8; 16],
    parts: [Option<Vec<u8>>; FRAGMENTS],
}

impl Confirming {
    pub(super) fn new(
        state: SymmetricState,
        ids: Ids,
        intro: [u8; 32],
        secret: X25519,
    ) -> Result<Self> {
        let second = state.ssu2_header(b"SessionConfirmed")?;
        Ok(Self {
            state: Some((state, secret)),
            ids,
            intro,
            second,
            count: 0,
            size: 0,
            header: [0; 16],
            parts: std::array::from_fn(|_| None),
        })
    }

    /// Fragments may arrive in any order. Retransmissions must be byte
    /// identical and never consume a second slot. A complete transcript
    /// is used only once, including on authentication failure.
    pub fn push(&mut self, wire: &[u8]) -> Result<Option<Confirmed>> {
        if self.state.is_none() {
            return Err(Error::Complete);
        }
        if !(40..=MAX_PACKET).contains(&wire.len()) {
            return Err(Error::Length);
        }
        let mut fragment = wire.to_vec();
        packet::mask(&mut fragment, Header::Short, &self.intro, &self.second)?;
        let (header, body) = fragment.split_first_chunk::<16>().ok_or(Error::Length)?;
        if header[..8] != self.ids.local.to_be_bytes()
            || header[8..12] != [0; 4]
            || header[12] != CONFIRMED
            || header[14..] != [0; 2]
        {
            return Err(Error::Header);
        }
        let index = usize::from(header[13] >> 4);
        let count = usize::from(header[13] & 15);
        if index >= count || (self.count != 0 && count != self.count) {
            return Err(Error::Fragment);
        }
        if let Some(saved) = &self.parts[index] {
            if saved != body {
                return Err(Error::Fragment);
            }
            return Ok(None);
        }
        if self.size + body.len() > MAX_PAYLOAD + OVERHEAD {
            return Err(Error::Length);
        }
        if index == 0 {
            self.header = *header;
        }
        self.count = count;
        self.size += body.len();
        self.parts[index] = Some(body.to_vec());
        if self.parts[..count].iter().any(Option::is_none) {
            return Ok(None);
        }

        let (mut state, secret) = self.state.take().ok_or(Error::Complete)?;
        let mut full = Vec::with_capacity(self.size);
        for part in &mut self.parts[..count] {
            full.extend_from_slice(&part.take().ok_or(Error::Fragment)?);
        }
        state.mix_hash(&self.header);
        let mut rest = &full[..];
        let peer_static: [u8; 32] = decrypt(&mut state, &mut rest, STATIC)?[..]
            .try_into()
            .map_err(|_| Error::Key)?;
        public(&peer_static)?;
        state.mix_key(&secret.agree(&peer_static)?[..])?;
        let n = rest.len();
        let payload = decrypt(&mut state, &mut rest, n)?;
        validate(CONFIRMED, &payload, None)?;
        Ok(Some(Confirmed {
            secrets: Secrets::derive(state, false)?,
            peer_static,
            payload,
        }))
    }
}
