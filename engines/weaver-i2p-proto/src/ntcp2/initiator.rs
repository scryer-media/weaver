// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

/// SessionRequest sent. The peer must answer with the suite advertised in
/// its router record. A failed hybrid handshake cannot retry as classic XK.
pub struct Initiator {
    suite: Suite,
    state: SymmetricState,
    ephemeral: X25519,
    kem: Option<MlKemKey>,
    hash: [u8; 32],
    iv: [u8; 16],
    payload_len: usize,
}

impl Initiator {
    /// payload_len is the plaintext size of SessionConfirmed part two.
    pub fn start(
        target: Target,
        ephemeral: &[u8; 32],
        now: u32,
        pad: &[u8],
        payload_len: usize,
    ) -> Result<(Self, Vec<u8>), Error> {
        let suite = Suite::new(target.version)?;
        check_payload(payload_len)?;
        if pad.len() > suite.padding_limit(true) {
            return Err(Error::Length);
        }
        check_key(&target.static_key)?;
        let ephemeral = X25519::new(ephemeral)?;
        let mut x = ephemeral.public_key()?;
        let mut state = suite.start(&target.static_key);
        state.mix_hash(&x);
        state.mix_key(&ephemeral.agree(&target.static_key)?[..])?;

        // The marker is inside the AES envelope but outside the Noise hash.
        if suite.0.is_some() {
            x[31] |= 0x80;
        }
        Aes256::cbc(&target.hash)?.encrypt(Some(target.iv), &mut x)?;
        let iv = x[16..].try_into().map_err(|_| Error::Length)?;
        let mut wire = Vec::with_capacity(suite.fixed_len(true) + pad.len());
        wire.extend_from_slice(&x);
        let kem = if let Some(algorithm) = suite.0 {
            let key = algorithm.generate()?;
            append(&mut state, &mut wire, key.public_key()?.as_ref())?;
            Some(key)
        } else {
            None
        };

        let mut data = options(now, pad.len());
        data[0] = target.network;
        data[1] = 2;
        data[4..6].copy_from_slice(&((payload_len + TAG) as u16).to_be_bytes());
        append(&mut state, &mut wire, &data)?;
        mix_padding(&mut state, pad);
        wire.extend_from_slice(pad);
        Ok((
            Self {
                suite,
                state,
                ephemeral,
                kem,
                hash: target.hash,
                iv,
                payload_len,
            },
            wire,
        ))
    }

    /// Read this many bytes for SessionCreated, before its padding.
    pub fn created_len(&self) -> usize {
        self.suite.fixed_len(false)
    }

    pub fn read_created(mut self, wire: &[u8], now: u32) -> Result<Created, Error> {
        if wire.len() != self.created_len() {
            return Err(Error::Length);
        }
        let mut y: [u8; 32] = wire[..32].try_into().map_err(|_| Error::Length)?;
        Aes256::cbc(&self.hash)?.decrypt(Some(self.iv), &mut y)?;
        check_key(&y)?;
        self.state.mix_hash(&y);
        self.state.mix_key(&self.ephemeral.agree(&y)?[..])?;
        let offset = wire.len() - OPTIONS_FRAME;
        if let Some(key) = self.kem {
            let ciphertext = open(&mut self.state, &wire[32..offset])?;
            self.state.mix_key(key.decapsulate(&ciphertext)?.as_ref())?;
        }
        let data = open_options(&mut self.state, &wire[offset..])?;
        let padding_len = check_options(&data, now, self.suite.padding_limit(false))?;
        Ok(Created {
            state: self.state,
            y,
            padding_len,
            payload_len: self.payload_len,
        })
    }
}

/// SessionCreated authenticated. Read its exact padding before sending M3.
pub struct Created {
    state: SymmetricState,
    y: [u8; 32],
    padding_len: usize,
    payload_len: usize,
}

impl Created {
    pub fn padding_len(&self) -> usize {
        self.padding_len
    }

    pub fn confirm(
        mut self,
        pad: &[u8],
        local_static: &X25519,
        payload: &[u8],
    ) -> Result<(Secrets, Vec<u8>), Error> {
        if pad.len() != self.padding_len || payload.len() != self.payload_len {
            return Err(Error::Length);
        }
        mix_padding(&mut self.state, pad);
        let mut wire = Vec::with_capacity(STATIC_FRAME + payload.len() + TAG);
        append(&mut self.state, &mut wire, &local_static.public_key()?)?;
        self.state.mix_key(&local_static.agree(&self.y)?[..])?;
        append(&mut self.state, &mut wire, payload)?;
        Ok((Secrets::derive(self.state, true)?, wire))
    }
}
