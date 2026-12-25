// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

/// Incoming SessionRequest with only the obfuscated X read.
pub struct Request {
    target: Target,
    suite: Suite,
    x: [u8; 32],
    iv: [u8; 16],
}

impl Request {
    /// The caller must check the 32 encrypted bytes for replay before this call.
    /// A hybrid-capable responder also accepts unmarked classic requests.
    pub fn begin(target: Target, encrypted_x: [u8; 32]) -> Result<Self, Error> {
        let advertised = Suite::new(target.version)?;
        check_key(&target.static_key)?;
        let iv = encrypted_x[16..].try_into().map_err(|_| Error::Length)?;
        let mut x = encrypted_x;
        Aes256::cbc(&target.hash)?.decrypt(Some(target.iv), &mut x)?;
        let suite = if x[31] & 0x80 == 0 {
            Suite(None)
        } else {
            if advertised.0.is_none() {
                return Err(Error::Version);
            }
            x[31] &= 0x7f;
            advertised
        };
        check_key(&x)?;
        Ok(Self {
            target,
            suite,
            x,
            iv,
        })
    }

    /// Remaining fixed bytes of SessionRequest, excluding X and padding.
    pub fn remaining_len(&self) -> usize {
        self.suite.fixed_len(true) - 32
    }

    pub fn read(self, wire: &[u8], local_static: &X25519, now: u32) -> Result<Received, Error> {
        if wire.len() != self.remaining_len() {
            return Err(Error::Length);
        }
        let mut state = self.suite.start(&self.target.static_key);
        state.mix_hash(&self.x);
        state.mix_key(&local_static.agree(&self.x)?[..])?;
        let offset = wire.len() - OPTIONS_FRAME;
        let kem = if let Some(algorithm) = self.suite.0 {
            Some((algorithm, open(&mut state, &wire[..offset])?))
        } else {
            None
        };
        let data = open_options(&mut state, &wire[offset..])?;
        if data[1] != 2 {
            return Err(Error::Version);
        }
        // Both Java and i2pd accept the legacy unspecified network id.
        if data[0] != 0 && data[0] != self.target.network {
            return Err(Error::Network);
        }
        let padding_len = check_options(
            &data,
            now,
            Suite::new(self.target.version)?.padding_limit(true),
        )?;
        let confirmed_len = STATIC_FRAME + usize::from(u16::from_be_bytes([data[4], data[5]]));
        check_payload(
            confirmed_len
                .checked_sub(STATIC_FRAME + TAG)
                .ok_or(Error::Length)?,
        )?;
        Ok(Received {
            request: self,
            state,
            kem,
            padding_len,
            confirmed_len,
        })
    }
}

/// SessionRequest authenticated. The ML-KEM encapsulation is deferred until
/// all request bytes are available.
pub struct Received {
    request: Request,
    state: SymmetricState,
    kem: Option<(MlKem, Vec<u8>)>,
    padding_len: usize,
    confirmed_len: usize,
}

impl Received {
    pub fn padding_len(&self) -> usize {
        self.padding_len
    }

    pub fn respond(
        mut self,
        request_pad: &[u8],
        ephemeral: &[u8; 32],
        now: u32,
        response_pad: &[u8],
    ) -> Result<(Responder, Vec<u8>), Error> {
        let suite = self.request.suite;
        if request_pad.len() != self.padding_len || response_pad.len() > suite.padding_limit(false)
        {
            return Err(Error::Length);
        }
        mix_padding(&mut self.state, request_pad);
        let ephemeral = X25519::new(ephemeral)?;
        let mut y = ephemeral.public_key()?;
        self.state.mix_hash(&y);
        self.state.mix_key(&ephemeral.agree(&self.request.x)?[..])?;
        Aes256::cbc(&self.request.target.hash)?.encrypt(Some(self.request.iv), &mut y)?;

        let mut wire = Vec::with_capacity(suite.fixed_len(false) + response_pad.len());
        wire.extend_from_slice(&y);
        if let Some((algorithm, public)) = self.kem {
            let (ciphertext, secret) = algorithm.encapsulate(&public)?;
            append(&mut self.state, &mut wire, ciphertext.as_ref())?;
            self.state.mix_key(secret.as_ref())?;
        }
        append(
            &mut self.state,
            &mut wire,
            &options(now, response_pad.len()),
        )?;
        mix_padding(&mut self.state, response_pad);
        wire.extend_from_slice(response_pad);
        Ok((
            Responder {
                state: self.state,
                ephemeral,
                confirmed_len: self.confirmed_len,
            },
            wire,
        ))
    }
}

/// SessionCreated sent. Read exactly the declared SessionConfirmed length.
pub struct Responder {
    state: SymmetricState,
    ephemeral: X25519,
    confirmed_len: usize,
}

impl Responder {
    pub fn confirmed_len(&self) -> usize {
        self.confirmed_len
    }

    pub fn finish(mut self, wire: &[u8]) -> Result<Confirmed, Error> {
        if wire.len() != self.confirmed_len {
            return Err(Error::Length);
        }
        let (encrypted_key, encrypted_payload) = wire.split_at(STATIC_FRAME);
        let peer_static = open(&mut self.state, encrypted_key)?
            .try_into()
            .map_err(|_| Error::Length)?;
        check_key(&peer_static)?;
        self.state
            .mix_key(&self.ephemeral.agree(&peer_static)?[..])?;
        let payload = open(&mut self.state, encrypted_payload)?;
        Ok(Confirmed {
            secrets: Secrets::derive(self.state, false)?,
            peer_static,
            payload,
        })
    }
}

/// Authenticated bytes. Verify the RouterInfo, address and static key binding
/// before accepting the connection or processing data frames.
pub struct Confirmed {
    pub secrets: Secrets,
    pub peer_static: [u8; 32],
    pub payload: Vec<u8>,
}
