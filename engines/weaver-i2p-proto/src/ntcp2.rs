// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! NTCP2 XK and hybrid XK handshakes. Each consumed state authenticates
//! a fixed-size read before exposing any length for the next read. All
//! timestamps are Unix seconds, rounded by the caller. Ephemeral inputs
//! must be fresh random secret bytes for every attempt.

use zeroize::Zeroizing;

use crate::cipher::{Aes256, CipherError};
use crate::noise::{CryptoError, MlKem, MlKemKey, SymmetricState, X25519, hkdf_sha256};

const TAG: usize = 16;
const STATIC_FRAME: usize = 32 + TAG;
const OPTIONS_FRAME: usize = 16 + TAG;
// Java InboundEstablishState bounds M3 to 4096 bytes. Its minimum RI
// is 439 bytes, with one length-prefixed RI block and a flags byte.
const PAYLOAD_MIN: usize = 439 + 4;
const PAYLOAD_MAX: usize = 4096 - STATIC_FRAME - TAG;

#[derive(Clone, Copy)]
pub struct Target {
    pub hash: [u8; 32],
    pub iv: [u8; 16],
    pub static_key: [u8; 32],
    /// Advertised transport version, 2 for XK or 3/4/5 for the hybrid suites.
    pub version: u8,
    pub network: u8,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Version,
    Network,
    Length,
    ClockSkew,
    InvalidKey,
    Crypto,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NTCP2 handshake failed ({self:?})")
    }
}

impl std::error::Error for Error {}

impl From<CryptoError> for Error {
    fn from(_: CryptoError) -> Self {
        Self::Crypto
    }
}

impl From<CipherError> for Error {
    fn from(_: CipherError) -> Self {
        Self::Crypto
    }
}

/// Directional data keys and SipHash keys concatenated with their initial IVs.
pub struct Secrets {
    pub send_key: Zeroizing<[u8; 32]>,
    pub recv_key: Zeroizing<[u8; 32]>,
    pub send_sip: Zeroizing<[u8; 24]>,
    pub recv_sip: Zeroizing<[u8; 24]>,
}

impl Secrets {
    fn derive(state: SymmetricState, initiator: bool) -> Result<Self, Error> {
        let ask = state.ask_master()?;
        let mut context = [0; 39];
        context[..32].copy_from_slice(state.handshake_hash());
        context[32..].copy_from_slice(b"siphash");
        let master = hkdf_sha256::<32>(&ask[..], &context, &[])?;
        let sip = hkdf_sha256::<64>(&master[..], &[], &[])?;
        let keys = state.split()?;
        let (send, recv) = if initiator { (0, 32) } else { (32, 0) };
        Ok(Self {
            send_key: extract(&keys, send),
            recv_key: extract(&keys, recv),
            send_sip: extract(&sip, send),
            recv_sip: extract(&sip, recv),
        })
    }
}

fn extract<const N: usize>(keys: &[u8; 64], offset: usize) -> Zeroizing<[u8; N]> {
    let mut out = Zeroizing::new([0; N]);
    out.copy_from_slice(&keys[offset..offset + N]);
    out
}

#[derive(Clone, Copy)]
struct Suite(Option<MlKem>);

impl Suite {
    fn new(version: u8) -> Result<Self, Error> {
        Ok(Self(match version {
            2 => None,
            3 => Some(MlKem::MlKem512),
            4 => Some(MlKem::MlKem768),
            5 => Some(MlKem::MlKem1024),
            _ => return Err(Error::Version),
        }))
    }

    fn start(self, static_key: &[u8; 32]) -> SymmetricState {
        let name: &[u8] = match self.0 {
            None => b"Noise_XKaesobfse+hs2+hs3_25519_ChaChaPoly_SHA256",
            Some(MlKem::MlKem512) => {
                b"Noise_XKhfsaesobfse+hs2+hs3_25519+MLKEM512_ChaChaPoly_SHA256"
            }
            Some(MlKem::MlKem768) => {
                b"Noise_XKhfsaesobfse+hs2+hs3_25519+MLKEM768_ChaChaPoly_SHA256"
            }
            Some(MlKem::MlKem1024) => {
                b"Noise_XKhfsaesobfse+hs2+hs3_25519+MLKEM1024_ChaChaPoly_SHA256"
            }
        };
        let mut state = SymmetricState::new(name);
        state.mix_hash(static_key);
        state
    }

    // X or Y, optional authenticated ML-KEM field, authenticated options.
    fn fixed_len(self, request: bool) -> usize {
        let extra = match self.0 {
            None => 0,
            Some(MlKem::MlKem512) => TAG + if request { 800 } else { 768 },
            Some(MlKem::MlKem768) => TAG + if request { 1184 } else { 1088 },
            Some(MlKem::MlKem1024) => TAG + 1568,
        };
        32 + extra + OPTIONS_FRAME
    }

    // Java EstablishBase reuses the request buffer for incoming padding.
    // OutboundNTCP2State reserves another 64 bytes for hybrid responses.
    // Both sides allow 880 bytes for classic XK.
    fn padding_limit(self, request: bool) -> usize {
        if self.0.is_none() {
            880
        } else {
            self.fixed_len(true) + if request { 0 } else { 64 }
        }
    }
}

fn check_key(key: &[u8; 32]) -> Result<(), Error> {
    if key[31] & 0x80 != 0 || key == &[0; 32] {
        return Err(Error::InvalidKey);
    }
    Ok(())
}

fn mix_padding(state: &mut SymmetricState, padding: &[u8]) {
    if !padding.is_empty() {
        state.mix_hash(padding);
    }
}

fn check_payload(len: usize) -> Result<(), Error> {
    if !(PAYLOAD_MIN..=PAYLOAD_MAX).contains(&len) {
        return Err(Error::Length);
    }
    Ok(())
}

fn options(now: u32, padding: usize) -> [u8; 16] {
    let mut data = [0; 16];
    data[2..4].copy_from_slice(&(padding as u16).to_be_bytes());
    data[8..12].copy_from_slice(&now.to_be_bytes());
    data
}

fn check_options(data: &[u8; 16], now: u32, max_pad: usize) -> Result<usize, Error> {
    let seconds = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);
    if seconds.abs_diff(now) > 60 {
        return Err(Error::ClockSkew);
    }
    let len = usize::from(u16::from_be_bytes([data[2], data[3]]));
    if len > max_pad {
        return Err(Error::Length);
    }
    Ok(len)
}

fn append(state: &mut SymmetricState, out: &mut Vec<u8>, field: &[u8]) -> Result<(), Error> {
    let mut buf = Vec::with_capacity(field.len() + TAG);
    buf.extend_from_slice(field);
    state.encrypt_and_hash(&mut buf)?;
    out.extend_from_slice(&buf);
    Ok(())
}

fn open(state: &mut SymmetricState, wire: &[u8]) -> Result<Vec<u8>, Error> {
    let mut field = wire.to_vec();
    state.decrypt_and_hash(&mut field)?;
    Ok(field)
}

fn open_options(state: &mut SymmetricState, wire: &[u8]) -> Result<[u8; 16], Error> {
    open(state, wire)?.try_into().map_err(|_| Error::Length)
}

mod initiator;
mod responder;
#[cfg(test)]
mod tests;

pub use initiator::{Created, Initiator};
pub use responder::{Confirmed, Received, Request, Responder};
