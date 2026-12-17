// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The fixed-width ciphers I2P uses outside Noise.

use std::hash::Hasher;

use aws_lc_rs::cipher::{
    AES_256, DecryptingKey, DecryptionContext, EncryptingKey, EncryptionContext, UnboundCipherKey,
};
use siphasher::sip::SipHasher24;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CipherError;

/// The output in wire order is both the length mask and the next input.
/// The caller retains the full eight bytes, even though only two mask the length.
pub fn siphash(key: &[u8; 16], previous: &[u8; 8]) -> [u8; 8] {
    let mut hash = SipHasher24::new_with_key(key);
    hash.write(previous);
    hash.finish().to_le_bytes()
}

/// SSU2 header protection and short build records use the raw IETF stream
/// cipher. Refuse a counter wrap before changing a byte.
#[allow(unsafe_code)]
pub fn chacha20(
    key: &[u8; 32],
    nonce: &[u8; 12],
    counter: u32,
    bytes: &mut [u8],
) -> Result<(), CipherError> {
    if bytes.is_empty() {
        return Ok(());
    }
    let last = u32::try_from((bytes.len() - 1) / 64).map_err(|_| CipherError)?;
    counter.checked_add(last).ok_or(CipherError)?;
    let ptr = bytes.as_mut_ptr();
    // SAFETY: AWS-LC permits identical input and output pointers. The slice
    // is exclusively borrowed for the call and the key and nonce have the
    // exact sizes specified by CRYPTO_chacha_20. No pointers are retained.
    unsafe {
        aws_lc_sys::CRYPTO_chacha_20(ptr, ptr, bytes.len(), key.as_ptr(), nonce.as_ptr(), counter);
    }
    Ok(())
}

/// A precomputed AES-256 key for the tunnel layer or NTCP2 obfuscation.
/// No padding is added. The protocol supplies every IV.
pub struct Aes256 {
    encrypt: EncryptingKey,
    decrypt: DecryptingKey,
}

impl Aes256 {
    fn key(key: &[u8; 32]) -> Result<UnboundCipherKey, CipherError> {
        UnboundCipherKey::new(&AES_256, key).map_err(|_| CipherError)
    }

    pub fn cbc(key: &[u8; 32]) -> Result<Self, CipherError> {
        Ok(Self {
            encrypt: EncryptingKey::cbc(Self::key(key)?).map_err(|_| CipherError)?,
            decrypt: DecryptingKey::cbc(Self::key(key)?).map_err(|_| CipherError)?,
        })
    }

    pub fn ecb(key: &[u8; 32]) -> Result<Self, CipherError> {
        Ok(Self {
            encrypt: EncryptingKey::ecb(Self::key(key)?).map_err(|_| CipherError)?,
            decrypt: DecryptingKey::ecb(Self::key(key)?).map_err(|_| CipherError)?,
        })
    }

    /// ECB takes no IV. CBC requires one. A mismatch is an error.
    pub fn encrypt(&self, iv: Option<[u8; 16]>, data: &mut [u8]) -> Result<(), CipherError> {
        let ctx = iv.map_or(EncryptionContext::None, |v| {
            EncryptionContext::Iv128(v.into())
        });
        self.encrypt
            .less_safe_encrypt(data, ctx)
            .map(|_| ())
            .map_err(|_| CipherError)
    }

    pub fn decrypt(&self, iv: Option<[u8; 16]>, data: &mut [u8]) -> Result<(), CipherError> {
        let ctx = iv.map_or(DecryptionContext::None, |v| {
            DecryptionContext::Iv128(v.into())
        });
        self.decrypt
            .decrypt(data, ctx)
            .map(|_| ())
            .map_err(|_| CipherError)
    }
}
