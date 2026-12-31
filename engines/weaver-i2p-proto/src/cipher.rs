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

#[allow(unsafe_code)]
fn sha256_blocks(state: &mut [u32; 8], blocks: &[[u8; 64]]) {
    if !blocks.is_empty() {
        // SAFETY: AWS-LC updates eight exclusive state words and reads
        // exactly this many contiguous, complete blocks. Neither escapes.
        unsafe {
            aws_lc_sys::SHA256_TransformBlocks(
                state.as_mut_ptr(),
                blocks.as_ptr().cast(),
                blocks.len(),
            );
        }
    }
}

/// Like BitTorrent Merkle parents, use AWS-LC's runtime-selected block
/// transform. These wire checksums only need the first big-endian word.
/// I2NP has no suffix. TunnelData appends the 16-byte IV before padding.
pub(crate) fn checksum_word<const N: usize>(data: &[u8], suffix: &[u8; N]) -> [u8; 4] {
    const { assert!(N == 0 || N == 16) }
    // FIPS 180-4, sections 5.3.3 and 5.1.1.
    let mut state = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];
    let (blocks, tail) = data.as_chunks::<64>();
    sha256_blocks(&mut state, blocks);
    let mut last = [[0u8; 64]; 2];
    let bytes = last.as_flattened_mut();
    let used = tail.len() + N;
    bytes[..tail.len()].copy_from_slice(tail);
    bytes[tail.len()..used].copy_from_slice(suffix);
    bytes[used] = 0x80;
    let count = if used < 56 { 1 } else { 2 };
    let bits = (data.len() as u64 + N as u64) * 8;
    bytes[count * 64 - 8..count * 64].copy_from_slice(&bits.to_be_bytes());
    sha256_blocks(&mut state, &last[..count]);
    state[0].to_be_bytes()
}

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

#[cfg(test)]
#[test]
fn checksum_matches_full_digest_at_every_padding_boundary() {
    use aws_lc_rs::digest::{Context, SHA256, digest};
    let input: Vec<_> = (0..=65535u32)
        .map(|i| (i.wrapping_mul(7919) >> 5) as u8)
        .collect();
    let iv = std::array::from_fn::<_, 16, _>(|i| (i * 13) as u8);
    for n in (0..=2048).chain(65471..=65535) {
        let data = &input[1..=n];
        assert_eq!(
            checksum_word(data, &[]),
            digest(&SHA256, data).as_ref()[..4]
        );
        let mut full = Context::new(&SHA256);
        full.update(data);
        full.update(&iv);
        assert_eq!(checksum_word(data, &iv), full.finish().as_ref()[..4]);
    }
}
