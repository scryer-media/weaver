// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P Noise primitives shared by link and end-to-end handshakes.
//! The pattern chooses which fields to mix and in what order.

use aws_lc_rs::{aead, agreement, digest, hkdf};
use zeroize::{Zeroize, Zeroizing};

mod mlkem;
pub use mlkem::MlKem;
pub(crate) use mlkem::MlKemKey;

#[cfg(test)]
mod tests;

/// A rejected key, malformed input, failed authentication or provider error.
/// No key material or peer-controlled bytes escape in diagnostics.
#[derive(Debug, PartialEq, Eq)]
pub struct CryptoError;

impl From<aws_lc_rs::error::Unspecified> for CryptoError {
    fn from(_: aws_lc_rs::error::Unspecified) -> Self {
        Self
    }
}

impl From<aws_lc_rs::error::KeyRejected> for CryptoError {
    fn from(_: aws_lc_rs::error::KeyRejected) -> Self {
        Self
    }
}

/// X25519 uses the caller's random bytes, including in deterministic tests.
pub struct X25519(agreement::PrivateKey);

impl X25519 {
    pub fn new(secret: &[u8; 32]) -> Result<Self, CryptoError> {
        Ok(Self(agreement::PrivateKey::from_private_key(
            &agreement::X25519,
            secret,
        )?))
    }

    pub fn public_key(&self) -> Result<[u8; 32], CryptoError> {
        self.0
            .compute_public_key()?
            .as_ref()
            .try_into()
            .map_err(|_| CryptoError)
    }

    /// The provider refuses an all-zero shared secret.
    pub(crate) fn agree(&self, peer: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
        let public = agreement::UnparsedPublicKey::new(&agreement::X25519, peer);
        agreement::agree(&self.0, public, CryptoError, |bytes| {
            let mut secret = Zeroizing::new([0; 32]);
            secret.copy_from_slice(bytes);
            Ok(secret)
        })
    }
}

struct OutputLength(usize);

impl hkdf::KeyType for OutputLength {
    fn len(&self) -> usize {
        self.0
    }
}

/// RFC 5869 extract and expand. The output size is selected by the protocol.
pub fn hkdf_sha256<const N: usize>(
    salt: &[u8],
    input: &[u8],
    info: &[u8],
) -> Result<Zeroizing<[u8; N]>, CryptoError> {
    let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, salt);
    let prk = salt.extract(input);
    let mut output = Zeroizing::new([0; N]);
    prk.expand(&[info], OutputLength(N))?
        .fill(&mut output[..])?;
    Ok(output)
}

/// ChaCha20-Poly1305 with the IETF 96-bit nonce and a 16-byte tag.
pub struct ChaChaPoly(aead::LessSafeKey);

impl ChaChaPoly {
    pub fn new(key: &[u8; 32]) -> Result<Self, CryptoError> {
        let key = aead::UnboundKey::new(&aead::CHACHA20_POLY1305, key)?;
        Ok(Self(aead::LessSafeKey::new(key)))
    }

    /// Appends the authentication tag. Each nonce must be unique under this key.
    pub fn seal(&self, nonce: [u8; 12], aad: &[u8], data: &mut Vec<u8>) -> Result<(), CryptoError> {
        self.0.seal_in_place_append_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad),
            data,
        )?;
        Ok(())
    }

    /// Seal a subslice in place. The caller appends the tag and must supply
    /// a unique nonce for each use of this key.
    pub(crate) fn seal_detached(
        &self,
        nonce: [u8; 12],
        aad: &[u8],
        data: &mut [u8],
    ) -> Result<aead::Tag, CryptoError> {
        Ok(self.0.seal_in_place_separate_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad),
            data,
        )?)
    }

    /// Wipes the buffer on failure, including any unauthenticated plaintext.
    pub fn open(&self, nonce: [u8; 12], aad: &[u8], data: &mut Vec<u8>) -> Result<(), CryptoError> {
        match self.0.open_in_place(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad),
            data,
        ) {
            Ok(plaintext) => {
                let len = plaintext.len();
                data.truncate(len);
                Ok(())
            }
            Err(_) => {
                data.zeroize();
                Err(CryptoError)
            }
        }
    }
}

fn hash(prefix: &[u8], data: &[u8]) -> [u8; 32] {
    let mut context = digest::Context::new(&digest::SHA256);
    context.update(prefix);
    context.update(data);
    context
        .finish()
        .as_ref()
        .try_into()
        .expect("SHA-256 length")
}

/// Noise N: one message to a known static key.
pub(crate) const NOISE_N: &[u8] = b"Noise_N_25519_ChaChaPoly_SHA256";

/// Seal `payload` in place to `recipient` as a [`NOISE_N`] message. Returns
/// the ephemeral public key sent in front of it and the state after it.
pub(crate) fn seal_n(
    recipient: &[u8; 32],
    ephemeral: &[u8; 32],
    payload: &mut Vec<u8>,
) -> Result<([u8; 32], SymmetricState), CryptoError> {
    let secret = X25519::new(ephemeral)?;
    let public = secret.public_key()?;
    let mut state = SymmetricState::new(NOISE_N);
    state.mix_hash(recipient);
    state.mix_hash(&public);
    state.mix_key(&secret.agree(recipient)?[..])?;
    state.encrypt_and_hash(payload)?;
    Ok((public, state))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SectionError {
    /// The message ends before the section does.
    Length,
    Crypto,
}

impl From<CryptoError> for SectionError {
    fn from(_: CryptoError) -> Self {
        Self::Crypto
    }
}

/// The chaining key, handshake hash and current keyed cipher. Cleartext
/// fields use mix_hash directly. Sealing and opening require a prior MixKey.
pub(crate) struct SymmetricState {
    chain: Zeroizing<[u8; 32]>,
    hash: [u8; 32],
    key: Option<ChaChaPoly>,
    counter: u64,
}

impl SymmetricState {
    /// I2P uses an empty prologue. The caller mixes the pre-message keys next.
    pub fn new(protocol_name: &[u8]) -> Self {
        let mut chain = Zeroizing::new([0; 32]);
        if protocol_name.len() <= chain.len() {
            chain[..protocol_name.len()].copy_from_slice(protocol_name);
        } else {
            *chain = hash(&[], protocol_name);
        }
        Self {
            hash: hash(&chain[..], &[]),
            chain,
            key: None,
            counter: 0,
        }
    }

    pub fn handshake_hash(&self) -> &[u8; 32] {
        &self.hash
    }

    pub fn mix_hash(&mut self, field: &[u8]) {
        self.hash = hash(&self.hash, field);
    }

    pub fn mix_key(&mut self, secret: &[u8]) -> Result<(), CryptoError> {
        // Both X25519 and each ML-KEM parameter set produce 32 bytes.
        if secret.len() != 32 {
            return Err(CryptoError);
        }
        let next = hkdf_sha256::<64>(&self.chain[..], secret, &[])?;
        let key = ChaChaPoly::new(next[32..].try_into().map_err(|_| CryptoError)?)?;
        self.chain.copy_from_slice(&next[..32]);
        self.key = Some(key);
        self.counter = 0;
        Ok(())
    }

    fn nonce(&self) -> Result<[u8; 12], CryptoError> {
        // Noise reserves the last nonce for Rekey.
        if self.counter == u64::MAX {
            return Err(CryptoError);
        }
        let mut nonce = [0; 12];
        nonce[4..].copy_from_slice(&self.counter.to_le_bytes());
        Ok(nonce)
    }

    pub fn encrypt_and_hash(&mut self, data: &mut Vec<u8>) -> Result<(), CryptoError> {
        let key = self.key.as_ref().ok_or(CryptoError)?;
        key.seal(self.nonce()?, &self.hash, data)?;
        self.counter += 1;
        self.mix_hash(data);
        Ok(())
    }

    pub fn decrypt_and_hash(&mut self, data: &mut Vec<u8>) -> Result<(), CryptoError> {
        let key = self.key.as_ref().ok_or(CryptoError)?;
        let nonce = self.nonce()?;
        // Hash ciphertext and tag before in-place decryption, but only commit
        // that hash and consume a nonce once authentication succeeds.
        let next = hash(&self.hash, data);
        key.open(nonce, &self.hash, data)?;
        self.counter += 1;
        self.hash = next;
        Ok(())
    }

    /// Append `clear` to `wire` as one sealed section.
    pub(crate) fn seal_section(
        &mut self,
        wire: &mut Vec<u8>,
        clear: &[u8],
    ) -> Result<(), CryptoError> {
        let mut section = Zeroizing::new(Vec::with_capacity(clear.len() + 16));
        section.extend_from_slice(clear);
        self.encrypt_and_hash(&mut section)?;
        wire.extend_from_slice(&section);
        Ok(())
    }

    /// Open the sealed section of `size` bytes `wire` starts with, and
    /// move `wire` past it.
    pub(crate) fn open_section(
        &mut self,
        wire: &mut &[u8],
        size: usize,
    ) -> Result<Zeroizing<Vec<u8>>, SectionError> {
        let (section, remaining) = wire.split_at_checked(size).ok_or(SectionError::Length)?;
        let mut clear = Zeroizing::new(section.to_vec());
        self.decrypt_and_hash(&mut clear)?;
        *wire = remaining;
        Ok(clear)
    }

    /// Start each reply from the same authenticated transcript. Never copy
    /// the old cipher or its nonce. The reply must mix in a new DH first.
    pub(crate) fn ratchet_reply(&self) -> Self {
        Self {
            chain: self.chain.clone(),
            hash: self.hash,
            key: None,
            counter: 0,
        }
    }

    pub(crate) fn ratchet_root(&self) -> &[u8; 32] {
        &self.chain
    }

    /// The second half of an SSU2 handshake header uses a labeled key
    /// derived before either peer advances the Noise chaining key again.
    pub(crate) fn ssu2_header(&self, label: &[u8]) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
        self.key.as_ref().ok_or(CryptoError)?;
        hkdf_sha256(&self.chain[..], &[], label)
    }

    /// Start the short build key schedule after authenticating the record.
    pub(crate) fn build_reply(&self) -> Result<Zeroizing<[u8; 64]>, CryptoError> {
        self.key.as_ref().ok_or(CryptoError)?;
        hkdf_sha256(&self.chain[..], &[], b"SMTunnelReplyKey")
    }

    /// Derive the additional symmetric key without exporting the chaining key.
    pub(crate) fn ask_master(&self) -> Result<Zeroizing<[u8; 32]>, CryptoError> {
        self.key.as_ref().ok_or(CryptoError)?;
        hkdf_sha256(&self.chain[..], &[], b"ask")
    }

    /// Initiator-to-responder key followed by responder-to-initiator key.
    pub fn split(self) -> Result<Zeroizing<[u8; 64]>, CryptoError> {
        self.key.ok_or(CryptoError)?;
        hkdf_sha256(&self.chain[..], &[], &[])
    }
}
