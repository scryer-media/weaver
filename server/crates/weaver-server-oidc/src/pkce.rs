// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proof Key for Code Exchange (RFC 7636), S256 only, and the random values a
// sign-in is made of.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::error::OidcError;
use crate::secret::Secret;

// 32 bytes give the 43-character minimum length with 256 bits of entropy
// (RFC 7636 section 7.1).
const VERIFIER_RANDOM_BYTES: usize = 32;

// The `code_challenge_method` value for S256.
pub const S256: &str = "S256";

// The operating system could not supply random bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RandomUnavailable;

// Where the unguessable values come from.
pub trait RandomSource: Send + Sync {
    fn fill(&self, buffer: &mut [u8]) -> Result<(), RandomUnavailable>;
}

// The operating system's generator.
#[derive(Debug, Clone, Copy, Default)]
pub struct OsRandom;

impl RandomSource for OsRandom {
    fn fill(&self, buffer: &mut [u8]) -> Result<(), RandomUnavailable> {
        getrandom::fill(buffer).map_err(|_| RandomUnavailable)
    }
}

// Draws a new code verifier: 43 base64url characters.
pub fn generate_verifier(random: &dyn RandomSource) -> Result<Secret, OidcError> {
    random_urlsafe(random, VERIFIER_RANDOM_BYTES).map(Secret::new)
}

// The S256 challenge of `verifier`: base64url(SHA-256(verifier)).
pub fn s256_challenge(verifier: &str) -> String {
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(digest.as_ref())
}

// `bytes` random bytes, base64url without padding. No bytes, no value.
pub fn random_urlsafe(random: &dyn RandomSource, bytes: usize) -> Result<String, OidcError> {
    let mut buffer = vec![0_u8; bytes];
    random
        .fill(&mut buffer)
        .map_err(|RandomUnavailable| OidcError::RandomUnavailable)?;
    Ok(URL_SAFE_NO_PAD.encode(buffer))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NoRandom;

    impl RandomSource for NoRandom {
        fn fill(&self, _: &mut [u8]) -> Result<(), RandomUnavailable> {
            Err(RandomUnavailable)
        }
    }

    #[test]
    fn rfc7636_appendix_b_example() {
        assert_eq!(
            s256_challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn generated_verifiers_are_valid_and_distinct() {
        let a = generate_verifier(&OsRandom).unwrap();
        let b = generate_verifier(&OsRandom).unwrap();
        assert_eq!(a.expose().len(), 43);
        assert!(
            a.expose()
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        );
        assert_ne!(a.expose(), b.expose());
    }

    #[test]
    fn no_random_bytes_means_no_verifier() {
        assert_eq!(
            generate_verifier(&NoRandom).unwrap_err(),
            OidcError::RandomUnavailable
        );
    }
}
