// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Signing a webhook's body, so that its receiver can tell who sent it and
//! when. The MAC covers the timestamp in decimal, a `.`, and the body's bytes
//! as sent.

use std::fmt;

use aws_lc_rs::{constant_time, hmac};

/// Carries the time of signing, in unix seconds.
pub const TIMESTAMP_HEADER: &str = "X-Weaver-Timestamp";
/// Carries the scheme's tag, `=`, and the MAC in lowercase hex.
pub const SIGNATURE_HEADER: &str = "X-Weaver-Signature";
/// The tag of `SignatureScheme::V1`.
pub const SCHEME_V1_TAG: &str = "v1";

/// The shortest secret, in bytes.
pub const MIN_SECRET_BYTES: usize = 16;
/// The longest secret, in bytes.
pub const MAX_SECRET_BYTES: usize = 512;

const MAC_BYTES: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignatureScheme {
    /// HMAC-SHA-256.
    V1,
}

impl SignatureScheme {
    pub fn tag(self) -> &'static str {
        match self {
            SignatureScheme::V1 => SCHEME_V1_TAG,
        }
    }

    pub fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            SCHEME_V1_TAG => Some(SignatureScheme::V1),
            _ => None,
        }
    }
}

/// A body's signature. Displays as the value of `SIGNATURE_HEADER`.
#[derive(Debug, Clone, Copy)]
pub struct Signature {
    scheme: SignatureScheme,
    mac: [u8; MAC_BYTES],
}

impl fmt::Display for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.scheme.tag(), hex::encode(self.mac))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SignatureError {
    #[error("the signature is not written as a scheme, '=' and lowercase hex")]
    Malformed,
    #[error("the signature's scheme is not known")]
    UnknownScheme,
    #[error("the signature does not match")]
    Mismatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SecretError {
    #[error("the secret is shorter than {minimum} bytes")]
    TooShort { minimum: usize },
    #[error("the secret is longer than {maximum} bytes")]
    TooLong { maximum: usize },
}

/// Checks a secret's length, before it is saved or signed with.
pub fn validate_secret(secret: &[u8]) -> Result<(), SecretError> {
    if secret.len() < MIN_SECRET_BYTES {
        Err(SecretError::TooShort {
            minimum: MIN_SECRET_BYTES,
        })
    } else if secret.len() > MAX_SECRET_BYTES {
        Err(SecretError::TooLong {
            maximum: MAX_SECRET_BYTES,
        })
    } else {
        Ok(())
    }
}

pub fn sign(secret: &[u8], timestamp: u64, body: &[u8]) -> Signature {
    Signature {
        scheme: SignatureScheme::V1,
        mac: hmac_sha256(secret, &[timestamp.to_string().as_bytes(), b".", body]),
    }
}

/// Checks the value of a received `SIGNATURE_HEADER`. How old a timestamp may
/// be is the receiver's to decide.
pub fn verify(
    secret: &[u8],
    timestamp: u64,
    body: &[u8],
    header_value: &str,
) -> Result<(), SignatureError> {
    let (tag, given) = header_value
        .split_once('=')
        .ok_or(SignatureError::Malformed)?;
    let scheme = SignatureScheme::from_tag(tag).ok_or(SignatureError::UnknownScheme)?;
    let mut mac = [0; MAC_BYTES];
    if given.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(SignatureError::Malformed);
    }
    hex::decode_to_slice(given, &mut mac).map_err(|_| SignatureError::Malformed)?;
    let expected = match scheme {
        SignatureScheme::V1 => sign(secret, timestamp, body).mac,
    };
    constant_time::verify_slices_are_equal(&expected, &mac).map_err(|_| SignatureError::Mismatch)
}

/// The HMAC-SHA-256 of `parts`, end to end.
pub(crate) fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; MAC_BYTES] {
    let mut context = hmac::Context::with_key(&hmac::Key::new(hmac::HMAC_SHA256, key));
    for part in parts {
        context.update(part);
    }
    let mut mac = [0; MAC_BYTES];
    mac.copy_from_slice(context.sign().as_ref());
    mac
}
