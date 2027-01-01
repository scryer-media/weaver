// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Signing a webhook's message by the Standard Webhooks convention, so that its
//! receiver can tell who sent it and when. The MAC covers the message's id, a
//! `.`, the timestamp in decimal, a `.`, and the body's bytes as sent.

use std::fmt;

use aws_lc_rs::{constant_time, hmac};
use base64::alphabet;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD};
use base64::engine::{DecodePaddingMode, Engine as _};

/// Carries the message's id, the same on every try of one delivery.
pub const ID_HEADER: &str = "webhook-id";
/// Carries the time of this try, in unix seconds.
pub const TIMESTAMP_HEADER: &str = "webhook-timestamp";
/// Carries the scheme's tag, `,`, and the MAC in base64.
pub const SIGNATURE_HEADER: &str = "webhook-signature";
/// The tag of `SignatureScheme::V1`.
pub const SCHEME_V1_TAG: &str = "v1";
/// What a secret may start with, ahead of its base64.
pub const ENCODED_SECRET_PREFIX: &str = "whsec_";

/// The shortest key a secret stands for, in bytes.
pub const MIN_SECRET_BYTES: usize = 16;
/// The longest key a secret stands for, in bytes.
pub const MAX_SECRET_BYTES: usize = 512;

const MAC_BYTES: usize = 32;

/// How a secret is written: the standard alphabet, padded or not.
const SECRET_BASE64: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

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
        write!(f, "{},{}", self.scheme.tag(), STANDARD.encode(self.mac))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SignatureError {
    #[error("the signature is not written as a scheme, ',' and base64")]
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
    #[error("the secret is not base64")]
    NotBase64,
}

/// The bytes a message is signed under.
#[derive(Clone)]
pub struct SigningKey(Vec<u8>);

// Never the key itself.
impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SigningKey")
    }
}

impl SigningKey {
    /// The key `secret` stands for: its base64 decoded, with or without
    /// `whsec_` ahead of it. The bounds are the key's.
    pub fn of(secret: &str) -> Result<Self, SecretError> {
        let encoded = secret.strip_prefix(ENCODED_SECRET_PREFIX).unwrap_or(secret);
        let key = SECRET_BASE64
            .decode(encoded)
            .map_err(|_| SecretError::NotBase64)?;
        if key.len() < MIN_SECRET_BYTES {
            Err(SecretError::TooShort {
                minimum: MIN_SECRET_BYTES,
            })
        } else if key.len() > MAX_SECRET_BYTES {
            Err(SecretError::TooLong {
                maximum: MAX_SECRET_BYTES,
            })
        } else {
            Ok(Self(key))
        }
    }
}

pub fn sign(key: &SigningKey, id: &str, timestamp: u64, body: &[u8]) -> Signature {
    Signature {
        scheme: SignatureScheme::V1,
        mac: hmac_sha256(
            &key.0,
            &[
                id.as_bytes(),
                b".",
                timestamp.to_string().as_bytes(),
                b".",
                body,
            ],
        ),
    }
}

/// Checks the value of a received `SIGNATURE_HEADER`, which holds the one
/// signature `sign` writes. How old a timestamp may be is the receiver's to
/// decide.
pub fn verify(
    key: &SigningKey,
    id: &str,
    timestamp: u64,
    body: &[u8],
    header_value: &str,
) -> Result<(), SignatureError> {
    let (tag, given) = header_value
        .split_once(',')
        .ok_or(SignatureError::Malformed)?;
    let scheme = SignatureScheme::from_tag(tag).ok_or(SignatureError::UnknownScheme)?;
    let mac: [u8; MAC_BYTES] = STANDARD
        .decode(given)
        .ok()
        .and_then(|mac| mac.try_into().ok())
        .ok_or(SignatureError::Malformed)?;
    let expected = match scheme {
        SignatureScheme::V1 => sign(key, id, timestamp, body).mac,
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
