// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::signature::{MAX_SECRET_BYTES, MIN_SECRET_BYTES, hmac_sha256};
use crate::{SecretError, SignatureError, SignatureScheme, sign, validate_secret, verify};

const SECRET: &[u8] = b"0123456789abcdef";

/// RFC 4231, section 4: key, data, HMAC-SHA-256. Case 5 publishes only the
/// first 16 bytes.
#[test]
fn the_mac_matches_the_published_vectors() {
    let counting: Vec<u8> = (1..=25).collect();
    let vectors: [(&[u8], &[u8], &str); 7] = [
        (
            &[0x0b; 20],
            b"Hi There",
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
        ),
        (
            b"Jefe",
            b"what do ya want for nothing?",
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
        ),
        (
            &[0xaa; 20],
            &[0xdd; 50],
            "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe",
        ),
        (
            &counting,
            &[0xcd; 50],
            "82558a389a443c0ea4cc819899f2083a85f0faa3e578f8077a2e3ff46729665b",
        ),
        (
            &[0x0c; 20],
            b"Test With Truncation",
            "a3b6167473100ee06e0c796c2955552b",
        ),
        (
            &[0xaa; 131],
            b"Test Using Larger Than Block-Size Key - Hash Key First",
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
        ),
        (
            &[0xaa; 131],
            b"This is a test using a larger than block-size key and a larger than block-size \
              data. The key needs to be hashed before being used by the HMAC algorithm.",
            "9b09ffa71b942fcb27635fbcd5b0e944bfdc63644f0713938a7f51535c3a35e2",
        ),
    ];
    for (case, (key, data, expected)) in vectors.into_iter().enumerate() {
        let whole = hex::encode(hmac_sha256(key, &[data]));
        assert_eq!(&whole[..expected.len()], expected, "case {}", case + 1);
        let (head, tail) = data.split_at(3);
        assert_eq!(hex::encode(hmac_sha256(key, &[head, tail])), whole);
    }
}

#[test]
fn a_signature_covers_the_timestamp_a_dot_and_the_body() {
    for (timestamp, body) in [
        (0, &b""[..]),
        (1_700_000_000, b"{\"event\":\"done\"}"),
        (u64::MAX, &[0, 0xff, b'.', b'\n']),
    ] {
        let mut second = Hmac::<Sha256>::new_from_slice(SECRET).unwrap();
        second.update(format!("{timestamp}.").as_bytes());
        second.update(body);
        let expected = format!("v1={}", hex::encode(second.finalize().into_bytes()));

        let value = sign(SECRET, timestamp, body).to_string();
        assert_eq!(value, expected);
        assert_eq!(verify(SECRET, timestamp, body, &value), Ok(()));
    }
}

#[test]
fn verify_names_what_is_wrong() {
    let value = sign(SECRET, 1_700_000_000, b"body").to_string();
    let check = |value: &str| verify(SECRET, 1_700_000_000, b"body", value);

    for (secret, timestamp, body) in [
        (&b"0123456789abcdeF"[..], 1_700_000_000, &b"body"[..]),
        (SECRET, 1_700_000_001, b"body"),
        (SECRET, 1_700_000_000, b"bodY"),
        (SECRET, 1_700_000_000, b""),
    ] {
        assert_eq!(
            verify(secret, timestamp, body, &value),
            Err(SignatureError::Mismatch)
        );
    }
    let zeros = format!("v1={}", "0".repeat(64));
    assert_eq!(check(&zeros), Err(SignatureError::Mismatch));

    assert_eq!(
        check(&value.replace("v1=", "v2=")),
        Err(SignatureError::UnknownScheme)
    );
    assert_eq!(
        check(&value.replace("v1=", "V1=")),
        Err(SignatureError::UnknownScheme)
    );
    for malformed in [
        "",
        "v1",
        "v1=",
        "v1=zz",
        &value[3..],
        &value[..value.len() - 1],
        &value[..value.len() - 2],
        &format!("{value}00"),
        &format!("{value} "),
        &format!("v1={}", "A".repeat(64)),
    ] {
        assert_eq!(
            check(malformed),
            Err(SignatureError::Malformed),
            "{malformed:?}"
        );
    }
}

#[test]
fn a_scheme_has_one_tag() {
    assert_eq!(SignatureScheme::V1.tag(), "v1");
    assert_eq!(SignatureScheme::from_tag("v1"), Some(SignatureScheme::V1));
    assert_eq!(SignatureScheme::from_tag("v2"), None);
}

#[test]
fn a_secret_is_bounded() {
    let secret = [b's'; MAX_SECRET_BYTES + 1];
    assert_eq!(validate_secret(&secret[..MIN_SECRET_BYTES]), Ok(()));
    assert_eq!(validate_secret(&secret[..MAX_SECRET_BYTES]), Ok(()));
    assert_eq!(
        validate_secret(&secret[..MIN_SECRET_BYTES - 1]),
        Err(SecretError::TooShort {
            minimum: MIN_SECRET_BYTES
        })
    );
    assert_eq!(
        validate_secret(&secret),
        Err(SecretError::TooLong {
            maximum: MAX_SECRET_BYTES
        })
    );
}
