// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;

use crate::signature::{ENCODED_SECRET_PREFIX, MAX_SECRET_BYTES, MIN_SECRET_BYTES, hmac_sha256};
use crate::{SecretError, SignatureError, SignatureScheme, SigningKey, sign, verify};

const KEY: &[u8] = b"0123456789abcdef";
const SECRET: &str = "whsec_MDEyMzQ1Njc4OWFiY2RlZg==";
const ID: &str = "msg_00000000000000000000000000000007";

fn key(secret: &str) -> SigningKey {
    SigningKey::of(secret).unwrap()
}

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
fn a_signature_covers_the_id_the_timestamp_and_the_body() {
    for (timestamp, body) in [
        (0, &b""[..]),
        (1_700_000_000, b"{\"event\":\"done\"}"),
        (u64::MAX, &[0, 0xff, b'.', b'\n']),
    ] {
        let mut second = Hmac::<Sha256>::new_from_slice(KEY).unwrap();
        second.update(format!("{ID}.{timestamp}.").as_bytes());
        second.update(body);

        let value = sign(&key(SECRET), ID, timestamp, body).to_string();
        let mac = STANDARD.decode(value.strip_prefix("v1,").unwrap()).unwrap();
        assert_eq!(mac, second.finalize().into_bytes().as_slice());
        assert_eq!(verify(&key(SECRET), ID, timestamp, body, &value), Ok(()));
    }
}

#[test]
fn a_whole_message_has_the_signature_written_out_here() {
    for (secret, id, timestamp, body, expected) in [
        (
            "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
            "msg_p5jXN8AQM9LWM0D4loKWxJek",
            1_614_265_330,
            r#"{"test": 2432232314}"#,
            "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
        ),
        (
            SECRET,
            ID,
            1_700_000_000,
            r#"{"event":"done"}"#,
            "v1,8w4AqrwadYA3FnmBa/FCqQGycur6S/qsV1KneZNz1Cc=",
        ),
    ] {
        let (key, body) = (key(secret), body.as_bytes());
        assert_eq!(sign(&key, id, timestamp, body).to_string(), expected);
        assert_eq!(verify(&key, id, timestamp, body, expected), Ok(()));
    }
}

#[test]
fn verify_names_what_is_wrong() {
    let value = sign(&key(SECRET), ID, 1_700_000_000, b"body").to_string();
    let check = |value: &str| verify(&key(SECRET), ID, 1_700_000_000, b"body", value);

    for (secret, id, timestamp, body) in [
        (
            "whsec_MDEyMzQ1Njc4OWFiY2RlRg==",
            ID,
            1_700_000_000,
            &b"body"[..],
        ),
        (
            SECRET,
            "msg_00000000000000000000000000000008",
            1_700_000_000,
            b"body",
        ),
        (SECRET, ID, 1_700_000_001, b"body"),
        (SECRET, ID, 1_700_000_000, b"bodY"),
        (SECRET, ID, 1_700_000_000, b""),
    ] {
        assert_eq!(
            verify(&key(secret), id, timestamp, body, &value),
            Err(SignatureError::Mismatch)
        );
    }
    let zeros = format!("v1,{}", STANDARD.encode([0; 32]));
    assert_eq!(check(&zeros), Err(SignatureError::Mismatch));

    for tag in ["v2,", "V1,", "v1a,", ","] {
        assert_eq!(
            check(&value.replace("v1,", tag)),
            Err(SignatureError::UnknownScheme),
            "{tag}"
        );
    }
    for malformed in [
        "",
        "v1",
        "v1,",
        "v1,zz",
        &value.replace(',', "="),
        &value[3..],
        &value[..value.len() - 1],
        &format!("{value}AAAA"),
        &format!("{value} "),
        &format!("v1,{}", STANDARD.encode([0; 31])),
        &format!("v1,{}", STANDARD.encode([0; 33])),
        &format!("v1,{}", "00".repeat(32)),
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

fn checked(secret: &str) -> Result<(), SecretError> {
    SigningKey::of(secret).map(|_| ())
}

const TOO_SHORT: Result<(), SecretError> = Err(SecretError::TooShort {
    minimum: MIN_SECRET_BYTES,
});
const TOO_LONG: Result<(), SecretError> = Err(SecretError::TooLong {
    maximum: MAX_SECRET_BYTES,
});

#[test]
fn a_secret_is_bounded_by_the_key_it_stands_for() {
    let of = |bytes| {
        let encoded = STANDARD.encode(vec![0xa5; bytes]);
        checked(&format!("{ENCODED_SECRET_PREFIX}{encoded}"))
    };
    assert_eq!(of(MIN_SECRET_BYTES), Ok(()));
    assert_eq!(of(MAX_SECRET_BYTES), Ok(()));
    assert_eq!(of(MIN_SECRET_BYTES - 1), TOO_SHORT);
    assert_eq!(of(MAX_SECRET_BYTES + 1), TOO_LONG);
    for empty in ["", ENCODED_SECRET_PREFIX] {
        assert_eq!(checked(empty), TOO_SHORT);
    }
}

/// With and without the prefix, padded and not, for keys whose base64 ends in
/// two, one and no padding characters.
#[test]
fn a_key_signs_the_same_however_its_secret_is_written() {
    for length in [16, 17, 18] {
        let bytes: Vec<u8> = (0xf0..).take(length).map(|byte: u16| byte as u8).collect();
        let mut second = Hmac::<Sha256>::new_from_slice(&bytes).unwrap();
        second.update(format!("{ID}.1.body").as_bytes());
        let expected = format!("v1,{}", STANDARD.encode(second.finalize().into_bytes()));
        for encoded in [STANDARD.encode(&bytes), STANDARD_NO_PAD.encode(&bytes)] {
            for secret in [encoded.clone(), format!("{ENCODED_SECRET_PREFIX}{encoded}")] {
                assert_eq!(sign(&key(&secret), ID, 1, b"body").to_string(), expected);
            }
        }
    }
}

#[test]
fn a_secret_that_is_not_base64_is_refused() {
    for text in [
        "sixteen bytes or more",
        "0123456789abcdef0123456789abcd-_",
        "0123456789abcdef0123456789abcdef0",
        "WHSEC_MDEyMzQ1Njc4OWFiY2RlZg==",
    ] {
        for secret in [text.to_owned(), format!("{ENCODED_SECRET_PREFIX}{text}")] {
            assert_eq!(checked(&secret), Err(SecretError::NotBase64), "{secret}");
        }
    }
    assert_eq!(checked(&format!("{SECRET} ")), Err(SecretError::NotBase64));
}

#[test]
fn a_key_does_not_show_itself() {
    assert!(!format!("{:?}", key(SECRET)).contains("48, 49"));
}
