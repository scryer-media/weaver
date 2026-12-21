// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crypto_bigint::modular::{BoxedMontyForm, BoxedMontyParams};
use dsa::signature::hazmat::{PrehashSigner, PrehashVerifier};

fn number(bytes: &[u8]) -> BoxedUint {
    BoxedUint::from_be_slice(bytes, u32::try_from(bytes.len() * 8).unwrap()).unwrap()
}

fn group() -> dsa::Components {
    dsa::Components::from_components(number(&P), number(&Q), number(&G)).unwrap()
}

fn tail<const N: usize>(value: &BoxedUint) -> [u8; N] {
    let bytes = value.to_be_bytes();
    let mut out = [0; N];
    let kept = bytes.len().min(N);
    assert!(bytes[..bytes.len() - kept].iter().all(|byte| *byte == 0));
    out[N - kept..].copy_from_slice(&bytes[bytes.len() - kept..]);
    out
}

/// The check this module made before it called the native library.
fn second(key: &[u8; 128], message: &[u8], signature: &[u8; 40]) -> bool {
    let (r, s) = signature.split_at(20);
    let Some(sig) = dsa::Signature::from_components(number(r), number(s)) else {
        return false;
    };
    let Ok(public) = dsa::VerifyingKey::from_components(group(), number(key)) else {
        return false;
    };
    public
        .verify_prehash(digest(&SHA1_FOR_LEGACY_USE_ONLY, message).as_ref(), &sig)
        .is_ok()
}

/// A key pair drawn here and a signature the second implementation made.
fn signed(message: &[u8]) -> ([u8; 128], [u8; 40]) {
    let mut secret = [0u8; 20];
    getrandom::fill(&mut secret).unwrap();
    // Below the group order, whose first byte is 0xa5, and never zero.
    secret[0] &= 0x7f;
    secret[19] |= 1;
    let group = group();
    let params = BoxedMontyParams::new_vartime(group.p().clone());
    let public = BoxedMontyForm::new(number(&G), &params)
        .pow(&number(&secret))
        .retrieve();
    let key = tail::<128>(&public);
    let verifying = dsa::VerifyingKey::from_components(group, public).unwrap();
    let signing = dsa::SigningKey::from_components(verifying, number(&secret)).unwrap();
    let signature: dsa::Signature = signing
        .sign_prehash(digest(&SHA1_FOR_LEGACY_USE_ONLY, message).as_ref())
        .unwrap();
    let mut out = [0; 40];
    out[..20].copy_from_slice(&tail::<20>(signature.r()));
    out[20..].copy_from_slice(&tail::<20>(signature.s()));
    (key, out)
}

/// A name, a key, a message, a signature, and the answer where one is fixed.
type Case<'a> = (&'a str, [u8; 128], &'a [u8], [u8; 40], Option<bool>);

#[test]
fn the_native_check_and_a_second_implementation_agree() {
    let message = b"a record a legacy destination signed";
    let mut below = P;
    below[127] -= 1;
    let mut one = [0; 128];
    one[127] = 1;
    for _ in 0..48 {
        let (key, signature) = signed(message);
        let altered = |at: usize| {
            let mut signature = signature;
            signature[at] ^= 1;
            signature
        };
        let with = |half: usize, value: &[u8; 20]| {
            let mut signature = signature;
            signature[half * 20..][..20].copy_from_slice(value);
            signature
        };
        let cases: [Case<'_>; 12] = [
            ("signed", key, message, signature, Some(true)),
            ("another message", key, b"another", signature, Some(false)),
            ("r altered", key, message, altered(19), Some(false)),
            ("s altered", key, message, altered(39), Some(false)),
            ("r zero", key, message, with(0, &[0; 20]), Some(false)),
            ("s zero", key, message, with(1, &[0; 20]), Some(false)),
            ("r the order", key, message, with(0, &Q), Some(false)),
            ("s the order", key, message, with(1, &Q), Some(false)),
            ("key zero", [0; 128], message, signature, Some(false)),
            ("key one", one, message, signature, Some(false)),
            ("key below the modulus", below, message, signature, None),
            ("key the modulus", P, message, signature, Some(false)),
        ];
        for (case, key, message, signature, expected) in cases {
            let native = dsa_sha1(&key, message, &signature).is_ok();
            assert_eq!(native, second(&key, message, &signature), "{case}");
            if let Some(expected) = expected {
                assert_eq!(native, expected, "{case}");
            }
        }
    }
}
