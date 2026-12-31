// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn bytes<const N: usize>(hex: &str) -> [u8; N] {
    hex::decode(hex).unwrap().try_into().unwrap()
}

#[test]
fn x25519_rfc7748_section_6_1_and_low_order_points() {
    let key = X25519::new(&bytes(
        "77076d0a7318a57d3c16c17251b26645df4c2f87ebc0992ab177fba51db92c2a",
    ))
    .unwrap();
    assert_eq!(
        key.public_key().unwrap(),
        bytes("8520f0098930a754748b7ddcb43ef75a0dbf3a0d26381af4eba4a98eaa9b4e6a"),
    );
    let peer = bytes("de9edb7d7b7dc1b4d35b61c2ece435373f8343c85b78674dadfc7e146f882b4f");
    assert_eq!(
        *key.agree(&peer).unwrap(),
        bytes("4a5d9d5ba4ce2de1728e3bf480350f25e07e21c947d19e3376f09b3c1e161742"),
    );
    let mut point = [0; 32];
    assert!(key.agree(&point).is_err());
    point[0] = 1;
    assert!(key.agree(&point).is_err());
}

#[test]
fn hkdf_sha256_rfc5869_case_1() {
    let salt = bytes::<13>("000102030405060708090a0b0c");
    let info = bytes::<10>("f0f1f2f3f4f5f6f7f8f9");
    let okm = hkdf_sha256::<42>(&salt, &[0x0b; 22], &info).unwrap();
    assert_eq!(
        *okm,
        bytes(concat!(
            "3cb25f25faacd57a90434f64d0362f2a",
            "2d2d0a90cf1a5a4c5db02d56ecc4c5bf",
            "34007208d5b887185865",
        )),
    );
    assert!(hkdf_sha256::<8161>(&salt, &[0; 32], &info).is_err());
}

// RFC 8439 §2.8.2, also in i2pd tests/test-aeadchacha20poly1305.cpp
// and Java I2P ChaChaPolyCipherState.java. This nonce starts with 07,
// so it exercises the full IETF nonce rather than Noise's 64-bit counter.
#[test]
fn chachapoly_reference_ciphertext_and_tag() {
    let key = ChaChaPoly::new(&std::array::from_fn(|i| 0x80 + i as u8)).unwrap();
    let nonce = bytes("070000004041424344454647");
    let aad = bytes::<12>("50515253c0c1c2c3c4c5c6c7");
    let plaintext = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
    let mut data = plaintext.to_vec();
    key.seal(nonce, &aad, &mut data).unwrap();
    assert_eq!(
        hex::encode(&data),
        concat!(
            "d31a8d34648e60db7b86afbc53ef7ec2a4aded51296e08fea9e2b5a736ee62d6",
            "3dbea45e8ca9671282fafb69da92728b1a71de0a9e060b2905d6a5b67ecd3b36",
            "92ddbd7f2d778b8c9803aee328091b58fab324e4fad675945585808b4831d7bc",
            "3ff4def08e4b7a9de576d26586cec64b6116",
            "1ae10b594f09e26a7e902ecbd0600691",
        )
    );
    let mut invalid = data.clone();
    assert!(key.open(nonce, &[], &mut invalid).is_err());
    assert!(invalid.is_empty());
    key.open(nonce, &aad, &mut data).unwrap();
    assert_eq!(data, plaintext);
}

const XK: &[u8] = b"Noise_XKaesobfse+hs2+hs3_25519_ChaChaPoly_SHA256";

#[test]
fn i2pd_initial_hashes_for_java_noise_names() {
    // i2pd Crypto.cpp InitNoiseNState and InitNoiseXKState, after the
    // empty prologue and before mixing the responder's static public key.
    let n = SymmetricState::new(b"Noise_N_25519_ChaChaPoly_SHA256");
    assert_eq!(
        *n.handshake_hash(),
        bytes("694d52445a27d9adfad29c7632395dc1e4354c69b4f92eac8a1ee46a9ed21554"),
    );
    let xk = SymmetricState::new(XK);
    assert_eq!(
        *xk.handshake_hash(),
        bytes("49ff483fc404b9b26b11943672ff05b561270331ba89b8fc3315938757dd3d1e"),
    );
}

#[test]
fn noise_authenticates_before_advancing_transcript_or_nonce() {
    // Independent fixture from Node's SHA-256, HKDF and ChaCha20-Poly1305
    // over a synthetic sequence of fields with counters 0 and 1.
    let mut tx = SymmetricState::new(XK);
    let mut rx = SymmetricState::new(XK);
    for state in [&mut tx, &mut rx] {
        state.mix_hash(&[23; 32]);
        state.mix_key(&[58; 32]).unwrap();
    }
    for (plaintext, expected) in [
        (b"".as_slice(), "c003e69ed2ec6dcb5e57c25e315ac481"),
        (b"second", "434ea0f4b894e4169a12f53b899375104ec650209b47"),
    ] {
        let mut data = plaintext.to_vec();
        tx.encrypt_and_hash(&mut data).unwrap();
        assert_eq!(hex::encode(&data), expected);
        let before = *rx.handshake_hash();
        let mut damaged = data.clone();
        *damaged.last_mut().unwrap() ^= 1;
        assert!(rx.decrypt_and_hash(&mut damaged).is_err());
        assert!(damaged.is_empty());
        assert_eq!(*rx.handshake_hash(), before);
        rx.decrypt_and_hash(&mut data).unwrap();
        assert_eq!(data, plaintext);
        assert_eq!(rx.handshake_hash(), tx.handshake_hash());
    }
    assert_eq!(
        *rx.handshake_hash(),
        bytes("c4e78636ed29e0011bac26518c27efb6448051a7d6aed8dd3a3d42639746db56"),
    );
    let keys = tx.split().unwrap();
    assert_eq!(
        *keys,
        bytes(concat!(
            "da786d61f564b5dfa737610820f7c38bc8b3bece2e093b6fdd4a6020f77cd5c6",
            "db84bfd23b478ca0f5f0eca168b1029a422411976b3ee4e3a711dbcb91d31564",
        ))
    );
    assert_eq!(*keys, *rx.split().unwrap());
}

#[test]
fn refuses_unkeyed_use_and_nonce_wrap_until_next_mix_key() {
    let mut state = SymmetricState::new(XK);
    let mut data = vec![5];
    assert!(state.encrypt_and_hash(&mut data).is_err());
    assert!(state.mix_key(&[]).is_err());
    assert!(SymmetricState::new(XK).split().is_err());
    state.mix_key(&[1; 32]).unwrap();
    state.counter = u64::MAX - 1;
    state.encrypt_and_hash(&mut data).unwrap();
    assert!(state.encrypt_and_hash(&mut data).is_err());
    assert!(state.decrypt_and_hash(&mut data).is_err());
    state.mix_key(&[2; 32]).unwrap();
    assert_eq!(state.counter, 0);
    let mut short = vec![0; 15];
    assert!(state.decrypt_and_hash(&mut short).is_err());
    assert_eq!(state.counter, 0);
    state.encrypt_and_hash(&mut data).unwrap();
}
