// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_i2p_proto::{
    cipher::{Aes256, chacha20, siphash},
    signature::*,
};

fn bytes<const N: usize>(input: &str) -> [u8; N] {
    let mut out = [0; N];
    hex::decode_to_slice(input, &mut out).unwrap();
    out
}

#[test]
fn aes_i2pd_ecb_and_cbc_blocks() {
    // NIST SP 800-38A blocks used by i2pd tests/test-aes.cpp.
    let key = bytes("603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff4");
    let iv = bytes("f58c4c04d6e5f1ba779eabfb5f7bfbd6");
    for (cipher, iv, plain, expected) in [
        (
            Aes256::ecb(&key).unwrap(),
            None,
            "6bc1bee22e409f96e93d7e117393172a",
            "f3eed1bdb5d2a03c064b5a7e3db181f8",
        ),
        (
            Aes256::cbc(&key).unwrap(),
            Some(iv),
            "ae2d8a571e03ac9c9eb76fac45af8e51",
            "9cfc4e967edb808d679f777bc6702c7d",
        ),
    ] {
        let mut block = bytes::<16>(plain);
        cipher.encrypt(iv, &mut block).unwrap();
        assert_eq!(hex::encode(block), expected);
        cipher.decrypt(iv, &mut block).unwrap();
        assert_eq!(hex::encode(block), plain);
        assert!(cipher.encrypt(iv, &mut block[..15]).is_err());
        assert!(cipher.decrypt(iv, &mut block[..15]).is_err());
    }
}

#[test]
fn ietf_chacha_block_and_counter_boundary() {
    // RFC 8439 section 2.3.2.
    let key = std::array::from_fn(|i| i as u8);
    let nonce = bytes("000000090000004a00000000");
    let mut block = [0; 64];
    chacha20(&key, &nonce, 1, &mut block).unwrap();
    assert_eq!(
        hex::encode(block),
        concat!(
            "10f1e7e4d13b5915500fdd1fa32071c4c7d1f4c733c068030422aa9ac3d46c4e",
            "d2826446079faa0914c2d705d98b02a2b5129cd1de164eb9cbd083e8a2503c4e"
        )
    );
    let mut tail = [0; 65];
    assert!(chacha20(&key, &nonce, u32::MAX, &mut tail).is_err());
    assert_eq!(tail, [0; 65]);
    chacha20(&key, &nonce, u32::MAX, &mut tail[..64]).unwrap();
}

#[test]
fn siphash24_eight_byte_reference_vector() {
    let mask = siphash(
        &std::array::from_fn(|i| i as u8),
        &std::array::from_fn(|i| i as u8),
    );
    assert_eq!(u64::from_le_bytes(mask), 0x93f5f5799a932462);
}

#[test]
fn ed25519_rfc8032_and_weak_points() {
    let key = bytes("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a");
    let sig = bytes(concat!(
        "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155",
        "5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
    ));
    ed25519(&key, b"", &sig).unwrap();
    assert!(ed25519(&key, b"x", &sig).is_err());
    let mut identity = [0; 32];
    identity[0] = 1;
    let mut weak = [0; 64];
    weak[..32].copy_from_slice(&identity);
    assert!(ed25519(&identity, b"", &weak).is_err());
}

const MESSAGE: &[u8] = b"I2P verification fixture";

#[test]
fn dsa_i2p_group_raw_components() {
    // Independent DSA equation over the I2P group with a disposable key.
    let public = bytes(concat!(
        "70499d6132f594c6b4c802562059aebb4e2ccc8e41c79485548184a96b94a07228ed2e3a977d7818",
        "78920ccaf67f3c9791721dee95ceb04b76ba7692471eac8945e51e671987b1992819c2f0aaa57880",
        "85faceabdab53b71b059987ee95a41fe99c639f704bf773a7d210ec5a5657c012db834511ec5325c",
        "72697abc74a46b8a",
    ));
    let signature =
        bytes("a37f35eee73c188e54d1c04c8157174c8a69e26887a4f8aa57b9acedf716b06c85cd27fd49c2d2fe");
    dsa_sha1(&public, MESSAGE, &signature).unwrap();
    assert!(dsa_sha1(&public, b"changed", &signature).is_err());
    assert!(dsa_sha1(&[0xff; 128], MESSAGE, &signature).is_err());
    assert!(dsa_sha1(&[0; 128], MESSAGE, &signature).is_err());
    for invalid in [[0; 40], [0xff; 40]] {
        assert!(dsa_sha1(&public, MESSAGE, &invalid).is_err());
    }
}

// Timing only: `cargo test --release --test primitives -- --ignored dsa_timing --nocapture`.
#[test]
#[ignore]
fn dsa_timing() {
    let public = bytes(concat!(
        "70499d6132f594c6b4c802562059aebb4e2ccc8e41c79485548184a96b94a07228ed2e3a977d7818",
        "78920ccaf67f3c9791721dee95ceb04b76ba7692471eac8945e51e671987b1992819c2f0aaa57880",
        "85faceabdab53b71b059987ee95a41fe99c639f704bf773a7d210ec5a5657c012db834511ec5325c",
        "72697abc74a46b8a",
    ));
    let signature =
        bytes("a37f35eee73c188e54d1c04c8157174c8a69e26887a4f8aa57b9acedf716b06c85cd27fd49c2d2fe");
    dsa_sha1(&public, MESSAGE, &signature).unwrap();
    let rounds = 2000u32;
    let start = std::time::Instant::now();
    for _ in 0..rounds {
        dsa_sha1(&public, MESSAGE, &signature).unwrap();
    }
    println!("dsa_sha1: {:?} per call", start.elapsed() / rounds);
}

#[test]
fn su3_raw_sha512_with_pkcs1_padding() {
    // OpenSSL pkeyutl signature over a 64-byte SHA-512 digest, no DigestInfo.
    let modulus = bytes(concat!(
        "9e1475eed8588a9714494ad3e44fb5887370f059725d7452e5f67ade3d35224508603e19ee58f37d",
        "10ac78d8ca24a4992930fc7ee1f16e25c75d144221421f5e53fccd8149af909195576eac9175178a",
        "1d8d74783cb40619e822ec1e64303514b6e1426dd7c7461763c8cfc2b1948c25d96c2b2a70fcf1f0",
        "3445ef9282f25e9fe990e016484df3290531930095c3b1fb7e011fa4916aeda6ce710de64f794d41",
        "aa8ec0311540b5d816bcd36946a79ea4c1d842d7d024c5508daacd44750372d3e5faa36eada90e0f",
        "804b112ce79024cb8e06a94917e01017ba8341e662d6d31557a92c69bbc3aaec05983eea2fbc2fa8",
        "3cced50e1fdc22e172a61a84ba6ec8d0d4e5f347d2b412a13dee04144d8747c30f5993b380beaa5b",
        "4470c9a6537ef35db8b9d304590fef6d160c7e235cc35e7608757ba9b0a4b35bc4bc62144755a300",
        "9eca19b76b5127d51557a3da39d147e2b9ff4f5e19e2aeb7c6388da522d82d7bc800e0825053e276",
        "582602807b43be023dada7661ce5a89fbaf7f918b77ac74f88c6336fc50aa53bfd0610171febf342",
        "4c2de0d075a35db2605a5c673ab28b35b441cc4c3b4977160b9aa47d287ac50772c3ba2965d2ef34",
        "882f51b96b98022ff403e219a6eba6de911b70bd98b7fd81dd5e7dd58a6fa18201771d10af40fc51",
        "a7a1ecfda5dfeb344f54890ac3763c513f0f4e213416db40ff99a1482b3be087",
    ));
    let signature = bytes(concat!(
        "3196e03e846d24672f490f02aaa53b85b8bbc6251437dd02cb18aa9068eff51afe9abe26563f4acf",
        "a5b886c2dd6c35f44815a2b7de377911cdc3769de09d2bf4a5d183d2398d32ec5333b733427e23bf",
        "eb51042aa3af8c2a49a5bef6268a2de5f112f120c726c80b1bc3448aa194eeeb3688cd5702aa7c46",
        "c3925eda8e2baf6ea721bf12c4340f39308611f4c18a3dd2363c13e9362b85e2a64c7e77e4964c97",
        "6bf352002a22bc3469dbdc93e564e342551be28ac83a4b1f2947c5437c33301721b0a75b8f1fe4b8",
        "4cb970b56c747f51988a6930f167037fe21e69502a2099ae9cbe2d2b17524f9853f3bfd53b89519c",
        "ab9460fa6c96f5c5ed773f22563565c08a1a0dbeb6f5e1f720d48e1d4448cb4173a234758febab1e",
        "30c7757b9d1a4cc9527164c2a3b5c451e6e424a77ce1119566dc74d63bd8a29a0144957afaeaa695",
        "f33415adff2ac11c82c4ae0b159c86fb7425c9906652bc15e3a0b683e2e937b32ad337944ca0c706",
        "6e5d887f3e63d879735e72133e4d1c12348845d6832fb85f32c5c67b42deb3f015229722e1af8f59",
        "bd2d3109eb43f611d444fb3723ecc4db370372e7a0b6396cf65b4a2364d88de2ac620657c82ef255",
        "32ff933a2906fefd3e08c6eda1cd98839cf796a70e716f7c6053bedef85e6707caa91bc39a94280d",
        "8d206d703d41ed79a59e74edaad929712102b13dc5b9b92917cb0238f1db5f9f",
    ));
    su3_rsa4096(&modulus, MESSAGE, &signature).unwrap();
    assert!(su3_rsa4096(&modulus, b"changed", &signature).is_err());
    assert!(su3_rsa4096(&[0; 512], MESSAGE, &signature).is_err());
}
