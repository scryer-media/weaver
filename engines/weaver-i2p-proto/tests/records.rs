// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_i2p_proto::{ROUTER_INFO_MAX, record::*};

fn fixture() -> Vec<u8> {
    let addr = LocalAddress {
        cost: 14,
        transport: b"NTCP2",
        options: &[(b"s", b"test="), (b"v", b"2")],
    };
    let info = LocalRouterInfo {
        encryption_key: &[2; 32],
        padding: &[3; 32],
        published_ms: 123456,
        addresses: &[addr],
        options: &[(b"caps", b"KU"), (b"netId", b"23")],
    };
    info.sign(&[1; 32], &mut [0; ROUTER_INFO_MAX])
        .unwrap()
        .to_vec()
}

#[test]
fn only_authenticated_records_expose_addresses() {
    let mut wire = fixture();
    let info = RouterInfo::parse(&wire, wire.len())
        .unwrap()
        .verify()
        .unwrap();
    assert_eq!(info.encryption_key(), &[2; 32]);
    assert_eq!(info.published_ms(), 123456);
    assert_eq!(info.options().get(b"netId"), Some(&b"23"[..]));
    assert_eq!(info.addresses().count(), 1);
    let addr = info.addresses().next().unwrap();
    assert_eq!((addr.transport, addr.cost), (&b"NTCP2"[..], 14));
    assert_eq!(addr.options.get(b"s"), Some(&b"test="[..]));
    for i in [0, 90, 352, 398, 400, wire.len() - 1] {
        wire[i] ^= 1;
        assert!(matches!(
            RouterInfo::parse(&wire, wire.len()).unwrap().verify(),
            Err(Error::Signature)
        ));
        wire[i] ^= 1;
    }
}

#[test]
fn strict_lengths_counts_and_types() {
    let mut wire = fixture();
    for i in 0..wire.len() {
        assert!(RouterInfo::parse(&wire[..i], ROUTER_INFO_MAX).is_err());
    }
    assert!(matches!(
        RouterInfo::parse(&wire, wire.len() - 1),
        Err(Error::TooLong)
    ));
    assert!(matches!(
        RouterInfo::parse(&[0; 3073], usize::MAX),
        Err(Error::TooLong)
    ));
    wire.push(0);
    assert!(matches!(
        RouterInfo::parse(&wire, wire.len()),
        Err(Error::TrailingData)
    ));
    wire.pop();
    for (i, bad, reason) in [
        (384, 0, Error::Certificate),
        (388, 0, Error::SigningType),
        (390, 0, Error::EncryptionType),
        (399, 17, Error::TooManyAddresses),
    ] {
        let save = std::mem::replace(&mut wire[i], bad);
        assert_eq!(RouterInfo::parse(&wire, wire.len()).err(), Some(reason));
        wire[i] = save;
    }
    // Address errors are local. The signature still covers every byte.
    let pos = wire.windows(3).position(|w| w == b"\x01v=").unwrap();
    for (offset, bad) in [(401, 1), (pos + 1, b's'), (pos + 1, b'a')] {
        let save = std::mem::replace(&mut wire[offset], bad);
        assert!(matches!(
            RouterInfo::parse(&wire, wire.len()).unwrap().verify(),
            Err(Error::Signature)
        ));
        wire[offset] = save;
    }
    let pos = wire.windows(7).position(|w| w == b"\x05netId=").unwrap();
    for k in *b"sa" {
        wire[pos + 6] = k;
        assert!(matches!(
            RouterInfo::parse(&wire, wire.len()),
            Err(Error::Mapping)
        ));
    }
}

#[test]
fn exact_output_capacity_and_address_limit() {
    let addresses: [_; 17] = std::array::from_fn(|_| LocalAddress {
        cost: 1,
        transport: b"SSU2",
        options: &[],
    });
    let mut local = LocalRouterInfo {
        encryption_key: &[1; 32],
        padding: &[2; 32],
        published_ms: 3,
        addresses: &addresses,
        options: &[],
    };
    let mut out = [0; ROUTER_INFO_MAX];
    assert_eq!(local.sign(&[4; 32], &mut out), Err(Error::TooManyAddresses));
    local.addresses = &addresses[..16];
    let bytes = local.sign(&[4; 32], &mut out).unwrap();
    let len = bytes.len();
    assert_eq!(
        RouterInfo::parse(bytes, len)
            .unwrap()
            .verify()
            .unwrap()
            .addresses()
            .count(),
        16
    );
    assert_eq!(
        local.sign(&[4; 32], &mut out[..len - 1]),
        Err(Error::TooLong)
    );
    local.options = &[(b"a", b"1"), (b"a", b"2")];
    assert_eq!(local.sign(&[4; 32], &mut out), Err(Error::Mapping));
}

#[test]
fn a_destination_is_not_a_router_identity_policy() {
    let legacy = [0; 387];
    assert!(matches!(
        Destination::parse(&legacy, 387).unwrap().signing_key(),
        SigningKey::Dsa(_)
    ));
    assert!(matches!(
        RouterInfo::parse(&legacy, 387),
        Err(Error::EncryptionType)
    ));
    let mut modern = fixture()[..391].to_vec();
    modern[390] = 0;
    let dest = Destination::parse(&modern, 391).unwrap();
    let SigningKey::Ed25519(key) = dest.signing_key() else {
        panic!()
    };
    assert_eq!(key.as_slice(), &modern[352..384]);
    assert!(matches!(
        Destination::parse(&modern, 390),
        Err(Error::TooLong)
    ));
    modern[388] = 1;
    assert!(matches!(
        Destination::parse(&modern, 391),
        Err(Error::SigningType)
    ));
}

// A record signs into a buffer of its own length, with the bytes and the
// refusals a buffer of the largest record gives.
#[test]
fn a_record_signs_into_its_own_length() {
    let addr = LocalAddress {
        cost: 14,
        transport: b"NTCP2",
        options: &[(b"s", b"test="), (b"v", b"2")],
    };
    let keys: Vec<[u8; 2]> = (0..13).map(|i| [b'k', b'a' + i]).collect();
    let full = [b'x'; 200];
    let tail = [b'y'; 255];
    let (mut largest, mut refused) = (0, 0);
    for last in 0..=tail.len() {
        let options: Vec<(&[u8], &[u8])> = keys
            .iter()
            .enumerate()
            .map(|(i, key)| {
                let value: &[u8] = if i < 12 { &full } else { &tail[..last] };
                (&key[..], value)
            })
            .collect();
        let info = LocalRouterInfo {
            encryption_key: &[2; 32],
            padding: &[3; 32],
            published_ms: 123456,
            addresses: std::slice::from_ref(&addr),
            options: &options,
        };
        let mut max = [0; ROUTER_INFO_MAX];
        let expected = info.sign(&[1; 32], &mut max).map(<[u8]>::to_vec);
        let signed = info.sign_to_vec(&[1; 32]);
        assert_eq!(signed, expected);
        match signed {
            Ok(bytes) => {
                largest += usize::from(bytes.len() == ROUTER_INFO_MAX);
                assert_eq!(bytes.capacity(), bytes.len());
            }
            Err(error) => {
                assert_eq!(error, Error::TooLong);
                refused += 1;
            }
        }
    }
    assert_eq!(largest, 1);
    assert!(refused > 0);
    let small = fixture();
    let info = LocalRouterInfo {
        encryption_key: &[2; 32],
        padding: &[3; 32],
        published_ms: 123456,
        addresses: &[addr],
        options: &[(b"caps", b"KU"), (b"netId", b"23")],
    };
    let signed = info.sign_to_vec(&[1; 32]).unwrap();
    assert_eq!(signed, small);
    assert_eq!(signed.capacity(), small.len());
}
