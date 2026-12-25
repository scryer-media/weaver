// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn skip_only_bad_addresses_with_a_known_end_inside_the_signed_record() {
    let mut buf = [0; ROUTER_INFO_MAX];
    let mut wire = LocalRouterInfo {
        encryption_key: &[5; 32],
        padding: &[6; 32],
        published_ms: 12,
        addresses: &[
            LocalAddress {
                cost: 1,
                transport: b"SSU2",
                options: &[(b"bad", b"x")],
            },
            LocalAddress {
                cost: 2,
                transport: b"NTCP2",
                options: &[(b"v", b"2")],
            },
        ],
        options: &[(b"netId", b"77")],
    }
    .sign(&[7; 32], &mut buf)
    .unwrap()
    .to_vec();
    let offset = wire.windows(4).position(|v| v == b"bad=").unwrap();
    wire[offset + 3] = b'?';
    let parse = |data: &[u8]| {
        RouterInfo::parse(data, ROUTER_INFO_MAX)
            .and_then(RouterInfo::verify)
            .map(|ri| ri.addresses().map(|a| a.cost).collect::<Vec<_>>())
    };
    assert!(matches!(parse(&wire), Err(Error::Signature)));
    let (body, sig) = wire.split_last_chunk_mut::<64>().unwrap();
    let key = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
    sig.copy_from_slice(key.try_sign(body).unwrap().as_ref());
    assert_eq!(parse(&wire).unwrap(), [2]);
    wire[offset - 3..offset - 1].copy_from_slice(&u16::MAX.to_be_bytes());
    assert!(matches!(parse(&wire), Err(Error::Truncated)));
}
