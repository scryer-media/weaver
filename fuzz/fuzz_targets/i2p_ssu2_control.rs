// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::RouterHash;
use weaver_i2p_proto::ssu2::packet::{Block, blocks};

// RFC 8032 test 1: an Ed25519 seed and its public key.
const SEED: [u8; 32] = [
    0x9d, 0x61, 0xb1, 0x9d, 0xef, 0xfd, 0x5a, 0x60, 0xba, 0x84, 0x4a, 0xf4, 0x92, 0xec, 0x2c, 0xc4,
    0x44, 0x49, 0xc5, 0x69, 0x7b, 0x32, 0x69, 0x19, 0x70, 0x3b, 0xac, 0x03, 0x1c, 0xae, 0x7f, 0x60,
];
const PUBLIC: [u8; 32] = [
    0xd7, 0x5a, 0x98, 0x01, 0x82, 0xb1, 0x0a, 0xb7, 0xd5, 0x4b, 0xfe, 0xd3, 0xc9, 0x64, 0x07, 0x3a,
    0x0e, 0xe1, 0x72, 0xf3, 0xda, 0xa6, 0x23, 0x25, 0xaf, 0x02, 0x1a, 0x68, 0xf7, 0x07, 0x51, 0x1a,
];

fuzz_target!(|input: &[u8]| {
    let Ok(parsed) = blocks(input) else {
        return;
    };
    let introducer = RouterHash::new([1; 32]);
    let other = RouterHash::new([2; 32]);
    // Verify what arrived, then check that a fresh signature over the
    // same fields verifies and the arrived one changes nothing else.
    for block in parsed {
        match block {
            Block::RelayRequest(request) | Block::RelayIntro { request, .. } => {
                let _ = request.verify(&PUBLIC, introducer, other);
                let signed = request.sign(&SEED, introducer, other).unwrap();
                signed.verify(&PUBLIC, introducer, other).unwrap();
                assert!(signed.verify(&PUBLIC, other, introducer).is_err());
            }
            Block::RelayResponse(response) => {
                let _ = response.verify(&PUBLIC, introducer);
                let signed = response.sign(&SEED, introducer).unwrap();
                signed.verify(&PUBLIC, introducer).unwrap();
            }
            Block::PeerTest(test) => {
                for initiator in [None, Some(other)] {
                    let _ = test.verify(&PUBLIC, introducer, initiator);
                    if let Ok(signed) = test.sign(&SEED, introducer, initiator) {
                        signed.verify(&PUBLIC, introducer, initiator).unwrap();
                    }
                }
            }
            _ => {}
        }
    }
});
