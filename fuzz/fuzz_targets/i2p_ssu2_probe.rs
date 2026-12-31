// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::ssu2::packet::{self, MAX_PACKET};

const INTRO: [u8; 32] = [1; 32];

fuzz_target!(|input: &[u8]| {
    if input.len() <= MAX_PACKET {
        let _ = packet::open_probe(&INTRO, 77, &mut input.to_vec());
    }
    if let Ok(blocks) = packet::blocks(input) {
        for version in [2, 3, 4] {
            if let Ok(mut wire) =
                packet::seal_probe(&INTRO, 77, version, version.into(), 13, &blocks)
            {
                let opened = packet::open_probe(&INTRO, 77, &mut wire).unwrap();
                assert!(opened.blocks == blocks);
            }
        }
    }
});
