// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::ssu2::packet;

fuzz_target!(|input: &[u8]| {
    if let Ok(blocks) = packet::blocks(input) {
        let encoded = packet::encode(&blocks).unwrap();
        assert!(packet::blocks(&encoded).unwrap() == blocks);
    }
});
