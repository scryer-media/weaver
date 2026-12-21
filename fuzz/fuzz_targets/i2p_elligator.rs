// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::elligator::{decode, encode};

fuzz_target!(|wire: [u8; 32]| {
    if let Some(key) = decode(&wire) {
        let pad = wire[31] & 0xc0;
        assert!(encode(&key, pad) == Some(wire) || encode(&key, pad | 1) == Some(wire));
    }
});
