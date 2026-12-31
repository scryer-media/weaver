// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(blocks) = weaver_i2p_proto::ratchet::payload::decode(data) {
        let _ = weaver_i2p_proto::ratchet::payload::encode(&blocks);
    }
});
