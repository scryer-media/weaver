// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(record) = weaver_i2p_proto::lease::LeaseSet::parse(data) {
        let _ = record.verify(1_800_000_000);
    }
});
