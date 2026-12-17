// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_router::bootstrap::check_zip;

fuzz_target!(|data: &[u8]| {
    if let Ok(count) = check_zip(data) {
        assert!((1..=400).contains(&count));
    }
});
