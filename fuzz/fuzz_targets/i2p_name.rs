// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_router::names::normalize;

fuzz_target!(|input: &str| {
    if let Ok(name) = normalize(input) {
        assert!(name.eq_ignore_ascii_case(input));
        assert_eq!(normalize(&name).unwrap(), name);
    }
});
