// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::tunnel::validate_fragments;

fuzz_target!(|data: &[u8]| {
    let _ = validate_fragments(data);
});
