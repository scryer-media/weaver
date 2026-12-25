// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::frame::{decode_confirmed, encode_confirmed};

fuzz_target!(|data: &[u8]| {
    let _ = decode_confirmed(data);
    let mut encoded = Vec::new();
    if encode_confirmed(data, None, &[], &mut encoded).is_ok() {
        assert_eq!(decode_confirmed(&encoded).unwrap(), data);
    }
});
