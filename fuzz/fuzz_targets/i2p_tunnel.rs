// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::tunnel::{Delivery, Fragment, pack, parse, validate_fragments};

fuzz_target!(|data: &[u8]| {
    // Exercise the instruction parser even for inputs without a checksum.
    let _ = validate_fragments(data);
    if let Ok(body) = data.try_into() {
        let _ = parse(body);
    }
    let Some((&flags, bytes)) = data.split_first() else {
        return;
    };
    let fragment = if flags & 128 == 0 {
        Fragment::First {
            delivery: Delivery::Local,
            id: (flags & 8 != 0).then_some(1),
            data: bytes,
        }
    } else {
        Fragment::Follow {
            id: 1,
            number: (flags >> 1) & 63,
            last: flags & 1 != 0,
            data: bytes,
        }
    };
    let mut body = [0; 1024];
    if pack(&[fragment], &mut body, |buf| buf.fill(flags)).is_ok() {
        assert!(parse(&body).unwrap().eq([fragment]));
    }
});
