// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::record::Destination;

fuzz_target!(|wire: &[u8]| {
    if let Ok(dest) = Destination::parse(wire, 391) {
        assert!(matches!(wire.len(), 387 | 391));
        assert!(Destination::parse(wire, wire.len() - 1).is_err());
        let _ = dest.hash();
    }
    let mut framed = [0; 391];
    framed[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    for (target, &byte) in framed[384..].iter_mut().zip(wire) {
        *target = byte;
    }
    let _ = Destination::parse(&framed, framed.len());
});
