// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::{ROUTER_INFO_MAX, record::RouterInfo};

fn check(wire: &[u8]) {
    if let Ok(info) = RouterInfo::parse(wire, ROUTER_INFO_MAX) {
        assert!(RouterInfo::parse(wire, wire.len() - 1).is_err());
        if let Ok(verified) = info.verify() {
            assert!(verified.addresses().count() <= 16);
            let _ = verified.options().get(b"netId");
        }
    }
}

fuzz_target!(|wire: &[u8]| {
    check(wire);
    // Exercise the variable-length address and mapping fields on short inputs too.
    let mut frame = [0; ROUTER_INFO_MAX];
    frame[384..391].copy_from_slice(&[5, 0, 4, 0, 7, 0, 4]);
    let n = wire.len().min(frame.len() - 399 - 64);
    frame[399..399 + n].copy_from_slice(&wire[..n]);
    check(&frame[..399 + n + 64]);
});
