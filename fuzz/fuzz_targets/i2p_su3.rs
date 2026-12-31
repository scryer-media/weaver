// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::su3::{Error, MAX_RESEED_BYTES, verify_reseed};

fuzz_target!(|data: &[u8]| {
    let verify =
        |file: &[u8]| verify_reseed(file, "fixture", &[0xff; 512], 1_745_582_702).map(|_| ());
    let result = verify(data);
    if data.len() > MAX_RESEED_BYTES {
        assert_eq!(result, Err(Error::TooLarge));
        return;
    }

    // Reach the length fields even with a tiny corpus. The signature stays
    // zero, so no sequence of header edits may release the payload.
    let mut frame = [0; 40 + 16 + 7 + 1 + 512];
    frame[..16].copy_from_slice(b"I2Psu3\0\0\0\x06\x02\0\0\x10\0\x07");
    frame[23] = 1;
    frame[27] = 3;
    frame[40..50].copy_from_slice(b"1745582702");
    frame[56..63].copy_from_slice(b"fixture");
    for pair in data.chunks_exact(2).take(64) {
        frame[usize::from(pair[0] & 63)] = pair[1];
    }
    assert!(verify(&frame).is_err());
});
