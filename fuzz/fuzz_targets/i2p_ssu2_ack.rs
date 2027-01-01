// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::ssu2::packet::ack_ranges;

fuzz_target!(|input: &[u8]| {
    if let Some((number, tail)) = input.split_first_chunk::<4>()
        && let Some((&count, ranges)) = tail.split_first()
        && let Ok(runs) = ack_ranges(u32::from_be_bytes(*number), count, ranges)
    {
        for run in runs {
            assert!(!run.is_empty());
        }
    }
});
