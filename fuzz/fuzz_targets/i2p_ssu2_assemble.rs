// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use std::time::{Duration, Instant};

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::{i2np::Header, ssu2::packet::blocks};
use weaver_i2p_router::{
    budget::{Budget, Class},
    udp::data::{Data, Fragments},
};

// Each record: length (2), packet number (4), clock advance in ms (2),
// then that many payload bytes, parsed as SSU2 blocks and fed to one
// session's receive path, which reassembles First and Follow blocks.
fuzz_target!(|input: &[u8]| {
    let budget = Budget::new(64).unwrap();
    let mut data = Data::new(budget.clone(), 1500, 0, &Fragments::default()).unwrap();
    let (mut now, mut wall) = (Instant::now(), 1_800_000_000_000u64);
    let mut rest = input;
    while let Some((head, tail)) = rest.split_first_chunk::<8>() {
        let len = usize::from(u16::from_be_bytes([head[0], head[1]])).min(tail.len());
        let number = u32::from_be_bytes([head[2], head[3], head[4], head[5]]);
        let advance = u64::from(u16::from_be_bytes([head[6], head[7]]));
        let (payload, next) = tail.split_at(len);
        rest = next;
        now += Duration::from_millis(advance);
        wall += advance;
        let Ok(parsed) = blocks(payload) else {
            continue;
        };
        let Ok(input) = data.input(number, false, &parsed, now, wall) else {
            continue;
        };
        for message in input {
            assert!(message.bytes.len() > Header::Short.size());
        }
    }
    drop(data);
    assert_eq!(budget.used(Class::Reassembly), 0);
    assert_eq!(budget.used(Class::Links), 0);
});
