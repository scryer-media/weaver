// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::i2np::{Message, MessageType};
use weaver_i2p_proto::lease::open_reply;

const NOW: u32 = 1_800_000_000;
const KEY: [u8; 32] = [6; 32];
const TAG: [u8; 8] = [7; 8];

fuzz_target!(|data: &[u8]| {
    let Some((&expiry, rest)) = data.split_first() else {
        return;
    };
    let message = Message {
        kind: MessageType::Garlic,
        id: 1,
        expiration_ms: u64::from(NOW) * 1000 + u64::from(expiry) * 1000,
        payload: rest,
    };
    let _ = open_reply(&message, &KEY, &TAG, NOW);
    // Prefix the length and the expected tag so the fuzzer reaches the
    // authenticated open and the clove checks behind it.
    let mut framed = Vec::with_capacity(rest.len() + 12);
    framed.extend_from_slice(&((rest.len() + 8) as u32).to_be_bytes());
    framed.extend_from_slice(&TAG);
    framed.extend_from_slice(rest);
    let message = Message {
        payload: &framed,
        ..message
    };
    let _ = open_reply(&message, &KEY, &TAG, NOW);
});
