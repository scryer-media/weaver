// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::i2np::{Message, MessageType};
use weaver_i2p_proto::lease::open_reply;
use weaver_i2p_proto::noise::ChaChaPoly;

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
    // Raw bytes: the length, tag and authentication checks.
    let _ = open_reply(&message, &KEY, &TAG, NOW);
    // Seal the bytes as the reply plaintext under the pending key and tag,
    // so the open succeeds and the clove checks behind it see them.
    let mut sealed = rest.to_vec();
    ChaChaPoly::new(&KEY)
        .unwrap()
        .seal([0; 12], &TAG, &mut sealed)
        .unwrap();
    let mut framed = Vec::with_capacity(sealed.len() + 12);
    framed.extend_from_slice(&((sealed.len() + 8) as u32).to_be_bytes());
    framed.extend_from_slice(&TAG);
    framed.extend_from_slice(&sealed);
    let message = Message {
        payload: &framed,
        ..message
    };
    let _ = open_reply(&message, &KEY, &TAG, NOW);
});
