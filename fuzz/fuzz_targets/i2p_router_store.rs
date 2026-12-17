// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::ROUTER_INFO_MAX;
use weaver_i2p_proto::i2np::{Message, MessageType};
use weaver_i2p_proto::router_store::decode;

fuzz_target!(|data: &[u8]| {
    let mut scratch = [0; ROUTER_INFO_MAX];
    let mut check = |payload: &[u8]| {
        let msg = Message {
            kind: MessageType::DatabaseStore,
            id: 1,
            expiration_ms: 0,
            payload,
        };
        if let Ok(record) = decode(&msg, &mut scratch)
            && let Ok(verified) = record.verify()
        {
            assert_eq!(&payload[..32], verified.hash().as_bytes());
        }
    };
    check(data);

    // Reach DEFLATE directly without requiring the fuzzer to discover
    // the two outer headers and maintain a matching length field.
    if data.len() <= usize::from(u16::MAX) - 49 {
        let mut framed = Vec::with_capacity(data.len() + 49);
        framed.extend_from_slice(&[0; 37]);
        framed.extend_from_slice(&((data.len() + 10) as u16).to_be_bytes());
        framed.extend_from_slice(&[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 2, 0xff]);
        framed.extend_from_slice(data);
        check(&framed);
    }
});
