// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::RouterHash;
use weaver_i2p_proto::i2np::{Header, Message, MessageType};
use weaver_i2p_proto::lease::{Reply, decode_store, store};

fuzz_target!(|payload: &[u8]| {
    let msg = Message {
        kind: MessageType::DatabaseStore,
        id: 1,
        expiration_ms: 1000,
        payload,
    };
    if let Ok(record) = decode_store(&msg) {
        assert_eq!(record.hash().as_bytes(), &payload[..32]);
    }

    // Exercise both direct delivery and publication with reply instructions.
    let reply = Reply {
        token: 1,
        gateway: RouterHash::new([2; 32]),
        tunnel: 3,
    };
    for instructions in [None, Some(reply)] {
        if let Ok(wire) = store(payload, instructions, msg.id, msg.expiration_ms) {
            let envelope = Message::parse(Header::Standard, &wire, wire.len()).unwrap();
            let record = decode_store(&envelope).unwrap();
            assert_eq!(record.hash().as_bytes(), &envelope.payload[..32]);
        }
    }
});
