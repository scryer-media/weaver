// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::i2np::{Header, Message, MessageType};

fuzz_target!(|wire: &[u8]| {
    for header in [Header::Standard, Header::Short] {
        if let Ok(message) = Message::parse(header, wire, wire.len()) {
            assert_eq!(message.encode(header, wire.len()).unwrap(), wire);
            assert!(Message::parse(header, wire, wire.len() - 1).is_err());
        }
    }

    // Reach the standard decoder with a valid length and checksum even
    // when the input has never contained a valid I2NP header.
    let Some((&tag, payload)) = wire.split_first() else {
        return;
    };
    let Ok(kind) = MessageType::try_from(tag) else {
        return;
    };
    let message = Message {
        kind,
        id: 1,
        expiration_ms: 1000,
        payload,
    };
    for header in [Header::Standard, Header::Short] {
        let limit = header.size() + usize::from(u16::MAX);
        if let Ok(encoded) = message.encode(header, limit) {
            assert!(Message::parse(header, &encoded, limit).unwrap() == message);
        }
    }
});
