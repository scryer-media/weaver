// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::RouterHash;
use weaver_i2p_proto::build::participate::Request;
use weaver_i2p_proto::i2np::{Message, MessageType};
use weaver_i2p_proto::noise::X25519;

const NOW_MS: u64 = 1_800_000_000_000;

fuzz_target!(|data: &[u8]| {
    let Some((&kind, payload)) = data.split_first() else {
        return;
    };
    // A wrapped build, or each record layout a peer may send directly.
    let kind = match kind % 4 {
        0 => MessageType::Garlic,
        1 => MessageType::TunnelBuild,
        2 => MessageType::VariableTunnelBuild,
        _ => MessageType::ShortTunnelBuild,
    };
    let message = Message {
        kind,
        id: 1,
        expiration_ms: NOW_MS + 60_000,
        payload,
    };
    let secret = X25519::new(&[7; 32]).unwrap();
    let _ = Request::open(&message, RouterHash::new([8; 32]), &secret, NOW_MS);
});
