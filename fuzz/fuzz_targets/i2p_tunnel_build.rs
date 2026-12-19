// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::RouterHash;
use weaver_i2p_proto::build::participate::Request;
use weaver_i2p_proto::build::wrap_inbound;
use weaver_i2p_proto::i2np::{Message, MessageType};
use weaver_i2p_proto::noise::X25519;

const NOW_MS: u64 = 1_800_000_000_000;
fn message(kind: MessageType, payload: &[u8]) -> Message<'_> {
    Message {
        kind,
        id: 1,
        expiration_ms: NOW_MS + 60_000,
        payload,
    }
}

fn open(inner: &Message<'_>, wrap: Option<&[u8; 32]>, local: RouterHash, secret: &X25519) {
    let Some(ephemeral) = wrap else {
        let _ = Request::open(inner, local, secret, NOW_MS);
        return;
    };
    // Sealed to the local key in a garlic envelope as a building peer
    // sends it, so the opened clove and the record checks behind it run.
    let recipient = secret.public_key().unwrap();
    let Ok(wire) = wrap_inbound(inner, &recipient, ephemeral, NOW_MS / 1000) else {
        return;
    };
    let _ = Request::open(&message(MessageType::Garlic, &wire), local, secret, NOW_MS);
}

fuzz_target!(|data: &[u8]| {
    let Some((&kind, payload)) = data.split_first() else {
        return;
    };
    let local = RouterHash::new([8; 32]);
    let secret = X25519::new(&[7; 32]).unwrap();
    if kind & 4 != 0 {
        // The fuzz bytes as the records of a type 25 build in a garlic
        // envelope. The ephemeral secret comes from the input.
        let Some((ephemeral, records)) = payload.split_first_chunk::<32>() else {
            return;
        };
        let inner = message(MessageType::ShortTunnelBuild, records);
        open(&inner, Some(ephemeral), local, &secret);
        return;
    }
    // Raw bytes: a wrapped build, or each record layout a peer may send
    // directly, through the framing and authentication before decryption.
    let kind = match kind % 4 {
        0 => MessageType::Garlic,
        1 => MessageType::TunnelBuild,
        2 => MessageType::VariableTunnelBuild,
        _ => MessageType::ShortTunnelBuild,
    };
    let _ = Request::open(&message(kind, payload), local, &secret, NOW_MS);
});
