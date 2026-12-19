// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::RouterHash;
use weaver_i2p_proto::build::participate::Request;
use weaver_i2p_proto::build::{seal_record, wrap_inbound};
use weaver_i2p_proto::i2np::{Message, MessageType};
use weaver_i2p_proto::noise::X25519;

const NOW_MS: u64 = 1_800_000_000_000;
const SHORT: usize = 218;
const LONG: usize = 528;
const MAX: usize = 8;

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
    if kind & 8 != 0 {
        // The fuzz bytes as the plaintext of the local record of each
        // record form, sealed to the local key, so the record fields
        // behind the cipher are parsed.
        let Some((ephemeral, rest)) = payload.split_first_chunk::<32>() else {
            return;
        };
        let Some((&place, plain)) = rest.split_first() else {
            return;
        };
        let (form, width, count) = match (kind >> 4) % 3 {
            0 => (
                MessageType::ShortTunnelBuild,
                SHORT,
                1 + usize::from(place) % MAX,
            ),
            1 => (
                MessageType::VariableTunnelBuild,
                LONG,
                1 + usize::from(place) % MAX,
            ),
            _ => (MessageType::TunnelBuild, LONG, MAX),
        };
        let mut clear = plain.to_vec();
        clear.resize(width - 64, 0);
        let recipient = secret.public_key().unwrap();
        let Ok(sealed) = seal_record(&recipient, ephemeral, &clear) else {
            return;
        };
        let slot = usize::from(place >> 3) % count;
        let mut records = Vec::with_capacity(1 + count * width);
        if !matches!(form, MessageType::TunnelBuild) {
            records.push(count as u8);
        }
        for index in 0..count {
            if index == slot {
                records.extend_from_slice(&local.as_bytes()[..16]);
                records.extend_from_slice(&sealed);
            } else {
                records.resize(records.len() + width, 0);
            }
        }
        let wrap = (kind & 4 != 0).then_some(ephemeral);
        open(&message(form, &records), wrap, local, &secret);
        return;
    }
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
