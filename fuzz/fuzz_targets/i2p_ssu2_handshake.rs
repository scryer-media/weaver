// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::noise::X25519;
use weaver_i2p_proto::ssu2::handshake::{
    Ids, Initial, Initiator, Target, read_retry, token_request,
};
use weaver_i2p_proto::ssu2::packet::{Block, MAX_PAYLOAD, encode};

const IDS: Ids = Ids {
    local: 1,
    remote: 2,
};
const TOKEN: u64 = 3;
const NOW: u64 = 100;

fn mutate(wire: &mut [u8], changes: &[u8]) {
    for (byte, mask) in wire.iter_mut().zip(changes) {
        *byte ^= mask;
    }
}

fuzz_target!(|input: &[u8]| {
    let Some((&stage, raw)) = input.split_first() else {
        return;
    };
    let local = X25519::new(&[4; 32]).unwrap();
    let mut target = Target {
        intro: [5; 32],
        hash: [6; 32],
        network: 77,
        static_key: local.public_key().unwrap(),
        version: 2 + stage % 3,
    };
    if stage < 64 {
        if let Ok(initial) = Initial::parse(raw, &target) {
            let _ = initial.token_request(NOW);
            let _ = initial.accept(&local, TOKEN, NOW);
        }
        let _ = read_retry(&target, IDS, raw, NOW);
        return;
    }

    let request = encode(&[Block::DateTime(NOW as u32), Block::Padding(&[])]).unwrap();
    let response = encode(&[
        Block::DateTime(NOW as u32),
        Block::Address(([192, 0, 2, 1], 1234).into()),
    ])
    .unwrap();
    if stage < 128 {
        let mut ask = token_request(&target, IDS, 7, &request).unwrap();
        if stage & 1 == 0 {
            mutate(&mut ask, raw);
            if let Ok(initial) = Initial::parse(&ask, &target) {
                let _ = initial.token_request(NOW);
            }
        } else {
            let initial = Initial::parse(&ask, &target).unwrap();
            let mut retry = initial.retry(8, TOKEN, &response).unwrap();
            mutate(&mut retry, raw);
            let _ = read_retry(&target, IDS, &retry, NOW);
        }
        return;
    }

    // Build a valid classic XK prefix for reproducible tests of each stage.
    target.version = 2;
    let (sender, mut first) =
        Initiator::request(&target, IDS, 9, TOKEN, &[10; 32], &request).unwrap();
    if stage < 160 {
        mutate(&mut first, raw);
        if let Ok(initial) = Initial::parse(&first, &target) {
            let _ = initial.accept(&local, TOKEN, NOW);
        }
        return;
    }
    let (peer, _) = Initial::parse(&first, &target)
        .unwrap()
        .accept(&local, TOKEN, NOW)
        .unwrap();
    let (mut pending, mut second) = peer.created(11, &[12; 32], &response).unwrap();
    if stage < 192 {
        mutate(&mut second, raw);
        let _ = sender.created(&second, NOW);
        return;
    }
    let Some((created, _)) = sender.created(&second, NOW).unwrap() else {
        return;
    };
    let _ = pending.push(raw);
    let payload = encode(&[Block::RouterInfo {
        flags: 0,
        fragment: 1,
        data: &raw[..raw.len().min(MAX_PAYLOAD - 5)],
    }]);
    let key = X25519::new(&[13; 32]).unwrap();
    let limit = 40 + usize::from(stage & 31) * 48;
    if let Ok(payload) = payload
        && let Ok((_, mut packets)) = created.confirm(&key, &payload, limit)
    {
        if stage & 32 != 0 {
            mutate(&mut packets[0], raw);
        }
        for packet in packets.iter().rev() {
            let _ = pending.push(packet);
            let _ = pending.push(packet);
        }
    }
});
