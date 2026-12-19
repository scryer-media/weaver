// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::noise::X25519;
use weaver_i2p_proto::ratchet::payload::{Block, encode};
use weaver_i2p_proto::ratchet::{Ephemeral, Initiator, Responder, Suite};

const NOW: u64 = 1_800_000_000;

fn ephemeral(fill: u8) -> Ephemeral {
    let mut next = fill;
    Ephemeral::generate(|buf| {
        buf.fill(next);
        next = next.wrapping_add(1);
    })
    .unwrap()
}

fuzz_target!(|input: &[u8]| {
    let Some((&stage, raw)) = input.split_first() else {
        return;
    };
    let local = X25519::new(&[3; 32]).unwrap();
    let remote = X25519::new(&[4; 32]).unwrap();
    if stage < 128 {
        let suite = Suite::try_from(4 + stage % 4).unwrap();
        let _ = Responder::accept(suite, &local, raw, NOW);
        return;
    }
    // Classic only, so a reproducer does not depend on generated keys.
    let new = encode(&[Block::DateTime(NOW as u32)]).unwrap();
    let (mut initiator, first) = Initiator::start(
        Suite::Classic,
        &remote,
        &local.public_key().unwrap(),
        ephemeral(5),
        &new,
    )
    .unwrap();
    let tag = initiator.tags().next().unwrap();
    if stage < 192 {
        // Reach past the tag lookup with arbitrary reply bytes.
        let mut wire = tag.to_vec();
        wire.extend_from_slice(raw);
        let _ = initiator.finish(&remote, &wire);
        return;
    }
    let (responder, _) = Responder::accept(Suite::Classic, &local, &first, NOW).unwrap();
    let Ok((_, mut reply)) = responder.reply(ephemeral(9), &encode(&[]).unwrap()) else {
        return;
    };
    for (byte, mask) in reply.iter_mut().skip(8).zip(raw) {
        *byte ^= mask;
    }
    let _ = initiator.finish(&remote, &reply);
});
