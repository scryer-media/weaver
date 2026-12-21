// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::noise::X25519;
use weaver_i2p_proto::ratchet::payload::{Block, encode};
use weaver_i2p_proto::ratchet::{Ephemeral, Initiator, Responder, Suite};

const NOW: u64 = 1_800_000_000;

/// An ephemeral from fixed bytes: the seed, with a counter in its first
/// byte for each Elligator2 retry.
fn ephemeral(seed: &[u8; 33]) -> Option<Ephemeral> {
    let mut round = 0u8;
    Ephemeral::generate(|buf| {
        buf.copy_from_slice(seed);
        buf[0] ^= round;
        round = round.wrapping_add(1);
    })
    .ok()
}

fuzz_target!(|input: &[u8]| {
    let Some((&stage, raw)) = input.split_first() else {
        return;
    };
    let local = X25519::new(&[3; 32]).unwrap();
    let remote = X25519::new(&[4; 32]).unwrap();
    let responder_key = local.public_key().unwrap();
    if stage < 64 {
        // Raw New Session bytes: length, Elligator2 and AEAD framing.
        let suite = Suite::try_from(4 + stage % 4).unwrap();
        let _ = Responder::accept(suite, &local, raw, NOW);
        return;
    }
    // Classic only past this point: the ML-KEM suites draw key material
    // inside the library, and a reproducer must not depend on it.
    let Some((seed, plain)) = raw.split_first_chunk::<33>() else {
        return;
    };
    let Some(first_ephemeral) = ephemeral(seed) else {
        return;
    };
    if stage < 160 {
        // The bytes as the New Session plaintext, sealed to the responder.
        let Ok((_, first)) =
            Initiator::start(Suite::Classic, &remote, &responder_key, first_ephemeral, plain)
        else {
            return;
        };
        let _ = Responder::accept(Suite::Classic, &local, &first, NOW);
        return;
    }
    let new = encode(&[Block::DateTime(NOW as u32)]).unwrap();
    let (mut initiator, first) = Initiator::start(
        Suite::Classic,
        &remote,
        &responder_key,
        first_ephemeral,
        &new,
    )
    .unwrap();
    if stage < 192 {
        // Raw reply bytes behind a valid tag: the reply framing.
        let mut wire = initiator.tags().next().unwrap().to_vec();
        wire.extend_from_slice(plain);
        let _ = initiator.finish(&remote, &wire);
        return;
    }
    // The bytes as the reply plaintext, sealed by the responder.
    let (responder, _) = Responder::accept(Suite::Classic, &local, &first, NOW).unwrap();
    let mut reply_seed = *seed;
    reply_seed[1] ^= 0x80;
    let Some(reply_ephemeral) = ephemeral(&reply_seed) else {
        return;
    };
    let Ok((_, reply)) = responder.reply(reply_ephemeral, plain) else {
        return;
    };
    let _ = initiator.finish(&remote, &reply);
});
