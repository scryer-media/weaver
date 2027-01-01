// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::noise::X25519;
use weaver_i2p_proto::ntcp2::{Error, Initiator, Request, Target};

fuzz_target!(|input: &[u8]| {
    let Some((&stage, raw)) = input.split_first() else {
        return;
    };
    let local = X25519::new(&[3; 32]).unwrap();
    let target = Target {
        hash: [1; 32],
        iv: [2; 16],
        static_key: local.public_key().unwrap(),
        version: 2 + stage % 4,
        network: 77,
    };
    if stage < 128 {
        // Let the marker choose the size of the following encrypted field.
        if let Some((x, body)) = raw.split_first_chunk::<32>()
            && let Ok(request) = Request::begin(target, *x)
        {
            let _ = request.read(body, &local, 100);
        }
    } else {
        let _ = exchange(
            Target {
                version: 2,
                ..target
            },
            &local,
            stage,
            raw,
        );
    }
});

// Construct an authenticated prefix to reach each later read. Use classic
// XK so a reproducer has no dependence on provider-generated randomness.
fn exchange(target: Target, local: &X25519, stage: u8, raw: &[u8]) -> Result<(), Error> {
    let (initiator, first) = Initiator::start(target, &[4; 32], 100, &[], 512)?;
    let request = Request::begin(target, first[..32].try_into().unwrap())?;
    let received = request.read(&first[32..], local, 100)?;
    let (responder, second) = received.respond(&[], &[5; 32], 100, &[])?;
    if stage & 1 == 0 {
        initiator.read_created(raw, 100)?;
    } else {
        let created = initiator.read_created(&second, 100)?;
        let (_, mut third) = created.confirm(&[], &X25519::new(&[6; 32])?, &[7; 512])?;
        if stage & 2 == 0 {
            responder.finish(raw)?;
        } else {
            for (byte, mask) in third.iter_mut().rev().zip(raw) {
                *byte ^= mask;
            }
            responder.finish(&third)?;
        }
    }
    Ok(())
}
