// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::{
    DestHash,
    datagram::{Datagram2, Datagram3, Kind, unwrap},
};

const TARGET: DestHash = DestHash::new([9; 32]);

fn body(kind: Kind, body: &mut [u8]) {
    match kind {
        // Neither has a body parser of its own here.
        Kind::Raw | Kind::Datagram1 => {}
        Kind::Datagram2 => {
            let copy = body.to_vec();
            let _ = Datagram2::verify(body, TARGET);
            assert_eq!(body, copy, "verification restores the datagram");
        }
        Kind::Datagram3 => {
            let _ = Datagram3::decode(body);
        }
    }
}

// The first byte picks a datagram body to read directly, so the body
// parsers are reached without a valid gzip envelope; otherwise the input
// is a whole Data payload.
fuzz_target!(|data: &[u8]| {
    let Some((&pick, rest)) = data.split_first() else {
        return;
    };
    match pick % 3 {
        0 => {
            if let Ok(mut envelope) = unwrap(rest) {
                body(envelope.kind, &mut envelope.body);
            }
        }
        1 => body(Kind::Datagram2, &mut rest.to_vec()),
        _ => body(Kind::Datagram3, &mut rest.to_vec()),
    }
});
