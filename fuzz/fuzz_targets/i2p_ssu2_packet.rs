// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::ssu2::packet::{self, Data, Header, MAX_PACKET};

const INTRO: [u8; 32] = [1; 32];
const HEADER: [u8; 32] = [2; 32];

fuzz_target!(|input: &[u8]| {
    let data = Data::new(&INTRO, &HEADER, &[3; 32]).unwrap();
    if input.len() <= MAX_PACKET {
        let _ = data.open(&mut input.to_vec());
        for form in [Header::Short, Header::Long, Header::Handshake] {
            let mut wire = input.to_vec();
            if packet::mask(&mut wire, form, &INTRO, &HEADER).is_ok() {
                let id = packet::destination(&wire, &INTRO).unwrap();
                assert_eq!(id.to_be_bytes(), input[..8]);
                packet::mask(&mut wire, form, &INTRO, &HEADER).unwrap();
                assert_eq!(wire, input);
            }
        }
    }

    if packet::blocks(input).is_ok()
        && let Ok(mut wire) = data.seal_payload(11, 12, true, input)
    {
        let opened = data.open(&mut wire).unwrap();
        assert_eq!(
            (opened.dest, opened.number, opened.immediate),
            (11, 12, true)
        );
        if input.len() >= 8 {
            assert_eq!(opened.payload, input);
        }
    }
});
