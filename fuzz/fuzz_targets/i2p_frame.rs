// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#![no_main]

use libfuzzer_sys::fuzz_target;
use weaver_i2p_proto::frame::{Receiver, decode_confirmed, wire_len};
use weaver_i2p_proto::noise::ChaChaPoly;

fuzz_target!(|data: &[u8]| {
    let _ = decode_confirmed(data);
    let Ok(len) = u16::try_from(data.len().saturating_add(16)) else {
        return;
    };

    // Give the parser authenticated arbitrary plaintext so the fuzzer can
    // explore malformed blocks, including unknown types and trailing bytes.
    let key = [0; 32];
    let sip = std::array::from_fn(|i| (i % 16) as u8);
    let mut rx = Receiver::new(&key, &sip).unwrap();
    let mut buf = Vec::with_capacity(usize::from(len));
    buf.extend_from_slice(data);
    ChaChaPoly::new(&key)
        .unwrap()
        .seal([0; 12], &[], &mut buf)
        .unwrap();
    // First SipHash-2-4 mask for this key and IV.
    assert_eq!(rx.length((len ^ 0x2462).to_be_bytes()), Ok(buf.len()));
    if let Ok(blocks) = rx.open(&mut buf) {
        let mut known = 0;
        for block in blocks {
            known += wire_len(&[block]).unwrap() - 16;
        }
        assert!(known <= data.len());
    }
    assert_eq!(buf, data);
});
