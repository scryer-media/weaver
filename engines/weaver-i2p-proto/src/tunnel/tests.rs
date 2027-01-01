// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use aws_lc_rs::digest::digest;

#[test]
fn both_layer_operations_match_independent_openssl_results() {
    // OpenSSL AES-256-ECB twice on the first block and AES-256-CBC
    // with the intermediate IV on the remainder, all without padding.
    let key = std::array::from_fn(|i| i as u8);
    let iv_key = std::array::from_fn(|i| i as u8 + 32);
    let hop = Layer::new(&key, &iv_key).unwrap();
    let plain = std::array::from_fn(|i| i as u8);
    let mut body = plain;
    hop.encrypt(&mut body).unwrap();
    assert_eq!(
        hex::encode(digest(&SHA256, &body)),
        "583ad54466b2aa93f43aae0085648aebbdb80dd07da31e67dee016002e4ba705"
    );
    hop.decrypt(&mut body).unwrap();
    assert_eq!(body, plain);
    hop.decrypt(&mut body).unwrap();
    assert_eq!(
        hex::encode(digest(&SHA256, &body)),
        "12ea7fd53eca23e6d66a536b5bf8ced04a685fa4e6af9557dc42d1b99998ece3"
    );
    hop.encrypt(&mut body).unwrap();
    assert_eq!(body, plain);
}

#[test]
fn mixed_delivery_matches_wire_and_checksum() {
    let fragments = [
        Fragment::First {
            delivery: Delivery::Tunnel {
                gateway: RouterHash::new([0xa5; 32]),
                id: 0x01020304,
            },
            id: Some(0x0a0b0c0d),
            data: &[0xab, 0xcf],
        },
        Fragment::Follow {
            id: 0x0a0b0c0d,
            number: 1,
            last: true,
            data: &[0x99],
        },
        Fragment::First {
            delivery: Delivery::Router(RouterHash::new([0xdd; 32])),
            id: None,
            data: &[0xef],
        },
        Fragment::First {
            delivery: Delivery::Local,
            id: None,
            data: &[0, 1, 2],
        },
    ];
    let mut body = [0; 1024];
    pack(&fragments, &mut body, |bytes| {
        for (i, b) in bytes.iter_mut().enumerate() {
            *b = i as u8;
        }
    })
    .unwrap();
    assert_eq!(&body[16..20], &[0x64, 0xe1, 0xbe, 0x45]);
    assert_eq!(body[928], 0);
    assert_eq!(&body[929..934], &[0x28, 1, 2, 3, 4]);
    assert_eq!(body[974], 0x83);
    assert_eq!(body[982], 0x40);
    assert!(parse(&body).unwrap().eq(fragments));
    // Only the instruction stream and IV affect the checksum.
    body[20] = 0xff;
    assert!(parse(&body).unwrap().eq(fragments));
    for i in [0, 16, 929, 1023] {
        body[i] ^= 1;
        assert!(matches!(parse(&body), Err(Error::Checksum)));
        body[i] ^= 1;
    }
}

#[test]
fn every_padding_pair_matches_the_wire_mapping() {
    for word in 0..=u16::MAX {
        assert_eq!(padding_byte(word.to_le_bytes()), (word % 255) as u8 + 1);
    }
}

#[test]
fn delimiter_matches_linear_search_at_every_offset() {
    let mut body = [0; 1024];
    for i in PREFIX..=body.len() {
        let expected = body[PREFIX..].iter().position(|&b| b == 0);
        assert_eq!(delimiter(&body), expected.map(|offset| PREFIX + offset));
        if i < body.len() {
            body[i] = ((i * 137 + i / 256) % 255) as u8 + 1;
        }
    }
}

#[test]
fn packing_uses_one_draw_and_preserves_the_chunked_wire_layout() {
    let data = [0x5a; MAX_FRAGMENTS_BYTES - FOLLOW_HEADER];
    for space in [0, 1, 127, 128, 129, 512, data.len() - 1] {
        let fragment = Fragment::Follow {
            id: 42,
            number: 1,
            last: true,
            data: &data[..data.len() - space],
        };
        let seed: [u8; IV + MAX_FRAGMENTS_BYTES * 2 + 4] =
            std::array::from_fn(|i| (i * 137 + i / 256) as u8);
        let mut source = seed.as_slice();
        let mut draw = |out: &mut [u8]| {
            let (head, tail) = source.split_at(out.len());
            out.copy_from_slice(head);
            source = tail;
        };
        let mut expected = [0; 1024];
        draw(&mut expected[..IV]);
        for chunk in expected[PREFIX..PREFIX + space].chunks_mut(128) {
            let mut bytes = [0; 256];
            draw(&mut bytes[..chunk.len() * 2]);
            for (dst, pair) in chunk.iter_mut().zip(bytes.as_chunks::<2>().0) {
                *dst = (u16::from_le_bytes(*pair) % 255) as u8 + 1;
            }
        }
        let start = PREFIX + space + 1;
        fragment.write(&mut expected[start..]);
        let sum = checksum(&expected[start..], &expected[..IV]);
        expected[IV..PREFIX].copy_from_slice(&sum);
        let mut id = [0; 4];
        draw(&mut id);
        let mut actual = [0; 1024];
        let mut draws = 0;
        let candidate = pack_with_id(&[fragment], &mut actual, |out| {
            draws += 1;
            assert_eq!(out.len(), IV + space * 2 + 4);
            out.copy_from_slice(&seed[..out.len()]);
        })
        .unwrap();
        assert_eq!(draws, 1);
        assert_eq!(candidate.to_be_bytes(), id);
        assert_eq!(actual, expected);
    }
}

#[test]
fn exact_fit_and_failed_pack_leave_no_partial_frame() {
    let mut body = [0; 1024];
    let full = Fragment::Follow {
        id: 42,
        number: 63,
        last: true,
        data: &[8; 996],
    };
    pack(&[full], &mut body, |b| b.fill(0)).unwrap();
    assert_eq!(&body[20..22], &[0, 0xff]);
    assert!(parse(&body).unwrap().eq([full]));
    let old = body;
    assert_eq!(
        pack(&[full, full], &mut body, |_| panic!(
            "invalid pack drew entropy"
        )),
        Err(Error::TooLarge)
    );
    assert_eq!(body, old);
    pack(&[], &mut body, |b| b.fill(0)).unwrap();
    assert!(body[20..1023].iter().all(|&b| b != 0));
    assert_eq!(parse(&body).unwrap().count(), 0);
    body[1023] = 1;
    assert!(matches!(parse(&body), Err(Error::MissingDelimiter)));
}

#[test]
fn malformed_trailing_instruction_rejects_the_whole_body() {
    for bad in [
        &[0, 0, 0][..],
        &[0, 0, 2, 1],
        &[0x40, 1],
        &[0x60, 0, 1, 1],
        &[0x10, 0, 1, 1],
        &[0x04, 0, 1, 1],
        &[0x08, 0, 0, 1],
        &[0x81, 1, 2, 3, 4, 0, 1, 1],
        &[0xfe, 1, 2, 3, 4, 0, 1, 1],
        &[0x83, 1, 2, 3, 4, 0, 0],
    ] {
        let mut body = [1; 1024];
        let start = 1024 - bad.len() - 4;
        body[start - 1] = 0;
        body[start..start + 4].copy_from_slice(&[0, 0, 1, 10]);
        body[start + 4..].copy_from_slice(bad);
        let sum = checksum(&body[start..], &body[..16]);
        body[16..20].copy_from_slice(&sum);
        assert!(parse(&body).is_err());
    }
    let mut invalid_tunnel = [0; 40];
    invalid_tunnel[0] = 0x20;
    invalid_tunnel[38] = 1;
    assert_eq!(
        validate_fragments(&invalid_tunnel),
        Err(Error::InvalidDelivery)
    );
}
