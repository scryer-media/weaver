// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

impl Sender {
    /// The masked length, with only the ciphertext and tag left in `out`.
    fn seal(&mut self, blocks: &[Block<'_>], out: &mut Vec<u8>) -> Result<[u8; 2], Error> {
        self.seal_prefixed(blocks, out)?;
        let prefix = [out[0], out[1]];
        out.drain(..2);
        Ok(prefix)
    }
}

fn pair() -> (Sender, Receiver) {
    let key = std::array::from_fn(|i| i as u8);
    let sip = std::array::from_fn(|i| (i % 16) as u8);
    (
        Sender::new(&key, &sip).unwrap(),
        Receiver::new(&key, &sip).unwrap(),
    )
}

#[test]
fn two_consecutive_openssl_frames() {
    // OpenSSL SIPHASH with 8-byte output, ChaCha20 (block 0 for
    // Poly1305, block 1 for the message), and POLY1305 over RFC 8439 input.
    let (mut tx, mut rx) = pair();
    let first = [Block::DateTime(0x65012345), Block::Padding(&[0xaa, 0xbb])];
    for (blocks, prefix, ciphertext) in [
        (
            first.as_slice(),
            [0x24, 0x7e],
            "18b84654acc5e32f1363f6da50e2dcc50303cec9b438a3c7188288ce",
        ),
        (&[], [0x8f, 0x4e], "a8d30d2553bfe08494e6aa8fd5b07296"),
    ] {
        let mut wire = Vec::with_capacity(wire_len(blocks).unwrap() + 2);
        let allocation = wire.as_ptr();
        tx.seal_prefixed(blocks, &mut wire).unwrap();
        assert_eq!(allocation, wire.as_ptr());
        assert_eq!(&wire[..2], &prefix);
        let mut buf = wire.split_off(2);
        assert_eq!(buf, hex::decode(ciphertext).unwrap());
        assert_eq!(rx.length(prefix), Ok(buf.len()));
        assert!(rx.open(&mut buf).unwrap().eq(blocks.iter().copied()));
    }
    assert_eq!(rx.direction.sequence, 2);
}

#[test]
fn owned_handoff_reuses_the_receive_allocation_for_every_payload() {
    let (mut tx, mut rx) = pair();
    let (_, mut borrowed) = pair();
    let payloads: [[u8; 1037]; 16] = std::array::from_fn(|i| [i as u8; 1037]);
    let blocks = payloads.each_ref().map(|bytes| Block::I2np(bytes));
    let mut body = Vec::new();
    let prefix = tx.seal(&blocks, &mut body).unwrap();
    let mut copy = body.clone();
    let original = body.as_ptr_range();
    assert_eq!(rx.length(prefix), Ok(body.len()));
    assert_eq!(borrowed.length(prefix), Ok(copy.len()));
    let frame = rx.open_owned(body).unwrap();
    assert!(!frame.terminated());
    assert!(frame.blocks().eq(borrowed.open(&mut copy).unwrap()));
    for block in frame.blocks() {
        let Block::I2np(bytes) = block else {
            panic!("unexpected block")
        };
        assert!(original.contains(&bytes.as_ptr()));
    }
}

#[test]
fn confirmed_requires_one_record_then_optional_options_and_padding() {
    let mut buf = Vec::new();
    let ri = [0xa2; crate::ROUTER_INFO_MAX];
    let pad = [0xf5; 5];
    for padding in [&[][..], pad.as_slice()] {
        encode_confirmed(&ri, padding, &mut buf).unwrap();
        assert_eq!(&buf[..4], &[2, 12, 1, 0]);
        assert_eq!(decode_confirmed(&buf), Ok(ri.as_slice()));

        // Options come between the record and the padding.
        encode_confirmed(&ri, &[], &mut buf).unwrap();
        buf.extend_from_slice(&[1, 0, 12]);
        buf.extend_from_slice(&[0; 12]);
        if !padding.is_empty() {
            buf.extend_from_slice(&[254, 0, padding.len() as u8]);
            buf.extend_from_slice(padding);
        }
        assert_eq!(decode_confirmed(&buf), Ok(ri.as_slice()));
    }
    for suffix in [
        &[2, 0, 2, 0, 0][..],
        &[3, 0, 0],
        &[240, 0, 0],
        &[254, 0, 0, 254, 0, 0],
        &[254, 0, 1],
        &[1, 0, 0],
        &[1, 0, 12, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0],
    ] {
        encode_confirmed(&ri, &[], &mut buf).unwrap();
        buf.extend_from_slice(suffix);
        assert!(decode_confirmed(&buf).is_err());
    }
    assert!(decode_confirmed(&[]).is_err());
    assert!(decode_confirmed(&[254, 0, 0]).is_err());
    assert!(encode_confirmed(&ri, &[0; MAX_PLAIN], &mut buf).is_err());
}

#[test]
fn compound_frame_closes_both_directions_after_termination() {
    let (mut tx, mut rx) = pair();
    let mut buf = Vec::new();
    let blocks = [
        Block::RouterInfo {
            flood: true,
            record: &[0x20; 500],
        },
        Block::Options(&[0x60; 12]),
        Block::I2np(&[3; 10]),
        Block::I2np(&[2; 20]),
        Block::Termination {
            received: 0x0102030405060708,
            reason: crate::termination::Termination::Shutdown,
            data: &[6, 7],
        },
        Block::Padding(&[]),
    ];
    let prefix = tx.seal(&blocks, &mut buf).unwrap();
    assert_eq!(wire_len(&blocks), Ok(buf.len()));
    assert_eq!(rx.length(prefix), Ok(buf.len()));
    assert!(rx.open(&mut buf).unwrap().eq(blocks));
    assert_eq!(tx.seal(&[], &mut buf), Err(Error::InvalidState));
    assert_eq!(rx.length(prefix), Err(Error::InvalidState));
}

#[test]
fn unknown_extensions_skipped_only_before_termination_or_padding() {
    let extension = [55, 0, 1, 42];
    let date = [0, 0, 4, 0, 0, 0, 1];
    let frame = [extension.as_slice(), &date, &extension].concat();
    let (blocks, _) = blocks::data(&frame).unwrap();
    assert!(blocks.eq([Block::DateTime(1)]));
    for last in [&[254, 0, 0][..], &[4, 0, 9, 0, 0, 0, 0, 0, 0, 0, 0, 1]] {
        let bytes = [last, &extension].concat();
        assert!(matches!(blocks::data(&bytes), Err(Error::InvalidOrder)));
    }
    let mut partial = frame;
    partial.pop();
    assert!(blocks::data(&partial).is_err());
}

#[test]
fn invalid_frame_does_not_advance_sender_or_allocate() {
    let (mut tx, mut rx) = pair();
    let mut buf = Vec::new();
    let pad = vec![0; MAX_PLAIN - 3];
    let full = Block::Padding(&pad);
    assert_eq!(
        tx.seal(&[Block::DateTime(1), full], &mut buf),
        Err(Error::InvalidLength)
    );
    assert_eq!(wire_len(&[full, full]), Err(Error::InvalidOrder));
    assert_eq!(wire_len(&[Block::I2np(&[0; 8])]), Err(Error::InvalidBlock));
    assert_eq!(buf.capacity(), 0);
    let prefix = tx.seal(&[full], &mut buf).unwrap();
    assert_eq!(rx.length(prefix), Ok(65535));
    assert!(rx.open(&mut buf).unwrap().eq([full]));
}

#[test]
fn short_length_or_bad_tag_is_fatal() {
    let (_, mut rx) = pair();
    assert_eq!(rx.length([0x24, 0x62]), Err(Error::InvalidLength));
    assert_eq!(rx.length([0, 0]), Err(Error::InvalidState));

    let (mut tx, mut rx) = pair();
    let mut buf = Vec::new();
    let prefix = tx.seal(&[Block::DateTime(5)], &mut buf).unwrap();
    rx.length(prefix).unwrap();
    assert_eq!(rx.length(prefix), Err(Error::InvalidState));
    buf[0] ^= 1;
    assert!(matches!(rx.open(&mut buf), Err(Error::Crypto)));
    assert!(buf.is_empty());
    assert_eq!(rx.direction.sequence, 0);
    assert_eq!(rx.length(prefix), Err(Error::InvalidState));
}

#[test]
fn counters_never_wrap() {
    let (mut tx, mut rx) = pair();
    tx.direction.sequence = u64::MAX - 1;
    rx.direction.sequence = u64::MAX - 1;
    let mut buf = Vec::new();
    let prefix = tx.seal(&[], &mut buf).unwrap();
    rx.length(prefix).unwrap();
    rx.open(&mut buf).unwrap();
    assert_eq!(tx.seal(&[], &mut buf), Err(Error::Exhausted));
    assert_eq!(rx.direction.sequence, u64::MAX);
}
