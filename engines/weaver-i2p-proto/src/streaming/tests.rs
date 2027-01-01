// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use flate2::{Compression, GzBuilder};
use std::io::Write;

fn local() -> Local {
    let key = Ed25519KeyPair::from_seed_unchecked(&[5; 32]).unwrap();
    let mut destination = vec![0; 391];
    destination[352..384].copy_from_slice(key.public_key().as_ref());
    destination[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    Local::new(destination.into(), &[5; 32]).unwrap()
}

fn compressed(wire: &[u8]) -> Vec<u8> {
    let mut encoder = GzBuilder::new()
        .operating_system(6)
        .write(Vec::new(), Compression::fast());
    encoder.write_all(wire).unwrap();
    let gzip = encoder.finish().unwrap();
    let mut data = (gzip.len() as u32).to_be_bytes().to_vec();
    data.extend(gzip);
    data
}

#[test]
fn signed_initial_syn_accepts_omitted_hash_but_rejects_partial_hashes() {
    let local = local();
    let peer = DestHash::new([11; 32]);
    let syn = Packet {
        receive_id: 2,
        syn: true,
        ..Default::default()
    };
    let data = local.encode(&syn, peer, 0, 0, 3).unwrap();
    for words in [0usize, 1, 7, 8] {
        let mut wire = decode(&data).unwrap().wire;
        wire[16] = words as u8;
        wire.drain(17 + 4 * words..49);
        let start = wire.len() - 64;
        wire[start..].fill(0);
        let sig = local.key.try_sign(&wire).unwrap();
        wire[start..].copy_from_slice(sig.as_ref());
        let frame = decode(&compressed(&wire)).unwrap();
        assert_eq!(
            frame.verify(local.hash(), peer, None, 0).is_ok(),
            matches!(words, 0 | 8)
        );
    }
}

#[test]
fn paced_data_size_matches_the_encoder_for_every_payload_length() {
    let local = local();
    let seed = Bytes::from((0..MTU).map(|n| (n * 31 + 7) as u8).collect::<Vec<_>>());
    for len in 0..=MTU {
        for delay in [None, Some(0), Some(61_000)] {
            let packet = Packet {
                send_id: 9,
                receive_id: 42,
                seq: 1,
                ack: Some(3),
                payload: seed.slice(..len),
                delay,
                ..Packet::default()
            };
            let encoded = local.encode(&packet, local.hash(), 123, 456, 7).unwrap();
            assert_eq!(data_size(len, delay.is_some()), encoded.len());
        }
    }
}

#[test]
fn data_header_and_plain_ack_are_network_order() {
    let local = local();
    let packet = Packet {
        send_id: 9,
        receive_id: 42,
        ack: Some(5),
        nacks: Nacks::Listed(vec![1, 3]),
        delay: Some(0),
        ..Packet::default()
    };
    let data = local
        .encode(&packet, local.hash(), 0x1234, 0xbada, 7)
        .unwrap();
    assert_eq!(
        &data[..14],
        &[0, 0, 0, 55, 31, 139, 8, 0, 18, 52, 186, 218, 2, 6]
    );
    let frame = decode(&data).unwrap();
    assert_eq!((frame.from_port, frame.to_port), (0x1234, 0xbada));
    assert_eq!(
        frame.wire,
        [
            0, 0, 0, 9, 0, 0, 0, 42, 0, 0, 0, 0, 0, 0, 0, 5, 2, 0, 0, 0, 1, 0, 0, 0, 3, 7, 0, 64,
            0, 2, 0, 0
        ]
    );
    let ack = frame
        .verify(local.hash(), local.hash(), None, 0)
        .unwrap()
        .packet;
    assert!(ack.nacks.iter().eq([1, 3]));
    assert_eq!(ack.delay, Some(0));
}

#[test]
fn signed_syn_binds_peer_recipient_and_payload_and_close_uses_prior_key() {
    let sender = local();
    let recipient = DestHash::new([7; 32]);
    let syn = Packet {
        receive_id: 5,
        syn: true,
        mtu: Some(1812),
        payload: Bytes::from_static(b"first"),
        ..Packet::default()
    };
    let data = sender.encode(&syn, recipient, 0, 80, 3).unwrap();
    let verify = |frame: Frame| frame.verify(sender.hash(), recipient, None, 0);
    assert!(
        decode(&data)
            .unwrap()
            .verify(sender.hash(), sender.hash(), None, 0)
            .is_err()
    );
    assert!(
        decode(&data)
            .unwrap()
            .verify(recipient, recipient, None, 0)
            .is_err()
    );
    let mut tampered = decode(&data).unwrap();
    *tampered.wire.last_mut().unwrap() ^= 1;
    assert!(matches!(verify(tampered), Err(Error::Signature)));
    let first = verify(decode(&data).unwrap()).unwrap();
    assert_eq!(first.packet.mtu, Some(1812));
    assert_eq!(first.resend_delay, 3);
    let fin = Packet {
        send_id: 3,
        receive_id: 5,
        seq: 1,
        close: true,
        ack: Some(0),
        ..Packet::default()
    };
    let data = sender.encode(&fin, recipient, 0, 80, 2).unwrap();
    assert!(verify(decode(&data).unwrap()).is_err());
    let received = decode(&data)
        .unwrap()
        .verify(sender.hash(), recipient, first.signer.as_ref(), 0)
        .unwrap();
    assert!(received.packet.close);
    assert_eq!(received.resend_delay, 2);
}

// Only a signed packet with no key of its own, a CLOSE or RESET, takes
// the stream's stored key; data, ACKs and the SYN that carries its key
// are verified without it.
#[test]
fn only_a_signed_packet_without_its_own_key_needs_the_stored_one() {
    let local = local();
    let frame = |packet: Packet| {
        let data = local.encode(&packet, local.hash(), 1, 2, 9).unwrap();
        decode(&data).unwrap()
    };
    let base = || Packet {
        send_id: 1,
        receive_id: 2,
        seq: 1,
        ack: Some(0),
        ..Packet::default()
    };
    let syn = Packet {
        send_id: 0,
        seq: 0,
        syn: true,
        ..base()
    };
    let data = Packet {
        payload: Bytes::from_static(b"data"),
        ..base()
    };
    let close = Packet {
        close: true,
        ..base()
    };
    let reset = Packet {
        reset: true,
        ..base()
    };
    let needs = [syn, base(), data, close, reset].map(|p| frame(p).needs_key());
    assert_eq!(needs, [false, false, false, true, true]);
}

// Holes read from a window encode byte for byte as the list of the same
// sequences, over seeded spans from empty to full and sparse to dense.
#[test]
fn holes_encode_exactly_as_the_list_they_name() {
    let local = local();
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let mut draw = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for round in 0..3000 {
        let from = (draw() % 100_000) as u32;
        let len = (draw() % (HOLE_SPAN as u64 + 1)) as usize;
        let density = draw() % 8;
        let bits = std::array::from_fn(|_| match density {
            0 => 0,
            7 => u64::MAX,
            d => (0..d).fold(0, |bits, _| bits | draw()),
        });
        let holes = Box::new(Holes::new(from, len, bits));
        let list: Vec<u32> = (0..len)
            .filter(|&i| bits[i / 64] >> (i % 64) & 1 == 0)
            .map(|i| from + i as u32)
            .collect();
        assert!(
            Nacks::Holes(holes.clone()).iter().eq(list.iter().copied()),
            "round {round}"
        );
        let packet = |nacks| Packet {
            send_id: 1,
            receive_id: 2,
            ack: Some(from + len as u32),
            nacks,
            ..Packet::default()
        };
        let read = Nacks::Holes(holes);
        let listed = Nacks::Listed(list);
        assert_eq!(read.len(), listed.len());
        let encode = |p: &Packet| local.encode(p, local.hash(), 1, 2, 9).ok();
        assert_eq!(
            encode(&packet(read)),
            encode(&packet(listed)),
            "round {round}"
        );
    }
}

// i2pd and Java end an ACK on a packet they hold: i2pd's `SendQuickAck`
// moves the ACK-through back to the last one whose holes it could list
// (Streaming.cpp:1326-1350), and Java names the highest it holds
// (`MessageInputStream.updateAcks`, 222-232). Weaver ends one on a packet
// it lists missing when more are missing than fit, and both senders read
// that as missing (Streaming.cpp:791-812, Connection.java:531-552).
#[test]
fn an_ack_is_read_whether_or_not_it_ends_on_a_packet_it_names_missing() {
    let local = local();
    let read = |ack: u32, nacks: &[u32], delay: u16| {
        let mut wire = Vec::new();
        for n in [9, 42, 0, ack] {
            wire.extend(u32::to_be_bytes(n));
        }
        wire.push(nacks.len() as u8);
        for n in nacks {
            wire.extend(n.to_be_bytes());
        }
        wire.push(0);
        for n in [DELAY, 2, delay] {
            wire.extend(n.to_be_bytes());
        }
        decode(&compressed(&wire))
            .unwrap()
            .verify(local.hash(), local.hash(), None, 0)
            .map(|received| received.packet)
    };
    let run: Vec<u32> = (100..355).collect();
    for (ack, nacks, delay) in [
        // i2pd: more missing than it can list, then a dropped packet.
        (20, &[11, 13][..], 60_000),
        (10, &[], 60_000),
        (20, &[11, 13], 65_535),
        // Java, choking.
        (20, &[11, 12, 19], 61_000),
        // Weaver: 255 listed, the last of them the ACK-through.
        (354, &run, 60_001),
    ] {
        let packet = read(ack, nacks, delay).unwrap();
        assert_eq!((packet.ack, packet.delay), (Some(ack), Some(delay)));
        assert!(packet.nacks.iter().eq(nacks.iter().copied()));
    }
    // A packet past the ACK-through is no part of the report, and the list
    // ascends.
    for nacks in [&[21][..], &[11, 21], &[13, 11], &[11, 11]] {
        assert!(matches!(read(20, nacks, 0), Err(Error::Ack)));
    }
}

#[test]
fn the_resend_delay_byte_is_read_after_any_number_of_nacks() {
    let local = local();
    for count in [0u32, 1, 7] {
        let packet = Packet {
            send_id: 1,
            receive_id: 2,
            seq: 0,
            ack: Some(100),
            nacks: Nacks::Listed((0..count).map(|n| n * 3 + 1).collect()),
            ..Packet::default()
        };
        let data = local.encode(&packet, local.hash(), 1, 2, 9).unwrap();
        let received = decode(&data)
            .unwrap()
            .verify(local.hash(), local.hash(), None, 0)
            .unwrap();
        assert_eq!(received.resend_delay, 9);
        assert_eq!(received.packet.nacks.len(), count as usize);
    }
}

#[test]
fn signed_close_at_sequence_zero_is_accepted_without_payload() {
    let sender = local();
    let recipient = DestHash::new([7; 32]);
    let key = Verifier::destination(&sender.destination).unwrap();
    let close = |payload: &'static [u8]| Packet {
        send_id: 3,
        receive_id: 5,
        ack: Some(0),
        close: true,
        payload: Bytes::from_static(payload),
        ..Packet::default()
    };
    let data = sender.encode(&close(b""), recipient, 0, 80, 2).unwrap();
    let frame = decode(&data).unwrap();
    assert_eq!(&frame.wire[18..20], &[0x00, 0x0a]);
    let received = frame
        .verify(sender.hash(), recipient, Some(&key), 0)
        .unwrap()
        .packet;
    assert!(received.close && received.seq == 0 && received.payload.is_empty());
    // Sequence 0 never carries data, signed or not.
    let data = sender.encode(&close(b"x"), recipient, 0, 80, 2).unwrap();
    let refused = decode(&data)
        .unwrap()
        .verify(sender.hash(), recipient, Some(&key), 0);
    assert!(matches!(refused, Err(Error::Flags)));
    // Without the signature the CLOSE is refused.
    let mut wire = decode(&sender.encode(&close(b""), recipient, 0, 80, 2).unwrap())
        .unwrap()
        .wire;
    wire[19] &= !(SIGNED as u8);
    let options = short(&wire[20..22]) as usize;
    wire.drain(22 + options - 64..22 + options);
    wire[20..22].copy_from_slice(&((options - 64) as u16).to_be_bytes());
    let unsigned = decode(&compressed(&wire)).unwrap();
    assert!(matches!(
        unsigned.verify(sender.hash(), recipient, Some(&key), 0),
        Err(Error::Flags)
    ));
}

#[test]
fn compressed_packet_requires_intact_crc_single_member_and_bounded_output() {
    let raw = [0; MAX_PACKET];
    let mut valid = compressed(&raw);
    assert_eq!(decode(&valid).unwrap().wire, raw);
    for len in 0..valid.len() {
        assert!(decode(&valid[..len]).is_err());
    }
    let mut over = valid.clone();
    over.extend(&valid[4..]);
    let len = (over.len() - 4) as u32;
    over[..4].copy_from_slice(&len.to_be_bytes());
    assert!(decode(&over).is_err());
    let i = valid.len() - 8;
    valid[i] ^= 1;
    assert!(matches!(decode(&valid), Err(Error::Gzip)));
    assert!(matches!(
        decode(&compressed(&[0; MAX_PACKET + 1])),
        Err(Error::Size)
    ));
}

#[test]
fn malformed_optional_fields_and_unsigned_close_fail_closed() {
    for flags in [SYN, CLOSE, RESET, SIGNED, FROM, DELAY, MAX_SIZE, OFFLINE] {
        let mut wire = [0; HEADER];
        wire[18..20].copy_from_slice(&flags.to_be_bytes());
        let frame = decode(&compressed(&wire)).unwrap();
        let hash = DestHash::new([0; 32]);
        assert!(frame.verify(hash, hash, None, 0).is_err());
    }
}

// Java and i2pd write gzip's extra flags as 2, and no reader checks them.
#[test]
fn the_gzip_extra_flags_byte_is_two_and_any_value_is_read() {
    let local = local();
    let packet = Packet {
        send_id: 9,
        receive_id: 42,
        seq: 1,
        ack: Some(3),
        payload: Bytes::from_static(b"data"),
        ..Packet::default()
    };
    let mut data = local
        .encode(&packet, local.hash(), 1, 2, 7)
        .unwrap()
        .to_vec();
    assert_eq!(&data[4..14], &[31, 139, 8, 0, 0, 1, 0, 2, 2, 6]);
    for xfl in [0, 2, 4] {
        data[12] = xfl;
        assert_eq!(decode(&data).unwrap().wire.len(), 22 + 4);
    }
}
