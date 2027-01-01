// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use aws_lc_rs::digest::{SHA256, digest};

const NOW: u32 = 1_700_000_000;

fn key(byte: u8) -> X25519 {
    X25519::new(&[byte; 32]).unwrap()
}

fn target(version: u8) -> Target {
    Target {
        hash: [1; 32],
        iv: [2; 16],
        static_key: key(3).public_key().unwrap(),
        network: 77,
        version,
    }
}

fn read(target: Target, first: &[u8], now: u32) -> Result<Received, Error> {
    let request = Request::begin(target, first[..32].try_into().unwrap())?;
    let end = 32 + request.remaining_len();
    request.read(&first[32..end], &key(3), now)
}

#[test]
fn classic_matches_independent_noise_and_aes_transcript() {
    // Independent Node crypto fixture using X25519 seeds 3 (responder),
    // 4 and 5 (ephemerals), 6 (initiator), and the exact fields below.
    let (initiator, first) = Initiator::start(target(2), &[4; 32], NOW, &[7; 3], 512).unwrap();
    assert_eq!(
        hex::encode(&first),
        concat!(
            "b41b1c810e48a52b4adb1cd363c4c6ece3553b814532c35335df3f401b92808f",
            "1d32e2ff6b95515fbd4abf191f9bdfd230494ae4074f8f582778ac7a3c8ba4c3",
            "070707",
        )
    );
    let received = read(target(2), &first, NOW).unwrap();
    let (_, second) = received
        .respond(&first[64..], &[5; 32], NOW + 1, &[8; 5])
        .unwrap();
    assert_eq!(
        hex::encode(&second),
        concat!(
            "fd16ff0d3464b8df7a3f726a23ae28a1e23daa71c8f9f93ddb16361b773d48a1",
            "9896f62b967f76ffe3b457362c93a3c419aeb0997e37c84a4149dfa6534844e4",
            "0808080808",
        )
    );
    let created = initiator.read_created(&second[..64], NOW + 1).unwrap();
    let (keys, third) = created.confirm(&second[64..], &key(6), &[9; 512]).unwrap();
    assert_eq!(
        hex::encode(digest(&SHA256, &third)),
        "50639bed0e292290fd76bd40e39f28e092884e81e01406fbc23289138c6f6e59"
    );
    assert_eq!(
        hex::encode(&keys.send_key[..]),
        "a2a2d6315114df30459216d4ce0f7c897ba69dd4c86965b19221125903834a95"
    );
    assert_eq!(
        hex::encode(&keys.recv_key[..]),
        "f65c10b075d5d8173eae20eea62fd61ae15ff7a87c123eb0f38148c8a2ac44b2"
    );
    assert_eq!(
        hex::encode(&keys.send_sip[..]),
        "de5d0b445967a6fad7bc0ce34bdf918b84b4f696e748a122"
    );
    assert_eq!(
        hex::encode(&keys.recv_sip[..]),
        "0d61e16011f6d155fe4c01a545ad274e59284836e273a693"
    );
}

#[test]
fn staged_reads_for_all_suites_and_padding_limits() {
    // Java EncType and EstablishBase sizes, including each hybrid field's MAC.
    for (version, m1, m2, max1, max2) in [
        (2, 64, 64, 880, 880),
        (3, 880, 848, 880, 944),
        (4, 1264, 1168, 1264, 1328),
        (5, 1648, 1648, 1648, 1712),
    ] {
        for (pad1, pad2, size) in [(0, 0, 443), (max1, max2, 4032)] {
            let target = target(version);
            let (initiator, first) =
                Initiator::start(target, &[4; 32], NOW, &vec![7; pad1], size).unwrap();
            assert_eq!(first.len(), m1 + pad1);
            let mut x = first[..32].try_into().unwrap();
            let request = Request::begin(target, x).unwrap();
            Aes256::cbc(&target.hash)
                .unwrap()
                .decrypt(Some(target.iv), &mut x)
                .unwrap();
            assert_eq!(x[31] & 0x80 != 0, version != 2);
            x[31] &= 0x7f;
            assert_eq!(x, key(4).public_key().unwrap());
            assert_eq!(request.remaining_len(), m1 - 32);

            let received = request.read(&first[32..m1], &key(3), NOW + 60).unwrap();
            assert_eq!(received.padding_len(), pad1);
            let (responder, second) = received
                .respond(&first[m1..], &[5; 32], NOW, &vec![8; pad2])
                .unwrap();
            assert_eq!(second.len(), m2 + pad2);
            assert_eq!(initiator.created_len(), m2);
            let created = initiator.read_created(&second[..m2], NOW - 60).unwrap();
            assert_eq!(created.padding_len(), pad2);
            let (send, third) = created
                .confirm(&second[m2..], &key(6), &vec![9; size])
                .unwrap();
            assert_eq!(third.len(), size + 64);
            assert_eq!(responder.confirmed_len(), third.len());
            let confirmed = responder.finish(&third).unwrap();
            assert_eq!(confirmed.payload, vec![9; size]);
            assert_eq!(confirmed.peer_static, key(6).public_key().unwrap());
            let recv = confirmed.secrets;
            assert_eq!(send.send_key, recv.recv_key);
            assert_eq!(send.recv_key, recv.send_key);
            assert_eq!(send.send_sip, recv.recv_sip);
            assert_eq!(send.recv_sip, recv.send_sip);
        }
        assert!(Initiator::start(target(version), &[4; 32], NOW, &vec![0; max1 + 1], 512).is_err());
    }
}

#[test]
fn hybrid_is_selected_by_the_advertised_suite_and_encrypted_marker() {
    let (_, first) = Initiator::start(target(2), &[4; 32], NOW, &[], 512).unwrap();
    assert!(read(target(5), &first, NOW).is_ok());
    let (_, mut first) = Initiator::start(target(3), &[4; 32], NOW, &[], 512).unwrap();
    let encrypted_x = first[..32].try_into().unwrap();
    assert_eq!(
        Request::begin(target(2), encrypted_x).err(),
        Some(Error::Version)
    );
    let wrong = Request::begin(target(4), encrypted_x).unwrap();
    assert_eq!(
        wrong.read(&first[32..], &key(3), NOW).err(),
        Some(Error::Length)
    );
    first[32] ^= 1;
    assert_eq!(read(target(3), &first, NOW).err(), Some(Error::Crypto));
}

#[test]
fn refuses_bad_options_skew_and_truncated_records() {
    for len in [442, 4033, usize::MAX] {
        assert_eq!(
            Initiator::start(target(2), &[4; 32], NOW, &[], len).err(),
            Some(Error::Length)
        );
    }
    let (initiator, first) = Initiator::start(target(2), &[4; 32], NOW, &[], 512).unwrap();
    let other_network = Target {
        network: 2,
        ..target(2)
    };
    assert_eq!(read(other_network, &first, NOW).err(), Some(Error::Network));
    assert_eq!(
        read(target(2), &first, NOW - 61).err(),
        Some(Error::ClockSkew)
    );
    let x = first[..32].try_into().unwrap();
    let request = Request::begin(target(2), x).unwrap();
    assert_eq!(
        request.read(&first[32..63], &key(3), NOW).err(),
        Some(Error::Length)
    );
    let received = read(target(2), &first, NOW).unwrap();
    let (_, second) = received.respond(&[], &[5; 32], NOW, &[]).unwrap();
    assert_eq!(
        initiator.read_created(&second, NOW + 61).err(),
        Some(Error::ClockSkew)
    );
}

#[test]
fn padding_and_both_confirmed_parts_are_bound_to_the_transcript() {
    for corrupt in 1..=4 {
        let (initiator, first) = Initiator::start(target(2), &[4; 32], NOW, &[1], 512).unwrap();
        let received = read(target(2), &first, NOW).unwrap();
        let (responder, second) = received
            .respond(&[if corrupt == 1 { 0 } else { 1 }], &[5; 32], NOW, &[2])
            .unwrap();
        let created = initiator.read_created(&second[..64], NOW);
        if corrupt == 1 {
            assert_eq!(created.err(), Some(Error::Crypto));
            continue;
        }
        let (_, mut third) = created
            .unwrap()
            .confirm(&[if corrupt == 2 { 0 } else { 2 }], &key(6), &[9; 512])
            .unwrap();
        match corrupt {
            3 => third[0] ^= 1,
            4 => third[48] ^= 1,
            _ => {}
        }
        assert_eq!(responder.finish(&third).err(), Some(Error::Crypto));
    }
}

#[test]
fn authenticated_request_cannot_force_unbounded_reads() {
    // Rebuild the options MAC as a peer could, bypassing the local sender's
    // length validation. M3 part two lengths here include the 16-byte tag.
    for (pad, part_two) in [(881, 528), (0, 0), (0, 458), (0, 4049), (0, u16::MAX)] {
        let remote = target(2);
        let mut state = Suite(None).start(&remote.static_key);
        let ephemeral = key(4);
        let mut x = ephemeral.public_key().unwrap();
        state.mix_hash(&x);
        state
            .mix_key(&ephemeral.agree(&remote.static_key).unwrap()[..])
            .unwrap();
        Aes256::cbc(&remote.hash)
            .unwrap()
            .encrypt(Some(remote.iv), &mut x)
            .unwrap();
        let mut data = options(NOW, pad);
        data[0] = remote.network;
        data[1] = 2;
        data[4..6].copy_from_slice(&part_two.to_be_bytes());
        let mut first = x.to_vec();
        append(&mut state, &mut first, &data).unwrap();
        assert_eq!(read(remote, &first, NOW).err(), Some(Error::Length));
    }
}
