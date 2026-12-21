// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

const IDS: Ids = Ids {
    local: 0x0102030405060708,
    remote: 0x1112131415161718,
};
const COOKIE: u64 = 0x7172737475767778;
const NOW: u64 = 1_800_000_000;

fn local() -> X25519 {
    X25519::new(&[17; 32]).unwrap()
}
fn receiver() -> X25519 {
    X25519::new(&[23; 32]).unwrap()
}

fn target(version: u8) -> Target {
    Target {
        intro: [77; 32],
        hash: [81; 32],
        network: 77,
        static_key: receiver().public_key().unwrap(),
        version,
    }
}

fn request() -> Vec<u8> {
    packet::encode(&[Block::DateTime(NOW as u32), Block::Padding(&[])]).unwrap()
}

fn response() -> Vec<u8> {
    packet::encode(&[
        Block::DateTime(NOW as u32),
        Block::Address(([192, 0, 2, 1], 0x5678).into()),
    ])
    .unwrap()
}

#[test]
fn extensions_and_reordered_datetime_preserve_mandatory_fields_and_time_checks() {
    let extension = Block::Unknown {
        kind: 99,
        data: &[3, 4],
    };
    let date = Block::DateTime(NOW as u32);
    let addr = Block::Address(([192, 0, 2, 1], 443).into());
    let bytes = packet::encode(&[extension, addr, date, Block::Padding(&[])]).unwrap();
    validate(CREATED, &bytes, Some(NOW)).unwrap();
    assert!(matches!(
        validate(RETRY, &bytes, Some(NOW + 121)),
        Err(Error::ClockSkew)
    ));
    for fields in [
        vec![extension, addr],
        vec![date, addr, date],
        vec![date, extension],
    ] {
        assert!(validate(CREATED, &packet::encode(&fields).unwrap(), Some(NOW)).is_err());
    }
    let mut confirmed = info(16);
    confirmed.extend(packet::encode(&[extension]).unwrap());
    validate(CONFIRMED, &confirmed, None).unwrap();
    let mut misplaced = packet::encode(&[extension]).unwrap();
    misplaced.extend(confirmed);
    assert!(validate(CONFIRMED, &misplaced, None).is_err());
}

fn info(n: usize) -> Vec<u8> {
    packet::encode(&[Block::RouterInfo {
        flags: 0,
        fragment: 1,
        data: &vec![17; n],
    }])
    .unwrap()
}

fn start(version: u8) -> (Created, Confirming) {
    let (a, first) = Initiator::request(
        &target(version),
        IDS,
        0x12345678,
        COOKIE,
        &[37; 32],
        &request(),
    )
    .unwrap();
    assert_eq!(
        first.len(),
        match version {
            2 => 90,
            3 => 906,
            4 => 1290,
            _ => unreachable!(),
        }
    );
    let initial = Initial::parse(&first, &target(4)).unwrap();
    assert_eq!(initial.version(), version);
    assert_eq!(initial.token(), COOKIE);
    assert_eq!(
        initial.ephemeral(),
        Some(X25519::new(&[37; 32]).unwrap().public_key().unwrap())
    );
    let (b, plain) = initial.accept(&receiver(), COOKIE, NOW).unwrap();
    assert_eq!(plain, request());
    let (waiting, second) = b.created(0x23456789, &[45; 32], &response()).unwrap();
    let (created, plain) = a.created(&second, NOW).unwrap().unwrap();
    assert_eq!(plain, response());
    (created, waiting)
}

#[test]
fn classic_wire_matches_independent_openssl_calculation() {
    // Fixed synthetic inputs and independent OpenSSL calculations of the
    // complete header masks, XK transcript, AEAD frames and split keys.
    let target = target(2);
    let ask = token_request(&target, IDS, 0x11223344, &request()).unwrap();
    assert_eq!(
        hex::encode(&ask),
        concat!(
            "9e0d07ba9d2d73073878efc66179fb57576fd59182a2173e7f0e39cd606afc9b",
            "c13b8acc57ef101327b584435e5321a1be2c68fccf45bbb9c5f0"
        )
    );
    let initial = Initial::parse(&ask, &target).unwrap();
    assert_eq!(initial.token_request(NOW).unwrap(), request());
    let retry = initial.retry(0xaabbccdd, COOKIE, &response()).unwrap();
    assert_eq!(
        hex::encode(&retry),
        concat!(
            "dfd5fe257741ad635a70b7a5957594e8477fc58192b2072e0e7c4ab9151c8be3",
            "9695734f8d3756d274eb0935b0bf161fa851c836215ac7c3fe2043b62911c9b6"
        )
    );
    assert_eq!(
        read_retry(&target, IDS, &retry, NOW).unwrap(),
        (COOKIE, response())
    );

    let (a, first) =
        Initiator::request(&target, IDS, 0x12345678, COOKIE, &[37; 32], &request()).unwrap();
    assert_eq!(
        hex::encode(&first),
        concat!(
            "47c4d3ff4c74d4a4d38fed24ef64ab89576fd59182a2173e0e7c4ab9151c8be3",
            "e1f95042f15717f8794e5f4de1febe4d3fcf8c7e82002691cc3af700ff7d8db6",
            "0be9589febef5329311944171c9b72d8ccc408a81004f663f743"
        )
    );
    let (b, _) = Initial::parse(&first, &target)
        .unwrap()
        .accept(&receiver(), COOKIE, NOW)
        .unwrap();
    let (mut waiting, second) = b.created(0x23456789, &[45; 32], &response()).unwrap();
    assert_eq!(
        hex::encode(&second),
        concat!(
            "616255078f78a9b77ae8429065957f616bca4d3c35ec2d561b02fee4b3fb0759",
            "0ffb940f63f14679f2e51c98bffdf23195189e45f8514d9b2c5aff91f108af95",
            "bd42b64a9193b00494896fafe929e4289a2c1af43e4fc312ee1c92e2147d8f2f"
        )
    );
    let (created, _) = a.created(&second, NOW).unwrap().unwrap();
    let (secrets, packets) = created.confirm(&local(), &info(8), 1200).unwrap();
    assert_eq!(
        hex::encode(&packets[0]),
        concat!(
            "8e5e64616bddfd0abb2abc73ac7c3c8ab79471401e95db65f24b035048c5b97f",
            "afad7700392f942d2524d60eb0cbbee1c8444ccdad5b609b414d467f983c079c",
            "9cd865ac22046f140243c9a72f6ea196ec8c11d77063335b56d219066e"
        )
    );
    let result = waiting.push(&packets[0]).unwrap().unwrap();
    assert_eq!(result.peer_static, local().public_key().unwrap());
    assert_eq!(
        hex::encode([&secrets.send_key[..], &secrets.send_header[..]].concat()),
        concat!(
            "781969bef7df2c7baaf6601824aa5fcebe06db63bf8d09b6322ad540876d31c5",
            "14e14883a653c9d0d6966c38110646cd43fb7f4622384ac4a11252a00584ad5f"
        )
    );
    assert_eq!(
        hex::encode([&secrets.recv_key[..], &secrets.recv_header[..]].concat()),
        concat!(
            "f0d8ee6f1c35e15d0ba817f1b417f6455e263936a123f8e0af27eb4f3ce33e90",
            "7ae0d1b46d82e1aa9b62a7a2f7c96a185e78c6cd91360cd29ef95d1d4a7b5dfe"
        )
    );
}

#[test]
fn all_versions_fragment_reassemble_out_of_order_and_handoff_directional_keys() {
    for version in [2, 3, 4] {
        let (created, mut waiting) = start(version);
        let ri = info(2380);
        let (keys, packets) = created.confirm(&local(), &ri, 1240).unwrap();
        assert_eq!(packets.len(), 3);
        assert!(packets.iter().all(|p| (40..=1240).contains(&p.len())));
        for i in [2, 2, 0] {
            assert!(waiting.push(&packets[i]).unwrap().is_none());
        }
        let reply = waiting.push(&packets[1]).unwrap().unwrap();
        assert_eq!(reply.payload, ri);
        assert_eq!(reply.peer_static, local().public_key().unwrap());
        assert!(
            reply.secrets.recv_key == keys.send_key
                && reply.secrets.recv_header == keys.send_header
        );
        assert!(
            reply.secrets.send_key == keys.recv_key
                && reply.secrets.send_header == keys.recv_header
        );
        assert!(matches!(waiting.push(&packets[0]), Err(Error::Complete)));
    }
}

#[test]
fn admission_rejects_missing_wrong_and_stale_credentials_before_install() {
    for token in [0, COOKIE + 1] {
        let (_, first) =
            Initiator::request(&target(2), IDS, 1, token, &[9; 32], &request()).unwrap();
        let initial = Initial::parse(&first, &target(2)).unwrap();
        assert!(matches!(
            initial.accept(&receiver(), COOKIE, NOW),
            Err(Error::Token)
        ));
    }
    let mut wire = token_request(&target(4), IDS, 2, &request()).unwrap();
    assert!(matches!(
        Initial::parse(&wire, &target(3)),
        Err(Error::Version)
    ));
    let mut other = target(4);
    other.network = 2;
    assert!(matches!(Initial::parse(&wire, &other), Err(Error::Network)));
    let initial = Initial::parse(&wire, &target(4)).unwrap();
    assert_eq!(initial.ids().local, IDS.remote);
    assert_eq!(initial.ids().remote, IDS.local);
    assert_eq!(initial.ephemeral(), None);
    assert_eq!(initial.token_request(NOW - 121), Err(Error::ClockSkew));
    assert!(initial.token_request(NOW + 120).is_ok());
    let mut retry = initial.retry(3, COOKIE, &response()).unwrap();
    assert!(read_retry(&target(4), initial.ids(), &retry, NOW).is_err());
    retry[32] ^= 1;
    assert!(read_retry(&target(4), IDS, &retry, NOW).is_err());
    wire[32] ^= 1;
    assert!(Initial::parse(&wire, &target(4)).is_err());
    let bad_ids = Ids {
        local: IDS.local,
        remote: IDS.local,
    };
    assert!(token_request(&target(2), bad_ids, 4, &request()).is_err());
}

#[test]
fn hybrid_transcript_binds_responder_hash_and_authenticates_both_kem_fields() {
    let t = target(4);
    let (a, mut wire) = Initiator::request(&t, IDS, 17, COOKIE, &[99; 32], &request()).unwrap();
    let mut other = t;
    other.hash[7] ^= 1;
    assert!(matches!(
        Initial::parse(&wire, &other)
            .unwrap()
            .accept(&receiver(), COOKIE, NOW),
        Err(Error::Crypto)
    ));
    wire[90] ^= 1;
    assert!(matches!(
        Initial::parse(&wire, &t)
            .unwrap()
            .accept(&receiver(), COOKIE, NOW),
        Err(Error::Crypto)
    ));
    wire[90] ^= 1;
    let (b, _) = Initial::parse(&wire, &t)
        .unwrap()
        .accept(&receiver(), COOKIE, NOW)
        .unwrap();
    let (_, mut second) = b.created(91, &[11; 32], &response()).unwrap();
    second[90] ^= 1;
    assert!(matches!(a.created(&second, NOW), Ok(None)));
    second[90] ^= 1;
    let (_, plain) = a.created(&second, NOW).unwrap().unwrap();
    assert_eq!(plain, response());
}

#[test]
fn unauthenticated_created_leaves_the_initiator_waiting() {
    let t = target(2);
    let (a, first) = Initiator::request(&t, IDS, 17, COOKIE, &[99; 32], &request()).unwrap();
    let (b, _) = Initial::parse(&first, &t)
        .unwrap()
        .accept(&receiver(), COOKIE, NOW)
        .unwrap();
    let (_, second) = b.created(91, &[11; 32], &response()).unwrap();
    for forged in [
        vec![0; second.len()],
        second[..second.len() - 1].to_vec(),
        {
            let mut tag = second.clone();
            *tag.last_mut().unwrap() ^= 1;
            tag
        },
    ] {
        assert!(matches!(a.created(&forged, NOW), Ok(None)));
    }
    let (_, plain) = a.created(&second, NOW).unwrap().unwrap();
    assert_eq!(plain, response());
}

#[test]
fn malformed_and_conflicting_fragments_cannot_authenticate() {
    let (created, mut waiting) = start(2);
    let (_, mut packets) = created.confirm(&local(), &info(1822), 1200).unwrap();
    assert!(waiting.push(&packets[0]).unwrap().is_none());
    let mut conflict = packets[0].clone();
    conflict[21] ^= 1;
    assert!(matches!(waiting.push(&conflict), Err(Error::Fragment)));
    let mut mismatch = packets[1].clone();
    mismatch[13] ^= 1;
    assert!(matches!(waiting.push(&mismatch), Err(Error::Fragment)));
    packets[1][26] ^= 1;
    assert!(matches!(waiting.push(&packets[1]), Err(Error::Crypto)));
    assert!(matches!(waiting.push(&packets[1]), Err(Error::Complete)));
    for size in [0, 23, 39, MAX_PACKET + 1] {
        assert!(Initial::parse(&vec![0; size], &target(2)).is_err());
    }
}

#[test]
fn confirmed_enforces_four_bit_fragment_count_and_payload_cap() {
    let payload = info(packet::MAX_PAYLOAD - 5);
    let (created, mut waiting) = start(2);
    let (_, packets) = created.confirm(&local(), &payload, 294).unwrap();
    assert_eq!(packets.len(), 15);
    for fragment in packets[1..].iter().rev() {
        assert!(waiting.push(fragment).unwrap().is_none());
    }
    assert_eq!(waiting.push(&packets[0]).unwrap().unwrap().payload, payload);
    assert!(matches!(
        start(2).0.confirm(&local(), &payload, 293),
        Err(Error::Length)
    ));
    assert!(matches!(
        start(2)
            .0
            .confirm(&local(), &[0; packet::MAX_PAYLOAD + 1], 1200),
        Err(Error::Length)
    ));
}

#[test]
fn retry_termination_cannot_be_used_as_a_token() {
    let target = target(3);
    let ask = token_request(&target, IDS, 0x01020304, &request()).unwrap();
    let initial = Initial::parse(&ask, &target).unwrap();
    assert_eq!(initial.retry(123, 0, &response()), Err(Error::Token));
    let mut refusal = response();
    refusal.extend_from_slice(
        &packet::encode(&[Block::Termination {
            received: 0,
            reason: crate::termination::Termination::ClockSkew,
            data: &[],
        }])
        .unwrap(),
    );
    let retry = initial.retry(123, 0, &refusal).unwrap();
    assert_eq!(
        read_retry(&target, IDS, &retry, NOW),
        Err(Error::Rejected(crate::termination::Termination::ClockSkew))
    );
}

#[test]
fn the_offered_token_is_read_from_a_session_request_header_alone() {
    for version in [2, 4] {
        let target = target(version);
        let (_, first) =
            Initiator::request(&target, IDS, 9, COOKIE, &[37; 32], &request()).unwrap();
        let parsed = Initial::parse(&first, &target).unwrap();
        assert!(offered_token(&first, &target) == Some((parsed.ids(), COOKIE)));
        assert_eq!(parsed.token(), COOKIE);
        // A tampered payload still names the same token: the header and
        // sample are all that is read.
        let mut tampered = first.clone();
        tampered[40] ^= 1;
        assert!(offered_token(&tampered, &target) == Some((parsed.ids(), COOKIE)));
        // No token, a Token Request, another network or a short datagram
        // offers none.
        let (_, bare) = Initiator::request(&target, IDS, 9, 0, &[37; 32], &request()).unwrap();
        assert!(offered_token(&bare, &target).is_none());
        let ask = token_request(&target, IDS, 9, &request()).unwrap();
        assert!(offered_token(&ask, &target).is_none());
        let other = Target {
            network: target.network ^ 1,
            ..target
        };
        assert!(offered_token(&first, &other).is_none());
        assert!(offered_token(&first[..55], &target).is_none());
    }
}
