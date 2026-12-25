// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    DestHash,
    i2np::{Message, MessageType},
};
use payload::Block;
use std::collections::BTreeSet;

const NOW: u32 = 1_800_000_000;
// What a quiet session and one at the working rate hold with a receive
// window of 160 tags ahead.
const QUIET_HELD_BEFORE: usize = 4356;
const WORKING_HELD_BEFORE: usize = 15_620;

impl Session {
    /// `prepare_with`, taking the peer's forward key.
    fn prepare(&mut self, fill: impl FnMut(&mut [u8]), now: u32) -> Result<()> {
        self.prepare_with(fill, now, KeyStep::Take)
    }
}

fn ephemeral(mut n: u8) -> Ephemeral {
    Ephemeral::generate(|bytes| {
        n = n.wrapping_add(1);
        bytes.fill(n);
    })
    .unwrap()
}

fn hello() -> Vec<u8> {
    payload::encode(&[Block::DateTime(NOW), Block::Padding(&[15; 5])]).unwrap()
}

#[test]
fn classic_wire_matches_independent_openssl_transcript() {
    // Fixed synthetic keys and payload. Expected bytes derived separately
    // with OpenSSL X25519, HKDF-SHA256 and ChaCha20-Poly1305.
    let a = X25519::new(&[27; 32]).unwrap();
    let b = X25519::new(&[73; 32]).unwrap();
    let (mut pending, ns) = Initiator::start(
        Suite::Classic,
        &a,
        &b.public_key().unwrap(),
        ephemeral(31),
        &hello(),
    )
    .unwrap();
    assert_eq!(
        hex::encode(&ns),
        concat!(
            "751ba595ef2e45d9077517efa14d6de6c5b1c0357cd7fb4f6d258b71741b5612",
            "f957e5668829746ab4890c842cf6dcc56db97521937da257d82626a8963d18cb",
            "ecce6c724f400dfac7d71d1e5766dbd38a766b13a3b929899d3fad24142d60c",
            "704dc48a6799ce0576b34e341668536"
        )
    );
    let (resp, _) = Responder::accept(Suite::Classic, &b, &ns, NOW.into()).unwrap();
    let (mut right, nsr) = resp.reply(ephemeral(111), &hello()).unwrap();
    assert_eq!(
        hex::encode(&nsr),
        concat!(
            "51f82f2729c961c42d3e9ea6e54094cb8f07d5d37bf96c3a71fe669cb0755543",
            "e4794d0dcaec8370147b3c6b482de6ecd4432e4f7ea07d69bb38571f0d568569",
            "67a785068c60e0c693652611871fa4347e7086bf7a3030"
        )
    );
    let (mut left, _) = pending.finish(&a, &nsr).unwrap();
    assert!(matches!(
        left.seal_garlic(&[Block::Padding(&[0; MAX_WIRE])]),
        Err(Error::Length)
    ));
    assert_eq!(
        hex::encode(left.seal(&hello()).unwrap()),
        "086279d49ef25b501885aa5b6cfaa9fd623ac64f2ae7e46f34fb8dcda82d4946e478acde7832dc"
    );
    assert_eq!(
        hex::encode(right.seal(&hello()).unwrap()),
        "b0e005b9e9e6fbd3e9426c9da54e93a38bcddc3525e00cdbe32e20deb17498a1bb066a9e1ae56b"
    );
    let packet = left
        .seal_garlic(&payload::decode(&hello()).unwrap())
        .unwrap();
    assert_eq!(packet[..20], [0; 20]);
    assert_eq!(
        &**right.open(&packet[20..], NOW).unwrap(),
        hello().as_slice()
    );
}

fn start(suite: Suite) -> (Initiator, Responder, X25519) {
    let local = X25519::new(&[27; 32]).unwrap();
    let peer = X25519::new(&[73; 32]).unwrap();
    let (initiator, mut wire) = Initiator::start(
        suite,
        &local,
        &peer.public_key().unwrap(),
        ephemeral(31),
        &hello(),
    )
    .unwrap();
    assert_eq!(wire.len(), suite.new_overhead() + hello().len());
    let decoded = replay_key(&wire).unwrap();
    wire[31] ^= 0xc0;
    assert_eq!(decoded, replay_key(&wire).unwrap());
    let (responder, clear) = Responder::accept(suite, &peer, &wire, NOW.into()).unwrap();
    assert_eq!(*clear, hello());
    assert_eq!(responder.peer(), local.public_key().unwrap());
    (initiator, responder, local)
}

fn pair() -> (Session, Session) {
    let (mut init, resp, local) = start(Suite::Classic);
    let (b, wire) = resp.reply(ephemeral(111), &[]).unwrap();
    let (a, _) = init.finish(&local, &wire).unwrap();
    (a, b)
}

#[test]
fn direct_garlic_frames_match_staged_encoding_for_stream_payloads() {
    use crate::i2np::Header;
    let (mut staged, _) = pair();
    let (mut direct, mut recv) = pair();
    for id in 0..256u32 {
        let size = [1, 64, 512, 1024, 1730, 1812, 2800, 4096][id as usize % 8];
        let mut bytes = vec![id as u8; size + 4];
        bytes[..4].copy_from_slice(&(size as u32).to_be_bytes());
        let expiry = u64::from(NOW) * 1000 + 60_000;
        let blocks = [
            Block::Destination(
                DestHash::new([91; 32]),
                Message {
                    kind: MessageType::Data,
                    id,
                    expiration_ms: expiry,
                    payload: &bytes,
                },
            ),
            Block::Padding(&[0; 31][..id as usize % 32]),
        ];
        let payload = payload::encode(&blocks).unwrap();
        let encrypted = staged.seal(&payload).unwrap();
        let mut body = (encrypted.len() as u32).to_be_bytes().to_vec();
        body.extend_from_slice(&encrypted);
        let expected = Message {
            kind: MessageType::Garlic,
            id,
            expiration_ms: expiry,
            payload: &body,
        }
        .encode(Header::Standard, 65535)
        .unwrap();
        let mut wire = direct.seal_garlic(&blocks).unwrap();
        let ptr = wire.as_ptr();
        let len = (wire.len() - 20) as u32;
        wire[16..20].copy_from_slice(&len.to_be_bytes());
        Message::finish(
            Header::Standard,
            MessageType::Garlic,
            id,
            expiry,
            &mut wire,
            65535,
        )
        .unwrap();
        assert_eq!(wire.as_ptr(), ptr);
        assert_eq!(wire, expected);
        assert_eq!(*recv.open(&wire[20..], NOW).unwrap(), payload);
    }
}

#[test]
fn classic_and_all_hybrid_handshakes_authenticate_and_split_in_both_directions() {
    for suite in [
        Suite::Classic,
        Suite::MlKem512,
        Suite::MlKem768,
        Suite::MlKem1024,
    ] {
        let (mut init, resp, local) = start(suite);
        assert_eq!(init.tags().count(), 12);
        let (mut b, mut wire) = resp.reply_at(0, ephemeral(111), &hello()).unwrap();
        assert_eq!(wire.len(), suite.reply_overhead() + hello().len());
        assert_eq!(init.tags().next().unwrap(), wire[..8]);
        for offset in [0, 40, wire.len() - 1] {
            wire[offset] ^= 1;
            assert!(init.finish(&local, &wire).is_err());
            wire[offset] ^= 1;
        }
        assert_eq!(init.tags().count(), 12);
        let (mut a, clear) = init.finish(&local, &wire).unwrap();
        assert_eq!(*clear, hello());
        assert!(matches!(init.finish(&local, &wire), Err(Error::Tag)));
        assert_eq!(init.tags().count(), 11);
        let (_, another) = resp.reply_at(1, ephemeral(145), &[]).unwrap();
        assert!(init.finish(&local, &another).is_ok());
        assert_eq!(a.tags().count(), 24);
        assert_eq!(b.tags().count(), 24);
        let first = a.seal(&[]).unwrap();
        assert!(b.open(&first, NOW).unwrap().is_empty());
        let reverse = b.seal(&hello()).unwrap();
        assert_eq!(*a.open(&reverse, NOW).unwrap(), hello());
    }
}

#[test]
fn refuses_stale_wrong_suite_wrong_key_and_truncated_new_session() {
    let suite = Suite::MlKem768;
    let a = X25519::new(&[22; 32]).unwrap();
    let b = X25519::new(&[39; 32]).unwrap();
    let (_, mut wire) =
        Initiator::start(suite, &a, &b.public_key().unwrap(), ephemeral(45), &hello()).unwrap();
    for time in [NOW - 121, NOW + 301] {
        assert!(matches!(
            Responder::accept(suite, &b, &wire, time.into()),
            Err(Error::Time)
        ));
    }
    for time in [NOW - 120, NOW + 300] {
        assert!(Responder::accept(suite, &b, &wire, time.into()).is_ok());
    }
    assert!(Responder::accept(Suite::Classic, &b, &wire, NOW.into()).is_err());
    assert!(Responder::accept(suite, &a, &wire, NOW.into()).is_err());
    for end in [0, 31, suite.new_overhead() - 1, wire.len() - 1] {
        assert!(Responder::accept(suite, &b, &wire[..end], NOW.into()).is_err());
    }
    wire[40] ^= 1;
    assert!(Responder::accept(suite, &b, &wire, NOW.into()).is_err());
}

#[test]
fn kdf_known_answers_from_independent_hmac_sha256_expansion() {
    let root = std::array::from_fn(|i| i as u8);
    let seed: [u8; 32] = std::array::from_fn(|i| 32 + i as u8);
    let mut chain = chain::Chain::new(&root, &seed, 0).unwrap();
    assert_eq!(
        hex::encode(&chain.root[..]),
        "5328bb969b5f1b1339fc635cf2e4cd9cb3cd594d5a2739caf07893f45958670d"
    );
    let (tag, key) = chain.step().unwrap();
    assert_eq!(hex::encode(tag), "fad4c17fbf19747f");
    assert_eq!(
        hex::encode(&key[..]),
        "c34c34ba92727e9e4430be57a9b8f3632d4b1f2f3f56496e381cd2828199f693"
    );
    for _ in 1..256 {
        chain.step().unwrap();
    }
    let (tag, key) = chain.step().unwrap();
    assert_eq!(hex::encode(tag), "579b31da1268b1e7");
    assert_eq!(
        hex::encode(&key[..]),
        "0ea03fb7818f132ed24814905469dd77c68ab34f022b4fa31dfbd5b0b956c073"
    );
}

fn update(index: &mut BTreeSet<Tag>, session: &mut Session) {
    for event in session.changes() {
        match event {
            TagChange::Add(t) => assert!(index.insert(t)),
            TagChange::Remove(t) => assert!(index.remove(&t)),
        }
    }
    assert!(index.len() <= MAX_TAGS);
    assert!(*index == session.tags().collect());
}

#[test]
fn out_of_order_trim_replay_and_tag_deltas_follow_only_authenticated_packets() {
    let (mut sender, mut recv) = pair();
    let mut tags = recv.tags().collect();
    let mut packets: Vec<_> = (0..25).map(|_| sender.seal(&[]).unwrap()).collect();
    assert!(matches!(recv.open(&packets[24], NOW), Err(Error::Tag)));
    packets[23][8] ^= 1;
    assert!(matches!(recv.open(&packets[23], NOW), Err(Error::Crypto)));
    assert_eq!(recv.changes().count(), 0);
    packets[23][8] ^= 1;
    recv.open(&packets[23], NOW).unwrap();
    update(&mut tags, &mut recv);
    assert!(matches!(recv.open(&packets[23], NOW), Err(Error::Tag)));
    // A quiet window keeps its span behind the newest message read.
    recv.open(&packets[0], NOW).unwrap();
    packets.extend((25..48).map(|_| sender.seal(&[]).unwrap()));
    recv.open(&packets[47], NOW).unwrap();
    assert!(matches!(recv.open(&packets[22], NOW), Err(Error::Tag)));
    recv.open(&packets[24], NOW).unwrap();
    update(&mut tags, &mut recv);
    // Simulate a caller missing enough changes to require a bounded reset.
    for _ in 0..MAX_TAGS {
        recv.open(&sender.seal(&[]).unwrap(), NOW).unwrap();
    }
    update(&mut tags, &mut recv);
    assert_eq!(tags.len(), chain::AHEAD);
    let request = payload::encode(&[Block::AckRequest]).unwrap();
    let (_, n) = sender.next_message().unwrap();
    recv.open(&sender.seal(&request).unwrap(), NOW).unwrap();
    assert!(recv.needs_reply());
    let ack = sender.open(&recv.seal(&[]).unwrap(), NOW).unwrap();
    assert!(!recv.needs_reply());
    assert!(
        matches!(payload::decode(&ack).unwrap().as_slice(),[Block::Ack(raw)] if raw[..2]==[0;2] && raw[2..]==n.to_be_bytes())
    );
}

#[test]
fn dh_rotation_survives_lost_requests_and_late_messages() {
    let (mut a, mut b) = pair();
    let mut read = 0;
    for step in 1..=3 {
        // Reach the real rekey boundary. Deliver in batches with gaps
        // smaller than the initial lookahead.
        let (_, start) = a.next_message().unwrap();
        for n in start..4095 {
            let packet = a.seal(&[]).unwrap();
            if n % 16 == 0 {
                b.open(&packet, NOW).unwrap();
                read += 1;
            }
        }
        assert!(!a.needs_prepare());
        let late = a.seal(&[]).unwrap();
        assert!(a.needs_prepare());
        assert!(matches!(a.seal(&[]), Err(Error::Prepare)));
        a.prepare(|bytes| bytes.fill(step + 53), NOW).unwrap();
        let _lost = a.seal(&[]).unwrap();
        b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
        assert!(b.needs_reply());
        assert!(b.needs_prepare());
        b.prepare(|bytes| bytes.fill(step + 106), NOW).unwrap();
        assert!(!b.needs_prepare());
        assert_eq!(b.receive_generation(), u16::from(step));
        let _lost_reverse = b.seal(&[]).unwrap();
        a.open(&b.seal(&[]).unwrap(), NOW).unwrap();
        assert_eq!(a.next_message().unwrap(), (u16::from(step), 0));
        b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
        read += 2;
        // The new tagset looks as far ahead as the messages read so far.
        let span = read.min(chain::AHEAD);
        b.open(&late, NOW).unwrap();
        read += 1;
        assert_eq!(b.seal(&[]).unwrap().len(), 24);
        b.retire_previous();
        assert_eq!(b.tags().count(), span);
    }
}

#[test]
fn directed_and_local_cloves_are_distinct_and_strictly_bounded() {
    let destination = DestHash::new([42; 32]);
    let message = Message {
        kind: MessageType::Data,
        id: 55,
        expiration_ms: u64::from(NOW) * 1000,
        payload: &[0, 0, 0, 1, 8],
    };
    let blocks = [
        Block::DateTime(NOW),
        Block::Clove(message),
        Block::Destination(destination, message),
        Block::Padding(&[]),
    ];
    let wire = payload::encode(&blocks).unwrap();
    assert!(payload::decode(&wire).unwrap() == blocks);
    for bad in [
        &[4, 0, 1, 1, 9, 0, 1, 0][..],
        &[254, 0, 0, 254, 0, 0],
        &[11, 0, 1, 0x40],
        &[7, 0, 3, 1, 0, 0],
        &[8, 0, 1, 1],
        &[11, 255, 255],
    ] {
        assert!(payload::decode(bad).is_err());
    }
    let keys = payload::encode(&[Block::AckRequest]).unwrap();
    assert!(payload::check(&keys, payload::Stage::Reply).is_err());
    let extensions = payload::encode(&[
        Block::Unknown(128, &[1, 2]),
        Block::DateTime(NOW),
        Block::Clove(message),
        Block::Unknown(129, &[]),
    ])
    .unwrap();
    for stage in [payload::Stage::New, payload::Stage::Reply] {
        assert_eq!(payload::check(&extensions, stage).unwrap(), Some(NOW));
    }
    assert!(payload::single_local(&extensions).unwrap().1 == message);
    assert!(payload::single_local(&wire).is_err());
    assert!(payload::check(&wire[7..], payload::Stage::New).is_err());
    assert!(payload::decode(&[5, 0, 0].repeat(payload::MAX_BLOCKS + 1)).is_err());
    assert!(payload::encode(&[Block::Padding(&vec![0; MAX_WIRE])]).is_err());
}

// A truncated block: three header bytes promising ten more.
const TRUNCATED: [u8; 3] = [3, 0, 10];

#[test]
fn an_authenticated_message_with_a_refused_payload_spends_its_tag() {
    let (mut sender, mut recv) = pair();
    let mut tags: BTreeSet<Tag> = recv.tags().collect();
    let wire = sender
        .seal_message(0, 1, TRUNCATED.len(), |wire| {
            wire.extend_from_slice(&TRUNCATED);
            Ok(())
        })
        .unwrap();
    let tag: Tag = *wire.first_chunk().unwrap();
    assert!(tags.contains(&tag));
    assert!(matches!(recv.open(&wire, NOW), Err(Error::Payload)));
    update(&mut tags, &mut recv);
    assert!(!tags.contains(&tag));
    assert!(matches!(recv.open(&wire, NOW), Err(Error::Tag)));
    // The window moved on as for any authenticated message.
    recv.open(&sender.seal(&[]).unwrap(), NOW).unwrap();
}

#[test]
fn an_authenticated_reply_with_a_refused_payload_spends_its_tag() {
    let (mut init, resp, local) = start(Suite::Classic);
    let (_, wire) = resp
        .seal_reply(&resp.tag, ephemeral(111), &TRUNCATED)
        .unwrap();
    let tag: Tag = *wire.first_chunk().unwrap();
    assert!(init.tags().any(|t| t == tag));
    assert!(matches!(init.finish(&local, &wire), Err(Error::Payload)));
    assert!(!init.tags().any(|t| t == tag));
    assert!(matches!(init.finish(&local, &wire), Err(Error::Tag)));
    // A second, valid reply still completes the handshake.
    let (_, wire) = resp.reply_at(1, ephemeral(112), &[]).unwrap();
    init.finish(&local, &wire).unwrap();
}

#[test]
fn an_unknown_tag_message_agrees_once_per_local_secret_across_suites() {
    let local = X25519::new(&[27; 32]).unwrap();
    let classic = X25519::new(&[73; 32]).unwrap();
    let hybrid = X25519::new(&[74; 32]).unwrap();
    let (_, wire) = Initiator::start(
        Suite::Classic,
        &local,
        &classic.public_key().unwrap(),
        ephemeral(31),
        &hello(),
    )
    .unwrap();
    let mut opening = Opening::new(&wire).unwrap();
    assert_eq!(opening.replay_key(), replay_key(&wire).unwrap());
    // A classic message cannot hold a hybrid suite's key section, so those
    // suites are refused before any agreement.
    for suite in [Suite::MlKem768, Suite::MlKem512, Suite::MlKem1024] {
        assert!(wire.len() < suite.new_overhead());
        assert!(matches!(
            opening.accept(suite, &hybrid, NOW.into()),
            Err(Error::Length)
        ));
    }
    assert_eq!(opening.agreements(), 0);
    let (responder, clear) = opening
        .accept(Suite::Classic, &classic, NOW.into())
        .unwrap();
    assert_eq!(*clear, hello());
    assert_eq!(responder.peer(), local.public_key().unwrap());
    // Trying the same secret again reuses its agreement.
    opening
        .accept(Suite::Classic, &classic, NOW.into())
        .unwrap();
    assert_eq!(opening.agreements(), 1);

    let (_, wire) = Initiator::start(
        Suite::MlKem768,
        &local,
        &hybrid.public_key().unwrap(),
        ephemeral(41),
        &hello(),
    )
    .unwrap();
    let mut opening = Opening::new(&wire).unwrap();
    for suite in [Suite::MlKem512, Suite::Classic] {
        let secret = if suite == Suite::Classic {
            &classic
        } else {
            &hybrid
        };
        assert!(opening.accept(suite, secret, NOW.into()).is_err());
    }
    let (_, clear) = opening
        .accept(Suite::MlKem768, &hybrid, NOW.into())
        .unwrap();
    assert_eq!(*clear, hello());
    assert!(
        opening
            .accept(Suite::MlKem1024, &hybrid, NOW.into())
            .is_err()
    );
    // Four suites over two secrets: two agreements.
    assert_eq!(opening.agreements(), 2);
}

#[test]
fn a_one_time_message_opens_only_with_its_key_and_tag() {
    use crate::i2np::Header;
    let status = Message {
        kind: MessageType::DeliveryStatus,
        id: 7,
        expiration_ms: u64::from(NOW) * 1000 + 15_000,
        payload: &[9; 12],
    };
    let blocks = [
        Block::DateTime(NOW),
        Block::Clove(status),
        Block::Padding(&[0; 3]),
    ];
    let wire = one_time(&[3; 32], &[5; 8], &blocks).unwrap();
    assert_eq!(wire[..8], [5; 8]);
    let mut body = (wire.len() as u32).to_be_bytes().to_vec();
    body.extend_from_slice(&wire);
    let garlic = Message {
        kind: MessageType::Garlic,
        id: 8,
        expiration_ms: u64::from(NOW) * 1000 + 15_000,
        payload: &body,
    };
    let opened = crate::lease::open_reply(&garlic, &[3; 32], &[5; 8], NOW).unwrap();
    let inner = Message::parse(Header::Standard, &opened, 1024).unwrap();
    assert_eq!(inner.kind, MessageType::DeliveryStatus);
    assert_eq!(inner.payload, [9; 12]);
    assert!(crate::lease::open_reply(&garlic, &[4; 32], &[5; 8], NOW).is_err());
    assert!(crate::lease::open_reply(&garlic, &[3; 32], &[6; 8], NOW).is_err());
    // A clove meant for a destination is not a reply.
    let addressed = [Block::Destination(DestHash::new([1; 32]), status)];
    assert_eq!(
        one_time(&[3; 32], &[5; 8], &addressed).err(),
        Some(Error::Payload)
    );
}

// Carry `count` messages from `a` to `b` in order, each one read, with
// both sides stepping their keys when due. Every reply goes back at once.
fn carry(a: &mut Session, b: &mut Session, count: usize) {
    carry_at(a, b, count, |_| NOW);
}

// As `carry`, the `n`th message read at `at(n)`.
fn carry_at(a: &mut Session, b: &mut Session, count: usize, mut at: impl FnMut(usize) -> u32) {
    for n in 0..count {
        let now = at(n);
        if a.needs_prepare() {
            a.prepare(|bytes| bytes.fill(n as u8 | 1), now).unwrap();
        }
        b.open(&a.seal(&[]).unwrap(), now).unwrap();
        b.changes().for_each(drop);
        if b.needs_prepare() || b.needs_reply() {
            b.prepare(|bytes| bytes.fill(n as u8 | 2), now).unwrap();
            a.open(&b.seal(&[]).unwrap(), now).unwrap();
            a.changes().for_each(drop);
        }
    }
}

// A key step adds no more than `step` said before it ran, held or not,
// with the retired window given back first and kept alike.
#[test]
fn a_key_step_adds_at_most_what_step_said() {
    for (growth, keep) in [
        (Growth::Held, false),
        (Growth::Held, true),
        (Growth::Allowed, false),
        (Growth::Allowed, true),
    ] {
        let (mut a, mut b) = pair();
        b.set_growth(growth);
        let mut steps = 0;
        for n in 0..20_000 {
            if a.needs_prepare() {
                a.prepare(|bytes| bytes.fill(n as u8 | 1), NOW).unwrap();
            }
            b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
            b.changes().for_each(drop);
            if !b.needs_prepare() && !b.needs_reply() {
                assert_eq!(b.step(NOW), None);
                continue;
            }
            let step = b.step(NOW);
            if step.is_some() && !keep {
                b.retire_previous();
                b.changes().for_each(drop);
            }
            let held = b.held_bytes();
            let tags = b.tag_count();
            b.prepare(|bytes| bytes.fill(n as u8 | 2), NOW).unwrap();
            let step = step.unwrap_or(Step { held: 0, tags: 0 });
            assert!(b.held_bytes() <= held + step.held);
            assert!(b.tag_count() <= tags + step.tags);
            if step.tags > 0 {
                steps += 1;
                if !keep {
                    assert_eq!(b.tag_count(), tags + step.tags);
                }
                if growth == Growth::Held {
                    assert_eq!(step.tags, chain::MIN_AHEAD);
                }
            }
            a.open(&b.seal(&[]).unwrap(), NOW).unwrap();
            a.changes().for_each(drop);
        }
        assert!(steps >= 2, "{steps}");
    }
}

#[test]
fn held_growth_reads_every_in_order_message_across_key_steps_and_resumes() {
    let (mut a, mut b) = pair();
    b.set_growth(Growth::Held);
    let held = size_of::<Session>() + 2 * chain::WINDOW_MIN + 64;
    for _ in 0..9 {
        carry(&mut a, &mut b, 1000);
        assert!(b.held_bytes() <= held, "{} of {held}", b.held_bytes());
    }
    assert!(b.receive_generation() >= 2);
    assert!(b.tag_count() <= 2 * chain::MIN_AHEAD.next_power_of_two());
    // With memory free again the window looks its full span ahead.
    b.set_growth(Growth::Allowed);
    carry(&mut a, &mut b, 10);
    b.retire_previous();
    assert_eq!(b.tag_count(), chain::AHEAD);
}

// Lost messages under held growth cost their own tags and no more: the
// window gives them up as later messages need the room, in the memory it
// held, and looks its full span ahead again once growth is allowed.
#[test]
fn a_held_window_slides_past_lost_messages_and_grows_again() {
    for before in [1, 10, 200] {
        for lost in [1, 2, 8] {
            let (mut a, mut b) = pair();
            b.set_growth(Growth::Held);
            carry(&mut a, &mut b, before);
            let (held, tags) = (b.held_bytes(), b.tag_count());
            for _ in 0..lost {
                a.seal(&[]).unwrap();
            }
            for _ in 0..400 {
                b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
                b.changes().for_each(drop);
                assert!(b.held_bytes() <= held && b.tag_count() <= tags);
            }
            a.seal(&[]).unwrap();
            b.set_growth(Growth::Allowed);
            for _ in 0..2 * chain::AHEAD {
                b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
                b.changes().for_each(drop);
            }
            assert_eq!(b.tag_count(), chain::AHEAD);
        }
    }
}

// A held window of 24 keeps the 11 positions behind the newest message
// read, and gives up older ones only as it needs their room.
#[test]
fn a_held_window_reads_a_late_message_in_the_half_it_keeps() {
    let half = chain::MIN_AHEAD / 2;
    for (later, read) in [(1, true), (half - 1, true), (half, false)] {
        let (mut a, mut b) = pair();
        b.set_growth(Growth::Held);
        carry(&mut a, &mut b, 50);
        let late = a.seal(&[]).unwrap();
        for _ in 0..later {
            b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
            b.changes().for_each(drop);
        }
        assert_eq!(b.open(&late, NOW).is_ok(), read, "{later}");
        b.changes().for_each(drop);
        b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
    }
}

// With growth allowed a window holds every tag not read from its
// look-ahead behind the newest message to its look-ahead past it, whatever
// was lost: each comes once, and goes once.
#[test]
fn a_growing_window_holds_both_sides_of_the_newest_message() {
    const SPAN: usize = 40;
    let chain = || chain::Chain::new(&[7; 32], b"s", 0).unwrap();
    let mut numbers = chain();
    let tags: Vec<Tag> = (0..700).map(|_| numbers.next_tag().unwrap()).collect();
    let mut window = chain::Window::new(chain(), Growth::Allowed, SPAN).unwrap();
    let mut holds: BTreeSet<Tag> = window.tags().collect();
    // One message in ten is lost, and one run of thirty.
    let read = |n: usize| n % 10 != 3 && !(300..330).contains(&n);
    for n in (0..600).filter(|&n| read(n)) {
        window
            .consume(n as u16, SPAN, |change| match change {
                TagChange::Add(tag) => assert!(holds.insert(tag)),
                TagChange::Remove(tag) => assert!(holds.remove(&tag)),
            })
            .unwrap();
        let due = (n.saturating_sub(SPAN)..=n + SPAN).filter(|&k| k > n || !read(k));
        assert_eq!(holds, due.map(|k| tags[k]).collect());
        assert_eq!(window.len(), holds.len());
    }
}

#[test]
fn a_loss_run_past_the_held_span_ends_that_tagset() {
    let (mut a, mut held) = pair();
    let (mut c, mut grown) = pair();
    held.set_growth(Growth::Held);
    carry(&mut a, &mut held, 200);
    carry(&mut c, &mut grown, 200);
    let span = chain::MIN_AHEAD.next_power_of_two();
    for _ in 0..=span {
        a.seal(&[]).unwrap();
        c.seal(&[]).unwrap();
    }
    // The grown window reaches past the run; the held one does not, and
    // never will for this tagset: each later tag lies further out.
    grown.open(&c.seal(&[]).unwrap(), NOW).unwrap();
    for _ in 0..8 {
        assert!(matches!(
            held.open(&a.seal(&[]).unwrap(), NOW),
            Err(Error::Tag)
        ));
    }
    // A new handshake gives a fresh tagset that reads again.
    let (mut a, mut b) = pair();
    b.set_growth(Growth::Held);
    carry(&mut a, &mut b, 10);
}

// A session moving data that steps its keys while growth is held holds
// its figure exactly: the old window at the look-ahead its rate reached,
// the new one at its opening span, and one message's journal. At the
// working rate that is the working figure, at the most the ceiling one.
#[test]
fn a_held_key_step_holds_the_working_and_ceiling_figures() {
    for (rate, held, tags) in [
        (chain::WORKING_AHEAD, WORKING_HELD, WORKING_TAGS),
        (2 * chain::AHEAD, CEILING_HELD, CEILING_TAGS),
    ] {
        let (mut a, mut b) = pair();
        carry(&mut a, &mut b, rate);
        b.set_growth(Growth::Held);
        while b.receive_generation() == 0 {
            carry(&mut a, &mut b, 1);
        }
        // The step's journal entries are drained after it; the next
        // message gives their memory back.
        carry(&mut a, &mut b, 2);
        assert_eq!(b.held_bytes(), held);
        assert_eq!(b.tag_count(), tags);
    }
}

// One message every ten seconds: a quiet peer's rate.
fn quietly(start: u32) -> impl FnMut(usize) -> u32 {
    move |n| start + 10 * n as u32
}

// A quiet session's key step opens the new tagset at the quiet span, and
// once the old tagset retires the session holds the quiet figure.
#[test]
fn a_quiet_session_after_its_first_key_step_holds_the_quiet_span() {
    let (mut a, mut b) = pair();
    let mut clock = quietly(NOW);
    let mut n = 0;
    while b.receive_generation() == 0 {
        carry_at(&mut a, &mut b, 1, |_| clock(n));
        n += 1;
    }
    assert!(!b.busy(clock(n)));
    assert_eq!(b.tag_count(), 2 * chain::MIN_AHEAD);
    b.retire_previous();
    carry_at(&mut a, &mut b, 2, |k| clock(n + k));
    assert_eq!(b.tag_count(), QUIET_TAGS);
    assert_eq!(b.held_bytes(), QUIET_HELD);
}

// A busy window looks as far ahead as its rate needs, and gives the
// memory back as the rate falls and the peer uses the surplus. A key step
// after that opens at the quiet span.
#[test]
fn a_busy_window_grows_to_its_rate_and_comes_back_when_the_rate_falls() {
    let (mut a, mut b) = pair();
    let quiet = QUIET_HELD;
    carry_at(&mut a, &mut b, 80, |_| NOW);
    assert!(b.busy(NOW));
    assert_eq!(b.tag_count(), 80);
    carry_at(&mut a, &mut b, chain::AHEAD, |_| NOW);
    assert_eq!(b.tag_count(), chain::AHEAD);
    assert_eq!(
        b.held_bytes(),
        quiet - chain::WINDOW_MIN + chain::WINDOW_FULL
    );
    // Past two loss periods with nothing read, the rate is gone.
    let later = NOW + 2 * LOSS_SECONDS;
    assert!(!b.busy(later));
    carry_at(&mut a, &mut b, chain::AHEAD, quietly(later));
    assert_eq!(b.tag_count(), chain::MIN_AHEAD);
    assert_eq!(b.held_bytes(), quiet);
    assert_eq!(b.receive_generation(), 0);
}

// A loss run inside the span the rate needs is read, and the messages
// after it are too; one past it leaves every later tag of that tagset
// outside the window. At the ceiling rate, a run of up to 799 messages is
// read: a peer at 3,000 a second losing a quarter second of them.
#[test]
fn a_loss_run_inside_the_span_is_read_and_one_past_it_ends_the_tagset() {
    for (rate, lost) in [
        (chain::AHEAD, chain::AHEAD - 1),
        (chain::AHEAD, chain::AHEAD / 2),
        (chain::WORKING_AHEAD, chain::WORKING_AHEAD - 1),
        (0, chain::MIN_AHEAD - 1),
    ] {
        let (mut a, mut b) = pair();
        carry_at(&mut a, &mut b, rate, |_| NOW);
        for _ in 0..lost {
            a.seal(&[]).unwrap();
        }
        b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
        carry(&mut a, &mut b, 2 * chain::AHEAD);
    }
    for (rate, lost) in [(chain::AHEAD, chain::AHEAD), (0, chain::MIN_AHEAD)] {
        let (mut a, mut b) = pair();
        carry_at(&mut a, &mut b, rate, |_| NOW);
        for _ in 0..lost {
            a.seal(&[]).unwrap();
        }
        for _ in 0..8 {
            assert!(matches!(
                b.open(&a.seal(&[]).unwrap(), NOW),
                Err(Error::Tag)
            ));
        }
    }
}

// Messages that arrive out of order are read as far behind the newest one
// as the window looks ahead: at the ceiling rate, a whole look-ahead's
// messages read newest first. One further behind has been retired.
#[test]
fn messages_behind_the_newest_are_read_up_to_the_look_ahead() {
    for read_late in [true, false] {
        let (mut a, mut b) = pair();
        carry(&mut a, &mut b, 2 * chain::AHEAD);
        let late = a.seal(&[]).unwrap();
        let mut flight: Vec<_> = (1..chain::AHEAD).map(|_| a.seal(&[]).unwrap()).collect();
        let newest = flight.pop().unwrap();
        b.open(&newest, NOW).unwrap();
        for packet in flight.iter().rev() {
            b.open(packet, NOW).unwrap();
        }
        if read_late {
            // `late` is one short of the look-ahead behind the newest.
            b.open(&late, NOW).unwrap();
        }
        // Two more in order put it past the look-ahead behind.
        carry(&mut a, &mut b, 2);
        assert!(matches!(b.open(&late, NOW), Err(Error::Tag)));
        assert!(matches!(b.open(&newest, NOW), Err(Error::Tag)));
        carry(&mut a, &mut b, 2);
    }
}

// A quiet session holds what it held before the look-ahead's ceiling
// rose: the window's ceiling only grows the windows of sessions whose rate
// needs it.
#[test]
fn a_quiet_session_holds_what_it_held_before_the_ceiling_rose() {
    assert_eq!(QUIET_TAGS, 24);
    assert_eq!(QUIET_HELD, QUIET_HELD_BEFORE);
    assert_eq!(WORKING_TAGS, 184);
    assert_eq!(WORKING_HELD, WORKING_HELD_BEFORE);
    let (mut a, mut b) = pair();
    let clock = quietly(NOW);
    carry_at(&mut a, &mut b, 40, clock);
    assert_eq!(b.tag_count(), QUIET_TAGS);
    assert_eq!(b.held_bytes(), QUIET_HELD);
}
// A step deferred for want of room seals on the current tagsets with no
// reverse key and stays owed; the peer keeps repeating its forward key,
// and the next send that takes the step answers it.
#[test]
fn a_deferred_key_step_seals_without_the_reverse_key_and_stays_owed() {
    let (mut a, mut b) = pair();
    let (_, start) = a.next_message().unwrap();
    for n in start..4096 {
        let packet = a.seal(&[]).unwrap();
        if n % 16 == 0 {
            b.open(&packet, NOW).unwrap();
        }
    }
    a.prepare(|bytes| bytes.fill(53), NOW).unwrap();
    b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
    let owed = b.step(NOW);
    assert!(owed.is_some());
    let generation = b.receive_generation();
    b.prepare_with(|bytes| bytes.fill(106), NOW, KeyStep::Defer)
        .unwrap();
    a.open(&b.seal(&[]).unwrap(), NOW).unwrap();
    assert_eq!(a.next_message().unwrap().0, 0);
    assert_eq!(b.receive_generation(), generation);
    assert_eq!(b.step(NOW), owed);
    // The deferral covers one seal only.
    assert!(matches!(b.seal(&[]), Err(Error::Prepare)));
    // The same forward key again is accepted while the step waits.
    b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
    assert!(b.step(NOW).is_some());
    b.prepare(|bytes| bytes.fill(106), NOW).unwrap();
    assert_eq!(b.step(NOW), None);
    assert_eq!(b.receive_generation(), generation + 1);
    a.open(&b.seal(&[]).unwrap(), NOW).unwrap();
    assert_eq!(a.next_message().unwrap(), (1, 0));
    b.open(&a.seal(&[]).unwrap(), NOW).unwrap();
}
