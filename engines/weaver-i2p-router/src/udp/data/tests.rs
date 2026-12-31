// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::Env;
use crate::driver::metrics::Ssu2Discard;
use crate::sim::Simulation;
use std::time::UNIX_EPOCH;
use weaver_i2p_proto::i2np::MessageType;

fn epoch() -> Instant {
    Simulation::new(UNIX_EPOCH).env(1).now()
}

impl Data {
    pub(crate) fn queue(&mut self, bytes: Bytes, now: Instant, wall_ms: u64) -> Result<()> {
        self.enqueue(&bytes, Priority::Own, now, wall_ms)
    }

    fn enqueue(
        &mut self,
        bytes: &[u8],
        priority: Priority,
        now: Instant,
        wall_ms: u64,
    ) -> Result<()> {
        self.queue_frame(bytes, priority, now, wall_ms, None)
    }

    /// The next packet, with transit credit for any size.
    pub(crate) fn output(&mut self, now: Instant, wall_ms: u64) -> Result<Option<Output>> {
        self.output_with(now, wall_ms, |_, _| true)
    }
}

/// A session with a reassembly store of its own.
fn data(budget: &Budget) -> Data {
    Data::new(budget.clone(), MAX_UDP, 0, &Fragments::default()).unwrap()
}

/// How often a session of `fragments` dropped something, for each reason
/// that has.
fn drops(fragments: &Fragments) -> Vec<(Ssu2Discard, u64)> {
    let discards = fragments.discards();
    Ssu2Discard::ALL
        .into_iter()
        .map(|reason| (reason, discards.get(reason)))
        .filter(|&(_, n)| n > 0)
        .collect()
}

fn wire(id: u32, len: usize) -> Bytes {
    let mut payload = (len as u32).to_be_bytes().to_vec();
    payload.resize(len + 4, id as u8);
    Message {
        kind: MessageType::Data,
        id,
        payload: &payload,
        expiration_ms: 120_000,
    }
    .encode(Header::Short, MAX_MESSAGE)
    .unwrap()
    .into()
}

fn transfer(target: &mut Data, out: &Output, now: Instant) -> Vec<Inbound> {
    let blocks = packet::blocks(&out.payload).unwrap();
    target
        .input(out.number, out.immediate, &blocks, now, 0)
        .unwrap()
        .batch
}

#[test]
fn session_confirmed_ack_zero_and_replay_have_no_side_effects() {
    let budget = Budget::new(64).unwrap();
    let mut a = Data::new(budget.clone(), MIN_UDP, 1, &Fragments::default()).unwrap();
    let mut b = data(&budget);
    let now = epoch();
    b.input(0, true, &[Block::DateTime(0)], now, 0).unwrap();
    let ack = b.output(now, 0).unwrap().unwrap();
    assert_eq!(ack.number, 0);
    assert_eq!(ack.payload, [12, 0, 5, 0, 0, 0, 0, 0]);
    assert!(transfer(&mut a, &ack, now).is_empty());
    assert!(a.next_deadline().is_none());
    assert!(matches!(
        b.input(0, true, &[Block::DateTime(0)], now, 0),
        Err(Error::Replay)
    ));
    assert!(b.output(now, 0).unwrap().is_none());
    b.confirmed(now);
    let repeated = b.output(now, 0).unwrap().unwrap();
    assert_eq!(repeated.payload, ack.payload);
    assert_eq!(repeated.number, 1);
}

#[test]
fn ack_ranges_match_the_specification_and_old_packets_stay_outside_the_window() {
    let mut rx = data(&Budget::new(64).unwrap());
    let now = epoch();
    for n in [0, 1, 2, 5, 6, 8, 9, 10] {
        rx.input(n, false, &[Block::RelayTagRequest], now, 0)
            .unwrap();
    }
    let ack = rx.output(now, 0).unwrap().unwrap();
    assert_eq!(ack.payload, [12, 0, 9, 0, 0, 0, 10, 2, 1, 2, 2, 3]);
    for n in [511, 250, 127, 128] {
        rx.input(n, true, &[Block::RelayTagRequest], now, 0)
            .unwrap();
        assert!(matches!(rx.input(n, true, &[], now, 0), Err(Error::Replay)));
    }
    assert!(matches!(
        rx.input(1, false, &[], now, 0),
        Err(Error::Replay)
    ));
    rx.input(1023, true, &[Block::RelayTagRequest], now, 0)
        .unwrap();
    assert!(matches!(
        rx.input(511, false, &[], now, 0),
        Err(Error::Replay)
    ));
    rx.input(512, true, &[Block::RelayTagRequest], now, 0)
        .unwrap();
    let ack = rx.output(now, 0).unwrap().unwrap();
    assert_eq!(ack.payload, [12, 0, 9, 0, 0, 3, 255, 0, 255, 0, 255, 1]);
}

#[test]
fn full_window_does_not_consume_a_reserved_udp_frame() {
    let budget = Budget::configured(64).unwrap();
    let mut sender = data(&budget);
    let now = epoch();
    for id in 1..=256 {
        sender.queue(wire(id, 32), now, 0).unwrap();
    }
    let bytes = wire(257, 1024);
    let mut frame = budget
        .charge(Class::Links, send_bytes(bytes.len()))
        .unwrap();
    let full = budget.used(Class::Links);
    assert!(matches!(
        sender.queue_frame(&bytes, Priority::Own, now, 0, Some(&mut frame)),
        Err(Error::Full)
    ));
    assert_eq!(budget.used(Class::Links), full);

    let out = sender.output(now, 0).unwrap().unwrap();
    let ack = Block::Ack {
        through: out.number,
        count: 0,
        ranges: &[],
    };
    sender.input(0, false, &[ack], now, 0).unwrap();
    let before = budget.used(Class::Links);
    sender
        .queue_frame(&bytes, Priority::Own, now, 0, Some(&mut frame))
        .unwrap();
    drop(frame);
    assert_eq!(budget.used(Class::Links), before);
    drop(sender);
    assert_eq!(budget.used(Class::Links), 0);
}

#[test]
fn transit_saturation_and_retries_leave_local_data_first_on_the_wire() {
    let budget = Budget::configured(64).unwrap();
    let mut sender = Data::new(budget.clone(), MIN_UDP, 0, &Fragments::default()).unwrap();
    let mut receiver = data(&budget);
    let baseline = budget.used(Class::Links);
    let now = epoch();
    for id in 0..64 {
        sender
            .enqueue(&wire(id, 1024), Priority::Transit, now, 0)
            .unwrap();
    }
    assert!(matches!(
        sender.enqueue(&wire(64, 1024), Priority::Transit, now, 0),
        Err(Error::Full)
    ));
    assert_eq!(budget.used(Class::Links), baseline);
    assert!(budget.used(Class::Relay) > 0);
    let key = packet::Data::new(&[1; 32], &[2; 32], &[3; 32]).unwrap();
    let seal = |out: Output| {
        key.seal_payload(4, out.number, out.immediate, &out.payload)
            .unwrap()
    };
    // Lose every transit packet. Fill the congestion window before
    // offering a local packet and again when the lost packets are due.
    let mut transit = 0;
    let mut debited = 0usize;
    let mut credit = |bytes, priority| {
        assert_eq!(priority, Priority::Transit);
        debited += bytes;
        true
    };
    while let Some(out) = sender.output_with(now, 0, &mut credit).unwrap() {
        transit += seal(out).len();
    }
    assert!(transit > 0);
    let due = sender.next_deadline().unwrap();
    for (id, at) in [(100, now), (101, due)] {
        let local = wire(id, 1024);
        sender.queue(local.clone(), at, 0).unwrap();
        let mut encrypted = seal(sender.output_with(at, 0, |_, _| false).unwrap().unwrap());
        assert_eq!(encrypted.len(), local.len() + 3 + OVERHEAD);
        let packet = key.open(&mut encrypted).unwrap();
        let received = receiver
            .input(packet.number, true, &packet.blocks, at, 0)
            .unwrap()
            .batch;
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].bytes, local);
        let ack = receiver.output(at, 0).unwrap().unwrap();
        transfer(&mut sender, &ack, at);
    }
    let retry = sender.output_with(due, 0, credit).unwrap().unwrap();
    assert!(retry.resent);
    transit += seal(retry).len();
    assert_eq!(transit, debited);
    eprintln!("transit_wire_bytes={transit} local_packets=2 local_wait_turns=0");
    drop(sender);
    assert_eq!(budget.used(Class::Relay), 0);
}

#[test]
fn one_fragmented_build_fits_the_minimum_share_and_repays_its_wire_bytes() {
    let budget = Budget::configured(64).unwrap();
    let now = epoch();
    let fragments = Fragments::default();
    let mut sender = Data::new(budget.clone(), MIN_UDP, 0, &fragments).unwrap();
    let mut receiver = data(&budget);
    let limit = crate::relay::WireLimit::new(now);
    limit.apply(now, Some(512));
    let build = Message {
        kind: MessageType::TunnelBuild,
        id: 12,
        payload: &[23; 8 * 528],
        expiration_ms: 120_000,
    }
    .encode(Header::Short, MAX_MESSAGE)
    .unwrap();
    let local = wire(13, 100);
    sender
        .enqueue(&wire(11, 1024), Priority::Transit, now, 0)
        .unwrap();
    sender.enqueue(&build, Priority::Build, now, 0).unwrap();
    sender.queue(local.clone(), now, 0).unwrap();
    let first = sender
        .output_with(now, 0, |_, _| panic!("local traffic charged"))
        .unwrap()
        .unwrap();
    assert_eq!(transfer(&mut receiver, &first, now)[0].bytes, local);
    let mut charged = 0;
    let mut received = Vec::new();
    for _ in 0..4 {
        let out = sender
            .output_with(now, 0, |bytes, priority| {
                assert_eq!(priority, Priority::Build);
                charged += bytes;
                limit.admit(now, bytes, priority)
            })
            .unwrap()
            .unwrap();
        received.extend(transfer(&mut receiver, &out, now));
    }
    assert_eq!(received.len(), 1);
    assert_eq!(&received[0].bytes[..], &build);
    assert!(
        sender
            .output_with(now, 0, |bytes, priority| {
                assert_eq!(priority, Priority::Transit);
                limit.admit(now, bytes, priority)
            })
            .unwrap()
            .is_none()
    );
    assert_eq!(drops(&fragments), [(Ssu2Discard::SendShed, 1)]);
    let remaining = 4 * MAX_UDP - charged;
    assert!(!limit.admit(now, remaining + 1, Priority::Build));
    assert!(limit.admit(now, remaining, Priority::Build));
    let later = now + Duration::from_secs(1);
    assert!(!limit.admit(later, 1, Priority::Transit));
    assert!(!limit.admit(later, 513, Priority::Build));
    assert!(limit.admit(later, 512, Priority::Build));
}

#[test]
fn spent_transit_credit_preserves_ack_and_local_sequence_space() {
    let budget = Budget::configured(64).unwrap();
    let now = epoch();
    let fragments = Fragments::default();
    let mut sender = Data::new(budget.clone(), MAX_UDP, 0, &fragments).unwrap();
    let limit = crate::relay::WireLimit::new(now);
    limit.apply(now, Some(512));
    sender
        .enqueue(&wire(1, 1024), Priority::Transit, now, 0)
        .unwrap();
    sender
        .enqueue(&wire(2, 1024), Priority::Transit, now, 0)
        .unwrap();
    let first = sender
        .output_with(now, 0, |n, p| limit.admit(now, n, p))
        .unwrap()
        .unwrap();
    assert_eq!(first.number, 0);
    sender.confirmed(now);
    let ack = sender
        .output_with(now, 0, |n, p| limit.admit(now, n, p))
        .unwrap()
        .unwrap();
    assert_eq!(ack.number, 1);
    assert_eq!(ack.payload, [12, 0, 5, 0, 0, 0, 0, 0]);
    assert_eq!(drops(&fragments), [(Ssu2Discard::SendShed, 1)]);
    sender.queue(wire(3, 1024), now, 0).unwrap();
    let local = sender
        .output_with(now, 0, |_, _| panic!("local packet used transit credit"))
        .unwrap()
        .unwrap();
    assert_eq!(local.number, 2);
}

#[test]
fn maximum_message_uses_bounded_authenticated_packets_and_leaves_room_for_ack_zero() {
    let budget = Budget::new(64).unwrap();
    let mut a = Data::new(budget.clone(), MIN_UDP, 0, &Fragments::default()).unwrap();
    let mut b = Data::new(budget, MIN_UDP, 1, &Fragments::default()).unwrap();
    let now = epoch();
    let bytes = wire(12, MAX_MESSAGE - 13);
    let key = packet::Data::new(&[1; 32], &[2; 32], &[3; 32]).unwrap();
    a.input(0, true, &[], now, 0).unwrap();
    a.queue(bytes.clone(), now, 0).unwrap();
    let mut delivered = Vec::new();
    let mut largest = 0;
    while let Some(out) = a.output(now, 0).unwrap() {
        let mut sealed = key
            .seal_payload(4, out.number, out.immediate, &out.payload)
            .unwrap();
        largest = largest.max(sealed.len());
        let opened = key.open(&mut sealed).unwrap();
        if opened.number == 0 {
            assert!(
                opened
                    .blocks
                    .iter()
                    .any(|block| matches!(block, Block::Ack { through: 0, .. }))
            );
        }
        delivered.extend(
            b.input(opened.number, opened.immediate, &opened.blocks, now, 0)
                .unwrap(),
        );
        if let Some(ack) = b.output(now, 0).unwrap() {
            transfer(&mut a, &ack, now);
        }
    }
    assert_eq!(largest, MIN_UDP);
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].bytes, bytes);
    assert!(a.next_deadline().is_none());
    assert!(b.next_deadline().is_none());
}

#[test]
fn reordering_fast_retransmission_and_reduced_path_keep_fragment_boundaries() {
    let budget = Budget::new(64).unwrap();
    let mut a = data(&budget);
    let mut b = data(&budget);
    let now = epoch();
    let bytes = wire(42, 5000);
    a.queue(bytes.clone(), now, 0).unwrap();
    let mut sent = Vec::new();
    while let Some(out) = a.output(now, 0).unwrap() {
        sent.push(out);
    }
    assert_eq!(sent.len(), 5);
    for i in [4, 2, 3, 0] {
        assert!(transfer(&mut b, &sent[i], now).is_empty());
    }
    let sack = b.output(now, 0).unwrap().unwrap();
    assert_eq!(sack.payload, [12, 0, 7, 0, 0, 0, 4, 2, 1, 1]);
    transfer(&mut a, &sack, now);
    a.reduce_limit(MIN_UDP).unwrap();
    let retry = a.output(now, 0).unwrap().unwrap();
    assert!(retry.payload.len() + OVERHEAD <= MIN_UDP);
    assert_eq!(retry.payload, sent[1].payload);
    assert!(retry.number > sent[4].number);
    let received = transfer(&mut b, &retry, now);
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].bytes, bytes);
    assert!(transfer(&mut b, &sent[1], now).is_empty());
    let final_ack = b.output(now, 0).unwrap().unwrap();
    transfer(&mut a, &final_ack, now);
    assert!(a.next_deadline().is_none());
    assert!(b.next_deadline().is_none());
    assert!(matches!(a.reduce_limit(MIN_UDP - 1), Err(Error::Limit)));
    assert!(matches!(
        a.control(&[Block::Padding(&[0; MIN_UDP])], now),
        Err(Error::Limit)
    ));
    // Restoring the earlier limit lets a full-size datagram through again.
    assert!(matches!(a.restore_limit(MIN_UDP - 1), Err(Error::Limit)));
    a.restore_limit(1400).unwrap();
    let full = a.control(&[Block::Padding(&[0; 1300])], now).unwrap();
    assert!(full.payload.len() + OVERHEAD > MIN_UDP);
    let retained = received[0].bytes.clone();
    drop(received);
    assert!(budget.used(Class::Reassembly) > 0);
    drop(retained);
    assert_eq!(budget.used(Class::Reassembly), 0);
}

#[test]
fn retransmission_and_expiry_only_run_on_injected_deadlines() {
    let fragments = Fragments::default();
    let mut a = Data::new(Budget::new(64).unwrap(), MAX_UDP, 0, &fragments).unwrap();
    let mut now = epoch();
    a.queue(wire(7, 50), now, 0).unwrap();
    let first = a.output(now, 0).unwrap().unwrap();
    assert!(!first.resent);
    for retry in 1..=5 {
        assert!(a.output(now, 0).unwrap().is_none());
        now = a.next_deadline().unwrap();
        let sent = a.output(now, 0).unwrap().unwrap();
        assert!(sent.resent);
        assert_eq!(sent.number, retry);
        assert_eq!(sent.payload, first.payload);
    }
    now = a.next_deadline().unwrap();
    assert!(matches!(a.output(now, 0), Err(Error::Timeout)));
    assert!(a.next_deadline().is_none());
    assert_eq!(drops(&fragments), [(Ssu2Discard::RetriesExhausted, 1)]);
    a.queue(wire(8, 50), now, 179_999).unwrap();
    assert!(a.output(now, 180_001).unwrap().is_none());
    assert_eq!(
        drops(&fragments),
        [
            (Ssu2Discard::SendExpired, 1),
            (Ssu2Discard::RetriesExhausted, 1)
        ]
    );
    assert!(matches!(
        a.queue(wire(9, 50), now, 180_001),
        Err(Error::Message)
    ));
    a.queue(wire(9, 50), now, 180_000).unwrap();
    assert!(a.output(now, 180_000).unwrap().is_some());
}

#[test]
fn a_tunnel_message_sent_again_after_a_lost_ack_is_delivered_once() {
    let budget = Budget::new(64).unwrap();
    let (mut a, mut b) = (data(&budget), data(&budget));
    let mut now = epoch();
    let mut body = [9; 1028];
    body[..4].copy_from_slice(&7u32.to_be_bytes());
    let tunnel: Bytes = Message {
        kind: MessageType::TunnelData,
        id: 31,
        payload: &body,
        expiration_ms: 120_000,
    }
    .encode(Header::Short, MAX_MESSAGE)
    .unwrap()
    .into();
    a.queue(tunnel.clone(), now, 0).unwrap();
    let first = a.output(now, 0).unwrap().unwrap();
    let got = transfer(&mut b, &first, now);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].bytes, tunnel);
    // The ACK is lost: the same message goes again under a new number.
    now = a.next_deadline().unwrap();
    let again = a.output(now, 0).unwrap().unwrap();
    assert!(again.resent && again.number != first.number);
    assert_eq!(again.payload, first.payload);
    assert!(transfer(&mut b, &again, now).is_empty());
    // The same packet a second time is refused whole.
    let blocks = packet::blocks(&again.payload).unwrap();
    assert!(matches!(
        b.input(again.number, again.immediate, &blocks, now, 0),
        Err(Error::Replay)
    ));
    // One ACK answers both copies and retires the message.
    let ack = b.output(now, 0).unwrap().unwrap();
    assert!(transfer(&mut a, &ack, now).is_empty());
    assert!(a.next_deadline().is_none());
    assert!(b.output(now, 0).unwrap().is_none());
}

#[test]
fn an_ack_that_exhausts_retries_still_delivers_its_packet_then_ends_the_link() {
    let mut a = data(&Budget::new(64).unwrap());
    let mut now = epoch();
    a.queue(wire(7, 50), now, 0).unwrap();
    a.output(now, 0).unwrap().unwrap();
    for _ in 1..=5 {
        now = a.next_deadline().unwrap();
        assert!(a.output(now, 0).unwrap().unwrap().resent);
    }
    // Packet 5 carries the last try. Packets 6 to 8 carry other messages.
    for id in 10..13 {
        a.queue(wire(id, 50), now, 0).unwrap();
        a.output(now, 0).unwrap().unwrap();
    }
    let message = wire(3, 40);
    let blocks = [
        Block::Ack {
            through: 8,
            count: 2,
            ranges: &[1, 5],
        },
        Block::I2np(&message),
    ];
    let input = a.input(0, false, &blocks, now, 0).unwrap();
    assert_eq!(input.batch.len(), 1);
    assert_eq!(input.batch[0].bytes, message);
    assert!(matches!(input.ended, Some(Error::Timeout)));
    // The rest of the ACK was applied: nothing is left to resend.
    assert!(a.output(now, 0).unwrap().is_none());
}

#[test]
fn an_ack_drops_a_lost_fragment_that_has_expired_instead_of_resending_it() {
    let fragments = Fragments::default();
    let mut a = Data::new(Budget::new(64).unwrap(), MAX_UDP, 0, &fragments).unwrap();
    let now = epoch();
    for id in 20..25 {
        a.queue(wire(id, 50), now, 0).unwrap();
        a.output(now, 0).unwrap().unwrap();
    }
    // Packet 1 is declared lost three packets below the ACK.
    let ack = [Block::Ack {
        through: 4,
        count: 2,
        ranges: &[1, 1],
    }];
    // Each message expires at 120 s, and its fragments 60 s after that.
    let input = a.input(0, false, &ack, now, 180_001).unwrap();
    assert!(input.ended.is_none());
    assert_eq!(drops(&fragments), [(Ssu2Discard::RetryExpired, 1)]);
    assert!(a.output(now, 180_001).unwrap().is_none());
}

#[test]
fn partial_message_pressure_conflicts_and_expiry_release_memory() {
    let budget = Budget::new(64).unwrap();
    let fragments = Fragments::default();
    let mut b = Data::new(budget.clone(), MAX_UDP, 0, &fragments).unwrap();
    // What the assemblies hold, past the shared indices.
    let held = || budget.used(Class::Reassembly) - fragments.index_bytes();
    let now = epoch();
    let follow = |id, data| Block::Follow {
        id,
        number: 1,
        last: true,
        data,
    };
    b.input(0, true, &[follow(1, b"1")], now, 0).unwrap();
    let one = held();
    let pressure = budget
        .charge(
            Class::Reassembly,
            budget.limit(Class::Reassembly) - budget.used(Class::Reassembly),
        )
        .unwrap();
    b.input(1, true, &[follow(2, b"2")], now, 0).unwrap();
    assert_eq!(drops(&fragments), [(Ssu2Discard::Memory, 1)]);
    drop(pressure);
    assert_eq!(held(), one);
    b.input(2, true, &[follow(2, b"2")], now, 0).unwrap();
    assert_eq!(held(), one);
    b.input(3, true, &[follow(2, b"3")], now, 0).unwrap();
    assert_eq!(
        drops(&fragments),
        [(Ssu2Discard::Memory, 1), (Ssu2Discard::Invalid, 1)]
    );
    assert_eq!(budget.used(Class::Reassembly), 0);
    b.input(4, true, &[follow(3, b"4")], now, 0).unwrap();
    b.output(now, 0).unwrap().unwrap();
    assert!(b.output(b.next_deadline().unwrap(), 0).unwrap().is_none());
    assert!(b.next_deadline().is_none());
    assert_eq!(
        drops(&fragments),
        [
            (Ssu2Discard::Expired, 1),
            (Ssu2Discard::Memory, 1),
            (Ssu2Discard::Invalid, 1)
        ]
    );
    assert_eq!(budget.used(Class::Reassembly), 0);
}

#[test]
fn queue_and_ring_are_bounded_and_invalid_ack_cannot_retire_data() {
    let budget = Budget::new(64).unwrap();
    let mut a = data(&budget);
    let now = epoch();
    for id in 0..256 {
        a.queue(wire(id, 1024), now, 0).unwrap();
    }
    assert!(matches!(a.queue(wire(257, 20), now, 0), Err(Error::Full)));
    a.output(now, 0).unwrap().unwrap();
    let due = a.next_deadline().unwrap();
    for (through, count) in [(1, 0), (0, 1)] {
        assert!(matches!(
            a.input(
                0,
                false,
                &[Block::Ack {
                    through,
                    count,
                    ranges: &[]
                }],
                now,
                0
            ),
            Err(Error::Block)
        ));
        assert_eq!(a.next_deadline(), Some(due));
    }
    for _ in 0..256 {
        a.control(&[Block::DateTime(0)], now).unwrap();
    }
    assert!(a.next_deadline().is_none());
    assert!(matches!(a.queue(wire(258, 20), now, 0), Err(Error::Full)));
    let mut sent = 0;
    while a.output(now, 0).unwrap().is_some() {
        sent += 1;
    }
    assert!((1..256).contains(&sent));
    drop(a);
    assert_eq!(budget.used(Class::Links), 0);
    let mut exhausted = Data::new(budget, MIN_UDP, u32::MAX, &Fragments::default()).unwrap();
    assert!(matches!(
        exhausted.control(&[Block::DateTime(0)], now),
        Err(Error::Exhausted)
    ));
}

#[test]
fn partial_messages_evict_oldest_across_links_with_separate_id_spaces() {
    let now = epoch();
    let budget = Budget::new(64).unwrap();
    let fragments = Fragments::default();
    let session = || Data::new(budget.clone(), MAX_UDP, 0, &fragments).unwrap();
    let mut older = session();
    let mut newer = session();
    let piece = |id| Block::Follow {
        id,
        number: 1,
        last: true,
        data: b"a",
    };
    older.input(0, false, &[piece(5)], now, 0).unwrap();
    // One assembly's bytes, past the shared indices.
    let indices = || fragments.index_bytes();
    let held = budget.used(Class::Reassembly) - indices();
    let pressure = budget
        .charge(
            Class::Reassembly,
            budget.limit(Class::Reassembly) - budget.used(Class::Reassembly),
        )
        .unwrap();
    newer.input(0, false, &[piece(5)], now, 0).unwrap();
    assert_eq!(drops(&fragments), [(Ssu2Discard::Memory, 1)]);
    // The older session's went: the newer one's is all that is left.
    drop(older);
    drop(pressure);
    assert_eq!(budget.used(Class::Reassembly) - indices(), held);
    for n in 1..=8 {
        newer.input(n, false, &[piece(n + 5)], now, 0).unwrap();
    }
    assert_eq!(
        drops(&fragments),
        [(Ssu2Discard::Displaced, 1), (Ssu2Discard::Memory, 1)]
    );
    assert_eq!(budget.used(Class::Reassembly) - indices(), 8 * held);
    drop(newer);
    assert_eq!(budget.used(Class::Reassembly), 0);
}
