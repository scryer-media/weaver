// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The loss probe with data queued, and what its ACK shows: the packets sent
// well before it are lost, and go again on that ACK with no retransmission
// timer (RFC 8985 sections 6.2, 7.2 and 7.3). Each test runs on a transport
// the stream sends on itself, and on one whose dispatcher sends for its
// streams from one task.

use std::{collections::BTreeSet, sync::atomic::Ordering, time::Duration};

use tokio::io::AsyncWriteExt;

use crate::{
    SocketOpts,
    constants::LOSS_PROBE_MIN_TIMEOUT,
    raw::{Type::*, UtpHeader, selective_ack::SelectiveAck},
    rtte::RttEstimator,
    stream_dispatch::tests::{TestVsock, calc_mtu_for_mss, make_test_vsock_on, test_stream_args},
    test_util::{
        ADDR_1, env::MockUtpEnvironment, setup_test_logging, transport::RememberingTransport,
    },
};

const ROUND_TRIP: Duration = Duration::from_millis(50);
const MIN_TIMEOUT: Duration = Duration::from_millis(500);
const PACKET: usize = 100;

// A stream with a measured round trip that has written `written` packets of
// 100 bytes, from 101 on, and has sent the `sent` its window holds.
async fn in_flight(round_trip: Duration, written: usize, sent: usize, outbox: bool) -> TestVsock {
    setup_test_logging();
    let transport = RememberingTransport::new(ADDR_1);
    if outbox {
        transport.set_sends_from_one_task();
    }
    let env = MockUtpEnvironment::new();
    let args = test_stream_args(&env, false);
    let mut t = make_test_vsock_on(
        transport,
        SocketOpts {
            disable_nagle: true,
            link_mtu: Some(calc_mtu_for_mss(PACKET)),
            min_timeout: Some(MIN_TIMEOUT),
            ..Default::default()
        },
        args,
        env,
    );
    t.vsock.rtte = RttEstimator::new(MIN_TIMEOUT);
    t.vsock.rtte.confirm();
    t.vsock.rtte.sample(round_trip);
    t.vsock.congestion_controller.set_window(sent * PACKET);
    t.vsock.pacer.set_flight_ceiling(sent);
    t.stream
        .as_mut()
        .unwrap()
        .write_all(&vec![7u8; written * PACKET])
        .await
        .unwrap();
    let packets = t.poll_until_sent(sent).await;
    let seq_nrs: Vec<u16> = packets.iter().map(|m| m.header.seq_nr.0).collect();
    assert_eq!(seq_nrs, (101..101 + sent as u16).collect::<Vec<_>>());
    t
}

// An ACK of 100 whose SACK shows `held`, by sequence number.
fn sack(t: &mut TestVsock, held: &[u16]) {
    sack_past(t, 100, held);
}

fn sack_past(t: &mut TestVsock, ack_nr: u16, held: &[u16]) {
    let sack = SelectiveAck::new_test(held.iter().map(|s| usize::from(s - ack_nr - 2)));
    ack_with(t, ack_nr, sack);
}

fn ack_with(t: &mut TestVsock, ack_nr: u16, selective_ack: Option<SelectiveAck>) {
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 1.into(),
            ack_nr: ack_nr.into(),
            wnd_size: 1024 * 1024,
            extensions: crate::raw::Extensions {
                selective_ack,
                ..Default::default()
            },
            ..Default::default()
        },
        "",
    );
}

async fn pass(t: &mut TestVsock) -> Vec<u16> {
    t.poll_once_assert_pending().await;
    t.send_queued().await;
    t.take_sent()
        .iter()
        .filter(|m| m.header.get_type() == Data)
        .map(|m| m.header.seq_nr.0)
        .collect()
}

// Steps the clock 1 ms a pass until data goes out, and returns the sequence
// numbers sent and the time stepped.
async fn step_until_sent(t: &mut TestVsock) -> (Vec<u16>, Duration) {
    let mut waited = Duration::ZERO;
    loop {
        t.env.increment_now(Duration::from_millis(1));
        waited += Duration::from_millis(1);
        let sent = pass(t).await;
        if !sent.is_empty() {
            return (sent, waited);
        }
    }
}

fn rtos(t: &TestVsock) -> u64 {
    t.vsock
        .socket
        .stats
        .rto_timeouts_count
        .load(Ordering::Relaxed)
}

async fn with_data_queued_the_probe_is_the_next_new_packet(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 8, 4, outbox).await;
    let window = t.vsock.congestion_controller.window();

    let (sent, waited) = step_until_sent(&mut t).await;
    assert_eq!(sent, [105], "past the full congestion window");
    assert_eq!(waited, ROUND_TRIP * 2);
    assert_eq!(rtos(&t), 0);
    assert_eq!(t.vsock.congestion_controller.window(), window);

    // One probe per flight: the next send is the timer's.
    let (sent, _) = step_until_sent(&mut t).await;
    assert_eq!(sent[0], 101);
    assert_eq!(rtos(&t), 1);
}

async fn on_a_short_path_the_probe_waits_the_floor(outbox: bool) {
    let mut t = in_flight(Duration::from_millis(1), 8, 4, outbox).await;
    let (sent, waited) = step_until_sent(&mut t).await;
    assert_eq!(sent, [105]);
    assert_eq!(waited, LOSS_PROBE_MIN_TIMEOUT);
}

async fn the_sack_of_a_probe_resends_the_packets_before_it(outbox: bool) {
    // Nothing queued: the probe is the highest packet again. Data queued:
    // it is the next new one.
    for (written, probe) in [(4, 104), (8, 105)] {
        let mut t = in_flight(ROUND_TRIP, written, 4, outbox).await;
        let window = t.vsock.congestion_controller.window();
        let (sent, _) = step_until_sent(&mut t).await;
        assert_eq!(sent, [probe]);

        // One packet held past the hole, far under the four that show a loss
        // by count. The rest goes again, oldest first, as the window lets it.
        t.env.increment_now(ROUND_TRIP);
        sack(&mut t, &[probe]);
        let mut resent = pass(&mut t).await;
        while resent.len() < usize::from(probe - 101) {
            t.env.increment_now(Duration::from_micros(10));
            resent.extend(pass(&mut t).await);
        }
        assert_eq!(resent, (101..probe).collect::<Vec<_>>());
        assert_eq!(rtos(&t), 0);

        // The window is halved, as for any loss a SACK shows.
        assert_eq!(t.vsock.congestion_controller.window(), window / 2);
        assert!(t.vsock.congestion_controller.window() > PACKET);

        // The same SACK again cuts nothing more.
        sack(&mut t, &[probe]);
        pass(&mut t).await;
        assert_eq!(t.vsock.congestion_controller.window(), window / 2);
        assert_eq!(rtos(&t), 0);
    }
}

async fn a_packet_sent_about_the_same_time_is_not_lost(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 4, 4, outbox).await;
    let window = t.vsock.congestion_controller.window();
    t.env.increment_now(ROUND_TRIP);
    sack(&mut t, &[104]);
    assert_eq!(pass(&mut t).await, [0u16; 0]);
    assert!(!t.vsock.recovery.is_recovering());
    assert_eq!(t.vsock.congestion_controller.window(), window);
}

// A SACK names packets only as far as it reaches; a receiver may hold more
// past that, as one whose SACK is sized from what it holds does. Those are
// not lost however long ago they went.
async fn a_packet_past_the_sacks_reach_is_not_lost(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 80, 80, outbox).await;
    t.env.increment_now(ROUND_TRIP);
    sack(&mut t, &[102, 103, 104, 105]);
    assert_eq!(pass(&mut t).await, [101]);

    // The resent 101 arrives, sent a round trip after all the others. The
    // SACK's 64 bits, from 107 on, end at 170.
    t.env.increment_now(ROUND_TRIP * 3);
    sack_past(&mut t, 105, &[107]);
    pass(&mut t).await;
    let lost: Vec<u16> = t
        .vsock
        .user_tx_segments
        .iter_mut_for_sending(None)
        .filter(|s| s.is_lost())
        .map(|s| s.seq_nr().0)
        .collect();
    assert_eq!(lost.last(), Some(&170), "{lost:?}");
    assert!(!lost.contains(&107));

    // On the wire: with the same SACK again and again, everything it shows
    // missing is resent and nothing past it is.
    let mut resent = Vec::new();
    while !resent.contains(&170) {
        t.env.increment_now(Duration::from_micros(10));
        sack_past(&mut t, 105, &[107]);
        resent.extend(pass(&mut t).await);
    }
    for _ in 0..10 {
        sack_past(&mut t, 105, &[107]);
        resent.extend(pass(&mut t).await);
    }
    assert!(!resent.contains(&107), "{resent:?}");
    assert!(resent.iter().all(|s| *s <= 170), "{resent:?}");
    assert_eq!(rtos(&t), 0);
}

// RFC 8985 resends the highest packet sent. When the peer reported that one
// already, sending it again would show nothing: the probe is the highest
// packet not reported, and its ACK shows the holes before it.
async fn the_probe_is_the_highest_packet_not_reported(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 4, 4, outbox).await;
    t.env.increment_now(ROUND_TRIP);
    sack(&mut t, &[104]);
    assert_eq!(pass(&mut t).await, [0u16; 0]);

    let (sent, _) = step_until_sent(&mut t).await;
    assert_eq!(sent, [103]);
    assert_eq!(t.vsock.totals.tail_probes, 1);
    assert_eq!(rtos(&t), 0);

    t.env.increment_now(ROUND_TRIP);
    sack(&mut t, &[103, 104]);
    let mut resent = pass(&mut t).await;
    while resent.len() < 2 {
        t.env.increment_now(Duration::from_micros(10));
        resent.extend(pass(&mut t).await);
    }
    assert_eq!(resent, [101, 102]);
    assert_eq!(rtos(&t), 0);
}

// What libtorrent holds and says of it (v2.1.2 utp_stream.cpp:1510-1523,
// 1916-1935): the field is sized by the span from the first packet held past
// the hole to the last, and written from two past the cumulative ACK.
struct Libtorrent {
    ack_nr: u16,
    held: BTreeSet<u16>,
}

impl Libtorrent {
    fn take(&mut self, seq_nr: u16) {
        if seq_nr > self.ack_nr {
            self.held.insert(seq_nr);
        }
        while self.held.remove(&(self.ack_nr + 1)) {
            self.ack_nr += 1;
        }
    }

    fn field(&self) -> Option<Vec<u8>> {
        let span = self.held.last()? - self.held.first()? + 1;
        let mut field = vec![0u8; usize::from(span).div_ceil(8)];
        for (index, byte) in field.iter_mut().enumerate() {
            for bit in 0..8 {
                let seq_nr = self.ack_nr + 2 + index as u16 * 8 + bit;
                *byte |= u8::from(self.held.contains(&seq_nr)) << bit;
            }
        }
        Some(field)
    }

    fn answer(&self, t: &mut TestVsock) {
        let sack = self.field().map(|field| SelectiveAck::deserialize(&field));
        ack_with(t, self.ack_nr, sack);
    }
}

// A hole longer than the run held behind it: every SACK ends inside the hole
// and names nothing. The probe's answer says that what the SACK covers is
// lost, and the hole is filled with no retransmission timer.
async fn a_hole_longer_than_the_run_behind_it_is_filled_without_the_timer(outbox: bool) {
    // The burst's own answers are lost: the probe's is the first to come.
    for round_trip in [Duration::from_micros(400), ROUND_TRIP] {
        let mut t = in_flight(round_trip, 80, 61, outbox).await;
        let window = t.vsock.congestion_controller.window();
        let mut peer = Libtorrent {
            ack_nr: 100,
            held: (135..=161).collect(),
        };
        assert_eq!(peer.field(), Some(vec![0; 4]));

        let (sent, _) = step_until_sent(&mut t).await;
        assert_eq!(sent, [162]);
        peer.take(162);
        assert_eq!(peer.field(), Some(vec![0; 4]));
        t.env.increment_now(round_trip);
        peer.answer(&mut t);
        let mut sent = pass(&mut t).await;
        assert_eq!(sent[0], 101);
        assert!(t.vsock.recovery.is_recovering());
        assert_eq!(t.vsock.congestion_controller.window(), window / 2);

        // Each packet is answered a round trip later, until the hole is
        // full. Only what the peer lacks is sent again, each once.
        let mut resent = Vec::new();
        while peer.ack_nr < 162 {
            if sent.is_empty() {
                t.env.increment_now(Duration::from_micros(10));
                sent = pass(&mut t).await;
                continue;
            }
            t.env.increment_now(round_trip);
            for seq_nr in std::mem::take(&mut sent) {
                if seq_nr <= 162 {
                    resent.push(seq_nr);
                }
                peer.take(seq_nr);
                peer.answer(&mut t);
            }
            sent = pass(&mut t).await;
            assert!(t.vsock.congestion_controller.window() >= window / 2);
        }
        assert_eq!(resent, (101..=134).collect::<Vec<_>>());
        assert_eq!(rtos(&t), 0);
    }
}

// A blank SACK that comes as soon as an answer can may have crossed the
// packets it does not name: they are lost once it comes the reordering
// allowance, a quarter of the round trip, later than that.
async fn a_blank_sack_waits_the_reordering_allowance(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 4, 4, outbox).await;
    let blank = Some(SelectiveAck::deserialize(&[0; 4]));
    t.env.increment_now(ROUND_TRIP);
    ack_with(&mut t, 100, blank);
    assert_eq!(pass(&mut t).await, [0u16; 0]);
    assert!(!t.vsock.recovery.is_recovering());
    t.env.increment_now(ROUND_TRIP / 4);
    ack_with(&mut t, 100, blank);
    assert_eq!(pass(&mut t).await[0], 101);
    assert!(t.vsock.recovery.is_recovering());
}

// A blank SACK speaks for the packets it covers and the first missing one,
// and for none past them.
async fn a_blank_sack_says_nothing_past_its_reach(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 80, 80, outbox).await;
    t.env.increment_now(ROUND_TRIP * 2);
    ack_with(&mut t, 100, Some(SelectiveAck::deserialize(&[0; 2])));
    pass(&mut t).await;
    let mut lost: Vec<u16> = t
        .vsock
        .user_tx_segments
        .iter_mut_for_sending(None)
        .filter(|s| s.is_lost())
        .map(|s| s.seq_nr().0)
        .collect();
    lost.sort_unstable();
    // Sixteen bits from 102 on, and 101. The five sent again are lost no
    // more: a resend has its own evidence.
    assert_eq!(lost.last(), Some(&117), "{lost:?}");
    assert_eq!(rtos(&t), 0);
}

// A blank SACK on an ACK that a later one overtook may be as old as the
// packets it does not name.
async fn a_blank_sack_overtaken_is_no_evidence(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 40, 40, outbox).await;
    t.env.increment_now(ROUND_TRIP);
    ack_with(&mut t, 110, None);
    pass(&mut t).await;
    t.env.increment_now(ROUND_TRIP / 2);
    ack_with(&mut t, 100, Some(SelectiveAck::deserialize(&[0; 4])));
    pass(&mut t).await;
    assert!(!t.vsock.recovery.is_recovering());
}

// The other way round: with the same hole and the same run behind it,
// Weaver's own SACK reaches the last packet it holds.
async fn weavers_sack_reaches_past_a_hole_longer_than_the_run_behind_it(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 1, 1, outbox).await;
    let first = t.vsock.last_consumed_remote_seq_nr + 1;
    for offset in 34..61 {
        t.send_msg(
            UtpHeader {
                htype: Data,
                seq_nr: first + offset,
                ack_nr: 100.into(),
                wnd_size: 1024 * 1024,
                ..Default::default()
            },
            "a",
        );
    }
    t.poll_once_assert_pending().await;
    t.send_queued().await;
    let sent = t.take_sent();
    let last = sent.last().unwrap();
    assert_eq!(last.header.ack_nr, first - 1);
    // Bit 0 is `first + 1`, so the run is bits 33 to 59.
    let sack = last.header.extensions.selective_ack.unwrap();
    assert_eq!(
        sack.as_bytes(),
        [0, 0, 0, 0, 0b1111_1110, 0xff, 0xff, 0b0000_1111]
    );
}

async fn no_probe_while_recovery_resends(outbox: bool) {
    let mut t = in_flight(ROUND_TRIP, 8, 8, outbox).await;
    t.env.increment_now(ROUND_TRIP);
    sack(&mut t, &[102, 103, 104, 105]);
    assert_eq!(pass(&mut t).await, [101]);
    assert!(t.vsock.recovery.is_recovering());

    // No probe went for this flight, and none goes now: the next send is
    // the timer's.
    assert_eq!(t.vsock.tail_probe_seq_nr, None);
    let (sent, _) = step_until_sent(&mut t).await;
    assert_eq!(sent[0], 101);
    assert_eq!(rtos(&t), 1);
    assert_eq!(t.vsock.totals.tail_probes, 0);
}

// `packets` more go out and are acknowledged with nothing lost, after all up
// to `acked`. Returns the last of them.
async fn run_clean(t: &mut TestVsock, acked: u16, packets: usize) -> u16 {
    const FLIGHT: usize = 50;
    t.vsock
        .congestion_controller
        .set_window(2 * FLIGHT * PACKET);
    t.vsock.pacer.set_flight_ceiling(2 * FLIGHT);
    let mut acked = acked;
    let mut left = packets;
    while left > 0 {
        let flight = left.min(FLIGHT);
        send_more(t, flight).await;
        t.env.increment_now(ROUND_TRIP);
        acked = acked.wrapping_add(flight as u16);
        ack_with(t, acked, None);
        assert_eq!(pass(t).await, [0u16; 0]);
        left -= flight;
    }
    acked
}

// Writes `packets` more and steps the clock until all of them went out.
async fn send_more(t: &mut TestVsock, packets: usize) {
    let data = vec![7u8; packets * PACKET];
    t.stream.as_mut().unwrap().write_all(&data).await.unwrap();
    let mut sent = pass(t).await.len();
    while sent < packets {
        t.env.increment_now(Duration::from_millis(1));
        sent += pass(t).await.len();
    }
    assert_eq!(sent, packets);
}

// Every packet of the `hole` after `acked` goes again, once, with no
// retransmission timer.
async fn assert_filled(t: &mut TestVsock, acked: u16, hole: u16, clean: usize) {
    let mut resent = pass(t).await;
    while resent.len() < usize::from(hole) {
        assert!(rtos(t) == 0, "{clean}: {resent:?}");
        t.env.increment_now(Duration::from_millis(1));
        resent.extend(pass(t).await);
    }
    let lost: Vec<u16> = (1..=hole).map(|n| acked.wrapping_add(n)).collect();
    assert_eq!(resent, lost, "{clean}");
    assert_eq!(rtos(t), 0);
}

// What a SACK reached is let go once the ACKs pass it: half the sequence
// space later, and nearly all of it, a SACK is read as the first one was.
async fn a_sack_from_long_ago_hides_no_loss(outbox: bool) {
    for clean in [33_000, 65_000] {
        let mut t = in_flight(ROUND_TRIP, 4, 4, outbox).await;
        t.env.increment_now(ROUND_TRIP);
        sack(&mut t, &[102]);
        pass(&mut t).await;
        ack_with(&mut t, 104, None);
        pass(&mut t).await;
        let acked = run_clean(&mut t, 104, clean).await;

        send_more(&mut t, 5).await;
        t.env.increment_now(ROUND_TRIP);
        send_more(&mut t, 1).await;
        t.env.increment_now(ROUND_TRIP);
        // Bit 4 is the sixth packet past the ACK.
        ack_with(
            &mut t,
            acked,
            Some(SelectiveAck::deserialize(&[0b1_0000, 0, 0, 0])),
        );
        assert_filled(&mut t, acked, 5, clean).await;
    }
}

// So is the packet that went out as a probe: a later flight has its own.
async fn a_probe_from_long_ago_holds_none_back(outbox: bool) {
    for clean in [33_000, 65_000] {
        let mut t = in_flight(ROUND_TRIP, 4, 4, outbox).await;
        assert_eq!(step_until_sent(&mut t).await.0, [104]);
        ack_with(&mut t, 104, None);
        pass(&mut t).await;
        let acked = run_clean(&mut t, 104, clean).await;
        send_more(&mut t, 4).await;
        let (sent, _) = step_until_sent(&mut t).await;
        assert_eq!(sent, [acked.wrapping_add(4)], "{clean}");
        assert_eq!(t.vsock.totals.tail_probes, 2);
        assert_eq!(rtos(&t), 0);
    }
}

// The same for a blank SACK.
async fn a_blank_sack_from_long_ago_hides_no_loss(outbox: bool) {
    for clean in [33_000, 65_000] {
        let mut t = in_flight(ROUND_TRIP, 4, 4, outbox).await;
        let blank = Some(SelectiveAck::deserialize(&[0; 4]));
        t.env.increment_now(ROUND_TRIP);
        ack_with(&mut t, 100, blank);
        pass(&mut t).await;
        ack_with(&mut t, 104, None);
        pass(&mut t).await;
        let acked = run_clean(&mut t, 104, clean).await;

        send_more(&mut t, 5).await;
        t.env.increment_now(ROUND_TRIP * 3 / 2);
        ack_with(&mut t, acked, blank);
        assert_filled(&mut t, acked, 5, clean).await;
    }
}

// Each test above on both transports.
macro_rules! on_both_transports {
    ($($name:ident),*) => {
        mod on_its_own_sends {
            $(#[tokio::test]
            async fn $name() {
                super::$name(false).await
            })*
        }
        mod on_the_dispatcher {
            $(#[tokio::test]
            async fn $name() {
                super::$name(true).await
            })*
        }
    };
}

on_both_transports!(
    with_data_queued_the_probe_is_the_next_new_packet,
    on_a_short_path_the_probe_waits_the_floor,
    the_sack_of_a_probe_resends_the_packets_before_it,
    a_packet_sent_about_the_same_time_is_not_lost,
    a_packet_past_the_sacks_reach_is_not_lost,
    the_probe_is_the_highest_packet_not_reported,
    a_hole_longer_than_the_run_behind_it_is_filled_without_the_timer,
    a_blank_sack_waits_the_reordering_allowance,
    a_blank_sack_says_nothing_past_its_reach,
    a_blank_sack_overtaken_is_no_evidence,
    weavers_sack_reaches_past_a_hole_longer_than_the_run_behind_it,
    no_probe_while_recovery_resends,
    a_sack_from_long_ago_hides_no_loss,
    a_probe_from_long_ago_holds_none_back,
    a_blank_sack_from_long_ago_hides_no_loss
);
