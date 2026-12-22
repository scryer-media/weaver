// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    collections::{BTreeSet, VecDeque},
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};

use futures::FutureExt;
use tokio::io::AsyncWriteExt;

use super::{TestVsock, calc_mtu_for_mss, make_test_vsock_args};
use crate::{
    SocketOpts,
    pacer::{FLIGHT_CEILING_PACKETS, PACE_BURST_PACKETS},
    raw::{Type::*, UtpHeader, selective_ack::SelectiveAck},
    seq_nr::SeqNr,
    stream_dispatch::StreamArgs,
    test_util::env::MockUtpEnvironment,
    traits::UtpEnvironment,
};

const MSS: usize = 528;
const WINDOW_PACKETS: usize = 200;

// A sender whose first round trip took `rtt`, with a window of 200 packets
// and twice that queued to send.
async fn sender(rtt: Duration) -> TestVsock {
    sender_with(rtt, Some(WINDOW_PACKETS * MSS)).await
}

// The same, with the window set to `window` or left as a new stream starts
// it, in slow start.
async fn sender_with(rtt: Duration, window: Option<usize>) -> TestVsock {
    let env = MockUtpEnvironment::new();
    let remote = UtpHeader {
        htype: State,
        seq_nr: 1.into(),
        ack_nr: 100.into(),
        wnd_size: 1024 * 1024,
        ..Default::default()
    };
    let syn_sent = env.now();
    env.increment_now(rtt);
    let args = StreamArgs::new_outgoing(&remote, syn_sent, env.now());
    let mut t = make_test_vsock_args(
        SocketOpts {
            link_mtu: Some(calc_mtu_for_mss(MSS)),
            vsock_tx_bufsize_bytes_initial: NonZeroUsize::new(4 * WINDOW_PACKETS * MSS),
            disable_nagle: true,
            ..Default::default()
        },
        args,
        env,
    );
    if let Some(window) = window {
        t.vsock.congestion_controller.set_window(window);
    }
    let mut stream = t.stream.take().unwrap();
    stream
        .write_all(&vec![7; 2 * WINDOW_PACKETS * MSS])
        .await
        .unwrap();
    assert!(stream.flush().now_or_never().is_none());
    t.stream = Some(stream);
    t
}

fn data_sent(t: &TestVsock) -> usize {
    t.take_sent()
        .iter()
        .filter(|message| message.header.htype == Data)
        .count()
}

// However short the path, one pass sends no more than half the window, and
// leaves no more in flight than the ceiling.
#[tokio::test]
async fn a_short_path_sends_no_more_than_half_the_window_at_once() {
    for rtt in [
        Duration::ZERO,
        Duration::from_micros(100),
        Duration::from_millis(1),
    ] {
        let mut t = sender(rtt).await;
        t.poll_once_assert_pending().await;
        let mut sent = data_sent(&t);
        assert_eq!(sent, FLIGHT_CEILING_PACKETS, "rtt {rtt:?}");
        while sent < 2 * WINDOW_PACKETS {
            // The peer acknowledges every packet it holds.
            let last_sent = t.vsock.last_sent_seq_nr;
            t.send_msg(
                UtpHeader {
                    htype: State,
                    seq_nr: 1.into(),
                    ack_nr: last_sent,
                    wnd_size: 1024 * 1024,
                    ..Default::default()
                },
                "",
            );
            t.env.increment_now(Duration::from_micros(500));
            t.poll_once_assert_pending().await;
            let pass = data_sent(&t);
            let window = t.vsock.congestion_controller.window();
            assert!(pass > 0, "rtt {rtt:?}: an ACK released nothing");
            assert!(pass * MSS <= window / 2, "rtt {rtt:?}: {pass} in one pass");
            assert!(pass * MSS <= t.vsock.pacer.flight_ceiling());
            sent += pass;
        }
    }
}

// The flight after each round trip of `rtt` toward a peer that takes at most
// `takes` packets in one, oldest first, and acknowledges those.
async fn flights_toward(rtt: Duration, takes: usize) -> Vec<usize> {
    let mut t = sender(rtt).await;
    t.poll_once_assert_pending().await;
    let mut acked = t.vsock.last_sent_seq_nr;
    let mut flight = data_sent(&t);
    acked -= flight as u16;
    let mut sent = flight;
    let mut flights = vec![flight];
    while sent < 2 * WINDOW_PACKETS {
        t.env.increment_now(rtt);
        let taken = flight.min(takes);
        acked += taken as u16;
        t.send_msg(
            UtpHeader {
                htype: State,
                seq_nr: 1.into(),
                ack_nr: acked,
                wnd_size: 1024 * 1024,
                ..Default::default()
            },
            "",
        );
        t.poll_once_assert_pending().await;
        let pass = data_sent(&t);
        sent += pass;
        flight = flight - taken + pass;
        flights.push(flight);
    }
    flights
}

// A peer that loses nothing, however few packets it takes per round trip: the
// flight fills the ceiling, and the ceiling doubles until the window decides.
#[tokio::test]
async fn without_loss_the_flight_reaches_the_window() {
    for takes in [12, 40] {
        let flights = flights_toward(Duration::from_millis(1), takes).await;
        assert_eq!(flights[0], FLIGHT_CEILING_PACKETS);
        assert!(
            flights
                .iter()
                .take(8)
                .any(|flight| *flight == WINDOW_PACKETS),
            "takes {takes}: {flights:?}"
        );
    }
}

// A sender far below its window, its ACKs in one lump per round trip that
// is read just after the timer's pass at the same instant: the flight never
// falls, and climbs until an instant may release no more, at half the window.
#[tokio::test]
async fn a_flight_below_the_window_climbs_when_acks_come_in_lumps() {
    let rtt = Duration::from_millis(1);
    let mut t = sender(rtt).await;
    t.poll_once_assert_pending().await;
    let mut flights = vec![data_sent(&t)];
    for _ in 0..3 {
        let last_sent = t.vsock.last_sent_seq_nr;
        t.env.increment_now(rtt);
        t.poll_once_assert_pending().await;
        let on_timer = data_sent(&t);
        t.send_msg(
            UtpHeader {
                htype: State,
                seq_nr: 1.into(),
                ack_nr: last_sent,
                wnd_size: 1024 * 1024,
                ..Default::default()
            },
            "",
        );
        t.poll_once_assert_pending().await;
        flights.push(on_timer + data_sent(&t));
    }
    assert_eq!(flights[0], FLIGHT_CEILING_PACKETS, "{flights:?}");
    assert!(flights.is_sorted(), "the flight fell: {flights:?}");
    assert_eq!(flights[3], WINDOW_PACKETS / 2, "{flights:?}");
}

// In slow start an ACK releases what it reported delivered and as much
// again, as libtorrent's send on each ACK does.
#[tokio::test]
async fn in_slow_start_an_ack_releases_twice_what_it_delivered() {
    let mut t = sender_with(Duration::from_micros(100), None).await;
    assert!(t.vsock.congestion_controller.is_slow_start());
    t.poll_once_assert_pending().await;
    let mut in_flight = data_sent(&t);
    assert!(in_flight > 0);
    let mut grew = false;
    for _ in 0..4 {
        let delivered = in_flight;
        let last_sent = t.vsock.last_sent_seq_nr;
        t.send_msg(
            UtpHeader {
                htype: State,
                seq_nr: 1.into(),
                ack_nr: last_sent,
                wnd_size: 1024 * 1024,
                // The peer measures the delay under target.
                timestamp_microseconds: 1,
                timestamp_difference_microseconds: 10_000,
                ..Default::default()
            },
            "",
        );
        t.env.increment_now(Duration::from_micros(10));
        t.poll_once_assert_pending().await;
        let pass = data_sent(&t);
        assert!(
            pass <= (2 * delivered).max(PACE_BURST_PACKETS),
            "{pass} after {delivered}"
        );
        grew |= pass == 2 * delivered;
        in_flight = pass;
    }
    assert!(grew, "no ACK released twice what it delivered");
}

// With a round trip to spread over, one pass sends no more than the burst,
// and a window the flight bound leaves room for still goes out whole within
// one round trip.
#[tokio::test]
async fn a_paced_window_goes_out_within_one_round_trip() {
    const WINDOW: usize = 60;
    let rtt = Duration::from_millis(100);
    let mut t = sender_with(rtt, Some(WINDOW * MSS)).await;
    t.poll_once_assert_pending().await;
    let mut sent = data_sent(&t);
    assert_eq!(sent, PACE_BURST_PACKETS);

    let step = Duration::from_millis(1);
    let mut elapsed = Duration::ZERO;
    while elapsed < rtt {
        t.env.increment_now(step);
        elapsed += step;
        t.poll_once_assert_pending().await;
        let pass = data_sent(&t);
        assert!(pass <= PACE_BURST_PACKETS, "{pass} packets in one pass");
        sent += pass;
    }
    assert_eq!(sent, WINDOW);
}

// Polls every tenth of a millisecond for `passes` passes with no ACK, and
// returns the most in flight after any of them. None may leave more out than
// the flight bound, and the one tail probe that goes when nothing answers.
async fn most_in_flight_unanswered(t: &mut TestVsock, passes: usize) -> usize {
    let probes_before = t.vsock.totals.tail_probes as usize;
    let mut most = 0;
    for pass in 0..passes {
        t.env.increment_now(Duration::from_micros(100));
        t.poll_once_assert_pending().await;
        let flight = t
            .vsock
            .user_tx_segments
            .walk_flight_size_to(t.vsock.highest_sent_seq_nr);
        let bound = t.vsock.pacer.flight_ceiling();
        let probes = t.vsock.totals.tail_probes as usize - probes_before;
        assert!(probes <= 1, "pass {pass}: {probes} probes");
        assert!(
            flight <= bound + probes * MSS,
            "pass {pass}: {flight} of {bound}"
        );
        most = most.max(flight / MSS - probes);
    }
    most
}

// The window has room for two hundred packets. No more than sixty-four go out
// until the peer answers, and after idle no more than it has answered for.
#[tokio::test]
async fn the_opening_never_exceeds_the_flight_bound() {
    for rtt in [Duration::from_micros(100), Duration::from_millis(1)] {
        let mut t = sender(rtt).await;
        let most = most_in_flight_unanswered(&mut t, 900).await;
        assert_eq!(most, FLIGHT_CEILING_PACKETS, "rtt {rtt:?}");

        drain_acking(&mut t).await;
        let learned = t.vsock.pacer.flight_ceiling() / MSS;
        t.vsock
            .congestion_controller
            .set_window(2 * WINDOW_PACKETS * MSS);
        let rto = t.vsock.rtte.retransmission_timeout();
        t.env.increment_now(rto);
        t.stream
            .as_mut()
            .unwrap()
            .write_all(&vec![7; 2 * WINDOW_PACKETS * MSS])
            .await
            .unwrap();
        let most = most_in_flight_unanswered(&mut t, 900).await;
        assert_eq!(most, learned, "rtt {rtt:?} after idle");
    }
}

// Records whether the stream asked to be polled again.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl Woken {
    fn take(&self) -> bool {
        self.0.swap(false, Ordering::SeqCst)
    }
}

fn poll_with(t: &mut TestVsock, woken: &Arc<Woken>) -> Poll<crate::Result<()>> {
    let waker = Waker::from(woken.clone());
    t.vsock.poll_unpin(&mut Context::from_waker(&waker))
}

// The pace timer wakes a stream with nothing in flight, and its socket is
// full. No ACK is coming. The clock does not wake the stream again; the
// socket's writable wake does, and the data goes.
#[tokio::test(start_paused = true)]
async fn a_full_socket_with_nothing_in_flight_waits_for_its_writable_wake() {
    let rtt = Duration::from_millis(100);
    let mut t = sender(rtt).await;
    let woken = Arc::new(Woken::default());

    // The first pass sends one burst; the pacer holds the rest.
    assert!(poll_with(&mut t, &woken).is_pending());
    assert_eq!(data_sent(&t), PACE_BURST_PACKETS);

    // Everything sent is acknowledged, so nothing is in flight.
    let last_sent = t.vsock.last_sent_seq_nr;
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 1.into(),
            ack_nr: last_sent,
            wnd_size: 1024 * 1024,
            ..Default::default()
        },
        "",
    );

    // The pace timer fires.
    t.env.increment_now(rtt);
    tokio::time::advance(rtt).await;
    assert!(woken.take());

    // That pass finds the socket full.
    t.transport.set_poll_send_pending(true);
    assert!(poll_with(&mut t, &woken).is_pending());
    assert_eq!(data_sent(&t), 0);
    assert!(!woken.take());

    let step = Duration::from_millis(1);
    t.env.increment_now(step);
    tokio::time::advance(step).await;
    assert!(
        !woken.take(),
        "the clock woke a stream waiting on its socket"
    );
    assert_eq!(t.transport.refused(), 1);

    // Once the socket takes datagrams, it wakes the stream and the data goes.
    t.transport.set_poll_send_pending(false);
    assert!(woken.take(), "the writable wake did not reach the stream");
    assert!(poll_with(&mut t, &woken).is_pending());
    assert!(data_sent(&t) > 0);
    assert_eq!(t.transport.refused(), 1);
}

// Polls and acknowledges everything sent until the queue is empty, then
// returns the largest pass.
async fn drain_acking(t: &mut TestVsock) -> usize {
    let mut largest = 0;
    loop {
        t.env.increment_now(Duration::from_micros(10));
        t.poll_once_assert_pending().await;
        largest = largest.max(data_sent(t));
        if t.vsock.user_tx_segments.is_empty() && t.vsock.this_poll.unsegmented_data == 0 {
            return largest;
        }
        let last_sent = t.vsock.last_sent_seq_nr;
        t.send_msg(
            UtpHeader {
                htype: State,
                seq_nr: 1.into(),
                ack_nr: last_sent,
                wnd_size: 1024 * 1024,
                ..Default::default()
            },
            "",
        );
    }
}

// After an idle gap the window has decayed, and the first pass sends no
// more than half of what is left of it.
#[tokio::test]
async fn the_first_pass_after_idle_sends_no_more_than_half_the_decayed_window() {
    for idle_timeouts in [1u32, 3] {
        let mut t = sender(Duration::from_micros(100)).await;
        drain_acking(&mut t).await;
        assert!(t.vsock.user_tx_segments.is_empty());
        let before = t.vsock.congestion_controller.window();

        let rto = t.vsock.rtte.retransmission_timeout();
        t.env.increment_now(rto * idle_timeouts);
        t.stream
            .as_mut()
            .unwrap()
            .write_all(&vec![7; 2 * WINDOW_PACKETS * MSS])
            .await
            .unwrap();
        t.poll_once_assert_pending().await;
        let burst = data_sent(&t);
        let window = t.vsock.congestion_controller.window();
        assert!(window < before, "the window decayed: {window} of {before}");
        eprintln!("{idle_timeouts} timeouts idle: {burst} packets, window {window} of {before}");
        let allowed = (window / 2).max(PACE_BURST_PACKETS * MSS);
        assert!(
            burst * MSS <= allowed,
            "{idle_timeouts} timeouts idle: {burst} packets after idle, window {window}"
        );
        assert!(burst > 0);
    }
}

// What a receiver lost, the most that came at once and the packets in flight
// summed over the round trips, in each thousand of them.
#[derive(Debug, Default, Clone, Copy)]
struct Thousand {
    lost: usize,
    most: usize,
    flight: usize,
}

// A receiver `rtt` away that holds `holds` datagrams and loses the rest of
// what comes at once, over `rounds` round trips. The stream also wakes between
// two ACKs.
async fn lost_toward(rtt: Duration, holds: usize, rounds: usize) -> Vec<Thousand> {
    let mut t = sender(rtt).await;
    t.poll_once_assert_pending().await;
    let more = vec![7; 4 * WINDOW_PACKETS * MSS];
    let mut acked = None;
    let mut held: BTreeSet<u16> = Default::default();
    let mut thousands = Vec::new();
    let mut now = Thousand::default();
    for round in 1..=rounds {
        let sent = t.take_sent();
        let data: Vec<_> = sent
            .iter()
            .filter(|message| message.header.htype == Data)
            .map(|message| message.header.seq_nr)
            .collect();
        let mut upto = *acked.get_or_insert_with(|| data[0] - 1);
        now.lost += data.len().saturating_sub(holds);
        now.most = now.most.max(data.len());
        now.flight += data.len();
        for seq in data.iter().take(holds) {
            if seq.is_after(upto) {
                held.insert(*(*seq - *upto));
            }
        }
        let before = upto;
        let mut run = 0u16;
        while held.remove(&(run + 1)) {
            run += 1;
        }
        upto = before + run;
        held = held.iter().map(|ahead| ahead - run).collect();
        acked = Some(upto);
        t.env.increment_now(rtt / 2);
        t.poll_once_assert_pending().await;
        t.env.increment_now(rtt / 2);
        t.send_msg(ack_of(upto, &held), "");
        t.poll_once_assert_pending().await;
        // Always more to send than may go out. The writer yields after each
        // write this large, so every second one writes nothing.
        let mut stream = t.stream.take().unwrap();
        for _ in 0..2 {
            let _ = stream.write(&more).now_or_never();
        }
        t.stream = Some(stream);
        t.poll_once_assert_pending().await;
        if round % 1000 == 0 {
            thousands.push(std::mem::take(&mut now));
        }
    }
    thousands
}

// The ACK of a receiver that has all up to `upto` and the packets `held` past
// it, ten milliseconds of delay read.
fn ack_of(upto: SeqNr, held: &BTreeSet<u16>) -> UtpHeader {
    UtpHeader {
        htype: State,
        seq_nr: 1.into(),
        ack_nr: upto,
        wnd_size: 1024 * 1024,
        timestamp_microseconds: 1,
        timestamp_difference_microseconds: 10_000,
        extensions: crate::raw::Extensions {
            selective_ack: SelectiveAck::new_test(held.iter().map(|ahead| *ahead as usize - 2)),
            ..Default::default()
        },
        ..Default::default()
    }
}

// Packets delivered in order in `seconds` over a path of `rtt` that loses
// each packet with a chance of `per_ten_thousand` in ten thousand, drawn from
// `seed`, with the pacer's ceiling or the window alone. The receiver answers
// each millisecond in which something came.
async fn delivered_over(
    rtt: Duration,
    per_ten_thousand: u64,
    seconds: u32,
    seed: u64,
    ceiling: bool,
) -> usize {
    let step = Duration::from_millis(1);
    let one_way = (rtt.as_millis() / 2) as usize;
    let mut t = sender_with(rtt, None).await;
    let more = vec![7; 4 * WINDOW_PACKETS * MSS];
    let mut draw = seed;
    let mut there: VecDeque<Vec<SeqNr>> = vec![Vec::new(); one_way].into();
    let mut back: VecDeque<Option<UtpHeader>> = vec![None; one_way].into();
    let mut upto: Option<SeqNr> = None;
    let mut held: BTreeSet<u16> = Default::default();
    let mut delivered = 0;
    for _ in 0..seconds * 1000 {
        if !ceiling {
            t.vsock.pacer.set_flight_ceiling(usize::MAX);
        }
        t.poll_once_assert_pending().await;
        let mut stream = t.stream.take().unwrap();
        for _ in 0..2 {
            let _ = stream.write(&more).now_or_never();
        }
        t.stream = Some(stream);
        t.poll_once_assert_pending().await;
        let mut leaving = Vec::new();
        for message in t.take_sent() {
            if message.header.htype != Data {
                continue;
            }
            upto.get_or_insert(message.header.seq_nr - 1);
            draw ^= draw << 13;
            draw ^= draw >> 7;
            draw ^= draw << 17;
            if draw % 10_000 >= per_ten_thousand {
                leaving.push(message.header.seq_nr);
            }
        }
        there.push_back(leaving);
        t.env.increment_now(step);
        let came = there.pop_front().unwrap();
        let mut answer = None;
        if let Some(upto) = &mut upto
            && !came.is_empty()
        {
            for seq in came {
                if seq.is_after(*upto) {
                    held.insert(*(seq - **upto));
                }
            }
            let mut run = 0u16;
            while held.remove(&(run + 1)) {
                run += 1;
            }
            *upto += run;
            delivered += run as usize;
            held = held.iter().map(|ahead| ahead - run).collect();
            answer = Some(ack_of(*upto, &held));
        }
        back.push_back(answer);
        if let Some(answer) = back.pop_front().unwrap() {
            t.send_msg(answer, "");
        }
    }
    delivered
}

// However many datagrams the receiver holds, the flight learns to stay under
// that. The opening doubles past it once at most, and only a loss ends the
// doubling: the overflow is one burst that leaves no standing queue, so the
// round trip does not rise ahead of it. From then on the flight passes what
// the receiver holds by a packet, falls by three tenths and climbs back a
// packet a round, a millisecond at least: one climb takes `climb` rounds or
// more, and costs a packet or two.
#[tokio::test]
async fn a_shallow_receiver_teaches_the_flight_what_it_holds() {
    for (rtt_us, holds, climb) in [(100, 30, 9), (100, 48, 15), (100, 87, 26), (1000, 87, 26)] {
        let rtt = Duration::from_micros(rtt_us);
        let thousands = lost_toward(rtt, holds, 5_000).await;
        let (first, rest) = thousands.split_first().unwrap();
        assert!(first.most <= 2 * FLIGHT_CEILING_PACKETS, "{thousands:?}");
        // A thousand round trips are as many rounds as one has microseconds.
        let climbs = rtt_us as usize / climb + 1;
        for thousand in rest {
            assert!(thousand.most <= holds + 4, "{rtt:?} {holds}: {thousands:?}");
            assert!(
                thousand.lost <= 2 * climbs,
                "{rtt:?} {holds}: {thousands:?}"
            );
            assert!(
                thousand.flight >= 1000 * holds * 6 / 10,
                "{rtt:?} {holds}: {thousands:?}"
            );
        }
    }
}

// A receiver that loses nothing leaves the flight to the window.
#[tokio::test]
async fn a_deep_receiver_leaves_the_flight_to_the_window() {
    let thousands = lost_toward(Duration::from_micros(100), usize::MAX, 3_000).await;
    assert!(thousands.iter().all(|thousand| thousand.lost == 0));
    let window = 4 * WINDOW_PACKETS;
    assert!(
        thousands[1..]
            .iter()
            .all(|thousand| thousand.most >= window),
        "{thousands:?}"
    );
}

// A random loss says nothing of the receiver's queue. Twenty milliseconds away,
// where the flight is spread over the round trip, the ceiling costs no more
// than one packet in fifty of what the window alone, with no ceiling, delivers
// over the same losses.
#[tokio::test]
async fn random_loss_on_a_longer_path_leaves_the_flight_to_the_window() {
    let rtt = Duration::from_millis(20);
    for seed in [11, 12_345, 987_654_321, 5_555_555, 42_424_242] {
        let window_alone = delivered_over(rtt, 50, 60, seed, false).await;
        let under_ceiling = delivered_over(rtt, 50, 60, seed, true).await;
        assert!(
            under_ceiling * 50 >= window_alone * 49,
            "seed {seed}: {under_ceiling} of {window_alone}"
        );
    }
}

// A link that carries four packets a millisecond, ten milliseconds away, with
// a queue that drops nothing, to a peer whose reported delay never reaches the
// target. The round trip alone shows the queue, and slow start ends on it.
#[tokio::test]
async fn a_queue_that_builds_ends_slow_start_without_a_loss() {
    let rtt = Duration::from_millis(20);
    let mut t = sender_with(rtt, None).await;
    let more = vec![7; 4 * WINDOW_PACKETS * MSS];
    let mut queue: VecDeque<SeqNr> = VecDeque::new();
    let mut back: VecDeque<Option<SeqNr>> = vec![None; 20].into();
    let mut sent: BTreeSet<u16> = Default::default();
    let mut steps = 0;
    while t.vsock.congestion_controller.is_slow_start() {
        steps += 1;
        assert!(steps < 1_000, "{:?}", t.vsock.congestion_controller);
        let mut stream = t.stream.take().unwrap();
        let _ = stream.write(&more).now_or_never();
        t.stream = Some(stream);
        t.poll_once_assert_pending().await;
        for message in t.take_sent() {
            if message.header.htype == Data {
                assert!(sent.insert(*message.header.seq_nr), "resent");
                queue.push_back(message.header.seq_nr);
            }
        }
        t.env.increment_now(Duration::from_millis(1));
        back.push_back(queue.drain(..queue.len().min(4)).next_back());
        if let Some(upto) = back.pop_front().unwrap() {
            t.send_msg(ack_of(upto, &BTreeSet::new()), "");
        }
    }
}

// `packets` more, a window at a time, go out and are acknowledged with
// nothing lost, after what was queued already.
async fn run_clean(t: &mut TestVsock, rtt: Duration, packets: usize) {
    let window = vec![7; WINDOW_PACKETS * MSS];
    let mut written = 0;
    loop {
        // The pacer spreads the flight over the round trip.
        for _ in 0..10 {
            t.poll_once_assert_pending().await;
            t.env.increment_now(rtt / 10);
        }
        t.take_sent();
        let last_sent = t.vsock.last_sent_seq_nr;
        t.send_msg(ack_of(last_sent, &BTreeSet::new()), "");
        t.poll_once_assert_pending().await;
        if !t.vsock.user_tx_segments.is_empty() {
            continue;
        }
        if written >= packets {
            return;
        }
        t.stream.as_mut().unwrap().write_all(&window).await.unwrap();
        written += WINDOW_PACKETS;
    }
}

// The packet that ends a loss episode and the one that ends a round are let
// go as they are acknowledged: half the sequence space later, and all of it,
// a loss still lowers the flight bound and rounds without one still raise it.
#[tokio::test]
async fn the_flight_bound_moves_on_after_the_sequence_wraps() {
    let rtt = Duration::from_millis(1);
    let mut t = sender(rtt).await;
    for clean in [0, 33_000, 33_000, 65_000] {
        let before = t.vsock.pacer.flight_ceiling();
        run_clean(&mut t, rtt, clean).await;
        let climbed = t.vsock.pacer.flight_ceiling();
        assert!(
            clean == 0 || climbed > before,
            "{clean}: {before} {climbed}"
        );

        // The first packet of a flight is lost and goes again.
        let acked = t.vsock.user_tx_segments.acked_seq_nr();
        let window = vec![7; WINDOW_PACKETS * MSS];
        t.stream.as_mut().unwrap().write_all(&window).await.unwrap();
        t.env.increment_now(rtt);
        t.poll_once_assert_pending().await;
        let flight = *(t.vsock.last_sent_seq_nr - *acked);
        assert!(flight > 8, "{clean}: {flight}");
        t.env.increment_now(rtt);
        t.send_msg(ack_of(acked, &(2..=flight).collect()), "");
        t.poll_once_assert_pending().await;
        let lowered = t.vsock.pacer.flight_ceiling();
        assert!(lowered < climbed, "{clean}: {climbed} {lowered}");
        run_clean(&mut t, rtt, 0).await;
    }
}

// The packet that ends a HyStart++ round is replaced as it is acknowledged:
// in a slow start that has sent half the sequence space or all of it, a
// longer round trip still ends slow start.
#[tokio::test]
async fn slow_start_still_ends_on_a_longer_round_trip_after_the_sequence_wraps() {
    const FLIGHT: usize = 40;
    for clean in [33_000, 65_000] {
        let mut t = sender_with(Duration::from_millis(20), None).await;
        run_clean(&mut t, Duration::from_millis(20), 0).await;
        let more = vec![7; FLIGHT * MSS];
        let mut rounds = 0;
        while t.vsock.congestion_controller.is_slow_start() {
            let queueing = rounds * FLIGHT >= clean;
            assert!(
                rounds * FLIGHT < clean + 10 * FLIGHT,
                "{clean}: never ended"
            );
            rounds += 1;
            t.stream.as_mut().unwrap().write_all(&more).await.unwrap();
            let mut sent = 0;
            while sent < FLIGHT {
                t.poll_once_assert_pending().await;
                sent += data_sent(&t);
                t.env.increment_now(Duration::from_millis(1));
            }
            t.env
                .increment_now(Duration::from_millis(if queueing { 40 } else { 20 }));
            let last_sent = t.vsock.last_sent_seq_nr;
            for behind in (0..FLIGHT as u16)
                .step_by(5)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
            {
                t.send_msg(ack_of(last_sent - behind, &BTreeSet::new()), "");
                t.poll_once_assert_pending().await;
            }
        }
        assert!(
            rounds * FLIGHT > clean,
            "{clean}: ended after {rounds} rounds"
        );
    }
}
