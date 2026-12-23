// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a stream's send buffer holds once the stream has nothing to send.

use std::{num::NonZeroUsize, time::Duration};

use futures::FutureExt;
use tokio::{io::AsyncWriteExt, time::Instant};

use super::{TestVsock, calc_mtu_for_mss, make_test_vsock_args};
use crate::{
    SocketOpts,
    raw::{Type::*, UtpHeader},
    stream_dispatch::StreamArgs,
    test_util::env::MockUtpEnvironment,
    traits::UtpEnvironment,
};

const MSS: usize = 528;
const INITIAL: usize = 8 * MSS;
const MAX: usize = 128 * MSS;

// A stream whose window and pacer let all its buffer holds out.
fn sender() -> TestVsock {
    let env = MockUtpEnvironment::new();
    let remote = UtpHeader {
        htype: State,
        seq_nr: 1.into(),
        ack_nr: 100.into(),
        wnd_size: 2 * MAX as u32,
        ..Default::default()
    };
    let syn_sent = env.now();
    env.increment_now(Duration::from_millis(1));
    let args = StreamArgs::new_outgoing(&remote, syn_sent, env.now());
    let mut t = make_test_vsock_args(
        SocketOpts {
            link_mtu: Some(calc_mtu_for_mss(MSS)),
            vsock_tx_bufsize_bytes_initial: NonZeroUsize::new(INITIAL),
            vsock_tx_bufsize_bytes_max: NonZeroUsize::new(MAX),
            disable_nagle: true,
            ..Default::default()
        },
        args,
        env,
    );
    t.vsock.congestion_controller.set_window(2 * MAX);
    t.vsock.pacer.set_flight_ceiling(2 * MAX / MSS);
    t
}

fn capacity(t: &TestVsock) -> usize {
    t.vsock.user_tx.ring.lock().capacity()
}

fn due(t: &TestVsock) -> Option<Instant> {
    t.vsock.timers.idle_send_buffer.poll_at()
}

// None when the buffer is full. The writer also yields now and then with room
// left, so it is asked again.
fn write(t: &mut TestVsock, bytes: usize) -> Option<usize> {
    let data = vec![7; bytes];
    let stream = t.stream.as_mut().unwrap();
    let mut ask = || stream.write(&data).now_or_never();
    ask().or_else(ask).map(|written| written.unwrap())
}

async fn pass(t: &mut TestVsock) -> usize {
    t.env.increment_now(Duration::from_millis(1));
    t.poll_once_assert_pending().await;
    t.take_sent().len()
}

// Writes all the buffer takes and lets it out, until neither moves.
async fn fill(t: &mut TestVsock) {
    loop {
        let held = capacity(t);
        let written = write(t, MAX);
        if pass(t).await == 0 && written.is_none() && capacity(t) == held {
            return;
        }
    }
}

fn acknowledge_all(t: &mut TestVsock, peer_window: usize) {
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 1.into(),
            ack_nr: t.vsock.last_sent_seq_nr,
            wnd_size: peer_window as u32,
            ..Default::default()
        },
        "",
    );
}

// A stream that filled its buffer and has had all of it acknowledged.
async fn idle_after_filling() -> TestVsock {
    let mut t = sender();
    fill(&mut t).await;
    assert_eq!(capacity(&t), MAX);
    assert_eq!(due(&t), None);
    while !t.vsock.user_tx.ring.lock().is_empty() {
        acknowledge_all(&mut t, 2 * MAX);
        pass(&mut t).await;
    }
    assert_eq!(capacity(&t), MAX);
    t
}

// The buffer goes back once, at the one time the stream asks to be woken,
// and after that nothing wakes it.
#[tokio::test]
async fn an_idle_stream_returns_its_send_buffer_and_sleeps() {
    let mut t = idle_after_filling().await;
    let at = due(&t).unwrap();
    assert_eq!(t.vsock.next_timer_to_poll(), Some(at));

    // Woken early for another reason, it holds the time and the buffer.
    pass(&mut t).await;
    assert_eq!((due(&t), capacity(&t)), (Some(at), MAX));

    t.env.increment_now(at - t.env.now());
    t.poll_once_assert_pending().await;
    assert_eq!(capacity(&t), INITIAL);
    assert_eq!(t.vsock.next_timer_to_poll(), None);
    pass(&mut t).await;
    assert_eq!(t.vsock.next_timer_to_poll(), None);
}

// By then a window that filled the largest buffer has decayed to one the
// first size serves.
#[tokio::test]
async fn the_buffer_outlasts_the_window_it_carried() {
    let mut t = idle_after_filling().await;
    t.vsock.congestion_controller.set_window(MAX);
    let since = t.vsock.idle_since.unwrap();
    let timeouts =
        (due(&t).unwrap() - since).as_nanos() / t.vsock.rtte.retransmission_timeout().as_nanos();
    for _ in 1..timeouts {
        t.vsock.congestion_controller.on_idle_timeout();
    }
    assert!(2 * t.vsock.congestion_controller.window() > INITIAL);
    t.vsock.congestion_controller.on_idle_timeout();
    assert!(2 * t.vsock.congestion_controller.window() <= INITIAL);
}

// Data written before then keeps the buffer, and the time runs anew from
// when that data is acknowledged.
#[tokio::test]
async fn a_short_pause_keeps_the_send_buffer() {
    let mut t = idle_after_filling().await;
    let first = due(&t).unwrap();
    t.env
        .increment_now(first - t.env.now() - Duration::from_millis(2));
    assert_eq!(write(&mut t, MSS), Some(MSS));
    assert_eq!(pass(&mut t).await, 1);
    assert_eq!((due(&t), capacity(&t)), (None, MAX));

    acknowledge_all(&mut t, 2 * MAX);
    pass(&mut t).await;
    assert!(due(&t).unwrap() > first);
    assert_eq!(capacity(&t), MAX);
}

// Data written as the time comes is sent, not dropped with the buffer.
#[tokio::test]
async fn data_written_as_the_time_comes_keeps_the_send_buffer() {
    let mut t = idle_after_filling().await;
    t.env.increment_now(due(&t).unwrap() - t.env.now());
    assert_eq!(write(&mut t, MSS), Some(MSS));
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent().len(), 1);
    assert_eq!((due(&t), capacity(&t)), (None, MAX));
}

// A stream that sends again has the buffer its last window took with the
// first write that needs it, before a pass runs.
#[tokio::test]
async fn a_resumed_stream_grows_its_send_buffer_back_at_once() {
    let mut t = idle_after_filling().await;
    t.env.increment_now(due(&t).unwrap() - t.env.now());
    t.poll_once_assert_pending().await;
    assert_eq!(capacity(&t), INITIAL);

    assert_eq!(write(&mut t, INITIAL), Some(INITIAL));
    assert_eq!(capacity(&t), INITIAL);
    assert_eq!(write(&mut t, MAX), Some(MAX - INITIAL));
    assert_eq!(capacity(&t), MAX);
}

// One rule for all: the buffer goes at once to what doubling takes to hold
// two windows, and no further.
#[tokio::test]
async fn a_send_buffer_grows_to_two_windows_in_one_pass() {
    for (window, grown) in [
        (INITIAL / 2, INITIAL),
        (INITIAL, 2 * INITIAL),
        (INITIAL + MSS, 4 * INITIAL),
        (MAX, MAX),
    ] {
        let mut t = sender();
        t.vsock.congestion_controller.set_window(window);
        assert_eq!(write(&mut t, MAX), Some(INITIAL));
        pass(&mut t).await;
        assert_eq!(capacity(&t), grown, "window {window}");
    }
}

// A peer that stopped reading leaves data waiting: the stream is not idle.
#[tokio::test]
async fn data_a_peer_has_no_room_for_keeps_the_send_buffer() {
    let mut t = sender();
    fill(&mut t).await;
    acknowledge_all(&mut t, 0);
    write(&mut t, MAX);
    t.poll_once_assert_pending().await;
    while !t.vsock.user_tx_segments.is_empty() {
        acknowledge_all(&mut t, 0);
        pass(&mut t).await;
    }
    write(&mut t, MSS);
    pass(&mut t).await;
    assert!(!t.vsock.user_tx.ring.lock().is_empty());
    assert_eq!((due(&t), capacity(&t)), (None, MAX));
}
