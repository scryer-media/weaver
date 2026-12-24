// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What ends a stream whose FIN is not acknowledged: the FIN's own timer and
// its two sends, as in libtorrent (v2.1.2 utp_stream.cpp:3340-3359 and 3497).

use std::{task::Poll, time::Duration};

use crate::{
    Error,
    constants::DEFAULT_MIN_TIMEOUT,
    message::UtpMessage,
    raw::{Type::*, UtpHeader},
    rtte::RttEstimator,
    stream_dispatch::{
        VirtualSocketState,
        tests::{TestVsock, make_test_vsock},
    },
    test_util::setup_test_logging,
};

// Steps the clock 1 ms a pass to `until`, and returns what was sent and
// when, and how and when the stream ended if it did.
async fn run(
    t: &mut TestVsock,
    now: &mut Duration,
    until: Duration,
) -> (Vec<(Duration, UtpMessage)>, Option<(Duration, Error)>) {
    let step = Duration::from_millis(1);
    let mut sent = Vec::new();
    while *now < until {
        t.env.increment_now(step);
        *now += step;
        let ended = t.poll_once().await;
        sent.extend(t.take_sent().into_iter().map(|msg| (*now, msg)));
        if let Poll::Ready(result) = ended {
            return (sent, Some((*now, result.unwrap_err())));
        }
    }
    (sent, None)
}

fn kinds(sent: &[(Duration, UtpMessage)]) -> Vec<(u128, crate::raw::Type)> {
    sent.iter()
        .map(|(at, msg)| (at.as_millis(), msg.header.get_type()))
        .collect()
}

// A stream that took one packet, acknowledged it and closed. Its timeout is
// the shortest, 500 ms, as on any path of a short round trip; the second send
// of the FIN waits a second more.
async fn closed_after_one_packet() -> TestVsock {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);
    t.vsock.rtte = RttEstimator::new(DEFAULT_MIN_TIMEOUT);
    t.send_data(1, 100, "hello");
    t.poll_once_assert_pending().await;
    assert_eq!(t.read_all_available().await.unwrap(), b"hello");
    t.poll_once_assert_pending().await;
    t.take_sent();
    drop(t.stream.take().unwrap());
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 1)]);
    t
}

// The remote vanished: the FIN goes twice, the stream ends at the timeout of
// the second, and nothing goes out then.
#[tokio::test]
async fn a_vanished_peer_is_released_silently_at_the_fins_second_timeout() {
    let mut t = closed_after_one_packet().await;
    let mut now = Duration::ZERO;
    let (sent, ended) = run(&mut t, &mut now, Duration::from_secs(60)).await;
    let (at, error) = ended.unwrap();
    assert!(matches!(error, Error::FinUnacknowledged), "{error}");
    assert_eq!(kinds(&sent), [(500, Fin)]);
    assert_eq!(at, Duration::from_secs(2));
    t.assert_sent_empty();
}

// Data the remote resends, as the ACK of it was lost, is acknowledged for as
// long as the FIN is not, and the FIN's timer runs anew from it.
#[tokio::test]
async fn data_resent_after_our_fin_is_acknowledged() {
    let mut t = closed_after_one_packet().await;
    let mut now = Duration::ZERO;
    let (sent, ended) = run(&mut t, &mut now, Duration::from_millis(1500)).await;
    assert_eq!(kinds(&sent), [(500, Fin)]);
    assert!(ended.is_none());

    t.send_data(1, 100, "hello");
    let (sent, ended) = run(&mut t, &mut now, Duration::from_millis(1700)).await;
    assert!(ended.is_none());
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].1, cmphead!(State, seq_nr = 101, ack_nr = 1));

    // That ACK gets through: the remote acknowledges the FIN in turn, and
    // has a second to send its own.
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 2.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;
    assert_eq!(t.vsock.state, VirtualSocketState::FinWait2);
    let acknowledged = now;
    let (sent, ended) = run(&mut t, &mut now, Duration::from_secs(60)).await;
    let (at, error) = ended.unwrap();
    assert!(matches!(error, Error::RemoteInactiveForTooLong), "{error}");
    assert_eq!(at - acknowledged, Duration::from_secs(1));
    assert_eq!(kinds(&sent), []);
}
