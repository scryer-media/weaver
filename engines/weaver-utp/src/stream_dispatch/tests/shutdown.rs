// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// Lifted from librqbit-utp 0.7.0 (Apache-2.0), Copyright (c) the librqbit authors.
// Modified by the Weaver authors, 2026-11-10.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Poll, Wake, Waker},
    time::Duration,
};

use anyhow::Context;
use futures::FutureExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::trace;

use crate::{
    Error, SocketOpts,
    raw::{Type::*, UtpHeader},
    stream_dispatch::{
        StreamArgs, VirtualSocketState,
        tests::{calc_mtu_for_mss, make_msg, make_test_vsock, make_test_vsock_args},
    },
    test_util::{env::MockUtpEnvironment, setup_test_logging},
    traits::UtpEnvironment,
};

#[tokio::test]
async fn test_no_writes_allowed_after_explicit_shutdown() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    let mut stream = t.stream.take().unwrap();

    // Allow sending by setting window size
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: t.vsock.seq_nr - 1,
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );

    // Write some data and initiate shutdown
    stream.write_all(b"hello").await.unwrap();

    // Ensure it's processed and sent.
    t.poll_once_assert_pending().await;

    // Should have sent the data
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Data, seq_nr = 101, payload = "hello")],
    );

    // Acknowledge the data
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            ..Default::default()
        },
        "",
    );
    // Deliver the ACK.
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();

    // Initiate shutdown. It must complete on next vsock poll immediately as all the data should have been flushed.
    let (r, mut w) = stream.split();
    let shutdown = w.shutdown();
    tokio::pin!(shutdown);

    // Poll shutdown once
    std::future::poll_fn(|cx| match shutdown.poll_unpin(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(v) => panic!("expected shutdown to return pending, but got {v:?}"),
    })
    .await;

    // Ensure we get error on calling "write" again.
    assert!(w.write(b"test").await.is_err());

    drop(r);

    // Ensure we send FIN
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 102, ack_nr = 0)]);

    // Nobody acknowledges the FIN: it goes once more, then we die and
    // shutdown completes.
    t.env.increment_now(t.vsock.rtte.retransmission_timeout());
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 102, ack_nr = 0)]);
    t.env.increment_now(t.vsock.rtte.retransmission_timeout());
    assert!(matches!(
        t.poll_once_assert_ready().await,
        Err(Error::FinUnacknowledged)
    ));
    t.assert_sent_empty();
    w.shutdown().await.context("error in shutdown").unwrap();
}

#[tokio::test]
async fn test_resource_cleanup_both_sides_dropped_normally() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    // Allow sending by setting window size
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: t.vsock.seq_nr - 1,
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );

    let (reader, mut writer) = t.stream.take().unwrap().split();

    // Write some data
    writer.write_all(b"hello").await.unwrap();
    t.poll_once_assert_pending().await;

    // Data should be sent
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Data, seq_nr = 101, ack_nr = 0, payload = "hello")],
    );

    drop(reader);
    drop(writer);
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 102, ack_nr = 0)],
        "Should send FIN"
    );

    assert_eq!(
        t.vsock.state,
        VirtualSocketState::FinWait1 {
            our_fin: 102.into()
        }
    );

    t.send_msg(
        UtpHeader {
            htype: Fin,
            seq_nr: 1.into(),
            ack_nr: 102.into(),
            ..Default::default()
        },
        "",
    );

    t.poll_once_assert_ready().await.unwrap();
}

#[tokio::test]
async fn test_resource_cleanup_both_sides_dropped_abruptly() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    // Allow sending by setting window size
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: t.vsock.seq_nr - 1,
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );

    drop(t.stream.take());
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)]);

    // Nobody acknowledges the FIN: it goes once more after the timeout of a
    // 1 s round trip, and the stream ends at the timeout of that send.
    t.env.increment_now(Duration::from_secs(2));
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)]);
    t.env.increment_now(Duration::from_secs(3));
    assert!(matches!(
        t.poll_once_assert_ready().await,
        Err(Error::FinUnacknowledged)
    ));
    t.assert_sent_empty();
}

// Released with data the window held back: the unsent data goes, the FIN
// follows the packet already in flight at once, and that packet is resent
// until acknowledged (libtorrent v2.0.15 utp_stream.cpp:938-993).
#[tokio::test]
async fn test_resource_cleanup_with_pending_data() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);
    let rto = Duration::from_millis(100);
    t.vsock.rtte.force_timeout(rto);

    // Allow sending by setting window size
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 100.into(),
            wnd_size: 3, // small window so that we don't send everything right away
            ..Default::default()
        },
        "",
    );

    let (reader, mut writer) = t.stream.take().unwrap().split();

    // Write data but don't wait for it to be sent
    writer.write_all(b"hello").await.unwrap();

    // Drop both handles immediately
    drop(writer);
    drop(reader);

    // The first poll sends what the window allows, drops the rest and sends
    // the FIN behind it.
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![
            cmphead!(Data, seq_nr = 101, ack_nr = 0, payload = "hel"),
            cmphead!(Fin, seq_nr = 102, ack_nr = 0)
        ]
    );
    assert_eq!(t.vsock.user_tx.ring.lock().len(), 3);

    // Nothing else should be sent before ACK.
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();

    // What is in flight is retransmitted, the FIN with it.
    t.env.increment_now(rto);
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![
            cmphead!(Data, seq_nr = 101, ack_nr = 0, payload = "hel"),
            cmphead!(Fin, seq_nr = 102, ack_nr = 0)
        ]
    );

    // The remote acknowledges the data and the FIN: nothing more goes out.
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 102.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();
    assert!(t.vsock.user_tx.ring.lock().is_empty());

    // We should die in ~1 second now
    t.env.increment_now(Duration::from_secs(1));

    let err = t.poll_once_assert_ready().await.unwrap_err();
    assert!(
        err.to_string().contains("inactive"),
        "Error should mention inactivity: {err}"
    );
}

// A remote that keeps its window shut cannot hold a released stream: its
// data goes and the FIN is sent at once, with no window probe.
#[tokio::test]
async fn a_released_stream_facing_a_shut_window_sends_its_fin_at_once() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 100.into(),
            wnd_size: 0,
            ..Default::default()
        },
        "",
    );
    let (reader, mut writer) = t.stream.take().unwrap().split();
    writer.write_all(b"hello").await.unwrap();
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();

    drop(writer);
    drop(reader);
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)]);
    assert!(t.vsock.user_tx.ring.lock().is_empty());
    assert_eq!(
        t.vsock.state,
        VirtualSocketState::FinWait1 {
            our_fin: 101.into()
        }
    );

    // The remote acknowledges the FIN; the stream ends after its last chance.
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            wnd_size: 0,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();
    t.env.increment_now(Duration::from_secs(1));
    let err = t.poll_once_assert_ready().await.unwrap_err();
    assert!(err.to_string().contains("inactive"), "{err}");
}

// A dropped writer with the reader still held is a half close: it all goes.
#[tokio::test]
async fn a_dropped_writer_with_a_live_reader_still_delivers_everything() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 100.into(),
            wnd_size: 3,
            ..Default::default()
        },
        "",
    );
    let (_reader, mut writer) = t.stream.take().unwrap().split();
    writer.write_all(b"hello").await.unwrap();
    drop(writer);
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Data, seq_nr = 101, ack_nr = 0, payload = "hel")]
    );
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Data, seq_nr = 102, ack_nr = 0, payload = "lo")]
    );
}

#[tokio::test]
async fn test_finack_not_sent_until_all_data_consumed() {
    setup_test_logging();
    let mut t = make_test_vsock(
        SocketOpts {
            link_mtu: Some(calc_mtu_for_mss(5)),
            ..Default::default()
        },
        false,
    );

    // Set a large retransmission timeout so we know fast retransmit is triggering, not RTO
    t.vsock.rtte.force_timeout(Duration::from_secs(10));

    // Send an out of order message
    let mut header = UtpHeader {
        htype: Data,
        seq_nr: 2.into(),
        ack_nr: t.vsock.seq_nr - 1,
        wnd_size: 1024,
        ..Default::default()
    };

    t.send_msg(header, "world");
    t.poll_once_assert_pending().await;
    assert!(!t.vsock.user_rx.assembler_empty());
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 0)],
        "immediate ACK should have been sent"
    );

    // remote sends FIN
    header.set_type(Fin);
    header.seq_nr = 3.into();
    t.send_msg(header, "");
    t.poll_once_assert_pending().await;
    assert!(!t.vsock.user_rx.assembler_empty());
    t.assert_sent_empty_msg("nothing gets sent for out of order FIN");

    // send in-order. This should ACK the DATA
    header.set_type(Data);
    header.seq_nr = 1.into();
    t.send_msg(header, "a");

    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 2)],
        "we should sent DATA ack as it was out of order"
    );

    // send in-order. This should ACK the DATA
    header.set_type(Fin);
    header.seq_nr = 3.into();
    t.send_msg(header, "");

    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 3)],
        "we should ACK the FIN"
    );
    let mut received = Vec::new();
    t.stream
        .as_mut()
        .unwrap()
        .read_to_end(&mut received)
        .await
        .unwrap();
    assert_eq!(received, b"aworld");
    let (_reader, mut writer) = t.stream.take().unwrap().split();
    let mut shutdown = Box::pin(writer.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 3)]);
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 4.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_ready().await.unwrap();
    shutdown.await.unwrap();
}

#[tokio::test]
async fn test_fin_sent_when_both_halves_dropped() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    // Allow sending by setting window size
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: t.vsock.seq_nr - 1,
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );

    let (reader, mut writer) = t.stream.take().unwrap().split();

    // Write some data
    writer.write_all(b"hello").await.unwrap();
    t.poll_once_assert_pending().await;

    // Data should be sent
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Data, seq_nr = 101, ack_nr = 0, payload = "hello")]
    );

    // Acknowledge the data
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;

    // Drop both halves - this should trigger sending FIN
    drop(reader);
    drop(writer);

    // Next poll should send FIN
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 102, ack_nr = 0)]);
}

#[tokio::test]
async fn test_fin_sent_when_reader_dead_first() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    let (reader, mut writer) = t.stream.take().unwrap().split();

    // Drop the reader first
    drop(reader);

    // Write some data - should still work
    writer.write_all(b"hello").await.unwrap();
    t.poll_once_assert_pending().await;

    // Data should be sent
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Data, seq_nr = 101, ack_nr = 0, payload = "hello")]
    );

    // Acknowledge the data
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;

    // Remote sends some data - it should accumulate in OOQ, but be ACKed.
    t.send_data(1, t.vsock.seq_nr - 1, "ignored data");
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(State, ack_nr = 1)]);

    // Now drop the writer
    drop(writer);

    // Next poll should send FIN
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 102, ack_nr = 1)],
        "Should send FIN after writer dropped"
    );
}

#[tokio::test]
async fn test_wait_for_remote_fin_both_halves_dropped_quick_reply() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    let (reader, writer) = t.stream.take().unwrap().split();

    // Drop both halves - this should trigger sending FIN
    drop(reader);
    drop(writer);

    // Next poll should send FIN
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)],
        "Should send FIN after both halves dropped"
    );

    // Remote acknowledges our FIN
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;

    // Wait a bit - connection should stay alive
    t.env.increment_now(Duration::from_millis(500));
    t.poll_once_assert_pending().await;

    // Remote sends FIN
    t.send_msg(
        UtpHeader {
            htype: Fin,
            seq_nr: 1.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );

    // Should send ACK for remote's FIN and complete. The ACK carries our
    // FIN's seq_nr: a FIN does not advance it.
    let result = t.poll_once().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 1)],
        "Should ACK remote FIN"
    );
    assert!(
        matches!(result, Poll::Ready(Ok(()))),
        "Connection should complete after handling remote FIN"
    );
}

#[tokio::test]
async fn test_wait_for_remote_fin_both_halves_dropped_slow_reply() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    let (reader, writer) = t.stream.take().unwrap().split();

    // Drop both halves - this should trigger sending FIN
    drop(reader);
    drop(writer);

    // Next poll should send FIN and wait for reply.
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)],
        "Should send FIN after both halves dropped"
    );

    // The remote was never heard, so each send of the FIN waits the first
    // timeout of 3 s: it goes once more, then we die.
    t.env.increment_now(Duration::from_secs(3));
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)]);
    t.env.increment_now(Duration::from_secs(3));
    assert!(matches!(
        t.poll_once_assert_ready().await,
        Err(Error::FinUnacknowledged)
    ));
    t.assert_sent_empty();
}

#[tokio::test]
async fn test_fin_retransmission() {
    setup_test_logging();
    let mut t = make_test_vsock(
        SocketOpts {
            fin_resends: Some(non_zero_const!(3)),
            ..Default::default()
        },
        false,
    );

    // Set a specific retransmission timeout for predictable testing
    let retransmit_timeout = Duration::from_millis(100);
    t.vsock.rtte.force_timeout(retransmit_timeout);

    // Drop reader and writer immediately to trigger FIN
    t.stream.take().unwrap().split();

    // Should send initial FIN
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)],
        "Should send initial FIN"
    );

    // Wait for first retransmission timeout
    t.env.increment_now(retransmit_timeout);
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)],
        "Should retransmit FIN after timeout"
    );

    // Wait for second retransmission timeout
    t.env.increment_now(retransmit_timeout);
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)],
        "Should retransmit FIN after second timeout"
    );

    // Now ACK the FIN
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;

    // Wait another timeout period - should not retransmit anymore
    t.env.increment_now(retransmit_timeout);
    t.poll_once_assert_pending().await;
    t.assert_sent_empty_msg("Should not retransmit FIN after it was ACKed");

    // Connection should stay alive waiting for remote FIN
    assert_eq!(t.vsock.state, VirtualSocketState::FinWait2);
}

#[tokio::test]
async fn test_remote_fin_keeps_writes_open_until_explicit_shutdown() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);

    let (mut reader, mut writer) = t.stream.take().unwrap().split();

    // First write some data and get it ACKed
    writer.write_all(b"hello").await.unwrap();
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Data, seq_nr = 101, ack_nr = 0, payload = "hello")],
    );

    // Remote ACKs our data
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 0.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();

    // Remote sends some data followed by FIN
    t.send_msg(
        UtpHeader {
            htype: Data,
            seq_nr: 1.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "world",
    );
    t.send_msg(
        UtpHeader {
            htype: Fin,
            seq_nr: 2.into(),
            ack_nr: 101.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;

    // Acknowledge the data and EOF while keeping our writer open.
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 102, ack_nr = 2)],
        "should ACK both data and FIN"
    );

    writer.write_all(b"more data").await.unwrap();
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(
            Data,
            seq_nr = 102,
            ack_nr = 2,
            payload = "more data"
        )]
    );

    trace!("reading data");

    // Read should get the last data
    let mut buf = [0u8; 1024];
    let n = reader.read(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], b"world");

    // Next read should return EOF (0 bytes)
    let n = reader.read(&mut buf).await.unwrap();
    assert_eq!(n, 0, "Read should return EOF after FIN");

    // Local writes remain independent of the received EOF.
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();

    // Drain the continued write before explicitly closing our direction.
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 3.into(),
            ack_nr: 102.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;
    writer.flush().await.unwrap();
    let mut shutdown = Box::pin(writer.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 103, ack_nr = 2)]);
    drop(shutdown);
    let error = writer.write(b"after shutdown").await.unwrap_err();
    assert!(error.to_string().contains("shutdown"));
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 3.into(),
            ack_nr: 103.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_ready()
        .await
        .expect("connection should complete with Ok(())");
    writer.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_read_gets_eof_on_fin_real_world_packets() {
    setup_test_logging();

    let env = MockUtpEnvironment::new();
    let mut t = make_test_vsock_args(
        SocketOpts::default(),
        StreamArgs::new_outgoing(
            &UtpHeader {
                htype: State,
                connection_id: 1.into(),
                seq_nr: 43658.into(),
                ack_nr: 39078.into(),
                wnd_size: 1024,
                ..Default::default()
            },
            env.now(),
            env.now(),
        ),
        env,
    );
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();
    assert_eq!(t.vsock.state, VirtualSocketState::Established);

    let (mut read, mut write) = t.stream.take().unwrap().split();

    write.write_all(b"hello").await.unwrap();
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(
            Data,
            seq_nr = 39079,
            ack_nr = 43657,
            payload = "hello"
        )]
    );

    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 43658.into(),
            ack_nr: 39079.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.send_msg(
        UtpHeader {
            htype: Fin,
            seq_nr: 43658.into(),
            ack_nr: 39079.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 39080, ack_nr = 43658)],
        "we should ACK the FIN"
    );
    assert_eq!(
        t.vsock.state,
        VirtualSocketState::CloseWait {
            remote_fin: 43658.into()
        }
    );

    assert_eq!(
        read.read(&mut [0u8; 1024]).await.unwrap(),
        0,
        "we should get EOF"
    );

    let mut shutdown = Box::pin(write.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(Fin, seq_nr = 39080, ack_nr = 43658)]
    );
    assert_eq!(
        t.vsock.state,
        VirtualSocketState::LastAck {
            our_fin: 39080.into(),
            remote_fin: 43658.into(),
        }
    );

    // Remote ACKs our FIN
    t.send_msg(
        UtpHeader {
            htype: State,
            seq_nr: 43658.into(),
            ack_nr: 39080.into(),
            wnd_size: 1024,
            ..Default::default()
        },
        "",
    );
    t.poll_once_assert_ready().await.unwrap();
    t.assert_sent_empty();
    assert_eq!(t.vsock.state, VirtualSocketState::Closed);
    shutdown.await.unwrap();
}

// A window announced smaller than a packet, but not zero, reopens over
// reads that are each smaller than a packet. The remote holds a packet it
// cannot send until the window is announced again, so each read wakes the
// stream until it is.
#[tokio::test]
async fn a_small_window_is_announced_again_once_reads_make_room_for_a_packet() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    use std::task::{Context, Wake, Waker};

    #[derive(Default)]
    struct Woken(AtomicBool);
    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    setup_test_logging();

    const MSS: usize = 5;
    let opts = SocketOpts {
        vsock_rx_bufsize_bytes: Some(non_zero_const!(MSS * 2 + 2)),
        link_mtu: Some(calc_mtu_for_mss(MSS)),
        ..Default::default()
    };
    let mut t = make_test_vsock(opts, true);
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    // Polls until the stream stops asking for another pass.
    let poll = |t: &mut super::TestVsock| {
        t.tx.flush();
        loop {
            let polled = t.vsock.poll_unpin(&mut Context::from_waker(&waker));
            assert!(polled.is_pending());
            if !woken.0.swap(false, Ordering::SeqCst) {
                break t.take_sent();
            }
        }
    };
    assert_eq!(
        poll(&mut t),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 0)]
    );

    // Two packets leave two bytes of window: less than a packet.
    t.send_data(1, 100, "aaaaa");
    t.send_data(2, 100, "bbbbb");
    assert_eq!(
        poll(&mut t),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 2, wnd_size = 2u32)]
    );

    // Three bytes read: the window is a packet wide, but grew by less than
    // one since it was announced, so nothing is sent.
    let mut stream = t.stream.take().unwrap();
    let mut buf = [0u8; 3];
    stream.read_exact(&mut buf).await.unwrap();
    assert!(woken.0.swap(false, Ordering::SeqCst));
    assert!(poll(&mut t).is_empty());

    // Two more: it grew by a packet. The read wakes the stream, which
    // announces the window.
    let mut buf = [0u8; 2];
    stream.read_exact(&mut buf).await.unwrap();
    assert!(
        woken.0.swap(false, Ordering::SeqCst),
        "the read that made room for a packet did not wake the stream"
    );
    assert_eq!(
        poll(&mut t),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 2, wnd_size = 7u32)]
    );

    // The remote can send again: later reads wake nobody.
    let mut buf = [0u8; 5];
    stream.read_exact(&mut buf).await.unwrap();
    assert!(!woken.0.load(Ordering::SeqCst));
}

#[tokio::test]
async fn test_window_update_ack_after_read_with_waking() {
    setup_test_logging();

    // Configure socket with very small receive buffer to test flow control
    const MSS: usize = 5;
    let opts = SocketOpts {
        vsock_rx_bufsize_bytes: Some(non_zero_const!(MSS * 2)),
        link_mtu: Some(calc_mtu_for_mss(MSS)),
        ..Default::default()
    };

    let mut t = make_test_vsock(opts, true);
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 0)],
        "should have sent syn-ack"
    );

    let connection_id = t.vsock.conn_id_send + 1;
    let env = t.env.clone();
    let make_msg = |seq_nr, payload| {
        let mut message = make_msg(
            UtpHeader {
                htype: Data,
                connection_id,
                wnd_size: 1024 * 1024,
                seq_nr,
                ack_nr: 100.into(),
                ..Default::default()
            },
            payload,
        );
        message.received = env.now();
        message
    };

    tokio::spawn(t.vsock);

    // Fill up the receive buffer
    // Both arrive in one socket read, so one ACK answers them.
    t.tx.push(make_msg(1.into(), "aaaaa")).unwrap();
    t.tx.push(make_msg(2.into(), "bbbbb")).unwrap();
    t.tx.flush();

    t.transport
        .wait_for_sent(|header| {
            header.htype == State && header.ack_nr == 2.into() && header.wnd_size == 0
        })
        .await;

    // Ensure we send back 0 window
    let sent = t.transport.take_sent_utpmessages();
    assert_eq!(
        sent,
        vec![cmphead!(State, seq_nr = 101, ack_nr = 2, wnd_size = 0u32)],
        "should have sent zero-window ACK"
    );

    // Now read some data to free up buffer space
    let mut buf = vec![0u8; 5];
    t.stream
        .as_mut()
        .unwrap()
        .read_exact(&mut buf)
        .await
        .unwrap();

    // Reading wakes the stream; wait for this sequence's reopened window.
    t.transport
        .wait_for_sent(|header| {
            header.htype == State && header.ack_nr == 2.into() && header.wnd_size == 5
        })
        .await;

    // Should send window update ACK
    let sent = t.transport.take_sent_utpmessages();
    assert_eq!(
        sent,
        vec![cmphead!(State, seq_nr = 101, ack_nr = 2, wnd_size = 5u32)],
        "should have sent zero-window ACK"
    );
}

#[tokio::test]
async fn acks_after_our_fin_carry_the_fin_seq_nr() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);
    let (_reader, mut writer) = t.stream.take().unwrap().split();
    let mut shutdown = Box::pin(writer.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)]);

    // The remote keeps sending after our FIN; an out of order packet is
    // ACKed at once.
    let mut header = UtpHeader {
        htype: Data,
        seq_nr: 2.into(),
        ack_nr: 101.into(),
        wnd_size: 1024,
        ..Default::default()
    };
    t.send_msg(header, "world");
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 0)]
    );
    header.seq_nr = 1.into();
    t.send_msg(header, "hello");
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(State, seq_nr = 101, ack_nr = 2)]
    );
}

#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

// Nothing else wakes a stream that has no data, no timer and a silent peer.
#[tokio::test]
async fn a_shutdown_wakes_an_idle_stream_to_send_its_fin() {
    setup_test_logging();
    let mut t = make_test_vsock(Default::default(), false);
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut idle = std::task::Context::from_waker(&waker);
    assert!(t.vsock.poll(&mut idle).is_pending());
    assert_eq!(t.vsock.next_timer_to_poll(), None);
    assert!(!woken.0.load(Ordering::Relaxed));

    let (_reader, mut writer) = t.stream.take().unwrap().split();
    let mut shutdown = Box::pin(writer.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    assert!(woken.0.load(Ordering::Relaxed));
    t.poll_once_assert_pending().await;
    assert_eq!(t.take_sent(), vec![cmphead!(Fin, seq_nr = 101, ack_nr = 0)]);
}
