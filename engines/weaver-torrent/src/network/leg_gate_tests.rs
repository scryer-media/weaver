// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A host datagram socket a leg bound stops at the leg's revoke: every send
// path fails and sends nothing, and every receive fails.

use std::{
    io::{self, IoSlice},
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use weaver_tunnel::pipe::{Dialer, LocalUdp, Revocable};

use super::{DatagramSocket, Fragmenting, KernelUdp, leg_datagrams, utp_datagrams};

pub(super) fn leg() -> Revocable {
    Revocable::new(Arc::new(weaver_tunnel::test_support::loopback::egress(
        1,
        Duration::from_secs(30),
    )))
}

pub(super) fn bound(leg: &Revocable) -> LocalUdp {
    leg.bind_local_udp((Ipv4Addr::LOCALHOST, 0).into())
        .expect("an egress binds")
        .expect("bound")
}

// `step` polled once, with a waker that does nothing.
fn once<R>(step: impl FnOnce(&mut Context<'_>) -> R) -> R {
    step(&mut Context::from_waker(std::task::Waker::noop()))
}

fn assert_revoked<T: std::fmt::Debug>(path: &str, polled: Poll<io::Result<T>>) {
    match polled {
        Poll::Ready(Err(error)) => {
            assert_eq!(error.kind(), io::ErrorKind::BrokenPipe, "{path}: {error}")
        }
        other => panic!("{path}: {other:?}"),
    }
}

// Before the revoke the socket sends to `peer` and receives from it.
async fn works(socket: &Arc<dyn DatagramSocket>, peer: &KernelUdp) {
    let ours = SocketAddr::from((Ipv4Addr::LOCALHOST, socket.bind_addr().port()));
    socket.send_to(b"before", peer.bind_addr()).await.unwrap();
    let mut buf = [0u8; 16];
    let (len, _) = peer.recv_from(&mut buf).await.unwrap();
    assert_eq!(&buf[..len], b"before");
    peer.send_to(b"back", ours).await.unwrap();
    let (len, _) = socket.recv_from(&mut buf).await.unwrap();
    assert_eq!(&buf[..len], b"back");
}

// After the revoke every send path fails at once, and nothing reaches
// `peer`; a datagram waiting for the socket is not received.
fn stopped(socket: &Arc<dyn DatagramSocket>, peer: &KernelUdp) {
    let to = peer.bind_addr();
    let bytes = [7u8; 8];
    let slices = [IoSlice::new(&bytes[..4]), IoSlice::new(&bytes[4..])];
    assert_revoked(
        "send_to",
        once(|cx| socket.send_to(&bytes, to).as_mut().poll(cx)),
    );
    assert_revoked(
        "poll_send_to",
        once(|cx| socket.poll_send_to(cx, &bytes, to)),
    );
    assert_revoked(
        "poll_send_to_vectored",
        once(|cx| socket.poll_send_to_vectored(cx, &slices, to)),
    );
    for fragmenting in [Fragmenting::Never, Fragmenting::Allowed] {
        assert_revoked(
            "poll_send_to_vectored_fragmenting",
            once(|cx| socket.poll_send_to_vectored_fragmenting(cx, &slices, to, fragmenting)),
        );
    }
    assert_revoked(
        "poll_send_run",
        once(|cx| socket.poll_send_run(cx, &bytes, 4, to)),
    );
    assert_revoked(
        "poll_send_many",
        once(|cx| socket.poll_send_many(cx, &bytes, &[(4, to), (4, to)])),
    );
    assert_revoked(
        "try_send_run",
        Poll::Ready(socket.try_send_run(&bytes, 4, to)),
    );
    assert_revoked(
        "try_send_many",
        Poll::Ready(socket.try_send_many(&bytes, &[(4, to), (4, to)])),
    );
    let mut buf = [0u8; 16];
    assert_eq!(
        peer.try_recv_from(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    let ours = SocketAddr::from((Ipv4Addr::LOCALHOST, socket.bind_addr().port()));
    assert!(matches!(
        once(|cx| peer.poll_send_to(cx, b"after", ours)),
        Poll::Ready(Ok(5))
    ));
    assert_revoked(
        "recv_from",
        once(|cx| socket.recv_from(&mut buf).as_mut().poll(cx)),
    );
    let (mut head, mut spill) = ([0u8; 4], [0u8; 16]);
    if let Some(polled) = once(|cx| socket.poll_recv_from_split(cx, &mut head, &mut spill)) {
        assert_revoked("poll_recv_from_split", polled);
    }
    if socket.recv_many_most() > 1 {
        let mut into: Vec<weaver_utp::Received> = (0..2)
            .map(|_| weaver_utp::Received {
                head: vec![0u8; 16].into(),
                len: 0,
                from: ours,
            })
            .collect();
        assert_revoked(
            "poll_recv_many",
            once(|cx| socket.poll_recv_many(cx, &mut into, &mut spill)),
        );
    }
}

#[tokio::test]
async fn a_utp_socket_a_leg_bound_stops_at_the_revoke() {
    let leg = leg();
    let bound = bound(&leg);
    let requested = bound.socket.local_addr().unwrap();
    let socket = utp_datagrams(bound, requested, 1 << 16).unwrap();
    socket.register_io().unwrap();
    let peer = crate::test_support::loopback_kernel_udp();
    works(&socket, &peer).await;
    leg.revoke();
    stopped(&socket, &peer);
}

#[tokio::test]
async fn a_plain_socket_a_leg_bound_stops_at_the_revoke() {
    let leg = leg();
    let socket = leg_datagrams(bound(&leg)).unwrap();
    let peer = crate::test_support::loopback_kernel_udp();
    works(&socket, &peer).await;
    leg.revoke();
    stopped(&socket, &peer);
}

// A receive waiting when the leg is revoked fails when it is next woken
// instead of taking the datagram that woke it.
#[tokio::test]
async fn a_receive_begun_before_the_revoke_fails_when_next_woken() {
    let leg = leg();
    let socket = leg_datagrams(bound(&leg)).unwrap();
    let peer = crate::test_support::loopback_kernel_udp();
    let mut buf = [0u8; 16];
    let mut receive = socket.recv_from(&mut buf);
    assert!(once(|cx| receive.as_mut().poll(cx)).is_pending());
    leg.revoke();
    let ours = SocketAddr::from((Ipv4Addr::LOCALHOST, socket.bind_addr().port()));
    peer.send_to(b"after", ours).await.unwrap();
    let error = receive.await.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
}

// Whether a waker was woken, and a wait for it.
#[derive(Default)]
struct Woken {
    woken: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

impl std::task::Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.woken.store(true, std::sync::atomic::Ordering::Release);
        // A permit is kept when no one waits yet.
        self.notify.notify_one();
    }
}

// Two receives waiting on one socket, each polled with a waker of its own,
// are both woken by the datagrams that arrive, and each takes one: the
// socket lets any number of tasks wait, as a tokio socket's own `recv_from`
// does.
async fn both_waiting_receives_are_woken(socket: Arc<dyn DatagramSocket>) {
    let peer = crate::test_support::loopback_kernel_udp();
    let ours = SocketAddr::from((Ipv4Addr::LOCALHOST, socket.bind_addr().port()));
    let (mut first_buf, mut second_buf) = ([0u8; 16], [0u8; 16]);
    let mut first = socket.recv_from(&mut first_buf);
    let mut second = socket.recv_from(&mut second_buf);
    let (first_woken, second_woken) = (Arc::new(Woken::default()), Arc::new(Woken::default()));
    let first_waker = std::task::Waker::from(Arc::clone(&first_woken));
    let second_waker = std::task::Waker::from(Arc::clone(&second_woken));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&first_waker))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&second_waker))
            .is_pending()
    );

    peer.send_to(b"one", ours).await.unwrap();
    peer.send_to(b"two", ours).await.unwrap();
    // Both wakers, the first one polled included, are woken.
    first_woken.notify.notified().await;
    second_woken.notify.notified().await;
    assert!(first_woken.woken.load(std::sync::atomic::Ordering::Acquire));
    assert!(
        second_woken
            .woken
            .load(std::sync::atomic::Ordering::Acquire)
    );

    let (first, second) = tokio::join!(first, second);
    let (first_len, _) = first.unwrap();
    let (second_len, _) = second.unwrap();
    let mut got = [&first_buf[..first_len], &second_buf[..second_len]];
    got.sort();
    assert_eq!(got, [&b"one"[..], &b"two"[..]]);
}

#[tokio::test]
async fn a_utp_socket_a_leg_bound_wakes_every_waiting_receive() {
    let leg = leg();
    let bound = bound(&leg);
    let requested = bound.socket.local_addr().unwrap();
    let socket = utp_datagrams(bound, requested, 1 << 16).unwrap();
    socket.register_io().unwrap();
    both_waiting_receives_are_woken(socket).await;
}

#[tokio::test]
async fn a_plain_socket_a_leg_bound_wakes_every_waiting_receive() {
    let leg = leg();
    both_waiting_receives_are_woken(leg_datagrams(bound(&leg)).unwrap()).await;
}
