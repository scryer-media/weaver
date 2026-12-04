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

fn leg() -> Revocable {
    Revocable::new(Arc::new(weaver_tunnel::test_support::loopback::egress(
        1,
        Duration::from_secs(30),
    )))
}

fn bound(leg: &Revocable) -> LocalUdp {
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
    let (len, _) = peer.socket().recv_from(&mut buf).await.unwrap();
    assert_eq!(&buf[..len], b"before");
    peer.socket().send_to(b"back", ours).await.unwrap();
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
    let mut buf = [0u8; 16];
    assert_eq!(
        peer.try_recv_from(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    let ours = SocketAddr::from((Ipv4Addr::LOCALHOST, socket.bind_addr().port()));
    peer.socket().try_send_to(b"after", ours).unwrap();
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

// A send waiting for room when the leg is revoked fails at its next poll
// instead of going out.
#[tokio::test]
async fn a_receive_begun_before_the_revoke_fails_at_its_next_poll() {
    let leg = leg();
    let socket = leg_datagrams(bound(&leg)).unwrap();
    let peer = crate::test_support::loopback_kernel_udp();
    let mut buf = [0u8; 16];
    let mut receive = socket.recv_from(&mut buf);
    assert!(once(|cx| receive.as_mut().poll(cx)).is_pending());
    leg.revoke();
    let ours = SocketAddr::from((Ipv4Addr::LOCALHOST, socket.bind_addr().port()));
    peer.socket().send_to(b"after", ours).await.unwrap();
    assert_revoked("recv_from", once(|cx| receive.as_mut().poll(cx)));
}
