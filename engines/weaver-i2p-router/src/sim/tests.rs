// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    sync::atomic::{AtomicBool, Ordering},
    task::Wake,
    time::UNIX_EPOCH,
};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::AddressSource;

#[derive(Default)]
struct Signal(AtomicBool);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Signal {
    fn take(&self) -> bool {
        self.0.swap(false, Ordering::Relaxed)
    }
}

fn caps(addr: SocketAddr) -> FamilyCaps {
    FamilyCaps {
        udp_payload_max: Some(1280),
        inbound: Some((addr, AddressSource::Configured)),
        ..Default::default()
    }
}

fn setup() -> (Simulation, SimNet, SimNet) {
    let sim = Simulation::new(UNIX_EPOCH);
    let node = |id| {
        let addr = SocketAddr::from(([192, 0, 2, id], 1234));
        sim.router(addr, RouteKey([id; 32]), caps(addr))
    };
    let a = node(1);
    let b = node(2);
    (sim, a, b)
}

#[test]
fn routers_share_time_but_replay_their_own_randomness() {
    let sim = Simulation::new(UNIX_EPOCH);
    let mut a = sim.env(0);
    let mut b = sim.env(1);
    let start = a.now();
    let lifetime = Duration::from_secs(600);
    sim.advance(lifetime);
    assert_eq!(a.now() - start, lifetime);
    assert_eq!(a.now(), b.now());
    assert_eq!(b.wall(), UNIX_EPOCH + lifetime);

    let draw = |env: &mut SimEnv| {
        let mut bytes = [0; 17];
        env.fill(&mut bytes);
        bytes
    };
    let first = draw(&mut a);
    assert_ne!(first, draw(&mut b));
    assert_ne!(first, draw(&mut a));
    assert_eq!(first, draw(&mut sim.env(0)));
}

#[tokio::test]
async fn accept_survives_cancellation_and_streams_outlive_the_listener() {
    let (_, a, b) = setup();
    let listener = b.listen().await.unwrap().unwrap().value;
    let mut accept = listener.accept();
    assert!(
        accept
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    let mut client = a.connect(b.addr).await.unwrap().value;
    drop(accept);
    drop(b.listen());
    assert!(matches!(b.listen().await, Err(e) if e.kind() == ErrorKind::AddrInUse));
    let (mut server, addr) = listener.accept().await.unwrap();
    assert_eq!(addr, a.addr);
    drop(listener);
    assert!(a.connect(b.addr).await.is_err());
    client.write_all(b"request").await.unwrap();
    client.shutdown().await.unwrap();
    let mut request = Vec::new();
    server.read_to_end(&mut request).await.unwrap();
    assert_eq!(request, b"request");
    server.write_all(b"reply").await.unwrap();
    let mut reply = [0; 5];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, b"reply");
}

#[tokio::test]
async fn a_route_change_wakes_both_directions_and_invalidates_open_work() {
    let (_, a, b) = setup();
    let listener = b.listen().await.unwrap().unwrap().value;
    let mut client = a.connect(b.addr).await.unwrap().value;
    let (mut server, _) = listener.accept().await.unwrap();
    client.write_all(&[0; tcp::CAPACITY]).await.unwrap();
    let (mut rx, mut tx) = tokio::io::split(client);
    let reader = Arc::new(Signal::default());
    let writer = Arc::new(Signal::default());
    let mut read = Box::pin(rx.read_u8());
    let mut write = Box::pin(tx.write_u8(1));
    assert!(
        read.as_mut()
            .poll(&mut Context::from_waker(&reader.clone().into()))
            .is_pending()
    );
    assert!(
        write
            .as_mut()
            .poll(&mut Context::from_waker(&writer.clone().into()))
            .is_pending()
    );

    let mut changes = b.capabilities();
    let pending = b.connect(a.addr);
    b.change(Some((RouteKey([2; 32]), caps(b.addr))));
    assert!(!changes.has_changed().unwrap());
    assert!(!reader.take() && !writer.take());
    b.change(None);
    assert!(reader.take() && writer.take());
    assert!(read.await.is_err() && write.await.is_err());
    assert!(server.read_u8().await.is_err());
    assert!(server.write_u8(1).await.is_err());
    assert!(listener.accept().await.is_err());
    assert!(b.listen().await.is_err() && b.udp(Family::V4).await.is_err());
    assert!(b.connect(a.addr).await.is_err());
    assert_eq!(changes.borrow_and_update().route, None);
    b.change(Some((RouteKey([3; 32]), caps(b.addr))));
    assert!(matches!(pending.await, Err(e) if e.kind() == ErrorKind::ConnectionAborted));
    let replacement = b.listen().await.unwrap().unwrap();
    assert_eq!(replacement.generation, Generation(3));
    assert_eq!(
        changes.borrow_and_update().generation,
        replacement.generation
    );
    drop(listener);
    assert!(a.connect(b.addr).await.is_ok());
}

fn send(socket: &dyn Datagrams, to: SocketAddr, payload: &[u8]) {
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        socket.poll_send(&mut cx, &[Outgoing { to, payload }]),
        Poll::Ready(Ok(1))
    ));
}

#[tokio::test]
async fn outbound_only_udp_allows_replies_on_the_same_socket() {
    let (_, a, b) = setup();
    let mut route = caps(a.addr);
    route.inbound = None;
    a.change(Some((RouteKey([1; 32]), route)));
    let socket = a.udp(Family::V4).await.unwrap().unwrap().value;
    let peer = b.udp(Family::V4).await.unwrap().unwrap().value;
    let receive = |socket: &dyn Datagrams| {
        let mut cx = Context::from_waker(Waker::noop());
        let mut data = [0; 1];
        let mut received = [Received {
            len: 0,
            from: a.addr,
        }];
        socket
            .poll_recv(&mut cx, &mut [&mut data], &mut received)
            .map(|result| {
                assert_eq!(result.unwrap(), 1);
                assert_eq!(received[0].from, b.addr);
                data[0]
            })
    };
    send(&*peer, a.addr, b"x");
    assert!(receive(&*socket).is_pending());
    send(&*socket, b.addr, b"?");
    send(&*peer, a.addr, b"!");
    assert_eq!(receive(&*socket), Poll::Ready(b'!'));
    drop(socket);
    let reopened = a.udp(Family::V4).await.unwrap().unwrap().value;
    send(&*peer, a.addr, b"x");
    assert!(receive(&*reopened).is_pending());
}

#[tokio::test]
async fn chosen_datagrams_and_stream_writes_arrive_twice() {
    let (_, a, b) = setup();
    let src = a.udp(Family::V4).await.unwrap().unwrap().value;
    let dst = b.udp(Family::V4).await.unwrap().unwrap().value;
    let mut cx = Context::from_waker(Waker::noop());
    a.duplicate_datagrams(1);
    send(&*src, b.addr, b"once");
    send(&*src, b.addr, b"next");
    let mut bufs = [[0; 4]; 4];
    let mut received = [Received {
        len: 0,
        from: a.addr,
    }; 4];
    let [w, x, y, z] = &mut bufs;
    let got = dst.poll_recv(&mut cx, &mut [w, x, y, z], &mut received);
    assert!(matches!(got, Poll::Ready(Ok(3))));
    assert_eq!(&bufs[..3], [*b"once", *b"once", *b"next"]);

    let listener = b.listen().await.unwrap().unwrap().value;
    let mut client = a.connect(b.addr).await.unwrap().value;
    let (mut server, _) = listener.accept().await.unwrap();
    a.duplicate_writes(1);
    client.write_all(b"frame").await.unwrap();
    client.write_all(b"tail").await.unwrap();
    client.shutdown().await.unwrap();
    let mut read = Vec::new();
    server.read_to_end(&mut read).await.unwrap();
    assert_eq!(read, b"frameframetail");
}

#[tokio::test]
async fn udp_loss_delay_reordering_and_atomic_receive() {
    let (sim, a, b) = setup();
    let src = a.udp(Family::V4).await.unwrap().unwrap().value;
    let dst = b.udp(Family::V4).await.unwrap().unwrap().value;
    let signal = Arc::new(Signal::default());
    let waker = Waker::from(signal.clone());
    let mut cx = Context::from_waker(&waker);
    let mut data = [0; 4];
    let mut received = [Received {
        len: 0,
        from: b.addr,
    }];
    assert!(
        dst.poll_recv(&mut cx, &mut [&mut data], &mut received)
            .is_pending()
    );
    a.next_packet(None);
    send(&*src, b.addr, b"lost");
    a.next_packet(Some(Duration::from_secs(2)));
    send(&*src, b.addr, b"slow");
    assert!(!signal.take());

    let packet = |payload| Outgoing {
        to: b.addr,
        payload,
    };
    let batch = [packet(b"oversized"), packet(b"fast"), packet(b"next")];
    assert!(matches!(src.poll_send(&mut cx, &batch), Poll::Ready(Ok(3))));
    assert!(signal.take());
    for expected in [b"fast", b"next"] {
        assert!(matches!(
            dst.poll_recv(&mut cx, &mut [&mut data, &mut [0; 4]], &mut received),
            Poll::Ready(Ok(1))
        ));
        assert_eq!(
            received[0],
            Received {
                len: 4,
                from: a.addr
            }
        );
        assert_eq!(&data, expected);
    }
    assert!(
        dst.poll_recv(&mut cx, &mut [&mut data], &mut received)
            .is_pending()
    );
    sim.advance(Duration::from_secs(1));
    assert!(!signal.take());
    sim.advance(Duration::from_secs(1));
    assert!(signal.take());
    assert!(matches!(
        dst.poll_recv(&mut cx, &mut [&mut data], &mut received),
        Poll::Ready(Ok(1))
    ));
    assert_eq!(&data, b"slow");
}

#[tokio::test]
async fn route_loss_wakes_pending_sockets_and_discards_queued_work() {
    let (sim, a, b) = setup();
    let src = a.udp(Family::V4).await.unwrap().unwrap().value;
    let dst = b.udp(Family::V4).await.unwrap().unwrap().value;
    let incoming = a.listen().await.unwrap().unwrap().value;
    let peer = b.listen().await.unwrap().unwrap().value;
    let _dial = a.connect(b.addr).await.unwrap();
    a.next_packet(Some(Duration::from_secs(1)));
    send(&*src, b.addr, b"old");
    let udp = Arc::new(Signal::default());
    let tcp = Arc::new(Signal::default());
    let udp_waker = Waker::from(udp.clone());
    let mut cx = Context::from_waker(&udp_waker);
    let mut accept = incoming.accept();
    let mut received = [Received {
        len: 0,
        from: a.addr,
    }];
    assert!(
        accept
            .as_mut()
            .poll(&mut Context::from_waker(&tcp.clone().into()))
            .is_pending()
    );
    assert!(
        src.poll_recv(&mut cx, &mut [&mut [0; 4]], &mut received)
            .is_pending()
    );
    a.change(None);
    assert!(udp.take() && tcp.take());
    assert!(accept.await.is_err());
    assert!(matches!(
        src.poll_recv(&mut cx, &mut [&mut [0; 4]], &mut received),
        Poll::Ready(Err(_))
    ));
    a.change(Some((RouteKey([4; 32]), caps(a.addr))));
    sim.advance(Duration::from_secs(1));
    assert!(peer.accept().as_mut().poll(&mut cx).is_pending());
    assert!(
        dst.poll_recv(&mut cx, &mut [&mut [0; 4]], &mut received)
            .is_pending()
    );
}

#[tokio::test]
async fn socket_and_queue_limits_do_not_affect_an_existing_binding() {
    let (sim, a, b) = setup();
    let addr = "[2001:db8::1]:1234".parse().unwrap();
    let only_tcp = sim.router(
        addr,
        RouteKey([3; 32]),
        FamilyCaps {
            udp_payload_max: None,
            inbound: None,
            ..Default::default()
        },
    );
    assert!(only_tcp.listen().await.unwrap().is_none());
    assert!(only_tcp.udp(Family::V6).await.unwrap().is_none());
    assert!(a.udp(Family::V6).await.unwrap().is_none());
    let listener = b.listen().await.unwrap().unwrap().value;
    for _ in 0..BACKLOG {
        a.connect(b.addr).await.unwrap();
    }
    assert!(a.connect(b.addr).await.is_err());
    listener.accept().await.unwrap();
    assert!(a.connect(b.addr).await.is_ok());

    let src = a.udp(Family::V4).await.unwrap().unwrap().value;
    let dst = b.udp(Family::V4).await.unwrap().unwrap().value;
    assert!(b.udp(Family::V4).await.is_err());
    drop(b.udp(Family::V4));
    send(&*src, b.addr, &[0; 1281]);
    for _ in 0..=INBOX {
        send(&*src, b.addr, b"x");
    }
    let mut data = [[0; 1281]; INBOX + 1];
    let mut slots = data.iter_mut().map(|b| &mut b[..]).collect::<Vec<_>>();
    let mut received = [Received {
        len: 0,
        from: b.addr,
    }; INBOX + 1];
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        dst.poll_recv(&mut cx, &mut slots, &mut received),
        Poll::Ready(Ok(INBOX))
    ));
    assert!(received[..INBOX].iter().all(|packet| packet.len == 1));
}
