// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Only the chosen leg may bind. Tunnel I/O futures keep their readiness
//! registration across polls, including cancellation of the caller's select.
use super::*;
use bytes::Bytes;
use std::task::Waker;
use weaver_i2p_router::{Outgoing, Received, SendError};
use weaver_tunnel::{endpoint::DatagramSocket, pipe::LocalUdp};

const BATCH: usize = 64;
// One extra byte makes truncation unambiguous on platforms that truncate.
type Buffer = [u8; 1501];

pub(super) fn unspecified(family: Family, port: u16) -> SocketAddr {
    match family {
        Family::V4 => SocketAddr::from(([0; 4], port)),
        Family::V6 => SocketAddr::from(([0; 16], port)),
    }
}

impl Sockets {
    pub(super) fn datagram_limit(
        &self,
        socket: &dyn DatagramSocket,
        family: Family,
        port: u16,
    ) -> Option<u16> {
        if socket.is_closed() {
            return None;
        }
        let mtu = socket.link_mtu()?;
        if self.socks_hops != 0 {
            // An outbound association has no local endpoint to advertise.
            // Its relay can use IPv6 even for an IPv4 peer. The carrier has
            // already deducted each SOCKS header from the link MTU.
            if port != 0 || socket.local_addr().is_some() {
                return None;
            }
            return payload(Family::V6, mtu);
        }
        let addr = socket.local_addr()?;
        if Family::of(&addr) != family || (port != 0 && addr.port() != port) {
            return None;
        }
        payload(family, mtu)
    }

    pub(super) fn bind_port(&self, caps: &FamilyCaps) -> u16 {
        caps.inbound
            .map(|(addr, _)| addr.port())
            .or_else(|| self.direct_port.as_ref()?.get().copied())
            .unwrap_or(0)
    }

    pub(super) async fn open_udp(&self, family: Family) -> MayOpen<dyn Datagrams> {
        self.check()?;
        let Some(caps) = self.caps.borrow().family(family).cloned() else {
            return Ok(None);
        };
        let Some(max) = caps.udp_payload_max else {
            return Ok(None);
        };
        let port = self.bind_port(&caps);
        let slot = 1 + usize::from(family == Family::V6);
        let local = unspecified(family, port);
        let (carrier, bound, charge) = if let Some(carrier) = self.leg.clone().datagrams() {
            let bind = async {
                let held = self.prepared.lock().expect("pending router datagrams")[slot - 1].take();
                if let Some(socket) = held {
                    return Ok(socket);
                }
                let charge = self.account.take_many(1 + self.socks_hops)?;
                let socket = if port == 0 {
                    carrier.bind(local).await.map_err(|_| RouteFault::Down)?
                } else {
                    self.leg
                        .clone()
                        .inbound()
                        .ok_or(RouteFault::Down)?
                        .bind_datagrams(port)
                        .await
                        .map_err(|_| RouteFault::Down)?
                };
                Ok::<_, RouteFault>(Charged { socket, charge })
            };
            let Charged { socket, charge } = tokio::select! {
                biased;
                _=self.leg.cancelled()=>return Err(RouteFault::Down),
                bound=bind=>bound?,
            };
            if self
                .datagram_limit(socket.as_ref(), family, port)
                .is_none_or(|n| n < max)
            {
                return Err(RouteFault::Unbound);
            }
            let bound = socket.local_addr().map(|addr| addr.port());
            (Carrier::Tunnel(socket), bound, charge)
        } else {
            // Only an explicitly configured host leg may return LocalUdp.
            // A failed tunnel bind never reaches this branch.
            if self.socks_hops != 0 {
                return Err(RouteFault::Down);
            }
            let charge = self.account.take()?;
            let LocalUdp { socket, gate } = self
                .leg
                .bind_local_udp(local)
                .ok_or(RouteFault::Down)?
                .map_err(|_| RouteFault::Egress)?;
            gate.check().map_err(|_| RouteFault::Down)?;
            let actual = socket.local_addr().map_err(|_| RouteFault::Egress)?;
            if Family::of(&actual) != family || (port != 0 && actual.port() != port) {
                return Err(RouteFault::Unbound);
            }
            let socket = tokio::net::UdpSocket::from_std(socket).map_err(|_| RouteFault::Egress)?;
            (Carrier::Local(socket, gate), Some(actual.port()), charge)
        };
        let open = Mutex::new(Some(State {
            family,
            relayed: self.socks_hops != 0,
            max: usize::from(max),
            carrier,
            terminal: None,
            recv: None,
            send: None,
            reader: None,
            writer: None,
            _charge: charge,
        }));
        let state = Arc::new(Binding(open, bound));
        self.register(slot, state.clone())?;
        self.routed(Box::new(Packets(state)) as Box<dyn Datagrams>)
            .map(Some)
    }
}

enum Carrier {
    Local(tokio::net::UdpSocket, weaver_tunnel::pipe::LegGate),
    Tunnel(Arc<dyn DatagramSocket>),
}

struct SendOne {
    to: SocketAddr,
    bytes: Bytes,
    future: BoxFuture<'static, io::Result<()>>,
}

struct State {
    family: Family,
    relayed: bool,
    max: usize,
    carrier: Carrier,
    terminal: Option<ErrorKind>,
    recv: Option<BoxFuture<'static, io::Result<(Buffer, usize, SocketAddr)>>>,
    send: Option<SendOne>,
    reader: Option<Waker>,
    writer: Option<Waker>,
    _charge: RouterSocket,
}

// The socket until it is closed, and the local port it was bound to.
struct Binding(Mutex<Option<State>>, Option<u16>);
struct Packets(Arc<Binding>);

impl Bound for Binding {
    fn port(&self) -> Option<u16> {
        self.1
    }
    fn close(&self) {
        let old = self.0.lock().expect("router binding").take();
        if let Some(state) = old {
            if let Some(w) = state.reader {
                w.wake()
            }
            if let Some(w) = state.writer {
                w.wake()
            }
        }
    }
}

impl State {
    // The prefix is already on the wire or in the caller's buffers. Report
    // it once, then fail either direction without touching the socket again.
    fn failed(&mut self, completed: usize, error: io::Error) -> Poll<io::Result<usize>> {
        self.terminal = Some(error.kind());
        self.send = None;
        self.recv = None;
        if let Some(waker) = self.reader.take() {
            waker.wake();
        }
        if let Some(waker) = self.writer.take() {
            waker.wake();
        }
        if completed == 0 {
            Poll::Ready(Err(error))
        } else {
            Poll::Ready(Ok(completed))
        }
    }

    fn check(&self) -> io::Result<()> {
        if let Some(kind) = self.terminal {
            return Err(kind.into());
        }
        if random_failed() {
            return Err(down());
        }
        match &self.carrier {
            Carrier::Local(_, gate) => gate.check(),
            Carrier::Tunnel(s) if s.is_closed() => Err(down()),
            Carrier::Tunnel(s)
                if self.relayed
                    && s.link_mtu()
                        .and_then(|mtu| payload(Family::V6, mtu))
                        .is_none_or(|n| usize::from(n) < self.max) =>
            {
                Err(down())
            }
            Carrier::Tunnel(_) => Ok(()),
        }
    }

    fn send_one(&mut self, cx: &mut Context<'_>, item: Outgoing<'_>) -> Poll<io::Result<()>> {
        self.check()?;
        let Outgoing { to, payload } = item;
        if !admitted(to, self.family) || payload.len() > self.max {
            self.send = None;
            return Poll::Ready(Ok(()));
        }
        match &self.carrier {
            Carrier::Local(s, _) => s.poll_send_to(cx, payload, to).map_ok(|_| ()),
            Carrier::Tunnel(s) => {
                if self
                    .send
                    .as_ref()
                    .is_none_or(|p| p.to != to || p.bytes.as_ref() != payload)
                {
                    let socket = s.clone();
                    let bytes = Bytes::copy_from_slice(payload);
                    let owned = bytes.clone();
                    self.send = Some(SendOne {
                        to,
                        bytes,
                        future: Box::pin(async move { socket.send_to(&owned, to).await }),
                    });
                }
                let poll = self
                    .send
                    .as_mut()
                    .expect("started")
                    .future
                    .as_mut()
                    .poll(cx);
                if poll.is_ready() {
                    self.send = None;
                }
                poll
            }
        }
    }

    fn receive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<(Buffer, usize, SocketAddr)>> {
        self.check()?;
        match &self.carrier {
            Carrier::Local(s, _) => {
                let mut bytes = [0; 1501];
                let mut buf = ReadBuf::new(&mut bytes);
                let from = std::task::ready!(s.poll_recv_from(cx, &mut buf))?;
                let len = buf.filled().len();
                Poll::Ready(Ok((bytes, len, from)))
            }
            Carrier::Tunnel(s) => {
                let pending = self.recv.get_or_insert_with(|| {
                    let socket = s.clone();
                    Box::pin(async move {
                        let mut buf = [0; 1501];
                        let (len, from) = socket.recv_from(&mut buf).await?;
                        Ok((buf, len, from))
                    })
                });
                let poll = pending.as_mut().poll(cx);
                if poll.is_ready() {
                    self.recv = None;
                }
                poll
            }
        }
    }
}

fn refused(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::HostUnreachable
            | ErrorKind::NetworkUnreachable
            | ErrorKind::InvalidInput
    )
}

// The syscall may return gaps after address checks and dropped truncations.
// Compact only those packets that follow a gap.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
fn collect(
    family: Family,
    max: usize,
    packets: &[Option<(usize, SocketAddr)>],
    into: &mut [&mut [u8]],
    received: &mut [Received],
) -> usize {
    let mut got = 0;
    for (index, packet) in packets.iter().enumerate() {
        let Some((len, from)) = *packet else { continue };
        if len > max || len > into[got].len() || !admitted(from, family) {
            continue;
        }
        if got != index {
            let (previous, current) = into.split_at_mut(index);
            previous[got][..len].copy_from_slice(&current[0][..len]);
        }
        received[got] = Received { len, from };
        got += 1;
    }
    got
}

#[cfg(any(target_os = "linux", target_os = "android"))]
impl State {
    fn local_send(
        &self,
        socket: &tokio::net::UdpSocket,
        cx: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<std::result::Result<usize, SendError>> {
        self.check()?;
        let allowed =
            |d: &&Outgoing<'_>| d.payload.len() <= self.max && admitted(d.to, self.family);
        let count = batch.iter().take(BATCH).take_while(allowed).count();
        if count == 0 {
            return Poll::Ready(Ok(1));
        }
        loop {
            std::task::ready!(socket.poll_send_ready(cx))?;
            self.check()?;
            match socket.try_io(tokio::io::Interest::WRITABLE, || {
                weaver_tunnel::udp_batch::send_datagrams(
                    socket,
                    batch[..count].iter().map(|d| (d.payload, d.to)),
                )
            }) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => continue,
                Err(error) if refused(&error) => return Poll::Ready(Ok(1)),
                // The first datagram was too large for its path.
                Err(error) if SendError::too_large(&error) => {
                    return Poll::Ready(Err(SendError::Oversize { sent: 0 }));
                }
                result => return Poll::Ready(result.map_err(SendError::Socket)),
            }
        }
    }

    fn local_recv(
        &self,
        socket: &tokio::net::UdpSocket,
        cx: &mut Context<'_>,
        into: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>> {
        let mut packets = [None; BATCH];
        let limit = into.len().min(received.len()).min(BATCH);
        let count = loop {
            self.check()?;
            std::task::ready!(socket.poll_recv_ready(cx))?;
            match socket.try_io(tokio::io::Interest::READABLE, || {
                weaver_tunnel::udp_batch::receive_datagrams(socket, into, &mut packets[..limit])
            }) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => continue,
                Err(error) if refused(&error) => break 0,
                result => break result?,
            }
        };
        let got = collect(self.family, self.max, &packets[..count], into, received);
        if got == 0 {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Ok(got))
        }
    }
}

impl Datagrams for Packets {
    fn poll_send(
        &self,
        cx: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<std::result::Result<usize, SendError>> {
        let mut held = self.0.0.lock().expect("router binding");
        let state = held.as_mut().ok_or_else(down)?;
        if batch.is_empty() {
            return Poll::Ready(Err(ErrorKind::InvalidInput.into()));
        }
        state.writer = None;
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Carrier::Local(socket, _) = &state.carrier {
            return match state.local_send(socket, cx, batch) {
                Poll::Ready(Err(SendError::Socket(error))) => {
                    state.failed(0, error).map_err(SendError::Socket)
                }
                Poll::Pending => {
                    state.writer = Some(cx.waker().clone());
                    Poll::Pending
                }
                result => result,
            };
        }
        let mut sent = 0;
        for item in batch.iter().take(BATCH) {
            match state.send_one(cx, *item) {
                Poll::Pending if sent == 0 => {
                    state.writer = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Pending => break,
                // One datagram too large for its path ends the call; the
                // socket stays.
                Poll::Ready(Err(e)) if SendError::too_large(&e) => {
                    return Poll::Ready(Err(SendError::Oversize { sent }));
                }
                Poll::Ready(Err(e)) if !refused(&e) => {
                    return state.failed(sent, e).map_err(SendError::Socket);
                }
                Poll::Ready(_) => sent += 1,
            }
        }
        if let Err(error) = state.check() {
            return state.failed(sent, error).map_err(SendError::Socket);
        }
        Poll::Ready(Ok(sent))
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        into: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>> {
        let mut held = self.0.0.lock().expect("router binding");
        let state = held.as_mut().ok_or_else(down)?;
        let count = into.len().min(received.len());
        if count == 0 {
            return Poll::Ready(Err(ErrorKind::InvalidInput.into()));
        }
        state.reader = None;
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Carrier::Local(socket, _) = &state.carrier {
            let result = state.local_recv(socket, cx, into, received);
            let got = match result {
                Poll::Ready(Ok(count)) => count,
                Poll::Ready(Err(error)) => return state.failed(0, error),
                Poll::Pending => {
                    state.reader = Some(cx.waker().clone());
                    0
                }
            };
            if let Err(error) = state.check() {
                return state.failed(got, error);
            }
            return result;
        }
        let mut got = 0;
        for _ in 0..BATCH {
            let (bytes, len, from) = match state.receive(cx) {
                Poll::Pending if got == 0 => {
                    state.reader = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Pending => break,
                Poll::Ready(Err(e)) if refused(&e) || e.kind() == ErrorKind::InvalidData => {
                    continue;
                }
                Poll::Ready(Err(e)) => return state.failed(got, e),
                Poll::Ready(Ok(packet)) => packet,
            };
            if len <= state.max && len <= into[got].len() && admitted(from, state.family) {
                into[got][..len].copy_from_slice(&bytes[..len]);
                received[got] = Received { len, from };
                got += 1;
                if got == count {
                    break;
                }
            }
        }
        if let Err(error) = state.check() {
            return state.failed(got, error);
        }
        if got == 0 {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Ok(got))
        }
    }
}

#[test]
fn batch_keeps_whole_admitted_datagrams_in_order() {
    let peer = SocketAddr::from(([8, 8, 8, 8], 3210));
    let lan = SocketAddr::from(([10, 0, 0, 1], 3210));
    let packets = [
        None,
        Some((3, lan)),
        Some((4, peer)),
        Some((2, peer)),
        Some((3, peer)),
    ];
    let mut bytes = [[1; 4], [2; 4], [3; 4], [4; 4], [5; 4]];
    let mut into = bytes.each_mut().map(|b| b.as_mut_slice());
    let mut received = [Received { len: 0, from: lan }; 5];
    assert_eq!(
        collect(Family::V4, 3, &packets, &mut into, &mut received),
        2
    );
    assert_eq!(&bytes[0][..2], &[4; 2]);
    assert_eq!(&bytes[1][..3], &[5; 3]);
    assert_eq!(received[0], Received { len: 2, from: peer });
    assert_eq!(received[1], Received { len: 3, from: peer });
}

#[cfg(all(test, any(target_os = "linux", target_os = "android")))]
#[tokio::test]
async fn local_batch_partial_send_delivery_drops_and_revocation() {
    use std::{future::poll_fn, time::Duration};
    use tokio::io::Interest;
    use weaver_tunnel::test_support::loopback;
    use weaver_tunnel::udp_batch::{receive_datagrams, send_datagrams};

    // Exercise the actual syscall boundary separately. A router must
    // reject loopback peers even on a route held to a loopback interface.
    let local = ([127, 0, 0, 1], 0);
    let sender = loopback::bind_udp(local).await.unwrap();
    let peer = loopback::bind_udp(local).await.unwrap();
    let from = sender.local_addr().unwrap();
    let to = peer.local_addr().unwrap();
    let too_big = vec![0; 65536];
    let payloads: [&[u8]; 4] = [b"one", b"truncated", &too_big, b"two"];
    // The third message exceeds IPv4's UDP limit. sendmmsg reports the
    // successful prefix, leaving the rejected datagram and suffix unsent.
    let sent = sender
        .async_io(Interest::WRITABLE, || {
            send_datagrams(&sender, payloads.iter().map(|&bytes| (bytes, to)))
        })
        .await
        .unwrap();
    assert_eq!(sent, 2);
    let remaining = &payloads[sent + 1..];
    let resumed = sender
        .async_io(Interest::WRITABLE, || {
            send_datagrams(&sender, remaining.iter().map(|&bytes| (bytes, to)))
        })
        .await
        .unwrap();
    assert_eq!(resumed, 1);
    let mut bytes = [[0; 3]; 3];
    let mut into = bytes.each_mut().map(|buf| buf.as_mut_slice());
    let mut packets = [None; 3];
    let mut got = 0;
    while got < packets.len() {
        got += peer
            .async_io(Interest::READABLE, || {
                receive_datagrams(&peer, &mut into[got..], &mut packets[got..])
            })
            .await
            .unwrap();
    }
    assert_eq!(packets, [Some((3, from)), None, Some((3, from))]);
    assert_eq!(&bytes[0], b"one");
    assert_eq!(&bytes[2], b"two");

    let sockets = Sockets::new(
        Arc::new(loopback::egress(1, Duration::from_secs(1))),
        RouteKey([1; 32]),
        Generation(1),
        Some(FamilyCaps {
            udp_payload_max: Some(1280),
            inbound: None,
        }),
        None,
    );
    let udp = sockets.udp(Family::V4).await.unwrap().unwrap().value;
    let denied = [Outgoing {
        to,
        payload: b"denied",
    }; 2];
    assert_eq!(poll_fn(|cx| udp.poll_send(cx, &denied)).await.unwrap(), 1);
    // A subsequent marker would be behind any incorrectly admitted send.
    sender.send_to(b"marker", to).await.unwrap();
    let mut buf = [0; 16];
    let (len, source) = peer.recv_from(&mut buf).await.unwrap();
    assert_eq!(source, from);
    assert_eq!(&buf[..len], b"marker");
    let mut received = [Received { len: 0, from }; 1];
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert!(
        udp.poll_recv(&mut cx, &mut [&mut buf], &mut received)
            .is_pending()
    );
    sockets.revoke();
    assert_eq!(sockets.account.held(), 0);
    assert!(matches!(
        udp.poll_send(&mut cx, &denied),
        Poll::Ready(Err(_))
    ));
    assert!(matches!(
        udp.poll_recv(&mut cx, &mut [&mut buf], &mut received),
        Poll::Ready(Err(_))
    ));
}
