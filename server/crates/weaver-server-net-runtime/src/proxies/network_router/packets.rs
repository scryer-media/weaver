// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Only the chosen leg may bind. Tunnel I/O futures keep their readiness
//! registration across polls, including cancellation of the caller's select.
use super::*;
use bytes::Bytes;
use std::task::Waker;
use weaver_i2p_router::{Outgoing, Received};
use weaver_tunnel::{endpoint::DatagramSocket, pipe::LocalUdp};

const BATCH: usize = 64;
// One extra byte makes truncation unambiguous on platforms that truncate.
type Buffer = [u8; 1501];

impl Sockets {
    pub(super) async fn open_udp(&self, family: Family) -> MayOpen<dyn Datagrams> {
        self.check()?;
        let Some(caps) = self.caps.borrow().family(family).cloned() else {
            return Ok(None);
        };
        let Some(max) = caps.udp_payload_max else {
            return Ok(None);
        };
        let port = caps.inbound.map_or(0, |(addr, _)| addr.port());
        let (slot, local) = match family {
            Family::V4 => (1, SocketAddr::from(([0; 4], port))),
            Family::V6 => (2, SocketAddr::from(([0; 16], port))),
        };
        let carrier = if let Some(carrier) = self.leg.clone().datagrams() {
            let bind = async {
                let held = self.prepared.lock().expect("pending router datagrams")[slot - 1].take();
                if let Some(socket) = held {
                    return Ok(socket);
                }
                if port == 0 {
                    carrier.bind(local).await.map_err(|_| down())
                } else {
                    self.leg
                        .clone()
                        .inbound()
                        .ok_or_else(down)?
                        .bind_datagrams(port)
                        .await
                        .map_err(|_| down())
                }
            };
            let socket = tokio::select! {
                biased;
                _=self.leg.cancelled()=>return Err(down()),
                bound=bind=>bound?,
            };
            if socket.is_closed()
                || socket
                    .link_mtu()
                    .and_then(|mtu| payload(family, mtu))
                    .is_none_or(|n| n < max)
                || socket.local_addr().is_none_or(|addr| {
                    Family::of(&addr) != family || (port != 0 && addr.port() != port)
                })
            {
                return Err(ErrorKind::AddrNotAvailable.into());
            }
            Carrier::Tunnel(socket)
        } else {
            // Only an explicitly configured host leg may return LocalUdp.
            // A failed tunnel bind never reaches this branch.
            let LocalUdp { socket, gate } = self.leg.bind_local_udp(local).ok_or_else(down)??;
            gate.check()?;
            let actual = socket.local_addr()?;
            if Family::of(&actual) != family || (port != 0 && actual.port() != port) {
                return Err(ErrorKind::AddrNotAvailable.into());
            }
            Carrier::Local(tokio::net::UdpSocket::from_std(socket)?, gate)
        };
        let state = Arc::new(Binding(Mutex::new(Some(State {
            family,
            max: usize::from(max),
            carrier,
            recv: None,
            send: None,
            reader: None,
            writer: None,
        }))));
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
    max: usize,
    carrier: Carrier,
    recv: Option<BoxFuture<'static, io::Result<(Buffer, usize, SocketAddr)>>>,
    send: Option<SendOne>,
    reader: Option<Waker>,
    writer: Option<Waker>,
}

struct Binding(Mutex<Option<State>>);
struct Packets(Arc<Binding>);

impl Bound for Binding {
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
    fn check(&self) -> io::Result<()> {
        match &self.carrier {
            Carrier::Local(_, gate) => gate.check(),
            Carrier::Tunnel(s) if s.is_closed() => Err(down()),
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

impl Datagrams for Packets {
    fn poll_send(&self, cx: &mut Context<'_>, batch: &[Outgoing<'_>]) -> Poll<io::Result<usize>> {
        let mut held = self.0.0.lock().expect("router binding");
        let state = held.as_mut().ok_or_else(down)?;
        if batch.is_empty() {
            return Poll::Ready(Err(ErrorKind::InvalidInput.into()));
        }
        state.writer = None;
        let mut sent = 0;
        for item in batch.iter().take(BATCH) {
            match state.send_one(cx, *item) {
                Poll::Pending if sent == 0 => {
                    state.writer = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Pending => break,
                Poll::Ready(Err(e)) if !refused(&e) => return Poll::Ready(Err(e)),
                Poll::Ready(_) => sent += 1,
            }
        }
        state.check()?;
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
        let mut got = 0;
        for _ in 0..BATCH {
            let (bytes, len, from) = match state.receive(cx) {
                Poll::Pending if got == 0 => {
                    state.reader = Some(cx.waker().clone());
                    return Poll::Pending;
                }
                Poll::Pending => break,
                Poll::Ready(Err(e)) if refused(&e) => continue,
                Poll::Ready(result) => result?,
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
        state.check()?;
        if got == 0 {
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(Ok(got))
        }
    }
}
