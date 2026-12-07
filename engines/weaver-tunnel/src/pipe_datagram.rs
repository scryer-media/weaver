// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A WireGuard session as the carrier of another WireGuard tunnel.
//
// The tunnel stacked on top sends its encrypted packets through a UDP socket
// inside the session beneath it. Each such socket holds the session's
// activity guard and budget permit until it is seen closed or is dropped, so
// the session beneath is never retired as idle while a tunnel still rides on
// it, and is free to retire once the socket it carried has stopped.
use std::{
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
};

use tokio::sync::OwnedRwLockReadGuard;

use super::{
    DialError, Dialer, Resolution, SessionHop, SessionSockets, SocketClass, SocketPermit,
    datagram_bytes,
};
use crate::{
    TunnelError,
    endpoint::{DatagramSocket, DatagramTransport},
};

// The class names whose bytes each socket holds: a torrent session's
// datagram sockets are the torrents', the socket a tunnel stacked on this one
// rides is the reserve's.
pub(super) struct SessionDatagrams(Arc<SessionHop>, SocketClass);

impl SessionDatagrams {
    pub(super) fn new(session: Arc<SessionHop>, class: SocketClass) -> Self {
        Self(session, class)
    }
}

pub(super) fn tunnel_error(error: DialError) -> TunnelError {
    match error {
        DialError::Fatal(error) => error,
        error => TunnelError::Engine(error.to_string()),
    }
}

// `bytes` of `class` in `sockets`, or the tunnel at capacity with the slot
// that rings when bytes come back.
pub(super) fn take_bytes(
    sockets: &SessionSockets,
    class: SocketClass,
    bytes: u64,
) -> Result<Option<SocketPermit>, TunnelError> {
    sockets
        .take(class, bytes)
        .map_err(|refused| TunnelError::AtCapacity {
            open: refused.open,
            freed: refused.freed,
        })
}

#[async_trait::async_trait]
impl DatagramTransport for SessionDatagrams {
    async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, TunnelError> {
        match self.0.resolve(host).await.map_err(tunnel_error)? {
            Resolution::Addresses(addresses) => Ok(addresses),
            Resolution::Unresolved => Err(TunnelError::Engine(format!(
                "proxy {} cannot resolve names",
                self.0.id
            ))),
        }
    }

    async fn bind(&self, peer: SocketAddr) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        self.bind_on(0, Some(peer)).await
    }
}

impl SessionDatagrams {
    // A socket on `port` inside the session's tunnel; 0 takes a free port.
    // `peer` is the one it is bound to reach, when it is bound for one. A
    // port another socket of the tunnel holds is refused.
    pub(super) async fn bind_on(
        &self,
        port: u16,
        peer: Option<SocketAddr>,
    ) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        let session = &self.0;
        let Some(provider) = session.resolver.as_ref() else {
            return Err(TunnelError::Engine(format!(
                "proxy {} cannot carry datagrams",
                session.id
            )));
        };
        let (provider, activity, capacity, sockets) = match super::identity::claim(session).await {
            Some(lent) => (lent.resolver, lent.activity, None, lent.sockets),
            None => (
                provider.clone(),
                session.activity.clone().read_owned().await,
                session.capacity.acquire().map_err(tunnel_error)?,
                session.sockets.clone(),
            ),
        };
        // Every datagram socket the tunnel hands out is sized as a carrier,
        // and is freed the moment it is dropped.
        let mtu = sockets.budget().map_or(0, |budget| budget.mtu);
        // Kept connections are closed to make room first.
        let share = sockets
            .take(self.1, datagram_bytes(mtu))
            .map_err(|refused| TunnelError::AtCapacity {
                open: refused.open,
                freed: refused.freed,
            })?;
        match provider.0.bind_datagrams(port).await {
            Ok(socket) => {
                if let Some(peer) = peer {
                    crate::resolution::record::bound(peer, true);
                }
                Ok(Arc::new(HeldSocket::new(
                    socket,
                    Holdings {
                        _activity: activity,
                        _capacity: capacity,
                        _share: share,
                    },
                )))
            }
            // A tunnel that could not come up to carry datagrams is the
            // hop's fault, as one that could not come up to dial is.
            Err(error) => {
                session.failure.blame(&error, session.timeout);
                drop(share);
                drop(capacity);
                drop(activity);
                session.retire_idle().await;
                Err(error)
            }
        }
    }
}

// What a socket inside the session beneath holds of that session: its
// activity, its budget permit and the socket's bytes.
struct Holdings {
    _activity: OwnedRwLockReadGuard<()>,
    _capacity: Option<Arc<super::SessionPermit>>,
    _share: Option<SocketPermit>,
}

// A socket inside the session beneath, holding that session open. The tunnel
// riding on it keeps it until its next use, so the holdings are given back as
// soon as the socket is seen closed: by a waiter on `closed`, or by a send or
// receive that fails on it. Dropping it gives back what is still held, and
// the socket beneath with its port.
struct HeldSocket {
    socket: Arc<dyn DatagramSocket>,
    holdings: Mutex<Option<Holdings>>,
}

impl HeldSocket {
    fn new(socket: Arc<dyn DatagramSocket>, holdings: Holdings) -> Self {
        Self {
            socket,
            holdings: Mutex::new(Some(holdings)),
        }
    }

    // Gives back what the socket holds of the session beneath. Once only.
    fn release(&self) {
        let given = self.holdings.lock().expect("held socket").take();
        drop(given);
    }

    // `result`, after giving the holdings back when it failed on a socket
    // that has stopped.
    fn released_if_closed<T>(&self, result: std::io::Result<T>) -> std::io::Result<T> {
        if result.is_err() && self.socket.is_closed() {
            self.release();
        }
        result
    }
}

#[async_trait::async_trait]
impl DatagramSocket for HeldSocket {
    async fn send_to(&self, data: &[u8], target: SocketAddr) -> std::io::Result<()> {
        let sent = self.socket.send_to(data, target).await;
        self.released_if_closed(sent)
    }
    // A batch goes to the socket beneath whole, so a socket that sends
    // several datagrams for less than several single sends still does.
    async fn send_batch_to(
        &self,
        datagrams: &[&[u8]],
        target: SocketAddr,
    ) -> std::io::Result<usize> {
        let sent = self.socket.send_batch_to(datagrams, target).await;
        self.released_if_closed(sent)
    }
    // A datagram too large for `buffer` is dropped and the next one is
    // received, rather than failing the receive, which a caller would take
    // for the socket failing. The tunnel has already taken that datagram off
    // the socket's queue when it says it did not fit, so each one is
    // skipped once.
    async fn recv_from(&self, buffer: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        loop {
            match self.socket.recv_from(buffer).await {
                Err(error)
                    if error.kind() == std::io::ErrorKind::InvalidData
                        && !self.socket.is_closed() =>
                {
                    tracing::trace!(%error, "dropped a datagram larger than the receive buffer");
                }
                received => return self.released_if_closed(received),
            }
        }
    }
    fn local_addr(&self) -> Option<SocketAddr> {
        self.socket.local_addr()
    }
    fn link_mtu(&self) -> Option<u16> {
        self.socket.link_mtu()
    }
    fn is_closed(&self) -> bool {
        self.socket.is_closed()
    }
    async fn closed(&self) {
        self.socket.closed().await;
        self.release();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    // A socket that records each call it is handed.
    #[derive(Default)]
    struct Recording {
        singles: Mutex<Vec<Vec<u8>>>,
        batches: Mutex<Vec<(Vec<Vec<u8>>, SocketAddr)>>,
    }

    #[async_trait::async_trait]
    impl DatagramSocket for Recording {
        async fn send_to(&self, data: &[u8], _target: SocketAddr) -> std::io::Result<()> {
            self.singles.lock().unwrap().push(data.to_vec());
            Ok(())
        }
        async fn send_batch_to(
            &self,
            datagrams: &[&[u8]],
            target: SocketAddr,
        ) -> std::io::Result<usize> {
            let batch = datagrams.iter().map(|datagram| datagram.to_vec()).collect();
            self.batches.lock().unwrap().push((batch, target));
            Ok(datagrams.len())
        }
        async fn recv_from(&self, _buffer: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            std::future::pending().await
        }
        fn local_addr(&self) -> Option<SocketAddr> {
            None
        }
        fn link_mtu(&self) -> Option<u16> {
            None
        }
        fn is_closed(&self) -> bool {
            false
        }
        async fn closed(&self) {
            std::future::pending().await
        }
    }

    // A socket beneath that answers each receive with the next reply.
    struct Replying {
        replies: Mutex<std::collections::VecDeque<std::io::Result<Vec<u8>>>>,
        closed: bool,
    }

    const SENDER: SocketAddr =
        SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 2)), 6881);

    #[async_trait::async_trait]
    impl DatagramSocket for Replying {
        async fn send_to(&self, _data: &[u8], _target: SocketAddr) -> std::io::Result<()> {
            Ok(())
        }
        async fn recv_from(&self, buffer: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            let reply = self.replies.lock().unwrap().pop_front();
            match reply {
                Some(Ok(packet)) => {
                    buffer[..packet.len()].copy_from_slice(&packet);
                    Ok((packet.len(), SENDER))
                }
                Some(Err(error)) => Err(error),
                None => std::future::pending().await,
            }
        }
        fn local_addr(&self) -> Option<SocketAddr> {
            None
        }
        fn link_mtu(&self) -> Option<u16> {
            None
        }
        fn is_closed(&self) -> bool {
            self.closed
        }
        async fn closed(&self) {
            std::future::pending().await
        }
    }

    async fn holdings() -> Holdings {
        Holdings {
            _activity: Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            _capacity: None,
            _share: None,
        }
    }

    async fn held(inner: Replying) -> HeldSocket {
        HeldSocket::new(Arc::new(inner), holdings().await)
    }

    fn too_large() -> std::io::Error {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "the datagram did not fit in the supplied buffer",
        )
    }

    // A datagram the tunnel could not fit in the buffer is dropped, and the
    // receive returns the next one.
    #[tokio::test]
    async fn a_datagram_too_large_for_the_buffer_is_dropped_and_the_next_received() {
        let held = held(Replying {
            replies: Mutex::new([Err(too_large()), Ok(b"next".to_vec())].into()),
            closed: false,
        })
        .await;
        let mut buffer = [0; 16];
        let (len, from) = held.recv_from(&mut buffer).await.unwrap();
        assert_eq!((&buffer[..len], from), (&b"next"[..], SENDER));
    }

    // On a socket that has stopped, the error is passed on as it is.
    #[tokio::test]
    async fn the_same_error_from_a_stopped_socket_is_passed_on() {
        let held = held(Replying {
            replies: Mutex::new([Err(too_large()), Ok(b"next".to_vec())].into()),
            closed: true,
        })
        .await;
        let mut buffer = [0; 16];
        let error = held.recv_from(&mut buffer).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    // A batch sent through a held socket reaches the socket beneath as one
    // batch, in order, to the same target, and not as single sends.
    #[tokio::test]
    async fn a_held_socket_hands_a_batch_down_whole() {
        let inner = Arc::new(Recording::default());
        let held = HeldSocket::new(inner.clone(), holdings().await);
        let target: SocketAddr = "10.0.0.2:51820".parse().unwrap();
        let datagrams: [&[u8]; 3] = [b"one", b"two", b"three"];

        assert_eq!(held.send_batch_to(&datagrams, target).await.unwrap(), 3);

        let batches = inner.batches.lock().unwrap();
        assert_eq!(
            *batches,
            [(
                vec![b"one".to_vec(), b"two".to_vec(), b"three".to_vec()],
                target
            )]
        );
        assert!(inner.singles.lock().unwrap().is_empty());
    }

    // A socket beneath that stops when told to: then its sends and receives
    // fail.
    struct Closing(tokio::sync::watch::Sender<bool>);

    fn stopped() -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::NotConnected, "the tunnel stopped")
    }

    #[async_trait::async_trait]
    impl DatagramSocket for Closing {
        async fn send_to(&self, _data: &[u8], _target: SocketAddr) -> std::io::Result<()> {
            if self.is_closed() {
                return Err(stopped());
            }
            Ok(())
        }
        async fn recv_from(&self, _buffer: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            self.closed().await;
            Err(stopped())
        }
        fn local_addr(&self) -> Option<SocketAddr> {
            None
        }
        fn link_mtu(&self) -> Option<u16> {
            None
        }
        fn is_closed(&self) -> bool {
            *self.0.borrow()
        }
        async fn closed(&self) {
            let mut closed = self.0.subscribe();
            let _ = closed.wait_for(|closed| *closed).await;
        }
    }

    // The session beneath, as a held socket over `inner` holds it: its
    // activity, its budget and its socket bytes.
    struct Beneath {
        activity: Arc<tokio::sync::RwLock<()>>,
        budget: Arc<tokio::sync::Semaphore>,
        sockets: SessionSockets,
    }

    impl Beneath {
        fn new() -> Self {
            Self {
                activity: Arc::new(tokio::sync::RwLock::new(())),
                budget: Arc::new(tokio::sync::Semaphore::new(1)),
                // Room for the one datagram socket a test holds.
                sockets: super::super::reserve_of(
                    datagram_bytes(1420).div_ceil(super::super::dns_stream_bytes()),
                ),
            }
        }

        async fn hold(&self, inner: Arc<Closing>) -> HeldSocket {
            let share = self
                .sockets
                .take(SocketClass::Reserve, datagram_bytes(1420))
                .unwrap();
            assert!(share.is_some());
            let held = HeldSocket::new(
                inner,
                Holdings {
                    _activity: self.activity.clone().read_owned().await,
                    _capacity: Some(Arc::new(super::super::SessionPermit(Some(
                        self.budget.clone().try_acquire_owned().unwrap(),
                    )))),
                    _share: share,
                },
            );
            assert!(self.held());
            held
        }

        // Whether anything of the session is still held.
        fn held(&self) -> bool {
            let busy = self.activity.try_write().is_err();
            let permit = self.budget.available_permits() == 0;
            let bytes = self.sockets.held(SocketClass::Reserve) != 0;
            assert_eq!((busy, permit), (bytes, bytes), "held together");
            busy
        }
    }

    fn closing() -> Arc<Closing> {
        Arc::new(Closing(tokio::sync::watch::Sender::new(false)))
    }

    // A socket that closed gives back the session beneath once the waiter on
    // its close sees it, though the tunnel riding on it still holds it.
    #[tokio::test]
    async fn a_closed_socket_gives_back_the_session_beneath_to_its_waiter() {
        let beneath = Beneath::new();
        let inner = closing();
        let held = Arc::new(beneath.hold(inner.clone()).await);
        let waiter = tokio::spawn({
            let held = held.clone();
            async move { held.closed().await }
        });

        inner.0.send_replace(true);
        while beneath.held() {
            tokio::task::yield_now().await;
        }
        waiter.await.unwrap();
        assert!(held.is_closed(), "the held socket is still there");
    }

    // With no waiter, a send or a receive that fails on the closed socket
    // gives back the session beneath at once.
    #[tokio::test]
    async fn a_failed_send_or_receive_on_a_closed_socket_gives_back_the_session_beneath() {
        let beneath = Beneath::new();
        let inner = closing();
        let held = beneath.hold(inner.clone()).await;
        held.send_to(b"open", SENDER).await.unwrap();
        assert!(beneath.held(), "a send that works gives nothing back");
        inner.0.send_replace(true);
        held.send_to(b"late", SENDER).await.unwrap_err();
        assert!(!beneath.held());
        held.send_batch_to(&[b"late"], SENDER).await.unwrap_err();
        drop(held);

        let inner = closing();
        let held = beneath.hold(inner.clone()).await;
        inner.0.send_replace(true);
        held.recv_from(&mut [0; 16]).await.unwrap_err();
        assert!(!beneath.held());
        assert!(held.is_closed(), "the held socket is still there");
    }

    // A socket dropped before it closes gives back what it holds, as before.
    #[tokio::test]
    async fn a_dropped_socket_gives_back_the_session_beneath() {
        let beneath = Beneath::new();
        let held = beneath.hold(closing()).await;
        drop(held);
        assert!(!beneath.held());
    }
}
