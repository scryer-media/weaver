// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A WireGuard session as the carrier of another WireGuard tunnel.
//
// The tunnel stacked on top sends its encrypted packets through a UDP socket
// inside the session beneath it. Each such socket holds the session's
// activity guard and budget permit for as long as it lives, so the session
// beneath is never retired as idle while a tunnel still rides on it.
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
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
                Ok(Arc::new(HeldSocket {
                    socket,
                    _activity: activity,
                    _capacity: capacity,
                    _share: share,
                }))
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

// A socket inside the session beneath, holding that session open.
struct HeldSocket {
    socket: Arc<dyn DatagramSocket>,
    _activity: OwnedRwLockReadGuard<()>,
    _capacity: Option<Arc<super::SessionPermit>>,
    _share: Option<SocketPermit>,
}

#[async_trait::async_trait]
impl DatagramSocket for HeldSocket {
    async fn send_to(&self, data: &[u8], target: SocketAddr) -> std::io::Result<()> {
        self.socket.send_to(data, target).await
    }
    // A batch goes to the socket beneath whole, so a socket that sends
    // several datagrams for less than several single sends still does.
    async fn send_batch_to(
        &self,
        datagrams: &[&[u8]],
        target: SocketAddr,
    ) -> std::io::Result<usize> {
        self.socket.send_batch_to(datagrams, target).await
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
                received => return received,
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

    async fn held(inner: Replying) -> HeldSocket {
        HeldSocket {
            socket: Arc::new(inner),
            _activity: Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            _capacity: None,
            _share: None,
        }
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
        let held = HeldSocket {
            socket: inner.clone(),
            _activity: Arc::new(tokio::sync::RwLock::new(())).read_owned().await,
            _capacity: None,
            _share: None,
        };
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
}
