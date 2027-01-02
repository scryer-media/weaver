// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use super::{
    ConnectionOutcome, DialError, Dialed, DialedStream, Dialer, Names, NamesSlot, Resolution,
    Target,
};
use crate::TunnelError;
use crate::endpoint::{DatagramSocket, DatagramTransport};

// One leg's sockets and streams. Revocation also cancels in-flight opens.
pub struct Revocable {
    inner: Arc<dyn Dialer>,
    held: Arc<LegHeld>,
    // The names the leg dials and resolves with. A reload swaps the slot,
    // or the names in it, without touching anything the leg holds.
    names: Mutex<Option<Arc<NamesSlot>>>,
}

// The connections a leg handed out, dialled or accepted, which end when it
// is revoked. Shared with the leg's handles, which never keep the leg itself.
struct LegHeld {
    sockets: crate::revocation::SocketRegistry,
    streams: Arc<crate::direct::Streams>,
    slots: Arc<tokio::sync::Semaphore>,
    outcomes: Mutex<Vec<Weak<ConnectionOutcome>>>,
}

impl LegHeld {
    fn is_revoked(&self) -> bool {
        self.sockets.check().is_err()
    }
    // `dialed` as the leg's own, ended when the leg is revoked; refused when
    // the leg was revoked first, or holds as many streams as it may.
    fn hold(&self, mut dialed: Dialed) -> Result<Dialed, DialError> {
        dialed.stream = match dialed.stream {
            DialedStream::Socket(socket) => {
                let owned = self
                    .sockets
                    .track(socket2::SockRef::from(&socket))
                    .map_err(|_| DialError::Skipped(crate::Skip::LegRevoked))?;
                dialed.outcome.on_close(move || {
                    let _ = &owned;
                });
                DialedStream::Socket(socket)
            }
            DialedStream::Tunnel(stream) => {
                let permit = self
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| DialError::Skipped(crate::Skip::LegStreamLimit))?;
                let stream = self
                    .streams
                    .track(stream, permit)
                    .map_err(|_| DialError::Skipped(crate::Skip::LegRevoked))?;
                DialedStream::Tunnel(Box::new(stream))
            }
        };
        // Serialize insertion with revoke's drain, and check the permanent gate again.
        let mut outcomes = self.outcomes.lock().expect("leg outcomes");
        self.sockets
            .check()
            .map_err(|_| DialError::Skipped(crate::Skip::LegRevoked))?;
        outcomes.retain(|o| o.strong_count() > 0);
        outcomes.push(Arc::downgrade(&dialed.outcome));
        Ok(dialed)
    }
    // A stream `open` opens, as the leg's own: refused on a revoked leg,
    // given up when the leg is revoked while it opens, and held once open.
    async fn open(
        &self,
        open: impl std::future::Future<Output = Result<Dialed, DialError>>,
    ) -> Result<Dialed, DialError> {
        let _pending = self
            .streams
            .begin_dial()
            .map_err(|_| DialError::Skipped(crate::Skip::LegRevoked))?;
        let dialed = tokio::select! {
            biased;
            _ = self.streams.cancelled() => return Err(DialError::Skipped(crate::Skip::LegRevoked)),
            result = open => result?,
        };
        self.hold(dialed)
    }
    fn revoke(&self) {
        if !self.is_revoked() {
            crate::metrics::record_revocation();
        }
        self.sockets.revoke();
        self.streams.revoke();
        self.slots.close();
        let outcomes = std::mem::take(&mut *self.outcomes.lock().expect("leg outcomes"));
        for outcome in outcomes.into_iter().filter_map(|o| o.upgrade()) {
            outcome.closed();
        }
    }
}

impl Revocable {
    pub fn new(inner: Arc<dyn Dialer>) -> Self {
        Self {
            inner,
            held: Arc::new(LegHeld {
                sockets: Default::default(),
                streams: Default::default(),
                slots: Arc::new(tokio::sync::Semaphore::new(16384)),
                outcomes: Mutex::new(Vec::new()),
            }),
            names: Mutex::new(None),
        }
    }
    // A leg that dials and resolves with the names in `slot`.
    pub fn named(inner: Arc<dyn Dialer>, slot: Arc<NamesSlot>) -> Self {
        let leg = Self::new(inner);
        leg.set_names(slot);
        leg
    }
    // Dial and resolve with the names in `slot` from now on. Nothing the
    // leg holds is ended.
    pub fn set_names(&self, slot: Arc<NamesSlot>) {
        *self.names.lock().expect("leg names") = Some(slot);
    }
    // The slot this leg reads its names from, if it has one.
    pub fn names_slot(&self) -> Option<Arc<NamesSlot>> {
        self.names.lock().expect("leg names").clone()
    }
    // The names this leg dials with now: those of the dial in scope, which
    // a caller dialling through a shared leg for a route of its own sets,
    // else the leg's.
    pub fn names(&self) -> Option<Names> {
        Names::current().or_else(|| {
            self.names
                .lock()
                .expect("leg names")
                .as_ref()
                .and_then(|slot| slot.get())
        })
    }
    pub async fn cancelled(&self) {
        self.held.streams.cancelled().await;
    }
    pub fn is_revoked(&self) -> bool {
        self.held.is_revoked()
    }
    pub async fn dial_using(
        &self,
        inner: &dyn Dialer,
        target: &Target,
    ) -> Result<Dialed, DialError> {
        self.held
            .open(Names::scope(self.names(), inner.dial(target)))
            .await
    }
    // The leg's I2P leg, while it is not revoked. What the handle opens and
    // accepts is the leg's, and ends with it, as what it dials does.
    pub fn i2p_leg(&self) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        if self.is_revoked() {
            return None;
        }
        let leg = Arc::clone(&self.inner).i2p()?;
        Some(Arc::new(RevocableI2p {
            leg,
            held: Arc::clone(&self.held),
        }))
    }
    pub fn revoke(&self) {
        self.held.revoke();
    }
}
impl Drop for Revocable {
    fn drop(&mut self) {
        self.revoke();
    }
}

#[async_trait::async_trait]
impl Dialer for Revocable {
    fn over_limit_cleared(&self) {
        self.inner.over_limit_cleared();
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        self.dial_using(self.inner.as_ref(), target).await
    }
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        self.held
            .sockets
            .check()
            .map_err(|_| DialError::Skipped(crate::Skip::LegRevoked))?;
        Names::scope(self.names(), self.inner.resolve(host)).await
    }
    fn room(&self, purpose: &super::Purpose) -> Result<(), Vec<Arc<tokio::sync::Notify>>> {
        self.inner.room(purpose)
    }
    fn wait_room(&self, purpose: &super::Purpose) -> Result<(), super::Capacity> {
        self.inner.wait_room(purpose)
    }
    // The leg's datagrams, while it is not revoked. What they bind is the
    // leg's too, and ends with it.
    fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        if self.is_revoked() {
            return None;
        }
        let inner = Arc::clone(&self.inner).datagrams()?;
        Some(Arc::new(RevocableDatagrams {
            inner,
            streams: Arc::clone(&self.held.streams),
        }))
    }
    // The leg's inbound connections, while it is not revoked. What they open
    // is the leg's too, and ends with it.
    fn inbound(self: Arc<Self>) -> Option<Arc<dyn super::Inbound>> {
        if self.is_revoked() {
            return None;
        }
        let inner = Arc::clone(&self.inner).inbound()?;
        Some(Arc::new(RevocableInbound {
            inner,
            held: Arc::clone(&self.held),
        }))
    }
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        self.i2p_leg()
    }
    // The leg's own datagram socket, while it is not revoked. It stops
    // sending and receiving when the leg is revoked.
    fn bind_local_udp(&self, local: std::net::SocketAddr) -> Option<std::io::Result<LocalUdp>> {
        if self.is_revoked() {
            return Some(Err(revoked_io()));
        }
        Some(self.inner.bind_local_udp(local)?.map(|bound| LocalUdp {
            socket: bound.socket,
            gate: bound.gate.through(&self.held.streams),
        }))
    }
    // Where the leg leaves toward `to`, while it is not revoked.
    fn source_toward(&self, to: std::net::SocketAddr) -> Option<std::io::Result<std::net::IpAddr>> {
        if self.is_revoked() {
            return Some(Err(revoked_io()));
        }
        self.inner.source_toward(to)
    }
    // The leg's IPv6 sources, while it is not revoked.
    fn ipv6_sources(&self) -> Option<std::io::Result<crate::egress::Ipv6Sources>> {
        if self.is_revoked() {
            return Some(Err(revoked_io()));
        }
        self.inner.ipv6_sources()
    }
    fn failing_hop(&self) -> Option<super::FailingHop> {
        self.inner.failing_hop()
    }
    fn budget(&self) -> Duration {
        self.inner.budget()
    }
    async fn shutdown(&self) {
        self.revoke();
        self.held.streams.wait_drained().await;
        self.inner.shutdown().await;
    }
    fn describe(&self) -> String {
        self.inner.describe()
    }
}

/// Whether every leg a host socket was bound through still stands: each
/// revocable leg the bind passed adds its own. A socket bound at an egress
/// with no leg above it is never closed by one.
#[derive(Clone, Default)]
pub struct LegGate {
    legs: Vec<Arc<crate::direct::Streams>>,
}

impl LegGate {
    /// A gate no leg closes.
    pub fn open() -> Self {
        Self::default()
    }

    /// Ok while no leg the socket was bound through is revoked, else the
    /// error a revoked leg's sockets answer. One atomic load per leg.
    pub fn check(&self) -> std::io::Result<()> {
        if self.legs.iter().any(|leg| leg.is_revoked()) {
            return Err(revoked_socket());
        }
        Ok(())
    }

    // The gate, closed also when `leg` is revoked.
    fn through(mut self, leg: &Arc<crate::direct::Streams>) -> Self {
        self.legs.push(Arc::clone(leg));
        self
    }
}

/// A host datagram socket a leg bound, with the gate its sends and
/// receives check: nothing more leaves on its route once a leg it was bound
/// through is revoked.
pub struct LocalUdp {
    pub socket: std::net::UdpSocket,
    pub gate: LegGate,
}

impl LocalUdp {
    /// `socket`, bound with no leg above it.
    pub fn open(socket: std::net::UdpSocket) -> Self {
        Self {
            socket,
            gate: LegGate::open(),
        }
    }
}

// What a revoked leg's handles and sockets answer.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("the leg was revoked")]
pub struct LegRevoked;

fn revoked_socket() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::BrokenPipe, LegRevoked)
}

// A leg's I2P leg: what it opens and accepts is the leg's, and ends when
// the leg is revoked.
struct RevocableI2p {
    leg: Arc<dyn crate::i2p::I2pLeg>,
    held: Arc<LegHeld>,
}

#[async_trait::async_trait]
impl crate::i2p::I2pLeg for RevocableI2p {
    fn session_state(&self) -> tokio::sync::watch::Receiver<crate::i2p::SessionState> {
        self.leg.session_state()
    }
    fn capabilities(&self) -> weaver_i2p_proto::session::Capabilities {
        self.leg.capabilities()
    }
    async fn open(
        &self,
        peer: crate::i2p::Peer<'_>,
        port: u16,
        caller: crate::i2p::session::Caller,
        first: crate::i2p::session::FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        self.held
            .open(self.leg.open(peer, port, caller, first))
            .await
    }
    async fn listen(&self) -> Result<Box<dyn super::InboundListener>, TunnelError> {
        if self.held.is_revoked() {
            return Err(revoked_open());
        }
        Ok(Box::new(RevocableListener {
            inner: self.leg.listen().await?,
            held: Arc::clone(&self.held),
        }))
    }
    async fn bind_datagrams(
        &self,
        port: u16,
        takes: crate::i2p::session::DatagramKinds,
    ) -> Result<Box<dyn crate::i2p::I2pDatagrams>, DialError> {
        let revoked = || DialError::Skipped(crate::Skip::LegRevoked);
        if self.held.is_revoked() {
            return Err(revoked());
        }
        let inner = tokio::select! {
            biased;
            _ = self.held.streams.cancelled() => return Err(revoked()),
            bound = self.leg.bind_datagrams(port, takes) => bound?,
        };
        Ok(Box::new(RevocableI2pDatagrams {
            inner,
            held: Arc::clone(&self.held),
        }))
    }
}

// A port bound through a leg: nothing is sent or taken on it once the leg
// is revoked.
struct RevocableI2pDatagrams {
    inner: Box<dyn crate::i2p::I2pDatagrams>,
    held: Arc<LegHeld>,
}

#[async_trait::async_trait]
impl crate::i2p::I2pDatagrams for RevocableI2pDatagrams {
    fn port(&self) -> u16 {
        self.inner.port()
    }
    fn send(
        &self,
        peer: crate::i2p::Peer<'_>,
        to_port: u16,
        sender: weaver_i2p_proto::session::Sender,
        payload: &[u8],
    ) -> Result<crate::i2p::DestHash, DialError> {
        if self.held.is_revoked() {
            return Err(DialError::Skipped(crate::Skip::LegRevoked));
        }
        self.inner.send(peer, to_port, sender, payload)
    }
    async fn recv(&self) -> Result<weaver_i2p_proto::session::Received, DialError> {
        tokio::select! {
            biased;
            _ = self.held.streams.cancelled() => Err(DialError::Skipped(crate::Skip::LegRevoked)),
            received = self.inner.recv() => received,
        }
    }
}

fn revoked_open() -> TunnelError {
    crate::HopFault::Revoked.engine()
}

// A socket asked of a revoked leg: the cause is the fault, not its words.
fn revoked_io() -> std::io::Error {
    std::io::Error::other(crate::HopFault::Revoked)
}

// A leg's datagrams: nothing binds or resolves through them once the leg is
// revoked, and every socket they bound ends with it.
struct RevocableDatagrams {
    inner: Arc<dyn DatagramTransport>,
    streams: Arc<crate::direct::Streams>,
}

#[async_trait::async_trait]
impl DatagramTransport for RevocableDatagrams {
    async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, TunnelError> {
        if self.streams.is_revoked() {
            return Err(revoked_open());
        }
        self.inner.resolve(host).await
    }
    async fn bind(&self, peer: SocketAddr) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        if self.streams.is_revoked() {
            return Err(revoked_open());
        }
        let socket = self.inner.bind(peer).await?;
        RevocableSocket::of(socket, &self.streams)
    }
}

// A socket a leg bound. Once the leg is revoked it sends and receives
// nothing, and is closed.
struct RevocableSocket {
    inner: Arc<dyn DatagramSocket>,
    streams: Arc<crate::direct::Streams>,
}

impl RevocableSocket {
    // `socket` as the leg's, unless the leg was revoked while it was bound.
    fn of(
        socket: Arc<dyn DatagramSocket>,
        streams: &Arc<crate::direct::Streams>,
    ) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        if streams.is_revoked() {
            return Err(revoked_open());
        }
        Ok(Arc::new(Self {
            inner: socket,
            streams: Arc::clone(streams),
        }))
    }
}

type Sending<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<T>> + Send + 'a>>;

// A send the leg can end: each poll checks the leg before the socket's own
// send runs, one atomic load, and a send left waiting also listens for the
// revoke. Nothing leaves once the leg is revoked, a send that was waiting on
// the socket included.
struct Gated<'a, T> {
    send: Sending<'a, T>,
    streams: &'a crate::direct::Streams,
    // The leg's revoke, listened for only once the send has waited.
    revoked: Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>>>,
}

impl<T> std::future::Future for Gated<'_, T> {
    type Output = std::io::Result<T>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        use std::task::Poll;
        let this = &mut *self;
        if this.streams.is_revoked() {
            return Poll::Ready(Err(revoked_socket()));
        }
        if let Poll::Ready(sent) = this.send.as_mut().poll(cx) {
            return Poll::Ready(sent);
        }
        let streams = this.streams;
        let revoked = this
            .revoked
            .get_or_insert_with(|| Box::pin(streams.cancelled()));
        match revoked.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(revoked_socket())),
            Poll::Pending => Poll::Pending,
        }
    }
}

#[async_trait::async_trait]
impl DatagramSocket for RevocableSocket {
    fn send_to<'life0, 'life1, 'async_trait>(
        &'life0 self,
        data: &'life1 [u8],
        target: SocketAddr,
    ) -> Sending<'async_trait, ()>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(Gated {
            send: self.inner.send_to(data, target),
            streams: &self.streams,
            revoked: None,
        })
    }
    fn send_batch_to<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        datagrams: &'life1 [&'life2 [u8]],
        target: SocketAddr,
    ) -> Sending<'async_trait, usize>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(Gated {
            send: self.inner.send_batch_to(datagrams, target),
            streams: &self.streams,
            revoked: None,
        })
    }
    async fn recv_from(&self, buffer: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        if self.streams.is_revoked() {
            return Err(revoked_socket());
        }
        // The socket's own receive first: a waiting receive alone listens
        // for the revoke.
        let received = tokio::select! {
            biased;
            received = self.inner.recv_from(buffer) => received,
            () = self.streams.cancelled() => return Err(revoked_socket()),
        };
        // A datagram that arrived as the leg was revoked is not handed on.
        if self.streams.is_revoked() {
            return Err(revoked_socket());
        }
        received
    }
    fn local_addr(&self) -> Option<SocketAddr> {
        self.inner.local_addr()
    }
    fn link_mtu(&self) -> Option<u16> {
        self.inner.link_mtu()
    }
    fn is_closed(&self) -> bool {
        self.streams.is_revoked() || self.inner.is_closed()
    }
    async fn closed(&self) {
        tokio::select! {
            () = self.inner.closed() => {}
            () = self.streams.cancelled() => {}
        }
    }
}

// A leg's inbound connections: nothing listens or binds through them once
// the leg is revoked, and every listener and socket they opened ends with it.
struct RevocableInbound {
    inner: Arc<dyn super::Inbound>,
    held: Arc<LegHeld>,
}

#[async_trait::async_trait]
impl super::Inbound for RevocableInbound {
    async fn listen(
        &self,
        port: u16,
        forwarded: bool,
    ) -> Result<Box<dyn super::InboundListener>, TunnelError> {
        if self.held.streams.is_revoked() {
            return Err(revoked_open());
        }
        let listener = self.inner.listen(port, forwarded).await?;
        if self.held.streams.is_revoked() {
            return Err(revoked_open());
        }
        Ok(Box::new(RevocableListener {
            inner: listener,
            held: Arc::clone(&self.held),
        }))
    }
    fn forwarding(&self) -> super::PortForwarding {
        self.inner.forwarding()
    }
    async fn bind_datagrams(&self, port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        if self.held.streams.is_revoked() {
            return Err(revoked_open());
        }
        let socket = self.inner.bind_datagrams(port).await?;
        RevocableSocket::of(socket, &self.held.streams)
    }
}

// A listener a leg opened. Every connection it accepts is the leg's, and
// ends when the leg is revoked, as one the leg dialled does. Once the leg is
// revoked its accept ends with an error, and it hands on no connection.
struct RevocableListener {
    inner: Box<dyn super::InboundListener>,
    held: Arc<LegHeld>,
}

#[async_trait::async_trait]
impl super::InboundListener for RevocableListener {
    fn local_addr(&self) -> SocketAddr {
        self.inner.local_addr()
    }
    async fn accept(&self) -> Result<Dialed, TunnelError> {
        self.accept_identified().await.map(|(accepted, _)| accepted)
    }
    async fn accept_identified(
        &self,
    ) -> Result<(Dialed, Option<super::PeerIdentity>), TunnelError> {
        loop {
            if self.held.streams.is_revoked() {
                return Err(revoked_open());
            }
            let (accepted, peer) = tokio::select! {
                biased;
                () = self.held.streams.cancelled() => return Err(revoked_open()),
                accepted = self.inner.accept_identified() => accepted?,
            };
            match self.held.hold(accepted) {
                Ok(accepted) => return Ok((accepted, peer)),
                Err(_) if self.held.is_revoked() => return Err(revoked_open()),
                // One past the leg's stream limit is dropped, closing it, and
                // the listener takes the next.
                Err(_) => {}
            }
        }
    }
    fn mapping(&self) -> Option<tokio::sync::watch::Receiver<super::PortMapping>> {
        self.inner.mapping()
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::super::{Inbound, InboundListener, PortForwarding};
    use super::*;

    // A socket that records what it sends, and receives nothing.
    #[derive(Default)]
    struct Recorded {
        sent: Mutex<Vec<Vec<u8>>>,
    }
    #[async_trait::async_trait]
    impl DatagramSocket for Recorded {
        async fn send_to(&self, data: &[u8], _: SocketAddr) -> io::Result<()> {
            self.sent.lock().unwrap().push(data.to_vec());
            Ok(())
        }
        async fn recv_from(&self, _: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
            std::future::pending().await
        }
        fn local_addr(&self) -> Option<SocketAddr> {
            Some(([10, 2, 0, 2], 6881).into())
        }
        fn link_mtu(&self) -> Option<u16> {
            Some(1420)
        }
        fn is_closed(&self) -> bool {
            false
        }
        async fn closed(&self) {
            std::future::pending().await
        }
    }

    // A listener no peer ever reaches.
    struct Quiet;
    #[async_trait::async_trait]
    impl InboundListener for Quiet {
        fn local_addr(&self) -> SocketAddr {
            ([10, 2, 0, 2], 6881).into()
        }
        async fn accept(&self) -> Result<Dialed, TunnelError> {
            std::future::pending().await
        }
    }

    // A stage that carries datagrams and takes connections, as a WireGuard
    // session does, and hands out the sockets it binds.
    #[derive(Default)]
    struct Recording {
        bound: Mutex<Vec<Arc<Recorded>>>,
    }
    impl Recording {
        fn socket(&self) -> Arc<dyn DatagramSocket> {
            let socket = Arc::new(Recorded::default());
            self.bound.lock().unwrap().push(Arc::clone(&socket));
            socket
        }
    }
    #[async_trait::async_trait]
    impl DatagramTransport for Recording {
        async fn resolve(&self, _: &str) -> Result<Vec<IpAddr>, TunnelError> {
            Ok(vec![[192, 0, 2, 1].into()])
        }
        async fn bind(&self, _: SocketAddr) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
            Ok(self.socket())
        }
    }
    #[async_trait::async_trait]
    impl Inbound for Recording {
        async fn listen(&self, _: u16, _: bool) -> Result<Box<dyn InboundListener>, TunnelError> {
            Ok(Box::new(Quiet))
        }
        fn forwarding(&self) -> PortForwarding {
            PortForwarding::Fixed(51820)
        }
        async fn bind_datagrams(&self, _: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
            Ok(self.socket())
        }
    }
    struct Stage(Arc<Recording>);
    #[async_trait::async_trait]
    impl Dialer for Stage {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            Err(DialError::Skipped(crate::Skip::DatagramsOnly))
        }
        fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
            Some(Arc::clone(&self.0) as Arc<dyn DatagramTransport>)
        }
        fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
            Some(Arc::clone(&self.0) as Arc<dyn Inbound>)
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "recording".into()
        }
    }

    const PEER: ([u8; 4], u16) = ([198, 51, 100, 1], 7001);

    fn is_revoked(error: io::Error) -> bool {
        error.kind() == io::ErrorKind::BrokenPipe
    }

    // What a leg handed out before it was revoked is revoked with it: its
    // sockets send and receive nothing and are closed, its handles bind,
    // resolve and listen no more, and its listeners accept no more.
    #[tokio::test]
    async fn what_a_leg_handed_out_ends_when_it_is_revoked() {
        let stage = Arc::new(Recording::default());
        let leg = Arc::new(Revocable::new(Arc::new(Stage(Arc::clone(&stage)))));
        let datagrams = Arc::clone(&leg).datagrams().unwrap();
        let inbound = Arc::clone(&leg).inbound().unwrap();
        let carried = datagrams.bind(PEER.into()).await.unwrap();
        let held = inbound.bind_datagrams(6881).await.unwrap();
        let listener = inbound.listen(6881, true).await.unwrap();
        carried.send_to(b"before", PEER.into()).await.unwrap();
        assert_eq!(carried.link_mtu(), Some(1420));
        assert!(!carried.is_closed());
        // A receive and an accept already waiting when the leg is revoked.
        let waiting = {
            let held = Arc::clone(&held);
            tokio::spawn(async move { held.recv_from(&mut [0u8; 16]).await })
        };
        let listener = Arc::new(listener);
        let accepting = {
            let listener = Arc::clone(&listener);
            tokio::spawn(async move { listener.accept().await })
        };

        leg.revoke();

        for socket in [&carried, &held] {
            assert!(is_revoked(
                socket.send_to(b"after", PEER.into()).await.unwrap_err()
            ));
            assert!(is_revoked(
                socket
                    .send_batch_to(&[b"after"], PEER.into())
                    .await
                    .unwrap_err()
            ));
            assert!(is_revoked(
                socket.recv_from(&mut [0u8; 16]).await.unwrap_err()
            ));
            assert!(socket.is_closed());
            socket.closed().await;
        }
        assert!(is_revoked(waiting.await.unwrap().unwrap_err()));
        let sent: Vec<Vec<Vec<u8>>> = stage
            .bound
            .lock()
            .unwrap()
            .iter()
            .map(|socket| socket.sent.lock().unwrap().clone())
            .collect();
        assert_eq!(sent, [vec![b"before".to_vec()], vec![]]);

        assert!(datagrams.bind(PEER.into()).await.is_err());
        assert!(datagrams.resolve("tracker.invalid").await.is_err());
        assert!(inbound.bind_datagrams(6881).await.is_err());
        assert!(inbound.listen(6881, true).await.is_err());
        assert_eq!(stage.bound.lock().unwrap().len(), 2, "nothing bound after");
        assert!(listener.accept().await.is_err());
        assert!(accepting.await.unwrap().is_err());
        // What only reports passes through.
        assert_eq!(inbound.forwarding(), PortForwarding::Fixed(51820));
        assert_eq!(listener.local_addr(), ([10, 2, 0, 2], 6881).into());
    }

    // The rule for a leg that is not revoked: everything passes through.
    #[tokio::test]
    async fn a_leg_not_revoked_hands_its_stage_through() {
        let stage = Arc::new(Recording::default());
        let leg = Arc::new(Revocable::new(Arc::new(Stage(Arc::clone(&stage)))));
        let datagrams = Arc::clone(&leg).datagrams().unwrap();
        assert_eq!(
            datagrams.resolve("tracker.invalid").await.unwrap(),
            vec![IpAddr::from([192, 0, 2, 1])]
        );
        let socket = datagrams.bind(PEER.into()).await.unwrap();
        assert_eq!(
            socket
                .send_batch_to(&[b"one", b"two"], PEER.into())
                .await
                .unwrap(),
            2
        );
        assert_eq!(socket.local_addr(), Some(([10, 2, 0, 2], 6881).into()));
        assert_eq!(
            *stage.bound.lock().unwrap()[0].sent.lock().unwrap(),
            [b"one".to_vec(), b"two".to_vec()]
        );
    }

    // A socket whose sends wait until they are let through: it says when
    // one began to wait, and records what was sent once it is let through.
    struct Held {
        waiting: tokio::sync::mpsc::UnboundedSender<()>,
        through: tokio::sync::Semaphore,
        sent: Mutex<Vec<Vec<u8>>>,
    }
    impl Held {
        async fn wait(&self) {
            let _ = self.waiting.send(());
            self.through.acquire().await.unwrap().forget();
        }
    }
    #[async_trait::async_trait]
    impl DatagramSocket for Held {
        async fn send_to(&self, data: &[u8], _: SocketAddr) -> io::Result<()> {
            self.wait().await;
            self.sent.lock().unwrap().push(data.to_vec());
            Ok(())
        }
        async fn send_batch_to(&self, datagrams: &[&[u8]], _: SocketAddr) -> io::Result<usize> {
            self.wait().await;
            let mut sent = self.sent.lock().unwrap();
            sent.extend(datagrams.iter().map(|data| data.to_vec()));
            Ok(datagrams.len())
        }
        async fn recv_from(&self, _: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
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

    // A send, and a batch of them, waiting on the socket when the leg is
    // revoked ends with the leg's error, and sends nothing when the socket
    // lets it through after. One let through before the revoke is sent.
    #[tokio::test]
    async fn a_send_waiting_when_the_leg_is_revoked_sends_nothing() {
        let (waiting, mut began) = tokio::sync::mpsc::unbounded_channel();
        let socket = Arc::new(Held {
            waiting,
            through: tokio::sync::Semaphore::new(1),
            sent: Mutex::new(Vec::new()),
        });
        let streams: Arc<crate::direct::Streams> = Default::default();
        let leg =
            RevocableSocket::of(Arc::clone(&socket) as Arc<dyn DatagramSocket>, &streams).unwrap();
        leg.send_to(b"before", PEER.into()).await.unwrap();
        began.recv().await.unwrap();
        let one = {
            let leg = Arc::clone(&leg);
            tokio::spawn(async move { leg.send_to(b"one", PEER.into()).await })
        };
        let batch = {
            let leg = Arc::clone(&leg);
            tokio::spawn(async move { leg.send_batch_to(&[b"two", b"three"], PEER.into()).await })
        };
        // Both sends wait on the socket.
        began.recv().await.unwrap();
        began.recv().await.unwrap();

        streams.revoke();

        assert!(is_revoked(one.await.unwrap().unwrap_err()));
        assert!(is_revoked(batch.await.unwrap().unwrap_err()));
        // The socket lets sends through again: none is left to take it.
        socket.through.add_permits(2);
        assert!(is_revoked(
            leg.send_to(b"after", PEER.into()).await.unwrap_err()
        ));
        assert_eq!(*socket.sent.lock().unwrap(), [b"before".to_vec()]);
        assert_eq!(socket.through.available_permits(), 2);
    }

    // A listener that hands over one connection, then no more.
    struct Arriving(Mutex<Option<Dialed>>);
    #[async_trait::async_trait]
    impl InboundListener for Arriving {
        fn local_addr(&self) -> SocketAddr {
            ([10, 2, 0, 2], 6881).into()
        }
        async fn accept(&self) -> Result<Dialed, TunnelError> {
            let next = self.0.lock().unwrap().take();
            match next {
                Some(dialed) => Ok(dialed),
                None => std::future::pending().await,
            }
        }
    }
    struct Taking(Mutex<Option<Dialed>>);
    #[async_trait::async_trait]
    impl Inbound for Taking {
        async fn listen(&self, _: u16, _: bool) -> Result<Box<dyn InboundListener>, TunnelError> {
            Ok(Box::new(Arriving(Mutex::new(
                self.0.lock().unwrap().take(),
            ))))
        }
        fn forwarding(&self) -> PortForwarding {
            PortForwarding::None
        }
        async fn bind_datagrams(&self, _: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
            Err(crate::HopFault::Above("no datagrams".into()).engine())
        }
    }
    struct Listening(Arc<Taking>);
    #[async_trait::async_trait]
    impl Dialer for Listening {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            Err(DialError::Skipped(crate::Skip::ConnectionsOnly))
        }
        fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
            Some(Arc::clone(&self.0) as Arc<dyn Inbound>)
        }
        fn budget(&self) -> Duration {
            Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "listening".into()
        }
    }

    // A connection a leg accepted before it was revoked ends with it, as one
    // it dialled does: it reads and writes no more, its peer sees it end, its
    // outcome is closed, and the leg's stream slot comes back.
    #[tokio::test]
    async fn a_connection_accepted_before_the_revoke_ends_with_the_leg() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (near, mut peer) = tokio::io::duplex(64);
        let outcome = Arc::new(ConnectionOutcome::default());
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let closed = Arc::clone(&closed);
            outcome.on_close(move || closed.store(true, std::sync::atomic::Ordering::Release));
        }
        let arriving = Dialed {
            stream: DialedStream::Tunnel(Box::new(near)),
            outcome,
            path: Default::default(),
            peer: Some(PEER.into()),
            source: None,
            setup: None,
            read_mark: None,
        };
        let leg = Arc::new(Revocable::new(Arc::new(Listening(Arc::new(Taking(
            Mutex::new(Some(arriving)),
        ))))));
        let inbound = Arc::clone(&leg).inbound().unwrap();
        let listener = inbound.listen(6881, false).await.unwrap();
        let DialedStream::Tunnel(mut accepted) = listener.accept().await.unwrap().stream else {
            panic!("an accepted connection is a tunnel stream");
        };
        accepted.write_all(b"before").await.unwrap();
        let mut seen = [0u8; 6];
        peer.read_exact(&mut seen).await.unwrap();
        assert_eq!(&seen, b"before");
        assert_eq!(leg.held.slots.available_permits(), 16383);

        leg.revoke();

        assert_eq!(
            accepted.write_all(b"after").await.unwrap_err().kind(),
            io::ErrorKind::ConnectionAborted
        );
        assert_eq!(
            accepted.read(&mut [0u8; 8]).await.unwrap_err().kind(),
            io::ErrorKind::ConnectionAborted
        );
        // The peer reads the end of the connection, and nothing sent after.
        assert_eq!(peer.read(&mut [0u8; 8]).await.unwrap(), 0);
        assert!(closed.load(std::sync::atomic::Ordering::Acquire));
        drop(accepted);
        assert!(listener.accept().await.is_err());
        // The slot was given back; the closed semaphore lends no more.
        assert_eq!(leg.held.slots.available_permits(), 16384);
    }
}
