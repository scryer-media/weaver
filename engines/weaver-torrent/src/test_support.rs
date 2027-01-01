// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The sockets and HTTP clients the engine's tests open.
//!
//! Sockets come from [`KernelSockets`], the factory a session on an
//! own-socket leg is handed. Clients come from [`build`], the one place the
//! engine's tests build one; an embedder builds a session's clients, so
//! nothing outside the tests here does.

use std::{
    collections::HashMap,
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
};

use crate::{
    core::net::{BoxFuture, ClientShape, DatagramSocket, Egress, HttpClients, HttpTarget},
    network::{KernelSockets, SocketFactory},
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
};

/// Session places for a test's connections, more than any test opens.
pub(crate) fn slots() -> Arc<crate::connection_slots::ConnectionSlots> {
    Arc::new(crate::connection_slots::ConnectionSlots::new(
        1 << 16,
        0,
        std::num::NonZeroU32::MAX,
    ))
}

/// A peer that asks and asks and reads none of the answers, until its
/// connection reads it no further.
pub(crate) struct Flood<'a, R> {
    /// Our side of the connection.
    connection: std::pin::Pin<Box<dyn Future<Output = crate::Result<R>> + 'a>>,
    answers: &'a crate::peer_connection::AnswerBacklog,
    reading: tokio::io::ReadHalf<tokio::io::DuplexStream>,
    asking: std::pin::Pin<Box<dyn Future<Output = io::Result<()>> + 'a>>,
}

impl<'a, R> Flood<'a, R> {
    /// The peer at the far end of `theirs` writes `asks`.
    pub(crate) fn new(
        connection: impl Future<Output = crate::Result<R>> + 'a,
        answers: &'a crate::peer_connection::AnswerBacklog,
        theirs: tokio::io::DuplexStream,
        asks: Vec<u8>,
    ) -> Self {
        Self::asking(connection, answers, theirs, async move |mut writing| {
            tokio::io::AsyncWriteExt::write_all(&mut writing, &asks).await
        })
    }

    /// The peer at the far end of `theirs` writes what `ask` does.
    pub(crate) fn asking(
        connection: impl Future<Output = crate::Result<R>> + 'a,
        answers: &'a crate::peer_connection::AnswerBacklog,
        theirs: tokio::io::DuplexStream,
        ask: impl AsyncFnOnce(tokio::io::WriteHalf<tokio::io::DuplexStream>) -> io::Result<()> + 'a,
    ) -> Self {
        let (reading, writing) = tokio::io::split(theirs);
        Self {
            connection: Box::pin(connection),
            answers,
            reading,
            asking: Box::pin(async move {
                ask(writing).await?;
                // The peer keeps its side open.
                std::future::pending().await
            }),
        }
    }

    // Both sides run a turn; neither may end.
    async fn turn(&mut self) {
        tokio::task::yield_now().await;
        assert!(futures::poll!(self.asking.as_mut()).is_pending());
        if let std::task::Poll::Ready(ended) = futures::poll!(self.connection.as_mut()) {
            panic!("the connection ended: {:?}", ended.err());
        }
    }

    /// Runs until `bytes` of answers wait to be written.
    pub(crate) async fn until_held(&mut self, bytes: usize) {
        while self.answers.held() < bytes {
            self.turn().await;
        }
    }

    /// Runs until the connection reads the peer no further: the answers
    /// waiting are never more than the limit and what one message, whose
    /// answers count `one`, adds.
    pub(crate) async fn until_shut(&mut self, one: usize) {
        use crate::peer_connection::ANSWER_BACKLOG_LIMIT;
        self.until_held(ANSWER_BACKLOG_LIMIT).await;
        for _ in 0..100 {
            self.turn().await;
        }
        assert!(self.answers.held() >= ANSWER_BACKLOG_LIMIT);
        let most = self.answers.most();
        assert!(most < ANSWER_BACKLOG_LIMIT + one, "{most} bytes waited");
    }

    /// The peer reads now, until it was sent `replies` frames equal to
    /// `reply`, and `aside` runs meanwhile. The backlog is empty after.
    pub(crate) async fn read_replies(
        &mut self,
        replies: usize,
        reply: &[u8],
        aside: impl Future<Output = std::convert::Infallible>,
    ) {
        let Self {
            connection,
            reading,
            asking,
            ..
        } = self;
        let read = async {
            // Our handshake first, then frames.
            let mut handshake = [0; 68];
            tokio::io::AsyncReadExt::read_exact(reading, &mut handshake)
                .await
                .unwrap();
            let mut got = 0;
            while got < replies {
                let len = tokio::io::AsyncReadExt::read_u32(reading).await.unwrap();
                let mut frame = vec![0; len as usize];
                tokio::io::AsyncReadExt::read_exact(reading, &mut frame)
                    .await
                    .unwrap();
                got += usize::from(frame == reply);
            }
        };
        tokio::select! {
            ended = connection => panic!("the connection ended: {:?}", ended.err()),
            asked = asking => panic!("the peer's side ended: {asked:?}"),
            never = aside => match never {},
            () = read => {}
        }
        while self.answers.held() > 0 {
            self.turn().await;
        }
    }

    /// The peer reads whatever it is sent, until `done` holds and the backlog
    /// is empty.
    pub(crate) async fn read_until(&mut self, done: impl Fn() -> bool) {
        let mut sink = vec![0; 1 << 16];
        while !done() || self.answers.held() > 0 {
            self.turn().await;
            let read = tokio::io::AsyncReadExt::read(&mut self.reading, &mut sink);
            if let Some(read) = futures::FutureExt::now_or_never(read) {
                assert!(read.unwrap() > 0, "our side closed");
            }
        }
    }

    /// The peer reads whatever it is sent, until the connection ends.
    pub(crate) async fn read_to_the_end(self) -> crate::Result<R> {
        let Self {
            connection,
            mut reading,
            asking,
            ..
        } = self;
        let read = async {
            let mut sink = tokio::io::sink();
            let _ = tokio::io::copy(&mut reading, &mut sink).await;
            std::future::pending::<()>().await;
        };
        tokio::select! {
            ended = connection => ended,
            asked = asking => panic!("the peer's side ended: {asked:?}"),
            () = read => unreachable!(),
        }
    }
}

/// `message` as a peer that gave us our own extension ids writes it, `n`
/// times over.
pub(crate) fn frames_of(message: &crate::peer_protocol::Message<'_>, n: usize) -> Vec<u8> {
    let mut frame = vec![0; 1 << 12];
    let len = message
        .serialize(
            &mut frame,
            &crate::peer_protocol::extended::PeerExtendedMessageIds::ours,
        )
        .unwrap();
    frame[..len].repeat(n)
}

/// A metadata hook the test answers: what the fetch learned comes on the
/// receiver, and the hook returns what is sent on the sender. A dropped
/// sender fails the add.
pub(crate) fn gated_hook() -> (
    crate::MetadataHook,
    tokio::sync::oneshot::Receiver<crate::FetchedMetadata>,
    tokio::sync::oneshot::Sender<anyhow::Result<crate::AfterMetadata>>,
) {
    let (learned_tx, learned_rx) = tokio::sync::oneshot::channel();
    let (answer_tx, answer_rx) = tokio::sync::oneshot::channel();
    let hook: crate::MetadataHook = Box::new(move |learned| {
        Box::pin(async move {
            let _ = learned_tx.send(learned);
            answer_rx
                .await
                .unwrap_or_else(|_| Err(anyhow::anyhow!("the test let go of the hook")))
        })
    });
    (hook, learned_rx, answer_tx)
}

/// A metadata hook that answers `after` at once.
pub(crate) fn answering_hook(after: crate::AfterMetadata) -> crate::MetadataHook {
    Box::new(move |_| Box::pin(async move { Ok(after) }))
}

/// The kernel sockets of a session bound to no device.
pub(crate) fn sockets() -> KernelSockets {
    KernelSockets::new(None).expect("kernel sockets on no device")
}

/// The kernel factory, shared.
pub(crate) fn socket_factory() -> std::sync::Arc<dyn crate::network::SocketFactory> {
    std::sync::Arc::new(sockets())
}

/// A session's default options, over the kernel's sockets.
pub(crate) fn session_options() -> crate::SessionOptions {
    crate::SessionOptions::new(socket_factory())
}

/// A datagram socket bound at `addr`.
pub(crate) async fn udp(addr: impl Into<SocketAddr>) -> Arc<dyn DatagramSocket> {
    let addr = addr.into();
    sockets()
        .bind_udp(addr)
        .await
        .unwrap_or_else(|e| panic!("binding a datagram socket at {addr}: {e}"))
}

/// A datagram socket bound at `addr`, or why it is not.
pub(crate) async fn udp_at(addr: SocketAddr) -> io::Result<Arc<dyn DatagramSocket>> {
    sockets().bind_udp(addr).await
}

/// A datagram socket on an ephemeral loopback port.
pub(crate) async fn loopback_udp() -> Arc<dyn DatagramSocket> {
    udp((Ipv4Addr::LOCALHOST, 0)).await
}

/// [`loopback_udp`], as the kernel socket it is, for a test that reads
/// only what has already arrived.
pub(crate) fn loopback_kernel_udp() -> Arc<crate::network::KernelUdp> {
    sockets()
        .bind_kernel_udp((Ipv4Addr::LOCALHOST, 0).into())
        .expect("binding a loopback datagram socket")
}

/// [`loopback_udp`], from a caller that cannot wait: the kernel factory
/// binds at once, inside the caller's runtime.
pub(crate) fn loopback_udp_now() -> Arc<dyn DatagramSocket> {
    use futures::FutureExt;
    sockets()
        .bind_udp((Ipv4Addr::LOCALHOST, 0).into())
        .now_or_never()
        .expect("the kernel factory binds at once")
        .expect("binding a loopback datagram socket")
}

/// A stream connection to `addr`, as its two halves.
pub(crate) async fn tcp(
    addr: impl Into<SocketAddr>,
) -> io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)> {
    sockets().connect_tcp(addr.into()).await
}

/// The client `builder` makes, from the routing layer's direct egress.
pub(crate) fn build(builder: reqwest::ClientBuilder) -> anyhow::Result<reqwest::Client> {
    Ok(weaver_tunnel::test_support::http_client::direct_client(
        builder,
    )?)
}

/// The client of `shape` for `target`, from `builder`: one held to a
/// target follows no redirect, and dials the target's host at the target's
/// addresses only.
pub(crate) fn client(
    builder: reqwest::ClientBuilder,
    target: Option<HttpTarget<'_>>,
    shape: &ClientShape,
) -> anyhow::Result<reqwest::Client> {
    let Some(target) = target else {
        return build(shape.apply(builder)?);
    };
    let builder = shape.apply(builder.redirect(reqwest::redirect::Policy::none()))?;
    // An address in the URL is dialed as it is.
    if target.host.parse::<IpAddr>().is_ok() || target.addrs.is_empty() {
        return build(builder);
    }
    Ok(weaver_tunnel::test_support::http_client::pinned_client(
        builder,
        target.host,
        target.port,
        target.addrs,
    )?)
}

/// Where a request to `to` leaves on a loopback route: a loopback address
/// from itself; anything else through a proxy, since the route reaches no
/// other.
pub(crate) fn loopback_egress(to: SocketAddr) -> Egress {
    if to.ip().is_loopback() {
        Egress::From(to.ip())
    } else {
        Egress::Proxied
    }
}

type Key = (String, u16, Vec<IpAddr>, ClientShape);

/// A session's clients on a loopback route, each from `base`: one per
/// target and shape, built once and handed back each time it is asked
/// again; its port mapper's socket from the kernel sockets.
pub(crate) struct Loopback<F = fn() -> reqwest::ClientBuilder> {
    base: F,
    kept: Mutex<HashMap<Key, reqwest::Client>>,
}

fn no_proxy() -> reqwest::ClientBuilder {
    reqwest::Client::builder().no_proxy()
}

impl Default for Loopback {
    fn default() -> Self {
        Self::with(no_proxy as fn() -> reqwest::ClientBuilder)
    }
}

impl<F> Loopback<F>
where
    F: Fn() -> reqwest::ClientBuilder + Send + Sync + 'static,
{
    pub(crate) fn with(base: F) -> Self {
        Self {
            base,
            kept: Mutex::default(),
        }
    }
}

/// [`Loopback::default`], shared.
pub(crate) fn loopback() -> Arc<dyn HttpClients> {
    Arc::new(Loopback::default())
}

impl<F> HttpClients for Loopback<F>
where
    F: Fn() -> reqwest::ClientBuilder + Send + Sync + 'static,
{
    fn i2p(&self) -> Option<std::sync::Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }

    fn client(
        &self,
        target: Option<HttpTarget<'_>>,
        shape: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        let key = target.map_or_else(
            || (String::new(), 0, Vec::new(), shape.clone()),
            |t| (t.host.to_owned(), t.port, t.addrs.to_vec(), shape.clone()),
        );
        let mut kept = self.kept.lock().unwrap();
        if let Some(client) = kept.get(&key) {
            return Ok(client.clone());
        }
        let built = client((self.base)(), target, shape)?;
        kept.insert(key, built.clone());
        Ok(built)
    }

    fn egress(&self, to: SocketAddr) -> Egress {
        loopback_egress(to)
    }

    fn gateway_socket<'a>(
        &'a self,
        local: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async move { sockets().bind_udp(local).await })
    }
}

/// Open and drop a stream connection to `addr` from outside any runtime:
/// what wakes a blocking accept loop a test serves from.
pub(crate) fn knock(addr: SocketAddr) {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime to knock from");
        let _ = runtime.block_on(tcp(addr));
    })
    .join()
    .expect("the knock");
}
