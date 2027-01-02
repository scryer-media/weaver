// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P peers: dialled and accepted through the route's I2P leg,
//! never by the engine itself. A peer is named by its
//! [`PeerHandle::I2p`] in the session's peer book, which holds the hash of
//! its destination.
//!
//! - A dial is made only while the session has a destination of its own.
//! - A link to or from our own destination is dropped (libtorrent 2.0
//!   `peer_list::add_i2p_peer` never lists it, src/peer_list.cpp:709-713).
//! - A link lives only as long as the destination it was made under: a new
//!   one (a new generation of [`Local`]) ends every link of
//!   the one before.
//! - What the peer model does with an I2P peer (not saved, never gossiped
//!   over ut_pex, never holepunched, outside the IP filter and the
//!   per-host limits) is its [`crate::peer_handle::Standing`] row.

pub(crate) mod dht;
#[cfg(test)]
pub(crate) mod fake;
pub(crate) mod reply;
mod session;
pub(crate) mod udp;

use session::I2pSession;
pub(crate) use session::Local;

use std::io::{self, IoSliceMut};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::watch;
use tracing::debug;
use url::Url;

use crate::Error;
use crate::network::DestHash;
use crate::peer_book::{Endpoint, PeerBook};
use crate::peer_handle::{Network, PeerHandle};
use crate::stream_connect::{ConnectionKind, Link, PeerTransport, Tally, Transports};
use crate::tracker::{AnnounceArgs, AnnounceContribution, TrackerPeer, on_i2p};
use crate::type_aliases::BoxAsyncReadVectored;
use crate::vectored_traits::AsyncReadVectored;

/// The least interval a tracker on I2P is announced to at, over HTTP or
/// UDP: i2psnark's (TrackerClient.java:88,963,1006;
/// UDPTrackerClient.java:87,538-539). A longer interval or min interval
/// the tracker gives is waited out; i2psnark's longest for a UDP tracker,
/// 8 hours (UDPTrackerClient.java:88), is not taken.
pub(crate) const TRACKER_MIN_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(15 * 60);

/// The session's I2P transport: its outgoing links, and the acceptor of
/// its incoming ones.
pub(crate) struct I2pTransport {
    session: I2pSession,
    book: Arc<PeerBook>,
    local: watch::Receiver<Option<Local>>,
    udp: udp::UdpTrackers,
    dht: Arc<dht::lookups::I2pDht>,
}

impl std::fmt::Debug for I2pTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("I2pTransport")
            .field("local", &*self.local.borrow())
            .finish_non_exhaustive()
    }
}

impl I2pTransport {
    pub(crate) fn new(
        leg: Arc<dyn weaver_tunnel::i2p::I2pLeg>,
        book: Arc<PeerBook>,
        keep: Option<dht::lookups::KeepOn>,
    ) -> Self {
        let udp = udp::UdpTrackers::new(Arc::clone(&leg));
        let session = I2pSession::new(Arc::clone(&leg));
        let local = session.local();
        let dht = Arc::new(dht::lookups::I2pDht::new(
            leg,
            local.clone(),
            crate::tracker::tracker_comms_udp::system_random(),
            keep,
        ));
        Self {
            session,
            book,
            local,
            udp,
            dht,
        }
    }

    /// The leg's DHT.
    pub(crate) fn dht(&self) -> &Arc<dht::lookups::I2pDht> {
        &self.dht
    }

    /// The destination hash of the I2P peer `peer`, as the book holds it.
    pub(crate) fn hash_of(&self, peer: PeerHandle) -> Option<DestHash> {
        match self.book.endpoint(peer)? {
            Endpoint::I2p(hash) => Some(hash),
        }
    }

    /// This side of the session now.
    pub fn local(&self) -> Option<Local> {
        self.local.borrow().clone()
    }

    /// Waits until this side of the session has no destination.
    #[cfg(test)]
    pub(crate) async fn no_local(&self) {
        let _ = self.local.clone().wait_for(Option::is_none).await;
    }

    /// The handle of the peer at `hash`, entered in the book; None for our
    /// own destination, and when the book has no room.
    pub fn intern(&self, hash: DestHash) -> Option<PeerHandle> {
        if self.local.borrow().as_ref().is_some_and(|l| l.hash == hash) {
            return None;
        }
        self.book.intern(Endpoint::I2p(hash))
    }

    /// What the book holds for `handle`.
    #[cfg(test)]
    pub fn book_endpoint(&self, handle: PeerHandle) -> Option<Endpoint> {
        self.book.endpoint(handle)
    }

    /// The acceptor of the links peers open to our destination.
    pub fn acceptor(self: &Arc<Self>) -> I2pAcceptor {
        I2pAcceptor(Arc::clone(self))
    }

    // A link over `read` and `write`, ended with the destination it was made
    // under.
    fn link(
        &self,
        peer: PeerHandle,
        generation: u64,
        read: BoxAsyncReadVectored,
        write: crate::type_aliases::BoxAsyncWrite,
    ) -> Link {
        let read = Box::new(Generational::new(read, self.local.clone(), generation));
        Link::new(ConnectionKind::I2p, peer, read, write, None)
    }
}

impl PeerTransport for I2pTransport {
    // An I2P peer, while we have a destination to dial from.
    fn may_dial(&self, to: PeerHandle, _transports: Transports) -> bool {
        to.network() == Some(Network::I2p) && self.local.borrow().is_some()
    }

    fn ready(&self) -> bool {
        self.local.borrow().is_some()
    }

    fn dial<'a>(
        &'a self,
        to: PeerHandle,
        tally: Tally<'a>,
    ) -> BoxFuture<'a, crate::Result<Option<Link>>> {
        Box::pin(async move {
            let Some(Endpoint::I2p(hash)) = self.book.endpoint(to) else {
                return Ok(None);
            };
            let Some(local) = self.local() else {
                return Ok(None);
            };
            if local.hash == hash {
                return Err(Error::ConnectingToOurselves);
            }
            let (caller, first) = (tally.caller(), tally.first());
            let (read, write) = tally
                .count(self.session.connect(hash, caller, first))
                .await
                .map_err(Error::I2pConnect)?;
            debug!(%to, "connected over I2P");
            Ok(Some(self.link(to, local.generation, read, write)))
        })
    }
}

/// What the transport tells I2P trackers: our destination as `ip`, after
/// the shape's own arguments, unescaped, read afresh for each announce
/// (libtorrent 2.0.15 `http_tracker_connection::start`,
/// src/http_tracker_connection.cpp:173-185). An announce to one goes out
/// only while we have a destination, and one that came due without waits
/// for it. Any other tracker is told a new destination at its next
/// announce, as libtorrent tells it (`session_impl::on_i2p_open` announces
/// nothing). The 32-byte hashes such a tracker names are entered in the
/// peer book here.
impl AnnounceContribution for I2pTransport {
    fn carries(&self, tracker: &Url) -> bool {
        on_i2p(tracker) && self.local.borrow().is_some()
    }

    fn takes(&self, tracker: &Url) -> bool {
        on_i2p(tracker)
    }

    fn http_args(&self, tracker: &Url, args: &mut AnnounceArgs<'_>) {
        if !on_i2p(tracker) {
            return;
        }
        if let Some(local) = &*self.local.borrow() {
            args.push_raw("ip", &format!("{}.i2p", local.destination));
        }
    }

    fn handle(&self, peer: TrackerPeer) -> Option<PeerHandle> {
        match peer {
            TrackerPeer::I2p(hash) => self.intern(hash),
            // An address is the IP transports' to take.
            TrackerPeer::Addr(_) => None,
        }
    }

    fn udp(&self) -> Option<&udp::UdpTrackers> {
        Some(&self.udp)
    }

    fn i2p_ready(&self) -> BoxFuture<'_, ()> {
        let mut local = self.local.clone();
        Box::pin(async move {
            if local.wait_for(Option::is_some).await.is_err() {
                // The session ended: no destination comes.
                std::future::pending::<()>().await;
            }
        })
    }
}

/// Takes the links peers open to our destination.
pub(crate) struct I2pAcceptor(Arc<I2pTransport>);

impl crate::listen::Accept for I2pAcceptor {
    const KIND: ConnectionKind = ConnectionKind::I2p;

    async fn accept(&self) -> anyhow::Result<Link> {
        loop {
            let ((read, write), from) = self.0.session.accept().await?;
            let Some(local) = self.0.local() else {
                debug!("an I2P link came with no destination of ours; closing it");
                continue;
            };
            let Some(peer) = self.0.intern(from) else {
                debug!("closing an I2P link from ourselves, or past the peer book's bound");
                continue;
            };
            return Ok(self.0.link(peer, local.generation, read, write));
        }
    }
}

/// A link's reading half, which ends once the session's destination is no
/// longer the one it was made under.
struct Generational {
    inner: BoxAsyncReadVectored,
    ended: BoxFuture<'static, ()>,
}

impl Generational {
    fn new(
        inner: BoxAsyncReadVectored,
        mut local: watch::Receiver<Option<Local>>,
        generation: u64,
    ) -> Self {
        let ended = Box::pin(async move {
            let _ = local
                .wait_for(|l| l.as_ref().map(|l| l.generation) != Some(generation))
                .await;
        });
        Self { inner, ended }
    }

    fn ended(&mut self, cx: &mut Context<'_>) -> bool {
        self.ended.as_mut().poll(cx).is_ready()
    }
}

fn gone() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, DestinationGone)
}

impl AsyncRead for Generational {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.ended(cx) {
            return Poll::Ready(Err(gone()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncReadVectored for Generational {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.ended(cx) {
            return Poll::Ready(Err(gone()));
        }
        Pin::new(&mut self.inner).poll_read_vectored(cx, vec)
    }

    fn set_read_mark(&mut self, bytes: usize) {
        self.inner.set_read_mark(bytes);
    }
}

#[cfg(test)]
mod tests;

/// The I2P destination a link was made under ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the I2P destination the link was made under is gone")]
struct DestinationGone;
