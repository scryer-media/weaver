// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a test torrent's session rides and writes to: the path's sockets,
// watched for how each peer answered, and a store that keeps only the pieces
// the test fetches, in memory and within a bound.

use std::collections::{BTreeSet, HashMap};
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::watch;
use weaver_torrent::core::lengths::ValidPieceIndex;
use weaver_torrent::network::{
    AsyncReadVectored, BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DatagramSocket, I2pLeg,
    TcpRoom,
};
use weaver_torrent::storage::{
    BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage,
};
use weaver_torrent::{ManagedTorrentShared, SocketFactory, StreamListener, TorrentMetadata};
use weaver_tunnel::pipe::DialError;
use weaver_tunnel::resolution::Replicate as _;

use crate::proxies::Held;
use crate::torrents::net::NotDialed;

// A peer that sent this much answered the handshake.
const HANDSHAKE_LEN: u64 = 68;
// The most peer errors kept for the report.
const ERRORS_KEPT: usize = 8;

// What the test's session asked of its pieces that it does not keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum HeldFault {
    #[error("no file {0}")]
    NoFile(usize),
    #[error("piece {0} is not held")]
    NotHeld(u32),
    #[error("piece {0} is not wanted")]
    NotWanted(u32),
}

// Why a peer the test dialled never answered the handshake.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum PeerFault {
    #[error("{peer}: {fault}")]
    NotReached {
        peer: SocketAddr,
        fault: PeerDialFault,
    },
    #[error("{peer}: closed before the handshake ({read} bytes)")]
    Closed { peer: SocketAddr, read: u64 },
}

// Why a dial to a peer failed. The dial's own error goes back to the session.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(super) enum PeerDialFault {
    // The route did not carry it.
    #[error("{0}")]
    Route(Held<DialError>),
    // The socket failed under it.
    #[error("{0}")]
    Socket(Held<io::Error>),
}

impl PeerDialFault {
    fn of(error: &io::Error) -> Self {
        match error
            .get_ref()
            .and_then(|cause| cause.downcast_ref::<NotDialed>())
        {
            Some(NotDialed(route)) => Self::Route(route.clone()),
            None => Self::Socket(Held::new(error.replicate())),
        }
    }
}

// What the session's sockets saw, read by the test as it decides.
pub(super) struct Watched {
    wake: watch::Sender<u64>,
    dials: AtomicUsize,
    // Dials that ended: refused, closed before answering, or answered.
    settled: AtomicUsize,
    answered: AtomicUsize,
    inbound: AtomicUsize,
    errors: Mutex<Vec<PeerFault>>,
}

impl Watched {
    pub(super) fn new() -> Self {
        Self {
            wake: watch::channel(0).0,
            dials: AtomicUsize::new(0),
            settled: AtomicUsize::new(0),
            answered: AtomicUsize::new(0),
            inbound: AtomicUsize::new(0),
            errors: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<u64> {
        self.wake.subscribe()
    }

    pub(super) fn wake(&self) {
        self.wake.send_modify(|revision| *revision += 1);
    }

    pub(super) fn dials(&self) -> usize {
        self.dials.load(Ordering::Acquire)
    }

    pub(super) fn settled(&self) -> usize {
        self.settled.load(Ordering::Acquire)
    }

    pub(super) fn answered(&self) -> usize {
        self.answered.load(Ordering::Acquire)
    }

    pub(super) fn inbound(&self) -> usize {
        self.inbound.load(Ordering::Acquire)
    }

    pub(super) fn errors(&self) -> Vec<PeerFault> {
        self.errors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn error(&self, error: PeerFault) {
        let mut errors = self.errors.lock().unwrap_or_else(PoisonError::into_inner);
        if errors.len() < ERRORS_KEPT && !errors.contains(&error) {
            errors.push(error);
        }
    }
}

// The sockets of the test session's leg, every connection watched.
pub(super) struct ProbeSockets {
    inner: Arc<dyn SocketFactory>,
    watched: Arc<Watched>,
}

impl ProbeSockets {
    pub(super) fn new(inner: Arc<dyn SocketFactory>, watched: Arc<Watched>) -> Self {
        Self { inner, watched }
    }

    fn watch(&self, listener: Box<dyn StreamListener>) -> Box<dyn StreamListener> {
        Box::new(WatchedListener {
            listener,
            watched: self.watched.clone(),
        })
    }
}

impl SocketFactory for ProbeSockets {
    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(async move {
            self.watched.dials.fetch_add(1, Ordering::AcqRel);
            match self.inner.connect_tcp(addr).await {
                Ok((read, write)) => Ok(Arc::new(Connection {
                    peer: addr,
                    outgoing: true,
                    read: AtomicU64::new(0),
                    watched: self.watched.clone(),
                })
                .wrap(read, write)),
                Err(error) => {
                    self.watched.error(PeerFault::NotReached {
                        peer: addr,
                        fault: PeerDialFault::of(&error),
                    });
                    self.watched.settled.fetch_add(1, Ordering::AcqRel);
                    self.watched.wake();
                    Err(error)
                }
            }
        })
    }

    // The leg's own looks, so the test session's dials fall back to uTP
    // and press for room as any session's on the route do.
    fn tcp_room(&self) -> TcpRoom {
        self.inner.tcp_room()
    }

    fn datagram_room(&self) -> bool {
        self.inner.datagram_room()
    }

    fn listen_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        Box::pin(async move {
            let listener = self.inner.listen_tcp(addr).await?;
            Ok(self.watch(listener))
        })
    }

    // The leg's peer listener, on the port its transport forwards, as a
    // route's session's is.
    fn listen_peers_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        Box::pin(async move {
            let listener = self.inner.listen_peers_tcp(addr).await?;
            Ok(self.watch(listener))
        })
    }

    fn source_toward(&self, to: SocketAddr) -> Option<io::Result<IpAddr>> {
        self.inner.source_toward(to)
    }

    fn ipv6_sources(&self) -> Option<io::Result<weaver_torrent::Ipv6Sources>> {
        self.inner.ipv6_sources()
    }

    fn gateway_socket<'a>(
        &'a self,
        local: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.inner.gateway_socket(local)
    }

    // The leg's own I2P endpoint, the one way its I2P peers are reached.
    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        self.inner.i2p()
    }

    fn bind_udp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.inner.bind_udp(addr)
    }

    fn bind_buffered_udp<'a>(
        &'a self,
        addr: SocketAddr,
        receive_buffer: usize,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.inner.bind_buffered_udp(addr, receive_buffer)
    }

    fn bind_utp<'a>(
        &'a self,
        addr: SocketAddr,
        receive_buffer: usize,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.inner.bind_utp(addr, receive_buffer)
    }
}

// The leg's listener, every peer it takes in counted.
struct WatchedListener {
    listener: Box<dyn StreamListener>,
    watched: Arc<Watched>,
}

impl StreamListener for WatchedListener {
    fn local_addr(&self) -> SocketAddr {
        self.listener.local_addr()
    }

    fn accept<'a>(
        &'a self,
    ) -> BoxFuture<'a, io::Result<(SocketAddr, BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(async move {
            let (peer, read, write) = self.listener.accept().await?;
            self.watched.inbound.fetch_add(1, Ordering::AcqRel);
            self.watched.wake();
            let state = Arc::new(Connection {
                peer,
                outgoing: false,
                read: AtomicU64::new(0),
                watched: self.watched.clone(),
            });
            let (read, write) = state.wrap(read, write);
            Ok((peer, read, write))
        })
    }
}

// One peer connection as the test sees it: what it read, to tell whether
// the peer answered. What it sends is the engine's to count.
struct Connection {
    peer: SocketAddr,
    outgoing: bool,
    read: AtomicU64,
    watched: Arc<Watched>,
}

impl Connection {
    fn wrap(
        self: &Arc<Self>,
        read: BoxAsyncReadVectored,
        write: BoxAsyncWrite,
    ) -> (BoxAsyncReadVectored, BoxAsyncWrite) {
        (
            Box::new(WatchedRead {
                inner: read,
                connection: self.clone(),
            }),
            write,
        )
    }

    fn on_read(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let before = self.read.fetch_add(bytes as u64, Ordering::AcqRel);
        if self.outgoing && before < HANDSHAKE_LEN && before + bytes as u64 >= HANDSHAKE_LEN {
            self.watched.answered.fetch_add(1, Ordering::AcqRel);
            self.watched.settled.fetch_add(1, Ordering::AcqRel);
            self.watched.wake();
        }
    }
}

impl Drop for Connection {
    // A dial that never answered settles as it closes.
    fn drop(&mut self) {
        let read = *self.read.get_mut();
        if self.outgoing && read < HANDSHAKE_LEN {
            self.watched.error(PeerFault::Closed {
                peer: self.peer,
                read,
            });
            self.watched.settled.fetch_add(1, Ordering::AcqRel);
            self.watched.wake();
        }
    }
}

struct WatchedRead {
    inner: BoxAsyncReadVectored,
    connection: Arc<Connection>,
}

impl AsyncRead for WatchedRead {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = polled {
            self.connection.on_read(buf.filled().len() - before);
        }
        polled
    }
}

impl AsyncReadVectored for WatchedRead {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_read_vectored(cx, vec);
        if let Poll::Ready(Ok(read)) = polled {
            self.connection.on_read(read);
        }
        polled
    }
}

// The pieces a test fetches, held in memory and nothing else. A write to
// any other piece is refused. Verified pieces are held up to `keep` bytes;
// one verified past that is let go, so a long pull stays bounded.
#[derive(Clone)]
pub(super) struct PieceStore {
    wanted: Arc<[u32]>,
    keep: u64,
    // The verified pieces held, and their bytes.
    held: Arc<Mutex<(BTreeSet<u32>, u64)>>,
    // Told the bytes of each block as it is written.
    written: Option<Arc<dyn Fn(u64) + Send + Sync>>,
    verified: watch::Sender<usize>,
    // When the first wanted piece was verified, before any peer heard of it.
    verified_at: Arc<Mutex<Option<tokio::time::Instant>>>,
    pieces: Arc<Mutex<HashMap<u32, Box<[u8]>>>>,
}

impl PieceStore {
    pub(super) fn new(wanted: Vec<u32>) -> Self {
        Self {
            wanted: wanted.into(),
            keep: u64::MAX,
            held: Arc::default(),
            written: None,
            verified: watch::channel(0).0,
            verified_at: Arc::default(),
            pieces: Arc::default(),
        }
    }

    // Hold at most `keep` bytes of verified pieces.
    pub(super) fn keeping(self, keep: u64) -> Self {
        Self { keep, ..self }
    }

    // Tell `written` the bytes of each block as it is written.
    pub(super) fn counting(self, written: impl Fn(u64) + Send + Sync + 'static) -> Self {
        Self {
            written: Some(Arc::new(written)),
            ..self
        }
    }

    pub(super) fn wanted(&self) -> &[u32] {
        &self.wanted
    }

    // The verified pieces held.
    pub(super) fn held(&self) -> Vec<u32> {
        self.held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .0
            .iter()
            .copied()
            .collect()
    }

    // A store with the pieces this one holds, wanting nothing more.
    pub(super) fn holding(&self) -> Self {
        let held = self
            .held
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        Self {
            wanted: held.0.iter().copied().collect(),
            keep: u64::MAX,
            held: Arc::new(Mutex::new(held)),
            written: None,
            verified: watch::channel(0).0,
            verified_at: Arc::default(),
            pieces: self.pieces.clone(),
        }
    }

    // How many wanted pieces have been verified.
    pub(super) fn verified(&self) -> watch::Receiver<usize> {
        self.verified.subscribe()
    }

    pub(super) fn verified_at(&self) -> Option<tokio::time::Instant> {
        *self
            .verified_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn factory(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

impl StorageFactory for PieceStore {
    type Storage = HeldPieces;

    fn create(
        &self,
        _shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<HeldPieces> {
        let lengths = *metadata.lengths();
        Ok(HeldPieces {
            store: self.clone(),
            piece_length: u64::from(lengths.default_piece_length()),
            lengths: self
                .wanted
                .iter()
                .filter_map(|index| {
                    lengths
                        .validate_piece_index(*index)
                        .map(|valid| (*index, lengths.piece_length(valid) as usize))
                })
                .collect(),
            offsets: metadata
                .file_infos
                .iter()
                .map(|file| file.offset_in_torrent)
                .collect(),
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

pub(super) struct HeldPieces {
    store: PieceStore,
    piece_length: u64,
    // Each wanted piece's length.
    lengths: HashMap<u32, usize>,
    // Each file's offset in the torrent.
    offsets: Vec<u64>,
}

impl HeldPieces {
    // Call `each` with every piece span `len` bytes at `offset` in `file`
    // cover: the piece, the offset in it, and the range of the caller's buffer.
    fn spans(
        &self,
        file: usize,
        offset: u64,
        len: usize,
        mut each: impl FnMut(u32, usize, std::ops::Range<usize>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let Some(start) = self.offsets.get(file) else {
            return Err(HeldFault::NoFile(file).into());
        };
        let mut at = start + offset;
        let mut done = 0usize;
        while done < len {
            let piece = u32::try_from(at / self.piece_length)?;
            let within = (at % self.piece_length) as usize;
            let take = ((self.piece_length as usize) - within).min(len - done);
            each(piece, within, done..done + take)?;
            done += take;
            at += take as u64;
        }
        Ok(())
    }
}

impl TorrentStorage for HeldPieces {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let pieces = self
            .store
            .pieces
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.spans(file_id, offset, buf.len(), |piece, within, range| {
            let Some(held) = pieces.get(&piece) else {
                return Err(HeldFault::NotHeld(piece).into());
            };
            buf[range.clone()].copy_from_slice(&held[within..within + range.len()]);
            Ok(())
        })
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let mut pieces = self
            .store
            .pieces
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.spans(file_id, offset, buf.len(), |piece, within, range| {
            let Some(length) = self.lengths.get(&piece) else {
                return Err(HeldFault::NotWanted(piece).into());
            };
            let held = pieces
                .entry(piece)
                .or_insert_with(|| vec![0; *length].into_boxed_slice());
            held[within..within + range.len()].copy_from_slice(&buf[range]);
            Ok(())
        })?;
        drop(pieces);
        if let Some(written) = &self.store.written {
            written(buf.len() as u64);
        }
        Ok(())
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            store: self.store.clone(),
            piece_length: self.piece_length,
            lengths: self.lengths.clone(),
            offsets: self.offsets.clone(),
        }))
    }

    fn on_piece_completed(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        let piece = piece.get();
        let Some(length) = self.lengths.get(&piece) else {
            return Ok(());
        };
        {
            let mut held = self
                .store
                .held
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let length = *length as u64;
            if held.1 + length <= self.store.keep {
                if held.0.insert(piece) {
                    held.1 += length;
                }
            } else {
                self.store
                    .pieces
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&piece);
            }
        }
        self.store
            .verified_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(tokio::time::Instant::now);
        self.store.verified.send_modify(|verified| *verified += 1);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use weaver_torrent::network::{KernelSockets, Resolved, Resolver};
    use weaver_tunnel::pipe::{DialError, Dialed, Dialer, Resolution, Target};

    use super::*;

    // A path whose naming answers one address, noting each name it is
    // asked.
    #[derive(Default)]
    struct Path(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl Dialer for Path {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            Err(DialError::Skipped(weaver_tunnel::Skip::NamesOnly))
        }
        async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
            self.0.lock().unwrap().push(host.into());
            Ok(Resolution::Addresses(vec![IpAddr::from([192, 0, 2, 3])]))
        }
        fn budget(&self) -> std::time::Duration {
            std::time::Duration::from_secs(60)
        }
        fn describe(&self) -> String {
            "path".into()
        }
    }

    // A test torrent's names resolve on the path it tests, by the path's
    // naming, as a session's do on its leg.
    #[tokio::test]
    async fn a_probe_resolves_names_on_its_path() {
        let path = Arc::new(Path::default());
        let resolver = crate::torrents::net::LegNames(path.clone());
        assert_eq!(
            resolver.resolve("tracker.test", 6969).await.unwrap(),
            Resolved::Addresses(vec![SocketAddr::from(([192, 0, 2, 3], 6969))])
        );
        assert_eq!(*path.0.lock().unwrap(), ["tracker.test"]);
    }

    // A leg whose TCP share is held by others and whose datagram sockets
    // are all taken.
    struct Held(Arc<()>);

    impl SocketFactory for Held {
        // The leg reaches no I2P.
        fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
            None
        }
        fn tcp_room(&self) -> TcpRoom {
            TcpRoom::Crowded(weaver_torrent::network::TcpWant::new(self.0.clone()))
        }
        fn datagram_room(&self) -> bool {
            false
        }
        fn connect_tcp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            Box::pin(async { Err(io::Error::other("no dial in this test")) })
        }
        fn listen_tcp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
            Box::pin(async { Err(io::Error::other("no listener in this test")) })
        }
        fn bind_udp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
            Box::pin(async { Err(io::Error::other("no socket in this test")) })
        }
    }

    // The test session looks at its leg's shares as any session does: a
    // TCP dial finds the room the leg finds, with the leg's want, and no
    // datagram socket is bound past the leg's share.
    #[test]
    fn a_probe_takes_its_legs_shares() {
        let want = Arc::new(());
        let sockets = ProbeSockets::new(Arc::new(Held(want.clone())), Arc::new(Watched::new()));
        let room = sockets.tcp_room();
        assert!(matches!(room, TcpRoom::Crowded(_)), "{room:?}");
        // Held by the test, the leg and the want the look handed out.
        assert_eq!(Arc::strong_count(&want), 3);
        drop(room);
        assert_eq!(Arc::strong_count(&want), 2);
        assert!(!sockets.datagram_room());
    }

    // An I2P leg: its endpoint, its peer listener and its routing answers,
    // each told apart from what a factory answers by default, and no
    // clearnet socket at all.
    struct I2pOnly {
        endpoint: Arc<dyn I2pLeg>,
    }

    struct Endpoint;

    #[async_trait::async_trait]
    impl I2pLeg for Endpoint {
        fn session_state(&self) -> watch::Receiver<weaver_tunnel::i2p::SessionState> {
            watch::channel(weaver_tunnel::i2p::SessionState::Down).1
        }
        fn capabilities(&self) -> weaver_tunnel::i2p::session::Capabilities {
            weaver_tunnel::i2p::session::Capabilities::default()
        }
        async fn open(
            &self,
            _: weaver_tunnel::i2p::Peer<'_>,
            _: u16,
            _: weaver_tunnel::i2p::session::Caller,
            _: weaver_tunnel::i2p::session::FirstBytes<'_>,
        ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
            Err(weaver_tunnel::pipe::DialError::I2p(
                weaver_tunnel::i2p::session::Fault::NoSession(
                    weaver_tunnel::i2p::session::NoSessionCause::NotOpened,
                ),
            ))
        }
        async fn listen(
            &self,
        ) -> Result<Box<dyn weaver_tunnel::pipe::InboundListener>, weaver_tunnel::TunnelError>
        {
            std::future::pending().await
        }
        async fn bind_datagrams(
            &self,
            _port: u16,
            _takes: weaver_tunnel::i2p::session::DatagramKinds,
        ) -> Result<Box<dyn weaver_tunnel::i2p::I2pDatagrams>, weaver_tunnel::pipe::DialError>
        {
            Err(weaver_tunnel::i2p::unsupported_datagrams())
        }
    }

    const NO_CLEARNET: &str = "an I2P leg has no clearnet socket";

    impl SocketFactory for I2pOnly {
        fn connect_tcp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            Box::pin(async { Err(io::Error::other(NO_CLEARNET)) })
        }
        fn listen_tcp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
            Box::pin(async { Err(io::Error::other(NO_CLEARNET)) })
        }
        fn listen_peers_tcp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
            Box::pin(async { Err(io::Error::other("the forwarded listener")) })
        }
        fn bind_udp<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
            Box::pin(async { Err(io::Error::other(NO_CLEARNET)) })
        }
        fn source_toward(&self, _: SocketAddr) -> Option<io::Result<IpAddr>> {
            Some(Err(io::Error::other(NO_CLEARNET)))
        }
        fn ipv6_sources(&self) -> Option<io::Result<weaver_torrent::Ipv6Sources>> {
            Some(Err(io::Error::other(NO_CLEARNET)))
        }
        fn gateway_socket<'a>(
            &'a self,
            _: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
            Box::pin(async { Err(io::Error::other(NO_CLEARNET)) })
        }
        fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
            Some(self.endpoint.clone())
        }
    }

    // A test session on an I2P leg gets the leg's own endpoint and each of
    // the leg's answers, never a socket or a route of a factory's default.
    #[tokio::test]
    async fn a_probe_on_an_i2p_leg_gets_the_legs_endpoint_and_no_clearnet_socket() {
        let endpoint: Arc<dyn I2pLeg> = Arc::new(Endpoint);
        let sockets = ProbeSockets::new(
            Arc::new(I2pOnly {
                endpoint: endpoint.clone(),
            }),
            Arc::new(Watched::new()),
        );
        assert!(Arc::ptr_eq(&sockets.i2p().unwrap(), &endpoint));
        let any = SocketAddr::from(([0, 0, 0, 0], 0));
        fn error<T>(result: io::Result<T>) -> String {
            result.err().unwrap().to_string()
        }
        assert_eq!(
            error(sockets.listen_peers_tcp(any).await),
            "the forwarded listener"
        );
        assert_eq!(error(sockets.connect_tcp(any).await), NO_CLEARNET);
        assert_eq!(error(sockets.listen_tcp(any).await), NO_CLEARNET);
        assert_eq!(error(sockets.bind_udp(any).await), NO_CLEARNET);
        assert_eq!(error(sockets.bind_utp(any, 1 << 20).await), NO_CLEARNET);
        assert_eq!(error(sockets.gateway_socket(any).await), NO_CLEARNET);
        assert_eq!(error(sockets.source_toward(any).unwrap()), NO_CLEARNET);
        assert_eq!(error(sockets.ipv6_sources().unwrap()), NO_CLEARNET);
    }

    // A peer the leg's listener takes in is counted, whichever sockets the
    // leg opens.
    #[tokio::test]
    async fn a_peer_taken_in_is_counted() {
        let watched = Arc::new(Watched::new());
        let sockets =
            ProbeSockets::new(Arc::new(KernelSockets::new(None).unwrap()), watched.clone());
        let listener = sockets
            .listen_tcp(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let (dialed, accepted) = tokio::join!(
            tokio::net::TcpStream::connect(listener.local_addr()),
            listener.accept()
        );
        dialed.unwrap();
        accepted.unwrap();
        assert_eq!(watched.inbound(), 1);
    }
}
