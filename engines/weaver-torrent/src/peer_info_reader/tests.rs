// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    collections::HashSet,
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use futures::FutureExt;
use parking_lot::Mutex;
use tokio::{
    io::{AsyncWriteExt, DuplexStream},
    sync::{mpsc, oneshot},
    time::Instant,
};

use super::{
    FetchDht, Fetched, Handler, MAX_METADATA_SIZE, MetadataFetch, REJECTED_WAIT, REQUEST_TIMEOUT,
    Requests, Shown, TorrentAndInfoBytes, read_metainfo_from_peer,
};
use crate::{
    buffers::{ByteBuf, ByteBufOwned},
    core::{
        constants::CHUNK_SIZE,
        hash_id::{Id20, InfoHashes},
    },
    dht::{DhtBuilder, DhtConfig, NamedDhtPorts},
    dht_utils::{MetadataPeers, ReadMetainfoResult, read_metainfo_from_peer_receiver},
    mse::EncryptionPolicy,
    network::{
        AsyncReadVectoredIntoCompat, BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture,
        DatagramSocket, SocketFactory, StreamListener,
    },
    peer_connection::{
        Answer, DEFAULT_HANDSHAKE_TIMEOUT, PeerConnection, PeerConnectionHandler,
        PeerConnectionOptions, PeerTx, WriterRequest,
    },
    peer_protocol::{
        Handshake, Message,
        extended::{
            ExtendedMessage, PeerExtendedMessageIds,
            handshake::ExtendedHandshake,
            ut_metadata::{UtMetadata, UtMetadataData},
        },
    },
    read_buf::ReadBuf,
    session::{CheckedIncomingConnection, FetchPhase},
    sha1w::{ISha1, Sha1},
    spawn_utils::BlockingSpawner,
    stream_connect::{ConnectionKind, StreamConnector, StreamConnectorArgs},
    test_support::{Flood, frames_of},
    torrent_state::live::{
        peers::{PeerList, PeerStates},
        tests::{HeldUdp, dict_bytes},
    },
};

/// The mock peers wait on us, never on the clock.
const NO_TIMEOUT: Duration = Duration::MAX;

/// Every dial reaches the test as the far end of an in-memory stream, so a
/// conversation runs on the paused clock. A datagram socket, which a
/// session's idle UDP tracker client holds, is bound on loopback.
pub(crate) struct Dialed(pub(crate) mpsc::UnboundedSender<(SocketAddr, DuplexStream)>);

impl SocketFactory for Dialed {
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(async move {
            let (ours, theirs) = tokio::io::duplex(1 << 20);
            self.0
                .send((addr, theirs))
                .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused))?;
            Ok(halves(ours))
        })
    }

    fn listen_tcp<'a>(
        &'a self,
        _addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }

    fn bind_udp<'a>(
        &'a self,
        _addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async {
            crate::test_support::sockets()
                .bind_udp((std::net::Ipv4Addr::LOCALHOST, 0).into())
                .await
        })
    }
}

/// [`Dialed`], where once `stall` is sent our end writes nothing more to
/// `stalled`: a write waits as on a peer that stopped reading, and the test
/// hears it wait.
pub(crate) struct StalledDials {
    pub(crate) dials: mpsc::UnboundedSender<(SocketAddr, DuplexStream)>,
    pub(crate) stalled: SocketAddr,
    pub(crate) stall: tokio::sync::watch::Receiver<bool>,
    pub(crate) waiting: Arc<tokio::sync::Notify>,
}

impl SocketFactory for StalledDials {
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(async move {
            let (ours, theirs) = tokio::io::duplex(1 << 20);
            self.dials
                .send((addr, theirs))
                .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused))?;
            let (read, write) = halves(ours);
            if addr != self.stalled {
                return Ok((read, write));
            }
            let write: BoxAsyncWrite = Box::new(Stalling {
                inner: write,
                stall: self.stall.clone(),
                waiting: Arc::clone(&self.waiting),
            });
            Ok((read, write))
        })
    }

    fn listen_tcp<'a>(
        &'a self,
        _addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }

    fn bind_udp<'a>(
        &'a self,
        _addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async {
            crate::test_support::sockets()
                .bind_udp((std::net::Ipv4Addr::LOCALHOST, 0).into())
                .await
        })
    }
}

// A writing half that, once stalled, takes nothing and is never woken.
struct Stalling {
    inner: BoxAsyncWrite,
    stall: tokio::sync::watch::Receiver<bool>,
    waiting: Arc<tokio::sync::Notify>,
}

impl tokio::io::AsyncWrite for Stalling {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        if *self.stall.borrow() {
            self.waiting.notify_one();
            return std::task::Poll::Pending;
        }
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// [`Dialed`], with how many bytes our end of each dialed stream has read,
/// as [`watched_halves`] counts them.
pub(crate) struct WatchedDials(
    pub(crate)  mpsc::UnboundedSender<(
        SocketAddr,
        DuplexStream,
        tokio::sync::watch::Receiver<usize>,
    )>,
);

impl SocketFactory for WatchedDials {
    fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
        None
    }

    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(async move {
            let (ours, theirs) = tokio::io::duplex(1 << 20);
            let (read, write, taken) = watched_halves(ours);
            self.0
                .send((addr, theirs, taken))
                .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused))?;
            Ok((read, write))
        })
    }

    fn listen_tcp<'a>(
        &'a self,
        _addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
    }

    fn bind_udp<'a>(
        &'a self,
        _addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async {
            crate::test_support::sockets()
                .bind_udp((std::net::Ipv4Addr::LOCALHOST, 0).into())
                .await
        })
    }
}

pub(crate) fn halves(stream: DuplexStream) -> (BoxAsyncReadVectored, BoxAsyncWrite) {
    let (read, write) = tokio::io::split(stream);
    (Box::new(read.into_vectored_compat()), Box::new(write))
}

/// A stream's halves, and how many bytes the reading half has taken off the
/// stream so far: a test waits on it for what our end has read.
pub(crate) fn watched_halves(
    stream: DuplexStream,
) -> (
    BoxAsyncReadVectored,
    BoxAsyncWrite,
    tokio::sync::watch::Receiver<usize>,
) {
    let (read, write) = tokio::io::split(stream);
    let (taken, watch) = tokio::sync::watch::channel(0);
    let read = Watched { inner: read, taken };
    (
        Box::new(read.into_vectored_compat()),
        Box::new(write),
        watch,
    )
}

struct Watched<R> {
    inner: R,
    taken: tokio::sync::watch::Sender<usize>,
}

impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Watched<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        std::task::ready!(std::pin::Pin::new(&mut this.inner).poll_read(cx, buf))?;
        let taken = buf.filled().len() - before;
        this.taken.send_modify(|n| *n += taken);
        std::task::Poll::Ready(Ok(()))
    }
}

pub(crate) async fn connector() -> (
    Arc<StreamConnector>,
    mpsc::UnboundedReceiver<(SocketAddr, DuplexStream)>,
) {
    let (tx, rx) = mpsc::unbounded_channel();
    let connector = StreamConnector::new(StreamConnectorArgs {
        enable_tcp: true,
        ..StreamConnectorArgs::over(Arc::new(Dialed(tx)))
    })
    .await
    .unwrap();
    (Arc::new(connector), rx)
}

/// A peer list the fetches' peers are not on, so nothing is remembered.
fn no_peers() -> Arc<PeerStates> {
    Arc::new(PeerStates::founded_on(
        PeerList::default(),
        Default::default(),
        0,
    ))
}

pub(crate) fn addr(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

fn hashes_of(info: &[u8]) -> InfoHashes {
    let mut sha1 = Sha1::new();
    sha1.update(info);
    InfoHashes {
        v1: Some(Id20::new(sha1.finish())),
        v2: None,
    }
}

/// An info dictionary of about `name_len` bytes, and its hashes.
pub(crate) fn metadata(name_len: usize) -> (Bytes, InfoHashes) {
    let mut info = format!("d6:lengthi1e4:name{name_len}:").into_bytes();
    info.extend(std::iter::repeat_n(b'a', name_len));
    info.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
    info.extend_from_slice(&[0; 20]);
    info.push(b'e');
    let hashes = hashes_of(&info);
    (Bytes::from(info), hashes)
}

/// A valid info dict of `pieces` pieces, so its metadata is about
/// `pieces * 20` bytes long.
fn info_bytes(pieces: usize) -> Bytes {
    let mut info = format!(
        "d6:lengthi{}e4:name1:a12:piece lengthi16384e6:pieces{}:",
        pieces * 16384,
        pieces * 20
    )
    .into_bytes();
    info.extend(std::iter::repeat_n(7u8, pieces * 20));
    info.push(b'e');
    Bytes::from(info)
}

/// Something we told a [`MockPeer`] of the pieces we have, or a block we
/// sent it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Offered {
    Bitfield(Vec<u8>),
    Have(u32),
    HaveAll,
    HaveNone,
    Block {
        piece: u32,
        begin: u32,
        data: Vec<u8>,
    },
}

/// The far end of a metadata fetch.
pub(crate) struct MockPeer {
    read: BoxAsyncReadVectored,
    write: BoxAsyncWrite,
    buf: ReadBuf,
    // Bytes written to us so far.
    pub(crate) sent: usize,
    /// The peer id our BitTorrent handshake named.
    pub(crate) our_peer_id: Id20,
}

impl MockPeer {
    /// Reads our handshake and answers it, speaking the extension protocol.
    pub(crate) async fn greet(stream: DuplexStream, hashes: InfoHashes) -> Self {
        Self::greet_as(stream, hashes, Id20::new([9; 20])).await
    }

    /// [`Self::greet`], its handshake naming `peer_id`: two peers of one
    /// torrent that name the same one are one peer to it, and one of them
    /// is closed.
    pub(crate) async fn greet_as(stream: DuplexStream, hashes: InfoHashes, peer_id: Id20) -> Self {
        let (read, write) = halves(stream);
        Self::greet_over(read, write, hashes, peer_id).await
    }

    /// A peer that speaks only the encrypted handshake: refuses a plain one,
    /// with an error, and answers an encrypted one under the plaintext
    /// method, as [`Self::greet`] does.
    pub(crate) async fn greet_encrypted(
        stream: DuplexStream,
        hashes: InfoHashes,
    ) -> Result<Self, crate::mse::MseError> {
        let (read, write) = halves(stream);
        let info_hash = hashes.v1.unwrap();
        let (established, _) = crate::mse::respond(read, write, false, |_| {
            Some((info_hash, EncryptionPolicy::Allow))
        })
        .await?;
        assert_eq!(established.encryption, crate::mse::Encryption::HeaderOnly);
        let write = established.writer.into_plain().unwrap();
        Ok(Self::greet_over(established.reader, write, hashes, Id20::new([9; 20])).await)
    }

    /// The far end of a connection that dialled us and sent its handshake
    /// already: reads ours.
    pub(crate) async fn answered(stream: DuplexStream) -> Self {
        let (mut read, write) = halves(stream);
        let mut buf = ReadBuf::new();
        let ours = buf.read_handshake(&mut read, NO_TIMEOUT).await.unwrap();
        Self {
            read,
            write,
            buf,
            sent: 68,
            our_peer_id: ours.peer_id,
        }
    }

    /// Each message we send up to the next block we ask for, as debug
    /// text, and that request; None once we hang up.
    pub(crate) async fn read_until_block_request(
        &mut self,
    ) -> (Vec<String>, Option<crate::peer_protocol::Request>) {
        let mut read = Vec::new();
        loop {
            let Ok(msg) = self
                .buf
                .read_message(
                    &mut self.read,
                    NO_TIMEOUT,
                    None,
                    &mut crate::read_buf::Unlimited,
                )
                .await
            else {
                return (read, None);
            };
            if let Message::Request(request) = msg {
                return (read, Some(request));
            }
            read.push(format!("{msg:?}"));
        }
    }

    /// Each message we send up to the first that `stop` takes, as debug
    /// text, and whether one came before we hung up.
    pub(crate) async fn read_until(
        &mut self,
        stop: impl Fn(&Message) -> bool,
    ) -> (Vec<String>, bool) {
        let mut read = Vec::new();
        loop {
            let Ok(msg) = self
                .buf
                .read_message(
                    &mut self.read,
                    NO_TIMEOUT,
                    None,
                    &mut crate::read_buf::Unlimited,
                )
                .await
            else {
                return (read, false);
            };
            read.push(format!("{msg:?}"));
            if stop(&msg) {
                return (read, true);
            }
        }
    }

    /// Each message we send up to the next metadata piece we ask for, as
    /// debug text, and that piece.
    pub(crate) async fn read_until_metadata_request(&mut self) -> (Vec<String>, Option<u32>) {
        let mut read = Vec::new();
        loop {
            let Ok(msg) = self
                .buf
                .read_message(
                    &mut self.read,
                    NO_TIMEOUT,
                    None,
                    &mut crate::read_buf::Unlimited,
                )
                .await
            else {
                return (read, None);
            };
            if let Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))) = msg
            {
                return (read, Some(piece));
            }
            read.push(format!("{msg:?}"));
        }
    }

    async fn greet_over(
        mut read: BoxAsyncReadVectored,
        mut write: BoxAsyncWrite,
        hashes: InfoHashes,
        peer_id: Id20,
    ) -> Self {
        let mut buf = ReadBuf::new();
        let ours = buf.read_handshake(&mut read, NO_TIMEOUT).await.unwrap();
        let mut out = [0u8; 68];
        let len = Handshake::new(hashes.v1.unwrap(), peer_id).serialize_unchecked_len(&mut out);
        write.write_all(&out[..len]).await.unwrap();
        Self {
            read,
            write,
            buf,
            sent: len,
            our_peer_id: ours.peer_id,
        }
    }

    pub(crate) async fn send(&mut self, msg: Message<'_>) {
        let mut out = vec![0u8; 1 << 15];
        let len = msg
            .serialize(&mut out, &PeerExtendedMessageIds::my)
            .unwrap();
        self.write_raw(&out[..len]).await;
    }

    /// Writes `bytes` to us as they are, a message's part say.
    pub(crate) async fn write_raw(&mut self, bytes: &[u8]) {
        self.write.write_all(bytes).await.unwrap();
        self.sent += bytes.len();
    }

    /// `msg` written to us, unless we hung up already.
    pub(crate) async fn send_if_open(&mut self, msg: Message<'_>) {
        let mut out = vec![0u8; 1 << 15];
        let len = msg
            .serialize(&mut out, &PeerExtendedMessageIds::my)
            .unwrap();
        if self.write.write_all(&out[..len]).await.is_ok() {
            self.sent += len;
        }
    }

    /// The next block we send, its piece, where it begins and its bytes;
    /// other messages pass. None once we hang up.
    pub(crate) async fn next_block(&mut self) -> Option<(u32, u32, Vec<u8>)> {
        loop {
            let msg = self
                .buf
                .read_message(
                    &mut self.read,
                    NO_TIMEOUT,
                    None,
                    &mut crate::read_buf::Unlimited,
                )
                .await
                .ok()?;
            if let Message::Piece(piece) = msg {
                let (head, tail) = piece.data();
                return Some((piece.index, piece.begin, [head, tail].concat()));
            }
        }
    }

    /// The next block we ask for; other messages pass. None once we hang
    /// up.
    pub(crate) async fn next_block_request(&mut self) -> Option<crate::peer_protocol::Request> {
        loop {
            let msg = self
                .buf
                .read_message(
                    &mut self.read,
                    NO_TIMEOUT,
                    None,
                    &mut crate::read_buf::Unlimited,
                )
                .await
                .ok()?;
            if let Message::Request(request) = msg {
                return Some(request);
            }
        }
    }

    /// What we say we have, and each block we send, up to the next block we
    /// ask for; that is None once we hang up.
    pub(crate) async fn offered_until_request(
        &mut self,
    ) -> (Vec<Offered>, Option<crate::peer_protocol::Request>) {
        let mut offered = Vec::new();
        loop {
            let Ok(msg) = self
                .buf
                .read_message(
                    &mut self.read,
                    NO_TIMEOUT,
                    None,
                    &mut crate::read_buf::Unlimited,
                )
                .await
            else {
                return (offered, None);
            };
            match msg {
                Message::Request(request) => return (offered, Some(request)),
                Message::Bitfield(bits) => offered.push(Offered::Bitfield(bits.as_ref().to_vec())),
                Message::Have(piece) => offered.push(Offered::Have(piece)),
                Message::HaveAll => offered.push(Offered::HaveAll),
                Message::HaveNone => offered.push(Offered::HaveNone),
                Message::Piece(piece) => {
                    let (head, tail) = piece.data();
                    offered.push(Offered::Block {
                        piece: piece.index,
                        begin: piece.begin,
                        data: [head, tail].concat(),
                    });
                }
                _ => {}
            }
        }
    }

    pub(crate) async fn send_extended_handshake(&mut self, metadata_size: u32) {
        let mut handshake = ExtendedHandshake::new();
        handshake.metadata_size = Some(metadata_size);
        self.send(Message::Extended(ExtendedMessage::Handshake(handshake)))
            .await;
    }

    pub(crate) async fn send_piece(&mut self, metadata: &Bytes, piece: u32) {
        let data = UtMetadata::Data(UtMetadataData::piece_of(metadata, piece).unwrap());
        self.send(Message::Extended(ExtendedMessage::UtMetadata(
            data.as_borrowed(),
        )))
        .await;
    }

    pub(crate) async fn send_reject(&mut self, piece: u32) {
        self.send(Message::Extended(ExtendedMessage::UtMetadata(
            UtMetadata::Reject(piece),
        )))
        .await;
    }

    /// The next metadata piece we ask for; other messages pass. None once
    /// we hang up.
    pub(crate) async fn next_request(&mut self) -> Option<u32> {
        loop {
            let msg = self
                .buf
                .read_message(
                    &mut self.read,
                    NO_TIMEOUT,
                    None,
                    &mut crate::read_buf::Unlimited,
                )
                .await
                .ok()?;
            if let Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))) = msg
            {
                return Some(piece);
            }
        }
    }
}

async fn fetch_from(
    addr: SocketAddr,
    hashes: InfoHashes,
    connector: Arc<StreamConnector>,
) -> anyhow::Result<TorrentAndInfoBytes> {
    fetch_into(addr, MetadataFetch::new(hashes, None), connector).await
}

/// [`fetch_from`], filling `fetch`.
async fn fetch_into(
    addr: SocketAddr,
    fetch: Arc<MetadataFetch>,
    connector: Arc<StreamConnector>,
) -> anyhow::Result<TorrentAndInfoBytes> {
    // A peer that keeps the connection up as long as libtorrent does
    // (`settings_pack::peer_timeout`), so the request limit can pass.
    let options = PeerConnectionOptions {
        read_write_timeout: Some(Duration::from_secs(120)),
        ..Default::default()
    };
    match read_metainfo_from_peer(
        crate::peer_handle::PeerHandle::from(addr),
        no_peers(),
        Id20::new([1; 20]),
        fetch,
        Some(options),
        BlockingSpawner::new(1),
        connector,
        "test".to_owned(),
        crate::test_support::slots().try_open().unwrap(),
    )
    .await?
    {
        Fetched::Metadata(metadata, _) => Ok(metadata),
        _ => anyhow::bail!("no metadata"),
    }
}

#[tokio::test(start_paused = true)]
async fn metadata_data_and_reject_before_the_extended_handshake_are_ignored() {
    // libtorrent `ut_metadata_peer_plugin::on_extended`: unrequested data
    // is dropped, and a reject, wanted or not, holds requests for a minute.
    let (metadata, hashes) = metadata(10);
    let (connector, mut dials) = connector().await;
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        // Nothing was asked for yet.
        peer.send_piece(&metadata, 0).await;
        peer.send_reject(0).await;
        let rejected = Instant::now();
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        let piece = peer.next_request().await.unwrap();
        assert!(Instant::now() >= rejected + REJECTED_WAIT);
        peer.send_piece(&metadata, piece).await;
        peer
    };

    let (fetched, _peer) = tokio::join!(fetch_from(addr(1), hashes, connector), peer);

    assert_eq!(fetched.unwrap().1.as_ref(), metadata.as_ref());
}

// A connection that only fetches metadata is counted as any other of the
// session's: its handshake, its messages each way, its bytes, and its end
// as a close of our own once the metadata is in.
#[tokio::test(start_paused = true)]
async fn a_metadata_connection_is_counted_in_the_sessions_connection_counts() {
    use crate::session_stats::swarm::{
        ByteKind, ClosePhase, CloseReason, Direction, MessageKind, SwarmStats, Transport,
    };

    let (metadata, hashes) = metadata(10);
    let (connector, mut dials) = connector().await;
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        let piece = peer.next_request().await.unwrap();
        peer.send_piece(&metadata, piece).await;
        peer
    };
    let swarm = Arc::new(SwarmStats::default());
    let fetch = MetadataFetch::counted_in(hashes, None, swarm.clone(), Default::default());

    let (fetched, _peer) = tokio::join!(fetch_into(addr(1), fetch, connector), peer);
    assert_eq!(fetched.unwrap().1.as_ref(), metadata.as_ref());

    let counted = swarm.snapshot();
    let handshakes: u64 = counted
        .handshakes
        .as_flattened()
        .as_flattened()
        .iter()
        .sum();
    assert_eq!(handshakes, 1);
    let ut_metadata = MessageKind::Metadata as usize;
    assert_eq!(counted.messages[Direction::Out as usize][ut_metadata], 1);
    assert_eq!(counted.messages[Direction::In as usize][ut_metadata], 1);
    let protocol = |direction: Direction| -> u64 {
        Transport::ALL
            .iter()
            .map(|t| counted.bytes[*t as usize][direction as usize][ByteKind::Protocol as usize])
            .sum()
    };
    assert!(protocol(Direction::In) > 0 && protocol(Direction::Out) > 0);
    assert_eq!(
        counted.closes[ClosePhase::Live as usize][CloseReason::Closed as usize],
        1
    );
    assert_eq!(counted.closes.as_flattened().iter().sum::<u64>(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_metadata_piece_sent_again_is_ignored() {
    // Two pieces: the first answered twice before the second.
    let (metadata, hashes) = metadata(20_000);
    let (connector, mut dials) = connector().await;
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        let mut asked = vec![
            peer.next_request().await.unwrap(),
            peer.next_request().await.unwrap(),
        ];
        asked.sort_unstable();
        assert_eq!(asked, [0, 1]);
        peer.send_piece(&metadata, 0).await;
        peer.send_piece(&metadata, 0).await;
        peer.send_piece(&metadata, 1).await;
        peer
    };

    let (fetched, _peer) = tokio::join!(fetch_from(addr(1), hashes, connector), peer);

    assert_eq!(fetched.unwrap().1.as_ref(), metadata.as_ref());
}

/// A metadata peer whose writes we read back. Its requests are taken with
/// [`requested`]; nothing sends them.
fn handler(fetch: &Arc<MetadataFetch>) -> (Handler, mpsc::UnboundedReceiver<WriterRequest>) {
    let (writer_tx, writer_rx) = PeerTx::channel();
    let handler = Handler {
        transport: Arc::default(),
        addr: crate::peer_handle::PeerHandle::from(addr(1)),
        peers: no_peers(),
        fetch: fetch.clone(),
        writer_tx,
        result_tx: Mutex::new(None),
        requests: Arc::new(Requests::new(DEFAULT_HANDSHAKE_TIMEOUT)),
        client_name_and_version: "test".to_owned(),
        dht_ports_named: Mutex::default(),
        incoming: false,
        peer_ut_metadata: Default::default(),
        named_size: Default::default(),
        handshaken: Default::default(),
        standing: fetch.stand(),
    };
    (handler, writer_rx)
}

fn naming(metadata_size: u32) -> ExtendedHandshake<ByteBuf<'static>> {
    ExtendedHandshake {
        metadata_size: Some(metadata_size),
        ..ExtendedHandshake::new()
    }
}

/// A connection of `fetch`'s to `addr` reads an extended handshake that
/// names ut_metadata and a size; the connection stands while what is
/// returned is held.
pub(crate) fn names_ut_metadata(fetch: &Arc<MetadataFetch>, addr: SocketAddr) -> impl Sized {
    let (mut peer, writes) = handler(fetch);
    peer.addr = crate::peer_handle::PeerHandle::from(addr);
    peer.on_extended_handshake(&naming(40_000)).unwrap();
    (peer, writes)
}

/// A connection of `fetch`'s from a peer that connected to us from `from`.
fn incoming(fetch: &Arc<MetadataFetch>, from: SocketAddr) -> (Handler, impl Sized) {
    let (mut peer, writes) = handler(fetch);
    peer.addr = crate::peer_handle::PeerHandle::from(from);
    peer.incoming = true;
    (peer, writes)
}

/// An extended handshake that states `port` as where its peer listens, and
/// names ut_metadata and a size or not.
fn stating(port: u32, names_ut_metadata: bool) -> ExtendedHandshake<ByteBuf<'static>> {
    let named = if names_ut_metadata {
        naming(40_000)
    } else {
        ExtendedHandshake::default()
    };
    ExtendedHandshake {
        p: Some(port),
        ..named
    }
}

/// A peer that connected to `fetch` from `from` states, in its extended
/// handshake, that it listens on `port`, and names ut_metadata: both at
/// once, or, when `later`, ut_metadata first and the port in a later
/// handshake. The connection stands while what is returned is held.
pub(crate) fn incoming_names_ut_metadata(
    fetch: &Arc<MetadataFetch>,
    from: SocketAddr,
    port: u16,
    later: bool,
) -> impl Sized {
    let (peer, writes) = incoming(fetch, from);
    if later {
        peer.on_extended_handshake(&naming(40_000)).unwrap();
        peer.on_extended_handshake(&stating(port.into(), true))
            .unwrap();
    } else {
        peer.on_extended_handshake(&stating(port.into(), true))
            .unwrap();
    }
    (peer, writes)
}

// A peer that connected to us and stated its listen port is one peer with
// the entry at its address on that port: once it names ut_metadata, in
// either order, that entry's mark goes, and a stale failed connection to it
// marks nothing while this one stands; once it is gone, a failure marks it
// again.
#[tokio::test]
async fn an_incoming_peer_naming_ut_metadata_keeps_where_it_listens_able() {
    let from = SocketAddr::from(([10, 0, 0, 1], 50_123));
    let listen = SocketAddr::from(([10, 0, 0, 1], 6881));
    for later in [false, true] {
        let fetch = MetadataFetch::new(metadata(10).1, None);
        let mut found_unable = fetch.unable.subscribe();
        assert!(fetch.found_unable(crate::peer_handle::PeerHandle::from(listen)));
        found_unable.borrow_and_update();

        let standing = incoming_names_ut_metadata(&fetch, from, listen.port(), later);
        assert!(found_unable.has_changed().unwrap(), "later {later}");
        assert!(found_unable.borrow_and_update().is_empty());

        // A stale outgoing connection to where it listens fails: nothing.
        assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(listen)));
        assert!(!found_unable.has_changed().unwrap());

        drop(standing);
        assert!(fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(listen)));
        assert_eq!(*found_unable.borrow_and_update(), HashSet::from([listen]));
    }
}

// The port is stated in a handshake that names no ut_metadata, and named in
// a later one that states no port: the same as stating both at once.
#[tokio::test]
async fn an_incoming_peer_that_states_its_port_before_naming_ut_metadata_ends_the_same() {
    let from = SocketAddr::from(([10, 0, 0, 1], 50_123));
    let listen = SocketAddr::from(([10, 0, 0, 1], 6881));
    let fetch = MetadataFetch::new(metadata(10).1, None);
    assert!(fetch.found_unable(crate::peer_handle::PeerHandle::from(listen)));
    assert!(fetch.found_unable(crate::peer_handle::PeerHandle::from(from)));

    let (peer, _writes) = incoming(&fetch, from);
    peer.on_extended_handshake(&stating(listen.port().into(), false))
        .unwrap();
    // Named no ut_metadata yet: both stay marked.
    assert_eq!(*fetch.unable.borrow(), HashSet::from([listen, from]));
    peer.on_extended_handshake(&naming(40_000)).unwrap();
    assert!(fetch.unable.borrow().is_empty());
    assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(listen)));
    assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(from)));
}

// The address kept able is the connection's IP on the stated port: a peer
// that states another peer's port on its own IP clears that IP's entry on
// the port, the one it may share with another peer, and no other address.
// A stated port of zero names nothing beyond the connection's own address.
#[tokio::test]
async fn an_incoming_peer_keeps_able_only_its_own_ip_on_its_stated_port() {
    let from = SocketAddr::from(([10, 0, 0, 1], 50_123));
    let shared = SocketAddr::from(([10, 0, 0, 1], 6881));
    let other_ip = SocketAddr::from(([10, 0, 0, 2], 6881));
    let fetch = MetadataFetch::new(metadata(10).1, None);
    for marked in [from, shared, other_ip] {
        assert!(fetch.found_unable(crate::peer_handle::PeerHandle::from(marked)));
    }
    let _standing = incoming_names_ut_metadata(&fetch, from, shared.port(), false);
    assert_eq!(*fetch.unable.borrow(), HashSet::from([other_ip]));
    assert!(
        fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(SocketAddr::from((
            [10, 0, 0, 1],
            6882
        ))))
    );

    let fetch = MetadataFetch::new(metadata(10).1, None);
    assert!(fetch.found_unable(crate::peer_handle::PeerHandle::from(from)));
    let (peer, _writes) = incoming(&fetch, from);
    peer.on_extended_handshake(&stating(0, true)).unwrap();
    assert!(fetch.unable.borrow().is_empty());
    assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(from)));
    for elsewhere in [shared, SocketAddr::from(([10, 0, 0, 1], 0))] {
        assert!(fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(elsewhere)));
    }
}

/// The pieces the peer may be asked for right now.
fn requested(handler: &Handler) -> Vec<u32> {
    handler
        .requests
        .next(&|| {})
        .now_or_never()
        .map_or_default(|pieces| pieces.unwrap())
}

fn set_of(handler: &Handler) -> Arc<Mutex<super::PieceSet>> {
    handler.requests.set().unwrap()
}

#[tokio::test]
async fn every_peer_fills_the_fetchs_one_buffer_whatever_size_it_claims() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (a, _a_writes) = handler(&fetch);
    let (b, _b_writes) = handler(&fetch);
    let (c, _c_writes) = handler(&fetch);

    a.on_extended_handshake(&naming(40_000)).unwrap();
    b.on_extended_handshake(&naming(40_000)).unwrap();
    c.on_extended_handshake(&naming(80_000)).unwrap();

    assert!(Arc::ptr_eq(&set_of(&a), &set_of(&b)));
    assert!(Arc::ptr_eq(&set_of(&a), &set_of(&c)));
    // The latest claim sizes it.
    assert_eq!(set_of(&a).lock().size(), 80_000);
}

#[tokio::test]
async fn a_repeated_extended_handshake_asks_for_nothing_again() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, _writes) = handler(&fetch);

    peer.on_extended_handshake(&naming(40_000)).unwrap();
    let set = set_of(&peer);
    assert_eq!(requested(&peer), [0, 1]);

    peer.on_extended_handshake(&naming(40_000)).unwrap();
    peer.on_extended_handshake(&naming(80_000)).unwrap();
    assert_eq!(requested(&peer), [] as [u32; 0]);
    assert!(Arc::ptr_eq(&set, &set_of(&peer)));
    assert_eq!(set.lock().size(), 40_000);
}

// Before the metadata says whether the torrent is private, the fetch
// offers no peer exchange in its extended handshake, and answers a
// metadata request with a reject (libtorrent `ut_metadata_peer_plugin::
// on_extended`: `dont_have` while `!valid_metadata()`). A peer that named
// no ut_metadata is sent nothing.
#[tokio::test]
async fn a_metadata_fetch_offers_no_pex_and_rejects_metadata_requests() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, mut writes) = handler(&fetch);

    let mut ours = ExtendedHandshake::new();
    assert!(ours.m.ut_pex.is_some());
    peer.update_my_extended_handshake(&mut ours).unwrap();
    assert_eq!(ours.m.ut_pex, None);
    assert!(ours.m.ut_metadata.is_some());
    assert_eq!(ours.metadata_size, None);

    let request = || Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(3)));
    peer.on_received_message(request()).await.unwrap();
    assert!(writes.try_recv().is_err());

    peer.on_extended_handshake(&naming(40_000)).unwrap();
    while writes.try_recv().is_ok() {}
    peer.on_received_message(request()).await.unwrap();
    let Ok(WriterRequest::Answer(Answer::Metadata(UtMetadata::Reject(piece)))) = writes.try_recv()
    else {
        panic!("no reject");
    };
    assert_eq!(piece, 3);
    assert!(writes.try_recv().is_err());
}

#[tokio::test]
async fn a_metadata_size_past_the_cap_is_ignored_and_the_peer_asked_as_one_naming_none() {
    // libtorrent ut_metadata.cpp:118-124 and 187-196: a size past the limit
    // sizes nothing, and the peer stays and is asked for the first piece.
    let fetch = MetadataFetch::new(metadata(10).1, None);
    for size in [MAX_METADATA_SIZE + 1, u32::MAX] {
        let (peer, _writes) = handler(&fetch);
        peer.on_extended_handshake(&naming(size)).unwrap();
        assert_eq!(requested(&peer), [0], "{size}");
        assert_eq!(*peer.standing.shown.lock(), super::Shown::NoSize, "{size}");
    }
    assert_eq!(fetch.set.lock().size(), 0);

    // Such a peer that names a size later is a source.
    let (peer, _writes) = handler(&fetch);
    peer.on_extended_handshake(&naming(u32::MAX)).unwrap();
    peer.on_extended_handshake(&naming(40_000)).unwrap();
    assert_eq!(*peer.standing.shown.lock(), super::Shown::Source);
    assert_eq!(fetch.set.lock().size(), 40_000);

    let (peer, _writes) = handler(&fetch);
    peer.on_extended_handshake(&naming(MAX_METADATA_SIZE))
        .unwrap();
    assert_eq!(*peer.standing.shown.lock(), super::Shown::Source);
}

// libtorrent ut_metadata.cpp:146-152 and 537-551: a handshake sizes the
// buffer only up to 4 MiB. Past that the first piece in sizes it, by its
// total_size, up to the largest metadata taken in, and only while the
// buffer has no size; a piece of any other size is ignored.
#[tokio::test(start_paused = true)]
async fn a_claim_past_4_mib_leaves_the_size_to_the_first_piece() {
    // A little over 4 MiB of metadata.
    let info = info_bytes(4 * 1024 * 1024 / 20 + 100);
    let size: u32 = info.len().try_into().unwrap();
    assert!(size > super::HANDSHAKE_METADATA_SIZE_CAP);
    let (handler, mut sent, result) = reader(&info);
    let set = set_of(&handler);
    assert_eq!(set.lock().size(), 0, "the claim does not size the buffer");
    let (pieces, _) = next_requests(&mut sent).await;
    assert_eq!(pieces, [0], "asked for the first piece, to learn the size");

    // A piece claiming metadata larger than any taken in sizes nothing,
    // and is not counted.
    let oversized = UtMetadataData::from_bytes(
        0,
        MAX_METADATA_SIZE + 1,
        ByteBufOwned(info.slice(..CHUNK_SIZE as usize)),
    );
    handler
        .on_received_message(Message::Extended(ExtendedMessage::UtMetadata(
            UtMetadata::Data(oversized).as_borrowed(),
        )))
        .await
        .unwrap();
    assert_eq!(set.lock().size(), 0);

    // The real first piece sizes it, and the peer is asked for the rest.
    let (pieces, _) = next_requests(&mut sent).await;
    assert_eq!(pieces, [0]);
    answer(&handler, &info, 0).await;
    assert_eq!(set.lock().size(), size);

    // Each piece is first sent claiming another size, which, once the
    // buffer has one, is ignored: it neither resizes the buffer nor counts.
    // Asked again, the piece is sent right.
    let total = size.div_ceil(CHUNK_SIZE);
    let mut wrong_sent = std::collections::HashSet::new();
    let mut right = 1;
    while right < total {
        let (pieces, _) = next_requests(&mut sent).await;
        for piece in pieces {
            if wrong_sent.insert(piece) {
                let start = piece as usize * CHUNK_SIZE as usize;
                let bytes = info.slice(start..info.len().min(start + CHUNK_SIZE as usize));
                let other = UtMetadataData::from_bytes(piece, size - 1, ByteBufOwned(bytes));
                handler
                    .on_received_message(Message::Extended(ExtendedMessage::UtMetadata(
                        UtMetadata::Data(other).as_borrowed(),
                    )))
                    .await
                    .unwrap();
                assert_eq!(set.lock().size(), size);
                assert!(set.lock().missing().any(|missing| missing == piece));
            } else {
                answer(&handler, &info, piece).await;
                right += 1;
            }
        }
    }
    let (_, info_bytes) = result.await.unwrap().unwrap();
    assert_eq!(info_bytes.as_ref(), &info[..]);
}

#[tokio::test(start_paused = true)]
async fn two_peers_send_the_metadata_between_them() {
    // Two pieces: the first peer has only the first, the second only the
    // second.
    let (metadata, hashes) = metadata(20_000);
    let (connector, mut dials) = connector().await;
    let mock = metadata.clone();
    tokio::spawn(async move {
        while let Some((addr, stream)) = dials.recv().await {
            let has = u32::from(addr.port() - 1);
            let metadata = mock.clone();
            tokio::spawn(async move {
                let mut peer = MockPeer::greet(stream, hashes).await;
                peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
                    .await;
                while let Some(piece) = peer.next_request().await {
                    if piece == has {
                        peer.send_piece(&metadata, piece).await;
                    } else {
                        peer.send_reject(piece).await;
                    }
                }
            });
        }
    });

    let found = read_metainfo_from_peer_receiver(
        Id20::new([1; 20]),
        MetadataFetch::new(hashes, None),
        MetadataPeers {
            list: PeerList::resumed([addr(1), addr(2)], &[], []),
            stream: futures::stream::pending(),
            order: Default::default(),
            networks: crate::session::Networks::PUBLIC,
            book: Arc::new(crate::peer_book::PeerBook::new(
                crate::peer_book::PEER_BOOK_LIMIT,
            )),
            incoming: None,
            slots: crate::test_support::slots(),
        },
        None,
        connector,
        "test".to_owned(),
    )
    .await;

    match found {
        ReadMetainfoResult::Found { info_bytes, .. } => {
            assert_eq!(info_bytes.as_ref(), metadata.as_ref())
        }
        ReadMetainfoResult::ChannelClosed { .. } => panic!("no metadata"),
    }
}

// libtorrent: metadata comes over the torrent's ordinary connections, so
// `torrent_peer::pe_support` decides their handshake too
// (`bt_peer_connection::on_connected`). Where encryption is preferred, a
// peer nothing flagged encrypted is tried plain first (`pe_support` starts
// false), so one that speaks only plaintext sends the metadata over the
// first connection.
#[tokio::test(start_paused = true)]
async fn a_plaintext_only_peer_sends_the_metadata_over_the_first_connection() {
    let (metadata, hashes) = metadata(10);
    let (tx, mut dials) = mpsc::unbounded_channel();
    let connector = StreamConnector::new(StreamConnectorArgs {
        enable_tcp: true,
        encryption: EncryptionPolicy::Allow,
        ..StreamConnectorArgs::over(Arc::new(Dialed(tx)))
    })
    .await
    .unwrap();
    let connector = Arc::new(connector);
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        let piece = peer.next_request().await.unwrap();
        peer.send_piece(&metadata, piece).await;
        peer
    };
    let fetch = read_metainfo_from_peer_receiver(
        Id20::new([1; 20]),
        MetadataFetch::new(hashes, None),
        MetadataPeers {
            list: PeerList::resumed([addr(1)], &[], []),
            stream: futures::stream::pending(),
            order: Default::default(),
            networks: crate::session::Networks::PUBLIC,
            book: Arc::new(crate::peer_book::PeerBook::new(
                crate::peer_book::PEER_BOOK_LIMIT,
            )),
            incoming: None,
            slots: crate::test_support::slots(),
        },
        None,
        connector.clone(),
        "test".to_owned(),
    );

    let (found, _peer) = tokio::join!(fetch, peer);
    match found {
        ReadMetainfoResult::Found { info_bytes, .. } => {
            assert_eq!(info_bytes.as_ref(), metadata.as_ref())
        }
        ReadMetainfoResult::ChannelClosed { .. } => panic!("no metadata"),
    }
    let stats = connector.stats().encryption.snapshot();
    assert_eq!((stats.attempts, stats.plaintext), (0, 1));
}

type Found = oneshot::Receiver<Result<TorrentAndInfoBytes, crate::bencode::DeserializeError>>;

/// A reader for `info`'s metadata past the extended handshake of a peer
/// that has it, sending requests through `Requests::send`.
fn reader(info: &Bytes) -> (Handler, mpsc::UnboundedReceiver<WriterRequest>, Found) {
    let (writer_tx, writer_rx) = PeerTx::channel();
    let (result_tx, result_rx) = oneshot::channel();
    let requests = Arc::new(Requests::new(DEFAULT_HANDSHAKE_TIMEOUT));
    let sender = requests.clone();
    let request_tx = writer_tx.clone();
    tokio::spawn(async move { sender.send(&request_tx, &|| {}).await });
    let fetch = MetadataFetch::new(hashes_of(info), None);
    let handler = Handler {
        transport: Arc::default(),
        addr: crate::peer_handle::PeerHandle::from(addr(1)),
        peers: no_peers(),
        standing: fetch.stand(),
        fetch,
        writer_tx,
        result_tx: Mutex::new(Some(result_tx)),
        requests,
        client_name_and_version: "test".to_owned(),
        dht_ports_named: Mutex::default(),
        incoming: false,
        peer_ut_metadata: Default::default(),
        named_size: Default::default(),
        handshaken: Default::default(),
    };
    handler
        .on_extended_handshake(&naming(info.len().try_into().unwrap()))
        .unwrap();
    (handler, writer_rx, result_rx)
}

/// The pieces of the next metadata requests sent, all sent at once, and
/// when.
async fn next_requests(sent: &mut mpsc::UnboundedReceiver<WriterRequest>) -> (Vec<u32>, Instant) {
    let mut pieces = Vec::new();
    loop {
        match sent.recv().await.unwrap() {
            WriterRequest::Message(Message::Extended(ExtendedMessage::UtMetadata(
                UtMetadata::Request(piece),
            ))) => pieces.push(piece),
            WriterRequest::Answer(Answer::Unchoke | Answer::Interested) => continue,
            other => panic!("sent {other:?}"),
        }
        while let Ok(request) = sent.try_recv() {
            match request {
                WriterRequest::Message(Message::Extended(ExtendedMessage::UtMetadata(
                    UtMetadata::Request(piece),
                ))) => pieces.push(piece),
                other => panic!("sent {other:?}"),
            }
        }
        return (pieces, Instant::now());
    }
}

async fn answer(handler: &Handler, info: &Bytes, piece: u32) {
    let data = UtMetadata::Data(UtMetadataData::piece_of(info, piece).unwrap());
    handler
        .on_received_message(Message::Extended(ExtendedMessage::UtMetadata(
            data.as_borrowed(),
        )))
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_peer_that_rejects_a_metadata_request_is_asked_again_a_minute_later() {
    // libtorrent ut_metadata_peer_plugin::on_extended, dont_have:
    // m_request_limit = now + 1 minute, on the same connection.
    let info = info_bytes(1);
    let (handler, mut sent, result) = reader(&info);
    let (pieces, asked) = next_requests(&mut sent).await;
    assert_eq!(pieces, [0]);
    handler
        .on_received_message(Message::Extended(ExtendedMessage::UtMetadata(
            UtMetadata::Reject(0),
        )))
        .await
        .unwrap();
    let (pieces, asked_again) = next_requests(&mut sent).await;
    assert_eq!(pieces, [0]);
    assert!(asked_again >= asked + REJECTED_WAIT);
    answer(&handler, &info, 0).await;
    let (_, info_bytes) = result.await.unwrap().unwrap();
    assert_eq!(info_bytes.as_ref(), &info[..]);
}

#[tokio::test(start_paused = true)]
async fn metadata_that_fails_its_hash_check_is_asked_for_again_after_20_seconds_or_more() {
    // libtorrent ut_metadata_plugin::received_metadata: a peer whose
    // metadata failed is not asked for 20 to 70 seconds.
    let info = info_bytes(1000);
    assert!(info.len() > CHUNK_SIZE as usize);
    let (handler, mut sent, result) = reader(&info);
    let (pieces, _) = next_requests(&mut sent).await;
    assert_eq!(pieces, [0, 1]);
    let mut corrupt = info.to_vec();
    corrupt[CHUNK_SIZE as usize] ^= 1;
    let corrupt = Bytes::from(corrupt);
    answer(&handler, &corrupt, 0).await;
    answer(&handler, &corrupt, 1).await;
    let failed = Instant::now();
    let (pieces, asked_again) = next_requests(&mut sent).await;
    assert_eq!(pieces, [0, 1]);
    assert!(asked_again >= failed + Duration::from_secs(20));
    answer(&handler, &info, 0).await;
    answer(&handler, &info, 1).await;
    let (_, info_bytes) = result.await.unwrap().unwrap();
    assert_eq!(info_bytes.as_ref(), &info[..]);
}

#[tokio::test(start_paused = true)]
async fn metadata_of_one_piece_that_fails_its_hash_check_waits_five_minutes_more() {
    // libtorrent ut_metadata_plugin::received_metadata: with one piece,
    // failed_hash_check(now + 5 minutes), so other peers come first.
    let info = info_bytes(1);
    let (handler, mut sent, _result) = reader(&info);
    next_requests(&mut sent).await;
    let mut corrupt = info.to_vec();
    corrupt[0] ^= 1;
    answer(&handler, &Bytes::from(corrupt), 0).await;
    let failed = Instant::now();
    let (pieces, asked_again) = next_requests(&mut sent).await;
    assert_eq!(pieces, [0]);
    assert!(asked_again >= failed + Duration::from_secs(5 * 60 + 20));
}

#[tokio::test(start_paused = true)]
async fn metadata_that_fails_its_hash_check_penalises_every_peer_that_sent_a_piece() {
    // libtorrent ut_metadata_plugin::received_metadata: each piece's
    // source gets the penalty, and every piece is missing again.
    let info = info_bytes(1000);
    let fetch = MetadataFetch::new(hashes_of(&info), None);
    let (a, _a_writes) = handler(&fetch);
    let (b, _b_writes) = handler(&fetch);
    let size = info.len().try_into().unwrap();
    a.on_extended_handshake(&naming(size)).unwrap();
    b.on_extended_handshake(&naming(size)).unwrap();
    assert_eq!(requested(&a), [0, 1]);
    assert_eq!(requested(&b), [0, 1]);
    let mut corrupt = info.to_vec();
    corrupt[CHUNK_SIZE as usize] ^= 1;
    let corrupt = Bytes::from(corrupt);
    answer(&a, &corrupt, 0).await;
    answer(&b, &corrupt, 1).await;

    assert_eq!(set_of(&a).lock().missing().collect::<Vec<_>>(), [0, 1]);
    for peer in [&a, &b] {
        // Nothing goes out before the penalty has passed.
        assert!(requested(peer).is_empty());
        assert!(peer.requests.state.lock().limit >= Instant::now() + Duration::from_secs(20));
    }
}

#[tokio::test]
async fn any_peer_is_asked_for_the_least_requested_missing_piece() {
    // libtorrent ut_metadata_plugin::metadata_request: whoever asks gets
    // the least requested missing piece, two at a time per peer
    // (maybe_send_request), whoever was asked for it before.
    let info = info_bytes(2000);
    assert_eq!(info.len().div_ceil(CHUNK_SIZE as usize), 3);
    let fetch = MetadataFetch::new(hashes_of(&info), None);
    let size = info.len().try_into().unwrap();
    let (a, _a_writes) = handler(&fetch);
    let (b, _b_writes) = handler(&fetch);
    let (c, _c_writes) = handler(&fetch);
    a.on_extended_handshake(&naming(size)).unwrap();
    b.on_extended_handshake(&naming(size)).unwrap();
    assert_eq!(requested(&a), [0, 1]);
    assert_eq!(requested(&b), [2, 0]);
    answer(&a, &info, 0).await;
    answer(&a, &info, 1).await;
    assert_eq!(requested(&a), [2]);
    // Only piece 2 is missing: a peer that joins now is asked for it, and
    // for nothing more while it is the only one.
    c.on_extended_handshake(&naming(size)).unwrap();
    assert_eq!(requested(&c), [2]);
    assert!(requested(&c).is_empty());

    // The metadata fails its hash check: the peer that sent nothing is
    // asked for the pieces missing again at once; the senders wait.
    let mut corrupt = info.to_vec();
    corrupt[2 * CHUNK_SIZE as usize] ^= 1;
    answer(&b, &Bytes::from(corrupt), 2).await;
    assert_eq!(set_of(&c).lock().missing().collect::<Vec<_>>(), [0, 1, 2]);
    assert_eq!(requested(&c), [0]);
    assert!(requested(&a).is_empty());
    assert!(requested(&b).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_metadata_request_left_unanswered_ends_the_connection() {
    // A peer that answers nothing ends its fetch once a request has waited
    // REQUEST_TIMEOUT, so whatever holds the connection lets it go.
    let (metadata, hashes) = metadata(10);
    let (connector, mut dials) = connector().await;
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        assert_eq!(peer.next_request().await, Some(0));
        let asked = Instant::now();
        // Keeps reading, so the connection stays up from our side.
        while peer.next_request().await.is_some() {}
        asked
    };

    let (fetched, asked) = tokio::join!(fetch_from(addr(1), hashes, connector), peer);

    let error = fetched.unwrap_err();
    assert!(
        format!("{error:#}").contains("went unanswered"),
        "{error:#}"
    );
    assert!(Instant::now() >= asked + REQUEST_TIMEOUT);
}

/// A DHT over a socket the test holds, with no bootstrap host, so the
/// pings it sends are the only datagrams that leave it.
async fn held_dht(udp: &Arc<HeldUdp>) -> crate::dht::Dht {
    DhtBuilder::with_config(DhtConfig {
        bootstrap_addrs: Some(Vec::new()),
        sockets: Some(udp.clone()),
        ..Default::default()
    })
    .await
    .unwrap()
}

// libtorrent fetches metadata over ordinary connections, so a peer's PORT
// adds its node there as anywhere (`bt_peer_connection::on_dht_port`,
// `peer_connection::incoming_dht_port`, `node::add_node`): the DHT pings
// the node and, on its reply, enters it in the routing table.
#[tokio::test]
async fn a_port_during_a_metadata_fetch_adds_the_peers_node_to_the_dht() {
    let (metadata, hashes) = metadata(10);
    let udp = Arc::new(HeldUdp::default());
    let dht = held_dht(&udp).await;
    let mut node_side = udp.take(dht.listen_addr());
    let (_phase_tx, phase) = tokio::sync::watch::channel(FetchPhase::Discovery);
    let fetch = MetadataFetch::new(hashes, Some(FetchDht::new(dht.clone(), phase)));
    // The node the peer names, on the peer's address.
    let node = SocketAddr::from((Ipv4Addr::LOCALHOST, 6890));

    let (connector, mut dials) = connector().await;
    let peer = async {
        let (_, stream) = dials.recv().await.unwrap();
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send(Message::Port(node.port())).await;
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        let piece = peer.next_request().await.unwrap();
        peer.send_piece(&metadata, piece).await;
        peer
    };
    let (fetched, _peer) = tokio::join!(fetch_into(addr(1), fetch, connector), peer);
    assert_eq!(fetched.unwrap().1.as_ref(), metadata.as_ref());

    let (ping, to) = node_side.sent.recv().await.unwrap();
    assert_eq!(to, node);
    let ping = crate::bencode::dyn_from_bytes::<crate::bencode::ByteBufOwned>(&ping).unwrap();
    assert_eq!(dict_bytes(&ping, "q"), b"ping");
    let tid = dict_bytes(&ping, "t");

    let their_id = Id20::new([0x33; 20]);
    let entered = dht.with_routing_tables(|v4, _| v4.entered());
    let mut entry = std::pin::pin!(entered.notified());
    entry.as_mut().enable();
    let mut answer = b"d1:rd2:id20:".to_vec();
    answer.extend_from_slice(&their_id.0);
    answer.extend_from_slice(format!("e1:t{}:", tid.len()).as_bytes());
    answer.extend_from_slice(tid);
    answer.extend_from_slice(b"1:y1:re");
    node_side.arriving.send((answer, node)).unwrap();
    entry.await;
    assert!(dht.with_routing_tables(|v4, _| {
        v4.iter().any(|n| n.id() == their_id && n.addr() == node)
    }));
}

// Until a magnet's metadata says whether it is private, its fetch asks its
// own trackers alone, as a private torrent's would: its handshake offers no
// DHT and a PORT adds no node. Once the fetch goes on to discovery, both
// do. A fetch the DHT is not for never offers it.
#[tokio::test]
async fn a_metadata_fetch_offers_the_dht_only_once_it_looks_for_peers_there() {
    let udp = Arc::new(HeldUdp::default());
    let dht = held_dht(&udp).await;
    let mut node_side = udp.take(dht.listen_addr());
    let (phase_tx, phase) = tokio::sync::watch::channel(FetchPhase::Trackers);
    let fetch = MetadataFetch::new(metadata(10).1, Some(FetchDht::new(dht.clone(), phase)));
    let (reader, _sent) = handler(&fetch);

    assert_eq!(reader.dht_port(), None);
    reader
        .on_received_message(Message::Port(6890))
        .await
        .unwrap();
    assert_eq!(*reader.dht_ports_named.lock(), NamedDhtPorts::default());

    phase_tx.send(FetchPhase::Discovery).unwrap();
    assert_eq!(reader.dht_port(), Some(dht.listen_addr().port()));
    reader
        .on_received_message(Message::Port(6890))
        .await
        .unwrap();
    assert!(!reader.dht_ports_named.lock().news(6890));
    let (_, to) = node_side.sent.recv().await.unwrap();
    assert_eq!(to, addr(6890));

    let (no_dht, _sent) = handler(&MetadataFetch::new(metadata(10).1, None));
    assert_eq!(no_dht.dht_port(), None);
    no_dht
        .on_received_message(Message::Port(6890))
        .await
        .unwrap();
    assert_eq!(*no_dht.dht_ports_named.lock(), NamedDhtPorts::default());
}

#[test]
fn metadata_past_the_token_limit_is_refused() {
    // An info dict with a last key the reader ignores, a list of `strings`
    // empty strings: its key, the list, the strings and its end are each a
    // token.
    fn with_padding(strings: usize) -> Bytes {
        let info = info_bytes(1);
        let (end, dict) = info.split_last().unwrap();
        assert_eq!(*end, b'e');
        Bytes::from([dict, b"4:zzzzl", &b"0:".repeat(strings), b"ee"].concat())
    }
    let info = info_bytes(1);
    let own = (1..)
        .find(|&n| {
            crate::bencode::from_bytes_limited::<
                crate::core::torrent_metainfo::TorrentMetaV1Info<ByteBuf>,
            >(&info, n)
            .is_ok()
        })
        .unwrap();
    let fits = super::MAX_TORRENT_TOKENS - own - 3;
    assert!(super::decode_info(with_padding(fits)).is_ok());
    assert!(matches!(
        super::decode_info(with_padding(fits + 1)),
        Err(crate::bencode::DeserializeError::TokenLimit)
    ));
}

// libtorrent `ut_metadata_peer_plugin::on_extension_handshake`
// (ut_metadata.cpp:178-196): a peer that names ut_metadata and no
// metadata_size, or one of zero, is marked as having no metadata and still
// asked (`maybe_send_request`): for the first piece while the size is
// unknown (`ut_metadata_plugin::metadata_request`, ut_metadata.cpp:461-495).
// The connection stays.
#[tokio::test]
async fn a_peer_that_names_no_metadata_size_is_kept_and_asked_for_the_first_piece() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    for size in [None, Some(0)] {
        let (peer, _writes) = handler(&fetch);
        let named = ExtendedHandshake {
            metadata_size: size,
            ..ExtendedHandshake::new()
        };
        peer.on_extended_handshake(&named).unwrap();
        assert_eq!(requested(&peer), [0], "{size:?}");
        assert_eq!(*peer.standing.shown.lock(), Shown::NoSize, "{size:?}");
    }
    assert_eq!(fetch.set.lock().size(), 0);
}

// libtorrent ut_metadata.cpp:365-367: a reject holds the peer's requests a
// minute, on the same connection. A later extended handshake that names a
// size sizes the buffer and makes the peer a source as any other, and the
// `total_size` of the piece it sends completes the metadata.
#[tokio::test(start_paused = true)]
async fn a_peer_with_no_metadata_size_waits_a_minute_after_a_reject_and_is_used_once_it_names_one()
{
    let info = info_bytes(1);
    let size = u32::try_from(info.len()).unwrap();
    let fetch = MetadataFetch::new(hashes_of(&info), None);
    let (peer, _writes) = handler(&fetch);
    let (result_tx, result) = oneshot::channel();
    *peer.result_tx.lock() = Some(result_tx);

    peer.on_extended_handshake(&ExtendedHandshake::new())
        .unwrap();
    assert_eq!(requested(&peer), [0]);
    peer.on_received_message(Message::Extended(ExtendedMessage::UtMetadata(
        UtMetadata::Reject(0),
    )))
    .await
    .unwrap();
    let rejected = Instant::now();
    assert!(matches!(*peer.standing.shown.lock(), Shown::Rejected(at) if at == rejected));
    assert!(requested(&peer).is_empty());
    assert!(peer.requests.state.lock().limit >= rejected + REJECTED_WAIT);

    peer.on_extended_handshake(&naming(size)).unwrap();
    assert_eq!(*peer.standing.shown.lock(), Shown::Source);
    assert_eq!(fetch.set.lock().size(), size);
    assert!(requested(&peer).is_empty());

    tokio::time::advance(REJECTED_WAIT).await;
    assert_eq!(requested(&peer), [0]);
    answer(&peer, &info, 0).await;
    let (_, info_bytes) = result.await.unwrap().unwrap();
    assert_eq!(info_bytes.as_ref(), &info[..]);
}

// A piece from a peer that named no size sizes the buffer by its
// `total_size` (libtorrent `ut_metadata_plugin::received_metadata`).
#[tokio::test]
async fn the_first_piece_of_a_peer_with_no_metadata_size_sizes_the_metadata() {
    let info = info_bytes(1);
    let fetch = MetadataFetch::new(hashes_of(&info), None);
    let (peer, _writes) = handler(&fetch);
    let (result_tx, result) = oneshot::channel();
    *peer.result_tx.lock() = Some(result_tx);

    peer.on_extended_handshake(&ExtendedHandshake::new())
        .unwrap();
    assert_eq!(requested(&peer), [0]);
    answer(&peer, &info, 0).await;
    assert_eq!(*peer.standing.shown.lock(), Shown::Source);
    let (_, info_bytes) = result.await.unwrap().unwrap();
    assert_eq!(info_bytes.as_ref(), &info[..]);
}

// A peer that names no ut_metadata, or speaks no extension protocol, stays
// connected and is asked nothing: libtorrent `on_extension_handshake`
// returns false for it, which takes the extension off the connection and
// keeps the connection; one with no extension bit gets no ut_metadata at
// all (`bt_peer_connection::on_handshake`).
#[tokio::test]
async fn a_peer_without_ut_metadata_stays_connected_and_is_asked_nothing() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, _writes) = handler(&fetch);
    let mut named = naming(40_000);
    named.m.ut_metadata = None;
    peer.on_extended_handshake(&named).unwrap();
    assert!(peer.requests.set().is_none());
    assert_eq!(*peer.standing.shown.lock(), Shown::NoUtMetadata);

    let (plain, _writes) = handler(&fetch);
    let mut handshake = Handshake::new(Id20::new([2; 20]), Id20::new([3; 20]));
    handshake.reserved = 0;
    plain
        .on_handshake(handshake, crate::stream_connect::ConnectionKind::Tcp, false)
        .unwrap();
    assert_eq!(*plain.standing.shown.lock(), Shown::NoUtMetadata);
    assert_eq!(fetch.set.lock().size(), 0);
}

// A peer that speaks no extension protocol, or names no ut_metadata, is
// found unable to serve the metadata as its handshake is read, while its
// connection stays open; one that names ut_metadata is not, whether or not
// it names a size.
#[tokio::test]
async fn a_peer_without_ut_metadata_is_found_unable_at_its_handshake() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let mut unable = fetch.unable.subscribe();

    let (mut plain, _plain_writes) = handler(&fetch);
    plain.addr = crate::peer_handle::PeerHandle::from(addr(1));
    let mut handshake = Handshake::new(Id20::new([2; 20]), Id20::new([3; 20]));
    handshake.reserved = 0;
    plain
        .on_handshake(handshake, crate::stream_connect::ConnectionKind::Tcp, false)
        .unwrap();
    assert!(unable.has_changed().unwrap());
    assert_eq!(*unable.borrow_and_update(), [addr(1)].into());

    let (mut no_ut, _no_ut_writes) = handler(&fetch);
    no_ut.addr = crate::peer_handle::PeerHandle::from(addr(2));
    let extended = Handshake::new(Id20::new([2; 20]), Id20::new([3; 20]));
    assert!(extended.supports_extended());
    no_ut
        .on_handshake(extended, crate::stream_connect::ConnectionKind::Tcp, false)
        .unwrap();
    assert!(!unable.has_changed().unwrap());
    let mut named = naming(40_000);
    named.m.ut_metadata = None;
    no_ut.on_extended_handshake(&named).unwrap();
    assert_eq!(*unable.borrow_and_update(), [addr(1), addr(2)].into());

    let (mut sized, _sized_writes) = handler(&fetch);
    sized.addr = crate::peer_handle::PeerHandle::from(addr(3));
    sized.on_extended_handshake(&naming(40_000)).unwrap();
    let (mut unsized_peer, _unsized_writes) = handler(&fetch);
    unsized_peer.addr = crate::peer_handle::PeerHandle::from(addr(4));
    unsized_peer
        .on_extended_handshake(&ExtendedHandshake::new())
        .unwrap();
    assert!(!unable.has_changed().unwrap());
    assert_eq!(*unable.borrow(), [addr(1), addr(2)].into());
}

// A peer found unable for naming no ut_metadata that names it in a later
// extended handshake (BEP 10) is unable no more, and is asked as any
// other; one that names it again changes nothing more.
#[tokio::test]
async fn a_peer_that_names_ut_metadata_later_is_unable_no_more() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let mut unable = fetch.unable.subscribe();
    let (mut peer, _writes) = handler(&fetch);
    peer.addr = crate::peer_handle::PeerHandle::from(addr(1));
    let (mut other, _other_writes) = handler(&fetch);
    other.addr = crate::peer_handle::PeerHandle::from(addr(2));
    for peer in [&peer, &other] {
        let mut named = naming(40_000);
        named.m.ut_metadata = None;
        peer.on_extended_handshake(&named).unwrap();
    }
    assert_eq!(*unable.borrow_and_update(), [addr(1), addr(2)].into());

    peer.on_extended_handshake(&naming(40_000)).unwrap();
    assert!(unable.has_changed().unwrap());
    assert_eq!(*unable.borrow_and_update(), [addr(2)].into());
    assert!(peer.requests.set().is_some());
    assert_eq!(*peer.standing.shown.lock(), Shown::Source);

    peer.on_extended_handshake(&naming(40_000)).unwrap();
    assert!(!unable.has_changed().unwrap());
}

async fn reject(peer: &Handler, piece: u32) {
    peer.on_received_message(Message::Extended(ExtendedMessage::UtMetadata(
        UtMetadata::Reject(piece),
    )))
    .await
    .unwrap();
}

// A peer that named ut_metadata and no metadata_size and rejects a request
// is fetching the metadata itself: the fetch marks it unable at the reject,
// and while marked it keeps nothing able against a stale failed
// connection. It is asked again after its limit as before. A later
// handshake naming no size keeps the mark; one naming a size, or a piece it
// sends, withdraws it, and the connection keeps its address able again.
#[tokio::test(start_paused = true)]
async fn a_peer_with_no_metadata_size_that_rejects_is_unable_until_it_shows_it_can_serve() {
    let info = info_bytes(1);
    let size = u32::try_from(info.len()).unwrap();
    for by_piece in [false, true] {
        let fetch = MetadataFetch::new(hashes_of(&info), None);
        let mut unable = fetch.unable.subscribe();
        let (peer, _writes) = handler(&fetch);
        let (result_tx, result) = oneshot::channel();
        *peer.result_tx.lock() = Some(result_tx);

        peer.on_extended_handshake(&ExtendedHandshake::new())
            .unwrap();
        assert_eq!(requested(&peer), [0]);
        // Named ut_metadata: it keeps its address able.
        assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(addr(1))));
        assert!(!unable.has_changed().unwrap());

        reject(&peer, 0).await;
        assert!(unable.has_changed().unwrap());
        assert_eq!(*unable.borrow_and_update(), [addr(1)].into());
        // Marked, it shields nothing: a stale failure marks its address.
        assert!(fetch.found_able(addr(1)));
        assert!(fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(addr(1))));
        unable.borrow_and_update();
        // A handshake naming no size: still marked.
        peer.on_extended_handshake(&ExtendedHandshake::new())
            .unwrap();
        assert!(!unable.has_changed().unwrap());

        // Asked again once its limit has passed, on the same connection.
        assert!(requested(&peer).is_empty());
        tokio::time::advance(REJECTED_WAIT).await;
        assert_eq!(requested(&peer), [0]);
        if by_piece {
            answer(&peer, &info, 0).await;
        } else {
            peer.on_extended_handshake(&naming(size)).unwrap();
        }
        assert!(unable.has_changed().unwrap(), "by piece {by_piece}");
        assert!(unable.borrow_and_update().is_empty(), "by piece {by_piece}");
        // Unmarked, it keeps its address able again.
        assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(addr(1))));
        if by_piece {
            let (_, info_bytes) = result.await.unwrap().unwrap();
            assert_eq!(info_bytes.as_ref(), &info[..]);
        }
    }
}

// A peer that sized the metadata is never marked for a reject.
#[tokio::test]
async fn a_peer_that_named_a_size_is_not_marked_for_a_reject() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, _writes) = handler(&fetch);
    peer.on_extended_handshake(&naming(40_000)).unwrap();
    assert_eq!(requested(&peer), [0, 1]);
    reject(&peer, 0).await;
    assert!(fetch.unable.borrow().is_empty());
    assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(addr(1))));
}

// A peer that showed the extension bit and sent no extended handshake within
// the bound is marked unable, and while marked shields nothing; its late
// extended handshake naming ut_metadata withdraws the mark, whether it
// names a size or not, and one naming no ut_metadata leaves it unable for
// that. A handshake in before the bound passes leaves nothing to mark.
#[tokio::test]
async fn a_peer_silent_past_the_bound_is_unable_until_its_extended_handshake_comes() {
    let mut no_ut_metadata = naming(40_000);
    no_ut_metadata.m.ut_metadata = None;
    for (late, withdrawn) in [
        (naming(40_000), true),
        (ExtendedHandshake::new(), true),
        (no_ut_metadata, false),
    ] {
        let fetch = MetadataFetch::new(metadata(10).1, None);
        let (peer, _writes) = handler(&fetch);
        assert!(fetch.found_silent(&peer.standing, peer.addr));
        assert_eq!(*fetch.unable.borrow(), [addr(1)].into());
        assert!(fetch.found_able(addr(1)));
        assert!(fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(addr(1))));

        peer.on_extended_handshake(&late).unwrap();
        if withdrawn {
            assert!(fetch.unable.borrow().is_empty());
            assert!(!fetch.found_unable_by_failure(crate::peer_handle::PeerHandle::from(addr(1))));
        } else {
            assert_eq!(*fetch.unable.borrow(), [addr(1)].into());
        }
        // The bound passing again changes nothing.
        assert!(!fetch.found_silent(&peer.standing, peer.addr));
    }

    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, _writes) = handler(&fetch);
    peer.on_extended_handshake(&ExtendedHandshake::new())
        .unwrap();
    assert!(!fetch.found_silent(&peer.standing, peer.addr));
    assert!(fetch.unable.borrow().is_empty());
}

// The mark falls on the connection's address only where no other
// connection keeps it able: a peer connected to us twice, once marked and
// once able, stays able.
#[tokio::test]
async fn a_mark_spares_an_address_another_connection_keeps_able() {
    let from = SocketAddr::from(([10, 0, 0, 1], 50_123));
    let listen = SocketAddr::from(([10, 0, 0, 1], 6881));
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let _able = incoming_names_ut_metadata(&fetch, from, listen.port(), false);
    let (mut silent, _writes) = handler(&fetch);
    silent.addr = crate::peer_handle::PeerHandle::from(listen);
    assert!(!fetch.found_silent(&silent.standing, silent.addr));
    assert!(fetch.unable.borrow().is_empty());

    // An incoming peer marked for a reject marks where it listens too.
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, _writes) = incoming(&fetch, from);
    let mut no_size = stating(listen.port().into(), true);
    no_size.metadata_size = None;
    peer.on_extended_handshake(&no_size).unwrap();
    reject(&peer, 0).await;
    assert_eq!(*fetch.unable.borrow(), [from, listen].into());
}

// The extended handshake is overdue the bound after the BitTorrent
// handshake that showed the extension bit, and not before; the request
// loop's own clock says so, once. One that comes in time leaves nothing
// overdue.
#[tokio::test(start_paused = true)]
async fn the_extended_handshake_is_overdue_at_the_handshake_bound() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, _writes) = handler(&fetch);
    let handshake = Handshake::new(Id20::new([2; 20]), Id20::new([3; 20]));
    peer.on_handshake(handshake, crate::stream_connect::ConnectionKind::Tcp, false)
        .unwrap();
    let overdue = std::sync::atomic::AtomicUsize::new(0);
    let silent = || {
        overdue.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    };
    let mut next = Box::pin(peer.requests.next(&silent));
    assert!((&mut next).now_or_never().is_none());
    tokio::time::advance(DEFAULT_HANDSHAKE_TIMEOUT - Duration::from_millis(1)).await;
    assert!((&mut next).now_or_never().is_none());
    assert_eq!(overdue.load(std::sync::atomic::Ordering::Relaxed), 0);
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!((&mut next).now_or_never().is_none());
    assert_eq!(overdue.load(std::sync::atomic::Ordering::Relaxed), 1);
    tokio::time::advance(DEFAULT_HANDSHAKE_TIMEOUT).await;
    assert!((&mut next).now_or_never().is_none());
    assert_eq!(overdue.load(std::sync::atomic::Ordering::Relaxed), 1);
    drop(next);

    let (peer, _writes) = handler(&fetch);
    let handshake = Handshake::new(Id20::new([2; 20]), Id20::new([3; 20]));
    peer.on_handshake(handshake, crate::stream_connect::ConnectionKind::Tcp, false)
        .unwrap();
    peer.on_extended_handshake(&naming(40_000)).unwrap();
    assert!(peer.requests.state.lock().extended_by.is_none());
}

// At its connection cap the fetch closes, for a peer waiting to join, first
// one that speaks no ut_metadata, then one that rejected a request, the one
// longest since its reject first, then one that named no metadata_size and
// has not answered, then one whose extended handshake has not come, the
// one longest since its BitTorrent handshake first; never one that named a
// size or sent a piece, nor one still opening.
#[tokio::test(start_paused = true)]
async fn room_is_made_by_closing_the_peers_that_cannot_give_the_metadata_in_order() {
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let source = fetch.stand();
    source.show(Shown::Source);
    let nothing = fetch.stand();
    let no_size = fetch.stand();
    no_size.names_no_size();
    let rejected_later = fetch.stand();
    rejected_later.names_no_size();
    let rejected_first = fetch.stand();
    rejected_first.names_no_size();
    rejected_first.rejected(Instant::now());
    tokio::time::advance(Duration::from_secs(1)).await;
    rejected_later.rejected(Instant::now());
    let no_ut_metadata = fetch.stand();
    no_ut_metadata.show(Shown::NoUtMetadata);
    let shaken_later = fetch.stand();
    shaken_later.show(Shown::Shaken(Instant::now()));
    let shaken_first = fetch.stand();
    shaken_first.show(Shown::Shaken(Instant::now() - Duration::from_secs(1)));

    for (closed, name) in [
        (&no_ut_metadata, "no ut_metadata"),
        (&rejected_first, "rejected first"),
        (&rejected_later, "rejected later"),
        (&no_size, "no size"),
        (&shaken_first, "shaken first"),
        (&shaken_later, "shaken later"),
    ] {
        assert!(fetch.make_room(), "{name}");
        assert_eq!(*closed.shown.lock(), Shown::Evicted, "{name}");
        assert!(closed.evict.notified().now_or_never().is_some(), "{name}");
    }
    assert!(!fetch.make_room());
    assert_eq!(*source.shown.lock(), Shown::Source);
    assert_eq!(*nothing.shown.lock(), Shown::Nothing);
    // A source stays one whatever it does after.
    source.names_no_size();
    source.rejected(Instant::now());
    assert_eq!(*source.shown.lock(), Shown::Source);
}

// The fetch's 128 connections finished their BitTorrent handshake and sent
// no extended handshake; a 129th peer is named. The one longest since its
// handshake closes for it (libtorrent `compare_disconnect_peer`: of peers
// that sent nothing, the one heard from least recently), the newcomer is
// dialled and gives the metadata, and the peer closed stays on the list
// with no failure counted.
#[tokio::test(start_paused = true)]
async fn a_full_fetch_closes_the_oldest_peer_whose_extended_handshake_has_not_come() {
    let (metadata, hashes) = metadata(10);
    let (connector, mut dials) = connector().await;
    let fetch = MetadataFetch::new(hashes, None);
    let first: Vec<SocketAddr> = (1..=128).map(addr).collect();
    let newcomer = addr(1000);
    let (named_tx, named) = futures::channel::mpsc::unbounded();
    let options = PeerConnectionOptions {
        read_write_timeout: Some(NO_TIMEOUT),
        ..Default::default()
    };
    let run = read_metainfo_from_peer_receiver(
        Id20::new([1; 20]),
        fetch.clone(),
        MetadataPeers {
            list: PeerList::resumed(first.iter().copied(), &[], []),
            stream: named,
            order: Default::default(),
            networks: crate::session::Networks::PUBLIC,
            book: Arc::new(crate::peer_book::PeerBook::new(
                crate::peer_book::PEER_BOOK_LIMIT,
            )),
            incoming: None,
            slots: crate::test_support::slots(),
        },
        Some(options),
        connector,
        "test".to_owned(),
    );
    let peers = async {
        let mut open = std::collections::HashMap::new();
        let mut oldest = None;
        while open.len() < first.len() {
            let (addr, stream) = dials.recv().await.unwrap();
            let peer = MockPeer::greet(stream, hashes).await;
            open.insert(addr, peer);
            // Each handshake is a millisecond after the one before, well
            // inside the time the dials still waiting on theirs are given.
            while fetch.shaken() < open.len() {
                tokio::task::yield_now().await;
            }
            oldest.get_or_insert(addr);
            tokio::time::advance(Duration::from_millis(1)).await;
        }
        named_tx
            .unbounded_send((
                crate::peer_handle::PeerHandle::from(newcomer),
                crate::type_aliases::PeerSourceFlag::Tracker,
            ))
            .unwrap();
        let (addr, stream) = dials.recv().await.unwrap();
        assert_eq!(addr, newcomer);
        let closed = futures::future::select_all(open.iter_mut().map(|(addr, peer)| {
            Box::pin(async move {
                assert_eq!(peer.next_request().await, None);
                *addr
            })
        }))
        .await
        .0;
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        let piece = peer.next_request().await.unwrap();
        peer.send_piece(&metadata, piece).await;
        (closed, oldest.unwrap(), open, peer)
    };

    let (found, (closed, oldest, _open, _peer)) = tokio::join!(run, peers);
    let ReadMetainfoResult::Found {
        info_bytes, peers, ..
    } = found
    else {
        panic!("no metadata");
    };
    assert_eq!(info_bytes.as_ref(), metadata.as_ref());
    assert_eq!(closed, oldest);
    assert!(!fetch.unable.borrow().contains(&closed));
    let list = PeerStates::founded_on(peers, Default::default(), 0);
    assert_eq!(
        list.with_peer(closed.into(), |peer| peer.failcount()),
        Some(0)
    );
}

// The fetch's 128 connections are peers that speak no ut_metadata; a 129th
// peer is named. One of the 128 closes for it, the newcomer is dialled and
// gives the metadata, and the peer closed stays on the list with no failure
// counted. Every connection still open is handed over.
#[tokio::test(start_paused = true)]
async fn a_full_fetch_closes_a_peer_without_ut_metadata_for_a_waiting_one() {
    let (metadata, hashes) = metadata(10);
    let (connector, mut dials) = connector().await;
    let fetch = MetadataFetch::new(hashes, None);
    let first: Vec<SocketAddr> = (1..=128).map(addr).collect();
    let newcomer = addr(1000);
    let (named_tx, named) = futures::channel::mpsc::unbounded();
    let options = PeerConnectionOptions {
        read_write_timeout: Some(NO_TIMEOUT),
        ..Default::default()
    };
    let run = read_metainfo_from_peer_receiver(
        Id20::new([1; 20]),
        fetch.clone(),
        MetadataPeers {
            list: PeerList::resumed(first.iter().copied(), &[], []),
            stream: named,
            order: Default::default(),
            networks: crate::session::Networks::PUBLIC,
            book: Arc::new(crate::peer_book::PeerBook::new(
                crate::peer_book::PEER_BOOK_LIMIT,
            )),
            incoming: None,
            slots: crate::test_support::slots(),
        },
        Some(options),
        connector,
        "test".to_owned(),
    );
    let peers = async {
        let mut open = std::collections::HashMap::new();
        while open.len() < first.len() {
            let (addr, stream) = dials.recv().await.unwrap();
            let mut peer = MockPeer::greet(stream, hashes).await;
            let mut named = ExtendedHandshake::new();
            named.m.ut_metadata = None;
            peer.send(Message::Extended(ExtendedMessage::Handshake(named)))
                .await;
            open.insert(addr, peer);
        }
        while fetch.shown(Shown::NoUtMetadata) < first.len() {
            tokio::task::yield_now().await;
        }
        named_tx
            .unbounded_send((
                crate::peer_handle::PeerHandle::from(newcomer),
                crate::type_aliases::PeerSourceFlag::Tracker,
            ))
            .unwrap();
        let (addr, stream) = dials.recv().await.unwrap();
        assert_eq!(addr, newcomer);
        // The one closed reads its end; the others are asked nothing.
        let closed = futures::future::select_all(open.iter_mut().map(|(addr, peer)| {
            Box::pin(async move {
                assert_eq!(peer.next_request().await, None);
                *addr
            })
        }))
        .await
        .0;
        let mut peer = MockPeer::greet(stream, hashes).await;
        peer.send_extended_handshake(u32::try_from(metadata.len()).unwrap())
            .await;
        let piece = peer.next_request().await.unwrap();
        peer.send_piece(&metadata, piece).await;
        (closed, open, peer)
    };

    let (found, (closed, _open, _peer)) = tokio::join!(run, peers);
    let ReadMetainfoResult::Found {
        info_bytes,
        peers,
        kept,
        ..
    } = found
    else {
        panic!("no metadata");
    };
    assert_eq!(info_bytes.as_ref(), metadata.as_ref());
    let kept: std::collections::HashSet<_> = kept
        .iter()
        .filter_map(|kept| kept.handed.checked.peer.addr())
        .collect();
    assert_eq!(kept.len(), first.len());
    assert!(kept.contains(&newcomer));
    assert!(!kept.contains(&closed));
    // Each of the 128 was found unable at its extended handshake, and stays
    // so; the newcomer, which named ut_metadata, was not.
    let unable = fetch.unable.borrow().clone();
    assert_eq!(unable, first.iter().copied().collect());
    assert!(!unable.contains(&newcomer));
    let list = PeerStates::founded_on(peers, Default::default(), 0);
    assert_eq!(
        list.with_peer(closed.into(), |peer| peer.failcount()),
        Some(0)
    );
}

// The connection of a metadata fetch to a peer that names ut_metadata and
// then asks for a piece `asks` times over, reading nothing.
fn asked_for_metadata(
    peer: Handler,
    writes: mpsc::UnboundedReceiver<WriterRequest>,
    connector: Arc<StreamConnector>,
    asks: usize,
) -> (
    impl Future<Output = crate::Result<crate::peer_connection::HandOver>>,
    DuplexStream,
    Vec<u8>,
) {
    let hashes = metadata(10).1;
    let (ours, theirs) = tokio::io::duplex(1 << 16);
    let (reader, writer) = halves(ours);
    let checked = CheckedIncomingConnection {
        opened_by_peer: true,
        kind: ConnectionKind::Tcp,
        peer: peer.addr,
        reader,
        writer: writer.into(),
        read_buf: ReadBuf::new(),
        handshake: Handshake::new(hashes.v1.unwrap(), Id20::new([2; 20])),
        encryption: crate::mse::Encryption::None,
        meter: Default::default(),
    };
    let connection = PeerConnection::new(
        peer.addr,
        hashes,
        Id20::new([1; 20]),
        peer,
        None,
        BlockingSpawner::new(1),
        connector,
    );
    let mut wire = frames_of(
        &Message::Extended(ExtendedMessage::Handshake(naming(40_000))),
        1,
    );
    wire.extend(frames_of(&metadata_request(), asks));
    let run = async move { connection.manage_peer_resumed(writes, checked, None).await };
    (run, theirs, wire)
}

fn metadata_request() -> Message<'static> {
    Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(3)))
}

// Before the metadata is in, a peer that asks for it over and over is
// rejected each time: one that reads none of the rejects stops being read,
// and one that reads gets a reject for each.
#[tokio::test]
async fn a_peer_asking_a_fetch_for_metadata_waits_for_its_rejects_to_be_read() {
    const ASKS: usize = 20_000;
    let (connector, _dials) = connector().await;
    tokio::time::pause();
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, writes) = handler(&fetch);
    let tx = peer.writer_tx.clone();
    let (connection, theirs, asks) = asked_for_metadata(peer, writes, connector, ASKS);
    let mut flood = Flood::new(connection, tx.answers(), theirs, asks);
    flood.until_shut(64).await;
    let reject = frames_of(
        &Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Reject(3))),
        1,
    );
    flood
        .read_replies(ASKS, &reject[4..], std::future::pending())
        .await;
}

// A fetch that ends while a peer's answers pile up hands its connection
// over all the same: the reader, stopped at the backlog, does not wait for a
// writer that waits for it.
#[tokio::test]
async fn a_connection_stopped_at_its_backlog_is_handed_over() {
    const ASKS: usize = 40_000;
    let (connector, _dials) = connector().await;
    tokio::time::pause();
    let fetch = MetadataFetch::new(metadata(10).1, None);
    let (peer, writes) = handler(&fetch);
    let tx = peer.writer_tx.clone();
    let (connection, theirs, asks) = asked_for_metadata(peer, writes, connector, ASKS);
    let mut flood = Flood::new(connection, tx.answers(), theirs, asks);
    // The hand-over is asked for behind more rejects than the stream holds,
    // so the reader is at the limit before the writer comes to it.
    flood.until_held(1 << 18).await;
    assert!(tx.hand_over());
    flood.until_shut(64).await;
    assert!(flood.read_to_the_end().await.is_ok());
}
