// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A connection over an I2P link, on a paused clock: its timeouts, its
//! encryption and its extension handshake, each read against TCP's.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::Instant;

use super::{HASH, Quiet, Unanswered, connection};
use crate::buffers::ByteBuf;
use crate::core::hash_id::{Id20, InfoHashes};
use crate::core::lengths::ChunkInfo;
use crate::i2p::I2pTransport;
use crate::i2p::fake::{FakeEndpoint, FakeI2p};
use crate::mse::EncryptionPolicy;
use crate::network::{BoxAsyncReadVectored, BoxAsyncWrite, I2pLeg};
use crate::peer_book::{PEER_BOOK_LIMIT, PeerBook};
use crate::peer_connection::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_HANDSHAKE_TIMEOUT, DEFAULT_READ_WRITE_TIMEOUT, PeerConnection,
};
use crate::peer_connection::{PeerConnectionHandler, WriterRequest};
use crate::peer_protocol::Handshake;
use crate::peer_protocol::Message;
use crate::peer_protocol::extended::handshake::ExtendedHandshake;
use crate::peer_protocol::extended::i2p_pex::I2pPex;
use crate::spawn_utils::BlockingSpawner;
use crate::stream_connect::ConnectionKind;
use crate::stream_connect::{StreamConnector, StreamConnectorArgs};
use crate::{Error, peer_connection::PeerConnectionOptions};

/// An outgoing connection from `ours` to `theirs`' destination, over I2P
/// alone, under `encryption`.
async fn over_i2p(
    ours: &Arc<FakeEndpoint>,
    theirs: &Arc<FakeEndpoint>,
    encryption: EncryptionPolicy,
) -> PeerConnection<Quiet> {
    over_i2p_to(ours, theirs, encryption, Quiet).await
}

/// [`over_i2p`], its messages handed to `handler`.
async fn over_i2p_to<H: PeerConnectionHandler + Send>(
    ours: &Arc<FakeEndpoint>,
    theirs: &Arc<FakeEndpoint>,
    encryption: EncryptionPolicy,
    handler: H,
) -> PeerConnection<H> {
    let i2p = Arc::new(I2pTransport::new(
        Arc::clone(ours) as Arc<dyn I2pLeg>,
        Arc::new(PeerBook::new(PEER_BOOK_LIMIT)),
        None,
    ));
    let peer = i2p.intern(theirs.hash().unwrap()).unwrap();
    let connector = StreamConnector::new(StreamConnectorArgs {
        enable_tcp: true,
        encryption,
        i2p: Some(i2p),
        ..StreamConnectorArgs::over(Arc::new(Unanswered))
    })
    .await
    .unwrap();
    PeerConnection::new(
        peer,
        InfoHashes {
            v1: Some(Id20::new(HASH)),
            v2: None,
        },
        Id20::new([1; 20]),
        handler,
        Some(PeerConnectionOptions::default()),
        BlockingSpawner::new(1),
        Arc::new(connector),
    )
}

/// The link `endpoint` takes next, from the peer's side.
async fn taken(endpoint: &FakeEndpoint) -> (BoxAsyncReadVectored, BoxAsyncWrite) {
    endpoint.accept().await.unwrap().0
}

// libtorrent 2.0.15 gives an I2P socket's handshake four times the
// handshake timeout (src/peer_connection.cpp:4978-4979,
// src/session_impl.cpp:3613), the encryption handshake included; TCP keeps
// the configured one (`an_outgoing_handshake_unanswered_ends_at_the_
// handshake_timeout`).
#[tokio::test(start_paused = true)]
async fn an_i2p_handshake_unanswered_ends_at_four_times_the_handshake_timeout() {
    for (encryption, step) in [
        (EncryptionPolicy::Disabled, crate::IoStep::Reading),
        (EncryptionPolicy::Require, crate::IoStep::Reading),
    ] {
        let (a, b) = FakeI2p::pair();
        let connection = over_i2p(&a, &b, encryption).await;
        let (_tx, rx) = mpsc::unbounded_channel();
        let start = Instant::now();
        let (result, _link) = tokio::join!(connection.manage_peer_outgoing(rx), taken(&b));
        assert!(
            matches!(result, Err(Error::Timeout(s)) if s == step),
            "{encryption:?}: {result:?}"
        );
        assert_eq!(
            start.elapsed(),
            DEFAULT_HANDSHAKE_TIMEOUT * 4,
            "{encryption:?}"
        );
    }
}

// The lookup of the peer's lease set may take its whole bound before the
// stream opens, so a connect over I2P is given that bound beyond the
// connect timeout (libtorrent 2.0.15 gives 20 s,
// src/peer_connection.cpp:4936-4938); TCP keeps the configured one
// (`a_connect_unanswered_is_given_up_at_the_connect_timeout`).
#[tokio::test(start_paused = true)]
async fn an_i2p_connect_is_given_the_lookup_bound_beyond_the_connect_timeout() {
    let (a, b) = FakeI2p::pair();
    a.set_delay(Duration::from_secs(3600));
    let connection = over_i2p(&a, &b, EncryptionPolicy::Disabled).await;
    let (_tx, rx) = mpsc::unbounded_channel();
    let start = Instant::now();
    let result = connection.manage_peer_outgoing(rx).await;
    assert!(
        matches!(
            result,
            Err(Error::ConnectTimeout(crate::ConnectStep::Connecting))
        ),
        "{result:?}"
    );
    assert_eq!(
        start.elapsed(),
        DEFAULT_CONNECT_TIMEOUT + weaver_i2p_proto::session::LOOKUP_BOUND
    );
}

// libtorrent 2.0.15 gives an I2P peer four times the peer timeout
// (src/peer_connection.cpp:261-264): a peer silent after its handshake is
// dropped 480 s on, where a TCP peer is dropped at 120 s
// (`a_keepalive_goes_out_at_half_the_read_timeout_unless_set`).
#[tokio::test(start_paused = true)]
async fn a_silent_i2p_peer_is_dropped_at_four_times_the_peer_timeout() {
    let (a, b) = FakeI2p::pair();
    let connection = over_i2p(&a, &b, EncryptionPolicy::Disabled).await;
    let (_tx, rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move { connection.manage_peer_outgoing(rx).await });
    let (mut read, mut write) = taken(&b).await;
    let mut theirs = [0; 68];
    read.read_exact(&mut theirs).await.unwrap();
    let mut ours = [0; 68];
    let len =
        Handshake::new(Id20::new(HASH), Id20::new([2; 20])).serialize_unchecked_len(&mut ours);
    write.write_all(&ours[..len]).await.unwrap();
    let start = Instant::now();
    // What we send is read and dropped, so no write waits on the peer.
    let drain = tokio::spawn(async move {
        let mut sink = [0; 1024];
        while read.read(&mut sink).await.is_ok_and(|n| n > 0) {}
    });
    let ended = task.await.unwrap();
    assert!(
        matches!(ended, Err(Error::Timeout(crate::IoStep::Reading))),
        "{ended:?}"
    );
    assert_eq!(start.elapsed(), DEFAULT_READ_WRITE_TIMEOUT * 4);
    drain.abort();
}

/// The first bytes a peer reads from a connection, and our extension
/// handshake's dictionary when the connection is not encrypted.
async fn first_bytes(
    connection: PeerConnection<Quiet>,
    peer: &FakeEndpoint,
    plain: bool,
) -> (Vec<u8>, Option<Vec<u8>>) {
    let (_tx, rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move { connection.manage_peer_outgoing(rx).await });
    let (mut read, mut write) = taken(peer).await;
    let mut first = vec![0; 68];
    read.read_exact(&mut first).await.unwrap();
    if !plain {
        task.abort();
        return (first, None);
    }
    let mut ours = [0; 68];
    let len =
        Handshake::new(Id20::new(HASH), Id20::new([2; 20])).serialize_unchecked_len(&mut ours);
    write.write_all(&ours[..len]).await.unwrap();
    let extended = extension_handshake(&mut read).await;
    task.abort();
    (first, Some(extended))
}

/// The dictionary of the extension handshake `read` carries next (BEP 10:
/// message 20, id 0), past any frame before it.
async fn extension_handshake(read: &mut BoxAsyncReadVectored) -> Vec<u8> {
    loop {
        let len = read.read_u32().await.unwrap() as usize;
        let mut frame = vec![0; len];
        read.read_exact(&mut frame).await.unwrap();
        if frame.starts_with(&[20, 0]) {
            return frame[2..].to_vec();
        }
    }
}

// An I2P link we open sends the plain handshake under every policy: I2P
// encrypts the stream end to end, and i2psnark bans a destination whose
// first bytes are not the protocol string (PeerAcceptor.java:101-135). Our
// extension handshake names no `yourip` on an I2P link
// (src/bt_peer_connection.cpp:2455-2459), and does on a TCP one.
#[tokio::test(start_paused = true)]
async fn an_i2p_link_is_plain_and_tells_no_yourip() {
    const PLAIN: &[u8] = b"\x13BitTorrent protocol";
    let (a, b) = FakeI2p::pair();
    let plain = over_i2p(&a, &b, EncryptionPolicy::Disabled).await;
    let (first, extended) = first_bytes(plain, &b, true).await;
    assert!(first.starts_with(PLAIN));
    let extended = extended.unwrap();
    assert!(
        !extended.windows(8).any(|w| w == b"6:yourip"),
        "{extended:?}"
    );

    let (a, b) = FakeI2p::pair();
    let required = over_i2p(&a, &b, EncryptionPolicy::Require).await;
    let (first, _) = first_bytes(required, &b, false).await;
    assert!(first.starts_with(PLAIN));

    let (tcp, mut dialed) = connection(EncryptionPolicy::Disabled).await;
    let (_tx, rx) = mpsc::unbounded_channel();
    let tcp = tokio::spawn(async move { tcp.manage_peer_outgoing(rx).await });
    let (_, stream) = dialed.recv().await.unwrap();
    let (mut read, mut write) = crate::peer_info_reader::tests::halves(stream);
    let mut first = vec![0; 68];
    read.read_exact(&mut first).await.unwrap();
    let mut ours = [0; 68];
    let len =
        Handshake::new(Id20::new(HASH), Id20::new([2; 20])).serialize_unchecked_len(&mut ours);
    write.write_all(&ours[..len]).await.unwrap();
    let extended = extension_handshake(&mut read).await;
    tcp.abort();
    assert!(first.starts_with(PLAIN));
    assert!(
        extended.windows(8).any(|w| w == b"6:yourip"),
        "{extended:?}"
    );
}

// An I2P link sends the plain handshake under every policy, required
// encryption included. A TCP link is unchanged: plain under Allow, MSE under
// Prefer (libtorrent `bt_peer_connection::on_connected`,
// src/bt_peer_connection.cpp:217-222 and 240-270, tries encryption first by
// `pe_support` over every link but SSL).
#[tokio::test(start_paused = true)]
async fn an_i2p_link_tries_the_plain_handshake_first() {
    const PLAIN: &[u8] = b"\x13BitTorrent protocol";
    for (policy, plain) in [
        (EncryptionPolicy::Allow, true),
        (EncryptionPolicy::Prefer, true),
        (EncryptionPolicy::Require, true),
    ] {
        let (a, b) = FakeI2p::pair();
        let connection = over_i2p(&a, &b, policy).await;
        let (first, _) = first_bytes(connection, &b, false).await;
        assert_eq!(first.starts_with(PLAIN), plain, "{policy:?}");
    }

    for (policy, plain) in [
        (EncryptionPolicy::Allow, true),
        (EncryptionPolicy::Prefer, false),
    ] {
        let (tcp, mut dialed) = connection(policy).await;
        let (_tx, rx) = mpsc::unbounded_channel();
        let tcp = tokio::spawn(async move { tcp.manage_peer_outgoing(rx).await });
        let (_, stream) = dialed.recv().await.unwrap();
        let (mut read, _write) = crate::peer_info_reader::tests::halves(stream);
        let mut first = vec![0; 68];
        read.read_exact(&mut first).await.unwrap();
        tcp.abort();
        assert_eq!(first.starts_with(PLAIN), plain, "{policy:?}");
    }
}

/// A handler that rings `named` as the peer's extension handshake is taken:
/// the ids it names are ours to address from then on.
struct Named(Arc<tokio::sync::Notify>);

impl PeerConnectionHandler for Named {
    fn should_send_bitfield(&self) -> bool {
        false
    }
    fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
        Ok(0)
    }
    fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
        Ok(())
    }
    fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
        self.0.notify_one();
        Ok(())
    }
    async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
        Ok(())
    }
    fn on_uploaded_bytes(&self, _: u32) {}
    fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
        Ok(())
    }
}

/// The next frame `read` carries that starts with `prefix`, past any other.
async fn frame_starting(read: &mut BoxAsyncReadVectored, prefix: &[u8]) -> Vec<u8> {
    loop {
        let len = read.read_u32().await.unwrap() as usize;
        let mut frame = vec![0; len];
        read.read_exact(&mut frame).await.unwrap();
        if frame.starts_with(prefix) {
            return frame;
        }
    }
}

// The longest I2P PEX message we send, MAX_I2P_PEX_ADDED peers and no
// dropped list, fits the writer's buffer and goes out whole, as its frame
// says, and the messages behind it follow.
#[tokio::test(start_paused = true)]
async fn the_longest_i2p_pex_message_goes_out_whole() {
    let (a, b) = FakeI2p::pair();
    let named = Arc::new(tokio::sync::Notify::new());
    let connection = over_i2p_to(
        &a,
        &b,
        EncryptionPolicy::Disabled,
        Named(Arc::clone(&named)),
    )
    .await;
    let (tx, rx) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move { connection.manage_peer_outgoing(rx).await });
    let (mut read, mut write) = taken(&b).await;
    let mut first = vec![0; 68];
    read.read_exact(&mut first).await.unwrap();
    let mut ours = [0; 68];
    let len =
        Handshake::new(Id20::new(HASH), Id20::new([2; 20])).serialize_unchecked_len(&mut ours);
    write.write_all(&ours[..len]).await.unwrap();
    extension_handshake(&mut read).await;
    // The peer names i2p_pex as 7.
    let theirs = b"d1:md7:i2p_pexi7eee";
    write
        .write_u32(u32::try_from(theirs.len()).unwrap() + 2)
        .await
        .unwrap();
    write.write_all(&[20, 0]).await.unwrap();
    write.write_all(theirs).await.unwrap();
    named.notified().await;

    let peer =
        |n: u32| crate::peer_book::DestHash::new(n.to_be_bytes().repeat(8).try_into().unwrap());
    let most = u32::try_from(crate::torrent_state::live::i2p_pex::MAX_I2P_PEX_ADDED).unwrap();
    let long = I2pPex::new((0..most).map(peer));
    assert!(long.frame_len() <= crate::peer_protocol::max_frame_len(None));
    let short = I2pPex::new([peer(1)]);
    for msg in [&long, &short] {
        tx.send(WriterRequest::I2pPex(msg.clone())).unwrap();
    }
    for msg in [&long, &short] {
        let frame = frame_starting(&mut read, &[20, 7]).await;
        let mut body = Vec::new();
        crate::bencode::bencode_serialize_to_writer(msg.as_borrowed(), &mut body).unwrap();
        assert_eq!(frame.len() + 4, msg.frame_len());
        assert_eq!(frame[2..], body[..]);
    }
    task.abort();
}

// An I2P dial hands the plain handshake to the stream's open, which sends it
// in the SYN, so an I2P peer has it with the first packet (i2psnark reads
// the protocol string before it answers, PeerAcceptor.java:64-75). It is
// sent once, under every policy, and counted as sent as the socket's bytes
// are.
#[tokio::test(start_paused = true)]
async fn an_i2p_dial_sends_its_handshake_once_with_the_open() {
    for policy in [
        EncryptionPolicy::Disabled,
        EncryptionPolicy::Allow,
        EncryptionPolicy::Prefer,
        EncryptionPolicy::Require,
    ] {
        let (a, b) = FakeI2p::pair();
        let i2p = Arc::new(I2pTransport::new(
            Arc::clone(&a) as Arc<dyn I2pLeg>,
            Arc::new(PeerBook::new(PEER_BOOK_LIMIT)),
            None,
        ));
        let peer = i2p.intern(b.hash().unwrap()).unwrap();
        let connector = StreamConnector::new(StreamConnectorArgs {
            enable_tcp: true,
            encryption: policy,
            i2p: Some(i2p),
            ..StreamConnectorArgs::over(Arc::new(Unanswered))
        })
        .await
        .unwrap();
        let mut handshake = [0; 68];
        let len = Handshake::new(Id20::new(HASH), Id20::new([1; 20]))
            .serialize_unchecked_len(&mut handshake);
        let (link, meter, encryption) = connector
            .connect_link(
                peer,
                crate::stream_connect::Transports::Any,
                crate::stream_connect::Guard::Mse(policy),
                &Id20::new(HASH),
                &handshake[..len],
                |_, _| true,
                DEFAULT_CONNECT_TIMEOUT,
                DEFAULT_HANDSHAKE_TIMEOUT,
                None,
                &crate::stream_connect::UtpSeen::default(),
                None,
                weaver_tunnel::i2p::session::Caller::SHARED,
            )
            .await
            .unwrap();
        assert!(!encryption.is_encrypted(), "{policy:?}");
        assert_eq!(*a.firsts.lock(), [handshake[..len].to_vec()], "{policy:?}");
        assert_eq!(meter.sent(), len as u64, "{policy:?}");
        let mut write = link.write.into_plain().unwrap();
        write.write_all(b"next").await.unwrap();
        let (mut read, _write) = taken(&b).await;
        let mut got = vec![0; len + 4];
        read.read_exact(&mut got).await.unwrap();
        assert_eq!(&got[..len], &handshake[..len], "{policy:?}");
        assert_eq!(&got[len..], b"next", "{policy:?}");
        assert_eq!(meter.sent(), len as u64 + 4, "{policy:?}");
    }
}
