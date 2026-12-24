// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a tracker is told of the bytes of a piece that failed its check and
//! of a block not used, as libtorrent tells it; what the operator sees of
//! the same bytes; and what the download cap is charged for them.
//!
//! Ruled by the operator, 2026-12-15: a failed piece counts as `corrupt` at
//! its whole length, padding that was never asked for included, and a block
//! not used counts as `redundant` at its whole length, padding in it
//! included (see `TorrentTotals::announced_downloaded`). These tests fail if
//! that changes.

use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use bytes::Bytes;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream},
    net::TcpListener,
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, Session, SessionOptions,
    core::hash_id::Id20,
    peer_info_reader::tests::Dialed,
    peer_protocol::Handshake,
    storage::StorageFactory,
    tests::{
        e2e_tracker_announces::{answer_with_peer, answering_tracker, param, tracker_session_opts},
        embedder_util::MemoryStorageFactory,
        test_util::setup_test_logging,
    },
    torrent_state::ManagedTorrentHandle,
    type_aliases::PeerSourceFlag,
};

const PIECE: u64 = 32768;
const BLOCK: u64 = 16384;
// File "a" ends 1,000 bytes into piece 1, and a pad file fills the rest of
// it; file "b" is piece 2.
const A: u64 = PIECE + 1000;
const PAD: u64 = PIECE - 1000;
const B: u64 = 1;
const TOTAL: u64 = A + PAD + B;

/// `n` bytes of the torrent, as an index or a length in memory.
fn at(n: u64) -> usize {
    usize::try_from(n).expect("the torrent fits in memory")
}

/// The torrent, v1 with a BEP 47 pad file after "a", and its bytes as laid
/// out in its pieces.
fn torrent() -> (Bytes, Arc<Vec<u8>>) {
    use crate::core::v2_test_torrent::bstr;
    use crate::sha1w::{ISha1, Sha1};

    let mut laid: Vec<u8> = (0..A).map(|i| (i % 251) as u8 ^ 0x5a).collect();
    laid.resize(at(A + PAD), 0);
    laid.push(0x77);
    let pieces: Vec<u8> = laid
        .chunks(at(PIECE))
        .flat_map(|piece| {
            let mut h = Sha1::new();
            h.update(piece);
            h.finish()
        })
        .collect();
    let mut info = b"d5:filesl".to_vec();
    info.extend_from_slice(format!("d6:lengthi{A}e4:pathl1:aee").as_bytes());
    info.extend_from_slice(format!("d4:attr1:p6:lengthi{PAD}e4:pathl4:.pad").as_bytes());
    info.extend(bstr(PAD.to_string().as_bytes()));
    info.extend_from_slice(b"ee");
    info.extend_from_slice(format!("d6:lengthi{B}e4:pathl1:bee").as_bytes());
    info.extend_from_slice(b"e4:name1:t12:piece length");
    info.extend_from_slice(format!("i{PIECE}e6:pieces").as_bytes());
    info.extend(bstr(&pieces));
    info.extend_from_slice(b"e");
    let mut torrent = b"d4:info".to_vec();
    torrent.extend_from_slice(&info);
    torrent.extend_from_slice(b"e");
    (torrent.into(), Arc::new(laid))
}

/// A peer at `addr` that has `have` of the pieces and answers each request
/// with the block asked for, the bytes of `bad` changed. It holds its
/// answers for piece `hold` until it is handed [`Hand::Release`] on `send`.
/// It answers the first connection the session dials to `addr`
/// ([`route_dials`]); any later one is held open and never answered.
struct Double {
    addr: SocketAddr,
    // Every byte written to the torrent.
    wrote: Arc<AtomicU64>,
    // The block payload of the answers to requests.
    payload: Arc<AtomicU64>,
    send: UnboundedSender<Hand>,
}

/// What a [`Double`] is handed to write.
enum Hand {
    /// These bytes as they are, part of a block or a whole one.
    Frame(Vec<u8>),
    /// The answers it holds, and these bytes behind them in the same write:
    /// the torrent may close the connection once it has the answers.
    Release(Vec<u8>),
}

#[derive(Clone, Copy)]
struct Serves {
    bitfield: u8,
    bad: Option<u32>,
    hold: Option<u32>,
}

impl Double {
    // The double, and where the connections dialled to it go.
    fn start(
        addr: SocketAddr,
        laid: Arc<Vec<u8>>,
        have: &[u32],
        bad: Option<u32>,
        hold: Option<u32>,
    ) -> (Self, UnboundedSender<DuplexStream>) {
        let (dialed, conns) = unbounded_channel();
        let mut bitfield = 0u8;
        for piece in have {
            bitfield |= 0x80 >> piece;
        }
        let wrote = Arc::new(AtomicU64::new(0));
        let payload = Arc::new(AtomicU64::new(0));
        let (send, sent) = unbounded_channel();
        let serves = Serves {
            bitfield,
            bad,
            hold,
        };
        tokio::spawn(serve(
            addr,
            conns,
            laid,
            serves,
            wrote.clone(),
            payload.clone(),
            sent,
        ));
        (
            Self {
                addr,
                wrote,
                payload,
                send,
            },
            dialed,
        )
    }
}

/// Hands each connection the session dials, through [`Dialed`], to the
/// double at the address dialled. A peer's address is the one dialled, so
/// the doubles stand at addresses of their own whatever the host has bound.
/// A dial to no double's address is refused: its connection closes.
fn route_dials(
    mut dials: UnboundedReceiver<(SocketAddr, DuplexStream)>,
    doubles: Vec<(SocketAddr, UnboundedSender<DuplexStream>)>,
) {
    tokio::spawn(async move {
        while let Some((addr, conn)) = dials.recv().await {
            if let Some((_, to)) = doubles.iter().find(|(at, _)| *at == addr) {
                let _ = to.send(conn);
            }
        }
    });
}

fn piece_frame(index: u32, begin: u32, data: &[u8]) -> Vec<u8> {
    let len = u32::try_from(9 + data.len()).expect("a block fits a frame");
    let mut frame = len.to_be_bytes().to_vec();
    frame.push(7);
    frame.extend(index.to_be_bytes());
    frame.extend(begin.to_be_bytes());
    frame.extend_from_slice(data);
    frame
}

async fn serve(
    addr: SocketAddr,
    // Unread past the first, the later connections are held open.
    mut conns: UnboundedReceiver<DuplexStream>,
    laid: Arc<Vec<u8>>,
    serves: Serves,
    wrote: Arc<AtomicU64>,
    payload: Arc<AtomicU64>,
    mut sent: UnboundedReceiver<Hand>,
) -> anyhow::Result<()> {
    let Serves {
        bitfield,
        bad,
        mut hold,
    } = serves;
    let mut held: Vec<Vec<u8>> = Vec::new();
    let mut conn = conns.recv().await.context("the session is gone")?;
    let mut theirs = [0u8; 68];
    conn.read_exact(&mut theirs).await?;
    let info_hash = Id20::new(theirs[28..48].try_into()?);
    let mut peer_id = [0x44; 20];
    peer_id[18..].copy_from_slice(&addr.port().to_be_bytes());
    let mut ours = Handshake::new(info_hash, Id20::new(peer_id));
    ours.reserved = 0;
    let mut hello = [0u8; 68];
    let len = ours.serialize_unchecked_len(&mut hello);
    let mut out = hello[..len].to_vec();
    // The bitfield, and an unchoke.
    out.extend([0, 0, 0, 2, 5, bitfield, 0, 0, 0, 1, 1]);
    write(&mut conn, &wrote, &out).await?;
    let (mut read, mut conn) = tokio::io::split(conn);
    loop {
        tokio::select! {
            hand = sent.recv() => {
                let Some(hand) = hand else { return Ok(()) };
                let bytes = match hand {
                    Hand::Frame(frame) => frame,
                    Hand::Release(behind) => {
                        hold = None;
                        held.push(behind);
                        std::mem::take(&mut held).concat()
                    }
                };
                write(&mut conn, &wrote, &bytes).await?;
            }
            len = read.read_u32() => {
                let Ok(len) = len else { return Ok(()) };
                let mut message = vec![0u8; len as usize];
                read.read_exact(&mut message).await?;
                // A request: index, begin, length.
                if let [6, rest @ ..] = message.as_slice() {
                    let word = |i: usize| u32::from_be_bytes(rest[i..i + 4].try_into().unwrap());
                    let (index, begin, length) = (word(0), word(4), word(8));
                    let from = u64::from(index) * PIECE + u64::from(begin);
                    let mut data = laid[at(from)..at(from + u64::from(length))].to_vec();
                    if Some(index) == bad {
                        data[0] ^= 0xff;
                    }
                    let frame = piece_frame(index, begin, &data);
                    payload.fetch_add(u64::from(length), Ordering::SeqCst);
                    if hold == Some(index) {
                        held.push(frame);
                    } else {
                        conn.write_all(&frame).await?;
                        wrote.fetch_add(frame.len() as u64, Ordering::SeqCst);
                    }
                }
            }
        }
    }
}

async fn write(
    conn: &mut (impl AsyncWrite + Unpin),
    wrote: &AtomicU64,
    bytes: &[u8],
) -> anyhow::Result<()> {
    conn.write_all(bytes).await?;
    wrote.fetch_add(bytes.len() as u64, Ordering::SeqCst);
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Announced {
    downloaded: u64,
    left: u64,
    corrupt: u64,
    redundant: u64,
}

impl Announced {
    fn of(query: &str) -> Self {
        let n = |key| param(query, key).and_then(|v| v.parse().ok()).unwrap();
        Self {
            downloaded: n("downloaded"),
            left: n("left"),
            corrupt: n("corrupt"),
            redundant: n("redundant"),
        }
    }
}

/// A torrent that took piece 1 from a peer that sent it wrong, and then
/// every piece from a peer that sent them right.
struct Run {
    session: Arc<Session>,
    handle: ManagedTorrentHandle,
    heard: UnboundedReceiver<String>,
    bad: Double,
    good: Double,
    laid: Arc<Vec<u8>>,
    // What the tracker heard once the piece failed.
    failed: Announced,
    _out: TempDir,
}

/// The next announce `heard` that is no `started` one.
async fn next_announce(heard: &mut UnboundedReceiver<String>) -> anyhow::Result<String> {
    loop {
        let query = heard.recv().await.context("the tracker stopped")?;
        if param(&query, "event") != Some("started") {
            return Ok(query);
        }
    }
}

async fn announce_now(
    handle: &ManagedTorrentHandle,
    heard: &mut UnboundedReceiver<String>,
) -> anyhow::Result<Announced> {
    // The `started` answered first, so this one is the next asked for.
    let status = handle.tracker_status().context("a live run has a table")?;
    status
        .subscribe()
        .wait_for(|rows| rows.iter().all(|row| !row.in_flight && row.last.is_some()))
        .await?;
    handle.force_reannounce(Duration::ZERO, None, true);
    Ok(Announced::of(&next_announce(heard).await?))
}

impl Run {
    // The run once the right peer is connected, which holds its answers
    // for piece `hold` until released.
    async fn start(name: &str, hold: Option<u32>) -> anyhow::Result<Self> {
        setup_test_logging();
        let (torrent, laid) = torrent();
        // The peer with piece 1 alone sends it wrong; the sole sender of a
        // failed piece is banned, by its address, so the peer that sends
        // it right is at another.
        let (bad, to_bad) = Double::start(
            (Ipv4Addr::new(127, 0, 0, 1), 6881).into(),
            laid.clone(),
            &[1],
            Some(1),
            None,
        );
        let (good, to_good) = Double::start(
            (Ipv4Addr::new(127, 0, 0, 2), 6882).into(),
            laid.clone(),
            &[0, 1, 2],
            None,
            hold,
        );
        let (dials, dialed) = unbounded_channel();
        route_dials(dialed, vec![(bad.addr, to_bad), (good.addr, to_good)]);
        let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let url = format!("http://{}/announce", tracker.local_addr()?);
        let mut heard = answering_tracker(tracker, answer_with_peer(bad.addr)?);
        let out = TempDir::with_prefix(name)?;
        let session = Session::new_with_opts(
            out.path().into(),
            SessionOptions {
                socket_factory: Arc::new(Dialed(dials)),
                connect: Some(ConnectionOptions {
                    enable_tcp: true,
                    enable_utp: None,
                    utp_on_demand: false,
                    peer_opts: None,
                }),
                ..tracker_session_opts()?
            },
        )
        .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(torrent),
                Some(AddTorrentOptions {
                    storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                    trackers: Some(vec![url]),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("expected a handle")?;
        while handle.totals().failed_bytes == 0 {
            tokio::task::yield_now().await;
        }
        let failed = announce_now(&handle, &mut heard).await?;
        handle
            .live()
            .context("not live")?
            .add_peer(good.addr, PeerSourceFlag::Tracker);
        Ok(Self {
            session,
            handle,
            heard,
            bad,
            good,
            laid,
            failed,
            _out: out,
        })
    }

    async fn completed(&mut self) -> anyhow::Result<Announced> {
        loop {
            let query = next_announce(&mut self.heard).await?;
            if param(&query, "event") == Some("completed") {
                return Ok(Announced::of(&query));
            }
        }
    }

    fn moved(&self) -> u64 {
        self.bad.payload.load(Ordering::SeqCst) + self.good.payload.load(Ordering::SeqCst)
    }
}

// The worked example. Piece 1 holds 1,000 bytes of "a" and 31,768 of
// padding: its first block, 16,384 bytes, is asked for whole, padding with
// it, and its second, padding alone, is not asked for. The peer that sends
// it wrong moved 16,384 bytes, and the piece fails: `corrupt` is the whole
// piece, 32,768, and `downloaded` is max(16,384 - 32,768, 0) = 0. The peer
// that sends every piece right moves piece 0 (32,768), piece 1's first
// block (16,384) and piece 2 (1): 49,153. In all 65,537 bytes moved, and
// `downloaded` is 65,537 - 32,768 = 32,769: 32,768 below the bytes that
// moved, and 16,384 below the 49,153 of the pieces that passed, the
// padding of the failed piece that never moved.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_failed_piece_is_announced_corrupt_at_its_whole_length_padding_included()
-> anyhow::Result<()> {
    let mut run = Run::start("waste_failed_piece", None).await?;
    let completed = run.completed().await?;
    assert_eq!(run.bad.payload.load(Ordering::SeqCst), BLOCK);
    assert_eq!(
        run.failed,
        Announced {
            downloaded: BLOCK.saturating_sub(PIECE),
            left: TOTAL,
            corrupt: PIECE,
            redundant: 0,
        }
    );
    let passed = run.good.payload.load(Ordering::SeqCst);
    assert_eq!(passed, PIECE + BLOCK + B);
    assert_eq!(run.moved(), 65_537);
    assert_eq!(
        completed,
        Announced {
            downloaded: run.moved() - PIECE,
            left: 0,
            corrupt: PIECE,
            redundant: 0,
        }
    );
    assert_eq!(completed.downloaded, 32_769);
    assert_eq!(completed.downloaded, passed - BLOCK);
    run.session.stop().await;
    Ok(())
}

// Every block but piece 2's arrived from the peer that sends them right.
async fn all_but_piece_2(run: &Run) {
    while run.handle.totals().fetched_bytes < BLOCK + PIECE + BLOCK {
        tokio::task::yield_now().await;
    }
}

// The first block of piece 1 sent again once the torrent has it: 1,000
// bytes of "a" and 15,384 of padding, and the whole 16,384 counts as
// redundant. It moved, and is taken out again: `downloaded` is what moved,
// 65,537 + 16,384, less 32,768 corrupt and 16,384 redundant, 32,769.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_duplicate_block_spanning_padding_is_announced_redundant_at_its_whole_length()
-> anyhow::Result<()> {
    let mut run = Run::start("waste_duplicate_block", Some(2)).await?;
    all_but_piece_2(&run).await;
    run.good.send.send(Hand::Frame(piece_frame(
        1,
        0,
        &run.laid[at(PIECE)..at(PIECE + BLOCK)],
    )))?;
    while run.handle.totals().redundant_bytes == 0 {
        tokio::task::yield_now().await;
    }
    run.good.send.send(Hand::Release(Vec::new()))?;
    let completed = run.completed().await?;
    assert_eq!(
        completed,
        Announced {
            downloaded: run.moved() + BLOCK - PIECE - BLOCK,
            left: 0,
            corrupt: PIECE,
            redundant: BLOCK,
        }
    );
    assert_eq!(completed.downloaded, 32_769);
    run.session.stop().await;
    Ok(())
}

// What the operator sees of the same run is what moved and what failed,
// nothing netted: 65,537 bytes received, 32,768 failed.
#[tokio::test(flavor = "multi_thread")]
async fn test_the_operator_totals_of_a_failed_piece_are_the_raw_counts() -> anyhow::Result<()> {
    let mut run = Run::start("waste_operator_totals", None).await?;
    let completed = run.completed().await?;
    let totals = run.handle.totals();
    assert_eq!(totals.fetched_bytes, run.moved());
    assert_eq!(totals.fetched_bytes, 65_537);
    assert_eq!(totals.failed_bytes, PIECE);
    assert_eq!(totals.redundant_bytes, 0);
    assert_ne!(totals.fetched_bytes, completed.downloaded);
    run.session.stop().await;
    Ok(())
}

// The download cap is charged what crossed each connection, and nothing for
// the padding that did not: once the connections are gone, the torrent's
// limits and the session's have granted the bytes the peers wrote, block
// payload and messages, and the 16,384 bytes of padding of piece 1 that
// were never asked for are in none of them.
#[tokio::test(flavor = "multi_thread")]
async fn test_the_download_cap_is_charged_the_bytes_that_crossed_and_not_the_padding()
-> anyhow::Result<()> {
    let mut run = Run::start("waste_cap_charge", None).await?;
    run.completed().await?;
    let torrent = run
        .handle
        .shared
        .options
        .ratelimits
        .watch_download_granted();
    let session = run.session.ratelimits.watch_download_granted();
    run.session.pause(&run.handle).await?;
    // A connection gives back the quota it holds as its task ends, which
    // the pause does not wait for: the run's tasks are waited for here, or
    // have ended already and are named no longer.
    let ending = run.handle.shared.ending_run.lock().clone();
    if let Some(run) = ending {
        run.tasks.wait().await;
    }
    let crossed = run.bad.wrote.load(Ordering::SeqCst) + run.good.wrote.load(Ordering::SeqCst);
    assert_eq!(*torrent.borrow(), crossed);
    assert_eq!(*session.borrow(), crossed);
    run.session.stop().await;
    Ok(())
}

// libtorrent `torrent::announce_with_tracker` (src/torrent.cpp, under
// `is_seed`): a seed's announce takes the bytes of blocks still arriving
// out of `downloaded`, so it never passes the torrent's size. Here the
// last piece arrives with half a block of piece 0 behind it, still
// arriving as the torrent becomes a seed and announces `completed`.
#[tokio::test(flavor = "multi_thread")]
async fn test_a_completed_announce_while_a_block_arrives_never_reports_more_than_the_torrent()
-> anyhow::Result<()> {
    let mut run = Run::start("waste_arriving_at_seed", Some(2)).await?;
    all_but_piece_2(&run).await;
    let mut frame = piece_frame(0, 0, &run.laid[..at(BLOCK)]);
    frame.truncate(frame.len() - (BLOCK / 2) as usize);
    run.good.send.send(Hand::Release(frame))?;
    let completed = run.completed().await?;
    assert!(completed.downloaded <= TOTAL, "{completed:?}");
    assert_eq!(completed.downloaded, run.moved() - PIECE);
    run.session.stop().await;
    Ok(())
}
