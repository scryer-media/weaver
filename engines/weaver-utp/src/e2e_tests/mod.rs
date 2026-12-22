// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// Lifted from librqbit-utp 0.7.0 (Apache-2.0), Copyright (c) the librqbit authors.
// Modified by the Weaver authors, 2026-11-12.

// Two sockets joined by an in-memory link, run on tokio's paused clock: a
// connect, an accept and a counter echoed both ways, clean and with loss.

mod bottleneck;
mod shallow_receiver;
mod small_window;

use std::{
    collections::HashMap,
    future::poll_fn,
    io::IoSlice,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use tokio::time::Instant;

use anyhow::Context as _;
use parking_lot::Mutex;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{
        mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
        oneshot,
    },
    try_join,
};

use crate::{
    PollSendToVectored, SocketOpts, Transport, UtpSocket, seq_nr::SeqNr,
    test_util::setup_test_logging, traits::DefaultUtpEnvironment,
};

type Datagram = (Instant, SocketAddr, Vec<u8>);
type OwedAck = Arc<Mutex<Option<SeqNr>>>;

struct ForcedTimeout {
    dropped_seq_nr: Option<crate::seq_nr::SeqNr>,
    retransmitted: oneshot::Sender<()>,
}

// One end of a two-ended in-memory link. With `drop_every` set, every
// n-th datagram this end sends is lost, past the first few so the
// handshake goes through. With `drop_seed` set too, one datagram in
// `drop_every` is lost on average instead, chosen by a fixed hash of the
// seed and the datagram's count: a resend then does not fall on the same
// phase as the packet it replaces, as it can when every n-th is lost. The
// seeded loss takes at most two sends of a packet: the third and the ACK
// that answers it get through, as a stream gives up on a third unanswered.
pub(crate) struct LinkEnd {
    addr: SocketAddr,
    tx: UnboundedSender<Datagram>,
    rx: Mutex<UnboundedReceiver<Datagram>>,
    drop_every: u64,
    drop_seed: Option<u64>,
    // How often this end sent each data packet, the packet it owes an ACK
    // that is not lost, and the same of the other end.
    sends: Mutex<HashMap<u16, u32>>,
    owes_ack: OwedAck,
    peer_owes_ack: OwedAck,
    one_way: Duration,
    sent: AtomicU64,
    pub(crate) lost: AtomicU64,
    // Pure ACKs and data packets this end sent.
    pub(crate) acks: AtomicU64,
    pub(crate) data: AtomicU64,
    forced_timeout: Mutex<Option<ForcedTimeout>>,
    // How many datagrams this end takes in one call, and the calls that
    // took more than one.
    run_most: AtomicU64,
    runs: AtomicU64,
}

// With `one_way` set, each direction holds every datagram that long on the
// paused clock, in order.
pub(crate) fn link(
    a: SocketAddr,
    b: SocketAddr,
    drop_every: u64,
    one_way: Duration,
) -> (LinkEnd, LinkEnd) {
    let (a_tx, a_rx) = delayed(one_way);
    let (b_tx, b_rx) = delayed(one_way);
    let (a_owes, b_owes) = (OwedAck::default(), OwedAck::default());
    let end = |addr, tx, rx, owes: &OwedAck, peer_owes: &OwedAck| LinkEnd {
        addr,
        tx,
        rx: Mutex::new(rx),
        drop_every,
        drop_seed: None,
        sends: Mutex::default(),
        owes_ack: owes.clone(),
        peer_owes_ack: peer_owes.clone(),
        one_way,
        sent: AtomicU64::new(0),
        lost: AtomicU64::new(0),
        acks: AtomicU64::new(0),
        data: AtomicU64::new(0),
        forced_timeout: Mutex::new(None),
        run_most: AtomicU64::new(1),
        runs: AtomicU64::new(0),
    };
    (
        end(a, b_tx, a_rx, &a_owes, &b_owes),
        end(b, a_tx, b_rx, &b_owes, &a_owes),
    )
}

fn delayed(one_way: Duration) -> (UnboundedSender<Datagram>, UnboundedReceiver<Datagram>) {
    let (tx, rx) = unbounded_channel();
    if one_way.is_zero() {
        return (tx, rx);
    }
    let (held_tx, mut held_rx) = unbounded_channel::<Datagram>();
    tokio::spawn(async move {
        while let Some((at, from, data)) = held_rx.recv().await {
            tokio::time::sleep_until(at).await;
            if tx.send((at, from, data)).is_err() {
                return;
            }
        }
    });
    (held_tx, rx)
}

impl LinkEnd {
    // Whether the n-th datagram this end sends is lost.
    fn drops(&self, n: u64) -> bool {
        let Some(seed) = self.drop_seed else {
            return n.is_multiple_of(self.drop_every);
        };
        // splitmix64 over the count and the seed.
        let mut z = (n ^ (seed << 40)).wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)).is_multiple_of(self.drop_every)
    }

    // Whether the seeded loss must let this datagram through: the third send
    // of a data packet, or the first ACK of it after that.
    fn spares(&self, buf: &[u8]) -> bool {
        if self.drop_seed.is_none() {
            return false;
        }
        let Some((header, _)) = crate::raw::UtpHeader::deserialize(buf) else {
            return false;
        };
        let answers = {
            let mut owed = self.owes_ack.lock();
            let answers = owed.is_some_and(|seq_nr| header.ack_nr.is_at_or_after(seq_nr));
            if answers {
                *owed = None;
            }
            answers
        };
        if header.get_type() != crate::raw::Type::Data {
            return answers;
        }
        let mut sends = self.sends.lock();
        let sends = sends.entry(header.seq_nr.0).or_default();
        *sends += 1;
        let last = *sends >= 3;
        if last {
            *self.peer_owes_ack.lock() = Some(header.seq_nr);
        }
        last || answers
    }

    // Lose the next data segment until its retransmission, then reopen the link.
    fn force_timeout(&self) -> oneshot::Receiver<()> {
        let (retransmitted, observed) = oneshot::channel();
        let previous = self.forced_timeout.lock().replace(ForcedTimeout {
            dropped_seq_nr: None,
            retransmitted,
        });
        assert!(previous.is_none());
        observed
    }

    fn send(&self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.sent.fetch_add(1, Ordering::Relaxed) + 1;
        match buf.first().map(|b| b >> 4) {
            Some(t) if t == crate::raw::Type::State as u8 => {
                self.acks.fetch_add(1, Ordering::Relaxed);
            }
            Some(t) if t == crate::raw::Type::Data as u8 => {
                self.data.fetch_add(1, Ordering::Relaxed);
                let mut forced = self.forced_timeout.lock();
                if let Some(timeout) = forced.as_mut() {
                    let (header, _) = crate::raw::UtpHeader::deserialize(buf).unwrap();
                    match timeout.dropped_seq_nr {
                        None => {
                            timeout.dropped_seq_nr = Some(header.seq_nr);
                            self.lost.fetch_add(1, Ordering::Relaxed);
                            return Ok(buf.len());
                        }
                        Some(seq_nr) => {
                            assert_eq!(header.seq_nr, seq_nr);
                            forced.take().unwrap().retransmitted.send(()).unwrap();
                        }
                    }
                }
            }
            _ => {}
        }
        let spared = self.spares(buf);
        if self.drop_every > 0 && n > 3 && !spared && self.drops(n) {
            self.lost.fetch_add(1, Ordering::Relaxed);
            return Ok(buf.len());
        }
        self.tx
            .send((Instant::now() + self.one_way, self.addr, buf.to_vec()))
            .map_err(|_| std::io::Error::other("link closed"))?;
        Ok(buf.len())
    }
}

impl Transport for LinkEnd {
    // A kernel socket's shape: the streams' datagrams leave from the
    // socket's one I/O task.
    fn sends_from_one_task(&self) -> bool {
        true
    }

    async fn recv_from<'a>(&'a self, buf: &'a mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        let (_at, from, data) = poll_fn(|cx| self.rx.lock().poll_recv(cx))
            .await
            .ok_or_else(|| std::io::Error::other("link closed"))?;
        buf[..data.len()].copy_from_slice(&data);
        Ok((data.len(), from))
    }

    async fn send_to<'a>(&'a self, buf: &'a [u8], _target: SocketAddr) -> std::io::Result<usize> {
        self.send(buf)
    }

    fn poll_send_to(
        &self,
        _cx: &mut Context<'_>,
        buf: &[u8],
        _target: SocketAddr,
    ) -> Poll<std::io::Result<usize>> {
        Poll::Ready(self.send(buf))
    }

    fn send_run_most(&self) -> usize {
        self.run_most.load(Ordering::Relaxed) as usize
    }

    fn poll_send_run(
        &self,
        _cx: &mut Context<'_>,
        bytes: &[u8],
        segment: usize,
        _target: SocketAddr,
    ) -> Poll<std::io::Result<usize>> {
        self.runs.fetch_add(1, Ordering::Relaxed);
        let mut sent = 0;
        for datagram in bytes.chunks(segment) {
            self.send(datagram)?;
            sent += 1;
        }
        Poll::Ready(Ok(sent))
    }

    fn bind_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl PollSendToVectored for LinkEnd {
    fn poll_send_to_vectored(
        &self,
        _cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        _target: SocketAddr,
    ) -> Poll<std::io::Result<usize>> {
        let buf: Vec<u8> = bufs.iter().flat_map(|b| b.iter().copied()).collect();
        Poll::Ready(self.send(&buf))
    }
}

pub(crate) type LinkSocket = Arc<UtpSocket<LinkEnd, DefaultUtpEnvironment>>;

fn link_transport(socket: &LinkSocket) -> Arc<LinkEnd> {
    socket.state.runtime.upgrade().unwrap().transport().unwrap()
}

pub(crate) fn sockets(
    a: SocketAddr,
    b: SocketAddr,
    drop_every: u64,
    one_way: Duration,
    opts: SocketOpts,
) -> (LinkSocket, LinkSocket) {
    let (end_a, end_b) = link(a, b, drop_every, one_way);
    let socket =
        |end| UtpSocket::new_with_opts(end, DefaultUtpEnvironment {}, opts.clone()).unwrap();
    (socket(end_a), socket(end_b))
}

async fn echo(
    mut reader: impl AsyncRead + Unpin,
    mut writer: impl AsyncWrite + Unpin,
) -> anyhow::Result<()> {
    const MAX_COUNTER: u64 = 10_000;

    let reader = async move {
        for expected in 0..=MAX_COUNTER {
            let current = reader.read_u64().await.context("error reading")?;
            if current != expected {
                anyhow::bail!("expected {expected}, got {current}");
            }
        }
        Ok::<_, anyhow::Error>(())
    };

    let writer = async move {
        for counter in 0..=MAX_COUNTER {
            writer.write_u64(counter).await.context("error writing")?;
        }
        // A released stream drops what it has not sent, so the echo holds
        // its writer until the remote has acknowledged everything.
        writer.flush().await.context("error flushing")?;
        Ok::<_, anyhow::Error>(())
    };

    try_join!(reader, writer)?;
    Ok(())
}

async fn test_one_echo(server_addr: SocketAddr, client_addr: SocketAddr) {
    setup_test_logging();
    let (server, client) = sockets(
        server_addr,
        client_addr,
        0,
        Duration::ZERO,
        SocketOpts::default(),
    );
    one_echo(&server, &client, server_addr).await.unwrap();
}

// Every counter goes both ways over `server` and `client`: an error when a
// byte is missing or a stream gave up.
async fn one_echo(
    server: &LinkSocket,
    client: &LinkSocket,
    server_addr: SocketAddr,
) -> anyhow::Result<()> {
    let serve = async {
        let (r, w) = server.accept().await?.split();
        echo(r, w).await
    };
    let dial = async {
        let (r, w) = client.connect(server_addr).await?.split();
        echo(r, w).await
    };
    try_join!(serve, dial)?;
    assert_eq!(server.stats().accepts.load(Ordering::Relaxed), 1);
    assert_eq!(
        client.stats().connection_successes.load(Ordering::Relaxed),
        1
    );
    Ok(())
}

// The echo over a link that loses one datagram in `drop_every` each way,
// chosen by hash, for each of the seeds: every byte arrives and no stream
// gives up, whichever datagrams the seed loses, up to two sends of a packet.
async fn test_echo_with_loss(drop_every: u64) {
    setup_test_logging();
    let mut failed = Vec::new();
    let (mut lost, mut resent) = (0, 0);
    for seed in 1..=ECHO_LOSS_SEEDS {
        let (mut end_a, mut end_b) = link(ipv4(1), ipv4(2), drop_every, Duration::ZERO);
        end_a.drop_seed = Some(seed);
        end_b.drop_seed = Some(seed + ECHO_LOSS_SEEDS);
        let socket = |end| {
            UtpSocket::new_with_opts(end, DefaultUtpEnvironment {}, SocketOpts::default()).unwrap()
        };
        let (server, client) = (socket(end_a), socket(end_b));
        if let Err(error) = one_echo(&server, &client, ipv4(1)).await {
            failed.push(format!("seed {seed}: {error:#}"));
            continue;
        }
        lost += link_transport(&server).lost.load(Ordering::Relaxed)
            + link_transport(&client).lost.load(Ordering::Relaxed);
        resent += server.stats().data_retransmissions.load(Ordering::Relaxed)
            + client.stats().data_retransmissions.load(Ordering::Relaxed);
    }
    assert!(failed.is_empty(), "{failed:#?}");
    // The seeds between them lose datagrams and have data resent.
    assert!(lost > 0 && resent > 0, "lost {lost}, resent {resent}");
}

const ECHO_LOSS_SEEDS: u64 = 8;

fn ipv4(port: u16) -> SocketAddr {
    (Ipv4Addr::LOCALHOST, port).into()
}

fn ipv6(port: u16) -> SocketAddr {
    (Ipv6Addr::LOCALHOST, port).into()
}

// No cap on live streams beyond the owner's connection limit: one socket
// holds 200 at once.
#[tokio::test(start_paused = true)]
async fn one_socket_holds_more_than_128_streams() {
    setup_test_logging();
    const STREAMS: usize = 200;
    let (server, client) = sockets(ipv4(1), ipv4(2), 0, Duration::ZERO, SocketOpts::default());
    let accept = async {
        let mut held = Vec::with_capacity(STREAMS);
        for _ in 0..STREAMS {
            held.push(server.accept().await.unwrap());
        }
        held
    };
    let dial = async {
        let mut held = Vec::with_capacity(STREAMS);
        for _ in 0..STREAMS {
            held.push(client.connect(ipv4(1)).await.unwrap());
        }
        held
    };
    let (accepted, dialled) = tokio::join!(accept, dial);
    assert_eq!(accepted.len(), STREAMS);
    assert_eq!(dialled.len(), STREAMS);
    assert_eq!(
        client.stats().connection_successes.load(Ordering::Relaxed),
        STREAMS as u64
    );
}

#[tokio::test(start_paused = true)]
async fn delivery_time_is_stamped_before_the_forwarder_runs() {
    let one_way = Duration::from_millis(10);
    let (sender, receiver) = link(ipv4(1), ipv4(2), 0, one_way);
    let sent_at = Instant::now();
    sender.send(b"packet").unwrap();
    tokio::time::advance(Duration::from_millis(50)).await;

    let (delivery_at, from, payload) = poll_fn(|cx| receiver.rx.lock().poll_recv(cx))
        .await
        .unwrap();
    assert_eq!(delivery_at, sent_at + one_way);
    assert_eq!(from, sender.addr);
    assert_eq!(payload, b"packet");
}

async fn delayed_transfer(drop_every: u64) -> crate::UtpStatsSnapshot {
    delayed_transfer_in_runs(drop_every, 1).await.0
}

// The transfer with the sending end taking up to `run_most` datagrams in
// one call; the sender's counters and the calls its link end took that
// carried more than one datagram.
async fn delayed_transfer_in_runs(
    drop_every: u64,
    run_most: u64,
) -> (crate::UtpStatsSnapshot, u64) {
    const TOTAL: usize = 2 << 20;
    let token = tokio_util::sync::CancellationToken::new();
    let (server, client) = sockets(
        ipv4(1),
        ipv4(2),
        drop_every,
        Duration::from_millis(10),
        SocketOpts {
            cancellation_token: token.clone(),
            ..Default::default()
        },
    );
    let link = link_transport(&client);
    link.run_most.store(run_most, Ordering::Relaxed);
    let serve = async {
        let (mut reader, writer) = server.accept().await.unwrap().split();
        let mut buf = vec![0u8; 1 << 16];
        let mut received = 0;
        while received < TOTAL {
            let n = reader.read(&mut buf).await.unwrap();
            assert!(n > 0);
            assert!(buf[..n].iter().all(|byte| *byte == 7));
            received += n;
        }
        assert_eq!(received, TOTAL);
        (reader, writer)
    };
    let dial = async {
        let (reader, mut writer) = client.connect(ipv4(1)).await.unwrap().split();
        assert_eq!(
            client
                .stats()
                .max_congestion_window_bytes
                .load(Ordering::Relaxed),
            1500
        );
        let chunk = vec![7u8; 1 << 16];
        for _ in 0..TOTAL / chunk.len() {
            writer.write_all(&chunk).await.unwrap();
        }
        writer.flush().await.unwrap();
        (reader, writer)
    };
    let (_server_halves, _client_halves) = tokio::join!(serve, dial);
    let stats = client.stats().snapshot();
    token.cancel();
    (stats, link.runs.load(Ordering::Relaxed))
}

// A sender whose transport takes several datagrams in a call hands it the
// packets queued together for the peer: the data arrives whole and in
// order, the counters agree with the calls the transport saw, and nothing
// is resent on a link that loses nothing.
#[tokio::test(start_paused = true)]
async fn packets_queued_together_leave_in_one_call() {
    let (stats, runs) = delayed_transfer_in_runs(0, 16).await;
    assert!(runs > 0);
    assert_eq!(stats.send_runs, runs);
    assert!(stats.send_run_datagrams >= 2 * runs);
    assert!(stats.send_run_datagrams <= 16 * runs);
    assert_eq!(stats.send_run_errors, 0);
    assert_eq!(stats.data_retransmissions, 0);
    assert_eq!(stats.timeouts, 0);
}

// The same over a link that loses one datagram in twenty: the losses are
// repaired and the transfer completes.
#[tokio::test(start_paused = true)]
async fn a_lossy_transfer_sent_in_runs_completes() {
    let (stats, runs) = delayed_transfer_in_runs(20, 16).await;
    assert!(runs > 0);
    assert!(stats.packets_lost > 0);
}

#[tokio::test(start_paused = true)]
async fn the_sender_window_grows_on_a_delayed_link() {
    assert!(delayed_transfer(0).await.max_congestion_window_bytes > 1500);
}

#[tokio::test(start_paused = true)]
async fn a_lossy_transfer_reports_packet_loss() {
    let stats = delayed_transfer(20).await;
    assert!(stats.packets_lost > 0);
    assert!(stats.delay_samples_below_target > 0);
}

#[tokio::test(start_paused = true)]
async fn e2e_echo_ipv4() {
    test_one_echo(ipv4(1), ipv4(2)).await;
}

#[tokio::test(start_paused = true)]
async fn e2e_echo_ipv6() {
    test_one_echo(ipv6(1), ipv6(2)).await;
}

#[tokio::test(start_paused = true)]
async fn e2e_echo_ipv6_to_ipv4_mapped_peer() {
    let mapped_peer = SocketAddr::from((Ipv4Addr::LOCALHOST.to_ipv6_mapped(), 1));
    test_one_echo(mapped_peer, ipv6(2)).await;
}

// One datagram in 50 lost each way, but never three sends of a packet in a
// row: the stream then gives up as it must (libtorrent v2.0.15
// utp_stream.cpp:3523), so no echo could be asked to survive it.
#[tokio::test(start_paused = true)]
async fn e2e_echo_loss_2_pct() {
    test_echo_with_loss(50).await;
}

#[derive(Clone, Copy)]
enum AckBenchScenario {
    Warm,
    ColdStart,
    AfterTimeout,
}

impl AckBenchScenario {
    fn label(self) -> &'static str {
        match self {
            Self::Warm => "warm",
            Self::ColdStart => "cold_start",
            Self::AfterTimeout => "after_timeout",
        }
    }

    fn total(self) -> usize {
        match self {
            Self::Warm => 256 << 20,
            Self::ColdStart | Self::AfterTimeout => 256 << 10,
        }
    }
}

struct AckBenchCounters {
    acks: u64,
    data: u64,
    immediate: u64,
    delayed: u64,
}

impl AckBenchCounters {
    fn read(server: &LinkSocket, client: &LinkSocket) -> Self {
        Self {
            acks: link_transport(server).acks.load(Ordering::Relaxed),
            data: link_transport(client).data.load(Ordering::Relaxed),
            immediate: server.stats().immediate_acks.load(Ordering::Relaxed),
            delayed: server.stats().delayed_acks.load(Ordering::Relaxed),
        }
    }
}

async fn write_bench_payload(writer: &mut (impl AsyncWrite + Unpin), mut remaining: usize) {
    let chunk = vec![7u8; 1 << 16];
    while remaining > 0 {
        let n = remaining.min(chunk.len());
        writer.write_all(&chunk[..n]).await.unwrap();
        remaining -= n;
    }
}

async fn measure_ack_bench(scenario: AckBenchScenario, ack_per_drain: bool) {
    let token = tokio_util::sync::CancellationToken::new();
    let (server, client) = sockets(
        ipv4(1),
        ipv4(2),
        0,
        Duration::from_millis(10),
        SocketOpts {
            benchmark_delayed_acks: !ack_per_drain,
            cancellation_token: token.clone(),
            ..Default::default()
        },
    );
    let total = scenario.total();
    let initial_started = Instant::now();
    let initial_counters = AckBenchCounters::read(&server, &client);
    let serve = async {
        let (mut reader, writer) = server.accept().await.unwrap().split();
        let mut buf = vec![0u8; 1 << 16];
        let mut got = 0;
        while got < total {
            let n = reader.read(&mut buf).await.unwrap();
            assert!(n > 0);
            assert!(buf[..n].iter().all(|byte| *byte == 7));
            got += n;
        }
        assert_eq!(got, total);
        (reader, writer)
    };
    let dial = async {
        let (reader, mut writer) = client.connect(ipv4(1)).await.unwrap().split();
        let (started, counters, remaining) = if matches!(scenario, AckBenchScenario::AfterTimeout) {
            let prefix = total / 2;
            write_bench_payload(&mut writer, prefix).await;
            writer.flush().await.unwrap();
            assert_eq!(client.stats().rto_timeouts_count.load(Ordering::Relaxed), 0);

            // No other segment is outstanding or queued: only the timer can
            // retransmit this byte. Start measuring while its ACK is in flight.
            let retransmitted = link_transport(&client).force_timeout();
            writer.write_all(&[7]).await.unwrap();
            retransmitted.await.unwrap();
            assert_eq!(client.stats().rto_timeouts_count.load(Ordering::Relaxed), 1);
            assert_eq!(client.stats().snapshot().timeouts, 1);
            assert_eq!(link_transport(&client).lost.load(Ordering::Relaxed), 1);
            (
                Instant::now(),
                AckBenchCounters::read(&server, &client),
                total - prefix - 1,
            )
        } else {
            (initial_started, initial_counters, total)
        };
        write_bench_payload(&mut writer, remaining).await;
        writer.flush().await.unwrap();
        ((reader, writer), started, counters)
    };
    let (_server_halves, (_client_halves, started, before)) = tokio::join!(serve, dial);
    let duration = Instant::now().duration_since(started);
    let after = AckBenchCounters::read(&server, &client);
    let timeouts = client.stats().rto_timeouts_count.load(Ordering::Relaxed);
    assert_eq!(
        timeouts,
        u64::from(matches!(scenario, AckBenchScenario::AfterTimeout))
    );
    let mode = if ack_per_drain { "drain" } else { "current" };
    println!(
        "BENCH utp {} {mode}: {} pure ACKs for {} data packets ({} immediate, {} delayed), {duration:?} on the paused clock, {timeouts} RTOs",
        scenario.label(),
        after.acks - before.acks,
        after.data - before.data,
        after.immediate - before.immediate,
        after.delayed - before.delayed,
    );
    token.cancel();
}

async fn compare_ack_bench(scenario: AckBenchScenario) {
    measure_ack_bench(scenario, false).await;
    measure_ack_bench(scenario, true).await;
}

#[tokio::test(start_paused = true)]
#[ignore = "bench: moves 256 MiB for each ACK policy"]
async fn ack_bench() {
    compare_ack_bench(AckBenchScenario::Warm).await;
}

#[tokio::test(start_paused = true)]
#[ignore = "bench: moves 256 KiB for each ACK policy"]
async fn ack_bench_cold_start() {
    compare_ack_bench(AckBenchScenario::ColdStart).await;
}

#[tokio::test(start_paused = true)]
#[ignore = "bench: forces one data timeout for each ACK policy"]
async fn ack_bench_after_timeout() {
    compare_ack_bench(AckBenchScenario::AfterTimeout).await;
}
