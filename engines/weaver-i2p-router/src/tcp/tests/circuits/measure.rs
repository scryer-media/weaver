// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Manual two-tunnel measurement. The endpoint and gateway are distinct
//! routers. Throughput belongs to the whole path.
use super::*;
use crate::{BoxFuture, Datagrams, Family, Listener, MayOpen, RouteFault, tunnels};
use std::process::Stdio;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};

// Both existing providers check the exact lab address before connecting.
pub(super) struct Peers(pub Arc<dyn RouterNet>, pub Arc<dyn RouterNet>);

impl RouterNet for Peers {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.0.capabilities()
    }
    fn connect(
        &self,
        to: SocketAddr,
    ) -> BoxFuture<'_, std::result::Result<Routed<Stream>, RouteFault>> {
        if to == SocketAddr::from(([10, 78, 190, 5], 19777)) {
            self.1.connect(to)
        } else {
            self.0.connect(to)
        }
    }
    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        Box::pin(async { Ok(None) })
    }
    fn udp(&self, _: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        Box::pin(async { Ok(None) })
    }
}

// Three fragments per message. Packing 16 blocks per frame like the
// driver puts two of the sixteen messages across frame boundaries.
struct Batch<'a> {
    link: &'a Link,
    packets: Vec<Vec<u8>>,
}

impl tunnels::sealed::Authenticated for Batch<'_> {}

impl tunnels::Transport for Batch<'_> {
    fn generation(&self) -> Generation {
        self.link.generation()
    }
    fn peer(&self) -> RouterHash {
        self.link.peer()
    }
    fn enqueue(&mut self, _: &impl Env, wire: Vec<u8>) -> std::result::Result<(), tunnels::Error> {
        if self.packets.len() >= WINDOW as usize * 3 {
            return Err(tunnels::Error::Full);
        }
        self.packets.push(wire);
        Ok(())
    }
    fn enqueue_shared(
        &mut self,
        env: &impl Env,
        wire: &Bytes,
    ) -> std::result::Result<(), tunnels::Error> {
        self.enqueue(env, wire.to_vec())
    }
}

fn sampler() -> Command {
    let mut cmd = Command::new("python3");
    cmd.args(["-B", "tests/interop/measure.py"])
        .kill_on_drop(true);
    cmd
}

#[tokio::test]
#[ignore = "manual idle measurement with up-multi on isolated network 77"]
async fn private_idle_empty() {
    idle(pipe::peer(LabRouter::I2pd).0).await
}

pub(super) async fn idle(net: Arc<dyn RouterNet>) {
    // Run the actual event loop before opening the benchmark link.
    // Empty directory, one source that never answers and no address requests.
    let mut router = crate::driver::Router::new(
        net,
        Arc::new(crate::bootstrap::tests::Files(&[4])),
        Arc::new(crate::acceptance::Empty::default()),
        Budget::configured(64).unwrap(),
    )
    .unwrap();
    let mut env = Lab;
    let mut active = router
        .start(&mut env, Limits::default(), false)
        .await
        .unwrap();
    let (_handle, requests) = active.addresses(1).unwrap();
    let (_stop, stopping) = watch::channel(false);
    let (status, _) = watch::channel(active.diagnostics(Owner::Router));
    let mut idle = sampler();
    let start = env.now();
    tokio::select! {
        biased;
        result = active.drive(&mut env, requests, vec![], stopping, &status) => {
            panic!("idle driver exited: {result:?}")
        }
        result = idle.status() => assert!(result.unwrap().success()),
    }
    eprintln!(
        "idle driver maintenance wakeups={} over {:.6} s",
        active.diagnostics(Owner::Router).maintenance_wakeups,
        start.elapsed().as_secs_f64()
    );
}

const MESSAGES: u32 = 1024;
const WINDOW: u32 = 16;
const FIRST: u32 = 1000;
const WARMUP: u32 = FIRST - WINDOW;
const MAX_PROBES: u32 = 32;

struct Receipts {
    payload: [u8; 2804],
    seen: [bool; (WINDOW + MESSAGES) as usize],
    verified: u32,
    late: u32,
    duplicates: u32,
    probes: u32,
    exhausted: u32,
    meter: Meter,
}

impl Receipts {
    fn new() -> Self {
        let mut payload = [0; 2804];
        payload[..4].copy_from_slice(&2800u32.to_be_bytes());
        Lab.fill(&mut payload[8..]);
        Self {
            payload,
            seen: [false; (WINDOW + MESSAGES) as usize],
            verified: 0,
            late: 0,
            duplicates: 0,
            probes: 0,
            exhausted: 0,
            meter: Meter::new(Lab.now(), Some(5)).unwrap(),
        }
    }

    fn data(&mut self, id: u32) -> &[u8] {
        self.payload[4..8].copy_from_slice(&id.to_be_bytes());
        &self.payload
    }

    fn record(&mut self, msg: Message<'_>, start: u32) {
        assert_eq!(msg.kind, MessageType::Garlic);
        assert!((WARMUP..start + WINDOW).contains(&msg.id));
        assert!(msg.payload == self.data(msg.id));
        let seen = &mut self.seen[(msg.id - WARMUP) as usize];
        if msg.id >= FIRST {
            if *seen {
                self.duplicates += 1;
            } else {
                self.verified += 1;
                self.late += u32::from(msg.id < start);
            }
        }
        *seen = true;
    }

    fn complete(&self, warmup_exhausted: u32) -> bool {
        self.verified == MESSAGES && self.duplicates == 0 && self.exhausted == warmup_exhausted
    }

    fn pending(&mut self, start: u32, initial_probes: u32) -> bool {
        let offset = (start - WARMUP) as usize;
        if !self.seen[offset..offset + WINDOW as usize].contains(&false) {
            return false;
        }
        if self.probes - initial_probes >= MAX_PROBES {
            self.exhausted += 1;
            return false;
        }
        true
    }
}

struct Path<'a> {
    pool: &'a mut Pool,
    replay: &'a mut crate::relay::data::replay::Filter,
    send: &'a mut Link,
    link: &'a mut Link,
    inbound: TunnelId,
    outbound: TunnelId,
    destination: Delivery,
}

impl Path<'_> {
    fn queue(&self, batch: &mut Batch<'_>, msg: Message<'_>, count: usize) {
        let wire = msg.encode(Header::Standard, 4096).unwrap();
        let mut packets = self
            .pool
            .packets(
                Owner::Router,
                self.outbound,
                Lab.now(),
                self.destination,
                &wire,
            )
            .unwrap();
        for _ in 0..count {
            packets.queue_next(&mut Lab, batch).unwrap();
        }
        assert!(packets.is_empty());
    }

    async fn transfer(&mut self, receipts: &mut Receipts, start: u32) {
        let mut batch = Batch {
            link: self.send,
            packets: Vec::with_capacity(WINDOW as usize * 3),
        };
        for id in start..start + WINDOW {
            self.queue(
                &mut batch,
                Message {
                    kind: MessageType::Garlic,
                    id,
                    expiration_ms: wall(&Lab).unwrap() + 60_000,
                    payload: receipts.data(id),
                },
                3,
            );
        }
        for frame in batch.packets.chunks(16) {
            let blocks: Vec<_> = frame.iter().map(|bytes| Block::I2np(bytes)).collect();
            self.send.queue(&blocks).unwrap();
            self.send.flush(&Lab).await.unwrap();
        }

        // A small series of independently shaped markers shares the data
        // route. A marker can overtake data or itself be lost. If the
        // entire window disappears the last probe write opens the next.
        let initial_probes = receipts.probes;
        while receipts.pending(start, initial_probes) {
            let mut payload = [0; 12];
            payload[..4].copy_from_slice(&start.to_be_bytes());
            payload[4..].copy_from_slice(&wall(&Lab).unwrap().to_be_bytes());
            let mut probe = Batch {
                link: self.send,
                packets: Vec::with_capacity(1),
            };
            self.queue(
                &mut probe,
                Message {
                    kind: MessageType::DeliveryStatus,
                    id: FIRST + MESSAGES + receipts.probes,
                    expiration_ms: wall(&Lab).unwrap() + 60_000,
                    payload: &payload,
                },
                1,
            );
            let packet = probe.packets.pop().unwrap();
            let mut shaped = Vec::with_capacity(packet.len());
            loop {
                tokio::select! {
                    biased;
                    frames = next(self.link, MessageType::TunnelData) => {
                        if self.receive(frames, receipts, start) || !receipts.pending(start, initial_probes) {
                            return;
                        }
                    }
                    result = receipts.meter.write(&Lab, &mut shaped, &packet) => {
                        assert_eq!(result.unwrap(), packet.len());
                        self.send.queue(&[Block::I2np(&shaped)]).unwrap();
                        self.send.flush(&Lab).await.unwrap();
                        receipts.probes += 1;
                        break;
                    }
                }
            }
        }
    }

    fn receive(&mut self, frames: Vec<Vec<u8>>, receipts: &mut Receipts, start: u32) -> bool {
        let mut marked = false;
        for frame in frames {
            let data = Message::parse(Header::Short, &frame, 1037).unwrap();
            let mut body: [u8; 1028] = data.payload.try_into().unwrap();
            self.pool
                .receive(
                    &Lab,
                    self.replay.keyed(&mut Lab).unwrap(),
                    self.link,
                    &mut body,
                    |owner, id, msg| {
                        assert_eq!(owner, Owner::Router);
                        assert!(id == self.inbound);
                        if msg.kind == MessageType::DeliveryStatus {
                            let marker = u32::from_be_bytes(msg.payload[..4].try_into().unwrap());
                            marked |= marker == start;
                        } else {
                            receipts.record(msg, start);
                        }
                    },
                )
                .unwrap();
        }
        marked
    }
}

pub(super) async fn run(
    name: LabRouter,
    pool: &mut Pool,
    replay: &mut crate::relay::data::replay::Filter,
    send: &mut Link,
    link: &mut Link,
    (inbound, outbound): (TunnelId, TunnelId),
    destination: Delivery,
) {
    assert_ne!(send.peer(), link.peer());
    let mut path = Path {
        pool,
        replay,
        send,
        link,
        inbound,
        outbound,
        destination,
    };
    let mut receipts = Receipts::new();
    path.transfer(&mut receipts, WARMUP).await;
    let warmup = receipts.seen[..WINDOW as usize]
        .iter()
        .filter(|&&seen| seen)
        .count();
    eprintln!("warmup verified {warmup}/{WINDOW}");
    let probes = receipts.probes;
    let exhausted = receipts.exhausted;
    let mut monitor = sampler()
        .arg(MESSAGES.to_string())
        .arg(name.name())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut control = monitor.stdin.take().unwrap();
    control.write_all(b"+").await.unwrap();
    assert_eq!(
        monitor.stdout.as_mut().unwrap().read_u8().await.unwrap(),
        b'+'
    );
    let start = Lab.now();
    for id in (FIRST..FIRST + MESSAGES).step_by(WINDOW as usize) {
        path.transfer(&mut receipts, id).await;
        let sent = id + WINDOW - FIRST;
        if sent.is_multiple_of(128) {
            eprintln!("verified {}/{sent}", receipts.verified);
        }
    }
    let seconds = start.elapsed().as_secs_f64();
    let verified = receipts.verified;
    control.write_u32(verified).await.unwrap();
    assert!(monitor.wait().await.unwrap().success());
    eprintln!(
        "{verified}/{MESSAGES} verified 2800-byte round trips in {seconds:.6} s, {:.1} payload KiB/s each way, missing_at_close={} late={} duplicates={} probes={} exhausted_windows={}",
        f64::from(verified) * 2800.0 / 1024.0 / seconds,
        MESSAGES - verified,
        receipts.late,
        receipts.duplicates,
        receipts.probes - probes,
        receipts.exhausted - exhausted
    );
    assert!(
        receipts.complete(exhausted),
        "two-tunnel run lost or duplicated measured messages or exhausted a probe window"
    );
}

#[test]
fn two_tunnel_acceptance_requires_every_id_and_progress_in_each_window() {
    let mut receipts = Receipts::new();
    let warmup = 1;
    receipts.exhausted = warmup;
    for id in FIRST..FIRST + MESSAGES {
        assert!(!receipts.complete(warmup));
        let payload = receipts.data(id).to_vec();
        receipts.record(
            Message {
                kind: MessageType::Garlic,
                id,
                expiration_ms: 0,
                payload: &payload,
            },
            id - (id - FIRST) % WINDOW,
        );
    }
    assert!(receipts.complete(warmup));
    receipts.exhausted += 1;
    assert!(!receipts.complete(warmup));
    receipts.exhausted = warmup;
    receipts.duplicates += 1;
    assert!(!receipts.complete(warmup));
}

#[test]
fn a_lost_window_advances_and_late_data_counts_once() {
    let mut receipts = Receipts::new();
    for _ in 0..MAX_PROBES {
        assert!(receipts.pending(FIRST, 0));
        receipts.probes += 1;
    }
    assert!(!receipts.pending(FIRST, 0));
    assert_eq!(receipts.exhausted, 1);
    let start = FIRST + WINDOW;
    let probes = receipts.probes;
    for id in [WARMUP, FIRST, FIRST]
        .into_iter()
        .chain((start..start + WINDOW).rev())
    {
        assert!(receipts.pending(start, probes));
        let payload = receipts.data(id).to_vec();
        receipts.record(
            Message {
                kind: MessageType::Garlic,
                id,
                expiration_ms: 0,
                payload: &payload,
            },
            start,
        );
    }
    assert!(!receipts.pending(start, probes));
    assert_eq!(receipts.verified, WINDOW + 1);
    assert_eq!(receipts.late, 1);
    assert_eq!(receipts.duplicates, 1);
}
