// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Manual SSU2 interop. NAT tests map a pinned lab address through a
//! WireGuard pair. Idle measurements also exercise the sidecar alone.
//! Both accept replies only after sending. No host route or resolver is used.

mod link;

use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    process::Child,
    sync::{mpsc, watch},
    task::JoinHandle,
};

use crate::{
    BoxFuture, Capabilities, Datagrams, Family, FamilyCaps, Generation, Listener, MayOpen,
    Outgoing, Received, RouteFault, RouteKey, Routed, RouterNet, Stream,
};

const MAX: usize = 1500;
const GENERATION: Generation = Generation(1);

#[derive(Default)]
struct Stats {
    sent: AtomicU64,
    received: AtomicU64,
    largest: AtomicUsize,
}

#[derive(Clone, Default)]
pub(crate) struct Counters(Arc<Stats>);

impl Counters {
    pub fn sent(&self) -> u64 {
        self.0.sent.load(Ordering::Relaxed)
    }

    pub fn received(&self) -> u64 {
        self.0.received.load(Ordering::Relaxed)
    }

    pub fn largest(&self) -> usize {
        self.0.largest.load(Ordering::Relaxed)
    }
}

/// Spawn the caller's child with kill_on_drop and both pipes enabled.
pub(crate) async fn route(
    remote: SocketAddr,
    child: Child,
    payload: u16,
) -> io::Result<(Arc<dyn RouterNet>, Counters)> {
    via(remote, child, payload, Carrier::WireGuard).await
}

#[derive(Clone, Copy)]
pub(crate) enum Carrier {
    WireGuard,
    Sidecar,
}

pub(crate) async fn via(
    remote: SocketAddr,
    mut child: Child,
    payload: u16,
    carrier: Carrier,
) -> io::Result<(Arc<dyn RouterNet>, Counters)> {
    let input = child.stdin.take().ok_or(io::ErrorKind::InvalidInput)?;
    let output = child.stdout.take().ok_or(io::ErrorKind::InvalidInput)?;
    carry(remote, payload, input, output, Some(child), carrier).await
}

async fn carry(
    remote: SocketAddr,
    payload: u16,
    input: impl AsyncWrite + Unpin + Send + 'static,
    output: impl AsyncRead + Unpin + Send + 'static,
    child: Option<Child>,
    carrier: Carrier,
) -> io::Result<(Arc<dyn RouterNet>, Counters)> {
    if !matches!(remote.ip(), IpAddr::V4(ip) if matches!(ip.octets(),[10,77,190,2 | 3]|[10,78,190,5]|[10,79,190,6]|[10,76,190,7]))
        || remote.port() == 0
        || !(1280..=1472).contains(&payload)
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    let wg = match carrier {
        Carrier::WireGuard => Some(link::open(payload).await?),
        Carrier::Sidecar => None,
    };
    let caps = watch::Sender::new(Capabilities {
        generation: GENERATION,
        route: Some(RouteKey([7; 32])),
        ipv4: Some(FamilyCaps {
            udp_payload_max: Some(payload),
            inbound: None,
            ..Default::default()
        }),
        ipv6: None,
    });
    let revoke = caps.clone();
    let (tx, from_router) = mpsc::channel(64);
    let (to_router, rx) = mpsc::channel(64);
    let counters = Counters::default();
    let stats = counters.clone();
    let task = tokio::spawn(async move {
        let _child = child;
        let mut bridge = Bridge {
            from_router,
            to_router,
            stats,
            max: usize::from(payload),
        };
        let _ = match wg {
            Some(wg) => bridge.run(wg, input, output).await,
            None => bridge.sidecar(input, output).await,
        };
        revoke.send_replace(Capabilities {
            generation: Generation(2),
            route: None,
            ipv4: None,
            ipv6: None,
        });
    });
    let adapter = Adapter {
        remote,
        max: usize::from(payload),
        tx,
        rx: Mutex::new(rx),
        task,
        reserve: Mutex::new(None),
    };
    Ok((
        Arc::new(Fixture {
            caps,
            adapter: Mutex::new(Some(adapter)),
        }),
        counters,
    ))
}

struct Bridge {
    from_router: mpsc::Receiver<Vec<u8>>,
    to_router: mpsc::Sender<Vec<u8>>,
    stats: Counters,
    max: usize,
}

impl Bridge {
    // Isolate SSU2's idle cost from the two WireGuard engines per peer.
    // This still uses the same pinned private-network pipe and MTU.
    async fn sidecar(
        &mut self,
        mut input: impl AsyncWrite + Unpin,
        mut output: impl AsyncRead + Unpin,
    ) -> io::Result<()> {
        let stats = &self.stats.0;
        let send = async {
            while let Some(packet) = self.from_router.recv().await {
                stats.sent.fetch_add(1, Ordering::Release);
                stats.largest.fetch_max(packet.len(), Ordering::Relaxed);
                input.write_u16(packet.len() as u16).await?;
                input.write_all(&packet).await?;
                input.flush().await?;
            }
            Ok(())
        };
        let receive = async {
            let mut buf = [0; MAX];
            loop {
                let n = usize::from(output.read_u16().await?);
                if !(1..=MAX).contains(&n) {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                output.read_exact(&mut buf[..n]).await?;
                if n <= self.max && stats.sent.load(Ordering::Acquire) > 0 {
                    stats.received.fetch_add(1, Ordering::Relaxed);
                    stats.largest.fetch_max(n, Ordering::Relaxed);
                    self.to_router
                        .send(buf[..n].to_vec())
                        .await
                        .map_err(|_| io::ErrorKind::BrokenPipe)?;
                }
            }
        };
        tokio::select! { r = send => r, r = receive => r }
    }

    async fn run(
        &mut self,
        wg: link::Link,
        mut input: impl AsyncWrite + Unpin,
        mut output: impl AsyncRead + Unpin,
    ) -> io::Result<()> {
        let mapped = AtomicBool::new(false);
        let wg = &wg;
        let stats = &self.stats.0;
        let outward = async {
            while let Some(packet) = self.from_router.recv().await {
                wg.near.send_to(&packet, wg.gateway).await?;
            }
            Ok(())
        };
        let forward = async {
            let mut buf = [0; MAX + 1];
            loop {
                let (n, source) = wg.far.recv_from(&mut buf).await?;
                if source != wg.client || n > self.max {
                    continue;
                }
                mapped.store(true, Ordering::Release);
                stats.sent.fetch_add(1, Ordering::Relaxed);
                stats.largest.fetch_max(n, Ordering::Relaxed);
                input.write_u16(n as u16).await?;
                input.write_all(&buf[..n]).await?;
                input.flush().await?;
            }
        };
        let replies = async {
            let mut buf = [0; MAX];
            loop {
                let n = usize::from(output.read_u16().await?);
                if n > MAX {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                output.read_exact(&mut buf[..n]).await?;
                if n <= self.max && mapped.load(Ordering::Acquire) {
                    wg.far.send_to(&buf[..n], wg.client).await?;
                }
            }
        };
        let inward = async {
            let mut buf = [0; MAX + 1];
            loop {
                let (n, source) = wg.near.recv_from(&mut buf).await?;
                if source != wg.gateway || n > self.max {
                    continue;
                }
                stats.received.fetch_add(1, Ordering::Relaxed);
                stats.largest.fetch_max(n, Ordering::Relaxed);
                self.to_router
                    .send(buf[..n].to_vec())
                    .await
                    .map_err(|_| io::ErrorKind::BrokenPipe)?;
            }
        };
        tokio::select! {
            r = outward => r,
            r = forward => r,
            r = replies => r,
            r = inward => r,
        }
    }
}

struct Fixture {
    caps: watch::Sender<Capabilities>,
    adapter: Mutex<Option<Adapter>>,
}

impl RouterNet for Fixture {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }

    fn connect(&self, _: SocketAddr) -> BoxFuture<'_, Result<Routed<Stream>, RouteFault>> {
        Box::pin(async { Err(RouteFault::Refused) })
    }

    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        Box::pin(async { Ok(None) })
    }

    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        Box::pin(async move {
            if family != Family::V4 {
                return Ok(None);
            }
            if self.caps.borrow().generation != GENERATION {
                return Err(RouteFault::Down);
            }
            let socket = self
                .adapter
                .lock()
                .unwrap()
                .take()
                .ok_or(RouteFault::InUse)?;
            Ok(Some(Routed {
                generation: GENERATION,
                value: Box::new(socket) as Box<dyn Datagrams>,
            }))
        })
    }
}

type Reserve = BoxFuture<'static, Result<mpsc::OwnedPermit<Vec<u8>>, mpsc::error::SendError<()>>>;

struct Adapter {
    remote: SocketAddr,
    max: usize,
    tx: mpsc::Sender<Vec<u8>>,
    reserve: Mutex<Option<Reserve>>,
    rx: Mutex<mpsc::Receiver<Vec<u8>>>,
    task: JoinHandle<()>,
}

impl Drop for Adapter {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Datagrams for Adapter {
    fn poll_send(
        &self,
        cx: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<std::result::Result<usize, crate::SendError>> {
        let first = batch.first().ok_or(io::ErrorKind::InvalidInput)?;
        if first.to != self.remote || first.payload.len() > self.max {
            return Poll::Ready(Err(io::ErrorKind::PermissionDenied.into()));
        }
        let mut reserve = self.reserve.lock().unwrap();
        let future = reserve.get_or_insert_with(|| Box::pin(self.tx.clone().reserve_owned()));
        let result = std::task::ready!(future.as_mut().poll(cx));
        *reserve = None;
        let permit = result.map_err(|_| io::ErrorKind::BrokenPipe)?;
        permit.send(first.payload.to_vec());
        Poll::Ready(Ok(1))
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        into: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>> {
        let (Some(buf), Some(info)) = (into.first_mut(), received.first_mut()) else {
            return Poll::Ready(Err(io::ErrorKind::InvalidInput.into()));
        };
        let mut rx = self.rx.lock().unwrap();
        loop {
            let bytes = std::task::ready!(rx.poll_recv(cx)).ok_or(io::ErrorKind::BrokenPipe)?;
            if bytes.len() <= buf.len() {
                buf[..bytes.len()].copy_from_slice(&bytes);
                *info = Received {
                    len: bytes.len(),
                    from: self.remote,
                };
                return Poll::Ready(Ok(1));
            }
        }
    }
}

#[tokio::test]
#[ignore = "manual carrier-only control with up-multi on isolated network 77"]
async fn private_idle_wireguard_only() {
    let mut pairs = Vec::new();
    for _ in 0..4 {
        pairs.push(link::open(1360).await.unwrap());
    }
    let sample = tokio::process::Command::new("python3")
        .args(["-B", "tests/interop/measure.py"])
        .kill_on_drop(true)
        .status()
        .await
        .unwrap();
    assert!(sample.success());
    drop(pairs);
}

#[tokio::test]
async fn mtu_and_source_survive_both_wireguard_directions() {
    use std::future::poll_fn;
    let addr = SocketAddr::from((Ipv4Addr::new(10, 77, 190, 2), 19777));
    let (tunnel, mut sidecar) = tokio::io::duplex(1280);
    let (output, input) = tokio::io::split(tunnel);
    let (net, stats) = carry(addr, 1280, input, output, None, Carrier::WireGuard)
        .await
        .unwrap();
    let mut caps = net.capabilities();
    assert!(caps.borrow().ipv4.as_ref().unwrap().inbound.is_none());
    let udp = net.udp(Family::V4).await.unwrap().unwrap().value;
    // The oversized second frame cannot fit in the pipe until the first
    // was consumed. Unsolicited traffic must not create the NAT mapping.
    for len in [1280, 1281] {
        sidecar.write_u16(len).await.unwrap();
        sidecar.write_all(&vec![1; usize::from(len)]).await.unwrap();
    }
    let oversized = Outgoing {
        to: addr,
        payload: &[0; 1281],
    };
    assert!(poll_fn(|cx| udp.poll_send(cx, &[oversized])).await.is_err());
    let payload = [7; 1280];
    let send = |to| Outgoing {
        to,
        payload: &payload,
    };
    assert!(
        poll_fn(|cx| udp.poll_send(cx, &[send(SocketAddr::from((Ipv4Addr::LOCALHOST, 1)))]))
            .await
            .is_err()
    );
    assert_eq!(
        poll_fn(|cx| udp.poll_send(cx, &[send(addr)]))
            .await
            .unwrap(),
        1
    );
    assert_eq!(sidecar.read_u16().await.unwrap(), 1280);
    let mut buf = [0; 1280];
    sidecar.read_exact(&mut buf).await.unwrap();
    assert_eq!(buf, payload);
    sidecar.write_u16(1280).await.unwrap();
    sidecar.write_all(&buf).await.unwrap();
    let mut info = [Received { len: 0, from: addr }];
    buf.fill(0);
    assert_eq!(
        poll_fn(|cx| udp.poll_recv(cx, &mut [&mut buf], &mut info))
            .await
            .unwrap(),
        1
    );
    assert_eq!(buf, payload);
    assert_eq!(
        info[0],
        Received {
            len: 1280,
            from: addr
        }
    );
    assert_eq!(
        (stats.sent(), stats.received(), stats.largest()),
        (1, 1, 1280)
    );
    drop(sidecar);
    caps.changed().await.unwrap();
    assert!(caps.borrow().route.is_none());
    assert_ne!(caps.borrow().generation, GENERATION);
}
