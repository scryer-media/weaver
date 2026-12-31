// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One private address and two remote references on network 77. All TCP
//! and UDP I/O is on the isolated sidecar. No host sockets or lookups.

use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    pin::Pin,
    process::Stdio,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use bytes::Bytes;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    process::{Child, Command},
    sync::{mpsc, watch},
    task::JoinHandle,
};

use crate::{
    AcceptError, AddressSource, BoxFuture, Capabilities, Datagrams, Family, FamilyCaps, Generation,
    Listener, MayOpen, Outgoing, ROUTER_INFO_MAX, Received, RouteFault, RouteKey, Routed,
    RouterNet, Stream,
};

pub(super) const LOCAL: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 80, 190, 4)), 19777);
const I2PD: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 80, 190, 2)), 19777);
const JAVA: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 80, 190, 3)), 19777);

/// A reference router of the relay lab, as `tests/interop/relay.py` names it.
#[derive(Clone, Copy)]
enum Relay {
    I2pd,
    Java,
}

impl Relay {
    fn at(addr: SocketAddr) -> Option<Self> {
        match addr {
            I2PD => Some(Self::I2pd),
            JAVA => Some(Self::Java),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::I2pd => "i2pd",
            Self::Java => "java",
        }
    }
}

const GENERATION: Generation = Generation(1);
const MAX: usize = 1360;

fn command() -> Command {
    static RUN: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        use crate::Env;
        let mut bytes = [0; 16];
        super::Lab.fill(&mut bytes);
        format!("{:032x}", u128::from_be_bytes(bytes))
    });
    let mut cmd = Command::new("python3");
    cmd.args(["-B", "tests/interop/relay.py"])
        .env("RELAY_RUN", &*RUN)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    cmd
}

/// What `tests/interop/relay.py` is asked to do with a relay.
#[derive(Clone, Copy)]
enum Verb {
    Start,
    Build,
    Published,
    Tcp,
    Listen,
    Udp,
}

impl Verb {
    fn name(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Build => "build",
            Self::Published => "published",
            Self::Tcp => "tcp",
            Self::Listen => "listen",
            Self::Udp => "udp",
        }
    }
}

fn spawn(verb: Verb, relay: Relay) -> io::Result<Child> {
    command().args([verb.name(), relay.name()]).spawn()
}

async fn ready(verb: Verb, relay: Relay) -> io::Result<Child> {
    let mut child = spawn(verb, relay)?;
    if child.stdout.as_mut().unwrap().read_u8().await? != b'+' {
        return Err(io::ErrorKind::ConnectionRefused.into());
    }
    Ok(child)
}

/// Feed the public RouterInfo to a new lab. The reference starts only
/// after its local netDb has this exact record.
pub(super) async fn start(signed: &[u8]) -> io::Result<(Arc<dyn RouterNet>, [Bytes; 2])> {
    if signed.len() > ROUTER_INFO_MAX {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut setup = spawn(Verb::Start, Relay::I2pd)?;
    let mut input = setup.stdin.take().unwrap();
    input.write_u16(signed.len() as u16).await?;
    input.write_all(signed).await?;
    drop(input);
    let output = setup.stdout.as_mut().unwrap();
    let mut records = [Bytes::new(), Bytes::new()];
    for record in &mut records {
        let len = usize::from(output.read_u16().await?);
        if !(387..=ROUTER_INFO_MAX).contains(&len) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut body = vec![0; len];
        output.read_exact(&mut body).await?;
        *record = body.into();
    }
    if !setup.wait().await?.success() {
        return Err(io::Error::other("private relay setup failed"));
    }
    let udp = Port::bind(Relay::I2pd, I2PD).await?;
    let route = Route {
        udp: Mutex::new(Some(udp)),
        caps: watch::Sender::new(Capabilities {
            generation: GENERATION,
            route: Some(RouteKey([7; 32])),
            ipv4: Some(FamilyCaps {
                udp_payload_max: Some(MAX as u16),
                inbound: Some((LOCAL, AddressSource::Forwarded)),
            }),
            ipv6: None,
        }),
    };
    Ok((Arc::new(route), records))
}

pub(super) struct Session {
    child: Child,
}

/// Poll alongside the NTCP2 driver. Holding the returned handle keeps
/// the transient destination and both requested client tunnels alive.
pub(super) async fn build() -> io::Result<Session> {
    let mut child = ready(Verb::Build, Relay::I2pd).await?;
    let mut address = [0; 52];
    child
        .stdout
        .as_mut()
        .unwrap()
        .read_exact(&mut address)
        .await?;
    let mut publish = command().arg(Verb::Published.name()).spawn()?;
    publish.stdin.take().unwrap().write_all(&address).await?;
    if !publish.wait().await?.success() {
        return Err(io::Error::other("missing destination publication"));
    }
    let mut session = Session { child };
    session.advance(1).await?;
    Ok(session)
}

impl Session {
    pub(super) async fn advance(&mut self, replies: usize) -> io::Result<()> {
        self.child.stdin.as_mut().unwrap().write_u8(b'+').await?;
        for _ in 0..replies {
            if self.child.stdout.as_mut().unwrap().read_u8().await? != b'+' {
                return Err(io::ErrorKind::InvalidData.into());
            }
        }
        Ok(())
    }
}

pub(super) async fn down() -> io::Result<()> {
    if command().arg("down").status().await?.success() {
        Ok(())
    } else {
        Err(io::Error::other("private relay teardown failed"))
    }
}

struct Route {
    udp: Mutex<Option<Port>>,
    caps: watch::Sender<Capabilities>,
}

impl RouterNet for Route {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }

    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, Result<Routed<Stream>, RouteFault>> {
        Box::pin(async move {
            let relay = Relay::at(to).ok_or(RouteFault::Refused)?;
            let pipe = Pipe(
                ready(Verb::Tcp, relay)
                    .await
                    .map_err(|_| RouteFault::PeerUnreachable)?,
            );
            Ok(Routed {
                generation: GENERATION,
                value: Box::new(pipe) as Stream,
            })
        })
    }

    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        Box::pin(async move {
            let pending = Pending::bind().await.map_err(|_| RouteFault::Egress)?;
            let listener = Incoming {
                pending: tokio::sync::Mutex::new(Some(pending)),
            };
            Ok(Some(Routed {
                generation: GENERATION,
                value: Box::new(listener) as Box<dyn Listener>,
            }))
        })
    }

    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        Box::pin(async move {
            if family != Family::V4 {
                return Ok(None);
            }
            let socket = self.udp.lock().unwrap().take().ok_or(RouteFault::InUse)?;
            Ok(Some(Routed {
                generation: GENERATION,
                value: Box::new(socket) as Box<dyn Datagrams>,
            }))
        })
    }
}

struct Incoming {
    pending: tokio::sync::Mutex<Option<Pending>>,
}

struct Pending {
    pipe: Pipe,
    source: [u8; 6],
    read: usize,
}

impl Pending {
    async fn bind() -> io::Result<Self> {
        Ok(Self {
            pipe: Pipe(ready(Verb::Listen, Relay::I2pd).await?),
            source: [0; 6],
            read: 0,
        })
    }
}

impl Listener for Incoming {
    fn accept(&self) -> BoxFuture<'_, Result<(Stream, SocketAddr), AcceptError>> {
        // The lab's pipe is the whole listener: any failure ends it.
        Box::pin(async move { self.next().await.map_err(AcceptError::Final) })
    }
}

impl Incoming {
    async fn next(&self) -> io::Result<(Stream, SocketAddr)> {
        {
            let mut guard = self.pending.lock().await;
            if guard.is_none() {
                *guard = Some(Pending::bind().await?);
            }
            let entry = guard.as_mut().unwrap();
            while entry.read < entry.source.len() {
                let n = entry.pipe.read(&mut entry.source[entry.read..]).await?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                entry.read += n;
            }
            let accepted = guard.take().unwrap();
            let [a, b, c, d, hi, lo] = accepted.source;
            let source = SocketAddr::from(([a, b, c, d], u16::from_be_bytes([hi, lo])));
            if source.ip() != I2PD.ip() && source.ip() != JAVA.ip() {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Ok((Box::new(accepted.pipe) as Stream, source))
        }
    }
}

struct Pipe(Child);

impl AsyncRead for Pipe {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(self.0.stdout.as_mut().unwrap()).poll_read(cx, buf)
    }
}

impl AsyncWrite for Pipe {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.0.stdin.as_mut().unwrap()).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.stdin.as_mut().unwrap()).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.stdin.as_mut().unwrap()).poll_shutdown(cx)
    }
}

type Permit = BoxFuture<'static, Result<mpsc::OwnedPermit<Bytes>, mpsc::error::SendError<()>>>;

struct Port {
    peer: SocketAddr,
    outgoing: mpsc::Sender<Bytes>,
    permit: Mutex<Option<Permit>>,
    incoming: Mutex<mpsc::Receiver<Bytes>>,
    worker: JoinHandle<()>,
}

impl Port {
    async fn bind(relay: Relay, peer: SocketAddr) -> io::Result<Self> {
        let mut child = ready(Verb::Udp, relay).await?;
        let mut pipe = child.stdin.take().unwrap();
        let mut output = child.stdout.take().unwrap();
        let (outgoing, mut rx) = mpsc::channel::<Bytes>(32);
        let (tx, incoming) = mpsc::channel(32);
        let worker = tokio::spawn(async move {
            let write = async {
                while let Some(bytes) = rx.recv().await {
                    pipe.write_u16(bytes.len() as u16).await?;
                    pipe.write_all(&bytes).await?;
                }
                Ok::<_, io::Error>(())
            };
            let read = async {
                let mut buf = [0; MAX];
                loop {
                    let n = usize::from(output.read_u16().await?);
                    if !(1..=MAX).contains(&n) {
                        return Err::<(), _>(io::Error::from(io::ErrorKind::InvalidData));
                    }
                    output.read_exact(&mut buf[..n]).await?;
                    tx.send(Bytes::copy_from_slice(&buf[..n]))
                        .await
                        .map_err(|_| io::ErrorKind::BrokenPipe)?;
                }
            };
            tokio::select! {_=write=>{},_=read=>{},_=child.wait()=>{}}
        });
        Ok(Self {
            peer,
            outgoing,
            permit: Mutex::new(None),
            incoming: Mutex::new(incoming),
            worker,
        })
    }
}

impl Drop for Port {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl Datagrams for Port {
    fn poll_send(
        &self,
        cx: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<std::result::Result<usize, crate::SendError>> {
        let packet = batch.first().ok_or(io::ErrorKind::InvalidInput)?;
        if packet.to != self.peer || !(1..=MAX).contains(&packet.payload.len()) {
            return Poll::Ready(Err(io::ErrorKind::PermissionDenied.into()));
        }
        let mut held = self.permit.lock().unwrap();
        let pending = held.get_or_insert_with(|| Box::pin(self.outgoing.clone().reserve_owned()));
        let result = std::task::ready!(pending.as_mut().poll(cx));
        *held = None;
        result
            .map_err(|_| io::ErrorKind::BrokenPipe)?
            .send(Bytes::copy_from_slice(packet.payload));
        Poll::Ready(Ok(1))
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        into: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>> {
        let (Some(dst), Some(slot)) = (into.first_mut(), received.first_mut()) else {
            return Poll::Ready(Err(io::ErrorKind::InvalidInput.into()));
        };
        let mut queue = self.incoming.lock().unwrap();
        loop {
            let bytes = std::task::ready!(queue.poll_recv(cx)).ok_or(io::ErrorKind::BrokenPipe)?;
            if bytes.len() <= dst.len() {
                dst[..bytes.len()].copy_from_slice(&bytes);
                *slot = Received {
                    len: bytes.len(),
                    from: self.peer,
                };
                return Poll::Ready(Ok(1));
            }
        }
    }
}
