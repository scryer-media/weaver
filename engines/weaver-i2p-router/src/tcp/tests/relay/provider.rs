// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One private address and one remote reference on network 77. All TCP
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
    AddressSource, BoxFuture, Capabilities, Datagrams, Family, FamilyCaps, Generation, Listener,
    MayOpen, Outgoing, ROUTER_INFO_MAX, Received, RouteKey, Routed, RouterNet, Stream,
};

pub(super) const LOCAL: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 77, 190, 4)), 19777);
const GENERATION: Generation = Generation(1);
const MAX: usize = 1360;

fn command() -> Command {
    let mut cmd = Command::new("python3");
    cmd.args(["-B", "tests/interop/relay.py"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    cmd
}

fn spawn(mode: &str, name: &str) -> io::Result<Child> {
    if !matches!(name, "i2pd" | "java") {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    command().args([mode, name]).spawn()
}

async fn ready(mode: &str, name: &str) -> io::Result<Child> {
    let mut child = spawn(mode, name)?;
    if child.stdout.as_mut().unwrap().read_u8().await? != b'+' {
        return Err(io::ErrorKind::ConnectionRefused.into());
    }
    Ok(child)
}

/// Feed the public RouterInfo to a new lab. The reference starts only
/// after its local netDb has this exact record.
pub(super) async fn start(
    name: &'static str,
    signed: &[u8],
) -> io::Result<(Arc<dyn RouterNet>, Bytes)> {
    if signed.len() > ROUTER_INFO_MAX {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut setup = spawn("start", name)?;
    let mut input = setup.stdin.take().unwrap();
    input.write_u16(signed.len() as u16).await?;
    input.write_all(signed).await?;
    drop(input);
    let output = setup.stdout.as_mut().unwrap();
    let len = usize::from(output.read_u16().await?);
    if !(387..=ROUTER_INFO_MAX).contains(&len) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut record = vec![0; len];
    output.read_exact(&mut record).await?;
    if !setup.wait().await?.success() {
        return Err(io::Error::other("private relay setup failed"));
    }
    let peer = SocketAddr::from(([10, 77, 190, if name == "i2pd" { 2 } else { 3 }], 19777));
    let udp = Port::bind(name, peer).await?;
    let route = Route {
        name,
        peer,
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
    Ok((Arc::new(route), record.into()))
}

pub(super) struct Session {
    _child: Child,
}

/// Poll alongside the NTCP2 driver. Holding the returned handle keeps
/// the transient destination and both requested client tunnels alive.
pub(super) async fn build(name: &'static str) -> io::Result<Session> {
    Ok(Session {
        _child: ready("build", name).await?,
    })
}

pub(super) async fn down() -> io::Result<()> {
    if command().arg("down").status().await?.success() {
        Ok(())
    } else {
        Err(io::Error::other("private relay teardown failed"))
    }
}

struct Route {
    name: &'static str,
    peer: SocketAddr,
    udp: Mutex<Option<Port>>,
    caps: watch::Sender<Capabilities>,
}

impl RouterNet for Route {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }

    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, io::Result<Routed<Stream>>> {
        Box::pin(async move {
            if to != self.peer {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let pipe = Pipe(ready("tcp", self.name).await?);
            Ok(Routed {
                generation: GENERATION,
                value: Box::new(pipe) as Stream,
            })
        })
    }

    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        Box::pin(async move {
            let pending = Pending::bind(self.name).await?;
            let listener = Incoming {
                name: self.name,
                peer: self.peer.ip(),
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
            let socket = self
                .udp
                .lock()
                .unwrap()
                .take()
                .ok_or(io::ErrorKind::AddrInUse)?;
            Ok(Some(Routed {
                generation: GENERATION,
                value: Box::new(socket) as Box<dyn Datagrams>,
            }))
        })
    }
}

struct Incoming {
    name: &'static str,
    peer: IpAddr,
    pending: tokio::sync::Mutex<Option<Pending>>,
}

struct Pending {
    pipe: Pipe,
    source: [u8; 2],
    read: usize,
}

impl Pending {
    async fn bind(name: &str) -> io::Result<Self> {
        Ok(Self {
            pipe: Pipe(ready("listen", name).await?),
            source: [0; 2],
            read: 0,
        })
    }
}

impl Listener for Incoming {
    fn accept(&self) -> BoxFuture<'_, io::Result<(Stream, SocketAddr)>> {
        Box::pin(async move {
            let mut guard = self.pending.lock().await;
            if guard.is_none() {
                *guard = Some(Pending::bind(self.name).await?);
            }
            let entry = guard.as_mut().unwrap();
            while entry.read < 2 {
                let n = entry.pipe.read(&mut entry.source[entry.read..]).await?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                entry.read += n;
            }
            let accepted = guard.take().unwrap();
            let source = SocketAddr::new(self.peer, u16::from_be_bytes(accepted.source));
            Ok((Box::new(accepted.pipe) as Stream, source))
        })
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
    async fn bind(name: &str, peer: SocketAddr) -> io::Result<Self> {
        let mut child = ready("udp", name).await?;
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
    fn poll_send(&self, cx: &mut Context<'_>, batch: &[Outgoing<'_>]) -> Poll<io::Result<usize>> {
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
