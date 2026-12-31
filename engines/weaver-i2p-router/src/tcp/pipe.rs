// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Manual interop only. Carry bytes through the lab's container engine
//! exec without a host listener, host DNS lookup, or a routable socket in
//! the test process.

use std::{
    fs, io,
    net::SocketAddr,
    path::Path,
    pin::Pin,
    process::Stdio,
    sync::Arc,
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf},
    process::{Child, Command},
    sync::watch,
};

use crate::{
    BoxFuture, Capabilities, Datagrams, Family, FamilyCaps, Generation, Listener, MayOpen,
    RouteFault, RouteKey, Routed, RouterNet, Stream,
};

const GENERATION: Generation = Generation(1);
const HELPER: &str = include_str!("../../tests/interop/pipe.py");

/// The container engine the lab runs on, as `tests/interop/lab.py` reads it
/// from `WEAVER_I2P_LAB_ENGINE`.
#[derive(Clone, Copy)]
enum Engine {
    Podman,
    Docker,
}

impl Engine {
    fn configured() -> Self {
        match std::env::var("WEAVER_I2P_LAB_ENGINE").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("podman") => Self::Podman,
            Ok("docker") => Self::Docker,
            Ok(_) | Err(std::env::VarError::NotUnicode(_)) => {
                panic!("WEAVER_I2P_LAB_ENGINE must be podman or docker")
            }
        }
    }

    fn program(self) -> &'static str {
        match self {
            Self::Podman => "podman",
            Self::Docker => "docker",
        }
    }
}

/// A reference router of the private lab, as `tests/interop/lab.py` names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LabRouter {
    I2pd,
    Java,
    /// `East`, `West` and `North` run i2pd too.
    East,
    West,
    North,
}

/// A name that is no router of the lab.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("unknown reference router {0}")]
pub(crate) struct UnknownRouter(String);

impl LabRouter {
    pub(crate) const ALL: [Self; 5] = [Self::Java, Self::I2pd, Self::East, Self::West, Self::North];

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::I2pd => "i2pd",
            Self::Java => "java",
            Self::East => "east",
            Self::West => "west",
            Self::North => "north",
        }
    }

    /// Its one private endpoint, for NTCP2 and SSU2 alike.
    pub(crate) fn endpoint(self) -> SocketAddr {
        let (prefix, host) = match self {
            Self::I2pd => (77, 2),
            Self::Java => (77, 3),
            Self::East => (78, 5),
            Self::West => (79, 6),
            Self::North => (76, 7),
        };
        SocketAddr::from(([10, prefix, 190, host], 19777))
    }
}

impl std::fmt::Display for LabRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.pad(self.name())
    }
}

impl std::str::FromStr for LabRouter {
    type Err = UnknownRouter;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|router| router.name() == name)
            .ok_or_else(|| UnknownRouter(name.to_owned()))
    }
}

#[test]
fn a_lab_router_is_read_from_its_name_alone() {
    for router in LabRouter::ALL {
        assert_eq!(router.name().parse(), Ok(router));
    }
    for name in ["", "I2PD", " java", "south"] {
        assert_eq!(
            name.parse::<LabRouter>(),
            Err(UnknownRouter(name.to_owned()))
        );
    }
}

struct Reference {
    router: LabRouter,
    addr: SocketAddr,
    container: String,
    caps: watch::Sender<Capabilities>,
}

/// Load only the public record and the fixture's sidecar ID. Call from
/// the blocking setup of the manual test.
pub(super) fn peer(router: LabRouter) -> (Arc<dyn RouterNet>, Vec<u8>) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .find(|dir| dir.ends_with("weaver-i2p-router"))
        .expect("router fixture location")
        .join("../../target/i2p-interop");
    let container = fs::read_to_string(dir.join("pipe.id")).expect("start the private lab first");
    let container = container.trim();
    assert!(container.len() == 64 && container.bytes().all(|b| b.is_ascii_hexdigit()));
    let info = fs::read(dir.join(format!("{router}.dat"))).expect("missing reference RouterInfo");
    let reference = Reference {
        router,
        addr: router.endpoint(),
        container: container.to_owned(),
        caps: watch::Sender::new(Capabilities {
            generation: GENERATION,
            route: Some(RouteKey([7; 32])),
            ipv4: Some(FamilyCaps {
                udp_payload_max: None,
                inbound: None,
            }),
            ipv6: None,
        }),
    };
    (Arc::new(reference), info)
}

impl RouterNet for Reference {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }

    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, Result<Routed<Stream>, RouteFault>> {
        Box::pin(async move {
            if to != self.addr {
                return Err(RouteFault::Refused);
            }
            // The passed name selects a hard-coded private endpoint in
            // the helper too. Never pass an address from the RouterInfo.
            let mut child = Command::new(Engine::configured().program())
                .args([
                    "exec",
                    "-i",
                    &self.container,
                    "python3",
                    "-c",
                    HELPER,
                    self.router.name(),
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .map_err(|_| RouteFault::Egress)?;
            let answer = child.stdout.as_mut().unwrap().read_u8().await;
            if answer.map_err(|_| RouteFault::PeerUnreachable)? != b'+' {
                return Err(RouteFault::PeerRefused);
            }
            Ok(Routed {
                generation: GENERATION,
                value: Box::new(Pipe(child)) as Stream,
            })
        })
    }

    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        Box::pin(async { Ok(None) })
    }

    fn udp(&self, _: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        Box::pin(async { Ok(None) })
    }
}

// Keeping the child with the stream bounds the helper to its lifetime.
// Cancellation during connect also drops the child and closes both pipes.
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
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(self.0.stdin.as_mut().unwrap()).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.stdin.as_mut().unwrap()).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.stdin.as_mut().unwrap()).poll_shutdown(cx)
    }
}
