// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Full owner loop over the isolated lab. The network fixture maps only
//! pinned addresses, with independent UDP return mappings behind WireGuard.
use super::*;
use crate::{
    BoxFuture, Datagrams, Family, Listener, MayOpen, Outgoing, Received, RouteFault, driver,
    tunnels::Owner,
};
use std::{
    collections::HashMap,
    io,
    task::{Context, Poll},
};

struct Routes {
    udp: bool,
    peers: HashMap<SocketAddr, Arc<dyn RouterNet>>,
    caps: watch::Sender<Capabilities>,
}

/// Only pinned pipe endpoints. The router must learn their signed records
/// through the separate bootstrap port.
pub(crate) fn private_net(
    peers: HashMap<SocketAddr, Arc<dyn RouterNet>>,
    mtu: Option<u16>,
) -> Arc<dyn RouterNet> {
    Arc::new(Routes {
        udp: mtu.is_some(),
        peers,
        caps: watch::Sender::new(Capabilities {
            route: Some(ROUTE),
            generation: Generation(1),
            ipv4: Some(FamilyCaps {
                udp_payload_max: mtu,
                inbound: None,
                ..Default::default()
            }),
            ipv6: None,
        }),
    })
}

struct Mappings(HashMap<SocketAddr, Box<dyn Datagrams>>);
impl Datagrams for Mappings {
    fn poll_send(
        &self,
        cx: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<std::result::Result<usize, crate::SendError>> {
        let socket = self
            .0
            .get(&batch[0].to)
            .ok_or(io::ErrorKind::PermissionDenied)?;
        socket.poll_send(cx, &batch[..1])
    }
    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        buf: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>> {
        for socket in self.0.values() {
            if let Poll::Ready(n) = socket.poll_recv(cx, buf, received) {
                return Poll::Ready(n);
            }
        }
        Poll::Pending
    }
}
impl RouterNet for Routes {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }
    fn connect(
        &self,
        to: SocketAddr,
    ) -> BoxFuture<'_, std::result::Result<Routed<Stream>, RouteFault>> {
        Box::pin(async move {
            self.peers
                .get(&to)
                .ok_or(RouteFault::Refused)?
                .connect(to)
                .await
        })
    }
    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        Box::pin(async { Ok(None) })
    }
    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        Box::pin(async move {
            if !self.udp || family != Family::V4 {
                return Ok(None);
            }
            let mut sockets = HashMap::new();
            for (&peer, net) in &self.peers {
                sockets.insert(peer, net.udp(family).await?.unwrap().value);
            }
            Ok(Some(Routed {
                generation: Generation(1),
                value: Box::new(Mappings(sockets)) as Box<dyn Datagrams>,
            }))
        })
    }
}

#[test]
#[ignore = "requires up-multi on private network 77"]
fn private_multi_java() {
    exercise_driver("java", None)
}
#[test]
#[ignore = "requires up-multi on private network 77"]
fn private_multi_i2pd() {
    exercise_driver("i2pd", None)
}
#[test]
#[ignore = "requires up-multi on private network 77"]
fn private_nat_java() {
    exercise_driver("java", Some(1280))
}
#[test]
#[ignore = "requires up-multi on private network 77"]
fn private_nat_i2pd() {
    exercise_driver("i2pd", Some(1360))
}

#[cfg(feature = "test-support")]
pub(crate) mod contract;

fn exercise_driver(client: &str, mtu: Option<u16>) {
    with_driver(mtu, |handle| application(handle, client, 2))
}

pub(crate) fn with_driver<F: Future<Output = ()>>(
    mtu: Option<u16>,
    run_case: impl FnOnce(RouterHandle) -> F,
) {
    observe_driver(mtu, crate::udp::fixture::Carrier::WireGuard, |handle, _| {
        run_case(handle)
    })
}

type Fixture = (&'static str, SocketAddr, (Arc<dyn RouterNet>, Vec<u8>));

pub(crate) fn fixtures() -> impl Iterator<Item = Fixture> {
    [
        ("java", 77, 3),
        ("i2pd", 77, 2),
        ("east", 78, 5),
        ("west", 79, 6),
        ("north", 76, 7),
    ]
    .into_iter()
    .map(|(name, prefix, host)| {
        (
            name,
            SocketAddr::from(([10, prefix, 190, host], 19777)),
            pipe::peer(name),
        )
    })
}

pub(crate) fn observe_driver<F: Future<Output = ()>>(
    mtu: Option<u16>,
    carrier: crate::udp::fixture::Carrier,
    run_case: impl FnOnce(RouterHandle, watch::Receiver<driver::Diagnostics>) -> F,
) {
    observe_peers(mtu, carrier, |_| true, run_case)
}

pub(crate) fn observe_peers<F: Future<Output = ()>>(
    mtu: Option<u16>,
    carrier: crate::udp::fixture::Carrier,
    include: impl Fn(&str) -> bool,
    run_case: impl FnOnce(RouterHandle, watch::Receiver<driver::Diagnostics>) -> F,
) {
    let routers: Vec<_> = fixtures().filter(|(name, ..)| include(name)).collect();
    observe_routes(routers, mtu, carrier, run_case)
}

#[cfg(target_os = "linux")]
mod native;

fn observe_routes<F: Future<Output = ()>>(
    routers: Vec<Fixture>,
    mtu: Option<u16>,
    carrier: crate::udp::fixture::Carrier,
    run_case: impl FnOnce(RouterHandle, watch::Receiver<driver::Diagnostics>) -> F,
) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut peers = HashMap::new();
            let mut records = Vec::new();
            let mut counters = Vec::new();
            for (name, endpoint, (net, wire)) in routers {
                let record = Verified::parse(wire.into(), wall(&Lab).unwrap()).unwrap();
                records.push(record);
                let net = if let Some(limit) = mtu {
                    let child = Command::new("python3")
                        .args(["-B", "tests/interop/lab.py", "udp", name])
                        .stdin(Stdio::piped())
                        .stdout(Stdio::piped())
                        .kill_on_drop(true)
                        .spawn()
                        .unwrap();
                    let (net, stats) = crate::udp::fixture::via(endpoint, child, limit, carrier)
                        .await
                        .unwrap();
                    counters.push(stats);
                    net
                } else {
                    net
                };
                peers.insert(endpoint, net);
            }
            let net = private_net(peers, mtu);
            let mut router = driver::Router::new(
                net,
                Arc::new(crate::bootstrap::tests::Files(&[4])),
                Arc::new(crate::recovery::tests::Fake::default()),
                Budget::configured(64).unwrap(),
            )
            .unwrap();
            let mut active = router
                .start(&mut Lab, Limits::default(), false)
                .await
                .unwrap();
            for record in records {
                active.directory().bootstrap(record).unwrap();
            }
            let (handle, requests) = active.addresses(2).unwrap();
            let (status, mut rx) = watch::channel(active.diagnostics(Owner::Router));
            let (stop, stopping) = watch::channel(false);
            let mut env = Lab;
            let run = active.drive(&mut env, requests, Vec::new(), stopping, &status);
            tokio::pin!(run);
            let report = async {
                while rx.changed().await.is_ok() {
                    let s = rx.borrow_and_update();
                    eprintln!(
                        "{:?} TCP {} UDP {} built {} of {} rejected {} expired {} known {} selection_misses {} pending {} inbound {} outbound {}",
                        s.state,
                        s.tcp_links,
                        s.udp_links,
                        s.builds.success,
                        s.builds.attempted,
                        s.builds.rejected,
                        s.builds.timeout, s.known_routers, s.selection_misses, s.builds.pending,
                        s.builds.inbound, s.builds.outbound
                    );
                }
            };
            tokio::select! {
                done=&mut run=>panic!("driver ended: {done:?}"),
                _=report=>panic!("diagnostics ended"),
                _=run_case(handle,status.subscribe())=>{}
            }
            stop.send_replace(true);
            run.await.unwrap();
            assert!(status.borrow().builds.success >= 2);
            if let Some(limit) = mtu {
                assert!(
                    counters
                        .iter()
                        .filter(|s| s.sent() > 0 && s.received() > 0)
                        .count()
                        >= 2
                );
                assert!(counters.iter().all(|s| s.largest() <= limit.into()));
            }
        })
}
