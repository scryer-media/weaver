// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Linux-only comparison driver on private network 77. The application
//! generates and checks bytes in the same external process for both routers.
use super::*;
use std::{net::Ipv4Addr, time::Duration};
use weaver_tunnel::{
    egress::SocketEgress,
    pipe::{DialedStream, Egress},
};

mod bridge;
mod recovery;

/// What `LAB_CASE` has the driver do.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Plain,
    Duplex,
    Replacement,
    Blackout,
    Parallel,
    Mixed,
}

impl Case {
    fn named(name: &str) -> Option<Self> {
        match name {
            "" => Some(Self::Plain),
            "duplex" => Some(Self::Duplex),
            "replacement" => Some(Self::Replacement),
            "blackout" => Some(Self::Blackout),
            "parallel" => Some(Self::Parallel),
            "mixed" => Some(Self::Mixed),
            _ => None,
        }
    }
}

struct Pinned {
    relay: SocketAddr,
    caps: watch::Sender<Capabilities>,
    gate: Option<Arc<recovery::Gate>>,
}

#[expect(clippy::disallowed_methods, reason = "the lab's pinned source address")]
fn egress() -> Egress {
    Egress::new(
        0,
        SocketEgress::SourceAddress(Ipv4Addr::new(10, 77, 190, 8).into()),
        Duration::MAX,
    )
}

impl RouterNet for Pinned {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }

    fn connect(
        &self,
        to: SocketAddr,
    ) -> BoxFuture<'_, std::result::Result<Routed<crate::Stream>, crate::RouteFault>> {
        Box::pin(async move {
            if to != self.relay {
                return Err(crate::RouteFault::Refused);
            }
            let dialed = egress()
                .connect_address(to)
                .await
                .map_err(|_| crate::RouteFault::PeerUnreachable)?;
            let DialedStream::Socket(stream) = dialed.stream else {
                return Err(crate::RouteFault::Refused);
            };
            stream
                .set_nodelay(true)
                .map_err(|_| crate::RouteFault::Egress)?;
            let value: crate::Stream = if let Some(gate) = &self.gate {
                Box::new(recovery::Link::new(stream, gate))
            } else {
                Box::new(stream)
            };
            Ok(Routed {
                generation: Generation(1),
                value,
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

#[test]
#[ignore = "isolated Linux router comparison on private network 77"]
fn private_native_origin() {
    assert_eq!(crate::NETWORK, 77);
    let routes = std::fs::read_to_string("/proc/net/route").unwrap();
    let mut rows = routes.lines().skip(1);
    let route: Vec<_> = rows.next().unwrap().split_whitespace().collect();
    assert_eq!(&route[1..3], &["00004C0A", "00000000"]);
    assert_eq!(route[7], "0000FCFF");
    assert!(rows.next().is_none());
    let case =
        Case::named(&std::env::var("LAB_CASE").unwrap_or_default()).expect("bad comparison case");
    let count = match (case, std::env::var("LAB_STREAMS").unwrap().as_str()) {
        (Case::Plain | Case::Duplex | Case::Replacement | Case::Blackout, "1") => 1,
        (Case::Plain | Case::Parallel, "3") => 3,
        (Case::Mixed, "4") => 4,
        _ => panic!("bad comparison shape"),
    };
    let targets = std::fs::read("destination.bin").unwrap();
    assert_eq!(targets.len(), if count == 4 { 64 } else { 32 });
    let hash = crate::DestHash::new(targets[..32].try_into().unwrap());
    let mut hashes = vec![hash; count];
    if count == 4 {
        hashes[3] = crate::DestHash::new(targets[32..].try_into().unwrap());
        assert!(hashes[3] != hash);
    }
    let gate = (case == Case::Blackout).then(|| Arc::new(recovery::Gate::default()));
    let routers = [LabRouter::West, LabRouter::North]
        .into_iter()
        .map(|router| {
            let relay = router.endpoint();
            let caps = watch::Sender::new(Capabilities {
                generation: Generation(1),
                route: Some(ROUTE),
                ipv4: Some(FamilyCaps {
                    udp_payload_max: None,
                    inbound: None,
                }),
                ipv6: None,
            });
            let net = Arc::new(Pinned {
                relay,
                caps,
                gate: gate.clone(),
            }) as Arc<dyn RouterNet>;
            let wire = std::fs::read(format!("{router}.dat")).unwrap();
            (router, relay, (net, wire))
        })
        .collect();
    observe_routes(
        routers,
        None,
        crate::udp::fixture::Carrier::Sidecar,
        |handle, mut status| async move {
            let parallel = case == Case::Parallel;
            let shape = Shape {
                length: if parallel { 1 } else { 2 },
                quantity: if parallel { 2 } else { 1 },
                variance: 0,
            };
            let address = handle
                .open_address(Options {
                    inbound: shape,
                    outbound: shape,
                })
                .await
                .unwrap();
            // The private driver has two exploratory tunnels each way
            // and exactly one application destination.
            let ready = 2 + usize::from(shape.quantity);
            status
                .wait_for(|s| {
                    s.builds.inbound == ready
                        && s.builds.outbound == ready
                        && (!parallel || s.builds.pending == 0)
                })
                .await
                .unwrap();
            let mut streams = Vec::new();
            for hash in hashes {
                let dialed = egress()
                    .connect_address(SocketAddr::from(([10, 77, 190, 4], 17656)))
                    .await
                    .unwrap();
                let DialedStream::Socket(mut client) = dialed.stream else {
                    panic!("unexpected tunnel")
                };
                client.set_nodelay(true).unwrap();
                assert_eq!(client.read_u8().await.unwrap(), b'+');
                let stream = address
                    .connect_first(
                        hash,
                        0,
                        weaver_i2p_proto::session::Caller::SHARED,
                        weaver_i2p_proto::session::FirstBytes::NONE,
                    )
                    .await
                    .unwrap()
                    .stream;
                client
                    .write_all(if parallel { b"P" } else { b"+" })
                    .await
                    .unwrap();
                streams.push((client, stream));
            }
            if matches!(case, Case::Replacement | Case::Blackout) {
                recovery::exercise(&mut streams[0], &mut status, gate).await;
            } else {
                use futures::future::try_join_all;
                let waves: u64 = std::env::var("LAB_WAVES").unwrap().parse().unwrap();
                assert!((5..=65536).contains(&waves));
                // Match the external application's four warmup waves.
                // Duplex adds one start or receipt byte per direction.
                let wave = 32768 + u64::from(case == Case::Duplex);
                try_join_all(
                    streams
                        .iter_mut()
                        .map(|(client, stream)| bridge::payload(client, stream, 4 * wave)),
                )
                .await
                .unwrap();
                if parallel {
                    crate::streaming::measure_paths();
                }
                crate::streaming::measure_resends();
                let bytes = (waves - 4) * wave;
                try_join_all(
                    streams
                        .iter_mut()
                        .map(|(client, stream)| bridge::payload(client, stream, bytes)),
                )
                .await
                .unwrap();
                let resends = crate::streaming::observed_resends();
                let observed = parallel.then(crate::streaming::observed_paths);
                try_join_all(
                    streams
                        .iter_mut()
                        .map(|(client, stream)| bridge::finish(client, stream)),
                )
                .await
                .unwrap();
                eprintln!(
                    "measured_stream_resend_bytes={} measured_stream_resend_attempt_bytes={} measured_fresh_probe_segments={}",
                    resends.committed_bytes, resends.attempted_bytes, resends.fresh_probes
                );
                if let Some((via, leases, min, max)) = observed {
                    eprintln!(
                        "native_ready_inbound={ready} native_ready_outbound={ready} fresh_via={via} fresh_leases={leases} live_lease_choices_min={min} live_lease_choices_max={max} parallel_observed={}",
                        via >= 2 && leases >= 2 && min >= 2
                    );
                    assert!(
                        via > 0 && leases > 0 && min > 0,
                        "missing path observations"
                    );
                }
            }
            eprintln!(
                "session_stream_resend_attempt_bytes_sampled={}",
                status.borrow().stream_resend_bytes
            );
        },
    )
}
