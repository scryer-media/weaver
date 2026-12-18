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

struct Pinned {
    relay: SocketAddr,
    caps: watch::Sender<Capabilities>,
}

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

    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, io::Result<Routed<crate::Stream>>> {
        Box::pin(async move {
            if to != self.relay {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            let dialed = egress()
                .connect_address(to)
                .await
                .map_err(io::Error::other)?;
            let DialedStream::Socket(stream) = dialed.stream else {
                return Err(io::ErrorKind::PermissionDenied.into());
            };
            stream.set_nodelay(true)?;
            Ok(Routed {
                generation: Generation(1),
                value: Box::new(stream) as crate::Stream,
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
    let count = match std::env::var("LAB_STREAMS").unwrap().as_str() {
        "1" => 1,
        "3" => 3,
        _ => panic!("bad stream count"),
    };
    let hash = crate::DestHash::new(
        std::fs::read("destination.bin")
            .unwrap()
            .try_into()
            .unwrap(),
    );
    let routers = [("west", 79, 6), ("north", 76, 7)]
        .into_iter()
        .map(|(name, prefix, id)| {
            let relay = SocketAddr::from(([10, prefix, 190, id], 19777));
            let caps = watch::Sender::new(Capabilities {
                generation: Generation(1),
                route: Some(ROUTE),
                ipv4: Some(FamilyCaps {
                    udp_payload_max: None,
                    inbound: None,
                }),
                ipv6: None,
            });
            let net = Arc::new(Pinned { relay, caps }) as Arc<dyn RouterNet>;
            let wire = std::fs::read(format!("{name}.dat")).unwrap();
            (name, relay, (net, wire))
        })
        .collect();
    observe_routes(
        routers,
        None,
        crate::udp::fixture::Carrier::Sidecar,
        |handle, mut status| async move {
            let shape = Shape {
                length: 2,
                quantity: 1,
                variance: 0,
            };
            let address = handle
                .open_address(Options {
                    inbound: shape,
                    outbound: shape,
                })
                .await
                .unwrap();
            status
                .wait_for(|s| s.builds.inbound == 3 && s.builds.outbound == 3)
                .await
                .unwrap();
            let mut streams = Vec::new();
            for _ in 0..count {
                let dialed = egress()
                    .connect_address(SocketAddr::from(([10, 77, 190, 4], 17656)))
                    .await
                    .unwrap();
                let DialedStream::Socket(mut client) = dialed.stream else {
                    panic!("unexpected tunnel")
                };
                client.set_nodelay(true).unwrap();
                assert_eq!(client.read_u8().await.unwrap(), b'+');
                let stream = address.connect_hash(hash, 0).await.unwrap();
                client.write_all(b"+").await.unwrap();
                streams.push((client, stream));
            }
            futures::future::try_join_all(streams.iter_mut().map(|(client, stream)| {
                tokio::io::copy_bidirectional_with_sizes(client, stream, 32768, 32768)
            }))
            .await
            .unwrap();
            eprintln!(
                "session_stream_resend_bytes={}",
                status.borrow().stream_resend_bytes
            );
        },
    )
}
