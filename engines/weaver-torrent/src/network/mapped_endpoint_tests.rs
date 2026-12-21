// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weaver_utp::{DefaultUtpEnvironment, SocketOpts, UtpSocket};

use super::{DatagramSocket, DatagramTransport, KernelSockets, PairedUdp, bind_pair};

#[tokio::test]
async fn a_mapped_peer_transfers_both_ways_through_a_same_port_datagram_pair() -> anyhow::Result<()>
{
    let factory = KernelSockets::new(None)?;
    let (v6, v4) = bind_pair(
        (Ipv6Addr::LOCALHOST, 0).into(),
        |address, reuse| factory.kernel_udp(address, reuse),
        |socket| socket.bind_addr().port(),
    )?;
    assert_eq!(v6.bind_addr().port(), v4.bind_addr().port());
    let local = SocketAddr::from((Ipv4Addr::LOCALHOST, v4.bind_addr().port()));
    let paired = Arc::new(PairedUdp {
        v6,
        v4,
        v4_first: Default::default(),
    });
    let peer_transport = crate::test_support::udp((Ipv4Addr::LOCALHOST, 0)).await;
    let peer_address = peer_transport.bind_addr();
    let mapped_peer = SocketAddr::from((Ipv4Addr::LOCALHOST.to_ipv6_mapped(), peer_address.port()));
    let options = || SocketOpts {
        dont_wait_for_lastack: true,
        ..Default::default()
    };
    let ours = UtpSocket::new_with_opts(
        DatagramTransport::alone(paired),
        DefaultUtpEnvironment::default(),
        options(),
    )?;
    let theirs = UtpSocket::new_with_opts(
        DatagramTransport::alone(peer_transport),
        DefaultUtpEnvironment::default(),
        options(),
    )?;
    let (connected, accepted) = tokio::try_join!(ours.connect(mapped_peer), theirs.accept())?;
    assert_eq!(connected.remote_addr(), peer_address);
    assert_eq!(accepted.remote_addr(), local);

    let outgoing: Vec<_> = (0usize..65_673)
        .map(|n| (n * 37 + n / 251).to_le_bytes()[0])
        .collect();
    let returning: Vec<_> = (0usize..32_891)
        .map(|n| (n * 19 + n / 127).to_le_bytes()[0])
        .collect();
    let (mut our_read, mut our_write) = connected.split();
    let (mut their_read, mut their_write) = accepted.split();
    let send = async {
        our_write.write_all(&outgoing).await?;
        our_write.flush().await?;
        our_write.shutdown().await?;
        Ok::<_, anyhow::Error>(())
    };
    let reply = async {
        their_write.write_all(&returning).await?;
        their_write.flush().await?;
        their_write.shutdown().await?;
        Ok::<_, anyhow::Error>(())
    };
    let receive = async {
        let mut bytes = Vec::new();
        our_read.read_to_end(&mut bytes).await?;
        anyhow::ensure!(bytes == returning, "return payload changed");
        Ok::<_, anyhow::Error>(())
    };
    let receive_peer = async {
        let mut bytes = Vec::new();
        their_read.read_to_end(&mut bytes).await?;
        anyhow::ensure!(bytes == outgoing, "outgoing payload changed");
        Ok::<_, anyhow::Error>(())
    };
    tokio::try_join!(send, reply, receive, receive_peer)?;
    let (ours, theirs) = tokio::join!(ours.shutdown(), theirs.shutdown());
    ours?;
    theirs?;
    Ok(())
}

// Time complete socket paths separately from the classification microbenchmark.
// Each DHT ping crosses the kernel and the uTP reader's bounded inbox. Keep
// one outstanding so that this measures delivery rather than inbox overflow.
#[tokio::test]
#[ignore = "measure shared loopback sockets with WebRTC off and on"]
async fn shared_socket_throughput() -> anyhow::Result<()> {
    use std::time::Instant;

    const ROUNDS: usize = 7;
    const PINGS: usize = 4096;
    const MIB: usize = 16;
    let mut streams = [[0.0; 2]; ROUNDS];
    let mut messages = [[0.0; 2]; ROUNDS];
    for round in 0..ROUNDS {
        for enabled in [round % 2 == 0, round % 2 != 0] {
            let bind = async || {
                let socket = crate::test_support::udp((Ipv4Addr::LOCALHOST, 0)).await;
                let tap = Arc::new(super::DhtTap::default());
                let rtc =
                    enabled.then(|| crate::webtorrent::Shared::new(socket.clone(), &tap, true));
                let dht = super::DhtShare {
                    socket: socket.clone(),
                    tap: tap.clone(),
                    shards: None,
                }
                .dht_socket();
                let utp = UtpSocket::new_with_opts(
                    DatagramTransport(socket, Some(tap)),
                    DefaultUtpEnvironment::default(),
                    SocketOpts {
                        dont_wait_for_lastack: true,
                        ..Default::default()
                    },
                )?;
                Ok::<_, anyhow::Error>((utp, dht, rtc))
            };
            let (a, source, _a_tap) = bind().await?;
            let (b, sink, _b_tap) = bind().await?;
            let (connected, accepted) = tokio::try_join!(a.connect(sink.bind_addr()), b.accept())?;
            let (_reader, mut writer) = connected.split();
            let (mut reader, _writer) = accepted.split();
            let mut ping = *b"d1:ad2:id20:01234567890123456789e1:q4:ping1:t2:aa1:y1:qe";
            let tx = ping.len() - b"aa1:y1:qe".len();
            let mut received = [0u8; 128];
            let start = Instant::now();
            for i in 0..PINGS {
                ping[tx..tx + 2].copy_from_slice(&u16::try_from(i).unwrap().to_be_bytes());
                source.send_to(&ping, sink.bind_addr()).await?;
                let (n, from) = sink.recv_from(&mut received).await?;
                assert_eq!(from, source.bind_addr());
                assert_eq!(&received[..n], &ping);
            }
            messages[round][usize::from(enabled)] = PINGS as f64 / start.elapsed().as_secs_f64();

            let mut block = vec![0u8; 65536];
            let mut buf = vec![0u8; block.len()];
            let start = Instant::now();
            let send = async {
                for i in 0..MIB * 16 {
                    block.fill(i.to_le_bytes()[0]);
                    writer.write_all(&block).await?;
                }
                writer.flush().await
            };
            let receive = async {
                for i in 0..MIB * 16 {
                    reader.read_exact(&mut buf).await?;
                    assert!(buf.iter().all(|&b| b == i.to_le_bytes()[0]));
                }
                Ok::<_, std::io::Error>(())
            };
            tokio::try_join!(send, receive)?;
            streams[round][usize::from(enabled)] = MIB as f64 / start.elapsed().as_secs_f64();
            let (first, second) = tokio::join!(a.shutdown(), b.shutdown());
            first?;
            second?;
        }
    }
    for (name, samples) in [("uTP MiB/s", streams), ("DHT messages/s", messages)] {
        let [off, on] = [0, 1].map(|column| {
            let mut values = samples.map(|row| row[column]);
            values.sort_by(f64::total_cmp);
            values[ROUNDS / 2]
        });
        eprintln!("{name} median over {ROUNDS} pairs: off {off:.2}, on {on:.2}");
    }
    Ok(())
}
