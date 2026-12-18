// SPDX-License-Identifier: GPL-3.0-or-later
//! Two data channels on either side of a saved SOCKS5 change. Drive only
//! protocol time by hand. Every packet crosses the actual server adapter.
use std::time::Instant;
use tokio::net::UdpSocket;
use weaver_torrent::network::DatagramSocket;
use weaver_tunnel::test_support::proxy::ProxyServerDouble;
use weaver_webrtc::{
    connection::{Connection, Setup, State},
    dtls::Identity,
    ice::SentOffer,
    sdp::{Allowed, Description},
};

pub(super) async fn exchange(
    socket: &dyn DatagramSocket,
    peer: &UdpSocket,
    proxy: &ProxyServerDouble,
    generation: u8,
) {
    // Only the test SDP uses these addresses. The route must deliver
    // every packet to the loopback peer through the selected relay.
    let address = |n| Allowed::check(([11, 0, 0, n], 6881).into(), |_| true).unwrap();
    let (client, remote) = (address(1), address(2));
    let target = peer.local_addr().unwrap();
    assert!(target.ip().is_loopback());
    let left = Identity::generate(1_800_000_000).unwrap();
    let right = Identity::generate(1_800_000_000).unwrap();
    let mut now = Instant::now();
    let offer = Description::local([generation; 24], left.fingerprint(), None, &[client]);
    let (mut b, answer) = Connection::answer(
        Description::parse(&offer.encode(), false).unwrap(),
        &[remote],
        Setup {
            identity: &right,
            entropy: [generation + 2; 32],
            budget: Default::default(),
            now,
        },
        |from| from == client.addr(),
    )
    .unwrap();
    let mut a = Connection::offered(
        SentOffer::new(offer),
        Description::parse(&answer.encode(), true).unwrap(),
        Setup {
            identity: &left,
            entropy: [generation + 4; 32],
            budget: Default::default(),
            now,
        },
        |from| from == remote.addr(),
    )
    .unwrap();
    a.set_link_mtu(socket.link_mtu());
    b.set_link_mtu(socket.link_mtu());

    let block = vec![generation; 16 * 1024];
    let mut open = false;
    let mut received = Vec::new();
    let mut echoed = Vec::new();
    let mut datagram = Vec::with_capacity(1500);
    let mut buffer = [0; 1500];
    while echoed.len() < block.len() {
        for endpoint in [&a, &b] {
            assert!(
                !matches!(endpoint.state(), State::Closed(_)),
                "{:?}",
                endpoint.state()
            );
        }
        if !open && a.state() == State::Open && b.state() == State::Open {
            a.admitted();
            b.admitted();
            assert!(a.write(block.clone().into()).is_none());
            open = true;
        }
        let mut sent = false;
        for reverse in [false, true] {
            let (sender, receiver, from, to) = if reverse {
                (&mut b, &mut a, remote, client)
            } else {
                (&mut a, &mut b, client, remote)
            };
            let Some(addr) = sender
                .check(&mut datagram, now)
                .or_else(|| sender.transmit(&mut datagram, now))
            else {
                continue;
            };
            assert_eq!(addr, to);
            let n = if reverse {
                let relay = proxy.relay_outbound().unwrap();
                assert!(relay.ip().is_loopback());
                peer.send_to(&datagram, relay).await.unwrap();
                let (n, source) = socket.recv_from(&mut buffer).await.unwrap();
                assert_eq!(source, target);
                n
            } else {
                socket.send_to(&datagram, target).await.unwrap();
                let (n, source) = peer.recv_from(&mut buffer).await.unwrap();
                assert_eq!(Some(source), proxy.relay_outbound());
                n
            };
            assert_eq!(&buffer[..n], datagram.as_slice());
            receiver.receive(&mut buffer[..n], from, now);
            sent = true;
        }
        while let Some(bytes) = b.read() {
            received.extend_from_slice(&bytes);
            assert!(b.write(bytes).is_none());
        }
        while let Some(bytes) = a.read() {
            echoed.extend_from_slice(&bytes);
        }
        if !sent {
            now = [a.deadline(), b.deadline()]
                .into_iter()
                .flatten()
                .min()
                .unwrap();
            a.timeout(now);
            b.timeout(now);
        }
    }
    assert_eq!(received, block);
    assert_eq!(echoed, block);
}
