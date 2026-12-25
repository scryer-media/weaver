// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Each test that puts a size in force runs in a process of its own, as the
// runner gives every test.
use super::*;
use crate::pipe::NntpDirection;

const ASKED: u32 = 64 * 1024;

fn asked(bytes: u32) -> NonZeroU32 {
    NonZeroU32::new(bytes).unwrap()
}

#[test]
fn only_a_torrent_peers_socket_asks_and_none_does_at_zero() {
    let endpoint = |carrying| Purpose::ProxyEndpoint { proxy: 3, carrying };
    let peers = [Purpose::Torrent, endpoint(Some(SocketClass::Torrent))];
    let others = [
        Purpose::Nntp {
            server: 1,
            leg: 0,
            probing: false,
            direction: NntpDirection::Upload,
        },
        Purpose::NntpProbe { server: 1, leg: 0 },
        endpoint(None),
        endpoint(Some(SocketClass::Nntp)),
        endpoint(Some(SocketClass::Reserve)),
        endpoint(Some(SocketClass::I2pRouterLink)),
        endpoint(Some(SocketClass::TorrentSession)),
        Purpose::I2pRouterLink,
        Purpose::Feed { feed: 1 },
        Purpose::Outbound,
        Purpose::TorrentHttp,
        Purpose::TorrentWebSeed,
        Purpose::Probe,
        Purpose::Dns,
        Purpose::Datagram,
    ];
    for purpose in &peers {
        assert_eq!(send_bytes(purpose), None, "{purpose:?}");
    }
    assert!(set_torrent_send_bytes(ASKED));
    assert!(!set_torrent_send_bytes(ASKED));
    for purpose in &peers {
        assert_eq!(send_bytes(purpose), Some(asked(ASKED)), "{purpose:?}");
    }
    for purpose in &others {
        assert_eq!(send_bytes(purpose), None, "{purpose:?}");
    }
    assert!(set_torrent_send_bytes(0));
    for purpose in &peers {
        assert_eq!(send_bytes(purpose), None, "{purpose:?}");
    }
}

async fn listener() -> tokio::net::TcpListener {
    tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap()
}

#[test]
fn a_size_the_host_held_back_reads_as_capped() {
    let doubled = if cfg!(any(target_os = "linux", target_os = "android")) {
        2
    } else {
        1
    };
    let held = |bytes: usize| SendBuffer::read(asked(ASKED), bytes * doubled);
    let granted = |granted| SendBuffer::Granted {
        asked: asked(ASKED),
        granted,
    };
    assert_eq!(held(65_536), granted(65_536));
    assert_eq!(held(80_000), granted(80_000));
    assert_eq!(
        held(65_535),
        SendBuffer::Capped {
            asked: asked(ASKED),
            granted: 65_535
        }
    );
}

// The connections a listener accepts have the size it was given; one given
// none is left as the host made it.
#[tokio::test]
async fn a_listener_and_what_it_accepts_hold_what_it_says_it_got() {
    let listener = listener().await;
    let made = SockRef::from(&listener).send_buffer_size().unwrap();
    assert_eq!(size_listener(&listener, None), None);
    assert_eq!(
        SockRef::from(&listener).send_buffer_size().unwrap(),
        made,
        "a listener asked for nothing"
    );

    let granted = SendBuffer::Granted {
        asked: asked(ASKED),
        granted: ASKED,
    };
    assert_eq!(size_listener(&listener, Some(asked(ASKED))), Some(granted));
    #[cfg(target_os = "linux")]
    {
        let dialed = crate::test_support::loopback::connect(listener.local_addr().unwrap());
        let (accepted, _dialed) = tokio::try_join!(listener.accept(), dialed).unwrap();
        let held = SockRef::from(&accepted.0).send_buffer_size().unwrap();
        assert_eq!(SendBuffer::read(asked(ASKED), held), granted);
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_request_past_the_hosts_limit_reads_as_capped_at_it() {
    let limit: u32 = std::fs::read_to_string("/proc/sys/net/core/wmem_max")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let over = asked(limit + 1);
    assert_eq!(
        size_listener(&listener().await, Some(over)),
        Some(SendBuffer::Capped {
            asked: over,
            granted: limit
        })
    );
}

#[test]
fn the_totals_count_each_result_and_keep_the_range_granted() {
    let sends = PeerSends::default();
    sends.opened(None);
    assert_eq!(sends.totals(), PeerSendTotals::default());
    for (ask, granted) in [(4_000, 4_000), (9_000, 5_000), (3_000, 3_000)] {
        let buffer = if granted < ask {
            SendBuffer::Capped {
                asked: asked(ask),
                granted,
            }
        } else {
            SendBuffer::Granted {
                asked: asked(ask),
                granted,
            }
        };
        sends.opened(Some(buffer));
    }
    sends.opened(Some(SendBuffer::Failed { asked: asked(7) }));
    assert_eq!(
        sends.totals(),
        PeerSendTotals {
            granted: 2,
            capped: 1,
            failed: 1,
            asked: Some(asked(7)),
            smallest: Some(3_000),
            largest: Some(5_000),
            time: None,
        }
    );
}

// A peer that reads nothing fills the socket: the write that finds it full
// reads the kernel's account, and so does the socket's end.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_full_socket_and_a_closed_one_are_read() {
    use std::{future::poll_fn, pin::Pin, task::Poll};

    let listener = listener().await;
    let address = listener.local_addr().unwrap();
    let open = async || {
        let dialed = crate::test_support::loopback::connect(address);
        let (accepted, dialed) = tokio::try_join!(listener.accept(), dialed).unwrap();
        (accepted.0, dialed.into_split())
    };

    let sends = Arc::new(PeerSends::default());
    let (_peer, (_read, write)) = open().await;
    let mut write = sends.watch(write);
    assert_eq!(sends.totals().time, None);
    poll_fn(|cx| {
        while Pin::new(&mut write)
            .poll_write(cx, &[0; 4096])
            .map(Result::unwrap)
            .is_ready()
        {}
        Poll::Ready(())
    })
    .await;
    assert!(sends.totals().time.is_some());

    let sends = Arc::new(PeerSends::default());
    let (_peer, (_read, write)) = open().await;
    drop(sends.watch(write));
    assert!(sends.totals().time.is_some());
}
