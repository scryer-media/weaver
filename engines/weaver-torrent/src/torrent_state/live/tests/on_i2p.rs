// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::tracker::Tracker;

fn tracker(url: &str) -> Vec<Tracker> {
    vec![Tracker::operator(url.parse().unwrap())]
}

// A running public torrent given a tracker on I2P is on I2P from then on,
// as one added with it: its row of the networks table is the I2P one, its
// peers at IP addresses leave (a connected one once its connection,
// asked to close, closes; a candidate at once, and none is taken after),
// it speaks no ut_pex and speaks I2P peer exchange. The mark stays after
// the tracker on I2P is gone (libtorrent 2.0.15 `m_i2p`,
// src/torrent.cpp:314-315; src/torrent.cpp:11469-11475 refuses peers at IP
// addresses for a torrent on I2P).
#[tokio::test]
async fn a_tracker_on_i2p_puts_a_running_torrent_on_i2p_for_good() {
    let h = Harness::new("tracker_puts_on_i2p").await;
    let handle = h.handle();
    assert!(!handle.is_i2p());
    let (connected, mut rx) = h.peer("127.0.0.1:6881");
    h.add_peer(sock("203.0.113.1:6881"), PeerSourceFlag::Tracker);
    assert!(h.knows("203.0.113.1:6881"));
    assert!(h.pex.load(Ordering::Relaxed));
    assert!(h.i2p_pex.get().is_none());

    handle.add_trackers(vec![tracker("http://tracker.i2p/announce")]);
    assert!(handle.is_i2p());
    assert_eq!(handle.networks(), crate::session::Networks::of(false, true));
    assert!(!h.knows("203.0.113.1:6881"));
    assert!(
        std::iter::from_fn(|| rx.try_recv().ok())
            .any(|r| matches!(r, WriterRequest::Disconnect(Ok(()))))
    );
    assert!(h.knows("127.0.0.1:6881"));
    connected.on_peer_died(None).unwrap();
    assert!(!h.knows("127.0.0.1:6881"));
    assert!(!h.pex.load(Ordering::Relaxed));
    // Its I2P PEX message is built from now, as in a run begun on I2P.
    h.i2p_pex
        .get()
        .unwrap()
        .ticks
        .subscribe()
        .wait_for(|(ticks, _)| *ticks > 0)
        .await
        .unwrap();

    h.add_peer(sock("203.0.113.2:6881"), PeerSourceFlag::Tracker);
    assert!(!h.knows("203.0.113.2:6881"));

    handle.replace_trackers(vec![tracker("http://tracker.test/announce")]);
    assert!(handle.is_i2p());
    assert_eq!(handle.networks(), crate::session::Networks::of(false, true));
}

// A private torrent a tracker puts on I2P stays private: its row is the
// private I2P one, which speaks no peer exchange of either kind.
#[tokio::test]
async fn a_private_torrent_put_on_i2p_stays_private() {
    let out = TempDir::with_prefix("private_put_on_i2p").unwrap();
    let session = Session::new_with_opts(out.path().into(), isolated_session_opts(false))
        .await
        .unwrap();
    let mut torrent = TestTorrent::new(
        "private_put_on_i2p",
        (PIECES * PIECE_LENGTH) as usize,
        PIECE_LENGTH,
    )
    .await
    .unwrap();
    torrent.torrent = crate::tests::e2e_tracker_announces::made_private(&torrent.torrent)
        .unwrap()
        .into();
    let add = AddTorrentOptions {
        storage_factory: Some(MemoryStorageFactory::default().clone_box()),
        ..Default::default()
    };
    let have = BF::from_boxed_slice(vec![0x00].into());
    let h = Harness::adding(session, out, torrent, crate::Checkpoint::pieces(have), add).await;
    let handle = h.handle();
    handle.add_trackers(vec![tracker("http://tracker.i2p/announce")]);
    assert!(handle.is_i2p());
    assert!(handle.is_private());
    assert_eq!(handle.networks(), crate::session::Networks::of(true, true));
    assert!(!h.pex.load(Ordering::Relaxed));
    assert!(h.i2p_pex.get().is_none());
}
