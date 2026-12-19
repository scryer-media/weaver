// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn enabled() -> PeerStates {
    make_peer_states().on_networks(crate::session::Networks::PUBLIC.with_rtc(true))
}

fn channel(peers: &PeerStates, addr: SocketAddr, ours: bool) -> Result<PeerRx, IncomingRefused> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    peers.attach_rtc(PeerHandle::Rtc(addr.into()), Id20::new([1; 20]), tx, ours)?;
    Ok(rx)
}

#[test]
fn rtc_is_a_tracker_peer_but_never_a_dial_target_resume_entry_or_pex_peer() {
    let addr = peer_addr(1);
    let handle = PeerHandle::Rtc(addr.into());
    for ours in [false, true] {
        let peers = enabled();
        let _rx = channel(&peers, addr, ours).unwrap();
        assert_eq!(
            peers.with_peer(handle, Peer::connected_out),
            Some(Some(ours))
        );
        assert!(
            peers
                .with_peer(handle, Peer::sources)
                .unwrap()
                .contains(PeerSourceFlag::Tracker)
        );
        assert!(
            peers
                .listens_at(handle, SocketAddr::new(addr.ip(), 9999))
                .is_none()
        );
        assert!(peers.pex_listed_now().is_empty());
        assert!(peers.resume_peers().peers.is_empty());
        let at = Instant::now();
        peers.close(handle, at, false);
        assert!(peers.connect_next(at + MIN_RECONNECT_TIME).is_none());
        assert!(peers.closed_list(at).resume_peers().peers.is_empty());
    }
}

#[test]
fn rtc_respects_ip_and_endpoint_bans_and_the_i2p_mark() {
    let addr = peer_addr(1);
    for multiple in [true, false] {
        let peers =
            enabled().allowing_multiple_connections_per_ip(Arc::new(AtomicBool::new(multiple)));
        let mut rx = channel(&peers, addr, true).unwrap();
        peers.ban_entry(PeerHandle::Rtc(addr.into()));
        assert!(
            std::iter::from_fn(|| rx.try_recv().ok())
                .any(|m| matches!(m, WriterRequest::Disconnect(_)))
        );
        assert_eq!(
            channel(&peers, addr, false).err(),
            Some(IncomingRefused::Banned)
        );
        assert_eq!(
            connected_to_us(&peers, addr).err(),
            Some(IncomingRefused::Banned)
        );
        assert_eq!(
            peers.is_banned(SocketAddr::new(addr.ip(), 65000)),
            !multiple
        );
    }
    let peers = enabled();
    let mut rx = channel(&peers, addr, false).unwrap();
    peers.move_to(crate::session::Networks::I2P);
    assert!(
        std::iter::from_fn(|| rx.try_recv().ok())
            .any(|m| matches!(m, WriterRequest::Disconnect(_)))
    );
    assert!(channel(&peers, peer_addr(2), true).is_err());
    assert!(channel(&make_peer_states(), addr, false).is_err());
}

#[test]
fn rtc_and_tcp_share_bans_and_host_limits_for_mapped_ipv4() {
    let addr = peer_addr(1);
    let SocketAddr::V4(v4) = addr else {
        unreachable!()
    };
    let mapped = SocketAddr::new(v4.ip().to_ipv6_mapped().into(), addr.port());
    let peers = enabled();
    let _rtc = channel(&peers, mapped, false).unwrap();
    assert!(matches!(
        connected_to_us(&peers, addr),
        Err(IncomingRefused::AlreadyActive(_))
    ));
    peers.ban_entry(PeerHandle::Rtc(mapped.into()));
    assert!(peers.is_banned(addr));
    assert_eq!(
        channel(&peers, addr, true).err(),
        Some(IncomingRefused::Banned)
    );
}

#[test]
fn rtc_never_breaks_address_ties_by_port() {
    let addr = peer_addr(1);
    for other in [addr, SocketAddr::new(addr.ip(), 65000)] {
        let peers = enabled();
        let _rx = channel(&peers, addr, true).unwrap();
        assert!(matches!(
            connected_to_us(&peers, other),
            Err(IncomingRefused::AlreadyActive(_))
        ));
        let peers = enabled();
        let _rx = connected_to_us(&peers, other).unwrap();
        assert!(matches!(
            channel(&peers, addr, false),
            Err(IncomingRefused::AlreadyActive(_))
        ));
    }
}

// Admission excludes mixed I2P swarms. Exercise the peer-id index on every
// pair anyway, including both directions of a channel offer.
#[test]
fn rtc_and_every_other_transport_keep_the_link_made_by_the_greater_id() {
    let handle = |kind, n| {
        let addr = peer_addr(n);
        match kind {
            ConnectionKind::Tcp | ConnectionKind::Utp => PeerHandle::from(addr),
            ConnectionKind::Rtc => PeerHandle::Rtc(addr.into()),
            ConnectionKind::I2p => PeerHandle::I2p(crate::peer_handle::BookKey::new(
                u32::try_from(n).unwrap(),
                1,
            )),
        }
    };
    for &first in ConnectionKind::ALL {
        for &second in ConnectionKind::ALL {
            for ours in [Id20::new([0; 20]), Id20::new([2; 20])] {
                for outgoing in [true, false] {
                    let peers = make_peer_states();
                    let id = Id20::new([1; 20]);
                    let held = handle(first, 1);
                    let next = handle(second, 2);
                    assert_eq!(
                        peers.claim_peer_id(held, id, !outgoing, ours),
                        PeerIdClaim::Held
                    );
                    let result = if (ours > id) == outgoing {
                        PeerIdClaim::TakenFrom(held)
                    } else {
                        PeerIdClaim::Refused
                    };
                    assert_eq!(
                        peers.claim_peer_id(next, id, outgoing, ours),
                        result,
                        "{first:?} then {second:?}"
                    );
                }
            }
        }
    }
}

// A WebRTC peer came through a tracker: a private torrent's first tracker
// answer, which takes the peers no tracker named off its list, keeps it.
#[test]
fn rtc_peers_stay_when_a_tracker_answer_drops_the_untracked_ones() {
    let peers = PeerStates::founded_on(
        PeerList::default().taking_trackers_alone(false),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    )
    .on_networks(crate::session::Networks::PUBLIC.with_rtc(true));
    let (rtc, dht) = (peer_addr(1), peer_addr(2));
    let handle = PeerHandle::Rtc(rtc.into());
    let _rx = channel(&peers, rtc, true).unwrap();
    peers.add_peer(dht, PeerSourceFlag::Dht);
    assert!(peers.owes_untracked());
    peers.drop_untracked();
    assert_eq!(
        peers.with_peer(handle, Peer::connected_out),
        Some(Some(true))
    );
    assert_eq!(state_of(&peers, dht), None);
}
