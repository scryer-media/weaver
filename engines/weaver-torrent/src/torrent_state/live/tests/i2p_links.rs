// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A second link to an I2P peer that has one: refused in the direction of
//! the one held, and in the other replacing it, but for an incoming link
//! that meets our dial still being set up, settled by the two destinations
//! ([`peers::second_i2p_link`]).

use futures::FutureExt;

use super::i2p_pex::{hash, on_i2p};
use super::*;
use crate::i2p::fake::{FakeEndpoint, FakeI2p};
use crate::network::DestHash;
use crate::peer_protocol::Handshake;

impl Harness {
    /// A link the I2P peer at `from` opened, as the listener hands it
    /// over, with its slot; and the peer's end of it.
    fn i2p_incoming(
        &self,
        from: DestHash,
    ) -> (
        CheckedIncomingConnection,
        crate::connection_slots::ConnectionSlot,
        tokio::io::DuplexStream,
    ) {
        let (mut checked, slot, theirs) =
            self.incoming_as("192.0.2.1:6881", Id20::new([from.as_bytes()[8]; 20]));
        checked.kind = ConnectionKind::I2p;
        checked.peer = self.i2p_handle(from).unwrap();
        (checked, slot, theirs)
    }

    /// The number of the connection the peer at `handle` holds.
    fn connection_at(&self, handle: PeerHandle) -> peer::ConnectionNo {
        self.peers
            .with_peer(handle, peer::Peer::connection)
            .unwrap()
    }

    /// The link the peer at `handle` holds: one we made or are making, or
    /// one it made.
    fn held_at(&self, handle: PeerHandle) -> Option<crate::session_stats::incoming::Held> {
        self.peers.with_peer(handle, peer::Peer::held).flatten()
    }

    /// The peer behind `peer` says it has every piece.
    fn has_every(&self, peer: &PeerHandler) {
        peer.first_message_received.store(true, Ordering::Relaxed);
        let mut every_piece = peer::empty_bitfield(self.lengths.total_pieces());
        every_piece[..self.lengths.total_pieces() as usize].fill(true);
        peer.on_bitfield(every_piece.as_raw_slice()).unwrap();
    }

    /// Our dial to `to`, run as the torrent runs it, its place held.
    fn spawn_dial(
        &self,
        to: DestHash,
    ) -> (
        PeerHandle,
        peer::ConnectionNo,
        tokio::task::JoinHandle<crate::Result<()>>,
    ) {
        let (handle, rx, tx, connection) = self.i2p_dial(to);
        let held = self.hold(handle, &tx);
        let task = tokio::spawn(
            self.live
                .clone()
                .task_manage_outgoing_peer(handle, connection, rx, tx, held),
        );
        (handle, connection, task)
    }
}

/// Whether the link whose writer queue `rx` reads was asked to close.
fn asked_to_close(rx: &mut PeerRx) -> bool {
    std::iter::from_fn(|| rx.try_recv().ok())
        .any(|r| matches!(r, WriterRequest::Disconnect(Ok(()))))
}

/// The hash of the destination the fake network gives endpoint `seed`.
fn destination(seed: u8) -> DestHash {
    FakeEndpoint::local_at(seed, 1).hash()
}

// A second link in the direction of the one the peer holds is refused, and
// the one held stays: two the peer made, or two we made. A peer at an
// address refuses a second link whichever way it came.
#[tokio::test]
async fn a_second_link_in_the_direction_of_the_one_held_is_refused() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_links_same_way", &net.endpoint(1), false, false).await;
    let peer = destination(2);
    let (checked, slot, _first) = h.i2p_incoming(peer);
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::Added));
    let handle = h.i2p_handle(peer).unwrap();
    let first = h.connection_at(handle);
    let (checked, slot, _second) = h.i2p_incoming(peer);
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::AlreadyActive(_)));
    assert_eq!(h.connection_at(handle), first);
    assert_eq!(h.connection_count(), 1);

    let (dialled, mut dialled_rx) = h.i2p_dialled(destination(3));
    let (tx, _rx) = unbounded_channel();
    assert!(h.peers.add_handed_outgoing(dialled.addr, tx).is_err());
    assert_eq!(h.connection_at(dialled.addr), dialled.connection);
    assert!(!asked_to_close(&mut dialled_rx));
}

// The torrent's peer list names a peer on I2P by its destination, as its
// `.b32.i2p` name (libtorrent `peer_info::i2p_destination`): it has no
// address and port, and is listed all the same.
#[tokio::test]
async fn a_peer_on_i2p_is_listed_by_its_destination() {
    use crate::torrent_state::live::peer::info::PeerAddress;

    let net = FakeI2p::default();
    let h = on_i2p("i2p_links_listed", &net.endpoint(1), false, false).await;
    let peer = destination(2);
    let (checked, slot, _link) = h.i2p_incoming(peer);
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::Added));

    let [info] = h.live.peer_infos().try_into().unwrap();
    assert_eq!(info.addr, PeerAddress::I2p(peer));
    assert_eq!(info.addr.socket(), None);
    assert_eq!(info.connection, ConnectionKind::I2p);
    assert!(!info.outgoing);
    assert_eq!(
        PeerAddress::I2p(DestHash::new([0; 32])).to_string(),
        format!("{}.b32.i2p", "a".repeat(52))
    );
    assert_eq!(info.addr.i2p_host(), Some(info.addr.to_string()));
}

// A peer at an address keeps the link it holds, whichever way a second one
// came.
#[tokio::test]
async fn a_peer_at_an_address_refuses_a_second_link_either_way() {
    let h = Harness::new("ip_second_link").await;
    let (checked, slot, _tcp) = h.incoming("192.0.2.9:6881");
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::Added));
    let handle = PeerHandle::from(sock("192.0.2.9:6881"));
    let first = h.connection_at(handle);
    let (checked, slot, _tcp_again) = h.incoming("192.0.2.9:6881");
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::AlreadyActive(_)));
    let (tx, _rx) = unbounded_channel();
    assert!(h.peers.add_handed_outgoing(handle, tx).is_err());
    assert_eq!(h.connection_at(handle), first);
}

// A live link we made, once it has settled, is replaced by the peer's
// incoming one, whichever destination is the smaller: ours is closed, its
// place passes to the new link, and the torrent's count of connections and
// permits stays at one. While it settles, the side whose destination is the
// smaller keeps it and refuses the incoming one.
#[tokio::test]
async fn an_incoming_link_replaces_a_live_one_we_made_once_it_settled() {
    for (ours, settled, replaced) in [
        (1, true, true),
        (3, true, true),
        (1, false, false),
        (3, false, true),
    ] {
        let net = FakeI2p::default();
        let h = on_i2p("i2p_links_live_ours", &net.endpoint(ours), false, false).await;
        tokio::time::pause();
        let (old, mut old_rx) = h.i2p_dialled(destination(2));
        let _old = h.hold(old.addr, &old.tx);
        assert_eq!(h.connections().0, 1);
        let settles = peers::i2p_dial_settles();
        tokio::time::advance(if settled { settles } else { settles / 2 }).await;

        let (checked, slot, _theirs) = h.i2p_incoming(destination(2));
        let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
        let said = format!("ours {ours} settled {settled}");
        assert_eq!(
            matches!(added, AddIncomingPeerResult::Added),
            replaced,
            "{said}"
        );
        assert_eq!(asked_to_close(&mut old_rx), replaced, "{said}");
        assert_eq!(
            h.connection_at(old.addr) != old.connection,
            replaced,
            "{said}"
        );
        assert_eq!(
            h.held_at(old.addr),
            Some(if replaced {
                crate::session_stats::incoming::Held::Theirs
            } else {
                crate::session_stats::incoming::Held::Ours
            }),
            "{said}"
        );
        assert_eq!(h.connection_count(), 1, "{said}");
        assert_eq!(h.connections().0, 1, "one permit, the kept link's: {said}");
        tokio::time::resume();
    }
}

// A link we were handed for a peer that holds a live link it made replaces
// that one; a second handed link is refused.
#[tokio::test]
async fn a_handed_link_of_ours_replaces_a_live_incoming_one() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_links_handed", &net.endpoint(1), false, false).await;
    let (old, mut old_rx) = h.i2p_peer(destination(2), true);
    let (tx, _rx) = unbounded_channel();
    let attached = h.peers.add_handed_outgoing(old.addr, tx).unwrap();
    h.live
        .replaced(old.addr, attached.replaced.unwrap(), &attached.counters);
    assert!(asked_to_close(&mut old_rx));
    assert_eq!(h.connection_at(old.addr), attached.connection);
    assert_eq!(
        h.held_at(old.addr),
        Some(crate::session_stats::incoming::Held::Dialling)
    );
    let (tx, _rx) = unbounded_channel();
    assert!(h.peers.add_handed_outgoing(old.addr, tx).is_err());
}

// The replaced link's pieces go back to the queue and are fetched over the
// new link; its upload slot is given back once; and what the replaced link
// says or does once replaced, its close included, changes nothing of the
// new link's.
#[tokio::test]
async fn the_replaced_links_pieces_and_slot_pass_and_its_late_close_changes_nothing() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_links_handover", &net.endpoint(3), false, false).await;
    let choker = &h._session.choker;
    let (old, mut old_rx) = h.i2p_dialled(destination(2));
    h.has_every(&old);
    (&old)
        .on_received_message(Message::Interested)
        .await
        .unwrap();
    assert_eq!(choker.held(), 1);
    h.take(&old, 0);
    assert!(!h.queued_pieces().contains(&0));

    let (tx, _new_rx) = unbounded_channel();
    let attached = h
        .peers
        .attach_incoming(
            old.addr,
            Id20::new([2; 20]),
            tx.clone(),
            ConnectionKind::I2p,
            6881,
            Some(destination(3)),
        )
        .unwrap();
    h.live
        .replaced(old.addr, attached.replaced.unwrap(), &attached.counters);
    assert!(asked_to_close(&mut old_rx));
    assert_eq!(choker.held(), 0);
    assert!(h.queued_pieces().contains(&0));

    let new = h.handler_of(old.addr, tx, true);
    h.has_every(&new);
    h.take(&new, 0);
    (&new)
        .on_received_message(Message::Interested)
        .await
        .unwrap();
    assert_eq!(choker.held(), 1);

    // The old link, late: it is told nothing, takes nothing, and its close
    // leaves the new link whole.
    (&old)
        .on_received_message(Message::NotInterested)
        .await
        .unwrap();
    assert_eq!(choker.held(), 1);
    assert!(old.acquire_next_piece().unwrap().piece().is_none());
    old.on_peer_died(None).unwrap();
    assert_eq!(h.connection_at(new.addr), new.connection);
    assert!(h.peers.with_live(new.addr, |_| ()).is_some());
    assert!(!h.queued_pieces().contains(&0));
    assert_eq!(choker.held(), 1);
}

// An incoming link that meets our dial still being set up, our destination
// the larger, replaces the dial, which ends before it opens a stream, so
// it writes no handshake.
#[tokio::test]
async fn an_incoming_link_replaces_our_dial_when_our_hash_is_larger() {
    let net = FakeI2p::default();
    let (ours, theirs) = (net.endpoint(3), net.endpoint(2));
    let h = on_i2p("i2p_links_larger", &ours, false, false).await;
    ours.hold_connects();
    let (handle, dial, task) = h.spawn_dial(theirs.hash().unwrap());
    ours.connects_held(1).await;

    let (checked, slot, _theirs) = h.i2p_incoming(theirs.hash().unwrap());
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::Added));
    task.await.unwrap().unwrap();
    // The dial ended while its connect was still held: no stream reached
    // the peer.
    assert!(theirs.accept().now_or_never().is_none());
    assert_ne!(h.connection_at(handle), dial);
    assert_eq!(
        h.held_at(handle),
        Some(crate::session_stats::incoming::Held::Theirs)
    );
    assert_eq!(h.connection_count(), 1);
    assert_eq!(h.connections().0, 1);
    ours.release_connects();
}

// With no destination of our own, an incoming link replaces our dial still
// being set up.
#[tokio::test]
async fn with_no_destination_of_ours_an_incoming_link_replaces_our_dial() {
    let net = FakeI2p::default();
    let (ours, theirs) = (net.endpoint(1), net.endpoint(2));
    let h = on_i2p("i2p_links_no_destination", &ours, false, false).await;
    ours.hold_connects();
    let (handle, dial, task) = h.spawn_dial(theirs.hash().unwrap());
    ours.connects_held(1).await;
    ours.close();
    h.live.shared.connector.i2p().unwrap().no_local().await;

    let (checked, slot, _theirs) = h.i2p_incoming(theirs.hash().unwrap());
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::Added));
    task.await.unwrap().unwrap();
    assert_ne!(h.connection_at(handle), dial);
    assert_eq!(h.connection_count(), 1);
    ours.release_connects();
}

// An incoming link that meets our dial still being set up, our destination
// the smaller, is refused: the dial stays, and goes live once the peer
// answers it.
#[tokio::test]
async fn our_dial_stays_and_goes_live_when_our_hash_is_smaller() {
    let net = FakeI2p::default();
    let (ours, theirs) = (net.endpoint(1), net.endpoint(2));
    let h = on_i2p("i2p_links_smaller", &ours, false, false).await;
    ours.hold_connects();
    let (handle, dial, task) = h.spawn_dial(theirs.hash().unwrap());
    ours.connects_held(1).await;

    let (checked, slot, _theirs) = h.i2p_incoming(theirs.hash().unwrap());
    let added = h.live.add_incoming_peer(checked, slot, None).unwrap();
    assert!(matches!(added, AddIncomingPeerResult::AlreadyActive(_)));
    assert_eq!(h.connection_at(handle), dial);
    assert_eq!(
        h.held_at(handle),
        Some(crate::session_stats::incoming::Held::Dialling)
    );
    assert_eq!(h.connection_count(), 1);

    ours.release_connects();
    let ((mut read, mut write), _) = theirs.accept().await.unwrap();
    let mut greeting = [0; 68];
    tokio::io::AsyncReadExt::read_exact(&mut read, &mut greeting)
        .await
        .unwrap();
    let mut answer = [0; 68];
    let len =
        Handshake::new(h.shared.info_hash, Id20::new([2; 20])).serialize_unchecked_len(&mut answer);
    tokio::io::AsyncWriteExt::write_all(&mut write, &answer[..len])
        .await
        .unwrap();
    loop {
        let went_live = h.peers.live_changed.notified();
        tokio::pin!(went_live);
        went_live.as_mut().enable();
        if h.held_at(handle) == Some(crate::session_stats::incoming::Held::Ours) {
            break;
        }
        went_live.await;
    }
    assert_eq!(h.connection_at(handle), dial);
    task.abort();
}

// The one rule, by case.
#[test]
fn a_second_i2p_link_settles_by_direction_then_by_the_two_hashes() {
    use crate::session_stats::incoming::Held;
    use peers::{I2pEnds, SecondLink, second_i2p_link};
    let ends = |ours, theirs| {
        Some(I2pEnds {
            ours: DestHash::new([ours; 32]),
            theirs: DestHash::new([theirs; 32]),
        })
    };
    let (smaller, larger) = (ends(1, 2), ends(2, 1));
    for ends in [smaller, larger, None] {
        for settling in [false, true] {
            assert_eq!(
                second_i2p_link(Held::Theirs, settling, false, ends),
                SecondLink::Refused
            );
            assert_eq!(
                second_i2p_link(Held::Ours, settling, true, ends),
                SecondLink::Refused
            );
            assert_eq!(
                second_i2p_link(Held::Theirs, settling, true, ends),
                SecondLink::Replaces
            );
        }
        assert_eq!(
            second_i2p_link(Held::Dialling, true, true, ends),
            SecondLink::Refused
        );
        assert_eq!(
            second_i2p_link(Held::Ours, false, false, ends),
            SecondLink::Replaces
        );
    }
    for held in [Held::Dialling, Held::Ours] {
        assert_eq!(
            second_i2p_link(held, true, false, smaller),
            SecondLink::Refused
        );
        assert_eq!(
            second_i2p_link(held, true, false, larger),
            SecondLink::Replaces
        );
        assert_eq!(
            second_i2p_link(held, true, false, None),
            SecondLink::Replaces
        );
        // Unsigned, byte by byte from the first.
        assert_eq!(
            second_i2p_link(held, true, false, ends(0x7f, 0x80)),
            SecondLink::Refused
        );
    }
}

// What an I2P peer reads in the extension handshake of a link we made, in
// a session that listens on TCP: no port or address of the host, and no
// `ipv4` or `ipv6`. libtorrent v2.1.2 `bt_peer_connection::write_extensions`
// names no `yourip` on an I2P socket but can send `p`; Weaver sends neither.
#[tokio::test]
async fn an_i2p_peer_reads_no_host_port_or_address_in_our_extension_handshake() {
    let net = FakeI2p::default();
    let out = TempDir::with_prefix("i2p_handshake_ports").unwrap();
    let mut opts = SessionOptions {
        socket_factory: Arc::new(super::i2p_pex::OnI2p(net.endpoint(1))),
        ..isolated_session_opts(true)
    };
    opts.listen.as_mut().unwrap().announce_port = Some(6881);
    let session = Session::new_with_opts(out.path().into(), opts)
        .await
        .unwrap();
    let h = Harness::added_to(
        session,
        out,
        "i2p_handshake_ports",
        4,
        &[0x00],
        AddTorrentOptions {
            storage_factory: Some(MemoryStorageFactory::default().clone_box()),
            trackers: Some(vec!["http://tracker.i2p/announce".to_owned()]),
            ..Default::default()
        },
    )
    .await;
    let sent = |peer: &PeerHandler| {
        let mut hs = ExtendedHandshake::new();
        peer.update_my_extended_handshake(&mut hs).unwrap();
        let mut out = vec![0; 1024];
        let len = ExtendedMessage::Handshake(hs)
            .serialize(&mut out, &Default::default)
            .unwrap();
        out.truncate(len);
        out
    };
    let names = |bytes: &[u8], key: &[u8]| bytes.windows(key.len()).any(|w| w == key);

    let (i2p, _rx) = h.i2p_dialled(hash(2));
    assert!(!i2p.incoming);
    let to_i2p = sent(&i2p);
    for key in [&b"1:p"[..], b"6:yourip", b"4:ipv4", b"4:ipv6"] {
        assert!(!names(&to_i2p, key), "{}", String::from_utf8_lossy(&to_i2p));
    }

    let session = h.shared.session.upgrade().unwrap();
    assert!(session.external_port_of(false, false).is_some());
}
