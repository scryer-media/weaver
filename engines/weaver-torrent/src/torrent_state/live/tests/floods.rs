// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A peer that asks for answers and reads none is read from only until they
//! hold the backlog limit, and again once it reads them. So is one that
//! takes our requests back over and over, for new ones to be sent.

use super::*;
use crate::peer_connection::PeerConnection;
use crate::test_support::{Flood, frames_of};

fn connection_of<'a>(h: &Harness, handler: &'a PeerHandler) -> PeerConnection<&'a PeerHandler> {
    PeerConnection::new(
        handler.addr,
        h.shared.info_hashes,
        h.shared.peer_id,
        handler,
        Some(h.shared.options.peer_opts),
        h.shared.spawner.clone(),
        h.shared.connector.clone(),
    )
}

const ASKER: &str = "203.0.113.1:6881";

// A peer that says Interested over and over is told each time that it is
// unchoked: the peer that reads none of it stops being read, and one that
// reads gets an Unchoke for each.
#[tokio::test]
async fn a_peer_interested_over_and_over_waits_for_its_unchokes_to_be_read() {
    const ASKS: usize = 200_000;
    let h = Harness::new("flood_interested").await;
    tokio::time::pause();
    let (peer, rx) = h.new_peer(ASKER);
    let (checked, _slot, theirs) = h.incoming(ASKER);
    let connection = connection_of(&h, &peer);
    let mut flood = Flood::new(
        connection.manage_peer_resumed(rx, checked, None),
        peer.tx.answers(),
        theirs,
        frames_of(&Message::Interested, ASKS),
    );
    // The first Interested brings the allowed-fast pieces too.
    let one = 5 + 9 * PIECES as usize;
    flood.until_shut(one).await;
    let unchoke = frames_of(&Message::Unchoke, 1);
    flood
        .read_replies(ASKS, &unchoke[4..], std::future::pending())
        .await;
}

// A peer that asks again and again to be introduced to another has both
// messages of each introduction counted against it, never against the peer it
// names; it stops being read, and is read again once the messages went out.
#[tokio::test]
async fn a_peer_asking_over_and_over_to_be_introduced_waits_for_its_answers_to_be_read() {
    const ASKS: usize = 20_000;
    const TARGET: &str = "203.0.113.2:6881";
    // An introduction's two messages as they are counted.
    const ONE: usize = 2 * 30;
    let h = Harness::new("flood_holepunch").await;
    tokio::time::pause();
    let (target, mut target_rx) = h.peer(TARGET);
    let offer = || {
        let mut hs = ExtendedHandshake::new();
        hs.m.ut_holepunch = Some(MY_EXTENDED_UT_HOLEPUNCH);
        hs
    };
    (&target).on_extended_handshake(&offer()).unwrap();
    while target_rx.try_recv().is_ok() {}
    let target_held = target.tx.answers().held();

    let (peer, rx) = h.new_peer(ASKER);
    let (checked, _slot, theirs) = h.incoming(ASKER);
    let connection = connection_of(&h, &peer);
    let mut asks = frames_of(&Message::Extended(ExtendedMessage::Handshake(offer())), 1);
    asks.extend(frames_of(
        &Message::Extended(ExtendedMessage::UtHolepunch(UtHolepunch::Rendezvous(sock(
            TARGET,
        )))),
        ASKS,
    ));
    let mut flood = Flood::new(
        connection.manage_peer_resumed(rx, checked, None),
        peer.tx.answers(),
        theirs,
        asks,
    );
    flood.until_shut(ONE).await;
    assert_eq!(target.tx.answers().held(), target_held);

    // The peer reads, and the one it named is written to.
    let introduced = std::cell::Cell::new(0);
    let connect = frames_of(
        &Message::Extended(ExtendedMessage::UtHolepunch(UtHolepunch::Connect(sock(
            TARGET,
        )))),
        1,
    );
    flood
        .read_replies(ASKS, &connect[4..], async {
            while let Some(sent) = target_rx.recv().await {
                match sent {
                    WriterRequest::Answer(Answer::Introduction { addr, .. }) => {
                        assert_eq!(addr, sock(ASKER));
                        introduced.set(introduced.get() + 1);
                    }
                    other => panic!("the peer named was sent {other:?}"),
                }
            }
            panic!("the peer named lost its queue")
        })
        .await;
    assert_eq!(introduced.get(), ASKS);
}

// What an introduction takes of the asker's backlog is given back when the
// peer it was queued for goes, its queue unread.
#[tokio::test]
async fn an_introduction_left_in_a_closed_queue_counts_no_more() {
    let (asker, _asker_rx) = PeerTx::channel();
    let (target, target_rx) = PeerTx::channel();
    assert!(target.answer(asker.introduction(sock(ASKER))));
    assert_eq!((asker.answers().held(), target.answers().held()), (30, 0));
    drop(target_rx);
    assert_eq!(asker.answers().held(), 0);
    // Nor does one that finds the queue closed.
    assert!(!target.answer(asker.introduction(sock(ASKER))));
    assert_eq!(asker.answers().held(), 0);
}

// A request as it goes on the wire.
const REQUEST: usize = 17;

/// Every piece of the torrent's two, as the peer's bitfield.
const HAS_BOTH: [u8; 6] = [0, 0, 0, 2, 5, 0xc0];

/// The peer's connection with its requester, as its task runs them.
async fn requesting(
    handler: &PeerHandler,
    connection: PeerConnection<&PeerHandler>,
    rx: PeerRx,
    checked: CheckedIncomingConnection,
) -> crate::Result<()> {
    tokio::select! {
        biased;
        ended = connection.manage_peer_resumed(rx, checked, None) => ended.map(drop),
        ended = handler.task_peer_chunk_requester() => ended,
    }
}

/// The blocks asked of `peer` and awaited.
fn asked_of(h: &Harness, peer: &PeerHandler) -> Vec<(u32, u32)> {
    h.peers
        .with_live(peer.addr, |live| {
            live.inflight_requests()
                .map(|request| (request.piece_index.get(), request.offset))
                .collect()
        })
        .unwrap()
}

async fn until(holds: impl Fn() -> bool) {
    while !holds() {
        tokio::task::yield_now().await;
    }
}

// Each Choke of a plain peer takes back every request, and each Unchoke has
// us send as many anew: the peer that reads none of them is read no further
// once those taken back and waiting to be written hold the limit, and is read
// again as it reads them.
#[tokio::test]
async fn a_peer_choking_over_and_over_waits_for_its_requests_to_be_read() {
    use tokio::io::AsyncWriteExt;
    const ROUNDS: usize = 12_000;
    const WINDOW: usize = CHUNKS_PER_PIECE as usize;
    let h = Harness::new("flood_choke").await;
    tokio::time::pause();
    let (peer, rx) = h.new_peer(ASKER);
    let (mut checked, _slot, theirs) = h.incoming(ASKER);
    // The extension protocol alone, not the fast extension.
    checked.handshake.reserved = 1 << 20;
    let rounds = std::cell::Cell::new(0);
    let mut flood = Flood::asking(
        requesting(&peer, connection_of(&h, &peer), rx, checked),
        peer.tx.answers(),
        theirs,
        async |mut writing| {
            writing.write_all(&HAS_BOTH).await?;
            let choke = frames_of(&Message::Choke, 1);
            let unchoke = frames_of(&Message::Unchoke, 1);
            for round in 1..=ROUNDS {
                writing.write_all(&unchoke).await?;
                until(|| h.inflight_count(&peer) == WINDOW).await;
                writing.write_all(&choke).await?;
                until(|| h.inflight_count(&peer) == 0).await;
                rounds.set(round);
            }
            Ok(())
        },
    );
    flood.until_shut(WINDOW * REQUEST).await;
    assert!(rounds.get() < ROUNDS);
    assert!(!peer.speaks_fast());

    flood.read_until(|| rounds.get() == ROUNDS).await;
}

// A Reject of a fast peer takes back every request for its piece, and has us
// ask for the other piece; an Unchoke lets us ask for both again. The peer
// that reads none of the requests is read no further once those taken back
// and waiting to be written hold the limit, and is read again as it reads
// them.
#[tokio::test]
async fn a_peer_rejecting_over_and_over_waits_for_its_requests_to_be_read() {
    use tokio::io::AsyncWriteExt;
    const ROUNDS: usize = 6_000;
    const WINDOW: usize = CHUNKS_PER_PIECE as usize;
    let h = Harness::new("flood_reject").await;
    tokio::time::pause();
    let (peer, rx) = h.new_peer(ASKER);
    let (checked, _slot, theirs) = h.incoming(ASKER);
    let rounds = std::cell::Cell::new(0);
    let mut flood = Flood::asking(
        requesting(&peer, connection_of(&h, &peer), rx, checked),
        peer.tx.answers(),
        theirs,
        async |mut writing| {
            writing.write_all(&HAS_BOTH).await?;
            let unchoke = frames_of(&Message::Unchoke, 1);
            for round in 1..=ROUNDS {
                writing.write_all(&unchoke).await?;
                until(|| h.inflight_count(&peer) == WINDOW).await;
                let first = asked_of(&h, &peer)[0].0;
                let other = 1 - first;
                // Always the first block of the piece: its other requests,
                // taken back with it, are never answered.
                writing
                    .write_all(&frames_of(&Message::Reject(request(first, 0)), 1))
                    .await?;
                until(|| {
                    let asked = asked_of(&h, &peer);
                    asked.len() == WINDOW && asked.iter().all(|(piece, _)| *piece == other)
                })
                .await;
                writing
                    .write_all(&frames_of(&Message::Reject(request(other, 0)), 1))
                    .await?;
                until(|| h.inflight_count(&peer) == 0).await;
                rounds.set(round);
            }
            Ok(())
        },
    );
    flood.until_shut(WINDOW * REQUEST).await;
    assert!(rounds.get() < ROUNDS);
    assert!(peer.speaks_fast());

    flood.read_until(|| rounds.get() == ROUNDS).await;
}
