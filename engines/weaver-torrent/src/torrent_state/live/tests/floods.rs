// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A peer that asks for answers and reads none is read from only until they
//! hold the backlog limit, and again once it reads them.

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
