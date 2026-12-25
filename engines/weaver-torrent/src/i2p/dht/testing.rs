// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A far node, as tests outside the node drive it over the fake leg.

use super::codec::{self, Answer, Ask, Body, Query, Tid};
use super::id::testing::node_with_id;
use super::id::{CompactNode, ID_LEN, QueryPort};
use super::wire::Carry;
use crate::i2p::fake::{FakeDht, SentDht};

/// The far node `n`, its query port 7000 + 10 n.
pub(crate) fn remote(n: u8) -> CompactNode {
    let mut id = [n; ID_LEN];
    id[0] = 0x80 | n;
    node_with_id(id, 7000 + 10 * u16::from(n), n)
}

/// The query `sent` carries.
pub(crate) fn query(sent: &SentDht) -> Query<'_> {
    match codec::decode(&sent.payload).unwrap().body {
        Body::Query { query, .. } => query,
        other => panic!("not a query: {other:?}"),
    }
}

/// `from` answers the query `sent` with `answer`, raw from its query port.
pub(crate) fn answer(far: &FakeDht, from: &CompactNode, sent: &SentDht, answer: &Answer<'_>) {
    let tid = codec::decode(&sent.payload).unwrap().tid.to_vec();
    let reply = codec::response(&tid, &from.id, answer);
    far.deliver(from.hash, from.port.get(), Carry::Raw, &reply);
}

/// `from` pings the node at `ours` and is answered: it is then in the
/// node's table.
pub(crate) async fn enter(far: &mut FakeDht, from: &CompactNode, ours: QueryPort) {
    let ping = codec::query(&Tid([1; 8]), &from.id, &Ask::Ping);
    far.deliver(from.hash, from.port.get(), Carry::Repliable, &ping);
    let pong = far.next().await;
    assert_eq!((pong.to, pong.protocol()), (from.hash, 18));
    assert_eq!(pong.from_port, ours.get());
}

/// The next get_peers or announce_peer to `from`, the explores and pings
/// between answered as a node answers them.
pub(crate) async fn next_ask(far: &mut FakeDht, from: &CompactNode) -> SentDht {
    loop {
        let sent = far.next().await;
        let reply = match query(&sent) {
            Query::Ping => Answer::Pong,
            Query::FindNode { .. } => Answer::Nodes {
                token: None,
                nodes: &[],
            },
            Query::GetPeers { .. } | Query::AnnouncePeer { .. } => {
                assert_eq!(sent.to, from.hash);
                return sent;
            }
        };
        answer(far, from, &sent, &reply);
    }
}
