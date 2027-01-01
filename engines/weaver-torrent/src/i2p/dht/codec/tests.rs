// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Byte vectors are written out as each reference's encoder writes them:
//! i2psnark builds every message as a `TreeMap` and bencodes it with keys
//! sorted (KRPC.java:721-795 queries, 804-845 replies, 878-904 `sendQuery`
//! adding `y`, `t`, `a.id`, 928-951 `sendResponse` adding `y`, `t`,
//! `r.id`); i2pd writes keys in the order it lists them
//! (`CreateDictionary`, Torrents.cpp:194-205; `SendQueryMsg`
//! TorrentsDHT.cpp:882-898, `SendResponseMsg` 900-909, the queries and
//! replies 912-1043).

use std::sync::Arc;

use super::*;
use crate::i2p::dht::id::QueryPort;
use crate::tracker::tracker_comms_udp::Random;

const ID: [u8; 20] = *b"ID-of-the-sender-20b";
const T: [u8; 8] = *b"tid-8byt";
const HASH: [u8; 20] = *b"info-hash-of-twenty!";
const TOKEN: [u8; 8] = *b"token-8b";

fn cat(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

/// A node whose id binds its destination and port, as `generateNID` makes
/// one (NodeInfo.java:150-156).
fn node(seed: u8, port: u16) -> CompactNode {
    let hash = DestHash::new([seed; 32]);
    let port = QueryPort::new(port).unwrap();
    let random: Random = Arc::new(move |bytes: &mut [u8]| {
        bytes.fill(seed ^ 0x5a);
        Ok(())
    });
    CompactNode {
        id: NodeId::generate(&hash, port, &random).unwrap(),
        hash,
        port,
    }
}

fn compact(node: &CompactNode) -> Vec<u8> {
    let mut out = Vec::new();
    node.write(&mut out);
    out
}

fn query_of(buf: &[u8]) -> (NodeId, Query<'_>) {
    match decode(buf).unwrap().body {
        Body::Query { from, query } => (from, query),
        other => panic!("not a query: {other:?}"),
    }
}

fn response_of(buf: &[u8]) -> Response<'_> {
    match decode(buf).unwrap().body {
        Body::Response(response) => response,
        other => panic!("not a response: {other:?}"),
    }
}

#[test]
fn ping_is_written_and_read_as_both_write_it() {
    // i2psnark sendPing (KRPC.java:721-729); i2pd SendPingQuery
    // (TorrentsDHT.cpp:911-917): the same bytes.
    let wire = cat(&[b"d1:ad2:id20:", &ID, b"e1:q4:ping1:t8:", &T, b"1:y1:qe"]);
    assert_eq!(query(&Tid(T), &NodeId::new(ID), &Ask::Ping), wire);
    let message = decode(&wire).unwrap();
    assert_eq!(message.tid, &T);
    let (from, query) = query_of(&wire);
    assert_eq!(from, NodeId::new(ID));
    assert_eq!(query, Query::Ping);
}

#[test]
fn find_node_is_written_and_read_as_both_write_it() {
    // KRPC.java:738-747; TorrentsDHT.cpp:995-1003.
    let target = *b"target-node-id-20byt";
    let wire = cat(&[
        b"d1:ad2:id20:",
        &ID,
        b"6:target20:",
        &target,
        b"e1:q9:find_node1:t8:",
        &T,
        b"1:y1:qe",
    ]);
    assert_eq!(
        query(
            &Tid(T),
            &NodeId::new(ID),
            &Ask::FindNode { target: &target }
        ),
        wire
    );
    assert_eq!(query_of(&wire).1, Query::FindNode { target });
}

#[test]
fn get_peers_is_written_as_i2psnark_writes_it_and_read_from_both() {
    // i2psnark with noseed (KRPC.java:756-771).
    let info_hash = Id20::new(HASH);
    let snark = cat(&[
        b"d1:ad2:id20:",
        &ID,
        b"9:info_hash20:",
        &HASH,
        b"6:noseedi1ee1:q9:get_peers1:t8:",
        &T,
        b"1:y1:qe",
    ]);
    let ask = Ask::GetPeers {
        info_hash: &info_hash,
        noseed: true,
    };
    assert_eq!(query(&Tid(T), &NodeId::new(ID), &ask), snark);
    assert_eq!(
        query_of(&snark).1,
        Query::GetPeers {
            info_hash,
            noseed: true
        }
    );
    // i2pd never names noseed (TorrentsDHT.cpp:927-936).
    let i2pd = cat(&[
        b"d1:ad2:id20:",
        &ID,
        b"9:info_hash20:",
        &HASH,
        b"e1:q9:get_peers1:t8:",
        &T,
        b"1:y1:qe",
    ]);
    let ask = Ask::GetPeers {
        info_hash: &info_hash,
        noseed: false,
    };
    assert_eq!(query(&Tid(T), &NodeId::new(ID), &ask), i2pd);
    assert_eq!(
        query_of(&i2pd).1,
        Query::GetPeers {
            info_hash,
            noseed: false
        }
    );
}

#[test]
fn announce_is_written_as_i2psnark_writes_it_and_read_from_both() {
    // i2psnark: port 6881, seed (KRPC.java:780-795).
    let info_hash = Id20::new(HASH);
    let snark = cat(&[
        b"d1:ad2:id20:",
        &ID,
        b"9:info_hash20:",
        &HASH,
        b"4:porti6881e4:seedi1e5:token8:",
        &TOKEN,
        b"e1:q13:announce_peer1:t8:",
        &T,
        b"1:y1:qe",
    ]);
    let ask = Ask::AnnouncePeer {
        info_hash: &info_hash,
        token: &TOKEN,
        seed: true,
    };
    assert_eq!(query(&Tid(T), &NodeId::new(ID), &ask), snark);
    assert_eq!(
        query_of(&snark).1,
        Query::AnnouncePeer {
            info_hash,
            token: &TOKEN,
            seed: true
        }
    );
    // i2pd: no port, no seed (TorrentsDHT.cpp:1032-1043).
    let i2pd = cat(&[
        b"d1:ad2:id20:",
        &ID,
        b"9:info_hash20:",
        &HASH,
        b"5:token8:",
        &TOKEN,
        b"e1:q13:announce_peer1:t8:",
        &T,
        b"1:y1:qe",
    ]);
    assert_eq!(
        query_of(&i2pd).1,
        Query::AnnouncePeer {
            info_hash,
            token: &TOKEN,
            seed: false
        }
    );
}

#[test]
fn pong_is_written_and_read_as_both_write_it() {
    // i2psnark sendPong (KRPC.java:804-811); i2pd SendPingResponse and the
    // announce reply (TorrentsDHT.cpp:919-925,698-701).
    let wire = cat(&[b"d1:rd2:id20:", &ID, b"e1:t8:", &T, b"1:y1:re"]);
    assert_eq!(response(&T, &NodeId::new(ID), &Answer::Pong), wire);
    let reply = response_of(&wire);
    assert_eq!(reply.from, NodeId::new(ID));
    assert_eq!(reply.token, None);
    assert_eq!(reply.nodes().count(), 0);
    assert!(reply.values.is_empty());
}

#[test]
fn nodes_reply_is_read_sorted_or_in_i2pds_order() {
    let a = node(1, 6891);
    let b = node(2, 40000);
    let nodes = cat(&[&compact(&a), &compact(&b)]);
    // i2psnark sendNodes, token after nodes (KRPC.java:823-833).
    let snark = cat(&[
        b"d1:rd2:id20:",
        &ID,
        b"5:nodes108:",
        &nodes,
        b"5:token8:",
        &TOKEN,
        b"e1:t8:",
        &T,
        b"1:y1:re",
    ]);
    let answer = Answer::Nodes {
        token: Some(&TOKEN),
        nodes: &[a, b],
    };
    assert_eq!(response(&T, &NodeId::new(ID), &answer), snark);
    // i2pd's get_peers reply puts the token first (TorrentsDHT.cpp:984-993).
    let i2pd = cat(&[
        b"d1:rd2:id20:",
        &ID,
        b"5:token8:",
        &TOKEN,
        b"5:nodes108:",
        &nodes,
        b"e1:t8:",
        &T,
        b"1:y1:re",
    ]);
    for wire in [&snark, &i2pd] {
        let reply = response_of(wire);
        assert_eq!(reply.token, Some(&TOKEN[..]));
        assert_eq!(reply.nodes().collect::<Vec<_>>(), vec![Ok(a), Ok(b)]);
    }
    // A find_node reply carries no token (KRPC.java:814-816;
    // TorrentsDHT.cpp:1022-1030).
    let find = cat(&[
        b"d1:rd2:id20:",
        &ID,
        b"5:nodes54:",
        &compact(&a),
        b"e1:t8:",
        &T,
        b"1:y1:re",
    ]);
    let answer = Answer::Nodes {
        token: None,
        nodes: &[a],
    };
    assert_eq!(response(&T, &NodeId::new(ID), &answer), find);
    assert_eq!(response_of(&find).token, None);
}

#[test]
fn peers_reply_is_written_and_read_as_both_write_it() {
    // i2psnark sendPeers (KRPC.java:836-845); i2pd SendGetPeersResponse
    // (TorrentsDHT.cpp:972-982, GetBEncodedPeers 297-303): the same order.
    let p1 = [7; 32];
    let p2 = [9; 32];
    let wire = cat(&[
        b"d1:rd2:id20:",
        &ID,
        b"5:token8:",
        &TOKEN,
        b"6:valuesl32:",
        &p1,
        b"32:",
        &p2,
        b"ee1:t8:",
        &T,
        b"1:y1:re",
    ]);
    let values = [DestHash::new(p1), DestHash::new(p2)];
    let answer = Answer::Peers {
        token: &TOKEN,
        values: &values,
    };
    assert_eq!(response(&T, &NodeId::new(ID), &answer), wire);
    assert_eq!(response_of(&wire).values, values);
}

#[test]
fn error_reply_is_read_without_its_text() {
    let wire = b"d1:eli201e23:A Generic Error Ocurrede1:t2:aa1:y1:ee";
    let message = decode(wire).unwrap();
    assert_eq!(message.tid, b"aa");
    assert!(matches!(message.body, Body::Error));
}

#[test]
fn values_past_72_and_of_other_lengths_are_not_taken() {
    let mut list = Vec::new();
    list.extend_from_slice(b"3:abc");
    for n in 0..80u8 {
        list.extend_from_slice(b"32:");
        list.extend_from_slice(&[n; 32]);
    }
    let wire = cat(&[
        b"d1:rd2:id20:",
        &ID,
        b"6:valuesl",
        &list,
        b"ee1:t1:x1:y1:re",
    ]);
    let values = response_of(&wire).values;
    assert_eq!(values.len(), VALUES_READ);
    assert_eq!(values[0], DestHash::new([0; 32]));
    assert_eq!(values[71], DestHash::new([71; 32]));
}

#[test]
fn nodes_past_24_and_a_partial_entry_are_not_read() {
    let mut nodes = Vec::new();
    for n in 0..30u8 {
        nodes.extend_from_slice(&compact(&node(n, 7000 + u16::from(n))));
    }
    nodes.extend_from_slice(&[0; 10]);
    let mut wire = cat(&[b"d1:rd2:id20:", &ID, b"5:nodes"]);
    wire.extend_from_slice(nodes.len().to_string().as_bytes());
    wire.push(b':');
    wire.extend_from_slice(&nodes);
    wire.extend_from_slice(b"e1:t1:x1:y1:re");
    let read: Vec<_> = response_of(&wire).nodes().collect();
    assert_eq!(read.len(), NODES_READ);
    assert!(read.iter().all(Result::is_ok));
}

#[test]
fn a_node_whose_id_does_not_bind_it_is_refused() {
    let good = node(3, 6891);
    let mut wrong_port = good;
    wrong_port.port = QueryPort::new(6892).unwrap();
    let mut flipped = compact(&good);
    flipped[0] ^= 1;
    let mut port_zero = compact(&good);
    port_zero[52..].copy_from_slice(&[0, 0]);
    let mut port_max = compact(&good);
    port_max[52..].copy_from_slice(&[0xff, 0xff]);
    let entry = |bytes: &[u8]| CompactNode::parse(bytes.try_into().unwrap());
    assert_eq!(entry(&compact(&good)), Ok(good));
    assert_eq!(entry(&compact(&wrong_port)), Err(NodeFault::Unbound));
    assert_eq!(entry(&flipped), Err(NodeFault::Unbound));
    assert_eq!(entry(&port_zero), Err(NodeFault::Port));
    assert_eq!(entry(&port_max), Err(NodeFault::Port));
}

#[test]
fn ids_are_made_as_generate_nid_makes_them() {
    // generateNID (NodeInfo.java:150-156) and i2pd's constructor
    // (TorrentsDHT.cpp:369-372): hash[0..6], [4] ^= port >> 8,
    // [5] ^= port & 0xff, the rest random.
    let mut hash = [0; 32];
    for (i, byte) in hash.iter_mut().enumerate() {
        *byte = u8::try_from(i).unwrap();
    }
    let hash = DestHash::new(hash);
    let port = QueryPort::new(0x1b0b).unwrap();
    let random: Random = Arc::new(|bytes: &mut [u8]| {
        bytes.fill(0xee);
        Ok(())
    });
    let id = NodeId::generate(&hash, port, &random).unwrap();
    let mut expected = [0xee; 20];
    expected[..6].copy_from_slice(&[0x00, 0x01, 0x02, 0x03, 0x04 ^ 0x1b, 0x05 ^ 0x0b]);
    assert_eq!(id.as_bytes(), &expected);
    assert!(id.binds(&hash, port));
    assert!(!id.binds(&hash, QueryPort::new(0x1b0c).unwrap()));
    assert!(!id.binds(&DestHash::new([0; 32]), port));

    let failing: Random = Arc::new(|_: &mut [u8]| Err(getrandom::Error::UNEXPECTED));
    assert!(NodeId::generate(&hash, port, &failing).is_err());
}

#[test]
fn query_ports_leave_room_for_the_reply_port() {
    assert_eq!(QueryPort::new(0), None);
    assert_eq!(QueryPort::new(u16::MAX), None);
    assert_eq!(QueryPort::new(1).unwrap().reply(), 2);
    assert_eq!(QueryPort::new(65534).unwrap().reply(), 65535);
}

#[test]
fn identities_are_not_written() {
    let node = node(0xab, 6891);
    let shown = format!("{node:?} {:?}", node.id);
    assert!(!shown.to_lowercase().contains("abab"), "{shown}");
    assert!(shown.contains("NodeId(..)"), "{shown}");
    assert!(shown.contains("DestHash(..)"), "{shown}");
}

#[test]
fn messages_out_of_bounds_are_refused() {
    assert_eq!(
        decode(&vec![b'd'; MAX_MESSAGE + 1]).unwrap_err(),
        Fault::TooLarge
    );
    assert_eq!(
        decode(b"d1:xllllleeeeee1:t1:x1:y1:qe").unwrap_err(),
        Fault::TooDeep
    );
    let mut many = b"d1:xl".to_vec();
    for _ in 0..MAX_ITEMS {
        many.extend_from_slice(b"0:");
    }
    many.extend_from_slice(b"ee");
    assert_eq!(decode(&many).unwrap_err(), Fault::TooManyItems);

    let ping = cat(&[b"d1:ad2:id20:", &ID, b"e1:q4:ping1:t8:", &T, b"1:y1:qe"]);
    let mut trailing = ping.clone();
    trailing.push(b'x');
    assert_eq!(decode(&trailing).unwrap_err(), Fault::Malformed);
    assert_eq!(
        decode(&ping[..ping.len() - 1]).unwrap_err(),
        Fault::Malformed
    );
    assert_eq!(decode(b"d01:t1:xe").unwrap_err(), Fault::Malformed);
    assert_eq!(decode(b"d1:xi-0ee").unwrap_err(), Fault::Malformed);
    assert_eq!(decode(b"d1:t1:xe").unwrap_err(), Fault::Missing(Field::Y));
    assert_eq!(decode(b"d1:y1:qe").unwrap_err(), Fault::Missing(Field::T));
}

#[test]
fn messages_with_bad_fields_are_refused() {
    let tid17 = [b'x'; 17];
    let cases: Vec<(Vec<u8>, Fault)> = vec![
        (
            cat(&[b"d1:ad2:id20:", &ID, b"e1:q4:ping1:t0:1:y1:qe"]),
            Fault::Invalid(Field::T),
        ),
        (
            cat(&[
                b"d1:ad2:id20:",
                &ID,
                b"e1:q4:ping1:t17:",
                &tid17,
                b"1:y1:qe",
            ]),
            Fault::Invalid(Field::T),
        ),
        (
            b"d1:ad2:id3:abce1:q4:ping1:t1:x1:y1:qe".to_vec(),
            Fault::Invalid(Field::Id),
        ),
        (
            b"d1:ade1:q4:ping1:t1:x1:y1:qe".to_vec(),
            Fault::Missing(Field::Id),
        ),
        (
            cat(&[b"d1:ad2:id20:", &ID, b"e1:q4:vote1:t1:x1:y1:qe"]),
            Fault::UnknownMethod,
        ),
        (
            cat(&[b"d1:ad2:id20:", &ID, b"e1:q4:ping1:t1:x1:y1:ze"]),
            Fault::UnknownKind,
        ),
        (
            cat(&[b"d1:ad2:id20:", &ID, b"e1:q9:get_peers1:t1:x1:y1:qe"]),
            Fault::Missing(Field::InfoHash),
        ),
        (
            cat(&[b"d1:ad2:id20:", &ID, b"e1:q9:find_node1:t1:x1:y1:qe"]),
            Fault::Missing(Field::Target),
        ),
        (
            cat(&[
                b"d1:ad2:id20:",
                &ID,
                b"9:info_hash20:",
                &HASH,
                b"e1:q13:announce_peer1:t1:x1:y1:qe",
            ]),
            Fault::Missing(Field::Token),
        ),
        (
            cat(&[
                b"d1:rd2:id20:",
                &ID,
                b"5:token65:",
                &[0; 65],
                b"e1:t1:x1:y1:re",
            ]),
            Fault::Invalid(Field::Token),
        ),
        (
            cat(&[b"d1:rd2:id20:", &ID, b"6:valuesli1eee1:t1:x1:y1:re"]),
            Fault::Invalid(Field::Values),
        ),
        (
            cat(&[b"d1:ad2:id20:", &ID, b"e1:q4:ping1:ti1e1:y1:qe"]),
            Fault::Invalid(Field::T),
        ),
        (
            b"d1:q4:ping1:t1:x1:y1:qe".to_vec(),
            Fault::Missing(Field::A),
        ),
        (b"d1:t1:x1:y1:re".to_vec(), Fault::Missing(Field::R)),
    ];
    for (wire, fault) in cases {
        assert_eq!(
            decode(&wire).unwrap_err(),
            fault,
            "{}",
            String::from_utf8_lossy(&wire)
        );
    }
}

#[test]
fn unknown_keys_are_skipped() {
    let wire = cat(&[
        b"d1:ad2:id20:",
        &ID,
        b"1:vd1:xli1e1:yee",
        b"e1:q4:ping1:t1:x1:v4:LT011:y1:qe",
    ]);
    assert_eq!(query_of(&wire).1, Query::Ping);
}
