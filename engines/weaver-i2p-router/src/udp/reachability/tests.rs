// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::sim::{SimEnv, Simulation};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

const GENERATION: Generation = Generation(7);
const NOW: u32 = 1_800_000_000;

struct Node {
    controller: Controller,
    session: Session,
    // The directory admission sequence this node's tests begin at. Every
    // helper here was admitted at 0.
    since: u64,
}

fn node(id: u8) -> Node {
    node_at(id, [192, 0, 2, id])
}

fn node_at(id: u8, ip: [u8; 4]) -> Node {
    let seed = [id; 32];
    let public = Ed25519KeyPair::from_seed_unchecked(&seed)
        .unwrap()
        .public_key()
        .as_ref()
        .try_into()
        .unwrap();
    let hash = RouterHash::new([id; 32]);
    let intro = [id + 10; 32];
    let remote = SocketAddr::new(IpAddr::from(ip), 12000 + u16::from(id));
    let peer = Peer {
        hash,
        public,
        intro,
        endpoint: Some(remote),
        admitted: Some(0),
    };
    let controller = Controller::new(
        &Budget::new(64).unwrap(),
        GENERATION,
        Family::V4,
        hash,
        &seed,
        &intro,
    )
    .unwrap();
    Node {
        controller,
        session: Session { peer, remote },
        since: 1,
    }
}

fn setup() -> (Simulation, SimEnv, Node, Node, Node) {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(NOW.into()));
    let env = sim.env(41);
    (sim, env, node(1), node(2), node(3))
}

fn control(actions: &[Action], to: RouterHash) -> Block<'static> {
    let Action::Control {
        to: recipient,
        block,
        ..
    } = actions[0]
    else {
        panic!("missing control")
    };
    assert_eq!(recipient, to);
    // Decode the wire image too, including forwarded signed data.
    let wire = packet::encode(&[block]).unwrap();
    assert!(packet::blocks(&wire).unwrap() == [block]);
    block
}

fn probe(actions: &[Action], to: SocketAddr) -> Vec<u8> {
    actions
        .iter()
        .find_map(|item| match item {
            Action::Probe { to: addr, packet } if *addr == to => Some(packet.clone()),
            _ => None,
        })
        .unwrap()
}

fn start(env: &mut SimEnv, a: &mut Node, b: &mut Node, c: &mut Node) -> (Block<'static>, Vec<u8>) {
    let (pa, pb, pc) = (a.session.peer, b.session.peer, c.session.peer);
    let one = a
        .controller
        .begin_test(env, GENERATION, b.session, a.session.remote, a.since)
        .unwrap();
    let two = b
        .controller
        .session(
            env,
            GENERATION,
            a.session,
            control(&one, pb.hash),
            Some(pc),
            None,
        )
        .unwrap();
    let three = c
        .controller
        .session(
            env,
            GENERATION,
            b.session,
            control(&two, pc.hash),
            Some(pa),
            None,
        )
        .unwrap();
    let five = probe(&three, a.session.remote);
    let four = b
        .controller
        .session(
            env,
            GENERATION,
            c.session,
            control(&three, pb.hash),
            None,
            None,
        )
        .unwrap();
    (control(&four, pa.hash), five)
}

#[test]
fn unsolicited_signed_test_works_in_either_order_and_no_replay_can_repeat_it() {
    for early in [true, false] {
        let (_, mut env, mut a, mut b, mut c) = setup();
        let (four, mut five) = start(&mut env, &mut a, &mut b, &mut c);
        let original = five.clone();
        if early {
            assert!(
                a.controller
                    .probe(&mut env, GENERATION, c.session.remote, &mut five)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(a.controller.status(), Status::Unknown);
        }
        let mut actions = a
            .controller
            .session(
                &mut env,
                GENERATION,
                b.session,
                four,
                Some(c.session.peer),
                None,
            )
            .unwrap();
        if !early {
            assert!(actions.is_empty());
            actions = a
                .controller
                .probe(&mut env, GENERATION, c.session.remote, &mut five)
                .unwrap();
        }
        assert_eq!(a.controller.status(), Status::Reachable);
        assert_eq!(a.controller.take_confirmed(), None);
        assert_eq!(
            a.controller
                .probe(
                    &mut env,
                    GENERATION,
                    c.session.remote,
                    &mut original.clone()
                )
                .err(),
            Some(Error::Unexpected)
        );
        let mut six = probe(&actions, c.session.remote);
        let reply = c
            .controller
            .probe(&mut env, GENERATION, a.session.remote, &mut six)
            .unwrap();
        let mut seven = probe(&reply, a.session.remote);
        assert!(
            a.controller
                .probe(&mut env, GENERATION, c.session.remote, &mut seven)
                .unwrap()
                .is_empty()
        );
        // Relay and helper share a network, so the test cannot move the
        // published endpoint however often it repeats.
        assert_eq!(a.controller.take_confirmed(), None);
        assert_eq!(a.controller.next_deadline(), None);
    }
}

/// Runs one whole test from A through relay B and helper C. A learns C
/// as `helper`.
fn run(env: &mut SimEnv, a: &mut Node, b: &mut Node, c: &mut Node, helper: Peer) {
    let (four, mut five) = start(env, a, b, c);
    assert!(
        a.controller
            .session(env, GENERATION, b.session, four, Some(helper), None)
            .unwrap()
            .is_empty()
    );
    let actions = a
        .controller
        .probe(env, GENERATION, c.session.remote, &mut five)
        .unwrap();
    let mut six = probe(&actions, c.session.remote);
    let reply = c
        .controller
        .probe(env, GENERATION, a.session.remote, &mut six)
        .unwrap();
    let mut seven = probe(&reply, a.session.remote);
    a.controller
        .probe(env, GENERATION, c.session.remote, &mut seven)
        .unwrap();
    assert_eq!(a.controller.status(), Status::Reachable);
}

#[test]
fn only_agreeing_tests_through_independent_relays_move_the_endpoint() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(NOW.into()));
    let mut env = sim.env(41);
    let mut a = node_at(1, [203, 0, 113, 1]);
    let mut c = node_at(3, [192, 0, 2, 3]);
    let mut near = node_at(5, [198, 51, 9, 5]);
    let mut b = node_at(2, [198, 51, 100, 2]);
    let mut neighbour = node_at(4, [198, 51, 7, 4]);
    let mut far = node_at(6, [100, 64, 0, 6]);
    let next = |env: &mut SimEnv, a: &mut Node, b: &mut Node, c: &mut Node, helper| {
        run(env, a, b, c, helper);
        // The helper punches toward one address at most every five seconds.
        sim.advance(Duration::from_secs(6));
        a.controller.take_confirmed()
    };
    let helper = c.session.peer;
    let unlisted = Peer {
        admitted: None,
        ..helper
    };
    // A helper that arrived with the test, or one in its relay's network,
    // never votes.
    assert_eq!(next(&mut env, &mut a, &mut b, &mut c, unlisted), None);
    assert_eq!(next(&mut env, &mut a, &mut far, &mut c, unlisted), None);
    let near_peer = near.session.peer;
    assert_eq!(next(&mut env, &mut a, &mut b, &mut near, near_peer), None);
    // So a valid first vote is still needed, and repeats through the same
    // relay or its network do not add a second.
    assert_eq!(next(&mut env, &mut a, &mut b, &mut c, helper), None);
    assert_eq!(next(&mut env, &mut a, &mut b, &mut c, helper), None);
    assert_eq!(next(&mut env, &mut a, &mut neighbour, &mut c, helper), None);
    assert_eq!(
        next(&mut env, &mut a, &mut far, &mut c, helper),
        Some(a.session.remote)
    );
    assert_eq!(a.controller.take_confirmed(), None);
}

#[test]
fn a_helper_admitted_after_the_test_began_never_votes() {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(NOW.into()));
    let mut env = sim.env(41);
    let mut a = node_at(1, [203, 0, 113, 1]);
    let mut b = node_at(2, [198, 51, 100, 2]);
    let mut far = node_at(6, [100, 64, 0, 6]);
    let mut c = node_at(3, [192, 0, 2, 3]);
    let late = Peer {
        admitted: Some(9),
        ..c.session.peer
    };
    let mut next = |a: &mut Node, b: &mut Node, helper| {
        run(&mut env, a, b, &mut c, helper);
        sim.advance(Duration::from_secs(6));
        a.controller.take_confirmed()
    };
    // The helper's record reached the directory by a store between
    // message 1 and message 4: admitted at the sequence the test began at.
    a.since = 9;
    assert_eq!(next(&mut a, &mut b, late), None);
    assert_eq!(next(&mut a, &mut far, late), None);
    // The same two tests with a helper known before them move the endpoint.
    let known = Peer {
        admitted: Some(8),
        ..late
    };
    assert_eq!(next(&mut a, &mut b, known), None);
    assert_eq!(next(&mut a, &mut far, known), Some(a.session.remote));
}

#[test]
fn only_an_accepted_test_vouches_for_the_record_it_names() {
    let (_, mut env, mut a, mut b, mut c) = setup();
    let (pa, pb, pc) = (a.session.peer, b.session.peer, c.session.peer);
    let one = a
        .controller
        .begin_test(&mut env, GENERATION, b.session, a.session.remote, a.since)
        .unwrap();
    let two = b
        .controller
        .session(
            &mut env,
            GENERATION,
            a.session,
            control(&one, pb.hash),
            Some(pc),
            None,
        )
        .unwrap();
    // The relay's chosen helper comes from its own links, not a record.
    assert_eq!(b.controller.take_vouched(), None);
    let two = control(&two, pc.hash);
    // A record under the initiator's hash with another key is refused with
    // a reply, and that reply vouches for no one.
    let forged = Peer {
        public: pb.public,
        ..pa
    };
    let refused = c
        .controller
        .session(&mut env, GENERATION, b.session, two, Some(forged), None)
        .unwrap();
    let Block::PeerTest(test) = control(&refused, pb.hash) else {
        panic!()
    };
    assert_eq!(
        (test.message, test.code),
        (
            PeerTestMessage::CharlieAnswer,
            PeerTestCode::CharlieSignature
        )
    );
    assert_eq!(c.controller.take_vouched(), None);
    let (_, mut env, mut a, mut b, mut c) = setup();
    let (four, _) = start(&mut env, &mut a, &mut b, &mut c);
    // The helper answered the test, so it vouches for the initiator.
    assert_eq!(c.controller.take_vouched(), Some(pa.hash));
    assert!(
        a.controller
            .session(&mut env, GENERATION, b.session, four, Some(pc), None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(a.controller.take_vouched(), Some(pc.hash));
    assert_eq!(a.controller.take_vouched(), None);
}

#[test]
fn missing_unsolicited_probe_distinguishes_filtered_and_remapped_ports() {
    for remapped in [false, true] {
        let (sim, mut env, mut a, mut b, mut c) = setup();
        let (four, _dropped) = start(&mut env, &mut a, &mut b, &mut c);
        assert!(
            a.controller
                .session(
                    &mut env,
                    GENERATION,
                    b.session,
                    four,
                    Some(c.session.peer),
                    None
                )
                .unwrap()
                .is_empty()
        );
        let due = a.controller.next_deadline().unwrap();
        assert!(a.controller.tick(&mut env, GENERATION).unwrap().is_empty());
        sim.advance(due - env.now());
        let actions = a.controller.tick(&mut env, GENERATION).unwrap();
        let mut six = probe(&actions, c.session.remote);
        let mut source = a.session.remote;
        if remapped {
            source.set_port(19000)
        }
        let reply = c
            .controller
            .probe(&mut env, GENERATION, source, &mut six)
            .unwrap();
        let mut seven = probe(&reply, source);
        a.controller
            .probe(&mut env, GENERATION, c.session.remote, &mut seven)
            .unwrap();
        assert_eq!(
            a.controller.status(),
            if remapped {
                Status::Symmetric
            } else {
                Status::Firewalled
            }
        );
    }
}

#[test]
fn public_intro_key_alone_does_not_authenticate_a_test() {
    let (_, mut env, mut a, mut b, mut c) = setup();
    let (four, mut five) = start(&mut env, &mut a, &mut b, &mut c);
    a.controller
        .session(
            &mut env,
            GENERATION,
            b.session,
            four,
            Some(c.session.peer),
            None,
        )
        .unwrap();
    let key = &a.session.peer.intro;
    let parsed = packet::open_probe(key, NETWORK, &mut five).unwrap();
    let Block::PeerTest(mut test) = parsed.blocks[1] else {
        panic!()
    };
    test.signature = Some([0; 64]);
    let mut forged = packet::seal_probe(
        key,
        NETWORK,
        2,
        81,
        0,
        &[Block::DateTime(NOW), Block::PeerTest(test)],
    )
    .unwrap();
    assert_eq!(
        a.controller
            .probe(&mut env, GENERATION, c.session.remote, &mut forged)
            .err(),
        Some(Error::Signature)
    );
    assert_eq!(a.controller.status(), Status::Unknown);
}

fn assign(env: &mut SimEnv, b: &mut Node, c: &mut Node) -> RelayTarget {
    assert_eq!(
        c.controller
            .session(env, GENERATION, b.session, Block::RelayTag(1), None, None)
            .err(),
        Some(Error::Unexpected)
    );
    let request = c
        .controller
        .request_tag(env, GENERATION, b.session)
        .unwrap();
    let issued = b
        .controller
        .session(
            env,
            GENERATION,
            c.session,
            control(&[request], b.session.peer.hash),
            None,
            None,
        )
        .unwrap();
    c.controller
        .session(
            env,
            GENERATION,
            b.session,
            control(&issued, c.session.peer.hash),
            None,
            None,
        )
        .unwrap();
    let via = c.controller.introducers(env.now()).next().unwrap();
    RelayTarget {
        via,
        peer: Peer {
            endpoint: None,
            ..c.session.peer
        },
        version: 4,
    }
}

#[test]
fn first_verified_relay_result_wins_and_grant_precedes_hole_punch() {
    for direct in [true, false] {
        let (_, mut env, mut a, mut b, mut c) = setup();
        let target = assign(&mut env, &mut b, &mut c);
        let req = a
            .controller
            .begin_relay(&mut env, GENERATION, b.session, target, a.session.remote)
            .unwrap();
        let intro = b
            .controller
            .session(
                &mut env,
                GENERATION,
                a.session,
                control(&req, b.session.peer.hash),
                None,
                None,
            )
            .unwrap();
        let reply = c
            .controller
            .session(
                &mut env,
                GENERATION,
                b.session,
                control(&intro, c.session.peer.hash),
                Some(a.session.peer),
                Some(c.session.remote),
            )
            .unwrap();
        let Action::Grant { from, token } = reply[0] else {
            panic!()
        };
        assert_eq!(c.controller.take_vouched(), Some(a.session.peer.hash));
        assert_eq!(from, a.session.remote);
        let mut punch = probe(&reply, a.session.remote);
        let forwarded = b
            .controller
            .session(
                &mut env,
                GENERATION,
                c.session,
                control(&reply[2..], b.session.peer.hash),
                None,
                None,
            )
            .unwrap();
        let echoed = control(&forwarded, a.session.peer.hash);
        let result = if direct {
            let actions = a
                .controller
                .probe(&mut env, GENERATION, c.session.remote, &mut punch)
                .unwrap();
            assert_eq!(
                a.controller
                    .session(&mut env, GENERATION, b.session, echoed, None, None)
                    .err(),
                Some(Error::Unexpected)
            );
            actions
        } else {
            let actions = a
                .controller
                .session(&mut env, GENERATION, b.session, echoed, None, None)
                .unwrap();
            assert_eq!(
                a.controller
                    .probe(&mut env, GENERATION, c.session.remote, &mut punch)
                    .err(),
                Some(Error::Unexpected)
            );
            actions
        };
        let Action::Connect {
            target,
            to,
            token: received,
        } = result[0]
        else {
            panic!()
        };
        assert_eq!(
            (target, to, received),
            (c.session.peer.hash, c.session.remote, token)
        );
    }
}

#[test]
fn enforce_tag_owner_request_origin_generation_and_expiry() {
    let (sim, mut env, mut a, mut b, mut c) = setup();
    let target = assign(&mut env, &mut b, &mut c);
    let req = a
        .controller
        .begin_relay(&mut env, GENERATION, b.session, target, a.session.remote)
        .unwrap();
    let block = control(&req, b.session.peer.hash);
    let spoofed = Session {
        remote: c.session.remote,
        ..a.session
    };
    assert_eq!(
        b.controller
            .session(&mut env, GENERATION, spoofed, block, None, None)
            .err(),
        Some(Error::Address)
    );
    assert_eq!(
        b.controller
            .session(&mut env, Generation(8), a.session, block, None, None)
            .err(),
        Some(Error::Route)
    );
    let intro = b
        .controller
        .session(&mut env, GENERATION, a.session, block, None, None)
        .unwrap();
    assert_eq!(
        b.controller
            .session(&mut env, GENERATION, a.session, block, None, None)
            .err(),
        Some(Error::Unexpected)
    );
    c.controller.disconnect(b.session.peer.hash);
    assert_eq!(
        c.controller
            .session(
                &mut env,
                GENERATION,
                b.session,
                control(&intro, c.session.peer.hash),
                Some(a.session.peer),
                Some(c.session.remote)
            )
            .err(),
        Some(Error::Unexpected)
    );
    sim.advance(TAG_LIFETIME);
    assert_eq!(
        a.controller
            .begin_relay(&mut env, GENERATION, b.session, target, a.session.remote)
            .err(),
        Some(Error::Expired)
    );
    assert_eq!(
        b.controller
            .session(&mut env, GENERATION, a.session, block, None, None)
            .err(),
        Some(Error::Expired)
    );
    b.controller.tick(&mut env, GENERATION).unwrap();
    assert_eq!(b.controller.next_deadline(), None);
}

#[test]
fn missing_initiator_is_refused_over_the_authenticated_sessions_without_punching() {
    let (_, mut env, mut a, mut b, mut c) = setup();
    let (pa, pb, pc) = (a.session.peer, b.session.peer, c.session.peer);
    let one = a
        .controller
        .begin_test(&mut env, GENERATION, b.session, a.session.remote, a.since)
        .unwrap();
    let two = b
        .controller
        .session(
            &mut env,
            GENERATION,
            a.session,
            control(&one, pb.hash),
            Some(pc),
            None,
        )
        .unwrap();
    let three = c
        .controller
        .session(
            &mut env,
            GENERATION,
            b.session,
            control(&two, pc.hash),
            None,
            None,
        )
        .unwrap();
    assert_eq!(three.len(), 1);
    let reject = control(&three, pb.hash);
    assert!(matches!(
        reject,
        Block::PeerTest(PeerTest {
            message: PeerTestMessage::CharlieAnswer,
            code: PeerTestCode::CharlieAliceUnknown,
            ..
        })
    ));
    let four = b
        .controller
        .session(&mut env, GENERATION, c.session, reject, None, None)
        .unwrap();
    let reject = control(&four, pa.hash);
    assert!(matches!(
        reject,
        Block::PeerTest(PeerTest {
            message: PeerTestMessage::Answer,
            code: PeerTestCode::CharlieAliceUnknown,
            ..
        })
    ));
    assert!(
        a.controller
            .session(&mut env, GENERATION, b.session, reject, None, None)
            .unwrap()
            .is_empty()
    );
    assert!(a.controller.pending.is_empty());
    assert!(c.controller.punches.is_empty());
}

#[test]
fn missing_relay_tag_returns_signed_refusal_instead_of_waiting_for_timeout() {
    let (_, mut env, mut a, mut b, mut c) = setup();
    let target = assign(&mut env, &mut b, &mut c);
    let request = a
        .controller
        .begin_relay(&mut env, GENERATION, b.session, target, a.session.remote)
        .unwrap();
    b.controller.disconnect(c.session.peer.hash);
    let response = b
        .controller
        .session(
            &mut env,
            GENERATION,
            a.session,
            control(&request, b.session.peer.hash),
            None,
            None,
        )
        .unwrap();
    let reject = control(&response, a.session.peer.hash);
    assert!(matches!(
        reject,
        Block::RelayResponse(RelayResponse {
            code: RelayCode::BobRelayTagNotFound,
            ..
        })
    ));
    assert!(
        a.controller
            .session(&mut env, GENERATION, b.session, reject, None, None)
            .unwrap()
            .is_empty()
    );
    assert!(a.controller.pending.is_empty());
}

#[test]
fn third_party_datagrams_are_capped_per_address_and_in_total() {
    let (sim, env, mut a, _, _) = setup();
    let at = env.now();
    let low = SocketAddr::from(([192, 0, 2, 99], 443));
    assert!(a.controller.endpoint(low).is_ok());
    assert_eq!(a.controller.punch(at, low), Err(Error::Address));
    for n in 1..=MAX_PUNCHES {
        let mut addr = SocketAddr::new(IpAddr::from([192, 0, 2, n as u8]), 12000);
        a.controller.punch(at, addr).unwrap();
        addr.set_port(12001);
        assert_eq!(a.controller.punch(at, addr), Err(Error::Full));
    }
    let next = SocketAddr::new(IpAddr::from([192, 0, 2, 99]), 12000);
    assert_eq!(a.controller.punch(at, next), Err(Error::Full));
    sim.advance(PUNCH_INTERVAL);
    a.controller.punch(env.now(), next).unwrap();
}

#[test]
fn hidden_record_binds_live_introducer_slots_and_family_specific_mtu() {
    use crate::{directory::Verified, tcp::record::I2P, udp::Limit};
    use base64::Engine;
    use bytes::Bytes;
    use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};

    let intro = I2P.encode([7; 32]);
    let via = I2P.encode([8; 32]);
    let other = I2P.encode([9; 32]);
    let static_key = I2P.encode([4; 32]);
    let address = LocalAddress {
        cost: 14,
        transport: b"SSU2",
        options: &[
            (b"caps", b"4"),
            (b"i", intro.as_bytes()),
            (b"iexp0", b"1800000060"),
            (b"iexp1", b"1800000000"),
            (b"ih0", via.as_bytes()),
            (b"ih1", other.as_bytes()),
            (b"itag0", b"11"),
            (b"itag1", b"12"),
            (b"mtu", b"1308"),
            (b"pq", b"3,4"),
            (b"s", static_key.as_bytes()),
            (b"v", b"2"),
        ],
    };
    let now = u64::from(NOW) * 1000;
    let local = LocalRouterInfo {
        encryption_key: &[2; 32],
        padding: &[3; 32],
        published_ms: now,
        addresses: &[address],
        options: &[(b"netId", b"77")],
    };
    let mut output = [0; crate::ROUTER_INFO_MAX];
    let wire = local.sign(&[1; 32], &mut output).unwrap();
    let verified = Verified::parse(Bytes::copy_from_slice(wire), now).unwrap();
    let v4 = Limit::route(Family::V4, 1472).unwrap();
    let v6 = Limit::route(Family::V6, 1452).unwrap();
    let items = RelayTarget::advertised(&verified, v4, NOW).unwrap();
    assert_eq!(items.len(), 1);
    let valid = items[0];
    assert_eq!(valid.via.router, RouterHash::new([8; 32]));
    assert_eq!(valid.via.tag, 11);
    assert_eq!(valid.version, 3);
    assert_eq!(valid.peer.hash, verified.hash());
    assert!(valid.peer.public == node(1).session.peer.public);
    assert!(valid.peer.endpoint.is_none());
    assert!(
        RelayTarget::advertised(&verified, v4, NOW + 60)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        RelayTarget::advertised(&verified, v6, NOW).err(),
        Some(Error::Address)
    );
}

#[test]
fn a_record_without_an_endpoint_says_why() {
    use crate::{
        directory::Verified,
        tcp::record::I2P,
        udp::{Limit, Unusable},
    };
    use base64::Engine;
    use bytes::Bytes;
    use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};

    let intro = I2P.encode([7; 32]);
    let key = I2P.encode([4; 32]);
    let other = I2P.encode([5; 32]);
    let now = u64::from(NOW) * 1000;
    let record = |addresses: &[LocalAddress<'_>]| {
        let mut output = [0; crate::ROUTER_INFO_MAX];
        let wire = LocalRouterInfo {
            encryption_key: &[2; 32],
            padding: &[3; 32],
            published_ms: now,
            addresses,
            options: &[(b"netId", b"77")],
        }
        .sign(&[1; 32], &mut output)
        .unwrap();
        Verified::parse(Bytes::copy_from_slice(wire), now).unwrap()
    };
    let published = [
        (&b"host"[..], &b"192.0.2.1"[..]),
        (b"i", intro.as_bytes()),
        (b"port", b"443"),
        (b"s", key.as_bytes()),
        (b"v", b"2"),
    ];
    let rekeyed = [
        (&b"host"[..], &b"192.0.2.1"[..]),
        (b"i", intro.as_bytes()),
        (b"port", b"443"),
        (b"s", other.as_bytes()),
        (b"v", b"2"),
    ];
    let ssu2 = |options| LocalAddress {
        cost: 5,
        transport: b"SSU2",
        options,
    };
    let v4 = Limit::route(Family::V4, 1472).unwrap();
    let v6 = Limit::route(Family::V6, 1452).unwrap();
    let here = SocketAddr::new(IpAddr::from([192, 0, 2, 1]), 443);

    // A hidden record is reached by its introduction key when nothing
    // was observed for it.
    let unpublished = [
        (&b"caps"[..], &b"4"[..]),
        (b"i", intro.as_bytes()),
        (b"s", key.as_bytes()),
        (b"v", b"2"),
    ];
    let hidden = record(&[ssu2(&unpublished)]);
    assert!(
        Peer::from_verified(&hidden, v4, None)
            .unwrap()
            .endpoint
            .is_none()
    );

    // A published host that the observed address contradicts.
    let host = record(&[ssu2(&published)]);
    let elsewhere = SocketAddr::new(IpAddr::from([192, 0, 2, 2]), 443);
    assert_eq!(
        Peer::from_verified(&host, v4, Some(elsewhere)).err(),
        Some(Error::Endpoint(Unusable::Elsewhere))
    );
    // No address on the route's family.
    assert_eq!(
        Peer::from_verified(&host, v6, Some(here)).err(),
        Some(Error::Endpoint(Unusable::Absent))
    );
    // Two published addresses with different keys fail closed, observed
    // or not.
    let split = record(&[ssu2(&published), ssu2(&rekeyed)]);
    for observed in [None, Some(here)] {
        assert_eq!(
            Peer::from_verified(&split, v4, observed).err(),
            Some(Error::Endpoint(Unusable::Contradictory))
        );
    }
}
