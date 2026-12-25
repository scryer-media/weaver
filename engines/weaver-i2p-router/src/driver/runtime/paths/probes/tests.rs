// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

#[test]
fn a_tunnel_test_is_garlic_that_only_its_own_key_confirms() {
    let sim = crate::sim::Simulation::new(UNIX_EPOCH);
    let mut env = sim.env(5);
    let now = env.now();
    let ms = tcp::wall(&env).unwrap();
    let Sealed {
        tag,
        key,
        sent,
        wire,
    } = seal(&mut env, ms);
    let wire = wire.unwrap();
    let msg = Message::parse(Header::Standard, &wire, 256).unwrap();
    assert_eq!(msg.kind, MessageType::Garlic);
    // Nothing of the status or its token is visible in the wire.
    assert!(!wire.windows(8).any(|w| w == ms.to_be_bytes()));
    let mut probes = Probes::new(now);
    let inbound = TunnelId::fixture(1);
    let outbound = TunnelId::fixture(2);
    probes.expires = Some(now + Duration::from_secs(15));
    let wrong = Zeroizing::new([key[0] ^ 1; 32]);
    probes.pending.insert(
        (inbound, tag),
        Test {
            outbound,
            key: wrong,
            sent,
        },
    );
    assert!(!probes.ack(inbound, &msg, now));
    probes.pending.insert(
        (inbound, tag),
        Test {
            outbound,
            key,
            sent,
        },
    );
    assert!(probes.ack(inbound, &msg, now));
    assert!(probes.confirmed.contains(&outbound));
}

fn sealed(key: &[u8; 32], tag: [u8; 8], kind: MessageType) -> Vec<u8> {
    let expiration_ms = 1_015_000;
    let inner = Message {
        kind,
        id: 1,
        expiration_ms,
        payload: &[2; 12],
    };
    let sealed = weaver_i2p_proto::ratchet::one_time(key, &tag, &[Block::Clove(inner)]).unwrap();
    let mut body = (sealed.len() as u32).to_be_bytes().to_vec();
    body.extend_from_slice(&sealed);
    Message {
        kind: MessageType::Garlic,
        id: 2,
        expiration_ms,
        payload: &body,
    }
    .encode(Header::Standard, 256)
    .unwrap()
}

#[test]
fn only_a_correlated_reply_on_the_expected_live_path_clears_a_strike() {
    let now = crate::sim::Simulation::new(UNIX_EPOCH).env(1).now();
    let mut probes = Probes::new(now);
    let inbound = TunnelId::fixture(1);
    let outbound = TunnelId::fixture(2);
    let expires = now + Duration::from_secs(15);
    let test = || Test {
        outbound,
        key: Zeroizing::new([3; 32]),
        sent: 1000,
    };
    probes.pending.insert((inbound, [1; 8]), test());
    probes.expires = Some(expires);
    probes.missed.extend([inbound, outbound]);
    let good = sealed(&[3; 32], [1; 8], MessageType::DeliveryStatus);
    let good = Message::parse(Header::Standard, &good, 256).unwrap();
    let forged = sealed(&[4; 32], [1; 8], MessageType::DeliveryStatus);
    let forged = Message::parse(Header::Standard, &forged, 256).unwrap();
    let other = sealed(&[3; 32], [9; 8], MessageType::DeliveryStatus);
    let other = Message::parse(Header::Standard, &other, 256).unwrap();
    assert!(!probes.ack(outbound, &good, now));
    assert!(!probes.ack(inbound, &forged, now));
    assert!(!probes.ack(inbound, &other, now));
    assert!(!probes.ack(inbound, &good, expires));
    assert_eq!(probes.missed.len(), 2);
    assert!(probes.ack(inbound, &good, now));
    assert!(probes.missed.is_empty());
    assert!(!probes.ack(inbound, &good, now));
}

#[test]
fn a_plaintext_delivery_status_confirms_no_test() {
    let sim = crate::sim::Simulation::new(UNIX_EPOCH);
    let now = sim.env(1).now();
    let mut probes = Probes::new(now);
    let inbound = TunnelId::fixture(1);
    probes.pending.insert(
        (inbound, [1; 8]),
        Test {
            outbound: TunnelId::fixture(2),
            key: Zeroizing::new([3; 32]),
            sent: 1000,
        },
    );
    probes.expires = Some(now + Duration::from_secs(15));
    // A delivery status in clear, with the test's tag bytes.
    let mut payload = [0; 12];
    payload[4..].copy_from_slice(&[1; 8]);
    let plain = Message {
        kind: MessageType::DeliveryStatus,
        id: 1,
        expiration_ms: 1_015_000,
        payload: &payload,
    };
    assert!(!probes.ack(inbound, &plain, now));
    assert_eq!(probes.pending.len(), 1);
}

mod liveness {
    use super::*;

    struct Rig {
        sim: crate::sim::Simulation,
        env: crate::sim::SimEnv,
        probes: Probes,
        pool: tunnels::Pool,
        live: [Vec<TunnelId>; 2],
        links: Links,
        requests: Vec<RouterHash>,
    }

    impl Rig {
        fn new(live: [Vec<TunnelId>; 2]) -> Self {
            let sim = crate::sim::Simulation::new(UNIX_EPOCH);
            let env = sim.env(7);
            let probes = Probes::new(env.now());
            let pool = tunnels::Pool::new(
                RouterHash::new([1; 32]),
                Generation(1),
                Budget::new(64).unwrap(),
                8,
            )
            .unwrap();
            Self {
                sim,
                env,
                probes,
                pool,
                live,
                links: Links::default(),
                requests: Vec::new(),
            }
        }

        fn update(&mut self) -> Vec<TunnelId> {
            self.probes.update(
                Owner::Router,
                &self.live,
                &mut self.pool,
                &self.links,
                &mut self.env,
                &mut self.requests,
            )
        }

        // Opens the next round, then stands in for the test it sends:
        // `inbound` paired with `outbound`, under `key`.
        fn open_round(&mut self, inbound: TunnelId, outbound: TunnelId, tag: [u8; 8]) {
            self.sim.advance(self.probes.next - self.env.now());
            assert!(self.update().is_empty());
            self.probes.pending.insert(
                (inbound, tag),
                Test {
                    outbound,
                    key: Zeroizing::new([3; 32]),
                    sent: 1000,
                },
            );
            self.probes.expires = Some(self.env.now() + Duration::from_secs(15));
        }

        // The round's test lapses unanswered.
        fn lapse(&mut self) -> Vec<TunnelId> {
            self.sim.advance(Duration::from_secs(15));
            self.update()
        }
    }

    #[test]
    fn an_outbound_tunnel_carrying_only_our_sends_is_marked_then_retired() {
        let (inbound, outbound) = (TunnelId::fixture(1), TunnelId::fixture(2));
        let mut rig = Rig::new([vec![inbound], vec![outbound]]);
        for round in 0..2u8 {
            rig.open_round(inbound, outbound, [round; 8]);
            // The inbound tunnel keeps delivering. What we send into the
            // outbound one is no evidence and is not told to the probes.
            for _ in 0..30 {
                rig.probes.arrived(inbound);
            }
            let failed = rig.lapse();
            assert!(!rig.probes.missed.contains(&inbound));
            if round == 0 {
                assert!(failed.is_empty());
                assert!(rig.probes.missed.contains(&outbound));
            } else {
                assert!(failed == [outbound]);
            }
        }
    }

    #[test]
    fn an_inbound_tunnel_that_delivers_nothing_is_marked() {
        let (inbound, outbound) = (TunnelId::fixture(1), TunnelId::fixture(2));
        let mut rig = Rig::new([vec![inbound], vec![outbound]]);
        rig.open_round(inbound, outbound, [1; 8]);
        assert!(rig.lapse().is_empty());
        assert!(rig.probes.missed.contains(&inbound));
        assert!(rig.probes.missed.contains(&outbound));
    }

    #[test]
    fn only_a_returned_test_clears_an_outbound_mark() {
        let (inbound, outbound) = (TunnelId::fixture(1), TunnelId::fixture(2));
        let mut rig = Rig::new([vec![inbound], vec![outbound]]);
        rig.open_round(inbound, outbound, [1; 8]);
        assert!(rig.lapse().is_empty());
        assert!(rig.probes.missed.contains(&outbound));
        rig.open_round(inbound, outbound, [2; 8]);
        assert!(rig.probes.missed.contains(&outbound));
        let reply = sealed(&[3; 32], [2; 8], MessageType::DeliveryStatus);
        let reply = Message::parse(Header::Standard, &reply, 256).unwrap();
        let now = rig.env.now();
        assert!(rig.probes.ack(inbound, &reply, now));
        assert!(rig.probes.missed.is_empty());
        assert!(rig.lapse().is_empty());
        assert!(rig.probes.missed.is_empty());
    }

    #[test]
    fn every_live_tunnel_is_in_a_round_pairing() {
        let ins: Vec<_> = (1..=2).map(TunnelId::fixture).collect();
        let outs: Vec<_> = (3..=5).map(TunnelId::fixture).collect();
        for rotation in 0..4 {
            let pairs: Vec<_> = pairings(&ins, &outs, rotation).collect();
            assert_eq!(pairs.len(), 3);
            for id in ins.iter().chain(&outs) {
                assert!(pairs.iter().any(|&(i, o)| i == *id || o == *id));
            }
        }
    }
}
