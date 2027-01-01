// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

impl Port {
    pub(in super::super) fn empty(&self) -> bool {
        self.queues
            .lock()
            .unwrap()
            .lanes
            .iter()
            .all(VecDeque::is_empty)
    }

    /// Takes the next message queued for the link.
    pub(in super::super) fn sent(&self) -> Option<Bytes> {
        self.pop().map(|(_, frame)| frame.bytes)
    }
}

#[test]
fn udp_handoff_under_pressure_keeps_local_data_until_ack() {
    use udp::data::{Data, Fragments};
    use weaver_i2p_proto::ssu2::packet;

    let now = Instant::now();
    let mut payload = vec![0x51; 2404];
    payload[..4].copy_from_slice(&2400u32.to_be_bytes());
    let wire: Bytes = Message {
        kind: MessageType::Data,
        id: 1,
        expiration_ms: 120_000,
        payload: &payload,
    }
    .encode(Header::Short, 65535)
    .unwrap()
    .into();
    for priority in [Priority::Own, Priority::Control] {
        let class = Class::Links;
        let budget = Budget::configured(64).unwrap();
        let port = Port {
            peer: RouterHash::new([1; 32]),
            generation: Generation(1),
            priority,
            queues: Arc::new(Mutex::new(Queues::new(budget.clone()).unwrap())),
            wake: Arc::default(),
            udp: Some((Family::V4, 1)),
            ready: None,
        };
        let fragments = Fragments::default();
        let mut tx = Data::new(budget.clone(), 1232, 0, &fragments).unwrap();
        let mut rx = Data::new(Budget::new(64).unwrap(), 1232, 0, &fragments).unwrap();
        port.push(wire.len(), wire.clone()).unwrap();
        let full = budget.general_limit(class);
        let pressure = budget.charge(class, full - budget.used(class)).unwrap();
        assert!(port.push(wire.len(), wire.clone()).is_err());
        let (_, mut frame) = port.pop().unwrap();
        assert!(port.empty());
        tx.queue_frame(&frame.bytes, priority, now, 0, Some(&mut frame._charge))
            .unwrap();
        assert_eq!(budget.used(class), full);
        drop(frame);
        let retained = full - wire.len() - 128;
        assert_eq!(budget.used(class), retained);

        let mut received = Vec::new();
        while let Some(out) = tx.output(now, 0).unwrap() {
            let blocks = packet::blocks(&out.payload).unwrap();
            received.extend(rx.input(out.number, true, &blocks, now, 0).unwrap());
        }
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].bytes, wire);
        assert_eq!(budget.used(class), retained);
        let ack = rx.output(now, 0).unwrap().unwrap();
        let blocks = packet::blocks(&ack.payload).unwrap();
        tx.input(ack.number, false, &blocks, now, 0).unwrap();
        assert_eq!(
            budget.used(class),
            retained - udp::data::send_bytes(wire.len())
        );
        drop((tx, port, pressure));
        assert_eq!(budget.used(class), 0);
    }
}

// However often the hub calls a session writable, it sits in the ready
// queue once, and only with frames to send.
#[test]
fn a_writable_session_is_queued_once() {
    let budget = Budget::configured(64).unwrap();
    let mut links = Links::default();
    let session = (Family::V4, 1);
    let port = Port {
        peer: RouterHash::new([1; 32]),
        generation: Generation(1),
        priority: Priority::Own,
        queues: Arc::new(Mutex::new(Queues::new(budget.clone()).unwrap())),
        wake: Arc::default(),
        udp: Some(session),
        ready: Some(links.ready.clone()),
    };
    links.udp.insert(session, (port.clone(), 0));
    let queued = |links: &Links| links.ready.lock().unwrap().len();
    links.writable(session);
    assert_eq!(queued(&links), 0);
    let wire = Bytes::from_static(b"frame");
    port.push(wire.len(), wire.clone()).unwrap();
    assert_eq!(queued(&links), 1);
    links.writable(session);
    links.writable(session);
    assert_eq!(queued(&links), 1);
    // Out of the queue while the hub had no room: queued again once.
    links.ready.lock().unwrap().clear();
    port.locked().unwrap().scheduled = false;
    links.writable(session);
    links.writable(session);
    assert_eq!(queued(&links), 1);
}

#[test]
fn link_indices_grow_on_demand_and_release_with_the_driver() {
    let budget = Budget::new(64).unwrap();
    let mut links = Links::default();
    let class = Class::Links;
    let now = Instant::now();
    assert_eq!(budget.used(class), 0);
    for id in 1..=7 {
        links.failed(&budget, RouterHash::new([id; 32]), now);
    }
    let retained = budget.used(class);
    assert!(retained > 0);
    let pressure = budget
        .charge(class, budget.general_limit(class) - retained)
        .unwrap();
    let peer = RouterHash::new([8; 32]);
    links.failed(&budget, peer, now);
    assert_eq!(links.attempts.len(), 7);
    drop(pressure);
    links.failed(&budget, peer, now);
    assert!(links.banned(peer, now));
    let peak = budget.used(class);
    assert!(peak > retained);
    links.attempts.clear();
    assert_eq!(budget.used(class), peak);
    drop(links);
    assert_eq!(budget.used(class), 0);
}

#[test]
fn link_growth_charges_both_allocations_and_retains_storage_after_drain() {
    let budget = Budget::new(64).unwrap();
    let mut queues = Queues::new(budget.clone()).unwrap();
    for (priority, class) in [
        (Priority::Own, Class::Links),
        (Priority::Build, Class::Relay),
        (Priority::Transit, Class::Relay),
    ] {
        let i = priority.link_lane();
        let base = budget.used(class);
        for _ in 0..4 {
            let charge = queues.reserve(priority, 128).unwrap();
            queues.lanes[i].push_back(Frame {
                bytes: Bytes::new(),
                _charge: charge,
            });
        }
        let before = budget.used(class);
        let slot = size_of::<Frame>();
        let pressure = budget
            .charge(
                class,
                budget.general_limit(class) - before - 128 - 8 * slot + 1,
            )
            .unwrap();
        assert!(queues.reserve(priority, 128).is_err());
        assert_eq!(queues.lanes[i].capacity(), 4);
        drop(pressure);
        assert_eq!(budget.used(class), before);
        drop(queues.reserve(priority, 128).unwrap());
        queues.lanes[i].clear();
        assert_eq!(queues.lanes[i].capacity(), 8);
        assert_eq!(budget.used(class), base + 8 * slot);
    }
    drop(queues);
    assert_eq!(budget.used(Class::Links), 0);
    assert_eq!(budget.used(Class::Relay), 0);
}

mod held_tests {
    use super::Held;
    use crate::{RouterHash, sim::Simulation};

    #[test]
    fn a_draw_of_linked_routers_reaches_every_link_and_survives_removal() {
        let mut env = Simulation::new(std::time::SystemTime::UNIX_EPOCH).env(7);
        let mut held = Held::default();
        for n in 0..300u16 {
            let mut hash = [0; 32];
            hash[..2].copy_from_slice(&n.to_be_bytes());
            assert!(held.insert(RouterHash::new(hash), n).is_none());
        }
        // Removal keeps every position and value consistent.
        for n in (0..300u16).step_by(3) {
            let mut hash = [0; 32];
            hash[..2].copy_from_slice(&n.to_be_bytes());
            assert_eq!(held.remove(&RouterHash::new(hash)), Some(n));
        }
        assert_eq!(held.len(), 200);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..200 {
            let draw = held.sample(&mut env);
            assert_eq!(draw.len(), 128);
            let distinct: std::collections::HashSet<_> = draw.iter().collect();
            assert_eq!(distinct.len(), 128);
            for hash in draw {
                let n = u16::from_be_bytes([hash.as_bytes()[0], hash.as_bytes()[1]]);
                assert_eq!(held[&hash], n);
                assert_ne!(n % 3, 0);
                seen.insert(hash);
            }
        }
        // Past 128 links, every link can be drawn, not only the first 128.
        assert_eq!(seen.len(), 200);
    }
}
