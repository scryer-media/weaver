// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{RouteKey, sim::Simulation};
use std::{future::poll_fn, task::Waker, time::UNIX_EPOCH};

mod search;

impl Transport {
    pub(crate) async fn closed(&mut self) {
        poll_fn(|cx| self.poll_pump(cx)).await
    }

    /// As if the floodfill acknowledged a store of a lease set whose
    /// paths last until `until`.
    pub(crate) fn acknowledge(&mut self, until: Instant) {
        self.acknowledged = true;
        self.paths_until = Some(until);
    }

    pub(crate) async fn next(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
    ) -> Result<Outgoing> {
        loop {
            let wait = self
                .deadline()
                .map(|at| at.saturating_duration_since(env.now()));
            let route = self.route.clone();
            tokio::select! {
                biased;
                _=route.revoked()=>return Err(Error::Down),
                _=async {
                    match wait {
                        Some(delay) => tokio::time::sleep(delay).await,
                        None => std::future::pending().await,
                    }
                }=>self.expire(env.now())?,
                _=poll_fn(|cx| self.poll_ready(cx))=>{},
            }
            if let Some(packet) = self.try_next(pool, dir, env)? {
                return Ok(packet);
            }
        }
    }

    /// Dispatch only after the tunnel endpoint has authenticated and
    /// reassembled a message and supplied the actual owner and inbound id.
    pub(crate) fn receive(
        &mut self,
        env: &impl Env,
        owner: Owner,
        id: TunnelId,
        msg: Message<'_>,
    ) -> std::result::Result<(), Dropped> {
        let wire = Bytes::from(msg.encode(Header::Standard, 65535).unwrap());
        let charge = self.budget.charge(Class::Reassembly, wire.len()).unwrap();
        let incoming = Incoming::joined(&wire, charge).unwrap();
        self.receive_packet(env, owner, id, msg, incoming, None)
    }
}

#[tokio::test]
async fn congested_address_retains_joined_frames_across_cancelled_drains() {
    let budget = Budget::new(64).unwrap();
    let _full = budget
        .charge(Class::Links, budget.limit(Class::Links))
        .unwrap();
    let (sender, mut rx) = mpsc::channel(1);
    let lookup = || Input::Lookup(DestHash::new([0; 32]), Err(Error::Unreachable));
    sender.try_send(lookup()).unwrap();
    let mut backlog = Backlog::default();
    let mut data = vec![42; 2028];
    data[..4].copy_from_slice(&2024u32.to_be_bytes());
    let wire = Bytes::from(
        Message {
            kind: MessageType::Garlic,
            id: 1,
            expiration_ms: 12345,
            payload: &data,
        }
        .encode(Header::Standard, 2048)
        .unwrap(),
    );
    let mut bad = wire.to_vec();
    bad[Header::Standard.size() - 1] ^= 1;
    let charge = budget.charge(Class::Reassembly, bad.len()).unwrap();
    assert!(Incoming::joined(&Bytes::from(bad), charge).is_err());
    assert_eq!(budget.used(Class::Reassembly), 0);
    let expected = Message::parse(Header::Standard, &wire, 2048).unwrap();
    for n in 1..=PENDING {
        let charge = budget.charge(Class::Reassembly, wire.len()).unwrap();
        let (packet, held) = Incoming::joined(&wire, charge)
            .unwrap()
            .retain(&budget)
            .unwrap();
        assert_eq!(packet.as_ptr(), wire.as_ptr());
        assert!(packet.message() == expected);
        backlog
            .push(&budget, &sender, Input::Packet(packet, held))
            .unwrap();
        // The slots grow with the packets held, never to the bound at once.
        let slots = n.next_power_of_two().max(4);
        assert_eq!(
            budget.used(Class::Reassembly),
            n * wire.len() + slots * Backlog::SLOT_BYTES
        );
    }
    assert_eq!(backlog.push(&budget, &sender, lookup()), Err(Error::Busy));
    for i in 0..PENDING {
        assert!(futures::poll!(std::pin::pin!(backlog.drain())).is_pending());
        match rx.try_recv().unwrap() {
            Input::Lookup(..) => assert_eq!(i, 0),
            Input::Packet(bytes, _) => assert_eq!(bytes.as_ptr(), wire.as_ptr()),
        }
        assert_eq!(
            budget.used(Class::Reassembly),
            (PENDING - i) * wire.len() + PENDING * Backlog::SLOT_BYTES
        );
    }
    backlog.drain().await;
    assert!(backlog.is_empty());
    assert!(matches!(rx.try_recv(), Ok(Input::Packet(_, _))));
    assert_eq!(budget.used(Class::Reassembly), 0);
}

#[test]
fn shape_limits_keep_room_for_the_inbound_creator() {
    let shape = Shape {
        quantity: 1,
        length: 7,
        variance: 1,
    };
    assert!(shape.validate(8).is_ok());
    assert_eq!(shape.validate(7), Err(Error::Settings));
    assert_eq!(
        Shape { length: 0, ..shape }.validate(8),
        Err(Error::Settings)
    );
    assert_eq!(
        Shape {
            variance: i8::MIN,
            ..shape
        }
        .validate(8),
        Err(Error::Settings)
    );
    let variable = Shape {
        length: 1,
        variance: -1,
        ..shape
    };
    assert!(!variable.includes(0));
    assert!(variable.includes(1) && variable.includes(2));
}

#[tokio::test]
async fn cancelling_a_worker_wait_keeps_the_request_and_retrying_a_failed_lookup_finishes() {
    let budget = Budget::new(64).unwrap();
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let mut env = sim.env(271);
    let generation = Generation(1);
    let (_route, caps) = watch::channel(Capabilities {
        generation,
        route: Some(RouteKey([9; 32])),
        ipv4: None,
        ipv6: None,
    });
    let (_run, running) = watch::channel(());
    let workers = Arc::new(Workers::new(budget.clone()).unwrap());
    let (handle, mut requests) =
        Requests::bind(budget.clone(), caps, generation, 1, workers, running).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut opening = Box::pin(handle.open_address(Options::default()));
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    let held = budget
        .charge(
            Class::Control,
            budget.limit(Class::Control) - budget.used(Class::Control) - pump::PUMP_BYTES,
        )
        .unwrap();
    let mut first = Box::pin(requests.next(sim.env(32)));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    drop(first);
    assert!(requests.starting.is_some());
    drop(held);
    let mut addr = requests.next(sim.env(53)).await.unwrap();
    let pool = Pool::new(RouterHash::new([2; 32]), generation, budget.clone(), 1).unwrap();
    let mut dir = Directory::new(budget).unwrap();
    let peer = DestHash::new([4; 32]);
    addr.queued = Some(Out::Lookup(peer));
    assert!(addr.poll_ready(&mut cx).is_ready());
    assert!(addr.poll_ready(&mut cx).is_ready());
    assert!(addr.try_next(&pool, &mut dir, &mut env).unwrap().is_none());
    assert_eq!(addr.deadline(), Some(env.now() + RETRY));
    sim.advance(LOOKUP_TIMEOUT);
    addr.expire(env.now()).unwrap();
    assert!(addr.try_next(&pool, &mut dir, &mut env).unwrap().is_none());
    assert!(addr.deadline().is_none());
    assert!(addr.ready.is_empty());
    assert_eq!(addr.port.input.capacity(), PENDING - 1);
    addr.queued = Some(Out::Store(
        addr.port.revision(),
        Some(Bytes::from_static(&[1])),
    ));
    assert!(addr.try_next(&pool, &mut dir, &mut env).unwrap().is_none());
    assert_eq!(addr.deadline(), Some(env.now() + RETRY));
    sim.advance(RETRY);
    addr.expire(env.now()).unwrap();
    assert!(matches!(addr.ready.front().unwrap().item, Out::Store(..)));
    drop(opening);
    addr.closed().await;
    assert!(addr.is_closed());
}

#[test]
fn an_unpaced_resend_takes_each_live_outbound_tunnel_before_any_twice() {
    let ids = [7, 8, 9].map(TunnelId::fixture);
    let dead = ids[2];
    let picks: Vec<_> = (0..4)
        .map(|turn| {
            choose(&ids, u32::MAX / 2, turn, |id| id != dead)
                .unwrap()
                .get()
                .get()
        })
        .collect();
    // The first pick, then each turn after it, skipping the dead tunnel.
    assert_eq!(picks, [8, 7, 7, 8]);
}
