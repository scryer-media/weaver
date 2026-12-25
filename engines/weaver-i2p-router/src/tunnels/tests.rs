// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::driver::metrics::{DropReason, Drops, EXPIRY_SLOTS, FirstFragment, FragmentExpiries};
use crate::relay::data::replay::Keyed;
use std::time::UNIX_EPOCH;
use tunnel::Fragment;

mod metrics;

impl TunnelId {
    pub(crate) fn fixture(id: u32) -> Self {
        Self(NonZeroU32::new(id).unwrap())
    }
}

impl Pool {
    pub(crate) fn active_count(&self) -> usize {
        self.active.len()
    }

    fn dropped_messages(&self) -> u64 {
        self.drops().total()
    }

    pub(crate) fn expire(&mut self, now: Instant) {
        self.expire_observed(now, |_| {}, |_| {});
    }

    // Single-link fixtures establish their tunnels without a router driver.
    pub(crate) fn build(
        &mut self,
        env: &mut impl Env,
        owner: Owner,
        peers: &[&Verified],
        via: Option<TunnelId>,
        link: &mut impl Transport,
    ) -> Result<TunnelId> {
        let route = via.map_or(BuildRoute::Fixture, BuildRoute::Outbound);
        self.build_routed(env, owner, peers, route, link)
    }

    pub(crate) fn finish(
        &mut self,
        env: &impl Env,
        link: &impl Transport,
        via: Option<TunnelId>,
        reply: &Message<'_>,
    ) -> Result<TunnelId> {
        self.finish_observed(env, link, via, reply, |_, _, _| {})
    }

    pub(crate) fn receive(
        &mut self,
        env: &impl Env,
        replay: Keyed<'_>,
        link: &impl Transport,
        packet: &mut [u8; 1028],
        mut deliver: impl FnMut(Owner, TunnelId, Message<'_>),
    ) -> Result<()> {
        self.receive_with(env, replay, link, packet, |_, owner, id, item, _| {
            deliver(owner, id, item)
        })
    }
}

impl reassembly::Reassembly {
    fn accept(
        &mut self,
        budget: &Budget,
        tunnel: TunnelId,
        now: Instant,
        fragment: Fragment<'_>,
        deliver: &mut impl FnMut(&[u8]),
    ) -> Result<()> {
        if let Some(item) = self.assemble(budget, tunnel, 0, now, fragment)? {
            deliver(&item.wire);
        }
        Ok(())
    }
}

fn pool() -> Pool {
    Pool::new(
        RouterHash::new([1; 32]),
        Generation(1),
        Budget::new(64).unwrap(),
        4,
    )
    .unwrap()
}

// The reserved transit ids give their table back as the transits leave;
// each id is charged with its transit, in the relay's TRANSIT_INDEX.
#[test]
fn reserved_transit_ids_give_their_table_back() {
    let mut pool = pool();
    let (local, generation) = (pool.local, pool.generation);
    for n in 1..=1000 {
        assert!(pool.reserve_transit(local, generation, n));
    }
    assert!(pool.transit.capacity() >= 1000);
    for n in 1..=1000 {
        pool.release_transit(n);
    }
    assert_eq!(pool.transit.capacity(), 0);
}

fn id(n: u32) -> TunnelId {
    TunnelId(NonZeroU32::new(n).unwrap())
}

fn first(message: u32) -> Fragment<'static> {
    Fragment::First {
        delivery: Delivery::Local,
        id: Some(message),
        data: b"head",
    }
}

fn last(message: u32) -> Fragment<'static> {
    Fragment::Follow {
        id: message,
        number: 1,
        last: true,
        data: b"tail",
    }
}

#[test]
fn completed_messages_keep_credit_when_link_memory_is_full() {
    let mut pool = pool();
    let now = Instant::now();
    let budget = &pool.budget;
    let _full = budget
        .charge(
            Class::Links,
            budget.limit(Class::Links) - budget.used(Class::Links),
        )
        .unwrap();
    let single = b"payload";
    let complete = pool
        .fragments
        .assemble(
            budget,
            id(1),
            0,
            now,
            Fragment::First {
                delivery: Delivery::Local,
                id: None,
                data: single,
            },
        )
        .unwrap()
        .unwrap();
    assert_eq!(complete.wire.as_ptr(), single.as_ptr());
    assert_eq!(budget.used(Class::Reassembly), 0);
    assert!(
        pool.fragments
            .assemble(budget, id(1), 0, now, first(7))
            .unwrap()
            .is_none()
    );
    let joined = pool
        .fragments
        .assemble(budget, id(1), 0, now, last(7))
        .unwrap()
        .unwrap();
    assert_eq!(&*joined.wire, b"headtail");
    assert_eq!(budget.used(Class::Reassembly), joined.wire.len());
    drop(joined);
    assert_eq!(budget.used(Class::Reassembly), 0);
    assert_eq!(pool.dropped_messages(), 0);
}

// Partial messages on many tunnels grow the reassembly tables; once they
// expire, the tables give their room back and the charge is idle again.
#[test]
fn reassembly_tables_give_their_room_back_after_a_peak() {
    let mut pool = pool();
    let now = Instant::now();
    for tunnel in 1..=100 {
        let partial = pool
            .fragments
            .assemble(&pool.budget, id(tunnel), 0, now, first(7))
            .unwrap();
        assert!(partial.is_none());
    }
    assert!(pool.fragments.room().0 >= 100);
    assert!(pool.budget.used(Class::Reassembly) > 0);
    pool.expire(now + Duration::from_secs(8));
    assert_eq!(pool.drops().get(DropReason::FragmentExpired), 100);
    assert_eq!(pool.fragments.room(), (0, 0));
    assert_eq!(pool.budget.used(Class::Reassembly), 0);
}

#[test]
fn reordered_fragments_stay_with_their_tunnel_and_do_not_extend_deadlines() {
    let mut pool = pool();
    let now = Instant::now();
    let later = now + Duration::from_secs(5);
    let mut seen = Vec::new();
    let mut deliver = |wire: &[u8]| seen.push(wire.to_vec());
    for (path, when, piece) in [
        (1, now, last(5)),
        (2, now, first(5)),
        (2, later, first(5)),
        (1, later, first(5)),
    ] {
        pool.fragments
            .accept(&pool.budget, id(path), when, piece, &mut deliver)
            .unwrap();
    }
    assert_eq!(seen, [b"headtail"]);
    assert_eq!(pool.next_expiry(), Some(now + Duration::from_secs(8)));
    pool.expire(now + Duration::from_secs(8));
    assert_eq!(pool.dropped_messages(), 1);
    assert_eq!(pool.drops().get(DropReason::FragmentExpired), 1);
    assert_eq!(pool.budget.used(Class::Reassembly), 0);
    assert_eq!(pool.next_expiry(), None);
}

#[test]
fn oldest_evicted_across_tunnels_and_per_path_limit_is_independent() {
    let mut pool = pool();
    let now = Instant::now();
    let mut never = |_: &[u8]| panic!("mixed fragments");
    let budget = &pool.budget;
    pool.fragments
        .accept(budget, id(1), now, first(4), &mut never)
        .unwrap();
    let size = budget.used(Class::Reassembly);
    let pressure = budget
        .charge(Class::Reassembly, budget.limit(Class::Reassembly) - size)
        .unwrap();
    pool.fragments
        .accept(budget, id(2), now, last(4), &mut never)
        .unwrap();
    assert_eq!(pool.dropped_messages(), 1);
    assert_eq!(pool.drops().get(DropReason::FragmentMemory), 1);
    drop(pressure);
    for n in 1..=33 {
        pool.fragments
            .accept(budget, id(1), now, first(n), &mut never)
            .unwrap();
    }
    assert_eq!(pool.dropped_messages(), 2);
    assert_eq!(pool.drops().get(DropReason::FragmentTunnelLimit), 1);
    let mut done = false;
    pool.fragments
        .accept(budget, id(2), now, first(4), &mut |data| {
            assert_eq!(data, b"headtail");
            done = true;
        })
        .unwrap();
    assert!(done);
    pool.fragments.remove(id(1));
    assert_eq!(budget.used(Class::Reassembly), 0);
    // The 32 partial messages still on the closed tunnel.
    assert_eq!(pool.drops().get(DropReason::TunnelClosed), 32);
    assert_eq!(pool.dropped_messages(), 34);
}

#[test]
fn expired_partials_count_by_first_fragment_and_tunnel_index() {
    let mut pool = pool();
    let now = Instant::now();
    let budget = &pool.budget;
    let garlic = Fragment::First {
        delivery: Delivery::Local,
        id: Some(1),
        data: &[11, 0, 0],
    };
    let _ = pool
        .fragments
        .assemble(budget, id(1), 3, now, garlic)
        .unwrap();
    // The first fragment of this one never arrives.
    let _ = pool
        .fragments
        .assemble(budget, id(2), 20, now, last(2))
        .unwrap();
    pool.expire(now + Duration::from_millis(7999));
    assert_eq!(pool.fragment_expiries(), FragmentExpiries::default());
    pool.expire(now + Duration::from_secs(8));
    let expiries = pool.fragment_expiries();
    assert_eq!(expiries.first(FirstFragment::Garlic), 1);
    assert_eq!(expiries.first(FirstFragment::Missing), 1);
    assert_eq!(expiries.slot(3), 1);
    assert_eq!(expiries.slot(EXPIRY_SLOTS - 1), 1);
    assert_eq!(pool.drops().get(DropReason::FragmentExpired), 2);
}

#[test]
fn inbound_tunnels_take_the_lowest_free_index() {
    let mut pool = pool();
    let owner = Owner::Address(DestHash::new([1; 32]));
    let path = |pool: &Pool, inbound| Path {
        owner,
        gateway: Gateway {
            router: RouterHash::new([2; 32]),
            tunnel: id(9),
        },
        hops: vec![RouterHash::new([2; 32])],
        inbound,
        until: Instant::now() + LIFETIME,
        layers: vec![],
        recorded: Default::default(),
        slot: SLOTS,
        _charge: pool.budget.charge(Class::Control, 1024).unwrap(),
    };
    for n in 1..=3 {
        let p = path(&pool, true);
        pool.install(id(n), p);
    }
    let p = path(&pool, false);
    pool.install(id(4), p);
    let slots = |pool: &Pool| {
        (1..=4)
            .map(|n| pool.active.get(&id(n)).map(|p| p.slot))
            .collect::<Vec<_>>()
    };
    assert_eq!(slots(&pool), [Some(0), Some(1), Some(2), Some(SLOTS)]);
    pool.remove(id(2));
    let p = path(&pool, true);
    pool.install(id(2), p);
    assert_eq!(slots(&pool)[1], Some(1));
}

#[test]
fn conflicting_duplicate_drops_all_parts_and_releases_permits() {
    let mut pool = pool();
    let now = Instant::now();
    let mut never = |_: &[u8]| panic!("invalid message");
    pool.fragments
        .accept(&pool.budget, id(1), now, last(7), &mut never)
        .unwrap();
    let conflict = Fragment::Follow {
        id: 7,
        number: 1,
        last: false,
        data: b"tail",
    };
    assert!(matches!(
        pool.fragments
            .accept(&pool.budget, id(1), now, conflict, &mut never),
        Err(Error::Fragment)
    ));
    assert_eq!(pool.drops().get(DropReason::FragmentInvalid), 1);
    assert_eq!(pool.budget.used(Class::Reassembly), 0);
    let _full = pool
        .budget
        .charge(Class::Reassembly, pool.budget.limit(Class::Reassembly))
        .unwrap();
    assert!(matches!(
        pool.fragments
            .accept(&pool.budget, id(1), now, first(1), &mut never),
        Err(Error::Budget(_))
    ));
    assert_eq!(pool.next_expiry(), None);
}

#[test]
fn output_drops_count_by_reason_beside_reassembly_drops() {
    let mut pool = pool();
    for reason in [
        DropReason::StalePath,
        DropReason::NoRoute,
        DropReason::NoRoute,
        DropReason::LaneFull,
        DropReason::NoLink,
        DropReason::SealFailed,
        DropReason::SendFailed,
    ] {
        pool.discard_output(reason);
    }
    pool.fragments
        .accept(&pool.budget, id(1), Instant::now(), last(7), &mut |_| {})
        .unwrap();
    pool.fragments.remove(id(1));
    assert_eq!(pool.drops(), Drops::from([0, 0, 0, 0, 1, 1, 2, 1, 1, 1, 1]));
    assert_eq!(pool.dropped_messages(), 8);
}

#[test]
fn scope_cancellation_and_ten_minute_lifetime() {
    let mut pool = pool();
    let now = Instant::now();
    let baseline = pool.budget.used(Class::Control);
    let owner = Owner::Address(DestHash::new([1; 32]));
    for n in 1..=2 {
        let tunnel = id(n);
        let until = now + LIFETIME;
        pool.install(
            tunnel,
            Path {
                owner,
                gateway: Gateway {
                    router: RouterHash::new([2; 32]),
                    tunnel,
                },
                hops: vec![RouterHash::new([2; 32]), RouterHash::new([3; 32])],
                inbound: true,
                until,
                layers: vec![],
                recorded: Default::default(),
                slot: SLOTS,
                _charge: pool.budget.charge(Class::Control, 1024).unwrap(),
            },
        );
    }
    assert_eq!(pool.snapshot().inbound, 2);
    assert!(pool.details(id(1), owner, true, now).is_ok());
    assert!(matches!(
        pool.details(id(1), Owner::Router, true, now),
        Err(Error::Scope)
    ));
    assert!(pool.details(id(1), owner, false, now).is_err());
    assert!(pool.details(id(1), owner, true, now + LIFETIME).is_err());
    assert!(!pool.ready(owner));
    assert!(matches!(
        pool.gateway(id(1), Owner::Router, now),
        Err(Error::Scope)
    ));
    pool.fragments
        .accept(&pool.budget, id(1), now, first(3), &mut |_| panic!())
        .unwrap();
    pool.remove(id(1));
    assert_eq!(pool.budget.used(Class::Reassembly), 0);
    assert_eq!(pool.next_expiry(), Some(now + Duration::from_secs(600)));
    pool.expire(now + Duration::from_secs(599));
    assert_eq!(pool.active_count(), 1);
    pool.expire(now + Duration::from_secs(600));
    assert_eq!(pool.active_count(), 0);
    assert_eq!(pool.snapshot(), Snapshot::default());
    assert!(pool.owners.is_empty());
    assert_eq!(pool.budget.used(Class::Control), baseline);
}

#[test]
fn the_published_version_meets_the_floor_hops_are_held_to() {
    assert!(
        super::version(super::ROUTER_VERSION.as_bytes())
            .is_some_and(|v| v >= super::MIN_ROUTER_VERSION)
    );
    assert_eq!(super::version(b"0.9.61.1"), Some([0, 9, 61]));
    assert_eq!(super::version(b"0.9"), None);
}
