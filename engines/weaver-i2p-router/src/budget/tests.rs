// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::task::{Context, Waker};

#[test]
fn sealed_frame_owns_every_reservation_until_dropped() {
    let budget = Budget::configured(64).unwrap();
    let mut frame = budget.charge(Class::Links, 1024).unwrap();
    for count in 2..=16 {
        frame
            .merge(budget.charge(Class::Links, 1024).unwrap())
            .unwrap();
        assert_eq!(budget.used(Class::Links), 1024 * count);
    }
    assert!(
        frame
            .merge(budget.charge(Class::Relay, 1).unwrap())
            .is_err()
    );
    assert_eq!(budget.used(Class::Relay), 0);
    let remaining = budget.general_limit(Class::Links) - 16 * 1024;
    let rest = budget.charge(Class::Links, remaining).unwrap();
    assert!(budget.charge(Class::Links, 1).is_err());
    drop(frame);
    assert_eq!(budget.used(Class::Links), remaining);
    drop(rest);
    assert_eq!(budget.used(Class::Links), 0);
}

#[test]
fn every_ceiling_lays_out_and_respects_each_class_on_both_pointer_widths() {
    let narrow = u64::from(u32::MAX >> 3);
    assert_eq!(memory_ceiling(narrow), 1706);
    assert_eq!(memory_ceiling(u64::MAX >> 3), 4096);
    let fits = |budget: &Budget| {
        Class::ALL
            .into_iter()
            .all(|class| budget.limit(class) as u64 <= narrow)
    };
    for mib in 64..=MAX_MEMORY_MIB {
        // Shares alone reach the narrow ceiling exactly.
        assert_eq!(
            mib <= memory_ceiling(narrow),
            fits(&Budget::new(mib).unwrap())
        );
        // Floors and reserves come off the top, so every class keeps its
        // share of the rest and the two class floors are whole.
        let budget = Budget::configured(mib).unwrap();
        if mib <= memory_ceiling(narrow) {
            assert!(fits(&budget));
        }
        let total = u64::from(mib) * 1024 * 1024;
        let fixed = (CONTROL_FLOOR
            + crate::bootstrap::CONTROL_BYTES
            + DIRECTORY_FLOOR
            + crate::bootstrap::DIRECTORY_BYTES) as u64;
        for (i, class) in Class::ALL.into_iter().enumerate() {
            let share = ((total - fixed) * SHARES[i] as u64 / 100) as usize;
            let floor = match class {
                Class::Control => CONTROL_FLOOR + crate::bootstrap::CONTROL_BYTES,
                Class::Directory => DIRECTORY_FLOOR + crate::bootstrap::DIRECTORY_BYTES,
                Class::Links
                | Class::Streams
                | Class::Sessions
                | Class::Reassembly
                | Class::Relay => 0,
            };
            assert_eq!(budget.limit(class), floor + share, "{class:?} at {mib} MiB");
            assert!(budget.general_limit(class) > 0, "{class:?} at {mib} MiB");
        }
        let laid: u64 = Class::ALL.map(|c| budget.limit(c) as u64).iter().sum();
        assert!(laid <= total && total - laid < Class::ALL.len() as u64);
    }
    for mib in [0, 63, MAX_MEMORY_MIB + 1, u32::MAX] {
        assert!(!valid_memory_mib(mib));
        assert!(matches!(Budget::configured(mib), Err(Error::InvalidLimit)));
    }
}

#[tokio::test]
async fn configured_reserves_are_inside_the_budget_and_isolated_from_waiters() {
    for mib in [64, 128, 165, 256, MAX_MEMORY_MIB] {
        let budget = Budget::configured(mib).unwrap();
        let charges = Class::ALL.map(|class| {
            budget
                .charge(class, budget.pools[class as usize].general())
                .unwrap()
        });
        let mut reserved = Vec::new();
        for (class, bytes) in [
            (Class::Control, crate::bootstrap::CONTROL_BYTES),
            (Class::Directory, crate::bootstrap::DIRECTORY_BYTES),
        ] {
            assert!(budget.charge(class, 1).is_err());
            assert!(budget.wait(class, budget.limit(class)).await.is_err());
            let mut waiting = std::pin::pin!(budget.wait(class, 1));
            assert!(futures::poll!(&mut waiting).is_pending());
            reserved.push(budget.reseed(class, bytes).unwrap());
            assert!(budget.reseed(class, 1).is_err());
            if class == Class::Directory {
                reserved.push(
                    budget
                        .direct_lookup(crate::directory::lookup::DIRECT_BYTES)
                        .unwrap(),
                );
                assert!(budget.direct_lookup(1).is_err());
            } else {
                reserved.push(budget.worker_scratch(WORKER_SCRATCH).await.unwrap());
            }
            assert!(futures::poll!(&mut waiting).is_pending());
        }
        let mut total = 0u64;
        for usage in budget.snapshot().classes {
            assert_eq!(usage.used, usage.limit);
            assert_eq!(budget.used(usage.class), usage.limit);
            assert_eq!(usage.high_water, usage.limit);
            total += usage.used as u64;
        }
        let configured = u64::from(mib) * 1024 * 1024;
        assert!(total <= configured && configured - total < Class::ALL.len() as u64);
        drop((charges, reserved));
        assert!(
            budget
                .snapshot()
                .classes
                .iter()
                .all(|usage| usage.used == 0)
        );
    }
}

// Address packets stop while the frames of one more largest packet stay
// free, so a sealed packet can always queue its frames on its link and
// leave. Without the headroom the packets take the class and no sealed
// packet's frames can be queued: none leaves.
#[tokio::test]
async fn address_packets_leave_one_largest_packets_frames_free() {
    use crate::tunnels::{FRAME_BYTES, MAX_FRAGMENTS, QUEUED_FRAME_BYTES};
    const PACKET: usize = 16 * 1024;
    let budget = Budget::configured(64).unwrap();
    let mut packets = Vec::new();
    while let Ok(charge) = budget.address_packet(PACKET) {
        packets.push(charge)
    }
    assert!(!packets.is_empty());
    let free = budget.free(Class::Links);
    assert!((PACKET_FRAMES..PACKET_FRAMES + PACKET).contains(&free));
    let mut next = std::pin::pin!(budget.wait_address_packet(PACKET));
    assert!(futures::poll!(&mut next).is_pending());
    let frames: Vec<_> = (0..MAX_FRAGMENTS)
        .map(|_| budget.charge(Class::Links, QUEUED_FRAME_BYTES).unwrap())
        .collect();
    let sealing = budget.charge(Class::Links, FRAME_BYTES).unwrap();
    drop((frames, sealing));
    // The framed packet leaves, and the waiting one is charged.
    drop(packets.pop());
    let packet = next.await.unwrap();
    assert!(
        budget
            .wait_address_packet(budget.general_limit(Class::Links))
            .await
            .is_err()
    );
    // The same packets charged with no headroom, the last one smaller.
    let mut taken = Vec::new();
    while let Ok(charge) = budget.charge(Class::Links, PACKET) {
        taken.push(charge)
    }
    taken.push(
        budget
            .charge(Class::Links, budget.free(Class::Links))
            .unwrap(),
    );
    assert!(budget.charge(Class::Links, FRAME_BYTES).is_err());
    drop((packets, packet, taken));
    assert_eq!(budget.used(Class::Links), 0);
}

#[tokio::test]
async fn scratch_prefers_general_and_wakes_on_either_pool_in_fifo_order() {
    let budget = Budget::configured(64).unwrap();
    let class = Class::Control;
    let pool = &budget.pools[class as usize];
    let general = budget.worker_scratch(WORKER_SCRATCH).await.unwrap();
    assert!(Arc::ptr_eq(general.permit.semaphore(), &pool.permits));
    let held = budget
        .charge(class, pool.general() - WORKER_SCRATCH)
        .unwrap();
    let protected = budget.worker_scratch(WORKER_SCRATCH).await.unwrap();
    let mut first = Box::pin(budget.worker_scratch(WORKER_SCRATCH));
    let mut second = Box::pin(budget.worker_scratch(1));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    drop(protected);
    assert!(futures::poll!(&mut second).is_pending());
    let next = first.await.unwrap();
    drop(general);
    let last = second.await.unwrap();
    assert!(Arc::ptr_eq(last.permit.semaphore(), &pool.permits));
    drop((held, next, last));
    assert_eq!(budget.used(class), 0);
    assert_eq!(budget.snapshot().get(class).refusals, 0);
}

#[test]
fn class_order_counters_and_shared_peak_survive_release() {
    let budget = Budget::new(64).unwrap();
    let other = budget.clone();
    let initial = budget.snapshot();
    assert_eq!(initial.classes.map(|usage| usage.class), Class::ALL);
    for (i, class) in Class::ALL.into_iter().enumerate() {
        let limit = budget.limit(class);
        let first = budget.charge(class, limit - 1).unwrap();
        let last = other.charge(class, 1).unwrap();
        assert_eq!(budget.charge(class, 1).err(), Some(Error::Exhausted(class)));
        assert!(other.charge(class, usize::MAX).is_err());
        drop(first);
        assert_eq!(
            budget.snapshot().classes[i],
            Usage {
                class,
                used: 1,
                limit,
                high_water: limit,
                refusals: 2
            }
        );
        drop(last);
        assert_eq!(other.snapshot().get(class).used, 0);
    }
    for usage in other.snapshot().classes {
        assert_eq!(usage.high_water, usage.limit);
        assert_eq!(usage.refusals, 2);
        assert_eq!(initial.get(usage.class).high_water, 0);
    }
}

#[tokio::test]
async fn pending_reservations_and_cancellation_are_not_issued_or_refused() {
    let budget = Budget::new(64).unwrap();
    let class = Class::Streams;
    let limit = budget.limit(class);
    let held = budget.charge(class, 12).unwrap();
    {
        let waiting = budget.wait(class, limit);
        let mut pinned = std::pin::pin!(waiting);
        assert!(
            pinned
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(budget.used(class), 12);
        let usage = budget.snapshot().get(class);
        assert_eq!((usage.used, usage.high_water, usage.refusals), (12, 12, 0));
    }
    assert_eq!(budget.used(class), 12);
    let mut next = std::pin::pin!(budget.wait(class, limit));
    assert!(
        next.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(held);
    let issued = next.await.unwrap();
    assert_eq!(budget.snapshot().get(class).used, limit);
    drop(issued);
    assert!(matches!(
        budget.wait(class, limit + 1).await,
        Err(Error::Exhausted(Class::Streams))
    ));
    let usage = budget.snapshot().get(class);
    assert_eq!(
        (usage.used, usage.high_water, usage.refusals),
        (0, limit, 1)
    );
}

// A waiter holds nothing while it waits: bytes that come back stay free for
// a caller that fits, such as the frames that let a packet leave, and the
// waiter is charged once its bytes fit. A ceiling lowered under it refuses
// it.
#[tokio::test]
async fn a_waiter_holds_nothing_until_its_bytes_fit() {
    let budget = Budget::configured(256).unwrap();
    let class = Class::Links;
    let general = budget.general_limit(class);
    let small = budget.charge(class, 4096).unwrap();
    let mut rest = budget.charge(class, general - 4096).unwrap();
    let mut waiting = std::pin::pin!(budget.wait(class, 8192));
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(small);
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(budget.free(class), 4096);
    assert_eq!(budget.used(class), general - 4096);
    drop(budget.charge(class, 4096).unwrap());
    drop(rest.take(4096).unwrap());
    let charge = waiting.await.unwrap();
    assert_eq!(charge.bytes(), 8192);
    assert_eq!(budget.free(class), 0);
    let mut large = std::pin::pin!(budget.wait(class, general));
    assert!(futures::poll!(&mut large).is_pending());
    budget.set_ceiling(64).unwrap();
    assert!(budget.general_limit(class) < general);
    assert_eq!(large.await.err(), Some(Error::Exhausted(class)));
    drop((charge, rest));
    assert_eq!(budget.used(class), 0);
}

#[test]
fn streams_per_address_is_an_even_share_of_the_streams_class() {
    for mib in [64, 128, 512, 1024] {
        let budget = Budget::configured(mib).unwrap();
        let alone = budget.streams_per_address();
        assert_eq!(
            alone,
            budget.pools[Class::Streams as usize].general() / STREAM_BYTES
        );
        let _first = budget.address();
        let _second = budget.address();
        assert_eq!(budget.streams_per_address(), alone / 2);
    }
}

#[test]
fn lookups_per_address_follow_the_ceiling_and_the_addresses() {
    let mut last = 0;
    for mib in [64, 256, 512] {
        let budget = Budget::configured(mib).unwrap();
        let alone = budget.lookups_per_address();
        assert_eq!(
            alone,
            budget.pools[Class::Directory as usize].general() / (LOOKUP_SHARE * LOOKUP_BYTES)
        );
        assert!(alone > last);
        last = alone;
        let _first = budget.address();
        let _second = budget.address();
        assert_eq!(budget.lookups_per_address(), alone / 2);
    }
}

#[tokio::test]
async fn a_lowered_ceiling_keeps_live_work_and_refuses_new_work_until_use_falls() {
    let budget = Budget::configured(256).unwrap();
    let class = Class::Streams;
    let high = budget.general_limit(class);
    let low = Budget::configured(64).unwrap().general_limit(class);
    // Live work holds more than the lower ceiling allows.
    let q = low / 4;
    let mut held: Vec<_> = [q, q, q, low - 3 * q, q, q, q, low - 3 * q]
        .into_iter()
        .map(|bytes| budget.charge(class, bytes).unwrap())
        .collect();
    budget.set_ceiling(64).unwrap();
    assert_eq!(budget.general_limit(class), low);
    assert_eq!(
        budget.limit(class),
        Budget::configured(64).unwrap().limit(class)
    );
    // Nothing held is taken back; new work is refused.
    assert_eq!(budget.used(class), 2 * low);
    assert_eq!(budget.snapshot().get(class).used, 2 * low);
    assert_eq!(budget.free(class), 0);
    assert!(budget.charge(class, 1).is_err());
    let mut waiting = Box::pin(budget.wait(class, 1));
    assert!(futures::poll!(&mut waiting).is_pending());
    // Use falls: still refused while at or above the new size.
    held.truncate(4);
    assert_eq!(budget.used(class), low);
    assert_eq!(budget.free(class), 0);
    assert!(futures::poll!(&mut waiting).is_pending());
    // Below it, new work is admitted again, the waiter first.
    held.truncate(3);
    let first = waiting.await.unwrap();
    assert_eq!(budget.free(class), low - 3 * q - 1);
    drop(first);
    drop(held);
    assert_eq!(budget.used(class), 0);
    assert_eq!(budget.free(class), low);
    // Every class returns to exactly the lower layout once idle.
    let fresh = Budget::configured(64).unwrap();
    for class in Class::ALL {
        assert_eq!(budget.used(class), 0, "{class:?}");
        assert_eq!(budget.free(class), fresh.free(class), "{class:?}");
        assert_eq!(budget.limit(class), fresh.limit(class), "{class:?}");
    }
    assert!(high > low);
}

#[tokio::test]
async fn a_raised_ceiling_widens_every_class_and_serves_waiters_at_once() {
    let budget = Budget::configured(64).unwrap();
    let class = Class::Sessions;
    let full = budget.charge(class, budget.free(class)).unwrap();
    let mut waiting = Box::pin(budget.wait(class, 4096));
    assert!(futures::poll!(&mut waiting).is_pending());
    budget.set_ceiling(512).unwrap();
    let wider = Budget::configured(512).unwrap();
    for class in Class::ALL {
        assert_eq!(budget.limit(class), wider.limit(class), "{class:?}");
        assert_eq!(
            budget.general_limit(class),
            wider.general_limit(class),
            "{class:?}"
        );
    }
    let served = waiting.await.unwrap();
    assert_eq!(served.bytes(), 4096);
    let more = budget.charge(class, 1024 * 1024).unwrap();
    drop((full, served, more));
    for class in Class::ALL {
        assert_eq!(budget.used(class), 0, "{class:?}");
        assert_eq!(budget.free(class), wider.free(class), "{class:?}");
    }
}

#[test]
fn a_ceiling_raised_again_before_use_falls_settles_on_the_raised_layout() {
    let budget = Budget::configured(512).unwrap();
    let class = Class::Directory;
    let held = budget.charge(class, budget.free(class)).unwrap();
    budget.set_ceiling(64).unwrap();
    budget.set_ceiling(128).unwrap();
    assert!(budget.charge(class, 1).is_err());
    budget.set_ceiling(512).unwrap();
    assert_eq!(budget.free(class), 0);
    drop(held);
    let fresh = Budget::configured(512).unwrap();
    for class in Class::ALL {
        assert_eq!(budget.used(class), 0, "{class:?}");
        assert_eq!(budget.free(class), fresh.free(class), "{class:?}");
    }
    assert_eq!(budget.set_ceiling(63), Err(Error::InvalidLimit));
    assert_eq!(
        budget.set_ceiling(MAX_MEMORY_MIB + 1),
        Err(Error::InvalidLimit)
    );
}
