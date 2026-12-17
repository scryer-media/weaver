// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::task::{Context, Waker};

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
        assert_eq!(budget.used(class), limit);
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
