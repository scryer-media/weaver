// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::{Instant, advance};
use weaver_server_rules::Clock;

use crate::SystemClock;
use crate::clock::ring;

const HOUR_MS: i64 = 3_600_000;
const MINUTE: Duration = Duration::from_secs(60);

// A clock 10 minutes short of hour 100 that follows the paused timer, and may
// be set by the test.
fn hours() -> (watch::Receiver<u64>, Arc<AtomicI64>) {
    let set_to = Arc::new(AtomicI64::new(100 * HOUR_MS - 600_000));
    let (bell, hours) = watch::channel(99);
    let (start, base) = (Instant::now(), set_to.clone());
    tokio::spawn(ring(bell, move || {
        base.load(Ordering::SeqCst) + i64::try_from(start.elapsed().as_millis()).unwrap()
    }));
    (hours, set_to)
}

// Whether the hour rang since this was last asked, once the task has done
// all it has to do.
async fn rang(hours: &mut watch::Receiver<u64>) -> bool {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let rang = hours.has_changed().unwrap();
    hours.mark_unchanged();
    rang
}

#[tokio::test(start_paused = true)]
async fn the_hour_rings_as_it_changes() {
    let (mut hours, _) = hours();
    assert!(!rang(&mut hours).await);
    advance(9 * MINUTE).await;
    assert!(!rang(&mut hours).await);
    advance(MINUTE).await;
    assert!(rang(&mut hours).await);
    assert_eq!(*hours.borrow(), 100);
    advance(59 * MINUTE).await;
    assert!(!rang(&mut hours).await);
    advance(MINUTE).await;
    assert!(rang(&mut hours).await);
    assert_eq!(*hours.borrow(), 101);
}

#[tokio::test(start_paused = true)]
async fn a_clock_set_back_rings_nothing_until_its_hour_changes() {
    let (mut hours, set_to) = hours();
    assert!(!rang(&mut hours).await);
    set_to.fetch_sub(600_000, Ordering::SeqCst);
    advance(10 * MINUTE).await;
    assert!(!rang(&mut hours).await);
    advance(10 * MINUTE).await;
    assert!(rang(&mut hours).await);
    assert_eq!(*hours.borrow(), 100);
}

#[tokio::test]
async fn the_machines_hour_is_told_before_any_ring() {
    let clock = SystemClock::new();
    let hour = |at_ms: i64| u64::try_from(at_ms / HOUR_MS).unwrap();
    let told = *clock.hours().borrow();
    assert!((told..=told + 1).contains(&hour(clock.now_ms())));
}
