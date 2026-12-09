// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

// A policy that answers each egress as it is told to, and counts charges.
#[derive(Default)]
struct Told {
    answers: Mutex<HashMap<u32, Result<UploadGrant, UploadHold>>>,
    charged: Mutex<HashMap<u32, u64>>,
    lanes: AtomicU64,
    // Each article start and end, in order.
    articles: Mutex<Vec<(u32, bool)>>,
}

impl Told {
    fn answer(&self, egress: u32, answer: Result<UploadGrant, UploadHold>) {
        self.answers.lock().unwrap().insert(egress, answer);
    }

    fn charged(&self, egress: u32) -> u64 {
        self.charged
            .lock()
            .unwrap()
            .get(&egress)
            .copied()
            .unwrap_or(0)
    }
}

impl UploadPolicy for Told {
    fn admit(&self, egress: u32) -> Result<UploadGrant, UploadHold> {
        self.answers
            .lock()
            .unwrap()
            .get(&egress)
            .cloned()
            .unwrap_or(Ok(UploadGrant::default()))
    }

    fn charge(&self, egress: u32, bytes: u64) {
        *self.charged.lock().unwrap().entry(egress).or_default() += bytes;
    }

    fn lane(&self, _egress: u32, opened: bool) {
        if opened {
            self.lanes.fetch_add(1, Ordering::SeqCst);
        } else {
            self.lanes.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn article(&self, egress: u32, started: bool) {
        self.articles.lock().unwrap().push((egress, started));
    }

    fn changes(&self) -> UploadChange {
        Box::pin(std::future::pending())
    }
}

fn grant(egress: Option<u64>, global: Option<u64>) -> Result<UploadGrant, UploadHold> {
    Ok(UploadGrant { egress, global })
}

// A lane sending `writes` on `egress`, each when its schedule lets it: the
// clock stands at the last write's time when the next is charged. Returns
// each write's time on the schedule's clock.
fn send(meter: &UploadMeter, egress: u32, writes: &[u64], start: u64) -> Vec<u64> {
    let mut now = start;
    writes
        .iter()
        .map(|&bytes| {
            let at = meter.scheduled(egress, &[bytes], || now)[0];
            now = now.max(at);
            at
        })
        .collect()
}

// The lane sends a write, then waits until its time in `times` before the
// next. By the end of each wait, every byte sent so far is within what the
// grant allows since the schedule's clock began: the lane started at 50 ms
// on it, the burst credit the schedule gives an idle start.
fn never_past(times: &[u64], writes: &[u64], rate: u64) {
    let mut sent = 0;
    for (&at, &bytes) in times.iter().zip(writes) {
        sent += bytes;
        let allowed = at as u128 * rate as u128 / 1_000_000;
        assert!(
            sent as u128 <= allowed,
            "{sent} bytes by {at} µs passes {allowed}"
        );
    }
}

// The bytes charged are the bytes sent, and over the schedule's clock a lane
// held to its egress's grant never runs past it.
#[test]
fn a_lane_is_charged_what_it_sends_and_held_to_its_egress_grant() {
    let policy = Arc::new(Told::default());
    policy.answer(1, grant(Some(65_536), None));
    let meter = UploadMeter::new(policy.clone());
    meter.admit(1).unwrap();

    let writes = [65_536_u64, 65_536, 30_000, 65_536, 12, 65_536];
    let times = send(&meter, 1, &writes, 50_000);
    assert_eq!(policy.charged(1), writes.iter().sum::<u64>());
    never_past(&times, &writes, 65_536);
    // Each write after the first waits its own cost at the grant.
    for (pair, bytes) in times.windows(2).zip(&writes[1..]) {
        assert_eq!(pair[1] - pair[0], (bytes * 1_000_000).div_ceil(65_536));
    }
}

// Lanes on two egresses share posting's global grant: together they never
// pass it, though each egress allows more.
#[test]
fn lanes_on_two_egresses_share_the_global_grant() {
    let policy = Arc::new(Told::default());
    policy.answer(1, grant(Some(1_000_000), Some(100_000)));
    policy.answer(2, grant(None, Some(100_000)));
    let meter = UploadMeter::new(policy.clone());
    meter.admit(1).unwrap();
    meter.admit(2).unwrap();

    let mut now = 50_000;
    let mut times = Vec::new();
    let writes = [50_000_u64; 8];
    for (index, &bytes) in writes.iter().enumerate() {
        let egress = 1 + (index as u32 % 2);
        let at = meter.scheduled(egress, &[bytes], || now)[0];
        now = now.max(at);
        times.push(at);
    }
    never_past(&times, &writes, 100_000);
    assert_eq!(policy.charged(1) + policy.charged(2), 400_000);
}

// A hold refuses the article and leaves the egress's rate as it was, so an
// article in flight goes on at it; a grant raised later is put in force at
// the next article.
#[test]
fn a_hold_leaves_the_rate_in_force_until_the_next_article() {
    let policy = Arc::new(Told::default());
    policy.answer(1, grant(Some(10_000), None));
    let meter = UploadMeter::new(policy.clone());
    meter.admit(1).unwrap();
    let control = meter.egresses.control(StableServerId(1));
    assert_eq!(control.rate_bytes_per_sec(), 10_000);

    let held = UploadHold {
        code: UploadHoldCode::Quota,
        egress: "wan".into(),
    };
    policy.answer(1, Err(held.clone()));
    assert_eq!(meter.admit(1), Err(held));
    assert_eq!(control.rate_bytes_per_sec(), 10_000);

    // A grant of zero is never put on the schedule.
    policy.answer(1, grant(Some(0), None));
    meter.admit(1).unwrap();
    assert_eq!(control.rate_bytes_per_sec(), 10_000);

    policy.answer(1, grant(Some(20_000), None));
    meter.admit(1).unwrap();
    assert_eq!(control.rate_bytes_per_sec(), 20_000);
    policy.answer(1, grant(None, None));
    meter.admit(1).unwrap();
    assert_eq!(control.rate_bytes_per_sec(), 0);
}

// A stop ends a paced wait, one in progress or one begun after it; the bytes
// stay charged, since they were sent.
#[test]
fn a_stop_ends_a_paced_wait() {
    let policy = Arc::new(Told::default());
    // A byte a second: the write waits for days.
    policy.answer(1, grant(Some(1), None));
    let meter = UploadMeter::new(policy.clone());
    meter.admit(1).unwrap();
    let control = meter.egresses.control(StableServerId(1));
    let stop = Arc::new(UploadStop::new());

    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| meter.pace_until(1, 1_000_000, &stop));
        while control.rate_waits_begun() == 0 {
            std::thread::yield_now();
        }
        stop.stop();
        assert!(waiting.join().unwrap().is_err());
    });
    assert!(stop.is_stopped());
    assert!(meter.pace_until(1, 1_000_000, &stop).is_err());
    assert_eq!(policy.charged(1), 2_000_000);
}

// Bytes charged unpaced count against the policy and the rate, and the
// write that charges them does not wait: the next paced write waits for them.
#[test]
fn bytes_charged_unpaced_count_without_a_wait() {
    let policy = Arc::new(Told::default());
    policy.answer(1, grant(Some(1_000), None));
    let meter = UploadMeter::new(policy.clone());
    meter.admit(1).unwrap();
    let control = meter.egresses.control(StableServerId(1));

    meter.charge_unpaced(1, 1_000_000);
    assert_eq!(policy.charged(1), 1_000_000);
    assert_eq!(control.rate_waits_begun(), 0);
    // A write of one more byte is due after the million charged: about a
    // thousand seconds on the schedule's clock.
    let at = meter.scheduled(1, &[1], || 50_000)[0];
    assert!(at >= 999_000_000, "due at {at} µs");
    assert_eq!(policy.charged(1), 1_000_001);
}

// One meter per registry: a second policy set keeps the first.
#[test]
fn a_registry_keeps_its_first_upload_policy() {
    let registry = ServerTransferRegistry::with_scope(TransferScope::Egress);
    assert!(registry.upload_meter().is_none());
    let first = Arc::new(Told::default());
    let meter = registry.set_upload_policy(first.clone());
    let again = registry.set_upload_policy(Arc::new(Told::default()));
    assert!(Arc::ptr_eq(&meter, &again));
    let lane = UploadLane::open(
        meter,
        1,
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .handle()
            .clone(),
    );
    assert_eq!(first.lanes.load(Ordering::SeqCst), 1);
    drop(lane);
    assert_eq!(first.lanes.load(Ordering::SeqCst), 0);
}

// A lane's watch lives on after the lane: the lane is counted closed when it
// drops, and the watch still answers what the policy admits on its egress
// and waits for a change or a stop, whichever comes first.
#[test]
fn a_lanes_upload_watch_outlives_the_lane() {
    let policy = Arc::new(Told::default());
    let meter = UploadMeter::new(policy.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let lane = UploadLane::open(meter, 1, runtime.handle().clone());
    let watch = lane.watch();
    drop(lane);
    assert_eq!(policy.lanes.load(Ordering::SeqCst), 0);

    let hold = UploadHold {
        code: UploadHoldCode::LimitZero,
        egress: "Home".into(),
    };
    policy.answer(1, Err(hold.clone()));
    assert_eq!(watch.admitted(), Err(hold));
    policy.answer(1, grant(None, None));
    assert_eq!(watch.admitted(), Ok(()));

    let rung: UploadChange = Box::pin(std::future::ready(()));
    assert!(watch.wait_change(rung, std::future::pending::<()>()));
    let never: UploadChange = Box::pin(std::future::pending());
    assert!(!watch.wait_change(never, std::future::ready(())));
}

// An article starting puts in force the grant the policy answers then, for
// every lane on the egress. Its end puts nothing in force, and a hold
// answered after the offer leaves the article the rate it had.
#[test]
fn an_article_starting_puts_the_grant_then_answered_in_force() {
    let policy = Arc::new(Told::default());
    policy.answer(1, grant(Some(1_000), Some(2_000)));
    let meter = UploadMeter::new(policy.clone());
    meter.admit(1).unwrap();
    let control = meter.egresses.control(StableServerId(1));
    assert_eq!(control.rate_bytes_per_sec(), 1_000);
    assert_eq!(meter.global.rate_bytes_per_sec(), 2_000);

    policy.answer(1, grant(Some(50_000), Some(80_000)));
    meter.article(1, true);
    assert_eq!(control.rate_bytes_per_sec(), 50_000);
    assert_eq!(meter.global.rate_bytes_per_sec(), 80_000);

    policy.answer(1, grant(Some(7), Some(7)));
    meter.article(1, false);
    assert_eq!(control.rate_bytes_per_sec(), 50_000);

    policy.answer(
        1,
        Err(UploadHold {
            code: UploadHoldCode::Quota,
            egress: "Home".into(),
        }),
    );
    meter.article(1, true);
    assert_eq!(control.rate_bytes_per_sec(), 50_000);
    assert_eq!(meter.global.rate_bytes_per_sec(), 80_000);
    assert_eq!(
        *policy.articles.lock().unwrap(),
        [(1, true), (1, false), (1, true)]
    );
}
