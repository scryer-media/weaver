// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Private shared and mixed trials. The current-thread bridge opens streams
//! sequentially in echo order. Never print wire IDs or path identities.
use std::{cell::RefCell, collections::BTreeMap, time::Instant};

#[derive(Default)]
pub(super) struct Bin {
    pub written: usize,
    pub read: usize,
    pub fresh: usize,
    pub probes: usize,
    pub repairs: usize,
    pub acks: usize,
    pub incoming: usize,
    pub gaps: usize,
    pub replies: usize,
    pub selective: usize,
    pub acked_cost: u64,
    pub wait_us: [u128; 3],
    pub rate: [u64; 2],
}

#[derive(Default)]
pub(crate) struct Trace {
    ids: Vec<u32>,
    armed: bool,
    start: Option<Instant>,
    bins: BTreeMap<(u128, usize), Bin>,
    truncated: bool,
}

thread_local! {
    static TRACE: RefCell<Option<Trace>> = const { RefCell::new(None) };
}

pub(crate) fn enable() {
    TRACE.set(Some(Trace::default()));
}

pub(super) fn opened(id: u32) {
    TRACE.with_borrow_mut(|trace| {
        if let Some(trace) = trace {
            assert!(trace.ids.len() < 4 && !trace.ids.contains(&id));
            trace.ids.push(id);
        }
    });
}

pub(crate) fn arm() {
    TRACE.with_borrow_mut(|trace| {
        if let Some(trace) = trace {
            assert!(matches!(trace.ids.len(), 3 | 4));
            trace.armed = true;
        }
    });
}

// Exclude warmup and the wait for the external sampler's start signal.
pub(super) fn write(id: u32, bytes: usize) {
    TRACE.with_borrow_mut(|trace| {
        if let Some(trace) = trace
            && trace.armed
        {
            let now = Instant::now();
            trace.start.get_or_insert(now);
            trace.record(id, now, |bin| bin.written += bytes);
        }
    });
}

pub(super) fn record(id: u32, now: Instant, update: impl FnOnce(&mut Bin)) {
    TRACE.with_borrow_mut(|trace| {
        if let Some(trace) = trace {
            trace.record(id, now, update);
        }
    });
}

pub(crate) fn take() -> Option<Trace> {
    TRACE.take()
}

impl Trace {
    fn record(&mut self, id: u32, now: Instant, update: impl FnOnce(&mut Bin)) {
        let Some(start) = self.start else { return };
        let ms = now.duration_since(start).as_millis() / 100 * 100;
        if ms >= 300_000 {
            self.truncated = true;
            return;
        }
        let stream = self.ids.iter().position(|&key| key == id).unwrap();
        update(self.bins.entry((ms, stream)).or_default());
    }

    pub(crate) fn report(self) {
        assert!(self.start.is_some());
        eprintln!(
            "mixed_pacing bin_ms=100 zero=first_write truncated={}",
            self.truncated
        );
        for ((ms, stream), b) in self.bins {
            eprintln!(
                "mixed_pacing offset_ms={ms} stream={stream} write={} read={} fresh={} probes={} repairs={} acks={} acked_cost={} local_wait_us={} lease_wait_us={} tied_wait_us={} local_Bps={} lease_Bps={} incoming={} gaps={} replies={} selective={}",
                b.written,
                b.read,
                b.fresh,
                b.probes,
                b.repairs,
                b.acks,
                b.acked_cost,
                b.wait_us[0],
                b.wait_us[1],
                b.wait_us[2],
                b.rate[0],
                b.rate[1],
                b.incoming,
                b.gaps,
                b.replies,
                b.selective,
            );
        }
    }
}

#[test]
fn mixed_trace_uses_open_order_and_excludes_warmup_and_sampler_wait() {
    use std::time::Duration;

    enable();
    for id in [12, 9, 17, 2] {
        opened(id);
    }
    write(12, 100);
    arm();
    record(12, Instant::now(), |_| panic!("before first write"));
    write(2, 7);
    let mut trace = take().unwrap();
    let zero = trace.start.unwrap();
    trace.record(9, zero + Duration::from_millis(100), |bin| bin.acks += 1);
    trace.record(9, zero + Duration::from_secs(300), |_| panic!("past cap"));
    assert!(trace.truncated);
    assert_eq!(trace.bins.len(), 2);
    assert_eq!(trace.bins[&(0, 3)].written, 7);
    assert_eq!(trace.bins[&(100, 1)].acks, 1);
    trace.report();
    assert!(take().is_none());
}
