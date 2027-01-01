// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// HyStart++ (RFC 9406): a round trip that rises from one round to the next
// is a queue building, and slow start ends on it before the queue is full.

use std::time::Duration;

use crate::seq_nr::SeqNr;

// Section 4.3.
pub(super) const N_RTT_SAMPLE: usize = 8;
const MIN_RTT_DIVISOR: u32 = 8;
const MIN_RTT_THRESH: Duration = Duration::from_millis(4);
const MAX_RTT_THRESH: Duration = Duration::from_millis(16);
const CSS_GROWTH_DIVISOR: i64 = 4;
const CSS_ROUNDS: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    SlowStart,
    // The round trip rose to `baseline`: slower growth, until it falls under
    // that again or the rounds are over.
    ConservativeSlowStart { baseline: Duration, rounds: u32 },
}

/// The rounds of one slow start (section 4.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HyStart {
    phase: Phase,
    // The packet whose acknowledgement ends the round, the next to be sent
    // when it began. None before the first ACK, which ends the first round.
    window_end: Option<SeqNr>,
    last_round_min_rtt: Option<Duration>,
    round_min_rtt: Option<Duration>,
    rtt_samples: usize,
}

impl HyStart {
    pub(super) fn new() -> Self {
        Self {
            phase: Phase::SlowStart,
            window_end: None,
            last_round_min_rtt: None,
            round_min_rtt: None,
            rtt_samples: 0,
        }
    }

    /// What slow start grows by where it would have grown by `growth`.
    pub(super) fn growth(&self, growth: i64) -> i64 {
        match self.phase {
            Phase::SlowStart => growth,
            Phase::ConservativeSlowStart { .. } => growth / CSS_GROWTH_DIVISOR,
        }
    }

    pub(super) fn on_round_trip(&mut self, rtt: Duration) {
        let lowest = self.round_min_rtt.map_or(rtt, |lowest| lowest.min(rtt));
        self.round_min_rtt = Some(lowest);
        self.rtt_samples += 1;
        if self.rtt_samples < N_RTT_SAMPLE {
            return;
        }
        match self.phase {
            Phase::SlowStart => {
                let Some(last) = self.last_round_min_rtt else {
                    return;
                };
                let rise = (last / MIN_RTT_DIVISOR).clamp(MIN_RTT_THRESH, MAX_RTT_THRESH);
                if lowest >= last + rise {
                    self.phase = Phase::ConservativeSlowStart {
                        baseline: lowest,
                        rounds: 0,
                    };
                }
            }
            Phase::ConservativeSlowStart { baseline, .. } => {
                if lowest < baseline {
                    self.phase = Phase::SlowStart;
                }
            }
        }
    }

    /// All up to `acked` is acknowledged and `next` is sent next. Whether
    /// that ends slow start.
    pub(super) fn on_acknowledged(&mut self, acked: SeqNr, next: SeqNr) -> bool {
        if self
            .window_end
            .is_some_and(|end| !acked.is_at_or_after(end))
        {
            return false;
        }
        self.window_end = Some(next);
        self.last_round_min_rtt = self.round_min_rtt.take();
        self.rtt_samples = 0;
        match &mut self.phase {
            Phase::SlowStart => false,
            Phase::ConservativeSlowStart { rounds, .. } => {
                *rounds += 1;
                *rounds == CSS_ROUNDS
            }
        }
    }
}
