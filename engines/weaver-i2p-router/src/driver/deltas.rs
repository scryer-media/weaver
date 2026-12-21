// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Inbound data and budget refusals as events. Their counters move per
//! packet, so nothing is emitted where they move: at most once per
//! [`EVERY`], the report path hands over what changed since the last
//! time, one event per count that moved. Nothing moved, nothing is sent.

use super::{Diagnostics, metrics};
use crate::Env;
use crate::budget::Class;
use crate::events::{Budget, Event, Inbound};
use metrics::{Discard, FirstFragment, Ssu2Discard};
use std::time::{Duration, Instant};

pub(super) const EVERY: Duration = Duration::from_secs(10);

/// The counts as last sent, in the order of each reason's `ALL`.
#[derive(Default)]
pub(super) struct Deltas {
    due: Option<Instant>,
    delivered: u64,
    drained: u64,
    discards: [(u64, u64); Discard::ALL.len()],
    first: [u64; FirstFragment::ALL.len()],
    ssu2: [u64; Ssu2Discard::ALL.len()],
    refusals: [u64; Class::ALL.len()],
    /// The last interval refused a charge of the class.
    refusing: [bool; Class::ALL.len()],
}

fn moved(now: u64, last: &mut u64) -> u64 {
    let delta = now.saturating_sub(*last);
    *last = now;
    delta
}

fn count(delta: u64) -> u32 {
    u32::try_from(delta).unwrap_or(u32::MAX)
}

/// The running totals a report reads.
#[derive(Default)]
pub(super) struct Counts {
    pub delivered: u64,
    /// Bytes on inbound tunnels kept only to drain.
    pub drained: u64,
    pub discards: metrics::Discards,
    pub expiries: metrics::FragmentExpiries,
    pub ssu2: metrics::Ssu2Discards,
    pub refusals: [u64; Class::ALL.len()],
}

impl Counts {
    pub(super) fn of(status: &Diagnostics, drained: u64) -> Self {
        Self {
            delivered: status.streams.received,
            drained,
            discards: status.discards,
            expiries: status.fragment_expiries,
            ssu2: status.ssu2_discards,
            refusals: Class::ALL.map(|class| status.memory.get(class).refusals),
        }
    }
}

impl Deltas {
    /// Sends what moved since the last call, if [`EVERY`] has passed.
    pub(super) fn report(&mut self, env: &impl Env, now: Instant, status: &Counts) {
        if self.due.is_some_and(|at| now < at) {
            return;
        }
        self.due = Some(now + EVERY);
        let bytes = moved(status.delivered, &mut self.delivered);
        if bytes > 0 {
            env.emit(&Event::Inbound(Inbound::Delivered { bytes }));
        }
        let bytes = moved(status.drained, &mut self.drained);
        if bytes > 0 {
            env.emit(&Event::Inbound(Inbound::Drained { bytes }));
        }
        for (reason, last) in Discard::ALL.into_iter().zip(&mut self.discards) {
            let messages = moved(status.discards.messages(reason), &mut last.0);
            let bytes = moved(status.discards.bytes(reason), &mut last.1);
            if messages > 0 {
                env.emit(&Event::Inbound(Inbound::Discarded {
                    reason,
                    messages: count(messages),
                    bytes,
                }));
            }
        }
        for (first, last) in FirstFragment::ALL.into_iter().zip(&mut self.first) {
            let n = moved(status.expiries.first(first), last);
            if n > 0 {
                env.emit(&Event::Inbound(Inbound::FragmentExpired {
                    first,
                    count: count(n),
                }));
            }
        }
        for (reason, last) in Ssu2Discard::ALL.into_iter().zip(&mut self.ssu2) {
            let n = moved(status.ssu2.get(reason), last);
            if n > 0 {
                env.emit(&Event::Inbound(Inbound::Ssu2Dropped {
                    reason,
                    count: count(n),
                }));
            }
        }
        for (i, class) in Class::ALL.into_iter().enumerate() {
            let n = moved(status.refusals[i], &mut self.refusals[i]);
            let was = std::mem::replace(&mut self.refusing[i], n > 0);
            if n == 0 {
                continue;
            }
            // The first refusals after an interval without any: the class
            // has run out, rather than gone on running out.
            if !was {
                env.emit(&Event::Budget(Budget::Exhausted { class }));
            }
            env.emit(&Event::Budget(Budget::Refused {
                class,
                count: count(n),
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sim::Simulation;
    use std::time::UNIX_EPOCH;

    #[test]
    fn only_counts_that_moved_are_sent_and_at_most_once_per_interval() {
        let sim = Simulation::new(UNIX_EPOCH);
        let env = sim.env(1);
        let mut deltas = Deltas::default();
        let mut counts = Counts::default();
        let start = env.now();
        // Nothing has moved: nothing is sent.
        deltas.report(&env, start, &counts);
        assert!(sim.events().is_empty());
        let mut discards = [[0; Discard::ALL.len()]; 2];
        discards[0][Discard::NoSession as usize] = 3;
        discards[1][Discard::NoSession as usize] = 300;
        counts.discards = discards.into();
        counts.delivered = 1000;
        counts.refusals[Class::Links as usize] = 2;
        // Inside the interval the change waits.
        deltas.report(&env, start + EVERY / 2, &counts);
        assert!(sim.events().is_empty());
        deltas.report(&env, start + EVERY, &counts);
        assert_eq!(
            sim.events(),
            [
                Event::Inbound(Inbound::Delivered { bytes: 1000 }),
                Event::Inbound(Inbound::Discarded {
                    reason: Discard::NoSession,
                    messages: 3,
                    bytes: 300
                }),
                Event::Budget(Budget::Exhausted {
                    class: Class::Links
                }),
                Event::Budget(Budget::Refused {
                    class: Class::Links,
                    count: 2
                }),
            ]
        );
        // Refusals in the next interval too: still refusing, not newly out.
        counts.refusals[Class::Links as usize] = 5;
        deltas.report(&env, start + EVERY * 2, &counts);
        assert_eq!(
            sim.events(),
            [Event::Budget(Budget::Refused {
                class: Class::Links,
                count: 3
            })]
        );
        // A quiet interval, then refusals again: out again.
        deltas.report(&env, start + EVERY * 3, &counts);
        assert!(sim.events().is_empty());
        counts.refusals[Class::Links as usize] = 6;
        deltas.report(&env, start + EVERY * 4, &counts);
        assert_eq!(
            sim.events(),
            [
                Event::Budget(Budget::Exhausted {
                    class: Class::Links
                }),
                Event::Budget(Budget::Refused {
                    class: Class::Links,
                    count: 1
                }),
            ]
        );
    }
}
