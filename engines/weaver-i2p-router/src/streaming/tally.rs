// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! An address's stream counts, sent as events at a bounded rate.

use std::time::{Duration, Instant};

use super::limits::Limit;
use crate::{
    Env,
    events::{
        AckMove, DialEnd, Event, Label, LossRule, MoveCause, OpenFailure, PathChange, PathHalf,
        ROUND_TRIP_BOUNDS_MS, ResetCause, STREAM_SIZE_BOUNDS_BYTES, SendLimit, Stream, StreamEnd,
        StreamSignal,
    },
};

/// The shortest time between two reports of an address's stream counts.
pub(crate) const EVERY: Duration = Duration::from_secs(10);

const END: usize = StreamEnd::VALUES.len();
const SIZES: usize = STREAM_SIZE_BOUNDS_BYTES.len() + 1;
const TRIPS: usize = ROUND_TRIP_BOUNDS_MS.len() + 1;
const FAILURE: usize = OpenFailure::VALUES.len();
const DIAL: usize = DialEnd::VALUES.len();
const RESET: usize = ResetCause::VALUES.len();
const SIGNAL: usize = StreamSignal::VALUES.len();
const LOSS: usize = LossRule::VALUES.len();
const MOVE: usize = MoveCause::VALUES.len();
const MOVES: usize = PathHalf::VALUES.len() * MOVE;
const ACK_MOVE: usize = AckMove::VALUES.len();

/// What an address's streams did since the last report. Each count costs
/// the same whatever the number of streams.
#[derive(Default)]
pub(super) struct Tally {
    closed: [(u32, u64); END],
    sized: [u32; SIZES],
    round_trips: [(u32, u64); TRIPS],
    open_failed: [u32; FAILURE],
    dialled: [u32; DIAL],
    reset_sent: [u32; RESET],
    reset_received: u32,
    signals: [u32; SIGNAL],
    lost: [(u32, u64); LOSS],
    moved: [u32; MOVES],
    ack_moved: [u32; ACK_MOVE],
    held: [Duration; Limit::COUNT],
    paths: [u32; 2],
    moved_any: bool,
    due: Option<Instant>,
}

fn add(count: &mut u32, by: u32) {
    *count = count.saturating_add(by);
}

impl Tally {
    pub fn closed(&mut self, end: StreamEnd, bytes: u64, round_trip: Option<Duration>) {
        let (count, sum) = &mut self.closed[end.id()];
        add(count, 1);
        *sum = sum.saturating_add(bytes);
        add(
            &mut self.sized[STREAM_SIZE_BOUNDS_BYTES.partition_point(|&bound| bound < bytes)],
            1,
        );
        if let Some(round_trip) = round_trip {
            let ms = u32::try_from(round_trip.as_millis()).unwrap_or(u32::MAX);
            let (count, sum) =
                &mut self.round_trips[ROUND_TRIP_BOUNDS_MS.partition_point(|&bound| bound < ms)];
            add(count, 1);
            *sum = sum.saturating_add(u64::from(ms));
        }
        self.moved_any = true;
    }

    pub fn open_failed(&mut self, cause: OpenFailure) {
        add(&mut self.open_failed[cause.id()], 1);
        self.moved_any = true;
    }

    pub fn dialled(&mut self, end: DialEnd) {
        add(&mut self.dialled[end.id()], 1);
        self.moved_any = true;
    }

    pub fn reset_sent(&mut self, cause: ResetCause) {
        add(&mut self.reset_sent[cause.id()], 1);
        self.moved_any = true;
    }

    pub fn reset_received(&mut self) {
        add(&mut self.reset_received, 1);
        self.moved_any = true;
    }

    pub fn signal(&mut self, signal: StreamSignal, times: u32) {
        if times > 0 {
            add(&mut self.signals[signal.id()], times);
            self.moved_any = true;
        }
    }

    pub fn lost(&mut self, rule: LossRule, packets: u32) {
        if packets > 0 {
            let (count, sum) = &mut self.lost[rule.id()];
            add(count, 1);
            *sum = sum.saturating_add(u64::from(packets));
            self.moved_any = true;
        }
    }

    pub fn path_moved(&mut self, half: PathHalf, cause: MoveCause) {
        add(&mut self.moved[half.id() * MOVE + cause.id()], 1);
        self.moved_any = true;
    }

    pub fn ack_moved(&mut self, cause: AckMove) {
        add(&mut self.ack_moved[cause.id()], 1);
        self.moved_any = true;
    }

    /// Takes the time held by each limit.
    pub fn held(&mut self, held: &mut [Duration; Limit::COUNT]) {
        for (total, spent) in self.held.iter_mut().zip(held) {
            if !spent.is_zero() {
                *total += std::mem::take(spent);
                self.moved_any = true;
            }
        }
    }

    /// Takes the counts of paths chosen and left.
    pub fn paths(&mut self, paths: &mut [u32; 2]) {
        for (total, count) in self.paths.iter_mut().zip(paths) {
            if *count > 0 {
                add(total, std::mem::take(count));
                self.moved_any = true;
            }
        }
    }

    /// Sends the counts that moved, at most once per [`EVERY`]. Nothing
    /// moved, nothing is sent and the interval does not start.
    pub fn report(&mut self, env: &impl Env) {
        let now = env.now();
        if !self.moved_any || self.due.is_some_and(|at| now < at) {
            return;
        }
        self.due = Some(now + EVERY);
        self.moved_any = false;
        let emit = |event| env.emit(&Event::Stream(event));
        for (&end, (count, bytes)) in StreamEnd::VALUES.iter().zip(&mut self.closed) {
            if *count > 0 {
                emit(Stream::Closed {
                    end,
                    count: std::mem::take(count),
                    bytes: std::mem::take(bytes),
                });
            }
        }
        for (bucket, count) in (0u8..).zip(&mut self.sized) {
            if *count > 0 {
                emit(Stream::Sized {
                    bucket,
                    count: std::mem::take(count),
                });
            }
        }
        for (bucket, (count, sum_ms)) in (0u8..).zip(&mut self.round_trips) {
            if *count > 0 {
                emit(Stream::RoundTrip {
                    bucket,
                    count: std::mem::take(count),
                    sum_ms: std::mem::take(sum_ms),
                });
            }
        }
        for (&cause, count) in OpenFailure::VALUES.iter().zip(&mut self.open_failed) {
            if *count > 0 {
                emit(Stream::OpenFailed {
                    cause,
                    count: std::mem::take(count),
                });
            }
        }
        for (&end, count) in DialEnd::VALUES.iter().zip(&mut self.dialled) {
            if *count > 0 {
                emit(Stream::Dialled {
                    end,
                    count: std::mem::take(count),
                });
            }
        }
        for (&cause, count) in ResetCause::VALUES.iter().zip(&mut self.reset_sent) {
            if *count > 0 {
                emit(Stream::ResetSent {
                    cause,
                    count: std::mem::take(count),
                });
            }
        }
        if self.reset_received > 0 {
            emit(Stream::ResetReceived {
                count: std::mem::take(&mut self.reset_received),
            });
        }
        for (&signal, count) in StreamSignal::VALUES.iter().zip(&mut self.signals) {
            if *count > 0 {
                emit(Stream::Signal {
                    signal,
                    count: std::mem::take(count),
                });
            }
        }
        for (&rule, (count, packets)) in LossRule::VALUES.iter().zip(&mut self.lost) {
            if *count > 0 {
                emit(Stream::Lost {
                    rule,
                    count: std::mem::take(count),
                    packets: std::mem::take(packets),
                });
            }
        }
        for (at, count) in self.moved.iter_mut().enumerate() {
            if *count > 0 {
                emit(Stream::PathMoved {
                    half: PathHalf::VALUES[at / MOVE],
                    cause: MoveCause::VALUES[at % MOVE],
                    count: std::mem::take(count),
                });
            }
        }
        for (&cause, count) in AckMove::VALUES.iter().zip(&mut self.ack_moved) {
            if *count > 0 {
                emit(Stream::AckMoved {
                    cause,
                    count: std::mem::take(count),
                });
            }
        }
        for (&limit, spent) in Limit::ALL.iter().zip(&mut self.held) {
            // Whole milliseconds go; the rest waits for the next report.
            let ms = u64::try_from(spent.as_millis()).unwrap_or(u64::MAX);
            if ms > 0 {
                *spent = spent.saturating_sub(Duration::from_millis(ms));
                emit(Stream::Held {
                    limit: send_limit(limit),
                    ms,
                });
            }
        }
        for (&change, count) in PathChange::VALUES.iter().zip(&mut self.paths) {
            if *count > 0 {
                emit(Stream::Path {
                    change,
                    count: std::mem::take(count),
                });
            }
        }
    }
}

fn send_limit(limit: Limit) -> SendLimit {
    match limit {
        Limit::App => SendLimit::App,
        Limit::Opening => SendLimit::Opening,
        Limit::Choke => SendLimit::Choke,
        Limit::Window => SendLimit::Window,
        Limit::Ring => SendLimit::Ring,
        Limit::Path => SendLimit::Path,
        Limit::Receipts => SendLimit::Receipts,
        Limit::Local => SendLimit::Local,
        Limit::Lease => SendLimit::Lease,
        Limit::Tied => SendLimit::Tied,
        Limit::Probe => SendLimit::Probe,
        Limit::Sending => SendLimit::Sending,
    }
}
