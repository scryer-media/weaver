// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// Lifted from librqbit-utp 0.7.0 (Apache-2.0), Copyright (c) the librqbit authors.
// Modified by the Weaver authors, 2026-11-13.

// NewReno fast recovery, counting duplicates from SACKs.
use std::time::Duration;

use tokio::time::Instant;

use tracing::event;

use crate::{
    congestion::ledbat::Ledbat,
    constants::{RECOVERY_TRACING_LOG_LEVEL, SACK_DUP_THRESH},
    raw::{Type, UtpHeader},
    seq_nr::SeqNr,
    stats::{Counter, UtpStats},
    stream_tx_segments::{OnAckResult, Pipe, Segments},
};

pub struct AckContext<'a> {
    pub last_sent_seq_nr: SeqNr,
    pub next_seq_nr: SeqNr,
    pub now: Instant,
    pub rtt: Duration,
    pub stats: &'a UtpStats,
}

#[derive(Debug, Clone, Copy)]
pub struct Recovering {
    recovery_point: SeqNr,

    // The packet sender may modify these so they are pub.
    pub high_rxt: SeqNr,
    total_retransmitted_segments: usize,

    // conservative estimate of how many bytes are in transit
    pub pipe_estimate: Pipe,

    // During recovery we manage cwnd, not congestion controller.
    // After recovery is done, this will be used to configure
    // congestion controller.
    cwnd: usize,
}

impl Recovering {
    pub fn cwnd(&self) -> usize {
        self.cwnd.saturating_sub(self.pipe_estimate.pipe)
    }

    pub fn total_retransmitted_segments(&self) -> usize {
        self.total_retransmitted_segments
    }

    pub fn increment_total_transmitted_segments(&mut self) {
        self.total_retransmitted_segments += 1;
    }
}

#[derive(Debug, Clone, Copy)]
enum RecoveryPhase {
    // After a timer expiry in recovery: no new recovery begins until the
    // ACK passes the point (RFC 6675 section 5.1), but what the SACKs show
    // lost is still resent. `reorder_at` is as in `Pipe`.
    IgnoringUntilRecoveryPoint {
        recovery_point: SeqNr,
        reorder_at: Option<Instant>,
    },
    CountingDuplicates {
        dup_acks: u8,
    },
    Recovering(Recovering),
}

#[derive(Debug, Clone, Copy)]
struct LastAck {
    // Tracks if an ACK is a window update before it switches to SACK mode.
    window: u32,
    // Tracks if the
    //      acknowledgment number is equal to the greatest acknowledgment
    //      received on the given connection
    ack_nr: SeqNr,
}

// Mirrors libtorrent v2.0.15 utp_stream.cpp. A SACK that names more than
// `SACK_DUP_THRESH` packets past the first missing one marks it lost at once
// (parse_sack, 1286-1320: "dups > dup_ack_limit"). Otherwise a STATE packet
// that repeats the cumulative ACK while data is outstanding counts as one
// duplicate, and `SACK_DUP_THRESH` of them mark it lost (2723-2728, 2814).
// Without such a SACK, an ACK that moves the cumulative ACK forward, or a
// DATA packet, is no duplicate.
fn count_sack_duplicates(
    header: &UtpHeader,
    on_ack_result: &OnAckResult,
    prev_dup_acks: u8,
    stats: &UtpStats,
) -> u8 {
    // Every SACK is read for losses, whether or not the cumulative ACK
    // moved (parse_sack runs for each, 2792-2795).
    let sacked = header
        .extensions
        .selective_ack
        .as_ref()
        .map_or(0, |sack| sack.as_bitslice().count_ones());
    if sacked > SACK_DUP_THRESH as usize {
        event!(
            RECOVERY_TRACING_LOG_LEVEL,
            prev_dup_acks,
            sacked,
            ?header.ack_nr,
            "more than the threshold of segments past the first SACKed"
        );
        stats.duplicate_acks_received.increment(1);
        return SACK_DUP_THRESH;
    }
    if on_ack_result.acked_segments_count > 0 {
        return 0;
    }
    if header.htype == Type::State {
        stats.duplicate_acks_received.increment(1);
        return prev_dup_acks.saturating_add(1);
    }
    prev_dup_acks
}

fn count_non_sack_duplicates(
    header: &UtpHeader,
    _on_ack_result: &OnAckResult,
    prev_dup_acks: u8,

    last_ack: &mut Option<LastAck>,
    stats: &UtpStats,
) -> u8 {
    let is_window_update = last_ack.is_some_and(|l| l.window != header.wnd_size);

    match *last_ack {
        Some(last)
            if header.htype == Type::State && last.ack_nr == header.ack_nr && !is_window_update =>
        {
            stats.duplicate_acks_received.increment(1);
            let dup_acks = prev_dup_acks.saturating_add(1);
            event!(RECOVERY_TRACING_LOG_LEVEL, ?header.ack_nr, high_ack=?*last.ack_nr, ?dup_acks, "counted duplicate ACK in non-sack mode");
            dup_acks
        }
        _ => {
            *last_ack = Some(LastAck {
                window: header.wnd_size,
                ack_nr: header.ack_nr,
            });
            0
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Recovery {
    receiver_supports_sack: bool,
    last_ack: Option<LastAck>,
    phase: RecoveryPhase,
}

impl Recovery {
    pub fn new() -> Self {
        Self {
            receiver_supports_sack: false,
            last_ack: None,
            phase: RecoveryPhase::CountingDuplicates { dup_acks: 0 },
        }
    }

    // `bound` is the most that may be in flight whatever the window.
    pub fn remaining_cwnd(&self, bound: usize) -> Option<usize> {
        match &self.phase {
            RecoveryPhase::Recovering(rec) => {
                Some(rec.cwnd.min(bound).saturating_sub(rec.pipe_estimate.pipe))
            }
            _ => None,
        }
    }

    // Counts new data sent during recovery in flight until the next ACK
    // counts the pipe again.
    pub(crate) fn on_new_data_sent(&mut self, bytes: usize) {
        if let RecoveryPhase::Recovering(rec) = &mut self.phase {
            rec.pipe_estimate.pipe += bytes;
        }
    }

    // Bytes estimated in flight during recovery.
    pub(crate) fn pipe(&self) -> Option<usize> {
        match &self.phase {
            RecoveryPhase::Recovering(rec) => Some(rec.pipe_estimate.pipe),
            _ => None,
        }
    }

    pub fn is_recovering(&self) -> bool {
        matches!(self.phase, RecoveryPhase::Recovering { .. })
    }

    // While waiting for the recovery point after a timer expiry: when a
    // resend outrun by later deliveries next counts lost.
    pub(crate) fn waiting_reorder_at_mut(&mut self) -> Option<&mut Option<Instant>> {
        match &mut self.phase {
            RecoveryPhase::IgnoringUntilRecoveryPoint { reorder_at, .. } => Some(reorder_at),
            _ => None,
        }
    }

    // When a resend outrun by later deliveries next counts lost, in a
    // phase that resends on the SACKs' evidence.
    pub(crate) fn reorder_at(&self) -> Option<Instant> {
        match &self.phase {
            RecoveryPhase::Recovering(rec) => rec.pipe_estimate.reorder_at,
            RecoveryPhase::IgnoringUntilRecoveryPoint { reorder_at, .. } => *reorder_at,
            RecoveryPhase::CountingDuplicates { .. } => None,
        }
    }

    pub fn recovering_mut(&mut self) -> Option<&mut Recovering> {
        match &mut self.phase {
            RecoveryPhase::Recovering(rec) => Some(rec),
            _ => None,
        }
    }

    pub fn on_ack(
        &mut self,
        header: &UtpHeader,
        on_ack_result: &OnAckResult,
        tx_segs: &mut Segments,
        congestion_controller: &mut Ledbat,
        context: AckContext<'_>,
    ) {
        let AckContext {
            last_sent_seq_nr,
            next_seq_nr,
            now,
            rtt,
            stats,
        } = context;
        self.receiver_supports_sack |= header.extensions.selective_ack.is_some();

        // An ACK that reaches the recovery point ends the phase, and is then
        // read for losses like any other: its SACK may already show a new
        // hole with more than `SACK_DUP_THRESH` packets past it, and nothing
        // may follow to show it again. libtorrent reads every SACK for
        // losses, whatever came before (parse_sack, utp_stream.cpp
        // v2.0.15:1234-1238, 1286-1320).
        match &self.phase {
            RecoveryPhase::IgnoringUntilRecoveryPoint { recovery_point, .. }
                if header.ack_nr.is_at_or_after(*recovery_point) =>
            {
                event!(RECOVERY_TRACING_LOG_LEVEL, ?recovery_point, ?header.ack_nr, "exiting IgnoringUntilRecoveryPoint");
                self.phase = RecoveryPhase::CountingDuplicates { dup_acks: 0 };
            }
            RecoveryPhase::Recovering(rec) if header.ack_nr.is_at_or_after(rec.recovery_point) => {
                // A full acknowledgement: LEDBAT keeps the window the loss left.
                event!(RECOVERY_TRACING_LOG_LEVEL, ?rec.recovery_point, ?header.ack_nr, prev_cwnd=rec.cwnd,
                    ?congestion_controller, ?rec.total_retransmitted_segments, ?rtt, "exited recovery");
                self.phase = RecoveryPhase::CountingDuplicates { dup_acks: 0 };
            }
            _ => {}
        }

        match &mut self.phase {
            RecoveryPhase::IgnoringUntilRecoveryPoint { .. } | RecoveryPhase::Recovering(_) => {}
            RecoveryPhase::CountingDuplicates { dup_acks } => {
                // HighAck is the last sequence number fully consumed by receiver.
                let high_ack = match tx_segs.first_seq_nr() {
                    Some(s) => s - 1,
                    None => {
                        // The queue is empty, don't count ACKs.
                        *dup_acks = 0;
                        return;
                    }
                };

                if self.receiver_supports_sack {
                    *dup_acks = count_sack_duplicates(header, on_ack_result, *dup_acks, stats);
                } else {
                    *dup_acks = count_non_sack_duplicates(
                        header,
                        on_ack_result,
                        *dup_acks,
                        &mut self.last_ack,
                        stats,
                    );
                }

                // A packet sent well before one delivered is lost too,
                // however few SACKs came after it (RFC 8985 section 6.2 step
                // 5), so the ACK of a loss probe finds a lost tail. While the
                // timer's go-back resends, it reaches those packets itself.
                let going_back = last_sent_seq_nr != next_seq_nr - 1;
                let should_enter_recovery =
                    *dup_acks >= SACK_DUP_THRESH || (!going_back && tx_segs.any_lost_by_time(rtt));
                if !should_enter_recovery {
                    return;
                }

                // A lost probe was too large, which says nothing of congestion.
                if !tx_segs.first_is_mtu_probe() {
                    stats.packets_lost.increment(1);
                    congestion_controller.on_enter_recovery(now, high_ack + 1, next_seq_nr);
                }

                let high_rxt = high_ack;
                let pipe_estimate =
                    tx_segs.calc_pipe(high_rxt, last_sent_seq_nr, next_seq_nr - 1, rtt, now);
                let cwnd = congestion_controller.recovery_window();

                let rec = Recovering {
                    recovery_point: last_sent_seq_nr,

                    high_rxt: high_ack,
                    total_retransmitted_segments: 0,

                    pipe_estimate,
                    cwnd,
                };

                stats.recovery_enter_count.increment(1);

                event!(RECOVERY_TRACING_LOG_LEVEL, ?rec.recovery_point, ?high_ack, high_data=?last_sent_seq_nr, ack_nr=?header.ack_nr, ?pipe_estimate, ?cwnd, ?rtt, "entered recovery");
                self.phase = RecoveryPhase::Recovering(rec);
            }
        }
    }

    pub(crate) fn on_rto_timeout(&mut self, last_sent_seq_nr: SeqNr, stats: &UtpStats) {
        if let RecoveryPhase::Recovering(rec) = &self.phase {
            event!(
                RECOVERY_TRACING_LOG_LEVEL,
                recovery_point = ?last_sent_seq_nr,
                recovery_state=?rec,
                "on_rto_timeout: RTO during recovery. Ignoring duplicate acks until new recovery point."
            );
            stats.recovery_rto_during_recovery_count.increment(1);
            self.phase = RecoveryPhase::IgnoringUntilRecoveryPoint {
                recovery_point: last_sent_seq_nr,
                reorder_at: None,
            }
        }
    }
}

impl Default for Recovery {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::Ordering, time::Duration};

    use tokio::time::Instant;

    use super::Recovery;
    use crate::{
        congestion::ledbat::{Ledbat, LedbatParams},
        raw::{Type, UtpHeader},
        stats::UtpStats,
        stream_tx_segments::{OnAckResult, Segments},
    };

    // Four ACKs of the packet before `first`: three duplicates, which
    // count the first packet in flight lost.
    fn lose_the_first(first_is_probe: bool) -> (usize, usize, bool) {
        let mut segs = Segments::new(10.into());
        assert!(segs.enqueue(1000, first_is_probe));
        for _ in 0..4 {
            assert!(segs.enqueue(500, false));
        }
        let mut cc = Ledbat::new(500, LedbatParams::default());
        cc.set_remote_window(usize::MAX);
        let before = cc.window();
        let mut recovery = Recovery::new();
        let stats = UtpStats::default();
        for _ in 0..4 {
            recovery.on_ack(
                &UtpHeader {
                    htype: Type::State,
                    ack_nr: 9.into(),
                    wnd_size: 1 << 20,
                    ..Default::default()
                },
                &OnAckResult::default(),
                &mut segs,
                &mut cc,
                super::AckContext {
                    last_sent_seq_nr: 14.into(),
                    next_seq_nr: 15.into(),
                    now: Instant::now(),
                    rtt: Duration::from_millis(50),
                    stats: &stats,
                },
            );
        }
        (before, cc.window(), recovery.is_recovering())
    }

    // One SACK that names `sacked` packets past the missing first one.
    fn one_sack_past_the_first(sacked: usize) -> bool {
        let stats = UtpStats::default();
        let now = Instant::now();
        let mut segs = Segments::new(10.into());
        for _ in 0..8 {
            assert!(segs.enqueue(500, false));
        }
        for mut item in segs.iter_mut_for_sending(None) {
            item.on_sent(now, &stats);
        }
        let header = UtpHeader {
            htype: Type::State,
            ack_nr: 9.into(),
            wnd_size: 1 << 20,
            extensions: crate::raw::Extensions {
                selective_ack: crate::raw::selective_ack::SelectiveAck::new_test(0..sacked),
                ..Default::default()
            },
            ..Default::default()
        };
        let result = segs.remove_up_to_ack(now, &header);
        let mut cc = Ledbat::new(500, LedbatParams::default());
        cc.set_remote_window(usize::MAX);
        let mut recovery = Recovery::new();
        recovery.on_ack(
            &header,
            &result,
            &mut segs,
            &mut cc,
            super::AckContext {
                last_sent_seq_nr: 17.into(),
                next_seq_nr: 18.into(),
                now,
                rtt: Duration::from_millis(50),
                stats: &stats,
            },
        );
        recovery.is_recovering()
    }

    // libtorrent v2.0.15 utp_stream.cpp:1314: three SACKed packets past a
    // hole are reordering; a fourth makes it a loss.
    #[test]
    fn a_hole_is_lost_only_with_more_than_three_sacked_after_it() {
        assert!(!one_sack_past_the_first(3));
        assert!(one_sack_past_the_first(4));
    }

    // A DATA packet, or an ACK that moves forward, repeats nothing.
    #[test]
    fn only_a_repeated_state_ack_counts_as_a_duplicate() {
        let stats = UtpStats::default();
        let header = |htype| UtpHeader {
            htype,
            ack_nr: 9.into(),
            extensions: crate::raw::Extensions {
                selective_ack: crate::raw::selective_ack::SelectiveAck::new_test([0]),
                ..Default::default()
            },
            ..Default::default()
        };
        let none = OnAckResult::default();
        let advanced = OnAckResult {
            acked_segments_count: 1,
            ..Default::default()
        };
        assert_eq!(
            super::count_sack_duplicates(&header(Type::State), &none, 1, &stats),
            2
        );
        assert_eq!(
            super::count_sack_duplicates(&header(Type::Data), &none, 1, &stats),
            1
        );
        assert_eq!(
            super::count_sack_duplicates(&header(Type::State), &advanced, 2, &stats),
            0
        );
    }

    // A SACK naming more than three packets past a hole marks it lost even
    // when the cumulative ACK moved with it, as libtorrent reads every SACK:
    // with many holes in one window, each new hole is seen on the ACK that
    // fills the one before it.
    #[test]
    fn a_sack_past_a_new_hole_counts_when_the_ack_moves_too() {
        let stats = UtpStats::default();
        let advanced = OnAckResult {
            acked_segments_count: 1,
            ..Default::default()
        };
        let sack = |bits: std::ops::Range<usize>| UtpHeader {
            htype: Type::State,
            ack_nr: 9.into(),
            extensions: crate::raw::Extensions {
                selective_ack: crate::raw::selective_ack::SelectiveAck::new_test(bits),
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(
            super::count_sack_duplicates(&sack(0..4), &advanced, 0, &stats),
            crate::constants::SACK_DUP_THRESH
        );
        assert_eq!(
            super::count_sack_duplicates(&sack(0..3), &advanced, 2, &stats),
            0
        );
    }

    // The ACK that ends a recovery may already name more than three packets
    // past a new hole. That hole is lost on that ACK: it may be the last
    // the sender hears before its timer.
    #[test]
    fn the_ack_that_ends_a_recovery_is_read_for_a_new_hole() {
        let stats = UtpStats::default();
        let now = Instant::now();
        let mut segs = Segments::new(10.into());
        for _ in 0..12 {
            assert!(segs.enqueue(500, false));
        }
        for mut item in segs.iter_mut_for_sending(None) {
            item.on_sent(now, &stats);
        }
        let mut cc = Ledbat::new(500, LedbatParams::default());
        cc.set_remote_window(usize::MAX);
        let mut recovery = Recovery::new();
        let mut ack = |ack_nr: u16, last_sent_seq_nr: u16, recovery: &mut Recovery| {
            let header = UtpHeader {
                htype: Type::State,
                ack_nr: ack_nr.into(),
                wnd_size: 1 << 20,
                extensions: crate::raw::Extensions {
                    selective_ack: crate::raw::selective_ack::SelectiveAck::new_test(0..4),
                    ..Default::default()
                },
                ..Default::default()
            };
            let result = segs.remove_up_to_ack(now, &header);
            recovery.on_ack(
                &header,
                &result,
                &mut segs,
                &mut cc,
                super::AckContext {
                    last_sent_seq_nr: last_sent_seq_nr.into(),
                    next_seq_nr: (last_sent_seq_nr + 1).into(),
                    now,
                    rtt: Duration::from_millis(50),
                    stats: &stats,
                },
            );
        };

        // 10 to 14 are out; 10 is lost and 11 to 14 arrive.
        ack(9, 14, &mut recovery);
        assert!(recovery.is_recovering());

        // 15 to 21 went out since. The ACK for 10 to 15 passes the recovery
        // point, and its SACK names 17 to 20 past a new hole, 16.
        ack(15, 21, &mut recovery);
        assert!(recovery.is_recovering(), "{recovery:?}");
        assert_eq!(stats.recovery_enter_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_lost_packet_cuts_the_window() {
        let (before, after, recovering) = lose_the_first(false);
        assert!(recovering);
        assert_eq!(after, before / 2);
    }

    #[test]
    fn a_lost_mtu_probe_does_not_cut_the_window() {
        let (before, after, recovering) = lose_the_first(true);
        assert!(recovering);
        assert_eq!(after, before);
    }
}
