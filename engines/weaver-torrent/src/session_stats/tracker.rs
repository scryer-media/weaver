// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a session asked of its trackers, counted as each request ends.
//!
//! A count is one relaxed atomic add, in an array indexed by small enums.
//! Nothing here names a tracker: the counts are of the session as a whole.

use std::time::Duration;

use serde::Serialize;

use super::swarm::{Tally, add, counted, read};
use super::webrtc::{WebRtcFamily, WebRtcMetric};

counted! {
    /// How a tracker is spoken to.
    TrackerKind {
        Http => "http",
        Udp => "udp",
        WebSocket => "websocket",
    }
}

counted! {
    /// The event an announce carried.
    AnnounceEvent {
        /// A regular announce, with no event.
        Periodic => "periodic",
        Started => "started",
        Completed => "completed",
        Stopped => "stopped",
        /// BEP 21: every wanted piece is here and the torrent is no seed.
        Paused => "paused",
    }
}

counted! {
    /// How a request to a tracker ended.
    TrackerResult {
        Ok => "ok",
        /// No answer in the time a request is given.
        Timeout => "timeout",
        /// The tracker answered with a failure of its own.
        Refused => "refused",
        /// The tracker answered with something that does not parse.
        BadReply => "bad_reply",
        /// No address of the tracker is of a family the session connects
        /// over, so nothing was sent.
        Skipped => "skipped",
        /// Anything else: no route, a refused connection, a failed lookup,
        /// a filtered address, an HTTP status that is no answer.
        Error => "error",
    }
}

counted! {
    /// Socket-level activity, separate from per-hash announce results.
    WebSocketEvent {
        Dial => "connect_attempts",
        Open => "upgrades",
        Ping => "pings",
        Silent => "ping_timeouts",
        Closed => "remote_closes",
        Timeout => "timeouts",
        Unreadable => "unreadable_closes",
        Http => "http_refusals",
        Upgrade => "upgrade_refusals",
        Reach => "route_failures",
        Connect => "connect_failures",
        Budget => "budget_failures",
        /// A socket ended with nothing left on it, or by its session or
        /// route, with no failure.
        Orderly => "orderly_ends",
        InvalidSdp => "invalid_sdp",
        /// An offer for a peer the endpoint does not permit a setup with.
        OfferNoPermit => "offers_skipped_no_permit",
        /// An offer while the endpoint has no room for another setup.
        OfferNoCapacity => "offers_skipped_no_capacity",
        /// An offer for a torrent that wants no more peers.
        OfferUnwanted => "offers_skipped_no_peers_wanted",
        AnswerQueueFull => "answer_queue_full",
    }
}

impl WebSocketEvent {
    /// Its diagnostic key.
    pub const fn key(self) -> &'static str {
        match self {
            Self::Dial => "tracker_connect_attempts",
            Self::Open => "tracker_upgrades",
            Self::Ping => "tracker_pings",
            Self::Silent => "tracker_ping_timeouts",
            Self::Closed => "tracker_remote_closes",
            Self::Timeout => "tracker_timeouts",
            Self::Unreadable => "tracker_unreadable_closes",
            Self::Http => "tracker_http_refusals",
            Self::Upgrade => "tracker_upgrade_refusals",
            Self::Reach => "tracker_route_failures",
            Self::Connect => "tracker_connect_failures",
            Self::Budget => "tracker_budget_failures",
            Self::Orderly => "tracker_orderly_ends",
            Self::InvalidSdp => "tracker_invalid_sdp",
            Self::OfferNoPermit => "tracker_offers_skipped_no_permit",
            Self::OfferNoCapacity => "tracker_offers_skipped_no_capacity",
            Self::OfferUnwanted => "tracker_offers_skipped_no_peers_wanted",
            Self::AnswerQueueFull => "tracker_answer_queue_full",
        }
    }
}

/// The tracker counts of one session, over every torrent on it.
#[derive(Debug, Default)]
pub struct TrackerStats {
    announces: [[Tally<{ TrackerResult::COUNT }>; AnnounceEvent::COUNT]; TrackerKind::COUNT],
    announce_nanos: Tally<{ TrackerKind::COUNT }>,
    peers: Tally<{ TrackerKind::COUNT }>,
    unassigned_refusals: Tally<1>,
    unreadable_messages: Tally<1>,
    websocket: Tally<{ WebSocketEvent::COUNT }>,
}

fn nanos(took: Duration) -> u64 {
    u64::try_from(took.as_nanos()).unwrap_or(u64::MAX)
}

impl TrackerStats {
    /// An announce to one tracker ended after `took`, naming `peers` peers.
    pub fn announced(
        &self,
        kind: TrackerKind,
        event: AnnounceEvent,
        result: TrackerResult,
        took: Duration,
        peers: usize,
    ) {
        add(
            &self.announces[kind as usize][event as usize],
            result as usize,
            1,
        );
        add(&self.announce_nanos, kind as usize, nanos(took));
        add(&self.peers, kind as usize, peers as u64);
    }

    /// A WebSocket failure without a hash is not an announce outcome.
    pub(crate) fn unassigned_refusal(&self) {
        add(&self.unassigned_refusals, 0, 1);
    }

    pub(crate) fn unreadable_message(&self) {
        add(&self.unreadable_messages, 0, 1);
    }

    pub(crate) fn websocket(&self, event: WebSocketEvent) {
        add(&self.websocket, event as usize, 1);
    }

    pub fn snapshot(&self) -> TrackerSnapshot {
        TrackerSnapshot {
            announces: self.announces.each_ref().map(|by| by.each_ref().map(read)),
            announce_nanos: read(&self.announce_nanos),
            peers: read(&self.peers),
            unassigned_refusals: read(&self.unassigned_refusals)[0],
            unreadable_messages: read(&self.unreadable_messages)[0],
            websocket: read(&self.websocket),
        }
    }
}

/// [`TrackerStats`] as read at one moment. Each array is indexed by the
/// enums named, in the order given.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct TrackerSnapshot {
    /// By [`TrackerKind`], [`AnnounceEvent`], then [`TrackerResult`].
    pub announces: [[[u64; TrackerResult::COUNT]; AnnounceEvent::COUNT]; TrackerKind::COUNT],
    /// The time the announces that ended took, by [`TrackerKind`].
    pub announce_nanos: [u64; TrackerKind::COUNT],
    /// The peers accepted announces named, by [`TrackerKind`].
    pub peers: [u64; TrackerKind::COUNT],
    /// WebSocket refusals that did not identify a torrent.
    pub unassigned_refusals: u64,
    /// WebSocket messages the tracker protocol could not decode.
    pub unreadable_messages: u64,
    /// By [`WebSocketEvent`], with no URL, status text or remote identifiers.
    pub websocket: [u64; WebSocketEvent::COUNT],
}

impl TrackerSnapshot {
    /// The WebSocket tracker counts as exported metrics.
    pub fn websocket_metrics(&self) -> impl Iterator<Item = (WebRtcMetric, u64)> + '_ {
        let series = |key: &'static str, label: &'static str| {
            WebRtcMetric::Series(key, WebRtcFamily::TrackerSocket(label))
        };
        WebSocketEvent::ALL
            .iter()
            .map(move |event| {
                (
                    series(event.key(), event.as_str()),
                    self.websocket[*event as usize],
                )
            })
            .chain([
                (
                    series("unreadable_messages", "unreadable_messages"),
                    self.unreadable_messages,
                ),
                (
                    series("unassigned_refusals", "unassigned_refusals"),
                    self.unassigned_refusals,
                ),
            ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_announce_is_counted_under_its_kind_event_and_result() {
        let stats = TrackerStats::default();
        stats.announced(
            TrackerKind::Udp,
            AnnounceEvent::Started,
            TrackerResult::Ok,
            Duration::from_millis(250),
            40,
        );
        stats.announced(
            TrackerKind::Udp,
            AnnounceEvent::Periodic,
            TrackerResult::Timeout,
            Duration::from_secs(30),
            0,
        );

        let read = stats.snapshot();
        let udp = TrackerKind::Udp as usize;
        assert_eq!(
            read.announces[udp][AnnounceEvent::Started as usize][TrackerResult::Ok as usize],
            1
        );
        assert_eq!(
            read.announces[udp][AnnounceEvent::Periodic as usize][TrackerResult::Timeout as usize],
            1
        );
        assert_eq!(
            read.announces
                .as_flattened()
                .as_flattened()
                .iter()
                .sum::<u64>(),
            2
        );
        assert_eq!(read.announce_nanos[udp], 30_250_000_000);
        assert_eq!(read.peers, [0, 40, 0]);
    }
}
