// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What held each stream's next send, when `WEAVER_I2P_TRACE_LIMITS=1`.
//! Each stream keeps the time spent in each state and prints one line per
//! second of activity and one when it ends. Streams are numbered in open
//! order; no wire id or path identity is printed. Off, a stream holds no
//! record and pays one branch per decision.
use std::{
    sync::{
        LazyLock,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

static ON: LazyLock<bool> =
    LazyLock::new(|| std::env::var("WEAVER_I2P_TRACE_LIMITS").as_deref() == Ok("1"));
static OPENED: AtomicU32 = AtomicU32::new(0);
// The first stream's open, so lines of different streams line up.
static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
const REPORT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Limit {
    /// The application has queued nothing.
    App,
    /// The peer has not answered the SYN.
    Opening,
    /// The peer choked the stream.
    Choke,
    /// The congestion window is full.
    Window,
    /// The ring of unacknowledged sequence numbers is full.
    Ring,
    /// No usable outbound tunnel or lease.
    Path,
    /// The dispatch queue to the tunnel layer is full.
    Receipts,
    /// The outbound tunnel's meter.
    Local,
    /// The remote lease's meter.
    Lease,
    /// Both meters at once.
    Tied,
    /// A meter waits for an answer before it sends again.
    Probe,
    /// A packet was admitted.
    Sending,
}

const STATES: usize = Limit::Sending as usize + 1;
const NAMES: [&str; STATES] = [
    "app", "opening", "choke", "window", "ring", "path", "receipts", "local", "lease", "tied",
    "probe", "sending",
];

/// The sender's state at a report: congestion window, packets in flight,
/// slow-start threshold, and smoothed round trip, shortest round trip,
/// retransmission timer and the peer's ACK wait in milliseconds.
pub(super) type WindowView = [u64; 7];
/// Each meter's rate and ceiling in bytes per second, whether it is in
/// loss and whether its ceiling is a hop's bandwidth grant.
pub(super) type MeterView = Option<[(u64, bool, u64, bool); 2]>;

pub(super) struct Limits {
    stream: u32,
    state: Limit,
    since: Instant,
    start: Instant,
    reported: Instant,
    spent: [Duration; STATES],
    sent: u32,
    resent: u32,
    heard: u32,
    advanced: u32,
    path: [u32; 2],
    moves: [u32; 2],
}

impl Limits {
    pub fn new(now: Instant) -> Option<Box<Self>> {
        ON.then(|| {
            EPOCH.get_or_init(|| now);
            Box::new(Self {
                stream: OPENED.fetch_add(1, Ordering::Relaxed),
                state: Limit::App,
                since: now,
                start: now,
                reported: now,
                spent: [Duration::ZERO; STATES],
                sent: 0,
                resent: 0,
                heard: 0,
                advanced: 0,
                path: [0; 2],
                moves: [0; 2],
            })
        })
    }

    pub fn set(&mut self, state: Limit, now: Instant) {
        let elapsed = now.saturating_duration_since(self.since);
        self.spent[self.state as usize] += elapsed;
        self.since = now;
        self.state = state;
    }

    pub fn sent(&mut self, now: Instant, repair: bool) {
        self.set(Limit::Sending, now);
        if repair {
            self.resent += 1;
        } else {
            self.sent += 1;
        }
    }

    /// When the stream last changed state.
    pub fn last(&self) -> Instant {
        self.since
    }

    pub fn end(&mut self, window: WindowView) {
        self.report(self.since, window, None, true);
    }

    /// Count each change of outbound tunnel or lease since the last.
    pub fn track(&mut self, path: Option<[u32; 2]>) {
        let Some(path) = path else { return };
        for side in 0..2 {
            if path[side] != self.path[side] {
                self.moves[side] += u32::from(self.path[side] != 0);
                self.path[side] = path[side];
            }
        }
    }

    /// A packet arrived from the peer.
    pub fn heard(&mut self) {
        self.heard += 1;
    }

    /// An arrival acknowledged new data.
    pub fn advanced(&mut self) {
        self.advanced += 1;
    }

    pub fn due(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.reported) >= REPORT
    }

    pub fn report(&mut self, now: Instant, window: WindowView, meters: MeterView, end: bool) {
        self.set(self.state, now);
        let [cwnd, flight, threshold, srtt, min_rtt, rto, ack_wait] = window;
        let [
            (local, local_loss, local_cap, granted),
            (lease, lease_loss, ..),
        ] = meters.unwrap_or_default();
        let [via_moves, lease_moves] = self.moves;
        let spent = NAMES
            .iter()
            .zip(self.spent)
            .filter(|(_, spent)| !spent.is_zero())
            .map(|(name, spent)| format!(" {name}_ms={}", spent.as_millis()))
            .collect::<String>();
        eprintln!(
            "limits stream={} at_ms={} t_ms={} end={end} sent={} resent={} heard={} advanced={} cwnd={cwnd} flight={flight} threshold={threshold} srtt_ms={srtt} min_rtt_ms={min_rtt} rto_ms={rto} ack_wait_ms={ack_wait} local_Bps={local} local_cap_Bps={local_cap} granted={granted} local_loss={local_loss} via_moves={via_moves} lease_moves={lease_moves} lease_Bps={lease} lease_loss={lease_loss}{spent}",
            self.stream,
            EPOCH
                .get()
                .map_or(0, |epoch| now.saturating_duration_since(*epoch).as_millis()),
            now.saturating_duration_since(self.start).as_millis(),
            self.sent,
            self.resent,
            self.heard,
            self.advanced,
        );
        self.spent = [Duration::ZERO; STATES];
        self.sent = 0;
        self.resent = 0;
        self.heard = 0;
        self.advanced = 0;
        self.moves = [0; 2];
        self.reported = now;
    }
}

#[test]
fn time_is_charged_to_the_state_that_held_it() {
    let now = Instant::now();
    let mut limits = Limits {
        stream: 0,
        state: Limit::App,
        since: now,
        start: now,
        reported: now,
        spent: [Duration::ZERO; STATES],
        sent: 0,
        resent: 0,
        heard: 0,
        advanced: 0,
        path: [0; 2],
        moves: [0; 2],
    };
    limits.set(Limit::Window, now + Duration::from_millis(5));
    limits.sent(now + Duration::from_millis(25), false);
    limits.set(Limit::Lease, now + Duration::from_millis(26));
    limits.set(Limit::Lease, now + Duration::from_millis(40));
    assert_eq!(limits.spent[Limit::App as usize], Duration::from_millis(5));
    assert_eq!(
        limits.spent[Limit::Window as usize],
        Duration::from_millis(20)
    );
    assert_eq!(
        limits.spent[Limit::Sending as usize],
        Duration::from_millis(1)
    );
    assert_eq!(
        limits.spent[Limit::Lease as usize],
        Duration::from_millis(14)
    );
    assert_eq!(limits.sent, 1);
    assert!(!limits.due(now + Duration::from_millis(999)));
    assert!(limits.due(now + REPORT));
    limits.report(now + REPORT, [0; 7], None, false);
    assert!(limits.spent.iter().all(Duration::is_zero));
    assert_eq!(limits.reported, now + REPORT);
}
