// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What held each stream's next send. A stream keeps the time spent in
//! each [`Limit`] and hands a [`LimitSample`] to the installed sink once per
//! second of activity and once when it ends. Streams are numbered in open
//! order; a sample carries no wire id or path identity. With no sink
//! installed a stream holds no record and pays one branch per decision.
use std::{
    fmt,
    sync::{
        OnceLock,
        atomic::{AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

/// Receives every [`LimitSample`]. Installed once per process.
pub type LimitSink = Box<dyn Fn(&LimitSample) + Send + Sync>;

static SINK: OnceLock<LimitSink> = OnceLock::new();
static OPENED: AtomicU32 = AtomicU32::new(0);
// The first stream's open, so samples of different streams line up.
static EPOCH: OnceLock<Instant> = OnceLock::new();
const REPORT: Duration = Duration::from_secs(1);

/// Install the sink for send-limit samples. Streams opened before this
/// call are not sampled. Returns the sink back when one is installed.
pub fn set_limit_sink(sink: LimitSink) -> Result<(), LimitSink> {
    SINK.set(sink)
}

/// What held a stream's next send.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Hash)]
pub enum Limit {
    /// The application has queued nothing.
    App,
    /// The peer has not answered the SYN.
    Opening,
    /// The peer choked the stream.
    Choke,
    /// The path controller's cap on bytes in flight is reached.
    Window,
    /// The peer accepts no sequence further past its lowest missing one.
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
    /// A silent path admits only its next probe.
    Probe,
    /// A packet was admitted.
    Sending,
}

impl Limit {
    pub const COUNT: usize = Limit::Sending as usize + 1;
    pub const ALL: [Limit; Limit::COUNT] = [
        Limit::App,
        Limit::Opening,
        Limit::Choke,
        Limit::Window,
        Limit::Ring,
        Limit::Path,
        Limit::Receipts,
        Limit::Local,
        Limit::Lease,
        Limit::Tied,
        Limit::Probe,
        Limit::Sending,
    ];

    /// Display name only.
    pub const fn name(self) -> &'static str {
        match self {
            Limit::App => "app",
            Limit::Opening => "opening",
            Limit::Choke => "choke",
            Limit::Window => "window",
            Limit::Ring => "ring",
            Limit::Path => "path",
            Limit::Receipts => "receipts",
            Limit::Local => "local",
            Limit::Lease => "lease",
            Limit::Tied => "tied",
            Limit::Probe => "probe",
            Limit::Sending => "sending",
        }
    }
}

/// The sender's window at a sample.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct WindowSample {
    /// The path controller's cap on bytes in flight.
    pub cap: u64,
    /// Bytes in flight.
    pub flight: u64,
    /// Sequences the peer accepts past its lowest missing one.
    pub span: u32,
    pub smoothed_rtt: Option<Duration>,
    pub min_rtt: Option<Duration>,
    pub rto: Duration,
    /// The peer's ACK delay.
    pub ack_wait: Option<Duration>,
}

/// One hop meter at a sample.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct MeterSample {
    /// Bytes per second.
    pub rate: u64,
    pub loss: bool,
    /// Bytes per second.
    pub ceiling: u64,
    /// The ceiling is the hop's tunnel-build bandwidth grant.
    pub granted: bool,
    pub phase: Phase,
}

/// Where a hop meter's controller is.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Phase {
    /// Doubling until the rate stops growing.
    #[default]
    Startup,
    /// Draining the queue start-up built.
    Drain,
    /// Cycling its gain around the measured rate.
    Cycle,
}

impl Phase {
    /// Display name only.
    pub const fn name(self) -> &'static str {
        match self {
            Phase::Startup => "startup",
            Phase::Drain => "drain",
            Phase::Cycle => "cycle",
        }
    }
}

/// The outbound tunnel's and the remote lease's meters.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct MeterPair {
    pub local: MeterSample,
    pub lease: MeterSample,
}

/// One stream's send limits over an interval.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LimitSample {
    /// Open-order ordinal within the process.
    pub stream: u32,
    /// Since the first sampled stream opened.
    pub at: Duration,
    /// Since this stream opened.
    pub age: Duration,
    /// The stream ended with this sample.
    pub end: bool,
    /// Time each limit held the stream in the interval, by [`Limit`].
    pub spent: [Duration; Limit::COUNT],
    pub sent: u32,
    pub resent: u32,
    /// Packets heard from the peer.
    pub heard: u32,
    /// Of those, packets that acknowledged new data.
    pub advanced: u32,
    pub window: WindowSample,
    /// Absent when the stream has no path.
    pub meters: Option<MeterPair>,
    /// Changes of outbound tunnel.
    pub via_moves: u32,
    /// Changes of remote lease.
    pub lease_moves: u32,
}

impl LimitSample {
    pub fn spent(&self, limit: Limit) -> Duration {
        self.spent[limit as usize]
    }

    /// The limit that held the stream longest in the interval; the first
    /// in [`Limit::ALL`] order on a tie.
    pub fn bound(&self) -> Limit {
        Limit::ALL
            .into_iter()
            .rev()
            .max_by_key(|&limit| self.spent(limit))
            .unwrap_or(Limit::App)
    }
}

impl fmt::Display for LimitSample {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ms = |d: Option<Duration>| d.map_or(0, |d| d.as_millis());
        let w = self.window;
        let m = self.meters.unwrap_or_default();
        write!(
            f,
            "limits stream={} at_ms={} t_ms={} end={} sent={} resent={} heard={} advanced={} cap_B={} flight_B={} span={} srtt_ms={} min_rtt_ms={} rto_ms={} ack_wait_ms={} local_Bps={} local_cap_Bps={} granted={} local_loss={} via_moves={} lease_moves={} lease_Bps={} lease_loss={}",
            self.stream,
            self.at.as_millis(),
            self.age.as_millis(),
            self.end,
            self.sent,
            self.resent,
            self.heard,
            self.advanced,
            w.cap,
            w.flight,
            w.span,
            ms(w.smoothed_rtt),
            ms(w.min_rtt),
            w.rto.as_millis(),
            ms(w.ack_wait),
            m.local.rate,
            m.local.ceiling,
            m.local.granted,
            m.local.loss,
            self.via_moves,
            self.lease_moves,
            m.lease.rate,
            m.lease.loss,
        )?;
        write!(
            f,
            " local_phase={} lease_phase={} bound={}",
            m.local.phase.name(),
            m.lease.phase.name(),
            self.bound().name()
        )?;
        for limit in Limit::ALL {
            let spent = self.spent(limit);
            if !spent.is_zero() {
                write!(f, " {}_ms={}", limit.name(), spent.as_millis())?;
            }
        }
        Ok(())
    }
}

pub(super) struct Limits {
    stream: u32,
    state: Limit,
    since: Instant,
    start: Instant,
    reported: Instant,
    spent: [Duration; Limit::COUNT],
    sent: u32,
    resent: u32,
    heard: u32,
    advanced: u32,
    path: [u32; 2],
    moves: [u32; 2],
}

impl Limits {
    pub fn new(now: Instant) -> Option<Box<Self>> {
        SINK.get().map(|_| Box::new(Self::started(now)))
    }

    fn started(now: Instant) -> Self {
        EPOCH.get_or_init(|| now);
        Self {
            stream: OPENED.fetch_add(1, Ordering::Relaxed),
            state: Limit::App,
            since: now,
            start: now,
            reported: now,
            spent: [Duration::ZERO; Limit::COUNT],
            sent: 0,
            resent: 0,
            heard: 0,
            advanced: 0,
            path: [0; 2],
            moves: [0; 2],
        }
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

    pub fn end(&mut self, window: WindowSample) {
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

    pub fn report(
        &mut self,
        now: Instant,
        window: WindowSample,
        meters: Option<MeterPair>,
        end: bool,
    ) {
        let sample = self.sample(now, window, meters, end);
        if let Some(sink) = SINK.get() {
            sink(&sample);
        }
    }

    fn sample(
        &mut self,
        now: Instant,
        window: WindowSample,
        meters: Option<MeterPair>,
        end: bool,
    ) -> LimitSample {
        self.set(self.state, now);
        let sample = LimitSample {
            stream: self.stream,
            at: EPOCH.get().map_or(Duration::ZERO, |epoch| {
                now.saturating_duration_since(*epoch)
            }),
            age: now.saturating_duration_since(self.start),
            end,
            spent: self.spent,
            sent: self.sent,
            resent: self.resent,
            heard: self.heard,
            advanced: self.advanced,
            window,
            meters,
            via_moves: self.moves[0],
            lease_moves: self.moves[1],
        };
        self.spent = [Duration::ZERO; Limit::COUNT];
        self.sent = 0;
        self.resent = 0;
        self.heard = 0;
        self.advanced = 0;
        self.moves = [0; 2];
        self.reported = now;
        sample
    }
}

#[test]
fn time_is_charged_to_the_state_that_held_it() {
    let now = Instant::now();
    let mut limits = Limits::started(now);
    limits.set(Limit::Window, now + Duration::from_millis(5));
    limits.sent(now + Duration::from_millis(25), false);
    limits.set(Limit::Lease, now + Duration::from_millis(26));
    limits.set(Limit::Lease, now + Duration::from_millis(40));
    limits.track(Some([3, 7]));
    limits.track(Some([4, 7]));
    limits.heard();
    assert!(!limits.due(now + Duration::from_millis(999)));
    assert!(limits.due(now + REPORT));
    let sample = limits.sample(now + REPORT, WindowSample::default(), None, false);
    assert_eq!(sample.spent(Limit::App), Duration::from_millis(5));
    assert_eq!(sample.spent(Limit::Window), Duration::from_millis(20));
    assert_eq!(sample.spent(Limit::Sending), Duration::from_millis(1));
    assert_eq!(
        sample.spent(Limit::Lease),
        REPORT - Duration::from_millis(26)
    );
    assert_eq!((sample.sent, sample.resent, sample.heard), (1, 0, 1));
    assert_eq!((sample.via_moves, sample.lease_moves), (1, 0));
    assert_eq!(sample.age, REPORT);
    assert!(!sample.end);
    assert_eq!(sample.bound(), Limit::Lease);
    let next = limits.sample(now + REPORT, WindowSample::default(), None, true);
    assert!(next.spent.iter().all(Duration::is_zero));
    // Nothing held it: the tie goes to the first limit.
    assert_eq!(next.bound(), Limit::App);
    assert_eq!((next.sent, next.heard, next.via_moves), (0, 0, 0));
    assert!(next.end);
    assert_eq!(limits.reported, now + REPORT);
}

#[test]
fn every_limit_has_its_own_slot_and_name() {
    for (slot, limit) in Limit::ALL.into_iter().enumerate() {
        assert_eq!(limit as usize, slot);
    }
    let names: std::collections::HashSet<_> = Limit::ALL.map(Limit::name).into();
    assert_eq!(names.len(), Limit::COUNT);
}
