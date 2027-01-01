// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Data used per day, per consumer.
//!
//! The download path already counts what each server fetched and what each
//! category received, in relaxed atomics. This ledger never touches that
//! path: a recorder reads those running totals every few seconds, keeps the
//! difference since its last reading against the host's local date, and a
//! flush adds the differences to one row per day and consumer. A lost last
//! batch costs a few seconds of counts, never a double count.
//!
//! The same reading carries the job counters the exporter already keeps
//! (jobs finished and repaired, each stage's timed runs) and each torrent's
//! seeding ledger as the torrent service last published it, so those too
//! are kept per day.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::StoreFault;

use chrono::{Datelike, Days, Local, NaiveDate, TimeZone};

use crate::StateError;
use crate::jobs::job_failure::{JobFailureCode, StoredFailureCause};
use crate::jobs::model::HistoryStatus;
use crate::operations::instrumentation::JobStageKind;
use crate::persistence::Database;
use crate::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};
use crate::torrents::metrics::LedgerTotals;

#[cfg(test)]
mod tests;

/// How often the recorder reads the counters and writes what moved.
pub const USAGE_FLUSH_INTERVAL_SECS: u64 = 5;
/// Daily rows older than this many days fold into one row per consumer.
pub const USAGE_RETENTION_DAYS: u64 = 400;
/// The most down time one reading may add. A host that slept, or a clock
/// stepped forward, would otherwise land the whole gap on one day.
pub const USAGE_MAX_DOWN_STEP_SECS: i64 = 60;
/// The day a consumer's folded older rows are kept under. It sorts before
/// every real date, so a range with a start never reads it.
const EARLIER_DAY: &str = "0000-00-00";
const DAY_FORMAT: &str = "%Y-%m-%d";
pub use weaver_server_base::operations::usage_history::{
    REMOVED_SERVER_ID_PREFIX, UsageConsumerKind,
};

/// The ids a [`UsageConsumerKind::Job`] row is kept under.
pub const JOBS_FINISHED: &str = "finished";
pub const JOBS_REPAIRED: &str = "repaired";

/// What one consumer used over some span.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageCounts {
    /// Downloaded: body bytes for a server or category, bytes from peers for
    /// a torrent or tracker.
    pub bytes: u64,
    pub articles_tried: u64,
    pub articles_succeeded: u64,
    pub down_seconds: u64,
    /// Sent to peers, for a torrent or tracker.
    pub bytes_uploaded: u64,
    /// Jobs for a job row, timed runs for a stage.
    pub events: u64,
    /// A stage's time, or a torrent's or tracker's seeding time, in
    /// milliseconds; torrents seeding at once each add their own.
    pub duration_ms: u64,
}

impl UsageCounts {
    pub fn add(&mut self, other: &Self) {
        self.bytes = self.bytes.saturating_add(other.bytes);
        self.articles_tried = self.articles_tried.saturating_add(other.articles_tried);
        self.articles_succeeded = self
            .articles_succeeded
            .saturating_add(other.articles_succeeded);
        self.down_seconds = self.down_seconds.saturating_add(other.down_seconds);
        self.bytes_uploaded = self.bytes_uploaded.saturating_add(other.bytes_uploaded);
        self.events = self.events.saturating_add(other.events);
        self.duration_ms = self.duration_ms.saturating_add(other.duration_ms);
    }

    pub const fn is_zero(&self) -> bool {
        self.bytes == 0
            && self.articles_tried == 0
            && self.articles_succeeded == 0
            && self.down_seconds == 0
            && self.bytes_uploaded == 0
            && self.events == 0
            && self.duration_ms == 0
    }
}

/// One consumer's use on one local date.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageDayRow {
    /// `None` for the folded row of days past retention.
    pub day: Option<NaiveDate>,
    pub kind: UsageConsumerKind,
    pub consumer_id: String,
    pub counts: UsageCounts,
}

/// A consumer's whole kept history, summed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageConsumerTotal {
    pub kind: UsageConsumerKind,
    pub consumer_id: String,
    pub counts: UsageCounts,
}

/// A removed server whose rows are kept until its quota's next reset after
/// the removal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedServerUsage {
    /// The server consumer id its rows are kept under.
    pub consumer_id: String,
    /// The id the server had.
    pub server_id: u32,
    /// The server's name when it was removed.
    pub host: String,
    /// When the rows go, in epoch seconds.
    pub remove_at_epoch_sec: i64,
}

/// Finished jobs by how they ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FinishedJobCounts {
    pub complete: u32,
    pub partial: u32,
    pub failed: u32,
}

// ---------------------------------------------------------------------------
// Ranges
// ---------------------------------------------------------------------------

/// A span of local dates a reader asks about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsagePeriod {
    Today,
    /// Monday to today.
    Week,
    Month,
    Year,
    All,
    /// Both ends included.
    Custom {
        from: NaiveDate,
        to: NaiveDate,
    },
}

/// The first and last date of `period`, both included. `None` as the first
/// date is every kept day.
pub fn period_bounds(period: UsagePeriod, today: NaiveDate) -> (Option<NaiveDate>, NaiveDate) {
    match period {
        UsagePeriod::Today => (Some(today), today),
        UsagePeriod::Week => (Some(week_start(today)), today),
        UsagePeriod::Month => (today.with_day(1), today),
        UsagePeriod::Year => (today.with_ordinal(1), today),
        UsagePeriod::All => (None, today),
        UsagePeriod::Custom { from, to } => {
            if from <= to {
                (Some(from), to)
            } else {
                (Some(to), from)
            }
        }
    }
}

pub fn week_start(today: NaiveDate) -> NaiveDate {
    today
        .checked_sub_days(Days::new(u64::from(today.weekday().num_days_from_monday())))
        .unwrap_or(today)
}

/// The seconds a local date really has: 86,400, or an hour either way on
/// the days the clocks change.
pub fn seconds_in_day(day: NaiveDate) -> u64 {
    let start = |date: NaiveDate| {
        date.and_hms_opt(0, 0, 0)
            .and_then(|midnight| Local.from_local_datetime(&midnight).earliest())
            .map(|moment| moment.timestamp())
    };
    match (start(day), day.succ_opt().and_then(start)) {
        (Some(from), Some(to)) if to > from => u64::try_from(to - from).unwrap_or(86_400),
        _ => 86_400,
    }
}

fn retention_cutoff(today: NaiveDate) -> NaiveDate {
    today
        .checked_sub_days(Days::new(USAGE_RETENTION_DAYS))
        .unwrap_or(today)
}

/// One consumer's use over each standard span and the asked range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageConsumerSummary {
    pub kind: UsageConsumerKind,
    pub consumer_id: String,
    pub today: UsageCounts,
    pub week: UsageCounts,
    pub month: UsageCounts,
    pub year: UsageCounts,
    pub all_time: UsageCounts,
    pub range: UsageCounts,
    /// Every date of the range in order, days with nothing at zero.
    pub days: Vec<(NaiveDate, UsageCounts)>,
}

impl UsageConsumerSummary {
    fn empty(kind: UsageConsumerKind, consumer_id: &str) -> Self {
        Self {
            kind,
            consumer_id: consumer_id.to_string(),
            today: UsageCounts::default(),
            week: UsageCounts::default(),
            month: UsageCounts::default(),
            year: UsageCounts::default(),
            all_time: UsageCounts::default(),
            range: UsageCounts::default(),
            days: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageSummary {
    pub today: NaiveDate,
    pub range_start: NaiveDate,
    pub range_end: NaiveDate,
    /// The sum over the consumers of `total_kind`.
    pub total: UsageConsumerSummary,
    pub consumers: Vec<UsageConsumerSummary>,
}

/// What a range read needs from the database: daily rows from this date on
/// (`None` is every kept row), and the totals over everything kept.
pub fn summary_read_from(period: UsagePeriod, today: NaiveDate) -> Option<NaiveDate> {
    let (start, _) = period_bounds(period, today);
    let start = start?;
    let year = today.with_ordinal(1).unwrap_or(today);
    Some(start.min(year).min(week_start(today)))
}

/// Sum daily rows into each consumer's standard spans and the asked range.
///
/// `rows` must cover every date from [`summary_read_from`] on; `all_time` is
/// every kept row summed per consumer. The total sums the consumers of
/// `total_kind`, so servers and categories, which count the same bytes
/// twice over, are never added together.
pub fn summarize_usage(
    rows: &[UsageDayRow],
    all_time: &[UsageConsumerTotal],
    today: NaiveDate,
    period: UsagePeriod,
    total_kind: UsageConsumerKind,
) -> UsageSummary {
    let (start, end) = period_bounds(period, today);
    let earliest = rows.iter().filter_map(|row| row.day).min();
    let range_start = start.or(earliest).unwrap_or(today).min(end);
    let week = week_start(today);
    let month = today.with_day(1).unwrap_or(today);
    let year = today.with_ordinal(1).unwrap_or(today);

    // Keyed by the kind's stored word, which orders the consumers.
    let mut consumers: BTreeMap<(&'static str, String), UsageConsumerSummary> = BTreeMap::new();
    let mut by_day: BTreeMap<(&'static str, String), BTreeMap<NaiveDate, UsageCounts>> =
        BTreeMap::new();
    for total in all_time {
        consumers
            .entry((total.kind.as_str(), total.consumer_id.clone()))
            .or_insert_with(|| UsageConsumerSummary::empty(total.kind, &total.consumer_id))
            .all_time
            .add(&total.counts);
    }
    for row in rows {
        let Some(day) = row.day else {
            // Folded days sit before every date: only a range with no start
            // reaches back to them.
            if start.is_none() {
                consumers
                    .entry((row.kind.as_str(), row.consumer_id.clone()))
                    .or_insert_with(|| UsageConsumerSummary::empty(row.kind, &row.consumer_id))
                    .range
                    .add(&row.counts);
            }
            continue;
        };
        let key = (row.kind.as_str(), row.consumer_id.clone());
        let summary = consumers
            .entry(key.clone())
            .or_insert_with(|| UsageConsumerSummary::empty(row.kind, &row.consumer_id));
        if day == today {
            summary.today.add(&row.counts);
        }
        if day >= week && day <= today {
            summary.week.add(&row.counts);
        }
        if day >= month && day <= today {
            summary.month.add(&row.counts);
        }
        if day >= year && day <= today {
            summary.year.add(&row.counts);
        }
        if day >= range_start && day <= end {
            summary.range.add(&row.counts);
            by_day
                .entry(key)
                .or_default()
                .entry(day)
                .or_default()
                .add(&row.counts);
        }
    }

    let dates: Vec<NaiveDate> = range_start
        .iter_days()
        .take_while(|day| *day <= end)
        .collect();
    let mut total = UsageConsumerSummary::empty(total_kind, "");
    total.days = dates
        .iter()
        .map(|day| (*day, UsageCounts::default()))
        .collect();
    let consumers = consumers
        .into_iter()
        .map(|(key, mut summary)| {
            let days = by_day.remove(&key).unwrap_or_default();
            summary.days = dates
                .iter()
                .map(|day| (*day, days.get(day).copied().unwrap_or_default()))
                .collect();
            if summary.kind == total_kind {
                total.today.add(&summary.today);
                total.week.add(&summary.week);
                total.month.add(&summary.month);
                total.year.add(&summary.year);
                total.all_time.add(&summary.all_time);
                total.range.add(&summary.range);
                for ((_, sum), (_, counts)) in total.days.iter_mut().zip(&summary.days) {
                    sum.add(counts);
                }
            }
            summary
        })
        .collect();

    UsageSummary {
        today,
        range_start,
        range_end: end,
        total,
        consumers,
    }
}

// ---------------------------------------------------------------------------
// Recorder
// ---------------------------------------------------------------------------

/// What a news server is in, without the moment or reason of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordedServerState {
    Healthy,
    Degraded,
    CoolingDown,
    Disabled,
}

/// What a server is doing, as the recorder sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerStateReading {
    pub state: RecordedServerState,
    /// Whether it is out of use: disabled, or cooling down after a transport
    /// fault. A short hold for capacity is not down.
    pub down: bool,
}

/// One server's running totals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerUsageReading {
    pub server_id: u32,
    /// Body bytes fetched over the server's whole kept life, when the
    /// server has a byte count to read. A missing count leaves the server's
    /// bytes where they were.
    pub bytes: Option<u64>,
    /// Article attempts that reached the server since the process started.
    pub articles_tried: u64,
    pub articles_succeeded: u64,
    pub state: Option<ServerStateReading>,
}

/// One stage's timed runs since the process started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageReading {
    pub stage: JobStageKind,
    pub runs: u64,
    pub total_ms: u64,
}

/// One torrent's seeding ledger, as the torrent service last published it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TorrentUsageReading {
    pub job_id: u64,
    /// The tracker hosts it lists, each once.
    pub trackers: Vec<String>,
    /// What its ledger held when this run took it, by an add, an import or a
    /// start: a torrent first seen counts from there.
    pub start: LedgerTotals,
    /// Over the torrent's whole kept life.
    pub now: LedgerTotals,
}

/// Every running total the ledger reads, at one moment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageReading {
    pub servers: Vec<ServerUsageReading>,
    /// Bytes per category since the process started.
    pub categories: Vec<(String, u64)>,
    /// NZB jobs finished, and of those repaired, since the process started.
    pub jobs_finished: u64,
    pub jobs_repaired: u64,
    pub stages: Vec<StageReading>,
    pub torrents: Vec<TorrentUsageReading>,
}

#[derive(Debug, Clone, Copy)]
struct ServerBaseline {
    bytes: Option<u64>,
    articles_tried: u64,
    articles_succeeded: u64,
}

/// The later of two totals of one torrent. A ledger only grows, so an older
/// reading that lands last moves nothing back.
fn furthest(one: LedgerTotals, other: LedgerTotals) -> LedgerTotals {
    LedgerTotals {
        downloaded_bytes: one.downloaded_bytes.max(other.downloaded_bytes),
        uploaded_bytes: one.uploaded_bytes.max(other.uploaded_bytes),
        seeding_seconds: one.seeding_seconds.max(other.seeding_seconds),
    }
}

#[derive(Debug, Clone, Copy)]
struct StateMark {
    state: RecordedServerState,
    down: bool,
    since_epoch_sec: i64,
}

type PendingKey = (NaiveDate, UsageConsumerKind, String);

#[derive(Debug, Default)]
struct RecorderState {
    primed: bool,
    servers: HashMap<u32, ServerBaseline>,
    categories: HashMap<String, u64>,
    jobs_finished: u64,
    jobs_repaired: u64,
    stages: HashMap<JobStageKind, (u64, u64)>,
    torrents: HashMap<u64, LedgerTotals>,
    states: HashMap<u32, StateMark>,
    last_tick_epoch_sec: Option<i64>,
    pending: HashMap<PendingKey, UsageCounts>,
    pruned_through: Option<NaiveDate>,
    /// Removed servers whose id no new server has taken yet: the consumer
    /// id what readings still show of them goes to, or `None` to drop it.
    retired: HashMap<u32, Option<String>>,
    /// Ids a new server took that no reading has shown since.
    reused: HashSet<u32>,
    /// When the kept rows of a removed server are next due to go.
    expiry: NextExpiry,
}

/// When a batch next has kept rows of removed servers to drop.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum NextExpiry {
    /// Not known, as before the saved removals are read or after a server is
    /// removed: the next batch asks, and the time is read again after it.
    #[default]
    Unknown,
    /// The earliest saved removal time, in epoch seconds, or `None` when no
    /// removed server's rows are kept.
    At(Option<i64>),
}

impl RecorderState {
    /// The consumer id a server's counts go under: its own id, the id its
    /// rows moved to once removed, or none when its rows were deleted.
    fn server_consumer(&self, server_id: u32) -> Option<String> {
        match self.retired.get(&server_id) {
            Some(kept) => kept.clone(),
            None => Some(server_id.to_string()),
        }
    }

    fn add_pending(
        &mut self,
        day: NaiveDate,
        kind: UsageConsumerKind,
        id: &str,
        counts: UsageCounts,
    ) {
        self.pending
            .entry((day, kind, id.to_string()))
            .or_default()
            .add(&counts);
    }
}

/// A batch ready to write: the rows to add, the cutoff to fold older days
/// at when the date has moved since the last batch, and, once a removed
/// server's kept rows are due or a server was removed, the moment to drop
/// the kept rows whose time is up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UsageFlush {
    pub rows: Vec<UsageDayRow>,
    pub fold_before: Option<NaiveDate>,
    /// In epoch seconds: kept rows whose removal time is at or before it go.
    pub expire_removed_at: Option<i64>,
}

impl UsageFlush {
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.fold_before.is_none() && self.expire_removed_at.is_none()
    }
}

/// How long after a failed read of the next expiry the next batch asks again.
pub const EXPIRY_RETRY_SECS: i64 = 60;

/// Turns running totals into per-day differences.
///
/// Nothing here runs on the download path: the owner calls [`observe`]
/// every few seconds with a fresh reading.
///
/// [`observe`]: UsageRecorder::observe
#[derive(Debug, Default)]
pub struct UsageRecorder {
    state: Mutex<RecorderState>,
    /// Held from a reading to its batch's write, and while a server is
    /// removed, so a batch taken before a removal is never written after it.
    writes: tokio::sync::Mutex<()>,
}

impl UsageRecorder {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RecorderState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Wait for any batch being written, and hold off the next one while
    /// the guard lives.
    pub async fn hold_writes(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.writes.lock().await
    }

    /// [`hold_writes`] for a blocking thread, so a removal can hold the
    /// writes, delete the row and retire the server in one task that runs to
    /// its end even when the request that started it goes away.
    ///
    /// [`hold_writes`]: UsageRecorder::hold_writes
    pub fn hold_writes_blocking(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.writes.blocking_lock()
    }

    /// Stop counting `server_id` as a live server, once its row is deleted.
    ///
    /// What it has waiting, and whatever later readings still show of it
    /// before the pool lets it go, goes under `kept`, the consumer id its
    /// rows moved to, or is dropped when its rows were deleted. Call it with
    /// [`hold_writes`] held across the delete.
    ///
    /// [`hold_writes`]: UsageRecorder::hold_writes
    pub fn retire_server(&self, server_id: u32, kept: Option<&str>) {
        let mut state = self.lock();
        let id = server_id.to_string();
        let waiting: Vec<PendingKey> = state
            .pending
            .keys()
            .filter(|(_, kind, consumer)| *kind == UsageConsumerKind::Server && *consumer == id)
            .cloned()
            .collect();
        for key in waiting {
            let Some(counts) = state.pending.remove(&key) else {
                continue;
            };
            if let Some(kept) = kept {
                state.add_pending(key.0, UsageConsumerKind::Server, kept, counts);
            }
        }
        state.states.remove(&server_id);
        state.retired.insert(server_id, kept.map(str::to_string));
        // Kept rows have a removal time of their own: ask with the next batch.
        if kept.is_some() {
            state.expiry = NextExpiry::Unknown;
        }
    }

    /// Note when the kept rows of a removed server are next due to go, as
    /// read from what is saved: at start-up, and after each batch that asked
    /// for an expiry. `None` means no removed server's rows are kept, and no
    /// batch asks until a server is removed. Call it with [`hold_writes`]
    /// held, so no removal lands between the read and this.
    ///
    /// [`hold_writes`]: UsageRecorder::hold_writes
    pub fn note_next_expiry(&self, remove_at_epoch_sec: Option<i64>) {
        self.lock().expiry = NextExpiry::At(remove_at_epoch_sec);
    }

    /// A read of when kept rows are next due failed: ask again with the
    /// first batch [`EXPIRY_RETRY_SECS`] after the last reading, not with
    /// every batch.
    pub fn forget_next_expiry(&self) {
        let mut state = self.lock();
        state.expiry = match state.last_tick_epoch_sec {
            Some(now) => NextExpiry::At(Some(now.saturating_add(EXPIRY_RETRY_SECS))),
            None => NextExpiry::Unknown,
        };
    }

    /// Count `server_id` as a live server again, for a new server given
    /// that id. At the next reading that shows the id, a total that carries
    /// on from the old server's counts what moved past the old baseline,
    /// and a total below it is the new server's own, started from zero, and
    /// counts in full.
    pub fn reuse_server_id(&self, server_id: u32) {
        let mut state = self.lock();
        state.retired.remove(&server_id);
        state.reused.insert(server_id);
    }

    /// Take `reading` as the starting point: nothing in it is counted, but
    /// what a torrent has moved since this run took it, which the next
    /// reading that shows it counts.
    ///
    /// Called once before downloads start, so a server's kept lifetime bytes
    /// are not read as one day's download.
    pub fn prime(&self, reading: &UsageReading, now_epoch_sec: i64) {
        let mut state = self.lock();
        for server in &reading.servers {
            state.servers.insert(
                server.server_id,
                ServerBaseline {
                    bytes: server.bytes,
                    articles_tried: server.articles_tried,
                    articles_succeeded: server.articles_succeeded,
                },
            );
            if let Some(reading) = server.state {
                state.states.insert(
                    server.server_id,
                    StateMark {
                        state: reading.state,
                        down: reading.down,
                        since_epoch_sec: now_epoch_sec,
                    },
                );
            }
        }
        for (category, bytes) in &reading.categories {
            state.categories.insert(category.clone(), *bytes);
        }
        state.jobs_finished = reading.jobs_finished;
        state.jobs_repaired = reading.jobs_repaired;
        for stage in &reading.stages {
            state
                .stages
                .insert(stage.stage, (stage.runs, stage.total_ms));
        }
        state.torrents = reading
            .torrents
            .iter()
            .map(|torrent| (torrent.job_id, torrent.start))
            .collect();
        state.last_tick_epoch_sec = Some(now_epoch_sec);
        state.primed = true;
    }

    /// Count what moved since the last reading against `today`.
    ///
    /// A total that went backwards restarts from where it is now, but a
    /// torrent's, which only grows. A server first seen after priming counts
    /// its articles from zero, since those counters start with the process,
    /// but its bytes from now, since those carry its kept lifetime. A torrent
    /// first seen counts from its start. A server down at this reading and
    /// the last counts the time between them as down.
    pub fn observe(&self, reading: &UsageReading, today: NaiveDate, now_epoch_sec: i64) {
        let mut state = self.lock();
        if !state.primed {
            drop(state);
            self.prime(reading, now_epoch_sec);
            return;
        }
        let elapsed = state.last_tick_epoch_sec.map_or(0, |last| {
            now_epoch_sec
                .saturating_sub(last)
                .clamp(0, USAGE_MAX_DOWN_STEP_SECS)
        });
        let day_seconds = seconds_in_day(today);
        state.last_tick_epoch_sec = Some(now_epoch_sec);

        for server in &reading.servers {
            // A new server on a reused id counts its totals from zero.
            let reused = state.reused.remove(&server.server_id);
            let baseline =
                state
                    .servers
                    .get(&server.server_id)
                    .copied()
                    .unwrap_or(ServerBaseline {
                        bytes: if reused { Some(0) } else { server.bytes },
                        articles_tried: 0,
                        articles_succeeded: 0,
                    });
            let moved = |before: u64, now: u64| {
                if reused && now < before {
                    now
                } else {
                    forward(before, now)
                }
            };
            let mut counts = UsageCounts {
                bytes: match (baseline.bytes, server.bytes) {
                    (Some(before), Some(now)) => moved(before, now),
                    _ => 0,
                },
                articles_tried: moved(baseline.articles_tried, server.articles_tried),
                articles_succeeded: moved(baseline.articles_succeeded, server.articles_succeeded),
                ..UsageCounts::default()
            };
            // Its bytes are judged at the first reading that shows them.
            if reused && server.bytes.is_none() {
                state.reused.insert(server.server_id);
            }
            state.servers.insert(
                server.server_id,
                ServerBaseline {
                    bytes: server.bytes.or(baseline.bytes),
                    articles_tried: server.articles_tried,
                    articles_succeeded: server.articles_succeeded,
                },
            );
            if let Some(now) = server.state {
                let previous = state.states.get(&server.server_id).copied();
                if now.down && previous.is_some_and(|mark| mark.down) {
                    counts.down_seconds = elapsed as u64;
                }
                let since = match previous {
                    Some(mark) if mark.state == now.state => mark.since_epoch_sec,
                    _ => now_epoch_sec,
                };
                state.states.insert(
                    server.server_id,
                    StateMark {
                        state: now.state,
                        down: now.down,
                        since_epoch_sec: since,
                    },
                );
            }
            if counts.is_zero() {
                continue;
            }
            if let Some(consumer) = state.server_consumer(server.server_id) {
                let pending = state
                    .pending
                    .entry((today, UsageConsumerKind::Server, consumer))
                    .or_default();
                pending.add(&counts);
                pending.down_seconds = pending.down_seconds.min(day_seconds);
            }
        }

        for (category, bytes) in &reading.categories {
            let baseline = state.categories.get(category).copied().unwrap_or(0);
            state.categories.insert(category.clone(), *bytes);
            let moved = forward(baseline, *bytes);
            if moved > 0 {
                state
                    .pending
                    .entry((today, UsageConsumerKind::Category, category.clone()))
                    .or_default()
                    .add(&UsageCounts {
                        bytes: moved,
                        ..UsageCounts::default()
                    });
            }
        }

        // Job and stage counters start with the process, so a stage first
        // seen after priming counts from zero.
        let jobs = [
            (
                JOBS_FINISHED,
                forward(state.jobs_finished, reading.jobs_finished),
            ),
            (
                JOBS_REPAIRED,
                forward(state.jobs_repaired, reading.jobs_repaired),
            ),
        ];
        state.jobs_finished = reading.jobs_finished;
        state.jobs_repaired = reading.jobs_repaired;
        for (id, moved) in jobs {
            if moved > 0 {
                state.add_pending(
                    today,
                    UsageConsumerKind::Job,
                    id,
                    UsageCounts {
                        events: moved,
                        ..UsageCounts::default()
                    },
                );
            }
        }
        for stage in &reading.stages {
            let (runs, total_ms) = state.stages.get(&stage.stage).copied().unwrap_or((0, 0));
            state
                .stages
                .insert(stage.stage, (stage.runs, stage.total_ms));
            let counts = UsageCounts {
                events: forward(runs, stage.runs),
                duration_ms: forward(total_ms, stage.total_ms),
                ..UsageCounts::default()
            };
            if !counts.is_zero() {
                state.add_pending(
                    today,
                    UsageConsumerKind::Stage,
                    stage.stage.as_str(),
                    counts,
                );
            }
        }

        // A torrent's ledger carries its kept lifetime, so a torrent first
        // seen counts from what it held when this run took it. A torrent
        // gone from the reading is dropped.
        let mut torrents = HashMap::with_capacity(reading.torrents.len());
        let mut whole = UsageCounts::default();
        for torrent in &reading.torrents {
            let now = torrent.now;
            let before = state
                .torrents
                .get(&torrent.job_id)
                .copied()
                .unwrap_or(torrent.start);
            torrents.insert(torrent.job_id, furthest(before, now));
            let counts = UsageCounts {
                bytes: forward(before.downloaded_bytes, now.downloaded_bytes),
                bytes_uploaded: forward(before.uploaded_bytes, now.uploaded_bytes),
                duration_ms: forward(before.seeding_seconds, now.seeding_seconds)
                    .saturating_mul(1000),
                ..UsageCounts::default()
            };
            if counts.is_zero() {
                continue;
            }
            whole.add(&counts);
            if torrent.trackers.is_empty() {
                state.add_pending(today, UsageConsumerKind::Tracker, "", counts);
            }
            for host in &torrent.trackers {
                state.add_pending(today, UsageConsumerKind::Tracker, host, counts);
            }
        }
        state.torrents = torrents;
        if !whole.is_zero() {
            state.add_pending(today, UsageConsumerKind::Torrent, "", whole);
        }
    }

    /// The counts waiting to be written, taken out, and the fold due on a
    /// new date. Hand the batch back with [`restore`] if the write fails.
    ///
    /// [`restore`]: UsageRecorder::restore
    pub fn take(&self, today: NaiveDate) -> UsageFlush {
        let mut state = self.lock();
        let rows = state
            .pending
            .drain()
            .map(|((day, kind, consumer_id), counts)| UsageDayRow {
                day: Some(day),
                kind,
                consumer_id,
                counts,
            })
            .collect();
        let fold_before = if state.pruned_through == Some(today) {
            None
        } else {
            state.pruned_through = Some(today);
            Some(retention_cutoff(today))
        };
        // Expiry goes by the last reading's time, so it needs one, and runs
        // only when kept rows are due or their time is not known. The owner
        // reads the next time after the write and notes it.
        let expire_removed_at = state.last_tick_epoch_sec.filter(|now| match state.expiry {
            NextExpiry::Unknown => true,
            NextExpiry::At(due) => due.is_some_and(|due| due <= *now),
        });
        UsageFlush {
            rows,
            fold_before,
            expire_removed_at,
        }
    }

    /// Put back a batch whose write failed, to go with the next one. A row
    /// of a server removed since goes where that server's counts now go.
    pub fn restore(&self, flush: UsageFlush) {
        let mut state = self.lock();
        for row in flush.rows {
            let Some(day) = row.day else {
                continue;
            };
            let kind = row.kind;
            let consumer = match row.consumer_id.parse::<u32>() {
                Ok(server_id) if kind == UsageConsumerKind::Server => {
                    state.server_consumer(server_id)
                }
                _ => Some(row.consumer_id),
            };
            let Some(consumer) = consumer else {
                continue;
            };
            state
                .pending
                .entry((day, kind, consumer))
                .or_default()
                .add(&row.counts);
        }
        if flush.fold_before.is_some() {
            state.pruned_through = None;
        }
        // An expiry that was not written stays due: taking a batch does not
        // move the next expiry time.
    }

    /// A server's state as last read and when it was first read so.
    pub fn server_state_since(&self, server_id: u32) -> Option<(RecordedServerState, i64)> {
        self.lock()
            .states
            .get(&server_id)
            .map(|mark| (mark.state, mark.since_epoch_sec))
    }
}

const fn forward(baseline: u64, now: u64) -> u64 {
    now.saturating_sub(baseline)
}

// ---------------------------------------------------------------------------
// Storage
// ---------------------------------------------------------------------------

fn day_text(day: Option<NaiveDate>) -> String {
    day.map_or_else(
        || EARLIER_DAY.to_string(),
        |day| day.format(DAY_FORMAT).to_string(),
    )
}

fn parse_day(text: &str) -> Result<Option<NaiveDate>, StateError> {
    if text == EARLIER_DAY {
        return Ok(None);
    }
    NaiveDate::parse_from_str(text, DAY_FORMAT)
        .map(Some)
        .map_err(|error| {
            StateError::Database(StoreFault::UsageDay {
                day: text.to_owned(),
                error,
            })
        })
}

fn to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// The kind a row counts for. A kind this version does not know, as a later
/// one may have written, is no consumer to count: `None`, and told once.
fn kind_from_row(row: &SqlRow) -> Result<Option<UsageConsumerKind>, StateError> {
    static TOLD: std::sync::Once = std::sync::Once::new();
    let stored = row.text("consumer_kind")?;
    let kind = UsageConsumerKind::parse(&stored);
    if kind.is_none() {
        TOLD.call_once(|| {
            tracing::warn!(kind = %stored, "usage rows of an unknown kind are left out");
        });
    }
    Ok(kind)
}

fn counts_from_row(row: &SqlRow) -> Result<UsageCounts, StateError> {
    Ok(UsageCounts {
        bytes: to_u64(row.i64("bytes_downloaded")?),
        articles_tried: to_u64(row.i64("articles_tried")?),
        articles_succeeded: to_u64(row.i64("articles_succeeded")?),
        down_seconds: to_u64(row.i64("down_seconds")?),
        bytes_uploaded: to_u64(row.i64("bytes_uploaded")?),
        events: to_u64(row.i64("events")?),
        duration_ms: to_u64(row.i64("duration_ms")?),
    })
}

const ADD_USAGE_DAY: &str = "INSERT INTO usage_daily
        (day, consumer_kind, consumer_id, bytes_downloaded,
         articles_tried, articles_succeeded, down_seconds,
         bytes_uploaded, events, duration_ms)
     VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {})
     ON CONFLICT(day, consumer_kind, consumer_id) DO UPDATE SET
        bytes_downloaded = usage_daily.bytes_downloaded + excluded.bytes_downloaded,
        articles_tried = usage_daily.articles_tried + excluded.articles_tried,
        articles_succeeded = usage_daily.articles_succeeded + excluded.articles_succeeded,
        bytes_uploaded = usage_daily.bytes_uploaded + excluded.bytes_uploaded,
        events = usage_daily.events + excluded.events,
        duration_ms = usage_daily.duration_ms + excluded.duration_ms,
        down_seconds = CASE
            WHEN usage_daily.down_seconds + excluded.down_seconds > {}
            THEN {}
            ELSE usage_daily.down_seconds + excluded.down_seconds
        END";

// Rows past retention add into the consumer's earlier row, then go.
const FOLD_OLD_DAYS: &str = "INSERT INTO usage_daily
        (day, consumer_kind, consumer_id, bytes_downloaded,
         articles_tried, articles_succeeded, down_seconds,
         bytes_uploaded, events, duration_ms)
     SELECT {}, consumer_kind, consumer_id,
            CAST(SUM(bytes_downloaded) AS BIGINT),
            CAST(SUM(articles_tried) AS BIGINT),
            CAST(SUM(articles_succeeded) AS BIGINT),
            CAST(SUM(down_seconds) AS BIGINT),
            CAST(SUM(bytes_uploaded) AS BIGINT),
            CAST(SUM(events) AS BIGINT),
            CAST(SUM(duration_ms) AS BIGINT)
       FROM usage_daily
      WHERE day < {} AND day <> {}
      GROUP BY consumer_kind, consumer_id
     ON CONFLICT(day, consumer_kind, consumer_id) DO UPDATE SET
        bytes_downloaded = usage_daily.bytes_downloaded + excluded.bytes_downloaded,
        articles_tried = usage_daily.articles_tried + excluded.articles_tried,
        articles_succeeded = usage_daily.articles_succeeded + excluded.articles_succeeded,
        down_seconds = usage_daily.down_seconds + excluded.down_seconds,
        bytes_uploaded = usage_daily.bytes_uploaded + excluded.bytes_uploaded,
        events = usage_daily.events + excluded.events,
        duration_ms = usage_daily.duration_ms + excluded.duration_ms";

const DELETE_OLD_DAYS: &str = "DELETE FROM usage_daily WHERE day < {} AND day <> {}";

// A removed server's kept rows go at their removal time, then its record.
const DELETE_EXPIRED_REMOVED_ROWS: &str = "DELETE FROM usage_daily
      WHERE consumer_kind = {}
        AND consumer_id IN
            (SELECT consumer_id FROM usage_removed_servers WHERE remove_at <= {})";

const DELETE_EXPIRED_REMOVED_SERVERS: &str =
    "DELETE FROM usage_removed_servers WHERE remove_at <= {}";

pub trait OperationsUsageHistoryQueries {
    fn write_usage_flush(&self, flush: &UsageFlush) -> Result<(), StateError>;
    fn read_usage_days(
        &self,
        from: Option<NaiveDate>,
        to: NaiveDate,
        kind: Option<UsageConsumerKind>,
    ) -> Result<Vec<UsageDayRow>, StateError>;
    fn read_usage_totals(
        &self,
        kind: Option<UsageConsumerKind>,
    ) -> Result<Vec<UsageConsumerTotal>, StateError>;
    fn read_usage_start(&self, kind: UsageConsumerKind) -> Result<UsageStart, StateError>;
    fn read_removed_servers(&self) -> Result<Vec<RemovedServerUsage>, StateError>;
    fn read_next_usage_expiry(&self) -> Result<Option<i64>, StateError>;
    fn count_finished_jobs(
        &self,
        since_epoch_sec: Option<i64>,
        until_epoch_sec: i64,
    ) -> Result<FinishedJobCounts, StateError>;
    fn sum_recovery_bytes(
        &self,
        since_epoch_sec: Option<i64>,
        until_epoch_sec: i64,
    ) -> Result<RecoveryBytes, StateError>;
    fn count_failures_by_cause(
        &self,
        since_epoch_sec: Option<i64>,
        until_epoch_sec: i64,
    ) -> Result<Vec<(Option<FailureGroup>, u64)>, StateError>;
}

impl OperationsUsageHistoryQueries for Database {
    /// Write a batch: add each row onto its day, and fold days older than
    /// the batch's cutoff. One transaction whatever the row count.
    fn write_usage_flush(&self, flush: &UsageFlush) -> Result<(), StateError> {
        if flush.is_empty() {
            return Ok(());
        }
        let mut statements: Vec<(&'static str, Vec<SqlArg>)> = flush
            .rows
            .iter()
            .map(|row| {
                // A day never holds more down time than it has seconds.
                let day_cap = SqlArg::I64(to_i64(row.day.map_or(u64::MAX, seconds_in_day)));
                (
                    ADD_USAGE_DAY,
                    vec![
                        SqlArg::Text(day_text(row.day)),
                        SqlArg::Text(row.kind.as_str().to_string()),
                        SqlArg::Text(row.consumer_id.clone()),
                        SqlArg::I64(to_i64(row.counts.bytes)),
                        SqlArg::I64(to_i64(row.counts.articles_tried)),
                        SqlArg::I64(to_i64(row.counts.articles_succeeded)),
                        SqlArg::I64(to_i64(row.counts.down_seconds)),
                        SqlArg::I64(to_i64(row.counts.bytes_uploaded)),
                        SqlArg::I64(to_i64(row.counts.events)),
                        SqlArg::I64(to_i64(row.counts.duration_ms)),
                        day_cap.clone(),
                        day_cap,
                    ],
                )
            })
            .collect();
        if let Some(cutoff) = flush.fold_before {
            let cutoff = day_text(Some(cutoff));
            statements.push((
                FOLD_OLD_DAYS,
                vec![
                    SqlArg::Text(EARLIER_DAY.to_string()),
                    SqlArg::Text(cutoff.clone()),
                    SqlArg::Text(EARLIER_DAY.to_string()),
                ],
            ));
            statements.push((
                DELETE_OLD_DAYS,
                vec![SqlArg::Text(cutoff), SqlArg::Text(EARLIER_DAY.to_string())],
            ));
        }
        if let Some(now) = flush.expire_removed_at {
            statements.push((
                DELETE_EXPIRED_REMOVED_ROWS,
                vec![
                    SqlArg::Text(UsageConsumerKind::Server.as_str().to_string()),
                    SqlArg::I64(now),
                ],
            ));
            statements.push((DELETE_EXPIRED_REMOVED_SERVERS, vec![SqlArg::I64(now)]));
        }
        let statements = std::sync::Arc::new(statements);
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::WriteUsageFlush, |tx| {
                let statements = statements.clone();
                Box::pin(async move {
                    for (statement, args) in statements.iter() {
                        tx.execute(statement, args).await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    /// Daily rows from `from` (every kept row when `None`) through `to`,
    /// for one kind or all.
    fn read_usage_days(
        &self,
        from: Option<NaiveDate>,
        to: NaiveDate,
        kind: Option<UsageConsumerKind>,
    ) -> Result<Vec<UsageDayRow>, StateError> {
        let mut sql = String::from(
            "SELECT day, consumer_kind, consumer_id, bytes_downloaded,
                    articles_tried, articles_succeeded, down_seconds,
                    bytes_uploaded, events, duration_ms
               FROM usage_daily
              WHERE day <= {}",
        );
        let mut args = vec![SqlArg::Text(day_text(Some(to)))];
        if let Some(from) = from {
            sql.push_str(" AND day >= {}");
            args.push(SqlArg::Text(day_text(Some(from))));
        }
        if let Some(kind) = kind {
            sql.push_str(" AND consumer_kind = {}");
            args.push(SqlArg::Text(kind.as_str().to_string()));
        }
        sql.push_str(" ORDER BY day, consumer_kind, consumer_id");
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args)
                .await?
                .iter()
                .map(|row| {
                    let Some(kind) = kind_from_row(row)? else {
                        return Ok(None);
                    };
                    Ok(Some(UsageDayRow {
                        day: parse_day(&row.text("day")?)?,
                        kind,
                        consumer_id: row.text("consumer_id")?,
                        counts: counts_from_row(row)?,
                    }))
                })
                .filter_map(Result::transpose)
                .collect()
        })
    }

    /// Every kept row summed per consumer, for one kind or all.
    fn read_usage_totals(
        &self,
        kind: Option<UsageConsumerKind>,
    ) -> Result<Vec<UsageConsumerTotal>, StateError> {
        let mut sql = String::from(
            "SELECT consumer_kind, consumer_id,
                    CAST(SUM(bytes_downloaded) AS BIGINT) AS bytes_downloaded,
                    CAST(SUM(articles_tried) AS BIGINT) AS articles_tried,
                    CAST(SUM(articles_succeeded) AS BIGINT) AS articles_succeeded,
                    CAST(SUM(down_seconds) AS BIGINT) AS down_seconds,
                    CAST(SUM(bytes_uploaded) AS BIGINT) AS bytes_uploaded,
                    CAST(SUM(events) AS BIGINT) AS events,
                    CAST(SUM(duration_ms) AS BIGINT) AS duration_ms
               FROM usage_daily",
        );
        let mut args = Vec::new();
        if let Some(kind) = kind {
            sql.push_str(" WHERE consumer_kind = {}");
            args.push(SqlArg::Text(kind.as_str().to_string()));
        }
        sql.push_str(" GROUP BY consumer_kind, consumer_id ORDER BY consumer_kind, consumer_id");
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args)
                .await?
                .iter()
                .map(|row| {
                    let Some(kind) = kind_from_row(row)? else {
                        return Ok(None);
                    };
                    Ok(Some(UsageConsumerTotal {
                        kind,
                        consumer_id: row.text("consumer_id")?,
                        counts: counts_from_row(row)?,
                    }))
                })
                .filter_map(Result::transpose)
                .collect()
        })
    }

    /// Where the kept rows of `kind` start.
    fn read_usage_start(&self, kind: UsageConsumerKind) -> Result<UsageStart, StateError> {
        let datastore = self.datastore();
        let args = vec![SqlArg::Text(kind.as_str().to_string())];
        self.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT MIN(day) AS day FROM usage_daily WHERE consumer_kind = {}",
                &args,
            )
            .await?;
            let first = match rows.first() {
                Some(row) => row.opt_text("day")?,
                None => None,
            };
            Ok(match first {
                None => UsageStart::Empty,
                Some(day) => parse_day(&day)?.map_or(UsageStart::Folded, UsageStart::Day),
            })
        })
    }

    /// The removed servers whose rows are still kept.
    fn read_removed_servers(&self) -> Result<Vec<RemovedServerUsage>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT consumer_id, server_id, host, remove_at
                   FROM usage_removed_servers ORDER BY consumer_id",
                &[],
            )
            .await?
            .iter()
            .map(|row| {
                Ok(RemovedServerUsage {
                    consumer_id: row.text("consumer_id")?,
                    server_id: u32::try_from(row.i64("server_id")?).unwrap_or(0),
                    host: row.text("host")?,
                    remove_at_epoch_sec: row.i64("remove_at")?,
                })
            })
            .collect()
        })
    }

    /// The earliest time a removed server's kept rows are due to go, in
    /// epoch seconds, or `None` when none are kept.
    fn read_next_usage_expiry(&self) -> Result<Option<i64>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT MIN(remove_at) AS remove_at FROM usage_removed_servers",
                &[],
            )
            .await?;
            match rows.first() {
                Some(row) => Ok(row.opt_i64("remove_at")?),
                None => Ok(None),
            }
        })
    }

    /// Jobs that finished in `[since, until)`, in epoch seconds, by how they
    /// ended. History shows a cancelled job as failed, so it counts as one.
    fn count_finished_jobs(
        &self,
        since_epoch_sec: Option<i64>,
        until_epoch_sec: i64,
    ) -> Result<FinishedJobCounts, StateError> {
        let mut sql = String::from(
            "SELECT status, COUNT(*) AS count
               FROM job_history
              WHERE completed_at < {}",
        );
        let mut args = vec![SqlArg::I64(until_epoch_sec)];
        if let Some(since) = since_epoch_sec {
            sql.push_str(" AND completed_at >= {}");
            args.push(SqlArg::I64(since));
        }
        sql.push_str(" GROUP BY status");
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let mut counts = FinishedJobCounts::default();
            for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                let count = u32::try_from(row.i64("count")?).unwrap_or(u32::MAX);
                let counted = match HistoryStatus::parse(&row.text("status")?) {
                    Some(HistoryStatus::Complete) => &mut counts.complete,
                    Some(HistoryStatus::Partial) => &mut counts.partial,
                    Some(HistoryStatus::Failed | HistoryStatus::Cancelled) | None => {
                        &mut counts.failed
                    }
                };
                *counted = counted.saturating_add(count);
            }
            Ok(counts)
        })
    }

    /// The recovery the NZB jobs that finished in `[since, until)` posted,
    /// and how much of it they fetched, from their history rows.
    fn sum_recovery_bytes(
        &self,
        since_epoch_sec: Option<i64>,
        until_epoch_sec: i64,
    ) -> Result<RecoveryBytes, StateError> {
        let (sql, args) = finished_nzb_jobs(
            "SELECT CAST(COALESCE(SUM(optional_recovery_bytes), 0) AS BIGINT) AS available,
                    CAST(COALESCE(SUM(optional_recovery_downloaded_bytes), 0) AS BIGINT) AS fetched
               FROM job_history",
            since_epoch_sec,
            until_epoch_sec,
        );
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            let Some(row) = rows.first() else {
                return Ok(RecoveryBytes::default());
            };
            Ok(RecoveryBytes {
                available: to_u64(row.i64("available")?),
                fetched: to_u64(row.i64("fetched")?),
            })
        })
    }

    /// The NZB jobs that failed in `[since, until)`, by the group of the
    /// cause their history row keeps, in the order of the groups' words:
    /// first the rows that keep none, or one Weaver does not name.
    fn count_failures_by_cause(
        &self,
        since_epoch_sec: Option<i64>,
        until_epoch_sec: i64,
    ) -> Result<Vec<(Option<FailureGroup>, u64)>, StateError> {
        let (mut sql, args) = finished_nzb_jobs(
            "SELECT COALESCE(failure_cause, '') AS cause, COUNT(*) AS count
               FROM job_history",
            since_epoch_sec,
            until_epoch_sec,
        );
        sql.push_str(" AND status = 'failed' GROUP BY COALESCE(failure_cause, '') ORDER BY cause");
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            let mut groups = std::collections::BTreeMap::<_, (_, u64)>::new();
            for row in &rows {
                let group = match StoredFailureCause::of_stored(row.text("cause")?) {
                    StoredFailureCause::Known(cause) => FailureGroup::of(cause),
                    StoredFailureCause::Unknown(_) => None,
                };
                groups
                    .entry(group.map(FailureGroup::as_str))
                    .or_insert((group, 0))
                    .1 += to_u64(row.i64("count")?);
            }
            Ok(groups.into_values().collect())
        })
    }
}

/// What the usage figures count a failed job under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureGroup {
    /// The recovery data could not restore the files.
    Repair,
    /// An archive password was wrong or missing.
    Password,
    /// The disk filled up.
    DiskFull,
    /// Any other failure between the download and the move.
    Unpack,
    /// Moving or sending the finished files failed.
    Move,
    /// The download could not finish.
    Health,
    /// Removed as a duplicate of another download.
    Duplicate,
}

impl FailureGroup {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Repair => "repair",
            Self::Password => "password",
            Self::DiskFull => "disk_full",
            Self::Unpack => "unpack",
            Self::Move => "move",
            Self::Health => "health",
            Self::Duplicate => "duplicate",
        }
    }

    /// The group of a cause; `None` for one that is no failure of an NZB.
    pub const fn of(cause: JobFailureCode) -> Option<Self> {
        Some(match cause {
            JobFailureCode::OperatorCancelled
            | JobFailureCode::Cancelled
            | JobFailureCode::TorrentFailed
            | JobFailureCode::TorrentMetadataMissing
            | JobFailureCode::TorrentInvalid
            | JobFailureCode::TorrentConflict
            | JobFailureCode::TorrentFolderUnusable
            | JobFailureCode::TorrentTrackerFailed
            | JobFailureCode::TorrentNoRoute
            | JobFailureCode::TorrentSessionFailed
            | JobFailureCode::SecretUnreadable => return None,
            JobFailureCode::RemovedAsDuplicate => Self::Duplicate,
            JobFailureCode::RepairFailed => Self::Repair,
            JobFailureCode::PasswordRequired => Self::Password,
            JobFailureCode::DiskFull => Self::DiskFull,
            JobFailureCode::ArchiveUnreadable
            | JobFailureCode::FilesDamaged
            | JobFailureCode::ExtractionLimit
            | JobFailureCode::ExtractionDeadline
            | JobFailureCode::MemoryLimit
            | JobFailureCode::UnwantedContent
            | JobFailureCode::DiskError
            | JobFailureCode::Internal => Self::Unpack,
            JobFailureCode::MoveFailed
            | JobFailureCode::NameRefused
            | JobFailureCode::UnsafeDelivery
            | JobFailureCode::ShareSendFailed => Self::Move,
            JobFailureCode::ScriptMarkedBad
            | JobFailureCode::ScriptsFailed
            | JobFailureCode::Shutdown
            | JobFailureCode::MissingArticles
            | JobFailureCode::ServersUnavailable
            | JobFailureCode::CorruptArticles
            | JobFailureCode::OutOfMemory
            | JobFailureCode::NzbUnreadable
            | JobFailureCode::StoreUnavailable
            | JobFailureCode::Unrecorded
            | JobFailureCode::Unclassified => Self::Health,
        })
    }
}

/// Where the kept rows of one kind start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageStart {
    /// No row is kept.
    Empty,
    /// Rows past retention are folded into one, so the first day they
    /// count is no longer known.
    Folded,
    /// The first day a row is kept for.
    Day(NaiveDate),
}

/// What a span's finished jobs posted as recovery and fetched of it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RecoveryBytes {
    pub available: u64,
    pub fetched: u64,
}

// `select` over the NZB history rows that finished complete, partial or
// failed in `[since, until)`; a cancelled job never finished.
fn finished_nzb_jobs(
    select: &str,
    since_epoch_sec: Option<i64>,
    until_epoch_sec: i64,
) -> (String, Vec<SqlArg>) {
    let mut sql = format!(
        "{select}
          WHERE protocol = 'nzb'
            AND status IN ('complete', 'partial', 'failed')
            AND completed_at < {{}}"
    );
    let mut args = vec![SqlArg::I64(until_epoch_sec)];
    if let Some(since) = since_epoch_sec {
        sql.push_str(" AND completed_at >= {}");
        args.push(SqlArg::I64(since));
    }
    (sql, args)
}
