// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{ComplexObject, Context, Enum, InputObject, SimpleObject};
use serde::{Deserialize, Serialize};
use weaver_server_core::jobs::handle::{DownloadBlockKind, DownloadBlockState};
use weaver_server_core::operations::{
    DirectoryBrowseEntry as CoreDirectoryBrowseEntry,
    DirectoryBrowseListing as CoreDirectoryBrowseListing,
};

use crate::history::types::{
    DOWNLOAD_FINALIZATION_MARKER, EventKindGql, encode_timeline_member_subject,
};
use crate::jobs::types::{GlobalQueueState, QueueSummary};

#[derive(Debug, Clone, SimpleObject)]
pub struct DirectoryBrowseEntry {
    pub name: String,
    pub path: String,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct DirectoryBrowseResult {
    pub current_path: String,
    pub parent_path: Option<String>,
    pub entries: Vec<DirectoryBrowseEntry>,
    pub files: Vec<DirectoryBrowseEntry>,
}

impl From<CoreDirectoryBrowseEntry> for DirectoryBrowseEntry {
    fn from(value: CoreDirectoryBrowseEntry) -> Self {
        Self {
            name: value.name,
            path: value.path,
        }
    }
}

impl From<CoreDirectoryBrowseListing> for DirectoryBrowseResult {
    fn from(value: CoreDirectoryBrowseListing) -> Self {
        Self {
            current_path: value.current_path,
            parent_path: value.parent_path,
            entries: value.entries.into_iter().map(Into::into).collect(),
            files: value.files.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct ServiceLogsPayload {
    /// One JSON record per line, oldest first.
    pub records: Vec<String>,
    pub count: i32,
}

#[ComplexObject]
impl ServiceLogsPayload {
    /// The same lines as text, rendered from the records when asked for.
    async fn lines(&self) -> Vec<String> {
        self.records
            .iter()
            .map(|record| weaver_server_core::runtime::log_buffer::text_line(record))
            .collect()
    }
}

/// The live log filter. Changes last until the process exits.
#[derive(Debug, Clone, SimpleObject)]
pub struct LogFilter {
    /// The `RUST_LOG`-style directives in force.
    pub directives: String,
    /// The directives the process started with; setting blank restores them.
    pub default_directives: String,
}

impl From<weaver_server_core::runtime::log_filter::LogFilterState> for LogFilter {
    fn from(value: weaver_server_core::runtime::log_filter::LogFilterState) -> Self {
        Self {
            directives: value.directives,
            default_directives: value.default_directives,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum DownloadBlockKindGql {
    None,
    ManualPause,
    SpeedTest,
    Scheduled,
    EgressQuota,
    ServerQuota,
    Wifi,
}

impl From<DownloadBlockKind> for DownloadBlockKindGql {
    fn from(value: DownloadBlockKind) -> Self {
        match value {
            DownloadBlockKind::None => Self::None,
            DownloadBlockKind::ManualPause => Self::ManualPause,
            DownloadBlockKind::SpeedTest => Self::SpeedTest,
            DownloadBlockKind::Scheduled => Self::Scheduled,
            DownloadBlockKind::EgressQuota => Self::EgressQuota,
            DownloadBlockKind::ServerQuota => Self::ServerQuota,
            DownloadBlockKind::Wifi => Self::Wifi,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, SimpleObject)]
#[graphql(complex)]
pub struct DownloadBlock {
    pub kind: DownloadBlockKindGql,
    /// The egress whose download quota is holding downloads, while one is.
    pub egress_id: Option<u32>,
    /// That egress's name.
    pub egress_name: Option<String>,
    pub used_bytes: u64,
    pub limit_bytes: u64,
    pub remaining_bytes: u64,
    pub window_starts_at_epoch_ms: Option<f64>,
    pub window_ends_at_epoch_ms: Option<f64>,
    pub timezone_name: String,
    pub scheduled_speed_limit: Option<u64>,
    /// Download limit the downloads run under now: the tighter of the
    /// configured one and the schedule's. Absent is unlimited; zero lets
    /// nothing through.
    pub speed_limit_in_force: Option<u64>,
    /// Whether a schedule window sets the limit in force, even to unlimited.
    pub speed_limit_by_schedule: bool,
    /// Why a schedule rule is holding new downloads, while one is.
    pub schedule_hold_reason: Option<String>,
    /// Every destination disk a download is writing to or held by: whether it
    /// is slow, what it takes and what waits for it. A disk is slow when its
    /// write buffer held new articles back in most of the last 20 seconds.
    /// Empty while no download waits on a disk.
    #[serde(default)]
    pub disk_volumes: Vec<DiskVolume>,
}

/// A destination disk a download is writing to or held by. Its figures move
/// at most once a second, rounded as a screen shows them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SimpleObject)]
pub struct DiskVolume {
    /// The mount path or drive root, as the storage page shows it.
    pub label: String,
    /// Whether the disk cannot keep up with the downloads.
    pub slow: bool,
    /// What the disk takes, in bytes per second; 0 until measured.
    pub write_rate_bytes_per_sec: u64,
    /// Bytes in memory waiting for this disk's writer, from every download.
    pub waiting_bytes: u64,
}

impl From<&weaver_server_core::jobs::handle::DiskVolumeState> for DiskVolume {
    fn from(value: &weaver_server_core::jobs::handle::DiskVolumeState) -> Self {
        Self {
            label: value.label.clone(),
            slow: value.slow,
            write_rate_bytes_per_sec: value.write_rate_bytes_per_sec,
            waiting_bytes: value.waiting_bytes,
        }
    }
}

#[ComplexObject]
impl DownloadBlock {
    /// When a timed pause lifts by itself, in epoch milliseconds. Absent for
    /// a pause that waits to be resumed by hand.
    async fn resume_at_epoch_ms(&self, ctx: &Context<'_>) -> Option<f64> {
        let scheduled = ctx.data_opt::<crate::ScheduledResumeCoordinator>()?;
        let at = scheduled.resume_at().await;
        (at > 0).then_some(at as f64 * 1000.0)
    }
}

impl From<&DownloadBlockState> for DownloadBlock {
    fn from(value: &DownloadBlockState) -> Self {
        Self {
            kind: value.kind.into(),
            egress_id: value.egress_id,
            egress_name: value.egress_name.clone(),
            used_bytes: value.used_bytes,
            limit_bytes: value.limit_bytes,
            remaining_bytes: value.remaining_bytes,
            window_starts_at_epoch_ms: value.window_starts_at_epoch_ms,
            window_ends_at_epoch_ms: value.window_ends_at_epoch_ms,
            timezone_name: value.timezone_name.clone(),
            scheduled_speed_limit: value.scheduled_speed_limit,
            speed_limit_in_force: value.speed_limit_in_force,
            speed_limit_by_schedule: value.speed_limit_by_schedule,
            schedule_hold_reason: value.schedule_hold_reason.clone(),
            disk_volumes: value.disk_volumes.iter().map(DiskVolume::from).collect(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct Metrics {
    pub bytes_downloaded: u64,
    pub bytes_decoded: u64,
    pub bytes_committed: u64,
    /// Articles still to fetch across every queued job, recovery articles
    /// and jobs outside the queue window included; not connections or jobs.
    pub download_queue_depth: u32,
    /// Articles the download lanes hold right now: sent or about to be sent
    /// to a server and not yet answered. Roughly busy connections times
    /// pipeline depth. Not the number of jobs or files downloading.
    pub articles_in_flight: u32,
    pub active_decodes: u32,
    pub decode_pending: u32,
    pub decode_pending_bytes: u64,
    pub decode_active_bytes: u64,
    pub commit_pending: u32,
    pub write_buffered_bytes: u64,
    pub write_buffered_segments: u32,
    pub direct_write_evictions: u64,
    pub decode_pressure_soft_limit_bytes: u64,
    pub decode_pressure_hard_limit_bytes: u64,
    pub write_pressure_soft_limit_bytes: u64,
    pub write_pressure_hard_limit_bytes: u64,
    pub download_pressure_state: DownloadPressureStateGql,
    pub download_pressure_reason: DownloadPressureReasonGql,
    pub download_pressure_stalls_total: u64,
    pub download_pressure_stall_duration_ms: u64,
    pub download_pressure_current_stall_ms: u64,
    pub download_lanes_active: u32,
    pub download_lanes_sequential_active: u32,
    pub download_lanes_depth2_active: u32,
    pub download_lanes_depth4_active: u32,
    pub download_lanes_depth8_active: u32,
    pub download_lanes_idle_active: u32,
    pub download_lanes_awaiting_work_active: u32,
    pub download_lanes_binding_server_active: u32,
    pub download_lanes_acquired_active: u32,
    pub download_lanes_issuing_active: u32,
    pub download_lanes_draining_active: u32,
    pub download_lanes_yield_after_batch_active: u32,
    pub download_lanes_parking_active: u32,
    pub download_lanes_recovering_active: u32,
    pub download_lane_parks_no_work_total: u64,
    pub download_lane_parks_error_total: u64,
    pub download_lane_lease_items_total: u64,
    pub download_lane_refill_granted_total: u64,
    pub download_lane_refill_parked_total: u64,
    pub download_pipeline_trial_success_total: u64,
    pub download_pipeline_trial_failure_total: u64,
    pub download_pipeline_proof_pass_total: u64,
    pub download_pipeline_cooldown_total: u64,
    pub download_pipeline_replay_items_total: u64,
    pub segments_downloaded: u64,
    pub segments_decoded: u64,
    pub segments_committed: u64,
    /// Articles booked missing: every server and every message id was tried
    /// and none had it. Per-server refusals are in
    /// `downloadFailuresArticleNotFound`.
    pub articles_not_found: u64,
    pub decode_errors: u64,
    pub verify_active: u32,
    pub repair_active: u32,
    pub extract_active: u32,
    pub segments_retried: u64,
    /// Articles that downloaded but never decoded into place and were left
    /// to repair; articles no server had are in `articlesNotFound`.
    pub segments_failed_permanent: u64,
    /// Article fetches a server answered as not found, one per server asked;
    /// an article another server then delivers still counts here.
    pub download_failures_article_not_found: u64,
    pub download_failures_capacity_unavailable: u64,
    pub download_failures_transient: u64,
    pub download_failures_auth: u64,
    pub download_failures_permanent: u64,
    pub current_download_speed: u64,
    pub crc_errors: u64,
    /// Recovery articles still to fetch across the jobs in the queue window;
    /// part of `downloadQueueDepth`.
    pub recovery_queue_depth: u32,
    pub articles_per_sec: f64,
    pub decode_rate_mbps: f64,
}

// Fields kept in the schema at 0 for the clients that still read them: the
// loop's disk write time, which the volume writers left nothing to measure,
// and the direct-store set counters, as the graph engine routes no set
// directly.
// TODO(0.17.0): remove
#[ComplexObject]
impl Metrics {
    /// Once the time of the last disk write on the pipeline loop. The volume
    /// writers write off the loop, so there is no such time: each volume's own
    /// counters say what its disk took.
    #[graphql(deprecation = "always 0 since the volume writers; removed in 0.17.0")]
    async fn disk_write_latency_us(&self) -> u64 {
        0
    }

    /// Lifetime count of archive sets direct-store admitted. Together with
    /// the two below this is the external answer to "did direct routing carry
    /// this work, or quietly fall back?" — output bytes are identical either
    /// way.
    #[graphql(deprecation = "always 0 since the graph engine; removed in 0.17.0")]
    async fn direct_sets_admitted(&self) -> u64 {
        0
    }

    /// Lifetime count of sets that left direct routing (demoted); per-reason
    /// detail is in the server logs.
    #[graphql(deprecation = "always 0 since the graph engine; removed in 0.17.0")]
    async fn direct_sets_demoted(&self) -> u64 {
        0
    }

    /// Lifetime count of sets that completed without ever writing a source
    /// volume to disk — direct-store's success case.
    #[graphql(deprecation = "always 0 since the graph engine; removed in 0.17.0")]
    async fn direct_sets_finalized_direct(&self) -> u64 {
        0
    }

    /// Lifetime count of sets repaired in place without leaving direct
    /// routing.
    #[graphql(deprecation = "always 0 since the graph engine; removed in 0.17.0")]
    async fn direct_sets_repaired_while_direct(&self) -> u64 {
        0
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum DownloadPressureStateGql {
    #[default]
    Clear,
    Soft,
    Hard,
}

impl From<weaver_server_core::DownloadPressureState> for DownloadPressureStateGql {
    fn from(value: weaver_server_core::DownloadPressureState) -> Self {
        match value {
            weaver_server_core::DownloadPressureState::Clear => Self::Clear,
            weaver_server_core::DownloadPressureState::Soft => Self::Soft,
            weaver_server_core::DownloadPressureState::Hard => Self::Hard,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum DownloadPressureReasonGql {
    #[default]
    None,
    Decode,
    Write,
    DecodeAndWrite,
}

impl From<weaver_server_core::DownloadPressureReason> for DownloadPressureReasonGql {
    fn from(value: weaver_server_core::DownloadPressureReason) -> Self {
        match value {
            weaver_server_core::DownloadPressureReason::None => Self::None,
            weaver_server_core::DownloadPressureReason::Decode => Self::Decode,
            weaver_server_core::DownloadPressureReason::Write => Self::Write,
            weaver_server_core::DownloadPressureReason::DecodeAndWrite => Self::DecodeAndWrite,
        }
    }
}

impl From<&weaver_server_core::MetricsSnapshot> for Metrics {
    fn from(m: &weaver_server_core::MetricsSnapshot) -> Self {
        Self {
            bytes_downloaded: m.bytes_downloaded,
            bytes_decoded: m.bytes_decoded,
            bytes_committed: m.bytes_committed,
            download_queue_depth: m.download_queue_depth as u32,
            articles_in_flight: m.articles_in_flight as u32,
            active_decodes: m.active_decodes as u32,
            decode_pending: m.decode_pending as u32,
            decode_pending_bytes: m.decode_pending_bytes,
            decode_active_bytes: m.decode_active_bytes,
            commit_pending: m.commit_pending as u32,
            write_buffered_bytes: m.write_buffered_bytes,
            write_buffered_segments: m.write_buffered_segments as u32,
            direct_write_evictions: m.direct_write_evictions,
            decode_pressure_soft_limit_bytes: m.decode_pressure_soft_limit_bytes,
            decode_pressure_hard_limit_bytes: m.decode_pressure_hard_limit_bytes,
            write_pressure_soft_limit_bytes: m.write_pressure_soft_limit_bytes,
            write_pressure_hard_limit_bytes: m.write_pressure_hard_limit_bytes,
            download_pressure_state: m.download_pressure_state.into(),
            download_pressure_reason: m.download_pressure_reason.into(),
            download_pressure_stalls_total: m.download_pressure_stalls_total,
            download_pressure_stall_duration_ms: m.download_pressure_stall_duration_ms,
            download_pressure_current_stall_ms: m.download_pressure_current_stall_ms,
            download_lanes_active: m.download_lanes_active as u32,
            download_lanes_sequential_active: m.download_lanes_sequential_active as u32,
            download_lanes_depth2_active: m.download_lanes_depth2_active as u32,
            download_lanes_depth4_active: m.download_lanes_depth4_active as u32,
            download_lanes_depth8_active: m.download_lanes_depth8_active as u32,
            download_lanes_idle_active: m.download_lanes_idle_active as u32,
            download_lanes_awaiting_work_active: m.download_lanes_awaiting_work_active as u32,
            download_lanes_binding_server_active: m.download_lanes_binding_server_active as u32,
            download_lanes_acquired_active: m.download_lanes_acquired_active as u32,
            download_lanes_issuing_active: m.download_lanes_issuing_active as u32,
            download_lanes_draining_active: m.download_lanes_draining_active as u32,
            download_lanes_yield_after_batch_active: m.download_lanes_yield_after_batch_active
                as u32,
            download_lanes_parking_active: m.download_lanes_parking_active as u32,
            download_lanes_recovering_active: m.download_lanes_recovering_active as u32,
            download_lane_parks_no_work_total: m.download_lane_parks_no_work_total,
            download_lane_parks_error_total: m.download_lane_parks_error_total,
            download_lane_lease_items_total: m.download_lane_lease_items_total,
            download_lane_refill_granted_total: m.download_lane_refill_granted_total,
            download_lane_refill_parked_total: m.download_lane_refill_parked_total,
            download_pipeline_trial_success_total: m.download_pipeline_trial_success_total,
            download_pipeline_trial_failure_total: m.download_pipeline_trial_failure_total,
            download_pipeline_proof_pass_total: m.download_pipeline_proof_pass_total,
            download_pipeline_cooldown_total: m.download_pipeline_cooldown_total,
            download_pipeline_replay_items_total: m.download_pipeline_replay_items_total,
            segments_downloaded: m.segments_downloaded,
            segments_decoded: m.segments_decoded,
            segments_committed: m.segments_committed,
            articles_not_found: m.articles_not_found,
            decode_errors: m.decode_errors,
            verify_active: m.verify_active as u32,
            repair_active: m.repair_active as u32,
            extract_active: m.extract_active as u32,
            segments_retried: m.segments_retried,
            segments_failed_permanent: m.segments_failed_permanent,
            download_failures_article_not_found: m.download_failures_article_not_found,
            download_failures_capacity_unavailable: m.download_failures_capacity_unavailable,
            download_failures_transient: m.download_failures_transient,
            download_failures_auth: m.download_failures_auth,
            download_failures_permanent: m.download_failures_permanent,
            current_download_speed: m.current_download_speed,
            crc_errors: m.crc_errors,
            recovery_queue_depth: m.recovery_queue_depth as u32,
            articles_per_sec: m.articles_per_sec,
            decode_rate_mbps: m.decode_rate_mbps,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct SystemMetricsSnapshot {
    pub metrics: Metrics,
    pub global_state: GlobalQueueState,
    /// Servers currently refusing new connections as over their limit.
    pub provider_holdoffs: Vec<ProviderHoldoff>,
    /// Download rate of every job currently transferring, sampled on the same
    /// tick and pushed on the same cadence as `metrics.currentDownloadSpeed`.
    /// A queue row that reads its rate from here cannot drift from the global
    /// gauge the way the event-driven queue item, published at most once a
    /// second, always did.
    pub job_download_rates: Vec<JobDownloadRate>,
    /// Connections each server has open right now, on the same cadence, so a
    /// connection meter can follow the pool instead of waiting for the next
    /// `serverHealth` read.
    pub provider_connections: Vec<ProviderConnections>,
    /// Whether torrents are on and whether there are torrents, so the web
    /// shows torrent controls while either holds.
    pub torrents: TorrentPresence,
    /// What every torrent downloads and uploads right now, beside
    /// `metrics.currentDownloadSpeed`, which counts Usenet alone.
    pub torrent_rates: TorrentRates,
    /// Whether posting is on and whether there are upload jobs.
    pub uploads: UploadPresence,
}

/// The rates of every torrent added up, in bytes per second.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct TorrentRates {
    pub download_bps: u64,
    pub upload_bps: u64,
}

impl TorrentRates {
    // The sums the torrent service keeps as its rows move: one read, no walk
    // of the torrents. Zero on a server without torrents.
    pub(crate) fn of(
        torrents: Option<&weaver_server_core::torrents::service::TorrentService>,
    ) -> Self {
        let sums = torrents.map_or_default(|torrents| torrents.snapshot().sums());
        Self {
            download_bps: sums.download_bps,
            upload_bps: sums.upload_bps,
        }
    }
}

/// Whether torrents are on, and the torrents there are.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct TorrentPresence {
    /// This run of the server has torrents at all: it was started without
    /// the environment variable `WEAVER_TORRENTS`, or with it set to `1` or
    /// `true`. While
    /// false no torrent runs, none is listed, turning torrents on is
    /// refused, and every other field here is false or null whatever the
    /// settings say.
    pub available: bool,
    /// Torrents are available and the settings turn them on.
    pub enabled: bool,
    /// There is a torrent job, in any state.
    pub jobs: bool,
    /// A torrent job is not paused or stopped.
    pub running: bool,
    /// Torrents are off and the torrents still running are let finish.
    pub winding_down: bool,
    /// While winding down, how the torrents still running end; null
    /// otherwise.
    pub wind_down: Option<crate::settings::types::TorrentDisableModeGql>,
}

impl TorrentPresence {
    pub(crate) fn of(
        availability: weaver_server_core::torrents::TorrentAvailability,
        enabled: bool,
        torrents: Option<&weaver_server_core::torrents::service::TorrentService>,
    ) -> Self {
        let enabled = availability.on(enabled);
        let presence = torrents.map_or_default(|torrents| torrents.presence());
        // A wind-down taken for a save still on its way is not one yet.
        let wind_down = torrents
            .and_then(|torrents| torrents.wind_down())
            .filter(|_| !enabled)
            .map(crate::settings::types::TorrentDisableModeGql::of_wind_down);
        Self {
            available: availability.available(),
            enabled,
            jobs: presence.jobs,
            running: presence.running,
            winding_down: wind_down.is_some(),
            wind_down,
        }
    }
}

/// Whether the server has uploads, whether posting is on, and the upload jobs
/// there are.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct UploadPresence {
    /// This server has uploads: it can post to Usenet and make torrents. The
    /// Android app has none, and refuses them with `UPLOADS_UNAVAILABLE`.
    pub available: bool,
    /// The settings turn posting on. While false nothing of posting runs.
    pub enabled: bool,
    /// There is a usenet upload job, in any state.
    pub jobs: bool,
    /// A run is under way for a usenet upload job.
    pub running: bool,
    /// There is a torrent upload job, in any state.
    pub torrent_jobs: bool,
    /// A run is under way for a torrent upload job: hashing, or adding its
    /// seeding.
    pub torrent_running: bool,
    /// Moves each time an upload job of either kind is made, changes state
    /// or goes, and not with a run's progress: a list read at another
    /// revision is out of date. It starts again when Weaver does.
    pub revision: u64,
}

impl UploadPresence {
    // A few atomic loads; false while no posting service keeps the counts.
    pub(crate) fn of(
        enabled: bool,
        activity: Option<&weaver_server_core::posting::UploadActivity>,
    ) -> Self {
        let counts = activity.map_or_default(|activity| activity.presence());
        Self {
            available: activity.is_some_and(|activity| activity.available()),
            enabled,
            jobs: counts.jobs,
            running: counts.running,
            torrent_jobs: counts.torrent_jobs,
            torrent_running: counts.torrent_running,
            revision: activity.map_or_default(|activity| activity.revision()),
        }
    }
}

/// How many of a server's connections are in use at one instant.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct ProviderConnections {
    /// `host:port` label, matching `ServerHealth.label`.
    pub label: String,
    pub active: u32,
    /// The server's connection limit.
    pub max: u32,
    /// Sockets connected right now, the same reading as
    /// `ServerHealth.connectionsOpen`.
    pub open: u32,
    /// Of those, sockets carrying a request, the same reading as
    /// `ServerHealth.connectionsBusy`.
    pub busy: u32,
}

/// The download-phase rate of one job, from the same estimator and the same
/// instant as the global speed gauge.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct JobDownloadRate {
    pub job_id: u64,
    /// Bytes per second, rounded the way the global gauge rounds.
    pub rate_bps: u64,
}

/// A server whose provider rejected a fresh connection; weaver stops opening
/// new connections to it until the deadline while existing ones keep running.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct ProviderHoldoff {
    /// `host:port` label.
    pub label: String,
    /// Epoch milliseconds after which fresh connects resume.
    pub until_epoch_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum MetricsHistoryRangeGql {
    TenMinutes,
    OneHour,
    SixHours,
    TwentyFourHours,
    SevenDays,
    ThirtyDays,
}

impl MetricsHistoryRangeGql {
    pub fn window_sec(self) -> i64 {
        match self {
            Self::TenMinutes => 10 * 60,
            Self::OneHour => 60 * 60,
            Self::SixHours => 6 * 60 * 60,
            Self::TwentyFourHours => 24 * 60 * 60,
            Self::SevenDays => 7 * 24 * 60 * 60,
            Self::ThirtyDays => 30 * 24 * 60 * 60,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum MetricSeriesVariant {
    Actual,
    Avg,
    Peak,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct MetricLabel {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct MetricSeries {
    pub metric: String,
    pub labels: Vec<MetricLabel>,
    pub variant: MetricSeriesVariant,
    pub values: Vec<f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct MetricsHistoryResult {
    pub timestamps: Vec<f64>,
    pub resolution_sec: i32,
    pub series: Vec<MetricSeries>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, SimpleObject)]
pub struct PipelineEventGql {
    pub kind: EventKindGql,
    pub job_id: Option<u64>,
    pub file_id: Option<String>,
    pub message: String,
}

impl From<&weaver_server_core::events::model::PipelineEvent> for PipelineEventGql {
    fn from(event: &weaver_server_core::events::model::PipelineEvent) -> Self {
        use weaver_server_core::events::model::PipelineEvent;

        match event {
            PipelineEvent::JobCreated {
                job_id,
                name,
                total_files,
                total_bytes,
            } => Self {
                kind: EventKindGql::JobCreated,
                job_id: Some(job_id.0),
                file_id: None,
                message: format!("{name}: {total_files} files, {total_bytes} bytes"),
            },
            PipelineEvent::JobPaused { job_id } => Self {
                kind: EventKindGql::JobPaused,
                job_id: Some(job_id.0),
                file_id: None,
                message: "paused".into(),
            },
            PipelineEvent::JobResumed { job_id } => Self {
                kind: EventKindGql::JobResumed,
                job_id: Some(job_id.0),
                file_id: None,
                message: "resumed".into(),
            },
            PipelineEvent::JobCancelled { job_id } => Self {
                kind: EventKindGql::JobCancelled,
                job_id: Some(job_id.0),
                file_id: None,
                message: "cancelled".into(),
            },
            PipelineEvent::JobCompleted { job_id } => Self {
                kind: EventKindGql::JobCompleted,
                job_id: Some(job_id.0),
                file_id: None,
                message: "completed".into(),
            },
            PipelineEvent::JobFailed { job_id, failure } => Self {
                kind: EventKindGql::JobFailed,
                job_id: Some(job_id.0),
                file_id: None,
                message: failure.to_string(),
            },
            PipelineEvent::DownloadStarted { job_id } => Self {
                kind: EventKindGql::DownloadStarted,
                job_id: Some(job_id.0),
                file_id: None,
                message: "download started".into(),
            },
            PipelineEvent::DownloadFinished {
                job_id,
                finalization_pending,
            } => Self {
                kind: EventKindGql::DownloadFinished,
                job_id: Some(job_id.0),
                file_id: finalization_pending.then(|| DOWNLOAD_FINALIZATION_MARKER.to_string()),
                message: "download finished".into(),
            },
            PipelineEvent::DownloadPipelineDrained { job_id } => Self {
                kind: EventKindGql::DownloadPipelineDrained,
                job_id: Some(job_id.0),
                file_id: None,
                message: "download pipeline drained".into(),
            },
            PipelineEvent::ServerAttempt {
                segment_id,
                server_id,
                attempt,
                retry_count,
                latency_ms,
                outcome,
                error,
                is_recovery,
            } => Self {
                kind: EventKindGql::ServerAttempt,
                job_id: Some(segment_id.file_id.job_id.0),
                file_id: Some(segment_id.file_id.to_string()),
                message: format!(
                    "server-{} attempt {} retry {} {} in {}ms{}{}",
                    u32::from(server_id.0) + 1,
                    attempt,
                    retry_count,
                    format!("{outcome:?}").to_ascii_lowercase(),
                    latency_ms,
                    if *is_recovery { " recovery" } else { "" },
                    error.as_ref().map_or_default(|value| format!(": {value}"))
                ),
            },
            PipelineEvent::ArticleDownloaded {
                segment_id,
                raw_size,
            } => Self {
                kind: EventKindGql::ArticleDownloaded,
                job_id: Some(segment_id.file_id.job_id.0),
                file_id: Some(segment_id.file_id.to_string()),
                message: format!("{raw_size} bytes"),
            },
            PipelineEvent::ArticleNotFound { segment_id } => Self {
                kind: EventKindGql::ArticleNotFound,
                job_id: Some(segment_id.file_id.job_id.0),
                file_id: Some(segment_id.file_id.to_string()),
                message: format!("segment {} not found", segment_id.segment_number),
            },
            PipelineEvent::SegmentDecoded {
                segment_id,
                decoded_size,
                crc_valid,
                ..
            } => Self {
                kind: EventKindGql::SegmentDecoded,
                job_id: Some(segment_id.file_id.job_id.0),
                file_id: Some(segment_id.file_id.to_string()),
                message: format!("{decoded_size} bytes, crc_valid={crc_valid}"),
            },
            PipelineEvent::SegmentCommitted { segment_id } => Self {
                kind: EventKindGql::SegmentCommitted,
                job_id: Some(segment_id.file_id.job_id.0),
                file_id: Some(segment_id.file_id.to_string()),
                message: "committed".into(),
            },
            PipelineEvent::FileComplete {
                file_id,
                filename,
                total_bytes,
            } => Self {
                kind: EventKindGql::FileComplete,
                job_id: Some(file_id.job_id.0),
                file_id: Some(file_id.to_string()),
                message: format!("{filename}: {total_bytes} bytes"),
            },
            PipelineEvent::FileMissing {
                file_id,
                filename,
                missing_segments,
            } => Self {
                kind: EventKindGql::FileMissing,
                job_id: Some(file_id.job_id.0),
                file_id: Some(file_id.to_string()),
                message: format!("{filename}: {missing_segments} segments missing"),
            },
            PipelineEvent::VerificationStarted { file_id } => Self {
                kind: EventKindGql::VerificationStarted,
                job_id: Some(file_id.job_id.0),
                file_id: Some(file_id.to_string()),
                message: "verification started".into(),
            },
            PipelineEvent::VerificationComplete { file_id, status } => Self {
                kind: EventKindGql::VerificationComplete,
                job_id: Some(file_id.job_id.0),
                file_id: Some(file_id.to_string()),
                message: format!("{status:?}"),
            },
            PipelineEvent::JobVerificationStarted { job_id } => Self {
                kind: EventKindGql::JobVerificationStarted,
                job_id: Some(job_id.0),
                file_id: None,
                message: "verification started".into(),
            },
            PipelineEvent::JobVerificationComplete { job_id, passed } => Self {
                kind: EventKindGql::JobVerificationComplete,
                job_id: Some(job_id.0),
                file_id: None,
                message: if *passed {
                    "verification passed".into()
                } else {
                    "verification found damage".into()
                },
            },
            PipelineEvent::Par3VerificationComplete { job_id, passed } => Self {
                kind: EventKindGql::JobVerificationComplete,
                job_id: Some(job_id.0),
                file_id: None,
                message: if *passed {
                    "PAR3 verification passed".into()
                } else {
                    "PAR3 verification found incomplete protected data".into()
                },
            },
            PipelineEvent::RepairStarted { job_id } => Self {
                kind: EventKindGql::RepairStarted,
                job_id: Some(job_id.0),
                file_id: None,
                message: "repair started".into(),
            },
            PipelineEvent::RepairComplete {
                job_id,
                slices_repaired,
            } => Self {
                kind: EventKindGql::RepairComplete,
                job_id: Some(job_id.0),
                file_id: None,
                message: format!("{slices_repaired} slices repaired"),
            },
            PipelineEvent::EmbeddedProtectionReplaced {
                job_id,
                blocks_repaired,
            } => Self {
                kind: EventKindGql::RepairComplete,
                job_id: Some(job_id.0),
                file_id: None,
                message: format!(
                    "{blocks_repaired} blocks repaired. Embedded PAR3 protection replaced after verified repair. Available authenticated packets were preserved; the original carrier could not be restored byte for byte."
                ),
            },
            PipelineEvent::RepairFailed { job_id, error, .. } => Self {
                kind: EventKindGql::RepairFailed,
                job_id: Some(job_id.0),
                file_id: None,
                message: error.clone(),
            },
            PipelineEvent::ExtractionReady { job_id } => Self {
                kind: EventKindGql::ExtractionReady,
                job_id: Some(job_id.0),
                file_id: None,
                message: "extraction ready".into(),
            },
            PipelineEvent::ExtractionMemberStarted {
                job_id,
                set_name,
                member,
            } => Self {
                kind: EventKindGql::ExtractionMemberStarted,
                job_id: Some(job_id.0),
                file_id: encode_timeline_member_subject(set_name, member, None),
                message: format!("{set_name}: {member}"),
            },
            PipelineEvent::ExtractionMemberWaitingStarted {
                job_id,
                set_name,
                member,
                volume_index,
            } => Self {
                kind: EventKindGql::ExtractionMemberWaitingStarted,
                job_id: Some(job_id.0),
                file_id: encode_timeline_member_subject(set_name, member, Some(*volume_index)),
                message: format!("{set_name}: {member} waiting for volume {volume_index}"),
            },
            PipelineEvent::ExtractionMemberWaitingFinished {
                job_id,
                set_name,
                member,
                volume_index,
            } => Self {
                kind: EventKindGql::ExtractionMemberWaitingFinished,
                job_id: Some(job_id.0),
                file_id: encode_timeline_member_subject(set_name, member, Some(*volume_index)),
                message: format!("{set_name}: {member} resumed with volume {volume_index}"),
            },
            PipelineEvent::ExtractionMemberAppendStarted {
                job_id,
                set_name,
                member,
            } => Self {
                kind: EventKindGql::ExtractionMemberAppendStarted,
                job_id: Some(job_id.0),
                file_id: encode_timeline_member_subject(set_name, member, None),
                message: format!("{set_name}: {member}"),
            },
            PipelineEvent::ExtractionMemberAppendFinished {
                job_id,
                set_name,
                member,
            } => Self {
                kind: EventKindGql::ExtractionMemberAppendFinished,
                job_id: Some(job_id.0),
                file_id: encode_timeline_member_subject(set_name, member, None),
                message: format!("{set_name}: {member}"),
            },
            PipelineEvent::ExtractionProgress {
                job_id,
                member,
                bytes_written,
                total_bytes,
            } => Self {
                kind: EventKindGql::ExtractionProgress,
                job_id: Some(job_id.0),
                file_id: None,
                message: format!("{member}: {bytes_written}/{total_bytes}"),
            },
            PipelineEvent::ExtractionComplete { job_id } => Self {
                kind: EventKindGql::ExtractionComplete,
                job_id: Some(job_id.0),
                file_id: None,
                message: "extraction complete".into(),
            },
            PipelineEvent::ExtractionMemberFinished {
                job_id,
                set_name,
                member,
            } => Self {
                kind: EventKindGql::ExtractionMemberFinished,
                job_id: Some(job_id.0),
                file_id: encode_timeline_member_subject(set_name, member, None),
                message: format!("{set_name}: {member}"),
            },
            PipelineEvent::ExtractionMemberFailed {
                job_id,
                set_name,
                member,
                error,
            } => Self {
                kind: EventKindGql::ExtractionMemberFailed,
                job_id: Some(job_id.0),
                file_id: encode_timeline_member_subject(set_name, member, None),
                message: format!("{set_name}: {member} - {error}"),
            },
            PipelineEvent::ExtractionFailed { job_id, error } => Self {
                kind: EventKindGql::ExtractionFailed,
                job_id: Some(job_id.0),
                file_id: None,
                message: error.clone(),
            },
            PipelineEvent::ArchiveDemoted {
                job_id,
                member,
                container,
                reason,
            } => Self {
                kind: EventKindGql::ArchiveDemoted,
                job_id: Some(job_id.0),
                file_id: None,
                message: archive_demoted_message(member, container, reason),
            },
            PipelineEvent::RecoverySetUnused {
                job_id,
                set,
                reason,
            } => Self {
                kind: EventKindGql::RecoverySetUnused,
                job_id: Some(job_id.0),
                file_id: None,
                message: weaver_server_core::events::model::recovery_set_unused_message(
                    set, reason,
                ),
            },
            PipelineEvent::SfvMismatch {
                job_id,
                file,
                listing,
            } => Self {
                kind: EventKindGql::SfvMismatch,
                job_id: Some(job_id.0),
                file_id: None,
                message: weaver_server_core::events::model::sfv_mismatch_message(file, listing),
            },
            PipelineEvent::StagedDeliveryLeft { job_id, left } => Self {
                kind: EventKindGql::StagedDeliveryLeft,
                job_id: Some(job_id.0),
                file_id: None,
                message: weaver_server_core::events::model::staged_delivery_left_message(*left),
            },
            PipelineEvent::MoveToCompleteStarted { job_id } => Self {
                kind: EventKindGql::MoveToCompleteStarted,
                job_id: Some(job_id.0),
                file_id: None,
                message: "move to complete started".into(),
            },
            PipelineEvent::MoveToCompleteFinished { job_id } => Self {
                kind: EventKindGql::MoveToCompleteFinished,
                job_id: Some(job_id.0),
                file_id: None,
                message: "move to complete finished".into(),
            },
            PipelineEvent::MoveToCompleteFailed { job_id, failure } => Self {
                kind: EventKindGql::MoveToCompleteFailed,
                job_id: Some(job_id.0),
                file_id: None,
                message: failure.to_string(),
            },
            PipelineEvent::SegmentRetryScheduled {
                segment_id,
                attempt,
                delay_secs,
            } => Self {
                kind: EventKindGql::SegmentRetryScheduled,
                job_id: Some(segment_id.file_id.job_id.0),
                file_id: Some(segment_id.file_id.to_string()),
                message: format!("retry attempt {attempt}, backoff {delay_secs:.1}s"),
            },
            PipelineEvent::SegmentFailedPermanent { segment_id, error } => Self {
                kind: EventKindGql::SegmentFailedPermanent,
                job_id: Some(segment_id.file_id.job_id.0),
                file_id: Some(segment_id.file_id.to_string()),
                message: error.clone(),
            },
            PipelineEvent::GlobalPaused => Self {
                kind: EventKindGql::GlobalPaused,
                job_id: None,
                file_id: None,
                message: "all downloads paused".into(),
            },
            PipelineEvent::GlobalResumed => Self {
                kind: EventKindGql::GlobalResumed,
                job_id: None,
                file_id: None,
                message: "all downloads resumed".into(),
            },
            PipelineEvent::PhaseProgressUpdated { job_id } => Self {
                kind: EventKindGql::PhaseProgressUpdated,
                job_id: Some(job_id.0),
                file_id: None,
                message: "phase progress updated".into(),
            },
            _ => Self {
                kind: EventKindGql::SegmentCommitted,
                job_id: None,
                file_id: None,
                message: format!("{event:?}"),
            },
        }
    }
}

// An archive demotion as the job's event log says it: the member, why the
// archive was given up on in plain words, and the reason's label with the
// archive's kind for anyone matching on them.
pub(crate) fn archive_demoted_message(member: &str, container: &str, reason: &str) -> String {
    let why = match reason {
        "compressed" => "its bytes are compressed",
        "tail_unreachable" => "its index could not be reached",
        "encrypted_header" => "its header is encrypted and no password opened it",
        "encrypted" => "it is encrypted",
        "unbounded_entry" => "its size is not declared",
        "not_a_file" => "it is not a file",
        "unrepairable" => "its damage could not be repaired",
        "first_bytes_lost" => "its first bytes were lost",
        "holds_breached" => "its held bytes went over budget",
        "unsupported" => "the archive layout is not supported",
        "unmapped" => "the archive never placed it",
        "too_deep" => "the archive is nested too deep",
        "invalid_archive" => "the archive failed validation",
        _ => "of an unnamed reason",
    };
    let name = if member.is_empty() {
        "a member"
    } else {
        member
    };
    if container.is_empty() {
        format!("{name}: archive given up because {why} ({reason})")
    } else {
        format!("{name}: {container} archive given up because {why} ({reason})")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct SystemStatus {
    pub version: String,
    pub global_state: GlobalQueueState,
    pub summary: QueueSummary,
}

/// Latest stable release observed by the background release checker.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct UpdateStatus {
    pub current_version: String,
    pub latest_version: Option<String>,
    pub update_available: bool,
    pub release_url: Option<String>,
    pub published_at_epoch_ms: Option<i64>,
    pub checking: bool,
    pub last_checked_at_epoch_ms: Option<i64>,
    pub last_successful_check_at_epoch_ms: Option<i64>,
    pub last_error: Option<String>,
}

impl From<weaver_server_core::update_check::UpdateStatus> for UpdateStatus {
    fn from(value: weaver_server_core::update_check::UpdateStatus) -> Self {
        Self {
            current_version: value.current_version,
            latest_version: value.latest_version,
            update_available: value.update_available,
            release_url: value.release_url,
            published_at_epoch_ms: value.published_at_epoch_ms,
            checking: value.checking,
            last_checked_at_epoch_ms: value.last_checked_at_epoch_ms,
            last_successful_check_at_epoch_ms: value.last_successful_check_at_epoch_ms,
            last_error: value.last_error,
        }
    }
}

/// Installation layout identified for the in-app upgrade surface.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum ApplicationInstallationKindValue {
    /// A writable standalone installation.
    Portable,
    /// A directly installed Windows MSI package.
    DirectMsi,
    /// A macOS application bundle, upgraded by replacing the bundle in place.
    MacosAppBundle,
    /// A container-managed installation.
    Docker,
    /// A Homebrew-managed installation.
    Homebrew,
    /// A winget-managed Windows installation.
    Winget,
    /// A Windows service or session-zero installation.
    WindowsSupervised,
    /// In-app upgrades turned off by the operator.
    Disabled,
    /// A layout that is not supported for in-app upgrades.
    Unsupported,
}

impl From<weaver_server_core::application_upgrade::InstallationKind>
    for ApplicationInstallationKindValue
{
    fn from(value: weaver_server_core::application_upgrade::InstallationKind) -> Self {
        use weaver_server_core::application_upgrade::InstallationKind;
        match value {
            InstallationKind::Portable => Self::Portable,
            InstallationKind::DirectMsi => Self::DirectMsi,
            InstallationKind::MacosAppBundle => Self::MacosAppBundle,
            InstallationKind::Docker => Self::Docker,
            InstallationKind::Homebrew => Self::Homebrew,
            InstallationKind::Winget => Self::Winget,
            InstallationKind::WindowsSupervised => Self::WindowsSupervised,
            InstallationKind::Disabled => Self::Disabled,
            InstallationKind::Unsupported => Self::Unsupported,
        }
    }
}

/// Who is responsible for upgrading this installation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum ApplicationUpgradeOwnerValue {
    /// Weaver can upgrade itself.
    InApp,
    /// The operator or an external package manager owns upgrades.
    Operator,
}

impl From<weaver_server_core::application_upgrade::ManagementOwner>
    for ApplicationUpgradeOwnerValue
{
    fn from(value: weaver_server_core::application_upgrade::ManagementOwner) -> Self {
        use weaver_server_core::application_upgrade::ManagementOwner;
        match value {
            ManagementOwner::InApp => Self::InApp,
            ManagementOwner::Operator => Self::Operator,
        }
    }
}

/// How an upgrade attempt ended, or that it is still going.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum ApplicationUpgradeRunStatusValue {
    Running,
    Completed,
    Failed,
}

impl From<weaver_server_core::application_upgrade::ApplicationUpgradeRunStatus>
    for ApplicationUpgradeRunStatusValue
{
    fn from(value: weaver_server_core::application_upgrade::ApplicationUpgradeRunStatus) -> Self {
        use weaver_server_core::application_upgrade::ApplicationUpgradeRunStatus;
        match value {
            ApplicationUpgradeRunStatus::Running => Self::Running,
            ApplicationUpgradeRunStatus::Completed => Self::Completed,
            ApplicationUpgradeRunStatus::Failed => Self::Failed,
        }
    }
}

/// One upgrade attempt, as the UI follows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SimpleObject)]
pub struct ApplicationUpgradeRunPayload {
    pub run_id: String,
    pub status: ApplicationUpgradeRunStatusValue,
    /// Stable phase name: checking, downloading, verifying, staging, applying,
    /// awaiting_elevation, restarting or reboot_required.
    pub phase: String,
    pub downloaded_bytes: u64,
    pub total_bytes: u64,
    pub target_version: String,
    pub target_tag: String,
    pub from_version: String,
    pub error: Option<String>,
    pub started_at_epoch_ms: i64,
    pub completed_at_epoch_ms: Option<i64>,
    /// Where the Windows installer wrote its verbose log for this run, once it
    /// has written one.
    pub installer_log_path: Option<String>,
}

impl From<weaver_server_core::application_upgrade::ApplicationUpgradeRun>
    for ApplicationUpgradeRunPayload
{
    fn from(value: weaver_server_core::application_upgrade::ApplicationUpgradeRun) -> Self {
        Self {
            run_id: value.run_id,
            status: value.status.into(),
            phase: value.phase,
            downloaded_bytes: value.downloaded_bytes,
            total_bytes: value.total_bytes,
            target_version: value.target_version,
            target_tag: value.target_tag,
            from_version: value.from_version,
            error: value.error,
            started_at_epoch_ms: value.started_at_epoch_ms,
            completed_at_epoch_ms: value.completed_at_epoch_ms,
            installer_log_path: value.installer_log_path,
        }
    }
}

/// Update availability and installation eligibility in one read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SimpleObject)]
pub struct ApplicationUpgradeStatus {
    pub current_version: String,
    /// The available version, or null when no update notice exists.
    pub update_version: Option<String>,
    /// The available release tag, or null when no update notice exists.
    pub update_tag: Option<String>,
    pub update_available: bool,
    /// The layout classified at startup, from the running process.
    pub installation_kind: ApplicationInstallationKindValue,
    pub management_owner: ApplicationUpgradeOwnerValue,
    pub eligible: bool,
    /// Stable snake_case code explaining the eligibility verdict.
    pub eligibility_reason: String,
    /// The run in flight, if one is.
    pub active_run: Option<ApplicationUpgradeRunPayload>,
    /// The newest run, in flight or finished.
    pub latest_run: Option<ApplicationUpgradeRunPayload>,
}

impl From<weaver_server_core::application_upgrade::ApplicationUpgradeSnapshot>
    for ApplicationUpgradeStatus
{
    fn from(value: weaver_server_core::application_upgrade::ApplicationUpgradeSnapshot) -> Self {
        Self {
            current_version: value.current_version,
            update_version: value.update_version,
            update_tag: value.update_tag,
            update_available: value.update_available,
            installation_kind: value.installation_kind.into(),
            management_owner: value.management_owner.into(),
            eligible: value.eligible,
            eligibility_reason: value.eligibility_reason.as_str().to_string(),
            active_run: value.active_run.map(Into::into),
            latest_run: value.latest_run.map(Into::into),
        }
    }
}

/// The exact update notice the operator pressed Install on.
///
/// Echoing the notice back is what keeps the mutation from being a "install
/// whatever the server likes" trigger: the release checker must already have
/// found this tag and version, or the request is refused.
#[derive(Debug, Clone, InputObject)]
pub struct StartApplicationUpgradeInput {
    pub expected_tag: String,
    pub expected_version: String,
}

/// The accepted upgrade run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SimpleObject)]
pub struct ApplicationUpgradeStartPayload {
    pub run: ApplicationUpgradeRunPayload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum DeploymentEnvironmentGql {
    Native,
    Docker,
    Container,
}

/// Whether this server offers scripts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
#[graphql(name = "ScriptOffer")]
pub enum ScriptOfferGql {
    /// Scripts can be set up and run.
    Offered,
    /// This platform has no scripts: none is started, and changes to the
    /// script settings are refused.
    NotOfferedOnPlatform,
}

impl From<weaver_server_core::post_processing::offer::ScriptOffer> for ScriptOfferGql {
    fn from(value: weaver_server_core::post_processing::offer::ScriptOffer) -> Self {
        use weaver_server_core::post_processing::offer::ScriptOffer;
        match value {
            ScriptOffer::Offered => Self::Offered,
            ScriptOffer::NotOfferedOnPlatform => Self::NotOfferedOnPlatform,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum OperatingSystemGql {
    Linux,
    Macos,
    Windows,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum DatabaseEngineGql {
    Sqlite,
    Postgres,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum DecoderTierGql {
    Avx512Vbmi2,
    Avx2,
    Avx,
    Sse41,
    Ssse3,
    Sse2,
    Neon,
    Scalar,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct SystemComputeInfo {
    pub physical_cores: u32,
    pub logical_cores: u32,
    pub cgroup_limit: Option<f64>,
    pub decoder_tier: DecoderTierGql,
    pub simd_features: Vec<String>,
    /// The kernel each hot-path library dispatches to on this host.
    pub kernels: Vec<KernelSelectionInfo>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum KernelComponentGql {
    #[graphql(name = "YENC_DECODE")]
    YencDecode,
    #[graphql(name = "YENC_CRC32")]
    YencCrc32,
    #[graphql(name = "PAR2_REPAIR")]
    Par2Repair,
    #[graphql(name = "PAR2_MD5")]
    Par2Md5,
    #[graphql(name = "PAR2_CRC32")]
    Par2Crc32,
    #[graphql(name = "RAR_RECOVERY")]
    RarRecovery,
    #[graphql(name = "RAR_CRC32")]
    RarCrc32,
    #[graphql(name = "RAR_SHA1")]
    RarSha1,
    #[graphql(name = "RAR_AES")]
    RarAes,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct KernelSelectionInfo {
    pub component: KernelComponentGql,
    /// The crate that owns the dispatch.
    pub library: String,
    /// Every kernel this build can select on this architecture, in the order
    /// the dispatcher tries them.
    pub ladder: Vec<String>,
    /// The rung the dispatcher selected; always an entry of `ladder`.
    pub kernel: String,
    /// The environment variable that moved the selection off the rung the CPU
    /// alone would have picked, when one did.
    pub pinned_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct SystemMemoryInfo {
    pub total_bytes: u64,
    pub available_at_startup_bytes: u64,
    pub cgroup_limit_bytes: Option<u64>,
    pub effective_limit_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct SystemStorageProfile {
    pub storage_class: String,
    pub filesystem: String,
    pub startup_random_read_iops: f64,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct DiskCapacity {
    pub total_bytes: u64,
    pub used_bytes: u64,
    pub free_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct ConfiguredStorage {
    pub labels: Vec<String>,
    pub path: String,
    pub capacity: Option<DiskCapacity>,
    pub error: Option<String>,
    /// The mount path or drive root the folder lies on, so folders on one
    /// drive can be shown as one; null until the disk owner has read it.
    pub drive: Option<String>,
    /// Why `capacity` may not be the folder's own disk's, when Weaver can
    /// tell; null when it has no reason to doubt it, and until the disk
    /// owner has read the folder's drive.
    pub capacity_caveat: Option<StorageCapacityCaveat>,
}

/// A reason a folder's capacity figures may belong to another disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum StorageCapacityCaveat {
    /// The folder is shared from a Mac by Docker Desktop with VirtioFS file
    /// sharing, which answers for the Mac's main disk whatever disk the
    /// folder is on.
    DockerDesktopFileShare,
}

/// One volume as the operating system presents it: what it takes and what
/// is being written to it now.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct StorageVolumeWriteRate {
    /// The mount path or drive root.
    pub label: String,
    /// "ssd", "platter", "network" or "unknown".
    pub storage_kind: String,
    /// What the volume takes, in bytes per second; null until measured.
    pub write_rate_bytes_per_second: Option<u64>,
    /// What Weaver wrote to the volume over the last window, in bytes per
    /// second, whether or not the volume was the limit; null when nothing
    /// was written.
    pub throughput_bytes_per_second: Option<u64>,
    /// Bytes waiting in memory to be written to the volume.
    pub buffered_bytes: u64,
    /// The most bytes Weaver lets wait in memory for the volume before it
    /// stops fetching for the jobs that write to it; null until the volume
    /// has been given a limit.
    pub buffer_limit_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct SystemInfo {
    pub version: String,
    pub uptime_seconds: f64,
    pub deployment: DeploymentEnvironmentGql,
    pub operating_system: OperatingSystemGql,
    pub architecture: String,
    pub database_engine: DatabaseEngineGql,
    pub compute: SystemComputeInfo,
    pub memory: SystemMemoryInfo,
    pub primary_storage: SystemStorageProfile,
    pub configured_storage: Vec<ConfiguredStorage>,
}

#[ComplexObject]
impl SystemInfo {
    /// Every volume Weaver writes to, each with what it takes and what is
    /// being written to it. Read
    /// from what the disk owner holds; asks no disk.
    async fn volumes(
        &self,
        ctx: &Context<'_>,
    ) -> async_graphql::Result<Vec<StorageVolumeWriteRate>> {
        let storage = ctx
            .data::<weaver_server_core::SharedPipelineState>()?
            .storage_capacity();
        Ok(storage
            .map_or_default(|storage| storage.volume_snapshots())
            .into_iter()
            .map(|volume| StorageVolumeWriteRate {
                label: volume.label,
                storage_kind: volume.kind.to_string(),
                // Zero is "not measured" and "nothing written".
                write_rate_bytes_per_second: (volume.write_rate > 0).then_some(volume.write_rate),
                throughput_bytes_per_second: (volume.throughput > 0).then_some(volume.throughput),
                buffered_bytes: volume.buffered_bytes,
                // Zero is "not sized yet".
                buffer_limit_bytes: (volume.buffer_limit_bytes > 0)
                    .then_some(volume.buffer_limit_bytes),
            })
            .collect())
    }
}

/// Whether this deployment can restart Weaver from the browser.
///
/// A container must not be exited from the UI — without a restart policy the
/// operator would be left with nothing — so the deployment, not the operator,
/// answers this.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct ServerRestartCapability {
    pub supported: bool,
    /// Set only when unsupported: what to do instead.
    pub reason: Option<String>,
    /// The packaging that decided this answer. The security wizard reads it
    /// here rather than from `systemInfo`, whose resolver probes storage —
    /// this field must stay cheap enough to ask on every app load.
    pub deployment: DeploymentEnvironmentGql,
}

/// Filesystem capacity for a configured storage directory (data / intermediate / complete).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct DiskUsage {
    /// Human label for the directory role (e.g. "Data", "Complete library").
    pub label: String,
    /// Configured directory path.
    pub path: String,
    /// Total capacity of the backing filesystem, in bytes.
    pub total_bytes: u64,
    /// Used capacity of the backing filesystem, in bytes.
    pub used_bytes: u64,
    /// Available (non-reserved) capacity, in bytes.
    pub free_bytes: u64,
}

// Whether a news server is asked first.
crate::wire_word::wire_words! {
    ServerTier {
        Primary => "PRIMARY",
        Backup => "BACKUP",
    }
}

// How the pool holds a news server.
crate::wire_word::wire_words! {
    ServerHealthState {
        Healthy => "healthy",
        Degraded => "degraded",
        CoolingDown => "cooling_down",
        Disabled => "disabled",
    }
}

impl From<weaver_server_core::operations::RecordedServerState> for ServerHealthState {
    fn from(state: weaver_server_core::operations::RecordedServerState) -> Self {
        use weaver_server_core::operations::RecordedServerState as Recorded;
        match state {
            Recorded::Healthy => Self::Healthy,
            Recorded::Degraded => Self::Degraded,
            Recorded::CoolingDown => Self::CoolingDown,
            Recorded::Disabled => Self::Disabled,
        }
    }
}

// What a news server is doing.
crate::wire_word::wire_words! {
    ServerActivity {
        Downloading => "downloading",
        Idle => "idle",
        Preparing => "preparing",
        OverLimit => "over_limit",
        CoolingDown => "cooling_down",
        Degraded => "degraded",
        Disabled => "disabled",
    }
}

/// Live health for one configured news server, derived from the NNTP connection pool.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct ServerHealth {
    pub host: String,
    pub port: u16,
    /// `host:port` label.
    pub label: String,
    /// "PRIMARY" for every fill server on the top priority level, "BACKUP"
    /// for every other server (lower levels and backfill servers).
    pub tier: ServerTier,
    /// One of "healthy", "degraded", "cooling_down", "disabled".
    pub state: ServerHealthState,
    /// What this server is doing right now, as one word a rail can lead with:
    /// "downloading", "idle", "preparing", "over_limit", "cooling_down",
    /// "degraded" or "disabled". A bare connection fraction reads as a fault
    /// when the pool is deliberately holding back, so the state is the
    /// headline and the counts are the detail.
    pub activity: ServerActivity,
    /// When the current activity is expected to end, if the daemon knows:
    /// the holdoff deadline while "over_limit", the cooldown deadline while
    /// "cooling_down". Absent for every activity that has no deadline.
    pub activity_until_epoch_ms: Option<u64>,
    /// Sockets currently open to this server — owned lanes, warm lanes and
    /// async pool connections alike — whether or not they carry a request.
    pub connections_open: u32,
    /// Open sockets currently carrying a request.
    pub connections_busy: u32,
    /// Currently in-use connections (max - available permits).
    pub connections_active: u32,
    /// Configured maximum connections (legacy field).
    pub connections_max: u32,
    /// Saved operator-configured maximum connections.
    pub connections_configured: u32,
    /// End of the current provider over-limit holdoff, if one is active.
    pub capacity_penalty_until_epoch_ms: Option<u64>,
    /// Active NNTP runtime generation.
    pub runtime_generation: u64,
    /// EWMA request latency in milliseconds. Reads 50.0, the figure server
    /// ranking starts from, until a first request has been timed; use
    /// `measuredLatencyMs` to tell a measurement from that start value.
    pub latency_ms: f64,
    /// EWMA request latency in milliseconds, absent until a first request
    /// to this server has been timed.
    pub measured_latency_ms: Option<f64>,
    /// EWMA command-to-status-line wait for BODY fetches, in milliseconds.
    /// Absent until the download lanes have taken an unbiased sample.
    pub body_latency_ms: Option<f64>,
    /// EWMA status-line-to-terminator wait for one article, in milliseconds:
    /// what the article itself costs on the wire.
    pub body_transfer_ms: Option<f64>,
    /// "good", "moderate" or "slow" for `bodyLatencyMs`.
    pub body_latency_band: Option<String>,
    /// BODY pipelining depth the lanes currently run at; 1 is sequential,
    /// and a server pinned sequential always reads 1.
    pub body_pipeline_depth: u32,
    /// Set while the server is held sequential after twice failing to answer
    /// a pipelined batch cleanly. The hold ends in a trial at depth 2: a
    /// clean trial clears this, an unclean one holds the server again for
    /// twice as long, up to two hours. A reorder or a priority change keeps
    /// the hold; a change of host, port or username, or a restart, starts
    /// the server afresh.
    pub body_pipelining_pinned_sequential: bool,
    /// Requests the connection answered, whatever the answer: a server
    /// that says "no such article" is a working connection and counts here.
    /// What it had is in `articlesFound` and `articlesNotFound`.
    pub success_count: u64,
    /// Requests the connection failed: refused, timed out, dropped or
    /// answered out of protocol. A "no such article" answer is not one.
    pub failure_count: u64,
    pub consecutive_failures: u32,
    /// Connections that died before reaching a healthy age, recently.
    pub premature_deaths: u32,
    /// Out of use: switched off by a fault, or in a transport cooldown still
    /// running. A capacity hold is not down. The data-used ledger counts time
    /// down by the same rule.
    pub down: bool,
    /// The server's saved id, which the data-used ledger counts it under.
    pub server_id: Option<u32>,
    /// This server's position in the connection pool, which is its
    /// `ServerId`. Two configured servers may share a host and port, so the
    /// pool position, not the address, says which server this is.
    #[graphql(skip)]
    #[serde(skip)]
    pub pool_index: usize,
    /// The server's configured id, which its counters are kept under.
    #[graphql(skip)]
    #[serde(skip)]
    pub stable_server_id: Option<u32>,
}

impl ServerHealth {
    // What this server answered to article requests, read only when a query
    // asks for one of the two figures, and found by the server's id.
    fn article_outcomes(
        &self,
        ctx: &Context<'_>,
    ) -> Option<weaver_server_core::ServerArticleOutcomes> {
        ctx.data_opt::<weaver_server_core::SchedulerHandle>()?
            .server_article_outcomes(self.stable_server_id?)
    }
}

#[ComplexObject]
impl ServerHealth {
    /// When this server was first seen in its current state, in epoch
    /// milliseconds. Absent until the data-used ledger has read it once.
    async fn state_since_epoch_ms(&self, ctx: &Context<'_>) -> Option<u64> {
        let recorder = ctx
            .data_opt::<Option<std::sync::Arc<weaver_server_core::operations::UsageRecorder>>>()?
            .as_ref()?;
        let (state, since) = recorder.server_state_since(self.server_id?)?;
        if ServerHealthState::from(state) != self.state {
            return None;
        }
        u64::try_from(since)
            .ok()
            .map(|sec| sec.saturating_mul(1000))
    }
    /// Article requests this server answered with the article, counted
    /// since Weaver last started. The count starts again at every start.
    async fn articles_found(&self, ctx: &Context<'_>) -> u64 {
        self.article_outcomes(ctx)
            .map_or(0, |outcomes| outcomes.found)
    }
    /// Article requests this server answered "no such article", counted
    /// since Weaver last started; the article may still have come from
    /// another server. The count starts again at every start.
    async fn articles_not_found(&self, ctx: &Context<'_>) -> u64 {
        self.article_outcomes(ctx)
            .map_or(0, |outcomes| outcomes.not_found)
    }
    async fn legs(&self, ctx: &Context<'_>) -> Vec<crate::networking::NetworkLegFlow> {
        let Some(handle) = ctx.data_opt::<weaver_server_core::SchedulerHandle>() else {
            return Vec::new();
        };
        let Some(pool) = handle.nntp_pool() else {
            return Vec::new();
        };
        let Some(config) = pool.server_configs().get(self.pool_index) else {
            return Vec::new();
        };
        if config.host != self.host || config.port != self.port {
            return Vec::new();
        }
        let consumer = format!("server:{}", config.dialer.server);
        handle.proxy_runtime().map_or_default(|runtime| {
            crate::networking::flow(&runtime)
                .legs
                .into_iter()
                .filter(|leg| leg.consumer == consumer)
                .collect()
        })
    }
    /// The resolved address new connections to this server dial, once an
    /// address race has picked one. Absent before the first connect and for
    /// a server reached through a proxy.
    async fn pinned_address(&self, ctx: &Context<'_>) -> Option<String> {
        if let Some(leg) = self
            .legs(ctx)
            .await
            .unwrap_or_default()
            .into_iter()
            .find(|leg| leg.path.kind == crate::networking::LegPathKind::Direct)
        {
            return leg.pinned_address;
        }
        let live_pool = ctx
            .data_opt::<weaver_server_core::SchedulerHandle>()
            .and_then(|handle| handle.nntp_pool());
        let pool = live_pool.or_else(|| {
            ctx.data_opt::<Option<std::sync::Arc<weaver_nntp::pool::NntpPool>>>()
                .and_then(Clone::clone)
        })?;
        pinned_address_in(&pool, self.pool_index, &self.host, self.port)
    }
}

// The pinned address of the server at `pool_index`. A pool rebuilt since the
// health row was read may hold a different server there; that reads as no
// pin rather than another server's.
pub(crate) fn pinned_address_in(
    pool: &weaver_nntp::pool::NntpPool,
    pool_index: usize,
    host: &str,
    port: u16,
) -> Option<String> {
    let config = pool.server_configs().get(pool_index)?;
    if config.host != host || config.port != port {
        return None;
    }
    pool.address_plan_snapshot(weaver_nntp::ServerId(pool_index))?
        .pinned
        .map(|address| address.ip().to_string())
}

// Reduce one server's health state, holdoff and socket counts to the single
// word `ServerHealth::activity` carries.
//
// The order matters more than any one arm: a server that is switched off, or
// paused, or being held back by the provider is not "idle" and not "busy" —
// it is in a state someone can act on, and that state outranks whatever the
// sockets happen to be doing. Only once nothing is holding the server back do
// the counts decide, and "preparing" is the honest answer for sockets that
// are held open while no article is being fetched and a job is waiting on
// them. Without a waiting job those same open sockets are only the pool's
// keep-alive, which outlives a finished download by minutes, and that is
// "idle". So are they while another server in the pool is carrying the
// requests: a backup whose sockets sit open behind a busy primary is not
// preparing anything, the job simply has no work for it yet.
pub(crate) fn server_activity(
    state: ServerHealthState,
    holdoff_active: bool,
    work_waiting: bool,
    pool_busy: bool,
    connections_open: u32,
    connections_busy: u32,
) -> ServerActivity {
    match state {
        ServerHealthState::Disabled => return ServerActivity::Disabled,
        ServerHealthState::CoolingDown => return ServerActivity::CoolingDown,
        ServerHealthState::Healthy | ServerHealthState::Degraded => {}
    }
    if holdoff_active {
        return ServerActivity::OverLimit;
    }
    if state == ServerHealthState::Degraded {
        return ServerActivity::Degraded;
    }
    if connections_busy > 0 {
        return ServerActivity::Downloading;
    }
    if connections_open > 0 && work_waiting && !pool_busy {
        return ServerActivity::Preparing;
    }
    ServerActivity::Idle
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_core::events::model::PipelineEvent;
    use weaver_server_core::jobs::JobId;

    #[test]
    fn a_switched_off_server_outranks_every_other_signal() {
        assert_eq!(
            server_activity(ServerHealthState::Disabled, true, true, true, 8, 8),
            ServerActivity::Disabled
        );
        assert_eq!(
            server_activity(ServerHealthState::CoolingDown, true, true, true, 8, 8),
            ServerActivity::CoolingDown
        );
    }

    #[test]
    fn a_running_holdoff_outranks_degraded_and_the_socket_counts() {
        assert_eq!(
            server_activity(ServerHealthState::Healthy, true, true, true, 1, 0),
            ServerActivity::OverLimit
        );
        assert_eq!(
            server_activity(ServerHealthState::Degraded, true, true, true, 4, 4),
            ServerActivity::OverLimit
        );
    }

    #[test]
    fn degraded_outranks_the_socket_counts() {
        assert_eq!(
            server_activity(ServerHealthState::Degraded, false, true, true, 4, 4),
            ServerActivity::Degraded
        );
    }

    #[test]
    fn held_open_sockets_with_no_request_read_as_preparing_only_while_work_waits() {
        assert_eq!(
            server_activity(ServerHealthState::Healthy, false, true, false, 4, 0),
            ServerActivity::Preparing
        );
        // The pool's keep-alive after a finished download is not preparation.
        assert_eq!(
            server_activity(ServerHealthState::Healthy, false, false, false, 4, 0),
            ServerActivity::Idle
        );
    }

    #[test]
    fn idle_sockets_behind_a_busy_server_are_idle_not_preparing() {
        // A backup with open sockets while the primary carries the requests
        // is not fetching anything; the job has no work for it yet.
        assert_eq!(
            server_activity(ServerHealthState::Healthy, false, true, true, 8, 0),
            ServerActivity::Idle
        );
    }

    #[test]
    fn busy_sockets_read_as_downloading_and_none_reads_as_idle() {
        assert_eq!(
            server_activity(ServerHealthState::Healthy, false, true, true, 4, 1),
            ServerActivity::Downloading
        );
        assert_eq!(
            server_activity(ServerHealthState::Healthy, false, false, true, 4, 1),
            ServerActivity::Downloading
        );
        assert_eq!(
            server_activity(ServerHealthState::Healthy, false, true, false, 0, 0),
            ServerActivity::Idle
        );
    }

    #[test]
    fn phase_progress_event_is_not_reported_as_segment_committed() {
        let event =
            PipelineEventGql::from(&PipelineEvent::PhaseProgressUpdated { job_id: JobId(42) });

        assert_eq!(event.kind, EventKindGql::PhaseProgressUpdated);
        assert_eq!(event.job_id, Some(42));
        assert_eq!(event.file_id, None);
    }
}

#[cfg(test)]
mod archive_demoted_tests {
    use super::archive_demoted_message;

    // Every reason the graph can give an archive up for has words of its own.
    #[test]
    fn every_demotion_reason_is_said_in_words() {
        for reason in [
            "compressed",
            "tail_unreachable",
            "encrypted_header",
            "encrypted",
            "unbounded_entry",
            "not_a_file",
            "unrepairable",
            "first_bytes_lost",
            "holds_breached",
            "unsupported",
            "unmapped",
            "too_deep",
            "invalid_archive",
        ] {
            let message = archive_demoted_message("pack.bin", "rar_store", reason);
            assert!(!message.contains("unnamed"), "{message}");
            assert!(message.ends_with(&format!("({reason})")), "{message}");
        }
        assert_eq!(
            archive_demoted_message("notes.bin", "", "holds_breached"),
            "notes.bin: archive given up because its held bytes went over budget (holds_breached)"
        );
    }
}
