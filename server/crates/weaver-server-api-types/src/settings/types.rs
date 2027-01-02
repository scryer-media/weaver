// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::types::{DuplicateActionGql, ProtocolGql};
use graphql_turbo::{Enum, InputObject, InputType, MaybeUndefined, OutputType, SimpleObject};
use serde::{Deserialize, Serialize};
use weaver_server_core::jobs::{DuplicatePolicy, HeldClass, Protocol};
use weaver_server_core::runtime::HardwareProfile;
use weaver_server_core::runtime::hardware_profile::Reservations;
use weaver_server_core::runtime::system_profile::SystemProfile;
use weaver_server_core::settings::tracker_file;
use weaver_server_core::settings::{Leaf, Level};
use weaver_server_core::watch_folder::WatchFolderMode;

#[derive(SimpleObject)]
pub struct ArchivePasswordSettings {
    pub has_passwords: bool,
    pub password_file: Option<String>,
}

/// How hard Weaver leans on the machine it runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Enum)]
pub enum HardwareProfileGql {
    Efficient,
    Balanced,
    Performance,
}

impl From<HardwareProfile> for HardwareProfileGql {
    fn from(value: HardwareProfile) -> Self {
        match value {
            HardwareProfile::Efficient => Self::Efficient,
            HardwareProfile::Balanced => Self::Balanced,
            HardwareProfile::Performance => Self::Performance,
        }
    }
}

impl From<HardwareProfileGql> for HardwareProfile {
    fn from(value: HardwareProfileGql) -> Self {
        match value {
            HardwareProfileGql::Efficient => Self::Efficient,
            HardwareProfileGql::Balanced => Self::Balanced,
            HardwareProfileGql::Performance => Self::Performance,
        }
    }
}

/// What the machine this Weaver runs on can actually use, after any container
/// limit. The numbers the profile requirements are judged against.
#[derive(Debug, Clone, Copy, SimpleObject)]
pub struct DetectedHardware {
    pub memory_bytes: u64,
    pub cores: u32,
}

/// What one profile would do on this machine, so an interface can say what a
/// card means without keeping its own copy of the numbers.
#[derive(Debug, Clone, Copy, SimpleObject)]
pub struct HardwareProfileOption {
    pub profile: HardwareProfileGql,
    /// Memory one 7z extraction may hold while decoding.
    pub sevenz_decode_memory_bytes: u64,
    /// Articles decoded at once.
    pub decode_threads: u32,
    /// Threads shared by extraction, repair and post-processing.
    pub extract_threads: u32,
    /// Downloads in flight at once, or null when the configured connection
    /// count is the only limit.
    pub max_concurrent_downloads: Option<u32>,
}

impl HardwareProfileOption {
    fn resolve(
        profile: HardwareProfile,
        probe: &SystemProfile,
        reservations: Reservations,
    ) -> Self {
        let tuning = profile.tuning(probe, reservations);
        Self {
            profile: profile.into(),
            sevenz_decode_memory_bytes: tuning.sevenz_decode_memory_bytes,
            decode_threads: tuning.decode_threads as u32,
            extract_threads: tuning.extract_threads as u32,
            max_concurrent_downloads: tuning.max_concurrent_downloads_cap.map(|cap| cap as u32),
        }
    }
}

/// The hardware-profile choice, and everything needed to present it: an
/// interface with one available profile has nothing to ask and hides the
/// question entirely.
#[derive(Debug, Clone, SimpleObject)]
pub struct HardwareProfileSettings {
    /// The operator's choice, or null when the recommendation is standing in:
    /// they have never made one, or this machine can no longer honour it.
    pub selected: Option<HardwareProfileGql>,
    /// The most capable profile this machine can honour.
    pub recommended: HardwareProfileGql,
    /// Every profile this machine can honour, least demanding first.
    pub available: Vec<HardwareProfileGql>,
    /// What each available profile would do here, in the same order.
    pub options: Vec<HardwareProfileOption>,
    pub detected: DetectedHardware,
    /// The profile whose limits are in force now: the scheduled one while a
    /// schedule rule has one in force, the choice or the recommendation
    /// otherwise.
    pub active: HardwareProfileGql,
    /// The profile a schedule rule has in force over the choice, or null when
    /// no rule does and the choice applies.
    pub scheduled: Option<HardwareProfileGql>,
}

impl HardwareProfileSettings {
    // The whole answer, resolved against one probe of the machine, with the
    // WebRTC setting the pipeline has in force (off before it reports one).
    pub fn resolve(
        selected: Option<HardwareProfile>,
        probe: &SystemProfile,
        handle: &weaver_server_core::SchedulerHandle,
        include_options: bool,
    ) -> Self {
        let available = HardwareProfile::available(probe);
        let in_force = handle.hardware_profile_in_force();
        let options = if include_options {
            let memory = handle
                .proxy_runtime()
                .map(|r| r.network.i2p_memory())
                .unwrap_or_default();
            let reservations =
                Reservations::webrtc(in_force.is_some_and(|p| p.webrtc)).with_i2p(memory);
            available
                .iter()
                .map(|profile| HardwareProfileOption::resolve(*profile, probe, reservations))
                .collect()
        } else {
            Vec::new()
        };
        Self {
            // A saved choice the machine can no longer honour is not what
            // runs: the pipeline falls back to the recommendation at startup.
            selected: selected
                .filter(|chosen| available.contains(chosen))
                .map(Into::into),
            recommended: HardwareProfile::recommended(probe).into(),
            options,
            available: available.into_iter().map(Into::into).collect(),
            detected: DetectedHardware {
                memory_bytes: HardwareProfile::effective_memory_bytes(probe),
                cores: HardwareProfile::effective_cores(probe) as u32,
            },
            active: in_force
                .map_or_else(|| HardwareProfile::resolve(selected, probe), |p| p.active)
                .into(),
            scheduled: in_force.and_then(|p| p.scheduled).map(Into::into),
        }
    }
}

/// Posting to Usenet servers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, SimpleObject)]
pub struct PostingSettings {
    /// Posting is on. Off by default; while off nothing of posting runs,
    /// and the posting routes and per-server allows saved stay stored.
    pub enabled: bool,
}

/// A change to the posting settings; an omitted field keeps its value.
#[derive(Debug, Clone, Copy, InputObject)]
pub struct PostingSettingsInput {
    pub enabled: Option<bool>,
}

#[derive(Debug, Default, InputObject)]
pub struct GeneralSettingsInput {
    pub intermediate_dir: MaybeUndefined<String>,
    pub complete_dir: MaybeUndefined<String>,
    pub cleanup_after_extract: Option<bool>,
    pub delete_failed_job_files: Option<bool>,
    /// Days a history entry is kept, from 0 (forever) to 36500.
    pub history_retention_days: Option<i32>,
    pub max_retries: Option<u32>,
    pub propagation_delay_secs: Option<u32>,
    #[graphql(validator(minimum = 1, maximum = 2147483647))]
    pub max_concurrent_nzbs: Option<u32>,
    pub enable_srrdb_lookup: Option<bool>,
    pub watch_folder: Option<WatchFolderSettingsInput>,
    pub duplicate_policy: Option<DuplicatePolicySettingsInput>,
    // Replaces the global seeding policy; null removes it.
    pub seeding: MaybeUndefined<SeedingPolicyInput>,
    /// The upload cap each torrent takes, in bytes per second, when neither
    /// its rule nor its category sets one; null removes it. It does not
    /// limit usenet posting: the bandwidth upload rate (`setBandwidth`
    /// `uploadBps`) limits posting and seeding together.
    pub upload_cap: MaybeUndefined<u64>,
    pub torrent: Option<TorrentSettingsInput>,
    pub posting: Option<PostingSettingsInput>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, SimpleObject)]
pub struct DuplicatePolicySettings {
    pub strict_active_or_success: DuplicateActionGql,
    pub strict_failed_or_cancelled: DuplicateActionGql,
    pub article_layout_active_or_success: DuplicateActionGql,
    pub article_layout_failed_or_cancelled: DuplicateActionGql,
    pub article_set: DuplicateActionGql,
    pub normalized_name: DuplicateActionGql,
}

impl From<DuplicatePolicy> for DuplicatePolicySettings {
    fn from(value: DuplicatePolicy) -> Self {
        Self {
            strict_active_or_success: value.strict_active_or_success.into(),
            strict_failed_or_cancelled: value.strict_failed_or_cancelled.into(),
            article_layout_active_or_success: value.article_layout_active_or_success.into(),
            article_layout_failed_or_cancelled: value.article_layout_failed_or_cancelled.into(),
            article_set: value.article_set.into(),
            normalized_name: value.normalized_name.into(),
        }
    }
}

#[derive(Debug, Clone, InputObject)]
pub struct DuplicatePolicySettingsInput {
    pub strict_active_or_success: Option<DuplicateActionGql>,
    pub strict_failed_or_cancelled: Option<DuplicateActionGql>,
    pub article_layout_active_or_success: Option<DuplicateActionGql>,
    pub article_layout_failed_or_cancelled: Option<DuplicateActionGql>,
    pub article_set: Option<DuplicateActionGql>,
    pub normalized_name: Option<DuplicateActionGql>,
}

/// How the watch folder is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "WatchFolderMode")]
pub enum WatchFolderModeGql {
    Off,
    /// Listed every poll interval.
    Polling,
    /// Read as the system tells of a change.
    Realtime,
}

impl From<WatchFolderMode> for WatchFolderModeGql {
    fn from(mode: WatchFolderMode) -> Self {
        match mode {
            WatchFolderMode::Off => Self::Off,
            WatchFolderMode::Polling => Self::Polling,
            WatchFolderMode::Realtime => Self::Realtime,
        }
    }
}

impl From<WatchFolderModeGql> for WatchFolderMode {
    fn from(mode: WatchFolderModeGql) -> Self {
        match mode {
            WatchFolderModeGql::Off => Self::Off,
            WatchFolderModeGql::Polling => Self::Polling,
            WatchFolderModeGql::Realtime => Self::Realtime,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct WatchFolderSettings {
    pub mode: WatchFolderModeGql,
    pub path: Option<String>,
    pub poll_interval_secs: u64,
    pub stability_secs: u64,
    pub category_from_subfolders: bool,
    pub scanning_paused: bool,
}

impl From<&weaver_server_core::watch_folder::WatchFolderConfig> for WatchFolderSettings {
    fn from(value: &weaver_server_core::watch_folder::WatchFolderConfig) -> Self {
        Self {
            mode: value.mode.into(),
            path: value.path.clone(),
            poll_interval_secs: value.poll_interval_secs,
            stability_secs: value.stability_secs,
            category_from_subfolders: value.category_from_subfolders,
            scanning_paused: value.scanning_paused,
        }
    }
}

#[derive(Debug, Clone, Default, InputObject)]
pub struct WatchFolderSettingsInput {
    pub mode: Option<WatchFolderModeGql>,
    pub path: MaybeUndefined<String>,
    pub poll_interval_secs: Option<u64>,
    pub stability_secs: Option<u64>,
    pub category_from_subfolders: Option<bool>,
    pub scanning_paused: Option<bool>,
}

/// Why a scan skipped, refused or put off an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "WatchFolderScanReason")]
pub enum WatchFolderScanReasonGql {
    /// Its subfolder names no category.
    UnknownCategory,
    /// Its name carries a marker of an earlier scan.
    Marked,
    /// A later part of an archive set whose first part is not here.
    AwaitsFirstVolume,
    /// Not a kind of input that is taken.
    Unsupported,
    /// Its name is not valid UTF-8.
    NotUtf8,
    /// It is still being written.
    NotStable,
    /// It could not be renamed while it is read.
    ClaimFailed,
    /// Reading it ended before it had an answer.
    IntakeFailed,
    /// It could not be read this time.
    NotReadable,
    /// It holds no NZB.
    NoNzbs,
    /// It holds more NZBs than one input may.
    TooManyNzbs,
    /// What it holds is over the size limit.
    TooLarge,
    /// Its archive or compression could not be read.
    Damaged,
    /// An entry's path leads out of its archive.
    UnsafePath,
    /// Every NZB it holds was refused.
    AllRefused,
    /// One NZB or torrent of it made no job.
    EntryRefused,
    /// No NZB of it could be added this time.
    AllPutOff,
    /// It was put off for as long as an input may be.
    PutOffTooLong,
    /// Its own name could not be given back.
    RestoreFailed,
    /// It could not be marked as done.
    MarkFailed,
    /// An entry of the folder could not be read.
    FolderNotReadable,
    /// A claim left by an earlier run could not be undone.
    ClaimRecoveryFailed,
}

impl From<weaver_server_core::watch_folder::ScanReason> for WatchFolderScanReasonGql {
    fn from(reason: weaver_server_core::watch_folder::ScanReason) -> Self {
        use weaver_server_core::watch_folder::ScanReason;
        match reason {
            ScanReason::UnknownCategory => Self::UnknownCategory,
            ScanReason::Marked => Self::Marked,
            ScanReason::AwaitsFirstVolume => Self::AwaitsFirstVolume,
            ScanReason::Unsupported => Self::Unsupported,
            ScanReason::NotUtf8 => Self::NotUtf8,
            ScanReason::NotStable => Self::NotStable,
            ScanReason::ClaimFailed => Self::ClaimFailed,
            ScanReason::IntakeFailed => Self::IntakeFailed,
            ScanReason::NotReadable => Self::NotReadable,
            ScanReason::NoNzbs => Self::NoNzbs,
            ScanReason::TooManyNzbs => Self::TooManyNzbs,
            ScanReason::TooLarge => Self::TooLarge,
            ScanReason::Damaged => Self::Damaged,
            ScanReason::UnsafePath => Self::UnsafePath,
            ScanReason::AllRefused => Self::AllRefused,
            ScanReason::EntryRefused => Self::EntryRefused,
            ScanReason::AllPutOff => Self::AllPutOff,
            ScanReason::PutOffTooLong => Self::PutOffTooLong,
            ScanReason::RestoreFailed => Self::RestoreFailed,
            ScanReason::MarkFailed => Self::MarkFailed,
            ScanReason::FolderNotReadable => Self::FolderNotReadable,
            ScanReason::ClaimRecoveryFailed => Self::ClaimRecoveryFailed,
        }
    }
}

/// What a scan renamed a source for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "WatchFolderMarker")]
pub enum WatchFolderMarkerGql {
    /// Its NZBs are in the queue.
    Queued,
    /// None of it was taken.
    Error,
    /// A part of it was taken.
    Partial,
    /// A claim left by an earlier run was given its name back.
    Recovered,
}

impl From<weaver_server_core::watch_folder::RenamedAs> for WatchFolderMarkerGql {
    fn from(renamed: weaver_server_core::watch_folder::RenamedAs) -> Self {
        use weaver_server_core::watch_folder::{Marker, RenamedAs};
        match renamed {
            RenamedAs::Marked(Marker::Queued) => Self::Queued,
            RenamedAs::Marked(Marker::Error) => Self::Error,
            RenamedAs::Marked(Marker::Partial) => Self::Partial,
            RenamedAs::Recovered => Self::Recovered,
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct WatchFolderScanIssue {
    pub path: String,
    pub reason: WatchFolderScanReasonGql,
    /// The file, size or error the reason is about, in words; null where the
    /// reason says it all.
    pub detail: Option<String>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct WatchFolderMarkerRename {
    pub from: String,
    pub to: String,
    pub marker: WatchFolderMarkerGql,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct WatchFolderScanReport {
    pub discovered_files: Vec<String>,
    pub queued_nzbs: Vec<String>,
    pub skipped_inputs: Vec<WatchFolderScanIssue>,
    pub permanent_errors: Vec<WatchFolderScanIssue>,
    pub transient_errors: Vec<WatchFolderScanIssue>,
    pub marker_renamed_sources: Vec<WatchFolderMarkerRename>,
}

impl From<weaver_server_core::watch_folder::WatchFolderScanReport> for WatchFolderScanReport {
    fn from(value: weaver_server_core::watch_folder::WatchFolderScanReport) -> Self {
        Self {
            discovered_files: value.discovered_files,
            queued_nzbs: value.queued_nzbs,
            skipped_inputs: value
                .skipped_inputs
                .into_iter()
                .map(WatchFolderScanIssue::from)
                .collect(),
            permanent_errors: value
                .permanent_errors
                .into_iter()
                .map(WatchFolderScanIssue::from)
                .collect(),
            transient_errors: value
                .transient_errors
                .into_iter()
                .map(WatchFolderScanIssue::from)
                .collect(),
            marker_renamed_sources: value
                .marker_renamed_sources
                .into_iter()
                .map(
                    <WatchFolderMarkerRename as From<
                        weaver_server_core::watch_folder::MarkerRename,
                    >>::from,
                )
                .collect(),
        }
    }
}

impl From<weaver_server_core::watch_folder::ScanIssue> for WatchFolderScanIssue {
    fn from(value: weaver_server_core::watch_folder::ScanIssue) -> Self {
        Self {
            path: value.path,
            reason: value.reason.reason().into(),
            detail: value.reason.detail(),
        }
    }
}

impl From<weaver_server_core::watch_folder::MarkerRename> for WatchFolderMarkerRename {
    fn from(value: weaver_server_core::watch_folder::MarkerRename) -> Self {
        Self {
            from: value.from,
            to: value.to,
            marker: value.marker.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "ScheduleTrack")]
pub enum ScheduleTrackGql {
    Downloads,
    Torrents,
    PostProcessing,
    WatchFolder,
    Rss,
    Speed,
    Split,
    Profile,
    Quota,
    Server,
    OneShot,
}

#[derive(Clone, Copy, SimpleObject, InputObject)]
#[graphql(input_name = "SchedulePruneFilesInput")]
pub struct SchedulePruneFiles {
    pub delete_files: bool,
}

impl From<weaver_server_core::bandwidth::PruneFiles> for SchedulePruneFiles {
    fn from(value: weaver_server_core::bandwidth::PruneFiles) -> Self {
        Self {
            delete_files: value.delete_files,
        }
    }
}

impl From<SchedulePruneFiles> for weaver_server_core::bandwidth::PruneFiles {
    fn from(value: SchedulePruneFiles) -> Self {
        Self {
            delete_files: value.delete_files,
        }
    }
}

/// What one speed-limit change in a rule applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ScheduleTargetKind {
    Global,
    Egress,
    Server,
}

/// One target of a `speed_limit` rule and the rates it sets, in bytes per
/// second. Null is no limit; 0 lets nothing through.
#[derive(Debug, Clone, Copy, SimpleObject, InputObject)]
#[graphql(input_name = "ScheduleSpeedLimitInput")]
pub struct ScheduleSpeedLimit {
    pub kind: ScheduleTargetKind,
    /// The egress or provider id; null for the global limit.
    pub id: Option<u32>,
    pub download: Option<u64>,
    /// Global limit only.
    pub upload: Option<u64>,
}

impl From<weaver_server_core::bandwidth::SpeedLimitChange> for ScheduleSpeedLimit {
    fn from(change: weaver_server_core::bandwidth::SpeedLimitChange) -> Self {
        use weaver_server_core::bandwidth::SpeedTarget;
        let (kind, id) = match change.target {
            SpeedTarget::Global => (ScheduleTargetKind::Global, None),
            SpeedTarget::Egress(id) => (ScheduleTargetKind::Egress, Some(id)),
            SpeedTarget::Server(id) => (ScheduleTargetKind::Server, Some(id)),
        };
        Self {
            kind,
            id,
            download: change.bytes_per_sec,
            upload: change.upload_bytes_per_sec,
        }
    }
}

impl TryFrom<ScheduleSpeedLimit> for weaver_server_core::bandwidth::SpeedLimitChange {
    type Error = ScheduleRefused;

    fn try_from(limit: ScheduleSpeedLimit) -> Result<Self, ScheduleRefused> {
        use weaver_server_core::bandwidth::SpeedTarget;
        let target = match (limit.kind, limit.id) {
            (ScheduleTargetKind::Global, _) => SpeedTarget::Global,
            (ScheduleTargetKind::Egress, Some(id)) => SpeedTarget::Egress(id),
            (ScheduleTargetKind::Server, Some(id)) => SpeedTarget::Server(id),
            (_, None) => return Err(ScheduleRefused::SpeedTargetMissing),
        };
        let change = Self {
            target,
            bytes_per_sec: limit.download,
            upload_bytes_per_sec: limit.upload,
        };
        match change.fault() {
            Some(fault) => Err(ScheduleRefused::Speed(fault)),
            None => Ok(change),
        }
    }
}

/// A day of the week a schedule runs on, or a weekly quota starts anew on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
#[graphql(name = "Weekday")]
pub enum WeekdayGql {
    #[default]
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

impl From<weaver_server_core::bandwidth::Weekday> for WeekdayGql {
    fn from(day: weaver_server_core::bandwidth::Weekday) -> Self {
        use weaver_server_core::bandwidth::Weekday;
        match day {
            Weekday::Mon => Self::Mon,
            Weekday::Tue => Self::Tue,
            Weekday::Wed => Self::Wed,
            Weekday::Thu => Self::Thu,
            Weekday::Fri => Self::Fri,
            Weekday::Sat => Self::Sat,
            Weekday::Sun => Self::Sun,
        }
    }
}

impl From<WeekdayGql> for weaver_server_core::bandwidth::Weekday {
    fn from(day: WeekdayGql) -> Self {
        match day {
            WeekdayGql::Mon => Self::Mon,
            WeekdayGql::Tue => Self::Tue,
            WeekdayGql::Wed => Self::Wed,
            WeekdayGql::Thu => Self::Thu,
            WeekdayGql::Fri => Self::Fri,
            WeekdayGql::Sat => Self::Sat,
            WeekdayGql::Sun => Self::Sun,
        }
    }
}

#[derive(SimpleObject)]
pub struct Schedule {
    pub id: String,
    pub enabled: bool,
    pub label: String,
    pub days: Vec<WeekdayGql>,
    pub time: String,
    pub times: Vec<String>,
    pub every_hour_at_minute: Option<u8>,
    pub server_id: Option<u32>,
    pub server_active: Option<bool>,
    pub quota_metering_enabled: Option<bool>,
    /// The egress a `set_quota_metering` rule applies to; null for every
    /// egress.
    pub quota_egress_id: Option<u32>,
    pub prune_failed: Option<SchedulePruneFiles>,
    pub prune_completed: Option<SchedulePruneFiles>,
    pub prune_cancelled: Option<SchedulePruneFiles>,
    pub action_type: ActionWord,
    /// The class of job a `pause_class` or `resume_class` rule holds; null
    /// for every other action.
    #[graphql(name = "class")]
    pub held_class: Option<ProtocolGql>,
    /// Rules on this track hold independently of every other track. A rule
    /// touching several tracks reports the first.
    pub track: ScheduleTrackGql,
    /// The global rate a `speed_limit` rule sets, if it sets one.
    #[graphql(deprecation = "Use speedLimits.")]
    pub speed_limit_bytes: Option<u64>,
    /// Every target a `speed_limit` rule sets, global first, then each
    /// egress, then each provider. Empty for every other action.
    pub speed_limits: Vec<ScheduleSpeedLimit>,
    /// The profile a `hardware_profile` rule puts in force; null for every
    /// other action.
    pub hardware_profile: Option<HardwareProfileGql>,
    /// Usenet's percentage of the download limit a `bandwidth_split` rule
    /// puts in force; null lifts back to the operator's split, and is null
    /// for every other action.
    pub split_usenet_pct: Option<u8>,
}

impl From<weaver_server_core::bandwidth::ScheduleEntry> for Schedule {
    fn from(e: weaver_server_core::bandwidth::ScheduleEntry) -> Self {
        use weaver_server_core::bandwidth::{
            QuotaTarget, ScheduleAction, ScheduleTrack, SpeedTarget,
        };
        let track = match e.action.tracks().first() {
            Some(ScheduleTrack::Downloads) => ScheduleTrackGql::Downloads,
            // A held class keeps its own lane, a fixed value the web lays
            // out and names; the pipeline has no hold apart and would sit
            // on the downloads lane.
            Some(ScheduleTrack::Class(class)) => match class.protocol() {
                Protocol::Nzb => ScheduleTrackGql::Downloads,
                Protocol::Torrent => ScheduleTrackGql::Torrents,
            },
            Some(ScheduleTrack::PostProcessing) => ScheduleTrackGql::PostProcessing,
            Some(ScheduleTrack::WatchFolder) => ScheduleTrackGql::WatchFolder,
            Some(ScheduleTrack::Rss) => ScheduleTrackGql::Rss,
            Some(ScheduleTrack::Speed(_)) => ScheduleTrackGql::Speed,
            Some(ScheduleTrack::Split) => ScheduleTrackGql::Split,
            Some(ScheduleTrack::Profile) => ScheduleTrackGql::Profile,
            Some(ScheduleTrack::Quota(_)) => ScheduleTrackGql::Quota,
            Some(ScheduleTrack::Server(_)) => ScheduleTrackGql::Server,
            None => ScheduleTrackGql::OneShot,
        };
        let (server_id, server_active) = match e.action {
            ScheduleAction::SetServerActive { server_id, active } => {
                (Some(server_id), Some(active))
            }
            _ => (None, None),
        };
        let (quota_metering_enabled, quota_egress_id) = match e.action {
            ScheduleAction::SetQuotaMetering { enabled, target } => (
                Some(enabled),
                match target {
                    QuotaTarget::AllEgresses => None,
                    QuotaTarget::Egress(id) => Some(id),
                },
            ),
            _ => (None, None),
        };
        let (prune_failed, prune_completed, prune_cancelled) = match e.action {
            ScheduleAction::PruneHistory {
                failed,
                completed,
                cancelled,
            } => (
                failed.map(Into::into),
                completed.map(Into::into),
                cancelled.map(Into::into),
            ),
            _ => (None, None, None),
        };
        let held_class = match e.action {
            ScheduleAction::PauseClass { class } | ScheduleAction::ResumeClass { class } => {
                Some(class.protocol().into())
            }
            _ => None,
        };
        let mut hardware_profile = None;
        let mut split_usenet_pct = None;
        let mut speed_limits = Vec::new();
        let mut speed_limit_bytes = None;
        let action_type = match &e.action {
            ScheduleAction::Pause => ActionWord::Pause,
            ScheduleAction::Resume => ActionWord::Resume,
            ScheduleAction::PauseAll => ActionWord::PauseAll,
            ScheduleAction::PauseClass { .. } => ActionWord::PauseClass,
            ScheduleAction::ResumeClass { .. } => ActionWord::ResumeClass,
            ScheduleAction::PausePostProcessing => ActionWord::PausePostProcessing,
            ScheduleAction::ResumePostProcessing => ActionWord::ResumePostProcessing,
            ScheduleAction::PauseWatchFolderScanning => ActionWord::PauseWatchFolderScanning,
            ScheduleAction::ResumeWatchFolderScanning => ActionWord::ResumeWatchFolderScanning,
            ScheduleAction::PauseRss => ActionWord::PauseRss,
            ScheduleAction::ResumeRss => ActionWord::ResumeRss,
            ScheduleAction::SetServerActive { .. } => ActionWord::SetServerActive,
            ScheduleAction::SetQuotaMetering { .. } => ActionWord::SetQuotaMetering,
            ScheduleAction::PruneHistory { .. } => ActionWord::PruneHistory,
            ScheduleAction::SpeedLimit { limits } => {
                speed_limit_bytes = limits
                    .iter()
                    .find(|change| change.target == SpeedTarget::Global)
                    .and_then(|change| change.bytes_per_sec);
                speed_limits = limits.iter().copied().map(Into::into).collect();
                ActionWord::SpeedLimit
            }
            ScheduleAction::HardwareProfile { profile } => {
                hardware_profile = Some((*profile).into());
                ActionWord::HardwareProfile
            }
            ScheduleAction::BandwidthSplit { usenet_pct } => {
                split_usenet_pct = *usenet_pct;
                ActionWord::BandwidthSplit
            }
        };
        Self {
            id: e.id,
            track,
            enabled: e.enabled,
            label: e.label,
            days: e.days.into_iter().map(Into::into).collect(),
            time: e.time,
            times: e.times,
            every_hour_at_minute: e.every_hour_at_minute,
            server_id,
            server_active,
            quota_metering_enabled,
            quota_egress_id,
            prune_failed,
            prune_completed,
            prune_cancelled,
            action_type,
            held_class,
            speed_limit_bytes,
            speed_limits,
            hardware_profile,
            split_usenet_pct,
        }
    }
}

#[derive(InputObject)]
pub struct ScheduleInput {
    pub enabled: Option<bool>,
    pub label: Option<String>,
    pub days: Option<Vec<WeekdayGql>>,
    pub time: String,
    pub times: Option<Vec<String>>,
    pub every_hour_at_minute: Option<u8>,
    pub server_id: Option<u32>,
    pub server_active: Option<bool>,
    pub quota_metering_enabled: Option<bool>,
    /// The egress a `set_quota_metering` rule applies to; omit for every
    /// egress.
    pub quota_egress_id: Option<u32>,
    pub prune_failed: Option<SchedulePruneFiles>,
    pub prune_completed: Option<SchedulePruneFiles>,
    pub prune_cancelled: Option<SchedulePruneFiles>,
    pub action_type: ActionWord,
    /// The class of job a `pause_class` or `resume_class` rule holds, one
    /// with a hold of its own; refused for every other action.
    #[graphql(name = "class")]
    pub held_class: Option<ProtocolGql>,
    /// A global rate for a `speed_limit` rule, read only when `speedLimits`
    /// is omitted. 0 is no limit.
    #[graphql(deprecation = "Use speedLimits.")]
    pub speed_limit_bytes: Option<u64>,
    /// Every target a `speed_limit` rule sets. A target left out is left as
    /// it is.
    pub speed_limits: Option<Vec<ScheduleSpeedLimit>>,
    /// Required when the action is `hardware_profile`, ignored otherwise.
    pub hardware_profile: Option<HardwareProfileGql>,
    /// Usenet's percentage of the download limit for a `bandwidth_split`
    /// rule, 1 to 99; omit to lift back to the operator's split. Ignored
    /// for every other action.
    pub split_usenet_pct: Option<u8>,
}

/// What a schedule rule does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "ScheduleActionType")]
pub enum ActionWord {
    Pause,
    Resume,
    PauseAll,
    PauseClass,
    ResumeClass,
    PausePostProcessing,
    ResumePostProcessing,
    PauseWatchFolderScanning,
    ResumeWatchFolderScanning,
    PauseRss,
    ResumeRss,
    SetServerActive,
    SetQuotaMetering,
    PruneHistory,
    SpeedLimit,
    HardwareProfile,
    BandwidthSplit,
}

impl ActionWord {
    /// The name a refusal calls it by.
    const fn as_str(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::Resume => "resume",
            Self::PauseAll => "pause_all",
            Self::PauseClass => "pause_class",
            Self::ResumeClass => "resume_class",
            Self::PausePostProcessing => "pause_post_processing",
            Self::ResumePostProcessing => "resume_post_processing",
            Self::PauseWatchFolderScanning => "pause_watch_folder_scanning",
            Self::ResumeWatchFolderScanning => "resume_watch_folder_scanning",
            Self::PauseRss => "pause_rss",
            Self::ResumeRss => "resume_rss",
            Self::SetServerActive => "set_server_active",
            Self::SetQuotaMetering => "set_quota_metering",
            Self::PruneHistory => "prune_history",
            Self::SpeedLimit => "speed_limit",
            Self::HardwareProfile => "hardware_profile",
            Self::BandwidthSplit => "bandwidth_split",
        }
    }
}

/// Why a schedule rule was not taken as entered.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScheduleRefused {
    #[error("hourly schedules are only supported for pruning history")]
    HourlyOnlyForPruning,
    #[error("hourly minute must be between 0 and 59")]
    HourlyMinute,
    #[error("choose multiple times or hourly, not both")]
    TimesAndHourly,
    #[error("schedule times must be HH:MM, with at most 24 times per rule")]
    Times,
    #[error("a speed_limit schedule takes one time of day")]
    SpeedTimes,
    #[error("a speed_limit schedule needs at least one limit")]
    NoSpeedLimit,
    #[error("speed limit is too large")]
    SpeedTooLarge,
    #[error("an egress or provider speed limit needs its id")]
    SpeedTargetMissing,
    #[error("{0}")]
    Speed(weaver_server_core::bandwidth::model::SpeedLimitFault),
    #[error("{0}")]
    Split(weaver_server_core::bandwidth::limits::SplitOutOfRange),
    #[error("set_server_active requires serverId and serverActive")]
    ServerAndActive,
    #[error("set_server_active requires serverId")]
    ServerMissing,
    #[error("set_server_active requires serverActive")]
    ActiveMissing,
    #[error("set_quota_metering requires quotaMeteringEnabled")]
    QuotaMetering,
    #[error("prune_history requires at least one status")]
    NothingToPrune,
    #[error("a hardware_profile schedule needs a hardwareProfile")]
    NoProfile,
    /// This machine cannot offer the profile.
    #[error("{0}")]
    Profile(weaver_server_core::runtime::hardware_profile::ProfileUnmet),
    #[error("a {} schedule takes no class", .0.as_str())]
    TakesNoClass(ActionWord),
    #[error("a {} schedule needs a class", .0.as_str())]
    NeedsClass(ActionWord),
    #[error("the {} class has no pause of its own", .0.as_str())]
    ClassHasNoHold(Protocol),
}

impl ScheduleInput {
    // The changes a `speed_limit` rule makes, global first, then each egress,
    // then each provider. A target named twice keeps its last value.
    fn speed_limit_changes(
        &self,
    ) -> Result<Vec<weaver_server_core::bandwidth::SpeedLimitChange>, ScheduleRefused> {
        use weaver_server_core::bandwidth::{SpeedLimitChange, SpeedTarget};
        let mut changes: Vec<SpeedLimitChange> = match &self.speed_limits {
            Some(limits) => limits
                .iter()
                .copied()
                .map(SpeedLimitChange::try_from)
                .collect::<Result<_, _>>()?,
            None => self
                .speed_limit_bytes
                .map(|bytes_per_sec| SpeedLimitChange {
                    target: SpeedTarget::Global,
                    bytes_per_sec: (bytes_per_sec != 0).then_some(bytes_per_sec),
                    upload_bytes_per_sec: None,
                })
                .into_iter()
                .collect(),
        };
        // Egress and provider limits are stored as signed 64-bit values.
        if changes.iter().any(|change| {
            [change.bytes_per_sec, change.upload_bytes_per_sec]
                .into_iter()
                .flatten()
                .any(|rate| i64::try_from(rate).is_err())
        }) {
            return Err(ScheduleRefused::SpeedTooLarge);
        }
        let mut seen = std::collections::HashSet::new();
        changes.reverse();
        changes.retain(|change| seen.insert(change.target));
        changes.sort_by_key(|change| match change.target {
            SpeedTarget::Global => (0, 0),
            SpeedTarget::Egress(id) => (1, id),
            SpeedTarget::Server(id) => (2, id),
        });
        Ok(changes)
    }

    // Refuse a rule [`Self::into_entry`] would not build as asked. A
    // `hardware_profile` rule needs a profile, and one this machine can
    // honour: a rule that could never apply is refused by name here rather
    // than saved and skipped every time it fires.
    pub fn validate(&self, probe: &SystemProfile) -> Result<(), ScheduleRefused> {
        self.class_action()?;
        let action = self.action_type;
        let one_shot = action == ActionWord::PruneHistory;
        if let Some(minute) = self.every_hour_at_minute {
            if !one_shot {
                return Err(ScheduleRefused::HourlyOnlyForPruning);
            }
            if minute > 59 {
                return Err(ScheduleRefused::HourlyMinute);
            }
            if self.times.as_ref().is_some_and(|times| !times.is_empty()) {
                return Err(ScheduleRefused::TimesAndHourly);
            }
        }
        if action == ActionWord::SpeedLimit
            && self.times.as_ref().is_some_and(|times| times.len() > 1)
        {
            return Err(ScheduleRefused::SpeedTimes);
        }
        if weaver_server_core::bandwidth::schedule::parse_time(&self.time).is_none()
            || self.times.as_ref().is_some_and(|times| {
                times.len() > 24
                    || times.iter().any(|time| {
                        weaver_server_core::bandwidth::schedule::parse_time(time).is_none()
                    })
            })
        {
            return Err(ScheduleRefused::Times);
        }
        if action == ActionWord::SpeedLimit && self.speed_limit_changes()?.is_empty() {
            return Err(ScheduleRefused::NoSpeedLimit);
        }
        if action == ActionWord::BandwidthSplit
            && let Some(usenet_pct) = self.split_usenet_pct
        {
            weaver_server_core::bandwidth::BandwidthSplit::new(usenet_pct)
                .map_err(ScheduleRefused::Split)?;
        }
        if action == ActionWord::SetServerActive
            && (self.server_id.is_none() || self.server_active.is_none())
        {
            return Err(ScheduleRefused::ServerAndActive);
        }
        if action == ActionWord::SetQuotaMetering && self.quota_metering_enabled.is_none() {
            return Err(ScheduleRefused::QuotaMetering);
        }
        if action == ActionWord::PruneHistory
            && self.prune_failed.is_none()
            && self.prune_completed.is_none()
            && self.prune_cancelled.is_none()
        {
            return Err(ScheduleRefused::NothingToPrune);
        }
        if action != ActionWord::HardwareProfile {
            return Ok(());
        }
        let Some(profile) = self.hardware_profile else {
            return Err(ScheduleRefused::NoProfile);
        };
        match HardwareProfile::from(profile).unmet_requirement(probe) {
            Some(requirement) => Err(ScheduleRefused::Profile(requirement)),
            None => Ok(()),
        }
    }

    // The pause or resume of one class's own hold this rule names, if it
    // names one: `pause_class` or `resume_class` and a class with a hold of
    // its own. A class named on any other action is refused.
    fn class_action(
        &self,
    ) -> Result<Option<weaver_server_core::bandwidth::ScheduleAction>, ScheduleRefused> {
        use weaver_server_core::bandwidth::ScheduleAction;
        let word = match self.action_type {
            word @ (ActionWord::PauseClass | ActionWord::ResumeClass) => word,
            _ => {
                return match self.held_class {
                    Some(_) => Err(ScheduleRefused::TakesNoClass(self.action_type)),
                    None => Ok(None),
                };
            }
        };
        let protocol = Protocol::from(self.held_class.ok_or(ScheduleRefused::NeedsClass(word))?);
        let class = HeldClass::of(protocol).ok_or(ScheduleRefused::ClassHasNoHold(protocol))?;
        Ok(Some(if word == ActionWord::PauseClass {
            ScheduleAction::PauseClass { class }
        } else {
            ScheduleAction::ResumeClass { class }
        }))
    }

    pub fn into_entry(
        self,
    ) -> Result<weaver_server_core::bandwidth::ScheduleEntry, ScheduleRefused> {
        use weaver_server_core::bandwidth::{QuotaTarget, ScheduleAction};

        let action = match self.class_action()? {
            Some(action) => action,
            None => match self.action_type {
                ActionWord::Pause => ScheduleAction::Pause,
                ActionWord::Resume => ScheduleAction::Resume,
                ActionWord::PauseAll => ScheduleAction::PauseAll,
                ActionWord::PausePostProcessing => ScheduleAction::PausePostProcessing,
                ActionWord::ResumePostProcessing => ScheduleAction::ResumePostProcessing,
                ActionWord::PauseWatchFolderScanning => ScheduleAction::PauseWatchFolderScanning,
                ActionWord::ResumeWatchFolderScanning => ScheduleAction::ResumeWatchFolderScanning,
                ActionWord::PauseRss => ScheduleAction::PauseRss,
                ActionWord::ResumeRss => ScheduleAction::ResumeRss,
                ActionWord::SetServerActive => ScheduleAction::SetServerActive {
                    server_id: self.server_id.ok_or(ScheduleRefused::ServerMissing)?,
                    active: self.server_active.ok_or(ScheduleRefused::ActiveMissing)?,
                },
                ActionWord::SetQuotaMetering => ScheduleAction::SetQuotaMetering {
                    enabled: self
                        .quota_metering_enabled
                        .ok_or(ScheduleRefused::QuotaMetering)?,
                    target: self
                        .quota_egress_id
                        .map_or(QuotaTarget::AllEgresses, QuotaTarget::Egress),
                },
                ActionWord::PruneHistory => ScheduleAction::PruneHistory {
                    failed: self.prune_failed.map(Into::into),
                    completed: self.prune_completed.map(Into::into),
                    cancelled: self.prune_cancelled.map(Into::into),
                },
                ActionWord::SpeedLimit => {
                    let limits = self.speed_limit_changes()?;
                    if limits.is_empty() {
                        return Err(ScheduleRefused::NoSpeedLimit);
                    }
                    ScheduleAction::SpeedLimit { limits }
                }
                ActionWord::BandwidthSplit => ScheduleAction::BandwidthSplit {
                    usenet_pct: self.split_usenet_pct,
                },
                ActionWord::HardwareProfile => match self.hardware_profile {
                    Some(profile) => ScheduleAction::HardwareProfile {
                        profile: profile.into(),
                    },
                    None => {
                        return Err(ScheduleRefused::NoProfile);
                    }
                },
                // `class_action` answered for these two.
                word @ (ActionWord::PauseClass | ActionWord::ResumeClass) => {
                    return Err(ScheduleRefused::NeedsClass(word));
                }
            },
        };
        let days = self
            .days
            .unwrap_or_default()
            .into_iter()
            .map(Into::into)
            .collect();
        Ok(weaver_server_core::bandwidth::ScheduleEntry {
            id: format!(
                "sched-{:x}",
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis()
            ),
            enabled: self.enabled.unwrap_or(true),
            label: self.label.unwrap_or_default(),
            days,
            time: self
                .times
                .as_ref()
                .and_then(|times| times.first())
                .cloned()
                .unwrap_or(self.time),
            times: self.times.unwrap_or_default(),
            every_hour_at_minute: self.every_hour_at_minute,
            action,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
#[graphql(name = "SeedingGoalMode")]
pub enum SeedingGoalModeGql {
    #[default]
    Any,
    All,
}

impl From<weaver_server_core::settings::SeedingGoalMode> for SeedingGoalModeGql {
    fn from(value: weaver_server_core::settings::SeedingGoalMode) -> Self {
        use weaver_server_core::settings::SeedingGoalMode;
        match value {
            SeedingGoalMode::Any => Self::Any,
            SeedingGoalMode::All => Self::All,
        }
    }
}

impl From<SeedingGoalModeGql> for weaver_server_core::settings::SeedingGoalMode {
    fn from(value: SeedingGoalModeGql) -> Self {
        match value {
            SeedingGoalModeGql::Any => Self::Any,
            SeedingGoalModeGql::All => Self::All,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
#[graphql(name = "SeedingAction")]
pub enum SeedingActionGql {
    #[default]
    Stop,
    Remove,
    RemoveWithData,
    /// Seeds on, super-seeding once it is a whole seed.
    SuperSeed,
}

impl From<weaver_server_core::settings::SeedingAction> for SeedingActionGql {
    fn from(value: weaver_server_core::settings::SeedingAction) -> Self {
        use weaver_server_core::settings::SeedingAction;
        match value {
            SeedingAction::Stop => Self::Stop,
            SeedingAction::Remove => Self::Remove,
            SeedingAction::RemoveWithData => Self::RemoveWithData,
            SeedingAction::SuperSeed => Self::SuperSeed,
        }
    }
}

impl From<SeedingActionGql> for weaver_server_core::settings::SeedingAction {
    fn from(value: SeedingActionGql) -> Self {
        match value {
            SeedingActionGql::Stop => Self::Stop,
            SeedingActionGql::Remove => Self::Remove,
            SeedingActionGql::RemoveWithData => Self::RemoveWithData,
            SeedingActionGql::SuperSeed => Self::SuperSeed,
        }
    }
}

/// Which seconds a seed-time goal counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
#[graphql(name = "SeedTimeCounting")]
pub enum SeedTimeCountingGql {
    /// Every second the torrent has seeded.
    #[default]
    Cumulative,
    /// The seconds since it last stopped seeding.
    Consecutive,
}

impl From<weaver_server_core::settings::SeedTimeCounting> for SeedTimeCountingGql {
    fn from(value: weaver_server_core::settings::SeedTimeCounting) -> Self {
        use weaver_server_core::settings::SeedTimeCounting;
        match value {
            SeedTimeCounting::Cumulative => Self::Cumulative,
            SeedTimeCounting::Consecutive => Self::Consecutive,
        }
    }
}

impl From<SeedTimeCountingGql> for weaver_server_core::settings::SeedTimeCounting {
    fn from(value: SeedTimeCountingGql) -> Self {
        match value {
            SeedTimeCountingGql::Cumulative => Self::Cumulative,
            SeedTimeCountingGql::Consecutive => Self::Consecutive,
        }
    }
}

/// How a level holds one setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "LeafState")]
pub enum LeafStateGql {
    /// Taken from the level above.
    Inherit,
    /// Switched off here: no goal, no cap.
    Off,
    /// Set here, to `value`.
    Set,
}

/// One setting at one level.
#[derive(Debug, Clone, Copy, PartialEq, SimpleObject)]
#[graphql(concrete(name = "RatioLeaf", params(f64)))]
#[graphql(concrete(name = "MinutesLeaf", params(u32)))]
#[graphql(concrete(name = "BpsLeaf", params(u64)))]
#[graphql(concrete(name = "GoalModeLeaf", params(SeedingGoalModeGql)))]
#[graphql(concrete(name = "SeedingActionLeaf", params(SeedingActionGql)))]
#[graphql(concrete(name = "SeedTimeCountingLeaf", params(SeedTimeCountingGql)))]
pub struct LeafGql<T: OutputType> {
    pub state: LeafStateGql,
    /// The value while `state` is `SET`.
    pub value: Option<T>,
}

impl<T: OutputType> LeafGql<T> {
    pub fn of<U: Into<T>>(leaf: Leaf<U>) -> Self {
        match leaf {
            Leaf::Inherit => Self {
                state: LeafStateGql::Inherit,
                value: None,
            },
            Leaf::Off => Self {
                state: LeafStateGql::Off,
                value: None,
            },
            Leaf::Set(value) => Self {
                state: LeafStateGql::Set,
                value: Some(value.into()),
            },
        }
    }
}

/// One setting at one level; `value` is given with `SET` and only then.
#[derive(Debug, Clone, Copy, InputObject)]
#[graphql(concrete(name = "RatioLeafInput", params(f64)))]
#[graphql(concrete(name = "MinutesLeafInput", params(u32)))]
#[graphql(concrete(name = "BpsLeafInput", params(u64)))]
#[graphql(concrete(name = "GoalModeLeafInput", params(SeedingGoalModeGql)))]
#[graphql(concrete(name = "SeedingActionLeafInput", params(SeedingActionGql)))]
#[graphql(concrete(name = "SeedTimeCountingLeafInput", params(SeedTimeCountingGql)))]
pub struct LeafInput<T: InputType> {
    pub state: LeafStateGql,
    pub value: Option<T>,
}

impl<T: InputType> LeafInput<T> {
    pub fn into_leaf<U: From<T>>(self) -> graphql_turbo::Result<Leaf<U>> {
        match (self.state, self.value) {
            (LeafStateGql::Inherit, None) => Ok(Leaf::Inherit),
            (LeafStateGql::Off, None) => Ok(Leaf::Off),
            (LeafStateGql::Set, Some(value)) => Ok(Leaf::Set(value.into())),
            (LeafStateGql::Set, None) => Err(weaver_server_api_core::auth::invalid_input(
                "a setting that is set needs its value",
            )),
            (_, Some(_)) => Err(weaver_server_api_core::auth::invalid_input(
                "only a setting that is set takes a value",
            )),
        }
    }
}

/// A leaf left out inherits.
pub fn leaf_of<T: InputType, U: From<T>>(
    input: Option<LeafInput<T>>,
) -> graphql_turbo::Result<Leaf<U>> {
    input.map_or(Ok(Leaf::Inherit), LeafInput::into_leaf)
}

/// A level a torrent takes a setting from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "SettingLevel")]
pub enum SettingLevelGql {
    Torrent,
    TrackerRule,
    Category,
    Global,
}

impl From<Level> for SettingLevelGql {
    fn from(level: Level) -> Self {
        match level {
            Level::Torrent => Self::Torrent,
            Level::TrackerRule => Self::TrackerRule,
            Level::Category => Self::Category,
            Level::Global => Self::Global,
        }
    }
}

/// Seeding terms at one level: each one inherited, off or set.
#[derive(Debug, Clone, Copy, PartialEq, SimpleObject)]
pub struct SeedingPolicySettings {
    pub ratio_goal: LeafGql<f64>,
    pub seed_time_goal_minutes: LeafGql<u32>,
    pub inactive_goal_minutes: LeafGql<u32>,
    pub mode: LeafGql<SeedingGoalModeGql>,
    pub action: LeafGql<SeedingActionGql>,
    pub seed_time_counting: LeafGql<SeedTimeCountingGql>,
}

impl From<weaver_server_core::settings::SeedingPolicy> for SeedingPolicySettings {
    fn from(value: weaver_server_core::settings::SeedingPolicy) -> Self {
        Self {
            ratio_goal: LeafGql::of(value.ratio_goal),
            seed_time_goal_minutes: LeafGql::of(value.seed_time_goal_minutes),
            inactive_goal_minutes: LeafGql::of(value.inactive_goal_minutes),
            mode: LeafGql::of(value.mode),
            action: LeafGql::of(value.action),
            seed_time_counting: LeafGql::of(value.seed_time_counting),
        }
    }
}

/// Seeding terms at one level; a term left out inherits.
#[derive(Debug, Clone, Copy, InputObject)]
pub struct SeedingPolicyInput {
    pub ratio_goal: Option<LeafInput<f64>>,
    pub seed_time_goal_minutes: Option<LeafInput<u32>>,
    pub inactive_goal_minutes: Option<LeafInput<u32>>,
    pub mode: Option<LeafInput<SeedingGoalModeGql>>,
    pub action: Option<LeafInput<SeedingActionGql>>,
    pub seed_time_counting: Option<LeafInput<SeedTimeCountingGql>>,
}

impl SeedingPolicyInput {
    pub fn into_policy(self) -> graphql_turbo::Result<weaver_server_core::settings::SeedingPolicy> {
        let policy = weaver_server_core::settings::SeedingPolicy {
            ratio_goal: leaf_of(self.ratio_goal)?,
            seed_time_goal_minutes: leaf_of(self.seed_time_goal_minutes)?,
            inactive_goal_minutes: leaf_of(self.inactive_goal_minutes)?,
            mode: leaf_of(self.mode)?,
            action: leaf_of(self.action)?,
            seed_time_counting: leaf_of(self.seed_time_counting)?,
        };
        policy
            .validate()
            .map_err(|fault| weaver_server_api_core::auth::invalid_input(fault.to_string()))?;
        Ok(policy)
    }
}

/// Seeding goals for the torrents announcing to the hosts it covers, and
/// whether the schedule's pause leaves them seeding until their goal is met.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct TrackerRule {
    pub id: u32,
    /// What the tracker is called; unique whatever its case.
    pub name: String,
    /// The hosts it covers, each a host, or `*.` and a domain for it and
    /// every host under it. A torrent is matched when added and at start-up.
    pub host_patterns: Vec<String>,
    /// The goals this rule sets; absent leaves them to the category and the
    /// global policy.
    pub seeding: Option<SeedingPolicySettings>,
    pub never_pause: bool,
    /// Whether its torrents' archives are extracted; absent inherits.
    pub unpack: Option<bool>,
    /// The client its torrents name themselves as; absent is Weaver.
    pub client: Option<TorrentClientGql>,
    /// Whether its torrents route through their own consumer.
    pub torrent_route: bool,
    /// Whether its torrents look for peers on the DHT; absent inherits. A
    /// private torrent does not, whatever this says.
    pub dht: Option<bool>,
    pub webrtc: Option<bool>,
    /// Whether its torrents exchange peers with their peers (PEX); absent
    /// inherits. A private torrent does not, whatever this says.
    pub pex: Option<bool>,
    /// Whether its torrents look for peers on the local network (LSD);
    /// absent inherits. A private torrent does not, whatever this says.
    pub lsd: Option<bool>,
    /// The encryption its torrents' connections are made under; absent
    /// inherits.
    pub encryption: Option<TorrentEncryptionGql>,
    /// Whether its torrents dial peers over TCP; absent inherits. The
    /// session listens as the global setting says.
    pub peer_tcp: Option<bool>,
    /// Whether its torrents dial peers over uTP; absent inherits.
    pub peer_utp: Option<bool>,
    /// The transport its torrents try first while downloading; absent
    /// inherits.
    pub prefer_downloading: Option<PeerTransportGql>,
    /// The transport its torrents try first while seeding; absent inherits.
    pub prefer_seeding: Option<PeerTransportGql>,
    /// The upload cap its torrents take in place of their category's and
    /// the global one.
    pub upload_cap: LeafGql<u64>,
    /// Whether a torrent admitted under it starts forced.
    pub forced: bool,
    /// Whether it holds a certificate for its SSL torrents.
    pub has_ssl: bool,
    /// The certificate's subject.
    pub ssl_subject: Option<String>,
    /// When the certificate expires, in milliseconds since the epoch.
    pub ssl_not_after: Option<i64>,
    /// The tracker file that filled it; absent when none binds it.
    pub bound: Option<TrackerBinding>,
    /// How many archive passwords it holds for its torrents. The values are
    /// never returned.
    pub archive_password_count: u32,
}

/// The tracker file a rule was filled from.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct TrackerBinding {
    /// The tracker's name, as its file states it.
    pub name: String,
    pub revision: String,
    /// When it was imported, in milliseconds since the epoch.
    pub imported_at: i64,
    /// The fields the file locked: dht, webrtc, pex, lsd, encryption, transports, ssl.
    pub locked: Vec<String>,
    /// The hosts the file covers, which the rule keeps while bound.
    pub host_patterns: Vec<String>,
}

impl From<tracker_file::Binding> for TrackerBinding {
    fn from(bound: tracker_file::Binding) -> Self {
        Self {
            name: bound.name,
            revision: bound.revision,
            imported_at: bound.imported_at_ms,
            locked: bound
                .locked
                .into_iter()
                .map(|field| field.as_str().to_owned())
                .collect(),
            host_patterns: bound.host_patterns,
        }
    }
}

/// What importing a tracker file would do. It holds nothing secret.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct TrackerFilePreview {
    pub name: String,
    pub revision: String,
    pub host_patterns: Vec<String>,
    /// The rule the file fills; absent makes a new rule.
    pub rule_name: Option<String>,
    pub rule_id: Option<u32>,
    pub changes: Vec<TrackerFileChange>,
    pub has_ssl: bool,
    pub ssl_subject: Option<String>,
    /// When the certificate expires, in milliseconds since the epoch.
    pub ssl_not_after: Option<i64>,
    /// How many archive passwords it carries; absent when it names none.
    pub archive_password_count: Option<u32>,
    /// Pass back to `applyTrackerFile`.
    pub fingerprint: String,
}

/// One value a tracker file sets: as the rule holds it and as the import
/// leaves it, absent when not set.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct TrackerFileChange {
    #[graphql(deprecation = "Use setting.")]
    pub field: String,
    pub setting: TrackerFileSettingGql,
    pub locked: bool,
    #[graphql(deprecation = "Use oldValue.")]
    pub old: Option<String>,
    #[graphql(deprecation = "Use newValue.")]
    pub new: Option<String>,
    pub old_value: TrackerFileValue,
    pub new_value: TrackerFileValue,
}

/// A setting a tracker file gives a value for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "TrackerFileSetting")]
pub enum TrackerFileSettingGql {
    Dht,
    Webrtc,
    Pex,
    Lsd,
    PeerTcp,
    PeerUtp,
    Encryption,
    PreferDownloading,
    PreferSeeding,
    RatioGoal,
    SeedTimeGoal,
    InactiveGoal,
    GoalMode,
    SeedingAction,
    SeedTimeCounting,
}

impl From<tracker_file::Setting> for TrackerFileSettingGql {
    fn from(setting: tracker_file::Setting) -> Self {
        use tracker_file::Setting;
        match setting {
            Setting::Dht => Self::Dht,
            Setting::Webrtc => Self::Webrtc,
            Setting::Pex => Self::Pex,
            Setting::Lsd => Self::Lsd,
            Setting::PeerTcp => Self::PeerTcp,
            Setting::PeerUtp => Self::PeerUtp,
            Setting::Encryption => Self::Encryption,
            Setting::PreferDownloading => Self::PreferDownloading,
            Setting::PreferSeeding => Self::PreferSeeding,
            Setting::RatioGoal => Self::RatioGoal,
            Setting::SeedTimeGoal => Self::SeedTimeGoal,
            Setting::InactiveGoal => Self::InactiveGoal,
            Setting::GoalMode => Self::GoalMode,
            Setting::SeedingAction => Self::SeedingAction,
            Setting::SeedTimeCounting => Self::SeedTimeCounting,
        }
    }
}

/// A value of one of those settings. While `state` is `SET`, the field of
/// its kind holds it and every other one is absent.
#[derive(Debug, Clone, Copy, PartialEq, SimpleObject)]
pub struct TrackerFileValue {
    pub state: LeafStateGql,
    pub enabled: Option<bool>,
    pub encryption: Option<TorrentEncryptionGql>,
    pub transport: Option<PeerTransportGql>,
    pub ratio: Option<f64>,
    pub minutes: Option<u32>,
    pub goal_mode: Option<SeedingGoalModeGql>,
    pub action: Option<SeedingActionGql>,
    pub counting: Option<SeedTimeCountingGql>,
}

impl From<Leaf<tracker_file::Value>> for TrackerFileValue {
    fn from(value: Leaf<tracker_file::Value>) -> Self {
        use tracker_file::Value;
        let mut held = Self {
            state: LeafStateGql::Inherit,
            enabled: None,
            encryption: None,
            transport: None,
            ratio: None,
            minutes: None,
            goal_mode: None,
            action: None,
            counting: None,
        };
        match value {
            Leaf::Inherit => {}
            Leaf::Off => held.state = LeafStateGql::Off,
            Leaf::Set(value) => {
                held.state = LeafStateGql::Set;
                match value {
                    Value::Flag(on) => held.enabled = Some(on),
                    Value::Encryption(value) => held.encryption = Some(value.into()),
                    Value::Transport(value) => held.transport = Some(value.into()),
                    Value::Ratio(value) => held.ratio = Some(value),
                    Value::Minutes(value) => held.minutes = Some(value),
                    Value::GoalMode(value) => held.goal_mode = Some(value.into()),
                    Value::Action(value) => held.action = Some(value.into()),
                    Value::Counting(value) => held.counting = Some(value.into()),
                }
            }
        }
        held
    }
}

impl From<tracker_file::Preview> for TrackerFilePreview {
    fn from(preview: tracker_file::Preview) -> Self {
        Self {
            name: preview.name,
            revision: preview.revision,
            host_patterns: preview.host_patterns,
            rule_id: preview.rule_id,
            rule_name: preview.rule_name,
            changes: preview
                .changes
                .into_iter()
                .map(|change| TrackerFileChange {
                    field: change.setting.as_str().to_owned(),
                    setting: change.setting.into(),
                    locked: change.locked,
                    old: tracker_file::value_text(change.old),
                    new: tracker_file::value_text(change.new),
                    old_value: change.old.into(),
                    new_value: change.new.into(),
                })
                .collect(),
            has_ssl: preview.has_ssl,
            ssl_subject: preview.ssl.as_ref().map(|ssl| ssl.subject.clone()),
            ssl_not_after: preview.ssl.map(|ssl| ssl.not_after_ms),
            archive_password_count: preview
                .archive_passwords
                .map(|count| u32::try_from(count).unwrap_or(u32::MAX)),
            fingerprint: preview.fingerprint,
        }
    }
}

/// The certificate and private key a tracker issued, each PEM.
#[derive(Clone, InputObject)]
pub struct TrackerCertificateInput {
    pub certificate_pem: String,
    pub private_key_pem: String,
}

// The private key is never printed.
impl std::fmt::Debug for TrackerCertificateInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrackerCertificateInput")
            .field("certificate_pem", &self.certificate_pem)
            .finish_non_exhaustive()
    }
}

impl From<weaver_server_core::settings::model::TrackerRule> for TrackerRule {
    fn from(rule: weaver_server_core::settings::model::TrackerRule) -> Self {
        let summary = rule.ssl.as_ref().and_then(|ssl| ssl.summary());
        Self {
            id: rule.id,
            name: rule.name,
            host_patterns: rule.host_patterns,
            seeding: rule.seeding.map(Into::into),
            never_pause: rule.never_pause,
            unpack: rule.unpack,
            client: rule.client.map(Into::into),
            torrent_route: rule.torrent_route,
            dht: rule.dht,
            webrtc: rule.webrtc,
            pex: rule.pex,
            lsd: rule.lsd,
            encryption: rule.encryption.map(Into::into),
            peer_tcp: rule.transports.tcp,
            peer_utp: rule.transports.utp,
            prefer_downloading: rule.transports.prefer_downloading.map(Into::into),
            prefer_seeding: rule.transports.prefer_seeding.map(Into::into),
            upload_cap: LeafGql::of(rule.upload_cap),
            forced: rule.forced,
            has_ssl: rule.ssl.is_some(),
            ssl_subject: summary.as_ref().map(|summary| summary.subject.clone()),
            ssl_not_after: summary.map(|summary| summary.not_after_ms),
            bound: rule.bound.map(Into::into),
            archive_password_count: u32::try_from(rule.archive_passwords.len()).unwrap_or(u32::MAX),
        }
    }
}

#[derive(Debug, Clone, InputObject)]
pub struct TrackerRuleInput {
    pub name: String,
    pub host_patterns: Vec<String>,
    pub seeding: Option<SeedingPolicyInput>,
    #[graphql(default)]
    pub never_pause: bool,
    pub unpack: Option<bool>,
    pub client: Option<TorrentClientGql>,
    #[graphql(default)]
    pub torrent_route: bool,
    pub dht: Option<bool>,
    pub webrtc: Option<bool>,
    pub pex: Option<bool>,
    pub lsd: Option<bool>,
    pub encryption: Option<TorrentEncryptionGql>,
    /// Left out inherits. TCP and uTP may not both be off once resolved
    /// over the global setting. A preference is kept as set; while its
    /// transport is off, the one left on is used.
    pub peer_tcp: Option<bool>,
    /// Left out inherits.
    pub peer_utp: Option<bool>,
    /// Left out inherits.
    pub prefer_downloading: Option<PeerTransportGql>,
    /// Left out inherits.
    pub prefer_seeding: Option<PeerTransportGql>,
    /// Left out inherits.
    pub upload_cap: Option<LeafInput<u64>>,
    #[graphql(default)]
    pub forced: bool,
    /// Absent keeps the rule's certificate; null clears it.
    pub ssl: MaybeUndefined<TrackerCertificateInput>,
    /// True clears the rule's archive passwords; false keeps them.
    #[graphql(default)]
    pub clear_archive_passwords: bool,
}

impl TrackerRuleInput {
    pub fn into_rule(
        self,
        id: u32,
    ) -> graphql_turbo::Result<weaver_server_core::settings::model::TrackerRule> {
        use weaver_server_core::settings::model::{TrackerCertificate, TrackerRule};
        TrackerRule {
            archive_passwords: Default::default(),
            bound: None,
            id,
            name: self.name,
            host_patterns: self.host_patterns,
            seeding: self
                .seeding
                .map(SeedingPolicyInput::into_policy)
                .transpose()?,
            never_pause: self.never_pause,
            unpack: self.unpack,
            client: self.client.map(Into::into),
            torrent_route: self.torrent_route,
            dht: self.dht,
            webrtc: self.webrtc,
            pex: self.pex,
            lsd: self.lsd,
            encryption: self.encryption.map(Into::into),
            transports: weaver_server_core::settings::TransportRule {
                tcp: self.peer_tcp,
                utp: self.peer_utp,
                prefer_downloading: self.prefer_downloading.map(Into::into),
                prefer_seeding: self.prefer_seeding.map(Into::into),
            },
            upload_cap: leaf_of(self.upload_cap)?,
            forced: self.forced,
            ssl: self.ssl.take().map(|ssl| TrackerCertificate {
                certificate_pem: ssl.certificate_pem,
                private_key_pem: ssl.private_key_pem,
            }),
        }
        .checked()
        .map_err(|fault| weaver_server_api_core::auth::invalid_input(fault.to_string()))
    }
}

/// A client a torrent may name itself as to its peers and trackers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentClient")]
pub enum TorrentClientGql {
    Weaver,
    #[graphql(name = "QBITTORRENT")]
    QBittorrent,
}

impl From<weaver_server_core::settings::Client> for TorrentClientGql {
    fn from(value: weaver_server_core::settings::Client) -> Self {
        use weaver_server_core::settings::Client;
        match value {
            Client::Weaver => Self::Weaver,
            Client::QBittorrent => Self::QBittorrent,
        }
    }
}

impl From<TorrentClientGql> for weaver_server_core::settings::Client {
    fn from(value: TorrentClientGql) -> Self {
        match value {
            TorrentClientGql::Weaver => Self::Weaver,
            TorrentClientGql::QBittorrent => Self::QBittorrent,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentEncryption")]
pub enum TorrentEncryptionGql {
    /// Each peer is tried with the handshake it last completed, plain first.
    #[default]
    Allowed,
    /// Each peer is tried with the handshake it last completed, encrypted
    /// first, and the payload is encrypted wherever the peer allows it.
    Preferred,
    Require,
    Disabled,
    /// Read as `ALLOWED`; never returned.
    #[graphql(deprecation = "Use ALLOWED.")]
    Prefer,
}

impl From<weaver_server_core::settings::TorrentEncryption> for TorrentEncryptionGql {
    fn from(value: weaver_server_core::settings::TorrentEncryption) -> Self {
        use weaver_server_core::settings::TorrentEncryption;
        match value {
            TorrentEncryption::Allowed => Self::Allowed,
            TorrentEncryption::Preferred => Self::Preferred,
            TorrentEncryption::Require => Self::Require,
            TorrentEncryption::Disabled => Self::Disabled,
        }
    }
}

impl From<TorrentEncryptionGql> for weaver_server_core::settings::TorrentEncryption {
    fn from(value: TorrentEncryptionGql) -> Self {
        match value {
            TorrentEncryptionGql::Allowed | TorrentEncryptionGql::Prefer => Self::Allowed,
            TorrentEncryptionGql::Preferred => Self::Preferred,
            TorrentEncryptionGql::Require => Self::Require,
            TorrentEncryptionGql::Disabled => Self::Disabled,
        }
    }
}

/// A transport peers are reached and taken on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "PeerTransport")]
pub enum PeerTransportGql {
    Tcp,
    Utp,
}

impl From<weaver_server_core::settings::PeerTransport> for PeerTransportGql {
    fn from(value: weaver_server_core::settings::PeerTransport) -> Self {
        use weaver_server_core::settings::PeerTransport;
        match value {
            PeerTransport::Tcp => Self::Tcp,
            PeerTransport::Utp => Self::Utp,
        }
    }
}

impl From<PeerTransportGql> for weaver_server_core::settings::PeerTransport {
    fn from(value: PeerTransportGql) -> Self {
        match value {
            PeerTransportGql::Tcp => Self::Tcp,
            PeerTransportGql::Utp => Self::Utp,
        }
    }
}

/// How a torrent's files are laid out in the folder they go to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentContentLayout")]
pub enum TorrentContentLayoutGql {
    /// As the torrent lists them: a single file sits alone, several sit in
    /// the torrent's folder.
    Original,
    /// In a folder of the torrent's own, however it lists them.
    Subfolder,
    /// Without the torrent's folder.
    NoSubfolder,
}

impl From<weaver_server_core::settings::model::ContentLayout> for TorrentContentLayoutGql {
    fn from(value: weaver_server_core::settings::model::ContentLayout) -> Self {
        use weaver_server_core::settings::model::ContentLayout;
        match value {
            ContentLayout::Original => Self::Original,
            ContentLayout::Subfolder => Self::Subfolder,
            ContentLayout::NoSubfolder => Self::NoSubfolder,
        }
    }
}

impl From<TorrentContentLayoutGql> for weaver_server_core::settings::model::ContentLayout {
    fn from(value: TorrentContentLayoutGql) -> Self {
        match value {
            TorrentContentLayoutGql::Original => Self::Original,
            TorrentContentLayoutGql::Subfolder => Self::Subfolder,
            TorrentContentLayoutGql::NoSubfolder => Self::NoSubfolder,
        }
    }
}

/// How the files of a torrent are matched to those of one held here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentCrossSeedMatch")]
pub enum TorrentCrossSeedMatchGql {
    /// Every file has a partner of its size at its own path.
    Strict,
    /// Files may be named and laid out otherwise.
    Flexible,
    /// As `FLEXIBLE`, and as much of the content may be missing as
    /// `crossSeedPartialMaxMissingPercent` says: it is downloaded.
    Partial,
}

impl From<weaver_server_core::settings::model::CrossSeedMatch> for TorrentCrossSeedMatchGql {
    fn from(value: weaver_server_core::settings::model::CrossSeedMatch) -> Self {
        use weaver_server_core::settings::model::CrossSeedMatch;
        match value {
            CrossSeedMatch::Strict => Self::Strict,
            CrossSeedMatch::Flexible => Self::Flexible,
            CrossSeedMatch::Partial => Self::Partial,
        }
    }
}

impl From<TorrentCrossSeedMatchGql> for weaver_server_core::settings::model::CrossSeedMatch {
    fn from(value: TorrentCrossSeedMatchGql) -> Self {
        match value {
            TorrentCrossSeedMatchGql::Strict => Self::Strict,
            TorrentCrossSeedMatchGql::Flexible => Self::Flexible,
            TorrentCrossSeedMatchGql::Partial => Self::Partial,
        }
    }
}

#[derive(Debug, Clone, Default, InputObject)]
pub struct TorrentSettingsInput {
    pub enabled: Option<bool>,
    pub base_port: Option<u16>,
    pub announce_port: MaybeUndefined<u16>,
    pub upnp: Option<bool>,
    pub encryption: Option<TorrentEncryptionGql>,
    /// Torrents downloading at once; 0 for no limit.
    pub max_active_downloads: Option<u32>,
    pub max_peers_total: Option<u32>,
    pub session_dir: MaybeUndefined<String>,
    pub unpack: Option<bool>,
    /// Null for no limit.
    pub connections_limit: MaybeUndefined<std::num::NonZeroU32>,
    /// Null for no limit.
    pub unchoke_slots_limit: MaybeUndefined<std::num::NonZeroU32>,
    pub connection_speed: Option<std::num::NonZeroU32>,
    /// The send buffer each peer's TCP socket asks its host for, in bytes;
    /// 0 leaves the socket as the host makes it.
    pub tcp_send_buffer_bytes: Option<u32>,
    pub allow_multiple_connections_per_ip: Option<bool>,
    /// TCP and uTP may not both be off. The preferences are kept as set
    /// either way.
    pub peer_tcp: Option<bool>,
    pub peer_utp: Option<bool>,
    pub prefer_downloading: Option<PeerTransportGql>,
    pub prefer_seeding: Option<PeerTransportGql>,
    pub dht_bootstrap_nodes: Option<String>,
    pub stun_server: Option<String>,
    pub dht: Option<bool>,
    pub webrtc: Option<bool>,
    pub lsd: Option<bool>,
    pub pex: Option<bool>,
    pub blocklist_enabled: Option<bool>,
    /// An http, https or file URL, or a path. An http or https URL may link
    /// named secrets in its path and its query, as `{secret:NAME}`; that needs
    /// the recent password check. One that cannot be linked is refused with
    /// `INVALID_INPUT` and a `reason`: `URL_INVALID`, `SECRET_MISPLACED`,
    /// `SECRET_UNKNOWN` or `SECRET_INVALID`.
    pub blocklist: MaybeUndefined<String>,
    pub stop_tracker_timeout_secs: Option<u32>,
    /// Each an address, `first - last` or a subnet; the whole list.
    pub banned_ips: Option<Vec<String>>,
    pub block_privileged_ports: Option<bool>,
    pub filter_trackers: Option<bool>,
    pub ssl_enabled: Option<bool>,
    /// Null leaves the port to be chosen at random and kept.
    pub ssl_port: MaybeUndefined<u16>,
    /// Null puts each torrent in a folder Weaver makes for it.
    pub content_layout: MaybeUndefined<TorrentContentLayoutGql>,
    /// An absolute path; null or empty for none.
    pub incomplete_dir: MaybeUndefined<String>,
    pub dont_count_slow_torrents: Option<bool>,
    /// KiB/s.
    pub slow_download_rate_kib: Option<u32>,
    /// Seconds.
    pub slow_inactive_secs: Option<u32>,
    /// Turned on, `crossSeedSearch` and `crossSeedUsenetJobs` are as they
    /// were when it was turned off, unless given too.
    pub cross_seed_enabled: Option<bool>,
    pub cross_seed_match: Option<TorrentCrossSeedMatchGql>,
    pub cross_seed_search: Option<bool>,
    pub cross_seed_full_check: Option<bool>,
    pub cross_seed_usenet_jobs: Option<bool>,
    /// From 0 to 10.
    pub cross_seed_partial_max_missing_percent: Option<u8>,
    /// From 0 to 1073741824, 1 GiB.
    pub cross_seed_partial_max_missing_bytes: Option<u32>,
    pub cross_seed_dry_run: Option<bool>,
    /// With `enabled: false`: how the torrents still running end. Left
    /// out, they stop at once.
    pub when_disabled: Option<TorrentDisableModeGql>,
}

/// How the torrents still running end when torrents are turned off. No new
/// torrent is taken in any of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Enum, Serialize, Deserialize)]
#[graphql(name = "TorrentDisableMode")]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TorrentDisableModeGql {
    /// Every torrent stops now.
    #[default]
    StopNow,
    /// Downloads finish; seeding stops; then torrents are off.
    FinishDownloads,
    /// Seeding finishes to its own limits; downloads stop; then torrents
    /// are off.
    FinishSeeding,
    /// Torrents download and seed to their own limits; then torrents are
    /// off.
    FinishAll,
}

impl TorrentDisableModeGql {
    pub fn wind_down(self) -> Option<weaver_server_core::torrents::service::WindDown> {
        use weaver_server_core::torrents::service::WindDown;
        match self {
            Self::StopNow => None,
            Self::FinishDownloads => Some(WindDown::FinishDownloads),
            Self::FinishSeeding => Some(WindDown::FinishSeeding),
            Self::FinishAll => Some(WindDown::Finish),
        }
    }

    /// The mode a wind-down under way was taken by.
    pub fn of_wind_down(wind_down: weaver_server_core::torrents::service::WindDown) -> Self {
        use weaver_server_core::torrents::service::WindDown;
        match wind_down {
            WindDown::FinishDownloads => Self::FinishDownloads,
            WindDown::FinishSeeding => Self::FinishSeeding,
            WindDown::Finish => Self::FinishAll,
        }
    }
}

impl TorrentSettingsInput {
    pub fn apply(&self, torrent: &mut weaver_server_core::settings::TorrentConfig) {
        if let Some(enabled) = self.enabled {
            torrent.enabled = enabled;
        }
        if let Some(port) = self.base_port {
            torrent.base_port = port;
        }
        match self.announce_port {
            MaybeUndefined::Undefined => {}
            MaybeUndefined::Null => torrent.announce_port = None,
            MaybeUndefined::Value(port) => torrent.announce_port = Some(port),
        }
        if let Some(upnp) = self.upnp {
            torrent.upnp = upnp;
        }
        if let Some(encryption) = self.encryption {
            torrent.encryption = encryption.into();
        }
        if let Some(limit) = self.max_active_downloads {
            torrent.max_active_downloads =
                weaver_server_core::settings::TorrentLimit::of(std::num::NonZeroU32::new(limit));
        }
        if let Some(limit) = self.max_peers_total {
            torrent.max_peers_total = limit;
        }
        match &self.session_dir {
            MaybeUndefined::Undefined => {}
            MaybeUndefined::Null => torrent.session_dir = None,
            MaybeUndefined::Value(dir) if dir.trim().is_empty() => torrent.session_dir = None,
            MaybeUndefined::Value(dir) => torrent.session_dir = Some(dir.trim().into()),
        }
        if let Some(unpack) = self.unpack {
            torrent.unpack = unpack;
        }
        use weaver_server_core::settings::TorrentLimit;
        let limit = |given: &MaybeUndefined<std::num::NonZeroU32>, limit: &mut TorrentLimit| {
            if !given.is_undefined() {
                *limit = TorrentLimit::of(given.value().copied());
            }
        };
        limit(&self.connections_limit, &mut torrent.connections_limit);
        limit(&self.unchoke_slots_limit, &mut torrent.unchoke_slots_limit);
        if let Some(speed) = self.connection_speed {
            torrent.connection_speed = speed;
        }
        if let Some(bytes) = self.tcp_send_buffer_bytes {
            torrent.tcp_send_buffer_bytes = bytes;
        }
        if let Some(allow) = self.allow_multiple_connections_per_ip {
            torrent.allow_multiple_connections_per_ip = allow;
        }
        let transports = &mut torrent.transports;
        if let Some(tcp) = self.peer_tcp {
            transports.tcp = tcp;
        }
        if let Some(utp) = self.peer_utp {
            transports.utp = utp;
        }
        if let Some(prefer) = self.prefer_downloading {
            transports.prefer_downloading = prefer.into();
        }
        if let Some(prefer) = self.prefer_seeding {
            transports.prefer_seeding = prefer.into();
        }
        if let Some(nodes) = &self.dht_bootstrap_nodes {
            torrent.dht_bootstrap_nodes.clone_from(nodes);
        }
        if let Some(webrtc) = self.webrtc {
            torrent.webrtc = webrtc;
        }
        if let Some(server) = &self.stun_server {
            torrent.stun_server.clone_from(server);
        }
        if let Some(dht) = self.dht {
            torrent.dht = dht;
        }
        if let Some(lsd) = self.lsd {
            torrent.lsd = lsd;
        }
        if let Some(pex) = self.pex {
            torrent.pex = pex;
        }
        if let Some(enabled) = self.blocklist_enabled {
            torrent.blocklist_enabled = enabled;
        }
        if !self.blocklist.is_undefined() {
            torrent.blocklist = self.blocklist.value().cloned();
        }
        if let Some(secs) = self.stop_tracker_timeout_secs {
            torrent.stop_tracker_timeout_secs = secs;
        }
        if let Some(banned) = &self.banned_ips {
            torrent.banned_ips.clone_from(banned);
        }
        if let Some(block) = self.block_privileged_ports {
            torrent.block_privileged_ports = block;
        }
        if let Some(filter) = self.filter_trackers {
            torrent.filter_trackers = filter;
        }
        if let Some(enabled) = self.ssl_enabled {
            torrent.ssl_enabled = enabled;
        }
        if !self.ssl_port.is_undefined() {
            torrent.ssl_port = self.ssl_port.value().copied();
        }
        if !self.content_layout.is_undefined() {
            torrent.content_layout = self.content_layout.value().copied().map(Into::into);
        }
        match &self.incomplete_dir {
            MaybeUndefined::Undefined => {}
            MaybeUndefined::Null => torrent.incomplete_dir = None,
            MaybeUndefined::Value(dir) if dir.trim().is_empty() => torrent.incomplete_dir = None,
            MaybeUndefined::Value(dir) => torrent.incomplete_dir = Some(dir.trim().into()),
        }
        if let Some(ignore) = self.dont_count_slow_torrents {
            torrent.dont_count_slow_torrents = ignore;
        }
        if let Some(kib) = self.slow_download_rate_kib {
            torrent.slow_download_rate_kib = kib;
        }
        if let Some(secs) = self.slow_inactive_secs {
            torrent.slow_inactive_secs = secs;
        }
        if let Some(enabled) = self.cross_seed_enabled {
            torrent.cross_seed_enabled = enabled;
        }
        if let Some(mode) = self.cross_seed_match {
            torrent.cross_seed_match = mode.into();
        }
        if let Some(search) = self.cross_seed_search {
            torrent.cross_seed_search = search;
        }
        if let Some(full) = self.cross_seed_full_check {
            torrent.cross_seed_full_check = full;
        }
        if let Some(usenet) = self.cross_seed_usenet_jobs {
            torrent.cross_seed_usenet_jobs = usenet;
        }
        if let Some(percent) = self.cross_seed_partial_max_missing_percent {
            torrent.cross_seed_partial_max_missing_percent = percent;
        }
        if let Some(bytes) = self.cross_seed_partial_max_missing_bytes {
            torrent.cross_seed_partial_max_missing_bytes = bytes;
        }
        if let Some(dry) = self.cross_seed_dry_run {
            torrent.cross_seed_dry_run = dry;
        }
    }
}

#[cfg(test)]
mod schedule_input_tests {
    use super::*;
    use weaver_server_core::bandwidth::{
        QuotaTarget, ScheduleAction, SpeedLimitChange, SpeedTarget,
    };

    fn probe() -> SystemProfile {
        use weaver_server_core::runtime::system_profile::{
            CpuProfile, DiskProfile, FilesystemType, MemoryProfile, StorageKind,
        };
        SystemProfile {
            cpu: CpuProfile {
                physical_cores: 2,
                logical_cores: 2,
                simd: Default::default(),
                cgroup_limit: None,
            },
            memory: MemoryProfile {
                total_bytes: 1024 * 1024 * 1024,
                available_bytes: 1024 * 1024 * 1024,
                cgroup_limit: None,
                guessed: false,
            },
            disk: DiskProfile {
                storage_class: StorageKind::Unknown,
                filesystem: FilesystemType::Unknown("test".into()),
                sequential_write_mbps: 0.0,
                random_read_iops: 0.0,
                same_filesystem: true,
            },
        }
    }

    fn input(action_type: ActionWord) -> ScheduleInput {
        ScheduleInput {
            enabled: Some(true),
            label: None,
            days: None,
            time: "01:00".into(),
            times: None,
            every_hour_at_minute: None,
            server_id: None,
            server_active: None,
            quota_metering_enabled: None,
            quota_egress_id: None,
            prune_failed: None,
            prune_completed: None,
            prune_cancelled: None,
            action_type,
            held_class: None,
            speed_limit_bytes: None,
            speed_limits: None,
            hardware_profile: None,
            split_usenet_pct: None,
        }
    }

    fn limit(kind: ScheduleTargetKind, id: Option<u32>, bytes_per_sec: u64) -> ScheduleSpeedLimit {
        ScheduleSpeedLimit {
            kind,
            id,
            download: Some(bytes_per_sec),
            upload: None,
        }
    }

    #[test]
    fn a_speed_rule_sets_each_target_it_names_in_global_egress_provider_order() {
        let mut rule = input(ActionWord::SpeedLimit);
        rule.speed_limits = Some(vec![
            limit(ScheduleTargetKind::Server, Some(4), 1_000_000),
            limit(ScheduleTargetKind::Egress, Some(2), 2_000_000),
            limit(ScheduleTargetKind::Global, None, 5_000_000),
        ]);
        rule.validate(&probe()).unwrap();
        let entry = rule.into_entry().unwrap();
        assert_eq!(
            entry.action,
            ScheduleAction::SpeedLimit {
                limits: vec![
                    SpeedLimitChange {
                        target: SpeedTarget::Global,
                        bytes_per_sec: Some(5_000_000),
                        upload_bytes_per_sec: None,
                    },
                    SpeedLimitChange {
                        target: SpeedTarget::Egress(2),
                        bytes_per_sec: Some(2_000_000),
                        upload_bytes_per_sec: None,
                    },
                    SpeedLimitChange {
                        target: SpeedTarget::Server(4),
                        bytes_per_sec: Some(1_000_000),
                        upload_bytes_per_sec: None,
                    },
                ],
            }
        );
        let shown = Schedule::from(entry);
        assert_eq!(shown.speed_limit_bytes, Some(5_000_000));
        assert_eq!(shown.speed_limits.len(), 3);
        assert_eq!(shown.track, ScheduleTrackGql::Speed);
    }

    #[test]
    fn the_old_single_rate_field_still_saves_a_global_limit() {
        let mut rule = input(ActionWord::SpeedLimit);
        rule.speed_limit_bytes = Some(1024);
        let entry = rule.into_entry().unwrap();
        assert_eq!(
            entry.action,
            ScheduleAction::SpeedLimit {
                limits: vec![SpeedLimitChange {
                    target: SpeedTarget::Global,
                    bytes_per_sec: Some(1024),
                    upload_bytes_per_sec: None,
                }],
            }
        );
        // The old field's 0 was no limit.
        let mut rule = input(ActionWord::SpeedLimit);
        rule.speed_limit_bytes = Some(0);
        assert_eq!(
            rule.into_entry().unwrap().action,
            ScheduleAction::SpeedLimit {
                limits: vec![SpeedLimitChange {
                    target: SpeedTarget::Global,
                    bytes_per_sec: None,
                    upload_bytes_per_sec: None,
                }],
            }
        );
    }

    #[test]
    fn only_the_global_target_takes_an_upload_limit_and_a_provider_no_zero() {
        let mut rule = input(ActionWord::SpeedLimit);
        rule.speed_limits = Some(vec![ScheduleSpeedLimit {
            kind: ScheduleTargetKind::Global,
            id: None,
            download: None,
            upload: Some(0),
        }]);
        let entry = rule.into_entry().unwrap();
        assert_eq!(
            entry.action,
            ScheduleAction::SpeedLimit {
                limits: vec![SpeedLimitChange {
                    target: SpeedTarget::Global,
                    bytes_per_sec: None,
                    upload_bytes_per_sec: Some(0),
                }],
            }
        );
        let shown = Schedule::from(entry);
        assert_eq!(shown.speed_limits[0].upload, Some(0));
        for (kind, download, upload) in [
            (ScheduleTargetKind::Egress, None, Some(1)),
            (ScheduleTargetKind::Server, None, Some(1)),
            (ScheduleTargetKind::Server, Some(0), None),
        ] {
            let mut rule = input(ActionWord::SpeedLimit);
            rule.speed_limits = Some(vec![ScheduleSpeedLimit {
                kind,
                id: Some(1),
                download,
                upload,
            }]);
            assert!(rule.validate(&probe()).is_err());
        }
    }

    #[test]
    fn a_speed_rule_with_no_target_or_an_unnamed_egress_is_refused() {
        assert!(input(ActionWord::SpeedLimit).validate(&probe()).is_err());
        let mut rule = input(ActionWord::SpeedLimit);
        rule.speed_limits = Some(vec![limit(ScheduleTargetKind::Egress, None, 1)]);
        assert!(rule.validate(&probe()).is_err());
        let mut rule = input(ActionWord::SpeedLimit);
        rule.speed_limits = Some(vec![limit(ScheduleTargetKind::Global, None, 1)]);
        rule.times = Some(vec!["01:00".into(), "02:00".into()]);
        assert!(rule.validate(&probe()).is_err(), "one time of day per rule");
    }

    #[test]
    fn a_speed_rate_above_the_stored_range_is_refused() {
        let largest = i64::MAX as u64;
        for kind in [
            ScheduleTargetKind::Global,
            ScheduleTargetKind::Egress,
            ScheduleTargetKind::Server,
        ] {
            let id = (kind != ScheduleTargetKind::Global).then_some(1);
            let mut rule = input(ActionWord::SpeedLimit);
            rule.speed_limits = Some(vec![limit(kind, id, largest + 1)]);
            assert_eq!(
                rule.validate(&probe()).unwrap_err(),
                ScheduleRefused::SpeedTooLarge
            );
            rule.speed_limits = Some(vec![limit(kind, id, largest)]);
            assert!(rule.validate(&probe()).is_ok());
        }
        let mut rule = input(ActionWord::SpeedLimit);
        rule.speed_limit_bytes = Some(u64::MAX);
        assert!(rule.validate(&probe()).is_err());
        assert!(rule.into_entry().is_err());
    }

    #[test]
    fn quota_metering_applies_to_every_egress_unless_one_is_named() {
        let mut rule = input(ActionWord::SetQuotaMetering);
        rule.quota_metering_enabled = Some(false);
        let entry = rule.into_entry().unwrap();
        assert_eq!(
            entry.action,
            ScheduleAction::SetQuotaMetering {
                enabled: false,
                target: QuotaTarget::AllEgresses,
            }
        );
        let mut rule = input(ActionWord::SetQuotaMetering);
        rule.quota_metering_enabled = Some(true);
        rule.quota_egress_id = Some(3);
        let shown = Schedule::from(rule.into_entry().unwrap());
        assert_eq!(shown.quota_egress_id, Some(3));
        assert_eq!(shown.quota_metering_enabled, Some(true));
    }

    #[test]
    fn rss_pair_is_offered() {
        for action in [ActionWord::PauseRss, ActionWord::ResumeRss] {
            input(action).validate(&probe()).unwrap();
        }
        assert_eq!(
            input(ActionWord::PauseRss).into_entry().unwrap().action,
            ScheduleAction::PauseRss
        );
    }

    #[test]
    fn only_pruning_runs_hourly() {
        let mut rule = input(ActionWord::Pause);
        rule.every_hour_at_minute = Some(5);
        assert!(rule.validate(&probe()).is_err());
        let mut rule = input(ActionWord::PruneHistory);
        rule.every_hour_at_minute = Some(5);
        rule.prune_failed = Some(SchedulePruneFiles {
            delete_files: false,
        });
        rule.validate(&probe()).unwrap();
    }

    #[test]
    fn a_split_rule_sets_a_percentage_or_lifts_and_refuses_one_out_of_range() {
        let mut rule = input(ActionWord::BandwidthSplit);
        rule.split_usenet_pct = Some(80);
        rule.validate(&probe()).unwrap();
        let entry = rule.into_entry().unwrap();
        assert_eq!(
            entry.action,
            ScheduleAction::BandwidthSplit {
                usenet_pct: Some(80)
            }
        );
        let shown = Schedule::from(entry);
        assert_eq!(shown.action_type, ActionWord::BandwidthSplit);
        assert_eq!(shown.track, ScheduleTrackGql::Split);
        assert_eq!(shown.split_usenet_pct, Some(80));

        let lift = input(ActionWord::BandwidthSplit);
        lift.validate(&probe()).unwrap();
        assert_eq!(
            lift.into_entry().unwrap().action,
            ScheduleAction::BandwidthSplit { usenet_pct: None }
        );

        for usenet_pct in [0, 100] {
            let mut rule = input(ActionWord::BandwidthSplit);
            rule.split_usenet_pct = Some(usenet_pct);
            assert!(rule.validate(&probe()).is_err());
        }
    }
}
