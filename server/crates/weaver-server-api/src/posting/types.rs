// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{ComplexObject, Context, Enum, InputObject, Result, SimpleObject};
use chrono::{DateTime, Utc};
use weaver_server_core::Database;
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::posting::store::{
    BUILT_IN_LANES, Layer, ObfuscationSetting, PackagingSetting, PostingProfile, PostingSettings,
    RecoverySetting, ResolvedSettings, TorrentJobFormat, TorrentTexts, UploadJobRow, UploadKind,
    UploadStatus, UploadTorrentRow,
};
use weaver_server_core::posting::{LiveProgress, PlanPreview, PostingService};
use weaver_server_core::tags::TagsQueries;
use weaver_server_core::torrent_create::{
    TorrentCreateService, TorrentFormat, TorrentPreview, TrackerCopyOutcome,
};
use weaver_server_core::torrents::{redacted_tracker_url, web_seed_without_secrets};

use crate::auth::CallerScope;
use crate::observability::{spawn_blocking_with, state_error};

/// What an upload job uploads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "UploadKind")]
pub enum UploadKindGql {
    /// A post to usenet.
    Usenet,
    /// A .torrent made from a file or folder, seeded when asked.
    Torrent,
}

impl From<UploadKind> for UploadKindGql {
    fn from(kind: UploadKind) -> Self {
        match kind {
            UploadKind::Usenet => Self::Usenet,
            UploadKind::Torrent => Self::Torrent,
        }
    }
}

/// Where an upload job stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "UploadJobStatus")]
pub enum UploadJobStatusGql {
    /// Waiting its turn.
    Queued,
    /// Its inputs checked and its recovery set made; for a torrent job,
    /// its files listed and hashed.
    Preparing,
    /// Its articles being posted.
    Posting,
    /// Every article sent; the last checks are under way.
    Checking,
    /// Paused by the operator.
    Paused,
    /// Held because posting is off or no server may post.
    Held,
    /// Every article posted and its NZB written.
    Posted,
    /// Stopped by an error; `errorCode` says which.
    Failed,
    /// Cancelled by the operator.
    Cancelled,
    /// A torrent job's .torrent made.
    Created,
}

impl From<UploadStatus> for UploadJobStatusGql {
    fn from(status: UploadStatus) -> Self {
        match status {
            UploadStatus::Queued => Self::Queued,
            UploadStatus::Preparing => Self::Preparing,
            UploadStatus::Posting => Self::Posting,
            UploadStatus::Checking => Self::Checking,
            UploadStatus::Paused => Self::Paused,
            UploadStatus::Held => Self::Held,
            UploadStatus::Posted => Self::Posted,
            UploadStatus::Failed => Self::Failed,
            UploadStatus::Cancelled => Self::Cancelled,
            UploadStatus::Created => Self::Created,
        }
    }
}

impl From<UploadJobStatusGql> for UploadStatus {
    fn from(status: UploadJobStatusGql) -> Self {
        match status {
            UploadJobStatusGql::Queued => Self::Queued,
            UploadJobStatusGql::Preparing => Self::Preparing,
            UploadJobStatusGql::Posting => Self::Posting,
            UploadJobStatusGql::Checking => Self::Checking,
            UploadJobStatusGql::Paused => Self::Paused,
            UploadJobStatusGql::Held => Self::Held,
            UploadJobStatusGql::Posted => Self::Posted,
            UploadJobStatusGql::Failed => Self::Failed,
            UploadJobStatusGql::Cancelled => Self::Cancelled,
            UploadJobStatusGql::Created => Self::Created,
        }
    }
}

/// How much of a job's names a post hides.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "PostingObfuscation")]
pub enum PostingObfuscationGql {
    /// Names posted as they are.
    None,
    /// File names hidden in subjects.
    Names,
    /// Subjects, posters and Message-IDs hidden.
    Full,
}

impl From<ObfuscationSetting> for PostingObfuscationGql {
    fn from(value: ObfuscationSetting) -> Self {
        match value {
            ObfuscationSetting::None => Self::None,
            ObfuscationSetting::Names => Self::Names,
            ObfuscationSetting::Full => Self::Full,
        }
    }
}

impl From<PostingObfuscationGql> for ObfuscationSetting {
    fn from(value: PostingObfuscationGql) -> Self {
        match value {
            PostingObfuscationGql::None => Self::None,
            PostingObfuscationGql::Names => Self::Names,
            PostingObfuscationGql::Full => Self::Full,
        }
    }
}

/// The recovery set a post carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "PostingRecovery")]
pub enum PostingRecoveryGql {
    /// No recovery files.
    None,
    /// A PAR2 set.
    Par2,
    /// A PAR3 set with the PAR2 set's slice and recovery count. In direct
    /// mode it also records the empty files and folders.
    Par3,
    /// A PAR2 set, then a PAR3 set.
    Par2AndPar3,
}

impl From<RecoverySetting> for PostingRecoveryGql {
    fn from(value: RecoverySetting) -> Self {
        match value {
            RecoverySetting::None => Self::None,
            RecoverySetting::Par2 => Self::Par2,
            RecoverySetting::Par3 => Self::Par3,
            RecoverySetting::Par2AndPar3 => Self::Par2AndPar3,
        }
    }
}

impl From<PostingRecoveryGql> for RecoverySetting {
    fn from(value: PostingRecoveryGql) -> Self {
        match value {
            PostingRecoveryGql::None => Self::None,
            PostingRecoveryGql::Par2 => Self::Par2,
            PostingRecoveryGql::Par3 => Self::Par3,
            PostingRecoveryGql::Par2AndPar3 => Self::Par2AndPar3,
        }
    }
}

/// How a job's files are posted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "PostingPackaging")]
pub enum PostingPackagingGql {
    /// Each file posted as it is.
    Direct,
    /// The files packed into one 7z archive, which is posted in their place.
    SevenZ,
}

impl From<PackagingSetting> for PostingPackagingGql {
    fn from(value: PackagingSetting) -> Self {
        match value {
            PackagingSetting::Direct => Self::Direct,
            PackagingSetting::SevenZ => Self::SevenZ,
        }
    }
}

impl From<PostingPackagingGql> for PackagingSetting {
    fn from(value: PostingPackagingGql) -> Self {
        match value {
            PostingPackagingGql::Direct => Self::Direct,
            PostingPackagingGql::SevenZ => Self::SevenZ,
        }
    }
}

/// Which layer a resolved posting setting came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "PostingSettingLayer")]
pub enum PostingSettingLayerGql {
    /// The job's own overrides.
    Job,
    /// The profile the job names.
    Profile,
    /// The saved posting defaults.
    Defaults,
    /// Weaver's built-in value.
    BuiltIn,
}

impl From<Layer> for PostingSettingLayerGql {
    fn from(layer: Layer) -> Self {
        match layer {
            Layer::Job => Self::Job,
            Layer::Profile => Self::Profile,
            Layer::Defaults => Self::Defaults,
            Layer::BuiltIn => Self::BuiltIn,
        }
    }
}

/// One layer of posting settings; a field left out is taken from the next
/// layer. Durations are milliseconds.
#[derive(Clone, Debug, Default, InputObject)]
#[graphql(name = "PostingJobSettingsInput")]
pub struct PostingSettingsInput {
    /// The newsgroups to post to.
    pub groups: Option<Vec<String>>,
    /// The poster's From header.
    pub from: Option<String>,
    /// The domain of Message-IDs.
    pub domain: Option<String>,
    pub obfuscation: Option<PostingObfuscationGql>,
    /// The payload bytes of one article.
    pub article_bytes: Option<u64>,
    /// The yEnc line length.
    pub line_length: Option<u32>,
    /// Whether posted articles are checked on the server.
    pub check: Option<bool>,
    pub check_delay_ms: Option<u64>,
    pub rejected_retries: Option<u32>,
    pub rejected_reposts: Option<u32>,
    pub check_tries: Option<u32>,
    pub recheck_delay_ms: Option<u64>,
    pub missing_reposts: Option<u32>,
    pub resends: Option<u32>,
    pub busy_retry_ms: Option<u64>,
    pub recovery: Option<PostingRecoveryGql>,
    /// The most connections the job posts on at once.
    pub lane_count: Option<u32>,
    pub packaging: Option<PostingPackagingGql>,
    /// Whether a 7z job compresses the members that are not already
    /// compressed; off, every member is stored.
    pub compress: Option<bool>,
}

impl From<PostingSettingsInput> for PostingSettings {
    fn from(input: PostingSettingsInput) -> Self {
        Self {
            groups: input.groups,
            from: input.from,
            domain: input.domain,
            obfuscation: input.obfuscation.map(Into::into),
            article_bytes: input.article_bytes,
            line_length: input.line_length,
            check: input.check,
            check_delay_ms: input.check_delay_ms,
            rejected_retries: input.rejected_retries,
            rejected_reposts: input.rejected_reposts,
            check_tries: input.check_tries,
            recheck_delay_ms: input.recheck_delay_ms,
            missing_reposts: input.missing_reposts,
            resends: input.resends,
            busy_retry_ms: input.busy_retry_ms,
            recovery: input.recovery.map(Into::into),
            lane_count: input.lane_count,
            packaging: input.packaging.map(Into::into),
            compress: input.compress,
        }
    }
}

/// One layer of posting settings; a null field is not set by the layer.
/// Durations are milliseconds. `laneCount` is null when it is as many
/// connections as the servers that may post have.
#[derive(Clone, Debug, Default, SimpleObject)]
#[graphql(name = "PostingJobSettings")]
pub struct PostingSettingsGql {
    pub groups: Option<Vec<String>>,
    pub from: Option<String>,
    pub domain: Option<String>,
    pub obfuscation: Option<PostingObfuscationGql>,
    pub article_bytes: Option<u64>,
    pub line_length: Option<u32>,
    pub check: Option<bool>,
    pub check_delay_ms: Option<u64>,
    pub rejected_retries: Option<u32>,
    pub rejected_reposts: Option<u32>,
    pub check_tries: Option<u32>,
    pub recheck_delay_ms: Option<u64>,
    pub missing_reposts: Option<u32>,
    pub resends: Option<u32>,
    pub busy_retry_ms: Option<u64>,
    pub recovery: Option<PostingRecoveryGql>,
    pub lane_count: Option<u32>,
    pub packaging: Option<PostingPackagingGql>,
    pub compress: Option<bool>,
}

impl From<PostingSettings> for PostingSettingsGql {
    fn from(settings: PostingSettings) -> Self {
        Self {
            groups: settings.groups,
            from: settings.from,
            domain: settings.domain,
            obfuscation: settings.obfuscation.map(Into::into),
            article_bytes: settings.article_bytes,
            line_length: settings.line_length,
            check: settings.check,
            check_delay_ms: settings.check_delay_ms,
            rejected_retries: settings.rejected_retries,
            rejected_reposts: settings.rejected_reposts,
            check_tries: settings.check_tries,
            recheck_delay_ms: settings.recheck_delay_ms,
            missing_reposts: settings.missing_reposts,
            resends: settings.resends,
            busy_retry_ms: settings.busy_retry_ms,
            recovery: settings.recovery.map(Into::into),
            lane_count: settings.lane_count,
            packaging: settings.packaging.map(Into::into),
            compress: settings.compress,
        }
    }
}

/// The layer one resolved setting came from.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "PostingSettingSource")]
pub struct PostingSettingSourceGql {
    /// The setting's field name, as in `PostingJobSettings`.
    pub field: String,
    pub layer: PostingSettingLayerGql,
}

/// Settings resolved over the job, its profile, the saved defaults and the
/// built-in values, with the layer each came from.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "PostingResolvedSettings")]
pub struct PostingResolvedSettingsGql {
    pub values: PostingSettingsGql,
    pub sources: Vec<PostingSettingSourceGql>,
}

impl From<ResolvedSettings> for PostingResolvedSettingsGql {
    fn from(resolved: ResolvedSettings) -> Self {
        let mut sources = Vec::with_capacity(19);
        let mut source = |field: &str, layer: Layer| {
            sources.push(PostingSettingSourceGql {
                field: field.to_owned(),
                layer: layer.into(),
            });
        };
        source("groups", resolved.groups.layer);
        source("from", resolved.from.layer);
        source("domain", resolved.domain.layer);
        source("obfuscation", resolved.obfuscation.layer);
        source("articleBytes", resolved.article_bytes.layer);
        source("lineLength", resolved.line_length.layer);
        source("check", resolved.check.layer);
        source("checkDelayMs", resolved.check_delay_ms.layer);
        source("rejectedRetries", resolved.rejected_retries.layer);
        source("rejectedReposts", resolved.rejected_reposts.layer);
        source("checkTries", resolved.check_tries.layer);
        source("recheckDelayMs", resolved.recheck_delay_ms.layer);
        source("missingReposts", resolved.missing_reposts.layer);
        source("resends", resolved.resends.layer);
        source("busyRetryMs", resolved.busy_retry_ms.layer);
        source("recovery", resolved.recovery.layer);
        source("laneCount", resolved.lane_count.layer);
        source("packaging", resolved.packaging.layer);
        source("compress", resolved.compress.layer);
        let lanes = resolved.lane_count.value;
        let values = PostingSettingsGql {
            groups: Some(resolved.groups.value),
            from: Some(resolved.from.value),
            domain: resolved.domain.value,
            obfuscation: Some(resolved.obfuscation.value.into()),
            article_bytes: Some(resolved.article_bytes.value),
            line_length: Some(resolved.line_length.value),
            check: Some(resolved.check.value),
            check_delay_ms: Some(resolved.check_delay_ms.value),
            rejected_retries: Some(resolved.rejected_retries.value),
            rejected_reposts: Some(resolved.rejected_reposts.value),
            check_tries: Some(resolved.check_tries.value),
            recheck_delay_ms: Some(resolved.recheck_delay_ms.value),
            missing_reposts: Some(resolved.missing_reposts.value),
            resends: Some(resolved.resends.value),
            busy_retry_ms: Some(resolved.busy_retry_ms.value),
            recovery: Some(resolved.recovery.value.into()),
            lane_count: (lanes as usize != BUILT_IN_LANES).then_some(lanes),
            packaging: Some(resolved.packaging.value.into()),
            compress: Some(resolved.compress.value),
        };
        Self { values, sources }
    }
}

/// What a posting job would be, before it is made.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "PostingPlan")]
pub struct PostingPlanGql {
    /// The files it posts, recovery files not counted. In 7z mode, the
    /// files packed into its archive.
    pub file_count: u64,
    /// The articles it posts, recovery articles counted.
    pub article_count: u64,
    /// The bytes of its files; in 7z mode the archive's estimate: every
    /// member at its size plus the 7z framing, an upper bound when members
    /// are compressed.
    pub payload_bytes: u64,
    /// The recovery set's bytes, estimated from its shape.
    pub recovery_bytes: u64,
    /// The disk space staging needs while it runs: the recovery set, and in
    /// 7z mode the archive.
    pub staging_bytes: u64,
    /// In 7z mode, the one archive it posts, `{name}.7z`; null otherwise.
    pub archive_name: Option<String>,
    /// Empty files among its inputs.
    pub empty_file_count: u64,
    /// Empty folders among its inputs.
    pub empty_dir_count: u64,
    /// Whether its empty files and folders are posted, packed in its 7z
    /// archive. In direct mode they are left out, unless the PAR3 set
    /// records them.
    pub packs_empty_entries: bool,
    /// Whether its empty files and folders are recorded in its PAR3 set, so
    /// a repair can make them: in direct mode with PAR3.
    pub par3_records_empty_entries: bool,
    pub settings: PostingResolvedSettingsGql,
}

impl From<PlanPreview> for PostingPlanGql {
    fn from(preview: PlanPreview) -> Self {
        Self {
            file_count: preview.size.files as u64,
            article_count: preview.size.articles(),
            payload_bytes: preview.size.payload_bytes,
            recovery_bytes: preview.size.recovery_bytes,
            staging_bytes: preview.size.staging_bytes(),
            archive_name: preview.archive_name,
            empty_file_count: preview.empty_files as u64,
            empty_dir_count: preview.empty_dirs as u64,
            packs_empty_entries: preview.packs_empty_entries,
            par3_records_empty_entries: preview.par3_records_empty_entries,
            settings: preview.settings.into(),
        }
    }
}

/// A saved posting profile.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "PostingProfile")]
pub struct PostingProfileGql {
    pub name: String,
    pub settings: PostingSettingsGql,
}

impl From<PostingProfile> for PostingProfileGql {
    fn from(profile: PostingProfile) -> Self {
        Self {
            name: profile.name,
            settings: profile.settings.into(),
        }
    }
}

/// A running posting job's progress, read from memory.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "PostingProgress")]
pub struct PostingProgressGql {
    pub phase: UploadJobStatusGql,
    /// Articles delivered, earlier runs included.
    pub posted_articles: u64,
    /// Articles this run has sent, delivered or not yet checked.
    pub sent_articles: u64,
    /// Articles a check found, earlier runs included.
    pub checked_articles: u64,
    /// Bytes this run has sent.
    pub bytes: u64,
    pub failed_tries: u64,
    pub reposts: u64,
    pub elapsed_ms: u64,
    /// What holds every lane of the job now; `None` while it is sending.
    pub hold: Option<PostingHoldGql>,
    /// A torrent job's pieces hashed this run; null for a usenet job.
    pub hashed_pieces: Option<u64>,
}

/// Why a running posting job sends nothing now. A live value, not a status.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "PostingHold")]
pub struct PostingHoldGql {
    /// `POSTING_HELD_UPLOAD_QUOTA`, `POSTING_HELD_UPLOAD_LIMIT_ZERO`,
    /// `POSTING_HELD_ROUTE_DOWN`, `POSTING_HELD_SERVER_UNREACHABLE` or
    /// `POSTING_HELD_CONNECTIONS_BUSY`.
    pub code: String,
    /// The name of the egress that holds it; `None` for a route with no leg
    /// up, for a server that cannot be reached and for connections all in
    /// use.
    pub egress: Option<String>,
}

impl From<weaver_server_core::posting::PostHold> for PostingHoldGql {
    fn from(hold: weaver_server_core::posting::PostHold) -> Self {
        let code = match hold.code {
            weaver_server_core::posting::PostHoldCode::UploadQuota => "POSTING_HELD_UPLOAD_QUOTA",
            weaver_server_core::posting::PostHoldCode::UploadLimitZero => {
                "POSTING_HELD_UPLOAD_LIMIT_ZERO"
            }
            weaver_server_core::posting::PostHoldCode::RouteDown => "POSTING_HELD_ROUTE_DOWN",
            weaver_server_core::posting::PostHoldCode::ServerUnreachable => {
                "POSTING_HELD_SERVER_UNREACHABLE"
            }
            weaver_server_core::posting::PostHoldCode::ConnectionsBusy => {
                "POSTING_HELD_CONNECTIONS_BUSY"
            }
        };
        Self {
            code: code.to_string(),
            egress: hold.egress,
        }
    }
}

impl From<LiveProgress> for PostingProgressGql {
    fn from(live: LiveProgress) -> Self {
        Self {
            hold: live.hold.map(Into::into),
            phase: live.phase.into(),
            posted_articles: live.posted_articles,
            sent_articles: live.sent_articles,
            checked_articles: live.checked_articles,
            bytes: live.bytes,
            failed_tries: live.failed_tries,
            reposts: live.reposts,
            elapsed_ms: live.elapsed_ms,
            hashed_pieces: None,
        }
    }
}

impl PostingProgressGql {
    // A torrent job's run: the pieces it has hashed.
    fn hashing(hashed_pieces: u64) -> Self {
        Self {
            phase: UploadJobStatusGql::Preparing,
            posted_articles: 0,
            sent_articles: 0,
            checked_articles: 0,
            bytes: 0,
            failed_tries: 0,
            reposts: 0,
            elapsed_ms: 0,
            hold: None,
            hashed_pieces: Some(hashed_pieces),
        }
    }
}

fn at(ms: i64) -> Option<DateTime<Utc>> {
    DateTime::<Utc>::from_timestamp_millis(ms)
}

/// An upload job. Its counts are as last saved; `progress` reads a running
/// job's counts from memory.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "UploadJob", complex)]
pub struct UploadJobGql {
    pub id: u64,
    /// What it uploads.
    pub kind: UploadKindGql,
    pub name: String,
    pub status: UploadJobStatusGql,
    pub created_at: Option<DateTime<Utc>>,
    pub started_at: Option<DateTime<Utc>>,
    pub settled_at: Option<DateTime<Utc>>,
    /// The profile it was made from.
    pub profile_name: Option<String>,
    /// The folder its file names are relative to.
    pub base_dir: String,
    pub total_bytes: u64,
    pub total_articles: u64,
    pub posted_articles: u64,
    pub failed_tries: u64,
    pub reposts: u64,
    pub elapsed_ms: u64,
    /// The stable code of the error it failed or was held with.
    pub error_code: Option<String>,
    pub error_text: Option<String>,
    /// The NZB's length in bytes, once written.
    pub nzb_length: Option<u64>,
    /// The NZB's BLAKE3 hash in hex, once written.
    pub nzb_blake3: Option<String>,
    /// The NZB is a failed job's: it lists only the articles accepted before
    /// the job failed, and its head carries `x-weaver-incomplete`. False for
    /// a posted job's NZB, and when there is none.
    pub nzb_incomplete: bool,
    /// Its progress as a page read it for every job at once; `None` when
    /// it is read on its own.
    #[graphql(skip)]
    pub live: Option<Option<LiveProgress>>,
    /// Its tags as a page read them for every job at once; `None` when it
    /// is read on its own.
    #[graphql(skip)]
    pub page_tags: Option<Vec<String>>,
    /// A torrent job's pieces hashed, as a page read them for every job at
    /// once; `None` when it is read on its own.
    #[graphql(skip)]
    pub page_hashed: Option<Option<u64>>,
    /// A torrent job's options, as a page read them for every torrent job at
    /// once; `None` when it is read on its own.
    #[graphql(skip)]
    pub page_torrent: Option<Option<UploadTorrentGql>>,
}

impl From<UploadJobRow> for UploadJobGql {
    fn from(row: UploadJobRow) -> Self {
        let nzb_incomplete = row.nzb_incomplete();
        Self {
            id: row.id,
            kind: row.kind.into(),
            name: row.name,
            status: row.status.into(),
            created_at: at(row.created_at),
            started_at: row.started_at.and_then(at),
            settled_at: row.settled_at.and_then(at),
            profile_name: row.profile_name,
            base_dir: row.base_dir,
            total_bytes: row.total_bytes,
            total_articles: row.total_articles,
            posted_articles: row.counters.posted_articles,
            failed_tries: row.counters.failed_tries,
            reposts: row.counters.reposts,
            elapsed_ms: row.counters.elapsed_ms,
            error_code: row.error_code,
            error_text: row.error_text,
            nzb_incomplete,
            nzb_length: row.nzb_len,
            nzb_blake3: row.nzb_blake3.map(hex::encode),
            live: None,
            page_tags: None,
            page_hashed: None,
            page_torrent: None,
        }
    }
}

#[ComplexObject]
impl UploadJobGql {
    /// Its progress while a run is under way for it; null otherwise.
    async fn progress(&self, ctx: &Context<'_>) -> Result<Option<PostingProgressGql>> {
        if self.kind == UploadKindGql::Torrent {
            let hashed = match self.page_hashed {
                Some(hashed) => hashed,
                None => ctx
                    .data_opt::<TorrentCreateService>()
                    .and_then(|service| service.hashed_pieces(self.id)),
            };
            return Ok(hashed.map(PostingProgressGql::hashing));
        }
        let live = match &self.live {
            Some(live) => live.clone(),
            None => ctx
                .data_opt::<PostingService>()
                .and_then(|service| service.live(self.id)),
        };
        Ok(live.map(Into::into))
    }

    /// A torrent job's options and what it made; null for a usenet job.
    async fn torrent(&self, ctx: &Context<'_>) -> Result<Option<UploadTorrentGql>> {
        if self.kind != UploadKindGql::Torrent {
            return Ok(None);
        }
        if let Some(torrent) = &self.page_torrent {
            return Ok(torrent.clone());
        }
        let db = ctx.data::<Database>()?.clone();
        let id = self.id;
        // Its text only when a field that shows it is selected; with the
        // row, in one blocking turn.
        let texts = texts_selected(&ctx.look_ahead());
        let read = spawn_blocking_with(
            move || {
                let store = weaver_server_core::posting::store::PostingStore::new(db);
                let Some(row) = store.torrent(id)? else {
                    return Ok(None);
                };
                let texts = match texts {
                    true => store.torrent_texts_of(id)?.unwrap_or_default(),
                    false => TorrentTexts::default(),
                };
                Ok(Some((row, texts)))
            },
            state_error,
        )
        .await?;
        Ok(read.map(|(row, texts)| UploadTorrentGql::of(row, texts)))
    }

    /// Its tags, in tag order.
    async fn tags(&self, ctx: &Context<'_>) -> Result<Vec<String>> {
        if let Some(tags) = &self.page_tags {
            return Ok(tags.clone());
        }
        let db = ctx.data::<Database>()?.clone();
        let id = JobId(self.id);
        spawn_blocking_with(move || db.job_tags(id), state_error).await
    }
}

/// A page of upload jobs, newest first.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "UploadJobPage")]
pub struct UploadJobPageGql {
    pub items: Vec<UploadJobGql>,
    /// The `after` that asks for the next page; null on the last page.
    pub next_after: Option<u64>,
}

/// A posting job to make. `inputs` are files and folders inside `baseDir`,
/// absolute or relative to it; `baseDir` lies inside a folder the caller
/// may place downloads in.
#[derive(Clone, Debug, InputObject)]
#[graphql(name = "PostingJobInput")]
pub struct PostingJobInputGql {
    pub name: String,
    pub base_dir: String,
    pub inputs: Vec<String>,
    /// The profile whose settings it takes under its own.
    pub profile: Option<String>,
    pub overrides: Option<PostingSettingsInput>,
    /// At most 32 tags of at most 64 bytes each; more, or a longer one, is
    /// refused with `POSTING_PLAN_INVALID`.
    #[graphql(default)]
    pub tags: Vec<String>,
}

/// Which hashes a made torrent carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TorrentCreateFormat")]
pub enum TorrentCreateFormatGql {
    /// SHA-1 piece hashes only (BEP 3).
    V1,
    /// Merkle trees only (BEP 52).
    V2,
    /// Both, over one padded layout, so that v1 and v2 clients share the
    /// swarm.
    Hybrid,
}

impl From<TorrentJobFormat> for TorrentCreateFormatGql {
    fn from(format: TorrentJobFormat) -> Self {
        match format {
            TorrentJobFormat::V1 => Self::V1,
            TorrentJobFormat::V2 => Self::V2,
            TorrentJobFormat::Hybrid => Self::Hybrid,
        }
    }
}

impl From<TorrentFormat> for TorrentCreateFormatGql {
    fn from(format: TorrentFormat) -> Self {
        match format {
            TorrentFormat::V1 => Self::V1,
            TorrentFormat::V2 => Self::V2,
            TorrentFormat::Hybrid => Self::Hybrid,
        }
    }
}

impl From<TorrentCreateFormatGql> for TorrentFormat {
    fn from(format: TorrentCreateFormatGql) -> Self {
        match format {
            TorrentCreateFormatGql::V1 => Self::V1,
            TorrentCreateFormatGql::V2 => Self::V2,
            TorrentCreateFormatGql::Hybrid => Self::Hybrid,
        }
    }
}

/// A torrent job's options, and the .torrent it made once it is created.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "UploadTorrent", complex)]
pub struct UploadTorrentGql {
    /// The file or folder it is made of.
    pub source_path: String,
    pub format: TorrentCreateFormatGql,
    pub piece_length: u32,
    pub total_pieces: u64,
    pub private: bool,
    /// Files and folders whose names start with a dot are left out.
    pub ignore_dotfiles: bool,
    /// It is seeded where its source lies once made.
    pub start_seeding: bool,
    /// Its v1 info hash in hex, once made, for a v1 or hybrid torrent.
    pub info_hash_v1: Option<String>,
    /// Its v2 info hash in hex, once made, for a v2 or hybrid torrent.
    pub info_hash_v2: Option<String>,
    /// The .torrent's length in bytes, once made.
    pub torrent_length: Option<u64>,
    /// The torrent job that seeds it: the made torrent, or the tracker's
    /// copy that replaced it.
    pub seed_job_id: Option<u64>,
    // What its .torrent carries, read only when a field that shows it is
    // selected (`texts_selected`).
    #[graphql(skip)]
    pub texts: TorrentTexts,
}

// Whether `selection`, an `UploadTorrent`'s, asks for a field its text
// answers: its trackers, web seeds, comment or source.
pub(crate) fn texts_selected(selection: &async_graphql::Lookahead<'_>) -> bool {
    ["trackers", "webSeeds", "comment", "source"]
        .into_iter()
        .any(|field| selection.field(field).exists())
}

impl UploadTorrentGql {
    pub(crate) fn of(row: UploadTorrentRow, texts: TorrentTexts) -> Self {
        let options = row.options;
        let made = row.made;
        Self {
            source_path: options.source_path,
            format: options.format.into(),
            piece_length: options.piece_length,
            total_pieces: options.total_pieces,
            private: options.private,
            ignore_dotfiles: options.ignore_dotfiles,
            start_seeding: options.start_seeding,
            info_hash_v1: made
                .as_ref()
                .and_then(|made| made.info_hash_v1.map(hex::encode)),
            info_hash_v2: made
                .as_ref()
                .and_then(|made| made.info_hash_v2.map(hex::encode)),
            torrent_length: made.as_ref().map(|made| made.len),
            seed_job_id: row.seed_job_id,
            texts,
        }
    }
}

#[ComplexObject]
impl UploadTorrentGql {
    /// Its tracker tiers, in order: whole to a caller that may change
    /// trackers, their scheme, host and port to one that only reads.
    async fn trackers(&self, ctx: &Context<'_>) -> Result<Vec<Vec<String>>> {
        let whole = ctx.data::<CallerScope>()?.can_control();
        Ok(self
            .texts
            .trackers
            .iter()
            .map(|tier| {
                tier.iter()
                    .map(|url| match whole {
                        true => url.clone(),
                        false => redacted_tracker_url(url),
                    })
                    .collect()
            })
            .collect())
    }

    /// Its web seeds: whole to an admin, without user names, passwords,
    /// queries and fragments to any other caller.
    async fn web_seeds(&self, ctx: &Context<'_>) -> Result<Vec<String>> {
        if ctx.data::<CallerScope>()?.is_admin() {
            return Ok(self.texts.web_seeds.clone());
        }
        Ok(self
            .texts
            .web_seeds
            .iter()
            .filter_map(|url| web_seed_without_secrets(url))
            .collect())
    }

    async fn comment(&self) -> Option<&str> {
        self.texts.comment.as_deref()
    }

    /// The info dictionary's `source`.
    async fn source(&self) -> Option<&str> {
        self.texts.source.as_deref()
    }
}

/// A torrent job to make. `sourcePath` is an absolute file or folder
/// strictly inside a folder the caller may place downloads in.
#[derive(Clone, Debug, InputObject)]
#[graphql(name = "TorrentJobInput")]
pub struct TorrentJobInputGql {
    /// The job's name; the source's own name when not given.
    pub name: Option<String>,
    pub source_path: String,
    /// Hybrid when not given.
    pub format: Option<TorrentCreateFormatGql>,
    /// A piece size in bytes; chosen from the payload's size when not
    /// given.
    pub piece_length: Option<u32>,
    #[graphql(default)]
    pub private: bool,
    #[graphql(default)]
    pub ignore_dotfiles: bool,
    /// Seed it where its source lies once made; true when not given.
    pub start_seeding: Option<bool>,
    /// Tracker tiers, in order: at most 256 URLs in all.
    #[graphql(default)]
    pub trackers: Vec<Vec<String>>,
    /// At most 64.
    #[graphql(default)]
    pub web_seeds: Vec<String>,
    pub comment: Option<String>,
    /// The info dictionary's `source`, which gives a torrent made for one
    /// tracker its own info hash.
    pub source: Option<String>,
    /// At most 32 tags of at most 64 bytes each.
    #[graphql(default)]
    pub tags: Vec<String>,
}

/// What a torrent job would make: its files listed and its pieces laid
/// out, nothing hashed.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TorrentCreatePlan")]
pub struct TorrentCreatePlanGql {
    pub name: String,
    pub single_file: bool,
    pub format: TorrentCreateFormatGql,
    pub file_count: u64,
    /// The files' bytes, padding left out.
    pub total_bytes: u64,
    pub piece_length: u32,
    pub piece_count: u32,
}

impl From<TorrentPreview> for TorrentCreatePlanGql {
    fn from(preview: TorrentPreview) -> Self {
        Self {
            name: preview.name,
            single_file: preview.single_file,
            format: preview.format.into(),
            file_count: preview.files as u64,
            total_bytes: preview.total_bytes,
            piece_length: preview.piece_length,
            piece_count: preview.pieces,
        }
    }
}

/// What a tracker's copy of a made torrent became.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Enum)]
#[graphql(name = "TrackerTorrentOutcome")]
pub enum TrackerTorrentOutcomeGql {
    /// The copy is the same data: it seeds in place of the made torrent.
    Replaced,
    /// The copy has the made torrent's info hash: its trackers were added to
    /// the torrent that seeds it.
    AlreadySeeding,
}

/// What a tracker's copy became, and the torrent job it is.
#[derive(Clone, Debug, SimpleObject)]
#[graphql(name = "TrackerTorrentResult")]
pub struct TrackerTorrentResultGql {
    pub outcome: TrackerTorrentOutcomeGql,
    pub torrent_job_id: u64,
}

impl From<TrackerCopyOutcome> for TrackerTorrentResultGql {
    fn from(outcome: TrackerCopyOutcome) -> Self {
        let (outcome, job) = match outcome {
            TrackerCopyOutcome::Replaced(job) => (TrackerTorrentOutcomeGql::Replaced, job),
            TrackerCopyOutcome::AlreadySeeding(job) => {
                (TrackerTorrentOutcomeGql::AlreadySeeding, job)
            }
        };
        Self {
            outcome,
            torrent_job_id: job.0,
        }
    }
}
