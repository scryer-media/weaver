// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Stable duplicate-detection identities and admission policy.
//
// These values deliberately describe a validated [`JobSpec`] instead of the
// submitted XML bytes.  The raw NZB hash remains an archival integrity value;
// it is not reused as a duplicate identity.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{LazyLock, Mutex};

use serde::{Deserialize, Serialize};
use unicode_normalization::UnicodeNormalization;

use super::job_failure::JobFailureCode;
use super::{JobId, JobSpec};

pub const FINGERPRINT_VERSION: u16 = 1;

// Version 1 of the name fingerprint hashed the shortened display name, which
// cuts the title at its first date, quality or season token, so two dates or
// two episodes of one show matched. Version 2 hashes the release title as
// posted. A stored version 1 digest never matches a version 2 one: matching
// compares kind, version and digest together.
pub const NAME_FINGERPRINT_VERSION: u16 = 2;

static DUPLICATE_ADMISSION_METRICS: LazyLock<Mutex<BTreeMap<(&'static str, &'static str), u64>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));
static SEMANTIC_DUPLICATE_LIFECYCLE_METRICS: LazyLock<Mutex<BTreeMap<&'static str, u64>>> =
    LazyLock::new(|| Mutex::new(BTreeMap::new()));

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateAdmissionMetric {
    pub origin: &'static str,
    pub status: &'static str,
    pub count: u64,
}

// Fixed semantic-arbitration lifecycle events. These are intentionally a
// closed allowlist so Prometheus never receives a release name, key, digest,
// job identifier, or caller identity as a label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SemanticDuplicateLifecycleEvent {
    Park,
    Supersede,
    Promote,
    PromotionRecovery,
    PromotionRetry,
    PromotionFailure,
    PromotionNoFallback,
}

impl SemanticDuplicateLifecycleEvent {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Park => "park",
            Self::Supersede => "supersede",
            Self::Promote => "promote",
            Self::PromotionRecovery => "promotion_recovery",
            Self::PromotionRetry => "promotion_retry",
            Self::PromotionFailure => "promotion_failure",
            Self::PromotionNoFallback => "promotion_no_fallback",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemanticDuplicateLifecycleMetric {
    pub event: &'static str,
    pub count: u64,
}

pub fn record_duplicate_admission_metric(origin: &SubmissionOrigin, status: &'static str) {
    let mut metrics = DUPLICATE_ADMISSION_METRICS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *metrics.entry((origin.as_str(), status)).or_insert(0) += 1;
}

pub fn duplicate_admission_metrics_snapshot() -> Vec<DuplicateAdmissionMetric> {
    DUPLICATE_ADMISSION_METRICS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .map(|(&(origin, status), &count)| DuplicateAdmissionMetric {
            origin,
            status,
            count,
        })
        .collect()
}

pub fn record_semantic_duplicate_lifecycle_metric(event: SemanticDuplicateLifecycleEvent) {
    let mut metrics = SEMANTIC_DUPLICATE_LIFECYCLE_METRICS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *metrics.entry(event.as_str()).or_insert(0) += 1;
}

pub fn semantic_duplicate_lifecycle_metrics_snapshot() -> Vec<SemanticDuplicateLifecycleMetric> {
    SEMANTIC_DUPLICATE_LIFECYCLE_METRICS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .iter()
        .map(|(&event, &count)| SemanticDuplicateLifecycleMetric { event, count })
        .collect()
}

// The independently versioned shapes used to compare two validated NZBs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FingerprintKind {
    StrictArticleLayout,
    ArticleLayout,
    ArticleSet,
    NormalizedName,
}

impl FingerprintKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StrictArticleLayout => "strict-article-layout",
            Self::ArticleLayout => "article-layout",
            Self::ArticleSet => "article-set",
            Self::NormalizedName => "normalized-name",
        }
    }

    pub const fn domain(self) -> &'static str {
        match self {
            Self::StrictArticleLayout => "weaver.job-fingerprint/strict-article-layout/v1",
            Self::ArticleLayout => "weaver.job-fingerprint/article-layout/v1",
            Self::ArticleSet => "weaver.job-fingerprint/article-set/v1",
            Self::NormalizedName => "weaver.job-fingerprint/normalized-name/v2",
        }
    }

    pub const fn version(self) -> u16 {
        match self {
            Self::NormalizedName => NAME_FINGERPRINT_VERSION,
            Self::StrictArticleLayout | Self::ArticleLayout | Self::ArticleSet => {
                FINGERPRINT_VERSION
            }
        }
    }

    pub const fn all() -> [Self; 4] {
        [
            Self::StrictArticleLayout,
            Self::ArticleLayout,
            Self::ArticleSet,
            Self::NormalizedName,
        ]
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        match value {
            "strict-article-layout" => Some(Self::StrictArticleLayout),
            "article-layout" => Some(Self::ArticleLayout),
            "article-set" => Some(Self::ArticleSet),
            "normalized-name" => Some(Self::NormalizedName),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobFingerprint {
    pub kind: FingerprintKind,
    pub version: u16,
    pub digest: [u8; 32],
}

impl JobFingerprint {
    pub fn from_validated_spec(spec: &JobSpec) -> Vec<Self> {
        vec![
            Self::strict_article_layout(spec),
            Self::article_layout(spec),
            Self::article_set(spec),
            Self::normalized_name(&duplicate_name(spec)),
        ]
    }

    fn strict_article_layout(spec: &JobSpec) -> Self {
        let mut roots = spec
            .files
            .iter()
            .map(|file| {
                let mut hasher =
                    framed_hasher("weaver.job-fingerprint/strict-article-layout/file/v1");
                write_count(&mut hasher, file.segments.len());
                for segment in &file.segments {
                    // A part listed once hashes as it always has.
                    for id in segment.message_ids.all() {
                        write_string(&mut hasher, id);
                    }
                    // The parser validates and normalizes this u32 declared
                    // byte count. Encode it as a fixed-width u64 to keep the
                    // layout forward-compatible without platform dependence.
                    hasher.update(&u64::from(segment.bytes).to_be_bytes());
                }
                *hasher.finalize().as_bytes()
            })
            .collect::<Vec<_>>();
        roots.sort_unstable();

        let mut hasher = framed_hasher(FingerprintKind::StrictArticleLayout.domain());
        write_count(&mut hasher, roots.len());
        for root in roots {
            hasher.update(&root);
        }
        Self::new(FingerprintKind::StrictArticleLayout, hasher)
    }

    fn article_layout(spec: &JobSpec) -> Self {
        let mut roots = spec
            .files
            .iter()
            .map(|file| {
                let mut hasher = framed_hasher("weaver.job-fingerprint/article-layout/file/v1");
                write_count(&mut hasher, file.segments.len());
                for segment in &file.segments {
                    for id in segment.message_ids.all() {
                        write_string(&mut hasher, id);
                    }
                }
                *hasher.finalize().as_bytes()
            })
            .collect::<Vec<_>>();
        roots.sort_unstable();

        let mut hasher = framed_hasher(FingerprintKind::ArticleLayout.domain());
        write_count(&mut hasher, roots.len());
        for root in roots {
            hasher.update(&root);
        }
        Self::new(FingerprintKind::ArticleLayout, hasher)
    }

    fn article_set(spec: &JobSpec) -> Self {
        let ids = spec
            .files
            .iter()
            .flat_map(|file| {
                file.segments
                    .iter()
                    .flat_map(|segment| segment.message_ids.all())
                    .map(String::as_str)
            })
            .collect::<BTreeSet<_>>();
        let mut hasher = framed_hasher(FingerprintKind::ArticleSet.domain());
        write_count(&mut hasher, ids.len());
        for message_id in ids {
            write_string(&mut hasher, message_id);
        }
        Self::new(FingerprintKind::ArticleSet, hasher)
    }

    fn normalized_name(name: &str) -> Self {
        let mut hasher = framed_hasher(FingerprintKind::NormalizedName.domain());
        write_string(&mut hasher, name);
        Self::new(FingerprintKind::NormalizedName, hasher)
    }

    fn new(kind: FingerprintKind, hasher: blake3::Hasher) -> Self {
        Self {
            kind,
            version: kind.version(),
            digest: *hasher.finalize().as_bytes(),
        }
    }
}

fn framed_hasher(domain: &str) -> blake3::Hasher {
    let mut hasher = blake3::Hasher::new();
    // The fixed prefix prevents an accidental collision with another framed
    // BLAKE3 protocol that happens to reuse a domain string.
    hasher.update(b"weaver.fingerprint.frame\0");
    write_string(&mut hasher, domain);
    hasher
}

/// The first 16 bytes of the BLAKE3 of `bytes`: a key of any length, as it is
/// stored to be looked up by.
pub fn short_digest(bytes: &[u8]) -> [u8; 16] {
    blake3::hash(bytes).as_bytes()[..16]
        .try_into()
        .expect("a digest is longer")
}

fn write_count(hasher: &mut blake3::Hasher, count: usize) {
    hasher.update(&(count as u64).to_be_bytes());
}

fn write_string(hasher: &mut blake3::Hasher, value: &str) {
    hasher.update(&(value.len() as u64).to_be_bytes());
    hasher.update(value.as_bytes());
}

// The name duplicates compare, and the one place that decides it: the release
// title as posted, or the user's rename of it, the way the completed folder is
// named, folded by `normalize_name`. Never the shortened display name, which
// drops the date or episode that tells two releases of one show apart. A job
// with no original title, or one that folds to nothing, uses its name.
pub fn duplicate_name(spec: &JobSpec) -> String {
    let title =
        weaver_server_base::ingest::metadata::original_release_title(&spec.name, &spec.metadata);
    let title = title.trim();
    let title = weaver_server_base::ingest::naming::strip_nzb_source_suffix(title).unwrap_or(title);
    let normalized = normalize_name(title);
    if normalized.is_empty() {
        normalize_name(&spec.name)
    } else {
        normalized
    }
}

pub fn normalize_name(name: &str) -> String {
    name.chars()
        .flat_map(char::to_lowercase)
        .map(|ch| if ch.is_alphanumeric() { ch } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DuplicateAction {
    Accept,
    Warn,
    Pause,
    Block,
}

impl DuplicateAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accept => "accept",
            Self::Warn => "warn",
            Self::Pause => "pause",
            Self::Block => "block",
        }
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        match value {
            "accept" => Some(Self::Accept),
            "warn" => Some(Self::Warn),
            "pause" => Some(Self::Pause),
            "block" => Some(Self::Block),
            _ => None,
        }
    }

    fn severity(self) -> u8 {
        match self {
            Self::Accept => 0,
            Self::Warn => 1,
            Self::Pause => 2,
            Self::Block => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DuplicateMode {
    // Apply only the independent article-fingerprint policy.
    Enforce,
    // Arbitrate candidates sharing an explicit source-supplied semantic key.
    Score,
    // Do not group candidates, while retaining article-fingerprint policy.
    All,
    // Bypass semantic and fingerprint policy, never caller idempotency.
    Force,
}

impl DuplicateMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Enforce => "enforce",
            Self::Score => "score",
            Self::All => "all",
            Self::Force => "force",
        }
    }

    // The mode a client or a script names, in any letters. No stored value is
    // read here: a job keeps the client's own text as an attribute.
    pub fn from_persisted(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "enforce" | "normal" => Some(Self::Enforce),
            "score" => Some(Self::Score),
            "all" => Some(Self::All),
            "force" => Some(Self::Force),
            _ => None,
        }
    }

    pub const fn enables_semantic_arbitration(self) -> bool {
        matches!(self, Self::Score)
    }
}

// A source-supplied grouping key and score. The key is deliberately separate
// from caller-scoped idempotency: multiple independently submitted releases
// can legitimately compete for one semantic group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemanticDuplicate {
    pub normalized_key: String,
    pub score: i64,
}

impl SemanticDuplicate {
    pub fn from_source(key: impl AsRef<str>, score: i64) -> Option<Self> {
        normalize_semantic_duplicate_key(key.as_ref()).map(|normalized_key| Self {
            normalized_key,
            score,
        })
    }
}

// Normalizes a semantic source key using Unicode NFKC followed by Unicode
// lowercase folding. Empty keys have no semantic authority.
pub fn normalize_semantic_duplicate_key(value: &str) -> Option<String> {
    let normalized = value.trim().nfkc().collect::<String>();
    let normalized = unicase::UniCase::new(normalized).to_folded_case();
    let normalized = normalized.trim();
    (!normalized.is_empty()).then(|| normalized.to_string())
}

// Durable classification for a terminal SCORE candidate. The raw pipeline
// error remains in history; this small taxonomy is the only policy input for
// automatic candidate promotion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SemanticTerminalCause {
    Success,
    MissingArticlesOrLowHealth,
    DecodeOrCorruptData,
    RepairFailure,
    ArchiveOrUnpackFailure,
    PasswordFailure,
    DiskOrPermissionFailure,
    ServerAuthQuotaOrOutage,
    Shutdown,
    UserCancelled,
    UnknownFailure,
}

impl SemanticTerminalCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::MissingArticlesOrLowHealth => "missing-articles-or-low-health",
            Self::DecodeOrCorruptData => "decode-or-corrupt-data",
            Self::RepairFailure => "repair-failure",
            Self::ArchiveOrUnpackFailure => "archive-or-unpack-failure",
            Self::PasswordFailure => "password-failure",
            Self::DiskOrPermissionFailure => "disk-or-permission-failure",
            Self::ServerAuthQuotaOrOutage => "server-auth-quota-or-outage",
            Self::Shutdown => "shutdown",
            Self::UserCancelled => "user-cancelled",
            Self::UnknownFailure => "unknown-failure",
        }
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        match value {
            "success" => Some(Self::Success),
            "missing-articles-or-low-health" => Some(Self::MissingArticlesOrLowHealth),
            "decode-or-corrupt-data" => Some(Self::DecodeOrCorruptData),
            "repair-failure" => Some(Self::RepairFailure),
            "archive-or-unpack-failure" => Some(Self::ArchiveOrUnpackFailure),
            "password-failure" => Some(Self::PasswordFailure),
            "disk-or-permission-failure" => Some(Self::DiskOrPermissionFailure),
            "server-auth-quota-or-outage" => Some(Self::ServerAuthQuotaOrOutage),
            "shutdown" => Some(Self::Shutdown),
            "user-cancelled" => Some(Self::UserCancelled),
            "unknown-failure" => Some(Self::UnknownFailure),
            _ => None,
        }
    }

    pub const fn is_promotable(self) -> bool {
        matches!(
            self,
            Self::MissingArticlesOrLowHealth
                | Self::DecodeOrCorruptData
                | Self::RepairFailure
                | Self::ArchiveOrUnpackFailure
                | Self::PasswordFailure
        )
    }

    // How a job ended, for what follows from it: whether a duplicate held in
    // reserve takes its place. `failure` is the job's own cause, `articles`
    // what the download counted against the articles it lost.
    pub fn of_ended(
        status: super::model::HistoryStatus,
        failure: Option<JobFailureCode>,
        articles: Option<Self>,
    ) -> Self {
        use super::model::HistoryStatus;
        match status {
            HistoryStatus::Complete => Self::Success,
            HistoryStatus::Cancelled => Self::UserCancelled,
            HistoryStatus::Partial | HistoryStatus::Failed => {
                Self::of_failure(failure.unwrap_or(JobFailureCode::Unrecorded), articles)
            }
        }
    }

    // `articles` says why the articles were lost, so it decides only of a
    // failure that lost articles are behind. A disk, a password or a script
    // that failed the job is what failed it, whatever else was missing.
    fn of_failure(failure: JobFailureCode, articles: Option<Self>) -> Self {
        match failure {
            JobFailureCode::MissingArticles => articles.unwrap_or(Self::MissingArticlesOrLowHealth),
            JobFailureCode::CorruptArticles | JobFailureCode::FilesDamaged => {
                articles.unwrap_or(Self::DecodeOrCorruptData)
            }
            JobFailureCode::RepairFailed => match articles {
                Some(outage @ Self::ServerAuthQuotaOrOutage) => outage,
                None
                | Some(
                    Self::Success
                    | Self::MissingArticlesOrLowHealth
                    | Self::DecodeOrCorruptData
                    | Self::RepairFailure
                    | Self::ArchiveOrUnpackFailure
                    | Self::PasswordFailure
                    | Self::DiskOrPermissionFailure
                    | Self::Shutdown
                    | Self::UserCancelled
                    | Self::UnknownFailure,
                ) => Self::RepairFailure,
            },
            JobFailureCode::ServersUnavailable => Self::ServerAuthQuotaOrOutage,
            JobFailureCode::PasswordRequired => Self::PasswordFailure,
            JobFailureCode::ArchiveUnreadable
            | JobFailureCode::ExtractionLimit
            | JobFailureCode::ExtractionDeadline
            | JobFailureCode::MemoryLimit
            | JobFailureCode::UnwantedContent => Self::ArchiveOrUnpackFailure,
            JobFailureCode::DiskFull
            | JobFailureCode::DiskError
            | JobFailureCode::MoveFailed
            | JobFailureCode::NameRefused
            | JobFailureCode::ShareSendFailed => Self::DiskOrPermissionFailure,
            JobFailureCode::Shutdown => Self::Shutdown,
            JobFailureCode::OperatorCancelled
            | JobFailureCode::Cancelled
            | JobFailureCode::RemovedAsDuplicate => Self::UserCancelled,
            JobFailureCode::OutOfMemory
            | JobFailureCode::UnsafeDelivery
            | JobFailureCode::NzbUnreadable
            | JobFailureCode::ScriptMarkedBad
            | JobFailureCode::ScriptsFailed
            | JobFailureCode::StoreUnavailable
            | JobFailureCode::Internal
            | JobFailureCode::TorrentFailed
            | JobFailureCode::TorrentMetadataMissing
            | JobFailureCode::TorrentInvalid
            | JobFailureCode::TorrentConflict
            | JobFailureCode::TorrentFolderUnusable
            | JobFailureCode::TorrentTrackerFailed
            | JobFailureCode::TorrentNoRoute
            | JobFailureCode::TorrentSessionFailed
            | JobFailureCode::SecretUnreadable
            | JobFailureCode::Unrecorded
            | JobFailureCode::Unclassified => Self::UnknownFailure,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DuplicateJobLifecycle {
    Reserved,
    Active,
    Parked,
    Succeeded,
    Failed,
    Cancelled,
}

impl DuplicateJobLifecycle {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Active => "active",
            Self::Parked => "parked",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        match value {
            "reserved" => Some(Self::Reserved),
            "active" => Some(Self::Active),
            "parked" => Some(Self::Parked),
            "succeeded" => Some(Self::Succeeded),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

    pub const fn is_active_or_success(self) -> bool {
        matches!(self, Self::Reserved | Self::Active | Self::Succeeded)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateJobSnapshot {
    pub job_id: JobId,
    pub lifecycle: DuplicateJobLifecycle,
    pub normalized_name: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub reservation_expires_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateMatch {
    pub job_id: JobId,
    pub fingerprint: JobFingerprint,
    pub lifecycle: DuplicateJobLifecycle,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicateDecision {
    pub action: DuplicateAction,
    pub matches: Vec<DuplicateMatch>,
    pub force_bypassed: bool,
}

impl DuplicateDecision {
    pub fn accept() -> Self {
        Self {
            action: DuplicateAction::Accept,
            matches: Vec::new(),
            force_bypassed: false,
        }
    }
}

// Default policy accepted for the first duplicate-detection rollout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DuplicatePolicy {
    #[serde(default = "default_strict_active_or_success_action")]
    pub strict_active_or_success: DuplicateAction,
    #[serde(default = "default_strict_failed_or_cancelled_action")]
    pub strict_failed_or_cancelled: DuplicateAction,
    #[serde(default = "default_article_layout_active_or_success_action")]
    pub article_layout_active_or_success: DuplicateAction,
    #[serde(default = "default_article_layout_failed_or_cancelled_action")]
    pub article_layout_failed_or_cancelled: DuplicateAction,
    #[serde(default = "default_warn_action")]
    pub article_set: DuplicateAction,
    #[serde(default = "default_warn_action")]
    pub normalized_name: DuplicateAction,
}

impl Default for DuplicatePolicy {
    fn default() -> Self {
        Self {
            strict_active_or_success: default_strict_active_or_success_action(),
            strict_failed_or_cancelled: default_strict_failed_or_cancelled_action(),
            article_layout_active_or_success: default_article_layout_active_or_success_action(),
            article_layout_failed_or_cancelled: default_article_layout_failed_or_cancelled_action(),
            article_set: default_warn_action(),
            normalized_name: default_warn_action(),
        }
    }
}

impl DuplicatePolicy {
    pub fn action_for(
        self,
        kind: FingerprintKind,
        lifecycle: DuplicateJobLifecycle,
    ) -> DuplicateAction {
        match kind {
            FingerprintKind::StrictArticleLayout if lifecycle.is_active_or_success() => {
                self.strict_active_or_success
            }
            FingerprintKind::StrictArticleLayout => self.strict_failed_or_cancelled,
            FingerprintKind::ArticleLayout if lifecycle.is_active_or_success() => {
                self.article_layout_active_or_success
            }
            FingerprintKind::ArticleLayout => self.article_layout_failed_or_cancelled,
            FingerprintKind::ArticleSet => self.article_set,
            FingerprintKind::NormalizedName => self.normalized_name,
        }
    }

    pub fn decide(self, mode: DuplicateMode, matches: Vec<DuplicateMatch>) -> DuplicateDecision {
        if matches.is_empty() {
            return DuplicateDecision::accept();
        }
        if matches!(mode, DuplicateMode::Force) {
            return DuplicateDecision {
                action: DuplicateAction::Accept,
                matches,
                force_bypassed: true,
            };
        }

        let action = matches
            .iter()
            .map(|candidate| self.action_for(candidate.fingerprint.kind, candidate.lifecycle))
            .max_by_key(|action| action.severity())
            .unwrap_or(DuplicateAction::Accept);
        DuplicateDecision {
            action,
            matches,
            force_bypassed: false,
        }
    }
}

const fn default_strict_active_or_success_action() -> DuplicateAction {
    DuplicateAction::Block
}

const fn default_strict_failed_or_cancelled_action() -> DuplicateAction {
    DuplicateAction::Warn
}

const fn default_article_layout_active_or_success_action() -> DuplicateAction {
    DuplicateAction::Pause
}

const fn default_article_layout_failed_or_cancelled_action() -> DuplicateAction {
    DuplicateAction::Warn
}

const fn default_warn_action() -> DuplicateAction {
    DuplicateAction::Warn
}

// Classifies the submitting boundary without making external transport text an
// untyped policy input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmissionOrigin {
    Api,
    NzbGet,
    Rss,
    WatchFolder,
    Cli,
    InternalRedownload,
    Recovery,
}

impl SubmissionOrigin {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::NzbGet => "nzbget",
            Self::Rss => "rss",
            Self::WatchFolder => "watch-folder",
            Self::Cli => "cli",
            Self::InternalRedownload => "internal-redownload",
            Self::Recovery => "recovery",
        }
    }

    pub const fn bypasses_duplicate_policy(&self) -> bool {
        matches!(self, Self::InternalRedownload | Self::Recovery)
    }
}

// An idempotency key only has meaning within the submitting caller's scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerScopedIdempotency {
    pub caller: String,
    pub key: String,
}

impl CallerScopedIdempotency {
    pub fn new(caller: impl Into<String>, key: impl Into<String>) -> Option<Self> {
        let caller = caller.into();
        let key = key.into();
        (!caller.trim().is_empty() && !key.trim().is_empty()).then_some(Self { caller, key })
    }
}

#[derive(Debug, Clone)]
pub struct FingerprintEvidence {
    pub raw_job_hash: [u8; 32],
    pub normalized_name: String,
    pub fingerprints: Vec<JobFingerprint>,
}

impl FingerprintEvidence {
    pub fn from_validated_spec(spec: &JobSpec, raw_job_hash: [u8; 32]) -> Self {
        Self {
            raw_job_hash,
            normalized_name: duplicate_name(spec),
            fingerprints: JobFingerprint::from_validated_spec(spec),
        }
    }

    // Evidence made before the job's final metadata was known, as for a staged
    // upload, takes its name from the spec as submitted. The article
    // fingerprints depend only on the articles and stay as they are.
    pub fn rename_from(&mut self, spec: &JobSpec) {
        let name = duplicate_name(spec);
        let fingerprint = JobFingerprint::normalized_name(&name);
        self.fingerprints
            .retain(|existing| existing.kind != FingerprintKind::NormalizedName);
        self.fingerprints.push(fingerprint);
        self.normalized_name = name;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::{FileSpec, SegmentSpec};
    use weaver_model::files::FileRole;

    fn spec(files: Vec<Vec<(&str, u32)>>) -> JobSpec {
        JobSpec {
            name: "A.Release-Name".to_string(),
            password: None,
            files: files
                .into_iter()
                .enumerate()
                .map(|(file_index, segments)| FileSpec {
                    filename: format!("file-{file_index}.rar"),
                    role: FileRole::Unknown,
                    groups: vec![],
                    posted_at_epoch: None,
                    segments: segments
                        .into_iter()
                        .enumerate()
                        .map(|(ordinal, (message_id, bytes))| SegmentSpec {
                            ordinal: ordinal as u32,
                            article_number: ordinal as u32 + 1,
                            bytes,
                            message_ids: message_id.into(),
                        })
                        .collect(),
                })
                .collect(),
            total_bytes: 0,
            category: None,
            metadata: Default::default(),
        }
    }

    fn fingerprints(spec: &JobSpec) -> Vec<JobFingerprint> {
        JobFingerprint::from_validated_spec(spec)
    }

    #[test]
    fn strict_layout_uses_bytes_but_layout_does_not() {
        let original = spec(vec![vec![("Case@Id", 10), ("two@Id", 20)]]);
        let changed_bytes = spec(vec![vec![("Case@Id", 11), ("two@Id", 20)]]);
        let a = fingerprints(&original);
        let b = fingerprints(&changed_bytes);
        assert_ne!(a[0], b[0]);
        assert_eq!(a[1], b[1]);
        assert_eq!(a[2], b[2]);
    }

    #[test]
    fn file_order_is_ignored_but_file_multiplicity_is_not() {
        let first = spec(vec![vec![("one@Id", 1)], vec![("two@Id", 2)]]);
        let reordered = spec(vec![vec![("two@Id", 2)], vec![("one@Id", 1)]]);
        let duplicated = spec(vec![vec![("one@Id", 1)], vec![("one@Id", 1)]]);
        assert_eq!(fingerprints(&first)[0], fingerprints(&reordered)[0]);
        assert_ne!(fingerprints(&first)[0], fingerprints(&duplicated)[0]);
    }

    #[test]
    fn article_set_is_order_independent_and_deduplicated() {
        let first = spec(vec![vec![("one@Id", 1), ("two@Id", 2)]]);
        let reordered = spec(vec![
            vec![("two@Id", 2)],
            vec![("one@Id", 1), ("one@Id", 1)],
        ]);
        assert_eq!(fingerprints(&first)[2], fingerprints(&reordered)[2]);
    }

    // A part the NZB listed under two ids: the same NZB imported twice is
    // the same job, and every id is part of what it is compared by.
    #[test]
    fn a_part_listed_twice_compares_by_every_id() {
        let posted_twice = || {
            let mut spec = spec(vec![vec![("one@Id", 1), ("two@Id", 2)]]);
            spec.files[0].segments[0].message_ids =
                crate::jobs::MessageIds::new(vec!["one@Id".to_string(), "again@Id".to_string()]);
            spec
        };
        assert_eq!(fingerprints(&posted_twice()), fingerprints(&posted_twice()));

        let posted_once = spec(vec![vec![("one@Id", 1), ("two@Id", 2)]]);
        let (twice, once) = (fingerprints(&posted_twice()), fingerprints(&posted_once));
        assert_ne!(twice[0], once[0]);
        assert_ne!(twice[1], once[1]);
        assert_ne!(twice[2], once[2]);
        assert_eq!(twice[3], once[3]);
    }

    // A job named the way ingest names it: the shortened display name, and
    // the title as posted kept in its metadata.
    fn posted(title: &str) -> JobSpec {
        let mut job = spec(vec![vec![("posted@Id", 1)]]);
        job.name = weaver_server_base::ingest::naming::derive_release_name(Some(title), None);
        job.metadata = weaver_server_base::ingest::metadata::append_original_title_metadata(
            Vec::new(),
            Some(title),
            None,
        )
        .into();
        job
    }

    fn name_fingerprint(spec: &JobSpec) -> JobFingerprint {
        fingerprints(spec)
            .into_iter()
            .find(|fingerprint| fingerprint.kind == FingerprintKind::NormalizedName)
            .unwrap()
    }

    #[test]
    fn two_dates_of_one_show_do_not_match_by_name() {
        let first = posted("Harbor.Lights.2026.11.12.1080p.WEB-GRP");
        let second = posted("Harbor.Lights.2026.11.13.1080p.WEB-GRP");
        // The display names alone would have matched.
        assert_eq!(normalize_name(&first.name), normalize_name(&second.name));
        assert_ne!(name_fingerprint(&first), name_fingerprint(&second));
        assert_eq!(
            duplicate_name(&first),
            "harbor lights 2026 11 12 1080p web grp"
        );
    }

    #[test]
    fn two_episodes_of_one_show_do_not_match_by_name() {
        let first = posted("Harbor.Lights.S01E01.1080p.WEB-GRP");
        let second = posted("Harbor.Lights.S01E02.1080p.WEB-GRP");
        assert_ne!(name_fingerprint(&first), name_fingerprint(&second));
    }

    #[test]
    fn one_release_title_posted_twice_matches_by_name() {
        let first = posted("Harbor.Lights.S01E01.1080p.WEB-GRP");
        let second = posted("harbor lights s01e01 1080p web grp.nzb");
        assert_eq!(name_fingerprint(&first), name_fingerprint(&second));
        assert_eq!(name_fingerprint(&first).version, NAME_FINGERPRINT_VERSION);
    }

    #[test]
    fn a_job_with_no_original_title_compares_its_name() {
        let job = spec(vec![vec![("plain@Id", 1)]]);
        assert_eq!(duplicate_name(&job), "a release name");
        let mut renamed = posted("Harbor.Lights.S01E01.1080p.WEB-GRP");
        weaver_server_base::ingest::metadata::edit_shared(&mut renamed.metadata, |list| {
            weaver_server_base::ingest::metadata::set_renamed_title(list, "Harbor Lights Pilot")
        });
        assert_eq!(duplicate_name(&renamed), "harbor lights pilot");
    }

    #[test]
    fn staged_evidence_takes_the_name_submitted() {
        let staged = posted("Harbor.Lights.S01E01.1080p.WEB-GRP");
        let mut evidence = FingerprintEvidence::from_validated_spec(&staged, [0; 32]);
        let submitted = posted("Harbor.Lights.S01E02.1080p.WEB-GRP");
        evidence.rename_from(&submitted);
        assert_eq!(evidence.normalized_name, duplicate_name(&submitted));
        assert_eq!(evidence.fingerprints, fingerprints(&submitted));
    }

    #[test]
    fn semantic_key_uses_nfkc_and_full_unicode_case_folding() {
        assert_eq!(
            normalize_semantic_duplicate_key("  ＳＴＲＡＳＳＥ  "),
            normalize_semantic_duplicate_key("Straße")
        );
        assert_eq!(
            normalize_semantic_duplicate_key("ΟΣ"),
            normalize_semantic_duplicate_key("οσ")
        );
        assert_eq!(
            normalize_semantic_duplicate_key("ΟΣ"),
            normalize_semantic_duplicate_key("ος")
        );
        assert_eq!(normalize_semantic_duplicate_key(" \u{3000} "), None);
    }

    #[test]
    fn policy_matches_accepted_status_matrix() {
        let policy = DuplicatePolicy::default();
        assert_eq!(
            policy.action_for(
                FingerprintKind::StrictArticleLayout,
                DuplicateJobLifecycle::Active
            ),
            DuplicateAction::Block
        );
        assert_eq!(
            policy.action_for(
                FingerprintKind::StrictArticleLayout,
                DuplicateJobLifecycle::Succeeded
            ),
            DuplicateAction::Block
        );
        assert_eq!(
            policy.action_for(
                FingerprintKind::StrictArticleLayout,
                DuplicateJobLifecycle::Failed
            ),
            DuplicateAction::Warn
        );
        assert_eq!(
            policy.action_for(
                FingerprintKind::ArticleLayout,
                DuplicateJobLifecycle::Active
            ),
            DuplicateAction::Pause
        );
        assert_eq!(
            policy.action_for(
                FingerprintKind::ArticleSet,
                DuplicateJobLifecycle::Succeeded
            ),
            DuplicateAction::Warn
        );
    }
}
