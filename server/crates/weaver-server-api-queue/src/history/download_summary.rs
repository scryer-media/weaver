// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The job page's download summary, as the history row keeps it.

use graphql_turbo::{Enum, SimpleObject};
use weaver_server_core::jobs::ArchivePasswordSource;
use weaver_server_core::jobs::download_summary::{self as stored, Kind, RecoveryOutcome};
use weaver_server_core::jobs::give_up_reason::GiveUpReason;
use weaver_server_core::jobs::stored_word::StoredWord;

#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum DownloadLayout {
    /// Plain files only.
    Plain,
    /// Every payload file is part of an archive.
    Archive,
    /// Archives and plain files side by side.
    Mixed,
}

/// Where the password that opened an archive came from. Never the password.
#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum ArchivePasswordOrigin {
    Explicit,
    Integration,
    DnzbHeader,
    NzbMeta,
    FilenameConvention,
    Settings,
    PasswordFile,
}

impl ArchivePasswordOrigin {
    // No job's summary names a tracker rule's password: only a torrent's
    // service makes one.
    fn of(source: ArchivePasswordSource) -> Option<Self> {
        match source {
            ArchivePasswordSource::Explicit => Some(Self::Explicit),
            ArchivePasswordSource::Integration => Some(Self::Integration),
            ArchivePasswordSource::DnzbHeader => Some(Self::DnzbHeader),
            ArchivePasswordSource::NzbMeta => Some(Self::NzbMeta),
            ArchivePasswordSource::FilenameConvention => Some(Self::FilenameConvention),
            ArchivePasswordSource::Settings => Some(Self::Settings),
            ArchivePasswordSource::PasswordFile => Some(Self::PasswordFile),
            ArchivePasswordSource::Tracker => None,
        }
    }
}

/// What an archive is read as, or what a recovery set is.
#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum ArchiveObjectKind {
    RarStore,
    SevenZipStore,
    Zip,
    Tar,
    Xz,
    Gzip,
    Bzip2,
    Zstd,
    Brotli,
    Deflate,
    Split,
    RarEngine,
    SevenZipEngine,
    ZipEngine,
    Par2,
    Par3,
    Sfv,
    RarRecovery,
    RarRecord,
    /// A kind a later version stored.
    Unknown,
}

impl From<&StoredWord<Kind>> for ArchiveObjectKind {
    fn from(stored: &StoredWord<Kind>) -> Self {
        match stored {
            StoredWord::Known(Kind::RarStore) => Self::RarStore,
            StoredWord::Known(Kind::SevenZipStore) => Self::SevenZipStore,
            StoredWord::Known(Kind::Zip) => Self::Zip,
            StoredWord::Known(Kind::Tar) => Self::Tar,
            StoredWord::Known(Kind::Xz) => Self::Xz,
            StoredWord::Known(Kind::Gzip) => Self::Gzip,
            StoredWord::Known(Kind::Bzip2) => Self::Bzip2,
            StoredWord::Known(Kind::Zstd) => Self::Zstd,
            StoredWord::Known(Kind::Brotli) => Self::Brotli,
            StoredWord::Known(Kind::Deflate) => Self::Deflate,
            StoredWord::Known(Kind::Split) => Self::Split,
            StoredWord::Known(Kind::RarEngine) => Self::RarEngine,
            StoredWord::Known(Kind::SevenZipEngine) => Self::SevenZipEngine,
            StoredWord::Known(Kind::ZipEngine) => Self::ZipEngine,
            StoredWord::Known(Kind::Par2) => Self::Par2,
            StoredWord::Known(Kind::Par3) => Self::Par3,
            StoredWord::Known(Kind::Sfv) => Self::Sfv,
            StoredWord::Known(Kind::RarRecovery) => Self::RarRecovery,
            StoredWord::Known(Kind::RarRecord) => Self::RarRecord,
            StoredWord::Unknown(_) => Self::Unknown,
        }
    }
}

/// Why an archive was given up on as an archive.
#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum ArchiveGiveUpReason {
    Compressed,
    TailUnreachable,
    EncryptedHeader,
    Encrypted,
    UnboundedEntry,
    NotAFile,
    Unrepairable,
    FirstBytesLost,
    HoldsBreached,
    Unsupported,
    Unmapped,
    Unfound,
    TooDeep,
    InvalidArchive,
    Scattered,
    TooLarge,
    OverMachine,
    Packed,
    TooMany,
    /// A reason a later version stored.
    Unknown,
}

impl From<&StoredWord<GiveUpReason>> for ArchiveGiveUpReason {
    fn from(stored: &StoredWord<GiveUpReason>) -> Self {
        match stored {
            StoredWord::Known(GiveUpReason::Compressed) => Self::Compressed,
            StoredWord::Known(GiveUpReason::TailUnreachable) => Self::TailUnreachable,
            StoredWord::Known(GiveUpReason::EncryptedHeader) => Self::EncryptedHeader,
            StoredWord::Known(GiveUpReason::Encrypted) => Self::Encrypted,
            StoredWord::Known(GiveUpReason::UnboundedEntry) => Self::UnboundedEntry,
            StoredWord::Known(GiveUpReason::NotAFile) => Self::NotAFile,
            StoredWord::Known(GiveUpReason::Unrepairable) => Self::Unrepairable,
            StoredWord::Known(GiveUpReason::FirstBytesLost) => Self::FirstBytesLost,
            StoredWord::Known(GiveUpReason::HoldsBreached) => Self::HoldsBreached,
            StoredWord::Known(GiveUpReason::Unsupported) => Self::Unsupported,
            StoredWord::Known(GiveUpReason::Unmapped) => Self::Unmapped,
            StoredWord::Known(GiveUpReason::Unfound) => Self::Unfound,
            StoredWord::Known(GiveUpReason::TooDeep) => Self::TooDeep,
            StoredWord::Known(GiveUpReason::InvalidArchive) => Self::InvalidArchive,
            StoredWord::Known(GiveUpReason::Scattered) => Self::Scattered,
            StoredWord::Known(GiveUpReason::TooLarge) => Self::TooLarge,
            StoredWord::Known(GiveUpReason::OverMachine) => Self::OverMachine,
            StoredWord::Known(GiveUpReason::Packed) => Self::Packed,
            StoredWord::Known(GiveUpReason::TooMany) => Self::TooMany,
            StoredWord::Unknown(_) => Self::Unknown,
        }
    }
}

/// What a recovery set's last repair came to.
#[derive(Enum, Copy, Clone, Debug, Eq, PartialEq)]
pub enum RecoveryOutcomeKind {
    Clean,
    Repaired,
    Impossible,
    Waiting,
    Unread,
    /// An outcome a later version stored.
    Unknown,
}

impl From<&StoredWord<RecoveryOutcome>> for RecoveryOutcomeKind {
    fn from(stored: &StoredWord<RecoveryOutcome>) -> Self {
        match stored {
            StoredWord::Known(RecoveryOutcome::Clean) => Self::Clean,
            StoredWord::Known(RecoveryOutcome::Repaired) => Self::Repaired,
            StoredWord::Known(RecoveryOutcome::Impossible) => Self::Impossible,
            StoredWord::Known(RecoveryOutcome::Waiting) => Self::Waiting,
            StoredWord::Known(RecoveryOutcome::Unread) => Self::Unread,
            StoredWord::Unknown(_) => Self::Unknown,
        }
    }
}

/// How a finished job's download went. Built once as the job finished.
#[derive(SimpleObject, Clone, Debug)]
pub struct DownloadSummary {
    /// Null when the archive graph did not run for the job.
    pub layout: Option<DownloadLayout>,
    /// The first archive nodes, breadth first from the post: at most 200.
    pub nodes: Vec<DownloadNode>,
    /// Every archive node the job had, however many `nodes` holds.
    pub node_count: u32,
    /// The deepest an archive sat: 1 for one inside the post.
    pub max_depth: u32,
    pub recovery: Vec<DownloadRecovery>,
    pub recovery_count: u32,
    pub post: DownloadPost,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct DownloadNode {
    pub id: u32,
    /// Null for an archive inside the post itself.
    pub parent_id: Option<u32>,
    pub kind: ArchiveObjectKind,
    pub name: Option<String>,
    pub volumes: u32,
    pub depth: u32,
    /// Read once its volumes were on disk, rather than as they arrived.
    pub extracted: bool,
    pub given_up: bool,
    /// Why it gave up.
    pub reason: Option<ArchiveGiveUpReason>,
    pub encrypted: bool,
    pub encrypted_headers: bool,
    pub password_needed: bool,
    pub password_origin: Option<ArchivePasswordOrigin>,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct DownloadRecovery {
    pub node_id: u32,
    pub kind: ArchiveObjectKind,
    /// What its last repair came to; null before it ran one.
    pub outcome: Option<RecoveryOutcomeKind>,
    pub sets: Vec<DownloadRecoverySet>,
    pub set_count: u32,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct DownloadRecoverySet {
    pub blocks_reachable: u64,
    pub damaged_slices: u64,
    pub outcome: Option<RecoveryOutcomeKind>,
    pub slices_repaired: u64,
    pub read_back: bool,
}

#[derive(SimpleObject, Clone, Debug)]
pub struct DownloadPost {
    pub files: u32,
    pub articles: u64,
    pub missing_articles: u32,
    pub failed_articles: u32,
    /// The oldest file date in the NZB, in epoch seconds.
    pub oldest_post: Option<u64>,
    pub newest_post: Option<u64>,
    pub groups: u32,
}

impl From<stored::DownloadSummary> for DownloadSummary {
    fn from(summary: stored::DownloadSummary) -> Self {
        Self {
            layout: summary.layout.map(|layout| match layout {
                stored::Layout::Plain => DownloadLayout::Plain,
                stored::Layout::Archive => DownloadLayout::Archive,
                stored::Layout::Mixed => DownloadLayout::Mixed,
            }),
            nodes: summary
                .nodes
                .into_iter()
                .map(|node| DownloadNode {
                    id: node.id,
                    parent_id: node.parent,
                    kind: (&node.kind).into(),
                    name: node.name,
                    volumes: node.volumes,
                    depth: node.depth,
                    extracted: node.mode == stored::NodeMode::Extracted,
                    given_up: node.given_up,
                    reason: node.reason.as_ref().map(Into::into),
                    encrypted: node.encrypted,
                    encrypted_headers: node.encrypted_headers,
                    password_needed: node.password_needed,
                    password_origin: node
                        .password_source
                        .and_then(|source| source.known())
                        .and_then(ArchivePasswordOrigin::of),
                })
                .collect(),
            node_count: summary.node_count,
            max_depth: summary.max_depth,
            recovery: summary
                .recovery
                .into_iter()
                .map(|object| DownloadRecovery {
                    node_id: object.node,
                    kind: (&object.kind).into(),
                    outcome: object.outcome.as_ref().map(Into::into),
                    sets: object
                        .sets
                        .into_iter()
                        .map(|set| DownloadRecoverySet {
                            blocks_reachable: set.blocks_reachable,
                            damaged_slices: set.damaged_slices,
                            outcome: set.outcome.as_ref().map(Into::into),
                            slices_repaired: set.slices_repaired,
                            read_back: set.read_back,
                        })
                        .collect(),
                    set_count: object.set_count,
                })
                .collect(),
            recovery_count: summary.recovery_count,
            post: DownloadPost {
                files: summary.post.files,
                articles: summary.post.articles,
                missing_articles: summary.post.missing_articles,
                failed_articles: summary.post.failed_articles,
                oldest_post: summary.post.oldest_post,
                newest_post: summary.post.newest_post,
                groups: summary.post.groups,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A word a later version stored reads as unknown.
    #[test]
    fn a_stored_word_this_version_does_not_know_is_unknown() {
        let stored = StoredWord::<GiveUpReason>::Unknown("later".to_owned());
        assert_eq!(
            ArchiveGiveUpReason::from(&stored),
            ArchiveGiveUpReason::Unknown
        );
    }
}
