// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_disk::store::DiskError;

use super::intake::{IntakeError, MemberRejected, PermanentFault, TransientFault};
use crate::ingest::SubmitNzbError;
use crate::jobs::class::AddRefusal;

/// Why a scan skipped, refused or put off an input.
#[derive(Debug, thiserror::Error)]
pub enum ScanFault {
    #[error("unknown category subfolder")]
    UnknownCategory,
    #[error("ignored marker-suffixed file")]
    Marked,
    #[error("waiting for first archive volume")]
    AwaitsFirstVolume,
    #[error("unsupported watch-folder input")]
    Unsupported,
    #[error("source filename is not valid UTF-8")]
    NotUtf8,
    #[error("file is not stable yet")]
    NotStable,
    #[error("failed to claim source: {0}")]
    Claim(RenameFault),
    #[error("intake task failed: {0}")]
    IntakeTask(tokio::task::JoinError),
    #[error("{0}")]
    Transient(TransientFault),
    #[error("{0}")]
    Permanent(PermanentFault),
    /// One NZB or torrent of the input made no job.
    #[error("{name}: {fault}")]
    Entry { name: String, fault: EntryFault },
    #[error("all NZB submissions failed transiently")]
    AllPutOff,
    #[error("input did not contain any NZB files")]
    NoNzbs,
    /// Put off for as long as an input may be.
    #[error("transient input exceeded {after_secs} seconds: {fault}")]
    PutOffTooLong {
        after_secs: u64,
        fault: Box<ScanFault>,
    },
    #[error("failed to restore claimed source: {0}")]
    Restore(std::io::Error),
    #[error("failed to append marker {marker}: {fault}")]
    Mark { marker: Marker, fault: RenameFault },
    #[error("failed to read watch folder entry during {during}: {error}")]
    EntryUnread { during: ScanStep, error: DiskError },
    #[error("failed to inspect watch folder entry during {during}: {error}")]
    EntryNotInspected { during: ScanStep, error: DiskError },
    #[error("failed to inspect stale processing claim: {0}")]
    ClaimNotInspected(DiskError),
    #[error("failed to recover stale processing claim: {0}")]
    ClaimNotRecovered(RenameFault),
}

/// What a `ScanFault` is, without its details.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanReason {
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

impl ScanFault {
    /// The file, size or error the reason is about, in words; none where the
    /// reason says it all.
    pub fn detail(&self) -> Option<String> {
        match self {
            Self::UnknownCategory
            | Self::Marked
            | Self::AwaitsFirstVolume
            | Self::Unsupported
            | Self::NotUtf8
            | Self::NotStable
            | Self::AllPutOff
            | Self::NoNzbs
            | Self::Transient(TransientFault::NotFirstVolume)
            | Self::Permanent(
                PermanentFault::NoNzbs | PermanentFault::Rejected(MemberRejected::TooMany),
            ) => None,
            Self::Claim(_)
            | Self::IntakeTask(_)
            | Self::Transient(_)
            | Self::Permanent(_)
            | Self::Entry { .. }
            | Self::PutOffTooLong { .. }
            | Self::Restore(_)
            | Self::Mark { .. }
            | Self::EntryUnread { .. }
            | Self::EntryNotInspected { .. }
            | Self::ClaimNotInspected(_)
            | Self::ClaimNotRecovered(_) => Some(self.to_string()),
        }
    }

    pub fn reason(&self) -> ScanReason {
        match self {
            Self::UnknownCategory => ScanReason::UnknownCategory,
            Self::Marked => ScanReason::Marked,
            Self::AwaitsFirstVolume => ScanReason::AwaitsFirstVolume,
            Self::Unsupported => ScanReason::Unsupported,
            Self::NotUtf8 => ScanReason::NotUtf8,
            Self::NotStable => ScanReason::NotStable,
            Self::Claim(_) => ScanReason::ClaimFailed,
            Self::IntakeTask(_) => ScanReason::IntakeFailed,
            Self::Transient(fault) => match fault {
                TransientFault::NotFirstVolume => ScanReason::AwaitsFirstVolume,
                TransientFault::Io(_)
                | TransientFault::Limits(_)
                | TransientFault::NoParent
                | TransientFault::SevenZip(_)
                | TransientFault::Rar(_) => ScanReason::NotReadable,
            },
            Self::Permanent(fault) => permanent_reason(fault),
            Self::Entry { .. } => ScanReason::EntryRefused,
            Self::AllPutOff => ScanReason::AllPutOff,
            Self::NoNzbs => ScanReason::NoNzbs,
            Self::PutOffTooLong { .. } => ScanReason::PutOffTooLong,
            Self::Restore(_) => ScanReason::RestoreFailed,
            Self::Mark { .. } => ScanReason::MarkFailed,
            Self::EntryUnread { .. } | Self::EntryNotInspected { .. } => {
                ScanReason::FolderNotReadable
            }
            Self::ClaimNotInspected(_) | Self::ClaimNotRecovered(_) => {
                ScanReason::ClaimRecoveryFailed
            }
        }
    }
}

fn permanent_reason(fault: &PermanentFault) -> ScanReason {
    match fault {
        PermanentFault::Rejected(MemberRejected::TooMany) => ScanReason::TooManyNzbs,
        PermanentFault::Rejected(
            MemberRejected::TooLarge { .. } | MemberRejected::Expands { .. },
        )
        | PermanentFault::RarMemberTooLarge { .. } => ScanReason::TooLarge,
        PermanentFault::UnsupportedInput(_)
        | PermanentFault::UnsupportedArchive(_)
        | PermanentFault::NoArchiveSet(_) => ScanReason::Unsupported,
        PermanentFault::NoNzbs => ScanReason::NoNzbs,
        PermanentFault::AllRefused(_) | PermanentFault::MoreRefused(_) => ScanReason::AllRefused,
        PermanentFault::Xz(_)
        | PermanentFault::Zstd(_)
        | PermanentFault::Decompress { .. }
        | PermanentFault::Zip(_)
        | PermanentFault::ZipEntry { .. }
        | PermanentFault::ZipEntryName { .. }
        | PermanentFault::Tar(_)
        | PermanentFault::TarEntry(_)
        | PermanentFault::TarEntryPath(_)
        | PermanentFault::SevenZip(_)
        | PermanentFault::Rar(_)
        | PermanentFault::RarVolume(_)
        | PermanentFault::RarMember { .. }
        | PermanentFault::RarMemberDecompress { .. }
        | PermanentFault::Member { .. } => ScanReason::Damaged,
        PermanentFault::UnsafeEntry(_) | PermanentFault::Backslash(_) => ScanReason::UnsafePath,
    }
}

impl From<IntakeError> for ScanFault {
    fn from(error: IntakeError) -> Self {
        match error {
            IntakeError::Transient(fault) => Self::Transient(fault),
            IntakeError::Permanent(fault) => Self::Permanent(fault),
        }
    }
}

/// Why one entry of an input made no job.
#[derive(Debug, thiserror::Error)]
pub enum EntryFault {
    #[error("{0}")]
    Refused(AddRefusal),
    #[error("{0}")]
    Submit(Box<SubmitNzbError>),
}

/// The steps before a scan's own that read a folder's entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanStep {
    StaleClaims,
    VolumeResidue,
}

impl std::fmt::Display for ScanStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::StaleClaims => "stale claim recovery",
            Self::VolumeResidue => "volume residue reconciliation",
        })
    }
}

/// Why a source was not renamed.
#[derive(Debug, thiserror::Error)]
pub enum RenameFault {
    #[error("source filename is not valid UTF-8")]
    NotUtf8,
    #[error("source path has no parent")]
    NoParent,
    #[error("could not find an unused {0} filename")]
    NoFreeName(NameFor),
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

/// What a source was to be renamed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameFor {
    Claim,
    Recovery,
    Marker,
}

impl std::fmt::Display for NameFor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Claim => "processing",
            Self::Recovery => "stale claim recovery",
            Self::Marker => "marker",
        })
    }
}

/// What a source is marked with once it is done with: the suffix of its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Marker {
    Queued,
    Error,
    Partial,
}

impl Marker {
    pub const ALL: [Self; 3] = [Self::Queued, Self::Error, Self::Partial];

    pub const fn suffix(self) -> &'static str {
        match self {
            Self::Queued => ".queued",
            Self::Error => ".error",
            Self::Partial => ".partial",
        }
    }
}

impl std::fmt::Display for Marker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.suffix())
    }
}

/// Why a source was renamed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenamedAs {
    Marked(Marker),
    /// A claim left by an earlier run was given its name back.
    Recovered,
}

impl std::fmt::Display for RenamedAs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Marked(marker) => marker.fmt(f),
            Self::Recovered => f.write_str("recovered"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A cause inside a wrapping fault is the reason, not the wrapper.
    #[test]
    fn a_scan_fault_names_its_cause() {
        for (fault, reason) in [
            (
                ScanFault::Transient(TransientFault::NotFirstVolume),
                ScanReason::AwaitsFirstVolume,
            ),
            (
                ScanFault::Transient(TransientFault::NoParent),
                ScanReason::NotReadable,
            ),
            (
                ScanFault::Permanent(MemberRejected::TooMany.into()),
                ScanReason::TooManyNzbs,
            ),
            (
                ScanFault::Permanent(PermanentFault::NoNzbs),
                ScanReason::NoNzbs,
            ),
            (ScanFault::NoNzbs, ScanReason::NoNzbs),
            (
                ScanFault::PutOffTooLong {
                    after_secs: 1,
                    fault: Box::new(ScanFault::AllPutOff),
                },
                ScanReason::PutOffTooLong,
            ),
        ] {
            assert_eq!(fault.reason(), reason);
        }
        assert_eq!(ScanFault::NoNzbs.detail(), None);
        assert_eq!(
            ScanFault::Claim(RenameFault::NoParent).detail().as_deref(),
            Some("failed to claim source: source path has no parent")
        );
    }

    // What a scan's report says, on the watch folder page and to an API.
    #[test]
    fn a_scan_fault_reads_as_its_cause_says() {
        let failed = || std::io::Error::other("it failed");
        for (fault, words) in [
            (ScanFault::Marked, "ignored marker-suffixed file"),
            (ScanFault::NotStable, "file is not stable yet"),
            (
                ScanFault::Claim(RenameFault::NoFreeName(NameFor::Claim)),
                "failed to claim source: could not find an unused processing filename",
            ),
            (
                ScanFault::Mark {
                    marker: Marker::Partial,
                    fault: RenameFault::NoFreeName(NameFor::Marker),
                },
                "failed to append marker .partial: could not find an unused marker filename",
            ),
            (
                ScanFault::ClaimNotRecovered(RenameFault::NoFreeName(NameFor::Recovery)),
                "failed to recover stale processing claim: could not find an unused stale claim recovery filename",
            ),
            (
                ScanFault::Restore(failed()),
                "failed to restore claimed source: it failed",
            ),
            (
                ScanFault::from(IntakeError::Permanent(PermanentFault::NoNzbs)),
                "input did not contain any NZB files",
            ),
            (
                ScanFault::Entry {
                    name: "a.nzb".to_string(),
                    fault: EntryFault::Submit(Box::new(SubmitNzbError::Empty)),
                },
                "a.nzb: NZB contains no files",
            ),
            (
                ScanFault::PutOffTooLong {
                    after_secs: 86_400,
                    fault: Box::new(ScanFault::AllPutOff),
                },
                "transient input exceeded 86400 seconds: all NZB submissions failed transiently",
            ),
        ] {
            assert_eq!(fault.to_string(), words);
        }
        assert_eq!(
            [
                RenamedAs::Marked(Marker::Queued).to_string(),
                RenamedAs::Marked(Marker::Error).to_string(),
                RenamedAs::Recovered.to_string(),
            ],
            [".queued", ".error", "recovered"]
        );
    }
}
