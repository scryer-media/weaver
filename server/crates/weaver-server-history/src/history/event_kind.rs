// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The kinds of event a job's timeline is made of. Each is stored as its own
// name.

use serde::Serialize;

macro_rules! event_kinds {
    ($($(#[doc = $doc:literal])* $kind:ident,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
        pub enum EventKind {
            $($(#[doc = $doc])* $kind,)+
        }

        impl EventKind {
            pub const ALL: &'static [Self] = &[$(Self::$kind,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$kind => stringify!($kind),)+
                }
            }

            pub fn parse(stored: &str) -> Option<Self> {
                match stored {
                    $(stringify!($kind) => Some(Self::$kind),)+
                    _ => None,
                }
            }
        }
    };
}

event_kinds! {
    JobCreated,
    JobPaused,
    JobResumed,
    JobCancelled,
    JobCompleted,
    JobFailed,
    DownloadStarted,
    DownloadFinished,
    DownloadPipelineDrained,
    ServerAttempt,
    ArticleDownloaded,
    ArticleNotFound,
    SegmentDecoded,
    SegmentCommitted,
    FileComplete,
    FileMissing,
    VerificationStarted,
    VerificationComplete,
    JobVerificationStarted,
    JobVerificationComplete,
    RepairStarted,
    RepairComplete,
    RepairFailed,
    ExtractionReady,
    ExtractionMemberStarted,
    ExtractionMemberWaitingStarted,
    ExtractionMemberWaitingFinished,
    ExtractionMemberAppendStarted,
    ExtractionMemberAppendFinished,
    ExtractionMemberFinished,
    ExtractionMemberFailed,
    ExtractionProgress,
    ExtractionComplete,
    ExtractionFailed,
    /// An archive given up on as an archive for one of its members.
    ArchiveDemoted,
    /// A recovery set the job ended with that bound no file.
    RecoverySetUnused,
    /// A file whose CRC32 disagrees with a checksum listing's.
    SfvMismatch,
    StagedDeliveryLeft,
    MoveToCompleteStarted,
    MoveToCompleteFinished,
    /// A final move that failed with part of the delivery in its folder.
    MoveToCompleteFailed,
    SegmentRetryScheduled,
    SegmentFailedPermanent,
    GlobalPaused,
    GlobalResumed,
    PhaseProgressUpdated,
    /// One post-processing script run on the job, and what a script printed
    /// at each severity.
    PostProcessingScript,
    ScriptError,
    ScriptWarning,
    ScriptOutput,
    ScriptDetail,
    ScriptDebug,
}

/// The kind of a stored event. A later version, or an edit of the database,
/// can have left one this version does not have: it keeps its word.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredEventKind {
    Known(EventKind),
    Unknown(String),
}

impl StoredEventKind {
    pub fn of_stored(stored: impl Into<String>) -> Self {
        let stored = stored.into();
        match EventKind::parse(&stored) {
            Some(kind) => Self::Known(kind),
            None => Self::Unknown(stored),
        }
    }

    pub fn known(&self) -> Option<EventKind> {
        match self {
            Self::Known(kind) => Some(*kind),
            Self::Unknown(_) => None,
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(kind) => kind.as_str(),
            Self::Unknown(stored) => stored,
        }
    }
}

impl From<EventKind> for StoredEventKind {
    fn from(kind: EventKind) -> Self {
        Self::Known(kind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_kind_is_stored_as_one_word_and_an_unknown_one_keeps_its_own() {
        for (at, kind) in EventKind::ALL.iter().enumerate() {
            assert_eq!(kind.as_str(), format!("{kind:?}"));
            assert_eq!(EventKind::parse(kind.as_str()), Some(*kind));
            assert!(
                EventKind::ALL[..at]
                    .iter()
                    .all(|other| other.as_str() != kind.as_str())
            );
        }
        for stored in ["Lantern", "jobcreated", ""] {
            let kind = StoredEventKind::of_stored(stored);
            assert_eq!(kind.known(), None);
            assert_eq!(kind.as_str(), stored);
        }
        assert_eq!(
            StoredEventKind::of_stored("JobCreated"),
            EventKind::JobCreated.into()
        );
    }
}
