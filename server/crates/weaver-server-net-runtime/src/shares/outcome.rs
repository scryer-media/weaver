// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a share's answer means for the work that met it: either the same work
// goes through later with nothing changed, or it has failed.

use smb_share::{Command, DialRefused, NameRefused, ShareError};
use weaver_server_jobs::jobs::share_send::{SendWait, ShareSendFailure, ShareSendFailureCode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
    Wait(SendWait),
    Fail(SendFailure),
}

// Why files are not on the share and will not be without a change made by a
// person. A file is named relative to the job's folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendFailure {
    SignInRefused,
    // The server accepted the account, or does not say, and refused the session.
    SessionRefused,
    AccessDenied,
    EncryptionUnavailable,
    // The server encrypts, and a session without an account has no key.
    EncryptionRequired,
    ShareNotFound,
    NameInvalid { file: String, why: NameRefused },
    Tampered,
    VerifyFailed { file: String },
    // The share was deleted, or the job's category no longer names it.
    ShareGone,
    Protocol(ProtocolFault),
    // A file of the job could not be read here.
    LocalRead { file: String },
}

// An answer a send has no use for: the server broke the protocol, or what it
// holds is not what the send left there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolFault {
    // A status with no meaning of its own here.
    Status { command: Command, status: u32 },
    Malformed,
    NotFound,
    AlreadyExists,
    NotADirectory,
    IsADirectory,
    DirectoryNotEmpty,
    LinksUnsupported,
    CopyUnsupported,
    DifferentShare,
    TooLarge { size: u64, cap: u64 },
    ResumeRefused,
    CheckpointUnreadable,
    IsALink,
    ShortWrite { sent: u32, wrote: u32 },
    FlushUnsupported,
    SparseUnsupported,
    ReserveUnsupported,
}

impl SendOutcome {
    // `about` is the file or folder the call was for.
    pub fn of(error: ShareError, about: &str) -> Self {
        let file = || about.to_string();
        let protocol = |fault| Self::Fail(SendFailure::Protocol(fault));
        match error {
            ShareError::Dial(DialRefused::RouteDown) => Self::Wait(SendWait::RouteDown),
            ShareError::Dial(
                DialRefused::Unreachable | DialRefused::Refused | DialRefused::NameNotFound,
            )
            | ShareError::ConnectionLost
            | ShareError::ServerUnresponsive => Self::Wait(SendWait::ShareUnreachable),
            ShareError::NoRoom => Self::Wait(SendWait::ShareFull),
            ShareError::QuotaExceeded => Self::Wait(SendWait::QuotaFull),
            ShareError::InUse => Self::Wait(SendWait::ShareBusy),
            ShareError::SignInRefused | ShareError::GuestRefused => {
                Self::Fail(SendFailure::SignInRefused)
            }
            ShareError::SessionRefused => Self::Fail(SendFailure::SessionRefused),
            ShareError::EncryptionUnavailable => Self::Fail(SendFailure::EncryptionUnavailable),
            ShareError::EncryptionRequired => Self::Fail(SendFailure::EncryptionRequired),
            ShareError::Tampered => Self::Fail(SendFailure::Tampered),
            ShareError::AccessDenied | ShareError::ReadOnly => {
                Self::Fail(SendFailure::AccessDenied)
            }
            ShareError::ShareNotFound => Self::Fail(SendFailure::ShareNotFound),
            ShareError::NameInvalid(why) => {
                Self::Fail(SendFailure::NameInvalid { file: file(), why })
            }
            ShareError::VerifyFailed(_) => Self::Fail(SendFailure::VerifyFailed { file: file() }),
            ShareError::Protocol { command, status } => {
                protocol(ProtocolFault::Status { command, status })
            }
            ShareError::Malformed => protocol(ProtocolFault::Malformed),
            ShareError::NotFound => protocol(ProtocolFault::NotFound),
            ShareError::AlreadyExists => protocol(ProtocolFault::AlreadyExists),
            ShareError::NotADirectory => protocol(ProtocolFault::NotADirectory),
            ShareError::IsADirectory => protocol(ProtocolFault::IsADirectory),
            ShareError::DirectoryNotEmpty => protocol(ProtocolFault::DirectoryNotEmpty),
            ShareError::LinksUnsupported => protocol(ProtocolFault::LinksUnsupported),
            ShareError::CopyUnsupported => protocol(ProtocolFault::CopyUnsupported),
            ShareError::DifferentShare => protocol(ProtocolFault::DifferentShare),
            ShareError::TooLarge { size, cap } => protocol(ProtocolFault::TooLarge { size, cap }),
            ShareError::ResumeRefused(_) => protocol(ProtocolFault::ResumeRefused),
            ShareError::CheckpointUnreadable => protocol(ProtocolFault::CheckpointUnreadable),
            ShareError::IsALink => protocol(ProtocolFault::IsALink),
            ShareError::ShortWrite { sent, wrote } => {
                protocol(ProtocolFault::ShortWrite { sent, wrote })
            }
            ShareError::FlushUnsupported => protocol(ProtocolFault::FlushUnsupported),
            ShareError::SparseUnsupported => protocol(ProtocolFault::SparseUnsupported),
            ShareError::ReserveUnsupported => protocol(ProtocolFault::ReserveUnsupported),
        }
    }
}

impl From<SendFailure> for SendOutcome {
    fn from(failure: SendFailure) -> Self {
        Self::Fail(failure)
    }
}

impl From<SendWait> for SendOutcome {
    fn from(wait: SendWait) -> Self {
        Self::Wait(wait)
    }
}

// What is stored and shown of a failure. A status, a size and a count of bytes
// are left to the message.
impl From<&SendFailure> for ShareSendFailure {
    fn from(failure: &SendFailure) -> Self {
        let of = |code| Self { code, file: None };
        let about = |code, file: &String| Self {
            code,
            file: Some(file.clone()),
        };
        match failure {
            SendFailure::SignInRefused => of(ShareSendFailureCode::SignInRefused),
            SendFailure::SessionRefused => of(ShareSendFailureCode::SessionRefused),
            SendFailure::AccessDenied => of(ShareSendFailureCode::AccessDenied),
            SendFailure::EncryptionUnavailable => of(ShareSendFailureCode::EncryptionUnavailable),
            SendFailure::EncryptionRequired => of(ShareSendFailureCode::EncryptionRequired),
            SendFailure::ShareNotFound => of(ShareSendFailureCode::ShareNotFound),
            SendFailure::NameInvalid { file, why: _ } => {
                about(ShareSendFailureCode::NameInvalid, file)
            }
            SendFailure::Tampered => of(ShareSendFailureCode::Tampered),
            SendFailure::VerifyFailed { file } => about(ShareSendFailureCode::VerifyFailed, file),
            SendFailure::ShareGone => of(ShareSendFailureCode::ShareGone),
            SendFailure::Protocol(fault) => of((*fault).into()),
            SendFailure::LocalRead { file } => about(ShareSendFailureCode::LocalRead, file),
        }
    }
}

impl From<ProtocolFault> for ShareSendFailureCode {
    fn from(fault: ProtocolFault) -> Self {
        match fault {
            ProtocolFault::Status { .. } => Self::UnexpectedStatus,
            ProtocolFault::Malformed => Self::MalformedReply,
            ProtocolFault::NotFound => Self::MissingOnShare,
            ProtocolFault::AlreadyExists => Self::AlreadyExists,
            ProtocolFault::NotADirectory => Self::NotADirectory,
            ProtocolFault::IsADirectory => Self::IsADirectory,
            ProtocolFault::DirectoryNotEmpty => Self::DirectoryNotEmpty,
            ProtocolFault::LinksUnsupported => Self::LinksUnsupported,
            ProtocolFault::CopyUnsupported => Self::CopyUnsupported,
            ProtocolFault::DifferentShare => Self::DifferentShare,
            ProtocolFault::TooLarge { .. } => Self::TooLarge,
            ProtocolFault::ResumeRefused => Self::ResumeRefused,
            ProtocolFault::CheckpointUnreadable => Self::CheckpointUnreadable,
            ProtocolFault::IsALink => Self::IsALink,
            ProtocolFault::ShortWrite { .. } => Self::ShortWrite,
            ProtocolFault::FlushUnsupported => Self::FlushUnsupported,
            ProtocolFault::SparseUnsupported => Self::SparseUnsupported,
            ProtocolFault::ReserveUnsupported => Self::ReserveUnsupported,
        }
    }
}

impl std::fmt::Display for SendFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SignInRefused => f.write_str("the server refused the user name or password"),
            Self::SessionRefused => f.write_str("the server refused the session"),
            Self::AccessDenied => f.write_str("the server denied access"),
            Self::EncryptionUnavailable => {
                f.write_str("encryption is required but the server does not offer it")
            }
            Self::EncryptionRequired => f.write_str(
                "the server requires encryption, which a session without an account cannot have",
            ),
            Self::ShareNotFound => f.write_str("the share does not exist on the server"),
            Self::NameInvalid { file, why } => {
                write!(f, "the share cannot hold the name of {file}: {why}")
            }
            Self::Tampered => f.write_str("a reply from the server failed its integrity check"),
            Self::VerifyFailed { file } => write!(f, "{file} differs on the share"),
            Self::ShareGone => {
                f.write_str("the share was deleted or the category no longer names it")
            }
            Self::Protocol(fault) => fault.fmt(f),
            Self::LocalRead { file } => write!(f, "{file} could not be read"),
        }
    }
}

impl std::fmt::Display for ProtocolFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Status { command, status } => {
                write!(
                    f,
                    "the server answered {command:?} with status 0x{status:08X}"
                )
            }
            Self::Malformed => f.write_str("the server sent a reply that cannot be read"),
            Self::NotFound => f.write_str("a folder or file is missing on the share"),
            Self::AlreadyExists => f.write_str("another file on the share has the name"),
            Self::NotADirectory => f.write_str("a file on the share is where a folder goes"),
            Self::IsADirectory => f.write_str("a folder on the share is where a file goes"),
            Self::DirectoryNotEmpty => f.write_str("a folder on the share is not empty"),
            Self::LinksUnsupported => f.write_str("the server does not support hard links"),
            Self::CopyUnsupported => {
                f.write_str("the server does not support copying on the server")
            }
            Self::DifferentShare => f.write_str("the two paths are on different volumes"),
            Self::TooLarge { size, cap } => {
                write!(f, "the file is {size} bytes, over the limit of {cap}")
            }
            Self::ResumeRefused => f.write_str("the upload cannot be resumed"),
            Self::CheckpointUnreadable => f.write_str("the saved checkpoint cannot be read"),
            Self::IsALink => f.write_str("a link on the share is where a file goes"),
            Self::ShortWrite { sent, wrote } => {
                write!(
                    f,
                    "the server wrote {wrote} of the {sent} bytes it was sent"
                )
            }
            Self::FlushUnsupported => f.write_str("the server does not support flushing a file"),
            Self::SparseUnsupported => f.write_str("the share does not support sparse files"),
            Self::ReserveUnsupported => {
                f.write_str("the server does not support reserving room for a file")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use smb_share::{ResumeRefusal, VerifyFailure};

    #[test]
    fn every_share_error_has_its_outcome() {
        let wait = SendOutcome::Wait;
        let fail = SendOutcome::Fail;
        let protocol = |fault| fail(SendFailure::Protocol(fault));
        let file = || "a/b.mkv".to_string();
        let table = [
            (
                ShareError::Dial(DialRefused::Unreachable),
                wait(SendWait::ShareUnreachable),
            ),
            (
                ShareError::Dial(DialRefused::Refused),
                wait(SendWait::ShareUnreachable),
            ),
            (
                ShareError::Dial(DialRefused::NameNotFound),
                wait(SendWait::ShareUnreachable),
            ),
            (
                ShareError::Dial(DialRefused::RouteDown),
                wait(SendWait::RouteDown),
            ),
            (ShareError::ConnectionLost, wait(SendWait::ShareUnreachable)),
            (
                ShareError::ServerUnresponsive,
                wait(SendWait::ShareUnreachable),
            ),
            (ShareError::NoRoom, wait(SendWait::ShareFull)),
            (ShareError::QuotaExceeded, wait(SendWait::QuotaFull)),
            (ShareError::InUse, wait(SendWait::ShareBusy)),
            (ShareError::SignInRefused, fail(SendFailure::SignInRefused)),
            (ShareError::GuestRefused, fail(SendFailure::SignInRefused)),
            (
                ShareError::SessionRefused,
                fail(SendFailure::SessionRefused),
            ),
            (
                ShareError::EncryptionRequired,
                fail(SendFailure::EncryptionRequired),
            ),
            (
                ShareError::EncryptionUnavailable,
                fail(SendFailure::EncryptionUnavailable),
            ),
            (ShareError::Tampered, fail(SendFailure::Tampered)),
            (ShareError::AccessDenied, fail(SendFailure::AccessDenied)),
            (ShareError::ReadOnly, fail(SendFailure::AccessDenied)),
            (ShareError::ShareNotFound, fail(SendFailure::ShareNotFound)),
            (
                ShareError::NameInvalid(NameRefused::TooLong),
                fail(SendFailure::NameInvalid {
                    file: file(),
                    why: NameRefused::TooLong,
                }),
            ),
            (
                ShareError::VerifyFailed(VerifyFailure::ContentDiffers),
                fail(SendFailure::VerifyFailed { file: file() }),
            ),
            (
                ShareError::Protocol {
                    command: Command::Write,
                    status: 0xC000_009A,
                },
                protocol(ProtocolFault::Status {
                    command: Command::Write,
                    status: 0xC000_009A,
                }),
            ),
            (ShareError::Malformed, protocol(ProtocolFault::Malformed)),
            (ShareError::NotFound, protocol(ProtocolFault::NotFound)),
            (
                ShareError::AlreadyExists,
                protocol(ProtocolFault::AlreadyExists),
            ),
            (
                ShareError::NotADirectory,
                protocol(ProtocolFault::NotADirectory),
            ),
            (
                ShareError::IsADirectory,
                protocol(ProtocolFault::IsADirectory),
            ),
            (
                ShareError::DirectoryNotEmpty,
                protocol(ProtocolFault::DirectoryNotEmpty),
            ),
            (
                ShareError::LinksUnsupported,
                protocol(ProtocolFault::LinksUnsupported),
            ),
            (
                ShareError::CopyUnsupported,
                protocol(ProtocolFault::CopyUnsupported),
            ),
            (
                ShareError::DifferentShare,
                protocol(ProtocolFault::DifferentShare),
            ),
            (
                ShareError::TooLarge { size: 2, cap: 1 },
                protocol(ProtocolFault::TooLarge { size: 2, cap: 1 }),
            ),
            (
                ShareError::ResumeRefused(ResumeRefusal::Missing),
                protocol(ProtocolFault::ResumeRefused),
            ),
            (
                ShareError::CheckpointUnreadable,
                protocol(ProtocolFault::CheckpointUnreadable),
            ),
            (ShareError::IsALink, protocol(ProtocolFault::IsALink)),
            (
                ShareError::ShortWrite { sent: 2, wrote: 1 },
                protocol(ProtocolFault::ShortWrite { sent: 2, wrote: 1 }),
            ),
            (
                ShareError::FlushUnsupported,
                protocol(ProtocolFault::FlushUnsupported),
            ),
            (
                ShareError::SparseUnsupported,
                protocol(ProtocolFault::SparseUnsupported),
            ),
            (
                ShareError::ReserveUnsupported,
                protocol(ProtocolFault::ReserveUnsupported),
            ),
        ];
        let mut codes = std::collections::HashSet::new();
        for (error, outcome) in table {
            if let SendOutcome::Fail(failure) = &outcome {
                codes.insert(ShareSendFailure::from(failure).code);
            }
            assert_eq!(
                SendOutcome::of(error.clone(), "a/b.mkv"),
                outcome,
                "{error:?}"
            );
        }
        // Two causes are Weaver's own and come of no share error.
        for own in [
            SendFailure::ShareGone,
            SendFailure::LocalRead { file: file() },
        ] {
            codes.insert(ShareSendFailure::from(&own).code);
        }
        assert_eq!(codes.len(), ShareSendFailureCode::ALL.len());
    }

    #[test]
    fn a_failure_about_a_file_names_it() {
        let file = || "a/b.mkv".to_string();
        for (failure, code, about) in [
            (
                SendFailure::VerifyFailed { file: file() },
                ShareSendFailureCode::VerifyFailed,
                Some(file()),
            ),
            (
                SendFailure::NameInvalid {
                    file: file(),
                    why: NameRefused::TooLong,
                },
                ShareSendFailureCode::NameInvalid,
                Some(file()),
            ),
            (
                SendFailure::LocalRead { file: file() },
                ShareSendFailureCode::LocalRead,
                Some(file()),
            ),
            (
                SendFailure::SignInRefused,
                ShareSendFailureCode::SignInRefused,
                None,
            ),
            (
                SendFailure::Protocol(ProtocolFault::AlreadyExists),
                ShareSendFailureCode::AlreadyExists,
                None,
            ),
        ] {
            assert_eq!(
                ShareSendFailure::from(&failure),
                ShareSendFailure { code, file: about }
            );
        }
    }
}
