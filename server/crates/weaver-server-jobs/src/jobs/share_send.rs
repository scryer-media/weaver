// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A finished job's way to an SMB share: where its files end up, why a send
// waits or failed, and what a restart goes on from.

use serde::{Deserialize, Serialize};

use super::duplicate::SemanticTerminalCause;

// Where on an SMB share a sent job's files are. The host, its port and the
// share's name are copies, so they read the same after the share is deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputShare {
    pub share_id: u32,
    pub host: String,
    // `None` for a job sent before it was kept.
    #[serde(default)]
    pub port: Option<u16>,
    pub share: String,
    // The job's folder, relative to the share and "/"-separated.
    pub path: String,
}

// What a send waits for. The job keeps its files and its place on the share
// and goes on once it passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SendWait {
    // The server does not answer, or the connection to it was lost.
    ShareUnreachable,
    // The route the share is reached on is down.
    RouteDown,
    // The share has no room for what is left to send.
    ShareFull,
    // The account's quota on the share is used up.
    QuotaFull,
    // Something else on the server holds a file the send needs.
    ShareBusy,
}

// Declares the codes with the word each is stored as, so every list of them
// is this one.
macro_rules! share_send_failure_codes {
    ($($(#[$note:meta])* $code:ident = $stored:literal,)+) => {
        // Why a job's files are not on its share and will not be without a
        // change made by a person.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum ShareSendFailureCode {
            $($(#[$note])* $code,)+
        }

        impl ShareSendFailureCode {
            pub const ALL: &'static [Self] = &[$(Self::$code,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$code => $stored,)+
                }
            }

            // `None` for a word this build does not know.
            pub fn from_persisted(value: &str) -> Option<Self> {
                match value {
                    $($stored => Some(Self::$code),)+
                    _ => None,
                }
            }
        }
    };
}

share_send_failure_codes! {
    /// The user name or password was refused, or none is saved.
    SignInRefused = "sign_in_refused",
    /// The server accepted the account, or does not say, and refused the session.
    SessionRefused = "session_refused",
    AccessDenied = "access_denied",
    /// Encryption is required and the server does not offer it.
    EncryptionUnavailable = "encryption_unavailable",
    /// The server encrypts, and a session without an account has no key.
    EncryptionRequired = "encryption_required",
    /// The server has no share of that name.
    ShareNotFound = "share_not_found",
    /// The share was deleted, or the job's category no longer names it.
    ShareGone = "share_gone",
    /// The share cannot hold the name.
    NameInvalid = "name_invalid",
    /// A reply failed its integrity check.
    Tampered = "tampered",
    /// The file on the share differs from the job's.
    VerifyFailed = "verify_failed",
    /// A file of the job could not be read here.
    LocalRead = "local_read",
    /// The server answered with a status that has no meaning of its own here.
    UnexpectedStatus = "unexpected_status",
    MalformedReply = "malformed_reply",
    /// A folder or file is missing on the share.
    MissingOnShare = "missing_on_share",
    /// Another file on the share has the name.
    AlreadyExists = "already_exists",
    /// A file on the share is where a folder goes.
    NotADirectory = "not_a_directory",
    /// A folder on the share is where a file goes.
    IsADirectory = "is_a_directory",
    DirectoryNotEmpty = "directory_not_empty",
    LinksUnsupported = "links_unsupported",
    CopyUnsupported = "copy_unsupported",
    /// The two paths are on different volumes.
    DifferentShare = "different_share",
    TooLarge = "too_large",
    /// The upload cannot be resumed.
    ResumeRefused = "resume_refused",
    CheckpointUnreadable = "checkpoint_unreadable",
    /// A link on the share is where a file goes.
    IsALink = "is_a_link",
    /// The server wrote less than it was sent.
    ShortWrite = "short_write",
    FlushUnsupported = "flush_unsupported",
    SparseUnsupported = "sparse_unsupported",
    ReserveUnsupported = "reserve_unsupported",
}

impl ShareSendFailureCode {
    // The job was downloaded and unpacked: another copy of it would meet the
    // same share, so none is promoted in its place.
    pub const fn terminal_cause(self) -> SemanticTerminalCause {
        SemanticTerminalCause::DiskOrPermissionFailure
    }
}

// Why a job's send failed, and the file it was about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShareSendFailure {
    pub code: ShareSendFailureCode,
    // `None` for a cause that is about no one file.
    pub file: Option<String>,
}

// The most a stored checkpoint may take.
pub const SEND_CHECKPOINT_MAX_BYTES: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("an upload checkpoint of {len} bytes is larger than {SEND_CHECKPOINT_MAX_BYTES}")]
pub struct SendCheckpointTooLarge {
    pub len: usize,
}

// Where the upload of one file stands, as the share library encodes it.
// Opaque here, and never larger than `SEND_CHECKPOINT_MAX_BYTES`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendCheckpoint(Vec<u8>);

impl SendCheckpoint {
    pub fn new(bytes: Vec<u8>) -> Result<Self, SendCheckpointTooLarge> {
        if bytes.len() > SEND_CHECKPOINT_MAX_BYTES {
            return Err(SendCheckpointTooLarge { len: bytes.len() });
        }
        Ok(Self(bytes))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

// The file a send was in the middle of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendingFile {
    // Relative to the job's folder and "/"-separated.
    pub rel: String,
    // `None` for one with nothing to resume from: it is sent from its start.
    pub checkpoint: Option<SendCheckpoint>,
}

// A file a job put on its share.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentFile {
    // Relative to the job's folder there and "/"-separated.
    pub rel_path: String,
    pub size_bytes: u64,
}

// A job's row while it is being sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareSendRow {
    pub share_id: u32,
    // The folder this send made on the share, relative to the share.
    pub dest_dir: String,
    // `None` between files.
    pub file: Option<SendingFile>,
    // Every file is on the share: what is left is the local copy and the
    // job's history entry.
    pub sent: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_failure_code_reads_back_from_its_stored_word() {
        let words: std::collections::BTreeSet<&str> = ShareSendFailureCode::ALL
            .iter()
            .map(|code| code.as_str())
            .collect();
        assert_eq!(words.len(), ShareSendFailureCode::ALL.len());
        for code in ShareSendFailureCode::ALL {
            assert_eq!(
                ShareSendFailureCode::from_persisted(code.as_str()),
                Some(*code)
            );
            assert!(!code.terminal_cause().is_promotable());
        }
        assert_eq!(ShareSendFailureCode::from_persisted("later"), None);
    }

    #[test]
    fn a_checkpoint_past_its_bound_is_refused() {
        let most = SendCheckpoint::new(vec![7; SEND_CHECKPOINT_MAX_BYTES]).unwrap();
        assert_eq!(most.as_bytes().len(), SEND_CHECKPOINT_MAX_BYTES);
        assert_eq!(
            SendCheckpoint::new(vec![7; SEND_CHECKPOINT_MAX_BYTES + 1]),
            Err(SendCheckpointTooLarge {
                len: SEND_CHECKPOINT_MAX_BYTES + 1
            })
        );
    }
}
