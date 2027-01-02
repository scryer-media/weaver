// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use weaver_server_disk::pipeline::extraction::safety::LimitFault;

use super::MAX_NZB_MEMBERS_PER_INPUT;

/// Why an NZB found in an input is not taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MemberRejected {
    #[error("input contains more than {MAX_NZB_MEMBERS_PER_INPUT} NZB members")]
    TooMany,
    #[error("extracted NZB members exceed {limit} total bytes")]
    TooLarge { limit: u64 },
    /// What the archive decodes to passes what an archive of its size may.
    #[error("archive expands past {limit} bytes")]
    Expands { limit: u64 },
}

impl From<MemberRejected> for IntakeError {
    fn from(rejected: MemberRejected) -> Self {
        Self::Permanent(rejected.into())
    }
}

/// Why an input was not read, by whether a later try can read it.
#[derive(Debug, thiserror::Error)]
pub enum IntakeError {
    #[error("transient intake error: {0}")]
    Transient(TransientFault),
    #[error("permanent intake error: {0}")]
    Permanent(PermanentFault),
}

/// What kept an input from being read this time.
#[derive(Debug, thiserror::Error)]
pub enum TransientFault {
    #[error("{0}")]
    Io(io::Error),
    /// The operator's limit on what an archive may expand to does not read.
    #[error("{0}")]
    Limits(#[from] LimitFault),
    /// A later part of a set, whose first part names it.
    #[error("waiting for first archive volume")]
    NotFirstVolume,
    #[error("input has no parent directory")]
    NoParent,
    /// A 7z that ends before what it declares.
    #[error("7z extraction failed: {0}")]
    SevenZip(Box<sevenz_turbo::Error>),
    /// A RAR volume, or a member another copies, that is not here yet.
    #[error("{0}")]
    Rar(Box<unrar_rs::RarError>),
}

/// Why an input, or one member of it, is refused for good.
#[derive(Debug, thiserror::Error)]
pub enum PermanentFault {
    #[error("{0}")]
    Rejected(#[from] MemberRejected),
    #[cfg(test)]
    #[error("input filename is not valid UTF-8")]
    NotUtf8,
    #[error("unsupported watched-folder input: {0}")]
    UnsupportedInput(String),
    #[error("unsupported NZB archive: {0}")]
    UnsupportedArchive(String),
    #[error("input did not contain any NZB files")]
    NoNzbs,
    /// Every NZB the input holds was refused.
    #[error("{}", joined(.0))]
    AllRefused(Vec<PermanentFault>),
    #[error("could not derive archive set for {0}")]
    NoArchiveSet(String),
    #[error("failed to open xz decoder: {0}")]
    Xz(io::Error),
    #[error("failed to open zstd: {0}")]
    Zstd(io::Error),
    #[error("failed to decompress {name}: {error}")]
    Decompress { name: String, error: io::Error },
    #[error("failed to read zip archive: {0}")]
    Zip(zip::result::ZipError),
    #[error("failed to read zip entry {entry}: {error}")]
    ZipEntry {
        entry: usize,
        error: zip::result::ZipError,
    },
    #[error("failed to read zip entry {entry} name: {error}")]
    ZipEntryName {
        entry: usize,
        error: zip::result::ZipError,
    },
    #[error("failed to read tar entries: {0}")]
    Tar(io::Error),
    #[error("failed to read tar entry: {0}")]
    TarEntry(io::Error),
    #[error("invalid tar entry path: {0}")]
    TarEntryPath(io::Error),
    #[error("7z extraction failed: {0}")]
    SevenZip(Box<sevenz_turbo::Error>),
    #[error("failed to read RAR archive: {0}")]
    Rar(Box<unrar_rs::RarError>),
    #[error("failed to attach RAR volume: {0}")]
    RarVolume(Box<unrar_rs::RarError>),
    #[error("failed to extract RAR NZB member {name}: {error}")]
    RarMember {
        name: String,
        error: Box<unrar_rs::RarError>,
    },
    #[error("RAR NZB member {name} exceeds {limit} bytes")]
    RarMemberTooLarge { name: String, limit: u64 },
    #[error("failed to decompress RAR NZB member {name}: {error}")]
    RarMemberDecompress { name: String, error: io::Error },
    #[error("failed to read {archive} NZB member {name}: {error}")]
    Member {
        archive: ArchiveKind,
        name: String,
        error: io::Error,
    },
    /// An entry whose path leads out of the archive.
    #[error("permanent intake error: {0}")]
    UnsafeEntry(#[from] UnsafePath),
    /// A tar entry whose path holds a backslash.
    #[error("{0}")]
    Backslash(UnsafePath),
    /// The members refused past those an input names.
    #[error("{0} more members were refused")]
    MoreRefused(u64),
}

fn joined(refused: &[PermanentFault]) -> String {
    refused
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

/// The archives whose members are read one by one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveKind {
    Zip,
    Tar,
    SevenZip,
    Rar,
}

impl std::fmt::Display for ArchiveKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Zip => "zip",
            Self::Tar => "tar",
            Self::SevenZip => "7z",
            Self::Rar => "rar",
        })
    }
}

/// An archive entry's path that is not taken as one inside the archive.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unsafe {archive} entry path: {name}")]
pub struct UnsafePath {
    pub archive: ArchiveKind,
    pub name: String,
}

/// Why the bytes of an NZB were not read to their end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("NZB exceeds {limit} bytes")]
pub(super) struct NzbTooLarge {
    pub limit: u64,
}

/// Why one RAR member was not read, by whether a later try can read it.
pub(super) enum RarMemberFault {
    Transient(TransientFault),
    Permanent(Box<unrar_rs::RarError>),
}

// A failure while reading an entry arrives as an I/O error wrapping the RAR
// error the crate raised. Unwrap it before classifying, so a missing volume
// is still the transient it is.
impl From<io::Error> for RarMemberFault {
    fn from(error: io::Error) -> Self {
        unrar_rs::RarError::from(error).into()
    }
}

impl From<unrar_rs::RarError> for RarMemberFault {
    fn from(error: unrar_rs::RarError) -> Self {
        match error {
            unrar_rs::RarError::Io(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::PermissionDenied
                        | io::ErrorKind::Interrupted
                        | io::ErrorKind::UnexpectedEof
                ) =>
            {
                Self::Transient(TransientFault::Io(error))
            }
            error if awaits_volume(&error) => Self::Transient(TransientFault::Rar(Box::new(error))),
            error => Self::Permanent(Box::new(error)),
        }
    }
}

// Whether a member waits on a volume, or on the member it copies, that is
// not here yet. The crate has no variant for the second: it says so only in
// the detail of a corrupt archive, read here and nowhere else.
fn awaits_volume(error: &unrar_rs::RarError) -> bool {
    match error {
        unrar_rs::RarError::MissingVolume { .. } => true,
        unrar_rs::RarError::CorruptArchive { detail, .. } => detail.contains("not available"),
        _ => false,
    }
}

// A 7z whose source ends early is still being written: it is tried again. A
// block that ends early inside a whole archive is damage.
pub(super) fn seven_zip(error: sevenz_turbo::Error) -> IntakeError {
    let ends_early = match &error {
        sevenz_turbo::Error::Io(error, _)
        | sevenz_turbo::Error::FileOpen(error, _)
        | sevenz_turbo::Error::MaybeBadPassword(error) => {
            error.kind() == io::ErrorKind::UnexpectedEof
        }
        _ => false,
    };
    let error = Box::new(error);
    if ends_early {
        IntakeError::Transient(TransientFault::SevenZip(error))
    } else {
        IntakeError::Permanent(PermanentFault::SevenZip(error))
    }
}
