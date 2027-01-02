// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a file operation failed: one cause a caller decides on, and the
// system's own error under it.

use std::fmt;
use std::io;

use crate::operations::{is_out_of_space, is_quota_exceeded};

use super::shares::{self, ShareError, ShareUnavailable};

pub type Result<T> = std::result::Result<T, DiskError>;

// What a caller may do something about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    NotFound,
    Exists,
    // The filesystem is full.
    NoSpace,
    // The caller's own quota is spent, whatever room the filesystem has.
    Quota,
    Permission,
    // This filesystem or platform does not offer the operation, as opposed
    // to having failed at it.
    Unsupported,
    CrossDevice,
    // The file has as many names as its filesystem gives one.
    TooManyLinks,
    // The share or the mount holding it cannot be reached now. The same call
    // may do once it is back.
    Offline,
    Other(io::ErrorKind),
}

// What the disk layer refused itself, where no system call had failed.
// Carried inside the `io::Error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum StoreFault {
    #[error("failed to fill whole buffer")]
    EndsEarly,
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[error("mmap returned null")]
    MappedNull,
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[error("window too large")]
    WindowTooLarge,
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[error("cache advice offset overflow")]
    AdviceOffset,
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[error("cache advice length overflow")]
    AdviceLength,
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        windows
    )))]
    #[error("atomic exclusive file moves are unsupported on this platform")]
    NoExclusiveMove,
    #[cfg(not(any(unix, windows)))]
    #[error("symlink placement is unsupported on this platform")]
    NoSymlink,
    #[cfg(not(any(unix, windows)))]
    #[error("file identity unavailable")]
    NoIdentity,
}

impl Cause {
    // The kind an `io::Error` of this cause is made with.
    fn kind(self) -> io::ErrorKind {
        match self {
            Self::NotFound => io::ErrorKind::NotFound,
            Self::Exists => io::ErrorKind::AlreadyExists,
            Self::NoSpace => io::ErrorKind::StorageFull,
            Self::Quota => io::ErrorKind::QuotaExceeded,
            Self::Permission => io::ErrorKind::PermissionDenied,
            Self::Unsupported => io::ErrorKind::Unsupported,
            Self::CrossDevice => io::ErrorKind::CrossesDevices,
            Self::TooManyLinks => io::ErrorKind::TooManyLinks,
            Self::Offline => io::ErrorKind::NotConnected,
            Self::Other(kind) => kind,
        }
    }

    fn of(error: &io::Error) -> Self {
        // A share says more than a kind of error can.
        if let Some(cause) = shares::cause_in(error) {
            return cause;
        }
        // A quota is out of space too, so it is told first.
        if is_quota_exceeded(error) {
            return Self::Quota;
        }
        if is_out_of_space(error) {
            return Self::NoSpace;
        }
        // The one answer of a mount whose server is gone that has no kind.
        #[cfg(unix)]
        if error.raw_os_error() == Some(libc::EHOSTDOWN) {
            return Self::Offline;
        }
        match error.kind() {
            // A file handle the server no longer knows, a FUSE mount whose
            // program is gone, and a server that cannot be reached or does
            // not answer.
            io::ErrorKind::StaleNetworkFileHandle
            | io::ErrorKind::NotConnected
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkDown
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::TimedOut => Self::Offline,
            io::ErrorKind::NotFound => Self::NotFound,
            io::ErrorKind::AlreadyExists => Self::Exists,
            io::ErrorKind::PermissionDenied => Self::Permission,
            io::ErrorKind::Unsupported => Self::Unsupported,
            io::ErrorKind::CrossesDevices => Self::CrossDevice,
            io::ErrorKind::TooManyLinks => Self::TooManyLinks,
            kind => Self::Other(kind),
        }
    }
}

// A failed file operation. The system's error is kept as it was given, and
// is what callers that still speak `io::Error` receive.
#[derive(Debug)]
pub struct DiskError {
    cause: Cause,
    source: io::Error,
}

impl DiskError {
    pub fn cause(&self) -> Cause {
        self.cause
    }

    pub fn io(&self) -> &io::Error {
        &self.source
    }

    // The filesystem or the caller's quota on it ran out of room.
    pub fn is_out_of_space(&self) -> bool {
        matches!(self.cause, Cause::NoSpace | Cause::Quota)
    }

    pub fn is_quota_exceeded(&self) -> bool {
        self.cause == Cause::Quota
    }

    // `source`, read as "not offered here" when its code is one of `codes`:
    // the same code means different things to different calls.
    #[cfg(unix)]
    fn unsupported_when(source: io::Error, codes: &[i32]) -> Self {
        let refused = source
            .raw_os_error()
            .is_some_and(|code| codes.contains(&code));
        match refused {
            true => Self {
                cause: Cause::Unsupported,
                source,
            },
            false => source.into(),
        }
    }
}

impl From<io::Error> for DiskError {
    fn from(source: io::Error) -> Self {
        Self {
            cause: Cause::of(&source),
            source,
        }
    }
}

// The share's own error stays inside the `io::Error`, as itself.
impl From<ShareError> for DiskError {
    fn from(error: ShareError) -> Self {
        let cause = Cause::from(&error);
        Self {
            cause,
            source: io::Error::new(cause.kind(), error),
        }
    }
}

impl From<ShareUnavailable> for DiskError {
    fn from(why: ShareUnavailable) -> Self {
        let cause = Cause::from(why);
        Self {
            cause,
            source: io::Error::new(cause.kind(), why),
        }
    }
}

impl From<DiskError> for io::Error {
    fn from(error: DiskError) -> Self {
        error.source
    }
}

impl fmt::Display for DiskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.source.fmt(f)
    }
}

impl std::error::Error for DiskError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        std::error::Error::source(&self.source)
    }
}

// What a mount without the exclusive rename answers it (NFS, CIFS, 9p,
// virtiofs, FUSE without the flag), as systemd's rename_noreplace() reads
// them (src/basic/fs-util.c).
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
const RENAME_REFUSALS: [i32; 5] = [
    libc::EINVAL,
    libc::ENOSYS,
    libc::ENOTTY,
    libc::EOPNOTSUPP,
    libc::ENOTSUP,
];

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub(crate) fn exclusive_rename(source: io::Error) -> DiskError {
    DiskError::unsupported_when(source, &RENAME_REFUSALS)
}

// Whether a rename or a link answered by its number that it is not offered
// here, whatever the call it answered.
pub(crate) fn rename_not_offered(error: &io::Error) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    return error
        .raw_os_error()
        .is_some_and(|code| RENAME_REFUSALS.contains(&code));
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let _ = error;
        false
    }
}

// A refused link answers the same, or EPERM for a directory or a filesystem
// without links, and on Android EACCES too, the SELinux policy's answer to
// an app's link(2).
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub(crate) fn hard_link(source: io::Error, android: bool) -> DiskError {
    let refused = source.raw_os_error().is_some_and(|code| {
        RENAME_REFUSALS.contains(&code) || code == libc::EPERM || (android && code == libc::EACCES)
    });
    match refused {
        true => DiskError {
            cause: Cause::Unsupported,
            source,
        },
        false => source.into(),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
pub(crate) fn hard_link(source: io::Error, _android: bool) -> DiskError {
    source.into()
}

// What a filesystem that cannot reserve or map a file's space answers.
// EOPNOTSUPP and ENOTSUP are one code on Linux and two on macOS.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub(crate) fn reserve_or_map(source: io::Error) -> DiskError {
    DiskError::unsupported_when(
        source,
        &[libc::EOPNOTSUPP, libc::ENOTSUP, libc::ENODEV, libc::ENOSYS],
    )
}

// Whether a sync failed because the filesystem has none, as opposed to having
// failed at it. EINVAL is fsync(2)'s own answer for a file that cannot be
// synced; no other call reads it so.
pub(super) fn has_no_sync(error: &io::Error) -> bool {
    #[cfg(unix)]
    if let Some(code) = error.raw_os_error()
        && [libc::ENOTSUP, libc::EOPNOTSUPP, libc::ENOSYS, libc::EINVAL].contains(&code)
    {
        return true;
    }
    error.kind() == io::ErrorKind::Unsupported
}

#[cfg(test)]
mod tests {
    use super::*;

    // Every cause is told from the system's own error, and that error comes
    // back out as it went in.
    #[test]
    fn a_cause_is_told_and_the_error_kept() {
        for (kind, cause) in [
            (io::ErrorKind::NotFound, Cause::NotFound),
            (io::ErrorKind::AlreadyExists, Cause::Exists),
            (io::ErrorKind::StorageFull, Cause::NoSpace),
            (io::ErrorKind::QuotaExceeded, Cause::Quota),
            (io::ErrorKind::PermissionDenied, Cause::Permission),
            (io::ErrorKind::Unsupported, Cause::Unsupported),
            (io::ErrorKind::CrossesDevices, Cause::CrossDevice),
            (io::ErrorKind::TooManyLinks, Cause::TooManyLinks),
            (io::ErrorKind::TimedOut, Cause::Offline),
            (
                io::ErrorKind::BrokenPipe,
                Cause::Other(io::ErrorKind::BrokenPipe),
            ),
        ] {
            let error = DiskError::from(io::Error::new(kind, "as told"));
            assert_eq!(error.cause(), cause);
            assert_eq!(error.is_out_of_space(), is_out_of_space(error.io()));
            assert_eq!(error.is_quota_exceeded(), is_quota_exceeded(error.io()));
            let back = io::Error::from(error);
            assert_eq!(back.kind(), kind);
            assert_eq!(back.to_string(), "as told");
        }
    }

    // What a mount on this machine answers once its server or its program is
    // gone, each by its code. A disk that fails to read is not away.
    #[cfg(unix)]
    #[test]
    fn a_dead_mount_is_offline() {
        for code in [
            libc::ESTALE,
            libc::ENOTCONN,
            libc::EHOSTDOWN,
            libc::EHOSTUNREACH,
            libc::ENETDOWN,
            libc::ENETUNREACH,
            libc::ETIMEDOUT,
        ] {
            let error = DiskError::from(io::Error::from_raw_os_error(code));
            assert_eq!(error.cause(), Cause::Offline, "{error}");
            assert_eq!(error.io().raw_os_error(), Some(code));
        }
        let failed = io::Error::from_raw_os_error(libc::EIO);
        assert!(matches!(DiskError::from(failed).cause(), Cause::Other(_)));
    }

    // One code, read by the call that gave it, its number kept.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_code_is_read_by_the_call_that_gave_it() {
        let code = io::Error::from_raw_os_error;
        let cause = |error: DiskError| error.cause();
        assert_eq!(
            cause(code(libc::EINVAL).into()),
            Cause::Other(io::ErrorKind::InvalidInput)
        );
        assert_eq!(
            cause(exclusive_rename(code(libc::EINVAL))),
            Cause::Unsupported
        );
        assert_eq!(
            cause(exclusive_rename(code(libc::EPERM))),
            Cause::Permission
        );
        assert_eq!(
            cause(hard_link(code(libc::EPERM), false)),
            Cause::Unsupported
        );
        assert_eq!(
            cause(hard_link(code(libc::EACCES), false)),
            Cause::Permission
        );
        assert_eq!(
            cause(hard_link(code(libc::EACCES), true)),
            Cause::Unsupported
        );
        assert_eq!(
            cause(hard_link(code(libc::EXDEV), false)),
            Cause::CrossDevice
        );
        assert_eq!(
            cause(reserve_or_map(code(libc::ENODEV))),
            Cause::Unsupported
        );
        assert_eq!(cause(reserve_or_map(code(libc::ENOSPC))), Cause::NoSpace);
        let kept = io::Error::from(exclusive_rename(code(libc::ENOTTY)));
        assert_eq!(kept.raw_os_error(), Some(libc::ENOTTY));
    }
}
