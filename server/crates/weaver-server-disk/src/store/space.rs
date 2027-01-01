// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The space of a filesystem of this machine, asked of the kernel.

use std::fmt;
use std::io;
use std::path::Path;

use super::error::DiskError;

// What the filesystem or the share holding a location has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Space {
    // What Weaver may still write.
    pub free: u64,
    pub total: u64,
}

// Why a capacity probe produced no reading.
#[derive(Debug)]
pub enum DiskProbeError {
    // The operating system rejected the query (missing path, permission,
    // unmounted or unreachable filesystem, ...).
    Io(io::Error),
    // The path cannot be handed to the operating system (interior NUL).
    InvalidPath,
    // The filesystem answered with fields no reading can be built from.
    InvalidReading,
    // This platform has no capacity query.
    Unsupported,
}

impl DiskProbeError {
    // True when the failure means the path does not exist (yet), which is the
    // only failure a probe may recover from by asking an ancestor instead.
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::Io(error) if error.kind() == io::ErrorKind::NotFound)
    }
}

impl fmt::Display for DiskProbeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "{error}"),
            Self::InvalidPath => f.write_str("path contains an interior NUL byte"),
            Self::InvalidReading => f.write_str("filesystem reported a zero fragment size"),
            Self::Unsupported => f.write_str("capacity queries are unsupported on this platform"),
        }
    }
}

impl std::error::Error for DiskProbeError {}

// What the kernel said is kept as it was given.
impl From<DiskProbeError> for DiskError {
    fn from(error: DiskProbeError) -> Self {
        let kind = match error {
            DiskProbeError::Io(error) => return error.into(),
            DiskProbeError::InvalidPath => io::ErrorKind::InvalidFilename,
            DiskProbeError::InvalidReading => io::ErrorKind::InvalidData,
            DiskProbeError::Unsupported => io::ErrorKind::Unsupported,
        };
        io::Error::new(kind, error).into()
    }
}

// Query total/available capacity for the filesystem backing `path`
// (`statfs` on Apple platforms, `statvfs` on other unix,
// `GetDiskFreeSpaceExW` on Windows).
//
// Apple's `statvfs` keeps block counts in 32 bits, so a volume with more
// than 2^32 blocks — a 22 TB share counted in 1 KiB blocks — reads as a
// small disk with more free space than total. Its `statfs` counts in 64 bits.
//
// Fails when the path cannot be stat'd (e.g. it does not exist yet), when the
// filesystem returns an unusable reading, or on unsupported platforms. The
// error carries the operating-system reason so callers can log it and decide
// between failing open, holding a stale reading, and refusing.
pub(super) fn of(path: &Path) -> Result<Space, DiskProbeError> {
    #[cfg(target_vendor = "apple")]
    {
        use std::os::unix::ffi::OsStrExt;

        let path_cstr = std::ffi::CString::new(path.as_os_str().as_bytes())
            .map_err(|_| DiskProbeError::InvalidPath)?;
        // SAFETY: `statfs` fills a zeroed `libc::statfs` for a valid C string path;
        // we check the return code before reading any fields.
        unsafe {
            let mut stat: libc::statfs = std::mem::zeroed();
            if libc::statfs(path_cstr.as_ptr(), &mut stat) != 0 {
                return Err(DiskProbeError::Io(io::Error::last_os_error()));
            }
            // `f_bsize` is the unit `f_blocks` and `f_bavail` are counted in.
            let unit = u64::from(stat.f_bsize);
            reading_from_blocks(stat.f_blocks, stat.f_bavail, unit, unit)
        }
    }

    // Android's `statvfs` counts blocks in a `c_ulong`, 32 bits wide on a
    // 32-bit target; its `statfs` counts them in 64 bits on every target.
    #[cfg(target_os = "android")]
    {
        use std::os::unix::ffi::OsStrExt;

        let path_cstr = std::ffi::CString::new(path.as_os_str().as_bytes())
            .map_err(|_| DiskProbeError::InvalidPath)?;
        // SAFETY: `statfs` fills a zeroed `libc::statfs` for a valid C string path;
        // we check the return code before reading any fields.
        unsafe {
            let mut stat: libc::statfs = std::mem::zeroed();
            if libc::statfs(path_cstr.as_ptr(), &mut stat) != 0 {
                return Err(DiskProbeError::Io(io::Error::last_os_error()));
            }
            #[allow(clippy::unnecessary_cast)]
            let frsize = stat.f_frsize as u64;
            #[allow(clippy::unnecessary_cast)]
            let bsize = stat.f_bsize as u64;
            let blocks: u64 = stat.f_blocks;
            let bavail: u64 = stat.f_bavail;
            reading_from_blocks(blocks, bavail, frsize, bsize)
        }
    }

    #[cfg(all(unix, not(target_vendor = "apple"), not(target_os = "android")))]
    {
        use std::os::unix::ffi::OsStrExt;

        let path_cstr = std::ffi::CString::new(path.as_os_str().as_bytes())
            .map_err(|_| DiskProbeError::InvalidPath)?;
        // SAFETY: `statvfs` fills a zeroed `libc::statvfs` for a valid C string path;
        // we check the return code before reading any fields.
        unsafe {
            let mut stat: libc::statvfs = std::mem::zeroed();
            if libc::statvfs(path_cstr.as_ptr(), &mut stat) != 0 {
                return Err(DiskProbeError::Io(io::Error::last_os_error()));
            }
            #[allow(clippy::unnecessary_cast)]
            let frsize = stat.f_frsize as u64;
            #[allow(clippy::unnecessary_cast)]
            let bsize = stat.f_bsize as u64;
            #[allow(clippy::unnecessary_cast)]
            let blocks = stat.f_blocks as u64;
            #[allow(clippy::unnecessary_cast)]
            let bavail = stat.f_bavail as u64;
            reading_from_blocks(blocks, bavail, frsize, bsize)
        }
    }

    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;

        // Relative paths are resolved against the current directory before the
        // query so a very long or UNC path can be handed to the API verbatim.
        let absolute = std::path::absolute(path).map_err(DiskProbeError::Io)?;
        let space_of = |folder: &Path| -> Result<Space, DiskProbeError> {
            let mut wide: Vec<u16> = folder.as_os_str().encode_wide().collect();
            if wide.contains(&0) {
                return Err(DiskProbeError::InvalidPath);
            }
            wide = windows_probe_path(&wide);
            wide.push(0);
            let mut free_bytes_available = 0u64;
            let mut total_bytes = 0u64;
            let mut total_free_bytes = 0u64;
            // SAFETY: `wide` is a NUL-terminated UTF-16 path and the
            // out-pointers are valid u64 slots for the duration of the call.
            let ok = unsafe {
                windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(
                    wide.as_ptr(),
                    &mut free_bytes_available,
                    &mut total_bytes,
                    &mut total_free_bytes,
                )
            };
            if ok == 0 {
                return Err(DiskProbeError::Io(io::Error::last_os_error()));
            }
            Ok(Space {
                free: free_bytes_available,
                total: total_bytes,
            })
        };
        // The call answers for a folder alone: a file is on the storage of
        // the folder it is in.
        match (space_of(&absolute), absolute.parent()) {
            (Err(DiskProbeError::Io(error)), Some(folder))
                if error.kind() == io::ErrorKind::NotADirectory =>
            {
                space_of(folder)
            }
            (answer, _) => answer,
        }
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = path;
        Err(DiskProbeError::Unsupported)
    }
}

// Build a reading from `statvfs` block counts.
//
// `f_frsize` is the unit the block counts are expressed in; a few
// filesystems and emulation layers leave it zero and only fill `f_bsize`, so
// that is used as the fallback unit. Both zero means no reading can be built.
#[cfg_attr(not(unix), allow(dead_code))]
fn reading_from_blocks(
    blocks: u64,
    available_blocks: u64,
    fragment_size: u64,
    block_size: u64,
) -> Result<Space, DiskProbeError> {
    let unit = if fragment_size != 0 {
        fragment_size
    } else if block_size != 0 {
        block_size
    } else {
        return Err(DiskProbeError::InvalidReading);
    };
    Ok(Space {
        free: available_blocks.saturating_mul(unit),
        total: blocks.saturating_mul(unit),
    })
}

// Shape an absolute UTF-16 path for `GetDiskFreeSpaceExW`.
//
// The API wants directories to end in a separator (a UNC root without one is
// rejected) and only accepts paths beyond the classic length limit through
// the verbatim `\\?\` prefix. UNC paths take `\\?\UNC\server\share` rather
// than a bare prefix. Already-verbatim and device paths pass through
// untouched; short drive paths stay short so the usual normalization rules
// keep applying to them.
#[cfg_attr(not(windows), allow(dead_code))]
fn windows_probe_path(absolute: &[u16]) -> Vec<u16> {
    const MAX_CLASSIC_PATH: usize = 260;
    const BACKSLASH: u16 = b'\\' as u16;
    let starts_with = |prefix: &str| {
        let prefix: Vec<u16> = prefix.encode_utf16().collect();
        absolute.starts_with(&prefix)
    };

    let mut shaped: Vec<u16> = if starts_with("\\\\?\\") || starts_with("\\\\.\\") {
        absolute.to_vec()
    } else if starts_with("\\\\") {
        if absolute.len() + "\\\\?\\UNC\\".len() >= MAX_CLASSIC_PATH {
            let mut shaped: Vec<u16> = "\\\\?\\UNC\\".encode_utf16().collect();
            shaped.extend_from_slice(&absolute[2..]);
            shaped
        } else {
            absolute.to_vec()
        }
    } else if absolute.len() + "\\\\?\\".len() >= MAX_CLASSIC_PATH {
        let mut shaped: Vec<u16> = "\\\\?\\".encode_utf16().collect();
        shaped.extend_from_slice(absolute);
        shaped
    } else {
        absolute.to_vec()
    };
    if shaped.last() != Some(&BACKSLASH) {
        shaped.push(BACKSLASH);
    }
    shaped
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().collect()
    }

    fn narrow(w: &[u16]) -> String {
        String::from_utf16(w).unwrap()
    }

    #[test]
    fn statvfs_reading_prefers_fragment_size_and_falls_back_to_block_size() {
        let reading = reading_from_blocks(100, 40, 4096, 512).unwrap();
        assert_eq!(reading.total, 409_600);
        assert_eq!(reading.free, 163_840);

        let reading = reading_from_blocks(100, 40, 0, 512).unwrap();
        assert_eq!(reading.total, 51_200);
        assert_eq!(reading.free, 20_480);

        assert!(matches!(
            reading_from_blocks(100, 40, 0, 0),
            Err(DiskProbeError::InvalidReading)
        ));

        let reading = reading_from_blocks(u64::MAX, u64::MAX, 4096, 4096).unwrap();
        assert_eq!(reading.total, u64::MAX, "block math saturates");
    }

    #[test]
    fn windows_probe_path_keeps_short_paths_and_adds_a_trailing_separator() {
        assert_eq!(
            narrow(&windows_probe_path(&wide(r"C:\weaver\tmp"))),
            r"C:\weaver\tmp\"
        );
        assert_eq!(narrow(&windows_probe_path(&wide(r"C:\"))), r"C:\");
        assert_eq!(
            narrow(&windows_probe_path(&wide(r"\\server\share"))),
            r"\\server\share\"
        );
        assert_eq!(
            narrow(&windows_probe_path(&wide(r"\\?\C:\already\verbatim"))),
            r"\\?\C:\already\verbatim\"
        );
        assert_eq!(
            narrow(&windows_probe_path(&wide(r"\\.\PhysicalDrive0\"))),
            r"\\.\PhysicalDrive0\"
        );
    }

    #[test]
    fn windows_probe_path_uses_verbatim_prefixes_only_for_long_paths() {
        let long_tail = "a".repeat(300);
        let drive = format!(r"C:\{long_tail}");
        let shaped = narrow(&windows_probe_path(&wide(&drive)));
        assert!(shaped.starts_with(r"\\?\C:\"), "{shaped}");
        assert!(shaped.ends_with('\\'));

        let unc = format!(r"\\server\share\{long_tail}");
        let shaped = narrow(&windows_probe_path(&wide(&unc)));
        assert!(shaped.starts_with(r"\\?\UNC\server\share\"), "{shaped}");
        assert!(
            !shaped.contains(r"\\?\\\"),
            "the UNC prefix replaces the leading slashes"
        );
    }
}
