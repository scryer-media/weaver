// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;

pub(crate) const LARGE_FILE_CACHE_ADVICE_MIN_BYTES: u64 = 64 * 1024 * 1024;

const COPY_BUFFER_BYTES: usize = 1024 * 1024;

pub fn copy_large_file(src: &Path, dst: &Path) -> io::Result<u64> {
    copy_large_file_with_progress(src, dst, |_| Ok(()))
}

pub fn copy_large_file_with_progress<F>(src: &Path, dst: &Path, mut on_copied: F) -> io::Result<u64>
where
    F: FnMut(u64) -> io::Result<()>,
{
    let metadata = fs::metadata(src)?;
    let mut input = File::open(src)?;
    advise_open_file_sequential(&input, src, 0, metadata.len());

    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut output = OpenOptions::new().create_new(true).write(true).open(dst)?;

    let result = (|| {
        let mut copied = 0u64;
        let mut buf = vec![0u8; COPY_BUFFER_BYTES];
        loop {
            let read = input.read(&mut buf)?;
            if read == 0 {
                break;
            }
            output.write_all(&buf[..read])?;
            copied += read as u64;
            // What has landed is told before the next read, and a stop
            // there discards the copy as a failed write does.
            on_copied(read as u64)?;
        }
        output.flush()?;
        super::fs::apply_metadata_change(
            dst,
            "copied mode",
            output.set_permissions(metadata.permissions()),
        )?;
        drop_open_file_cache(&input, src, 0, copied);
        drop_open_file_cache(&output, dst, 0, copied);
        Ok(copied)
    })();
    if result.is_err() {
        discard_created_file(output, dst);
    }
    result
}

// Cleanup belongs to the operation that exclusively created the file.
// Closing before unlink also avoids NFS silly-renames. If a mount cannot
// identify the entry, retain the partial copy rather than delete a stranger.
pub fn discard_created_file(file: File, path: &Path) {
    let expected = file_identity(&file).ok().filter(|(_, inode)| *inode != 0);
    drop(file);
    if expected.is_some() && path_identity(path).ok() == expected {
        let _ = fs::remove_file(path);
    }
}

#[cfg(unix)]
fn file_identity(file: &File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    file.metadata()
        .map(|metadata| (metadata.dev(), metadata.ino()))
}

#[cfg(unix)]
fn path_identity(path: &Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    fs::symlink_metadata(path).map(|metadata| (metadata.dev(), metadata.ino()))
}

#[cfg(windows)]
fn file_identity(file: &File) -> io::Result<(u64, u64)> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::zeroed();
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let info = unsafe { info.assume_init() };
    Ok((
        u64::from(info.dwVolumeSerialNumber),
        (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    ))
}

#[cfg(not(unix))]
fn path_identity(path: &Path) -> io::Result<(u64, u64)> {
    file_identity(&File::open(path)?)
}

#[cfg(not(any(unix, windows)))]
fn file_identity(_file: &File) -> io::Result<(u64, u64)> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "file identity unavailable",
    ))
}

#[allow(dead_code)]
pub(crate) fn advise_path_sequential(path: &Path) {
    let Ok(file) = File::open(path) else {
        return;
    };
    let len = file.metadata().ok().map_or(0, |metadata| metadata.len());
    advise_open_file_sequential(&file, path, 0, len);
}

#[allow(dead_code)]
pub(crate) fn drop_path_cache(path: &Path) {
    let Ok(file) = File::open(path) else {
        return;
    };
    let len = file.metadata().ok().map_or(0, |metadata| metadata.len());
    drop_open_file_cache(&file, path, 0, len);
}

pub(crate) fn advise_open_file_sequential(file: &File, path: &Path, offset: u64, len: u64) {
    if len < LARGE_FILE_CACHE_ADVICE_MIN_BYTES {
        return;
    }
    log_cache_advice(
        "sequential",
        path,
        raw_cache_advice(file, offset, len, CacheAdvice::Sequential),
    );
}

pub(crate) fn drop_open_file_cache(file: &File, path: &Path, offset: u64, len: u64) {
    if len < LARGE_FILE_CACHE_ADVICE_MIN_BYTES {
        return;
    }
    log_cache_advice(
        "dontneed",
        path,
        raw_cache_advice(file, offset, len, CacheAdvice::DontNeed),
    );
}

fn log_cache_advice(operation: &'static str, path: &Path, result: io::Result<()>) {
    match result {
        Ok(()) => tracing::trace!(operation, path = %path.display(), "file cache advice applied"),
        Err(error) => {
            tracing::debug!(operation, path = %path.display(), error = %error, "file cache advice failed")
        }
    }
}

#[derive(Clone, Copy)]
enum CacheAdvice {
    Sequential,
    DontNeed,
}

// The advice call with offsets of 64 bits: 32-bit Android's `off_t` is 32
// bits, and a file past 2 GiB must still be advised.
#[cfg(target_os = "linux")]
use libc::{off_t as advice_off_t, posix_fadvise};
#[cfg(target_os = "android")]
use libc::{off64_t as advice_off_t, posix_fadvise64 as posix_fadvise};

#[cfg(any(target_os = "linux", target_os = "android"))]
fn raw_cache_advice(file: &File, offset: u64, len: u64, advice: CacheAdvice) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let offset: advice_off_t = offset
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "cache advice offset overflow"))?;
    let len: advice_off_t = len
        .try_into()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "cache advice length overflow"))?;
    let advice = match advice {
        CacheAdvice::Sequential => libc::POSIX_FADV_SEQUENTIAL,
        CacheAdvice::DontNeed => libc::POSIX_FADV_DONTNEED,
    };
    let rc = unsafe { posix_fadvise(file.as_raw_fd(), offset, len, advice) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(rc))
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn raw_cache_advice(_file: &File, _offset: u64, _len: u64, _advice: CacheAdvice) -> io::Result<()> {
    Ok(())
}

// Tell the system `file` is read front to back, so it reads further ahead.
// Whether it took the advice: a platform with none, or a refusal, gives
// false and changes nothing.
pub fn advise_sequential(file: &File) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        raw_cache_advice(file, 0, 0, CacheAdvice::Sequential).is_ok()
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        let _ = file;
        false
    }
}

// Ask the system to start reading `len` bytes of `file` from `offset` into
// the page cache, without waiting for them. Whether it took the advice: a
// platform with none, or a refusal, gives false and changes nothing.
pub fn advise_will_need(file: &File, offset: u64, len: u64) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use std::os::fd::AsRawFd;
        let (Ok(offset), Ok(len)) = (advice_off_t::try_from(offset), advice_off_t::try_from(len))
        else {
            return false;
        };
        // SAFETY: the descriptor is open for as long as `file` is borrowed,
        // and the call reads no memory of ours.
        unsafe { posix_fadvise(file.as_raw_fd(), offset, len, libc::POSIX_FADV_WILLNEED) == 0 }
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let (Ok(offset), Ok(count)) = (
            libc::off_t::try_from(offset),
            libc::c_int::try_from(len.min(libc::c_int::MAX as u64)),
        ) else {
            return false;
        };
        let advice = libc::radvisory {
            ra_offset: offset,
            ra_count: count,
        };
        // SAFETY: the descriptor is open for as long as `file` is borrowed,
        // and `advice` outlives the call, which only reads it.
        unsafe { libc::fcntl(file.as_raw_fd(), libc::F_RDADVISE, &advice) != -1 }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let _ = (file, offset, len);
        false
    }
}

#[cfg(test)]
mod tests;
