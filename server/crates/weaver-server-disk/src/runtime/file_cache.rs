// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fs::File;
use std::io;
use std::path::Path;

use crate::store::{
    CacheHint, Disk, DiskFile, DiskFolder, FileId, Handle, HintAnswer, Location, OpenMode,
};

pub(crate) const LARGE_FILE_CACHE_ADVICE_MIN_BYTES: u64 = 64 * 1024 * 1024;

const COPY_BUFFER_BYTES: usize = 1024 * 1024;

pub fn copy_large_file(src: &Location, dst: &Location) -> io::Result<u64> {
    copy_large_file_with_progress(src, dst, |_| Ok(()))
}

pub fn copy_large_file_with_progress<F>(
    src: &Location,
    dst: &Location,
    on_copied: F,
) -> io::Result<u64>
where
    F: FnMut(u64) -> io::Result<()>,
{
    copy_on(Disk::local(), src, dst, on_copied)
}

pub(crate) fn copy_on(
    disk: &Disk,
    src: &Location,
    dst: &Location,
    on_copied: impl FnMut(u64) -> io::Result<()>,
) -> io::Result<u64> {
    let input = disk.open_blocking(src, OpenMode::Read)?;
    if let Some(parent) = dst.above() {
        disk.create_dir_all_blocking(parent)?;
    }
    let output = disk.open_blocking(dst, OpenMode::CreateNew)?;

    let result = copy_opened((&input, src), (&output, dst), on_copied);
    if result.is_err() {
        discard_on(disk, output, dst);
    }
    result
}

// What `input` holds written to `output`, a file made new, with its mode:
// each the file at the path given with it. One that fails is its caller's to
// take away (`discard_in`).
pub(crate) fn copy_opened(
    (input, src): (&DiskFile, &Location),
    (output, dst): (&DiskFile, &Location),
    mut on_copied: impl FnMut(u64) -> io::Result<()>,
) -> io::Result<u64> {
    let source = input.stat()?;
    advise_open_file_sequential(input, src, 0, source.len);
    let mut copied = 0u64;
    let mut buf = vec![0u8; COPY_BUFFER_BYTES];
    loop {
        let read = input.read_at(copied, &mut buf)?;
        if read == 0 {
            break;
        }
        output.write_all_at(copied, &buf[..read])?;
        copied += read as u64;
        // What has landed is told before the next read, and a stop
        // there discards the copy as a failed write does.
        on_copied(read as u64)?;
    }
    if let Some(permissions) = source.permissions.clone() {
        super::fs::apply_metadata_change(dst, "copied mode", output.set_permissions(permissions))?;
    }
    drop_open_file_cache(input, src, 0, copied);
    drop_open_file_cache(output, dst, 0, copied);
    Ok(copied)
}

// Cleanup belongs to the operation that exclusively created the file.
// Closing before unlink also avoids NFS silly-renames. If a mount cannot
// identify the entry, retain the partial copy rather than delete a stranger.
pub fn discard_created_file(file: File, at: &Location) {
    let disk = Disk::local();
    discard_on(disk, disk.adopt(file), at);
}

fn discard_on(disk: &Disk, file: DiskFile, at: &Location) {
    let made = identity_of(file);
    if made.is_some() && disk.identity_blocking(at).ok() == made {
        let _ = disk.remove_file_blocking(at);
    }
}

// The same of the entry `name` of `folder`.
pub(crate) fn discard_in(folder: &DiskFolder, file: DiskFile, name: &Path) {
    let made = identity_of(file);
    if made.is_some() && folder.entry(name).ok().and_then(|found| found.id) == made {
        let _ = folder.remove_file(name);
    }
}

// Which file it is, closed here; none where the mount does not say.
fn identity_of(file: DiskFile) -> Option<FileId> {
    file.identity().ok().filter(|id| id.file != 0)
}

#[allow(dead_code)]
pub(crate) fn advise_path_sequential(at: &Location) {
    let Ok(file) = Disk::local().open_blocking(at, OpenMode::Read) else {
        return;
    };
    let len = file.len().unwrap_or(0);
    advise_open_file_sequential(&file, at, 0, len);
}

#[allow(dead_code)]
pub(crate) fn drop_path_cache(at: &Location) {
    let Ok(file) = Disk::local().open_blocking(at, OpenMode::Read) else {
        return;
    };
    let len = file.len().unwrap_or(0);
    drop_open_file_cache(&file, at, 0, len);
}

pub(crate) fn advise_open_file_sequential(file: &DiskFile, at: &Location, offset: u64, len: u64) {
    if len < LARGE_FILE_CACHE_ADVICE_MIN_BYTES {
        return;
    }
    log_cache_advice(
        "sequential",
        at,
        file.hint(CacheHint::Sequential, offset, len),
    );
}

pub(crate) fn drop_open_file_cache(file: &DiskFile, at: &Location, offset: u64, len: u64) {
    if len < LARGE_FILE_CACHE_ADVICE_MIN_BYTES {
        return;
    }
    log_cache_advice("dontneed", at, file.hint(CacheHint::DontNeed, offset, len));
}

fn log_cache_advice(
    operation: &'static str,
    at: &Location,
    result: crate::store::Result<HintAnswer>,
) {
    match result {
        Ok(HintAnswer::Taken | HintAnswer::NotOffered) => {
            tracing::trace!(operation, path = %at, "file cache advice applied")
        }
        Err(error) => {
            tracing::debug!(operation, path = %at, error = %error, "file cache advice failed")
        }
    }
}

// Tell the system `file` is read front to back, so it reads further ahead.
// Whether it took the advice: a platform with none, or a refusal, gives
// false and changes nothing.
pub fn advise_sequential(file: &File) -> bool {
    taken(file, CacheHint::Sequential, 0, 0)
}

// Ask the system to start reading `len` bytes of `file` from `offset` into
// the page cache, without waiting for them. Whether it took the advice: a
// platform with none, or a refusal, gives false and changes nothing.
pub fn advise_will_need(file: &File, offset: u64, len: u64) -> bool {
    taken(file, CacheHint::WillNeed, offset, len)
}

fn taken(file: &File, hint: CacheHint, offset: u64, len: u64) -> bool {
    matches!(file.hint(hint, offset, len), Ok(HintAnswer::Taken))
}

#[cfg(test)]
mod tests;
