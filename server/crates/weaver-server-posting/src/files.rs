// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files a posting job owns: its staging folder, and the NZB it wrote
// under the data folder. Every call here blocks
// on the filesystem; callers on the async runtime make it from a blocking
// task.

use std::io::Write;
use std::path::{Path, PathBuf};

use weaver_posting::PAR3_WORK_DIR;
use weaver_server_disk::store::{Cause, Disk, DiskCursor, EntryKind, Location, OpenMode};

// A job's staging folder under `intermediate`.
pub fn staging_dir(intermediate: &Path, id: u64) -> PathBuf {
    intermediate.join("posting").join(id.to_string())
}

// Where a job's NZB is kept.
pub fn nzb_path(data_dir: &Path, id: u64) -> PathBuf {
    data_dir
        .join("posting")
        .join("nzb")
        .join(format!("{id}.nzb"))
}

// Where a failed job's NZB, of only the articles that were accepted, is
// kept: beside the NZBs of posted jobs, under its own suffix.
pub fn failed_nzb_path(data_dir: &Path, id: u64) -> PathBuf {
    data_dir
        .join("posting")
        .join("nzb")
        .join(format!("{id}{FAILED_NZB_SUFFIX}"))
}

// The suffix a failed job's NZB is kept and served under.
pub const FAILED_NZB_SUFFIX: &str = ".failed.nzb";

// Write job `id`'s NZB under a temporary name, then move it into place: its
// path, length and BLAKE3 hash.
pub fn write_nzb(data_dir: &Path, id: u64, nzb: &[u8]) -> std::io::Result<(String, u64, [u8; 32])> {
    write_atomic(data_dir, &nzb_path(data_dir, id), nzb)
}

// `write_nzb` for a failed job's NZB, at `failed_nzb_path`.
pub fn write_failed_nzb(
    data_dir: &Path,
    id: u64,
    nzb: &[u8],
) -> std::io::Result<(String, u64, [u8; 32])> {
    write_atomic(data_dir, &failed_nzb_path(data_dir, id), nzb)
}

pub fn write_atomic(
    data_dir: &Path,
    path: &Path,
    nzb: &[u8],
) -> std::io::Result<(String, u64, [u8; 32])> {
    write_atomic_by(data_dir, path, nzb, |file, nzb| file.write_all(nzb))
}

// `write_atomic`, with `write` putting the bytes in the temporary file.
pub(crate) fn write_atomic_by(
    data_dir: &Path,
    path: &Path,
    nzb: &[u8],
    write: impl FnOnce(&mut DiskCursor, &[u8]) -> std::io::Result<()>,
) -> std::io::Result<(String, u64, [u8; 32])> {
    let parent = path.parent().unwrap_or(data_dir);
    let disk = Disk::local();
    disk.create_dir_all_blocking(&Location::local(parent))?;
    let mut temp_name = path.file_name().unwrap_or_default().to_os_string();
    temp_name.push(".part");
    let temp = Location::local(parent.join(temp_name));
    // A write cut short leaves no temporary file behind: the job records
    // no path for it, so nothing else would delete it.
    let written = || -> std::io::Result<()> {
        let mut file = disk.open_blocking(&temp, OpenMode::Replace)?.cursor(0);
        write(&mut file, nzb)?;
        file.file().sync()?.noted(&temp);
        // Closed first: an open file is not renamed on every platform.
        drop(file);
        Ok(disk.rename_blocking(&temp, &Location::local(path))?)
    };
    if let Err(error) = written() {
        let _ = disk.remove_file_blocking(&temp);
        return Err(error);
    }
    Ok((
        path.to_string_lossy().into_owned(),
        nzb.len() as u64,
        *blake3::hash(nzb).as_bytes(),
    ))
}

// Delete a file the job wrote; one already gone is not an error.
pub fn delete_file(path: &Path) {
    match Disk::local().remove_file_blocking(&Location::local(path)) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::NotFound => {}
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "could not delete a posting file");
        }
    }
}

// Delete the files named in a job's staging folder and what recovery
// creation left in it (its PAR3 work folder and PAR2 stage files), then the
// staging folder when nothing else is in it. Only names the job's state
// lists, the work folder by its exact name and par2-rs's stage names are
// deleted.
pub fn delete_staged(staging: &Path, names: &[String]) {
    for name in names {
        delete_file(&staging.join(name));
    }
    remove_recovery_residue(staging);
    remove_if_empty(staging);
}

// Remove a job's PAR3 work folder whole. It holds only what PAR3 creation
// wrote for the job; one not there is fine.
pub fn remove_par3_work(staging: &Path) {
    let work = staging.join(PAR3_WORK_DIR);
    match Disk::local().remove_dir_all_blocking(&Location::local(&work)) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::NotFound => {}
        Err(error) => {
            tracing::warn!(path = %work.display(), %error, "could not delete a PAR3 work folder");
        }
    }
}

// Whether `name` is an in-progress output par2-rs stages beside a PAR2
// target: `.par2-create-{process}-{stamp}-{index}-{attempt}.tmp`, four runs
// of digits. Its backup and quarantine folders carry a word after
// `.par2-create-` and are not matched.
pub fn is_par2_stage_name(name: &str) -> bool {
    let Some(middle) = name
        .strip_prefix(".par2-create-")
        .and_then(|rest| rest.strip_suffix(".tmp"))
    else {
        return false;
    };
    let mut parts = 0;
    for part in middle.split('-') {
        if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return false;
        }
        parts += 1;
    }
    parts == 4
}

// Delete from a job's own staging folder the in-progress recovery outputs
// a hard kill left behind: par2-rs's stage files and the PAR3 work folder,
// and nothing else. A folder not yet made is fine.
pub fn remove_recovery_residue(staging: &Path) {
    remove_par3_work(staging);
    let entries = match Disk::local().list_blocking(&Location::local(staging)) {
        Ok(entries) => entries,
        Err(error) if error.cause() == Cause::NotFound => return,
        Err(error) => {
            tracing::warn!(path = %staging.display(), %error, "could not read a posting staging folder");
            return;
        }
    };
    for entry in entries.flatten() {
        let is_file = entry
            .kind_blocking()
            .is_ok_and(|kind| kind == EntryKind::File);
        if is_file && entry.name().to_str().is_some_and(is_par2_stage_name) {
            delete_file(&staging.join(entry.name()));
        }
    }
}

// Before a job's first start: delete what an earlier job of the same id
// left in its staging folder, and its NZBs. None existing is fine. Links in
// the folder are removed, never followed.
pub fn clear_leftovers(staging: &Path, nzbs: &[PathBuf]) {
    match Disk::local().remove_dir_all_blocking(&Location::local(staging)) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::NotFound => {}
        Err(error) => {
            tracing::warn!(path = %staging.display(), %error, "could not clear a posting staging folder left before");
        }
    }
    for nzb in nzbs {
        delete_file(nzb);
    }
}

// Remove a job's staging folder when it is empty.
pub fn remove_if_empty(staging: &Path) {
    match Disk::local().remove_dir_blocking(&Location::local(staging)) {
        Ok(()) => {}
        Err(error) if error.cause() == Cause::NotFound => {}
        Err(error) => {
            tracing::debug!(path = %staging.display(), %error, "posting staging folder kept");
        }
    }
}
