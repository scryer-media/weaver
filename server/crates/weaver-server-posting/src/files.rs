// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The files a posting job owns: its staging folder under the intermediate
// folder, and the NZB it wrote under the data folder. Every call here blocks
// on the filesystem; callers on the async runtime make it from a blocking
// task.

use std::io::Write;
use std::path::{Path, PathBuf};

// A job's staging folder.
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

// Write job `id`'s NZB under a temporary name, then move it into place: its
// path, length and BLAKE3 hash.
pub fn write_nzb(data_dir: &Path, id: u64, nzb: &[u8]) -> std::io::Result<(String, u64, [u8; 32])> {
    let path = nzb_path(data_dir, id);
    let parent = path.parent().unwrap_or(data_dir);
    std::fs::create_dir_all(parent)?;
    let temp = parent.join(format!("{id}.nzb.part"));
    {
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(nzb)?;
        file.sync_all()?;
    }
    if let Err(error) = std::fs::rename(&temp, &path) {
        let _ = std::fs::remove_file(&temp);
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
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "could not delete a posting file");
        }
    }
}

// Delete the files named in a job's staging folder, then the folder when
// nothing else is in it. Only names the job's state lists are deleted.
pub fn delete_staged(staging: &Path, names: &[String]) {
    for name in names {
        delete_file(&staging.join(name));
    }
    remove_if_empty(staging);
}

// Remove a job's staging folder when it is empty.
pub fn remove_if_empty(staging: &Path) {
    match std::fs::remove_dir(staging) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::debug!(path = %staging.display(), %error, "posting staging folder kept");
        }
    }
}
