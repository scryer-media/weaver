// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job's staging folder, and the files the job made in it. The job deletes
// what it made, by the list it kept, and nothing else: never a sweep of the
// folder, which may hold files that are not the job's.

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

pub(crate) struct Staging {
    dir: PathBuf,
    // Files the job made. Nothing reads their order.
    made: HashSet<PathBuf>,
}

impl Staging {
    // The folder `dir`, made if it is not there.
    pub(crate) fn open(dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            made: HashSet::new(),
        })
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    // Count `path` as the job's own, to be deleted when the job settles.
    pub(crate) fn made(&mut self, path: PathBuf) {
        self.made.insert(path);
    }

    // Leave every file the job made where it is, for a resumed run.
    pub(crate) fn keep(&mut self) {
        self.made.clear();
    }

    // Delete every file the job made. A file already gone is not an error;
    // the first other failure is returned after every file has been tried.
    pub(crate) fn delete_made(&mut self) -> std::io::Result<()> {
        remove_all(self.made.drain())
    }

    // Delete those of `paths` the job made, and keep the rest of its list,
    // as `delete_made` does for every file.
    pub(crate) fn delete_some(&mut self, paths: &[PathBuf]) -> std::io::Result<()> {
        let made: Vec<PathBuf> = paths
            .iter()
            .filter(|path| self.made.remove(*path))
            .cloned()
            .collect();
        remove_all(made.into_iter())
    }
}

fn remove_all(paths: impl Iterator<Item = PathBuf>) -> std::io::Result<()> {
    let mut first = None;
    for path in paths {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                first.get_or_insert(error);
            }
        }
    }
    first.map_or(Ok(()), Err)
}

// A job that ends any other way than through `delete_made` (an error, a
// cancel, a panic) still deletes what it made.
impl Drop for Staging {
    fn drop(&mut self) {
        let _ = self.delete_made();
    }
}
