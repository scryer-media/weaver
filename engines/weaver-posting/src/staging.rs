// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job's staging folder, and the files the job made in it. The job deletes
// what it made, by the list it kept, and nothing else: never a sweep of the
// folder, which may hold files that are not the job's.

use std::collections::HashSet;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::files::StagingFiles;

pub(crate) struct Staging<'a> {
    files: &'a dyn StagingFiles,
    // Files the job made, by name. Nothing reads their order.
    made: HashSet<PathBuf>,
}

impl<'a> Staging<'a> {
    // The folder, made if it is not there.
    pub(crate) fn open(files: &'a dyn StagingFiles) -> std::io::Result<Self> {
        files.create_dir_all(Path::new(""))?;
        Ok(Self {
            files,
            made: HashSet::new(),
        })
    }

    pub(crate) fn files(&self) -> &'a dyn StagingFiles {
        self.files
    }

    // Count `name` as the job's own, to be deleted when the job settles.
    pub(crate) fn made(&mut self, name: PathBuf) {
        self.made.insert(name);
    }

    // Leave every file the job made where it is, for a resumed run.
    pub(crate) fn keep(&mut self) {
        self.made.clear();
    }

    // Delete every file the job made. A file already gone is not an error;
    // the first other failure is returned after every file has been tried.
    pub(crate) fn delete_made(&mut self) -> std::io::Result<()> {
        remove_all(self.files, self.made.drain())
    }

    // Delete those of `names` the job made, and keep the rest of its list,
    // as `delete_made` does for every file.
    pub(crate) fn delete_some(&mut self, names: &[PathBuf]) -> std::io::Result<()> {
        let made: Vec<PathBuf> = names
            .iter()
            .filter(|name| self.made.remove(*name))
            .cloned()
            .collect();
        remove_all(self.files, made.into_iter())
    }
}

fn remove_all(
    files: &dyn StagingFiles,
    names: impl Iterator<Item = PathBuf>,
) -> std::io::Result<()> {
    let mut first = None;
    for name in names {
        match files.remove_file(&name) {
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
impl Drop for Staging<'_> {
    fn drop(&mut self) {
        let _ = self.delete_made();
    }
}
