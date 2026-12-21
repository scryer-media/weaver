// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Test builds only: which ranges of which files the pipeline workers read,
// and a guard that fails a posting worker that opens or reads a file.

use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

thread_local! {
    static POSTING_WORKER: Cell<bool> = const { Cell::new(false) };
}

static READS: Mutex<Vec<(PathBuf, u64)>> = Mutex::new(Vec::new());

// The calling thread is a posting worker from here on.
pub(super) fn posting_worker() {
    POSTING_WORKER.with(|flag| flag.set(true));
}

// The calling thread opens `path`.
pub(crate) fn opened(path: &Path) {
    assert!(
        !POSTING_WORKER.with(Cell::get),
        "a posting worker opened {}",
        path.display()
    );
}

// The calling thread reads `path` at `offset`.
pub(crate) fn read(path: &Path, offset: u64) {
    opened(path);
    READS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((path.to_path_buf(), offset));
}

// The offsets read of `path`, in order.
pub(crate) fn reads_of(path: &Path) -> Vec<u64> {
    READS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|(read, _)| read == path)
        .map(|(_, offset)| *offset)
        .collect()
}
