// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The upload jobs there are, as two counts the posting service keeps as its
// jobs are added, started, held and removed. A presence read is two atomic
// loads, never a walk of the jobs or a table read.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Counts of the upload jobs, shared between the posting service, which
/// moves them, and the readers of upload presence.
#[derive(Debug, Clone, Default)]
pub struct UploadActivity {
    inner: Arc<Counts>,
}

#[derive(Debug, Default)]
struct Counts {
    jobs: AtomicUsize,
    running: AtomicUsize,
}

/// Whether there are upload jobs, and whether one runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadCounts {
    pub jobs: bool,
    pub running: bool,
}

impl UploadActivity {
    /// The posting service set the counts it holds.
    pub fn set(&self, jobs: usize, running: usize) {
        self.inner.jobs.store(jobs, Ordering::Relaxed);
        self.inner.running.store(running, Ordering::Relaxed);
    }

    pub fn presence(&self) -> UploadCounts {
        UploadCounts {
            jobs: self.inner.jobs.load(Ordering::Relaxed) > 0,
            running: self.inner.running.load(Ordering::Relaxed) > 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn presence_follows_the_counts_on_every_clone() {
        let activity = UploadActivity::default();
        let reader = activity.clone();
        assert_eq!(reader.presence(), UploadCounts::default());
        activity.set(2, 0);
        assert_eq!(
            reader.presence(),
            UploadCounts {
                jobs: true,
                running: false
            }
        );
        activity.set(2, 1);
        assert_eq!(
            reader.presence(),
            UploadCounts {
                jobs: true,
                running: true
            }
        );
        activity.set(0, 0);
        assert_eq!(reader.presence(), UploadCounts::default());
    }
}
