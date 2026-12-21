// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Whether the server has uploads, and the upload jobs there are, as counts the posting service keeps as its
// jobs are added, started, held and removed, and whether a torrent job is
// left and whether one runs, which the torrent creation service keeps. A
// presence read is four atomic loads, never a walk of the jobs or a table
// read.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use weaver_server_composition::settings::UPLOADS_AVAILABLE;

// The code every upload refused by a server that has none carries.
pub const UPLOADS_UNAVAILABLE: &str = "UPLOADS_UNAVAILABLE";

/// Counts of the upload jobs, shared between the services that move them
/// and the readers of upload presence.
#[derive(Debug, Clone)]
pub struct UploadActivity {
    available: bool,
    inner: Arc<Counts>,
}

/// None counted, with uploads as this build has them.
impl Default for UploadActivity {
    fn default() -> Self {
        Self::new(UPLOADS_AVAILABLE)
    }
}

#[derive(Debug, Default)]
struct Counts {
    jobs: AtomicUsize,
    running: AtomicUsize,
    torrent_jobs: AtomicBool,
    torrent_running: AtomicBool,
    revision: AtomicU64,
    // Held across a read of whether torrent jobs are left and the store of
    // its answer, so an older answer never lands after a newer one.
    torrent_read: Mutex<()>,
}

/// Whether there are usenet upload jobs, whether one runs, whether there
/// are torrent jobs, and whether one runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UploadCounts {
    pub jobs: bool,
    pub running: bool,
    pub torrent_jobs: bool,
    pub torrent_running: bool,
}

impl UploadActivity {
    pub fn new(available: bool) -> Self {
        Self {
            available,
            inner: Arc::default(),
        }
    }

    /// Whether this server has uploads. Without them no job is made, resumed
    /// or run; one that came with a restored backup is still read, cancelled
    /// and removed.
    pub fn available(&self) -> bool {
        self.available
    }

    /// The posting service set the counts of usenet jobs it holds.
    pub fn set(&self, jobs: usize, running: usize) {
        self.inner.jobs.store(jobs, Ordering::Relaxed);
        self.inner.running.store(running, Ordering::Relaxed);
    }

    /// Read whether any torrent job is left with `read`, and keep its
    /// answer. Reads are taken one at a time.
    pub fn refresh_torrent_jobs<E>(&self, read: impl FnOnce() -> Result<bool, E>) -> Result<(), E> {
        let _read = self
            .inner
            .torrent_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let any = read()?;
        self.inner.torrent_jobs.store(any, Ordering::Relaxed);
        Ok(())
    }

    /// The torrent creation service started or ended a run.
    pub fn set_torrent_running(&self, running: bool) {
        self.inner.torrent_running.store(running, Ordering::Relaxed);
    }

    /// An upload job of either kind was made, changed state or went. Called
    /// once what changed is written; a run's progress is not a change.
    pub fn job_changed(&self) {
        self.inner.revision.fetch_add(1, Ordering::Release);
    }

    /// Moves with each `job_changed`.
    pub fn revision(&self) -> u64 {
        self.inner.revision.load(Ordering::Acquire)
    }

    pub fn presence(&self) -> UploadCounts {
        UploadCounts {
            jobs: self.inner.jobs.load(Ordering::Relaxed) > 0,
            running: self.inner.running.load(Ordering::Relaxed) > 0,
            torrent_jobs: self.inner.torrent_jobs.load(Ordering::Relaxed),
            torrent_running: self.inner.torrent_running.load(Ordering::Relaxed),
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
                running: false,
                torrent_jobs: false,
                torrent_running: false,
            }
        );
        activity.set(2, 1);
        assert_eq!(
            reader.presence(),
            UploadCounts {
                jobs: true,
                running: true,
                torrent_jobs: false,
                torrent_running: false,
            }
        );
        activity.set(0, 0);
        assert_eq!(reader.presence(), UploadCounts::default());
        activity.refresh_torrent_jobs(|| Ok::<_, ()>(true)).unwrap();
        assert_eq!(
            reader.presence(),
            UploadCounts {
                jobs: false,
                running: false,
                torrent_jobs: true,
                torrent_running: false,
            }
        );
        assert_eq!(activity.refresh_torrent_jobs(|| Err(())), Err(()));
        assert!(
            reader.presence().torrent_jobs,
            "a failed read keeps the last answer"
        );
        activity.set_torrent_running(true);
        assert!(reader.presence().torrent_running);
        activity.set_torrent_running(false);
        assert!(!reader.presence().torrent_running);
    }
}
