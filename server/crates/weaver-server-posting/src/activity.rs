// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Whether the server has uploads, and the upload jobs there are, as counts the posting service keeps as its
// jobs are added, started, held and removed, and whether a torrent job is
// left and whether one runs, which the torrent creation service keeps. A
// presence read is four atomic loads, never a walk of the jobs or a table
// read.

use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use weaver_server_composition::settings::UPLOADS_AVAILABLE;

pub use weaver_server_posting_store::UPLOADS_UNAVAILABLE;

/// The most changed jobs kept to answer [`UploadActivity::changed_since`]:
/// 16 bytes each, 64 KiB at the most. None are kept until a job changes; a
/// reader further behind than they reach reads every job.
pub const MAX_CHANGES_KEPT: usize = 4096;

/// Which upload jobs a change is of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadChange {
    Job(u64),
    Jobs(Vec<u64>),
    /// Jobs the change could not name.
    All,
}

/// The jobs that changed since a revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadChanges {
    /// These alone, each of which may be gone.
    Jobs(BTreeSet<u64>),
    /// Any of them.
    All,
}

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
    // Moved under the lock of `changes`, once they hold what moved it.
    revision: AtomicU64,
    changes: Mutex<ChangeLog>,
    // Held across a read of whether torrent jobs are left and the store of
    // its answer, so an older answer never lands after a newer one.
    torrent_read: Mutex<()>,
}

// The last jobs that changed, `MAX_CHANGES_KEPT` at the most.
#[derive(Debug, Default)]
struct ChangeLog {
    // Every change after this revision is in `jobs`.
    from: u64,
    // Each with the revision its change made, oldest first.
    jobs: VecDeque<(u64, u64)>,
}

impl ChangeLog {
    fn note(&mut self, revision: u64, change: UploadChange) {
        match change {
            UploadChange::Job(id) => self.keep(revision, id),
            UploadChange::Jobs(ids) if ids.len() <= MAX_CHANGES_KEPT => {
                for id in ids {
                    self.keep(revision, id);
                }
            }
            UploadChange::Jobs(_) | UploadChange::All => {
                *self = Self {
                    from: revision,
                    jobs: VecDeque::new(),
                };
            }
        }
    }

    fn keep(&mut self, revision: u64, id: u64) {
        while self.jobs.len() >= MAX_CHANGES_KEPT
            && let Some((dropped, _)) = self.jobs.pop_front()
        {
            self.from = dropped;
        }
        self.jobs.push_back((revision, id));
    }

    fn since(&self, revision: u64) -> UploadChanges {
        if revision < self.from {
            return UploadChanges::All;
        }
        let after = self.jobs.partition_point(|(at, _)| *at <= revision);
        UploadChanges::Jobs(self.jobs.range(after..).map(|(_, id)| *id).collect())
    }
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

    fn changes(&self) -> MutexGuard<'_, ChangeLog> {
        self.inner
            .changes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Upload jobs of either kind were made, changed state or went. Called
    /// once what changed is written; a run's progress is not a change.
    pub fn job_changed(&self, change: UploadChange) {
        let mut changes = self.changes();
        let revision = self.inner.revision.load(Ordering::Relaxed).wrapping_add(1);
        changes.note(revision, change);
        self.inner.revision.store(revision, Ordering::Release);
    }

    /// The jobs that changed after `revision`, one `revision` gave.
    pub fn changed_since(&self, revision: u64) -> UploadChanges {
        self.changes().since(revision)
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

    fn jobs(ids: impl IntoIterator<Item = u64>) -> UploadChanges {
        UploadChanges::Jobs(ids.into_iter().collect())
    }

    #[test]
    fn the_jobs_changed_since_a_revision_are_named_once() {
        let activity = UploadActivity::default();
        assert_eq!(activity.changed_since(0), jobs([]));
        activity.job_changed(UploadChange::Job(7));
        activity.job_changed(UploadChange::Jobs(vec![9, 8]));
        let seen = activity.revision();
        assert_eq!(seen, 2);
        activity.job_changed(UploadChange::Job(9));
        activity.job_changed(UploadChange::Job(9));
        // One that names none moves the revision too.
        activity.job_changed(UploadChange::Jobs(Vec::new()));
        assert_eq!(activity.revision(), 5);
        assert_eq!(activity.changed_since(0), jobs([7, 8, 9]));
        assert_eq!(activity.changed_since(1), jobs([8, 9]));
        assert_eq!(activity.changed_since(seen), jobs([9]));
        assert_eq!(activity.changed_since(5), jobs([]));
    }

    #[test]
    fn a_change_of_all_is_told_to_who_has_not_seen_it() {
        let activity = UploadActivity::default();
        activity.job_changed(UploadChange::Job(1));
        activity.job_changed(UploadChange::All);
        activity.job_changed(UploadChange::Job(2));
        assert_eq!(activity.changed_since(0), UploadChanges::All);
        assert_eq!(activity.changed_since(1), UploadChanges::All);
        assert_eq!(activity.changed_since(2), jobs([2]));
    }

    #[test]
    fn who_is_further_behind_than_the_changes_kept_is_told_all() {
        let activity = UploadActivity::default();
        let kept = MAX_CHANGES_KEPT as u64;
        for id in 1..=kept {
            activity.job_changed(UploadChange::Job(id));
        }
        assert_eq!(activity.changed_since(0), jobs(1..=kept));
        activity.job_changed(UploadChange::Job(kept + 1));
        assert_eq!(activity.changed_since(0), UploadChanges::All);
        assert_eq!(activity.changed_since(1), jobs(2..=kept + 1));
        // Two at once push out two.
        activity.job_changed(UploadChange::Jobs(vec![1, 2]));
        assert_eq!(activity.changed_since(2), UploadChanges::All);
        assert_eq!(activity.changed_since(3), jobs((1..=2).chain(4..=kept + 1)));
        assert_eq!(activity.changes().jobs.len(), MAX_CHANGES_KEPT);

        // More in one change than are kept.
        let seen = activity.revision();
        activity.job_changed(UploadChange::Jobs((0..=kept).collect()));
        assert_eq!(activity.changed_since(seen), UploadChanges::All);
        assert_eq!(activity.changed_since(seen + 1), jobs([]));
    }
}
