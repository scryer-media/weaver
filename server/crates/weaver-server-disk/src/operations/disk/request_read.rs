// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A read of storage made to answer a request: a job's files listed, a folder
// browsed, a file opened to be sent.
//
// A dead mount answers nothing, and a read of it holds its thread until the
// mount comes back. A request waits [`REQUEST_READ_TIMEOUT`] at most. Once a
// read under a root is past that and still out, requests under the root are
// refused at once, but for one at a time that goes out to find whether the
// root answers again, so a dead root holds a few threads however often it is
// asked after. As soon as any read under it answers, however late, reads go
// out again.
//
// Only requests read through here: a download, a torrent and post-processing
// wait on their disk as they always did.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use tokio::time::Instant;
use weaver_server_base::runtime::panic_trap;

use super::StorageCapacity;
use crate::store::Location;

// How long a request waits for its read. Far past what a listing of a large
// folder on a slow disk takes, and short of what a caller waits for.
pub const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(30);

// How long a request's read is waited for: [`REQUEST_READ_TIMEOUT`], and a
// day in code built for tests, as `on_demand_wait` has it.
pub(super) fn request_read_wait() -> Duration {
    if cfg!(any(test, feature = "test-support")) {
        Duration::from_secs(24 * 60 * 60)
    } else {
        REQUEST_READ_TIMEOUT
    }
}

// Why a request's read has no answer. It says nothing of what is there: not
// that a file is missing, nor that a folder is empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Unanswered {
    #[error("the storage did not answer in time")]
    TimedOut,
    // Not asked: an earlier read under the same root has not answered yet.
    #[error("the storage has not answered an earlier read yet")]
    Held,
    #[error("the read was given up as Weaver stopped")]
    Stopping,
}

impl Unanswered {
    // The code a client decides on.
    pub fn code(self) -> &'static str {
        match self {
            Self::TimedOut | Self::Held => "STORAGE_NOT_ANSWERING",
            Self::Stopping => "INTERNAL",
        }
    }
}

// The reads out under one root.
#[derive(Debug, Default)]
struct Out {
    // Each read out, and when its request stops waiting. One forgotten when
    // another answered is not here, though it may still be out.
    reads: HashMap<u64, Instant>,
    // The read sent to find whether the root answers again.
    trial: Option<u64>,
}

#[derive(Debug, Default)]
struct Roots {
    asks: u64,
    out: HashMap<Location, Out>,
}

// The reads of requests now out, by the root each is under. A root with none
// out has no entry.
#[derive(Debug, Default, Clone)]
pub(super) struct RequestReads(Arc<Mutex<Roots>>);

impl RequestReads {
    fn lock(&self) -> MutexGuard<'_, Roots> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // A read under `root` that is waited for until `deadline`, let out.
    fn begin(&self, root: Location, deadline: Instant) -> Result<ReadOut, Unanswered> {
        let now = Instant::now();
        let mut roots = self.lock();
        roots.asks += 1;
        let id = roots.asks;
        let out = roots.out.entry(root.clone()).or_default();
        if out.reads.values().any(|waited_until| *waited_until <= now) {
            if out.trial.is_some() {
                return Err(Unanswered::Held);
            }
            out.trial = Some(id);
        }
        out.reads.insert(id, deadline);
        drop(roots);
        Ok(ReadOut {
            reads: self.clone(),
            root,
            id,
        })
    }

    // The read `id` under `root` answered: the root does. Those past their
    // time are forgotten, so the next request goes out.
    fn answered(&self, root: &Location, id: u64) {
        let now = Instant::now();
        let mut roots = self.lock();
        let Some(out) = roots.out.get_mut(root) else {
            return;
        };
        out.trial = None;
        out.reads
            .retain(|read, waited_until| *read != id && *waited_until > now);
        if out.reads.is_empty() {
            roots.out.remove(root);
        }
    }

    async fn read<R: Send + 'static>(
        &self,
        root: Location,
        wait: Duration,
        read: impl FnOnce() -> R + Send + 'static,
    ) -> Result<R, Unanswered> {
        let deadline = Instant::now() + wait;
        let out = self.begin(root, deadline)?;
        let work = panic_trap::spawn_blocking(move || {
            let _out = out;
            read()
        });
        match tokio::time::timeout_at(deadline, work).await {
            Ok(Ok(read)) => Ok(read),
            Ok(Err(stopped)) => match stopped.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(_) => Err(Unanswered::Stopping),
            },
            Err(_) => Err(Unanswered::TimedOut),
        }
    }
}

// A read on its thread, which has answered once this drops.
struct ReadOut {
    reads: RequestReads,
    root: Location,
    id: u64,
}

impl Drop for ReadOut {
    fn drop(&mut self) {
        self.reads.answered(&self.root, self.id);
    }
}

impl StorageCapacity {
    // `read` of `at`, made off the runtime to answer a request, which waits
    // for it a bounded time. Without an owner (no pipeline) only the wait is
    // bounded.
    pub async fn request_read<R: Send + 'static>(
        storage: Option<&Self>,
        at: Location,
        read: impl FnOnce() -> R + Send + 'static,
    ) -> Result<R, Unanswered> {
        match storage {
            Some(storage) => {
                let root = storage.answers_with(at);
                let wait = storage.request_read_timeout();
                storage.request_reads.read(root, wait, read).await
            }
            None => {
                RequestReads::default()
                    .read(at, request_read_wait(), read)
                    .await
            }
        }
    }

    // What stops answering together with `at`, by name alone, as no disk may
    // be asked: its share, else the configured root nearest above it, else
    // the place itself.
    fn answers_with(&self, mut at: Location) -> Location {
        if at.share_key().is_some() {
            while at.pop() {}
            return at;
        }
        let nearest = self
            .slots
            .iter()
            .filter_map(|slot| {
                let root = &slot.lock().path;
                at.lies_in(root).then(|| root.depth())
            })
            .max();
        // A root the place lies in is the folder of it that is as deep.
        if let Some(depth) = nearest {
            for _ in depth..at.depth() {
                at.pop();
            }
        }
        at
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use tokio::sync::oneshot;

    use super::super::{DiskSpace, StorageCapacity};
    use super::*;

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    fn storage() -> Arc<StorageCapacity> {
        Arc::new(StorageCapacity::with_probe(
            [
                Location::local("/data"),
                Location::local("/data/intermediate"),
                Location::local("/complete"),
            ],
            DAY,
            Arc::new(|_: &Location| {
                Ok(DiskSpace {
                    total_bytes: 1,
                    available_bytes: 1,
                })
            }),
        ))
    }

    async fn ask(storage: &StorageCapacity, at: &str) -> Result<(), Unanswered> {
        StorageCapacity::request_read(Some(storage), Location::local(at), || ()).await
    }

    // A read of `at` that stands until its gate is dropped, given up by its
    // request at once.
    async fn hang(storage: &StorageCapacity, at: &str) -> mpsc::Sender<()> {
        let (gate, opened) = mpsc::channel::<()>();
        storage.set_request_read_timeout(Duration::ZERO);
        let answer = StorageCapacity::request_read(Some(storage), Location::local(at), move || {
            let _ = opened.recv();
        })
        .await;
        storage.set_request_read_timeout(DAY);
        assert_eq!(answer, Err(Unanswered::TimedOut));
        gate
    }

    // A read of `at` that stands until its gate is dropped, waited for by its
    // request. Back once it is on its thread.
    async fn stand(
        storage: &Arc<StorageCapacity>,
        at: &'static str,
    ) -> (
        mpsc::Sender<()>,
        tokio::task::JoinHandle<Result<(), Unanswered>>,
    ) {
        let (gate, opened) = mpsc::channel::<()>();
        let (told, begun) = oneshot::channel();
        let storage = Arc::clone(storage);
        let asked = tokio::spawn(async move {
            StorageCapacity::request_read(Some(&storage), Location::local(at), move || {
                let _ = told.send(());
                let _ = opened.recv();
            })
            .await
        });
        begun.await.unwrap();
        (gate, asked)
    }

    #[tokio::test]
    async fn a_root_that_does_not_answer_refuses_all_requests_but_one_trial() {
        let storage = storage();
        let late = hang(&storage, "/complete/one").await;

        let (gate, trial) = stand(&storage, "/complete/two").await;
        assert_eq!(
            ask(&storage, "/complete/three").await,
            Err(Unanswered::Held)
        );
        assert_eq!(ask(&storage, "/complete").await, Err(Unanswered::Held));
        // Another root answers as before.
        assert_eq!(ask(&storage, "/data/file").await, Ok(()));

        // The trial answers, with the first read still out.
        drop(gate);
        assert_eq!(trial.await.unwrap(), Ok(()));
        let (gate, first) = stand(&storage, "/complete/one").await;
        assert_eq!(ask(&storage, "/complete/three").await, Ok(()));
        drop((gate, late));
        assert_eq!(first.await.unwrap(), Ok(()));
    }

    #[tokio::test]
    async fn a_late_answer_lets_requests_out_again() {
        let storage = storage();
        let late = hang(&storage, "/complete/one").await;
        let (gate, trial) = stand(&storage, "/complete/two").await;
        assert_eq!(
            ask(&storage, "/complete/three").await,
            Err(Unanswered::Held)
        );

        drop(late);
        while ask(&storage, "/complete/three").await == Err(Unanswered::Held) {
            tokio::task::yield_now().await;
        }
        assert_eq!(ask(&storage, "/complete/three").await, Ok(()));
        drop(gate);
        assert_eq!(trial.await.unwrap(), Ok(()));
    }

    #[tokio::test]
    async fn a_trial_that_hangs_too_lets_no_third_read_out() {
        let storage = storage();
        let first = hang(&storage, "/complete/one").await;
        let second = hang(&storage, "/complete/two").await;
        assert_eq!(
            ask(&storage, "/complete/three").await,
            Err(Unanswered::Held)
        );
        drop((first, second));
    }

    #[tokio::test]
    async fn a_place_under_no_root_stands_for_itself_and_a_root_for_all_in_it() {
        let storage = storage();
        let root = |at: &str| storage.answers_with(Location::local(at));
        assert_eq!(root("/data/a/b"), Location::local("/data"));
        assert_eq!(
            root("/data/intermediate/a"),
            Location::local("/data/intermediate")
        );
        assert_eq!(root("/tv/a"), Location::local("/tv/a"));
        let share = Location::from_text("/smb/nas/media/tv/a");
        let whole = storage.answers_with(share.clone());
        assert_eq!(whole.share_key(), share.share_key());
        assert!(share.lies_in(&whole) && !whole.clone().pop());
    }
}
