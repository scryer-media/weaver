// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The work on torrents' files a service has under way: moves, renames,
// removals, placings, copies out of the side store, and what a torrent's
// completion does on disk. A stop refuses more of it and waits for what has
// begun, however long that takes, as libtorrent's stop goes behind the move
// on the same storage and qBittorrent waits at exit for the move in progress.

use super::ActionError;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinHandle;

#[derive(Default)]
pub struct FileWork(Arc<watch::Sender<Out>>);

#[derive(Default)]
struct Out {
    // The work begun and not over.
    begun: usize,
    // The service stops: no more begins.
    closed: bool,
}

// Work under way: over once every clone is dropped.
#[must_use]
pub(super) struct Working(Arc<watch::Sender<Out>>);

impl FileWork {
    // Work about to begin, refused once the service stops.
    pub(super) fn begin(&self) -> Result<Working, ActionError> {
        let mut begun = false;
        self.0.send_modify(|out| {
            begun = !out.closed;
            out.begun += usize::from(begun);
        });
        begun
            .then(|| Working(Arc::clone(&self.0)))
            .ok_or_else(|| ActionError::Stopping)
    }

    // Begin no more: what is out goes on.
    pub(super) fn close(&self) {
        self.0.send_modify(|out| out.closed = true);
    }

    // Once no more work begins.
    pub(super) async fn closed(&self) {
        let _ = self.0.subscribe().wait_for(|out| out.closed).await;
    }

    // Once none is out.
    pub(super) async fn over(&self) {
        let _ = self.0.subscribe().wait_for(|out| out.begun == 0).await;
    }
}

impl Working {
    // `part` of this work, on a task of its own, to its end whatever becomes
    // of the caller.
    pub(super) fn run<T: Send + 'static>(
        self,
        part: impl Future<Output = T> + Send + 'static,
    ) -> JoinHandle<T> {
        tokio::spawn(async move {
            let _work = self;
            part.await
        })
    }
}

// A part of work under way, which may begin after the service stops: the
// whole of it is waited for.
impl Clone for Working {
    fn clone(&self) -> Self {
        self.0.send_modify(|out| out.begun += 1);
        Self(Arc::clone(&self.0))
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.0.send_modify(|out| out.begun -= 1);
    }
}
