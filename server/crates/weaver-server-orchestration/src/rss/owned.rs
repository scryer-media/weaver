// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A task of its own for one piece of work, so that a panic in it costs that
// work alone. It ends with whoever waits for it.

use tokio::task::{JoinError, JoinHandle};

struct Owned<T>(JoinHandle<T>);

impl<T> Drop for Owned<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Does `work` in a task of its own, which is aborted when this is dropped
/// before it ends.
pub(super) async fn owned<T: Send + 'static>(
    work: impl Future<Output = T> + Send + 'static,
) -> Result<T, JoinError> {
    let mut task = Owned(tokio::spawn(work));
    (&mut task.0).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::Notify;

    struct Ends(Arc<Notify>);

    impl Drop for Ends {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }

    // The end of the work is waited for: were it left running, it would
    // never come.
    #[tokio::test]
    async fn work_ends_with_whoever_waits_for_it() {
        let (began, ended) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let waits = tokio::spawn({
            let (began, ends) = (Arc::clone(&began), Ends(Arc::clone(&ended)));
            owned(async move {
                let _ends = ends;
                began.notify_one();
                std::future::pending::<()>().await;
            })
        });
        began.notified().await;
        waits.abort();
        ended.notified().await;
    }

    #[tokio::test]
    async fn a_panic_is_told_of_to_whoever_waits() {
        let ended = owned(async { panic!("of its own") }).await;
        assert!(ended.unwrap_err().is_panic());
        assert_eq!(owned(async { 1 }).await.unwrap(), 1);
    }
}
