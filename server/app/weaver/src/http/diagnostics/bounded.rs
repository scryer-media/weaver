// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Bounded waits for the package's reads of the database.
//
// The package is asked for while something is wrong, and a stalled database
// is one of those things: a read that waits on it would hold the whole
// package. So every such read waits until a deadline and no longer. One that
// does not answer by then is recorded as `timed_out`, one that answers with
// an error as `read_failed`, and the package is written without it. A
// blocking read that is given up on holds only its own handle to the
// database; it is left to finish on its own, and what it returns is dropped.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use tokio::time::Instant;
use weaver_server_core::StateError;
use weaver_server_core::closed_words::{closed_words, deserialize_as_word, serialize_as_word};

use super::graphql::FieldFault;

// How long a component waits for the database. A healthy database answers
// these reads in milliseconds; one that has not answered in this long is
// stalled, and the component says so instead of holding the package.
pub(super) const DATABASE_WAIT: Duration = Duration::from_secs(3);

closed_words! {
    // Why a component, or a value inside one, is missing.
    ComponentReason {
        // The read did not answer by its deadline.
        TimedOut => "timed_out",
        // The read answered with an error.
        ReadFailed => "read_failed",
        // A file's size could not be read.
        Unreadable => "unreadable",
        // The pipeline is no longer running.
        PipelineStopped => "pipeline_stopped",
    }
}

serialize_as_word!(ComponentReason);
deserialize_as_word!(ComponentReason);

// What a read of the package's sources stopped on.
#[derive(Debug)]
pub(super) enum ReadFault {
    Store(Arc<StateError>),
    Task(tokio::task::JoinError),
    Field(FieldFault),
}

impl std::fmt::Display for ReadFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Store(error) => write!(f, "{error}"),
            Self::Task(error) => write!(f, "{error}"),
            Self::Field(fault) => write!(f, "{fault}"),
        }
    }
}

impl From<FieldFault> for ReadFault {
    fn from(fault: FieldFault) -> Self {
        Self::Field(fault)
    }
}

// Why a bounded read produced nothing.
#[derive(Debug)]
pub(super) enum ReadRefused {
    TimedOut,
    Failed(ReadFault),
}

impl std::fmt::Display for ReadRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TimedOut => f.write_str("the database did not answer within the package's wait"),
            Self::Failed(fault) => write!(f, "{fault}"),
        }
    }
}

// Waits for `read` until `deadline`.
pub(super) async fn within<T, E: Into<ReadFault>>(
    deadline: Instant,
    read: impl Future<Output = Result<T, E>>,
) -> Result<T, ReadRefused> {
    match tokio::time::timeout_at(deadline, read).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(fault)) => Err(ReadRefused::Failed(fault.into())),
        Err(_) => Err(ReadRefused::TimedOut),
    }
}

// A blocking database read, run off the async runtime. Dropping the returned
// future detaches the read rather than stopping it.
pub(super) async fn blocking<T: Send + 'static>(
    read: impl FnOnce() -> Result<T, Arc<StateError>> + Send + 'static,
) -> Result<T, ReadFault> {
    tokio::task::spawn_blocking(read)
        .await
        .map_err(ReadFault::Task)?
        .map_err(ReadFault::Store)
}

// Runs `futures` concurrently and returns their outputs in order, so reads
// that each wait until one deadline add that wait once, not once each.
pub(super) async fn join_all<F: Future>(futures: Vec<F>) -> Vec<F::Output> {
    let mut futures: Vec<Pin<Box<F>>> = futures.into_iter().map(Box::pin).collect();
    let mut outputs: Vec<Option<F::Output>> = futures.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut pending = false;
        for (future, output) in futures.iter_mut().zip(outputs.iter_mut()) {
            if output.is_none() {
                match future.as_mut().poll(cx) {
                    Poll::Ready(value) => *output = Some(value),
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    outputs
        .into_iter()
        .map(|output| output.expect("every future finished"))
        .collect()
}
