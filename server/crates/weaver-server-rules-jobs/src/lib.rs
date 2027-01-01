// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The torrents, the queue's own jobs and the upload jobs as the rules service
// reads them, and what its rules decide, done the way an operator's click
// does it.

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]
#![deny(clippy::await_holding_lock)]

mod actions;
mod clock;
mod facts;
mod places;
mod queue;
mod scripts;
mod server;
mod tags;
mod torrents;
mod uploads;

#[cfg(test)]
mod tests;

pub use actions::{Actions, RuleScripts, RuleSearches, ScriptRun};
pub use clock::SystemClock;
pub use queue::QueueSource;
pub use scripts::Scripts;
pub use server::{Rules, RulesServer};
pub use torrents::TorrentSource;
pub use uploads::{UploadSource, Uploads};

use weaver_server_jobs::jobs::JobId;
use weaver_server_rules_store::JobId as RuleJobId;

// One id under the two crates' own types.
fn queue_id(job: RuleJobId) -> JobId {
    JobId(job.0)
}

fn rule_id(job: JobId) -> RuleJobId {
    RuleJobId(job.0)
}

fn queue_ids(jobs: &[RuleJobId]) -> Vec<JobId> {
    jobs.iter().copied().map(queue_id).collect()
}
