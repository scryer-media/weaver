// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod deliveries;
pub mod directives;
pub mod listing;
#[cfg(test)]
mod listing_tests;
pub mod manifest;
#[cfg(test)]
mod manifest_tests;
pub mod model;
#[cfg(test)]
mod model_tests;
pub mod offer;

pub mod admission_persistence;
pub mod callbacks;
pub mod confinement;
pub mod database;
pub mod effects;
mod event_queue;
pub mod events;
pub mod executor;
pub mod facts;
#[cfg(test)]
mod facts_tests;
pub mod feed;
#[cfg(any(test, feature = "test-support"))]
pub mod handler_fixture;
pub mod handlers;
pub mod instance_model;
pub mod instances;
pub mod job_repository;
pub mod output;
pub mod preset;
pub mod rule;
pub mod run_metrics;
pub mod runner;
#[cfg(any(test, all(unix, feature = "test-support")))]
#[doc(hidden)]
pub mod runner_fixtures;
#[cfg(test)]
mod runner_tests;
pub mod scan;
pub mod scheduler;
pub mod secrets;
pub mod secrets_persistence;
pub mod settings;
pub mod test_run;

// The path with every link on its way resolved: what is there must exist.
fn canonical(path: &std::path::Path) -> weaver_server_disk::store::Result<std::path::PathBuf> {
    use weaver_server_disk::store::{Disk, Location};

    Ok(Disk::local()
        .canonicalize_blocking(&Location::local(path))?
        .into_local()?)
}
