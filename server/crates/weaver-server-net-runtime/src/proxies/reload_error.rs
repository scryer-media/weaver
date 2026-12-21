// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why loading or applying the saved network configuration failed, by kind.
//! Each kind words itself as a plain sentence for the caller that reports it.

use std::sync::Arc;

use weaver_server_db::persistence::StateError;
use weaver_server_net::proxies::weighted::AllocationError;

use super::{NetworkRefusal, RouteError};

// One reload's outcome is handed to every caller that waited on it, so the
// stored error is shared.
#[derive(Debug, Clone)]
pub enum ReloadError {
    // The saved configuration could not be read.
    Database(Arc<StateError>),
    // A saved setting the configuration cannot hold.
    Refused(NetworkRefusal),
    // A route of the saved configuration could not be built.
    Route(RouteError),
    // A weighted route could not take its legs.
    Allocation(AllocationError),
    // Another reload is running.
    InProgress,
    // The reload's worker ended before it answered.
    Interrupted,
}

impl std::fmt::Display for ReloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(error) => write!(f, "{error}"),
            Self::Refused(refusal) => write!(f, "{refusal}"),
            Self::Route(error) => write!(f, "{error}"),
            Self::Allocation(error) => write!(f, "{error}"),
            Self::InProgress => f.write_str("proxy runtime reload already in progress"),
            Self::Interrupted => f.write_str("the network reload stopped before it finished"),
        }
    }
}

impl std::error::Error for ReloadError {}

impl From<StateError> for ReloadError {
    fn from(error: StateError) -> Self {
        Self::Database(Arc::new(error))
    }
}

impl From<NetworkRefusal> for ReloadError {
    fn from(refusal: NetworkRefusal) -> Self {
        Self::Refused(refusal)
    }
}

impl From<RouteError> for ReloadError {
    fn from(error: RouteError) -> Self {
        Self::Route(error)
    }
}

impl From<AllocationError> for ReloadError {
    fn from(error: AllocationError) -> Self {
        Self::Allocation(error)
    }
}

impl From<tokio::task::JoinError> for ReloadError {
    fn from(_: tokio::task::JoinError) -> Self {
        Self::Interrupted
    }
}
