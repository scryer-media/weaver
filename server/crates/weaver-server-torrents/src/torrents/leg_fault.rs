// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why a leg's sockets, clients or names could not be had, and why a
//! blocklist's URL gave none.

use crate::proxies::{BodyError, FetchFailure, RouteError};
use crate::torrents::service::fault::Shared;

/// Why a leg, or a part of one, did not open.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum LegFault {
    /// The leg ended before what was asked of it started.
    #[error("leg revoked")]
    Revoked,
    #[error("a ladder leg needs its bridge")]
    NoBridge,
    /// The platform binds no HTTP client to an interface.
    #[error("binding to an interface is not supported on this platform")]
    NoDeviceBinding,
    /// The host's own sockets could not be made for the leg's device.
    #[error("{0:#}")]
    Kernel(Shared<anyhow::Error>),
    /// The leg's HTTP client could not be built.
    #[error("{0:#}")]
    Client(Shared<anyhow::Error>),
    /// The route did not hand over its dialer, leg or bridge.
    #[error("{0}")]
    Route(RouteError),
}

/// Why a blocklist's URL gave no list.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BlocklistFetchFault {
    #[error("{0}")]
    Fetch(FetchFailure),
    #[error("HTTP {0}")]
    Status(reqwest::StatusCode),
    #[error("{0}")]
    Body(BodyError),
    /// What it answered is no list.
    #[error("{0:#}")]
    List(Shared<anyhow::Error>),
}
