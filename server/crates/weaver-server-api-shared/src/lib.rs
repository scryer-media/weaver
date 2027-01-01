// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What more than one area of the API calls. An area imports it from here, never
// from another area.

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

pub mod bandwidth;
pub mod queue;
pub mod refusals;
pub mod routes;
pub mod rss;
pub mod scripts;
pub mod servers;
pub mod shares;
pub mod tags;
pub mod torrents;
pub mod uploads;

pub use weaver_server_api_core::scheduled_resume;
