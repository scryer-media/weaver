// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod admission;
pub mod availability;
pub mod cross_place;
pub mod cross_seed;
pub mod exclusions;
pub mod fault;
pub mod file_index;
pub mod file_paths;
pub mod files;
pub mod history_persistence;
pub mod intake;
pub mod layout;
pub mod listed;
pub mod live;
pub mod metainfo;
pub mod metrics;
pub mod model;
pub mod persistence;
pub mod pieces;
pub mod protected;
pub mod queries;
pub mod rate;
pub mod relocate;
pub mod rename;
pub mod row_fault;
pub mod saved_peers;
pub mod sealed;
pub mod search_sources;
pub mod service;
pub mod shared;
pub mod side;
pub mod snapshot;
pub mod snatches;
pub mod status;
pub mod storage;
pub mod title_key;
pub mod usenet_sources;
pub mod writes;

#[cfg(test)]
mod tests;
