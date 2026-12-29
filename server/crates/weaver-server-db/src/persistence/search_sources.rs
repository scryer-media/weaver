// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::persistence::cross_seeding::CrossSeedingLeftOut;

/// Whether this build has search sources. The binary says so once, at
/// start-up, to the database; a loaded configuration carries it to everything
/// that asks one anything, changes one or lets the search be turned on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SearchSources {
    #[default]
    Built,
    /// None is asked anything or changed, whatever is asked or stored. Those
    /// stored are kept as they are, and cross-seeding goes on without them.
    LeftOut,
}

/// What a build without search sources says when asked for any of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this build has no search sources")]
pub struct SearchSourcesLeftOut;

impl SearchSources {
    /// Refuses what a build without search sources does not do.
    pub const fn required(self) -> Result<(), SearchSourcesLeftOut> {
        match self {
            Self::Built => Ok(()),
            Self::LeftOut => Err(SearchSourcesLeftOut),
        }
    }
}

/// What of a build keeps it from searching for cross-seeds: it needs both.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SearchingLeftOut {
    #[error(transparent)]
    CrossSeeding(#[from] CrossSeedingLeftOut),
    #[error(transparent)]
    SearchSources(#[from] SearchSourcesLeftOut),
}
