// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// Whether this build can make cross-seeds. The binary says so once, at
/// start-up, to the database; a loaded configuration carries it to everything
/// that makes one, searches for one or lets either be turned on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CrossSeeding {
    #[default]
    Built,
    /// None is made or searched for, whatever is asked or stored. Those there
    /// are run on.
    LeftOut,
}

/// What a build without cross-seeding says when asked for any of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this build has no cross-seeding")]
pub struct CrossSeedingLeftOut;

impl CrossSeeding {
    /// Refuses what a build without cross-seeding does not do.
    pub const fn required(self) -> Result<(), CrossSeedingLeftOut> {
        match self {
            Self::Built => Ok(()),
            Self::LeftOut => Err(CrossSeedingLeftOut),
        }
    }
}
