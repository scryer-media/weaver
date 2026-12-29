// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// Whether this build can make cross-seeds. The binary says so once, at
/// start-up, to the database; a loaded configuration carries what comes of it
/// and the operator's switch, a [`CrossSeedingState`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CrossSeeding {
    #[default]
    Built,
    /// None is made or searched for, whatever is asked or stored. Those there
    /// are run on.
    LeftOut,
}

/// Whether cross-seeding is on: what everything goes by that makes a
/// cross-seed, searches for one or lets either be turned on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CrossSeedingState {
    On,
    /// The operator has it off. None is made or searched for; those there are
    /// run on.
    #[default]
    Off,
    /// As [`CrossSeeding::LeftOut`].
    LeftOut,
}

/// Why nothing of cross-seeding is done.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CrossSeedingRefusal {
    #[error("cross-seeding is off")]
    Off,
    #[error("this build has no cross-seeding")]
    LeftOut,
}

impl CrossSeedingState {
    /// What comes of the build and the operator's switch.
    pub const fn of(build: CrossSeeding, enabled: bool) -> Self {
        match (build, enabled) {
            (CrossSeeding::Built, true) => Self::On,
            (CrossSeeding::Built, false) => Self::Off,
            (CrossSeeding::LeftOut, true | false) => Self::LeftOut,
        }
    }

    /// Refuses what is not done unless cross-seeding is on.
    pub const fn required(self) -> Result<(), CrossSeedingRefusal> {
        match self {
            Self::On => Ok(()),
            Self::Off => Err(CrossSeedingRefusal::Off),
            Self::LeftOut => Err(CrossSeedingRefusal::LeftOut),
        }
    }

    /// Whether this build has it, on or off.
    pub const fn in_build(self) -> bool {
        match self {
            Self::On | Self::Off => true,
            Self::LeftOut => false,
        }
    }
}
