// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// How far an upgrade run has got. The journal and the helper name a phase by
// the shared crate's word for it, and so does the persisted run.

use application_updater::phases;

use crate::jobs::stored_word::ClosedWord;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ApplicationUpgradePhase {
    Checking,
    Downloading,
    Verifying,
    Staging,
    Applying,
    AwaitingElevation,
    Restarting,
    RebootRequired,
}

impl ApplicationUpgradePhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Checking => phases::CHECKING,
            Self::Downloading => phases::DOWNLOADING,
            Self::Verifying => phases::VERIFYING,
            Self::Staging => phases::STAGING,
            Self::Applying => phases::APPLYING,
            Self::AwaitingElevation => phases::AWAITING_ELEVATION,
            Self::Restarting => phases::RESTARTING,
            Self::RebootRequired => phases::REBOOT_REQUIRED,
        }
    }

    pub fn parse(word: &str) -> Option<Self> {
        match word {
            phases::CHECKING => Some(Self::Checking),
            phases::DOWNLOADING => Some(Self::Downloading),
            phases::VERIFYING => Some(Self::Verifying),
            phases::STAGING => Some(Self::Staging),
            phases::APPLYING => Some(Self::Applying),
            phases::AWAITING_ELEVATION => Some(Self::AwaitingElevation),
            phases::RESTARTING => Some(Self::Restarting),
            phases::REBOOT_REQUIRED => Some(Self::RebootRequired),
            _ => None,
        }
    }
}

impl ClosedWord for ApplicationUpgradePhase {
    fn word(self) -> &'static str {
        self.as_str()
    }

    fn of_word(word: &str) -> Option<Self> {
        Self::parse(word)
    }
}
