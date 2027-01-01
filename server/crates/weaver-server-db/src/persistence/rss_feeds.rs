// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// Whether this build has RSS feeds. The binary says so once, at start-up, to
/// the database, which carries it to everything that polls a feed or changes
/// one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RssFeeds {
    #[default]
    Built,
    /// None is polled, previewed or changed, whatever is asked or stored.
    /// Those stored are kept as they are.
    LeftOut,
}

/// What a build without RSS feeds says when asked for any of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this build has no RSS feeds")]
pub struct RssFeedsLeftOut;

impl RssFeeds {
    /// Refuses what a build without RSS feeds does not do.
    pub const fn required(self) -> Result<(), RssFeedsLeftOut> {
        match self {
            Self::Built => Ok(()),
            Self::LeftOut => Err(RssFeedsLeftOut),
        }
    }
}
