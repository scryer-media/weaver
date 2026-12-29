// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

/// Whether this build can browse I2P sites. The binary says so once, at
/// start-up, to the database, which carries it to everything that listens for
/// a browser, fetches the address book or changes either.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum I2pBrowsing {
    #[default]
    Built,
    /// Nothing listens, nothing is fetched and nothing is changed, whatever
    /// is asked or stored. What is stored is kept as it is.
    LeftOut,
}

/// What a build without I2P browsing says when asked for any of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this build cannot browse I2P sites")]
pub struct I2pBrowsingLeftOut;

impl I2pBrowsing {
    /// Refuses what a build without I2P browsing does not do.
    pub const fn required(self) -> Result<(), I2pBrowsingLeftOut> {
        match self {
            Self::Built => Ok(()),
            Self::LeftOut => Err(I2pBrowsingLeftOut),
        }
    }
}
