// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The colours the pages of a framed I2P site are shown in.

use graphql_turbo::Enum;

/// How the colours of an I2P site's pages are brought to a scheme.
#[derive(Enum, Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum I2pSiteColors {
    /// They are left as the site has them.
    #[default]
    Sites,
    /// Weaver rewrites them as it passes a page on.
    Rewritten,
    /// The Dark Reader library does, in the page. It makes a page dark alone,
    /// so that Weaver rewrites one that is to be light.
    DarkReader,
}

/// The scheme that the colours of a page are brought to.
#[derive(Enum, Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum I2pColorScheme {
    Light,
    #[default]
    Dark,
}

/// What a pass was asked to show the pages of its site in.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct PageLook {
    pub colors: I2pSiteColors,
    pub scheme: I2pColorScheme,
}

/// What is done to the colours of a page.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PageColors {
    /// Nothing.
    Sites,
    /// They are rewritten as the page is passed on.
    Rewritten(I2pColorScheme),
    /// A library that runs in the page makes them dark.
    Library,
}

impl PageLook {
    pub fn page_colors(self) -> PageColors {
        match (self.colors, self.scheme) {
            (I2pSiteColors::Sites, I2pColorScheme::Light | I2pColorScheme::Dark) => {
                PageColors::Sites
            }
            (I2pSiteColors::Rewritten, scheme) => PageColors::Rewritten(scheme),
            (I2pSiteColors::DarkReader, I2pColorScheme::Dark) => PageColors::Library,
            // The library has no light direction.
            (I2pSiteColors::DarkReader, I2pColorScheme::Light) => {
                PageColors::Rewritten(I2pColorScheme::Light)
            }
        }
    }
}

impl PageColors {
    /// The scheme that a page's own colours are rewritten to, if they are.
    pub fn rewritten_to(self) -> Option<I2pColorScheme> {
        match self {
            Self::Rewritten(scheme) => Some(scheme),
            Self::Sites | Self::Library => None,
        }
    }
}
