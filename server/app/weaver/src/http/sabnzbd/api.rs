// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The versions of SABnzbd the facade answers as.
//!
//! A request is read the same under every version: the facade takes any
//! parameter a 5.x client sends. A reply carries every field, since a client
//! reads past the fields it does not know. What follows the version is only
//! an answer a later version changed for the same request. Each such change
//! is one constant below, at the version that brought it, and one method on
//! [`Api`] that answers by it. A new version is a new constant, plus a
//! constant and a method for each answer it changes.

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::http) struct Api(u16, u16, u16);

impl Api {
    pub(in crate::http) const V5_2: Self = Self(5, 2, 0);
    pub(in crate::http) const LATEST: Self = Self::V5_2;

    /// `mode=version`, and the `version` every status carries.
    pub(super) fn version(self) -> String {
        let Self(major, minor, patch) = self;
        format!("{major}.{minor}.{patch}")
    }

    /// The release line, as the address of SABnzbd's manual names it.
    pub(super) fn release_line(self) -> String {
        let Self(major, minor, _) = self;
        format!("{major}.{minor}")
    }
}
