// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The Python and Go toolchains Weaver installs into its data folder for the
// operator's scripts, and keeps current when asked to.
//
// Which versions there are comes from the publishers' own listings
// (`listing`). An install streams the archive to a staging folder, checks it
// against the listing, unpacks it there (`unpack`) and renames it into
// `<data>/runtimes/<name>/<version>/`; the file `current` beside the versions
// names the one in use, and what is installed is read from disk alone. Versions
// no longer in use are deleted at the next start, when no script runs on them.
//
// Every fetch goes through `source::Source`; this crate has no
// HTTP client of its own. The server's source asks over the default outbound
// route.

#![deny(clippy::await_holding_lock)]

pub mod error;
mod install;
pub mod listing;
pub mod model;
pub mod service;
pub mod source;
mod unpack;

pub use error::{ArchiveFault, FetchError, InstallError, ListingError, RuntimeRefusal};
pub use model::{Arch, Libc, Line, Platform, Runtime, UpdateKind, Version};
pub use service::{AutoUpdateSettings, LineStatus, RuntimeState, RuntimeStatus, ScriptRuntimes};
pub use source::{Archive, Source};

// The folder under the data folder the toolchains live in.
pub const RUNTIMES_DIR: &str = "runtimes";

#[cfg(test)]
mod tests;
