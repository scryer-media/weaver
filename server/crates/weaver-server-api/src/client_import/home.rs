// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::{Path, PathBuf};

use async_graphql::Context;
use weaver_server_import::SourceClient;

/// The home folder that `~` and the relative folders of another client's
/// config are under. A request carries one of its own to stand in for that of
/// the user this server runs as.
#[derive(Clone, Default)]
pub struct HomeFolder(Option<PathBuf>);

impl HomeFolder {
    /// `None` is a home that cannot be read: folders stay as the config
    /// writes them.
    pub fn new(home: Option<PathBuf>) -> Self {
        // A path is kept as text, so a home that is no text is none.
        Self(home.filter(|home| home.is_absolute() && home.to_str().is_some()))
    }

    pub(super) fn of_request(ctx: &Context<'_>) -> Self {
        ctx.data_opt::<Self>()
            .cloned()
            .unwrap_or_else(|| Self::new(std::env::home_dir()))
    }

    /// Where the folders of one config are: `main` is NZBGet's `MainDir`, as
    /// the config writes it.
    pub(super) fn roots(&self, client: SourceClient, main: Option<&str>) -> FolderRoots<'_> {
        let mut roots = FolderRoots {
            client,
            home: self.0.as_deref(),
            main: None,
        };
        // One that is still relative is under a folder only NZBGet knows.
        roots.main = main
            .map(|main| PathBuf::from(roots.complete(main.to_owned())))
            .filter(|main| main.is_absolute());
        roots
    }
}

/// What the folders of one config that are no full paths are under.
pub(super) struct FolderRoots<'a> {
    client: SourceClient,
    home: Option<&'a Path>,
    main: Option<PathBuf>,
}

impl FolderRoots<'_> {
    /// One of a config's own folders where its client would look for it.
    pub(super) fn complete(&self, folder: String) -> String {
        let (root, rest) = match self.client {
            // qBittorrent takes a folder as it is written.
            SourceClient::Qbittorrent => (None, None),
            SourceClient::Sabnzbd => (
                self.home,
                // SABnzbd declares each folder read here under home.
                after_tilde(&folder).or_else(|| relative(&folder)),
            ),
            SourceClient::Nzbget => match after_tilde(&folder) {
                Some(rest) => (self.home, Some(rest)),
                None => (self.main.as_deref(), relative(&folder)),
            },
        };
        match (root, rest) {
            (Some(root), Some(rest)) => join(root, rest),
            (None, _) | (_, None) => folder,
        }
    }

    /// A category's folder: a relative one is under the folder for complete
    /// jobs, already completed.
    pub(super) fn complete_category(&self, complete: Option<&str>, folder: String) -> String {
        if after_tilde(&folder).is_some() {
            return self.complete(folder);
        }
        match (complete, relative(&folder)) {
            (Some(complete), Some(rest)) => join(Path::new(complete), rest),
            (None, _) | (_, None) => folder,
        }
    }
}

// What follows `~/`, with nothing left of it that would make it absolute.
fn after_tilde(folder: &str) -> Option<&str> {
    match folder.strip_prefix('~')? {
        "" => Some(""),
        rest => rest
            .strip_prefix('/')
            .map(|rest| rest.trim_start_matches('/')),
    }
}

// The folder, when it is relative. One of a Windows config is not this
// server's to complete, unless this server is on Windows too.
fn relative(folder: &str) -> Option<&str> {
    let of_windows = folder.contains('\\') || folder.as_bytes().get(1) == Some(&b':');
    let relative = !folder.starts_with('/')
        && Path::new(folder).is_relative()
        && (cfg!(windows) || !of_windows);
    relative.then_some(folder)
}

fn join(base: &Path, rest: &str) -> String {
    base.join(rest)
        .components()
        .collect::<PathBuf>()
        .to_string_lossy()
        .into_owned()
}
