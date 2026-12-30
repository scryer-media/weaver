// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;

use graphql_turbo::Context;
use weaver_server_import::SourceClient;
use weaver_server_import::path_map::{Root, joined, root_of};

/// The home folder that `~` and the relative folders of another client's
/// config are under. A request carries one of its own to stand in for that of
/// the user this server runs as.
#[derive(Clone, Default)]
pub struct HomeFolder(Option<String>);

impl HomeFolder {
    /// `None` is a home that cannot be read: folders stay as the config
    /// writes them.
    pub fn new(home: Option<PathBuf>) -> Self {
        // A path is kept as text, so a home that is no text is none.
        Self(
            home.filter(|home| home.is_absolute())
                .and_then(|home| home.into_os_string().into_string().ok()),
        )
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
            .map(|main| roots.complete(main.to_owned()))
            .filter(|main| root_of(main).is_some());
        roots
    }
}

/// What the folders of one config that are no full paths are under.
pub(super) struct FolderRoots<'a> {
    client: SourceClient,
    home: Option<&'a str>,
    main: Option<String>,
}

impl FolderRoots<'_> {
    /// One of a config's own folders where its client would look for it.
    pub(super) fn complete(&self, folder: String) -> String {
        let completed = match self.client {
            // qBittorrent takes a folder as it is written.
            SourceClient::Qbittorrent => None,
            SourceClient::Sabnzbd => match after_tilde(&folder) {
                Some(rest) => self.under_home(rest),
                // SABnzbd declares each folder read here under home.
                None => relative_under(self.home, &folder),
            },
            SourceClient::Nzbget => match after_tilde(&folder) {
                Some(rest) => self.under_home(rest),
                None => relative_under(self.main.as_deref(), &folder),
            },
        };
        completed.unwrap_or(folder)
    }

    fn under_home(&self, rest: &str) -> Option<String> {
        joined(self.home?, rest)
    }

    /// A category's folder: a relative one is under the folder for complete
    /// jobs, already completed.
    pub(super) fn complete_category(&self, complete: Option<&str>, folder: String) -> String {
        if after_tilde(&folder).is_some() {
            return self.complete(folder);
        }
        relative_under(complete, &folder).unwrap_or(folder)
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

// The folder under `base`, a full path of any system, when it is relative.
// One written with `\` is of Windows, and is not completed on another system.
fn relative_under(base: Option<&str>, folder: &str) -> Option<String> {
    let base = base?;
    let (root, _) = root_of(base)?;
    let foreign = match root {
        Root::Slash => folder.contains('\\'),
        Root::Drive(_) | Root::Share => false,
    };
    // One on a drive, but not from its root, is under a folder only that
    // system knows.
    let on_a_drive = folder.as_bytes().get(1) == Some(&b':');
    let relative = root_of(folder).is_none() && !on_a_drive;
    (relative && !foreign)
        .then(|| joined(base, folder))
        .flatten()
}
