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

    /// One of a config's own folders where its client would look for it.
    pub(super) fn complete(&self, client: SourceClient, folder: String) -> String {
        let Some(home) = &self.0 else {
            return folder;
        };
        let under_home = match client {
            // qBittorrent takes a folder as it is written.
            SourceClient::Qbittorrent => None,
            SourceClient::Sabnzbd => after_tilde(&folder).or_else(|| {
                // SABnzbd declares each folder read here under home.
                is_relative(&folder).then_some(folder.as_str())
            }),
            // A relative one is under NZBGet's `MainDir`, not under home.
            SourceClient::Nzbget => after_tilde(&folder),
        };
        match under_home {
            Some(rest) => join(home, rest),
            None => folder,
        }
    }

    /// A category's folder: a relative one is under the folder for complete
    /// jobs, already completed.
    pub(super) fn complete_category(
        &self,
        client: SourceClient,
        complete: Option<&str>,
        folder: String,
    ) -> String {
        if after_tilde(&folder).is_some() {
            return self.complete(client, folder);
        }
        match complete {
            Some(complete) if is_relative(&folder) => join(Path::new(complete), &folder),
            _ => folder,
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

// A folder of a Windows config is not one of this server's to complete, unless
// this server is on Windows too.
fn is_relative(folder: &str) -> bool {
    let of_windows = folder.contains('\\') || folder.as_bytes().get(1) == Some(&b':');
    !folder.starts_with('/') && Path::new(folder).is_relative() && (cfg!(windows) || !of_windows)
}

fn join(base: &Path, rest: &str) -> String {
    base.join(rest)
        .components()
        .collect::<PathBuf>()
        .to_string_lossy()
        .into_owned()
}
