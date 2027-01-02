// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::{Path, PathBuf};

use graphql_turbo::Result;
use weaver_server_core::Database;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::settings::Config;
use weaver_server_disk::store::{Disk, Location};

use super::read::ConfigFolder;
use super::types::{ImportFolderKind, ImportFolderState};
use weaver_server_api_core::observability::state_error;

/// The folders Weaver's settings hold. An import fills in the ones that are
/// not set and keeps the others.
pub(super) struct SavedFolders {
    pub complete: Option<String>,
    pub incomplete: Option<String>,
    pub watch: Option<String>,
    data_dir: PathBuf,
}

impl SavedFolders {
    pub(super) fn of(config: &Config) -> Self {
        Self {
            complete: config.complete_dir.clone(),
            incomplete: config.intermediate_dir.clone(),
            watch: config.watch_folder.path.clone(),
            data_dir: PathBuf::from(&config.data_dir),
        }
    }

    /// Marks each folder that could be saved and whose setting holds another
    /// one. It asks the disk, so it runs off the async runtime.
    pub(super) fn mark(&self, db: &Database, folders: &mut [ConfigFolder]) -> Result<()> {
        for ConfigFolder { kind, at } in folders {
            if at.state != ImportFolderState::Usable {
                continue;
            }
            let another =
                |saved: &Option<String>| saved.as_deref().is_some_and(|saved| saved != at.here());
            let kept = match kind {
                ImportFolderKind::Complete => another(&self.complete),
                ImportFolderKind::Incomplete => another(&self.incomplete),
                ImportFolderKind::Watch => another(&self.watch),
                ImportFolderKind::Scripts => {
                    let saved = db.post_processing_script_directory().map_err(state_error)?;
                    // Weaver starts with a scripts folder of its own, which
                    // is no choice to keep.
                    !same_folder(&saved, &self.data_dir.join("scripts"))
                        && !same_folder(&saved, Path::new(at.here()))
                }
            };
            if kept {
                at.state = ImportFolderState::AlreadySet;
            }
        }
        Ok(())
    }
}

// The scripts folder is saved with its links followed.
fn same_folder(saved: &Path, other: &Path) -> bool {
    saved == other
        || Disk::local()
            .canonicalize_blocking(&Location::local(other))
            .is_ok_and(|other| other.local_path() == Some(saved))
}
