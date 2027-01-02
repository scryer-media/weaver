// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io::Write;
use std::path::PathBuf;

use weaver_server_disk::store::{Cause, Disk, Location, OpenMode};

use super::fault::{KeyFileAct, KeyStageStep, KeyStoreFault};
use super::keystore::{KeySource, KeyStore};

// File-based key store. Stores the encryption master key as a plain text file
// with restrictive permissions (0600 on Unix). Available on all platforms.
pub struct KeyFile {
    path: PathBuf,
}

impl KeyFile {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            path: data_dir.join("encryption.key"),
        }
    }
}

impl KeyFile {
    fn at(&self) -> Location {
        Location::local(self.path.as_path())
    }
}

impl KeyStore for KeyFile {
    fn get_key(&self) -> Result<Option<String>, KeyStoreFault> {
        match Disk::local().read_to_string_blocking(&self.at()) {
            Ok(contents) => {
                let trimmed = contents.trim().to_string();
                if trimmed.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(trimmed))
                }
            }
            Err(e) if e.cause() == Cause::NotFound => Ok(None),
            Err(e) => Err(KeyStoreFault::File {
                act: KeyFileAct::Read,
                path: self.path.clone(),
                error: e,
            }),
        }
    }

    fn create_key_if_absent(&self, key: &str) -> Result<Option<String>, KeyStoreFault> {
        if let Some(parent) = self.path.parent() {
            Disk::local()
                .create_dir_all_blocking(&Location::local(parent))
                .map_err(|e| KeyStoreFault::Directory {
                    path: parent.to_path_buf(),
                    error: e,
                })?;
        }

        let file = match Disk::local().open_blocking(&self.at(), OpenMode::CreateNewPrivate) {
            Ok(file) => file,
            Err(e) if e.cause() == Cause::Exists => {
                return self
                    .get_key()?
                    .map(Some)
                    .ok_or_else(|| KeyStoreFault::FileEmpty(self.path.clone()));
            }
            Err(e) => {
                return Err(KeyStoreFault::File {
                    act: KeyFileAct::Create,
                    path: self.path.clone(),
                    error: e,
                });
            }
        };

        let write_result = file
            .write_all_at(0, key.as_bytes())
            .and_then(|()| file.sync())
            .map(|synced| synced.noted(&self.at()));
        if let Err(e) = write_result {
            let _ = Disk::local().remove_file_blocking(&self.at());
            return Err(KeyStoreFault::File {
                act: KeyFileAct::Persist,
                path: self.path.clone(),
                error: e,
            });
        }

        Ok(Some(key.to_string()))
    }

    fn replace_key(&self, key: &str) -> Result<bool, KeyStoreFault> {
        if let Some(parent) = self.path.parent() {
            Disk::local()
                .create_dir_all_blocking(&Location::local(parent))
                .map_err(|error| KeyStoreFault::Directory {
                    path: parent.to_path_buf(),
                    error,
                })?;
        }
        let parent = self
            .path
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."));
        let mut staged = tempfile::Builder::new()
            .prefix(".encryption-key-")
            .tempfile_in(parent)
            .map_err(|error| KeyStoreFault::Staged {
                step: KeyStageStep::Stage,
                error,
            })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            staged
                .as_file()
                .set_permissions(std::fs::Permissions::from_mode(0o600))
                .map_err(|error| KeyStoreFault::Staged {
                    step: KeyStageStep::Protect,
                    error,
                })?;
        }
        staged
            .write_all(key.as_bytes())
            .and_then(|()| staged.as_file().sync_all())
            .map_err(|error| KeyStoreFault::Staged {
                step: KeyStageStep::Write,
                error,
            })?;
        staged
            .persist(&self.path)
            .map_err(|error| KeyStoreFault::NotReplaced(error.error))?;
        #[cfg(unix)]
        Disk::local()
            .sync_blocking(&Location::local(parent))
            .map(|synced| synced.noted(&Location::local(parent)))
            .map_err(KeyStoreFault::NotSynced)?;
        Ok(true)
    }

    fn can_replace(&self) -> bool {
        true
    }

    fn delete_key(&self) -> Result<(), KeyStoreFault> {
        match Disk::local().remove_file_blocking(&self.at()) {
            Ok(()) => Ok(()),
            Err(e) if e.cause() == Cause::NotFound => Ok(()),
            Err(e) => Err(KeyStoreFault::File {
                act: KeyFileAct::Delete,
                path: self.path.clone(),
                error: e,
            }),
        }
    }

    fn name(&self) -> KeySource {
        KeySource::KeyFile
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replacement_is_atomic_and_owner_only() {
        let directory = tempfile::tempdir().unwrap();
        let store = KeyFile::new(directory.path().to_path_buf());
        store.create_key_if_absent("old-key").unwrap();
        assert!(store.replace_key("new-key").unwrap());
        assert_eq!(store.get_key().unwrap().as_deref(), Some("new-key"));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = std::fs::metadata(directory.path().join("encryption.key"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
    }
}
