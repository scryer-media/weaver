// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Names an operator gives a torrent: the name it is shown by, its files'
// and folders' names under its folder, and its folder's own name
// (qBittorrent `TorrentImpl::setName`, `renameFile`, `renameFolder`;
// libtorrent `torrent_handle::rename_file`).

use super::moves::Moving;
use super::retire::{held_of, held_tops};
use super::{ActionError, TorrentService, state_error};
use crate::jobs::JobId;
use crate::torrents::file_paths::PathsWritten;
use crate::torrents::files::valid_name;
use crate::torrents::layout::PieceLayout;
use crate::torrents::model::Renamed;
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::protected::Protected;
use crate::torrents::rename::{Done, RenameCode, RenameRefusal};
use crate::torrents::shared::shared_paths;
use crate::torrents::store::TorrentStore;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use weaver_server_auth::auth::CallerScope;
use weaver_server_disk::operations::disk::name_rules;
use weaver_server_disk::store::{Disk, Location};
use weaver_server_torrent_store::torrents::metainfo::takes_name;

// `path` as a name is kept and shown: its parts joined by `/`.
pub(super) fn slashed(path: &Path) -> String {
    path.components()
        .map(|part| part.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn refused(code: RenameCode, message: impl Into<String>) -> ActionError {
    ActionError::Rename(RenameRefusal::new(code, message))
}

// A path an operator names, a file's or a folder's as the file list shows
// it: refused when it is no name the torrent could have.
fn named(path: &str) -> Result<PathBuf, ActionError> {
    valid_name(path).map_err(|error| refused(RenameCode::InvalidName, error.to_string()))
}

// Refuses a name the filesystem of `folder` would not keep as the operator
// wrote it, as one that is no name is, but for a part that a file of `names`
// goes by already. Reads the filesystem: run off the runtime.
fn kept_as_given(
    folder: &Location,
    names: &[Option<PathBuf>],
    name: &str,
) -> Result<(), ActionError> {
    let rules = name_rules(folder);
    let held = |part: &str| {
        let mut parts = names.iter().flatten().flat_map(|name| name.components());
        parts.any(|there| there.as_os_str() == part)
    };
    if name
        .split('/')
        .all(|part| takes_name(rules, part) || held(part))
    {
        return Ok(());
    }
    Err(refused(
        RenameCode::InvalidName,
        format!("the name {name:?} is not valid: the disk it is on does not keep it"),
    ))
}

// What a rename of a torrent's files works on, taken under its lock.
struct Renaming {
    store: Arc<TorrentStore>,
    storage_dir: Option<String>,
    files_dir: Option<String>,
    names: Arc<Vec<Option<PathBuf>>>,
}

impl TorrentService {
    /// The name the torrent is shown by from now (qBittorrent
    /// `TorrentsController::renameAction`): trimmed, each line break a
    /// space. Its metainfo's name, or one equal to it, shows it by that
    /// again. No file, folder or path changes, and nothing a tracker or
    /// peer sees: a magnet link to it still carries its metainfo's name.
    pub async fn rename_torrent(&self, job_id: JobId, name: &str) -> Result<(), ActionError> {
        let name = name.trim().replace("\r\n", " ").replace(['\r', '\n'], " ");
        self.show_torrent_as(job_id, &name).await
    }

    /// The name the torrent is shown by from now, as `rename_torrent`
    /// shows it, trimmed but with its line breaks kept: the name an add
    /// gives it (qBittorrent `addAction`'s `rename`, which is only
    /// trimmed).
    pub async fn show_torrent_as(&self, job_id: JobId, name: &str) -> Result<(), ActionError> {
        let name = name.trim().to_owned();
        if name.is_empty() {
            return Err(refused(RenameCode::InvalidName, "Incorrect torrent name"));
        }
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            let custom = (name != torrent.record.name).then_some(name);
            if custom == torrent.record.custom_name {
                return Ok(());
            }
            let written = custom.clone();
            self.db(move |db| db.set_torrent_custom_name(job_id, written.as_deref()))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.record.custom_name = custom;
        }
        self.publish_job(job_id).await;
        Ok(())
    }

    /// The file at `index` renamed to `path` under the torrent's folder,
    /// its parts joined by `/` (libtorrent `rename_file`): see
    /// `rename_files`.
    pub async fn rename_file(
        &self,
        job_id: JobId,
        index: u32,
        path: &str,
    ) -> Result<(), ActionError> {
        named(path)?;
        let file = usize::try_from(index).unwrap_or(usize::MAX);
        let path = path.to_owned();
        let given = path.clone();
        self.rename_files(job_id, Some(given), move |names| match names.get(file) {
            None => Err(refused(
                RenameCode::NoSuchPath,
                format!("No such file: '{index}'."),
            )),
            Some(None) => Err(refused(
                RenameCode::PaddingFile,
                format!("the torrent's file {index} is padding and cannot be renamed"),
            )),
            Some(Some(_)) => Ok(vec![(file, path)]),
        })
        .await
    }

    /// Every file under the folder `from` moved under `to` in its place,
    /// both as the file list shows them (qBittorrent
    /// `TorrentContentHandler::renameFolder`): refused when no file is
    /// under `from`, or one is under `to` already. See `rename_files`.
    pub async fn rename_folder(
        &self,
        job_id: JobId,
        from: &str,
        to: &str,
    ) -> Result<(), ActionError> {
        let old = named(from)?;
        let new = named(to)?;
        let (from, to) = (from.to_owned(), to.to_owned());
        let given = to.clone();
        self.rename_files(job_id, Some(given), move |names| {
            let mut changes = Vec::new();
            for (file, name) in names.iter().enumerate() {
                let Some(name) = name else {
                    continue;
                };
                // Compared as the names are written, case and all, so a
                // rename that changes only case is one.
                if name.starts_with(&new) && name != &new {
                    return Err(refused(
                        RenameCode::NameTaken,
                        format!("The folder already exists: '{to}'."),
                    ));
                }
                if let Ok(under) = name.strip_prefix(&old)
                    && name != &old
                {
                    changes.push((file, slashed(&new.join(under))));
                }
            }
            if changes.is_empty() {
                return Err(refused(
                    RenameCode::NoSuchPath,
                    format!("No such folder: '{from}'."),
                ));
            }
            Ok(changes)
        })
        .await
    }

    /// The torrent's own folder renamed to `name` where it is, for
    /// `caller`, who must be allowed the folder it is in (`may_place`): a
    /// move of its directory to that name (`set_location`), under the
    /// same rules. Refused for a torrent whose files have no folder of
    /// their own: one placed in a folder it shares, and one of a single
    /// file.
    pub async fn rename_root_folder_as(
        &self,
        caller: CallerScope,
        job_id: JobId,
        name: &str,
    ) -> Result<(), ActionError> {
        let given = named(name)?;
        if given.components().count() != 1 {
            return Err(refused(
                RenameCode::InvalidName,
                format!("the name {name:?} is not valid: a folder's name is one part"),
            ));
        }
        self.restore_job(job_id).await;
        let parent = self
            .with_torrent(job_id, |torrent| {
                // A torrent of one file is that file, in the folder that
                // holds it, as its content path says; files placed in a
                // folder that is not the torrent's have none either.
                let one_file = torrent
                    .layout
                    .as_deref()
                    .is_some_and(PieceLayout::is_single_file);
                if one_file || torrent.record.files_dir.is_some() {
                    return Err(refused(
                        RenameCode::NoRootFolder,
                        "the torrent's files have no folder of their own",
                    ));
                }
                Ok(torrent
                    .record
                    .storage_dir
                    .as_deref()
                    .and_then(|dir| Location::from_text(dir).parent()))
            })
            .await?;
        let Some(parent) = parent else {
            return Err(ActionError::Invalid(
                "the torrent has no files to move yet".to_owned(),
            ));
        };
        let parent = parent.to_string();
        if !self.may_place(caller, Path::new(&parent)) {
            return Err(ActionError::Forbidden(
                super::intake::OUTSIDE_SAVE_FOLDERS.to_owned(),
            ));
        }
        let at = Location::from_text(&parent);
        let (folder, given) = (at.clone(), name.to_owned());
        tokio::task::spawn_blocking(move || kept_as_given(&folder, &[], &given))
            .await
            .map_err(|error| ActionError::State(format!("the rename did not finish: {error}")))??;
        self.root_unshared(job_id, &at, name).await?;
        self.rename_storage(job_id, parent, name.to_owned()).await
    }

    // Refused when a rename of the torrent's own folder, in `parent`, to
    // `name` would take a file on disk from another torrent that has it
    // too, or may have.
    async fn root_unshared(
        &self,
        job_id: JobId,
        parent: &Location,
        name: &str,
    ) -> Result<(), ActionError> {
        let store = self
            .with_torrent(job_id, |torrent| Ok(torrent.store.clone()))
            .await?;
        let Some(store) = store.filter(|store| store.files().dir() != parent.join(name)) else {
            return Ok(());
        };
        let db = self.inner.db.clone();
        tokio::task::spawn_blocking(move || {
            let outputs = db
                .torrent_outputs(job_id)
                .map_err(|error| ActionError::State(state_error(error)))?;
            let dir = store.files().dir();
            let names = store.files().names();
            let there: Vec<Location> = names
                .iter()
                .flatten()
                .map(|name| dir.join(name))
                .chain(outputs.iter().map(|output| dir.join(output)))
                .filter(|path| Disk::local().stat_entry_blocking(path).is_ok())
                .collect();
            crate::torrents::rename::unshared(&dir, &there, |dir, files| {
                shared_paths(&db, job_id, dir, files)
            })
            .map_err(ActionError::Rename)
        })
        .await
        .map_err(|error| ActionError::State(format!("the rename did not finish: {error}")))?
    }

    // The files `changes` picks from the names they go by now renamed,
    // each to the name it gives, all or none (libtorrent `rename_file`,
    // for each at once): refused while the torrent is moving or being
    // removed, or has no files yet, as a move is; and refused on the first
    // name that is no name, is padding's, or is taken by another file,
    // folder, what unpacking placed, or something on disk; on `given`, the
    // name the operator wrote, where the files' folder does not keep it as
    // written; and on a file on disk that another torrent has too. A file on
    // disk is renamed there; one not there yet is written under its new name
    // when its pieces come. The names, what the torrent holds, and the
    // folders found where the files went (kept on removal, as what was
    // there before) are written in one go before any read or write goes
    // to the new names; a failure on disk or of that write puts every file
    // back. No piece is checked again and nothing a tracker or peer sees
    // changes.
    async fn rename_files(
        &self,
        job_id: JobId,
        given: Option<String>,
        changes: impl FnOnce(&[Option<PathBuf>]) -> Result<Vec<(usize, String)>, ActionError>
        + Send
        + 'static,
    ) -> Result<(), ActionError> {
        // The rename runs on its own task: a request dropped part way, as
        // a client that goes away drops it, cannot leave the torrent shown
        // moving or its names half taken. Once begun, it ends there, as a
        // move does (`move_storage_owing`).
        let work = self.inner.file_work.begin()?;
        let service = self.clone();
        work.run(async move { service.rename_files_now(job_id, given, changes).await })
            .await
            .map_err(|error| ActionError::State(format!("the rename did not finish: {error}")))?
    }

    // `rename_files`, on a task of its own.
    pub(super) async fn rename_files_now(
        &self,
        job_id: JobId,
        given: Option<String>,
        changes: impl FnOnce(&[Option<PathBuf>]) -> Result<Vec<(usize, String)>, ActionError>,
    ) -> Result<(), ActionError> {
        // Its files are its job's: a job still waiting for the tick is
        // restored first, as a move restores it.
        self.restore_job(job_id).await;
        let renaming = self
            .with_torrent(job_id, |torrent| {
                if torrent.moving.is_some() {
                    return Err(ActionError::Invalid(
                        "the torrent is already moving".to_owned(),
                    ));
                }
                if torrent.removing {
                    return Err(ActionError::Invalid(
                        "the torrent is being removed".to_owned(),
                    ));
                }
                let Some(store) = torrent.store.clone() else {
                    return Err(ActionError::Invalid(
                        "the torrent has no files to rename yet".to_owned(),
                    ));
                };
                let names = store.files().names();
                torrent.settle(self.inner.clock.unix_ms());
                torrent.moving = Some(Moving::Rename);
                Ok(Renaming {
                    store,
                    storage_dir: torrent.record.storage_dir.clone(),
                    files_dir: torrent.record.files_dir.clone(),
                    names,
                })
            })
            .await?;
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.renaming.wait().await;
        let renamed = match changes(&renaming.names) {
            Ok(changes) => self.rename_on_disk(job_id, renaming, given, changes).await,
            Err(error) => Err(error),
        };
        let renamed = match renamed {
            Ok(rows) => {
                self.with_torrent(job_id, |torrent| {
                    let mut names = Renamed::clone(&torrent.renamed);
                    for (file, name) in rows {
                        match name {
                            Some(name) => names.insert(file, name),
                            None => names.remove(&file),
                        };
                    }
                    torrent.renamed = Arc::new(names);
                    Ok(())
                })
                .await
            }
            Err(error) => Err(error),
        };
        self.end_renaming(job_id).await;
        self.publish_job(job_id).await;
        renamed
    }

    // The rename of `rename_files` on disk and in the database, off the
    // runtime: the rows of names it wrote, each file's name or None for
    // its metainfo's.
    async fn rename_on_disk(
        &self,
        job_id: JobId,
        renaming: Renaming,
        given: Option<String>,
        changes: Vec<(usize, String)>,
    ) -> Result<Vec<(u32, Option<String>)>, ActionError> {
        let (db, roots) = (self.inner.db.clone(), self.roots());
        tokio::task::spawn_blocking(move || {
            let Renaming {
                store,
                storage_dir,
                files_dir,
                ..
            } = renaming;
            if let Some(given) = given {
                kept_as_given(&store.files().dir(), &store.files().names(), &given)?;
            }
            let unread = |error: crate::StateError| {
                refused(
                    RenameCode::RenameFailed,
                    format!("what the torrent holds could not be read ({error})"),
                )
            };
            let outputs = db.torrent_outputs(job_id).map_err(unread)?;
            let originals: Vec<Option<PathBuf>> = store.files().originals().to_vec();
            let mut rows = Vec::new();
            let record = |done: &Done<'_>| {
                rows = changes
                    .iter()
                    .filter_map(|(file, _)| {
                        let name = done.names.get(*file)?.as_deref()?;
                        let index = u32::try_from(*file).ok()?;
                        let original = originals.get(*file)?.as_deref();
                        Some((index, (Some(name) != original).then(|| slashed(name))))
                    })
                    .collect();
                let names: Vec<String> = done
                    .names
                    .iter()
                    .flatten()
                    .map(|name| slashed(name))
                    .collect();
                let tops = held_tops(names.iter().chain(&outputs).map(String::as_str));
                let held = held_of(storage_dir.as_deref(), files_dir.as_deref(), tops.as_ref());
                match db.record_torrent_rename(job_id, &rows, &held) {
                    Ok(PathsWritten::Written) => Ok(()),
                    Ok(PathsWritten::NoTorrent) => Err(RenameRefusal::new(
                        RenameCode::RenameFailed,
                        "the new names could not be recorded (the torrent has no row)",
                    )),
                    Ok(PathsWritten::Leaving(_)) => Err(RenameRefusal::new(
                        RenameCode::NameTaken,
                        LEAVING_WITH_FILES,
                    )),
                    Err(error) => Err(RenameRefusal::new(
                        RenameCode::RenameFailed,
                        format!("the new names could not be recorded ({error})"),
                    )),
                }
            };
            let folders = {
                let (dir, names) = (store.files().dir(), store.files().names());
                let emptied = changes
                    .iter()
                    .filter_map(|(file, _)| names.get(*file)?.as_ref())
                    .filter_map(|name| dir.join(name).parent());
                Protected::read(&db, roots.as_ref(), &[job_id], emptied)
            };
            store
                .rename(
                    &changes,
                    &outputs,
                    |dir, files| shared_paths(&db, job_id, dir, files),
                    &folders,
                    record,
                )
                .map_err(ActionError::Rename)?;
            Ok(rows)
        })
        .await
        .map_err(|error| ActionError::State(format!("the rename did not finish: {error}")))?
    }
}

// Why a name another torrent's file has is refused while that torrent is
// being removed with its files.
pub(super) const LEAVING_WITH_FILES: &str =
    "another torrent has a file at that name, and is being removed with its files";
