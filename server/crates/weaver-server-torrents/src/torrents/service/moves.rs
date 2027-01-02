// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::cause::{AddInvalid, ForbiddenCause, InvalidCause};
use super::disk_room::OwedLanding;
use super::file_work::Working;
use super::intake::{AddError, is_whole, named_place};
use super::rename::slashed;
use super::retire::{Shown, held_of, held_tops};
use super::{ActionError, StateFault, TorrentService, files_dir, give_back, locked, state_error};
use crate::StateError;
use crate::jobs::JobId;
use crate::pipeline::claim_complete_destination_path;
use crate::torrents::file_paths::PathsWritten;
use crate::torrents::files;
use crate::torrents::model::{LinkKind, WritePolicy};
use crate::torrents::persistence::{
    FilesMove, FolderRecord, OwedMove, TorrentsPersistenceInsertPlacedTorrentInternalQueries,
    TorrentsPersistenceInsertTorrentQueries,
};
use crate::torrents::protected::Roots;
use crate::torrents::relocate;
use crate::torrents::relocate::{Carried, Existing, MoveError, Shares};
use crate::torrents::rename::RenameCause;
use crate::torrents::shared::{Leaving, shared_paths};
use crate::torrents::status::{CheckCause, FilesHeld};
use crate::torrents::storage::Pieces;
use crate::torrents::store::TorrentStore;
use crate::torrents::tee::Placed;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use weaver_server_auth::auth::CallerScope;
use weaver_server_disk::operations::disk::beneath::Under;
use weaver_server_disk::operations::disk::{NameRules, name_rules};
use weaver_server_disk::runtime::fs::JobMoves;
use weaver_server_disk::store::{Disk, Location};
use weaver_server_settings::categories::model;
use weaver_server_torrent_store::torrents::metainfo::names_moved;
use weaver_server_torrent_store::torrents::service::{Deletion, FilesFolder, Links, deletion};

impl TorrentService {
    /// Move the torrent's directory under `parent`, where it goes on
    /// downloading or seeding (qBittorrent `TorrentImpl::setSavePath`,
    /// libtorrent `torrent::move_storage`). The move holds off every read
    /// and write of its files and happens whole; the torrent shows as
    /// moving until it did.
    /// A directory of the torrent's name is claimed under `parent`, so
    /// nothing there is replaced or kept. Files placed outside the
    /// torrent's directory move straight into `parent` instead, where they
    /// sat with no folder of their own; a file of theirs already there
    /// stays, and the torrent is checked again from there. A move that
    /// fails leaves the torrent where it was, and says why when it failed
    /// at once.
    /// A torrent still downloading in its incomplete folder goes on there:
    /// nothing moves now, and `parent` is where it moves once complete
    /// (qBittorrent `TorrentImpl::setSavePath` for a torrent with a
    /// download path that is not finished, torrentimpl.cpp:511-533).
    /// This is the server's own move: `parent` is not checked against a
    /// caller's. An entry point that takes a location from a caller moves
    /// through `set_location_as`.
    pub async fn set_location(&self, job_id: JobId, parent: String) -> Result<(), ActionError> {
        self.move_storage(job_id, parent, MoveFor::Location).await
    }

    /// `set_location` for `caller`, who must be allowed `parent`
    /// (`may_place`); refused, nothing moves.
    pub async fn set_location_as(
        &self,
        caller: CallerScope,
        job_id: JobId,
        parent: String,
    ) -> Result<(), ActionError> {
        if !self.may_place(caller, Path::new(parent.trim())) {
            return Err(ActionError::Forbidden(ForbiddenCause::OutsideSaveFolders));
        }
        self.set_location(job_id, parent).await
    }

    /// `set_location_as` for each torrent in turn, as one unit: each moved
    /// whole before the next begins, as one at a time moved them, then one
    /// pass of the queue and one publish for them all. One gone since it
    /// was named is passed over; the first refused or failed ends them, as
    /// it ended them one at a time: those before it moved and those after
    /// it did not.
    /// The batch runs on its own task, the pass and publish with it: a
    /// request dropped part way leaves no move it began unshown. A stop
    /// waits for the move under way, and refuses the next.
    pub async fn set_location_many_as(
        &self,
        caller: CallerScope,
        job_ids: &[JobId],
        parent: &str,
    ) -> super::batch::Outcome {
        let batch = match self.inner.file_work.begin() {
            Ok(batch) => batch,
            Err(refused) => {
                return job_ids
                    .first()
                    .map(|job_id| (*job_id, Err(refused)))
                    .into_iter()
                    .collect();
            }
        };
        let service = self.clone();
        let named = job_ids.to_vec();
        let parent = parent.to_owned();
        let moving = batch.run(async move {
            let mut outcome = super::batch::Outcome::new();
            let mut owed = Owed::new(Shown::ByBatch);
            for job_id in named {
                let moved = if service.may_place(caller, Path::new(parent.trim())) {
                    match service.inner.file_work.begin() {
                        Ok(_work) => {
                            service
                                .move_storage_now(
                                    job_id,
                                    parent.clone(),
                                    MoveFor::Location,
                                    &mut owed,
                                )
                                .await
                        }
                        Err(refused) => Err(refused),
                    }
                } else {
                    Err(ActionError::Forbidden(ForbiddenCause::OutsideSaveFolders))
                };
                let ends =
                    matches!(&moved, Err(error) if !matches!(error, ActionError::NotFound(_)));
                outcome.insert(job_id, moved);
                if ends {
                    break;
                }
            }
            service.pay(owed).await;
            outcome
        });
        match moving.await {
            Ok(outcome) => outcome,
            Err(error) => job_ids
                .first()
                .map(|job_id| {
                    (
                        *job_id,
                        Err(ActionError::State(StateFault::MoveEnded(error.into()))),
                    )
                })
                .into_iter()
                .collect(),
        }
    }

    /// Whether `caller` may have a torrent saved or moved under `path`, by
    /// the settings in force (`categories::model::may_place`).
    pub fn may_place(&self, caller: CallerScope, path: &Path) -> bool {
        let settings = self.settings();
        model::may_place(caller, path, &settings.complete_dir, &settings.categories)
    }

    // The move of `set_location`. A placed file already at the new place
    // stays, its would-be replacement stays where it was, and the torrent
    // is checked again from the new place, as qBittorrent's move of a
    // user's asks for (`TorrentImpl::moveStorage`, `MoveStorageMode::
    // KeepExistingFiles`, which is libtorrent's `move_flags_t::dont_replace`;
    // libtorrent `torrent::on_storage_moved` rechecks on `need_full_check`).
    // `MoveFor::Landing` gives way instead, as its move of a finished
    // torrent under its save path does (`TorrentImpl::adjustStorageLocation`,
    // `MoveStorageMode::Overwrite`).
    async fn move_storage(
        &self,
        job_id: JobId,
        parent: String,
        made_for: MoveFor,
    ) -> Result<(), ActionError> {
        let work = self.inner.file_work.begin()?;
        self.move_storage_owing(job_id, parent, made_for, work)
            .await
    }

    // The move a complete torrent owes, to its save folder `parent`, as a
    // part of `work`, its landing.
    pub(super) async fn move_owed(
        &self,
        job_id: JobId,
        parent: String,
        work: &Working,
    ) -> Result<(), ActionError> {
        self.move_storage_owing(job_id, parent, MoveFor::Landing, work.clone())
            .await
    }

    // The torrent's directory renamed to `name` where it is: the move of
    // `set_location` to the folder it is in, under that name. A directory
    // of that name already there is not replaced or merged into: a name
    // beside it is claimed, as for any move.
    pub(super) async fn rename_storage(
        &self,
        job_id: JobId,
        parent: String,
        name: String,
    ) -> Result<(), ActionError> {
        self.move_storage(job_id, parent, MoveFor::Name(name)).await
    }

    // `move_storage` as `work`, which is over once the move is.
    async fn move_storage_owing(
        &self,
        job_id: JobId,
        parent: String,
        made_for: MoveFor,
        work: Working,
    ) -> Result<(), ActionError> {
        // The move runs on its own task: a request dropped part way, as a
        // client that goes away drops it, cannot leave the torrent shown
        // moving. Once begun, the move ends there, as a removal does
        // (`remove_as`).
        let service = self.clone();
        work.run(async move {
            service
                .move_storage_now(job_id, parent, made_for, &mut Owed::new(Shown::Now))
                .await
        })
        .await
        .map_err(|error| ActionError::State(StateFault::MoveEnded(error.into())))?
    }

    // `move_storage`, on a task of its own, with what it leaves owed to the
    // queue and to its readers: nothing when `Shown::Now`, as it paid all of
    // it itself.
    async fn move_storage_now(
        &self,
        job_id: JobId,
        parent: String,
        made_for: MoveFor,
        owed: &mut Owed,
    ) -> Result<(), ActionError> {
        let parent = parent.trim();
        if !is_whole(parent) {
            return Err(ActionError::Invalid(InvalidCause::RelativeLocation));
        }
        let parent = named_place(parent)
            .map_err(|refused| ActionError::Invalid(InvalidCause::Place(refused)))?;
        // Its files are its job's: a job still waiting for the tick is
        // restored first, as a removal restores it.
        self.restore_job(job_id).await;
        // One whose folder leads elsewhere by now has none of its files there
        // to move.
        self.found_held(job_id).await?;
        let mut named = matches!(made_for, MoveFor::Name(_));
        let (at, download_dir) = loop {
            let asked = self.asked(job_id, &made_for).await?;
            match asked {
                // A rename changes what was read of its files: asked again.
                Asked::Moves(..) if !named => {
                    self.name_for(job_id, &parent).await?;
                    named = true;
                }
                Asked::Moves(at, download_dir) => break (at, download_dir),
                // One that completed meanwhile moves now.
                Asked::LandsThere => {
                    if self.land_under(job_id, &parent).await? {
                        self.owe_publish(owed).await;
                        return Ok(());
                    }
                }
            }
        };
        self.move_from(job_id, at, parent, made_for, owed).await?;
        // The folder weaver made for it to download in goes once its files
        // have left it for good.
        if let Some(dir) = download_dir {
            self.drop_download_dir(dir, job_id).await;
        }
        Ok(())
    }

    // The files of a torrent about to move to `parent` take the names it
    // keeps, where they are and in the record of its renamed files, when it
    // refuses names the folder they are in takes: one added before, or for
    // another place. A rename that is refused, as of a file another torrent
    // has too, leaves every name and refuses the move by its cause.
    async fn name_for(&self, job_id: JobId, parent: &Location) -> Result<(), ActionError> {
        let found = self
            .with_torrent(job_id, |torrent| {
                Ok((
                    torrent
                        .store
                        .clone()
                        .filter(|_| torrent.files_held().is_none()),
                    torrent.layout.clone(),
                    torrent.record.metainfo.clone(),
                ))
            })
            .await?;
        let (Some(store), Some(layout), Some(metainfo)) = found else {
            return Ok(());
        };
        let to = parent.clone();
        let changes = tokio::task::spawn_blocking(move || {
            let files = store.files();
            // The folder they are in is looked at only where the other is the
            // stricter.
            match name_rules(&to) {
                NameRules::Portable => Ok(Vec::new()),
                NameRules::Windows => match name_rules(&files.dir()) {
                    NameRules::Portable => {
                        names_moved(&metainfo, &layout, &files.names(), NameRules::Windows)
                    }
                    NameRules::Windows => Ok(Vec::new()),
                },
            }
        })
        .await
        .map_err(|error| ActionError::State(StateFault::NamesEnded(error.into())))?
        .map_err(|error| {
            ActionError::State(StateFault::NamesUnread(Box::new(AddError::Invalid(
                AddInvalid::Metainfo(error),
            ))))
        })?;
        if changes.is_empty() {
            return Ok(());
        }
        self.rename_files_now(job_id, None, move |_| Ok(changes))
            .await
            .map_err(|error| match error {
                ActionError::Rename(refusal) => {
                    ActionError::Rename(RenameCause::ForMove(Box::new(refusal.cause)).into())
                }
                other => other,
            })
    }

    // What a move made for `made_for` comes to, by how the torrent stands.
    async fn asked(&self, job_id: JobId, made_for: &MoveFor) -> Result<Asked, ActionError> {
        self.with_torrent(job_id, |torrent| {
            if torrent.moving.is_some() {
                return Err(ActionError::Moving);
            }
            if torrent.removing {
                return Err(ActionError::Invalid(InvalidCause::BeingRemoved));
            }
            // The row of a held one could follow a move that moves
            // nothing: the one it owes waits for its files.
            let held = torrent.files_held();
            match (held, made_for) {
                (Some(FilesHeld::Missing), MoveFor::Landing) => {
                    return Err(ActionError::Invalid(InvalidCause::FilesMissing));
                }
                // Nor is a folder renamed that is not the one its files were
                // written in.
                (Some(FilesHeld::FolderChanged), MoveFor::Landing | MoveFor::Name(_)) => {
                    return Err(ActionError::Invalid(InvalidCause::FolderChanged));
                }
                (Some(FilesHeld::Missing), MoveFor::Location | MoveFor::Name(_))
                | (Some(FilesHeld::FolderChanged), MoveFor::Location)
                | (None, _) => {}
            }
            // A complete torrent's move to its save folder is over once
            // it is anywhere else it was asked to be.
            let ends = match made_for {
                MoveFor::Location | MoveFor::Landing if torrent.landing_to().is_some() => {
                    OwedMove::Done
                }
                MoveFor::Location | MoveFor::Landing | MoveFor::Name(_) => OwedMove::Stays,
            };
            let record = &torrent.record;
            let from = match (&record.files_dir, &record.storage_dir) {
                (Some(shared), _) => Some(FilesAt::Shared(Location::from_text(shared))),
                (None, Some(own)) => Some(FilesAt::Own(Location::from_text(own))),
                (None, None) => None,
            };
            match (torrent.store.clone(), from) {
                (Some(_), Some(_)) if *made_for == MoveFor::Location && torrent.lands_later() => {
                    Ok(Asked::LandsThere)
                }
                (Some(store), Some(from)) => Ok(Asked::Moves(
                    MovedFrom {
                        store,
                        from,
                        held,
                        ends,
                    },
                    torrent
                        .record
                        .save_path
                        .clone()
                        .filter(|_| ends == OwedMove::Done),
                )),
                _ => Err(ActionError::Invalid(InvalidCause::NoFilesToMove)),
            }
        })
        .await
    }

    // The torrent, still downloading in its incomplete folder, moves under
    // `parent` once complete, in place of the folder it was to move under;
    // no file moves now. Its row's save path goes on naming the folder it
    // downloads in, which goes once it has left it. False when it completed
    // since it was asked.
    async fn land_under(&self, job_id: JobId, parent: &Location) -> Result<bool, ActionError> {
        // As a location is made for a torrent that moves now, so one that
        // cannot be made is refused here and not when it completes.
        Disk::local()
            .create_dir_all(parent.clone())
            .await
            .map_err(|error| ActionError::Invalid(InvalidCause::directory(error.into())))?;
        // Spelled as the folders a removal asks about are (`Protected`).
        let to = match parent.local_path() {
            Some(path) => Location::local(path.components().collect::<PathBuf>()).to_string(),
            None => parent.to_string(),
        };
        self.ensure(&[job_id]).await;
        let mut live = self.live_for_edit(&[job_id]).await;
        let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
        if torrent.moving.is_some() {
            return Err(ActionError::Moving);
        }
        if torrent.removing {
            return Err(ActionError::Invalid(InvalidCause::BeingRemoved));
        }
        if !torrent.lands_later() {
            return Ok(false);
        }
        // Written with the torrents held, so a completion lands it where
        // its row says.
        let stored = to.clone();
        if !self
            .db(move |db| db.set_torrent_move_to(job_id, Some(&stored)))
            .await
            .map_err(|error| ActionError::State(state_error(error)))?
        {
            return Err(ActionError::NotFound(job_id));
        }
        torrent.record.move_to = Some(to);
        Ok(true)
    }

    // `move_storage_now`, from where the torrent's files are. Its directory
    // keeps the name it has now, or takes the one `made_for` gives.
    async fn move_from(
        &self,
        job_id: JobId,
        at: MovedFrom,
        parent: Location,
        made_for: MoveFor,
        owed: &mut Owed,
    ) -> Result<(), ActionError> {
        let MovedFrom {
            store,
            from,
            held,
            ends,
        } = at;
        let from = match from {
            FilesAt::Own(dir) => dir,
            FilesAt::Shared(placed) if held == Some(FilesHeld::FolderChanged) => {
                if placed == parent {
                    return self.there_already(job_id, ends).await;
                }
                return self
                    .place_held(job_id, &store, FilesAt::Shared(parent), ends, owed)
                    .await;
            }
            FilesAt::Shared(placed) => {
                return self
                    .move_placed(
                        job_id,
                        store,
                        &placed,
                        parent,
                        (made_for.existing(), ends),
                        owed,
                    )
                    .await;
            }
        };
        let current = from
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| ActionError::State(StateFault::DirUnnamed))?;
        let (name, renames) = match &made_for {
            MoveFor::Name(name) => (name.as_str(), true),
            MoveFor::Location | MoveFor::Landing => (current, false),
        };
        if from.above().is_some_and(|at| at == parent) && name == current {
            return self.there_already(job_id, ends).await;
        }
        if renames {
            let to = parent.join(name);
            let (db, files, at) = (self.inner.db.clone(), Arc::clone(&store), to.clone());
            let theirs = tokio::task::spawn_blocking(move || {
                anothers_at(&db, job_id, &names_of(&files), &at)
            })
            .await
            .map_err(|error| ActionError::State(StateFault::RenameEnded(error.into())))?;
            if theirs {
                return self.take_up(job_id, store, &from, to, owed).await;
            }
        }
        if held.is_some() {
            return self
                .place_held(job_id, &store, FilesAt::Own(parent.join(name)), ends, owed)
                .await;
        }
        // A location the torrent's directory cannot be made under is the
        // caller's to fix (qBittorrent `TorrentsController::setLocationAction`
        // answers "Cannot make save path" as a conflict).
        let to = claim_complete_destination_path(&parent, name, job_id, &HashSet::new())
            .await
            .map_err(|error| ActionError::Invalid(InvalidCause::directory(error)))?;
        let started = self
            .with_torrent(job_id, |torrent| {
                if torrent.moving.is_some() {
                    return Err(ActionError::Moving);
                }
                if torrent.removing {
                    return Err(ActionError::Invalid(InvalidCause::BeingRemoved));
                }
                torrent.settle(self.inner.clock.unix_ms());
                torrent.moving = Some(Moving::Dir(to.clone()));
                Ok(())
            })
            .await;
        if let Err(error) = started {
            give_back(&to.to_string(), job_id).await;
            return Err(error);
        }
        // The queue shows the torrent moving (qBittorrent's `moving` state)
        // until `moved` or `move_refused` ends it and the job shows again.
        self.publish_job(job_id).await;
        let destination = (Some(to.to_string()), None);
        if let Err(error) = self.hold_destination(job_id, destination).await {
            self.move_refused(job_id, owed).await;
            give_back(&to.to_string(), job_id).await;
            return Err(ActionError::State(StateFault::MoveUnheld(Box::new(error))));
        }
        #[cfg(any(test, feature = "test-support"))]
        let seams = Arc::clone(&self.inner.holds.seams);
        let db = self.inner.db.clone();
        let kept = self.roots();
        let outcome = tokio::task::spawn_blocking(move || {
            // A folder another torrent has files in stays: the torrent's
            // own files leave it one by one, and those the other lists are
            // copied.
            let left = Left::of(&db, kept.as_ref(), job_id, &store, &to, Existing::Keep)?;
            // Its row follows before any read or write is let through at the
            // new place, and before the runtime could end between the two. A
            // row that cannot be written fails the move, its files put back.
            let record = |to: &Location, carried: Carried| {
                #[cfg(any(test, feature = "test-support"))]
                if seams.move_record_fails.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    return Err(StateError::Database(crate::persistence::StoreFault::injected("refused")));
                }
                db.record_torrent_dir_move(job_id, &to.to_string(), carried, ends, FolderRecord::AsFound)
                    .map(|_| ())
            };
            let dir = left.deletion.dir.as_ref();
            if dir.is_some_and(|dir| left.leaving.stays(&db, job_id, dir)) {
                return left.move_out(job_id, &store, to, |moved| record(&moved.to, moved.carried));
            }
            store.relocate(|dir| {
                // Its marker is made for the folder's path, so the moved
                // folder takes one made for where it went, as the job's own.
                let owned = crate::jobs::working_dir::output_dir_owner(dir)
                    == Some(crate::jobs::working_dir::OutputDirOwner::Job(job_id));
                #[cfg(any(test, feature = "test-support"))]
                let across = seams.move_crosses_disks.swap(false, std::sync::atomic::Ordering::AcqRel);
                #[cfg(any(test, feature = "test-support"))]
                let carried = match across {
                    true => relocate::move_directory_across(dir, &to)?,
                    false => relocate::move_directory(dir, &to)?,
                };
                #[cfg(not(any(test, feature = "test-support")))]
                let carried = relocate::move_directory(dir, &to)?;
                if owned
                    && let Err(error) =
                        crate::jobs::working_dir::mark_weaver_owned_output_dir(&to, job_id)
                {
                    tracing::warn!(job_id = job_id.0, dir = %to, error = %error, "could not mark a torrent's moved folder; the folder stays when it goes");
                }
                if let Err(error) = record(&to, carried) {
                    match relocate::put_directory_back(&to, dir) {
                        Ok(()) => {
                            if owned
                                && let Err(error) =
                                    crate::jobs::working_dir::mark_weaver_owned_output_dir(dir, job_id)
                            {
                                tracing::warn!(job_id = job_id.0, dir = %dir, error = %error, "could not mark a torrent's folder again; the folder stays when it goes");
                            }
                            return Err(MoveError::unrecorded(&to, error));
                        }
                        // It runs where its files are; its row stays behind.
                        Err(stays) => {
                            tracing::warn!(job_id = job_id.0, error = %error, %stays, "could not record a torrent's new directory, nor put it back");
                        }
                    }
                }
                Ok::<_, MoveError>((to.clone(), Moved::of_dir(to, carried)))
            }, |_| false)
            .map_err(NotMoved::from)
        })
        .await
        .unwrap_or_else(|error| {
            Err(NotMoved::from(MoveError {
                path: from,
                source: std::io::Error::other(error),
            }))
        });
        let moved = self.moved(job_id, outcome, false, ends, owed).await;
        self.owe_publish(owed).await;
        moved
    }

    // The torrent's directory becomes `to`, a folder that holds files of its
    // names another torrent has (`anothers_at`), while it has none of its
    // own on disk: nothing on disk moves, and both have those files from
    // here. The directory it had is given back.
    async fn take_up(
        &self,
        job_id: JobId,
        store: Arc<TorrentStore>,
        from: &Location,
        to: Location,
        owed: &mut Owed,
    ) -> Result<(), ActionError> {
        self.with_torrent(job_id, |torrent| {
            if torrent.moving.is_some() {
                return Err(ActionError::Moving);
            }
            if torrent.removing {
                return Err(ActionError::Invalid(InvalidCause::BeingRemoved));
            }
            torrent.settle(self.inner.clock.unix_ms());
            torrent.moving = Some(Moving::Dir(to.clone()));
            Ok(())
        })
        .await?;
        self.publish_job(job_id).await;
        let destination = (Some(to.to_string()), None);
        if let Err(error) = self.hold_destination(job_id, destination).await {
            self.move_refused(job_id, owed).await;
            return Err(ActionError::State(StateFault::RenameUnheld(Box::new(
                error,
            ))));
        }
        let db = self.inner.db.clone();
        let taken = tokio::task::spawn_blocking(move || {
            // Read before its files are held: no rename changes them while
            // it moves.
            let names = names_of(&store);
            store.relocate(
                |_| {
                    if !anothers_at(&db, job_id, &names, &to) {
                        return Err(ActionError::Rename(RenameCause::OnDiskSince.into()));
                    }
                    match db
                        .take_up_torrent_dir(job_id, &to.to_string())
                        .map_err(|error| ActionError::State(state_error(error)))?
                    {
                        PathsWritten::Written => {
                            Ok((to.clone(), Moved::of_dir(to, Carried::Renamed)))
                        }
                        PathsWritten::NoTorrent => Err(ActionError::NotFound(job_id)),
                        PathsWritten::Leaving(_) => {
                            Err(ActionError::Rename(RenameCause::LeavingWithFiles.into()))
                        }
                    }
                },
                |_| false,
            )
        })
        .await
        .unwrap_or_else(|error| Err(ActionError::State(StateFault::RenameEnded(error.into()))));
        let taken = match taken {
            Ok(moved) => {
                let moved = self
                    .moved(job_id, Ok(moved), false, OwedMove::Stays, owed)
                    .await;
                give_back(&from.to_string(), job_id).await;
                moved
            }
            Err(error) => {
                self.move_refused(job_id, owed).await;
                // The place it did not take is let go.
                self.sync_held(job_id).await;
                Err(error)
            }
        };
        self.owe_publish(owed).await;
        taken
    }

    // The torrent is where it was to go, with nothing to move: the move it
    // owed, when this `ends` it, is over.
    async fn there_already(&self, job_id: JobId, ends: OwedMove) -> Result<(), ActionError> {
        match ends {
            OwedMove::Stays => return Ok(()),
            OwedMove::Done => {}
        }
        self.db(move |db| db.set_torrent_move_to(job_id, None))
            .await
            .map_err(|error| ActionError::State(state_error(error)))?;
        self.with_torrent(job_id, |torrent| {
            torrent.landed();
            Ok(())
        })
        .await
    }

    // A torrent held for its files has none to move: its directory's name
    // under the new location becomes its directory, unclaimed and as it is,
    // and its files are looked for there. It runs if they are there and
    // stays held if not; nothing is made or moved at either place
    // (libtorrent `move_storage` passes over a file that is not there,
    // storage_utils.cpp:236-239 at v2.0.15, and qBittorrent
    // `TorrentImpl::handleMoveStorageJobFinished` looks again from the new
    // path, torrentimpl.cpp:2140-2146). One whose folder leads elsewhere stays
    // held there too: where its files were written stays on its row until a
    // recheck.
    async fn place_held(
        &self,
        job_id: JobId,
        store: &Arc<TorrentStore>,
        at: FilesAt,
        ends: OwedMove,
        owed: &mut Owed,
    ) -> Result<(), ActionError> {
        let (to, shared) = match at {
            FilesAt::Own(to) => (to, false),
            FilesAt::Shared(to) => (to, true),
        };
        let dir = to.to_string();
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            if torrent.moving.is_some() {
                return Err(ActionError::Moving);
            }
            if torrent.removing {
                return Err(ActionError::Invalid(InvalidCause::BeingRemoved));
            }
            let held = torrent.files_held();
            let still_held = held.is_some()
                && torrent
                    .store
                    .as_ref()
                    .is_some_and(|held| Arc::ptr_eq(held, store));
            if !still_held {
                return Err(ActionError::Invalid(InvalidCause::FoundWhileMoved));
            }
            let folder = match held {
                Some(FilesHeld::FolderChanged) => FolderRecord::Kept,
                Some(FilesHeld::Missing) | None => FolderRecord::AsFound,
            };
            let (stored, storage) = (dir.clone(), torrent.record.storage_dir.clone());
            let files = Arc::clone(store);
            self.db(move |db| {
                if !shared {
                    return db
                        .record_torrent_dir_move(job_id, &stored, Carried::Renamed, ends, folder)
                        .map(drop);
                }
                let outputs = db.torrent_outputs(job_id)?;
                let names = files.files().names();
                let names: Vec<String> = names.iter().flatten().map(|name| slashed(name)).collect();
                let tops = held_tops(names.iter().chain(&outputs).map(String::as_str));
                db.record_torrent_files_move(
                    job_id,
                    FilesMove {
                        to: &stored,
                        outputs: &outputs,
                        held: &held_of(storage.as_deref(), Some(&stored), tops.as_ref()),
                        checking: files.unvouched(),
                        carried: Carried::Renamed,
                        owed: ends,
                        folder,
                    },
                )
            })
            .await
            .map_err(|error| ActionError::State(state_error(error)))?;
            store.place(to.clone());
            if shared {
                torrent.record.files_dir = Some(dir.clone());
                torrent.record.save_path = Some(dir);
            } else {
                torrent.record.storage_dir = Some(dir);
            }
            match ends {
                OwedMove::Done => torrent.landed(),
                OwedMove::Stays => {}
            }
        }
        self.sync_held(job_id).await;
        if self.look_again(job_id).await {
            self.owe_join(owed, job_id).await;
        }
        self.owe_publish(owed).await;
        Ok(())
    }

    // Move a torrent's files placed in `from`, outside its directory, to
    // `to` (libtorrent `torrent::move_storage` moves every file of a
    // torrent from its save path to the new one), with what unpacking
    // placed beside them, and its row follows in the one write the move
    // itself makes (`move_listed`). A directory claimed for it stays
    // where it was.
    async fn move_placed(
        &self,
        job_id: JobId,
        store: Arc<TorrentStore>,
        from: &Location,
        to: Location,
        (existing, ends): (Existing, OwedMove),
        owed: &mut Owed,
    ) -> Result<(), ActionError> {
        if *from == to {
            return self.there_already(job_id, ends).await;
        }
        // Whether the new place is there is looked at before it is made: a
        // folder this move makes was not there before the torrent.
        let (disk, place) = (Disk::local(), to.clone());
        let to_made = disk.stat_entry(place.clone()).await.is_err();
        // qBittorrent `TorrentsController::setLocationAction` makes the
        // location first, and answers a conflict when it cannot.
        disk.create_dir_all(place)
            .await
            .map_err(|error| ActionError::Invalid(InvalidCause::directory(error.into())))?;
        let storage = self
            .with_torrent(job_id, |torrent| {
                if torrent.moving.is_some() {
                    return Err(ActionError::Moving);
                }
                if torrent.removing {
                    return Err(ActionError::Invalid(InvalidCause::BeingRemoved));
                }
                torrent.settle(self.inner.clock.unix_ms());
                torrent.moving = Some(Moving::Files);
                Ok(torrent.record.storage_dir.clone())
            })
            .await?;
        let claimed = storage.clone();
        // Shown moving until the move ends, as a move of its directory is.
        self.publish_job(job_id).await;
        let destination = (storage, Some(to.to_string()));
        if let Err(error) = self.hold_destination(job_id, destination).await {
            self.move_refused(job_id, owed).await;
            return Err(ActionError::State(StateFault::MoveUnheld(Box::new(error))));
        }
        // A file already there under one of the torrent's names is kept,
        // and the torrent's pieces of it are then not what its files hold.
        // They are forgotten, and its peers let go, before any read is made
        // from the new place: nothing is served from a kept file until the
        // check after the move has passed it (libtorrent closes every
        // connection and forgets every piece on `need_full_check`,
        // `torrent::on_storage_moved` and `torrent::force_recheck`). The
        // session is asked with no lock of the store held.
        let forgot = existing == Existing::Keep && {
            let (files, at) = (Arc::clone(&store), to.clone());
            tokio::task::spawn_blocking(move || {
                files
                    .files()
                    .names()
                    .iter()
                    .flatten()
                    .any(|name| disk.stat_entry_blocking(&at.join(name)).is_ok())
            })
            .await
            .unwrap_or(true)
        };
        if forgot && let Err(error) = self.forget_pieces(job_id).await {
            self.move_refused(job_id, owed).await;
            // The new place, held for the move, is let go.
            self.sync_held(job_id).await;
            return Err(ActionError::State(StateFault::PiecesKept(error.into())));
        }
        #[cfg(any(test, feature = "test-support"))]
        if forgot {
            self.inner.holds.move_forgot.wait().await;
        }
        let from = from.clone();
        let db = self.inner.db.clone();
        let kept = self.roots();
        #[cfg(any(test, feature = "test-support"))]
        let seams = Arc::clone(&self.inner.holds.seams);
        let outcome = tokio::task::spawn_blocking(move || {
            let not_begun = |error| not_begun(&from, error);
            // What the row says unpacking placed, read once.
            let left = Left::of(&db, kept.as_ref(), job_id, &store, &to, existing)?;
            let outputs = &left.outputs;
            // The row lets go of all of it before any file moves, and takes
            // it back in the write that records the move, or that a failed
            // move ends with. One write, whatever the number of files.
            //
            // A crash between this write and that one leaves the row set
            // aside for good; nothing marks the move to undo it at the
            // next start. What it leaves:
            // - What it unpacked is off the row: those files are no longer
            //   the torrent's, wherever the crash left them, and no removal
            //   of it takes them, nor a file someone put at a name they
            //   moved away from.
            // - The row still says the place the files were. Those that
            //   had moved are not there, and show as missing at the next
            //   start, until the operator sets the location to where they
            //   went: the move then keeps them there and checks them.
            // - An unpacking after it numbers its files beside the ones
            //   left, as beside any file it did not place.
            //
            // The saved pieces are marked to be checked with it: a start
            // that follows a run ended mid-move trusts none of them, so a
            // file left at one of the torrent's names that is not its own
            // is checked before any of it is had. The write that ends the
            // move says what holds from then.
            //
            // The store says the same for as long as the move lasts, so a
            // checkpoint written while files are copied says it too, and
            // does not write the pieces as vouched for over this mark.
            let _mid_move = store.mid_move();
            db.set_torrent_made(job_id, &[], true)
                .map_err(not_begun)?;
            #[cfg(any(test, feature = "test-support"))]
            if let Some(meets) = super::locked(&seams.move_begin_meets).take() {
                meets();
            }
            let moving = Listed {
                job_id,
                storage: claimed.as_deref(),
                outputs,
                existing,
                to_made,
                forgot,
                shares: &left.leaving.shares,
            };
            let moved = move_listed(&store, moving, to, |moved| {
                // A file kept there is not the torrent's own: a start
                // before its pieces are forgotten checks them all. The
                // store says so before the row does, so a checkpoint taken
                // from here on writes the same, and none between the row's
                // write and the end of the move vouches for every piece at
                // the new place.
                if !moved.kept.is_empty() {
                    store.unvouch();
                }
                #[cfg(any(test, feature = "test-support"))]
                if let Some(meets) = super::locked(&seams.move_record_meets).take() {
                    meets();
                }
                #[cfg(any(test, feature = "test-support"))]
                if seams.move_record_dies.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    panic!("the run ends here, as a crash would end it");
                }
                #[cfg(any(test, feature = "test-support"))]
                if seams.move_record_fails.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    return Err(StateError::Database(crate::persistence::StoreFault::injected("refused")));
                }
                let recorded = db.record_torrent_files_move(
                    job_id,
                    FilesMove {
                        to: &moved.to.to_string(),
                        outputs: &moved.outputs,
                        held: &moved.held,
                        checking: store.unvouched(),
                        carried: moved.carried,
                        owed: ends,
                        folder: FolderRecord::AsFound,
                    },
                );
                #[cfg(any(test, feature = "test-support"))]
                if let Some(meets) = super::locked(&seams.move_recorded_meets).take() {
                    meets();
                }
                recorded
            });
            let moved = moved.inspect_err(|not_moved| {
                // The row takes back what unpacking placed that is where it
                // was. An output that would not go back is on no row.
                #[cfg(any(test, feature = "test-support"))]
                let refused = seams.move_undo_fails.swap(false, std::sync::atomic::Ordering::AcqRel);
                #[cfg(not(any(test, feature = "test-support")))]
                let refused = false;
                let written = match refused {
                    true => Err(StateError::Database(crate::persistence::StoreFault::injected("refused"))),
                    false => db.set_torrent_made(
                        job_id,
                        &not_moved.outputs,
                        store.unvouched() || !not_moved.stranded.is_empty(),
                    ),
                };
                if let Err(error) = written {
                    // The row stays as the move set it aside: it names
                    // nothing unpacked, now and after a restart.
                    tracing::warn!(job_id = job_id.0, error = %error, "a torrent's failed move could not write back what its unpacking placed; its row names none of it, and a removal leaves it on disk");
                }
            });
            if moved.is_ok() {
                left.leaving.left(job_id, left.deletion);
            }
            moved
        })
        .await
        .unwrap_or_else(|error| {
            Err(NotMoved::from(MoveError {
                path: Location::local(""),
                source: std::io::Error::other(error),
            }))
        });
        let moved = self.moved(job_id, outcome, forgot, ends, owed).await;
        self.owe_publish(owed).await;
        moved
    }

    // The torrent's session forgets every piece of it and lets its peers
    // go, a check under way stopped first, and begins no check: the first
    // half of `check_kept`, for a move about to keep a file. One in no
    // session serves nothing, and forgets its pieces after the move.
    async fn forget_pieces(&self, job_id: JobId) -> Result<(), weaver_torrent::RunFault> {
        let attached = self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .and_then(|torrent| {
                let attached = torrent.attached.as_ref()?;
                Some((Arc::clone(&attached.session), Arc::clone(&attached.handle)))
            });
        match attached {
            Some((session, handle)) => session.forget_for_recheck(&handle).await,
            None => Ok(()),
        }
    }

    /// Check every piece of a torrent again from what the job holds, trusting
    /// nothing saved (libtorrent `torrent::force_recheck`, qBittorrent's
    /// `torrents/recheck`). A running torrent runs again once checked, a
    /// paused one stays paused, and one being checked is left to its check.
    pub async fn recheck(&self, job_id: JobId) -> Result<(), ActionError> {
        if self.recheck_one(job_id).await? {
            self.apply_queue().await;
            self.spawn_attach(job_id).await;
        }
        self.publish().await;
        Ok(())
    }

    /// `recheck` of each torrent in turn, as one unit: one pass of the
    /// queue for those that join a session to be checked, then one publish.
    /// The first refused ends them, as it ended them one at a time: those
    /// before it are checked and those after it are not.
    pub async fn recheck_many(&self, job_ids: &[JobId]) -> super::batch::Outcome {
        let mut outcome = super::batch::Outcome::new();
        let mut attach = Vec::new();
        for &job_id in job_ids {
            match self.recheck_one(job_id).await {
                Ok(joins) => {
                    if joins {
                        attach.push(job_id);
                    }
                    outcome.insert(job_id, Ok(()));
                }
                // One gone since it was named is passed over.
                Err(error @ ActionError::NotFound(_)) => {
                    outcome.insert(job_id, Err(error));
                }
                Err(error) => {
                    outcome.insert(job_id, Err(error));
                    break;
                }
            }
        }
        if !attach.is_empty() {
            self.apply_queue().await;
            for &job_id in &attach {
                self.spawn_attach(job_id).await;
            }
        }
        if outcome.values().any(Result::is_ok) {
            self.publish().await;
        }
        outcome
    }

    // The check of `recheck` begun on one torrent, nothing published, and
    // whether it is one in no session that joins one to be checked: the
    // queue is passed and its session asked for then.
    async fn recheck_one(&self, job_id: JobId) -> Result<bool, ActionError> {
        // A move owns the torrent's files, and its own forgetting and
        // checking of them, until it ends: a recheck asked for meanwhile is
        // refused, seen under the live lock the move began under.
        // Its check is its job's: a job still waiting for the tick is
        // restored first, as a removal restores it. In no session yet, it
        // lets go of every piece and the session it joins checks them all,
        // as one held for its files does below. What that check finds is
        // judged once it ends, as an attached one's is.
        let restored = self.restore_job(job_id).await;
        // One held for its files is in no session: it lets go of the hold and
        // of every piece, and the session it joins checks them all
        // (qBittorrent `TorrentImpl::forceRecheck` clears its missing files,
        // torrentimpl.cpp:1736-1744). So does one whose folder is found here
        // to lead elsewhere by now: none of its run goes on in the new place.
        if restored || self.found_held(job_id).await? {
            self.recheck_anew(job_id).await?;
            // Answered without waiting on its route.
            return Ok(true);
        }
        {
            // Held across the recheck, as the queue holds it across a pause
            // or resume, so neither undoes the other halfway.
            let mut live = self.inner.live.lock().await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            if torrent.moving.is_some() {
                return Err(ActionError::Moving);
            }
            let attached = torrent
                .attached
                .as_ref()
                .ok_or_else(|| ActionError::Invalid(InvalidCause::InNoSession))?;
            attached
                .session
                .force_recheck(&attached.handle)
                .await
                .map_err(|error| ActionError::State(StateFault::Recheck(error.into())))?;
            let (session, handle) = (Arc::clone(&attached.session), Arc::clone(&attached.handle));
            // The check runs its pieces again: a wait for room from before
            // it ends, and a write it refuses holds it anew. What it finds
            // is judged once it ends.
            self.end_disk_room(torrent);
            torrent.check = CheckCause::Asked;
            self.rejudge_after_check(torrent, &session, &handle, OwedLanding::Waits);
        }
        Ok(false)
    }

    // Whether the torrent is held for its files, its folder looked at first:
    // one that leads elsewhere by now leaves its session here.
    async fn found_held(&self, job_id: JobId) -> Result<bool, ActionError> {
        let held = |torrent: &mut super::Live| {
            if torrent.moving.is_some() {
                return Err(ActionError::Moving);
            }
            Ok((torrent.files_held().is_some(), torrent.store.clone()))
        };
        let (found, store) = self.with_torrent(job_id, held).await?;
        let Some(store) = store.filter(|_| !found) else {
            return Ok(found);
        };
        let looking = Arc::clone(&store);
        let looked = tokio::task::spawn_blocking(move || looking.files().folder().check())
            .await
            .map_err(|error| ActionError::State(StateFault::RecheckEnded(error.into())))?;
        if looked.is_err() {
            self.hold_for_folder(job_id, &store).await;
        }
        Ok(self.with_torrent(job_id, held).await?.0)
    }

    // A torrent in no session lets go of every piece and of the hold its
    // files put it under, and its folder is followed from where it leads now,
    // which its row keeps with the mark that its pieces are to be checked. The
    // session it joins checks them all. On a task of its own, as a rename: a
    // request dropped part way leaves it claimed by nothing.
    async fn recheck_anew(&self, job_id: JobId) -> Result<(), ActionError> {
        let work = self.inner.file_work.begin()?;
        let service = self.clone();
        work.run(async move { service.recheck_anew_now(job_id).await })
            .await
            .map_err(|error| ActionError::State(StateFault::RecheckEnded(error.into())))?
    }

    async fn recheck_anew_now(&self, job_id: JobId) -> Result<(), ActionError> {
        let store = self
            .with_torrent(job_id, |torrent| {
                if torrent.moving.is_some() {
                    return Err(ActionError::Moving);
                }
                torrent.moving = Some(Moving::Recheck);
                Ok(torrent.store.clone())
            })
            .await?;
        let followed = match store.clone() {
            None => Ok(()),
            Some(store) => {
                let db = self.inner.db.clone();
                tokio::task::spawn_blocking(move || {
                    store.follow_anew(|leads| {
                        let leads = leads.map(ToString::to_string);
                        db.record_torrent_recheck(job_id, leads.as_deref())
                    })
                })
                .await
                .map_err(|error| ActionError::State(StateFault::RecheckEnded(error.into())))
                .and_then(|kept| kept.map_err(|error| ActionError::State(state_error(error))))
            }
        };
        let ended = self
            .with_torrent(job_id, |torrent| {
                // Its pieces are forgotten however it ended.
                if let Some(store) = &store {
                    torrent.hold(store.file_have());
                    torrent.check_owed = true;
                    torrent.check = CheckCause::Asked;
                }
                if followed.is_ok() {
                    torrent.files_missing = false;
                    torrent.folder_said = false;
                    torrent.record.seed_mode = false;
                    torrent.seed_verified = 0;
                }
                Ok(())
            })
            .await;
        self.end_moving(job_id, false, &mut Owed::new(Shown::Now))
            .await;
        followed.and(ended)
    }

    // A move refused before any file moved: the torrent is as it was, and
    // an unpacking that waited on the move goes on.
    async fn move_refused(&self, job_id: JobId, owed: &mut Owed) {
        self.end_moving(job_id, true, owed).await;
        // It no longer shows moving.
        self.publish_job(job_id).await;
    }

    // The torrent is no longer moving, its times settled first when
    // `settle`. A start of its run left for the end of the move
    // (`Live::start_waits_on_move`) is made now, by one pass over the
    // queue; a move that held none makes no pass. A landing that found the
    // move under way begins now.
    // A rename of the torrent's files ended (`Moving::Rename`), as a move
    // of one torrent ends.
    pub(super) async fn end_renaming(&self, job_id: JobId) {
        let mut owed = Owed::new(Shown::Now);
        self.end_moving(job_id, true, &mut owed).await;
    }

    async fn end_moving(&self, job_id: JobId, settle: bool, owed: &mut Owed) {
        let (held, landing) = self
            .with_torrent(job_id, |torrent| {
                if settle {
                    torrent.settle(self.inner.clock.unix_ms());
                }
                torrent.moving = None;
                Ok((
                    std::mem::take(&mut torrent.start_held),
                    torrent.landing_held.take(),
                ))
            })
            .await
            .unwrap_or_default();
        self.inner.signal.mark(job_id);
        if held {
            self.owe_pass(owed).await;
        }
        if let Some(landing) = landing {
            self.land_held(job_id, landing).await;
        }
    }

    // The torrent's files moved, or could not: the record follows a move
    // onto the row the move wrote already, the move it owed over when this
    // `ends` it, and a failed one gives its claim back and leaves the
    // torrent where it was. Files placed outside its directory take their
    // save path and their directory with them; a file already where one of
    // them went was kept, which the outcome says. A failed move says why.
    async fn moved(
        &self,
        job_id: JobId,
        outcome: Result<Moved, NotMoved>,
        forgot: bool,
        ends: OwedMove,
        owed: &mut Owed,
    ) -> Result<(), ActionError> {
        let (moving, store, handle) = self
            .with_torrent(job_id, |torrent| {
                torrent.settle(self.inner.clock.unix_ms());
                Ok((
                    torrent.moving.clone(),
                    torrent.store.clone(),
                    torrent
                        .attached
                        .as_ref()
                        .map(|attached| Arc::clone(&attached.handle)),
                ))
            })
            .await
            .unwrap_or((None, None, None));
        // The torrent stays moving until the check of what the move left
        // has forgotten its pieces (`move_over`): a recheck asked for
        // before then is refused, as during the move, so none runs on
        // files the move's own check is about to forget, and a tracker
        // hears one `stopped` and one `started` of it, not two.
        match outcome {
            Ok(moved) => {
                // A torrent running reads its files on the turns of the
                // volume they moved to from now on, its connections too.
                if let Some(handle) = &handle {
                    handle.files_moved();
                }
                let kept_existing = !moved.kept.is_empty();
                let carried = moved.carried;
                let to = moved.to.to_string();
                let files = matches!(moving, Some(Moving::Files));
                let look = 'look: {
                    self.ensure(&[job_id]).await;
                    let mut live = self.inner.live.lock().await;
                    let Some(torrent) = live.get_mut(&job_id) else {
                        break 'look None;
                    };
                    // Asked again of the row as it is now: an answer from
                    // before it was written missed who came to its new place
                    // meanwhile.
                    if let Some(store) = &torrent.store {
                        store.listers_anew();
                    }
                    if files {
                        torrent.record.files_dir = Some(to.clone());
                        torrent.record.save_path = Some(to.clone());
                    } else {
                        torrent.record.storage_dir = Some(to.clone());
                    }
                    match ends {
                        OwedMove::Done => torrent.landed(),
                        OwedMove::Stays => {}
                    }
                    if carried == Carried::Copied
                        && let Some(placed) = &mut torrent.record.cross_seed
                        && matches!(placed.link, Some(LinkKind::HardLinked | LinkKind::InPlace))
                    {
                        placed.link = Some(LinkKind::Copied);
                        if let Some(store) = &torrent.store {
                            store.set_policy(WritePolicy::of(Some(placed)));
                        }
                    }
                    // Its pieces land on the disk of its new folder,
                    // looked up now: none is let through until then.
                    // A look out takes the new folder at its end; a
                    // torrent listed to look again is looked up now.
                    let dir = files_dir(torrent);
                    let look = torrent.intake.clone().filter(|intake| {
                        intake.room().aim(&dir) && {
                            locked(&self.inner.relook).jobs.remove(&job_id);
                            intake.room().begin_placing()
                        }
                    });
                    look.map(|intake| (intake, dir))
                };
                if let Some((intake, dir)) = look {
                    self.owe_place(owed, job_id, intake, dir);
                }
                self.sync_held(job_id).await;
                if files
                    && (kept_existing || forgot)
                    && let Some(store) = &store
                {
                    self.check_kept(job_id, store).await;
                }
                self.move_over(job_id, owed).await;
                // A move looks again for files that were missing
                // (qBittorrent `TorrentImpl::handleMoveStorageJobFinished`,
                // torrentimpl.cpp:2140-2146).
                if self.look_again(job_id).await {
                    self.owe_join(owed, job_id).await;
                }
                Ok(())
            }
            Err(NotMoved {
                error, stranded, ..
            }) => {
                tracing::warn!(job_id = job_id.0, error = %error, "a torrent's move failed; it stays where it was");
                if let Some(Moving::Dir(claimed)) = moving {
                    give_back(&claimed.to_string(), job_id).await;
                }
                if !stranded.is_empty() {
                    tracing::warn!(job_id = job_id.0, files = ?stranded, "files of a torrent could not be put back after its failed move: their names were taken meanwhile. What is at those names is not the torrent's; it is kept, and the torrent is checked again");
                }
                // What it holds is written again from its row: the place
                // it did not move to is let go, and so is the name of an
                // unpacked file that could not be put back.
                self.sync_held(job_id).await;
                // Its pieces were forgotten for the move, or a file at one
                // of its names is not its own now: they are checked where
                // its files stayed, every one forgotten first, so nothing
                // of a file that is not its own is served as had.
                //
                // So are those of a store that vouches for none: a move
                // that kept a file there said so before its row's write
                // was refused, and its own files went back. Checked now,
                // once, it vouches again; left, every checkpoint of the
                // run would say to check them all at the next start.
                if let Some(store) = &store
                    && (forgot || !stranded.is_empty() || store.unvouched())
                {
                    self.check_kept(job_id, store).await;
                }
                self.move_over(job_id, owed).await;
                Err(ActionError::State(StateFault::MoveFailed(error.into())))
            }
        }
    }

    // The move ended, its check begun where it owed one: the torrent is no
    // longer moving, and an unpacking that waited on the move places its
    // files now.
    async fn move_over(&self, job_id: JobId, owed: &mut Owed) {
        self.end_moving(job_id, false, owed).await;
    }

    // A move kept a file already at the torrent's new place, so its files
    // there are not all its own: every piece is checked again (libtorrent
    // `torrent::on_storage_moved` rechecks on `need_full_check`). A torrent
    // in no session forgets its pieces instead, and the session it next
    // joins checks them, as it checks any torrent whose store vouches for
    // nothing.
    async fn check_kept(&self, job_id: JobId, store: &Arc<TorrentStore>) {
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.move_check.wait().await;
        let attached = self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .and_then(|torrent| {
                let attached = torrent.attached.as_ref()?;
                Some((Arc::clone(&attached.session), Arc::clone(&attached.handle)))
            });
        #[cfg(any(test, feature = "test-support"))]
        let attached = match self
            .inner
            .holds
            .seams
            .move_check_fails
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            true => {
                tracing::warn!(
                    job_id = job_id.0,
                    "the check after a move is refused by its test"
                );
                return;
            }
            false => attached,
        };
        let checked = match attached {
            // A check under way read some of the files where they were: it
            // is stopped and begun again, so no piece it passed there
            // stays had for a file kept here.
            //
            // Its files are read again only once every piece is forgotten,
            // where the store forgets them (`TorrentStore::checking`): a
            // move that left a file among them that is not its own shut
            // them, and until here no read was made of them. The check
            // that follows is the first.
            Some((session, handle)) => {
                let checked = match session.forget_for_recheck(&handle).await {
                    Ok(()) => session.start_check(&handle),
                    Err(error) => Err(error),
                };
                // The check runs its pieces again: a wait for room from
                // before it ends, as a recheck asked for ends it, and what
                // it finds is judged once it ends.
                if let Some(torrent) = self.inner.live.lock().await.get_mut(&job_id) {
                    self.end_disk_room(torrent);
                    if checked.is_ok() {
                        self.rejudge_after_check(torrent, &session, &handle, OwedLanding::Waits);
                    }
                }
                checked.map_err(|fault| StateFault::Recheck(fault.into()))
            }
            None => Pieces::checking(&**store)
                .map(|_| ())
                .map_err(|error| StateFault::StoreRecheck(error.into())),
        };
        if let Err(error) = checked {
            tracing::warn!(job_id = job_id.0, error = %error, "could not check a torrent again after its move kept files there; its files stay unread until a recheck, a restart or a new session forgets its pieces and checks them");
        }
    }

    // A pass of the queue a move asks for: made now, or owed to the end of
    // its batch.
    async fn owe_pass(&self, owed: &mut Owed) {
        match owed.shown {
            Shown::Now => self.apply_queue().await,
            Shown::ByBatch => owed.pass = true,
        }
    }

    // A pass of the queue, and then the session joined, for a torrent a
    // move let go: made now, or owed to the end of its batch.
    async fn owe_join(&self, owed: &mut Owed, job_id: JobId) {
        match owed.shown {
            Shown::Now => {
                self.apply_queue().await;
                self.spawn_attach(job_id).await;
            }
            Shown::ByBatch => {
                owed.pass = true;
                owed.attach.push(job_id);
            }
        }
    }

    // The look for the disk of a moved torrent's new folder, which asks
    // for a pass once it found it: begun now, or at the end of its batch,
    // so that the moves of a batch ask for one pass, not one each. Its
    // pieces wait for the look either way (`begin_placing`).
    fn owe_place(
        &self,
        owed: &mut Owed,
        job_id: JobId,
        intake: Arc<crate::torrents::intake::Intake>,
        dir: Location,
    ) {
        match owed.shown {
            Shown::Now => self.spawn_place(job_id, &intake, dir, false),
            Shown::ByBatch => owed.places.push((job_id, intake, dir)),
        }
    }

    // The publish a move ends with: made now, or owed to the end of its
    // batch.
    async fn owe_publish(&self, owed: &mut Owed) {
        match owed.shown {
            Shown::Now => self.publish().await,
            Shown::ByBatch => owed.publish = true,
        }
    }

    // What a batch of moves owes, paid once: the looks for their new disks,
    // one pass, the sessions joined in the order the moves let them go, and
    // one publish.
    async fn pay(&self, owed: Owed) {
        // The looks ask one pass between them, as the last ends. Ended
        // already, they take the pass made here; those still out ask theirs
        // as the last of them ends.
        let batch = (!owed.places.is_empty()).then(|| super::disk_room::PlaceBatch::new(self));
        for (job_id, intake, dir) in owed.places {
            self.spawn_place_in(job_id, &intake, dir, false, batch.as_ref());
        }
        let placed = batch
            .and_then(|batch| Arc::try_unwrap(batch).ok())
            .is_some_and(super::disk_room::PlaceBatch::take_placed);
        if owed.pass {
            self.apply_queue().await;
        }
        for job_id in owed.attach {
            self.spawn_attach(job_id).await;
        }
        // The pass the looks asked, made here as the settle makes it: the
        // queue's turns, then picking for every torrent.
        if placed {
            self.apply_queue_and_picking().await;
        }
        if owed.publish || placed {
            self.publish().await;
        }
    }
}

// What a move of a torrent's files is made for.
#[derive(Debug, Clone, PartialEq, Eq)]
enum MoveFor {
    // A location asked for.
    Location,
    // Its folder's new name, where it is.
    Name(String),
    // Its save folder, owed to it since it completed in its download folder.
    Landing,
}

impl MoveFor {
    // What a file already where one of the torrent's goes meets.
    fn existing(&self) -> Existing {
        match self {
            Self::Location | Self::Name(_) => Existing::Keep,
            Self::Landing => Existing::Replace,
        }
    }
}

// The folder a torrent's files are in.
enum FilesAt {
    // Its own, which moves with them.
    Own(Location),
    // One it shares, which they leave.
    Shared(Location),
}

// What a move asked of a torrent comes to.
enum Asked {
    // Its files move from there now, and the folder it downloaded in goes
    // once they have, when this is the move it owes.
    Moves(MovedFrom, Option<String>),
    // It is still downloading where it is not to stay: the location is
    // where it moves once complete (`land_under`).
    LandsThere,
}

// The files of a torrent about to move, where they are.
struct MovedFrom {
    store: Arc<TorrentStore>,
    from: FilesAt,
    // Why it is held for them.
    held: Option<FilesHeld>,
    // What the move makes of the one the torrent owes.
    ends: OwedMove,
}

// What the moves of a batch leave owed to the queue and to its readers. A
// move of one torrent (`Shown::Now`) owes nothing: it paid as it went.
struct Owed {
    shown: Shown,
    pass: bool,
    attach: Vec<JobId>,
    places: Vec<(JobId, Arc<crate::torrents::intake::Intake>, Location)>,
    publish: bool,
}

impl Owed {
    fn new(shown: Shown) -> Self {
        Self {
            shown,
            pass: false,
            attach: Vec::new(),
            places: Vec::new(),
            publish: false,
        }
    }
}

// What a torrent's move takes.
#[derive(Debug, Clone)]
pub enum Moving {
    // Its directory, to the directory claimed for it.
    Dir(Location),
    // Its files placed outside its directory.
    Files,
    // What its unpacking made, going beside its files.
    Outputs,
    // Its files, to the names an operator gave them, under the folder they
    // are in.
    Rename,
    // None: every piece of it is forgotten, to be checked from the folder its
    // files are in as it leads now.
    Recheck,
}

// What a move of a torrent's files came to.
#[derive(Debug, PartialEq)]
pub(in crate::torrents) struct Moved {
    // Where its files are now.
    pub(in crate::torrents) to: Location,
    // Its own files, as its metainfo names them, that did not move: a file
    // already at the new place was kept in place of each.
    pub(in crate::torrents) kept: Vec<String>,
    // What unpacking placed, under the names the move left them at.
    pub(in crate::torrents) outputs: Vec<String>,
    // What the torrent holds from now on.
    pub(in crate::torrents) held: Vec<String>,
    // Whether its files are still those that were there.
    pub(in crate::torrents) carried: Carried,
}

// A move of a torrent's files that failed, with what it had moved put back.
#[derive(Debug)]
pub(in crate::torrents) struct NotMoved {
    pub(in crate::torrents) error: MoveError,
    // The torrent's own files, as its metainfo names them, that would not go
    // back: something took each one's name where it was. Each stays at the
    // new place, and the file at its old name is not the torrent's.
    pub(in crate::torrents) stranded: Vec<String>,
    // What unpacking placed that is where it was, as the row named it. One
    // that would not go back is not among them: it stays at the new place,
    // on no row.
    pub(in crate::torrents) outputs: Vec<String>,
}

impl From<MoveError> for NotMoved {
    fn from(error: MoveError) -> Self {
        Self {
            error,
            stranded: Vec::new(),
            outputs: Vec::new(),
        }
    }
}

// `names` with `more`, each once, sorted.
fn with(names: &[String], more: impl IntoIterator<Item = String>) -> Vec<String> {
    let all: std::collections::BTreeSet<String> = names.iter().cloned().chain(more).collect();
    all.into_iter().collect()
}

impl Moved {
    // A move of its whole directory, which meets no file.
    fn of_dir(to: Location, carried: Carried) -> Self {
        Self {
            to,
            carried,
            kept: Vec::new(),
            outputs: Vec::new(),
            held: Vec::new(),
        }
    }
}

// A torrent's files as a look at another folder for them takes them.
struct Names {
    dir: Location,
    names: Arc<Vec<Option<PathBuf>>>,
}

fn names_of(store: &TorrentStore) -> Names {
    let files = store.files();
    Names {
        dir: files.dir(),
        names: files.names(),
    }
}

// Whether files of the torrent's names are at `to`, all of them another
// torrent's, while the torrent itself has nothing on disk where it is: its
// folder may then become `to` with nothing moved. False when it is not
// known. Reads the database and the filesystem: for a thread that may block.
fn anothers_at(db: &crate::Database, job_id: JobId, files: &Names, to: &Location) -> bool {
    let there = |path: &Location| Disk::local().stat_entry_blocking(path).ok();
    if !there(to).is_some_and(|to| to.is_folder())
        || !db
            .torrent_outputs(job_id)
            .is_ok_and(|outputs| outputs.is_empty())
    {
        return false;
    }
    let mut links = Links::under(to);
    let mut paths = Vec::new();
    for name in files.names.iter().flatten() {
        if there(&files.dir.join(name)).is_some() {
            return false;
        }
        let path = to.join(name);
        if links.above(&path) {
            return false;
        }
        if let Some(at) = there(&path) {
            if !at.is_plain_file() {
                return false;
            }
            paths.push(path);
        }
    }
    if paths.is_empty() {
        return false;
    }
    match shared_paths(db, job_id, to, &paths) {
        Ok(theirs) => (0..paths.len()).all(|at| theirs.confirmed(at)),
        Err(doubt) => {
            tracing::warn!(job_id = job_id.0, %doubt, "a torrent's folder does not become one with files of its names: whether another torrent has them is not known");
            false
        }
    }
}

fn not_begun(at: &Location, error: StateError) -> NotMoved {
    NotMoved::from(MoveError {
        path: at.clone(),
        source: std::io::Error::other(OutputsUnread(error)),
    })
}

// Why a move did not begin: the database did not give what the torrent
// made, or did not take what of it was set aside.
#[derive(Debug, thiserror::Error)]
#[error("what the torrent made could not be read or set aside ({0})")]
struct OutputsUnread(StateError);

// What a torrent about to move has where it is, and what of it another
// lists.
struct Left {
    // What unpacking placed, as its row says.
    outputs: Vec<String>,
    // What the torrent would delete there.
    deletion: Deletion,
    leaving: Leaving,
}

impl Left {
    // For a move of the torrent's files to `to`. Reads the database and the
    // filesystem: for a thread that may block.
    fn of(
        db: &crate::Database,
        roots: Roots<'_>,
        job_id: JobId,
        store: &TorrentStore,
        to: &Location,
        existing: Existing,
    ) -> Result<Self, NotMoved> {
        let files = store.files();
        let dir = files.dir();
        let outputs = db
            .torrent_outputs(job_id)
            .map_err(|error| not_begun(&dir, error))?;
        let listed = files
            .names()
            .iter()
            .flatten()
            .map(|name| dir.join(name))
            .chain(outputs.iter().map(|output| dir.join(output)))
            .collect();
        let leaving = Leaving::of(
            db,
            roots,
            job_id,
            &dir,
            listed,
            to,
            existing == Existing::Replace,
        );
        // The folder counts as the torrent's own by its marker alone.
        let deletion = deletion(files, &outputs, FilesFolder::Shared { claimed: Some(dir) });
        Ok(Self {
            outputs,
            deletion,
            leaving,
        })
    }

    // The torrent's files and outputs moved to `to`, the folder claimed for
    // them, out of a folder of its own that stays for another torrent's,
    // and written to its row by `record`.
    fn move_out(
        self,
        job_id: JobId,
        store: &TorrentStore,
        to: Location,
        record: impl FnOnce(&Moved) -> Result<(), StateError>,
    ) -> Result<Moved, NotMoved> {
        let storage = to.to_string();
        let moving = Listed {
            job_id,
            storage: Some(&storage),
            outputs: &self.outputs,
            existing: Existing::Keep,
            to_made: true,
            forgot: false,
            shares: &self.leaving.shares,
        };
        let moved = move_listed(store, moving, to, record)?;
        if let Err(error) =
            crate::jobs::working_dir::mark_weaver_owned_output_dir(&moved.to, job_id)
        {
            tracing::warn!(job_id = job_id.0, dir = %moved.to, error = %error, "could not mark a torrent's moved folder; the folder stays when it goes");
        }
        self.leaving.left(job_id, self.deletion);
        Ok(moved)
    }
}

// The torrent a move of placed files is for.
pub(in crate::torrents) struct Listed<'a> {
    pub(in crate::torrents) job_id: JobId,
    // The folder claimed for it, if one was, which stays where it is.
    pub(in crate::torrents) storage: Option<&'a str>,
    // What unpacking placed beside its files, as its row names them.
    pub(in crate::torrents) outputs: &'a [String],
    // What a file already where one of the torrent's own goes meets.
    pub(in crate::torrents) existing: Existing,
    // Whether the new place was made for this move, not there before it.
    pub(in crate::torrents) to_made: bool,
    // Whether the torrent forgot its pieces for this move. One that did
    // not, and ends with a file among its own that is not its own (kept at
    // the new place, or in the place of one that would not go back), comes
    // out with its files shut to reads until it has (`Files::relocate`).
    pub(in crate::torrents) forgot: bool,
    // What of it, and of what is at the new place, another torrent lists:
    // copied and left where it is, and never replaced.
    pub(in crate::torrents) shares: &'a Shares,
}

// The torrent's listed files and what unpacking put beside them, moved to
// `to` under the lock no read or write gets past, and read and written
// there from then on.
//
// The two move by different rules. The torrent's own files move as
// libtorrent moves them: a file already at one's place is kept or replaced
// as `existing` says. What unpacking placed is not the torrent's to stand
// in for: each moves by the never-replacing move its placing used, to the
// next numbered name when its own is taken (`tee::move_outputs`), so a file
// someone else has at the new place is never replaced, and never becomes
// one the torrent's row names.
//
// What unpacking placed in the way of one of the torrent's own files (at
// the very name that file moves to, as a move into a folder of the
// torrent's can have it) moves first, out of its way, so the torrent's file
// neither replaces it nor is taken for a file kept there; the rest move
// after the torrent's own. One in the way that finds its own new name still
// held by a file of the torrent's yet to move takes the next number.
//
// `record` writes the move to the torrent's row, the folder, the outputs'
// names there and what it holds in one write, before any read or write is
// let through at the new place. A move that fails, of a file or of that
// write, puts back every file it moved, the last moved first, each by a
// move that never replaces, and leaves the torrent and its row where they
// were; a folder that was at the new place before the move stays. A file
// that will not go back, its old name taken meanwhile, stays where the move
// put it, and the failure names it (`NotMoved`).
pub(in crate::torrents) fn move_listed(
    store: &TorrentStore,
    moving: Listed<'_>,
    to: Location,
    record: impl FnOnce(&Moved) -> Result<(), StateError>,
) -> Result<Moved, NotMoved> {
    let names: Vec<PathBuf> = store.files().names().iter().flatten().cloned().collect();
    let named: Vec<String> = names
        .iter()
        .map(|name| name.to_string_lossy().into_owned())
        .collect();
    // Each file's metainfo name, in the order of `names`: padding has
    // neither.
    let originals: Vec<String> = store
        .files()
        .originals()
        .iter()
        .flatten()
        .map(|name| name.to_string_lossy().into_owned())
        .collect();
    let forgot = moving.forgot;
    let shut = |ended: Result<&Moved, &NotMoved>| {
        !forgot
            && match ended {
                Ok(moved) => !moved.kept.is_empty(),
                Err(not_moved) => !not_moved.stranded.is_empty(),
            }
    };
    let moved = |dir: &Location| {
        // What is at the new place before any file of the torrent's is,
        // and before any folder is made there for one.
        let mut dirs = files::folders_there(&to, &named);
        if moving.to_made {
            dirs.retain(|folder| !folder.is_empty());
        }
        let moves: Vec<(Location, Location)> = names
            .iter()
            .map(|name| (dir.join(name), to.join(name)))
            .collect();
        let targets: HashSet<String> = moves
            .iter()
            .map(|(_, target)| relocate::place_key(target))
            .collect();
        let in_way = |source: &Location| targets.contains(&relocate::place_key(source));
        let job_moves = JobMoves::of(moving.job_id.0);
        let shares = moving.shares;
        let move_file = |from: Under<'_>, to: Under<'_>| match shares.copied.contains(from.1) {
            true => job_moves.copy_file(from, to),
            false => job_moves.move_file(from, to),
        };
        // One copied is still where it was, and its copy goes.
        let move_back = |from: Under<'_>, to: Under<'_>| {
            let stayed =
                shares.copied.contains(to.1) && Disk::local().stat_entry_blocking(to.1).is_ok();
            match stayed {
                true => job_moves.remove_file(from),
                false => job_moves.move_file(from, to),
            }
        };
        let own: HashSet<PathBuf> = names.iter().cloned().collect();
        let move_outputs = |only: &dyn Fn(&Location) -> bool| {
            crate::torrents::tee::move_outputs(dir, &to, &own, moving.outputs, only, move_file)
        };

        let mut first = move_outputs(&in_way);
        let (mut listed, mut rest, mut stranded) = (None, None, Vec::new());
        let mut failed = first.failed.take();
        if failed.is_none() {
            match relocate::move_files(&job_moves, dir, &moves, moving.existing, shares) {
                Ok(moved) => listed = Some(moved),
                Err(error) => {
                    stranded = error.stranded;
                    failed = Some(error.error);
                }
            }
        }
        if failed.is_none() {
            let mut placed = move_outputs(&|source| !in_way(source));
            failed = placed.failed.take();
            rest = Some(placed);
        }
        // The folders at the new place that were there before the move.
        let found = first
            .there
            .iter()
            .chain(rest.iter().flat_map(|rest| &rest.there));
        let found: Vec<String> = found
            .map(|folder| folder.to_string_lossy().into_owned())
            .collect();
        let dirs = with(&dirs, found);
        let ended = match failed {
            Some(error) => Err(error),
            None => {
                // The outputs under the names they are at now, in the
                // order the row had them.
                let now: HashMap<&Location, &String> = first
                    .sources()
                    .zip(&first.names)
                    .chain(rest.iter().flat_map(|rest| rest.sources().zip(&rest.names)))
                    .collect();
                let outputs: Vec<String> = moving
                    .outputs
                    .iter()
                    .filter_map(|output| now.get(&dir.join(output)).copied().cloned())
                    .collect();
                let tops = held_tops(named.iter().chain(&outputs).map(String::as_str));
                let kept = listed.as_ref().map_or(&[][..], |listed| &listed.kept);
                let moved = Moved {
                    to: to.clone(),
                    kept: kept.iter().map(|at| originals[*at].clone()).collect(),
                    outputs,
                    held: held_of(moving.storage, Some(&to.to_string()), tops.as_ref()),
                    carried: listed
                        .as_ref()
                        .map(|listed| listed.carried)
                        .unwrap_or_default(),
                };
                record(&moved)
                    .map(|()| moved)
                    .map_err(|error| MoveError::unrecorded(&to, error))
            }
        };
        match ended {
            Ok(moved) => {
                // The folders the outputs left empty go, as those the
                // torrent's own files left did.
                job_moves.let_go();
                let left = first.sources().chain(rest.iter().flat_map(Placed::sources));
                relocate::remove_emptied(dir, left, &moving.shares.folders);
                Ok((to.clone(), moved))
            }
            Err(error) => {
                // The last moved first, each by the move that brought it:
                // the outputs that moved after the torrent's own files,
                // those files, then the outputs that moved out of their
                // way. The folders made for them at the new place go when
                // that leaves them empty.
                let there: HashSet<Location> = dirs.iter().map(|folder| to.join(folder)).collect();
                let mut stayed = HashSet::new();
                let mut back = |outputs: Placed| {
                    let made: Vec<Location> = outputs.targets().cloned().collect();
                    stayed.extend(
                        outputs
                            .put_back(move_back)
                            .into_iter()
                            .map(|(from, _)| from),
                    );
                    job_moves.let_go();
                    relocate::remove_emptied_but(&to, made.iter(), &there);
                };
                if let Some(rest) = rest {
                    back(rest);
                }
                if let Some(listed) = listed {
                    stranded.extend(listed.put_back(&to, &moves, &there));
                }
                back(first);
                Err(NotMoved {
                    error,
                    stranded: stranded.iter().map(|at| originals[*at].clone()).collect(),
                    outputs: moving
                        .outputs
                        .iter()
                        .filter(|output| !stayed.contains(&dir.join(output)))
                        .cloned()
                        .collect(),
                })
            }
        }
    };
    store.relocate(moved, shut)
}
