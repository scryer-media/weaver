// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{collections::HashSet, path::Path, sync::Arc};

use crate::{
    FileInfos, RunFault,
    api::TorrentIdOrHash,
    limits::LimitsConfig,
    piece_priority::FilePriority,
    storage::TorrentStorage,
    torrent_state::{ManagedTorrentHandle, ManagedTorrentState},
};
use anyhow::Context;
use tracing::{debug, error, info, warn};

use super::{Session, TorrentId};

impl Session {
    pub async fn delete(&self, id: TorrentIdOrHash, delete_files: bool) -> anyhow::Result<()> {
        let id = match id {
            TorrentIdOrHash::Id(id) => id,
            TorrentIdOrHash::Hash(h) => self
                .db
                .read()
                .by_hash(h)
                .map(|(id, _)| id)
                .context(NoTorrent::Hash)?,
        };
        // Every torrent is added with its metadata, and nothing takes it
        // away. Read before the torrent leaves the session, so an error
        // here would leave it in it whole.
        let metadata = self
            .get(TorrentIdOrHash::Id(id))
            .context(NoTorrent::Id { id })?
            .metadata
            .load_full()
            .ok_or(crate::Error::BugNoMetadata)?;
        let removed = self
            .db
            .write()
            .remove_torrent(id)
            .context(NoTorrent::Id { id })?;

        if let Err(e) = removed.pause() {
            debug!("error pausing torrent before deletion: {e:#}")
        }
        // A tracker task held for its first run stops with it.
        drop(removed.shared.held_trackers.lock().take());

        let storage = removed
            .with_state_mut(|s| match s.take() {
                ManagedTorrentState::Initializing(p) => p.files.take().ok().map(Into::into),
                ManagedTorrentState::Paused(p) => Some(p.files),
                ManagedTorrentState::Live(l) => l
                    .pause()
                    // inspect_err not available in 1.75
                    .map_err(|e| {
                        warn!(?id, "error pausing torrent: {e:#}");
                        e
                    })
                    .ok()
                    .map(|p| p.files),
                _ => None,
            })
            .map(Ok)
            .unwrap_or_else(|| {
                removed
                    .shared
                    .storage_factory
                    .create(removed.shared(), &metadata)
                    .map(Into::into)
            });

        if let Some(p) = self.persistence.as_ref() {
            if let Err(e) = p.delete(id).await {
                error!(
                    ?id,
                    "error deleting torrent from persistence database: {e:#}"
                );
            } else {
                debug!(?id, "deleted torrent from persistence database")
            }
        }

        match (storage, delete_files) {
            (Err(e), true) => return Err(e).context("torrent deleted, but could not delete files"),
            (Ok(storage), true) => {
                debug!("will delete files");
                remove_files_and_dirs(&metadata.file_infos, &*storage);
                if removed.shared().options.output_folder != self.output_folder
                    && let Err(e) = storage.remove_directory_if_empty(Path::new(""))
                {
                    warn!(
                        ?id,
                        "error removing {:?}: {e:#}",
                        removed.shared().options.output_folder
                    )
                }
            }
            (_, false) => {
                debug!("not deleting files")
            }
        };

        info!(id, "deleted torrent");
        Ok(())
    }

    async fn try_update_persistence_metadata(&self, handle: &ManagedTorrentHandle) {
        if let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.update_metadata(handle.id(), handle).await
        {
            warn!(storage=?p, error=?e, "error updating metadata")
        }
    }

    pub async fn pause(&self, handle: &ManagedTorrentHandle) -> Result<(), RunFault> {
        handle.pause()?;
        // Paused by the operator, not removed or stopped: the storage writes
        // out the pieces it holds in memory unfinished, and gives back their
        // room, so a paused torrent holds none.
        handle.with_state(|state| {
            if let ManagedTorrentState::Paused(paused) = state {
                paused.files.on_paused();
            }
        });
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub async fn unpause(self: &Arc<Self>, handle: &ManagedTorrentHandle) -> Result<(), RunFault> {
        handle.start(false)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    /// Forget every piece of the torrent and check them all again, trusting
    /// no checkpoint or saved state (libtorrent `torrent::force_recheck`).
    /// A running torrent runs again once checked; a paused one stays paused.
    /// Nothing happens while it is being checked already.
    pub async fn force_recheck(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
    ) -> Result<(), RunFault> {
        handle.recheck()?;
        self.start_check(handle)
    }

    /// The first half of [`Self::restart_check`]: every piece of the
    /// torrent forgotten and its peers gone, with no check begun
    /// ([`crate::ManagedTorrent::forget_for_recheck`]). For files about to
    /// change under it: nothing of them is served until
    /// [`Self::restart_check`] has checked them.
    pub async fn forget_for_recheck(&self, handle: &ManagedTorrentHandle) -> Result<(), RunFault> {
        handle.forget_for_recheck().await
    }

    /// [`Self::force_recheck`] for files that changed under the torrent: a
    /// check under way is stopped and begun again, so no piece it passed
    /// from the files as they were stays had.
    pub async fn restart_check(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
    ) -> Result<(), RunFault> {
        handle.forget_for_recheck().await?;
        self.start_check(handle)
    }

    /// The check a torrent that forgot its pieces
    /// ([`Self::forget_for_recheck`]) is left to make, begun: a running
    /// torrent runs again once checked, a paused one stays paused.
    pub fn start_check(self: &Arc<Self>, handle: &ManagedTorrentHandle) -> Result<(), RunFault> {
        handle.start(handle.is_paused())
    }

    /// [`ManagedTorrent::set_file_priorities`], and the session's saved
    /// state follows.
    pub async fn set_file_priorities(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        priorities: &[(usize, FilePriority)],
    ) -> anyhow::Result<()> {
        handle.set_file_priorities(priorities)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    /// Change a torrent's upload and download caps while it runs (see
    /// `ManagedTorrent::set_ratelimits`) and persist them.
    pub async fn update_ratelimits(
        &self,
        handle: &ManagedTorrentHandle,
        limits: LimitsConfig,
    ) -> anyhow::Result<()> {
        handle.set_ratelimits(limits);
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }
}

fn remove_files_and_dirs(infos: &FileInfos, files: &dyn TorrentStorage) {
    let mut all_dirs = HashSet::new();
    for (id, fi) in infos.iter().enumerate() {
        if fi.attrs.padding {
            continue;
        }
        let mut fname = &*fi.relative_filename;
        if let Err(e) = files.remove_file(id, fname) {
            warn!(?fi.relative_filename, error=?e, "could not delete file");
        } else {
            debug!(?fi.relative_filename, "deleted the file")
        }
        while let Some(parent) = fname.parent() {
            if parent != Path::new("") {
                all_dirs.insert(parent);
            }
            fname = parent;
        }
    }

    let all_dirs = {
        let mut v = all_dirs.into_iter().collect::<Vec<_>>();
        v.sort_unstable_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
        v
    };
    for dir in all_dirs {
        if let Err(e) = files.remove_directory_if_empty(dir) {
            warn!("error removing {dir:?}: {e:#}");
        } else {
            debug!("removed {dir:?}")
        }
    }
}

/// No torrent of the session is the one asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum NoTorrent {
    #[error("no such torrent in db")]
    Hash,
    #[error("torrent with id {id} did not exist")]
    Id { id: TorrentId },
}
