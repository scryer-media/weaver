// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The hashes of a new torrent, made by the check that verifies a torrent's
//! files on disk: the torrent's layout is loaded as a torrent with stand-in
//! hashes, and the check reads its pieces in order and records what each
//! hashes to.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};

use bytes::Bytes;
use parking_lot::Mutex;

use super::CreateError;
use super::listing::Listing;
use super::plan::Plan;
use super::write::{self, Hashes, TorrentMeta};
use crate::clone_to_owned::CloneToOwned;
use crate::core::Id32;
use crate::core::merkle::{self, BLOCK_SIZE};
use crate::core::torrent_metainfo::torrent_from_bytes;
use crate::file_ops::{CheckOutcome, FileOps, MadeHashes};
use crate::storage::filesystem::OurFileExt;
use crate::storage::{ReadTurns, TorrentStorage};
use crate::torrent_state::{ManagedTorrentShared, TorrentMetadata};

/// How a torrent's files are hashed: on `threads` threads, the calling one
/// reading, in turns of the volume the files lie on. `progress` counts the
/// bytes hashed, padding included; setting `stop` ends the hashing at the
/// next piece.
pub struct HashRun<'a> {
    pub threads: usize,
    pub read_turns: ReadTurns,
    pub progress: &'a AtomicU64,
    pub stop: &'a AtomicBool,
}

/// The hashes of `plan` over the files of `listing`. Blocks: call it off
/// the async runtime.
pub fn hash(listing: &Listing, plan: &Plan, run: &HashRun<'_>) -> Result<Hashes, CreateError> {
    let metadata = stand_in(plan)?;
    let storage = SourceFiles::new(listing, plan, &metadata, run.read_turns.clone())?;
    let made = MadeHashes::new(plan.pieces);
    let outcome = FileOps::making(&metadata, &storage, &made)
        .initial_check_from(run.threads, run.progress, run.stop, None)
        .map_err(|e| CreateError::Hashing(format!("{e:#}")))?;
    if let CheckOutcome::Paused(_) = outcome {
        return Err(CreateError::Stopped);
    }
    let pieces = made.into_pieces().ok_or(CreateError::SourceChanged)?;
    for file in &listing.files {
        let now = std::fs::metadata(&file.disk).map_err(|e| CreateError::io(&file.disk, e))?;
        if now.len() != file.length {
            return Err(CreateError::SourceChanged);
        }
    }

    let mut hashes = Hashes::default();
    if plan.format.has_v1() {
        hashes.v1 = pieces
            .iter()
            .map(|p| p.v1.ok_or(CreateError::SourceChanged))
            .collect::<Result<_, _>>()?;
    }
    if plan.format.has_v2() {
        let piece = u64::from(plan.piece_length);
        let mut offset = 0u64;
        for entry in &plan.entries {
            let (root, layer) = if entry.pad || entry.length == 0 {
                (None, None)
            } else {
                let first = (offset / piece) as usize;
                let count = entry.length.div_ceil(piece) as usize;
                let layer = pieces[first..first + count]
                    .iter()
                    .map(|p| p.v2.ok_or(CreateError::SourceChanged))
                    .collect::<Result<Vec<Id32>, _>>()?;
                if count == 1 {
                    (Some(layer[0]), None)
                } else {
                    let root = merkle::layer_root(&layer, piece / BLOCK_SIZE);
                    (Some(root), Some(layer))
                }
            };
            hashes.roots.push(root);
            hashes.layers.push(layer);
            offset += entry.length;
        }
    }
    Ok(hashes)
}

/// `plan` loaded as a torrent whose hashes stand in for the ones to make:
/// its pieces, files and padding as a client lays them out.
fn stand_in(plan: &Plan) -> Result<TorrentMetadata, CreateError> {
    let hashes = Hashes {
        v1: match plan.format.has_v1() {
            true => vec![[0; 20]; plan.pieces as usize],
            false => Vec::new(),
        },
        roots: plan
            .entries
            .iter()
            .map(|e| {
                (plan.format.has_v2() && !e.pad && e.length > 0).then_some(Id32::new([0xff; 32]))
            })
            .collect(),
        layers: Vec::new(),
    };
    let meta = TorrentMeta::default();
    let info = write::info_bytes(plan, &meta, &hashes);
    let bytes = Bytes::from(write::torrent_bytes(plan, &meta, &hashes, info));
    load(&bytes)
}

/// The metadata a session holds for the torrent file `bytes`.
pub(super) fn load(bytes: &Bytes) -> Result<TorrentMetadata, CreateError> {
    let meta = torrent_from_bytes(bytes)
        .map_err(|e| CreateError::Unloadable(format!("{e:#}")))?
        .clone_to_owned(Some(bytes));
    TorrentMetadata::from_torrent(meta, bytes.clone())
        .map_err(|e| CreateError::Unloadable(format!("{e:#}")))
}

/// The source's files, read in place and never written. One file is open
/// at a time: the check reads them in order on one thread.
struct SourceFiles {
    /// By the torrent's file index; `None` for padding.
    paths: Vec<Option<PathBuf>>,
    open: Mutex<Option<(usize, Arc<File>)>>,
    turns: ReadTurns,
}

impl SourceFiles {
    fn new(
        listing: &Listing,
        plan: &Plan,
        metadata: &TorrentMetadata,
        turns: ReadTurns,
    ) -> Result<Self, CreateError> {
        let mut files = plan.files();
        let mut paths = Vec::with_capacity(metadata.file_infos.len());
        for info in metadata.file_infos.iter() {
            if info.attrs.padding {
                paths.push(None);
                continue;
            }
            let entry = files
                .next()
                .filter(|e| e.length == info.len)
                .ok_or_else(|| CreateError::Unloadable("the layout loads otherwise".into()))?;
            let source = entry
                .source
                .ok_or_else(|| CreateError::Unloadable("a file has no source".into()))?;
            paths.push(Some(listing.files[source].disk.clone()));
        }
        if files.next().is_some() {
            return Err(CreateError::Unloadable("the layout loads otherwise".into()));
        }
        Ok(Self {
            paths,
            open: Mutex::new(None),
            turns,
        })
    }

    fn file(&self, file_id: usize) -> anyhow::Result<Arc<File>> {
        let mut open = self.open.lock();
        if let Some((id, file)) = open.as_ref()
            && *id == file_id
        {
            return Ok(file.clone());
        }
        let path = self
            .paths
            .get(file_id)
            .and_then(Option::as_ref)
            .ok_or_else(|| anyhow::anyhow!("no file {file_id}"))?;
        let file = Arc::new(File::open(path)?);
        *open = Some((file_id, file.clone()));
        Ok(file)
    }
}

impl TorrentStorage for SourceFiles {
    fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.file(file_id)?.pread_exact(offset, buf)
    }

    fn pwrite_all(&self, _: usize, _: u64, _: &[u8]) -> anyhow::Result<()> {
        anyhow::bail!("the source of a new torrent is not written")
    }

    fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
        anyhow::bail!("the source of a new torrent is not written")
    }

    fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
        anyhow::bail!("the source of a new torrent is not written")
    }

    fn ensure_file_length(&self, _: usize, _: u64) -> anyhow::Result<()> {
        anyhow::bail!("the source of a new torrent is not written")
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        anyhow::bail!("the source of a new torrent is not handed on")
    }

    fn read_turns(&self) -> ReadTurns {
        self.turns.clone()
    }
}
