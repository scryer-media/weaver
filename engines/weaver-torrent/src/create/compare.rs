// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Whether a tracker's copy of a made torrent describes the same data.

use bytes::Bytes;

use super::hash::load;
use super::{CreateError, UnloadableFault};
use crate::core::torrent_metainfo::torrent_from_bytes;
use crate::torrent_state::TorrentMetadata;

/// How a tracker's copy stands to the torrent it was made from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Sameness {
    /// It shares an info hash: the tracker changed nothing in `info`.
    SameInfoHash,
    /// Another info hash over the same data: the same piece length and
    /// files, and every hash set it carries equal to the made one's.
    SameData,
    /// Data that differs, or hashes the made torrent cannot vouch for.
    Different,
}

/// Compare the tracker's `copy` with the `made` torrent. Both must load.
pub fn compare(made: &Bytes, copy: &Bytes) -> Result<Sameness, CreateError> {
    let ours = load(made)?;
    let theirs = load(copy)?;
    let (a, b) = (ours.info_hashes, theirs.info_hashes);
    let v1 = a.v1.is_some() && a.v1 == b.v1;
    let v2 = a.v2.is_some() && a.v2 == b.v2;
    if v1 || v2 {
        return Ok(Sameness::SameInfoHash);
    }
    Ok(match same_data(made, copy, &ours, &theirs)? {
        true => Sameness::SameData,
        false => Sameness::Different,
    })
}

fn same_data(
    made: &Bytes,
    copy: &Bytes,
    ours: &TorrentMetadata,
    theirs: &TorrentMetadata,
) -> Result<bool, CreateError> {
    let unloadable = |e| CreateError::Unloadable(UnloadableFault::Metainfo(e));
    let ours_raw = torrent_from_bytes(made).map_err(unloadable)?;
    let theirs_raw = torrent_from_bytes(copy).map_err(unloadable)?;
    if ours_raw.info.data.piece_length != theirs_raw.info.data.piece_length {
        return Ok(false);
    }
    let files = |metadata: &TorrentMetadata| {
        metadata
            .file_infos
            .iter()
            .map(|file| (file.relative_filename.clone(), file.len, file.attrs.padding))
            .collect::<Vec<_>>()
    };
    if files(ours) != files(theirs) {
        return Ok(false);
    }
    // Every set the copy carries is vouched for by the made one; a copy
    // carries at least one, or it would not have loaded.
    let v1 = match (&theirs_raw.info.data.pieces, &ours_raw.info.data.pieces) {
        (None, _) => true,
        (Some(theirs), Some(ours)) => theirs.as_ref() == ours.as_ref(),
        (Some(_), None) => false,
    };
    let v2 = match (theirs.info.v2_files(), ours.info.v2_files()) {
        (None, _) => true,
        (Some(theirs), Some(ours)) => {
            theirs.len() == ours.len()
                && theirs
                    .iter()
                    .zip(ours)
                    .all(|(a, b)| a.path == b.path && a.pieces_root == b.pieces_root)
        }
        (Some(_), None) => false,
    };
    Ok(v1 && v2)
}
