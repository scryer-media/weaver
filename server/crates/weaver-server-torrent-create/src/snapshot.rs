// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent job's saved state: what its source held when the job was made,
// so that a later run can refuse a source that has changed since. A run
// only asks whether the listing is the same, so the state is the number of
// files and a BLAKE3 digest over each one's path, length and change time,
// in listing order: 40 bytes for any tree, under its own format tag.

use weaver_torrent::create::Listing;

// The `plan_format` a torrent job's state is stored under. Format 1, a
// JSON list of the files, is no longer read: a job saved in it fails as
// unreadable state.
pub(crate) const SNAPSHOT_FORMAT: u16 = 2;

const SNAPSHOT_BYTES: usize = 8 + 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Snapshot {
    files: u64,
    digest: [u8; 32],
}

pub(crate) fn of(listing: &Listing) -> Snapshot {
    let mut hasher = blake3::Hasher::new();
    for file in &listing.files {
        // Each part is length-prefixed, so no two listings share an input.
        hasher.update(&(file.path.len() as u64).to_le_bytes());
        for part in &file.path {
            hasher.update(&(part.len() as u64).to_le_bytes());
            hasher.update(part.as_bytes());
        }
        hasher.update(&file.length.to_le_bytes());
        match file.modified_ms {
            Some(ms) => {
                hasher.update(&[1]);
                hasher.update(&ms.to_le_bytes());
            }
            None => {
                hasher.update(&[0]);
            }
        }
    }
    Snapshot {
        files: listing.files.len() as u64,
        digest: *hasher.finalize().as_bytes(),
    }
}

pub(crate) fn encode(listing: &Listing) -> Vec<u8> {
    let snapshot = of(listing);
    let mut bytes = Vec::with_capacity(SNAPSHOT_BYTES);
    bytes.extend_from_slice(&snapshot.files.to_le_bytes());
    bytes.extend_from_slice(&snapshot.digest);
    bytes
}

// Why a job's stored state does not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum StateUnread {
    #[error("torrent job state format {0} is not known")]
    Format(i64),
    #[error("torrent job state is {0} bytes, not {SNAPSHOT_BYTES}")]
    Length(usize),
}

pub(crate) fn decode(format: i64, bytes: &[u8]) -> Result<Snapshot, StateUnread> {
    if format != i64::from(SNAPSHOT_FORMAT) {
        return Err(StateUnread::Format(format));
    }
    let Ok(bytes) = <[u8; SNAPSHOT_BYTES]>::try_from(bytes) else {
        return Err(StateUnread::Length(bytes.len()));
    };
    let mut files = [0; 8];
    let mut digest = [0; 32];
    files.copy_from_slice(&bytes[..8]);
    digest.copy_from_slice(&bytes[8..]);
    Ok(Snapshot {
        files: u64::from_le_bytes(files),
        digest,
    })
}
