// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reads one torrent qBittorrent saved, its `<id>.fastresume` and
//! `<id>.torrent`, into an [`ImportedTorrent`]. Bytes in, description out:
//! nothing here touches the disk, the network or the database, and nothing
//! read here is trusted as downloaded.
//!
//! The two blobs a `torrents.db` row holds are of the same format, but the
//! row keeps every `qBt-` value in a column of its own instead of in the
//! resume data. Read from such a blob, those fields hold their absent values
//! and the caller fills them from the columns.
//!
//! Source sites named in this crate are of qBittorrent at `2a76ea88da`
//! (`src/base/bittorrent/`) and libtorrent at `b960e0d59f`.

mod bencode;
mod bits;
mod disk_name;
mod error;
mod file_hashes;
mod keys;
mod metainfo;
mod piece_layers;
mod queue;
mod resume;
#[cfg(test)]
mod tests;
mod torrent;
mod tracker_url;

pub use disk_name::{DiskMark, DiskName, read_disk_name};
pub use error::{Blob, Bound, Key, TorrentImportError};
pub use keys::{ResumeKey, TorrentKey};
pub use queue::parse_queue;
pub use torrent::{
    ContentLayout, FileHashes, FilePriority, ImportedTorrent, Metadata, Ratio, ShareLimit,
    ShareLimitAction, ShareLimitsMode, SkipReason, SkippedKey, SkippedName, TorrentId,
    TorrentState, UnknownName,
};
pub use tracker_url::TrackerUrl;

use bencode::Value;
use metainfo::Metainfo;
use resume::ResumeData;

/// Largest resume data read. A verified v2 torrent saves 32 bytes of hash
/// per 16 KiB of content, so this covers about 128 GiB.
pub const MAX_RESUME_BYTES: usize = 256 * 1024 * 1024;
/// Largest `.torrent` read: the limit an added torrent file has
/// (`MAX_TORRENT_FILE_BYTES`,
/// engines/weaver-torrent/src/core/torrent_metainfo.rs:51).
pub const MAX_TORRENT_BYTES: usize = 100 * 1024 * 1024;
/// Deepest nesting of lists and dictionaries in either blob.
pub const MAX_DEPTH: usize = 100;
/// Most bencode tokens in either blob: the limit an added torrent file has
/// (`MAX_TORRENT_TOKENS`,
/// engines/weaver-torrent/src/core/torrent_metainfo.rs:58).
pub const MAX_BENCODE_TOKENS: usize = 10_000_000;
/// Most top-level keys in the resume data. qBittorrent writes about seventy.
pub const MAX_RESUME_KEYS: usize = 1024;
pub const MAX_FILES: usize = 1_000_000;
/// Most pieces: the limit an added torrent file has (`MAX_PIECE_COUNT`,
/// engines/weaver-torrent/src/core/torrent_metainfo.rs:691).
pub const MAX_PIECES: u32 = 0x20_0000;
/// Most tiers that hold a tracker.
pub const MAX_TRACKER_TIERS: usize = 1024;
pub const MAX_TRACKERS: usize = 1024;
pub const MAX_URL_SEEDS: usize = 10_000;
pub const MAX_TAGS: usize = 10_000;
/// Most torrents in the queue order.
pub const MAX_QUEUED_TORRENTS: usize = 100_000;
/// Largest `queue` read: a line is an id of forty digits and its end.
pub const MAX_QUEUE_BYTES: usize = MAX_QUEUED_TORRENTS * 48;

/// Reads one torrent's saved pair. `torrent` is absent, or empty, for a
/// magnet whose metadata never arrived.
pub fn parse(
    fastresume: &[u8],
    torrent: Option<&[u8]>,
) -> Result<ImportedTorrent, TorrentImportError> {
    let resume = ResumeData::read(fastresume)?;
    // An empty blob is no metadata (bencoderesumedatastorage.cpp:373).
    let metainfo = match torrent.filter(|blob| !blob.is_empty()) {
        Some(blob) => Some(Metainfo::from_torrent(blob)?),
        None => resume.info()?.map(Metainfo::from_info).transpose()?,
    };
    resume.describe(metainfo)
}

/// The torrent file to add the torrent [`parse`] read from `fastresume` and
/// `torrent` with, None when it has no metadata: the saved one, whose info
/// dictionary is as it was, with the hashes of the pieces of a v2 torrent
/// that only the resume data holds. A file whose hashes are not all there
/// is left out of them.
pub fn torrent_file(
    fastresume: &[u8],
    torrent: Option<&[u8]>,
    file_hashes: &[FileHashes],
) -> Result<Option<Vec<u8>>, TorrentImportError> {
    if let Some(blob) = torrent.filter(|blob| !blob.is_empty()) {
        return piece_layers::with_hashes(blob, file_hashes).map(Some);
    }
    let root = metainfo::root(fastresume, Blob::ResumeData, MAX_RESUME_BYTES)?;
    match root.get(TorrentKey::Info.name().as_bytes()) {
        Some(Value::Dict(info)) => {
            let alone = [b"d4:info", info.raw(), b"e"].concat();
            piece_layers::with_hashes(&alone, file_hashes).map(Some)
        }
        Some(_) | None => Ok(None),
    }
}
