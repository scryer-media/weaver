// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::ops::Range;

use weaver_torrent::core::{Id32, InfoHashes};
use weaver_torrent::torrent_from_bytes;

// A torrent's metainfo does not read.
#[derive(Debug, thiserror::Error)]
#[error("the torrent's metainfo does not read: {0}")]
pub struct Unreadable(#[from] weaver_torrent::core::Error);

// A file as the metainfo lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TorrentFile {
    // Its path inside the torrent, components joined by `/`, without the
    // torrent's own folder.
    pub path: String,
    pub length: u64,
    // Where its bytes start in the torrent.
    pub offset: u64,
    // Its v2 `pieces root`; none for an empty file or a v1 torrent.
    pub root: Option<Id32>,
    // Zeros that only fill a piece out; never on disk.
    pub padding: bool,
}

impl TorrentFile {
    // The last component of its path.
    pub fn name(&self) -> &str {
        self.path.rsplit('/').next().unwrap_or(&self.path)
    }

    pub(crate) fn end(&self) -> u64 {
        self.offset.saturating_add(self.length)
    }
}

// What a match and its proof need of a torrent's metainfo. A file is known
// by its index in `files`, which lists padding too, as the metainfo does.
#[derive(Clone, Debug)]
pub struct Torrent {
    pub(crate) hashes: InfoHashes,
    pub(crate) piece_length: u64,
    pub(crate) total: u64,
    pub(crate) files: Vec<TorrentFile>,
    // Every piece's v1 hash; none for a torrent with no v1 listing.
    pub(crate) v1: Option<Vec<[u8; 20]>>,
    // Each file's v2 piece hashes, for a file larger than a piece whose
    // layer the metainfo carries.
    pub(crate) layers: Vec<Option<Vec<Id32>>>,
}

impl Torrent {
    pub fn parse(metainfo: &[u8]) -> Result<Self, Unreadable> {
        let torrent = torrent_from_bytes(metainfo)?;
        let info = torrent.info.data.validate()?;
        let layers = match &torrent.piece_layers {
            Some(layers) => info.piece_layers(layers)?,
            None => Vec::new(),
        };
        let files = info
            .iter_file_details_ext()
            .map(|file| TorrentFile {
                path: file.details.filename.to_vec().join("/"),
                length: file.details.len,
                offset: file.offset,
                root: file.details.pieces_root,
                padding: file.details.attrs().padding,
            })
            .collect();
        let v1 = info
            .info()
            .pieces
            .as_ref()
            .map(|pieces| pieces.as_ref().as_chunks::<20>().0.to_vec());
        Ok(Self {
            hashes: torrent.info_hashes,
            piece_length: u64::from(info.lengths().default_piece_length()),
            total: info.lengths().total_length(),
            files,
            v1,
            layers,
        })
    }

    // What is not a torrent, as one with these files, each a path and a
    // length: it has no hash, and no piece of it is known.
    pub fn of_files(files: impl IntoIterator<Item = (String, u64)>) -> Self {
        let mut total = 0u64;
        let files = files
            .into_iter()
            .map(|(path, length)| {
                let offset = total;
                total = total.saturating_add(length);
                TorrentFile {
                    path,
                    length,
                    offset,
                    root: None,
                    padding: false,
                }
            })
            .collect();
        Self {
            hashes: InfoHashes { v1: None, v2: None },
            piece_length: 1,
            total,
            files,
            v1: None,
            layers: Vec::new(),
        }
    }

    // Every file it lists, padding with them, by index.
    pub fn files(&self) -> &[TorrentFile] {
        &self.files
    }

    // The pieces it is cut into.
    pub fn piece_count(&self) -> u64 {
        self.total.div_ceil(self.piece_length)
    }

    // Its files without its padding, each with its index.
    pub(crate) fn content(&self) -> impl Iterator<Item = (u32, &TorrentFile)> {
        (0u32..).zip(&self.files).filter(|(_, file)| !file.padding)
    }

    pub(crate) fn file(&self, index: u32) -> Option<&TorrentFile> {
        self.files.get(index as usize)
    }

    // The pieces the file at `index` has bytes in.
    pub(crate) fn pieces_of(&self, index: u32) -> Range<u64> {
        let Some(file) = self.file(index).filter(|file| file.length > 0) else {
            return 0..0;
        };
        file.offset / self.piece_length..file.end().div_ceil(self.piece_length)
    }
}
