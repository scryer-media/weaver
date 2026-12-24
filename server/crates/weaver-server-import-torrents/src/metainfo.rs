// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the `.torrent` says of itself: its info-hashes, its private flag and
//! how many pieces it has.

use sha1::{Digest, Sha1};
use sha2::Sha256;

use crate::bencode::{self, Dict, Fault, Value};
use crate::error::{Blob, Bound, TorrentImportError as Error};
use crate::file_hashes::{BLOCK_BYTES, V2Content};
use crate::keys::TorrentKey;
use crate::{MAX_BENCODE_TOKENS, MAX_FILES, MAX_PIECES, MAX_TORRENT_BYTES};

pub(crate) struct Metainfo {
    pub(crate) v1: Option<[u8; 20]>,
    pub(crate) v2: Option<[u8; 32]>,
    pub(crate) private: bool,
    pub(crate) piece_count: u32,
    pub(crate) piece_length: u64,
    /// The files of a v2 or hybrid torrent, None being an empty one.
    pub(crate) v2_files: Vec<Option<V2Content>>,
}

/// The values read from the info dictionary, the first of each name.
#[derive(Default)]
struct Info<'a> {
    file_tree: Option<Value<'a>>,
    files: Option<Value<'a>>,
    length: Option<Value<'a>>,
    meta_version: Option<Value<'a>>,
    piece_length: Option<Value<'a>>,
    pieces: Option<Value<'a>>,
    private: Option<Value<'a>>,
}

/// The dictionary a blob is.
pub(crate) fn root(bytes: &[u8], blob: Blob, limit: usize) -> Result<Dict<'_>, Error> {
    if bytes.len() > limit {
        return Err(Error::TooLarge { blob, limit });
    }
    match bencode::decode(bytes, MAX_BENCODE_TOKENS) {
        Ok(Value::Dict(root)) => Ok(root),
        Ok(Value::Int(_) | Value::Bytes(_) | Value::List(_)) => Err(Error::NotADictionary { blob }),
        Err(Fault::Malformed) => Err(Error::NotBencode { blob }),
        Err(Fault::TooDeep) => Err(Error::TooDeep { blob }),
        Err(Fault::TooManyTokens) => Err(Error::TooMany(Bound::BencodeTokens)),
    }
}

impl Metainfo {
    pub(crate) fn from_torrent(blob: &[u8]) -> Result<Self, Error> {
        let root = root(blob, Blob::Torrent, MAX_TORRENT_BYTES)?;
        match root.get(TorrentKey::Info.name().as_bytes()) {
            Some(Value::Dict(info)) => Self::from_info(info),
            Some(_) => Err(Error::WrongType(TorrentKey::Info.into())),
            None => Err(Error::MissingKey(TorrentKey::Info.into())),
        }
    }

    pub(crate) fn from_info(dict: Dict<'_>) -> Result<Self, Error> {
        let info = Info::read(dict);
        // libtorrent src/torrent_info.cpp:1175-1210: which of the two hashes
        // a torrent has.
        let version = int(info.meta_version, TorrentKey::MetaVersion)?.unwrap_or(1);
        if version > 2 {
            return Err(Error::InvalidValue(TorrentKey::MetaVersion.into()));
        }
        let is_v2 = version == 2;
        let is_v1 = !is_v2 || info.files.is_some() || info.length.is_some();

        // libtorrent src/torrent_info.cpp:1213
        let piece_length = match int(info.piece_length, TorrentKey::PieceLength)? {
            None => return Err(Error::MissingKey(TorrentKey::PieceLength.into())),
            Some(length) => u64::try_from(length)
                .ok()
                .filter(|&length| length > 0)
                .ok_or(Error::InvalidValue(TorrentKey::PieceLength.into()))?,
        };
        let v1_pieces = if is_v1 { Some(info.v1_pieces()?) } else { None };
        let v2_files = if is_v2 {
            // libtorrent src/torrent_info.cpp:1222
            if piece_length < BLOCK_BYTES || !piece_length.is_power_of_two() {
                return Err(Error::InvalidValue(TorrentKey::PieceLength.into()));
            }
            info.v2_files()?
        } else {
            Vec::new()
        };
        // Each v2 file starts on a piece of its own.
        let v2_pieces = v2_files
            .iter()
            .flatten()
            .map(|file| file.length.div_ceil(piece_length))
            .fold(0, u64::saturating_add);
        let pieces = v1_pieces.unwrap_or(v2_pieces);
        let piece_count = u32::try_from(pieces)
            .ok()
            .filter(|&count| count <= MAX_PIECES)
            .ok_or(Error::TooMany(Bound::Pieces))?;

        Ok(Self {
            v1: is_v1.then(|| Sha1::digest(dict.raw()).into()),
            v2: is_v2.then(|| Sha256::digest(dict.raw()).into()),
            // libtorrent src/torrent_info.cpp:1474
            private: int(info.private, TorrentKey::Private)?.unwrap_or(0) != 0,
            piece_count,
            piece_length,
            v2_files,
        })
    }
}

impl<'a> Info<'a> {
    fn read(dict: Dict<'a>) -> Self {
        let mut info = Self::default();
        for (name, value) in dict.entries() {
            let Some(key) = TorrentKey::from_name(name) else {
                continue;
            };
            let slot = match key {
                TorrentKey::FileTree => &mut info.file_tree,
                TorrentKey::Files => &mut info.files,
                TorrentKey::Length => &mut info.length,
                TorrentKey::MetaVersion => &mut info.meta_version,
                TorrentKey::PieceLength => &mut info.piece_length,
                TorrentKey::Pieces => &mut info.pieces,
                TorrentKey::Private => &mut info.private,
                // Keys of the root and of a file in the tree.
                TorrentKey::Info | TorrentKey::Attributes | TorrentKey::PiecesRoot => continue,
            };
            slot.get_or_insert(value);
        }
        info
    }

    /// The pieces of a v1 or hybrid torrent, by its hashes, with its file
    /// list held to the bound (libtorrent src/torrent_info.cpp:1440-1464).
    fn v1_pieces(&self) -> Result<u64, Error> {
        match (self.files, self.length) {
            (Some(Value::List(files)), _) => {
                if files.iter().take(MAX_FILES + 1).count() > MAX_FILES {
                    return Err(Error::TooMany(Bound::Files));
                }
            }
            (Some(_), _) => return Err(Error::WrongType(TorrentKey::Files.into())),
            (None, Some(Value::Int(_))) => {}
            (None, Some(_)) => return Err(Error::WrongType(TorrentKey::Length.into())),
            (None, None) => return Err(Error::MissingKey(TorrentKey::Length.into())),
        }
        match self.pieces {
            Some(Value::Bytes(hashes)) if hashes.len().is_multiple_of(20) => {
                Ok(hashes.len() as u64 / 20)
            }
            Some(Value::Bytes(_)) => Err(Error::InvalidValue(TorrentKey::Pieces.into())),
            Some(_) => Err(Error::WrongType(TorrentKey::Pieces.into())),
            None => Err(Error::MissingKey(TorrentKey::Pieces.into())),
        }
    }

    fn v2_files(&self) -> Result<Vec<Option<V2Content>>, Error> {
        let wrong = Error::WrongType(TorrentKey::FileTree.into());
        let tree = match self.file_tree {
            Some(Value::Dict(tree)) => tree,
            Some(_) => return Err(wrong),
            None => return Err(Error::MissingKey(TorrentKey::FileTree.into())),
        };
        let mut files = Vec::new();
        for leaf in tree.leaves() {
            let Ok(Value::Dict(file)) = leaf else {
                return Err(wrong);
            };
            if files.len() == MAX_FILES {
                return Err(Error::TooMany(Bound::Files));
            }
            files.push(v2_content(file)?);
        }
        Ok(files)
    }
}

/// A file of the tree, None when it is empty (libtorrent
/// src/torrent_info.cpp:389-456).
fn v2_content(file: Dict<'_>) -> Result<Option<V2Content>, Error> {
    let get = |key: TorrentKey| file.get(key.name().as_bytes());
    // A link takes no space, whatever its length says.
    let attributes = get(TorrentKey::Attributes).and_then(Value::bytes);
    if attributes.is_some_and(|attributes| attributes.contains(&b'l')) {
        return Ok(None);
    }
    let length = int(get(TorrentKey::Length), TorrentKey::Length)?
        .ok_or(Error::MissingKey(TorrentKey::Length.into()))?;
    let length =
        u64::try_from(length).map_err(|_| Error::InvalidValue(TorrentKey::Length.into()))?;
    if length == 0 {
        return Ok(None);
    }
    let key = TorrentKey::PiecesRoot.into();
    let root = match get(TorrentKey::PiecesRoot) {
        Some(Value::Bytes(root)) => root.try_into().map_err(|_| Error::InvalidValue(key))?,
        Some(_) => return Err(Error::WrongType(key)),
        None => return Err(Error::MissingKey(key)),
    };
    Ok(Some(V2Content { length, root }))
}

fn int(value: Option<Value<'_>>, key: TorrentKey) -> Result<Option<i64>, Error> {
    match value {
        None => Ok(None),
        Some(Value::Int(number)) => Ok(Some(number)),
        Some(_) => Err(Error::WrongType(key.into())),
    }
}
