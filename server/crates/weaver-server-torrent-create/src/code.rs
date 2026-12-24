// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The engine's own causes as a torrent job's codes.

use weaver_server_posting_store::TorrentCode;
use weaver_torrent::create::CreateError;

// The code a job that failed with the error, or a request refused with it,
// carries.
pub fn code_of(error: &CreateError) -> TorrentCode {
    match error {
        CreateError::Io { .. } => TorrentCode::SourceUnreadable,
        CreateError::NotAFile(_) => TorrentCode::SourceNotAFile,
        CreateError::NotUtf8(_) => TorrentCode::NameNotUtf8,
        CreateError::LinkOutside(_) => TorrentCode::LinkOutsideSource,
        CreateError::LinkLoop(_) => TorrentCode::LinkLoop,
        CreateError::NoFiles => TorrentCode::NoFiles,
        CreateError::AllFiltered => TorrentCode::AllFilesFiltered,
        CreateError::ZeroSize => TorrentCode::ZeroSize,
        CreateError::InvalidPieceLength(_) => TorrentCode::InvalidPieceSize,
        CreateError::NameClash(_) => TorrentCode::NameClash,
        CreateError::TooManyPieces { .. } => TorrentCode::TooManyPieces,
        CreateError::TooLarge { .. } => TorrentCode::TooLarge,
        CreateError::SourceChanged => TorrentCode::SourceChanged,
        CreateError::Stopped => TorrentCode::Stopped,
        CreateError::Hashing(_) => TorrentCode::HashingFailed,
        CreateError::Unloadable(_) => TorrentCode::Unloadable,
    }
}
