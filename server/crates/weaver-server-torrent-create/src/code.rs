// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The engine's own causes as a torrent job's codes.

use weaver_server_posting_store::TorrentCode;
use weaver_torrent::create::{CreateError, CreateErrorCode};

// The code a job that failed with the error, or a request refused with it,
// carries.
pub fn code_of(error: &CreateError) -> TorrentCode {
    match error.code() {
        CreateErrorCode::SourceUnreadable => TorrentCode::SourceUnreadable,
        CreateErrorCode::SourceNotAFile => TorrentCode::SourceNotAFile,
        CreateErrorCode::NameNotUtf8 => TorrentCode::NameNotUtf8,
        CreateErrorCode::LinkOutsideSource => TorrentCode::LinkOutsideSource,
        CreateErrorCode::LinkLoop => TorrentCode::LinkLoop,
        CreateErrorCode::NoFiles => TorrentCode::NoFiles,
        CreateErrorCode::AllFilesFiltered => TorrentCode::AllFilesFiltered,
        CreateErrorCode::ZeroSize => TorrentCode::ZeroSize,
        CreateErrorCode::InvalidPieceSize => TorrentCode::InvalidPieceSize,
        CreateErrorCode::NameClash => TorrentCode::NameClash,
        CreateErrorCode::TooManyPieces => TorrentCode::TooManyPieces,
        CreateErrorCode::TooLarge => TorrentCode::TooLarge,
        CreateErrorCode::SourceChanged => TorrentCode::SourceChanged,
        CreateErrorCode::Stopped => TorrentCode::Stopped,
        CreateErrorCode::HashingFailed => TorrentCode::HashingFailed,
        CreateErrorCode::Unloadable => TorrentCode::Unloadable,
    }
}
