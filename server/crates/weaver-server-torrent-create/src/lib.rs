// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Torrent upload jobs: upload jobs of their own kind that make a .torrent
// from a file or folder and seed it where it lies. They share the upload
// tables with usenet posts, and run one at a time, only while torrents are
// on.

mod code;
mod files;
mod service;
mod snapshot;

#[cfg(test)]
mod tests;

pub use code::code_of;
pub use files::torrent_path;
pub use service::{
    CopyFault, CopyNotAdded, JobAction, MadeRefused, MadeUnreadable, RequestFault,
    TorrentCreateEnv, TorrentCreateError, TorrentCreateService, TorrentPreview, TorrentRequest,
    TrackerCopyOutcome, UrlList,
};
pub use service::{hash_threads, read_made_torrent};
pub use weaver_server_posting_store::TorrentCode;
pub use weaver_torrent::create::{CreateError, DEFAULT_FORMAT, TorrentFormat};
