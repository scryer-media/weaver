// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub(crate) mod download;
pub(crate) mod nzb;
pub(crate) mod par2;
pub(crate) mod serve;
pub(crate) mod torrent;

use std::fs::File;
use std::path::Path;

use weaver_server_disk::store::{Disk, Location, OpenMode};

// A file the command line names. It may be a pipe, which is read only in
// order, so the file itself is handed on.
fn open(path: &Path) -> std::io::Result<File> {
    Ok(Disk::local()
        .open_blocking(&Location::local(path), OpenMode::Read)?
        .into_local()?)
}
