// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The .torrent a job makes, under the data folder beside the NZBs of usenet
// posts.

use std::path::{Path, PathBuf};

// Where job `id`'s .torrent is kept.
pub fn torrent_path(data_dir: &Path, id: u64) -> PathBuf {
    data_dir
        .join("posting")
        .join("torrent")
        .join(format!("{id}.torrent"))
}
