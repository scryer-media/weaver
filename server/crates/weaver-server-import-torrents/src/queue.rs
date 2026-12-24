// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The queue order qBittorrent saves beside the torrents, in `queue`.

use std::collections::HashSet;

use crate::error::{Blob, Bound, TorrentImportError as Error};
use crate::torrent::TorrentId;
use crate::{MAX_QUEUE_BYTES, MAX_QUEUED_TORRENTS};

/// The queued torrents, the first to run first. A line that is no torrent id
/// is passed over, an empty one ends the list, and an id written again keeps
/// its first place.
pub fn parse_queue(queue: &[u8]) -> Result<Vec<TorrentId>, Error> {
    if queue.len() > MAX_QUEUE_BYTES {
        return Err(Error::TooLarge {
            blob: Blob::Queue,
            limit: MAX_QUEUE_BYTES,
        });
    }
    let mut seen = HashSet::new();
    let mut order = Vec::new();
    for line in queue.split(|&byte| byte == b'\n') {
        let line = line.trim_ascii();
        if line.is_empty() {
            break;
        }
        let Some(id) = TorrentId::from_hex(line) else {
            continue;
        };
        if !seen.insert(id) {
            continue;
        }
        if order.len() == MAX_QUEUED_TORRENTS {
            return Err(Error::TooMany(Bound::QueuedTorrents));
        }
        order.push(id);
    }
    Ok(order)
}
