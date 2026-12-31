// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Settled upload jobs follow the history retention: those settled longer
// ago than it keeps go in batches through the `(settled_at)` index, with
// their tags, state and NZB file. Unsettled jobs are kept until they
// settle. Runs in the history retention pass, through
// `PostingService::prune_settled`; blocks on the database and the
// filesystem.

use std::path::Path;

use weaver_server_composition::Database;
use weaver_server_db::persistence::StateError;
use weaver_server_posting_store::PostingStore;

use crate::files;

// Jobs pruned in one transaction.
pub const PRUNE_BATCH: usize = 500;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

// Prune jobs settled more than `days` before `now_ms`: how many went, the id
// of each added to `gone` as it goes, also when a later batch fails.
// `days` of 0 keeps every job, as it keeps all history. Nothing due writes
// nothing.
pub(crate) fn prune_settled(
    store: &PostingStore<Database>,
    days: u32,
    now_ms: i64,
    gone: &mut Vec<u64>,
) -> Result<usize, StateError> {
    if days == 0 {
        return Ok(0);
    }
    let before = now_ms.saturating_sub(i64::from(days).saturating_mul(DAY_MS));
    let mut pruned = 0;
    loop {
        let batch = store.prune_settled(before, PRUNE_BATCH)?;
        let paths = batch
            .iter()
            .flat_map(|removed| [&removed.nzb_path, &removed.torrent_path])
            .flatten();
        for path in paths {
            files::delete_file(Path::new(path));
        }
        pruned += batch.len();
        gone.extend(batch.iter().map(|removed| removed.id));
        if batch.len() < PRUNE_BATCH {
            return Ok(pruned);
        }
    }
}
