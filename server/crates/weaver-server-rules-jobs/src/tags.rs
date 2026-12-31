// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The jobs' tags as the sources read them: from memory alone, and not at all
// while a change left them out of it. Each source's own task reads them back
// and rings for a reader that waits.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use weaver_rules::job::JobField;
use weaver_server_composition::Database;
use weaver_server_rules::{Changed, FactMask};
use weaver_server_settings::tags::{TagSnapshot, TagsQueries};

pub(crate) struct Tags {
    db: Database,
    // The reader found the tags away and waits for them.
    waited_for: AtomicBool,
}

/// The tags are being read again; the source rings when they are here.
pub(crate) struct TagsAway;

impl Tags {
    pub(crate) fn new(db: Database) -> Self {
        Self {
            db,
            waited_for: AtomicBool::new(false),
        }
    }

    pub(crate) fn revision(&self) -> u64 {
        self.db.tag_revision()
    }

    /// Whether the tags are in memory. The wait is set before the look, so
    /// that one who finds them away is rung for when they are back.
    pub(crate) fn here(&self) -> bool {
        self.waited_for.store(true, Ordering::SeqCst);
        let here = self.db.cached_tag_snapshot().is_some();
        if here {
            self.waited_for.store(false, Ordering::SeqCst);
        }
        here
    }

    /// The tags when they are asked for: `Err` while they are not in memory.
    pub(crate) fn wanted(&self, wanted: FactMask) -> Result<Option<Arc<TagSnapshot>>, TagsAway> {
        if !wanted.has_field(JobField::Tags) {
            return Ok(None);
        }
        self.db.cached_tag_snapshot().map(Some).ok_or(TagsAway)
    }

    /// Whether a reader waits to be rung for, which it does no more. Asked
    /// once the tags are read back.
    pub(crate) fn take_waiter(&self) -> bool {
        self.waited_for.swap(false, Ordering::SeqCst)
    }

    /// Reads tags a change left out of memory back into it, off the async
    /// runtime. False when they could not be read, which is said unless the
    /// last try was `failing` too.
    pub(crate) async fn read_back(&self, failing: bool) -> bool {
        if self.db.cached_tag_snapshot().is_some() {
            return true;
        }
        let db = self.db.clone();
        let read = tokio::task::spawn_blocking(move || db.tag_snapshot()).await;
        let back = matches!(read, Ok(Ok(_)));
        if !back && !failing {
            tracing::warn!("the rules wait for the tags, which could not be read");
        }
        back
    }
}

/// The answer of a source that is not ready. Nothing is said to be all there
/// is, so the reader waits until it is.
pub(crate) fn waiting(revision: u64) -> Changed {
    Changed {
        revision,
        jobs: Vec::new(),
        removed: Vec::new(),
        more: true,
    }
}
